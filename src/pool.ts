import { PostgresError } from './errors.js';
import { PostgresProtocolClient } from './client.js';
import { captureParameters } from './client-parameters.js';
import type {
  ClientCopyResult,
  ClientParameter,
  ClientCopySource,
  ClientQueryResult,
  ClientQueryStreamRow,
  ClientQuerySummary,
  PostgresProtocolClientOptions,
  PostgresProtocolPoolOptions,
} from './types.js';
import { captureCopySource } from './client-copy.js';

interface PoolWaiter {
  active: boolean;
  readonly resolve: (connection: PostgresProtocolPoolConnection) => void;
  readonly reject: (error: Error) => void;
  timeout?: ReturnType<typeof setTimeout>;
  startup?: AbortController;
}

interface IdleClient {
  readonly client: PostgresProtocolClient;
  timeout?: ReturnType<typeof setTimeout>;
}

export class PostgresProtocolPoolConnection {
  private released = false;
  private activeQueries = 0;

  constructor(
    private readonly client: PostgresProtocolClient,
    private readonly releaseClient: (discard: boolean) => void,
  ) {}

  get isConnected(): boolean {
    return this.client.isConnected;
  }

  get readyStatus() {
    return this.client.readyStatus;
  }

  get isReleased(): boolean {
    return this.released;
  }

  async query(query: string, parameters?: readonly ClientParameter[]): Promise<readonly ClientQueryResult[]> {
    this.assertOpen();
    this.activeQueries += 1;
    try {
      return await this.client.query(query, parameters);
    } finally {
      this.activeQueries -= 1;
    }
  }

  async queryStream(
    query: string,
    onRow: (row: ClientQueryStreamRow) => void | Promise<void>,
    parameters?: readonly ClientParameter[],
  ): Promise<readonly ClientQuerySummary[]> {
    this.assertOpen();
    this.activeQueries += 1;
    try {
      return await this.client.queryStream(query, onRow, parameters);
    } finally {
      this.activeQueries -= 1;
    }
  }

  async copyFrom(
    query: string,
    source: ClientCopySource,
  ): Promise<ClientCopyResult> {
    this.assertOpen();
    this.activeQueries += 1;
    try {
      return await this.client.copyFrom(query, source);
    } finally {
      this.activeQueries -= 1;
    }
  }

  async copyTo(
    query: string,
    onData: (chunk: Buffer) => void | Promise<void>,
  ): Promise<ClientCopyResult> {
    this.assertOpen();
    this.activeQueries += 1;
    try {
      return await this.client.copyTo(query, onData);
    } finally {
      this.activeQueries -= 1;
    }
  }

  async cancel(): Promise<void> {
    this.assertOpen();
    await this.client.cancel();
  }

  release(error?: unknown): void {
    this.assertOpen();
    this.released = true;
    this.releaseClient(error !== undefined || this.activeQueries !== 0);
  }

  /** Return a borrowed connection once, including after an explicit release. */
  async [Symbol.asyncDispose](): Promise<void> {
    if (!this.released) this.release();
  }

  private assertOpen(): void {
    if (this.released) {
      throw new PostgresError('Pooled PostgreSQL connection has been released', { code: '08003' });
    }
  }
}

export class PostgresProtocolPool {
  private readonly clientOptions: PostgresProtocolClientOptions;
  private readonly max: number;
  private readonly idleTimeoutMs: number;
  private readonly acquireTimeoutMs: number;
  private readonly idleClients: IdleClient[] = [];
  private readonly busyClients = new Set<PostgresProtocolClient>();
  private readonly waiters: (PoolWaiter | undefined)[] = [];
  private waiterHead = 0;
  private readonly pendingWaiters = new Set<PoolWaiter>();
  private total = 0;
  private closed = false;
  private endPromise: Promise<void> | undefined;
  private resolveEnd: (() => void) | undefined;

  constructor(options: PostgresProtocolPoolOptions) {
    const {
      max = 10,
      idleTimeoutMs = 30_000,
      acquireTimeoutMs = 30_000,
      ...clientOptions
    } = options;
    if (!Number.isSafeInteger(max) || max < 1) {
      throw new RangeError('Pool max must be a positive safe integer');
    }
    validateTimeout(idleTimeoutMs, 'idleTimeoutMs');
    validateTimeout(acquireTimeoutMs, 'acquireTimeoutMs');
    this.clientOptions = clientOptions;
    this.max = max;
    this.idleTimeoutMs = idleTimeoutMs;
    this.acquireTimeoutMs = acquireTimeoutMs;
  }

  get totalCount(): number {
    return this.total;
  }

  get idleCount(): number {
    return this.idleClients.length;
  }

  get busyCount(): number {
    return this.busyClients.size;
  }

  get waitingCount(): number {
    return this.waiters.reduce((count, waiter) => count + (waiter?.active ? 1 : 0), 0);
  }

  async connect(): Promise<PostgresProtocolPoolConnection> {
    if (this.closed) {
      throw poolClosedError();
    }
    return new Promise((resolve, reject) => {
      const waiter: PoolWaiter = { active: true, resolve, reject };
      if (this.acquireTimeoutMs > 0) {
        waiter.timeout = setTimeout(() => {
          if (!this.finishWaiter(waiter)) {
            return;
          }
          waiter.startup?.abort();
          reject(new PostgresError('Timed out waiting for a PostgreSQL pool connection', { code: '08001' }));
          this.drainWaiters();
        }, this.acquireTimeoutMs);
        waiter.timeout.unref?.();
      }
      this.waiters.push(waiter);
      this.pendingWaiters.add(waiter);
      this.drainWaiters();
    });
  }

  async query(query: string, parameters?: readonly ClientParameter[]): Promise<readonly ClientQueryResult[]> {
    const captured = parameters === undefined ? undefined : captureParameters(parameters);
    const connection = await this.connect();
    try {
      return await connection.query(query, captured);
    } finally {
      connection.release();
    }
  }

  async queryStream(
    query: string,
    onRow: (row: ClientQueryStreamRow) => void | Promise<void>,
    parameters?: readonly ClientParameter[],
  ): Promise<readonly ClientQuerySummary[]> {
    const captured = parameters === undefined ? undefined : captureParameters(parameters);
    const connection = await this.connect();
    try {
      return await connection.queryStream(query, onRow, captured);
    } finally {
      if (!connection.isReleased) {
        connection.release();
      }
    }
  }

  async copyFrom(
    query: string,
    source: ClientCopySource,
  ): Promise<ClientCopyResult> {
    const captured = captureCopySource(source);
    const connection = await this.connect();
    try {
      return await connection.copyFrom(query, captured);
    } finally {
      if (!connection.isReleased) {
        connection.release();
      }
    }
  }

  async copyTo(
    query: string,
    onData: (chunk: Buffer) => void | Promise<void>,
  ): Promise<ClientCopyResult> {
    const connection = await this.connect();
    try {
      return await connection.copyTo(query, onData);
    } finally {
      if (!connection.isReleased) {
        connection.release();
      }
    }
  }

  async withConnection<T>(
    operation: (connection: PostgresProtocolPoolConnection) => T | Promise<T>,
  ): Promise<T> {
    const connection = await this.connect();
    try {
      return await operation(connection);
    } catch (cause) {
      if (!connection.isReleased) {
        connection.release(cause);
      }
      throw cause;
    } finally {
      if (!connection.isReleased) {
        connection.release();
      }
    }
  }

  [Symbol.asyncDispose](): Promise<void> {
    return this.end();
  }

  end(): Promise<void> {
    if (this.endPromise !== undefined) {
      return this.endPromise;
    }
    this.closed = true;
    this.endPromise = new Promise((resolve) => {
      this.resolveEnd = resolve;
    });
    for (const waiter of this.pendingWaiters) {
      if (this.finishWaiter(waiter)) {
        waiter.startup?.abort();
        waiter.reject(poolClosedError());
      }
    }
    this.waiters.length = 0;
    this.waiterHead = 0;
    const idleClients = this.idleClients.splice(0);
    for (const entry of idleClients) {
      clearTimeout(entry.timeout);
      void this.closeClient(entry.client).finally(() => {
        this.total -= 1;
        this.resolveEndIfClosed();
      });
    }
    this.resolveEndIfClosed();
    return this.endPromise;
  }

  private drainWaiters(): void {
    if (this.closed) {
      return;
    }
    while (this.waiterHead < this.waiters.length) {
      const waiter = this.waiters[this.waiterHead]!;
      if (!waiter.active) {
        this.advanceWaiter();
        continue;
      }
      if (this.idleClients.length === 0 && this.total >= this.max) {
        return;
      }
      const idle = this.idleClients.pop();
      if (idle !== undefined) {
        clearTimeout(idle.timeout);
        if (!idle.client.isConnected) {
          idle.client.destroy();
          this.total -= 1;
          continue;
        }
        this.advanceWaiter();
        this.assignWaiter(waiter, idle.client);
        continue;
      }
      this.advanceWaiter();
      this.total += 1;
      void this.openClient(waiter);
    }
  }

  // Avoid moving the entire queue on each checkout while the pool is saturated.
  private advanceWaiter(): void {
    this.waiters[this.waiterHead++] = undefined;
    if (this.waiterHead === this.waiters.length) {
      this.waiters.length = 0;
      this.waiterHead = 0;
    } else if (this.waiterHead >= 1024 && this.waiterHead * 2 >= this.waiters.length) {
      this.waiters.splice(0, this.waiterHead);
      this.waiterHead = 0;
    }
  }

  private async openClient(waiter: PoolWaiter): Promise<void> {
    waiter.startup = new AbortController();
    try {
      const client = await PostgresProtocolClient.connect(this.clientOptions, waiter.startup.signal);
      if (this.closed || !waiter.active) {
        await this.closeClient(client);
        this.total -= 1;
        this.resolveEndIfClosed();
        return;
      }
      this.assignWaiter(waiter, client);
    } catch (cause) {
      this.total -= 1;
      if (this.finishWaiter(waiter)) {
        waiter.reject(cause instanceof Error ? cause : new Error(String(cause)));
      }
    } finally {
      this.drainWaiters();
      this.resolveEndIfClosed();
    }
  }

  private assignWaiter(waiter: PoolWaiter, client: PostgresProtocolClient): void {
    this.finishWaiter(waiter);
    this.busyClients.add(client);
    waiter.resolve(new PostgresProtocolPoolConnection(client, (discard) => this.releaseClient(client, discard)));
  }

  private finishWaiter(waiter: PoolWaiter): boolean {
    if (!waiter.active) {
      return false;
    }
    waiter.active = false;
    this.pendingWaiters.delete(waiter);
    clearTimeout(waiter.timeout);
    return true;
  }

  private releaseClient(client: PostgresProtocolClient, discard: boolean): void {
    if (!this.busyClients.delete(client)) {
      return;
    }
    if (this.closed) {
      void this.closeClient(client).finally(() => {
        this.total -= 1;
        this.resolveEndIfClosed();
      });
      return;
    }
    if (discard || !client.isConnected || client.readyStatus !== 'I') {
      client.destroy();
      this.total -= 1;
      this.drainWaiters();
      return;
    }
    this.addIdleClient(client);
    this.drainWaiters();
  }

  private addIdleClient(client: PostgresProtocolClient): void {
    const entry: IdleClient = { client };
    if (this.idleTimeoutMs > 0) {
      entry.timeout = setTimeout(() => this.expireIdleClient(entry), this.idleTimeoutMs);
      entry.timeout.unref?.();
    }
    this.idleClients.push(entry);
  }

  private expireIdleClient(entry: IdleClient): void {
    const index = this.idleClients.indexOf(entry);
    if (index < 0) {
      return;
    }
    this.idleClients.splice(index, 1);
    entry.client.destroy();
    this.total -= 1;
    this.drainWaiters();
    this.resolveEndIfClosed();
  }

  private async closeClient(client: PostgresProtocolClient): Promise<void> {
    try {
      await client.close();
    } catch {
      client.destroy();
    }
  }

  private resolveEndIfClosed(): void {
    if (this.closed && this.total === 0) {
      this.resolveEnd?.();
      this.resolveEnd = undefined;
    }
  }
}

function validateTimeout(value: number, name: string): void {
  if (!Number.isSafeInteger(value) || value < 0 || value > 0x7fffffff) {
    throw new RangeError(name + ' must be between 0 and 2147483647 milliseconds');
  }
}

function poolClosedError(): PostgresError {
  return new PostgresError('PostgreSQL connection pool has ended', { code: '08003' });
}
