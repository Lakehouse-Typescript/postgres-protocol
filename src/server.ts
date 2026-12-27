import { createHmac, randomBytes, timingSafeEqual } from 'node:crypto';
import { createServer, type AddressInfo, type Server, type Socket } from 'node:net';
import { createSecureContext, type SecureContext } from 'node:tls';
import { debuglog } from 'node:util';
import { PostgresConnection } from './connection.js';
import { postgresSocketPath } from './protocol/socket-path.js';
import { validateProtocolOptions } from './protocol/validation.js';
import type { PostgresProtocolServerOptions, ScramVerifier, SessionContext } from './types.js';

const serverDebug = debuglog('postgres-protocol:server');

interface ActiveSession {
  readonly secretKey: number;
  readonly secretKeyBytes: Buffer;
  readonly cancel: () => void;
}

export class PostgresProtocolServer {
  private readonly server: Server;
  private readonly sockets = new Set<Socket>();
  private readonly connectionRuns = new Set<Promise<void>>();
  private readonly sessions = new Map<number, ActiveSession>();
  private readonly secureContext: SecureContext | undefined;
  private readonly fakeVerifierSecret: Buffer;
  private readonly maxConnections: number;
  private closed = false;
  private listenPromise: Promise<AddressInfo | string | null> | undefined;
  private closePromise: Promise<void> | undefined;

  constructor(private readonly options: PostgresProtocolServerOptions) {
    validateOptions(options);
    this.secureContext = options.tls === undefined ? undefined : createSecureContext(options.tls);
    this.fakeVerifierSecret = randomBytes(32);
    this.maxConnections = options.maxConnections ?? 100;
    this.server = createServer((socket) => this.accept(socket));
  }

  address(): AddressInfo | string | null {
    return this.server.address();
  }

  listen(): Promise<AddressInfo | string | null> {
    if (this.closed) {
      return Promise.reject(new Error('Server has been closed'));
    }
    if (this.server.listening) {
      return Promise.resolve(this.server.address());
    }
    if (this.listenPromise !== undefined) {
      return this.listenPromise;
    }
    this.listenPromise = new Promise((resolve, reject) => {
      const onError = (error: Error): void => {
        this.server.off('listening', onListening);
        this.listenPromise = undefined;
        reject(error);
      };
      const onListening = (): void => {
        this.server.off('error', onError);
        this.listenPromise = undefined;
        serverDebug('listening on %j', this.server.address());
        resolve(this.server.address());
      };
      this.server.once('error', onError);
      this.server.once('listening', onListening);
      this.server.listen(getListenOptions(this.options));
    });
    return this.listenPromise;
  }

  /** Calls `close()` at the end of an `await using` scope. */
  [Symbol.asyncDispose](): Promise<void> {
    return this.close();
  }

  async close(): Promise<void> {
    if (this.closePromise !== undefined) {
      await this.closePromise;
      return;
    }
    if (this.closed) {
      return;
    }
    this.closed = true;
    this.closePromise = this.closeServer();
    await this.closePromise;
  }

  private async closeServer(): Promise<void> {
    await this.listenPromise?.catch(() => null);
    let serverClosed: Promise<void> | undefined;
    if (this.server.listening) {
      serverClosed = new Promise<void>((resolve, reject) => {
        this.server.close((error) => {
          if (error !== undefined) {
            reject(error);
          } else {
            resolve();
          }
        });
      });
    }
    for (const socket of this.sockets) {
      socket.destroy();
    }
    this.sessions.clear();
    try {
      await serverClosed;
    } finally {
      await Promise.allSettled(Array.from(this.connectionRuns));
    }
  }

  private accept(socket: Socket): void {
    if (this.closed) {
      socket.destroy();
      return;
    }
    if (this.maxConnections !== 0 && this.sockets.size >= this.maxConnections) {
      socket.destroy();
      return;
    }
    this.sockets.add(socket);
    socket.once('close', () => this.sockets.delete(socket));
    const connection = new PostgresConnection(socket, this.options, this.secureContext, {
      fakeVerifier: (username) => createFakeVerifier(this.fakeVerifierSecret, username),
      registerSession: (context, secretKeyBytes, cancel) => this.registerSession(context, secretKeyBytes, cancel),
      unregisterSession: (context) => this.unregisterSession(context),
      reportError: (error, context) => this.reportError(error, context),
      cancelRequest: (processId, secretKey) => this.cancelRequest(processId, secretKey),
    });
    let connectionRun: Promise<void>;
    connectionRun = Promise.resolve().then(() => connection.run()).catch((cause: unknown) => {
      this.reportError(cause instanceof Error ? cause : new Error(String(cause)));
      socket.destroy();
    }).finally(() => this.connectionRuns.delete(connectionRun));
    this.connectionRuns.add(connectionRun);
  }

  private registerSession(context: SessionContext, secretKey: Buffer, cancel: () => void): void {
    if (this.sessions.has(context.processId)) {
      throw new Error('Generated PostgreSQL backend process ID is already active');
    }
    const secretKeyBytes = Buffer.from(secretKey);
    this.sessions.set(context.processId, { secretKey: context.secretKey, secretKeyBytes, cancel });
  }

  private unregisterSession(context: SessionContext): void {
    const session = this.sessions.get(context.processId);
    if (session?.secretKey === context.secretKey) {
      this.sessions.delete(context.processId);
    }
  }

  private cancelRequest(processId: number, secretKey: Buffer): void {
    const session = this.sessions.get(processId);
    if (session !== undefined && secretKey.length === session.secretKeyBytes.length && timingSafeEqual(session.secretKeyBytes, secretKey)) {
      session.cancel();
      serverDebug('cancel request for process %d', processId);
    }
  }

  private reportError(error: Error, context?: SessionContext): void {
    try {
      this.options.onError?.(error, context);
    } catch (callbackError) {
      serverDebug('onError callback failed: %s', callbackError instanceof Error ? callbackError.message : String(callbackError));
    }
  }
}

export function createPostgresProtocolServer(options: PostgresProtocolServerOptions): PostgresProtocolServer {
  return new PostgresProtocolServer(options);
}

function validateOptions(options: PostgresProtocolServerOptions): void {
  validateProtocolOptions(options, 'Server');
  if (options.socketPath !== undefined && (options.host !== undefined || options.port !== undefined)) {
    throw new TypeError('socketPath cannot be combined with host or port');
  }
  if (options.requireTls === true && options.tls === undefined) {
    throw new TypeError('TLS is required when requireTls is enabled');
  }
  if (options.maxConnections !== undefined && (!Number.isSafeInteger(options.maxConnections) || options.maxConnections < 0)) {
    throw new RangeError('maxConnections must be a non-negative safe integer');
  }
  if (options.authenticationTimeoutMs !== undefined && (!Number.isFinite(options.authenticationTimeoutMs) || options.authenticationTimeoutMs < 0 || options.authenticationTimeoutMs > 0x7fffffff)) {
    throw new RangeError('authenticationTimeoutMs must be between 0 and 2147483647 milliseconds');
  }
}

function createFakeVerifier(secret: Buffer, username: string): ScramVerifier {
  const derive = (purpose: string): Buffer => createHmac('sha256', secret)
    .update(purpose)
    .update('\0')
    .update(username)
    .digest();
  return {
    salt: derive('salt').subarray(0, 16),
    iterations: 4096,
    storedKey: derive('stored-key'),
    serverKey: derive('server-key'),
  };
}

function getListenOptions(options: PostgresProtocolServerOptions): { path: string } | { port: number; host: string } {
  if (options.socketPath !== undefined) {
    return { path: options.socketPath };
  }
  const host = options.host ?? '127.0.0.1';
  const port = options.port ?? 5432;
  const path = postgresSocketPath(host, port);
  return path === undefined ? { port, host } : { path };
}
