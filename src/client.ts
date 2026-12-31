import { randomUUID } from 'node:crypto';
import { setImmediate } from 'node:timers/promises';
import { once } from 'node:events';
import { createConnection, isIP, type Socket } from 'node:net';
import { connect as connectTls, TLSSocket } from 'node:tls';
import type { Duplex } from 'node:stream';
import { PostgresError, PostgresProtocolError } from './errors.js';
import { captureParameters, type CapturedParameter } from './client-parameters.js';
import { getPostgresTextCodec, type PostgresTextCodec } from './text-encoding.js';
import { ScramClientExchange } from './scram.js';
import { tlsServerEndPoint } from './tls-channel-binding.js';
import { negotiateGssEncryption } from './gss-transport.js';
import { createMd5Verifier, md5ChallengeResponse } from './password-auth.js';
import { type OAuthDiscovery, oauthInitialResponse, readOAuthDiscovery, validateBearerToken } from './oauth.js';
import { BufferReader, BufferWriter, encodeBackendMessage } from './protocol/codec.js';
import { decodeFunctionResponse, encodeFunctionCall } from './protocol/function-call.js';
import { decodeErrorResponse } from './protocol/messages.js';
import { SocketReader } from './protocol/socket-reader.js';
import { isSocketDirectory, postgresSocketPath } from './protocol/socket-path.js';
import { writeStream } from './protocol/socket-writer.js';
import { captureCopySource } from './client-copy.js';
import { validateProtocolOptions } from './protocol/validation.js';
import { PgOutputReplicationStream } from './output/pgoutput-stream.js';
import { buildStartLogicalReplicationCommand, buildStartPhysicalReplicationCommand } from './replication/commands.js';
import { PostgresReplicationStream, type ReplicationTransport } from './replication/stream.js';
import type {
  BoundParameter,
  ClientFieldValue,
  ClientCopyChunk,
  ClientCopyResponse,
  ClientCopyResult,
  ClientCopySource,
  ClientParameter,
  ClientQueryResult,
  ClientQueryStreamRow,
  ClientQuerySummary,
  ClientResultColumn,
  FunctionCallParameter,
  GssSecurityContext,
  HotStandbyFeedback,
  StartLogicalReplicationOptions,
  StartPhysicalReplicationOptions,
  StandbyStatusUpdate,
  PostgresProtocolClientOptions,
  PostgresProtocolVersion,
  PostgresPreparedStatementOptions,
  TransactionStatus,
  WireFormat,
} from './types.js';

const sslRequestCode = 80877103;
const gssEncRequestCode = 80877104;
const cancelRequestCode = 80877102;
const protocolVersionMajor = 0x00030000;

class OAuthDiscoveryError extends Error {
  constructor(readonly discovery: OAuthDiscovery) {
    super('OAuth discovery requires a bearer token');
  }
}

class GssNegotiationFailure extends Error {
  constructor(readonly reason: unknown) {
    super('GSS encryption negotiation failed');
  }
}

interface BackendMessage {
  readonly type: string;
  readonly body: Buffer;
  readonly encoding: PostgresTextCodec;
}

interface MutableQueryResult {
  columns: ClientResultColumn[];
  rows: ClientFieldValue[][];
  commandTag?: string;
  rowCount?: number;
}

interface MutableQuerySummary {
  columns: readonly ClientResultColumn[];
  commandTag?: string;
  rowCount?: number;
}

interface ClientCancelKey {
  readonly processId: number;
  readonly secretKey: Buffer;
}

interface ConnectionAttempt {
  readonly signal: AbortSignal;
  current?: Socket | PostgresProtocolClient;
}

interface QueuedBackendMessage {
  readonly message: BackendMessage;
  readonly size: number;
}

interface BackendMessageWaiter {
  readonly resolve: (message: BackendMessage) => void;
  readonly reject: (error: Error) => void;
}

class BackendMessageQueue {
  private readonly messages: (QueuedBackendMessage | undefined)[] = [];
  private messageHead = 0;
  private readonly readers: BackendMessageWaiter[] = [];
  private readonly capacityWaiters: (() => void)[] = [];
  private bufferedBytes = 0;
  private failure: Error | undefined;

  constructor(private readonly maxBufferedBytes: number) {}

  private get messageCount(): number {
    return this.messages.length - this.messageHead;
  }

  async push(message: BackendMessage): Promise<void> {
    const size = message.body.length + 5;
    for (;;) {
      if (this.failure !== undefined) {
        throw this.failure;
      }
      const reader = this.readers.shift();
      if (reader !== undefined) {
        reader.resolve(message);
        return;
      }
      if (this.messageCount === 0 || this.bufferedBytes + size <= this.maxBufferedBytes) {
        this.messages.push({ message, size });
        this.bufferedBytes += size;
        return;
      }
      await new Promise<void>((resolve) => this.capacityWaiters.push(resolve));
    }
  }

  read(): Promise<BackendMessage> {
    const queued = this.messages[this.messageHead];
    if (queued !== undefined) {
      this.messages[this.messageHead++] = undefined;
      if (this.messageHead === this.messages.length) {
        this.messages.length = 0;
        this.messageHead = 0;
      } else if (this.messageHead >= 1024 && this.messageHead * 2 >= this.messages.length) {
        this.messages.splice(0, this.messageHead);
        this.messageHead = 0;
      }
      this.bufferedBytes -= queued.size;
      for (const wake of this.capacityWaiters.splice(0)) {
        wake();
      }
      return Promise.resolve(queued.message);
    }
    if (this.failure !== undefined) {
      return Promise.reject(this.failure);
    }
    return new Promise<BackendMessage>((resolve, reject) => this.readers.push({ resolve, reject }));
  }

  close(error: Error, discardQueued = false): void {
    this.failure ??= error;
    if (discardQueued) {
      this.messages.length = 0;
      this.messageHead = 0;
      this.bufferedBytes = 0;
    }
    if (this.messageCount === 0) {
      for (const reader of this.readers.splice(0)) {
        reader.reject(this.failure);
      }
    }
    for (const wake of this.capacityWaiters.splice(0)) {
      wake();
    }
  }
}

export class PostgresProtocolClient {
  private textCodec: PostgresTextCodec;
  private stream: Duplex;
  private reader: SocketReader;
  private readonly maxMessageBytes: number;
  private readonly maxBufferedBytes: number;
  private readonly backendMessages: BackendMessageQueue;
  private readonly serverParameters = new Map<string, string>();
  private transactionStatus: TransactionStatus = 'I';
  private cancelKey: ClientCancelKey | undefined;
  private negotiatedProtocolMinor = 0;
  private unsupportedOptions: readonly string[] = Object.freeze([]);
  private scramExchange: ScramClientExchange | undefined;
  private scramServerVerified = false;
  private scramChannelBound = false;
  private oauthStarted = false;
  private oauthDiscovery: OAuthDiscovery | undefined;
  private gssContext: GssSecurityContext | undefined;
  private gssComplete = false;
  private connected = false;
  private closing = false;
  private destroyed = false;
  private replicationActive = false;
  private preparedStatementCounter = 0;
  private queryQueue: Promise<void> = Promise.resolve();
  private closePromise: Promise<void> | undefined;
  private backendMessagePumpStarted = false;

  private constructor(
    private readonly socket: Socket,
    private readonly options: PostgresProtocolClientOptions,
    private readonly oauthToken?: string,
  ) {
    this.textCodec = getPostgresTextCodec(options.clientEncoding ?? 'UTF8');
    this.stream = socket;
    this.maxMessageBytes = options.maxMessageBytes ?? 64 * 1024 * 1024;
    this.maxBufferedBytes = options.maxBufferedBytes ?? Math.max(this.maxMessageBytes + 64 * 1024, 1024 * 1024);
    this.backendMessages = new BackendMessageQueue(this.maxBufferedBytes);
    this.reader = new SocketReader(socket, this.maxBufferedBytes);
    socket.once('close', () => {
      if (this.destroyed) {
        return;
      }
      this.destroyed = true;
      this.closing = true;
      this.connected = false;
      this.replicationActive = false;
      this.backendMessages.close(new PostgresError('PostgreSQL server closed the connection', { code: '08003' }));
      this.reader.detach();
    });
  }

  /** The optional signal cancels startup only. It never closes a connected client. */
  static async connect(options: PostgresProtocolClientOptions, signal?: AbortSignal): Promise<PostgresProtocolClient> {
    validateOptions(options);
    if (signal === undefined) {
      return this.connectWithRetry(options);
    }
    signal.throwIfAborted();
    const attempt: ConnectionAttempt = { signal };
    // Close the active transport and stop waiting even if a startup callback is still pending.
    return new Promise((resolve, reject) => {
      const onAbort = () => {
        attempt.current?.destroy();
        reject(signal.reason);
      };
      signal.addEventListener('abort', onAbort, { once: true });
      this.connectWithRetry(options, attempt)
        .finally(() => signal.removeEventListener('abort', onAbort))
        .then(resolve, reject);
    });
  }

  private static async connectWithRetry(
    options: PostgresProtocolClientOptions, attempt?: ConnectionAttempt,
  ): Promise<PostgresProtocolClient> {
    try {
      return await this.connectOnce(options, attempt);
    } catch (cause) {
      if (!(cause instanceof OAuthDiscoveryError) || options.oauth === undefined) {
        throw cause;
      }
      attempt?.signal.throwIfAborted();
      const token = await options.oauth.getToken({ user: options.user, ...cause.discovery });
      if (token === null) {
        throw new PostgresError('OAuth provider did not return a bearer token', { code: '28000', severity: 'FATAL' });
      }
      validateBearerToken(token);
      return this.connectOnce(options, attempt, token);
    }
  }

  private static async connectOnce(
    options: PostgresProtocolClientOptions, attempt?: ConnectionAttempt, oauthToken?: string,
  ): Promise<PostgresProtocolClient> {
    const client = await this.openTransport(options, attempt, oauthToken);
    try {
      try {
        await client.initializeStartup();
      } finally {
        await client.gssContext?.dispose?.();
        client.gssContext = undefined;
      }
      client.socket.setTimeout(0);
      return client;
    } catch (cause) {
      client.destroy();
      throw cause;
    }
  }

  private static async openTransport(
    options: PostgresProtocolClientOptions, attempt?: ConnectionAttempt, oauthToken?: string, skipGss = false,
  ): Promise<PostgresProtocolClient> {
    attempt?.signal.throwIfAborted();
    const socket = createClientSocket(options);
    if (attempt) {
      attempt.current = socket;
    }
    socket.setNoDelay(true);
    const timeout = options.connectionTimeoutMs ?? 10_000;
    if (timeout > 0) {
      socket.setTimeout(timeout, () => socket.destroy(new Error('PostgreSQL connection timed out')));
    }
    try {
      await once(socket, 'connect', { signal: attempt?.signal });
      const client = new PostgresProtocolClient(socket, options, oauthToken);
      if (attempt) {
        attempt.current = client;
      }
      try {
        let encrypted = false;
        if (!skipGss) {
          try {
            encrypted = await client.negotiateGss();
          } catch (cause) {
            if (!(cause instanceof GssNegotiationFailure)) throw cause;
            if (options.gssEncryption?.mode !== 'prefer') throw cause.reason;
            client.destroy();
            return await this.openTransport(options, attempt, oauthToken, true);
          }
        }
        if (!encrypted) await client.negotiateTls();
        return client;
      } catch (cause) {
        client.destroy();
        throw cause;
      }
    } catch (cause) {
      socket.destroy();
      throw cause;
    }
  }

  get isConnected(): boolean {
    return this.connected && !this.destroyed && !this.socket.destroyed && !this.stream.destroyed;
  }

  get isSecure(): boolean {
    return this.stream !== this.socket;
  }

  get readyStatus(): TransactionStatus {
    return this.transactionStatus;
  }

  get protocolVersion(): PostgresProtocolVersion {
    return this.negotiatedProtocolMinor === 2 ? '3.2' : '3.0';
  }

  get unsupportedProtocolOptions(): readonly string[] {
    return this.unsupportedOptions;
  }

  get parameters(): ReadonlyMap<string, string> {
    return new Map(this.serverParameters);
  }

  get clientEncoding(): string {
    return this.textCodec.name;
  }

  private get wireCodec(): PostgresTextCodec {
    if (this.textCodec.name !== 'SQL_ASCII') return this.textCodec;
    return getPostgresTextCodec(this.serverParameters.get('server_encoding') ?? 'UTF8');
  }

  async query(query: string, parameters?: readonly ClientParameter[]): Promise<readonly ClientQueryResult[]> {
    if (!this.isConnected) {
      throw new PostgresError('PostgreSQL client is not connected', { code: '08003' });
    }
    const captured = parameters === undefined ? undefined : captureParameters(parameters);
    return this.enqueue(async () => {
      if (!this.isConnected) {
        throw new PostgresError('PostgreSQL client is not connected', { code: '08003' });
      }
      if (this.replicationActive) {
        throw new PostgresError('A replication stream is active on this connection', { code: '55000' });
      }
      if (this.options.replication !== undefined && captured !== undefined) {
        throw new PostgresError('Replication connections only support the simple-query protocol', { code: '0A000' });
      }
      if (captured !== undefined) {
        await this.sendExtendedQuery(query, captured);
      } else {
        await this.send(encodeBackendMessage('Q', new BufferWriter(this.wireCodec).writeCString(query).toBuffer()));
      }
      try {
        return await this.readQueryResults();
      } catch (cause) {
        if (!(cause instanceof PostgresError) || cause.severity === 'FATAL') {
          this.destroy();
        }
        throw cause;
      }
    });
  }

  async callFunction(
    functionOid: number,
    parameters: readonly FunctionCallParameter[] = [],
    resultFormat: WireFormat = 1,
  ): Promise<Buffer | null> {
    const message = encodeFunctionCall({ functionOid, parameters, resultFormat });
    return this.enqueue(async () => {
      if (!this.isConnected) throw new PostgresError('PostgreSQL client is not connected', { code: '08003' });
      if (this.replicationActive || this.options.replication !== undefined) {
        throw new PostgresError('Function calls are unavailable on a replication connection', { code: '0A000' });
      }
      await this.send(message);
      let result: Buffer | null | undefined;
      let error: PostgresError | undefined;
      try {
        for (;;) {
          const response = await this.readBackendMessage();
          if (response.type === 'V' && result === undefined && error === undefined) {
            result = decodeFunctionResponse(response.body);
          } else if (response.type === 'E') {
            error ??= decodeErrorResponse(response.body, response.encoding);
          } else if (response.type === 'Z') {
            this.readReadyStatus(response.body);
            if (error !== undefined) throw error;
            if (result === undefined) throw new PostgresProtocolError('Function call returned no result');
            return result;
          } else {
            throw new PostgresProtocolError('Unexpected function call response: ' + response.type);
          }
        }
      } catch (cause) {
        if (!(cause instanceof PostgresError) || cause.severity === 'FATAL') this.destroy();
        throw cause;
      }
    });
  }

  async prepare(
    query: string,
    options: PostgresPreparedStatementOptions = {},
  ): Promise<PostgresPreparedStatement> {
    if (!this.isConnected) {
      throw new PostgresError('PostgreSQL client is not connected', { code: '08003' });
    }
    if (this.options.replication !== undefined) {
      throw new PostgresError('Prepared statements are not available on a replication connection', { code: '0A000' });
    }
    const requestedFormats = options.resultFormats ?? [];
    if (requestedFormats.length > 0xffff) {
      throw new PostgresError('Too many result formats', { code: '54000' });
    }
    const resultFormats = [...requestedFormats];
    for (const format of resultFormats) {
      if (format !== 0 && format !== 1) {
        throw new TypeError('Result format must be text (0) or binary (1)');
      }
    }
    const declaredTypes = options.parameterTypes ?? [];
    if (declaredTypes.length > 0xffff) {
      throw new PostgresError('Too many query parameters', { code: '54000' });
    }
    const parameterTypes = [...declaredTypes];
    for (const typeOid of parameterTypes) {
      if (!Number.isSafeInteger(typeOid) || typeOid < 0 || typeOid > 0xffff_ffff) {
        throw new RangeError('Prepared statement parameter type OIDs must be unsigned 32-bit integers');
      }
    }
    const name = options.name ?? 'pp_' + String(this.preparedStatementCounter++) + '_' + randomUUID().replace(/-/g, '');
    if (name.length === 0 || name.includes('\0')) {
      throw new TypeError('Prepared statement names must be non-empty and contain no zero byte');
    }
    const syncMessage = encodeBackendMessage('S');
    return this.enqueue(async () => {
      if (!this.isConnected) {
        throw new PostgresError('PostgreSQL client is not connected', { code: '08003' });
      }
      if (this.replicationActive) {
        throw new PostgresError('A replication stream is active on this connection', { code: '55000' });
      }
      const parseWriter = new BufferWriter(this.wireCodec).writeCString(name).writeCString(query).writeUInt16(parameterTypes.length);
      for (const typeOid of parameterTypes) parseWriter.writeUInt32(typeOid);
      // Parse can specify only a prefix of the types, or leave individual OIDs for the server to infer.
      const describe = new BufferWriter(this.wireCodec).writeBytes(Buffer.from('S')).writeCString(name);
      await this.send(Buffer.concat([
        encodeBackendMessage('P', parseWriter.toBuffer()), encodeBackendMessage('D', describe.toBuffer()), syncMessage,
      ]));
      const statementTypes = await this.readPreparedStatementReady();
      return new PostgresPreparedStatement(
        name,
        query,
        statementTypes,
        (parameters) => {
          const captured = captureParameters(parameters);
          validatePreparedParameters(captured, statementTypes);
          return this.executePreparedStatement(name, captured, resultFormats);
        },
        () => this.closePreparedStatement(name),
      );
    });
  }

  async queryStream(
    query: string,
    onRow: (row: ClientQueryStreamRow) => void | Promise<void>,
    parameters?: readonly ClientParameter[],
  ): Promise<readonly ClientQuerySummary[]> {
    if (typeof onRow !== 'function') {
      throw new TypeError('Query row streaming requires an onRow callback');
    }
    if (!this.isConnected) {
      throw new PostgresError('PostgreSQL client is not connected', { code: '08003' });
    }
    const captured = parameters === undefined ? undefined : captureParameters(parameters);
    return this.enqueue(async () => {
      if (!this.isConnected) {
        throw new PostgresError('PostgreSQL client is not connected', { code: '08003' });
      }
      if (this.replicationActive) {
        throw new PostgresError('A replication stream is active on this connection', { code: '55000' });
      }
      if (this.options.replication !== undefined && captured !== undefined) {
        throw new PostgresError('Replication connections only support the simple-query protocol', { code: '0A000' });
      }

      if (captured === undefined) {
        await this.send(encodeBackendMessage('Q', new BufferWriter(this.wireCodec).writeCString(query).toBuffer()));
      } else {
        await this.sendExtendedQuery(query, captured);
      }

      const results: MutableQuerySummary[] = [];
      let current: MutableQuerySummary | undefined;
      let queryError: PostgresError | undefined;
      let readyForQueryReceived = false;
      try {
        for (;;) {
          const message = await this.readBackendMessage();
          switch (message.type) {
            case 'T':
              if (current !== undefined) {
                throw new PostgresProtocolError('Received RowDescription before the previous command completed');
              }
              current = { columns: Object.freeze(readRowDescription(message.body, message.encoding)) };
              results.push(current);
              break;
            case 'D': {
              if (current === undefined) {
                throw new PostgresProtocolError('Received DataRow without a RowDescription');
              }
              const row = Object.freeze(readDataRow(message.body, current.columns, message.encoding));
              try {
                await onRow(Object.freeze({
                  resultIndex: results.length - 1,
                  columns: current.columns,
                  row,
                }));
              } catch (cause) {
                this.destroy();
                throw cause;
              }
              break;
            }
            case 'C': {
              const commandTag = readCommandTag(message.body, message.encoding);
              current ??= { columns: [] };
              current.commandTag = commandTag;
              const rowCount = commandRowCount(commandTag);
              if (rowCount !== undefined) {
                current.rowCount = rowCount;
              }
              if (!results.includes(current)) {
                results.push(current);
              }
              current = undefined;
              break;
            }
            case 'I':
              assertEmpty(message.body);
              results.push({ columns: [] });
              break;
            case 'E':
              queryError ??= decodeErrorResponse(message.body, message.encoding);
              current = undefined;
              break;
            case 'Z':
              this.readReadyStatus(message.body);
              readyForQueryReceived = true;
              if (queryError?.severity === 'FATAL') {
                this.destroy();
              }
              if (queryError !== undefined) {
                throw queryError;
              }
              return results.map((result) => Object.freeze({
                ...result,
                columns: result.columns,
              }));
            case '1':
            case '2':
            case '3':
            case 'n':
            case 't':
              break;
            case 's':
              throw new PostgresProtocolError('Unexpected suspended portal in an unlimited query');
            case 'G':
            case 'H':
            case 'W':
              throw new PostgresError('COPY and replication streams require their dedicated APIs', { code: '0A000' });
            default:
              throw new PostgresProtocolError('Unexpected server message during query: ' + message.type);
          }
        }
      } catch (cause) {
        if (!readyForQueryReceived) {
          this.destroy();
        }
        throw cause;
      }
    });
  }

  async copyFrom(
    query: string,
    source: ClientCopySource,
  ): Promise<ClientCopyResult> {
    this.assertCopyAvailable();
    const captured = captureCopySource(source);
    return this.enqueue(async () => {
      this.assertCopyAvailable();
      let readyForQueryReceived = false;
      let copyResponse: ClientCopyResponse | undefined;
      let commandTag: string | undefined;
      let queryError: PostgresError | undefined;
      let sending: Promise<{ readonly cause: unknown } | undefined> | undefined;
      const copyController = new AbortController();
      const queryMessage = encodeBackendMessage('Q', new BufferWriter(this.wireCodec).writeCString(query).toBuffer());
      try {
        await this.send(queryMessage);
        for (;;) {
          const message = await this.readBackendMessage();
          switch (message.type) {
            case 'G':
              if (copyResponse !== undefined) {
                throw new PostgresProtocolError('Received multiple CopyInResponse messages');
              }
              copyResponse = readCopyResponse(message.body);
              sending = this.sendCopyInput(captured, copyController.signal);
              void sending.catch(() => this.destroy());
              break;
            case 'C':
              commandTag = readCommandTag(message.body, message.encoding);
              break;
            case 'E':
              queryError ??= decodeErrorResponse(message.body, message.encoding);
              copyController.abort();
              break;
            case 'I':
              assertEmpty(message.body);
              break;
            case 'Z':
              this.readReadyStatus(message.body);
              readyForQueryReceived = true;
              if (queryError?.severity === 'FATAL') {
                this.destroy();
              }
              copyController.abort();
              const sourceFailure = await sending;
              if (sourceFailure !== undefined) {
                throw sourceFailure.cause;
              }
              if (queryError !== undefined) {
                throw queryError;
              }
              return copyResult(copyResponse, commandTag);
            case 'W':
              throw new PostgresError('COPY BOTH is reserved for streaming replication', { code: '0A000' });
            default:
              throw new PostgresProtocolError('Unexpected server message during COPY FROM: ' + message.type);
          }
        }
      } catch (cause) {
        if (!readyForQueryReceived) {
          this.destroy();
        }
        throw cause;
      } finally {
        copyController.abort();
      }
    });
  }

  async copyTo(
    query: string,
    onData: (chunk: Buffer) => void | Promise<void>,
  ): Promise<ClientCopyResult> {
    if (typeof onData !== 'function') {
      throw new TypeError('COPY output requires an onData callback');
    }
    this.assertCopyAvailable();
    return this.enqueue(async () => {
      this.assertCopyAvailable();
      let readyForQueryReceived = false;
      let copyResponse: ClientCopyResponse | undefined;
      let copyDoneReceived = false;
      let commandTag: string | undefined;
      let queryError: PostgresError | undefined;
      const queryMessage = encodeBackendMessage('Q', new BufferWriter(this.wireCodec).writeCString(query).toBuffer());
      try {
        await this.send(queryMessage);
        for (;;) {
          const message = await this.readBackendMessage();
          switch (message.type) {
            case 'H':
              if (copyResponse !== undefined) {
                throw new PostgresProtocolError('Received multiple CopyOutResponse messages');
              }
              copyResponse = readCopyResponse(message.body);
              break;
            case 'd':
              if (copyResponse === undefined || copyDoneReceived) {
                throw new PostgresProtocolError('Received CopyData outside the COPY OUT data stream');
              }
              try {
                await onData(message.body);
              } catch (cause) {
                this.destroy();
                throw cause;
              }
              break;
            case 'c':
              assertEmpty(message.body);
              if (copyResponse === undefined || copyDoneReceived) {
                throw new PostgresProtocolError('Received CopyDone outside the COPY OUT data stream');
              }
              copyDoneReceived = true;
              break;
            case 'C':
              commandTag = readCommandTag(message.body, message.encoding);
              break;
            case 'E':
              queryError ??= decodeErrorResponse(message.body, message.encoding);
              break;
            case 'I':
              assertEmpty(message.body);
              break;
            case 'Z':
              this.readReadyStatus(message.body);
              readyForQueryReceived = true;
              if (queryError?.severity === 'FATAL') {
                this.destroy();
              }
              if (queryError !== undefined) {
                throw queryError;
              }
              if (!copyDoneReceived) {
                throw new PostgresProtocolError('COPY OUT ended before CopyDone');
              }
              return copyResult(copyResponse, commandTag);
            case 'W':
              throw new PostgresError('COPY BOTH is reserved for streaming replication', { code: '0A000' });
            default:
              throw new PostgresProtocolError('Unexpected server message during COPY TO: ' + message.type);
          }
        }
      } catch (cause) {
        if (!readyForQueryReceived) {
          this.destroy();
        }
        throw cause;
      }
    });
  }

  async startLogicalReplication(options: StartLogicalReplicationOptions): Promise<PostgresReplicationStream> {
    if (this.options.replication !== 'database') {
      throw new PostgresError('Logical replication requires replication: "database" when connecting', { code: '08004' });
    }
    return this.startReplicationCommand(buildStartLogicalReplicationCommand(options));
  }

  async startPgOutputReplication(options: StartLogicalReplicationOptions): Promise<PgOutputReplicationStream> {
    if (this.options.replication !== 'database') {
      throw new PostgresError('Logical replication requires replication: "database" when connecting', { code: '08004' });
    }
    const replication = await this.startReplicationCommand(buildStartLogicalReplicationCommand(options));
    return new PgOutputReplicationStream(replication, options, this.wireCodec.name);
  }

  async startPhysicalReplication(options: StartPhysicalReplicationOptions): Promise<PostgresReplicationStream> {
    if (this.options.replication !== 'physical') {
      throw new PostgresError('Physical replication requires replication: "physical" when connecting', { code: '08004' });
    }
    return this.startReplicationCommand(buildStartPhysicalReplicationCommand(options));
  }

  async cancel(): Promise<void> {
    const key = this.cancelKey;
    if (key === undefined) {
      throw new PostgresError('The server has not supplied a cancellation key', { code: '08003' });
    }
    let connection: PostgresProtocolClient | undefined;
    try {
      connection = await PostgresProtocolClient.openTransport(this.options);
      const packet = Buffer.allocUnsafe(12 + key.secretKey.length);
      packet.writeInt32BE(packet.length, 0);
      packet.writeInt32BE(cancelRequestCode, 4);
      packet.writeUInt32BE(key.processId, 8);
      key.secretKey.copy(packet, 12);
      await connection.send(packet);
      connection.socket.setTimeout(0);
      connection.stream.once('error', () => undefined);
      connection.reader.detach();
      connection.stream.end();
    } catch (cause) {
      connection?.destroy();
      throw cause;
    }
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
    if (this.destroyed) {
      return;
    }
    this.closing = true;
    const operation = this.queryQueue.then(async () => {
      if (this.replicationActive) {
        this.destroy();
        return;
      }
      if (this.connected && !this.socket.destroyed && !this.stream.destroyed) {
        await this.send(encodeBackendMessage('X'));
      }
      this.destroyed = true;
      this.connected = false;
      this.replicationActive = false;
      this.stream.once('error', () => undefined);
      if (this.stream !== this.socket) {
        this.socket.once('error', () => undefined);
      }
      this.backendMessages.close(new PostgresError('PostgreSQL client is closing', { code: '08003' }), true);
      this.reader.detach();
      this.stream.end();
    });
    this.closePromise = operation;
    this.queryQueue = operation.then(() => undefined, () => undefined);
    await operation;
  }

  destroy(): void {
    if (this.destroyed) {
      return;
    }
    this.disconnect(new PostgresError('PostgreSQL connection was destroyed', { code: '08003' }), false);
  }

  private disconnect(error: Error, preserveQueuedMessages: boolean): void {
    if (this.destroyed) {
      this.backendMessages.close(error, !preserveQueuedMessages);
      return;
    }
    this.destroyed = true;
    this.closing = true;
    this.connected = false;
    this.replicationActive = false;
    this.backendMessages.close(error, !preserveQueuedMessages);
    this.stream.once('error', () => undefined);
    if (this.stream !== this.socket) {
      this.socket.once('error', () => undefined);
    }
    this.reader.detach();
    this.stream.destroy();
    if (!this.socket.destroyed) {
      this.socket.destroy();
    }
  }

  private async initializeStartup(): Promise<void> {
    await this.sendStartupMessage();
    let authenticationComplete = false;
    let authenticationStarted = false;
    let negotiationReceived = false;
    for (;;) {
      const message = await this.readBackendMessageFromSocket();
      switch (message.type) {
        case 'R':
          authenticationStarted = true;
          authenticationComplete = await this.handleAuthentication(message.body) || authenticationComplete;
          break;
        case 'S':
          this.readParameterStatus(message.body);
          break;
        case 'K':
          this.readBackendKey(message.body);
          break;
        case 'v':
          if (authenticationStarted || negotiationReceived) {
            throw new PostgresProtocolError('Unexpected PostgreSQL protocol negotiation');
          }
          this.readProtocolNegotiation(message.body);
          negotiationReceived = true;
          break;
        case 'N':
          this.options.onNotice?.(decodeErrorResponse(message.body, message.encoding));
          break;
        case 'E':
          if (this.oauthDiscovery !== undefined) throw new OAuthDiscoveryError(this.oauthDiscovery);
          throw decodeErrorResponse(message.body, message.encoding);
        case 'Z':
          this.readReadyStatus(message.body);
          if (!authenticationComplete) {
            throw new PostgresProtocolError('Server became ready before authentication completed');
          }
          this.connected = true;
          this.startBackendMessagePump();
          return;
        default:
          throw new PostgresProtocolError('Unexpected server message during startup: ' + message.type);
      }
    }
  }

  private async negotiateGss(): Promise<boolean> {
    const options = this.options.gssEncryption;
    if (options === undefined) return false;
    let response: Buffer;
    try {
      await this.sendRaw(encodeStartupCode(gssEncRequestCode));
      response = await this.reader.readExactly(1);
    } catch (cause) {
      throw new GssNegotiationFailure(cause);
    }
    if (response[0] === 0x4e) {
      if (options.mode === 'require') throw new PostgresError('PostgreSQL server does not support GSS encryption', { code: '08004' });
      return false;
    }
    if (response[0] === 0x45) {
      throw new GssNegotiationFailure(new PostgresError('PostgreSQL server rejected GSS encryption', { code: '08004' }));
    }
    if (response[0] !== 0x47) throw new PostgresProtocolError('Invalid response to PostgreSQL GSSENCRequest');
    if (this.reader.bufferedLength !== 0 || this.socket.readableLength !== 0) {
      throw new PostgresProtocolError('Unexpected bytes received before GSS negotiation');
    }
    try {
      const context = await options.createContext({
        host: this.options.host ?? 'localhost', service: options.service ?? 'postgres', mechanism: 'gss',
      });
      this.stream = await negotiateGssEncryption(this.socket, this.reader, context, true);
    } catch (cause) {
      throw new GssNegotiationFailure(cause);
    }
    this.reader = new SocketReader(this.stream, this.maxBufferedBytes);
    return true;
  }

  private async negotiateTls(): Promise<void> {
    const ssl = this.options.ssl ?? false;
    if (ssl === false) {
      return;
    }
    const direct = this.options.sslNegotiation === 'direct' && this.options.gssEncryption === undefined;
    if (!direct) {
      await this.sendRaw(encodeStartupCode(sslRequestCode));
      const response = await this.reader.readExactly(1);
      if (response[0] === 0x4e) {
        if (ssl !== 'prefer') {
          throw new PostgresError('PostgreSQL server does not support TLS', { code: '08004' });
        }
        return;
      }
      if (response[0] !== 0x53) {
        throw new PostgresProtocolError('Invalid response to PostgreSQL SSLRequest');
      }
    }
    if (this.reader.detach() !== 0 || this.socket.readableLength !== 0) {
      throw new PostgresProtocolError('Unexpected bytes received before the TLS handshake');
    }
    this.socket.pause();
    const sslOptions = typeof ssl === 'object' ? ssl : {};
    const host = sslOptions.host ?? this.options.host ?? (this.options.socketPath === undefined ? '127.0.0.1' : undefined);
    const servername = sslOptions.servername ?? (host !== undefined && !isSocketDirectory(host) && isIP(host) === 0 ? host : undefined);
    const tlsSocket = connectTls({
      ...sslOptions,
      ...(direct ? { ALPNProtocols: ['postgresql'] } : {}),
      socket: this.socket,
      ...(host === undefined || isSocketDirectory(host) ? {} : { host }),
      ...(servername === undefined ? {} : { servername }),
    });
    this.stream = tlsSocket;
    await once(tlsSocket, 'secureConnect');
    if (direct && tlsSocket.alpnProtocol !== 'postgresql') {
      throw new PostgresError('Server did not negotiate PostgreSQL TLS', { code: '08004' });
    }
    this.reader = new SocketReader(tlsSocket, this.maxBufferedBytes);
  }

  private async sendStartupMessage(): Promise<void> {
    const parameters = new Map<string, string>();
    for (const [name, value] of Object.entries(this.options.startupParameters ?? {})) {
      if (name === 'user' || name === 'database' || name === 'replication' || name === 'client_encoding') {
        throw new TypeError('Startup parameter is managed by the client: ' + name);
      }
      parameters.set(name, value);
    }
    parameters.set('user', this.options.user);
    if (this.options.database !== undefined || this.options.replication !== 'physical') {
      parameters.set('database', this.options.database ?? this.options.user);
    }
    parameters.set('client_encoding', this.textCodec.name);
    if (this.options.applicationName !== undefined) {
      parameters.set('application_name', this.options.applicationName);
    }
    if (this.options.replication !== undefined) {
      parameters.set('replication', this.options.replication === 'physical' ? 'true' : 'database');
    }
    const requestedMinor = requestedProtocolMinor(this.options.protocolVersion);
    this.negotiatedProtocolMinor = requestedMinor;
    const bodyWriter = new BufferWriter().writeUInt32(protocolVersionMajor | requestedMinor);
    for (const [name, value] of parameters) {
      bodyWriter.writeCString(name).writeCString(value);
    }
    bodyWriter.writeCString('');
    const body = bodyWriter.toBuffer();
    const packet = Buffer.allocUnsafe(body.length + 4);
    packet.writeInt32BE(packet.length, 0);
    body.copy(packet, 4);
    await this.send(packet);
  }

  private async handleAuthentication(body: Buffer): Promise<boolean> {
    const reader = new BufferReader(body);
    const code = reader.readInt32();
    if (this.options.channelBinding === 'require' && code !== 10 && code !== 11 && code !== 12
      && (code !== 0 || !this.scramChannelBound || !this.scramServerVerified)) {
      throw new PostgresError('Channel binding is required for authentication', { code: '08004', severity: 'FATAL' });
    }
    if (code === 0) {
      reader.assertDone();
      if (this.oauthDiscovery !== undefined) throw new PostgresProtocolError('Unexpected OAuth authentication success');
      if (this.gssContext !== undefined && !this.gssComplete) {
        throw new PostgresProtocolError('GSS authentication ended before the security context was established');
      }
      if (this.scramExchange !== undefined && !this.scramServerVerified) {
        throw new PostgresError('Server omitted the SCRAM signature', { code: '08P01', severity: 'FATAL' });
      }
      return true;
    }
    if (code === 3) {
      reader.assertDone();
      if (this.options.password === undefined) {
        throw new PostgresError('Server requested a password but none was configured', { code: '28P01', severity: 'FATAL' });
      }
      if (!this.isSecure && this.options.allowCleartextPassword !== true) {
        throw new PostgresError('Clear-text password authentication requires TLS', { code: '08004', severity: 'FATAL' });
      }
      await this.sendPassword(this.options.password);
      return false;
    }
    if (code === 5) {
      if (this.options.password === undefined) {
        throw new PostgresError('Server requested a password but none was configured', { code: '28P01', severity: 'FATAL' });
      }
      const salt = reader.readBytes(4);
      reader.assertDone();
      await this.sendPassword(md5Password(this.options.password, this.options.user, salt));
      return false;
    }
    if (code === 7 || code === 9) {
      reader.assertDone();
      if (this.options.gss === undefined) {
        throw new PostgresError('GSS authentication requires a security provider', { code: '0A000', severity: 'FATAL' });
      }
      if (this.gssContext !== undefined) throw new PostgresProtocolError('Repeated GSS authentication request');
      this.gssContext = await this.options.gss.createContext({
        host: this.options.host ?? 'localhost',
        service: this.options.gss.service ?? 'postgres',
        mechanism: code === 7 ? 'gss' : 'sspi',
      });
      await this.stepGss();
      return false;
    }
    if (code === 8) {
      if (this.gssContext === undefined) throw new PostgresProtocolError('Unexpected GSS continuation');
      await this.stepGss(reader.readBytes(reader.remaining));
      return false;
    }
    if (code === 10) {
      const mechanisms = readSaslMechanisms(reader);
      if (mechanisms.includes('OAUTHBEARER') && this.options.oauth !== undefined
        && (this.options.password === undefined || !mechanisms.some((name) => name === 'SCRAM-SHA-256' || name === 'SCRAM-SHA-256-PLUS'))) {
        if (!(this.stream instanceof TLSSocket) || this.options.channelBinding === 'require') {
          throw new PostgresError('OAuth requires TLS and does not support channel binding', { code: '08004', severity: 'FATAL' });
        }
        if (this.oauthStarted) throw new PostgresProtocolError('Repeated OAuth negotiation');
        const token = this.oauthToken ?? await this.options.oauth.getToken({ user: this.options.user });
        const initial = oauthInitialResponse(token);
        this.oauthStarted = true;
        await this.send(encodeBackendMessage('p', new BufferWriter().writeCString('OAUTHBEARER')
          .writeInt32(initial.length).writeBytes(initial).toBuffer()));
        return false;
      }
      if (this.options.password === undefined) {
        throw new PostgresError('Server requested SCRAM authentication but no password was configured', { code: '28P01', severity: 'FATAL' });
      }
      const bindingMode = this.options.channelBinding ?? 'prefer';
      const binding = bindingMode !== 'disable' && this.stream instanceof TLSSocket
        ? tlsServerEndPoint(this.stream.getPeerCertificate().raw)
        : undefined;
      if (mechanisms.includes('SCRAM-SHA-256-PLUS') && !(this.stream instanceof TLSSocket)) {
        throw new PostgresError('Server offered channel binding without TLS', { code: '08P01', severity: 'FATAL' });
      }
      const useBinding = binding !== undefined && mechanisms.includes('SCRAM-SHA-256-PLUS');
      if (bindingMode === 'require' && !useBinding) {
        throw new PostgresError('Server does not offer usable SCRAM channel binding', { code: '08004', severity: 'FATAL' });
      }
      if (!useBinding && !mechanisms.includes('SCRAM-SHA-256')) {
        throw new PostgresError('Server does not offer SCRAM-SHA-256', { code: '0A000', severity: 'FATAL' });
      }
      this.scramChannelBound = useBinding;
      const exchange = new ScramClientExchange(
        this.options.user,
        this.options.password,
        this.options.maxScramIterations,
        useBinding ? binding : undefined,
        binding !== undefined,
      );
      this.scramExchange = exchange;
      const initial = exchange.initialResponse;
      const response = new BufferWriter()
        .writeCString(useBinding ? 'SCRAM-SHA-256-PLUS' : 'SCRAM-SHA-256')
        .writeInt32(initial.length)
        .writeBytes(initial)
        .toBuffer();
      await this.send(encodeBackendMessage('p', response));
      return false;
    }
    if (code === 11) {
      if (this.oauthStarted) {
        if (this.oauthDiscovery !== undefined || this.oauthToken !== undefined) {
          throw new PostgresError('OAuth authentication failed', { code: '28P01', severity: 'FATAL' });
        }
        this.oauthDiscovery = readOAuthDiscovery(reader.readBytes(reader.remaining));
        await this.send(encodeBackendMessage('p', Buffer.from([1])));
        return false;
      }
      if (this.scramExchange === undefined) {
        throw new PostgresProtocolError('Received a SCRAM challenge before mechanism negotiation');
      }
      const challenge = reader.readBytes(reader.remaining);
      const response = await this.scramExchange.receiveServerFirst(challenge);
      await this.send(encodeBackendMessage('p', response));
      return false;
    }
    if (code === 12) {
      if (this.scramExchange === undefined) {
        throw new PostgresProtocolError('Received a SCRAM verifier before mechanism negotiation');
      }
      this.scramExchange.verifyServerFinal(reader.readBytes(reader.remaining));
      this.scramServerVerified = true;
      return false;
    }
    throw new PostgresError('Unsupported PostgreSQL authentication method: ' + String(code), { code: '0A000', severity: 'FATAL' });
  }

  private async sendPassword(password: string): Promise<void> {
    await this.send(encodeBackendMessage('p', new BufferWriter().writeCString(password).toBuffer()));
  }

  private async stepGss(input?: Buffer): Promise<void> {
    const result = await this.gssContext!.step(input);
    this.gssComplete = result.complete;
    if (result.token.length > 0) await this.send(encodeBackendMessage('p', result.token));
    else if (input === undefined || !result.complete) throw new PostgresProtocolError('GSS provider returned an empty token');
  }

  private assertCopyAvailable(): void {
    if (!this.isConnected) {
      throw new PostgresError('PostgreSQL client is not connected', { code: '08003' });
    }
    if (this.replicationActive) {
      throw new PostgresError('A replication stream is active on this connection', { code: '55000' });
    }
    if (this.options.replication !== undefined) {
      throw new PostgresError('COPY is not available on a replication connection', { code: '0A000' });
    }
  }

  private async sendCopyInput(
    source: AsyncIterable<ClientCopyChunk> | Iterable<ClientCopyChunk>,
    signal: AbortSignal,
  ): Promise<{ readonly cause: unknown } | undefined> {
    let iterator: AsyncIterator<ClientCopyChunk> | Iterator<ClientCopyChunk> | undefined;
    let done = false;
    try {
      const asyncSource = Symbol.asyncIterator in source;
      iterator = asyncSource ? source[Symbol.asyncIterator]() : source[Symbol.iterator]();
      let text = '';
      let pulls = 0;
      while (!signal.aborted) {
        // Give socket errors and cancellation a turn even for a producer of empty chunks.
        if (++pulls === 4096) {
          pulls = 0;
          await setImmediate();
          if (signal.aborted) return undefined;
        }
        const next = asyncSource
          ? await nextCopyChunk(iterator, signal)
          : (iterator as Iterator<ClientCopyChunk>).next();
        if (next === undefined) {
          return undefined;
        }
        if (next.done) {
          done = true;
          if (text) await this.sendCopyData(this.wireCodec.encode(text), signal);
          break;
        }
        const chunk = next.value;
        if (typeof chunk === 'string') {
          text += chunk;
          // Batch synchronous rows. Async producers may wait for a write before yielding again.
          const batchChars = 16 * 1024;
          let offset = 0;
          while (text.length - offset >= (asyncSource ? 1 : batchChars)) {
            let end = Math.min(offset + batchChars, text.length);
            const last = text.charCodeAt(end - 1);
            if (last >= 0xd800 && last <= 0xdbff) end--;
            if (end === offset) break;
            await this.sendCopyData(this.wireCodec.encode(text.slice(offset, end)), signal);
            if (signal.aborted) return undefined;
            offset = end;
          }
          if (offset) text = text.slice(offset);
        } else if (chunk instanceof Uint8Array) {
          if (!chunk.length) continue;
          if (text) {
            await this.sendCopyData(this.wireCodec.encode(text), signal);
            text = '';
          }
          await this.sendCopyData(chunk, signal);
        } else {
          throw new TypeError('COPY input chunks must be strings or Uint8Array values');
        }
      }
      if (!signal.aborted) {
        await this.send(encodeBackendMessage('c'));
      }
      return undefined;
    } catch (cause) {
      if (signal.aborted) {
        return undefined;
      }
      const reason = copyFailureMessage(cause, this.wireCodec, this.maxMessageBytes);
      await this.send(encodeBackendMessage('f', reason));
      return { cause };
    } finally {
      if (!done && iterator?.return !== undefined) {
        const closing = Promise.resolve().then(() => iterator?.return?.());
        void closing.catch(() => undefined);
      }
    }
  }

  private async sendCopyData(data: Uint8Array, signal?: AbortSignal): Promise<void> {
    // Each framed message owns its payload. Keep the source view until the next iterator pull.
    const bytes = Buffer.from(data.buffer, data.byteOffset, data.byteLength);
    const maxPayloadBytes = this.maxMessageBytes - 4;
    for (let offset = 0; offset < bytes.length; offset += maxPayloadBytes) {
      if (signal?.aborted === true) {
        return;
      }
      const end = Math.min(bytes.length, offset + maxPayloadBytes);
      await this.send(encodeBackendMessage('d', bytes.subarray(offset, end)));
    }
  }

  private readParameterStatus(body: Buffer): void {
    const reader = new BufferReader(body, this.wireCodec);
    const name = reader.readCString();
    const value = reader.readCString();
    reader.assertDone();
    if (name === 'client_encoding') this.textCodec = getPostgresTextCodec(value);
    this.serverParameters.set(name, value);
  }

  private readBackendKey(body: Buffer): void {
    const reader = new BufferReader(body);
    const processId = reader.readUInt32();
    const secretKey = Buffer.from(reader.readBytes(reader.remaining));
    reader.assertDone();
    if (secretKey.length < 4 || secretKey.length > 256 || (this.negotiatedProtocolMinor < 2 && secretKey.length !== 4)) {
      throw new PostgresProtocolError('Backend cancellation key has an invalid length');
    }
    this.cancelKey = { processId, secretKey };
  }

  private readNotification(body: Buffer): void {
    const reader = new BufferReader(body, this.wireCodec);
    const processId = reader.readUInt32();
    const channel = reader.readCString();
    const payload = reader.readCString();
    reader.assertDone();
    this.options.onNotification?.({ processId, channel, payload });
  }

  private readProtocolNegotiation(body: Buffer): void {
    const reader = new BufferReader(body);
    const selectedVersion = reader.readUInt32();
    const selectedMinor = selectedVersion & 0xffff;
    const requestedMinor = requestedProtocolMinor(this.options.protocolVersion);
    if ((selectedVersion >>> 16) !== 3 || selectedMinor > requestedMinor || (selectedMinor !== 0 && selectedMinor !== 2)) {
      throw new PostgresProtocolError('Server selected an unsupported PostgreSQL protocol minor version');
    }
    const count = reader.readInt32();
    if (count < 0) {
      throw new PostgresProtocolError('Invalid protocol negotiation option count');
    }
    const options: string[] = [];
    for (let index = 0; index < count; index += 1) {
      const name = reader.readCString();
      if (!name.startsWith('_pq_.') || !Object.hasOwn(this.options.startupParameters ?? {}, name)) {
        throw new PostgresProtocolError('Server reported an unrequested protocol option');
      }
      options.push(name);
    }
    reader.assertDone();
    if (selectedMinor === requestedMinor && options.length === 0) {
      throw new PostgresProtocolError('Protocol negotiation made no changes');
    }
    this.negotiatedProtocolMinor = selectedMinor;
    this.unsupportedOptions = Object.freeze(options);
  }

  private async sendExtendedQuery(query: string, parameters: readonly CapturedParameter[]): Promise<void> {
    const boundParameters = parameters.map((value) => encodeClientParameter(value, this.wireCodec));
    const typed = boundParameters.some((parameter) => parameter.typeOid !== 0);
    const parseWriter = new BufferWriter(this.wireCodec).writeCString('').writeCString(query);
    parseWriter.writeUInt16(typed ? boundParameters.length : 0);
    if (typed) {
      for (const parameter of boundParameters) {
        parseWriter.writeUInt32(parameter.typeOid);
      }
    }
    const parse = parseWriter.toBuffer();
    const bind = encodeBindMessageFromBound('', boundParameters, this.wireCodec);
    const execute = new BufferWriter().writeCString('').writeInt32(0).toBuffer();
    await this.send(Buffer.concat([
      encodeBackendMessage('P', parse),
      bind,
      encodeBackendMessage('D', new BufferWriter().writeBytes(Buffer.from('P')).writeCString('').toBuffer()),
      encodeBackendMessage('E', execute),
      encodeBackendMessage('S'),
    ]));
  }

  private async startReplicationCommand(command: string): Promise<PostgresReplicationStream> {
    if (!this.isConnected) {
      throw new PostgresError('PostgreSQL client is not connected', { code: '08003' });
    }
    return this.enqueue(async () => {
      if (this.replicationActive) {
        throw new PostgresError('A replication stream is already active', { code: '55000' });
      }
      this.replicationActive = true;
      let readyForQueryReceived = false;
      try {
        await this.send(encodeBackendMessage('Q', new BufferWriter(this.wireCodec).writeCString(command).toBuffer()));
        let commandError: PostgresError | undefined;
        for (;;) {
          const message = await this.readBackendMessage();
          switch (message.type) {
            case 'W':
              validateCopyBothResponse(message.body);
              return new PostgresReplicationStream(this.createReplicationTransport());
            case 'E':
              commandError ??= decodeErrorResponse(message.body, message.encoding);
              break;
            case 'Z':
              this.readReadyStatus(message.body);
              readyForQueryReceived = true;
              if (commandError?.severity === 'FATAL') {
                this.destroy();
              }
              throw commandError ?? new PostgresError('Server ended the replication command without starting a stream', { code: '08006' });
            case 'N':
            case 'T':
            case 'D':
            case 'C':
            case 'I':
              break;
            default:
              throw new PostgresProtocolError('Unexpected server message while starting replication: ' + message.type);
          }
        }
      } catch (cause) {
        this.replicationActive = false;
        if (!readyForQueryReceived) {
          this.destroy();
        }
        throw cause;
      }
    });
  }

  private createReplicationTransport(): ReplicationTransport {
    return {
      readMessage: () => this.readBackendMessage(),
      sendCopyData: (data) => this.send(encodeBackendMessage('d', data)),
      sendCopyDone: () => this.send(encodeBackendMessage('c')),
      onParameterStatus: (body) => this.readParameterStatus(body),
      onBackendKey: (body) => this.readBackendKey(body),
      onReadyStatus: (body) => {
        this.readReadyStatus(body);
        this.replicationActive = false;
      },
      onNotification: (body) => this.readNotification(body),
      cancel: () => this.cancel(),
      destroy: () => this.destroy(),
    };
  }

  private async readQueryResults(): Promise<readonly ClientQueryResult[]> {
    const results: MutableQueryResult[] = [];
    let current: MutableQueryResult | undefined;
    let queryError: PostgresError | undefined;
    for (;;) {
      const message = await this.readBackendMessage();
      switch (message.type) {
        case 'T':
          if (current !== undefined) {
            throw new PostgresProtocolError('Received RowDescription before the previous command completed');
          }
          current = { columns: readRowDescription(message.body, message.encoding), rows: [] };
          results.push(current);
          break;
        case 'D':
          if (current === undefined) {
            throw new PostgresProtocolError('Received DataRow without a RowDescription');
          }
          current.rows.push(readDataRow(message.body, current.columns, message.encoding));
          break;
        case 'C': {
          const commandTag = readCommandTag(message.body, message.encoding);
          current ??= { columns: [], rows: [] };
          current.commandTag = commandTag;
          const rowCount = commandRowCount(commandTag);
          if (rowCount !== undefined) {
            current.rowCount = rowCount;
          }
          if (!results.includes(current)) {
            results.push(current);
          }
          current = undefined;
          break;
        }
        case 'I':
          assertEmpty(message.body);
          results.push({ columns: [], rows: [] });
          break;
        case 'E':
          queryError ??= decodeErrorResponse(message.body, message.encoding);
          current = undefined;
          break;
        case 'Z':
          this.readReadyStatus(message.body);
          if (queryError !== undefined) {
            throw queryError;
          }
          return results;
        case '1':
        case '2':
        case '3':
        case 'n':
        case 't':
          break;
        case 's':
          throw new PostgresProtocolError('Unexpected suspended portal in an unlimited query');
        case 'G':
        case 'H':
        case 'W':
          throw new PostgresError('COPY and replication streams require their dedicated APIs', { code: '0A000', severity: 'FATAL' });
        default:
          throw new PostgresProtocolError('Unexpected server message during query: ' + message.type);
      }
    }
  }

  private async executePreparedStatement(
    name: string,
    parameters: readonly CapturedParameter[],
    resultFormats: readonly WireFormat[],
  ): Promise<readonly ClientQueryResult[]> {
    if (!this.isConnected) {
      throw new PostgresError('PostgreSQL client is not connected', { code: '08003' });
    }
    const describeMessage = encodeBackendMessage('D', new BufferWriter().writeBytes(Buffer.from('P')).writeCString('').toBuffer());
    const executeMessage = encodeBackendMessage('E', new BufferWriter().writeCString('').writeInt32(0).toBuffer());
    const syncMessage = encodeBackendMessage('S');
    return this.enqueue(async () => {
      if (!this.isConnected) {
        throw new PostgresError('PostgreSQL client is not connected', { code: '08003' });
      }
      if (this.replicationActive) {
        throw new PostgresError('A replication stream is active on this connection', { code: '55000' });
      }
      const bound = parameters.map((value) => encodeClientParameter(value, this.wireCodec));
      const bindMessage = encodeBindMessageFromBound(name, bound, this.wireCodec, resultFormats);
      await this.send(Buffer.concat([bindMessage, describeMessage, executeMessage, syncMessage]));
      try {
        return await this.readQueryResults();
      } catch (cause) {
        if (!(cause instanceof PostgresError) || cause.severity === 'FATAL') {
          this.destroy();
        }
        throw cause;
      }
    });
  }

  private async closePreparedStatement(name: string): Promise<void> {
    if (!this.isConnected) {
      throw new PostgresError('PostgreSQL client is not connected', { code: '08003' });
    }
    const syncMessage = encodeBackendMessage('S');
    return this.enqueue(async () => {
      if (!this.isConnected) {
        throw new PostgresError('PostgreSQL client is not connected', { code: '08003' });
      }
      if (this.replicationActive) {
        throw new PostgresError('A replication stream is active on this connection', { code: '55000' });
      }
      const closeMessage = encodeBackendMessage(
        'C',
        new BufferWriter(this.wireCodec).writeBytes(Buffer.from('S')).writeCString(name).toBuffer(),
      );
      await this.send(Buffer.concat([closeMessage, syncMessage]));
      await this.readCloseReady();
    });
  }

  private async readPreparedStatementReady(): Promise<readonly number[]> {
    let parseComplete = false;
    let parameterTypes: readonly number[] | undefined;
    let described = false;
    let queryError: PostgresError | undefined;
    let readyForQueryReceived = false;
    try {
      for (;;) {
        const message = await this.readBackendMessage();
        switch (message.type) {
          case '1':
            assertEmpty(message.body);
            if (parseComplete) {
              throw new PostgresProtocolError('Received multiple ParseComplete messages');
            }
            parseComplete = true;
            break;
          case 't': {
            if (!parseComplete || parameterTypes !== undefined) {
              throw new PostgresProtocolError('Unexpected ParameterDescription while preparing a statement');
            }
            const reader = new BufferReader(message.body);
            const count = reader.readUInt16();
            parameterTypes = Object.freeze(Array.from({ length: count }, () => reader.readUInt32()));
            reader.assertDone();
            break;
          }
          case 'T':
          case 'n':
            if (parameterTypes === undefined || described) {
              throw new PostgresProtocolError('Unexpected result description while preparing a statement');
            }
            if (message.type === 'T') readRowDescription(message.body, message.encoding);
            else assertEmpty(message.body);
            described = true;
            break;
          case 'E':
            queryError ??= decodeErrorResponse(message.body, message.encoding);
            break;
          case 'Z':
            this.readReadyStatus(message.body);
            readyForQueryReceived = true;
            if (queryError?.severity === 'FATAL') {
              this.destroy();
            }
            if (queryError !== undefined) {
              throw queryError;
            }
            if (parameterTypes === undefined || !described) {
              this.destroy();
              throw new PostgresProtocolError('Server became ready without completing the prepared statement');
            }
            return parameterTypes;
          default:
            throw new PostgresProtocolError('Unexpected server message while preparing a statement: ' + message.type);
        }
      }
    } catch (cause) {
      if (!readyForQueryReceived) {
        this.destroy();
      }
      throw cause;
    }
  }

  private async readCloseReady(): Promise<void> {
    let closeComplete = false;
    let queryError: PostgresError | undefined;
    let readyForQueryReceived = false;
    try {
      for (;;) {
        const message = await this.readBackendMessage();
        switch (message.type) {
          case '3':
            assertEmpty(message.body);
            if (closeComplete) {
              throw new PostgresProtocolError('Received multiple CloseComplete messages');
            }
            closeComplete = true;
            break;
          case 'E':
            queryError ??= decodeErrorResponse(message.body, message.encoding);
            break;
          case 'Z':
            this.readReadyStatus(message.body);
            readyForQueryReceived = true;
            if (queryError?.severity === 'FATAL') {
              this.destroy();
            }
            if (queryError !== undefined) {
              throw queryError;
            }
            if (!closeComplete) {
              this.destroy();
              throw new PostgresProtocolError('Server became ready without closing the prepared statement');
            }
            return;
          default:
            throw new PostgresProtocolError('Unexpected server message while closing a statement: ' + message.type);
        }
      }
    } catch (cause) {
      if (!readyForQueryReceived) {
        this.destroy();
      }
      throw cause;
    }
  }

  private readReadyStatus(body: Buffer): void {
    if (body.length !== 1) {
      throw new PostgresProtocolError('ReadyForQuery must contain one transaction-status byte');
    }
    const status = body.toString('ascii') as TransactionStatus;
    if (status !== 'I' && status !== 'T' && status !== 'E') {
      throw new PostgresProtocolError('Invalid ReadyForQuery transaction status');
    }
    this.transactionStatus = status;
  }

  private readBackendMessage(): Promise<BackendMessage> {
    return this.backendMessages.read();
  }

  private startBackendMessagePump(): void {
    if (this.backendMessagePumpStarted) {
      return;
    }
    this.backendMessagePumpStarted = true;
    void this.pumpBackendMessages();
  }

  private async pumpBackendMessages(): Promise<void> {
    try {
      while (!this.destroyed) {
        const message = await this.readBackendMessageFromSocket();
        switch (message.type) {
          case 'A':
            this.readNotification(message.body);
            break;
          case 'S':
            this.readParameterStatus(message.body);
            break;
          case 'K':
            this.readBackendKey(message.body);
            break;
          case 'N':
            this.options.onNotice?.(decodeErrorResponse(message.body, message.encoding));
            break;
          case 'E': {
            const error = decodeErrorResponse(message.body, message.encoding);
            await this.backendMessages.push(message);
            if (error.severity === 'FATAL') {
              this.disconnect(error, true);
              return;
            }
            break;
          }
          default:
            await this.backendMessages.push(message);
            break;
        }
      }
    } catch (cause) {
      const error = cause instanceof Error ? cause : new Error(String(cause));
      if (!this.destroyed) {
        this.disconnect(error, true);
      }
    } finally {
      this.backendMessages.close(new PostgresError('PostgreSQL connection is closed', { code: '08003' }));
    }
  }

  private async readBackendMessageFromSocket(): Promise<BackendMessage> {
    const header = await this.reader.readExactly(5);
    const type = header.toString('ascii', 0, 1);
    const length = header.readUInt32BE(1);
    if (length < 4) {
      throw new PostgresProtocolError('Invalid PostgreSQL backend message length');
    }
    if (length > this.maxMessageBytes) {
      throw new PostgresError('PostgreSQL backend message exceeds the configured size limit', { code: '54000', severity: 'FATAL' });
    }
    return { type, body: await this.reader.readExactly(length - 4), encoding: this.wireCodec };
  }

  private async send(message: Buffer): Promise<void> {
    if (this.destroyed || this.stream.destroyed) {
      throw new PostgresError('PostgreSQL connection is closed', { code: '08003' });
    }
    try {
      await writeStream(this.stream, message);
    } catch (cause) {
      this.destroy();
      throw cause;
    }
  }

  private async sendRaw(message: Buffer): Promise<void> {
    if (this.socket.destroyed) {
      throw new PostgresError('PostgreSQL connection is closed', { code: '08003' });
    }
    try {
      await writeStream(this.socket, message);
    } catch (cause) {
      this.destroy();
      throw cause;
    }
  }

  private enqueue<T>(operation: () => Promise<T>): Promise<T> {
    if (this.closing || this.destroyed) {
      return Promise.reject(new PostgresError('PostgreSQL client is closing', { code: '08003' }));
    }
    const result = this.queryQueue.then(operation, operation);
    this.queryQueue = result.then(() => undefined, () => undefined);
    return result;
  }
}

export class PostgresPreparedStatement {
  private closing = false;
  private closed = false;
  private closePromise: Promise<void> | undefined;

  constructor(
    readonly name: string,
    readonly query: string,
    readonly parameterTypes: readonly number[],
    private readonly executeOperation: (parameters: readonly ClientParameter[]) => Promise<readonly ClientQueryResult[]>,
    private readonly closeOperation: () => Promise<void>,
  ) {}

  get isClosed(): boolean {
    return this.closed;
  }

  async execute(parameters: readonly ClientParameter[] = []): Promise<readonly ClientQueryResult[]> {
    if (this.closed || this.closing) {
      throw new PostgresError('Prepared statement has been closed', { code: '26000' });
    }
    return this.executeOperation(parameters);
  }

  /** Calls `close()` at the end of an `await using` scope. */
  [Symbol.asyncDispose](): Promise<void> {
    return this.close();
  }

  close(): Promise<void> {
    if (this.closed) {
      return Promise.resolve();
    }
    if (this.closePromise !== undefined) {
      return this.closePromise;
    }
    this.closing = true;
    this.closePromise = this.closeOperation().then(
      () => {
        this.closed = true;
      },
      (cause: unknown) => {
        this.closing = false;
        this.closePromise = undefined;
        throw cause;
      },
    );
    return this.closePromise;
  }
}

function requestedProtocolMinor(version: PostgresProtocolClientOptions['protocolVersion']): number {
  return version === '3.2' ? 2 : 0;
}

function validateOptions(options: PostgresProtocolClientOptions): void {
  validateProtocolOptions(options, 'PostgreSQL');
  getPostgresTextCodec(options.clientEncoding ?? 'UTF8');
  if (options.sslNegotiation !== undefined && options.sslNegotiation !== 'postgres' && options.sslNegotiation !== 'direct') {
    throw new TypeError('sslNegotiation must be "postgres" or "direct"');
  }
  if (options.sslNegotiation === 'direct' && (options.ssl === undefined || options.ssl === false || options.ssl === 'prefer')) {
    throw new TypeError('Direct TLS requires ssl to be true or TLS options');
  }
  if (options.channelBinding !== undefined && !['disable', 'prefer', 'require'].includes(options.channelBinding)) {
    throw new TypeError('channelBinding must be "disable", "prefer", or "require"');
  }
  if (options.gssEncryption !== undefined && !['require', 'prefer'].includes(options.gssEncryption.mode)) {
    throw new TypeError('gssEncryption mode must be "require" or "prefer"');
  }
  if (options.user.length === 0 || options.user.includes('\0')) {
    throw new TypeError('A non-empty PostgreSQL user name is required');
  }
  if (options.password?.includes('\0') === true) {
    throw new TypeError('PostgreSQL passwords cannot contain a zero byte');
  }
  if (options.connectionTimeoutMs !== undefined && (!Number.isFinite(options.connectionTimeoutMs) || options.connectionTimeoutMs < 0 || options.connectionTimeoutMs > 0x7fffffff)) {
    throw new RangeError('connectionTimeoutMs must be between 0 and 2147483647 milliseconds');
  }
  for (const [name, value] of Object.entries(options.startupParameters ?? {})) {
    if (name.length === 0 || name.includes('\0') || value.includes('\0')) {
      throw new TypeError('Startup parameter names and values must be non-empty and contain no zero bytes');
    }
  }
}

function createClientSocket(options: PostgresProtocolClientOptions): Socket {
  if (options.socketPath !== undefined) {
    return createConnection({ path: options.socketPath });
  }
  const host = options.host ?? '127.0.0.1';
  const port = options.port ?? 5432;
  const socketPath = postgresSocketPath(host, port);
  return socketPath === undefined
    ? createConnection({ host, port })
    : createConnection({ path: socketPath });
}

function encodeStartupCode(code: number): Buffer {
  const packet = Buffer.allocUnsafe(8);
  packet.writeInt32BE(8, 0);
  packet.writeInt32BE(code, 4);
  return packet;
}

function readSaslMechanisms(reader: BufferReader): readonly string[] {
  const mechanisms: string[] = [];
  let terminated = false;
  while (reader.remaining > 0) {
    const mechanism = reader.readCString();
    if (mechanism.length === 0) {
      terminated = true;
      break;
    }
    mechanisms.push(mechanism);
  }
  if (!terminated) {
    throw new PostgresProtocolError('SASL mechanism list is missing its terminator');
  }
  reader.assertDone();
  return mechanisms;
}

function md5Password(password: string, username: string, salt: Buffer): string {
  return md5ChallengeResponse(createMd5Verifier(password, username), salt);
}

function encodeClientParameter(value: CapturedParameter, encoding: PostgresTextCodec): BoundParameter {
  if (value === null) return { value: null, format: 0, typeOid: 0 };
  if (typeof value === 'string') return { value: encoding.encode(value), format: 0, typeOid: 0 };
  return value;
}

function validatePreparedParameters(
  parameters: readonly CapturedParameter[],
  parameterTypes: readonly number[],
): void {
  if (parameterTypes.length > 0 && parameters.length !== parameterTypes.length) {
    throw new PostgresError('Prepared statement parameter count does not match its declared parameter types', { code: '08P01' });
  }
  for (let index = 0; index < parameters.length; index += 1) {
    const parameter = parameters[index];
    if (parameter === undefined || parameter === null || typeof parameter === 'string' || parameter.typeOid === 0) {
      continue;
    }
    if (parameterTypes[index] !== parameter.typeOid) {
      throw new TypeError('Prepared statement parameter OIDs are fixed when prepare() is called');
    }
  }
}

function encodeBindMessageFromBound(
  statementName: string,
  boundParameters: readonly BoundParameter[],
  encoding: PostgresTextCodec,
  resultFormats: readonly WireFormat[] = [],
): Buffer {
  const formats = new Set(boundParameters.map((parameter) => parameter.format));
  const bindWriter = new BufferWriter(encoding)
    .writeCString('')
    .writeCString(statementName)
    .writeUInt16(formats.size === 0 || (formats.size === 1 && formats.has(0)) ? 0 : formats.size === 1 ? 1 : boundParameters.length);
  if (formats.size === 1 && !formats.has(0)) {
    bindWriter.writeInt16(boundParameters[0]?.format ?? 0);
  } else if (formats.size > 1) {
    for (const parameter of boundParameters) {
      bindWriter.writeInt16(parameter.format);
    }
  }
  bindWriter.writeUInt16(boundParameters.length);
  for (const parameter of boundParameters) {
    if (parameter.value === null) {
      bindWriter.writeInt32(-1);
    } else {
      bindWriter.writeInt32(parameter.value.length).writeBytes(parameter.value);
    }
  }
  bindWriter.writeUInt16(resultFormats.length);
  for (const format of resultFormats) {
    bindWriter.writeInt16(format);
  }
  return encodeBackendMessage('B', bindWriter.toBuffer());
}

function readRowDescription(body: Buffer, encoding: PostgresTextCodec): ClientResultColumn[] {
  const reader = new BufferReader(body, encoding);
  const count = reader.readUInt16();
  const columns: ClientResultColumn[] = [];
  for (let index = 0; index < count; index += 1) {
    const name = reader.readCString();
    const tableOid = reader.readUInt32();
    const attributeNumber = reader.readInt16();
    const typeOid = reader.readUInt32();
    const typeSize = reader.readInt16();
    const typeModifier = reader.readInt32();
    const format = reader.readInt16();
    if (format !== 0 && format !== 1) {
      throw new PostgresProtocolError('Invalid RowDescription format code');
    }
    columns.push({ name, tableOid, attributeNumber, typeOid, typeSize, typeModifier, format });
  }
  reader.assertDone();
  return columns;
}

function readDataRow(body: Buffer, columns: readonly ClientResultColumn[], encoding: PostgresTextCodec): ClientFieldValue[] {
  const reader = new BufferReader(body);
  const count = reader.readUInt16();
  if (count !== columns.length) {
    throw new PostgresProtocolError('DataRow column count does not match RowDescription');
  }
  const values: ClientFieldValue[] = [];
  for (let index = 0; index < count; index += 1) {
    const length = reader.readInt32();
    if (length === -1) {
      values.push(null);
      continue;
    }
    const bytes = reader.readBytes(length);
    values.push(columns[index]?.format === 1 ? Buffer.from(bytes) : encoding.decode(bytes));
  }
  reader.assertDone();
  return values;
}

function commandRowCount(commandTag: string): number | undefined {
  const count = /(?:^| )(\d+)$/.exec(commandTag)?.[1];
  if (count === undefined) {
    return undefined;
  }
  const value = Number(count);
  return Number.isSafeInteger(value) ? value : undefined;
}

function readCommandTag(body: Buffer, encoding: PostgresTextCodec): string {
  const reader = new BufferReader(body, encoding);
  const commandTag = reader.readCString();
  reader.assertDone();
  return commandTag;
}

function readCopyResponse(body: Buffer): ClientCopyResponse {
  const reader = new BufferReader(body);
  const overallFormat = reader.readBytes(1)[0];
  if (overallFormat !== 0 && overallFormat !== 1) {
    throw new PostgresProtocolError('Invalid COPY overall format code');
  }
  const count = reader.readUInt16();
  if (count > Math.floor(reader.remaining / 2)) {
    throw new PostgresProtocolError('Invalid COPY column count');
  }
  const columnFormats: (0 | 1)[] = [];
  for (let index = 0; index < count; index += 1) {
    const format = reader.readInt16();
    if (format !== 0 && format !== 1) {
      throw new PostgresProtocolError('Invalid COPY column format code');
    }
    if (overallFormat === 0 && format !== 0) {
      throw new PostgresProtocolError('Text COPY requires text format for every column');
    }
    columnFormats.push(format);
  }
  reader.assertDone();
  return Object.freeze({ overallFormat, columnFormats: Object.freeze(columnFormats) });
}

function copyResult(response: ClientCopyResponse | undefined, commandTag: string | undefined): ClientCopyResult {
  if (response === undefined || commandTag === undefined || !/^COPY(?: |$)/.test(commandTag)) {
    throw new PostgresProtocolError('COPY command did not complete with a COPY command tag');
  }
  const rowCount = commandRowCount(commandTag);
  return {
    response,
    commandTag,
    ...(rowCount === undefined ? {} : { rowCount }),
  };
}

function copyFailureMessage(cause: unknown, codec: PostgresTextCodec, maxMessageBytes: number): Buffer {
  // The server echoes the reason with an error prefix and diagnostic fields.
  // Reserve room for those bytes so a local failure can still drain to ReadyForQuery.
  const budget = Math.max(0, maxMessageBytes - 64);
  try {
    const message = cause instanceof Error ? cause.message : String(cause);
    const reason = message.replace(/\0/g, '').slice(0, 1024);
    if (reason) {
      const bytes = new BufferWriter(codec).writeCString(reason).toBuffer();
      if (bytes.length - 1 <= budget) return bytes;
    }
  } catch {
    // The session encoding may not represent the source's diagnostic.
  }
  return new BufferWriter(codec).writeCString('COPY input failed'.slice(0, budget)).toBuffer();
}

async function nextCopyChunk(
  iterator: AsyncIterator<ClientCopyChunk> | Iterator<ClientCopyChunk>,
  signal: AbortSignal,
): Promise<IteratorResult<ClientCopyChunk> | undefined> {
  if (signal.aborted) {
    return undefined;
  }
  const next = Promise.resolve<IteratorResult<ClientCopyChunk>>(iterator.next());
  return new Promise((resolve, reject) => {
    const onAbort = (): void => resolve(undefined);
    signal.addEventListener('abort', onAbort, { once: true });
    next.then(
      (value) => {
        signal.removeEventListener('abort', onAbort);
        resolve(value);
      },
      (error: unknown) => {
        signal.removeEventListener('abort', onAbort);
        reject(error);
      },
    );
    if (signal.aborted) {
      onAbort();
    }
  });
}

function assertEmpty(body: Buffer): void {
  if (body.length !== 0) {
    throw new PostgresProtocolError('Message body must be empty');
  }
}

function validateCopyBothResponse(body: Buffer): void {
  const reader = new BufferReader(body);
  const overallFormat = reader.readBytes(1)[0];
  if (overallFormat !== 0 && overallFormat !== 1) {
    throw new PostgresProtocolError('Invalid CopyBothResponse format code');
  }
  const columnCount = reader.readUInt16();
  for (let index = 0; index < columnCount; index += 1) {
    const format = reader.readInt16();
    if (format !== 0 && format !== 1) {
      throw new PostgresProtocolError('Invalid CopyBothResponse column format');
    }
  }
  reader.assertDone();
  if (overallFormat !== 0 || columnCount !== 0) {
    throw new PostgresProtocolError('Replication CopyBothResponse must use text format with no columns');
  }
}
