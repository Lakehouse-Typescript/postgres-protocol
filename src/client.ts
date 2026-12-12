import { createHash, randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { createConnection, isIP, type Socket } from 'node:net';
import { isAbsolute, join } from 'node:path';
import { connect as connectTls } from 'node:tls';
import type { Duplex } from 'node:stream';
import { PostgresError, PostgresProtocolError } from './errors.js';
import { ScramClientExchange } from './scram.js';
import { BufferReader, BufferWriter, encodeBackendMessage } from './protocol/codec.js';
import { decodeErrorResponse } from './protocol/messages.js';
import { SocketReader } from './protocol/socket-reader.js';
import { PgOutputReplicationStream } from './output/pgoutput-stream.js';
import { buildStartLogicalReplicationCommand, buildStartPhysicalReplicationCommand } from './replication/commands.js';
import { PostgresReplicationStream, type ReplicationTransport } from './replication/stream.js';
import type {
  BoundParameter,
  ClientFieldValue,
  ClientCopyResponse,
  ClientCopyResult,
  ClientParameter,
  ClientQueryResult,
  ClientQueryStreamRow,
  ClientQuerySummary,
  ClientResultColumn,
  HotStandbyFeedback,
  StartLogicalReplicationOptions,
  StartPhysicalReplicationOptions,
  StandbyStatusUpdate,
  PostgresProtocolClientOptions,
  PostgresPreparedStatementOptions,
  TransactionStatus,
} from './types.js';

const sslRequestCode = 80877103;
const cancelRequestCode = 80877102;
const protocolVersionMajor = 0x00030000;

interface BackendMessage {
  readonly type: string;
  readonly body: Buffer;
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

export class PostgresProtocolClient {
  private stream: Duplex;
  private reader: SocketReader;
  private readonly maxMessageBytes: number;
  private readonly maxBufferedBytes: number;
  private readonly serverParameters = new Map<string, string>();
  private transactionStatus: TransactionStatus = 'I';
  private cancelKey: ClientCancelKey | undefined;
  private negotiatedProtocolMinor = 0;
  private scramExchange: ScramClientExchange | undefined;
  private scramServerVerified = false;
  private connected = false;
  private closing = false;
  private destroyed = false;
  private replicationActive = false;
  private preparedStatementCounter = 0;
  private queryQueue: Promise<void> = Promise.resolve();
  private closePromise: Promise<void> | undefined;

  private constructor(
    private readonly socket: Socket,
    private readonly options: PostgresProtocolClientOptions,
  ) {
    this.stream = socket;
    this.maxMessageBytes = options.maxMessageBytes ?? 64 * 1024 * 1024;
    this.maxBufferedBytes = options.maxBufferedBytes ?? Math.max(this.maxMessageBytes + 64 * 1024, 1024 * 1024);
    this.reader = new SocketReader(socket, this.maxBufferedBytes);
    socket.once('close', () => {
      if (this.destroyed) {
        return;
      }
      this.destroyed = true;
      this.closing = true;
      this.connected = false;
      this.replicationActive = false;
      this.reader.detach();
    });
  }

  static async connect(options: PostgresProtocolClientOptions): Promise<PostgresProtocolClient> {
    validateOptions(options);
    const socket = createClientSocket(options);
    socket.setNoDelay(true);
    const timeout = options.connectionTimeoutMs ?? 10_000;
    if (timeout > 0) {
      socket.setTimeout(timeout, () => socket.destroy(new Error('PostgreSQL connection timed out')));
    }
    try {
      await once(socket, 'connect');
      const client = new PostgresProtocolClient(socket, options);
      await client.initialize();
      socket.setTimeout(0);
      return client;
    } catch (cause) {
      socket.destroy();
      throw cause;
    }
  }

  get isConnected(): boolean {
    return this.connected && !this.closing && !this.destroyed && !this.socket.destroyed && !this.stream.destroyed;
  }

  get isSecure(): boolean {
    return this.stream !== this.socket;
  }

  get readyStatus(): TransactionStatus {
    return this.transactionStatus;
  }

  get parameters(): ReadonlyMap<string, string> {
    return new Map(this.serverParameters);
  }

  async query(query: string, parameters?: readonly ClientParameter[]): Promise<readonly ClientQueryResult[]> {
    if (!this.isConnected) {
      throw new PostgresError('PostgreSQL client is not connected', { code: '08003' });
    }
    return this.enqueue(async () => {
      if (!this.isConnected) {
        throw new PostgresError('PostgreSQL client is not connected', { code: '08003' });
      }
      if (this.replicationActive) {
        throw new PostgresError('A replication stream is active on this connection', { code: '55000' });
      }
      if (this.options.replication !== undefined && parameters !== undefined) {
        throw new PostgresError('Replication connections only support the simple-query protocol', { code: '0A000' });
      }
      const extended = parameters !== undefined;
      if (extended) {
        await this.sendExtendedQuery(query, parameters ?? []);
      } else {
        await this.send(encodeBackendMessage('Q', new BufferWriter().writeCString(query).toBuffer()));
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
    const parameterTypes = options.parameterTypes ?? [];
    if (parameterTypes.length > 0x7fff) {
      throw new PostgresError('Too many query parameters', { code: '54000' });
    }
    for (const typeOid of parameterTypes) {
      if (!Number.isSafeInteger(typeOid) || typeOid < 0 || typeOid > 0xffff_ffff) {
        throw new RangeError('Prepared statement parameter type OIDs must be unsigned 32-bit integers');
      }
    }
    const statementTypes = Object.freeze([...parameterTypes]);
    const name = options.name ?? 'pp_' + String(this.preparedStatementCounter++) + '_' + randomUUID().replace(/-/g, '');
    if (name.length === 0 || name.includes('\0')) {
      throw new TypeError('Prepared statement names must be non-empty and contain no zero byte');
    }
    const parseWriter = new BufferWriter().writeCString(name).writeCString(query).writeInt16(parameterTypes.length);
    for (const typeOid of parameterTypes) {
      parseWriter.writeUInt32(typeOid);
    }
    const parseMessage = encodeBackendMessage('P', parseWriter.toBuffer());
    const syncMessage = encodeBackendMessage('S');
    return this.enqueue(async () => {
      if (!this.isConnected) {
        throw new PostgresError('PostgreSQL client is not connected', { code: '08003' });
      }
      if (this.replicationActive) {
        throw new PostgresError('A replication stream is active on this connection', { code: '55000' });
      }
      await this.send(parseMessage);
      await this.send(syncMessage);
      await this.readPreparedStatementReady();
      return new PostgresPreparedStatement(
        name,
        query,
        statementTypes,
        (parameters) => {
          validatePreparedParameters(parameters, statementTypes);
          return this.executePreparedStatement(name, parameters);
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
    return this.enqueue(async () => {
      if (!this.isConnected) {
        throw new PostgresError('PostgreSQL client is not connected', { code: '08003' });
      }
      if (this.replicationActive) {
        throw new PostgresError('A replication stream is active on this connection', { code: '55000' });
      }
      if (this.options.replication !== undefined && parameters !== undefined) {
        throw new PostgresError('Replication connections only support the simple-query protocol', { code: '0A000' });
      }

      if (parameters === undefined) {
        await this.send(encodeBackendMessage('Q', new BufferWriter().writeCString(query).toBuffer()));
      } else {
        await this.sendExtendedQuery(query, parameters);
      }

      const results: MutableQuerySummary[] = [];
      let current: MutableQuerySummary | undefined;
      let queryError: PostgresError | undefined;
      let callbackFailure: { readonly cause: unknown } | undefined;
      let readyForQueryReceived = false;
      try {
        for (;;) {
          const message = await this.readBackendMessage();
          switch (message.type) {
            case 'T':
              if (current !== undefined) {
                throw new PostgresProtocolError('Received RowDescription before the previous command completed');
              }
              current = { columns: Object.freeze(readRowDescription(message.body)) };
              results.push(current);
              break;
            case 'D': {
              if (current === undefined) {
                throw new PostgresProtocolError('Received DataRow without a RowDescription');
              }
              const row = Object.freeze(readDataRow(message.body, current.columns));
              if (callbackFailure !== undefined) {
                break;
              }
              try {
                await onRow(Object.freeze({
                  resultIndex: results.length - 1,
                  columns: current.columns,
                  row,
                }));
              } catch (cause) {
                callbackFailure = { cause };
                try {
                  await this.cancel();
                } catch {
                  this.destroy();
                  throw cause;
                }
              }
              break;
            }
            case 'C': {
              const commandTag = readCommandTag(message.body);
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
              queryError ??= decodeErrorResponse(message.body);
              current = undefined;
              break;
            case 'Z':
              this.readReadyStatus(message.body);
              readyForQueryReceived = true;
              if (queryError?.severity === 'FATAL') {
                this.destroy();
              }
              if (callbackFailure !== undefined) {
                throw callbackFailure.cause;
              }
              if (queryError !== undefined) {
                throw queryError;
              }
              return results.map((result) => Object.freeze({
                ...result,
                columns: result.columns,
              }));
            case 'S':
              this.readParameterStatus(message.body);
              break;
            case 'K':
              this.readBackendKey(message.body);
              break;
            case 'N':
              break;
            case 'A':
              this.readNotification(message.body);
              break;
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
    source: AsyncIterable<Uint8Array> | Iterable<Uint8Array>,
  ): Promise<ClientCopyResult> {
    this.assertCopyAvailable();
    return this.enqueue(async () => {
      this.assertCopyAvailable();
      let readyForQueryReceived = false;
      let copyResponse: ClientCopyResponse | undefined;
      let commandTag: string | undefined;
      let queryError: PostgresError | undefined;
      let sourceFailure: { readonly cause: unknown } | undefined;
      const queryMessage = encodeBackendMessage('Q', new BufferWriter().writeCString(query).toBuffer());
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
              try {
                for await (const chunk of source) {
                  if (!(chunk instanceof Uint8Array)) {
                    throw new TypeError('COPY input chunks must be Uint8Array values');
                  }
                  await this.sendCopyData(chunk);
                }
                await this.send(encodeBackendMessage('c'));
              } catch (cause) {
                sourceFailure = { cause };
                await this.send(encodeBackendMessage(
                  'f',
                  new BufferWriter().writeCString(copyFailureMessage(cause)).toBuffer(),
                ));
              }
              break;
            case 'C':
              commandTag = readCommandTag(message.body);
              break;
            case 'E':
              queryError ??= decodeErrorResponse(message.body);
              break;
            case 'S':
              this.readParameterStatus(message.body);
              break;
            case 'K':
              this.readBackendKey(message.body);
              break;
            case 'N':
              break;
            case 'I':
              assertEmpty(message.body);
              break;
            case 'A':
              this.readNotification(message.body);
              break;
            case 'Z':
              this.readReadyStatus(message.body);
              readyForQueryReceived = true;
              if (queryError?.severity === 'FATAL') {
                this.destroy();
              }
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
      let sinkFailure: { readonly cause: unknown } | undefined;
      const queryMessage = encodeBackendMessage('Q', new BufferWriter().writeCString(query).toBuffer());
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
              if (sinkFailure === undefined) {
                try {
                  await onData(message.body);
                } catch (cause) {
                  sinkFailure = { cause };
                  await this.cancel().catch(() => undefined);
                }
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
              commandTag = readCommandTag(message.body);
              break;
            case 'E':
              queryError ??= decodeErrorResponse(message.body);
              break;
            case 'S':
              this.readParameterStatus(message.body);
              break;
            case 'K':
              this.readBackendKey(message.body);
              break;
            case 'N':
              break;
            case 'I':
              assertEmpty(message.body);
              break;
            case 'A':
              this.readNotification(message.body);
              break;
            case 'Z':
              this.readReadyStatus(message.body);
              readyForQueryReceived = true;
              if (queryError?.severity === 'FATAL') {
                this.destroy();
              }
              if (sinkFailure !== undefined) {
                throw sinkFailure.cause;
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
    return new PgOutputReplicationStream(replication, options);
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
    const socket = createClientSocket(this.options);
    socket.on('error', () => undefined);
    const timeout = this.options.connectionTimeoutMs ?? 10_000;
    if (timeout > 0) {
      socket.setTimeout(timeout, () => socket.destroy(new Error('PostgreSQL cancellation connection timed out')));
    }
    try {
      await once(socket, 'connect');
      socket.setTimeout(0);
      const packet = Buffer.allocUnsafe(12 + key.secretKey.length);
      packet.writeInt32BE(packet.length, 0);
      packet.writeInt32BE(cancelRequestCode, 4);
      packet.writeUInt32BE(key.processId, 8);
      key.secretKey.copy(packet, 12);
      await writeStream(socket, packet);
      socket.end();
    } catch (cause) {
      socket.destroy();
      throw cause;
    }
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
    this.destroyed = true;
    this.closing = true;
    this.replicationActive = false;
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

  private async initialize(): Promise<void> {
    await this.negotiateTls();
    await this.sendStartupMessage();
    let authenticationComplete = false;
    for (;;) {
      const message = await this.readBackendMessage();
      switch (message.type) {
        case 'R':
          authenticationComplete = await this.handleAuthentication(message.body) || authenticationComplete;
          break;
        case 'S':
          this.readParameterStatus(message.body);
          break;
        case 'K':
          this.readBackendKey(message.body);
          break;
        case 'v':
          this.readProtocolNegotiation(message.body);
          break;
        case 'N':
          break;
        case 'E':
          throw decodeErrorResponse(message.body);
        case 'Z':
          this.readReadyStatus(message.body);
          if (!authenticationComplete) {
            throw new PostgresProtocolError('Server became ready before authentication completed');
          }
          this.connected = true;
          return;
        default:
          throw new PostgresProtocolError('Unexpected server message during startup: ' + message.type);
      }
    }
  }

  private async negotiateTls(): Promise<void> {
    const ssl = this.options.ssl ?? false;
    if (ssl === false) {
      return;
    }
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
    if (this.reader.detach() !== 0 || this.socket.readableLength !== 0) {
      throw new PostgresProtocolError('Unexpected bytes received before the TLS handshake');
    }
    this.socket.pause();
    const sslOptions = typeof ssl === 'object' ? ssl : {};
    const host = this.options.host;
    const servername = sslOptions.servername ?? (host !== undefined && !isSocketDirectory(host) && isIP(host) === 0 ? host : undefined);
    const tlsSocket = connectTls({
      ...sslOptions,
      socket: this.socket,
      ...(servername === undefined ? {} : { servername }),
    });
    this.stream = tlsSocket;
    await once(tlsSocket, 'secureConnect');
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
    parameters.set('client_encoding', 'UTF8');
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
    await this.sendRaw(packet);
  }

  private async handleAuthentication(body: Buffer): Promise<boolean> {
    const reader = new BufferReader(body);
    const code = reader.readInt32();
    if (code === 0) {
      reader.assertDone();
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
    if (code === 10) {
      if (this.options.password === undefined) {
        throw new PostgresError('Server requested SCRAM authentication but no password was configured', { code: '28P01', severity: 'FATAL' });
      }
      const mechanisms = readSaslMechanisms(reader);
      if (!mechanisms.includes('SCRAM-SHA-256')) {
        throw new PostgresError('Server does not offer SCRAM-SHA-256', { code: '0A000', severity: 'FATAL' });
      }
      const exchange = new ScramClientExchange(
        this.options.user,
        this.options.password,
        this.options.maxScramIterations,
      );
      this.scramExchange = exchange;
      const initial = exchange.initialResponse;
      const response = new BufferWriter()
        .writeCString('SCRAM-SHA-256')
        .writeInt32(initial.length)
        .writeBytes(initial)
        .toBuffer();
      await this.send(encodeBackendMessage('p', response));
      return false;
    }
    if (code === 11) {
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

  private async sendCopyData(data: Uint8Array): Promise<void> {
    const bytes = Buffer.from(data);
    const maxPayloadBytes = this.maxMessageBytes - 4;
    for (let offset = 0; offset < bytes.length; offset += maxPayloadBytes) {
      const end = Math.min(bytes.length, offset + maxPayloadBytes);
      await this.send(encodeBackendMessage('d', bytes.subarray(offset, end)));
    }
  }

  private readParameterStatus(body: Buffer): void {
    const reader = new BufferReader(body);
    const name = reader.readCString();
    const value = reader.readCString();
    reader.assertDone();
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
    const reader = new BufferReader(body);
    const processId = reader.readUInt32();
    const channel = reader.readCString();
    const payload = reader.readCString();
    reader.assertDone();
    this.options.onNotification?.({ processId, channel, payload });
  }

  private readProtocolNegotiation(body: Buffer): void {
    const reader = new BufferReader(body);
    const selectedMinor = reader.readInt32();
    const requestedMinor = requestedProtocolMinor(this.options.protocolVersion);
    if (selectedMinor < 0 || selectedMinor > requestedMinor || (selectedMinor !== 0 && selectedMinor !== 2)) {
      throw new PostgresProtocolError('Server selected an unsupported PostgreSQL protocol minor version');
    }
    this.negotiatedProtocolMinor = selectedMinor;
    const count = reader.readInt32();
    if (count < 0) {
      throw new PostgresProtocolError('Invalid protocol negotiation option count');
    }
    for (let index = 0; index < count; index += 1) {
      reader.readCString();
    }
    reader.assertDone();
  }

  private async sendExtendedQuery(query: string, parameters: readonly ClientParameter[]): Promise<void> {
    if (parameters.length > 0x7fff) {
      throw new PostgresError('Too many query parameters', { code: '54000' });
    }
    const boundParameters = parameters.map(encodeClientParameter);
    const typed = boundParameters.some((parameter) => parameter.typeOid !== 0);
    const parseWriter = new BufferWriter().writeCString('').writeCString(query);
    parseWriter.writeInt16(typed ? boundParameters.length : 0);
    if (typed) {
      for (const parameter of boundParameters) {
        parseWriter.writeUInt32(parameter.typeOid);
      }
    }
    const parse = parseWriter.toBuffer();
    const bind = encodeBindMessageFromBound('', boundParameters);
    const execute = new BufferWriter().writeCString('').writeInt32(0).toBuffer();
    await this.send(encodeBackendMessage('P', parse));
    await this.send(bind);
    await this.send(encodeBackendMessage('E', execute));
    await this.send(encodeBackendMessage('S'));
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
        await this.send(encodeBackendMessage('Q', new BufferWriter().writeCString(command).toBuffer()));
        let commandError: PostgresError | undefined;
        for (;;) {
          const message = await this.readBackendMessage();
          switch (message.type) {
            case 'W':
              validateCopyBothResponse(message.body);
              return new PostgresReplicationStream(this.createReplicationTransport());
            case 'E':
              commandError ??= decodeErrorResponse(message.body);
              break;
            case 'Z':
              this.readReadyStatus(message.body);
              readyForQueryReceived = true;
              if (commandError?.severity === 'FATAL') {
                this.destroy();
              }
              throw commandError ?? new PostgresError('Server ended the replication command without starting a stream', { code: '08006' });
            case 'S':
              this.readParameterStatus(message.body);
              break;
            case 'K':
              this.readBackendKey(message.body);
              break;
            case 'A':
              this.readNotification(message.body);
              break;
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
          current = { columns: readRowDescription(message.body), rows: [] };
          results.push(current);
          break;
        case 'D':
          if (current === undefined) {
            throw new PostgresProtocolError('Received DataRow without a RowDescription');
          }
          current.rows.push(readDataRow(message.body, current.columns));
          break;
        case 'C': {
          const reader = new BufferReader(message.body);
          const commandTag = reader.readCString();
          reader.assertDone();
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
          queryError ??= decodeErrorResponse(message.body);
          current = undefined;
          break;
        case 'Z':
          this.readReadyStatus(message.body);
          if (queryError !== undefined) {
            throw queryError;
          }
          return results;
        case 'S':
          this.readParameterStatus(message.body);
          break;
        case 'K':
          this.readBackendKey(message.body);
          break;
        case 'N':
          break;
        case 'A':
          this.readNotification(message.body);
          break;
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
    parameters: readonly ClientParameter[],
  ): Promise<readonly ClientQueryResult[]> {
    if (!this.isConnected) {
      throw new PostgresError('PostgreSQL client is not connected', { code: '08003' });
    }
    const bindMessage = encodeBindMessage(name, parameters);
    const executeMessage = encodeBackendMessage('E', new BufferWriter().writeCString('').writeInt32(0).toBuffer());
    const syncMessage = encodeBackendMessage('S');
    return this.enqueue(async () => {
      if (!this.isConnected) {
        throw new PostgresError('PostgreSQL client is not connected', { code: '08003' });
      }
      if (this.replicationActive) {
        throw new PostgresError('A replication stream is active on this connection', { code: '55000' });
      }
      await this.send(bindMessage);
      await this.send(executeMessage);
      await this.send(syncMessage);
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
    const closeMessage = encodeBackendMessage(
      'C',
      new BufferWriter().writeBytes(Buffer.from('S')).writeCString(name).toBuffer(),
    );
    const syncMessage = encodeBackendMessage('S');
    return this.enqueue(async () => {
      if (!this.isConnected) {
        throw new PostgresError('PostgreSQL client is not connected', { code: '08003' });
      }
      if (this.replicationActive) {
        throw new PostgresError('A replication stream is active on this connection', { code: '55000' });
      }
      await this.send(closeMessage);
      await this.send(syncMessage);
      await this.readCloseReady();
    });
  }

  private async readPreparedStatementReady(): Promise<void> {
    let parseComplete = false;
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
          case 'E':
            queryError ??= decodeErrorResponse(message.body);
            break;
          case 'S':
            this.readParameterStatus(message.body);
            break;
          case 'K':
            this.readBackendKey(message.body);
            break;
          case 'N':
            break;
          case 'A':
            this.readNotification(message.body);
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
            if (!parseComplete) {
              this.destroy();
              throw new PostgresProtocolError('Server became ready without completing the prepared statement');
            }
            return;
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
            queryError ??= decodeErrorResponse(message.body);
            break;
          case 'S':
            this.readParameterStatus(message.body);
            break;
          case 'K':
            this.readBackendKey(message.body);
            break;
          case 'N':
            break;
          case 'A':
            this.readNotification(message.body);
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

  private async readBackendMessage(): Promise<BackendMessage> {
    const header = await this.reader.readExactly(5);
    const type = header.toString('ascii', 0, 1);
    const length = header.readUInt32BE(1);
    if (length < 4) {
      throw new PostgresProtocolError('Invalid PostgreSQL backend message length');
    }
    if (length > this.maxMessageBytes) {
      throw new PostgresError('PostgreSQL backend message exceeds the configured size limit', { code: '54000', severity: 'FATAL' });
    }
    return { type, body: await this.reader.readExactly(length - 4) };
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
  if (options.protocolVersion !== undefined && options.protocolVersion !== '3.0' && options.protocolVersion !== '3.2') {
    throw new TypeError('protocolVersion must be "3.0" or "3.2"');
  }
  if (options.user.length === 0 || options.user.includes('\0')) {
    throw new TypeError('A non-empty PostgreSQL user name is required');
  }
  if (options.password?.includes('\0') === true) {
    throw new TypeError('PostgreSQL passwords cannot contain a zero byte');
  }
  if (options.host !== undefined && (options.host.length === 0 || options.host.includes('\0'))) {
    throw new TypeError('PostgreSQL host must be non-empty and contain no zero byte');
  }
  if (options.socketPath !== undefined && !isValidSocketPath(options.socketPath)) {
    throw new TypeError('PostgreSQL socketPath must be non-empty and contain no embedded zero byte');
  }
  if (options.port !== undefined && (!Number.isInteger(options.port) || options.port < 0 || options.port > 65535)) {
    throw new RangeError('PostgreSQL port must be between 0 and 65535');
  }
  if (options.connectionTimeoutMs !== undefined && (!Number.isFinite(options.connectionTimeoutMs) || options.connectionTimeoutMs < 0 || options.connectionTimeoutMs > 0x7fffffff)) {
    throw new RangeError('connectionTimeoutMs must be between 0 and 2147483647 milliseconds');
  }
  if (options.maxMessageBytes !== undefined && (!Number.isSafeInteger(options.maxMessageBytes) || options.maxMessageBytes < 8 || options.maxMessageBytes > 0x7fffffff)) {
    throw new RangeError('maxMessageBytes must be between 8 and 2147483647');
  }
  if (options.maxBufferedBytes !== undefined && (!Number.isSafeInteger(options.maxBufferedBytes) || options.maxBufferedBytes < 8)) {
    throw new RangeError('maxBufferedBytes must be an integer of at least 8');
  }
  const maxMessageBytes = options.maxMessageBytes ?? 64 * 1024 * 1024;
  const maxBufferedBytes = options.maxBufferedBytes ?? Math.max(maxMessageBytes + 64 * 1024, 1024 * 1024);
  if (maxBufferedBytes < maxMessageBytes) {
    throw new RangeError('maxBufferedBytes must be at least maxMessageBytes');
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

function postgresSocketPath(host: string, port: number): string | undefined {
  const fileName = '.s.PGSQL.' + String(port);
  if (host.startsWith('@')) {
    const directory = host.slice(1) || '/';
    return '\0' + join(directory, fileName);
  }
  return isAbsolute(host) ? join(host, fileName) : undefined;
}

function isSocketDirectory(host: string): boolean {
  return host.startsWith('@') || isAbsolute(host);
}

function isValidSocketPath(path: string): boolean {
  return path.length > 1 && (!path.includes('\0') || (path.startsWith('\0') && path.indexOf('\0', 1) === -1));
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
  const inner = createHash('md5').update(password, 'utf8').update(username, 'utf8').digest('hex');
  const outer = createHash('md5').update(inner, 'ascii').update(salt).digest('hex');
  return 'md5' + outer;
}

function encodeClientParameter(value: ClientParameter): BoundParameter {
  if (value === null) {
    return { value: null, format: 0, typeOid: 0 };
  }
  if (isBoundParameter(value)) {
    if (value.value !== null && !Buffer.isBuffer(value.value)) {
      throw new TypeError('Bound parameter values must be Buffers or null');
    }
    if (value.format !== 0 && value.format !== 1) {
      throw new TypeError('Bound parameter format must be text (0) or binary (1)');
    }
    if (!Number.isSafeInteger(value.typeOid) || value.typeOid < 0 || value.typeOid > 0xffff_ffff) {
      throw new RangeError('Bound parameter typeOid must be an unsigned 32-bit integer');
    }
    return value;
  }
  return { value: Buffer.from(parameterToText(value), 'utf8'), format: 0, typeOid: 0 };
}

function validatePreparedParameters(
  parameters: readonly ClientParameter[],
  parameterTypes: readonly number[],
): void {
  if (parameterTypes.length > 0 && parameters.length !== parameterTypes.length) {
    throw new PostgresError('Prepared statement parameter count does not match its declared parameter types', { code: '08P01' });
  }
  for (let index = 0; index < parameters.length; index += 1) {
    const parameter = parameters[index];
    if (parameter === undefined || !isBoundParameter(parameter) || parameter.typeOid === 0) {
      continue;
    }
    if (parameterTypes[index] !== parameter.typeOid) {
      throw new TypeError('Prepared statement parameter OIDs are fixed when prepare() is called');
    }
  }
}

function encodeBindMessage(statementName: string, parameters: readonly ClientParameter[]): Buffer {
  if (parameters.length > 0x7fff) {
    throw new PostgresError('Too many query parameters', { code: '54000' });
  }
  return encodeBindMessageFromBound(statementName, parameters.map(encodeClientParameter));
}

function encodeBindMessageFromBound(statementName: string, boundParameters: readonly BoundParameter[]): Buffer {
  const formats = new Set(boundParameters.map((parameter) => parameter.format));
  const bindWriter = new BufferWriter()
    .writeCString('')
    .writeCString(statementName)
    .writeInt16(formats.size === 0 || (formats.size === 1 && formats.has(0)) ? 0 : formats.size === 1 ? 1 : boundParameters.length);
  if (formats.size === 1 && !formats.has(0)) {
    bindWriter.writeInt16(boundParameters[0]?.format ?? 0);
  } else if (formats.size > 1) {
    for (const parameter of boundParameters) {
      bindWriter.writeInt16(parameter.format);
    }
  }
  bindWriter.writeInt16(boundParameters.length);
  for (const parameter of boundParameters) {
    if (parameter.value === null) {
      bindWriter.writeInt32(-1);
    } else {
      bindWriter.writeInt32(parameter.value.length).writeBytes(parameter.value);
    }
  }
  bindWriter.writeInt16(0);
  return encodeBackendMessage('B', bindWriter.toBuffer());
}

function isBoundParameter(value: ClientParameter): value is BoundParameter {
  return typeof value === 'object' && value !== null && !(value instanceof Date);
}

function parameterToText(value: Exclude<ClientParameter, BoundParameter | null>): string {
  if (value instanceof Date) {
    if (!Number.isFinite(value.getTime())) {
      throw new TypeError('Invalid Date query parameter');
    }
    return value.toISOString();
  }
  if (typeof value === 'boolean') {
    return value ? 'true' : 'false';
  }
  return String(value);
}

function readRowDescription(body: Buffer): ClientResultColumn[] {
  const reader = new BufferReader(body);
  const count = reader.readInt16();
  if (count < 0) {
    throw new PostgresProtocolError('Invalid RowDescription column count');
  }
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

function readDataRow(body: Buffer, columns: readonly ClientResultColumn[]): ClientFieldValue[] {
  const reader = new BufferReader(body);
  const count = reader.readInt16();
  if (count < 0 || count !== columns.length) {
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
    values.push(columns[index]?.format === 1 ? Buffer.from(bytes) : bytes.toString('utf8'));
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

function readCommandTag(body: Buffer): string {
  const reader = new BufferReader(body);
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
  const count = reader.readInt16();
  if (count < 0 || count > Math.floor(reader.remaining / 2)) {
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

function copyFailureMessage(cause: unknown): string {
  const message = cause instanceof Error ? cause.message : String(cause);
  return message.replace(/\0/g, '').slice(0, 1024) || 'COPY input failed';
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
  const columnCount = reader.readInt16();
  if (columnCount < 0) {
    throw new PostgresProtocolError('Invalid CopyBothResponse column count');
  }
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

function writeStream(stream: Duplex, data: Buffer): Promise<void> {
  return new Promise<void>((resolve, reject) => {
    if (stream.destroyed) {
      reject(new Error('Connection is closed'));
      return;
    }
    stream.write(data, (error?: Error | null) => {
      if (error != null) {
        reject(error);
      } else {
        resolve();
      }
    });
  });
}
