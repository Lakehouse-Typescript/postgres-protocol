import { randomBytes } from 'node:crypto';
import { debuglog } from 'node:util';
import { TLSSocket, type SecureContext } from 'node:tls';
import type { Socket } from 'node:net';
import type { Duplex } from 'node:stream';
import { PostgresError, PostgresProtocolError } from './errors.js';
import { createScramChallenge, parseScramVerifier } from './scram.js';
import type {
  BoundParameter,
  PostgresProtocolServerOptions,
  QueryDescription,
  QueryResult,
  QueryRows,
  QueryRow,
  ScramVerifier,
  SessionContext,
  StartupRequest,
  WireFormat,
} from './types.js';
import { BufferReader, BufferWriter, encodeBackendMessage } from './protocol/codec.js';
import {
  dataRowMessageLength,
  encodeDataRowInto,
  encodeErrorResponse,
  encodeParameterDescription,
  encodeParameterStatus,
  encodeReadyForQuery,
  encodeRowDescription,
  expandFormats,
} from './protocol/messages.js';
import { SocketReader } from './protocol/socket-reader.js';
import { writeStream } from './protocol/socket-writer.js';

const connectionDebug = debuglog('postgres-protocol:connection');
const sslRequestCode = 80877103;
const cancelRequestCode = 80877102;
const gssEncRequestCode = 80877104;
const maxStartupPacketBytes = 10_000;
const maxAuthenticationMessageBytes = 64 * 1024;
const outputBatchBytes = 64 * 1024;

class OutputBatch {
  private readonly buffer = Buffer.allocUnsafe(outputBatchBytes);
  private bufferedBytes = 0;

  constructor(private readonly send: (data: Buffer) => Promise<void>) {}

  appendRow(row: QueryRow, columnCount: number, formats: readonly WireFormat[]): Promise<void> | undefined {
    if (columnCount === 1 && row.length === 1 && (formats.length === 0 || formats.length === 1) && (formats[0] ?? 0) === 0) {
      const value = row[0];
      if (value === undefined) {
        throw new PostgresError('Query row contains an undefined value');
      }
      if (value === null) {
        return this.appendSingleColumnNull();
      }
      if (typeof value === 'string') {
        return this.appendSingleColumnText(value);
      }
    }
    const messageLength = dataRowMessageLength(row, columnCount, formats);
    if (messageLength > this.buffer.length) {
      const sendRow = (): Promise<void> => {
        const message = Buffer.allocUnsafe(messageLength);
        encodeDataRowInto(message, 0, row, columnCount, formats, messageLength);
        return this.send(message);
      };
      const flush = this.flush();
      return flush === undefined ? sendRow() : flush.then(sendRow);
    }
    if (this.bufferedBytes + messageLength > this.buffer.length) {
      const flush = this.flush();
      if (flush !== undefined) {
        return flush.then(async () => {
          await this.appendEncodedRow(row, columnCount, formats, messageLength);
        });
      }
    }
    return this.appendEncodedRow(row, columnCount, formats, messageLength);
  }

  appendMessage(message: Buffer): Promise<void> | undefined {
    if (message.length > this.buffer.length) {
      const flush = this.flush();
      return flush === undefined ? this.send(message) : flush.then(() => this.send(message));
    }
    if (this.bufferedBytes + message.length > this.buffer.length) {
      const flush = this.flush();
      if (flush !== undefined) {
        return flush.then(() => this.appendMessage(message));
      }
    }
    message.copy(this.buffer, this.bufferedBytes);
    this.bufferedBytes += message.length;
    if (this.bufferedBytes === this.buffer.length) {
      return this.flush();
    }
    return undefined;
  }

  private appendEncodedRow(
    row: QueryRow,
    columnCount: number,
    formats: readonly WireFormat[],
    messageLength: number,
  ): Promise<void> | undefined {
    encodeDataRowInto(this.buffer, this.bufferedBytes, row, columnCount, formats, messageLength);
    this.bufferedBytes += messageLength;
    if (this.bufferedBytes === this.buffer.length) {
      return this.flush();
    }
    return undefined;
  }

  private appendSingleColumnText(value: string): Promise<void> | undefined {
    const fieldLength = Buffer.byteLength(value, 'utf8');
    const messageLength = fieldLength + 11;
    if (messageLength > this.buffer.length) {
      const sendRow = (): Promise<void> => {
        const message = Buffer.allocUnsafe(messageLength);
        writeSingleColumnHeader(message, 0, messageLength, fieldLength);
        message.write(value, 11, fieldLength, 'utf8');
        return this.send(message);
      };
      const flush = this.flush();
      return flush === undefined ? sendRow() : flush.then(sendRow);
    }
    if (this.bufferedBytes + messageLength > this.buffer.length) {
      const flush = this.flush();
      if (flush !== undefined) {
        return flush.then(async () => {
          await this.appendSingleColumnText(value);
        });
      }
    }
    writeSingleColumnHeader(this.buffer, this.bufferedBytes, messageLength, fieldLength);
    this.buffer.write(value, this.bufferedBytes + 11, fieldLength, 'utf8');
    this.bufferedBytes += messageLength;
    if (this.bufferedBytes === this.buffer.length) {
      return this.flush();
    }
    return undefined;
  }

  private appendSingleColumnNull(): Promise<void> | undefined {
    const messageLength = 11;
    if (this.bufferedBytes + messageLength > this.buffer.length) {
      const flush = this.flush();
      if (flush !== undefined) {
        return flush.then(() => this.appendSingleColumnNull());
      }
    }
    writeSingleColumnHeader(this.buffer, this.bufferedBytes, messageLength, -1);
    this.bufferedBytes += messageLength;
    if (this.bufferedBytes === this.buffer.length) {
      return this.flush();
    }
    return undefined;
  }

  flush(): Promise<void> | undefined {
    if (this.bufferedBytes === 0) {
      return undefined;
    }
    const bufferedBytes = this.bufferedBytes;
    return this.send(this.buffer.subarray(0, bufferedBytes)).then(() => {
      this.bufferedBytes = 0;
    });
  }
}

function writeSingleColumnHeader(target: Buffer, offset: number, messageLength: number, fieldLength: number): void {
  target.writeUInt8(0x44, offset);
  target.writeInt32BE(messageLength - 1, offset + 1);
  target.writeInt16BE(1, offset + 5);
  target.writeInt32BE(fieldLength, offset + 7);
}

interface ConnectionCallbacks {
  readonly fakeVerifier: (username: string) => ScramVerifier;
  readonly registerSession: (context: SessionContext, secretKeyBytes: Buffer, cancel: () => void) => void;
  readonly unregisterSession: (context: SessionContext) => void;
  readonly reportError: (error: Error, context?: SessionContext) => void;
  readonly cancelRequest: (processId: number, secretKey: Buffer) => void;
}

interface FrontendMessage {
  readonly type: string;
  readonly body: Buffer;
}

interface PreparedStatement {
  readonly query: string;
  readonly parameterTypes: readonly number[];
  description: QueryDescription | undefined;
}

interface Portal {
  readonly statement: PreparedStatement;
  readonly parameters: readonly BoundParameter[];
  readonly resultFormats: readonly WireFormat[];
  description: QueryDescription | undefined;
  descriptionSent: boolean;
  result: QueryResult | undefined;
  rows: AsyncIterator<QueryRow> | undefined;
  pendingRow: QueryRow | undefined;
  complete: boolean;
  queryController: AbortController | undefined;
}

type StartupPacket = { readonly request: StartupRequest } | { readonly cancelled: true };

export class PostgresConnection {
  private stream: Duplex;
  private reader: SocketReader;
  private secure = false;
  private tlsHandshakeStarted = false;
  private context: SessionContext | undefined;
  private activeQuery: AbortController | undefined;
  private readonly statements = new Map<string, PreparedStatement>();
  private readonly portals = new Map<string, Portal>();
  private skipUntilSync = false;
  private registered = false;
  private sslRequested = false;
  private gssEncRequested = false;
  private readonly maxMessageBytes: number;
  private readonly maxBufferedBytes: number;
  private negotiatedProtocolMinor = 0;

  constructor(
    private readonly socket: Socket,
    private readonly options: PostgresProtocolServerOptions,
    private readonly secureContext: SecureContext | undefined,
    private readonly callbacks: ConnectionCallbacks,
  ) {
    this.stream = socket;
    this.maxMessageBytes = options.maxMessageBytes ?? 64 * 1024 * 1024;
    this.maxBufferedBytes = options.maxBufferedBytes ?? Math.max(this.maxMessageBytes + 64 * 1024, 1024 * 1024);
    this.reader = new SocketReader(socket, this.maxBufferedBytes);
  }

  async run(): Promise<void> {
    const authenticationTimeoutMs = this.options.authenticationTimeoutMs ?? 60_000;
    const authenticationTimer = authenticationTimeoutMs === 0
      ? undefined
      : setTimeout(() => this.socket.destroy(new Error('PostgreSQL startup and authentication timed out')), authenticationTimeoutMs);
    authenticationTimer?.unref?.();
    try {
      this.socket.setNoDelay(true);
      connectionDebug('accepted %s:%s', this.socket.remoteAddress ?? '', String(this.socket.remotePort ?? ''));
      const packet = await this.readStartupPacket();
      if ('cancelled' in packet) {
        return;
      }
      if (this.options.requireTls === true && !this.secure) {
        throw new PostgresError('A TLS connection is required', { code: '28000', severity: 'FATAL' });
      }
      if (packet.request.parameters.client_encoding !== undefined && !isUtf8Encoding(packet.request.parameters.client_encoding)) {
        throw new PostgresError('This server session uses UTF8 client encoding', { code: '0A000', severity: 'FATAL' });
      }
      await this.negotiateProtocol(packet.request);
      const keys = createBackendKeys(this.negotiatedProtocolMinor);
      this.context = {
        user: packet.request.user,
        database: packet.request.database,
        startupParameters: packet.request.parameters,
        processId: keys.processId,
        secretKey: keys.secretKey,
        transactionStatus: 'I',
      };
      connectionDebug('startup user=%s database=%s protocol=%d.%d tls=%s', packet.request.user, packet.request.database, packet.request.protocolMajor, packet.request.protocolMinor, String(this.secure));
      await this.authenticate(packet.request);
      clearTimeout(authenticationTimer);
      await this.options.onConnect?.(this.context);
      await this.writeStartupStatus(packet.request);
      this.callbacks.registerSession(this.context, keys.secretKeyBytes, () => this.activeQuery?.abort());
      this.registered = true;
      await this.send(encodeBackendMessage('K', new BufferWriter().writeUInt32(keys.processId).writeBytes(keys.secretKeyBytes).toBuffer()));
      await this.sendReadyForQuery();
      await this.messageLoop();
    } catch (cause) {
      const error = toError(cause);
      this.callbacks.reportError(error, this.context);
      if ((!this.tlsHandshakeStarted || this.secure) && !this.socket.destroyed && !this.stream.destroyed) {
        try {
          await this.send(encodeErrorResponse(error));
        } catch {
          this.socket.destroy();
        }
      }
    } finally {
      clearTimeout(authenticationTimer);
      this.activeQuery?.abort();
      if (this.registered && this.context !== undefined) {
        this.callbacks.unregisterSession(this.context);
      }
      this.reader.detach();
      this.socket.destroy();
      await Promise.all(Array.from(this.portals.values(), (portal) => closePortal(portal)));
      this.portals.clear();
      this.statements.clear();
      if (this.context !== undefined) {
        try {
          await this.options.onClose?.(this.context);
        } catch (cause) {
          this.callbacks.reportError(toError(cause), this.context);
        }
      }
    }
  }

  private async readStartupPacket(): Promise<StartupPacket> {
    for (;;) {
      const lengthBytes = await this.reader.readExactly(4);
      const length = lengthBytes.readUInt32BE(0);
      this.validatePacketLength(length, 8, Math.min(maxStartupPacketBytes, this.maxMessageBytes));
      const rest = await this.reader.readExactly(length - 4);
      const packet = Buffer.concat([lengthBytes, rest], length);
      const code = packet.readInt32BE(4);
      if (code === sslRequestCode) {
        if (this.sslRequested) {
          throw new PostgresProtocolError('SSLRequest can only be sent once');
        }
        this.sslRequested = true;
        if (length !== 8) {
          throw new PostgresProtocolError('SSLRequest must be eight bytes');
        }
        this.assertNoBufferedInput('SSLRequest');
        if (this.secureContext === undefined) {
          await this.writeRaw(Buffer.from('N'));
          continue;
        }
        await this.upgradeToTls();
        continue;
      }
      if (code === gssEncRequestCode) {
        if (this.gssEncRequested) {
          throw new PostgresProtocolError('GSSENCRequest can only be sent once');
        }
        this.gssEncRequested = true;
        if (length !== 8) {
          throw new PostgresProtocolError('GSSENCRequest must be eight bytes');
        }
        this.assertNoBufferedInput('GSSENCRequest');
        await this.writeRaw(Buffer.from('N'));
        continue;
      }
      if (code === cancelRequestCode) {
        if (length < 16 || length > 268) {
          throw new PostgresProtocolError('CancelRequest must contain a 4 to 256 byte secret key');
        }
        this.callbacks.cancelRequest(packet.readUInt32BE(8), Buffer.from(packet.subarray(12)));
        return { cancelled: true };
      }
      const body = packet.subarray(4);
      const startup = this.parseStartup(body);
      return { request: startup };
    }
  }

  private parseStartup(body: Buffer): StartupRequest {
    const reader = new BufferReader(body);
    const protocol = reader.readUInt32();
    const protocolMajor = protocol >>> 16;
    const protocolMinor = protocol & 0xffff;
    if (protocolMajor !== 3) {
      throw new PostgresError('Unsupported PostgreSQL protocol major version', { code: '0A000', severity: 'FATAL' });
    }
    const parameters: Record<string, string> = {};
    let terminated = false;
    while (reader.remaining > 0) {
      const name = reader.readCString();
      if (name.length === 0) {
        terminated = true;
        break;
      }
      const value = reader.readCString();
      parameters[name] = value;
    }
    if (!terminated) {
      throw new PostgresProtocolError('Startup parameters are missing their terminator');
    }
    reader.assertDone();
    const user = parameters.user;
    if (user === undefined || user.length === 0) {
      throw new PostgresError('Startup packet must include a user', { code: '28000', severity: 'FATAL' });
    }
    return {
      protocolMajor,
      protocolMinor,
      user,
      database: parameters.database ?? user,
      parameters,
      secure: this.secure,
    };
  }

  private async negotiateProtocol(request: StartupRequest): Promise<void> {
    const unsupportedOptions = Object.keys(request.parameters).filter((name) => name.startsWith('_pq_.'));
    const configuredMinor = this.options.protocolVersion === '3.0' ? 0 : 2;
    const selectedMinor = request.protocolMinor >= 2 && configuredMinor >= 2 ? 2 : 0;
    this.negotiatedProtocolMinor = selectedMinor;
    if (request.protocolMinor === selectedMinor && unsupportedOptions.length === 0) {
      return;
    }
    const writer = new BufferWriter().writeInt32(selectedMinor).writeInt32(unsupportedOptions.length);
    for (const option of unsupportedOptions) {
      writer.writeCString(option);
    }
    await this.send(encodeBackendMessage('v', writer.toBuffer()));
  }

  private async upgradeToTls(): Promise<void> {
    if (this.reader.detach() !== 0) {
      throw new PostgresProtocolError('Unexpected input before TLS negotiation');
    }
    await this.writeRaw(Buffer.from('S'));
    this.tlsHandshakeStarted = true;
    this.socket.pause();
    const tlsSocket = new TLSSocket(this.socket, {
      isServer: true,
      secureContext: this.secureContext,
    });
    this.stream = tlsSocket;
    this.reader = new SocketReader(tlsSocket, this.maxBufferedBytes);
    await new Promise<void>((resolve, reject) => {
      const onSecure = (): void => {
        cleanup();
        this.secure = true;
        resolve();
      };
      const onError = (error: Error): void => {
        cleanup();
        reject(error);
      };
      const cleanup = (): void => {
        tlsSocket.off('secure', onSecure);
        tlsSocket.off('error', onError);
      };
      tlsSocket.once('secure', onSecure);
      tlsSocket.once('error', onError);
      tlsSocket.resume();
    });
    connectionDebug('TLS established');
  }

  private async authenticate(request: StartupRequest): Promise<void> {
    if (this.options.authentication.mode === 'trust') {
      await this.sendAuthCode(0);
      return;
    }
    let verifier: ScramVerifier | null;
    try {
      verifier = await this.options.authentication.getVerifier(request);
      if (verifier !== null) {
        verifier = parseScramVerifier(verifier);
      }
    } catch (cause) {
      this.callbacks.reportError(toError(cause), this.context);
      throw new PostgresError('Authentication configuration could not be loaded', { code: '28000', severity: 'FATAL' });
    }
    const knownUser = verifier !== null;
    const exchange = createScramChallenge(verifier ?? this.callbacks.fakeVerifier(request.user));
    const mechanisms = new BufferWriter()
      .writeInt32(10)
      .writeCString('SCRAM-SHA-256')
      .writeBytes(Buffer.from([0]));
    await this.send(encodeBackendMessage('R', mechanisms.toBuffer()));
    const firstMessage = await this.readFrontendMessage(maxAuthenticationMessageBytes);
    const clientFirst = this.readSaslInitialResponse(firstMessage);
    let serverFirst: Buffer;
    try {
      serverFirst = exchange.receiveClientFirst(clientFirst);
    } catch (cause) {
      throw authFailure(cause);
    }
    await this.sendAuthData(11, serverFirst);
    const finalMessage = await this.readFrontendMessage(maxAuthenticationMessageBytes);
    if (finalMessage.type !== 'p') {
      throw new PostgresError('Expected a SCRAM authentication response', { code: '08P01', severity: 'FATAL' });
    }
    let serverFinal: Buffer;
    try {
      serverFinal = exchange.receiveClientFinal(finalMessage.body);
    } catch (cause) {
      throw authFailure(cause);
    }
    if (!knownUser) {
      throw new PostgresError('Password authentication failed', { code: '28P01', severity: 'FATAL' });
    }
    await this.sendAuthData(12, serverFinal);
    await this.sendAuthCode(0);
  }

  private readSaslInitialResponse(message: FrontendMessage): Buffer {
    if (message.type !== 'p') {
      throw new PostgresError('Expected a SASL initial response', { code: '08P01', severity: 'FATAL' });
    }
    const reader = new BufferReader(message.body);
    const mechanism = reader.readCString();
    if (mechanism !== 'SCRAM-SHA-256') {
      throw new PostgresError('Unsupported SASL mechanism', { code: '0A000', severity: 'FATAL' });
    }
    const length = reader.readInt32();
    if (length < 0) {
      throw new PostgresError('SCRAM requires an initial response', { code: '08P01', severity: 'FATAL' });
    }
    const initial = reader.readBytes(length);
    reader.assertDone();
    return initial;
  }

  private async sendAuthCode(code: number): Promise<void> {
    await this.send(encodeBackendMessage('R', new BufferWriter().writeInt32(code).toBuffer()));
  }

  private async sendAuthData(code: number, data: Buffer): Promise<void> {
    await this.send(encodeBackendMessage('R', new BufferWriter().writeInt32(code).writeBytes(data).toBuffer()));
  }

  private async writeStartupStatus(request: StartupRequest): Promise<void> {
    const statuses: Record<string, string> = {
      server_version: this.options.serverVersion ?? '19.0',
      server_encoding: 'UTF8',
      client_encoding: 'UTF8',
      DateStyle: 'ISO, MDY',
      integer_datetimes: 'on',
      standard_conforming_strings: 'on',
      application_name: request.parameters.application_name ?? '',
      is_superuser: 'off',
      session_authorization: request.user,
      ...this.options.parameterStatus,
    };
    for (const [name, value] of Object.entries(statuses)) {
      await this.send(encodeParameterStatus(name, value));
    }
  }

  private async messageLoop(): Promise<void> {
    for (;;) {
      const message = await this.readFrontendMessage();
      connectionDebug('frontend message %s bytes=%d', message.type, message.body.length);
      if (message.type === 'X') {
        this.assertEmptyBody(message.body);
        return;
      }
      if (this.skipUntilSync) {
        if (message.type === 'S') {
          await this.handleSync(message.body);
          this.skipUntilSync = false;
        }
        continue;
      }
      try {
        await this.handleMessage(message);
      } catch (cause) {
        const error = toError(cause);
        this.callbacks.reportError(error, this.context);
        if (this.context?.transactionStatus === 'T') {
          this.context.transactionStatus = 'E';
        }
        await this.send(encodeErrorResponse(error));
        if (error instanceof PostgresError && error.severity === 'FATAL') {
          return;
        }
        if (message.type === 'F') {
          await this.sendReadyForQuery();
        } else {
          this.skipUntilSync = true;
        }
      }
    }
  }

  private async handleMessage(message: FrontendMessage): Promise<void> {
    switch (message.type) {
      case 'Q':
        await this.handleSimpleQuery(message.body);
        return;
      case 'P':
        await this.handleParse(message.body);
        return;
      case 'B':
        await this.handleBind(message.body);
        return;
      case 'D':
        await this.handleDescribe(message.body);
        return;
      case 'E':
        await this.handleExecute(message.body);
        return;
      case 'C':
        await this.handleClose(message.body);
        return;
      case 'S':
        await this.handleSync(message.body);
        return;
      case 'H':
        this.assertEmptyBody(message.body);
        return;
      case 'F':
        throw new PostgresError('Function-call protocol is not enabled', { code: '0A000' });
      default:
        throw new PostgresProtocolError('Unknown frontend message type');
    }
  }

  private async handleSimpleQuery(body: Buffer): Promise<void> {
    const reader = new BufferReader(body);
    const query = reader.readCString();
    reader.assertDone();
    await this.closePortalByName('');
    if (query.trim().length === 0) {
      await this.send(encodeBackendMessage('I'));
      await this.sendReadyForQuery();
      return;
    }
    try {
      await this.withQuerySignal(async (signal) => {
        const output = await this.options.execute({
          input: { mode: 'simple', query, parameters: [] },
          context: this.requireContext(),
          signal,
        });
        const results: readonly QueryResult[] = Array.isArray(output) ? output as readonly QueryResult[] : [output as QueryResult];
        if (results.length === 0) {
          await this.send(encodeBackendMessage('I'), signal);
        }
        for (const result of results) {
          await this.writeResult(result, [], signal);
        }
      });
    } catch (cause) {
      const error = toError(cause);
      this.callbacks.reportError(error, this.context);
      if (error instanceof PostgresError && error.severity === 'FATAL') {
        throw error;
      }
      if (this.context?.transactionStatus === 'T') {
        this.context.transactionStatus = 'E';
      }
      await this.send(encodeErrorResponse(error));
    }
    if (this.context?.transactionStatus === 'I') {
      await this.closeAllPortals();
    }
    await this.sendReadyForQuery();
  }

  private async handleSync(body: Buffer): Promise<void> {
    this.assertEmptyBody(body);
    if (this.context?.transactionStatus === 'I') {
      await this.closeAllPortals();
    }
    await this.sendReadyForQuery();
  }

  private async handleParse(body: Buffer): Promise<void> {
    const reader = new BufferReader(body);
    const name = reader.readCString();
    const query = reader.readCString();
    const count = reader.readInt16();
    if (count < 0) {
      throw new PostgresProtocolError('Invalid Parse parameter type count');
    }
    const parameterTypes: number[] = [];
    for (let index = 0; index < count; index += 1) {
      parameterTypes.push(reader.readUInt32());
    }
    reader.assertDone();
    if (name.length > 0 && this.statements.has(name)) {
      throw new PostgresError('Prepared statement already exists', { code: '42P05' });
    }
    const statement: PreparedStatement = { query, parameterTypes, description: undefined };
    await this.describeStatement(statement);
    const replacedStatement = name.length === 0 ? this.statements.get('') : undefined;
    this.statements.set(name, statement);
    if (name.length === 0) {
      for (const [portalName, portal] of this.portals) {
        if (portal.statement === replacedStatement) {
          this.portals.delete(portalName);
          await closePortal(portal);
        }
      }
    }
    await this.send(encodeBackendMessage('1'));
  }

  private async handleBind(body: Buffer): Promise<void> {
    const reader = new BufferReader(body);
    const portalName = reader.readCString();
    const statementName = reader.readCString();
    const statement = this.statements.get(statementName);
    if (statement === undefined) {
      throw new PostgresError('Prepared statement does not exist', { code: '26000' });
    }
    const parameterFormats = readFormatCodes(reader);
    const parameterCount = reader.readInt16();
    if (parameterCount < 0) {
      throw new PostgresProtocolError('Invalid Bind parameter count');
    }
    const parameterValues: (Buffer | null)[] = [];
    for (let index = 0; index < parameterCount; index += 1) {
      const length = reader.readInt32();
      parameterValues.push(length === -1 ? null : reader.readBytes(length));
    }
    const resultFormats = readFormatCodes(reader);
    reader.assertDone();
    if (portalName.length > 0 && this.portals.has(portalName)) {
      throw new PostgresError('Portal already exists', { code: '42P03' });
    }
    if (portalName.length === 0) {
      await this.closePortalByName('');
    }
    const description = await this.describeStatement(statement);
    if (description.parameterTypes.length > 0 && parameterValues.length !== description.parameterTypes.length) {
      throw new PostgresError(
        'Bind message supplies ' + String(parameterValues.length)
          + ' parameters, but the prepared statement requires ' + String(description.parameterTypes.length),
        { code: '08P01' },
      );
    }
    if (description.columns !== undefined) {
      expandFormats(resultFormats, description.columns.length);
    }
    const expandedParameterFormats = expandFormats(parameterFormats, parameterValues.length);
    const parameters = parameterValues.map((value, index): BoundParameter => ({
      value,
      format: expandedParameterFormats[index] ?? 0,
      typeOid: description.parameterTypes[index] ?? 0,
    }));
    const portal: Portal = {
      statement,
      parameters,
      resultFormats,
      description,
      descriptionSent: false,
      result: undefined,
      rows: undefined,
      pendingRow: undefined,
      complete: false,
      queryController: undefined,
    };
    this.portals.set(portalName, portal);
    await this.send(encodeBackendMessage('2'));
  }

  private async handleDescribe(body: Buffer): Promise<void> {
    const reader = new BufferReader(body);
    const target = reader.readBytes(1).toString('ascii');
    const name = reader.readCString();
    reader.assertDone();
    if (target === 'S') {
      const statement = this.statements.get(name);
      if (statement === undefined) {
        throw new PostgresError('Prepared statement does not exist', { code: '26000' });
      }
      const description = await this.describeStatement(statement);
      await this.send(encodeParameterDescription(description.parameterTypes));
      if (description.columns === undefined) {
        await this.send(encodeBackendMessage('n'));
      } else {
        await this.send(encodeRowDescription(description.columns, []));
      }
      return;
    }
    if (target === 'P') {
      const portal = this.portals.get(name);
      if (portal === undefined) {
        throw new PostgresError('Portal does not exist', { code: '34000' });
      }
      const description = await this.describePortal(portal);
      if (description.columns === undefined) {
        await this.send(encodeBackendMessage('n'));
      } else {
        await this.send(encodeRowDescription(description.columns, portal.resultFormats));
      }
      portal.descriptionSent = true;
      return;
    }
    throw new PostgresProtocolError('Describe target must be a statement or portal');
  }

  private async handleExecute(body: Buffer): Promise<void> {
    const reader = new BufferReader(body);
    const portalName = reader.readCString();
    const maxRows = reader.readInt32();
    reader.assertDone();
    if (maxRows < 0) {
      throw new PostgresProtocolError('Invalid Execute row limit');
    }
    const portal = this.portals.get(portalName);
    if (portal === undefined) {
      throw new PostgresError('Portal does not exist', { code: '34000' });
    }
    if (portal.complete) {
      if (portal.result === undefined) {
        throw new PostgresError('Portal has no execution result');
      }
      await this.sendCommandComplete(commandTagForResult(portal.result));
      return;
    }
    try {
      await this.withQuerySignal(async (signal) => {
        if (portal.result === undefined) {
          const result = await this.loadPortalResult(portal, signal);
          this.assertPortalResultMatchesDescription(portal, result);
        }
        await this.writePortalRows(portal, maxRows, signal);
        if (portal.result?.transactionStatus !== undefined) {
          await this.updateTransactionStatus(portal.result.transactionStatus);
        }
      }, portal.queryController);
    } catch (cause) {
      const error = toError(cause);
      if (error instanceof PostgresError && error.code === '57014') {
        portal.complete = true;
        await closePortal(portal);
      }
      throw cause;
    }
  }

  private async handleClose(body: Buffer): Promise<void> {
    const reader = new BufferReader(body);
    const target = reader.readBytes(1).toString('ascii');
    const name = reader.readCString();
    reader.assertDone();
    if (target === 'S') {
      const statement = this.statements.get(name);
      if (statement === undefined) {
        throw new PostgresError('Prepared statement does not exist', { code: '26000' });
      }
      this.statements.delete(name);
    } else if (target === 'P') {
      const portal = this.portals.get(name);
      if (portal === undefined) {
        throw new PostgresError('Portal does not exist', { code: '34000' });
      }
      this.portals.delete(name);
      await closePortal(portal);
    } else {
      throw new PostgresProtocolError('Close target must be a statement or portal');
    }
    await this.send(encodeBackendMessage('3'));
  }

  private async describeStatement(statement: PreparedStatement): Promise<QueryDescription> {
    if (statement.description !== undefined) {
      return statement.description;
    }
    const described = await this.options.describe?.({
      query: statement.query,
      parameterTypes: statement.parameterTypes,
      context: this.requireContext(),
    });
    const description: QueryDescription = described ?? { parameterTypes: statement.parameterTypes };
    statement.description = description;
    return description;
  }

  private async describePortal(portal: Portal): Promise<QueryDescription> {
    if (portal.description?.columns !== undefined) {
      return portal.description;
    }
    const description = portal.description ?? await this.describeStatement(portal.statement);
    if (this.options.describe !== undefined) {
      portal.description = description;
      return description;
    }
    const queryController = new AbortController();
    portal.queryController = queryController;
    const result = await this.withQuerySignal(
      (signal) => this.loadPortalResult(portal, signal),
      queryController,
    );
    const inferredDescription: QueryDescription = result.columns === undefined
      ? { parameterTypes: description.parameterTypes }
      : { parameterTypes: description.parameterTypes, columns: result.columns };
    portal.description = inferredDescription;
    if (inferredDescription.columns !== undefined) {
      expandFormats(portal.resultFormats, inferredDescription.columns.length);
    }
    return inferredDescription;
  }

  private async loadPortalResult(portal: Portal, signal: AbortSignal): Promise<QueryResult> {
    if (portal.result !== undefined) {
      return portal.result;
    }
    const output = await this.options.execute({
      input: { mode: 'extended', query: portal.statement.query, parameters: portal.parameters },
      context: this.requireContext(),
      signal,
    });
    const results = Array.isArray(output) ? output as readonly QueryResult[] : [output as QueryResult];
    if (results.length !== 1) {
      throw new PostgresError('An extended-query portal must produce one result set', { code: '0A000' });
    }
    const result = results[0];
    if (result === undefined) {
      throw new PostgresError('Query handler returned no result');
    }
    commandTagForResult(result);
    portal.result = result;
    portal.rows = createRowIterator(result.rows);
    return result;
  }

  private assertPortalResultMatchesDescription(portal: Portal, result: QueryResult): void {
    if (!portal.descriptionSent && this.options.describe === undefined) {
      return;
    }
    const described = portal.description?.columns;
    const actual = result.columns;
    if (described === undefined || actual === undefined) {
      if (described !== actual) {
        throw new PostgresError('Query result does not match its portal description');
      }
      return;
    }
    if (described.length !== actual.length) {
      throw new PostgresError('Query result column count does not match its portal description');
    }
    for (let index = 0; index < described.length; index += 1) {
      const expected = described[index];
      const column = actual[index];
      if (expected === undefined || column === undefined || expected.name !== column.name || (expected.typeOid ?? 25) !== (column.typeOid ?? 25)) {
        throw new PostgresError('Query result columns do not match the portal description');
      }
    }
  }

  private async writePortalRows(portal: Portal, maxRows: number, signal: AbortSignal): Promise<void> {
    const result = portal.result;
    const rows = portal.rows;
    if (result === undefined || rows === undefined) {
      throw new PostgresError('Portal has no execution result');
    }
    const columnCount = result.columns?.length ?? 0;
    const formats = result.columns === undefined ? [] : expandFormats(portal.resultFormats, columnCount);
    const batch = new OutputBatch((data) => this.send(data, signal));
    let sent = 0;
    try {
      while (maxRows === 0 || sent < maxRows) {
        const next = portal.pendingRow === undefined ? await waitForAbort(rows.next(), signal) : { done: false, value: portal.pendingRow };
        portal.pendingRow = undefined;
        if (next.done) {
          portal.complete = true;
          const appendComplete = batch.appendMessage(encodeBackendMessage(
            'C',
            new BufferWriter().writeCString(commandTagForResult(result)).toBuffer(),
          ));
          if (appendComplete !== undefined) {
            await appendComplete;
          }
          await batch.flush();
          return;
        }
        const row = next.value;
        if (row === undefined) {
          throw new PostgresError('Query row iterator returned no row');
        }
        const append = batch.appendRow(row, columnCount, formats);
        if (append !== undefined) {
          await append;
        }
        sent += 1;
      }
      await batch.flush();
      const next = await waitForAbort(rows.next(), signal);
      if (next.done) {
        portal.complete = true;
        await this.sendCommandComplete(commandTagForResult(result), signal);
        return;
      }
      if (next.value === undefined) {
        throw new PostgresError('Query row iterator returned no row');
      }
      portal.pendingRow = next.value;
      await this.send(encodeBackendMessage('s'), signal);
    } catch (cause) {
      await batch.flush()?.catch(() => undefined);
      throw cause;
    }
  }

  private async writeResult(result: QueryResult, formats: readonly WireFormat[], signal: AbortSignal): Promise<void> {
    const commandTag = commandTagForResult(result);
    const columns = result.columns;
    if (columns !== undefined) {
      await this.send(encodeRowDescription(columns, formats), signal);
    }
    const batch = new OutputBatch((data) => this.send(data, signal));
    let finished = false;
    try {
      const columnCount = columns?.length ?? 0;
      const resultFormats = columns === undefined ? [] : formats;
      if (Array.isArray(result.rows)) {
        for (const row of result.rows) {
          if (signal.aborted) {
            throw new Error('Aborted');
          }
          if (row === undefined) {
            throw new PostgresError('Query row iterator returned no row');
          }
          const append = batch.appendRow(row, columnCount, resultFormats);
          if (append !== undefined) {
            await append;
          }
        }
        finished = true;
      } else {
        const iterator = createRowIterator(result.rows);
        try {
          for (;;) {
            const next = await waitForAbort(iterator.next(), signal);
            if (next.done) {
              finished = true;
              break;
            }
            if (next.value === undefined) {
              throw new PostgresError('Query row iterator returned no row');
            }
            const append = batch.appendRow(next.value, columnCount, resultFormats);
            if (append !== undefined) {
              await append;
            }
          }
        } finally {
          if (!finished) {
            await closeIterator(iterator);
          }
        }
      }
    } catch (cause) {
      await batch.flush()?.catch(() => undefined);
      throw cause;
    }
    const appendComplete = batch.appendMessage(encodeBackendMessage('C', new BufferWriter().writeCString(commandTag).toBuffer()));
    if (appendComplete !== undefined) {
      await appendComplete;
    }
    await batch.flush();
    if (result.transactionStatus !== undefined) {
      await this.updateTransactionStatus(result.transactionStatus);
    }
  }

  private async updateTransactionStatus(status: 'I' | 'T' | 'E'): Promise<void> {
    const context = this.context;
    if (context === undefined) {
      return;
    }
    const previous = context.transactionStatus;
    context.transactionStatus = status;
    if (previous !== 'I' && status === 'I') {
      await this.closeAllPortals();
    }
  }

  private async closePortalByName(name: string): Promise<void> {
    const portal = this.portals.get(name);
    this.portals.delete(name);
    await closePortal(portal);
  }

  private async closeAllPortals(): Promise<void> {
    const portals = Array.from(this.portals.values());
    this.portals.clear();
    await Promise.all(portals.map((portal) => closePortal(portal)));
  }

  private async withQuerySignal<T>(
    operation: (signal: AbortSignal) => Promise<T>,
    existingController?: AbortController,
  ): Promise<T> {
    const controller = existingController ?? new AbortController();
    this.activeQuery = controller;
    try {
      return await waitForAbort(Promise.resolve().then(() => operation(controller.signal)), controller.signal);
    } catch (cause) {
      if (controller.signal.aborted) {
        throw new PostgresError('Query canceled', { code: '57014' });
      }
      throw cause;
    } finally {
      if (this.activeQuery === controller) {
        this.activeQuery = undefined;
      }
    }
  }

  private async readFrontendMessage(maxBytes = this.maxMessageBytes): Promise<FrontendMessage> {
    const header = await this.reader.readExactly(5);
    const type = header.toString('ascii', 0, 1);
    const length = header.readUInt32BE(1);
    this.validatePacketLength(length, 4, Math.min(maxBytes, this.maxMessageBytes));
    const body = await this.reader.readExactly(length - 4);
    return { type, body };
  }

  private validatePacketLength(length: number, minimum: number, maxBytes = this.maxMessageBytes): void {
    if (length < minimum) {
      throw new PostgresProtocolError('Invalid PostgreSQL message length');
    }
    if (length > maxBytes) {
      throw new PostgresError('PostgreSQL message exceeds the configured size limit', { code: '54000', severity: 'FATAL' });
    }
  }

  private assertNoBufferedInput(messageName: string): void {
    if (this.reader.bufferedLength !== 0 || this.socket.readableLength !== 0) {
      throw new PostgresProtocolError('Unexpected bytes after ' + messageName);
    }
  }

  private assertEmptyBody(body: Buffer): void {
    if (body.length !== 0) {
      throw new PostgresProtocolError('Message body must be empty');
    }
  }

  private async sendCommandComplete(tag: string, signal?: AbortSignal): Promise<void> {
    await this.send(encodeBackendMessage('C', new BufferWriter().writeCString(tag).toBuffer()), signal);
  }

  private async sendReadyForQuery(): Promise<void> {
    const status = this.context?.transactionStatus ?? 'I';
    await this.send(encodeReadyForQuery(status));
  }

  private async send(data: Buffer, signal?: AbortSignal): Promise<void> {
    if (signal?.aborted === true) {
      throw new Error('Aborted');
    }
    const write = writeStream(this.stream, data);
    await (signal === undefined ? write : waitForAbort(write, signal));
  }

  private async writeRaw(data: Buffer): Promise<void> {
    await writeStream(this.socket, data);
  }

  private requireContext(): SessionContext {
    if (this.context === undefined) {
      throw new PostgresError('Session has not completed startup', { code: '08003' });
    }
    return this.context;
  }
}

function readFormatCodes(reader: BufferReader): WireFormat[] {
  const count = reader.readInt16();
  if (count < 0) {
    throw new PostgresProtocolError('Invalid format code count');
  }
  const formats: WireFormat[] = [];
  for (let index = 0; index < count; index += 1) {
    const format = reader.readInt16();
    if (format !== 0 && format !== 1) {
      throw new PostgresProtocolError('Unsupported data format code');
    }
    formats.push(format);
  }
  return formats;
}

function createBackendKeys(protocolMinor: number): { processId: number; secretKey: number; secretKeyBytes: Buffer } {
  const processIdBytes = randomBytes(4);
  let processId = processIdBytes.readUInt32BE(0);
  if (processId === 0) {
    processId = 1;
  }
  const secretKeyBytes = randomBytes(protocolMinor >= 2 ? 32 : 4);
  return { processId, secretKey: secretKeyBytes.readUInt32BE(0), secretKeyBytes };
}

function authFailure(cause: unknown): PostgresError {
  const error = toError(cause);
  const code = error instanceof PostgresError ? error.code : '28P01';
  return new PostgresError('Password authentication failed', {
    code,
    severity: 'FATAL',
    detail: error.message,
  });
}

function isUtf8Encoding(encoding: string): boolean {
  const normalized = encoding.toLowerCase().replace(/[-_]/g, '');
  return normalized === 'utf8' || normalized === 'unicode';
}

function toError(cause: unknown): Error {
  return cause instanceof Error ? cause : new Error(String(cause));
}

function commandTagForResult(result: QueryResult): string {
  if (result.commandTag !== undefined) {
    return result.commandTag;
  }
  if (result.columns !== undefined) {
    throw new PostgresError('Query results with columns must include a command tag', { code: '22023' });
  }
  return 'OK';
}

function createRowIterator(rows: QueryRows | undefined): AsyncIterator<QueryRow> {
  if (rows === undefined) {
    return emptyRows();
  }
  if (Symbol.asyncIterator in Object(rows)) {
    return (rows as AsyncIterable<QueryRow>)[Symbol.asyncIterator]();
  }
  const values = rows as readonly QueryRow[];
  let index = 0;
  return {
    next: async () => {
      if (index >= values.length) {
        return { done: true, value: undefined };
      }
      const value = values[index];
      if (value === undefined) {
        throw new PostgresError('Query row iterator returned no row');
      }
      index += 1;
      return { done: false, value };
    },
  };
}

function emptyRows(): AsyncIterator<QueryRow> {
  return { next: async () => ({ done: true, value: undefined }) };
}

async function closePortal(portal: Portal | undefined): Promise<void> {
  await closeIterator(portal?.rows);
}

async function closeIterator(rows: AsyncIterator<QueryRow> | undefined): Promise<void> {
  if (rows?.return !== undefined) {
    try {
      await rows.return();
    } catch {
      return;
    }
  }
}

function waitForAbort<T>(operation: Promise<T>, signal: AbortSignal): Promise<T> {
  if (signal.aborted) {
    return Promise.reject(new Error('Aborted'));
  }
  return new Promise<T>((resolve, reject) => {
    const cleanup = (): void => signal.removeEventListener('abort', onAbort);
    const onAbort = (): void => {
      cleanup();
      reject(new Error('Aborted'));
    };
    signal.addEventListener('abort', onAbort, { once: true });
    operation.then(
      (value) => {
        cleanup();
        resolve(value);
      },
      (error: unknown) => {
        cleanup();
        reject(error);
      },
    );
    if (signal.aborted) {
      onAbort();
    }
  });
}
