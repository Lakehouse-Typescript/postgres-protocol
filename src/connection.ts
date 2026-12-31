import { randomBytes } from 'node:crypto';
import { debuglog } from 'node:util';
import { TLSSocket, type SecureContext } from 'node:tls';
import type { Socket } from 'node:net';
import { Duplex } from 'node:stream';
import { PostgresError, PostgresProtocolError } from './errors.js';
import { createScramChallenge, parseScramVerifier } from './scram.js';
import { tlsServerEndPoint } from './tls-channel-binding.js';
import { readOAuthToken, validateDiscoveryUrl } from './oauth.js';
import { negotiateGssEncryption } from './gss-transport.js';
import { equalPasswordResponse, md5ChallengeResponse } from './password-auth.js';
import { getPostgresTextCodec, type PostgresTextCodec, utf8Codec } from './text-encoding.js';
import type {
  BoundParameter,
  CopyFormat,
  CopyBothChannel,
  CopyBothResult,
  CopyInResult,
  CopyOutResult,
  GssEncryptionContext,
  PostgresProtocolServerOptions,
  QueryDescription,
  QueryResult,
  QueryRows,
  QueryRow,
  ResultColumn,
  ScramVerifier,
  ServerQueryResult,
  SessionContext,
  StartupRequest,
  WireFormat,
} from './types.js';
import { BufferReader, BufferWriter, encodeBackendMessage } from './protocol/codec.js';
import { decodeFunctionCall, encodeFunctionResponse } from './protocol/function-call.js';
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

  constructor(
    private readonly send: (data: Buffer) => Promise<void>,
    private readonly encoding: PostgresTextCodec,
  ) {}

  appendRow(row: QueryRow, columns: readonly ResultColumn[], formats: readonly WireFormat[]): Promise<void> | undefined {
    const columnCount = columns.length;
    if (this.encoding.name === 'UTF8' && columnCount === 1 && row.length === 1 && (formats.length === 0 || formats.length === 1) && (formats[0] ?? 0) === 0) {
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
    const messageLength = dataRowMessageLength(row, columns, formats, this.encoding);
    if (messageLength > this.buffer.length) {
      const sendRow = (): Promise<void> => {
        const message = Buffer.allocUnsafe(messageLength);
        encodeDataRowInto(message, 0, row, columns, formats, messageLength, this.encoding);
        return this.send(message);
      };
      const flush = this.flush();
      return flush === undefined ? sendRow() : flush.then(sendRow);
    }
    if (this.bufferedBytes + messageLength > this.buffer.length) {
      const flush = this.flush();
      if (flush !== undefined) {
        return flush.then(async () => {
          await this.appendEncodedRow(row, columns, formats, messageLength);
        });
      }
    }
    return this.appendEncodedRow(row, columns, formats, messageLength);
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
    columns: readonly ResultColumn[],
    formats: readonly WireFormat[],
    messageLength: number,
  ): Promise<void> | undefined {
    encodeDataRowInto(this.buffer, this.bufferedBytes, row, columns, formats, messageLength, this.encoding);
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
  result: ServerQueryResult | undefined;
  rows: AsyncIterator<QueryRow> | undefined;
  pendingRow: QueryRow | undefined;
  complete: boolean;
  copyStarted: boolean;
  queryController: AbortController | undefined;
}

type StartupPacket = { readonly request: StartupRequest } | { readonly cancelled: true };

export class PostgresConnection {
  private textCodec: PostgresTextCodec = utf8Codec;

  private get wireCodec(): PostgresTextCodec {
    return this.textCodec.name === 'SQL_ASCII'
      ? getPostgresTextCodec(this.options.parameterStatus?.server_encoding ?? 'UTF8')
      : this.textCodec;
  }
  private stream: Duplex;
  private reader: SocketReader;
  private secure = false;
  private tlsHandshakeStarted = false;
  private gssHandshakeStarted = false;
  private gssEncryptionContext: GssEncryptionContext | undefined;
  private context: SessionContext | undefined;
  private activeQuery: AbortController | undefined;
  private readonly statements = new Map<string, PreparedStatement>();
  private readonly portals = new Map<string, Portal>();
  private skipUntilSync = false;
  private discardCopyInput = false;
  private pendingFrontendMessage: Promise<FrontendMessage> | undefined;
  private registered = false;
  private sslRequested = false;
  private gssEncRequested = false;
  private readonly maxMessageBytes: number;
  private readonly maxBufferedBytes: number;
  private negotiatedProtocolMinor = 0;
  private sessionState: 'starting' | 'ready' | 'closed' = 'starting';
  private readonly startupMessages: Buffer[] = [];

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
      if (this.options.requireTls === true && !(this.stream instanceof TLSSocket)) {
        throw new PostgresError('A TLS connection is required', { code: '28000', severity: 'FATAL' });
      }
      try {
        this.textCodec = getPostgresTextCodec(packet.request.parameters.client_encoding ?? 'UTF8');
      } catch (cause) {
        if (cause instanceof PostgresError) {
          throw new PostgresError(cause.message, { code: cause.code, severity: 'FATAL' });
        }
        throw cause;
      }
      await this.negotiateProtocol(packet.request);
      const keys = createBackendKeys(this.negotiatedProtocolMinor);
      const connection = this;
      this.context = {
        user: packet.request.user,
        database: packet.request.database,
        startupParameters: packet.request.parameters,
        processId: keys.processId,
        secretKey: keys.secretKey,
        transactionStatus: 'I',
        get clientEncoding() { return connection.textCodec.name; },
        setClientEncoding: async (encoding) => this.setClientEncoding(encoding),
        sendNotification: async (channel, payload = '', processId = keys.processId) => this.sendAsyncMessage(
          encodeBackendMessage('A', new BufferWriter(this.wireCodec).writeUInt32(processId).writeCString(channel).writeCString(payload).toBuffer()),
        ),
        sendNotice: async (message, options = {}) => this.sendAsyncMessage(
          encodeErrorResponse(new PostgresError(message, { severity: 'NOTICE', code: '00000', ...options }), 'N', this.wireCodec),
        ),
      };
      connectionDebug('startup user=%s database=%s protocol=%d.%d tls=%s', packet.request.user, packet.request.database, packet.request.protocolMajor, packet.request.protocolMinor, String(this.secure));
      await this.authenticate(packet.request);
      clearTimeout(authenticationTimer);
      await this.options.onConnect?.(this.context);
      await this.writeStartupStatus(packet.request);
      this.callbacks.registerSession(this.context, keys.secretKeyBytes, () => this.activeQuery?.abort());
      this.registered = true;
      await this.send(encodeBackendMessage('K', new BufferWriter(this.wireCodec).writeUInt32(keys.processId).writeBytes(keys.secretKeyBytes).toBuffer()));
      await this.sendReadyForQuery();
      while (this.startupMessages.length > 0) {
        const message = this.startupMessages.shift();
        if (message !== undefined) await this.send(message);
      }
      this.sessionState = 'ready';
      await this.messageLoop();
    } catch (cause) {
      const error = toError(cause);
      this.callbacks.reportError(error, this.context);
      if (((!this.tlsHandshakeStarted && !this.gssHandshakeStarted) || this.secure) && !this.socket.destroyed && !this.stream.destroyed) {
        try {
          await this.send(encodeErrorResponse(toClientError(error), 'E', this.wireCodec));
        } catch {
          this.socket.destroy();
        }
      }
    } finally {
      this.sessionState = 'closed';
      this.startupMessages.length = 0;
      clearTimeout(authenticationTimer);
      this.activeQuery?.abort();
      if (this.registered && this.context !== undefined) {
        this.callbacks.unregisterSession(this.context);
      }
      this.reader.detach();
      if (this.stream !== this.socket) this.stream.destroy();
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
      if (lengthBytes[0] === 0x16 && !this.secure && !this.sslRequested && !this.gssEncRequested) {
        if (this.secureContext === undefined) {
          throw new PostgresProtocolError('Direct TLS is unavailable');
        }
        const buffered = await this.reader.readExactly(this.reader.bufferedLength);
        await this.upgradeToTls(Buffer.concat([lengthBytes, buffered]));
        continue;
      }
      const length = lengthBytes.readUInt32BE(0);
      this.validatePacketLength(length, 8, Math.min(maxStartupPacketBytes, this.maxMessageBytes));
      const rest = await this.reader.readExactly(length - 4);
      const packet = Buffer.concat([lengthBytes, rest], length);
      const code = packet.readInt32BE(4);
      if (code === sslRequestCode) {
        if (this.sslRequested || this.secure) {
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
        if (this.gssEncRequested || this.secure) {
          throw new PostgresProtocolError('GSSENCRequest can only be sent once');
        }
        this.gssEncRequested = true;
        if (length !== 8) {
          throw new PostgresProtocolError('GSSENCRequest must be eight bytes');
        }
        this.assertNoBufferedInput('GSSENCRequest');
        if (this.options.gssEncryption === undefined) {
          await this.writeRaw(Buffer.from('N'));
          continue;
        }
        let context: GssEncryptionContext;
        try {
          context = await this.options.gssEncryption.createContext();
        } catch (cause) {
          this.callbacks.reportError(toError(cause), this.context);
          throw new PostgresError('GSS encryption setup failed', { code: '08004', severity: 'FATAL' });
        }
        this.gssHandshakeStarted = true;
        await this.writeRaw(Buffer.from('G'));
        this.stream = await negotiateGssEncryption(this.socket, this.reader, context, false);
        this.reader = new SocketReader(this.stream, this.maxBufferedBytes);
        this.gssEncryptionContext = context;
        this.secure = true;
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
    const reader = new BufferReader(body, this.wireCodec);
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
    const writer = new BufferWriter(this.wireCodec).writeUInt32(0x00030000 | selectedMinor).writeInt32(unsupportedOptions.length);
    for (const option of unsupportedOptions) {
      writer.writeCString(option);
    }
    await this.send(encodeBackendMessage('v', writer.toBuffer()));
  }

  private async upgradeToTls(directInput?: Buffer): Promise<void> {
    if (this.reader.detach() !== 0) {
      throw new PostgresProtocolError('Unexpected input before TLS negotiation');
    }
    if (directInput === undefined) await this.writeRaw(Buffer.from('S'));
    this.tlsHandshakeStarted = true;
    this.socket.pause();
    let transport: Duplex = this.socket;
    if (directInput !== undefined) {
      this.socket.unshift(directInput);
      transport = Duplex.from({ readable: this.socket, writable: this.socket });
    }
    const tlsSocket = new TLSSocket(transport, {
      isServer: true,
      secureContext: this.secureContext,
      ALPNProtocols: ['postgresql'],
    });
    this.stream = tlsSocket;
    this.reader = new SocketReader(tlsSocket, this.maxBufferedBytes);
    await new Promise<void>((resolve, reject) => {
      const onSecure = (): void => {
        cleanup();
        if (directInput !== undefined && tlsSocket.alpnProtocol !== 'postgresql') {
          reject(new PostgresProtocolError('Direct TLS requires PostgreSQL ALPN'));
          return;
        }
        this.secure = true;
        resolve();
      };
      const onError = (error: Error): void => {
        cleanup();
        reject(error);
      };
      const onClose = (): void => onError(new PostgresProtocolError('Connection closed during TLS negotiation'));
      const cleanup = (): void => {
        tlsSocket.off('close', onClose);
        tlsSocket.off('secure', onSecure);
        tlsSocket.off('error', onError);
      };
      tlsSocket.once('close', onClose);
      tlsSocket.once('secure', onSecure);
      tlsSocket.once('error', onError);
      tlsSocket.resume();
    });
    connectionDebug('TLS established');
  }

  private async authenticate(request: StartupRequest): Promise<void> {
    const authentication = this.options.authentication;
    if (authentication.mode === 'trust') {
      await this.sendAuthCode(0);
      return;
    }
    if (authentication.mode === 'password') {
      if (!this.secure && authentication.allowUnencrypted !== true) {
        throw new PostgresError('Password authentication requires an encrypted connection', { code: '28000', severity: 'FATAL' });
      }
      await this.sendAuthCode(3);
      const response = await this.readFrontendMessage(maxAuthenticationMessageBytes);
      if (response.type !== 'p') throw new PostgresProtocolError('Expected a password response');
      const reader = new BufferReader(response.body);
      const password = reader.readCString();
      reader.assertDone();
      let accepted = false;
      try {
        accepted = await authentication.verifyPassword(password, request);
      } catch {
        accepted = false;
      }
      if (!accepted) throw new PostgresError('Password authentication failed', { code: '28P01', severity: 'FATAL' });
      await this.sendAuthCode(0);
      return;
    }
    if (authentication.mode === 'md5') {
      let verifier: string | null = null;
      try {
        verifier = await authentication.getVerifier(request);
        if (verifier !== null) md5ChallengeResponse(verifier, Buffer.alloc(4));
      } catch (cause) {
        this.callbacks.reportError(toError(cause), this.context);
        verifier = null;
      }
      const salt = randomBytes(4);
      const expected = md5ChallengeResponse(verifier ?? 'md5' + randomBytes(16).toString('hex'), salt);
      await this.sendAuthData(5, salt);
      const response = await this.readFrontendMessage(maxAuthenticationMessageBytes);
      if (response.type !== 'p') throw new PostgresProtocolError('Expected an MD5 password response');
      const reader = new BufferReader(response.body);
      const actual = reader.readCString();
      reader.assertDone();
      if (!equalPasswordResponse(actual, expected) || verifier === null) {
        throw new PostgresError('Password authentication failed', { code: '28P01', severity: 'FATAL' });
      }
      await this.sendAuthCode(0);
      return;
    }
    if ('createContext' in authentication) {
      if (authentication.mode === 'gss' && this.gssEncryptionContext !== undefined) {
        if (!await this.gssAuthenticationCallback(() => authentication.authorize(this.gssEncryptionContext!, request))) {
          throw new PostgresError('GSS authentication failed', { code: '28P01', severity: 'FATAL' });
        }
        await this.sendAuthCode(0);
        return;
      }
      const context = await this.gssAuthenticationCallback(() => authentication.createContext(request));
      try {
        await this.sendAuthCode(authentication.mode === 'gss' ? 7 : 9);
        for (;;) {
          const message = await this.readFrontendMessage(maxAuthenticationMessageBytes);
          if (message.type !== 'p') throw new PostgresProtocolError('Expected a GSS authentication response');
          const result = await this.gssAuthenticationCallback(() => context.step(message.body));
          if (result.complete) {
            if (!await this.gssAuthenticationCallback(() => authentication.authorize(context, request))) {
              throw new PostgresError('GSS authentication failed', { code: '28P01', severity: 'FATAL' });
            }
            if (result.token.length > 0) await this.sendAuthData(8, result.token);
            await this.sendAuthCode(0);
            return;
          }
          await this.sendAuthData(8, result.token);
        }
      } finally {
        try {
          await context.dispose?.();
        } catch (cause) {
          this.callbacks.reportError(toError(cause), this.context);
        }
      }
    }
    if (authentication.mode === 'oauth') {
      if (!(this.stream instanceof TLSSocket)) throw new PostgresError('OAuth requires TLS', { code: '28000', severity: 'FATAL' });
      validateDiscoveryUrl(authentication.discoveryUrl);
      await this.sendAuthData(10, Buffer.from('OAUTHBEARER\0\0', 'ascii'));
      const first = this.readSaslInitialResponse(await this.readFrontendMessage(maxAuthenticationMessageBytes));
      if (first.mechanism !== 'OAUTHBEARER') {
        throw new PostgresError('Unsupported SASL mechanism', { code: '0A000', severity: 'FATAL' });
      }
      let initial = first.initial;
      if (initial === undefined) {
        await this.sendAuthData(11, Buffer.alloc(0));
        const response = await this.readFrontendMessage(maxAuthenticationMessageBytes);
        if (response.type !== 'p') throw new PostgresProtocolError('Expected an OAuth response');
        initial = response.body;
      }
      const token = readOAuthToken(initial);
      let accepted = false;
      if (token !== null) {
        try {
          accepted = await authentication.validateToken(token, request);
        } catch {
          accepted = false;
        }
      }
      if (accepted) {
        await this.sendAuthCode(0);
        return;
      }
      await this.sendAuthData(11, Buffer.from(JSON.stringify({
        status: 'invalid_token', 'openid-configuration': authentication.discoveryUrl, scope: authentication.scope,
      })));
      const response = await this.readFrontendMessage(maxAuthenticationMessageBytes);
      if (response.type !== 'p' || !response.body.equals(Buffer.from([1]))) {
        throw new PostgresProtocolError('Expected an OAuth failure response');
      }
      throw new PostgresError('OAuth authentication failed', { code: '28P01', severity: 'FATAL' });
    }
    let verifier: ScramVerifier | null;
    try {
      verifier = await authentication.getVerifier(request);
      if (verifier !== null) {
        verifier = parseScramVerifier(verifier);
      }
    } catch (cause) {
      this.callbacks.reportError(toError(cause), this.context);
      throw new PostgresError('Authentication configuration could not be loaded', { code: '28000', severity: 'FATAL' });
    }
    const knownUser = verifier !== null;
    const certificate = this.stream instanceof TLSSocket ? this.stream.getCertificate() : null;
    const binding = certificate !== null && 'raw' in certificate && Buffer.isBuffer(certificate.raw)
      ? tlsServerEndPoint(certificate.raw)
      : undefined;
    const mechanisms = new BufferWriter(this.wireCodec)
      .writeInt32(10);
    if (binding !== undefined) mechanisms.writeCString('SCRAM-SHA-256-PLUS');
    mechanisms.writeCString('SCRAM-SHA-256').writeBytes(Buffer.from([0]));
    await this.send(encodeBackendMessage('R', mechanisms.toBuffer()));
    const firstMessage = await this.readFrontendMessage(maxAuthenticationMessageBytes);
    const response = this.readSaslInitialResponse(firstMessage);
    const { mechanism } = response;
    if (mechanism !== 'SCRAM-SHA-256' && (mechanism !== 'SCRAM-SHA-256-PLUS' || binding === undefined)) {
      throw new PostgresError('Unsupported SASL mechanism', { code: '0A000', severity: 'FATAL' });
    }
    let initial = response.initial;
    if (initial === undefined) {
      await this.sendAuthData(11, Buffer.alloc(0));
      const message = await this.readFrontendMessage(maxAuthenticationMessageBytes);
      if (message.type !== 'p') throw new PostgresProtocolError('Expected a SCRAM initial response');
      initial = message.body;
    }
    const exchange = createScramChallenge(verifier ?? this.callbacks.fakeVerifier(request.user), {
      ...(mechanism === 'SCRAM-SHA-256-PLUS' && binding !== undefined ? { channelBinding: binding } : {}),
      supportsChannelBinding: binding !== undefined,
    });
    let serverFirst: Buffer;
    try {
      serverFirst = exchange.receiveClientFirst(initial);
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

  private async gssAuthenticationCallback<T>(callback: () => T | Promise<T>): Promise<T> {
    try {
      return await callback();
    } catch (cause) {
      this.callbacks.reportError(toError(cause), this.context);
      throw new PostgresError('GSS authentication failed', { code: '28P01', severity: 'FATAL' });
    }
  }

  private readSaslInitialResponse(message: FrontendMessage): { mechanism: string; initial: Buffer | undefined } {
    if (message.type !== 'p') {
      throw new PostgresError('Expected a SASL initial response', { code: '08P01', severity: 'FATAL' });
    }
    const reader = new BufferReader(message.body, this.wireCodec);
    const mechanism = reader.readCString();
    const length = reader.readInt32();
    if (length === -1) {
      reader.assertDone();
      return { mechanism, initial: undefined };
    }
    if (length < 0) throw new PostgresProtocolError('Invalid SASL initial response length');
    const initial = reader.readBytes(length);
    reader.assertDone();
    return { mechanism, initial };
  }

  private async sendAuthCode(code: number): Promise<void> {
    await this.send(encodeBackendMessage('R', new BufferWriter(this.wireCodec).writeInt32(code).toBuffer()));
  }

  private async sendAuthData(code: number, data: Buffer): Promise<void> {
    await this.send(encodeBackendMessage('R', new BufferWriter(this.wireCodec).writeInt32(code).writeBytes(data).toBuffer()));
  }

  private async writeStartupStatus(request: StartupRequest): Promise<void> {
    const statuses: Record<string, string> = {
      server_version: this.options.serverVersion ?? '19.0',
      server_encoding: 'UTF8',
      DateStyle: 'ISO, MDY',
      integer_datetimes: 'on',
      standard_conforming_strings: 'on',
      application_name: request.parameters.application_name ?? '',
      is_superuser: 'off',
      session_authorization: request.user,
      ...this.options.parameterStatus,
      client_encoding: this.textCodec.name,
    };
    for (const [name, value] of Object.entries(statuses)) {
      await this.send(encodeParameterStatus(name, value, this.wireCodec));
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
      if (this.discardCopyInput) {
        if (message.type === 'd') {
          continue;
        }
        if (message.type === 'c' || message.type === 'f') {
          this.discardCopyInput = false;
          continue;
        }
        if (message.type !== 'S' && message.type !== 'H') {
          this.discardCopyInput = false;
        }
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
        await this.send(encodeErrorResponse(toClientError(error), 'E', this.wireCodec));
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
        await this.handleFunctionCall(message.body);
        return;
      default:
        throw new PostgresProtocolError('Unknown frontend message type');
    }
  }

  private async handleFunctionCall(body: Buffer): Promise<void> {
    const input = decodeFunctionCall(body);
    const execute = this.options.executeFunction;
    if (execute === undefined) {
      throw new PostgresError('Function-call handler is not configured', { code: '0A000' });
    }
    await this.withQuerySignal(async (signal) => {
      const value = await execute({ input, context: this.requireContext(), signal });
      await this.send(encodeFunctionResponse(value), signal);
    });
    await this.sendReadyForQuery();
  }

  private async handleSimpleQuery(body: Buffer): Promise<void> {
    try {
      // Replacing the unnamed statement leaves its already-bound named portals alive.
      this.statements.delete('');
      await this.closePortalByName('');
      const reader = new BufferReader(body, this.wireCodec);
      const query = reader.readCString();
      reader.assertDone();
      if (query.trim().length === 0) {
        await this.send(encodeBackendMessage('I'));
      } else {
        await this.withQuerySignal(async (signal) => {
          const output = await this.options.execute({
            input: { mode: 'simple', query, parameters: [] },
            context: this.requireContext(),
            signal,
          });
          const results: readonly ServerQueryResult[] = Array.isArray(output) ? output as readonly ServerQueryResult[] : [output as ServerQueryResult];
          let consumed = 0;
          try {
            if (signal.aborted) throw new Error('Aborted');
            if (results.length === 0) {
              await this.send(encodeBackendMessage('I'), signal);
            }
            for (const result of results) {
              if (signal.aborted) throw new Error('Aborted');
              consumed++;
              if (isCopyResult(result)) {
                await this.writeCopy(result, signal);
                if (result.transactionStatus !== undefined) {
                  await this.updateTransactionStatus(result.transactionStatus);
                }
              } else {
                await this.writeResult(result, [], signal);
              }
            }
          } finally {
            await Promise.all(results.slice(consumed).map((result) => disposeUnconsumedResult(result, !signal.aborted)));
          }
        });
      }
    } catch (cause) {
      const error = toError(cause);
      this.callbacks.reportError(error, this.context);
      if (error instanceof PostgresError && error.severity === 'FATAL') {
        throw error;
      }
      if (this.context?.transactionStatus === 'T') {
        this.context.transactionStatus = 'E';
      }
      await this.send(encodeErrorResponse(toClientError(error), 'E', this.wireCodec));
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
    const reader = new BufferReader(body, this.wireCodec);
    const name = reader.readCString();
    const query = reader.readCString();
    const count = reader.readUInt16();
    const parameterTypes: number[] = [];
    for (let index = 0; index < count; index += 1) {
      parameterTypes.push(reader.readUInt32());
    }
    reader.assertDone();
    if (name.length > 0 && this.statements.has(name)) {
      throw new PostgresError('Prepared statement already exists', { code: '42P05' });
    }
    if (name.length === 0) {
      this.statements.delete(name);
    }
    const statement: PreparedStatement = { query, parameterTypes, description: undefined };
    await this.describeStatement(statement);
    this.statements.set(name, statement);
    await this.send(encodeBackendMessage('1'));
  }

  private async handleBind(body: Buffer): Promise<void> {
    const reader = new BufferReader(body, this.wireCodec);
    const portalName = reader.readCString();
    const statementName = reader.readCString();
    const statement = this.statements.get(statementName);
    if (statement === undefined) {
      throw new PostgresError('Prepared statement does not exist', { code: '26000' });
    }
    const parameterFormats = readFormatCodes(reader);
    const parameterCount = reader.readUInt16();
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
      copyStarted: false,
      queryController: undefined,
    };
    this.portals.set(portalName, portal);
    await this.send(encodeBackendMessage('2'));
  }

  private async handleDescribe(body: Buffer): Promise<void> {
    const reader = new BufferReader(body, this.wireCodec);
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
        await this.send(encodeRowDescription(description.columns, [], this.wireCodec));
      }
      return;
    }
    if (target === 'P') {
      const portal = this.portals.get(name);
      if (portal === undefined) {
        throw new PostgresError('Portal does not exist', { code: '34000' });
      }
      let description: QueryDescription;
      try {
        description = await this.describePortal(portal);
      } catch (cause) {
        if (portal.queryController?.signal.aborted === true) {
          this.portals.delete(name);
          await closePortal(portal, false);
        }
        throw cause;
      }
      if (description.columns === undefined) {
        await this.send(encodeBackendMessage('n'));
      } else {
        await this.send(encodeRowDescription(description.columns, portal.resultFormats, this.wireCodec));
      }
      portal.descriptionSent = true;
      return;
    }
    throw new PostgresProtocolError('Describe target must be a statement or portal');
  }

  private async handleExecute(body: Buffer): Promise<void> {
    const reader = new BufferReader(body, this.wireCodec);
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
    if (portal.statement.query.trim().length === 0) {
      portal.complete = true;
      await this.send(encodeBackendMessage('I'));
      return;
    }
    if (portal.complete) {
      if (portal.result === undefined || isCopyResult(portal.result)) {
        throw new PostgresError('Portal has no execution result');
      }
      await this.sendCommandComplete(commandTagForResult(portal.result));
      return;
    }
    try {
      await this.withQuerySignal(async (signal) => {
        if (portal.result === undefined) {
          const result = await this.loadPortalResult(portal, signal);
          if (!isCopyResult(result)) {
            this.assertPortalResultMatchesDescription(portal, result);
          }
        }
        if (portal.result !== undefined && isCopyResult(portal.result)) {
          const copy = portal.result;
          if (portal.description?.columns !== undefined) {
            throw new PostgresError('COPY cannot return described result columns');
          }
          portal.copyStarted = true;
          const commandTag = await this.writeCopy(copy, signal);
          portal.result = { commandTag, ...(copy.transactionStatus === undefined ? {} : { transactionStatus: copy.transactionStatus }) };
          portal.complete = true;
          if (copy.transactionStatus !== undefined) {
            await this.updateTransactionStatus(copy.transactionStatus);
          }
          return;
        }
        await this.writePortalRows(portal, maxRows, signal);
        if (portal.result?.transactionStatus !== undefined) {
          await this.updateTransactionStatus(portal.result.transactionStatus);
        }
      }, portal.queryController);
    } catch (cause) {
      // A retry must never resume a cached result that failed validation or streaming.
      this.portals.delete(portalName);
      const canceled = cause instanceof PostgresError && cause.code === '57014';
      await closePortal(portal, !canceled);
      throw cause;
    }
  }

  private async handleClose(body: Buffer): Promise<void> {
    const reader = new BufferReader(body, this.wireCodec);
    const target = reader.readBytes(1).toString('ascii');
    const name = reader.readCString();
    reader.assertDone();
    if (target === 'S') {
      await this.closeStatementByName(name);
    } else if (target === 'P') {
      await this.closePortalByName(name);
    } else {
      throw new PostgresProtocolError('Close target must be a statement or portal');
    }
    await this.send(encodeBackendMessage('3'));
  }

  private async describeStatement(statement: PreparedStatement): Promise<QueryDescription> {
    if (statement.description !== undefined) {
      return statement.description;
    }
    if (statement.query.trim().length === 0) {
      statement.description = { parameterTypes: statement.parameterTypes };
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
    if (portal.statement.query.trim().length === 0) {
      return portal.description ?? await this.describeStatement(portal.statement);
    }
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
    const inferredDescription: QueryDescription = isCopyResult(result) || result.columns === undefined
      ? { parameterTypes: description.parameterTypes }
      : { parameterTypes: description.parameterTypes, columns: result.columns };
    portal.description = inferredDescription;
    if (inferredDescription.columns !== undefined) {
      expandFormats(portal.resultFormats, inferredDescription.columns.length);
    }
    return inferredDescription;
  }

  private async loadPortalResult(portal: Portal, signal: AbortSignal): Promise<ServerQueryResult> {
    if (portal.result !== undefined) {
      return portal.result;
    }
    const output = await this.options.execute({
      input: { mode: 'extended', query: portal.statement.query, parameters: portal.parameters },
      context: this.requireContext(),
      signal,
    });
    const results = Array.isArray(output) ? output as readonly ServerQueryResult[] : [output as ServerQueryResult];
    if (signal.aborted) {
      await Promise.all(results.map((result) => disposeUnconsumedResult(result)));
      throw new PostgresError('Query canceled', { code: '57014' });
    }
    if (results.length !== 1) {
      await Promise.all(results.map((result) => disposeUnconsumedResult(result)));
      throw new PostgresError('An extended-query portal must produce one result set', { code: '0A000' });
    }
    const result = results[0];
    if (result === undefined) {
      throw new PostgresError('Query handler returned no result');
    }
    if (!isCopyResult(result)) {
      try {
        commandTagForResult(result);
      } catch (cause) {
        await disposeUnconsumedResult(result);
        throw cause;
      }
    }
    portal.result = result;
    if (!isCopyResult(result)) {
      portal.rows = createRowIterator(result.rows);
    }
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
      if (
        expected === undefined || column === undefined ||
        expected.name !== column.name ||
        (expected.typeOid ?? 25) !== (column.typeOid ?? 25) ||
        (expected.typeModifier ?? -1) !== (column.typeModifier ?? -1)
      ) {
        throw new PostgresError('Query result columns do not match the portal description');
      }
    }
  }

  private async writePortalRows(portal: Portal, maxRows: number, signal: AbortSignal): Promise<void> {
    const result = portal.result;
    const rows = portal.rows;
    if (result === undefined || isCopyResult(result) || rows === undefined) {
      throw new PostgresError('Portal has no execution result');
    }
    const columns = result.columns ?? [];
    const formats = result.columns === undefined ? [] : expandFormats(portal.resultFormats, columns.length);
    const batch = new OutputBatch((data) => this.send(data, signal), this.wireCodec);
    let sent = 0;
    try {
      while (maxRows === 0 || sent < maxRows) {
        const next = portal.pendingRow === undefined ? await waitForAbort(rows.next(), signal) : { done: false, value: portal.pendingRow };
        portal.pendingRow = undefined;
        if (next.done) {
          portal.complete = true;
          const appendComplete = batch.appendMessage(encodeBackendMessage(
            'C',
            new BufferWriter(this.wireCodec).writeCString(commandTagForResult(result)).toBuffer(),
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
        const append = batch.appendRow(row, columns, formats);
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

  private async writeCopy(result: CopyInResult | CopyOutResult | CopyBothResult, signal: AbortSignal): Promise<string> {
    if (result.copy === 'both') {
      return this.writeCopyBoth(result, signal);
    }
    if (result.copy === 'in') {
      let finished = false;
      try {
        const response = encodeCopyResponse('G', result);
        this.discardCopyInput = true;
        await this.send(response, signal);
        let commandTag: string;
        for (;;) {
          const message = await this.readFrontendMessage(this.maxMessageBytes, signal);
          if (message.type === 'd') {
            await waitForAbort(Promise.resolve().then(() => result.write(message.body, signal)), signal);
          } else if (message.type === 'c') {
            this.assertEmptyBody(message.body);
            this.discardCopyInput = false;
            commandTag = await waitForAbort(Promise.resolve().then(() => {
              const completion = result.finish(signal);
              if (typeof completion === 'string') {
                finished = true;
                return completion;
              }
              return Promise.resolve(completion).then((tag) => {
                finished = true;
                return tag;
              });
            }), signal);
            break;
          } else if (message.type === 'f') {
            this.discardCopyInput = false;
            const reader = new BufferReader(message.body, this.wireCodec);
            const reason = reader.readCString();
            reader.assertDone();
            throw new PostgresError('COPY from stdin failed: ' + reason, { code: '57014' });
          } else if (message.type === 'S' || message.type === 'H') {
            this.assertEmptyBody(message.body);
          } else {
            throw new PostgresError('Unexpected frontend message during COPY IN: ' + message.type, { code: '08P01' });
          }
        }
        validateCopyTag(commandTag);
        await this.sendCommandComplete(commandTag, signal);
        return commandTag;
      } catch (cause) {
        if (!finished) {
          try {
            const aborting = Promise.resolve(result.abort?.(toError(cause)));
            if (signal.aborted) {
              void aborting.catch((abortCause: unknown) => this.callbacks.reportError(toError(abortCause), this.context));
            } else {
              await aborting;
            }
          } catch (abortCause) {
            this.callbacks.reportError(toError(abortCause), this.context);
          }
        }
        throw cause;
      }
    }

    const source = result.source;
    const iterator = Symbol.asyncIterator in Object(source)
      ? (source as AsyncIterable<Uint8Array>)[Symbol.asyncIterator]()
      : (source as Iterable<Uint8Array>)[Symbol.iterator]();
    let done = false;
    try {
      validateCopyTag(result.commandTag);
      await this.send(encodeCopyResponse('H', result), signal);
      for (;;) {
        const next = await waitForAbort(Promise.resolve(iterator.next()), signal);
        if (next.done) {
          done = true;
          break;
        }
        if (!(next.value instanceof Uint8Array)) {
          throw new TypeError('COPY output chunks must be Uint8Array values');
        }
        const bytes = Buffer.from(next.value.buffer, next.value.byteOffset, next.value.byteLength);
        const limit = this.maxMessageBytes - 4;
        for (let offset = 0; offset < bytes.length; offset += limit) {
          await this.send(encodeBackendMessage('d', bytes.subarray(offset, offset + limit)), signal);
        }
      }
      await this.send(encodeBackendMessage('c'), signal);
      await this.sendCommandComplete(result.commandTag, signal);
      return result.commandTag;
    } finally {
      if (!done && iterator.return !== undefined) {
        const closing = Promise.resolve().then(() => iterator.return?.());
        if (signal.aborted) {
          void closing.catch(() => undefined);
        } else {
          await closing.catch(() => undefined);
        }
      }
    }
  }

  private async writeCopyBoth(result: CopyBothResult, signal: AbortSignal): Promise<string> {
    let inputEnded = false;
    let outputEnded = false;
    let pendingRead: Promise<Buffer | null> | undefined;
    const read = (): Promise<Buffer | null> => {
      if (inputEnded) return Promise.resolve(null);
      if (pendingRead !== undefined) return Promise.reject(new PostgresError('COPY already has an active read', { code: '55000' }));
      const operation = (async (): Promise<Buffer | null> => {
        for (;;) {
          const message = await this.readFrontendMessage(this.maxMessageBytes, signal);
          if (message.type === 'd') return message.body;
          if (message.type === 'c') {
            this.assertEmptyBody(message.body);
            inputEnded = true;
            this.discardCopyInput = false;
            return null;
          }
          if (message.type === 'f') {
            inputEnded = true;
            this.discardCopyInput = false;
            const reader = new BufferReader(message.body, this.wireCodec);
            const reason = reader.readCString();
            reader.assertDone();
            throw new PostgresError('COPY failed: ' + reason, { code: '57014' });
          }
          if (message.type === 'S' || message.type === 'H') {
            this.assertEmptyBody(message.body);
          } else {
            throw new PostgresError('Unexpected frontend message during COPY BOTH: ' + message.type, { code: '08P01' });
          }
        }
      })();
      pendingRead = operation;
      void operation.then(() => { pendingRead = undefined; }, () => { pendingRead = undefined; });
      return operation;
    };
    const channel: CopyBothChannel = {
      read: () => outputEnded
        ? Promise.reject(new PostgresError('COPY output has ended', { code: '55000' }))
        : read(),
      write: async (chunk) => {
        if (outputEnded) throw new PostgresError('COPY output has ended', { code: '55000' });
        if (!(chunk instanceof Uint8Array)) throw new TypeError('COPY chunks must be Uint8Array values');
        const bytes = Buffer.from(chunk.buffer, chunk.byteOffset, chunk.byteLength);
        if (bytes.length > this.maxMessageBytes - 4) {
          throw new PostgresError('COPY BOTH message exceeds the configured size limit', { code: '54000' });
        }
        await this.send(encodeBackendMessage('d', bytes), signal);
      },
    };
    try {
      this.discardCopyInput = true;
      await this.send(encodeCopyResponse('W', result), signal);
      const tag = await waitForAbort(Promise.resolve().then(() => result.run(channel, signal)), signal);
      if (typeof tag !== 'string' || tag.length === 0 || tag.includes('\0')) {
        throw new PostgresError('COPY BOTH must return a command tag', { code: '22023' });
      }
      outputEnded = true;
      await this.send(encodeBackendMessage('c'), signal);
      if (pendingRead !== undefined) await pendingRead;
      while (!inputEnded) await read();
      await this.sendCommandComplete(tag, signal);
      return tag;
    } finally {
      outputEnded = true;
    }
  }

  private async writeResult(result: QueryResult, formats: readonly WireFormat[], signal: AbortSignal): Promise<void> {
    // Validate before describing the result. Streaming SELECTs know their final count only after the last row.
    commandTagForResult(result);
    const columns = result.columns;
    if (columns !== undefined) {
      await this.send(encodeRowDescription(columns, formats, this.wireCodec), signal);
    }
    const batch = new OutputBatch((data) => this.send(data, signal), this.wireCodec);
    let finished = false;
    try {
      const resultColumns = columns ?? [];
      const resultFormats = columns === undefined ? [] : formats;
      if (Array.isArray(result.rows)) {
        for (const row of result.rows) {
          if (signal.aborted) {
            throw new Error('Aborted');
          }
          if (row === undefined) {
            throw new PostgresError('Query row iterator returned no row');
          }
          const append = batch.appendRow(row, resultColumns, resultFormats);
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
            const append = batch.appendRow(next.value, resultColumns, resultFormats);
            if (append !== undefined) {
              await append;
            }
          }
        } finally {
          if (!finished) {
            await closeIterator(iterator, !signal.aborted);
          }
        }
      }
    } catch (cause) {
      await batch.flush()?.catch(() => undefined);
      throw cause;
    }
    const appendComplete = batch.appendMessage(encodeBackendMessage('C', new BufferWriter(this.wireCodec).writeCString(commandTagForResult(result)).toBuffer()));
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

  private async closeStatementByName(name: string): Promise<void> {
    const statement = this.statements.get(name);
    if (statement === undefined) {
      return;
    }
    this.statements.delete(name);
    for (const [portalName, portal] of this.portals) {
      if (portal.statement === statement) {
        await this.closePortalByName(portalName);
      }
    }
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

  private async readFrontendMessage(maxBytes = this.maxMessageBytes, signal?: AbortSignal): Promise<FrontendMessage> {
    if (signal?.aborted === true) {
      throw new Error('Aborted');
    }
    const pending = this.pendingFrontendMessage ??= this.readFrontendMessageFromStream(maxBytes);
    try {
      const message = await (signal === undefined ? pending : waitForAbort(pending, signal));
      this.pendingFrontendMessage = undefined;
      return message;
    } catch (cause) {
      // Keep an interrupted read for the message loop to consume after cancellation.
      if (!signal?.aborted) {
        this.pendingFrontendMessage = undefined;
      }
      throw cause;
    }
  }

  private async readFrontendMessageFromStream(maxBytes: number): Promise<FrontendMessage> {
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
    await this.send(encodeBackendMessage('C', new BufferWriter(this.wireCodec).writeCString(tag).toBuffer()), signal);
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

  private async setClientEncoding(name: string): Promise<void> {
    if (this.sessionState === 'closed') throw new PostgresError('PostgreSQL session is closed', { code: '08003' });
    const encoding = getPostgresTextCodec(name);
    if (encoding.name === this.textCodec.name) return;
    const status = encodeParameterStatus('client_encoding', encoding.name, encoding);
    this.textCodec = encoding;
    await this.sendAsyncMessage(status);
  }

  private async sendAsyncMessage(data: Buffer): Promise<void> {
    if (this.sessionState === 'closed') {
      throw new PostgresError('PostgreSQL session is closed', { code: '08003' });
    }
    if (this.sessionState === 'starting') {
      this.startupMessages.push(data);
      return;
    }
    await this.send(data);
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

function isCopyResult(result: ServerQueryResult): result is CopyInResult | CopyOutResult | CopyBothResult {
  return 'copy' in result;
}

function encodeCopyResponse(type: 'G' | 'H' | 'W', format: CopyFormat): Buffer {
  const overall = format.overallFormat ?? 0;
  const columns = format.columnFormats ?? [];
  if ((overall !== 0 && overall !== 1) || columns.length > 0xffff) {
    throw new PostgresError('Invalid COPY format', { code: '22023' });
  }
  const writer = new BufferWriter().writeBytes(Buffer.from([overall])).writeUInt16(columns.length);
  for (const column of columns) {
    if ((column !== 0 && column !== 1) || (overall === 0 && column !== 0)) {
      throw new PostgresError('Invalid COPY column format', { code: '22023' });
    }
    writer.writeInt16(column);
  }
  return encodeBackendMessage(type, writer.toBuffer());
}

function validateCopyTag(tag: string): void {
  if (!/^COPY(?: [0-9]+)?$/.test(tag)) {
    throw new PostgresError('COPY must return a COPY command tag', { code: '22023' });
  }
}

function readFormatCodes(reader: BufferReader): WireFormat[] {
  const count = reader.readUInt16();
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

function toError(cause: unknown): Error {
  return cause instanceof Error ? cause : new Error(String(cause));
}

function toClientError(error: Error): PostgresError {
  return error instanceof PostgresError
    ? error
    : new PostgresError('Internal server error', { code: 'XX000' });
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

async function closePortal(portal: Portal | undefined, wait = true): Promise<void> {
  if (portal === undefined) return;
  const rows = portal.rows;
  const result = portal.result;
  portal.rows = undefined;
  portal.result = undefined;
  await closeIterator(rows, wait);
  if (!portal.copyStarted && result !== undefined && isCopyResult(result)) {
    await disposeUnconsumedResult(result, wait);
  }
}

async function disposeUnconsumedResult(result: ServerQueryResult, wait = true): Promise<void> {
  if (isCopyResult(result)) {
    if (result.copy === 'in') {
      try {
        const closing = Promise.resolve(result.abort?.(new PostgresError('COPY result closed', { code: '57014' })));
        if (wait) await closing;
        else void closing.catch(() => undefined);
      } catch {
        return;
      }
    } else if (result.copy === 'out') {
      const source = result.source;
      try {
        const iterator = Symbol.asyncIterator in Object(source)
          ? (source as AsyncIterable<Uint8Array>)[Symbol.asyncIterator]()
          : (source as Iterable<Uint8Array>)[Symbol.iterator]();
        const closing = Promise.resolve(iterator.return?.());
        if (wait) await closing;
        else void closing.catch(() => undefined);
      } catch {
        return;
      }
    }
  } else if (result.rows !== undefined && !Array.isArray(result.rows)) {
    await closeIterator(createRowIterator(result.rows), wait);
  }
}

async function closeIterator(rows: AsyncIterator<QueryRow> | undefined, wait = true): Promise<void> {
  if (rows?.return !== undefined) {
    try {
      const closing = Promise.resolve(rows.return());
      if (wait) await closing;
      else void closing.catch(() => undefined);
    } catch {
      return;
    }
  }
}

function waitForAbort<T>(operation: Promise<T>, signal: AbortSignal): Promise<T> {
  if (signal.aborted) {
    void operation.catch(() => undefined);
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
