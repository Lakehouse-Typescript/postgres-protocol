import { randomBytes, timingSafeEqual } from 'node:crypto';
import { createServer, type AddressInfo, type Server, type Socket } from 'node:net';
import { isAbsolute, join } from 'node:path';
import { createSecureContext, type SecureContext } from 'node:tls';
import { debuglog } from 'node:util';
import { PostgresConnection } from './connection.js';
import { createScramVerifier } from './scram.js';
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
  private readonly sessions = new Map<number, ActiveSession>();
  private readonly secureContext: SecureContext | undefined;
  private readonly fakeVerifier: ScramVerifier;
  private closed = false;
  private listenPromise: Promise<AddressInfo | string | null> | undefined;

  constructor(private readonly options: PostgresProtocolServerOptions) {
    validateOptions(options);
    this.secureContext = options.tls === undefined ? undefined : createSecureContext(options.tls);
    this.fakeVerifier = createScramVerifier(randomBytes(32).toString('base64'));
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

  async close(): Promise<void> {
    if (this.closed) {
      return;
    }
    this.closed = true;
    await this.listenPromise?.catch(() => null);
    for (const socket of this.sockets) {
      socket.destroy();
    }
    this.sessions.clear();
    if (!this.server.listening) {
      return;
    }
    await new Promise<void>((resolve, reject) => {
      this.server.close((error) => {
        if (error !== undefined) {
          reject(error);
        } else {
          resolve();
        }
      });
    });
  }

  private accept(socket: Socket): void {
    this.sockets.add(socket);
    socket.once('close', () => this.sockets.delete(socket));
    const connection = new PostgresConnection(socket, this.options, this.secureContext, {
      fakeVerifier: this.fakeVerifier,
      registerSession: (context, cancel) => this.registerSession(context, cancel),
      unregisterSession: (context) => this.unregisterSession(context),
      reportError: (error, context) => this.reportError(error, context),
      cancelRequest: (processId, secretKey) => this.cancelRequest(processId, secretKey),
    });
    void connection.run().catch((cause: unknown) => {
      this.reportError(cause instanceof Error ? cause : new Error(String(cause)));
      socket.destroy();
    });
  }

  private registerSession(context: SessionContext, cancel: () => void): void {
    if (this.sessions.has(context.processId)) {
      throw new Error('Generated PostgreSQL backend process ID is already active');
    }
    const secretKeyBytes = Buffer.allocUnsafe(4);
    secretKeyBytes.writeUInt32BE(context.secretKey);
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
  if (options.socketPath !== undefined && !isValidSocketPath(options.socketPath)) {
    throw new TypeError('Server socketPath must be non-empty and contain no embedded zero byte');
  }
  if (options.socketPath !== undefined && (options.host !== undefined || options.port !== undefined)) {
    throw new TypeError('socketPath cannot be combined with host or port');
  }
  if (options.host !== undefined && (options.host.length === 0 || options.host.includes('\0'))) {
    throw new TypeError('Server host must be non-empty and contain no zero byte');
  }
  if (options.protocolVersion !== undefined && options.protocolVersion !== '3.0' && options.protocolVersion !== '3.2') {
    throw new TypeError('protocolVersion must be "3.0" or "3.2"');
  }
  if (options.requireTls === true && options.tls === undefined) {
    throw new TypeError('TLS is required when requireTls is enabled');
  }
  if (options.port !== undefined && (!Number.isInteger(options.port) || options.port < 0 || options.port > 65535)) {
    throw new RangeError('Server port must be between 0 and 65535');
  }
  if (options.maxMessageBytes !== undefined && (!Number.isSafeInteger(options.maxMessageBytes) || options.maxMessageBytes < 8 || options.maxMessageBytes > 0x7fff_ffff)) {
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

function postgresSocketPath(host: string, port: number): string | undefined {
  const fileName = '.s.PGSQL.' + String(port);
  if (host.startsWith('@')) {
    const directory = host.slice(1) || '/';
    return '\0' + join(directory, fileName);
  }
  return isAbsolute(host) ? join(host, fileName) : undefined;
}

function isValidSocketPath(path: string): boolean {
  return path.length > 1 && (!path.includes('\0') || (path.startsWith('\0') && path.indexOf('\0', 1) === -1));
}
