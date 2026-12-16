import { Duplex } from 'node:stream';
import { PostgresProtocolError } from './errors.js';
import type { GssEncryptionContext } from './types.js';
import type { SocketReader } from './protocol/socket-reader.js';
import { writeStream } from './protocol/socket-writer.js';

const maxAuthToken = 65532;
const maxPacket = 16380;

async function readToken(reader: SocketReader, limit: number): Promise<Buffer> {
  const length = (await reader.readExactly(4)).readUInt32BE();
  if (length === 0 || length > limit) throw new PostgresProtocolError('Invalid GSS packet length');
  return reader.readExactly(length);
}

async function writeToken(stream: Duplex, token: Buffer, limit: number): Promise<void> {
  if (token.length === 0 || token.length > limit) throw new PostgresProtocolError('Invalid GSS packet length');
  const header = Buffer.allocUnsafe(4);
  header.writeUInt32BE(token.length);
  await writeStream(stream, Buffer.concat([header, token]));
}

export async function negotiateGssEncryption(
  stream: Duplex, reader: SocketReader, context: GssEncryptionContext, initiator: boolean,
): Promise<Duplex> {
  try {
    let input: Buffer | undefined = initiator ? undefined : await readToken(reader, maxAuthToken);
    for (;;) {
      const result = await context.step(input);
      if (result.token.length > 0) await writeToken(stream, result.token, maxAuthToken);
      if (result.complete) break;
      if (result.token.length === 0) throw new PostgresProtocolError('GSS negotiation made no progress');
      input = await readToken(reader, maxAuthToken);
    }
    if (!Number.isSafeInteger(context.maxPlaintextBytes) || context.maxPlaintextBytes < 1) {
      throw new PostgresProtocolError('Invalid GSS plaintext limit');
    }
    return new GssEncryptedStream(stream, reader, context);
  } catch (cause) {
    await context.dispose?.();
    throw cause;
  }
}

class GssEncryptedStream extends Duplex {
  private reading = false;

  constructor(
    private readonly transport: Duplex,
    private readonly reader: SocketReader,
    private readonly context: GssEncryptionContext,
  ) {
    super();
    transport.once('close', () => this.destroy());
  }

  override _read(): void {
    if (this.reading) return;
    this.reading = true;
    void this.readPackets();
  }

  private async readPackets(): Promise<void> {
    try {
      while (!this.destroyed) {
        const token = await readToken(this.reader, maxPacket);
        const result = await this.context.unwrap(token);
        if (!result.confidential) throw new PostgresProtocolError('GSS message lacks confidentiality');
        if (!this.push(result.data)) break;
      }
    } catch (cause) {
      if (!this.destroyed) this.destroy(cause instanceof Error ? cause : new Error(String(cause)));
    } finally {
      this.reading = false;
    }
  }

  override _write(chunk: Buffer, _encoding: BufferEncoding, callback: (error?: Error | null) => void): void {
    void this.writePackets(chunk).then(() => callback(), (cause: unknown) => {
      callback(cause instanceof Error ? cause : new Error(String(cause)));
    });
  }

  private async writePackets(chunk: Buffer): Promise<void> {
    const limit = Math.min(this.context.maxPlaintextBytes, maxPacket);
    for (let offset = 0; offset < chunk.length; offset += limit) {
      const result = await this.context.wrap(chunk.subarray(offset, offset + limit));
      if (!result.confidential) throw new PostgresProtocolError('GSS message lacks confidentiality');
      await writeToken(this.transport, result.data, maxPacket);
    }
  }

  override _final(callback: (error?: Error | null) => void): void {
    this.transport.end(callback);
  }

  override _destroy(error: Error | null, callback: (error: Error | null) => void): void {
    this.reader.detach();
    this.transport.destroy();
    void Promise.resolve().then(() => this.context.dispose?.()).then(
      () => callback(error),
      (cause: unknown) => callback(error ?? (cause instanceof Error ? cause : new Error(String(cause)))),
    );
  }
}
