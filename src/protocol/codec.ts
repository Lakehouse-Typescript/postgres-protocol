import { PostgresProtocolError } from '../errors.js';
import { type PostgresTextCodec, utf8Codec } from '../text-encoding.js';

export class BufferReader {
  private offset = 0;

  constructor(private readonly buffer: Buffer, private readonly encoding: PostgresTextCodec = utf8Codec) {}

  get remaining(): number {
    return this.buffer.length - this.offset;
  }

  readInt16(): number {
    this.require(2);
    const value = this.buffer.readInt16BE(this.offset);
    this.offset += 2;
    return value;
  }

  readUInt16(): number {
    this.require(2);
    const value = this.buffer.readUInt16BE(this.offset);
    this.offset += 2;
    return value;
  }

  readInt32(): number {
    this.require(4);
    const value = this.buffer.readInt32BE(this.offset);
    this.offset += 4;
    return value;
  }

  readUInt32(): number {
    this.require(4);
    const value = this.buffer.readUInt32BE(this.offset);
    this.offset += 4;
    return value;
  }

  peekUInt8(): number {
    this.require(1);
    return this.buffer.readUInt8(this.offset);
  }

  readBytes(length: number): Buffer {
    if (!Number.isSafeInteger(length) || length < 0) {
      throw new PostgresProtocolError('Invalid byte count');
    }
    this.require(length);
    const value = this.buffer.subarray(this.offset, this.offset + length);
    this.offset += length;
    return value;
  }

  readCString(): string {
    const end = this.buffer.indexOf(0, this.offset);
    if (end < 0) {
      throw new PostgresProtocolError('Missing string terminator');
    }
    const value = this.encoding.decode(this.buffer.subarray(this.offset, end));
    this.offset = end + 1;
    return value;
  }

  assertDone(): void {
    if (this.remaining !== 0) {
      throw new PostgresProtocolError('Message contains trailing bytes');
    }
  }

  private require(length: number): void {
    if (length > this.remaining) {
      throw new PostgresProtocolError('Message ended before its fields were complete');
    }
  }
}

export class BufferWriter {
  private readonly chunks: Buffer[] = [];
  private length = 0;

  constructor(private readonly encoding: PostgresTextCodec = utf8Codec) {}

  writeInt16(value: number): this {
    const chunk = Buffer.allocUnsafe(2);
    chunk.writeInt16BE(value);
    return this.append(chunk);
  }

  writeUInt16(value: number): this {
    const chunk = Buffer.allocUnsafe(2);
    chunk.writeUInt16BE(value);
    return this.append(chunk);
  }

  writeInt32(value: number): this {
    const chunk = Buffer.allocUnsafe(4);
    chunk.writeInt32BE(value);
    return this.append(chunk);
  }

  writeUInt32(value: number): this {
    const chunk = Buffer.allocUnsafe(4);
    chunk.writeUInt32BE(value);
    return this.append(chunk);
  }

  writeBytes(value: Uint8Array): this {
    return this.append(Buffer.isBuffer(value) ? value : Buffer.from(value));
  }

  writeCString(value: string): this {
    if (value.includes('\0')) {
      throw new TypeError('CString values cannot contain a zero byte');
    }
    return this.append(this.encoding.encode(value + '\0'));
  }

  toBuffer(): Buffer {
    return Buffer.concat(this.chunks, this.length);
  }

  private append(chunk: Buffer): this {
    this.chunks.push(chunk);
    this.length += chunk.length;
    return this;
  }
}

export function encodeBackendMessage(type: string, body: Uint8Array = Buffer.alloc(0)): Buffer {
  if (type.length !== 1 || type.charCodeAt(0) > 0x7f) {
    throw new TypeError('A PostgreSQL message type must be one ASCII character');
  }
  const payload = Buffer.isBuffer(body) ? body : Buffer.from(body);
  const message = Buffer.allocUnsafe(5 + payload.length);
  message.writeUInt8(type.charCodeAt(0), 0);
  message.writeInt32BE(payload.length + 4, 1);
  payload.copy(message, 5);
  return message;
}
