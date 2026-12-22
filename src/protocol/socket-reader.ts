import type { Duplex } from 'node:stream';
import { PostgresProtocolError } from '../errors.js';

interface PendingRead {
  resolve: () => void;
  reject: (error: Error) => void;
}

export class SocketReader {
  private readonly chunks: (Buffer | undefined)[] = [];
  private chunkHead = 0;
  private bufferedBytes = 0;
  private pending: PendingRead | undefined;
  private closedError: Error | undefined;
  private detached = false;

  private readonly onData = (chunk: Buffer): void => {
    this.bufferedBytes += chunk.length;
    if (this.bufferedBytes > this.maxBufferedBytes) {
      this.fail(new PostgresProtocolError('Buffered input limit exceeded'));
      this.stream.destroy(this.closedError);
      return;
    }
    this.chunks.push(chunk);
    this.pending?.resolve();
  };

  private readonly onEnd = (): void => {
    this.fail(new Error('Peer closed the connection'));
  };

  private readonly onClose = (): void => {
    this.fail(new Error('Connection closed'));
  };

  private readonly onError = (error: Error): void => {
    this.fail(error);
  };

  constructor(
    private readonly stream: Duplex,
    private readonly maxBufferedBytes: number,
  ) {
    stream.on('data', this.onData);
    stream.once('end', this.onEnd);
    stream.once('close', this.onClose);
    stream.once('error', this.onError);
    stream.pause();
  }

  get bufferedLength(): number {
    return this.bufferedBytes;
  }

  async readExactly(length: number): Promise<Buffer> {
    if (!Number.isSafeInteger(length) || length < 0) {
      throw new PostgresProtocolError('Invalid read length');
    }
    if (length === 0) {
      return Buffer.alloc(0);
    }
    if (this.pending !== undefined) {
      throw new Error('SocketReader only supports one active read');
    }
    this.stream.resume();
    try {
      while (this.bufferedBytes < length) {
        if (this.closedError !== undefined) {
          throw this.closedError;
        }
        await new Promise<void>((resolve, reject) => {
          this.pending = { resolve, reject };
          if (this.bufferedBytes >= length) {
            this.pending = undefined;
            resolve();
          } else if (this.closedError !== undefined) {
            this.pending = undefined;
            reject(this.closedError);
          }
        });
        this.pending = undefined;
      }
      return this.take(length);
    } finally {
      this.stream.pause();
    }
  }

  detach(): number {
    if (this.detached) {
      return this.bufferedBytes;
    }
    this.detached = true;
    this.fail(new Error('Socket reader detached'));
    this.stream.off('data', this.onData);
    this.stream.off('end', this.onEnd);
    this.stream.off('close', this.onClose);
    this.stream.off('error', this.onError);
    this.stream.pause();
    return this.bufferedBytes;
  }

  private take(length: number): Buffer {
    const first = this.chunks[this.chunkHead];
    if (first !== undefined && first.length >= length) {
      const value = first.subarray(0, length);
      if (first.length === length) {
        this.consumeChunk();
      } else {
        this.chunks[this.chunkHead] = releaseLargeBuffer(first.subarray(length));
      }
      this.bufferedBytes -= length;
      return releaseLargeBuffer(value);
    }
    const output = Buffer.allocUnsafe(length);
    let written = 0;
    while (written < length) {
      const chunk = this.chunks[this.chunkHead];
      if (chunk === undefined) {
        throw new Error('SocketReader buffer accounting error');
      }
      const count = Math.min(chunk.length, length - written);
      chunk.copy(output, written, 0, count);
      written += count;
      this.bufferedBytes -= count;
      if (count === chunk.length) {
        this.consumeChunk();
      } else {
        this.chunks[this.chunkHead] = releaseLargeBuffer(chunk.subarray(count));
      }
    }
    return output;
  }

  private consumeChunk(): void {
    this.chunks[this.chunkHead++] = undefined;
    if (this.chunkHead === this.chunks.length) {
      this.chunks.length = 0;
      this.chunkHead = 0;
    } else if (this.chunkHead >= 1024 && this.chunkHead * 2 >= this.chunks.length) {
      this.chunks.splice(0, this.chunkHead);
      this.chunkHead = 0;
    }
  }

  private fail(error: Error): void {
    this.closedError ??= error;
    this.pending?.reject(this.closedError);
  }
}

function releaseLargeBuffer(value: Buffer): Buffer {
  const backingBytes = value.buffer.byteLength;
  return backingBytes >= 64 * 1024 && value.length * 8 < backingBytes ? Buffer.from(value) : value;
}
