import { PostgresProtocolError } from '../errors.js';
import { decodeErrorResponse } from '../protocol/messages.js';
import { BufferReader, BufferWriter } from '../protocol/codec.js';
import type { HotStandbyFeedback, PostgresLsn, ReplicationMessage, StandbyStatusUpdate } from '../types.js';
import { formatPostgresLsn, parsePostgresLsn } from './lsn.js';

export { formatPostgresLsn, parsePostgresLsn } from './lsn.js';

interface BackendMessage {
  readonly type: string;
  readonly body: Buffer;
}

export interface ReplicationTransport {
  readonly readMessage: () => Promise<BackendMessage>;
  readonly sendCopyData: (data: Buffer) => Promise<void>;
  readonly sendCopyDone: () => Promise<void>;
  readonly onParameterStatus: (body: Buffer) => void;
  readonly onBackendKey: (body: Buffer) => void;
  readonly onReadyStatus: (body: Buffer) => void;
  readonly onNotification: (body: Buffer) => void;
  readonly cancel: () => Promise<void>;
  readonly destroy: () => void;
}

export class PostgresReplicationStream implements AsyncIterableIterator<ReplicationMessage> {
  private finished = false;
  private reading = false;
  private writeLsn = 0n;
  private flushLsn = 0n;
  private applyLsn = 0n;

  constructor(private readonly transport: ReplicationTransport) {}

  [Symbol.asyncIterator](): AsyncIterableIterator<ReplicationMessage> {
    return this;
  }

  async next(): Promise<IteratorResult<ReplicationMessage>> {
    if (this.finished) {
      return { done: true, value: undefined };
    }
    if (this.reading) {
      throw new Error('PostgresReplicationStream only supports one active read');
    }
    this.reading = true;
    try {
      for (;;) {
        const message = await this.transport.readMessage();
        switch (message.type) {
          case 'd': {
            const replicationMessage = decodeReplicationCopyData(message.body);
            if (replicationMessage.kind === 'keepalive' && replicationMessage.replyRequested) {
              await this.sendStandbyStatusUpdate({
                writeLsn: this.writeLsn,
                flushLsn: this.flushLsn,
                applyLsn: this.applyLsn,
              });
            }
            return { done: false, value: replicationMessage };
          }
          case 'c':
            assertEmpty(message.body, 'CopyDone');
            await this.finishCopyBoth();
            return { done: true, value: undefined };
          case 'S':
            this.transport.onParameterStatus(message.body);
            break;
          case 'K':
            this.transport.onBackendKey(message.body);
            break;
          case 'A':
            this.transport.onNotification(message.body);
            break;
          case 'N':
            break;
          case 'E':
            throw decodeErrorResponse(message.body);
          default:
            throw new PostgresProtocolError('Unexpected server message during replication: ' + message.type);
        }
      }
    } catch (cause) {
      this.finished = true;
      this.transport.destroy();
      throw cause;
    } finally {
      this.reading = false;
    }
  }

  async sendStandbyStatusUpdate(update: StandbyStatusUpdate): Promise<void> {
    this.assertOpen();
    const writeLsn = parsePostgresLsn(update.writeLsn);
    const flushLsn = parsePostgresLsn(update.flushLsn);
    const applyLsn = parsePostgresLsn(update.applyLsn);
    if (writeLsn < this.writeLsn || flushLsn < this.flushLsn || applyLsn < this.applyLsn) {
      throw new RangeError('Replication acknowledgement LSNs must not move backwards');
    }
    if (flushLsn > writeLsn || applyLsn > flushLsn) {
      throw new RangeError('Replication acknowledgements must satisfy write >= flush >= apply');
    }
    const writer = new BufferWriter()
      .writeBytes(Buffer.from('r'))
      .writeBytes(uint64(writeLsn))
      .writeBytes(uint64(flushLsn))
      .writeBytes(uint64(applyLsn))
      .writeBytes(int64(update.timestamp ?? postgresTimestampNow()))
      .writeBytes(Buffer.from([update.replyRequested === true ? 1 : 0]));
    await this.transport.sendCopyData(writer.toBuffer());
    this.writeLsn = writeLsn;
    this.flushLsn = flushLsn;
    this.applyLsn = applyLsn;
  }

  async sendHotStandbyFeedback(feedback: HotStandbyFeedback): Promise<void> {
    this.assertOpen();
    validateUInt32(feedback.globalXmin, 'globalXmin');
    validateInt32(feedback.globalXminEpoch, 'globalXminEpoch');
    validateUInt32(feedback.catalogXmin, 'catalogXmin');
    validateInt32(feedback.catalogXminEpoch, 'catalogXminEpoch');
    const writer = new BufferWriter()
      .writeBytes(Buffer.from('h'))
      .writeBytes(int64(feedback.timestamp ?? postgresTimestampNow()))
      .writeUInt32(feedback.globalXmin)
      .writeInt32(feedback.globalXminEpoch)
      .writeUInt32(feedback.catalogXmin)
      .writeInt32(feedback.catalogXminEpoch);
    await this.transport.sendCopyData(writer.toBuffer());
  }

  async requestPrimaryStatusUpdate(timestamp = postgresTimestampNow()): Promise<void> {
    this.assertOpen();
    const payload = new BufferWriter().writeBytes(Buffer.from('p')).writeBytes(int64(timestamp)).toBuffer();
    await this.transport.sendCopyData(payload);
  }

  async cancel(): Promise<void> {
    this.assertOpen();
    await this.transport.cancel();
  }

  async end(): Promise<void> {
    if (this.finished) {
      return;
    }
    if (this.reading) {
      throw new Error('Cannot end a PostgresReplicationStream while a read is active');
    }
    this.reading = true;
    try {
      await this.finishCopyBoth();
    } catch (cause) {
      this.finished = true;
      this.transport.destroy();
      throw cause;
    } finally {
      this.reading = false;
    }
  }

  async close(): Promise<void> {
    if (this.finished) {
      return;
    }
    this.finished = true;
    this.transport.destroy();
  }

  async return(): Promise<IteratorResult<ReplicationMessage>> {
    await this.end();
    return { done: true, value: undefined };
  }

  async throw(error?: unknown): Promise<IteratorResult<ReplicationMessage>> {
    await this.close();
    throw error;
  }

  private async finishCopyBoth(): Promise<void> {
    await this.transport.sendCopyDone();
    for (;;) {
      const message = await this.transport.readMessage();
      switch (message.type) {
        case 'C':
          readCommandComplete(message.body);
          break;
        case 'I':
          assertEmpty(message.body, 'EmptyQueryResponse');
          break;
        case 'Z':
          this.transport.onReadyStatus(message.body);
          this.finished = true;
          return;
        case 'S':
          this.transport.onParameterStatus(message.body);
          break;
        case 'K':
          this.transport.onBackendKey(message.body);
          break;
        case 'A':
          this.transport.onNotification(message.body);
          break;
        case 'N':
          break;
        case 'E':
          throw decodeErrorResponse(message.body);
        default:
          throw new PostgresProtocolError('Unexpected server message after replication CopyDone: ' + message.type);
      }
    }
  }

  private assertOpen(): void {
    if (this.finished) {
      throw new Error('PostgresReplicationStream is closed');
    }
  }
}

export function decodeReplicationCopyData(body: Buffer): ReplicationMessage {
  const reader = new BufferReader(body);
  const type = reader.readBytes(1)[0];
  if (type === 0x77) {
    if (reader.remaining < 24) {
      throw new PostgresProtocolError('WALData message is shorter than its header');
    }
    const walStart = readUInt64(reader);
    const walEnd = readUInt64(reader);
    const serverTime = readInt64(reader);
    return { kind: 'xlogData', walStart, walEnd, serverTime, data: reader.readBytes(reader.remaining) };
  }
  if (type === 0x6b) {
    if (reader.remaining !== 17) {
      throw new PostgresProtocolError('Primary keepalive message has an invalid length');
    }
    const walEnd = readUInt64(reader);
    const serverTime = readInt64(reader);
    const replyRequested = reader.readBytes(1)[0];
    if (replyRequested !== 0 && replyRequested !== 1) {
      throw new PostgresProtocolError('Primary keepalive reply flag must be zero or one');
    }
    return { kind: 'keepalive', walEnd, serverTime, replyRequested: replyRequested === 1 };
  }
  if (type === 0x73) {
    if (reader.remaining !== 32) {
      throw new PostgresProtocolError('Primary status update has an invalid length');
    }
    return {
      kind: 'primaryStatus',
      walEnd: readUInt64(reader),
      oldestXid: readUInt64(reader),
      newestXid: readUInt64(reader),
      serverTime: readInt64(reader),
    };
  }
  return { kind: 'unknown', type: type ?? 0, data: reader.readBytes(reader.remaining) };
}

function readUInt64(reader: BufferReader): bigint {
  return reader.readBytes(8).readBigUInt64BE(0);
}

function readInt64(reader: BufferReader): bigint {
  return reader.readBytes(8).readBigInt64BE(0);
}

function uint64(value: bigint): Buffer {
  const buffer = Buffer.allocUnsafe(8);
  buffer.writeBigUInt64BE(value);
  return buffer;
}

function int64(value: bigint): Buffer {
  const minimum = -(1n << 63n);
  const maximum = (1n << 63n) - 1n;
  if (value < minimum || value > maximum) {
    throw new RangeError('Timestamp must be a signed 64-bit integer');
  }
  const buffer = Buffer.allocUnsafe(8);
  buffer.writeBigInt64BE(value);
  return buffer;
}

function postgresTimestampNow(): bigint {
  return BigInt(Date.now() - Date.UTC(2000, 0, 1)) * 1000n;
}

function validateUInt32(value: number, name: string): void {
  if (!Number.isInteger(value) || value < 0 || value > 0xffff_ffff) {
    throw new RangeError(name + ' must be an unsigned 32-bit integer');
  }
}

function validateInt32(value: number, name: string): void {
  if (!Number.isInteger(value) || value < -0x8000_0000 || value > 0x7fff_ffff) {
    throw new RangeError(name + ' must be a signed 32-bit integer');
  }
}

function assertEmpty(body: Buffer, message: string): void {
  if (body.length !== 0) {
    throw new PostgresProtocolError(message + ' message must have an empty body');
  }
}

function readCommandComplete(body: Buffer): void {
  const reader = new BufferReader(body);
  reader.readCString();
  reader.assertDone();
}
