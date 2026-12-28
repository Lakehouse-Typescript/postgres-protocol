import { PostgresProtocolError } from '../errors.js';
import { decodeErrorResponse } from '../protocol/messages.js';
import { BufferReader, BufferWriter } from '../protocol/codec.js';
import type { PostgresTextCodec } from '../text-encoding.js';
import type { HotStandbyFeedback, PostgresLsn, ReplicationMessage, StandbyStatusUpdate } from '../types.js';
import { formatPostgresLsn, parsePostgresLsn } from './lsn.js';

export { formatPostgresLsn, parsePostgresLsn } from './lsn.js';

interface BackendMessage {
  readonly type: string;
  readonly body: Buffer;
  readonly encoding?: PostgresTextCodec;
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
  private ending = false;
  private reading = false;
  private writes = Promise.resolve();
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
              // Read all three positions after earlier writes have completed.
              await this.enqueueWrite(() => this.sendStatus(this.writeLsn, this.flushLsn, this.applyLsn));
            }
            return { done: false, value: replicationMessage };
          }
          case 'c':
            assertEmpty(message.body, 'CopyDone');
            await this.finishCopyBoth(true);
            return { done: true, value: undefined };
          case 'E':
            throw decodeErrorResponse(message.body, message.encoding);
          default:
            if (!this.handleCommonMessage(message)) {
              throw new PostgresProtocolError('Unexpected server message during replication: ' + message.type);
            }
            break;
        }
      }
    } catch (cause) {
      this.destroy();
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
    const { timestamp, replyRequested } = update;
    await this.enqueueWrite(() => this.sendStatus(writeLsn, flushLsn, applyLsn, timestamp, replyRequested));
  }

  private async sendStatus(
    writeLsn: bigint, flushLsn: bigint, applyLsn: bigint, timestamp = postgresTimestampNow(), replyRequested = false,
  ): Promise<void> {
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
      .writeBytes(int64(timestamp))
      .writeBytes(Buffer.from([replyRequested === true ? 1 : 0]));
    await this.sendCopyData(writer.toBuffer());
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
    await this.enqueueWrite(() => this.sendCopyData(writer.toBuffer()));
  }

  async requestPrimaryStatusUpdate(timestamp = postgresTimestampNow()): Promise<void> {
    this.assertOpen();
    const payload = new BufferWriter().writeBytes(Buffer.from('p')).writeBytes(int64(timestamp)).toBuffer();
    await this.enqueueWrite(() => this.sendCopyData(payload));
  }

  private enqueueWrite(operation: () => Promise<void>): Promise<void> {
    this.assertOpen();
    const result = this.writes.then(() => {
      this.assertConnected();
      return operation();
    });
    // A rejected position belongs to its caller. Later valid updates can still run.
    this.writes = result.catch(() => undefined);
    return result;
  }

  private async sendCopyData(payload: Buffer): Promise<void> {
    try {
      await this.transport.sendCopyData(payload);
    } catch (cause) {
      // A failed transport leaves delivery uncertain. Stop the entire queue.
      this.destroy();
      throw cause;
    }
    this.assertConnected();
  }

  async cancel(): Promise<void> {
    this.assertOpen();
    await this.transport.cancel();
  }

  /** Calls `end()` at the end of an `await using` scope. */
  [Symbol.asyncDispose](): Promise<void> {
    return this.end();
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
      await this.finishCopyBoth(false);
    } catch (cause) {
      this.destroy();
      throw cause;
    } finally {
      this.reading = false;
    }
  }

  async close(): Promise<void> {
    this.destroy();
  }

  private destroy(): void {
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

  private async finishCopyBoth(serverCopyDoneReceived: boolean): Promise<void> {
    this.ending = true;
    await this.writes;
    this.assertConnected();
    await this.transport.sendCopyDone();
    let resultColumnCount: number | undefined;
    for (;;) {
      const message = await this.transport.readMessage();
      switch (message.type) {
        case 'd':
          // PostgreSQL can send a final keepalive after its CopyDone.
          if (serverCopyDoneReceived && decodeReplicationCopyData(message.body).kind !== 'keepalive') {
            throw new PostgresProtocolError('Received CopyData after replication CopyDone');
          }
          if (!serverCopyDoneReceived) {
            decodeReplicationCopyData(message.body);
          }
          break;
        case 'c':
          assertEmpty(message.body, 'CopyDone');
          if (serverCopyDoneReceived) {
            throw new PostgresProtocolError('Received multiple replication CopyDone messages');
          }
          serverCopyDoneReceived = true;
          break;
        case 'T':
          resultColumnCount = readRowDescriptionColumnCount(message.body);
          break;
        case 'D':
          if (resultColumnCount === undefined) {
            throw new PostgresProtocolError('Received DataRow without a RowDescription while ending replication');
          }
          validateDataRow(message.body, resultColumnCount);
          break;
        case 'C':
          readCommandComplete(message.body);
          resultColumnCount = undefined;
          break;
        case 'I':
          assertEmpty(message.body, 'EmptyQueryResponse');
          resultColumnCount = undefined;
          break;
        case 'Z':
          this.transport.onReadyStatus(message.body);
          if (!serverCopyDoneReceived) {
            throw new PostgresProtocolError('Replication ended before server CopyDone');
          }
          this.finished = true;
          return;
        case 'E':
          throw decodeErrorResponse(message.body, message.encoding);
        default:
          if (!this.handleCommonMessage(message)) {
            throw new PostgresProtocolError('Unexpected server message after replication CopyDone: ' + message.type);
          }
          break;
      }
    }
  }

  private handleCommonMessage(message: BackendMessage): boolean {
    switch (message.type) {
      case 'S':
        this.transport.onParameterStatus(message.body);
        return true;
      case 'K':
        this.transport.onBackendKey(message.body);
        return true;
      case 'A':
        this.transport.onNotification(message.body);
        return true;
      case 'N':
        return true;
      default:
        return false;
    }
  }

  private assertOpen(): void {
    this.assertConnected();
    if (this.ending) {
      throw new Error('PostgresReplicationStream is ending');
    }
  }

  private assertConnected(): void {
    if (this.finished) {
      throw new Error('PostgresReplicationStream is closed');
    }
  }
}

function readRowDescriptionColumnCount(body: Buffer): number {
  const reader = new BufferReader(body);
  const count = reader.readUInt16();
  for (let index = 0; index < count; index += 1) {
    reader.readCString();
    reader.readUInt32();
    reader.readInt16();
    reader.readUInt32();
    reader.readInt16();
    reader.readInt32();
    const format = reader.readInt16();
    if (format !== 0 && format !== 1) {
      throw new PostgresProtocolError('Invalid RowDescription format code while ending replication');
    }
  }
  reader.assertDone();
  return count;
}

function validateDataRow(body: Buffer, columnCount: number): void {
  const reader = new BufferReader(body);
  const count = reader.readUInt16();
  if (count !== columnCount) {
    throw new PostgresProtocolError('DataRow column count does not match RowDescription while ending replication');
  }
  for (let index = 0; index < count; index += 1) {
    const length = reader.readInt32();
    if (length === -1) {
      continue;
    }
    if (length < 0) {
      throw new PostgresProtocolError('Invalid DataRow field length while ending replication');
    }
    reader.readBytes(length);
  }
  reader.assertDone();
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
