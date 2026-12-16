import { PostgresProtocolError } from '../errors.js';
import { BufferReader } from '../protocol/codec.js';
import { getPostgresTextCodec, type PostgresTextCodec } from '../text-encoding.js';
import type {
  PgOutputColumn,
  PgOutputDecoderOptions,
  PgOutputMessage,
  PgOutputNamedTuple,
  PgOutputRelation,
  PgOutputTupleValue,
  PgOutputType,
} from '../types.js';

export function mapPgOutputTuple(
  relation: PgOutputRelation,
  tuple: readonly PgOutputTupleValue[],
): PgOutputNamedTuple {
  const keyColumns = relation.columns.filter((column) => column.flags === 1);
  const columns = tuple.length === relation.columns.length
    ? relation.columns
    : tuple.length === keyColumns.length
      ? keyColumns
      : undefined;
  if (columns === undefined) {
    throw new PostgresProtocolError('Tuple value count does not match relation columns or replica identity columns');
  }

  const values = Object.create(null) as Record<string, PgOutputTupleValue>;
  for (let index = 0; index < columns.length; index += 1) {
    const column = columns[index];
    const value = tuple[index];
    if (column === undefined || value === undefined) {
      throw new PostgresProtocolError('Tuple value count does not match relation columns');
    }
    values[column.name] = value;
  }
  return Object.freeze(values);
}

export class PgOutputDecoder {
  private readonly encoding: PostgresTextCodec;
  private readonly protocolVersion: 1 | 2 | 3 | 4;
  private readonly streaming: boolean | 'parallel';
  private readonly twoPhase: boolean;
  private readonly relations = new Map<number, PgOutputRelation>();
  private readonly types = new Map<number, PgOutputType>();
  private activeStreamXid: number | undefined;

  constructor(options: PgOutputDecoderOptions = {}) {
    this.encoding = getPostgresTextCodec(options.encoding ?? 'UTF8');
    this.protocolVersion = options.protocolVersion ?? 1;
    this.streaming = options.streaming ?? false;
    this.twoPhase = options.twoPhase ?? false;
    validateOptions(this.protocolVersion, this.streaming, this.twoPhase);
  }

  decode(data: Uint8Array): PgOutputMessage {
    const reader = new BufferReader(Buffer.isBuffer(data) ? data : Buffer.from(data), this.encoding);
    const message = this.readMessage(reader);
    reader.assertDone();
    this.commitMessage(message);
    return message;
  }

  decodeAll(data: Uint8Array): readonly PgOutputMessage[] {
    const reader = new BufferReader(Buffer.isBuffer(data) ? data : Buffer.from(data), this.encoding);
    const messages: PgOutputMessage[] = [];
    const relationsBefore = new Map<number, PgOutputRelation | undefined>();
    const typesBefore = new Map<number, PgOutputType | undefined>();
    const activeStreamXidBefore = this.activeStreamXid;
    try {
      while (reader.remaining > 0) {
        const message = this.readMessage(reader);
        if (message.kind === 'relation' && !relationsBefore.has(message.relation.id)) {
          relationsBefore.set(message.relation.id, this.relations.get(message.relation.id));
        }
        if (message.kind === 'type' && !typesBefore.has(message.type.oid)) {
          typesBefore.set(message.type.oid, this.types.get(message.type.oid));
        }
        this.commitMessage(message);
        messages.push(message);
      }
    } catch (cause) {
      for (const [id, relation] of relationsBefore) {
        if (relation === undefined) {
          this.relations.delete(id);
        } else {
          this.relations.set(id, relation);
        }
      }
      for (const [oid, type] of typesBefore) {
        if (type === undefined) {
          this.types.delete(oid);
        } else {
          this.types.set(oid, type);
        }
      }
      this.activeStreamXid = activeStreamXidBefore;
      throw cause;
    }
    return Object.freeze(messages);
  }

  getRelation(id: number): PgOutputRelation | undefined {
    return this.relations.get(id);
  }

  getType(oid: number): PgOutputType | undefined {
    return this.types.get(oid);
  }

  clearMetadata(): void {
    this.relations.clear();
    this.types.clear();
  }

  private readMessage(reader: BufferReader): PgOutputMessage {
    const tag = readByte(reader, 'message type');
    switch (tag) {
      case 0x42:
        this.assertNotStreaming('Begin');
        return {
          kind: 'begin',
          finalLsn: readUInt64(reader),
          commitTime: readInt64(reader),
          xid: reader.readUInt32(),
        };
      case 0x43:
        this.assertNotStreaming('Commit');
        return {
          kind: 'commit',
          flags: readZeroFlags(reader, 'Commit'),
          commitLsn: readUInt64(reader),
          endLsn: readUInt64(reader),
          commitTime: readInt64(reader),
        };
      case 0x4f:
        return { kind: 'origin', lsn: readUInt64(reader), name: reader.readCString() };
      case 0x52:
        return this.readRelation(reader);
      case 0x59:
        return this.readType(reader);
      case 0x49:
        return this.readInsert(reader);
      case 0x55:
        return this.readUpdate(reader);
      case 0x44:
        return this.readDelete(reader);
      case 0x54:
        return this.readTruncate(reader);
      case 0x4d:
        return this.readLogicalMessage(reader);
      case 0x53:
        return this.readStreamStart(reader);
      case 0x45:
        this.requireStreaming('Stream Stop');
        if (this.activeStreamXid === undefined) {
          throw protocolError('Stream Stop arrived outside a streamed transaction segment');
        }
        return { kind: 'streamStop' };
      case 0x63:
        this.requireStreaming('Stream Commit');
        this.assertNotStreaming('Stream Commit');
        return {
          kind: 'streamCommit',
          xid: reader.readUInt32(),
          flags: readZeroFlags(reader, 'Stream Commit'),
          commitLsn: readUInt64(reader),
          endLsn: readUInt64(reader),
          commitTime: readInt64(reader),
        };
      case 0x41:
        return this.readStreamAbort(reader);
      case 0x62:
        this.requireTwoPhase('Begin Prepare');
        this.assertNotStreaming('Begin Prepare');
        return {
          kind: 'beginPrepare',
          prepareLsn: readUInt64(reader),
          endLsn: readUInt64(reader),
          prepareTime: readInt64(reader),
          xid: reader.readUInt32(),
          gid: reader.readCString(),
        };
      case 0x50:
        this.requireTwoPhase('Prepare');
        this.assertNotStreaming('Prepare');
        return {
          kind: 'prepare',
          flags: readZeroFlags(reader, 'Prepare'),
          prepareLsn: readUInt64(reader),
          endLsn: readUInt64(reader),
          prepareTime: readInt64(reader),
          xid: reader.readUInt32(),
          gid: reader.readCString(),
        };
      case 0x4b:
        this.requireTwoPhase('Commit Prepared');
        this.assertNotStreaming('Commit Prepared');
        return {
          kind: 'commitPrepared',
          flags: readZeroFlags(reader, 'Commit Prepared'),
          commitLsn: readUInt64(reader),
          endLsn: readUInt64(reader),
          commitTime: readInt64(reader),
          xid: reader.readUInt32(),
          gid: reader.readCString(),
        };
      case 0x72:
        this.requireTwoPhase('Rollback Prepared');
        this.assertNotStreaming('Rollback Prepared');
        return {
          kind: 'rollbackPrepared',
          flags: readZeroFlags(reader, 'Rollback Prepared'),
          prepareEndLsn: readUInt64(reader),
          rollbackEndLsn: readUInt64(reader),
          prepareTime: readInt64(reader),
          rollbackTime: readInt64(reader),
          xid: reader.readUInt32(),
          gid: reader.readCString(),
        };
      case 0x70:
        this.requireTwoPhase('Stream Prepare');
        this.assertNotStreaming('Stream Prepare');
        return {
          kind: 'streamPrepare',
          flags: readZeroFlags(reader, 'Stream Prepare'),
          prepareLsn: readUInt64(reader),
          endLsn: readUInt64(reader),
          prepareTime: readInt64(reader),
          xid: reader.readUInt32(),
          gid: reader.readCString(),
        };
      default:
        throw protocolError('Unknown pgoutput message type: ' + printableByte(tag));
    }
  }

  private commitMessage(message: PgOutputMessage): void {
    switch (message.kind) {
      case 'relation':
        this.relations.set(message.relation.id, message.relation);
        break;
      case 'type':
        this.types.set(message.type.oid, message.type);
        break;
      case 'streamStart':
        this.activeStreamXid = message.xid;
        break;
      case 'streamStop':
        this.activeStreamXid = undefined;
        break;
      default:
        break;
    }
  }

  private readRelation(reader: BufferReader): PgOutputMessage {
    const xid = this.readStreamXid(reader);
    const id = reader.readUInt32();
    const namespace = reader.readCString();
    const name = reader.readCString();
    const replicaIdentityCode = readByte(reader, 'relation replica identity');
    if (![0x64, 0x6e, 0x66, 0x69].includes(replicaIdentityCode)) {
      throw protocolError('Invalid replica identity setting in Relation message');
    }
    const count = reader.readUInt16();
    const columns: PgOutputColumn[] = [];
    for (let index = 0; index < count; index += 1) {
      const flags = readByte(reader, 'column flags');
      if (flags !== 0 && flags !== 1) {
        throw protocolError('Invalid column flags in Relation message');
      }
      columns.push({
        flags,
        name: reader.readCString(),
        typeOid: reader.readUInt32(),
        typeModifier: reader.readInt32(),
      });
    }
    const immutableColumns = Object.freeze(columns.map((column) => Object.freeze(column)));
    const relation: PgOutputRelation = Object.freeze({
      id,
      namespace,
      name,
      replicaIdentity: String.fromCharCode(replicaIdentityCode) as PgOutputRelation['replicaIdentity'],
      columns: immutableColumns,
    });
    return xid === undefined ? { kind: 'relation', relation } : { kind: 'relation', xid, relation };
  }

  private readType(reader: BufferReader): PgOutputMessage {
    const xid = this.readStreamXid(reader);
    const oid = reader.readUInt32();
    const type: PgOutputType = Object.freeze({ oid, namespace: reader.readCString(), name: reader.readCString() });
    return xid === undefined ? { kind: 'type', type } : { kind: 'type', xid, type };
  }

  private readInsert(reader: BufferReader): PgOutputMessage {
    const xid = this.readStreamXid(reader);
    const relation = this.readReferencedRelation(reader);
    assertMarker(reader, 0x4e, 'Insert new tuple');
    const newTuple = readTuple(reader, relation, false);
    return xid === undefined ? { kind: 'insert', relation, newTuple } : { kind: 'insert', xid, relation, newTuple };
  }

  private readUpdate(reader: BufferReader): PgOutputMessage {
    const xid = this.readStreamXid(reader);
    const relation = this.readReferencedRelation(reader);
    let oldTupleKind: 'key' | 'old' | undefined;
    let oldTuple: readonly PgOutputTupleValue[] | undefined;
    const marker = peekByte(reader);
    if (marker === 0x4b || marker === 0x4f) {
      readByte(reader, 'old tuple marker');
      oldTupleKind = marker === 0x4b ? 'key' : 'old';
      oldTuple = readTuple(reader, relation, oldTupleKind === 'key');
    }
    assertMarker(reader, 0x4e, 'Update new tuple');
    const newTuple = readTuple(reader, relation, false);
    return {
      kind: 'update',
      relation,
      newTuple,
      ...(xid === undefined ? {} : { xid }),
      ...(oldTupleKind === undefined ? {} : { oldTupleKind }),
      ...(oldTuple === undefined ? {} : { oldTuple }),
    };
  }

  private readDelete(reader: BufferReader): PgOutputMessage {
    const xid = this.readStreamXid(reader);
    const relation = this.readReferencedRelation(reader);
    const marker = readByte(reader, 'Delete old tuple marker');
    if (marker !== 0x4b && marker !== 0x4f) {
      throw protocolError('Delete message must contain a key or old tuple');
    }
    const oldTupleKind = marker === 0x4b ? 'key' : 'old';
    const oldTuple = readTuple(reader, relation, oldTupleKind === 'key');
    return xid === undefined
      ? { kind: 'delete', relation, oldTupleKind, oldTuple }
      : { kind: 'delete', xid, relation, oldTupleKind, oldTuple };
  }

  private readTruncate(reader: BufferReader): PgOutputMessage {
    const xid = this.readStreamXid(reader);
    const count = reader.readInt32();
    if (count < 0 || count > Math.floor(reader.remaining / 4)) {
      throw protocolError('Invalid relation count in Truncate message');
    }
    const options = readByte(reader, 'truncate options');
    if ((options & ~0x03) !== 0) {
      throw protocolError('Invalid option flags in Truncate message');
    }
    const relations: PgOutputRelation[] = [];
    for (let index = 0; index < count; index += 1) {
      relations.push(this.getRelationOrThrow(reader.readUInt32()));
    }
    return xid === undefined
      ? { kind: 'truncate', relations, cascade: (options & 0x01) !== 0, restartIdentity: (options & 0x02) !== 0 }
      : { kind: 'truncate', xid, relations, cascade: (options & 0x01) !== 0, restartIdentity: (options & 0x02) !== 0 };
  }

  private readLogicalMessage(reader: BufferReader): PgOutputMessage {
    const xid = this.readStreamXid(reader);
    const flags = readByte(reader, 'logical message flags');
    if (flags !== 0 && flags !== 1) {
      throw protocolError('Invalid flags in Logical Message');
    }
    const lsn = readUInt64(reader);
    const prefix = reader.readCString();
    const length = reader.readInt32();
    if (length < 0) {
      throw protocolError('Invalid content length in Logical Message');
    }
    const content = Buffer.from(reader.readBytes(length));
    return xid === undefined
      ? { kind: 'logicalMessage', flags, lsn, transactional: flags === 1, prefix, content }
      : { kind: 'logicalMessage', xid, flags, lsn, transactional: flags === 1, prefix, content };
  }

  private readStreamStart(reader: BufferReader): PgOutputMessage {
    this.requireStreaming('Stream Start');
    if (this.activeStreamXid !== undefined) {
      throw protocolError('Nested Stream Start messages are not valid');
    }
    const xid = reader.readUInt32();
    const firstSegment = readBooleanByte(reader, 'Stream Start first-segment flag');
    return { kind: 'streamStart', xid, firstSegment };
  }

  private readStreamAbort(reader: BufferReader): PgOutputMessage {
    this.requireStreaming('Stream Abort');
    this.assertNotStreaming('Stream Abort');
    const xid = reader.readUInt32();
    const subXid = reader.readUInt32();
    if (this.protocolVersion >= 4 && this.streaming === 'parallel') {
      return { kind: 'streamAbort', xid, subXid, abortLsn: readUInt64(reader), abortTime: readInt64(reader) };
    }
    return { kind: 'streamAbort', xid, subXid };
  }

  private readStreamXid(reader: BufferReader): number | undefined {
    if (this.activeStreamXid === undefined) {
      return undefined;
    }
    // Changes can carry a subtransaction XID within the current stream segment.
    return reader.readUInt32();
  }

  private readReferencedRelation(reader: BufferReader): PgOutputRelation {
    return this.getRelationOrThrow(reader.readUInt32());
  }

  private getRelationOrThrow(id: number): PgOutputRelation {
    const relation = this.relations.get(id);
    if (relation === undefined) {
      throw protocolError('Received a pgoutput message for unknown relation ID ' + String(id));
    }
    return relation;
  }

  private requireStreaming(messageName: string): void {
    if (this.protocolVersion < 2 || this.streaming === false) {
      throw protocolError(messageName + ' requires pgoutput streaming with protocol version 2 or later');
    }
  }

  private requireTwoPhase(messageName: string): void {
    if (this.protocolVersion < 3 || !this.twoPhase) {
      throw protocolError(messageName + ' requires two-phase replication with protocol version 3 or later');
    }
  }

  private assertNotStreaming(messageName: string): void {
    if (this.activeStreamXid !== undefined) {
      throw protocolError(messageName + ' arrived before the streamed transaction segment ended');
    }
  }
}

function readTuple(reader: BufferReader, relation: PgOutputRelation, allowPartial: boolean): readonly PgOutputTupleValue[] {
  const count = reader.readUInt16();
  if (count > relation.columns.length || (!allowPartial && count !== relation.columns.length)) {
    throw protocolError('Tuple column count does not match Relation metadata');
  }
  const values: PgOutputTupleValue[] = [];
  for (let index = 0; index < count; index += 1) {
    const kind = readByte(reader, 'tuple value type');
    if (kind === 0x6e) {
      values.push(Object.freeze({ kind: 'null' }));
    } else if (kind === 0x75) {
      values.push(Object.freeze({ kind: 'unchangedToast' }));
    } else if (kind === 0x74 || kind === 0x62) {
      const length = reader.readInt32();
      if (length < 0) {
        throw protocolError('Invalid tuple value length');
      }
      values.push(Object.freeze({ kind: kind === 0x74 ? 'text' : 'binary', value: Buffer.from(reader.readBytes(length)) }));
    } else {
      throw protocolError('Unknown tuple value type: ' + printableByte(kind));
    }
  }
  return Object.freeze(values);
}

function readByte(reader: BufferReader, name: string): number {
  const value = reader.readBytes(1)[0];
  if (value === undefined) {
    throw protocolError('Missing ' + name);
  }
  return value;
}

function peekByte(reader: BufferReader): number {
  if (reader.remaining === 0) {
    throw protocolError('Message ended before its fields were complete');
  }
  return reader.peekUInt8();
}

function assertMarker(reader: BufferReader, expected: number, name: string): void {
  const actual = readByte(reader, name);
  if (actual !== expected) {
    throw protocolError(name + ' has an invalid marker');
  }
}

function readBooleanByte(reader: BufferReader, name: string): boolean {
  const value = readByte(reader, name);
  if (value !== 0 && value !== 1) {
    throw protocolError(name + ' must be zero or one');
  }
  return value === 1;
}

function readZeroFlags(reader: BufferReader, messageName: string): number {
  const flags = readByte(reader, messageName + ' flags');
  if (flags !== 0) {
    throw protocolError(messageName + ' flags must be zero');
  }
  return flags;
}

function readUInt64(reader: BufferReader): bigint {
  return reader.readBytes(8).readBigUInt64BE(0);
}

function readInt64(reader: BufferReader): bigint {
  return reader.readBytes(8).readBigInt64BE(0);
}

function validateOptions(
  protocolVersion: number,
  streaming: boolean | 'parallel',
  twoPhase: boolean,
): asserts protocolVersion is 1 | 2 | 3 | 4 {
  if (!Number.isInteger(protocolVersion) || protocolVersion < 1 || protocolVersion > 4) {
    throw new RangeError('pgoutput protocolVersion must be 1, 2, 3, or 4');
  }
  if (streaming === true && protocolVersion < 2) {
    throw new RangeError('pgoutput streaming requires protocol version 2 or later');
  }
  if (streaming === 'parallel' && protocolVersion < 4) {
    throw new RangeError('Parallel pgoutput streaming requires protocol version 4');
  }
  if (twoPhase && protocolVersion < 3) {
    throw new RangeError('pgoutput two-phase replication requires protocol version 3 or later');
  }
}

function printableByte(value: number): string {
  return value >= 0x20 && value <= 0x7e ? "'" + String.fromCharCode(value) + "'" : '0x' + value.toString(16).padStart(2, '0');
}

function protocolError(message: string): PostgresProtocolError {
  return new PostgresProtocolError(message);
}
