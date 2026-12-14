import { PostgresError } from '../errors.js';
import type { QueryRow, QueryValue, ResultColumn, WireFormat } from '../types.js';
import { BufferReader, BufferWriter, encodeBackendMessage } from './codec.js';

export function encodeErrorResponse(error: Error): Buffer {
  const postgresError = error instanceof PostgresError
    ? error
    : new PostgresError(error.message || 'Internal server error');
  const writer = new BufferWriter()
    .writeBytes(Buffer.from('S'))
    .writeCString(postgresError.severity)
    .writeBytes(Buffer.from('V'))
    .writeCString(postgresError.severity)
    .writeBytes(Buffer.from('C'))
    .writeCString(postgresError.code)
    .writeBytes(Buffer.from('M'))
    .writeCString(postgresError.message);
  if (postgresError.detail !== undefined) {
    writer.writeBytes(Buffer.from('D')).writeCString(postgresError.detail);
  }
  if (postgresError.hint !== undefined) {
    writer.writeBytes(Buffer.from('H')).writeCString(postgresError.hint);
  }
  if (postgresError.position !== undefined) {
    writer.writeBytes(Buffer.from('P')).writeCString(String(postgresError.position));
  }
  writer.writeBytes(Buffer.from([0]));
  return encodeBackendMessage('E', writer.toBuffer());
}

export function decodeErrorResponse(body: Buffer): PostgresError {
  const reader = new BufferReader(body);
  const fields = new Map<string, string>();
  let terminated = false;
  while (reader.remaining > 0) {
    const code = reader.readBytes(1).toString('ascii');
    if (code === '\0') {
      terminated = true;
      break;
    }
    fields.set(code, reader.readCString());
  }
  if (!terminated) {
    throw new PostgresError('ErrorResponse is missing its terminator', { code: '08P01', severity: 'FATAL' });
  }
  reader.assertDone();
  const message = fields.get('M') ?? 'PostgreSQL server returned an error';
  const severity = fields.get('V') ?? fields.get('S') ?? 'ERROR';
  const code = fields.get('C') ?? 'XX000';
  const detail = fields.get('D');
  const hint = fields.get('H');
  const position = readIntegerField(fields, 'P');
  const internalPosition = readIntegerField(fields, 'p');
  const internalQuery = fields.get('q');
  const where = fields.get('W');
  const schema = fields.get('s');
  const table = fields.get('t');
  const column = fields.get('c');
  const dataType = fields.get('d');
  const constraint = fields.get('n');
  const file = fields.get('F');
  const line = readIntegerField(fields, 'L');
  const routine = fields.get('R');
  return new PostgresError(message, {
    code,
    severity,
    ...(detail === undefined ? {} : { detail }),
    ...(hint === undefined ? {} : { hint }),
    ...(position === undefined ? {} : { position }),
    ...(internalPosition === undefined ? {} : { internalPosition }),
    ...(internalQuery === undefined ? {} : { internalQuery }),
    ...(where === undefined ? {} : { where }),
    ...(schema === undefined ? {} : { schema }),
    ...(table === undefined ? {} : { table }),
    ...(column === undefined ? {} : { column }),
    ...(dataType === undefined ? {} : { dataType }),
    ...(constraint === undefined ? {} : { constraint }),
    ...(file === undefined ? {} : { file }),
    ...(line === undefined ? {} : { line }),
    ...(routine === undefined ? {} : { routine }),
  });
}

function readIntegerField(fields: ReadonlyMap<string, string>, name: string): number | undefined {
  const value = fields.get(name);
  if (value === undefined) {
    return undefined;
  }
  const number = Number(value);
  return Number.isSafeInteger(number) ? number : undefined;
}

export function encodeParameterStatus(name: string, value: string): Buffer {
  return encodeBackendMessage('S', new BufferWriter().writeCString(name).writeCString(value).toBuffer());
}

export function encodeParameterDescription(parameterTypes: readonly number[]): Buffer {
  if (parameterTypes.length > 0x7fff) {
    throw new PostgresError('Too many query parameters', { code: '54000' });
  }
  const writer = new BufferWriter().writeInt16(parameterTypes.length);
  for (const typeOid of parameterTypes) {
    writer.writeUInt32(typeOid);
  }
  return encodeBackendMessage('t', writer.toBuffer());
}

export function expandFormats(formats: readonly WireFormat[], count: number): WireFormat[] {
  if (formats.length === 0) {
    return Array.from({ length: count }, () => 0);
  }
  if (formats.length === 1) {
    return Array.from({ length: count }, () => formats[0] ?? 0);
  }
  if (formats.length !== count) {
    throw new PostgresError('Format code count does not match the number of values', { code: '08P01' });
  }
  return [...formats];
}

export function encodeRowDescription(columns: readonly ResultColumn[], formats: readonly WireFormat[]): Buffer {
  const expanded = expandFormats(formats, columns.length);
  if (columns.length > 0x7fff) {
    throw new PostgresError('Too many result columns', { code: '54000' });
  }
  const writer = new BufferWriter().writeInt16(columns.length);
  columns.forEach((column, index) => {
    writer
      .writeCString(column.name)
      .writeUInt32(column.tableOid ?? 0)
      .writeInt16(column.attributeNumber ?? 0)
      .writeUInt32(column.typeOid ?? 25)
      .writeInt16(column.typeSize ?? -1)
      .writeInt32(column.typeModifier ?? -1)
      .writeInt16(expanded[index] ?? 0);
  });
  return encodeBackendMessage('T', writer.toBuffer());
}

export function encodeDataRow(row: QueryRow, columnCount: number, formats: readonly WireFormat[]): Buffer {
  const messageLength = dataRowMessageLength(row, columnCount, formats);
  const message = Buffer.allocUnsafe(messageLength);
  encodeDataRowInto(message, 0, row, columnCount, formats, messageLength);
  return message;
}

export function dataRowMessageLength(row: QueryRow, columnCount: number, formats: readonly WireFormat[]): number {
  if (row.length !== columnCount) {
    throw new PostgresError('Query row does not match its result description');
  }
  if (formats.length !== 0 && formats.length !== 1 && formats.length !== columnCount) {
    expandFormats(formats, columnCount);
  }
  if (row.length > 0x7fff) {
    throw new PostgresError('Too many values in a result row', { code: '54000' });
  }
  let messageLength = 7;
  for (let index = 0; index < row.length; index += 1) {
    const value = row[index];
    if (value === undefined) {
      throw new PostgresError('Query row contains an undefined value');
    }
    if (value === null) {
      messageLength += 4;
      continue;
    }
    const field = encodedField(value, formatAt(formats, index));
    messageLength += 4 + encodedFieldLength(field);
  }
  return messageLength;
}

export function encodeDataRowInto(
  target: Buffer,
  offset: number,
  row: QueryRow,
  columnCount: number,
  formats: readonly WireFormat[],
  messageLength = dataRowMessageLength(row, columnCount, formats),
): number {
  if (!Number.isSafeInteger(offset) || offset < 0 || target.length - offset < messageLength) {
    throw new RangeError('DataRow target buffer is too small');
  }
  target.writeUInt8('D'.charCodeAt(0), offset);
  target.writeInt32BE(messageLength - 1, offset + 1);
  target.writeInt16BE(row.length, offset + 5);
  let cursor = offset + 7;
  for (let index = 0; index < row.length; index += 1) {
    const value = row[index];
    if (value === undefined) {
      throw new PostgresError('Query row contains an undefined value');
    }
    if (value === null) {
      target.writeInt32BE(-1, cursor);
      cursor += 4;
      continue;
    }
    const field = encodedField(value, formatAt(formats, index));
    const length = encodedFieldLength(field);
    target.writeInt32BE(length, cursor);
    cursor += 4;
    cursor += writeEncodedField(target, cursor, field);
  }
  return messageLength;
}

export function encodeReadyForQuery(status: 'I' | 'T' | 'E'): Buffer {
  return encodeBackendMessage('Z', Buffer.from(status));
}

function formatAt(formats: readonly WireFormat[], index: number): WireFormat {
  return formats.length === 1 ? formats[0] ?? 0 : formats[index] ?? 0;
}

function encodedField(value: Exclude<QueryValue, null>, format: WireFormat): string | Buffer {
  if (Buffer.isBuffer(value)) {
    return value;
  }
  if (typeof value === 'string') {
    if (format === 1) {
      throw new PostgresError('Binary result format requires binary field values', { code: '0A000' });
    }
    return value;
  }
  if (format === 1) {
    if (value.binary === undefined) {
      throw new PostgresError('Binary result format requires binary field values', { code: '0A000' });
    }
    return value.binary;
  }
  return value.text;
}

function encodedFieldLength(value: string | Buffer): number {
  return typeof value === 'string' ? Buffer.byteLength(value, 'utf8') : value.length;
}

function writeEncodedField(message: Buffer, offset: number, value: string | Buffer): number {
  if (typeof value === 'string') {
    return message.write(value, offset, 'utf8');
  }
  value.copy(message, offset);
  return value.length;
}
