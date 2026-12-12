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
  const positionText = fields.get('P');
  const position = positionText === undefined ? undefined : Number(positionText);
  return new PostgresError(message, {
    code,
    severity,
    ...(detail === undefined ? {} : { detail }),
    ...(hint === undefined ? {} : { hint }),
    ...(position === undefined || !Number.isSafeInteger(position) ? {} : { position }),
  });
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
    throw new PostgresError('Format code count does not match the number of values', { code: '08P01', severity: 'FATAL' });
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
  if (row.length !== columnCount) {
    throw new PostgresError('Query row does not match its result description');
  }
  const expanded = expandFormats(formats, columnCount);
  if (row.length > 0x7fff) {
    throw new PostgresError('Too many values in a result row', { code: '54000' });
  }
  const writer = new BufferWriter().writeInt16(row.length);
  row.forEach((value, index) => {
    if (value === null) {
      writer.writeInt32(-1);
      return;
    }
    const bytes = encodeValue(value, expanded[index] ?? 0);
    writer.writeInt32(bytes.length).writeBytes(bytes);
  });
  return encodeBackendMessage('D', writer.toBuffer());
}

export function encodeReadyForQuery(status: 'I' | 'T' | 'E'): Buffer {
  return encodeBackendMessage('Z', Buffer.from(status));
}

function encodeValue(value: QueryValue, format: WireFormat): Buffer {
  if (value === null) {
    throw new PostgresError('Null values must be encoded without field bytes');
  }
  if (Buffer.isBuffer(value)) {
    return value;
  }
  if (typeof value === 'string') {
    if (format === 1) {
      throw new PostgresError('Binary result format requires binary field values', { code: '0A000' });
    }
    return Buffer.from(value, 'utf8');
  }
  if (format === 1) {
    if (value.binary === undefined) {
      throw new PostgresError('Binary result format requires binary field values', { code: '0A000' });
    }
    return value.binary;
  }
  return typeof value.text === 'string' ? Buffer.from(value.text, 'utf8') : value.text;
}
