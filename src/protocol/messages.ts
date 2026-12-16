import { PostgresError } from '../errors.js';
import type { QueryRow, QueryValue, ResultColumn, WireFormat } from '../types.js';
import { type PostgresTextCodec, utf8Codec } from '../text-encoding.js';
import { BufferReader, BufferWriter, encodeBackendMessage } from './codec.js';

export function encodeErrorResponse(error: Error, type: 'E' | 'N' = 'E', encoding: PostgresTextCodec = utf8Codec): Buffer {
  const postgresError = error instanceof PostgresError
    ? error
    : new PostgresError(error.message || 'Internal server error');
  const writer = new BufferWriter(encoding);
  for (const [code, value] of [
    ['S', postgresError.severity], ['V', postgresError.severity],
    ['C', postgresError.code], ['M', postgresError.message],
  ] as const) {
    writer.writeBytes(Buffer.from(code));
    writeDiagnosticString(writer, value, encoding);
  }
  const fields: readonly (readonly [string, string | number | undefined])[] = [
    ['D', postgresError.detail], ['H', postgresError.hint], ['P', postgresError.position],
    ['p', postgresError.internalPosition], ['q', postgresError.internalQuery], ['W', postgresError.where],
    ['s', postgresError.schema], ['t', postgresError.table], ['c', postgresError.column],
    ['d', postgresError.dataType], ['n', postgresError.constraint], ['F', postgresError.file],
    ['L', postgresError.line], ['R', postgresError.routine],
  ];
  for (const [code, value] of fields) {
    if (value !== undefined) {
      writer.writeBytes(Buffer.from(code));
      writeDiagnosticString(writer, String(value), encoding);
    }
  }
  writer.writeBytes(Buffer.from([0]));
  return encodeBackendMessage(type, writer.toBuffer());
}

function writeDiagnosticString(writer: BufferWriter, value: string, encoding: PostgresTextCodec): void {
  let bytes: Buffer;
  try {
    bytes = encoding.encode(value.replaceAll('\0', '\\u{0}'));
  } catch {
    const escaped = Array.from(value, (char) => {
      try {
        if (char !== '\0') {
          encoding.encode(char);
          return char;
        }
      } catch {
        // Keep diagnostics readable even when the session cannot encode a character.
      }
      return '\\u{' + char.codePointAt(0)!.toString(16) + '}';
    }).join('');
    bytes = encoding.encode(escaped);
  }
  writer.writeBytes(bytes).writeBytes(Buffer.from([0]));
}

export function decodeErrorResponse(body: Buffer, encoding: PostgresTextCodec = utf8Codec): PostgresError {
  const reader = new BufferReader(body, encoding);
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

export function encodeParameterStatus(name: string, value: string, encoding: PostgresTextCodec = utf8Codec): Buffer {
  return encodeBackendMessage('S', new BufferWriter(encoding).writeCString(name).writeCString(value).toBuffer());
}

export function encodeParameterDescription(parameterTypes: readonly number[]): Buffer {
  if (parameterTypes.length > 0xffff) {
    throw new PostgresError('Too many query parameters', { code: '54000' });
  }
  const writer = new BufferWriter().writeUInt16(parameterTypes.length);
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

export function encodeRowDescription(columns: readonly ResultColumn[], formats: readonly WireFormat[], encoding: PostgresTextCodec = utf8Codec): Buffer {
  const expanded = expandFormats(formats, columns.length);
  if (columns.length > 0xffff) {
    throw new PostgresError('Too many result columns', { code: '54000' });
  }
  const writer = new BufferWriter(encoding).writeUInt16(columns.length);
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

export function encodeDataRow(row: QueryRow, columnCount: number, formats: readonly WireFormat[], encoding: PostgresTextCodec = utf8Codec): Buffer {
  const messageLength = dataRowMessageLength(row, columnCount, formats, encoding);
  const message = Buffer.allocUnsafe(messageLength);
  encodeDataRowInto(message, 0, row, columnCount, formats, messageLength, encoding);
  return message;
}

export function dataRowMessageLength(row: QueryRow, columnCount: number, formats: readonly WireFormat[], encoding: PostgresTextCodec = utf8Codec): number {
  if (row.length !== columnCount) {
    throw new PostgresError('Query row does not match its result description');
  }
  if (formats.length !== 0 && formats.length !== 1 && formats.length !== columnCount) {
    expandFormats(formats, columnCount);
  }
  if (row.length > 0xffff) {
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
    messageLength += 4 + encodedFieldLength(field, encoding);
  }
  return messageLength;
}

export function encodeDataRowInto(
  target: Buffer,
  offset: number,
  row: QueryRow,
  columnCount: number,
  formats: readonly WireFormat[],
  messageLength: number | undefined = undefined,
  encoding: PostgresTextCodec = utf8Codec,
): number {
  messageLength ??= dataRowMessageLength(row, columnCount, formats, encoding);
  if (!Number.isSafeInteger(offset) || offset < 0 || target.length - offset < messageLength) {
    throw new RangeError('DataRow target buffer is too small');
  }
  target.writeUInt8('D'.charCodeAt(0), offset);
  target.writeInt32BE(messageLength - 1, offset + 1);
  target.writeUInt16BE(row.length, offset + 5);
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
    const length = encodedFieldLength(field, encoding);
    target.writeInt32BE(length, cursor);
    cursor += 4;
    cursor += writeEncodedField(target, cursor, field, encoding);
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

function encodedFieldLength(value: string | Buffer, encoding: PostgresTextCodec): number {
  return typeof value === 'string' ? encoding.name === 'UTF8' ? Buffer.byteLength(value, 'utf8') : encoding.encode(value).length : value.length;
}

function writeEncodedField(message: Buffer, offset: number, value: string | Buffer, encoding: PostgresTextCodec): number {
  if (typeof value === 'string') {
    if (encoding.name === 'UTF8') return message.write(value, offset, 'utf8');
    const bytes = encoding.encode(value);
    bytes.copy(message, offset);
    return bytes.length;
  }
  value.copy(message, offset);
  return value.length;
}
