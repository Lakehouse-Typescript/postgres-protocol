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

// Both description messages start with a tag, a length including itself, and a field count.
function descriptionMessage(tag: 't' | 'T', count: number, payloadLength: number): Buffer {
  const message = Buffer.allocUnsafe(7 + payloadLength);
  message[0] = tag.charCodeAt(0);
  message.writeInt32BE(message.length - 1, 1);
  message.writeUInt16BE(count, 5);
  return message;
}

export function encodeParameterDescription(parameterTypes: readonly number[]): Buffer {
  if (parameterTypes.length > 0xffff) {
    throw new PostgresError('Too many query parameters', { code: '54000' });
  }
  const count = parameterTypes.length;
  const message = descriptionMessage('t', count, 4 * count);
  for (let i = 0; i < count; i++) {
    message.writeUInt32BE(parameterTypes[i]!, 7 + 4 * i);
  }
  return message;
}

function checkFormatCount(formats: readonly WireFormat[], count: number): void {
  if (formats.length > 1 && formats.length !== count) {
    throw new PostgresError('Format code count does not match the number of values', { code: '08P01' });
  }
}

export function expandFormats(formats: readonly WireFormat[], count: number): WireFormat[] {
  if (formats.length === 0) {
    return Array.from({ length: count }, () => 0);
  }
  if (formats.length === 1) {
    return Array.from({ length: count }, () => formats[0] ?? 0);
  }
  checkFormatCount(formats, count);
  return [...formats];
}

export function encodeRowDescription(columns: readonly ResultColumn[], formats: readonly WireFormat[], encoding: PostgresTextCodec = utf8Codec): Buffer {
  const count = columns.length;
  checkFormatCount(formats, count);
  if (count > 0xffff) {
    throw new PostgresError('Too many result columns', { code: '54000' });
  }
  // Each field has a terminated name followed by 18 bytes of fixed-width metadata.
  let length = 19 * count;
  const names = columns.map(({ name }) => {
    if (name.includes('\0')) throw new TypeError('CString values cannot contain a zero byte');
    const value = encoding.name === 'UTF8' ? name : encoding.encode(name);
    length += encodedFieldLength(value, encoding);
    return value;
  });
  const message = descriptionMessage('T', count, length);
  let offset = 7;
  for (let i = 0; i < count; i++) {
    const column = columns[i]!;
    offset += writeEncodedField(message, offset, names[i]!, encoding);
    message[offset++] = 0;
    offset = message.writeUInt32BE(column.tableOid ?? 0, offset);
    offset = message.writeInt16BE(column.attributeNumber ?? 0, offset);
    offset = message.writeUInt32BE(column.typeOid ?? 25, offset);
    offset = message.writeInt16BE(column.typeSize ?? integerSize(column.typeOid) ?? -1, offset);
    offset = message.writeInt32BE(column.typeModifier ?? -1, offset);
    offset = message.writeInt16BE(formatAt(formats, i), offset);
  }
  return message;
}

export type RowDescription = number | readonly ResultColumn[];

export function encodeDataRow(row: QueryRow, columns: RowDescription, formats: readonly WireFormat[], encoding: PostgresTextCodec = utf8Codec): Buffer {
  const messageLength = dataRowMessageLength(row, columns, formats, encoding);
  const message = Buffer.allocUnsafe(messageLength);
  encodeDataRowInto(message, 0, row, columns, formats, messageLength, encoding);
  return message;
}

export function dataRowMessageLength(row: QueryRow, columns: RowDescription, formats: readonly WireFormat[], encoding: PostgresTextCodec = utf8Codec): number {
  const columnCount = typeof columns === 'number' ? columns : columns.length;
  if (row.length !== columnCount) {
    throw new PostgresError('Query row does not match its result description');
  }
  checkFormatCount(formats, columnCount);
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
    const format = formatAt(formats, index);
    const oid = typeof columns === 'number' ? undefined : columns[index]?.typeOid ?? 25;
    if (typeof value === 'bigint' || typeof value === 'number') {
      const width = checkedIntegerSize(value, oid);
      messageLength += 4 + (format === 1 ? width : encodedFieldLength(String(value), encoding));
      continue;
    }
    messageLength += 4 + encodedFieldLength(encodedField(value, format, oid), encoding);
  }
  return messageLength;
}

export function encodeDataRowInto(
  target: Buffer,
  offset: number,
  row: QueryRow,
  columns: RowDescription,
  formats: readonly WireFormat[],
  messageLength: number | undefined = undefined,
  encoding: PostgresTextCodec = utf8Codec,
): number {
  messageLength ??= dataRowMessageLength(row, columns, formats, encoding);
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
    const format = formatAt(formats, index);
    const oid = typeof columns === 'number' ? undefined : columns[index]?.typeOid ?? 25;
    let field: string | Buffer;
    if (typeof value === 'bigint' || typeof value === 'number') {
      if (format === 1) {
        // Write network byte order directly into the batch, including the length prefix.
        const width = checkedIntegerSize(value, oid);
        target.writeInt32BE(width, cursor);
        if (width === 8) {
          target.writeBigInt64BE(BigInt(value), cursor + 4);
        } else {
          target.writeIntBE(Number(value), cursor + 4, width);
        }
        cursor += 4 + width;
        continue;
      }
      field = String(value);
    } else {
      field = encodedField(value, format, oid);
    }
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

function integerSize(oid: number | undefined): 2 | 4 | 8 | undefined {
  switch (oid) {
    case 20: return 8;
    case 21: return 2;
    case 23: return 4;
    default: return undefined;
  }
}

function checkedIntegerSize(value: number | bigint, oid: number | undefined): 2 | 4 | 8 {
  const width = integerSize(oid);
  if (width === undefined) {
    throw new PostgresError('Integer results require an int2, int4 or int8 column', { code: '42804' });
  }
  if (
    (typeof value === 'number' && !Number.isSafeInteger(value)) ||
    (width === 2 && (value < -32768 || value > 32767)) ||
    (width === 4 && (value < -2147483648 || value > 2147483647)) ||
    (width === 8 && typeof value === 'bigint' && (value < -9223372036854775808n || value > 9223372036854775807n))
  ) {
    throw new PostgresError('Integer result is outside its exact range', { code: '22003' });
  }
  return width;
}

function encodedField(value: Exclude<QueryValue, null | number | bigint>, format: WireFormat, oid: number | undefined): string | Buffer {
  if (Buffer.isBuffer(value)) {
    return value;
  }
  if (typeof value === 'string') {
    // The binary representations of text, varchar and bpchar use the client encoding.
    if (format === 1 && oid !== 25 && oid !== 1043 && oid !== 1042) {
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
