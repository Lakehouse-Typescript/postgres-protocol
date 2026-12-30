import { mapResult, type Mapping, type SqlColumn, type SqlResult } from './sql-rows.js';
import { bytes, decimal, integerType, temporal, text } from './sql-values.js';
import type { FieldValue, QueryValue, ResultColumn } from './types.js';

/** Describe SQL columns without opening a row stream. */
export function toPostgresColumns(columns: readonly SqlColumn[]): ResultColumn[] {
  return columns.map((column) => compile(column).column);
}

/** Serve a schema-bearing SQL result as a single, streaming SELECT. */
export function toPostgresResult(source: SqlResult) {
  const result = mapResult(source, compile);
  return {
    columns: result.columns,
    rows: result.rows,
    get commandTag() {
      return 'SELECT ' + result.count;
    },
  };
}

function compile({ name, type }: SqlColumn): Mapping<ResultColumn, QueryValue> {
  const sql = type.trim().toUpperCase();
  const field = (typeOid: number, typeSize: number, encode: (value: unknown) => QueryValue, typeModifier = -1) => ({
    column: { name, typeOid, typeSize, typeModifier },
    encode,
  });
  const int = integerType(sql);
  if (int) {
    const { bits, unsigned, encode } = int;
    const signedBits = bits + Number(unsigned);
    if (signedBits <= 16) {
      return field(21, 2, encode);
    }
    if (signedBits <= 32) {
      return field(23, 4, encode);
    }
    if (signedBits <= 64) {
      return field(20, 8, encode);
    }
    return field(1700, -1, (value) => numeric(String(encode(value))), numericModifier(bits === 64 ? 20 : 39, 0));
  }
  const fixed = /^DECIMAL\((\d+),\s*(\d+)\)$/.exec(sql);
  if (fixed) {
    const precision = Number(fixed[1]);
    const scale = Number(fixed[2]);
    if (precision < 1 || precision > 1000 || scale > precision) {
      throw new RangeError('Invalid PostgreSQL numeric type');
    }
    return field(1700, -1, (value) => numeric(decimal(value, precision, scale)), numericModifier(precision, scale));
  }
  if (sql === 'BOOLEAN') {
    return field(16, 1, (value) => {
      if (typeof value !== 'boolean') {
        throw new TypeError('Expected a boolean');
      }
      return { text: value ? 't' : 'f', binary: Buffer.from([value ? 1 : 0]) };
    });
  }
  if (sql === 'FLOAT' || sql === 'REAL' || sql === 'DOUBLE') {
    const single = sql !== 'DOUBLE';
    return field(single ? 700 : 701, single ? 4 : 8, (value) => {
      if (typeof value !== 'number') {
        throw new TypeError('Expected a floating-point number');
      }
      return encoded(Object.is(value, -0) ? '-0' : String(value), () => {
        const data = Buffer.allocUnsafe(single ? 4 : 8);
        if (single) {
          data.writeFloatBE(value);
        } else {
          data.writeDoubleBE(value);
        }
        return data;
      });
    });
  }
  if (sql === 'VARBINARY' || sql === 'BLOB') {
    return field(17, -1, (value) => {
      const binary = Buffer.from(bytes(value));
      return { text: '\\x' + binary.toString('hex'), binary };
    });
  }
  if (sql === 'DATE') {
    return field(1082, 4, (value) => calendar(value));
  }
  const timestamp = /^TIMESTAMP(?:\(([0-6])\))?$/.exec(sql);
  if (timestamp) {
    const scale = Number(timestamp[1] ?? 6);
    return field(1114, 8, (value) => calendar(value, scale), scale);
  }
  if (/^(?:(?:VAR)?CHAR(?:\(\d+\))?|TEXT|UUID|JSON|UNKNOWN|NULL)$/.test(sql)) {
    return field(25, -1, text);
  }
  throw new TypeError(`Unsupported SQL type ${type} for column ${name}. Cast it to VARCHAR in the query`);
}

function calendar(value: unknown, scale?: number): FieldValue {
  const display = temporal(value, scale);
  return encoded(display, () => {
    const millis = Date.parse(display.slice(0, 10) + 'T00:00:00Z') - Date.UTC(2000, 0, 1);
    const binary = Buffer.allocUnsafe(scale === undefined ? 4 : 8);
    if (scale === undefined) {
      binary.writeInt32BE(millis / 86400000);
    } else {
      const seconds =
        Number(display.slice(11, 13)) * 3600 + Number(display.slice(14, 16)) * 60 + Number(display.slice(17, 19));
      const micros = Number(display.slice(20).padEnd(6, '0'));
      binary.writeBigInt64BE(BigInt(millis) * 1000n + BigInt(seconds * 1_000_000 + micros));
    }
    return binary;
  });
}

function encoded(text: string, write: () => Buffer): FieldValue {
  let binary: Buffer | undefined;
  return {
    text,
    get binary() {
      return (binary ??= write());
    },
  };
}

function numericModifier(precision: number, scale: number): number {
  return (precision << 16) + scale + 4;
}

// PostgreSQL sends base-10000 digits, the exponent of the first group, sign and display scale.
function numeric(value: string): FieldValue {
  return encoded(value, () => {
    const [whole = '', fraction = ''] = value.replace(/^-/, '').split('.');
    const groups = Math.ceil(whole.length / 4);
    const digits = whole.padStart(groups * 4, '0') + fraction.padEnd(Math.ceil(fraction.length / 4) * 4, '0');
    let start = 0;
    let end = digits.length;
    while (start < end && digits.slice(start, start + 4) === '0000') {
      start += 4;
    }
    while (end > start && digits.slice(end - 4, end) === '0000') {
      end -= 4;
    }
    const count = (end - start) / 4;
    const binary = Buffer.allocUnsafe(8 + 2 * count);
    binary.writeInt16BE(count, 0);
    binary.writeInt16BE(count ? groups - 1 - start / 4 : 0, 2);
    binary.writeInt16BE(count && value.startsWith('-') ? 0x4000 : 0, 4);
    binary.writeInt16BE(fraction.length, 6);
    for (let i = start; i < end; i += 4) {
      binary.writeUInt16BE(Number(digits.slice(i, i + 4)), 8 + (i - start) / 2);
    }
    return binary;
  });
}
