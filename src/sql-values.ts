const widths = new Map([
  ['TINYINT', 8],
  ['SMALLINT', 16],
  ['INTEGER', 32],
  ['BIGINT', 64],
  ['HUGEINT', 128],
]);

export function integerType(sql: string) {
  const unsigned = sql.startsWith('U');
  const bits = widths.get(unsigned ? sql.slice(1) : sql);
  if (bits === undefined) {
    return undefined;
  }
  const limit = 1n << BigInt(unsigned ? bits : bits - 1);
  const minimum = unsigned ? 0n : -limit;
  const encode = (value: unknown) => {
    if (typeof value !== 'bigint' && (typeof value !== 'number' || !Number.isSafeInteger(value))) {
      throw new TypeError('Use bigint or a safe integer for integer columns');
    }
    if (value < minimum || value >= limit) {
      throw new RangeError('Integer outside declared column range');
    }
    return value;
  };
  return { bits, unsigned, encode };
}

export function decimal(value: unknown, precision: number, scale: number): string {
  if (typeof value !== 'string' || !/^-?\d+(?:\.\d+)?$/.test(value)) {
    throw new TypeError('Use exact decimal strings for DECIMAL columns');
  }
  const [whole = '', fraction = ''] = value.split('.');
  if (whole.replace(/^-?0*/, '').length > precision - scale || fraction.length > scale) {
    throw new RangeError('Decimal outside declared precision or scale');
  }
  return scale === 0 ? whole : whole + '.' + fraction.padEnd(scale, '0');
}

export function text(value: unknown): string {
  if (typeof value !== 'string') {
    throw new TypeError('Expected text');
  }
  return value;
}

export function bytes(value: unknown): Uint8Array {
  if (!(value instanceof Uint8Array)) {
    throw new TypeError('Expected binary bytes');
  }
  return value;
}

export function temporal(value: unknown, scale?: number): string {
  const iso = value instanceof Date ? value.toISOString() : text(value);
  const date = iso.slice(0, 10);
  const millis = Date.parse(date + 'T00:00:00Z');
  if (
    !/^\d{4}-\d{2}-\d{2}$/.test(date) ||
    !Number.isFinite(millis) ||
    new Date(millis).toISOString().slice(0, 10) !== date
  ) {
    throw new RangeError('Expected a calendar date in YYYY-MM-DD format');
  }
  if (scale === undefined && (value instanceof Date || iso.length === 10)) {
    return date;
  }
  const time = iso.slice(11).replace(/Z$/, '');
  if (
    scale === undefined ||
    !/[T ]/.test(iso.charAt(10)) ||
    !/^(?:[01]\d|2[0-3]):[0-5]\d:[0-5]\d(?:\.\d{1,6})?$/.test(time)
  ) {
    throw new RangeError('Expected a timestamp with up to six fractional digits');
  }
  const fraction = time.slice(9);
  if (/[1-9]/.test(fraction.slice(scale))) {
    throw new RangeError('Timestamp exceeds declared precision');
  }
  const suffix = scale ? '.' + fraction.slice(0, scale).padEnd(scale, '0') : '';
  return date + ' ' + time.slice(0, 8) + suffix;
}
