import { PostgresError } from './errors.js';
import type { BoundParameter, ClientParameter, WireFormat } from './types.js';

export type CapturedParameter = string | BoundParameter | null;

/** A pool may pass these owned bytes through another queue before the client binds them. */
class CapturedBuffer implements BoundParameter {
  readonly value: Buffer | null;
  readonly format: WireFormat;
  readonly typeOid: number;

  constructor({ value, format, typeOid }: BoundParameter) {
    if (value !== null && !Buffer.isBuffer(value)) {
      throw new TypeError('Bound parameter values must be Buffers or null');
    }
    if (format !== 0 && format !== 1) {
      throw new TypeError('Bound parameter format must be text (0) or binary (1)');
    }
    if (!Number.isSafeInteger(typeOid) || typeOid < 0 || typeOid > 0xffff_ffff) {
      throw new RangeError('Bound parameter typeOid must be an unsigned 32-bit integer');
    }
    this.value = value === null ? null : Buffer.from(value);
    this.format = format;
    this.typeOid = typeOid;
  }
}

/** Capture mutable inputs now. The connection chooses the text encoding in query order. */
export function captureParameters(parameters: readonly ClientParameter[]): readonly CapturedParameter[] {
  if (parameters.length > 0xffff) {
    throw new PostgresError('Too many query parameters', { code: '54000' });
  }
  return Array.from(parameters, (value) => {
    if (value === null || value instanceof CapturedBuffer) return value;
    if (value instanceof Date) return timestampText(value);
    if (typeof value === 'object') return new CapturedBuffer(value);
    if (typeof value === 'string' || typeof value === 'boolean' || typeof value === 'number' || typeof value === 'bigint') {
      return String(value);
    }
    throw new TypeError('Invalid query parameter. Use null for SQL NULL');
  });
}

function timestampText(value: Date): string {
  if (!Number.isFinite(value.getTime())) throw new TypeError('Invalid Date query parameter');
  const year = value.getUTCFullYear();
  const iso = value.toISOString();
  if (year >= 1 && year <= 9999) return iso;
  // PostgreSQL counts 1 BC immediately before 1 AD and uses unsigned extended years.
  const suffix = iso.slice(iso.indexOf('-', 1));
  return year > 0 ? String(year) + suffix : String(1 - year).padStart(4, '0') + suffix + ' BC';
}
