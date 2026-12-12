import type { PostgresLsn } from '../types.js';

const maximumLsn = 0xffff_ffff_ffff_ffffn;

export function parsePostgresLsn(value: PostgresLsn): bigint {
  if (typeof value === 'bigint') {
    if (value < 0n || value > maximumLsn) {
      throw new RangeError('PostgreSQL LSN must be an unsigned 64-bit value');
    }
    return value;
  }
  const match = /^([0-9a-fA-F]{1,8})\/([0-9a-fA-F]{1,8})$/.exec(value);
  if (match === null || match[1] === undefined || match[2] === undefined) {
    throw new TypeError('PostgreSQL LSN must use the X/Y hexadecimal format');
  }
  return (BigInt('0x' + match[1]) << 32n) | BigInt('0x' + match[2]);
}

export function formatPostgresLsn(value: PostgresLsn): string {
  const lsn = parsePostgresLsn(value);
  const high = (lsn >> 32n).toString(16).toUpperCase();
  const low = (lsn & 0xffff_ffffn).toString(16).toUpperCase().padStart(8, '0');
  return high + '/' + low;
}
