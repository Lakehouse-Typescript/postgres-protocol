import { inflateSync } from 'node:zlib';
import { PostgresError } from './errors.js';
import { postgresEncodingData } from './encoding-data.js';

type Range = readonly [number, number, number];

interface EncodingData {
  e: [number, string][];
  d: [string, string][];
  c: [string, string][];
  er: Range[];
  dr: Range[];
}

interface Tables {
  encode: Map<number, Buffer>;
  decode: Map<number, string>;
  combined: Map<string, Buffer>;
  encodeRanges: Range[];
  decodeRanges: Range[];
}

const cache = new Map<string, PostgresTextCodec>();

export function getPostgresTextCodec(name: string): PostgresTextCodec {
  const normalized = name.toUpperCase().replace(/[^A-Z0-9]/g, '');
  const canonical = encodingAliases[normalized];
  if (canonical === undefined) {
    throw new PostgresError('Unsupported PostgreSQL encoding: ' + name, { code: '22023' });
  }
  let codec = cache.get(canonical);
  if (codec === undefined) {
    codec = new PostgresTextCodec(canonical);
    cache.set(canonical, codec);
  }
  return codec;
}

export class PostgresTextCodec {
  private tables: Tables | undefined;

  constructor(readonly name: string) {}

  encode(value: string): Buffer {
    if (this.name === 'UTF8') return Buffer.from(value, 'utf8');
    if (this.name === 'SQL_ASCII' || this.name === 'MULE_INTERNAL') {
      for (const char of value) {
        if (char.codePointAt(0)! > 255) throw this.unrepresentable(char);
      }
      return Buffer.from(value, 'latin1');
    }
    if (/^[\x00-\x7f]*$/.test(value)) return Buffer.from(value, 'ascii');
    const tables = this.getTables();
    const chars = Array.from(value);
    const output = Buffer.allocUnsafe(value.length * 4);
    let written = 0;
    for (let index = 0; index < chars.length; index++) {
      const char = chars[index]!;
      const code = char.codePointAt(0)!;
      if (code < 128) {
        output[written++] = code;
        continue;
      }
      const pair = index + 1 < chars.length ? tables.combined.get(char + chars[index + 1]!) : undefined;
      if (pair !== undefined) {
        written += pair.copy(output, written);
        index++;
        continue;
      }
      const direct = tables.encode.get(code);
      if (direct !== undefined) {
        written += direct.copy(output, written);
        continue;
      }
      const pointer = findRange(tables.encodeRanges, code);
      if (pointer !== undefined) {
        written += gbBytes(pointer).copy(output, written);
        continue;
      }
      throw this.unrepresentable(char);
    }
    return Buffer.from(output.subarray(0, written));
  }

  decode(value: Buffer): string {
    if (this.name === 'UTF8') return value.toString('utf8');
    if (this.name === 'SQL_ASCII' || this.name === 'MULE_INTERNAL') return value.toString('latin1');
    if (value.every((byte) => byte < 128)) return value.toString('ascii');
    const tables = this.getTables();
    const parts: string[] = [];
    for (let offset = 0; offset < value.length;) {
      const first = value[offset]!;
      if (first < 128) {
        parts.push(String.fromCharCode(first));
        offset++;
        continue;
      }
      if (this.name === 'GB18030' && offset + 3 < value.length
        && first >= 0x81 && first <= 0xfe && value[offset + 1]! >= 0x30 && value[offset + 1]! <= 0x39
        && value[offset + 2]! >= 0x81 && value[offset + 2]! <= 0xfe
        && value[offset + 3]! >= 0x30 && value[offset + 3]! <= 0x39) {
        const pointer = (((first - 0x81) * 10 + value[offset + 1]! - 0x30) * 126 + value[offset + 2]! - 0x81) * 10 + value[offset + 3]! - 0x30;
        const code = findRange(tables.decodeRanges, pointer);
        if (code !== undefined) {
          parts.push(String.fromCodePoint(code));
          offset += 4;
          continue;
        }
      }
      let found = false;
      for (let size = Math.min(4, value.length - offset); size >= 1; size--) {
        let key = 0;
        for (let i = 0; i < size; i++) key = key * 256 + value[offset + i]!;
        const text = tables.decode.get(key);
        if (text !== undefined) {
          parts.push(text);
          offset += size;
          found = true;
          break;
        }
      }
      if (!found) throw new PostgresError('Invalid byte sequence for ' + this.name, { code: '22021' });
    }
    return parts.join('');
  }

  private unrepresentable(char: string): PostgresError {
    return new PostgresError('Character cannot be represented in ' + this.name + ': ' + char, { code: '22P05' });
  }

  private getTables(): Tables {
    if (this.tables !== undefined) return this.tables;
    const compressed = postgresEncodingData[this.name];
    if (compressed === undefined) throw new PostgresError('Unsupported PostgreSQL encoding: ' + this.name, { code: '22023' });
    const data = JSON.parse(inflateSync(Buffer.from(compressed, 'base64')).toString('utf8')) as EncodingData;
    const encode = new Map(data.e.map(([code, hex]) => [code, Buffer.from(hex, 'hex')]));
    const decode = new Map(data.d.map(([hex, text]) => [Number.parseInt(hex, 16), text]));
    // Some PostgreSQL conversions emit byte sequences its input validator
    // rejects, notably JOHAB and EUC_TW. They can still arrive over the wire.
    for (const [code, bytes] of encode) {
      const key = Number.parseInt(bytes.toString('hex'), 16);
      if (key >= 128 && !decode.has(key)) decode.set(key, String.fromCodePoint(code));
    }
    const combined = new Map(data.c.map(([text, hex]) => [text, Buffer.from(hex, 'hex')]));
    this.tables = { encode, decode, combined, encodeRanges: data.er, decodeRanges: data.dr };
    return this.tables;
  }
}

export const utf8Codec = new PostgresTextCodec('UTF8');

function findRange(ranges: readonly Range[], value: number): number | undefined {
  let low = 0;
  let high = ranges.length - 1;
  while (low <= high) {
    const middle = (low + high) >>> 1;
    const [start, end, target] = ranges[middle]!;
    if (value < start) high = middle - 1;
    else if (value > end) low = middle + 1;
    else return target + value - start;
  }
  return undefined;
}

function gbBytes(pointer: number): Buffer {
  const d = pointer % 10;
  pointer = Math.floor(pointer / 10);
  const c = pointer % 126;
  pointer = Math.floor(pointer / 126);
  const b = pointer % 10;
  const a = Math.floor(pointer / 10);
  return Buffer.from([0x81 + a, 0x30 + b, 0x81 + c, 0x30 + d]);
}

const encodingAliases: Readonly<Record<string, string>> = {
  ABC: 'WIN1258',
  ALT: 'WIN866',
  BIG5: 'BIG5',
  EUCCN: 'EUC_CN',
  EUCJIS2004: 'EUC_JIS_2004',
  EUCJP: 'EUC_JP',
  EUCKR: 'EUC_KR',
  EUCTW: 'EUC_TW',
  GB18030: 'GB18030',
  GBK: 'GBK',
  ISO88591: 'LATIN1',
  ISO885910: 'LATIN6',
  ISO885913: 'LATIN7',
  ISO885914: 'LATIN8',
  ISO885915: 'LATIN9',
  ISO885916: 'LATIN10',
  ISO88592: 'LATIN2',
  ISO88593: 'LATIN3',
  ISO88594: 'LATIN4',
  ISO88595: 'ISO_8859_5',
  ISO88596: 'ISO_8859_6',
  ISO88597: 'ISO_8859_7',
  ISO88598: 'ISO_8859_8',
  ISO88599: 'LATIN5',
  JOHAB: 'JOHAB',
  KOI8: 'KOI8R',
  KOI8R: 'KOI8R',
  KOI8U: 'KOI8U',
  LATIN1: 'LATIN1',
  LATIN10: 'LATIN10',
  LATIN2: 'LATIN2',
  LATIN3: 'LATIN3',
  LATIN4: 'LATIN4',
  LATIN5: 'LATIN5',
  LATIN6: 'LATIN6',
  LATIN7: 'LATIN7',
  LATIN8: 'LATIN8',
  LATIN9: 'LATIN9',
  MSKANJI: 'SJIS',
  MULEINTERNAL: 'MULE_INTERNAL',
  SHIFTJIS: 'SJIS',
  SHIFTJIS2004: 'SHIFT_JIS_2004',
  SJIS: 'SJIS',
  SQLASCII: 'SQL_ASCII',
  TCVN: 'WIN1258',
  TCVN5712: 'WIN1258',
  UHC: 'UHC',
  UNICODE: 'UTF8',
  UTF8: 'UTF8',
  VSCII: 'WIN1258',
  WIN: 'WIN1251',
  WIN1250: 'WIN1250',
  WIN1251: 'WIN1251',
  WIN1252: 'WIN1252',
  WIN1253: 'WIN1253',
  WIN1254: 'WIN1254',
  WIN1255: 'WIN1255',
  WIN1256: 'WIN1256',
  WIN1257: 'WIN1257',
  WIN1258: 'WIN1258',
  WIN866: 'WIN866',
  WIN874: 'WIN874',
  WIN932: 'SJIS',
  WIN936: 'GBK',
  WIN949: 'UHC',
  WIN950: 'BIG5',
  WINDOWS1250: 'WIN1250',
  WINDOWS1251: 'WIN1251',
  WINDOWS1252: 'WIN1252',
  WINDOWS1253: 'WIN1253',
  WINDOWS1254: 'WIN1254',
  WINDOWS1255: 'WIN1255',
  WINDOWS1256: 'WIN1256',
  WINDOWS1257: 'WIN1257',
  WINDOWS1258: 'WIN1258',
  WINDOWS866: 'WIN866',
  WINDOWS874: 'WIN874',
  WINDOWS932: 'SJIS',
  WINDOWS936: 'GBK',
  WINDOWS949: 'UHC',
  WINDOWS950: 'BIG5',
};
