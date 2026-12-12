import { createHash, createHmac, pbkdf2, pbkdf2Sync, randomBytes, timingSafeEqual } from 'node:crypto';
import { PostgresError } from './errors.js';
import type { ScramVerifier } from './types.js';

const encoder = new TextEncoder();
const randAlRanges: readonly (readonly [number, number])[] = [
  [0x05be, 0x05be], [0x05c0, 0x05c0], [0x05c3, 0x05c3], [0x05d0, 0x05ea],
  [0x05f0, 0x05f4], [0x061b, 0x061b], [0x061f, 0x061f], [0x0621, 0x063a],
  [0x0640, 0x064a], [0x066d, 0x066f], [0x0671, 0x06d5], [0x06dd, 0x06dd],
  [0x06e5, 0x06e6], [0x06fa, 0x06fe], [0x0700, 0x070d], [0x0710, 0x0710],
  [0x0712, 0x072c], [0x0780, 0x07a5], [0x07b1, 0x07b1], [0x200f, 0x200f],
  [0xfb1d, 0xfb1d], [0xfb1f, 0xfb28], [0xfb2a, 0xfb36], [0xfb38, 0xfb3c],
  [0xfb3e, 0xfb3e], [0xfb40, 0xfb41], [0xfb43, 0xfb44], [0xfb46, 0xfbb1],
  [0xfbd3, 0xfd3d], [0xfd50, 0xfd8f], [0xfd92, 0xfdc7], [0xfdf0, 0xfdfc],
  [0xfe70, 0xfe74], [0xfe76, 0xfefc],
];

export function createScramVerifier(
  password: string,
  options: { readonly salt?: Buffer; readonly iterations?: number } = {},
): ScramVerifier {
  const salt = Buffer.from(options.salt ?? randomBytes(16));
  const iterations = options.iterations ?? 4096;
  if (iterations < 1 || !Number.isSafeInteger(iterations)) {
    throw new RangeError('SCRAM iteration count must be a positive integer');
  }
  const saltedPassword = pbkdf2Sync(preparePassword(password), salt, iterations, 32, 'sha256');
  const clientKey = hmac(saltedPassword, 'Client Key');
  return {
    salt,
    iterations,
    storedKey: createHash('sha256').update(clientKey).digest(),
    serverKey: hmac(saltedPassword, 'Server Key'),
  };
}

export function createScramChallenge(verifier: ScramVerifier): ScramExchange {
  const fakeNonce = randomBytes(18).toString('base64');
  return new ScramExchange(verifier, fakeNonce);
}

export class ScramExchange {
  private clientFirstBare = '';
  private serverFirst = '';
  private clientNonce = '';
  private gs2Header = '';

  constructor(
    private readonly verifier: ScramVerifier,
    private readonly serverNonce: string,
  ) {}

  receiveClientFirst(message: Buffer): Buffer {
    const decoded = message.toString('utf8');
    const firstComma = decoded.indexOf(',');
    const secondComma = decoded.indexOf(',', firstComma + 1);
    const channelBindingFlag = decoded.slice(0, firstComma);
    const authzid = decoded.slice(firstComma + 1, secondComma);
    if (firstComma < 1 || secondComma < 0 || (channelBindingFlag !== 'n' && channelBindingFlag !== 'y') || (authzid.length > 0 && !authzid.startsWith('a='))) {
      throw new PostgresError('Invalid SCRAM client-first message', { code: '08P01', severity: 'FATAL' });
    }
    this.gs2Header = decoded.slice(0, secondComma + 1);
    this.clientFirstBare = decoded.slice(secondComma + 1);
    const attributes = parseAttributes(this.clientFirstBare);
    const nonce = attributes.get('r');
    if (!attributes.has('n') || nonce === undefined || nonce.length === 0 || nonce.includes(',')) {
      throw new PostgresError('Invalid SCRAM client nonce', { code: '08P01', severity: 'FATAL' });
    }
    if (attributes.has('m')) {
      throw new PostgresError('Unsupported mandatory SCRAM extension', { code: '08P01', severity: 'FATAL' });
    }
    this.clientNonce = nonce;
    this.serverFirst = 'r=' + nonce + this.serverNonce + ',s=' + this.verifier.salt.toString('base64') + ',i=' + String(this.verifier.iterations);
    return Buffer.from(encoder.encode(this.serverFirst));
  }

  receiveClientFinal(message: Buffer): Buffer {
    const decoded = message.toString('utf8');
    const attributes = parseAttributes(decoded);
    const channelBinding = attributes.get('c');
    const nonce = attributes.get('r');
    const proofText = attributes.get('p');
    if (channelBinding === undefined || nonce === undefined || proofText === undefined) {
      throw new PostgresError('Invalid SCRAM client-final message', { code: '08P01', severity: 'FATAL' });
    }
    const bindingBytes = decodeBase64(channelBinding);
    if (!bindingBytes.equals(encoder.encode(this.gs2Header))) {
      throw new PostgresError('Invalid SCRAM channel binding data', { code: '08P01', severity: 'FATAL' });
    }
    if (nonce !== this.clientNonce + this.serverNonce) {
      throw new PostgresError('Invalid SCRAM nonce', { code: '08P01', severity: 'FATAL' });
    }
    const proof = decodeBase64(proofText);
    if (proof.length !== this.verifier.storedKey.length) {
      throw new PostgresError('Invalid SCRAM proof length', { code: '28P01' });
    }
    const proofOffset = decoded.lastIndexOf(',p=');
    if (proofOffset < 0) {
      throw new PostgresError('Invalid SCRAM client-final message', { code: '08P01', severity: 'FATAL' });
    }
    const clientFinalWithoutProof = decoded.slice(0, proofOffset);
    const authMessage = this.clientFirstBare + ',' + this.serverFirst + ',' + clientFinalWithoutProof;
    const clientSignature = hmac(this.verifier.storedKey, authMessage);
    const clientKey = xor(proof, clientSignature);
    const candidateStoredKey = createHash('sha256').update(clientKey).digest();
    if (!timingSafeEqual(candidateStoredKey, this.verifier.storedKey)) {
      throw new PostgresError('Invalid password', { code: '28P01' });
    }
    const serverSignature = hmac(this.verifier.serverKey, authMessage).toString('base64');
    return Buffer.from(encoder.encode('v=' + serverSignature));
  }
}

export class ScramClientExchange {
  readonly initialResponse: Buffer;
  private readonly clientFirstBare: string;
  private readonly clientNonce: string;
  private expectedServerSignature: Buffer | undefined;
  private state: 'initial' | 'final' | 'complete' = 'initial';

  constructor(
    username: string,
    private readonly password: string,
    private readonly maxIterations = 10_000_000,
  ) {
    if (username.includes('\0')) {
      throw new TypeError('SCRAM usernames cannot contain a zero byte');
    }
    if (!Number.isSafeInteger(maxIterations) || maxIterations < 1) {
      throw new RangeError('SCRAM iteration limit must be a positive integer');
    }
    this.clientNonce = randomBytes(18).toString('base64');
    this.clientFirstBare = 'n=' + escapeSaslName(username) + ',r=' + this.clientNonce;
    this.initialResponse = Buffer.from('n,,' + this.clientFirstBare, 'utf8');
  }

  async receiveServerFirst(message: Buffer): Promise<Buffer> {
    if (this.state !== 'initial') {
      throw new PostgresError('Unexpected repeated SCRAM server-first message', { code: '08P01', severity: 'FATAL' });
    }
    const serverFirst = decodeUtf8(message);
    const attributes = parseAttributes(serverFirst);
    const nonce = attributes.get('r');
    const saltText = attributes.get('s');
    const iterationsText = attributes.get('i');
    if (attributes.has('m') || nonce === undefined || saltText === undefined || iterationsText === undefined) {
      throw new PostgresError('Invalid SCRAM server-first message', { code: '08P01', severity: 'FATAL' });
    }
    if (!nonce.startsWith(this.clientNonce) || nonce.length <= this.clientNonce.length || nonce.includes(',')) {
      throw new PostgresError('Invalid SCRAM server nonce', { code: '08P01', severity: 'FATAL' });
    }
    if (!/^\d+$/.test(iterationsText)) {
      throw new PostgresError('Invalid SCRAM iteration count', { code: '08P01', severity: 'FATAL' });
    }
    const iterations = Number(iterationsText);
    if (!Number.isSafeInteger(iterations) || iterations < 1 || iterations > this.maxIterations) {
      throw new PostgresError('SCRAM iteration count exceeds the configured client limit', { code: '54000' });
    }
    const salt = decodeBase64(saltText);
    if (salt.length === 0) {
      throw new PostgresError('SCRAM salt must not be empty', { code: '08P01', severity: 'FATAL' });
    }
    const saltedPassword = await deriveSaltedPassword(preparePassword(this.password), salt, iterations);
    const clientKey = hmac(saltedPassword, 'Client Key');
    const storedKey = createHash('sha256').update(clientKey).digest();
    const clientFinalWithoutProof = 'c=biws,r=' + nonce;
    const authMessage = this.clientFirstBare + ',' + serverFirst + ',' + clientFinalWithoutProof;
    const clientSignature = hmac(storedKey, authMessage);
    const proof = xor(clientKey, clientSignature).toString('base64');
    this.expectedServerSignature = hmac(hmac(saltedPassword, 'Server Key'), authMessage);
    this.state = 'final';
    return Buffer.from(clientFinalWithoutProof + ',p=' + proof, 'utf8');
  }

  verifyServerFinal(message: Buffer): void {
    const expected = this.expectedServerSignature;
    if (this.state !== 'final' || expected === undefined) {
      throw new PostgresError('Unexpected SCRAM server-final message', { code: '08P01', severity: 'FATAL' });
    }
    const attributes = parseAttributes(decodeUtf8(message));
    const serverError = attributes.get('e');
    if (serverError !== undefined) {
      throw new PostgresError('SCRAM authentication failed: ' + serverError, { code: '28P01', severity: 'FATAL' });
    }
    const signatureText = attributes.get('v');
    if (signatureText === undefined) {
      throw new PostgresError('SCRAM server-final message has no verifier', { code: '08P01', severity: 'FATAL' });
    }
    const signature = decodeBase64(signatureText);
    if (signature.length !== expected.length || !timingSafeEqual(signature, expected)) {
      throw new PostgresError('SCRAM server signature did not match', { code: '28P01', severity: 'FATAL' });
    }
    this.expectedServerSignature = undefined;
    this.state = 'complete';
  }
}

export function parseScramVerifier(value: ScramVerifier): ScramVerifier {
  if (value.salt.length === 0 || value.storedKey.length !== 32 || value.serverKey.length !== 32) {
    throw new PostgresError('Invalid SCRAM verifier configuration', { code: '22023' });
  }
  if (!Number.isSafeInteger(value.iterations) || value.iterations < 1) {
    throw new PostgresError('Invalid SCRAM iteration count', { code: '22023' });
  }
  return {
    salt: Buffer.from(value.salt),
    iterations: value.iterations,
    storedKey: Buffer.from(value.storedKey),
    serverKey: Buffer.from(value.serverKey),
  };
}

export function parseScramVerifierString(value: string): ScramVerifier {
  const match = /^SCRAM-SHA-256\$(\d+):([^$]+)\$([^:]+):([^:]+)$/.exec(value);
  if (match === null) {
    throw new PostgresError('Invalid PostgreSQL SCRAM verifier string', { code: '22023' });
  }
  const iterations = Number(match[1]);
  const saltText = match[2];
  const storedKeyText = match[3];
  const serverKeyText = match[4];
  if (saltText === undefined || storedKeyText === undefined || serverKeyText === undefined) {
    throw new PostgresError('Invalid PostgreSQL SCRAM verifier string', { code: '22023' });
  }
  return parseScramVerifier({
    iterations,
    salt: decodeBase64(saltText),
    storedKey: decodeBase64(storedKeyText),
    serverKey: decodeBase64(serverKeyText),
  });
}

export function formatScramVerifier(value: ScramVerifier): string {
  const verifier = parseScramVerifier(value);
  return 'SCRAM-SHA-256$'
    + String(verifier.iterations)
    + ':' + verifier.salt.toString('base64')
    + '$' + verifier.storedKey.toString('base64')
    + ':' + verifier.serverKey.toString('base64');
}

export function prepareScramPassword(password: string): string {
  let mapped = '';
  for (const character of password) {
    const codePoint = character.codePointAt(0) ?? 0;
    if (isMappedToNothing(codePoint)) {
      continue;
    }
    mapped += isNonAsciiSpace(codePoint) ? ' ' : character;
  }
  const prepared = mapped.normalize('NFKC');
  return isSaslprepOutput(prepared) ? prepared : password;
}

function preparePassword(password: string): string {
  return prepareScramPassword(password);
}

function isMappedToNothing(codePoint: number): boolean {
  return codePoint === 0x00ad
    || codePoint === 0x034f
    || codePoint === 0x1806
    || (codePoint >= 0x180b && codePoint <= 0x180d)
    || (codePoint >= 0x200b && codePoint <= 0x200d)
    || codePoint === 0x2060
    || (codePoint >= 0xfe00 && codePoint <= 0xfe0f)
    || codePoint === 0xfeff;
}

function isNonAsciiSpace(codePoint: number): boolean {
  return codePoint === 0x00a0
    || codePoint === 0x1680
    || (codePoint >= 0x2000 && codePoint <= 0x200b)
    || codePoint === 0x202f
    || codePoint === 0x205f
    || codePoint === 0x3000;
}

function isSaslprepOutput(value: string): boolean {
  const codePoints = Array.from(value, (character) => character.codePointAt(0) ?? 0);
  for (const codePoint of codePoints) {
    const character = String.fromCodePoint(codePoint);
    if (/^[\p{Cc}\p{Co}\p{Cs}\p{Cn}]$/u.test(character)
      || (codePoint >= 0xfdd0 && codePoint <= 0xfdef)
      || (codePoint & 0xffff) === 0xfffe
      || (codePoint & 0xffff) === 0xffff
      || (codePoint >= 0xfff9 && codePoint <= 0xfffd)
      || (codePoint >= 0x2ff0 && codePoint <= 0x2ffb)
      || (codePoint >= 0x202a && codePoint <= 0x202e)
      || (codePoint >= 0x206a && codePoint <= 0x206f)
      || codePoint === 0x200e
      || codePoint === 0x200f
      || codePoint === 0xe0001
      || (codePoint >= 0xe0020 && codePoint <= 0xe007f)) {
      return false;
    }
  }
  const hasRandAl = codePoints.some(isRandAl);
  if (!hasRandAl) {
    return true;
  }
  const first = codePoints[0];
  const last = codePoints.at(-1);
  return first !== undefined
    && last !== undefined
    && isRandAl(first)
    && isRandAl(last)
    && !codePoints.some((codePoint) => /\p{L}/u.test(String.fromCodePoint(codePoint)) && !isRandAl(codePoint));
}

function isRandAl(codePoint: number): boolean {
  return randAlRanges.some(([start, end]) => codePoint >= start && codePoint <= end);
}

function parseAttributes(value: string): Map<string, string> {
  const attributes = new Map<string, string>();
  for (const field of value.split(',')) {
    const separator = field.indexOf('=');
    if (separator !== 1) {
      throw new PostgresError('Invalid SCRAM attribute', { code: '08P01', severity: 'FATAL' });
    }
    const key = field[0];
    if (key === undefined || attributes.has(key)) {
      throw new PostgresError('Duplicate SCRAM attribute', { code: '08P01', severity: 'FATAL' });
    }
    attributes.set(key, field.slice(separator + 1));
  }
  return attributes;
}

function decodeBase64(value: string): Buffer {
  const decoded = Buffer.from(value, 'base64');
  if (decoded.toString('base64') !== value) {
    throw new PostgresError('Invalid SCRAM base64 field', { code: '08P01', severity: 'FATAL' });
  }
  return decoded;
}

function decodeUtf8(value: Buffer): string {
  try {
    return new TextDecoder('utf-8', { fatal: true }).decode(value);
  } catch {
    throw new PostgresError('SCRAM message is not valid UTF-8', { code: '08P01', severity: 'FATAL' });
  }
}

function escapeSaslName(value: string): string {
  return value.replace(/=/g, '=3D').replace(/,/g, '=2C');
}

function deriveSaltedPassword(password: string, salt: Buffer, iterations: number): Promise<Buffer> {
  return new Promise((resolve, reject) => {
    pbkdf2(password, salt, iterations, 32, 'sha256', (error, derivedKey) => {
      if (error !== null) {
        reject(error);
      } else {
        resolve(derivedKey);
      }
    });
  });
}

function hmac(key: Uint8Array, value: string): Buffer {
  return createHmac('sha256', key).update(value, 'utf8').digest();
}

function xor(left: Buffer, right: Buffer): Buffer {
  if (left.length !== right.length) {
    throw new PostgresError('Invalid SCRAM proof', { code: '28P01' });
  }
  const output = Buffer.allocUnsafe(left.length);
  for (let index = 0; index < left.length; index += 1) {
    output[index] = (left[index] ?? 0) ^ (right[index] ?? 0);
  }
  return output;
}
