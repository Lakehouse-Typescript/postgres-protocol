import { createHash, timingSafeEqual } from 'node:crypto';

export function createMd5Verifier(password: string, user: string): string {
  return 'md5' + createHash('md5').update(password, 'utf8').update(user, 'utf8').digest('hex');
}

export function md5ChallengeResponse(verifier: string, salt: Buffer): string {
  if (!/^md5[0-9a-f]{32}$/.test(verifier) || salt.length !== 4) {
    throw new TypeError('Invalid PostgreSQL MD5 verifier or salt');
  }
  return 'md5' + createHash('md5').update(verifier.slice(3), 'ascii').update(salt).digest('hex');
}

export function equalPasswordResponse(actual: string, expected: string): boolean {
  const left = Buffer.from(actual, 'utf8');
  const right = Buffer.from(expected, 'utf8');
  return left.length === right.length && timingSafeEqual(left, right);
}
