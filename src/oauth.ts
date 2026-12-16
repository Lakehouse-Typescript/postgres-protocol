import { PostgresError, PostgresProtocolError } from './errors.js';

export interface OAuthDiscovery {
  readonly discoveryUrl: string;
  readonly scope?: string;
}

export function validateBearerToken(token: string): void {
  if (!/^[A-Za-z0-9._~+/\-]+=*$/.test(token)) {
    throw new PostgresError('Invalid OAuth bearer token format', { code: '28000', severity: 'FATAL' });
  }
}

export function oauthInitialResponse(token: string | null): Buffer {
  if (token !== null) validateBearerToken(token);
  return Buffer.from('n,,\x01auth=' + (token === null ? '' : 'Bearer ' + token) + '\x01\x01', 'ascii');
}

export function readOAuthToken(input: Buffer): string | null {
  const text = input.toString('latin1');
  if (!/^[ny],[^,]*,\x01/.test(text) || !text.endsWith('\x01\x01') || text.includes('\0')) {
    throw new PostgresProtocolError('Malformed OAuth response');
  }
  const fields = text.slice(text.indexOf('\x01') + 1, -2).split('\x01');
  let auth: string | undefined;
  for (const field of fields) {
    const separator = field.indexOf('=');
    if (separator <= 0) throw new PostgresProtocolError('Malformed OAuth response');
    if (field.slice(0, separator) === 'auth') {
      if (auth !== undefined) throw new PostgresProtocolError('Duplicate OAuth authorization');
      auth = field.slice(separator + 1);
    }
  }
  if (auth === undefined || auth === '') return null;
  const match = /^Bearer +(.+)$/i.exec(auth);
  if (match === null) throw new PostgresProtocolError('Malformed OAuth authorization');
  validateBearerToken(match[1]!);
  return match[1]!;
}

export function readOAuthDiscovery(input: Buffer): OAuthDiscovery {
  let data: unknown;
  try {
    data = JSON.parse(input.toString('utf8'));
  } catch {
    throw new PostgresProtocolError('Malformed OAuth discovery response');
  }
  if (typeof data !== 'object' || data === null) throw new PostgresProtocolError('Malformed OAuth discovery response');
  const fields = data as Record<string, unknown>;
  if (fields.status !== 'invalid_token' || typeof fields['openid-configuration'] !== 'string'
    || (fields.scope !== undefined && typeof fields.scope !== 'string')) {
    throw new PostgresProtocolError('Malformed OAuth discovery response');
  }
  validateDiscoveryUrl(fields['openid-configuration']);
  return { discoveryUrl: fields['openid-configuration'], ...(fields.scope === undefined ? {} : { scope: fields.scope }) };
}

export function validateDiscoveryUrl(value: string): void {
  let url: URL;
  try {
    url = new URL(value);
  } catch {
    throw new PostgresProtocolError('Invalid OAuth discovery URL');
  }
  if (url.protocol !== 'https:' || url.username !== '' || url.password !== '' || url.search !== '' || url.hash !== '') {
    throw new PostgresProtocolError('OAuth discovery URL must use HTTPS without credentials, query or fragment');
  }
}
