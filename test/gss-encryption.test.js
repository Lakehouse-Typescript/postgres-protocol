import assert from 'node:assert/strict';
import { createCipheriv, createDecipheriv } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { test } from 'node:test';
import { createPostgresProtocolServer, PostgresProtocolClient } from '../dist/index.js';

function testContext(initiator, confidential = true) {
  let sent = 0;
  let received = 0;
  let steps = 0;
  const key = Buffer.alloc(32, 7);
  const nonce = (direction, sequence) => {
    const bytes = Buffer.alloc(12);
    bytes.writeUInt32BE(direction, 0);
    bytes.writeUInt32BE(sequence, 8);
    return bytes;
  };
  return {
    maxPlaintextBytes: 16000,
    step: (input) => {
      if (initiator && steps++ === 0) {
        assert.equal(input, undefined);
        return { token: Buffer.from('initial'), complete: false };
      }
      if (!initiator) {
        assert.equal(input.toString(), 'initial');
        return { token: Buffer.from('final'), complete: true };
      }
      assert.equal(input.toString(), 'final');
      return { token: Buffer.alloc(0), complete: true };
    },
    wrap: (data) => {
      const iv = nonce(initiator ? 1 : 2, sent++);
      const cipher = createCipheriv('aes-256-gcm', key, iv);
      return { data: Buffer.concat([iv, cipher.update(data), cipher.final(), cipher.getAuthTag()]), confidential };
    },
    unwrap: (data) => {
      const iv = nonce(initiator ? 2 : 1, received++);
      assert.deepEqual(data.subarray(0, 12), iv);
      const cipher = createDecipheriv('aes-256-gcm', key, iv);
      cipher.setAuthTag(data.subarray(-16));
      return { data: Buffer.concat([cipher.update(data.subarray(12, -16)), cipher.final()]), confidential };
    },
  };
}

test('GSS encryption frames large messages and reuses the authenticated context', { timeout: 10000 }, async () => {
  const value = 'é'.repeat(40000);
  let authorized = false;
  const server = createPostgresProtocolServer({
    host: '127.0.0.1', port: 0,
    gssEncryption: { createContext: () => testContext(false) },
    authentication: {
      mode: 'gss', createContext: () => { throw new Error('Unexpected second handshake'); },
      authorize: (_context, request) => { authorized = request.secure && request.user === 'demo'; return authorized; },
    },
    execute: () => ({ columns: [{ name: 'value' }], rows: [[value]], commandTag: 'SELECT 1' }),
  });
  let client;
  try {
    const address = await server.listen();
    client = await PostgresProtocolClient.connect({
      host: '127.0.0.1', port: address.port, user: 'demo',
      gssEncryption: { mode: 'require', createContext: () => testContext(true) },
    });
    assert.equal(client.isSecure, true);
    assert.equal(authorized, true);
    assert.equal((await client.query('x'.repeat(40000)))[0].rows[0][0], value);
  } finally {
    await client?.close();
    await server.close();
  }
});

test('GSS encryption requires confidentiality and supports fallback', { timeout: 10000 }, async () => {
  const plain = createPostgresProtocolServer({
    host: '127.0.0.1', port: 0, authentication: { mode: 'trust' }, execute: () => ({ commandTag: 'OK' }),
  });
  const protectedServer = createPostgresProtocolServer({
    host: '127.0.0.1', port: 0, gssEncryption: { createContext: () => testContext(false) },
    authentication: { mode: 'trust' }, execute: () => ({ commandTag: 'OK' }),
  });
  let client;
  try {
    const address = await plain.listen();
    const options = { host: '127.0.0.1', port: address.port, user: 'demo' };
    await assert.rejects(PostgresProtocolClient.connect({
      ...options, gssEncryption: { mode: 'require', createContext: () => testContext(true) },
    }), { code: '08004' });
    client = await PostgresProtocolClient.connect({
      ...options, gssEncryption: { mode: 'prefer', createContext: () => testContext(true) },
    });
    assert.equal(client.isSecure, false);
    const other = await protectedServer.listen();
    await assert.rejects(PostgresProtocolClient.connect({
      ...options, port: other.port, gssEncryption: { mode: 'require', createContext: () => testContext(true, false) },
    }));
  } finally {
    await client?.close();
    await plain.close();
    await protectedServer.close();
  }
});

test('GSS fallback negotiates TLS after the GSS request', { timeout: 5000 }, async () => {
  const fixture = (name) => readFileSync(new URL('./fixtures/tls/' + name, import.meta.url));
  const cert = fixture('test-sha384.pem');
  const server = createPostgresProtocolServer({
    host: '127.0.0.1', port: 0,
    tls: { key: fixture('test-key.pem'), cert },
    authentication: { mode: 'trust' }, execute: () => ({ commandTag: 'OK' }),
  });
  let client;
  try {
    const { port } = await server.listen();
    client = await PostgresProtocolClient.connect({
      host: '127.0.0.1', port, user: 'demo', ssl: { ca: cert }, sslNegotiation: 'direct',
      gssEncryption: { mode: 'prefer', createContext: () => { throw new Error('Unexpected GSS context'); } },
    });
    assert.equal(client.isSecure, true);
    assert.equal((await client.query('select 1'))[0].commandTag, 'OK');
  } finally {
    await client?.close();
    await server.close();
  }
});
