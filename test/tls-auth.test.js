import assert from 'node:assert/strict';
import { createHash, X509Certificate } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { test } from 'node:test';
import { createPostgresProtocolServer, createScramVerifier, PostgresProtocolClient } from '../dist/index.js';
import { tlsServerEndPoint } from '../dist/tls-channel-binding.js';

const fixture = (name) => readFileSync(new URL('./fixtures/tls/' + name, import.meta.url));
const key = fixture('test-key.pem');

test('TLS endpoint binding follows the certificate signature digest', () => {
  for (const [name, digest] of [['test-sha256.pem', 'sha256'], ['test-sha384.pem', 'sha384'], ['test-pss.pem', 'sha384']]) {
    const raw = new X509Certificate(fixture(name)).raw;
    assert.deepEqual(tlsServerEndPoint(raw), createHash(digest).update(raw).digest());
  }
  assert.equal(tlsServerEndPoint(Buffer.from('invalid')), undefined);
});

test('SCRAM authenticates over TLS with required, preferred and disabled binding', { timeout: 10000 }, async () => {
  const cert = fixture('test-sha384.pem');
  const verifier = createScramVerifier('test-password');
  const server = createPostgresProtocolServer({
    host: '127.0.0.1', port: 0,
    tls: { key, cert }, requireTls: true,
    authentication: { mode: 'scram-sha-256', getVerifier: () => verifier },
    execute: () => ({ commandTag: 'OK' }),
  });
  try {
    const address = await server.listen();
    const options = { host: '127.0.0.1', port: address.port, user: 'demo', password: 'test-password', ssl: { ca: cert } };
    for (const ssl of [true, 'prefer']) {
      await assert.rejects(PostgresProtocolClient.connect({ ...options, ssl }), {
        code: 'DEPTH_ZERO_SELF_SIGNED_CERT',
      });
    }
    for (const channelBinding of ['require', 'prefer', 'disable']) {
      const client = await PostgresProtocolClient.connect({ ...options, channelBinding });
      try {
        assert.equal(client.isSecure, true);
        assert.equal((await client.query('select 1'))[0].commandTag, 'OK');
      } finally {
        await client.close();
      }
    }
    const direct = await PostgresProtocolClient.connect({
      ...options, sslNegotiation: 'direct', channelBinding: 'require',
    });
    try {
      assert.equal(direct.isSecure, true);
      assert.equal((await direct.query('select 1'))[0].commandTag, 'OK');
    } finally {
      await direct.close();
    }
    await assert.rejects(PostgresProtocolClient.connect({ ...options, password: 'wrong', channelBinding: 'require' }), { code: '28P01' });
  } finally {
    await server.close();
  }
});

test('required channel binding rejects authentication without SCRAM binding', { timeout: 5000 }, async () => {
  const server = createPostgresProtocolServer({
    host: '127.0.0.1', port: 0, authentication: { mode: 'trust' },
    execute: () => ({ commandTag: 'OK' }),
  });
  try {
    const address = await server.listen();
    await assert.rejects(PostgresProtocolClient.connect({
      host: '127.0.0.1', port: address.port, user: 'demo', channelBinding: 'require',
    }), { code: '08004' });
    await assert.rejects(PostgresProtocolClient.connect({
      host: '127.0.0.1', port: address.port, user: 'demo', channelBinding: 'invalid',
    }), TypeError);
    await assert.rejects(PostgresProtocolClient.connect({
      host: '127.0.0.1', port: address.port, user: 'demo', sslNegotiation: 'direct', ssl: 'prefer',
    }), TypeError);
  } finally {
    await server.close();
  }
});
