import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { test } from 'node:test';
import { createPostgresProtocolServer, PostgresProtocolClient } from '../dist/index.js';
import { oauthInitialResponse, readOAuthDiscovery, readOAuthToken } from '../dist/oauth.js';

const fixture = (name) => readFileSync(new URL('./fixtures/tls/' + name, import.meta.url));
const discoveryUrl = 'https://issuer.example/.well-known/openid-configuration';

test('OAuth SASL responses validate token and discovery formats', () => {
  assert.equal(readOAuthToken(oauthInitialResponse(null)), null);
  assert.equal(readOAuthToken(oauthInitialResponse('abc.def_123')), 'abc.def_123');
  assert.throws(() => oauthInitialResponse('bad\x01token'));
  assert.throws(() => readOAuthToken(Buffer.from('n,,\x01auth=Bearer a\x01auth=Bearer b\x01\x01')));
  assert.throws(() => readOAuthDiscovery(Buffer.from(JSON.stringify({
    status: 'invalid_token', 'openid-configuration': 'http://issuer.example/config',
  }))));
  assert.throws(() => readOAuthDiscovery(Buffer.from('invalid')));
});

test('OAuth discovers a token and reconnects over TLS once', { timeout: 10000 }, async () => {
  const cert = fixture('test-sha384.pem');
  const requests = [];
  const validated = [];
  const server = createPostgresProtocolServer({
    host: '127.0.0.1', port: 0,
    tls: { key: fixture('test-key.pem'), cert },
    authentication: {
      mode: 'oauth', discoveryUrl, scope: 'database',
      validateToken: (token, request) => {
        validated.push(request.user);
        return token === 'valid-token';
      },
    },
    execute: () => ({ commandTag: 'OK' }),
  });
  let client;
  try {
    const address = await server.listen();
    const options = { host: '127.0.0.1', port: address.port, user: 'demo', ssl: { ca: cert } };
    client = await PostgresProtocolClient.connect({
      ...options,
      oauth: { getToken: (request) => {
        requests.push(request);
        return request.discoveryUrl === undefined ? null : 'valid-token';
      } },
    });
    assert.deepEqual(requests, [{ user: 'demo' }, { user: 'demo', discoveryUrl, scope: 'database' }]);
    assert.deepEqual(validated, ['demo']);
    assert.equal((await client.query('select 1'))[0].commandTag, 'OK');
    await assert.rejects(PostgresProtocolClient.connect({
      ...options, channelBinding: 'require', oauth: { getToken: () => 'valid-token' },
    }), { code: '08004' });
    await assert.rejects(PostgresProtocolClient.connect({
      ...options, oauth: { getToken: () => 'invalid-token' },
    }), { code: '28P01' });
    await assert.rejects(PostgresProtocolClient.connect({
      ...options, ssl: false, oauth: { getToken: () => 'valid-token' },
    }), { code: '28000' });
  } finally {
    await client?.close();
    await server.close();
  }
});
