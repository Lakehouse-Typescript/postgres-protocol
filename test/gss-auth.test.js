import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createPostgresProtocolServer, PostgresProtocolClient } from '../dist/index.js';

test('GSS and SSPI providers exchange tokens and authorize the session', { timeout: 5000 }, async () => {
  for (const mode of ['gss', 'sspi']) {
    let disposed = 0;
    let accepted = true;
    const server = createPostgresProtocolServer({
      host: '127.0.0.1', port: 0,
      authentication: {
        mode,
        createContext: () => {
          let step = 0;
          return {
            step: (token) => {
              if (step++ === 0) {
                assert.equal(token.toString(), 'initial');
                return { token: Buffer.from('challenge'), complete: false };
              }
              assert.equal(token.toString(), 'response');
              return { token: Buffer.from('final'), complete: true };
            },
            dispose: () => { disposed++; },
          };
        },
        authorize: (_context, request) => accepted && request.user === 'demo',
      },
      execute: () => ({ commandTag: 'OK' }),
    });
    let client;
    try {
      const address = await server.listen();
      const options = {
        host: '127.0.0.1', port: address.port, user: 'demo',
        gss: { service: 'postgres', createContext: (request) => {
          assert.deepEqual(request, { host: '127.0.0.1', service: 'postgres', mechanism: mode });
          let step = 0;
          return {
            step: (token) => {
              if (step++ === 0) {
                assert.equal(token, undefined);
                return { token: Buffer.from('initial'), complete: false };
              }
              if (step === 2) {
                assert.equal(token.toString(), 'challenge');
                return { token: Buffer.from('response'), complete: false };
              }
              assert.equal(token.toString(), 'final');
              return { token: Buffer.alloc(0), complete: true };
            },
            dispose: () => { disposed++; },
          };
        } },
      };
      client = await PostgresProtocolClient.connect(options);
      assert.equal((await client.query('select 1'))[0].commandTag, 'OK');
      assert.equal(disposed, 2);
      accepted = false;
      await assert.rejects(PostgresProtocolClient.connect(options), { code: '28P01' });
      assert.equal(disposed, 4);
    } finally {
      await client?.close();
      await server.close();
    }
  }
});
