import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';
import { PostgresProtocolClient } from '../dist/index.js';
import { createGssContext } from './fixtures/gss/provider.js';

const url = process.env.POSTGRES_GSS_TEST_URL;

test('uses native GSS authentication and encrypted transport with PostgreSQL', {
  skip: url === undefined ? 'Set POSTGRES_GSS_TEST_URL for native GSS checks' : false,
  timeout: 30000,
}, async () => {
  const directory = await mkdtemp(join(tmpdir(), 'postgres-gss-test-'));
  try {
    const binary = join(directory, 'gss-bridge');
    const source = fileURLToPath(new URL('./fixtures/gss/bridge.c', import.meta.url));
    const flags = (value) => value?.split(/\s+/).filter(Boolean) ?? [];
    await promisify(execFile)(process.env.CC ?? 'cc', [
      ...flags(process.env.CFLAGS), source, '-o', binary,
      ...(process.env.LDFLAGS === undefined ? ['-lgssapi_krb5'] : flags(process.env.LDFLAGS)),
    ]);
    const parsed = new URL(url);
    const options = {
      host: parsed.hostname, port: Number(parsed.port || 5432),
      user: decodeURIComponent(parsed.username), database: decodeURIComponent(parsed.pathname.slice(1)),
    };
    const target = (process.env.POSTGRES_GSS_TEST_SERVICE ?? 'postgres') + '@'
      + (process.env.POSTGRES_GSS_TEST_HOST ?? parsed.hostname);
    const createContext = () => createGssContext(binary, 'client', target);
    for (const encrypted of [false, true]) {
      const client = await PostgresProtocolClient.connect({
        ...options,
        ...(encrypted ? { gssEncryption: { mode: 'require', createContext } } : { gss: { createContext } }),
      });
      try {
        const [status] = await client.query(
          'select gss_authenticated::text, encrypted::text from pg_stat_gssapi where pid=pg_backend_pid()',
        );
        assert.deepEqual(status.rows[0], ['true', encrypted ? 'true' : 'false']);
        const value = 'x'.repeat(50000);
        assert.equal((await client.query('select $1::text', [value]))[0].rows[0][0], value);
        const query = client.query('select pg_sleep(5)');
        const canceled = assert.rejects(query, { code: '57014' });
        await new Promise((resolve) => setTimeout(resolve, 100));
        await client.cancel();
        await canceled;
        assert.equal((await client.query('select 1'))[0].rows[0][0], '1');
      } finally {
        await client.close();
      }
    }
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});
