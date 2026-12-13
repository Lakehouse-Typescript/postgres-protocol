import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { test } from 'node:test';
import { createPostgresProtocolServer, PostgresProtocolClient } from '../dist/index.js';

const postgresUrl = process.env.POSTGRES_TEST_URL;
const replicationUrl = process.env.POSTGRES_REPLICATION_TEST_URL;
const psqlSmokeEnabled = process.env.POSTGRES_PROTOCOL_PSQL_TEST === '1';

test('interoperates with PostgreSQL extended queries and streaming', {
  skip: postgresUrl === undefined ? 'Set POSTGRES_TEST_URL to run PostgreSQL integration checks' : false,
}, async () => {
  const client = await PostgresProtocolClient.connect(parsePostgresUrl(postgresUrl));
  try {
    const [parameterized] = await client.query('select $1::int4 as value', [42]);
    assert.equal(parameterized?.rows[0]?.[0], '42');

    const instant = new Date('2030-05-01T09:30:00.000Z');
    const [timestampWithZone] = await client.query(
      'select extract(epoch from $1::timestamptz)::text as value',
      [instant],
    );
    assert.equal(Number(timestampWithZone?.rows[0]?.[0]), instant.getTime() / 1000);
    const [wallClock] = await client.query(
      'select $1::timestamp::text as value',
      ['2030-05-01 09:30:00'],
    );
    assert.equal(wallClock?.rows[0]?.[0], '2030-05-01 09:30:00');

    const statement = await client.prepare('select $1::text as value');
    try {
      const [first] = await statement.execute(['prepared']);
      const [second] = await statement.execute(['reused']);
      assert.equal(first?.rows[0]?.[0], 'prepared');
      assert.equal(second?.rows[0]?.[0], 'reused');
    } finally {
      await statement.close();
    }

    const streamedRows = [];
    const summaries = await client.queryStream(
      'select $1::text as value',
      ({ row }) => { streamedRows.push(row[0]); },
      ['streamed'],
    );
    assert.deepEqual(streamedRows, ['streamed']);
    assert.equal(summaries[0]?.commandTag, 'SELECT 1');

    await assert.rejects(
      client.copyTo('copy (select 1) to stdout', () => { throw new Error('consumer stopped'); }),
      /consumer stopped/,
    );
    assert.equal(client.isConnected, false);
  } finally {
    await client.close().catch(() => undefined);
  }
});

test('physical replication end drains the PostgreSQL final handshake', {
  skip: replicationUrl === undefined ? 'Set POSTGRES_REPLICATION_TEST_URL to run replication integration checks' : false,
}, async () => {
  const options = parsePostgresUrl(replicationUrl);
  const { database: _database, ...replicationOptions } = options;
  const client = await PostgresProtocolClient.connect({ ...replicationOptions, replication: 'physical' });
  try {
    const [system] = await client.query('IDENTIFY_SYSTEM');
    const row = system?.rows[0];
    assert.ok(row);
    const startLsn = String(row[2]);
    const timeline = Number(row[1]);
    const stream = await client.startPhysicalReplication({ startLsn, timeline });
    await stream.end();
    assert.equal(client.isConnected, true);
  } finally {
    await client.close();
  }
});

test('breaking a physical replication loop completes the PostgreSQL handshake', {
  skip: replicationUrl === undefined ? 'Set POSTGRES_REPLICATION_TEST_URL to run replication integration checks' : false,
}, async () => {
  const options = parsePostgresUrl(replicationUrl);
  const { database: _database, ...replicationOptions } = options;
  const client = await PostgresProtocolClient.connect({ ...replicationOptions, replication: 'physical' });
  const sqlClient = await PostgresProtocolClient.connect(options);
  try {
    const [system] = await client.query('IDENTIFY_SYSTEM');
    const row = system?.rows[0];
    assert.ok(row);
    const stream = await client.startPhysicalReplication({
      startLsn: String(row[2]),
      timeline: Number(row[1]),
    });
    const firstMessage = (async () => {
      for await (const message of stream) {
        return message;
      }
      throw new Error('Replication ended before returning a message');
    })();

    await sqlClient.query('select pg_switch_wal()');
    const message = await withTimeout(firstMessage, 5_000);
    assert.ok(message.kind === 'xlogData' || message.kind === 'primaryKeepalive');
    assert.equal(client.isConnected, true);
  } finally {
    await client.close();
    await sqlClient.close();
  }
});

test('psql executes extended and follow-up queries against the protocol server', {
  skip: psqlSmokeEnabled ? false : 'Set POSTGRES_PROTOCOL_PSQL_TEST=1 to run the psql interoperability check',
}, async () => {
  const columns = [{ name: 'value', typeOid: 25, typeSize: -1 }];
  const server = createPostgresProtocolServer({
    host: '127.0.0.1',
    port: 0,
    authentication: { mode: 'trust' },
    describe: ({ parameterTypes }) => ({ parameterTypes, columns }),
    execute: ({ input }) => {
      const value = input.mode === 'extended'
        ? input.parameters[0]?.value?.toString('utf8') ?? ''
        : 'follow-up';
      return { commandTag: 'SELECT 1', columns, rows: [[value]] };
    },
  });

  try {
    const address = await server.listen();
    const result = await runPsql(
      [
        '-X', '-qAt', '-v', 'ON_ERROR_STOP=1',
        '-h', '127.0.0.1', '-p', String(address.port),
        '-U', 'demo', '-d', 'demo',
      ],
      "select $1::text as value \\bind 'extended value' \\g\nselect 'follow-up'::text as value;\n",
    );
    assert.deepEqual(result.stdout.trim().split('\n'), ['extended value', 'follow-up']);
  } finally {
    await server.close();
  }
});

function parsePostgresUrl(value) {
  const url = new URL(value);
  const user = decodeURIComponent(url.username || 'postgres');
  const database = decodeURIComponent(url.pathname.slice(1)) || user;
  return {
    host: url.hostname,
    port: url.port === '' ? 5432 : Number(url.port),
    user,
    database,
    ...(url.password === '' ? {} : { password: decodeURIComponent(url.password) }),
  };
}

function withTimeout(promise, timeoutMs) {
  return new Promise((resolve, reject) => {
    const timeout = setTimeout(() => reject(new Error('Timed out waiting for PostgreSQL replication data')), timeoutMs);
    promise.then(
      (value) => {
        clearTimeout(timeout);
        resolve(value);
      },
      (error) => {
        clearTimeout(timeout);
        reject(error);
      },
    );
  });
}

function runPsql(args, input, timeoutMs = 5_000) {
  return new Promise((resolve, reject) => {
    const child = spawn('psql', args, { stdio: ['pipe', 'pipe', 'pipe'] });
    let stdout = '';
    let stderr = '';
    let settled = false;
    const timeout = setTimeout(() => {
      child.kill('SIGKILL');
      finish(new Error('psql interoperability check timed out'));
    }, timeoutMs);
    timeout.unref?.();
    child.stdout.setEncoding('utf8');
    child.stderr.setEncoding('utf8');
    child.stdout.on('data', (chunk) => { stdout += chunk; });
    child.stderr.on('data', (chunk) => { stderr += chunk; });
    child.once('error', (error) => finish(error));
    child.stdin.once('error', (error) => finish(error));
    child.once('close', (code, signal) => {
      if (code === 0) {
        finish(undefined, { stdout, stderr });
      } else {
        finish(new Error(stderr || `psql exited with code ${code} and signal ${signal}`));
      }
    });
    child.stdin.end(input);

    function finish(error, result) {
      if (settled) {
        return;
      }
      settled = true;
      clearTimeout(timeout);
      if (error !== undefined) {
        reject(error);
      } else {
        resolve(result);
      }
    }
  });
}
