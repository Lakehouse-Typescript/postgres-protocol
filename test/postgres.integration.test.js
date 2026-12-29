import assert from 'node:assert/strict';
import { spawn, spawnSync } from 'node:child_process';
import { randomBytes } from 'node:crypto';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';
import { readFileSync } from 'node:fs';
import { createScramVerifier } from '../dist/index.js';
import { createPostgresProtocolServer, mapPgOutputTuple, PgOutputDecoder, PostgresProtocolClient } from '../dist/index.js';

const postgresUrl = process.env.POSTGRES_TEST_URL;
const replicationUrl = process.env.POSTGRES_REPLICATION_TEST_URL;
const logicalUrl = process.env.POSTGRES_LOGICAL_TEST_URL;
const psqlSmokeEnabled = process.env.POSTGRES_PROTOCOL_PSQL_TEST === '1';
const tlsUrl = process.env.POSTGRES_TLS_TEST_URL;
const tlsCa = process.env.POSTGRES_TLS_CA;

test('uses the server encoding for SQL_ASCII connections', {
  skip: process.env.POSTGRES_LATIN1_TEST_URL === undefined ? 'Set POSTGRES_LATIN1_TEST_URL for LATIN1 database checks' : false,
  timeout: 10000,
}, async () => {
  const client = await PostgresProtocolClient.connect({
    ...parsePostgresUrl(process.env.POSTGRES_LATIN1_TEST_URL), clientEncoding: 'SQL_ASCII',
  });
  try {
    assert.equal(client.parameters.get('server_encoding'), 'LATIN1');
    assert.equal(client.clientEncoding, 'SQL_ASCII');
    const [result] = await client.query('select $1::text as "café"', ['été']);
    assert.equal(result.columns[0].name, 'café');
    assert.equal(result.rows[0][0], 'été');
    await client.query("set client_encoding to 'UTF8'");
    assert.equal((await client.query('select $1::text', ['été']))[0].rows[0][0], 'été');
  } finally {
    await client.close();
  }
});

test('authenticates with PostgreSQL OAuth discovery', {
  skip: process.env.POSTGRES_OAUTH_TEST_URL === undefined ? 'Set POSTGRES_OAUTH_TEST_URL for OAuth checks' : false,
  timeout: 15000,
}, async () => {
  const token = process.env.POSTGRES_OAUTH_TEST_TOKEN;
  assert.ok(token, 'Set POSTGRES_OAUTH_TEST_TOKEN');
  const ca = process.env.POSTGRES_OAUTH_TEST_CA;
  let discovery;
  const client = await PostgresProtocolClient.connect({
    ...parsePostgresUrl(process.env.POSTGRES_OAUTH_TEST_URL),
    ssl: ca === undefined ? true : { ca: readFileSync(ca) },
    oauth: { getToken: (request) => {
      if (request.discoveryUrl === undefined) return null;
      discovery = request;
      return token;
    } },
  });
  try {
    assert.ok(discovery?.discoveryUrl);
    assert.equal((await client.query('select 1'))[0].rows[0][0], '1');
  } finally {
    await client.close();
  }
});

test('round-trips PostgreSQL client encodings and tracks changes', {
  skip: postgresUrl === undefined ? 'Set POSTGRES_TEST_URL to run PostgreSQL integration checks' : false,
  timeout: 15000,
}, async () => {
  for (const [encoding, value] of [
    ['LATIN1', 'café'], ['WIN1252', 'prix €'], ['EUC_JP', '日本語'],
    ['SJIS', '日本語'], ['GB18030', '你好𠀀😀'], ['SQL_ASCII', 'café 😀'],
  ]) {
    const client = await PostgresProtocolClient.connect({ ...parsePostgresUrl(postgresUrl), clientEncoding: encoding });
    try {
      assert.equal(client.clientEncoding, encoding);
      const [result] = await client.query('select $1::text as "' + value + '"', [value]);
      assert.equal(result.columns[0].name, value);
      assert.equal(result.rows[0][0], value);
      await client.query("set client_encoding to 'UTF8'");
      assert.equal(client.clientEncoding, 'UTF8');
      assert.equal((await client.query("select '😀'"))[0].rows[0][0], '😀');
      await client.query("set client_encoding to 'LATIN1'");
      assert.equal((await client.query('select $1::text', ['été']))[0].rows[0][0], 'été');
    } finally {
      await client.close();
    }
  }
});

test('calls PostgreSQL functions through the function-call protocol', {
  skip: postgresUrl === undefined ? 'Set POSTGRES_TEST_URL to run PostgreSQL integration checks' : false,
  timeout: 10000,
}, async () => {
  const client = await PostgresProtocolClient.connect(parsePostgresUrl(postgresUrl));
  try {
    const [lookup] = await client.query("select 'pg_catalog.int4pl(integer,integer)'::regprocedure::oid");
    const oid = Number(lookup.rows[0][0]);
    const one = Buffer.alloc(4);
    const two = Buffer.alloc(4);
    one.writeInt32BE(1);
    two.writeInt32BE(2);
    const binary = await client.callFunction(oid, [{ value: one, format: 1 }, { value: two, format: 1 }]);
    assert.equal(binary.readInt32BE(), 3);
    const text = await client.callFunction(oid, [{ value: Buffer.from('4'), format: 0 }, { value: Buffer.from('5'), format: 0 }], 0);
    assert.equal(text.toString(), '9');
    assert.equal(await client.callFunction(oid, [{ value: null, format: 1 }, { value: two, format: 1 }]), null);
    await assert.rejects(client.callFunction(0));
    assert.equal((await client.query('select 1'))[0].rows[0][0], '1');
  } finally {
    await client.close();
  }
});

test('uses channel-bound SCRAM with PostgreSQL over TLS', {
  skip: tlsUrl === undefined ? 'Set POSTGRES_TLS_TEST_URL to run TLS authentication checks' : false,
  timeout: 10000,
}, async () => {
  const options = {
    ...parsePostgresUrl(tlsUrl),
    ssl: tlsCa === undefined ? true : { ca: readFileSync(tlsCa) },
  };
  let version;
  for (const channelBinding of ['require', 'prefer', 'disable']) {
    const client = await PostgresProtocolClient.connect({ ...options, channelBinding });
    try {
      assert.equal(client.isSecure, true);
      assert.equal((await client.query('select 1'))[0].rows[0][0], '1');
      if (channelBinding === 'require') {
        const query = client.query('select pg_sleep(5)');
        const canceled = assert.rejects(query, { code: '57014' });
        await new Promise((resolve) => setTimeout(resolve, 100));
        await client.cancel();
        await canceled;
      }
      version = Number((await client.query('show server_version_num'))[0].rows[0][0]);
    } finally {
      await client.close();
    }
  }
  if (version >= 170000) {
    const client = await PostgresProtocolClient.connect({ ...options, sslNegotiation: 'direct', channelBinding: 'require' });
    try {
      assert.equal((await client.query('select 1'))[0].rows[0][0], '1');
    } finally {
      await client.close();
    }
  }
});

test('psql requires channel-bound SCRAM against the protocol server', {
  skip: psqlSmokeEnabled ? false : 'Set POSTGRES_PROTOCOL_PSQL_TEST=1 to run the psql interoperability check',
  timeout: 10000,
}, async () => {
  const fixture = (name) => new URL('./fixtures/tls/' + name, import.meta.url);
  const verifier = createScramVerifier('test-password');
  const server = createPostgresProtocolServer({
    host: '127.0.0.1', port: 0, requireTls: true,
    tls: { key: readFileSync(fixture('test-key.pem')), cert: readFileSync(fixture('test-pss.pem')) },
    authentication: { mode: 'scram-sha-256', getVerifier: () => verifier },
    execute: () => ({ commandTag: 'OK' }),
  });
  try {
    const address = await server.listen();
    const url = new URL(`postgresql://demo:test-password@127.0.0.1:${address.port}/demo`);
    url.searchParams.set('sslmode', 'verify-full');
    url.searchParams.set('channel_binding', 'require');
    url.searchParams.set('sslrootcert', fileURLToPath(fixture('test-pss.pem')));
    await runPsql(['-X', '-qAt', '-v', 'ON_ERROR_STOP=1', '-d', url.toString()], 'select 1;\n');
    const psqlVersion = spawnSync('psql', ['--version'], { encoding: 'utf8' }).stdout?.match(/PostgreSQL\) (\d+)/);
    if (Number(psqlVersion?.[1]) >= 17) {
      url.searchParams.set('sslnegotiation', 'direct');
      await runPsql(['-X', '-qAt', '-v', 'ON_ERROR_STOP=1', '-d', url.toString()], 'select 1;\n');
    }
  } finally {
    await server.close();
  }
});

test('negotiates protocol 3.2 or falls back with PostgreSQL', {
  skip: postgresUrl === undefined ? 'Set POSTGRES_TEST_URL to run PostgreSQL integration checks' : false,
  timeout: 10000,
}, async () => {
  const client = await PostgresProtocolClient.connect({ ...parsePostgresUrl(postgresUrl), protocolVersion: '3.2' });
  try {
    const [result] = await client.query('show server_version_num');
    const version = Number(result.rows[0][0]);
    assert.equal(client.protocolVersion, version >= 180000 ? '3.2' : '3.0');
    const query = client.query('select pg_sleep(5)');
    const canceled = assert.rejects(query, { code: '57014' });
    await new Promise((resolve) => setTimeout(resolve, 100));
    await client.cancel();
    await canceled;
    assert.equal((await client.query('select 1'))[0].rows[0][0], '1');
  } finally {
    await client.close();
  }
});

test('decodes streamed PostgreSQL subtransactions', {
  skip: logicalUrl === undefined ? 'Set POSTGRES_LOGICAL_TEST_URL to run logical replication checks' : false,
  timeout: 20000,
}, async () => {
  const options = parsePostgresUrl(logicalUrl);
  const suffix = randomBytes(6).toString('hex');
  const table = 'pp_table_' + suffix;
  const publication = 'pp_pub_' + suffix;
  const slot = 'pp_slot_' + suffix;
  const sql = await PostgresProtocolClient.connect(options);
  let replication;
  let stream;
  try {
    await sql.query(`create table ${table} (id integer primary key, value text)`);
    await sql.query(`create publication ${publication} for table ${table}`);
    await sql.query(`select pg_create_logical_replication_slot('${slot}', 'pgoutput')`);
    replication = await PostgresProtocolClient.connect({
      ...options, replication: 'database', startupParameters: { options: '-c logical_decoding_work_mem=64kB' },
    });
    stream = await replication.startPgOutputReplication({
      slotName: slot, startLsn: '0/0', publicationNames: [publication], protocolVersion: 2, streaming: true,
    });
    const reading = (async () => {
      const messages = [];
      for await (const event of stream) {
        if (event.kind !== 'pgoutput') continue;
        messages.push(event.message);
        if (event.message.kind === 'streamCommit' || event.message.kind === 'commit') break;
      }
      return messages;
    })();
    const writing = sql.query(`begin; savepoint nested; insert into ${table} select i, repeat(md5(i::text), 16) from generate_series(1, 3000) i; release savepoint nested; commit`);
    const [messages] = await Promise.all([reading, writing]);
    assert.ok(messages.some(({ kind }) => kind === 'streamStart'));
    assert.equal(messages.filter(({ kind }) => kind === 'insert').length, 3000);
    const topXids = new Set(messages.filter(({ kind }) => kind === 'streamStart').map(({ xid }) => xid));
    assert.ok(messages.some(({ kind, xid }) => kind === 'insert' && xid !== undefined && !topXids.has(xid)));
  } finally {
    await stream?.close().catch(() => undefined);
    await replication?.close().catch(() => undefined);
    await sql.query(`select pg_drop_replication_slot('${slot}')`).catch(() => undefined);
    await sql.query(`drop publication if exists ${publication}`).catch(() => undefined);
    await sql.query(`drop table if exists ${table}`).catch(() => undefined);
    await sql.close();
  }
});

test('decodes PostgreSQL logical changes and metadata', {
  skip: logicalUrl === undefined ? 'Set POSTGRES_LOGICAL_TEST_URL to run logical replication checks' : false,
  timeout: 20000,
}, async () => {
  const suffix = randomBytes(6).toString('hex');
  const table = 'pp_changes_' + suffix;
  const type = 'pp_state_' + suffix;
  const publication = 'pp_changes_pub_' + suffix;
  const slot = 'pp_changes_slot_' + suffix;
  const client = await PostgresProtocolClient.connect(parsePostgresUrl(logicalUrl));
  try {
    await client.query(`create type ${type} as enum ('ready', 'done')`);
    await client.query(`create table ${table} (id integer primary key, state ${type})`);
    await client.query(`create publication ${publication} for table ${table}`);
    await client.query(`select pg_create_logical_replication_slot('${slot}', 'pgoutput')`);
    await client.query(`
      insert into ${table} values (1, 'ready'), (2, 'ready');
      update ${table} set id = 3 where id = 1;
      update ${table} set state = 'done' where id = 3;
      delete from ${table} where id = 2;
      alter table ${table} replica identity full;
      update ${table} set state = 'ready' where id = 3;
      delete from ${table} where id = 3;
      truncate ${table} restart identity cascade;
      select pg_logical_emit_message(true, 'example', 'content');
    `);
    const [result] = await client.query(`
      select encode(data, 'hex')
      from pg_logical_slot_get_binary_changes('${slot}', null, null,
        'proto_version', '1', 'publication_names', '${publication}', 'messages', 'true')
    `);
    const decoder = new PgOutputDecoder();
    const messages = result.rows.flatMap(([hex]) => decoder.decodeAll(Buffer.from(hex, 'hex')));
    const kinds = new Set(messages.map(({ kind }) => kind));
    for (const kind of ['begin', 'commit', 'type', 'relation', 'insert', 'update', 'delete', 'truncate', 'logicalMessage']) {
      assert.ok(kinds.has(kind), kind);
    }
    assert.ok(messages.some((message) => message.kind === 'update' && message.oldTupleKind === 'key'));
    assert.ok(messages.some((message) => message.kind === 'delete' && message.oldTupleKind === 'old'));
    const inserted = messages.find(({ kind }) => kind === 'insert');
    assert.equal(mapPgOutputTuple(inserted.relation, inserted.newTuple).state.value.toString(), 'ready');
    const truncated = messages.find(({ kind }) => kind === 'truncate');
    assert.equal(truncated.cascade, true);
    assert.equal(truncated.restartIdentity, true);
    const logical = messages.find(({ kind }) => kind === 'logicalMessage');
    assert.equal(logical.content.toString(), 'content');
    assert.equal(logical.transactional, true);
  } finally {
    await client.query(`select pg_drop_replication_slot('${slot}')`).catch(() => undefined);
    await client.query(`drop publication if exists ${publication}`).catch(() => undefined);
    await client.query(`drop table if exists ${table}`).catch(() => undefined);
    await client.query(`drop type if exists ${type}`).catch(() => undefined);
    await client.close();
  }
});

test('decodes prepared logical transactions', {
  skip: logicalUrl === undefined ? 'Set POSTGRES_LOGICAL_TEST_URL to run logical replication checks' : false,
  timeout: 20000,
}, async (t) => {
  const suffix = randomBytes(6).toString('hex');
  const table = 'pp_prepared_' + suffix;
  const publication = 'pp_prepared_pub_' + suffix;
  const slot = 'pp_prepared_slot_' + suffix;
  const commitGid = 'pp_commit_' + suffix;
  const rollbackGid = 'pp_rollback_' + suffix;
  const client = await PostgresProtocolClient.connect(parsePostgresUrl(logicalUrl));
  try {
    const [setting] = await client.query('show max_prepared_transactions');
    if (Number(setting.rows[0][0]) === 0) {
      t.skip('Enable max_prepared_transactions to check two-phase decoding');
      return;
    }
    await client.query(`create table ${table} (id integer primary key)`);
    await client.query(`create publication ${publication} for table ${table}`);
    await client.query(`select pg_create_logical_replication_slot('${slot}', 'pgoutput', false, true)`);
    const decoder = new PgOutputDecoder({ protocolVersion: 3, twoPhase: true });
    const readChanges = async () => {
      const [result] = await client.query(`
        select encode(data, 'hex')
        from pg_logical_slot_get_binary_changes('${slot}', null, null,
          'proto_version', '3', 'publication_names', '${publication}', 'two_phase', 'true')
      `);
      return result.rows.flatMap(([hex]) => decoder.decodeAll(Buffer.from(hex, 'hex')));
    };
    await client.query(`begin; insert into ${table} values (1); prepare transaction '${commitGid}'`);
    const prepared = await readChanges();
    assert.ok(prepared.some((message) => message.kind === 'beginPrepare' && message.gid === commitGid));
    assert.ok(prepared.some((message) => message.kind === 'prepare' && message.gid === commitGid));
    await client.query(`commit prepared '${commitGid}'`);
    assert.ok((await readChanges()).some((message) => message.kind === 'commitPrepared' && message.gid === commitGid));
    await client.query(`begin; insert into ${table} values (2); prepare transaction '${rollbackGid}'`);
    await readChanges();
    await client.query(`rollback prepared '${rollbackGid}'`);
    assert.ok((await readChanges()).some((message) => message.kind === 'rollbackPrepared' && message.gid === rollbackGid));
  } finally {
    await client.query('rollback').catch(() => undefined);
    await client.query(`rollback prepared '${commitGid}'`).catch(() => undefined);
    await client.query(`rollback prepared '${rollbackGid}'`).catch(() => undefined);
    await client.query(`select pg_drop_replication_slot('${slot}')`).catch(() => undefined);
    await client.query(`drop publication if exists ${publication}`).catch(() => undefined);
    await client.query(`drop table if exists ${table}`).catch(() => undefined);
    await client.close();
  }
});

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

test('PostgreSQL preserves queued binary values and resolves partially typed statements', {
  skip: postgresUrl === undefined ? 'Set POSTGRES_TEST_URL to run PostgreSQL integration checks' : false,
  timeout: 10000,
}, async () => {
  const client = await PostgresProtocolClient.connect(parsePostgresUrl(postgresUrl));
  try {
    const types = [23, 0];
    const preparing = client.prepare(
      'select $1::int4, (extract(epoch from $2::timestamptz) * 1000)::bigint, $3::text',
      { parameterTypes: types },
    );
    types[0] = 25;
    const statement = await preparing;
    assert.deepEqual(statement.parameterTypes, [23, 1184, 25]);
    const bytes = Buffer.alloc(4);
    const row = [{ value: bytes, format: 1, typeOid: 23 }, new Date(0), ''];
    const expected = [];
    const pending = [];
    for (const [i, time] of [
      '0000-02-29T12:34:56.789Z', '-000001-11-30T00:00:00.123Z',
      '2024-01-01T00:00:00.000Z', '+010000-01-01T00:00:00.000Z',
    ].entries()) {
      bytes.writeInt32BE(i);
      row[1].setTime(Date.parse(time));
      row[2] = 'row-' + i;
      expected.push([String(i), String(row[1].getTime()), row[2]]);
      pending.push(statement.execute(row));
    }
    const results = await Promise.all(pending);
    assert.deepEqual(results.map(([result]) => result.rows[0]), expected);
    await statement.close();
  } finally {
    await client.close();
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

test('psql streams COPY through simple and extended queries', {
  skip: psqlSmokeEnabled ? false : 'Set POSTGRES_PROTOCOL_PSQL_TEST=1 to run the psql interoperability check',
  timeout: 10000,
}, async () => {
  const copies = [];
  const server = createPostgresProtocolServer({
    host: '127.0.0.1', port: 0, authentication: { mode: 'trust' },
    describe: () => ({ parameterTypes: [] }),
    execute: ({ input }) => {
      if (/copy .* from stdin/i.test(input.query)) {
        const chunks = [];
        return {
          copy: 'in', columnFormats: [0],
          write: (chunk) => { chunks.push(Buffer.from(chunk)); },
          finish: () => {
            copies.push(Buffer.concat(chunks).toString());
            return 'COPY 2';
          },
        };
      }
      return { copy: 'out', columnFormats: [0], source: [Buffer.from('one\ntwo\n')], commandTag: 'COPY 2' };
    },
  });
  try {
    const address = await server.listen();
    const result = await runPsql([
      '-X', '-qAt', '-v', 'ON_ERROR_STOP=1', '-h', '127.0.0.1',
      '-p', String(address.port), '-U', 'demo', '-d', 'demo',
    ], 'copy items from stdin;\none\ntwo\n\\.\ncopy items from stdin \\bind \\g\nthree\nfour\n\\.\ncopy items to stdout;\n');
    const version = spawnSync('psql', ['--version'], { encoding: 'utf8' }).stdout?.match(/PostgreSQL\) (\d+)/);
    assert.ok(version, 'Expected psql to report its major version');
    // psql 16 and 17 send the inline end marker in CopyData. psql 18 consumes it locally.
    const marker = Number(version[1]) < 18 ? '\\.\n' : '';
    assert.deepEqual(copies, ['one\ntwo\n' + marker, 'three\nfour\n' + marker]);
    assert.equal(result.stdout, 'one\ntwo\n');
  } finally {
    await server.close();
  }
});

function parsePostgresUrl(value) {
  const url = new URL(value);
  const user = decodeURIComponent(url.username || 'postgres');
  const database = decodeURIComponent(url.pathname.slice(1)) || user;
  return {
    host: decodeURIComponent(url.hostname),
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
