import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createPostgresProtocolServer, PostgresError, PostgresProtocolClient, PostgresProtocolPool } from '../dist/index.js';

async function copyServer(t, options = {}, onWrite) {
  const frames = [];
  const aborts = [];
  const server = createPostgresProtocolServer({
    host: '127.0.0.1', port: 0, authentication: { mode: 'trust' },
    execute: ({ input }) => input.query === 'copy' ? {
      copy: 'in',
      write(chunk) {
        frames.push(chunk);
        onWrite?.(chunk);
      },
      finish: () => 'COPY 1',
      abort: (error) => { aborts.push(error); },
    } : { commandTag: 'OK' },
  });
  const { port } = await server.listen();
  const config = { host: '127.0.0.1', port, user: 'demo', ...options };
  const client = await PostgresProtocolClient.connect(config);
  t.after(async () => {
    await client.close();
    await server.close();
  });
  return { client, config, frames, aborts };
}

test('COPY preserves mixed text and raw byte ranges as a producer reuses its buffer', { timeout: 5000 }, async (t) => {
  const { client, frames } = await copyServer(t);
  const [high, low] = '🏔'.split('');
  function* source() {
    const storage = Buffer.from('_ü_');
    yield 'M';
    yield storage.subarray(1, 2);
    yield storage.subarray(2, 3);
    storage.fill(0);
    yield 'nchen ' + high;
    yield new Uint8Array(0);
    yield '';
    yield low;
    yield new Uint8Array([0, 255]);
    yield '\n';
  }
  assert.equal((await client.copyFrom('copy', source())).rowCount, 1);
  assert.deepEqual(Buffer.concat(frames), Buffer.concat([Buffer.from('München 🏔'), Buffer.from([0, 255, 10])]));
});

test('COPY batches synchronous text and respects both Unicode and wire frame boundaries', { timeout: 5000 }, async (t) => {
  const { client, frames } = await copyServer(t, { maxMessageBytes: 256 });
  const rows = ['x'.repeat(16 * 1024 - 1) + '🏔\n', ...Array(5000).fill('½,東京\n')];
  await client.copyFrom('copy', rows);
  assert.deepEqual(Buffer.concat(frames), Buffer.from(rows.join('')));
  assert.ok(frames.every((frame) => frame.length <= 252));
  assert.ok(frames.length < rows.length / 10);
});

test('COPY sends a complete async prefix before requesting the rest of a split character', { timeout: 5000 }, async (t) => {
  const first = Promise.withResolvers();
  const { client, frames } = await copyServer(t, {}, first.resolve);
  const [high, low] = '🏔'.split('');
  async function* source() {
    yield 'prefix' + high;
    assert.equal((await first.promise).toString(), 'prefix');
    yield '';
    yield new Uint8Array(0);
    yield low;
    yield high;
    yield Buffer.from('!');
    yield low + high;
  }
  await client.copyFrom('copy', source());
  assert.deepEqual(Buffer.concat(frames), Buffer.from('prefix🏔�!��'));
});

test('COPY honors client_encoding and recovers from conversion and producer failures', { timeout: 5000 }, async (t) => {
  const { client, frames, aborts } = await copyServer(t, { clientEncoding: 'LATIN1' });
  await client.copyFrom('copy', 'déjà\n');
  assert.deepEqual(Buffer.concat(frames), Buffer.from('déjà\n', 'latin1'));
  await assert.rejects(client.copyFrom('copy', ['🏔']), { code: '22P05' });
  await assert.rejects(client.copyFrom('copy', ['partial', 7]), TypeError);
  const original = new Error('producer stopped');
  function* broken() {
    yield 'unfinished';
    throw original;
  }
  await assert.rejects(client.copyFrom('copy', broken()), (error) => error === original);
  assert.equal(aborts.length, 3);
  assert.equal((await client.query('after failure'))[0].commandTag, 'OK');
});

test('server failure closes a suspended text source and preserves the connection', { timeout: 5000 }, async (t) => {
  const { client } = await copyServer(t, {}, () => { throw new PostgresError('rejected', { code: '22000' }); });
  let reads = 0;
  let closed = 0;
  const source = {
    [Symbol.asyncIterator]() { return this; },
    async next() { return ++reads === 1 ? { done: false, value: 'bad\n' } : new Promise(() => {}); },
    async return() { closed++; return { done: true }; },
  };
  await assert.rejects(client.copyFrom('copy', source), { code: '22000' });
  assert.equal(closed, 1);
  assert.equal((await client.query('after failure'))[0].commandTag, 'OK');
});

test('client and pool capture single byte views before waiting and accept mixed input on a lease', { timeout: 5000 }, async (t) => {
  const { client, config, frames } = await copyServer(t);
  const pool = new PostgresProtocolPool({ ...config, max: 1 });
  try {
    const storage = Buffer.from('!one!two!');
    const direct = client.copyFrom('copy', storage.subarray(1, 4));
    storage.fill(0, 1, 4);
    await direct;
    const lease = await pool.connect();
    const queued = pool.copyFrom('copy', storage.subarray(5, 8));
    storage.fill(0);
    try {
      await lease.copyFrom('copy', [' + ', Buffer.from('two'), ' = ']);
    } finally {
      lease.release();
    }
    await queued;
    assert.equal(Buffer.concat(frames).toString(), 'one + two = two');
  } finally {
    await pool.end();
  }
});
