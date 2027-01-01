import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  createPostgresProtocolServer, PostgresProtocolClient, PostgresProtocolPool,
} from '../dist/index.js';

const columns = [{ name: 'parameters' }];

async function start(t, options = {}) {
  const server = createPostgresProtocolServer({
    port: 0,
    authentication: { mode: 'trust' },
    execute: ({ input }) => ({
      columns, commandTag: 'SELECT 1',
      rows: [[JSON.stringify(input.parameters.map(({ value, format, typeOid }) =>
        [value?.toString('hex') ?? null, format, typeOid]))]],
    }),
    ...options,
  });
  const { port } = await server.listen();
  t.after(() => server.close());
  return { port, user: 'demo' };
}

function inputRow() {
  const backing = Buffer.from([99, 0, 0, 0, 42, 99]);
  const value = backing.subarray(1, 5);
  const instant = new Date('2024-02-29T12:34:56.789Z');
  const binary = { value, format: 1, typeOid: 23 };
  const row = ['original', instant, binary, 9007199254740993n, false, null];
  return {
    row,
    reuse() {
      row[0] = 'later';
      instant.setUTCFullYear(2030);
      backing.fill(0);
      binary.typeOid = 25;
      binary.format = 0;
      binary.value = Buffer.from('later');
      row[3] = 1n;
      row[4] = true;
      row[5] = 'later';
    },
  };
}

const hex = (text) => Buffer.from(text).toString('hex');
const expected = [
  [hex('original'), 0, 0], [hex('2024-02-29T12:34:56.789Z'), 0, 0],
  ['0000002a', 1, 23], [hex('9007199254740993'), 0, 0], [hex('false'), 0, 0], [null, 0, 0],
];

test('query, stream and prepared execution capture values at submission', async (t) => {
  const client = await PostgresProtocolClient.connect(await start(t));
  t.after(() => client.close());
  const prepared = await client.prepare('snapshot', { parameterTypes: [0, 0, 23, 0, 0, 0] });
  const { row, reuse } = inputRow();
  const streamed = [];
  const first = client.query('snapshot', row);
  const second = client.queryStream('snapshot', ({ row }) => streamed.push(row[0]), row);
  const third = prepared.execute(row);
  reuse();
  const [buffered, , bound] = await Promise.all([first, second, third]);
  assert.deepEqual(JSON.parse(buffered[0].rows[0][0]), expected);
  assert.deepEqual(JSON.parse(streamed[0]), expected);
  assert.deepEqual(JSON.parse(bound[0].rows[0][0]), expected);
  await prepared.close();
});

test('a pool captures parameters before it waits for a connection', async (t) => {
  const pool = new PostgresProtocolPool({ ...await start(t), max: 1 });
  t.after(() => pool.end());
  const held = await pool.connect();
  const { row, reuse } = inputRow();
  const streamed = [];
  const first = pool.query('snapshot', row);
  const second = pool.queryStream('snapshot', ({ row }) => streamed.push(row[0]), row);
  reuse();
  held.release();
  const [buffered] = await Promise.all([first, second]);
  assert.deepEqual(JSON.parse(buffered[0].rows[0][0]), expected);
  assert.deepEqual(JSON.parse(streamed[0]), expected);
});

test('prepared OIDs are captured once and matched to PostgreSQL inference', async (t) => {
  const declared = [];
  const client = await PostgresProtocolClient.connect(await start(t, {
    describe: ({ parameterTypes }) => {
      declared.push(parameterTypes);
      return { parameterTypes: [23, 25], columns };
    },
  }));
  t.after(() => client.close());
  for (const supplied of [[23], [0, 25], [], [23, 25]]) {
    const before = [...supplied];
    const preparing = client.prepare('select $1::int4, $2::text', { parameterTypes: supplied });
    supplied.splice(0, supplied.length, 25);
    const statement = await preparing;
    assert.deepEqual(declared.at(-1), before);
    assert.deepEqual(statement.parameterTypes, [23, 25]);
    assert.ok(Object.isFrozen(statement.parameterTypes));
    const bytes = Buffer.from([0, 0, 0, 42]);
    const [result] = await statement.execute([{ value: bytes, format: 1, typeOid: 23 }, 'typed']);
    assert.deepEqual(JSON.parse(result.rows[0][0]), [['0000002a', 1, 23], [hex('typed'), 0, 25]]);
    await assert.rejects(statement.execute([42]), { code: '08P01' });
    await assert.rejects(statement.execute([{ value: bytes, format: 1, typeOid: 25 }, 'x']), TypeError);
    await statement.close();
  }
});

test('statement descriptions also resolve parameter types for commands with no result columns', async (t) => {
  const client = await PostgresProtocolClient.connect(await start(t, {
    describe: () => ({ parameterTypes: [20] }),
    execute: () => ({ commandTag: 'UPDATE 1' }),
  }));
  t.after(() => client.close());
  const statement = await client.prepare('update events set id = $1');
  assert.deepEqual(statement.parameterTypes, [20]);
  assert.equal((await statement.execute([42n]))[0].rowCount, 1);
  await statement.close();
});

test('a queued encoding switch applies to the original value when it is sent', async (t) => {
  const options = await start(t, {
    execute: async ({ input, context }) => {
      if (input.query === 'switch') {
        await context.setClientEncoding('WIN1252');
        return { commandTag: 'SET' };
      }
      return { columns, commandTag: 'SELECT 1', rows: [[input.parameters[0].value.toString('hex')]] };
    },
  });
  const client = await PostgresProtocolClient.connect({ ...options, clientEncoding: 'LATIN1' });
  t.after(() => client.close());
  const row = ['€'];
  const switching = client.query('switch');
  const reading = client.query('show bytes', row);
  row[0] = 'x';
  const [, [result]] = await Promise.all([switching, reading]);
  assert.equal(result.rows[0][0], '80');
});

test('buffered, streamed and prepared results use the same encoding for command tags', async (t) => {
  const options = await start(t, {
    execute: () => ({ columns, commandTag: 'CAFÉ 1', rows: [['été']] }),
  });
  const client = await PostgresProtocolClient.connect({ ...options, clientEncoding: 'LATIN1' });
  t.after(() => client.close());
  const statement = await client.prepare('café');
  const [buffered] = await client.query('café');
  const rows = [];
  const [streamed] = await client.queryStream('café', ({ row }) => rows.push(row));
  const [prepared] = await statement.execute();
  for (const result of [buffered, streamed, prepared]) {
    assert.equal(result.commandTag, 'CAFÉ 1');
    assert.equal(result.rowCount, 1);
  }
  assert.deepEqual(rows, [['été']]);
  assert.deepEqual(buffered.rows, rows);
  assert.deepEqual(prepared.rows, rows);
  await statement.close();
});

test('timestamp parameters preserve year zero, BCE dates, extended years and milliseconds', async (t) => {
  const client = await PostgresProtocolClient.connect(await start(t));
  t.after(() => client.close());
  const inputs = [
    '0001-03-01T00:00:00.000Z', '0000-02-29T12:34:56.789Z',
    '-000001-01-03T23:59:59.123Z', '+010000-01-01T00:00:00.000Z', '+202400-06-01T10:11:12.987Z',
  ];
  const [result] = await client.query('dates', inputs.map((date) => new Date(date)));
  assert.deepEqual(JSON.parse(result.rows[0][0]).map(([bytes]) => Buffer.from(bytes, 'hex').toString()), [
    '0001-03-01T00:00:00.000Z', '0001-02-29T12:34:56.789Z BC',
    '0002-01-03T23:59:59.123Z BC', '10000-01-01T00:00:00.000Z', '202400-06-01T10:11:12.987Z',
  ]);
  await assert.rejects(client.query('dates', [new Date(NaN)]), /Invalid Date/);
});

test('invalid and missing values fail before binding and SQL NULL remains explicit', async (t) => {
  const client = await PostgresProtocolClient.connect(await start(t));
  t.after(() => client.close());
  const statement = await client.prepare('snapshot', { parameterTypes: [23] });
  await assert.rejects(client.query('snapshot', [undefined]), TypeError);
  await assert.rejects(client.queryStream('snapshot', () => {}, new Array(1)), TypeError);
  await assert.rejects(statement.execute([{ value: Buffer.alloc(4), typeOid: 23, format: 2 }]), TypeError);
  await assert.rejects(client.query('snapshot', new Array(65536)), { code: '54000' });
  await assert.rejects(client.prepare('snapshot', { parameterTypes: new Array(65536) }), { code: '54000' });
  const typedNull = { value: null, format: 1, typeOid: 23 };
  const bound = statement.execute([typedNull]);
  typedNull.value = Buffer.from([0, 0, 0, 1]);
  assert.deepEqual(JSON.parse((await bound)[0].rows[0][0]), [[null, 1, 23]]);
  await statement.close();
});

test('text parameters preserve six fractional digits while Date uses milliseconds', async (t) => {
  const client = await PostgresProtocolClient.connect(await start(t));
  t.after(() => client.close());
  const instant = '2030-05-01T09:30:00.123456Z';
  const [result] = await client.query('snapshot', [instant, new Date(instant)]);
  assert.deepEqual(JSON.parse(result.rows[0][0]), [
    [hex(instant), 0, 0],
    [hex('2030-05-01T09:30:00.123Z'), 0, 0],
  ]);
});
