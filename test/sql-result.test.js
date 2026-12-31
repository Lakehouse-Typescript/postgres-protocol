import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  createPostgresProtocolServer,
  PostgresProtocolClient,
  toPostgresColumns,
  toPostgresResult,
} from '../dist/index.js';

const columns = [
  { name: 'id', type: 'bigint' },
  { name: 'seq', type: 'UBIGINT' },
  { name: 'amount', type: 'decimal(12,6)' },
  { name: 'day', type: 'date' },
  { name: 'at', type: 'timestamp(6)' },
  { name: 'flag', type: 'boolean' },
  { name: 'raw', type: 'varbinary' },
  { name: 'label', type: 'varchar(10)' },
  { name: 'missing', type: 'integer' },
  { name: 'ratio', type: 'DOUBLE' },
];
const row = [
  -9223372036854775808n,
  18446744073709551615n,
  '-0.000012',
  new Date('1999-12-31'),
  '1999-12-31 23:59:59.999999',
  false,
  new Uint8Array([0, 255]),
  'Zürich',
  null,
  1.5,
];

test('SQL results retain column metadata and final counts across simple and binary queries', async (t) => {
  const server = createPostgresProtocolServer({
    port: 0,
    authentication: { mode: 'trust' },
    describe: () => ({ parameterTypes: [], columns: toPostgresColumns(columns) }),
    execute: ({ input }) =>
      toPostgresResult({
        columns,
        rows: (async function* () {
          if (input.query !== 'empty') {
            yield row;
          }
        })(),
      }),
  });
  const { port } = await server.listen();
  t.after(() => server.close());
  const client = await PostgresProtocolClient.connect({ port, user: 'reader' });
  t.after(() => client.close());
  const [empty] = await client.query('empty');
  assert.deepEqual(
    empty.columns.map((c) => c.typeOid),
    [20, 1700, 1700, 1082, 1114, 16, 17, 25, 23, 701],
  );
  assert.equal(empty.commandTag, 'SELECT 0');
  assert.deepEqual(empty.rows, []);
  const [simple] = await client.query('report');
  assert.equal(simple.commandTag, 'SELECT 1');
  assert.deepEqual(simple.rows, [
    [
      '-9223372036854775808',
      '18446744073709551615',
      '-0.000012',
      '1999-12-31',
      '1999-12-31 23:59:59.999999',
      'f',
      '\\x00ff',
      'Zürich',
      null,
      '1.5',
    ],
  ]);
  const statement = await client.prepare('report', { resultFormats: [1] });
  const [binary] = await statement.execute();
  assert.equal(binary.commandTag, 'SELECT 1');
  assert.deepEqual(
    binary.rows[0].map((cell) => cell?.toString('hex') ?? null),
    [
      '8000000000000000',
      '000500040000000007341a5802e103bb064f',
      '0001fffe4000000604b0',
      'ffffffff',
      'ffffffffffffffff',
      '00',
      '00ff',
      '5ac3bc72696368',
      null,
      '3ff8000000000000',
    ],
  );
  await statement.close();
});

test('prepared SQL results reject changes in decimal scale or timestamp precision', async (t) => {
  const fields = (amount, at) => [{ name: 'amount', type: amount }, { name: 'at', type: at }];
  const expected = fields('DECIMAL(6,2)', 'TIMESTAMP(0)');
  let actual = fields('DECIMAL(6,3)', 'TIMESTAMP(0)');
  let reads = 0;
  const server = createPostgresProtocolServer({
    port: 0,
    authentication: { mode: 'trust' },
    describe: () => ({ parameterTypes: [], columns: toPostgresColumns(expected) }),
    execute: () => toPostgresResult({
      columns: actual,
      rows: (async function* () {
        reads++;
        yield ['1.23', '2000-01-01 00:00:00'];
      })(),
    }),
  });
  const { port } = await server.listen();
  t.after(() => server.close());
  const client = await PostgresProtocolClient.connect({ port, user: 'reader' });
  t.after(() => client.close());
  const statement = await client.prepare('report', { resultFormats: [0, 1] });
  await assert.rejects(statement.execute(), /do not match the portal description/);
  actual = fields('DECIMAL(6,2)', 'TIMESTAMP(6)');
  await assert.rejects(statement.execute(), /do not match the portal description/);
  assert.equal(reads, 0);

  actual = expected;
  const [result] = await statement.execute();
  assert.equal(result.rows[0][0], '1.23');
  assert.equal(result.rows[0][1].readBigInt64BE(), 0n);
  await statement.close();
});

test('SQL numeric groups preserve trailing scale, zero and whole powers of ten', async () => {
  const result = toPostgresResult({
    columns: [{ name: 'n', type: 'DECIMAL(17, 5)' }],
    rows: [{ n: '0' }, { n: '10000.00000' }, { n: '10001.20003' }],
  });
  const rows = await Array.fromAsync(result.rows);
  assert.deepEqual(
    rows.map(([n]) => [n.text, n.binary.toString('hex')]),
    [
      ['0.00000', '0000000000000005'],
      ['10000.00000', '00010001000000050001'],
      ['10001.20003', '00040001000000050001000107d00bb8'],
    ],
  );
});

test('the adapter closes unused, partially read and invalid row sources', async () => {
  let reads = 0;
  let releases = 0;
  const input = {
    [Symbol.asyncIterator]() {
      return this;
    },
    async next() {
      return { done: false, value: [reads++] };
    },
    async return() {
      releases++;
      return { done: true };
    },
  };
  const source = { columns: [{ name: 'n', type: 'INTEGER' }], rows: input };
  const idle = toPostgresResult(source);
  await idle.rows.return();
  assert.equal(reads, 0);
  assert.equal(releases, 1);
  for await (const value of toPostgresResult(source).rows) {
    assert.deepEqual(value, [0]);
    break;
  }
  assert.equal(reads, 1);
  assert.equal(releases, 2);
  await assert.rejects(
    toPostgresResult({ ...source, columns: [{ name: 'n', type: 'BOOLEAN' }] }).rows.next(),
    /boolean/,
  );
  assert.equal(releases, 3);
  assert.throws(
    () =>
      toPostgresResult({
        ...source,
        columns: [{ name: 'n', type: 'ARRAY(BIGINT)' }],
        close() {
          releases++;
        },
      }),
    /ARRAY/,
  );
  assert.equal(releases, 4);
});

test('defers conversion and rejects lossy numbers, malformed rows and ambiguous object keys', async () => {
  for (const [type, values, reason] of [
    ['BIGINT', [Number.MAX_SAFE_INTEGER + 1], /safe integer/],
    ['UBIGINT', [-1], /range/],
    ['INTEGER', [2147483648], /range/],
    ['DECIMAL(6,2)', [1.23], /decimal strings/],
    ['DECIMAL(6,2)', ['10000.00'], /precision/],
    ['DECIMAL(6,2)', ['0.123'], /scale/],
    ['DATE', ['2022-02-29'], /calendar date/],
    ['TIMESTAMP(3)', ['2024-02-29 01:02:03.000001'], /precision/],
    ['TIMESTAMP(6)', ['2024-02-29 25:01:02'], /timestamp/],
    ['INTEGER', [], /length/],
    ['INTEGER', { other: 5 }, /Missing value/],
  ]) {
    await assert.rejects(toPostgresResult({ columns: [{ name: 'n', type }], rows: [values] }).rows.next(), reason);
  }
  const duplicate = [
    { name: 'a', type: 'INTEGER' },
    { name: 'a', type: 'BIGINT' },
  ];
  await assert.rejects(toPostgresResult({ columns: duplicate, rows: [{ a: 1 }] }).rows.next(), /duplicate/);
  assert.deepEqual(await Array.fromAsync(toPostgresResult({ columns: duplicate, rows: [[1, 2]] }).rows), [[1, 2]]);
});
