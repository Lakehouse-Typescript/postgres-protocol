import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  createPostgresProtocolServer, encodeDataRow, PostgresProtocolClient,
} from '../dist/index.js';

const columns = [
  { name: 'city', typeOid: 25 },
  { name: 'small', typeOid: 21 },
  { name: 'bucket', typeOid: 23 },
  { name: 'amount', typeOid: 20 },
  { name: 'refund', typeOid: 20 },
];
const records = [
  ['Zürich', -32768, 2147483647, -9223372036854775808n, null],
  ['東京', 32767n, -2147483648n, 9223372036854775807n, -1n],
  ['', 0, -1, 9007199254740993n, 42],
];

async function connect(t, data, clientOptions = {}) {
  const server = createPostgresProtocolServer({
    port: 0,
    authentication: { mode: 'trust' },
    describe: () => ({ parameterTypes: [], columns }),
    execute: () => ({ columns, commandTag: 'SELECT ' + data.length, rows: data }),
  });
  const { port } = await server.listen();
  t.after(() => server.close());
  const client = await PostgresProtocolClient.connect({ port, user: 'reader', ...clientOptions });
  t.after(() => client.close());
  return client;
}

test('prepared queries switch between exact integer fields in text, binary and mixed formats', async (t) => {
  const client = await connect(t, records);
  const [simple] = await client.query('select * from sales');
  const text = records.map((row) => row.map((v) => v === null ? null : String(v)));
  assert.deepEqual(simple.rows, text);
  assert.deepEqual(simple.columns.map((c) => c.typeSize), [-1, 2, 4, 8, 8]);
  const formats = [1];
  const preparing = client.prepare('select * from sales', { resultFormats: formats });
  formats[0] = 0;
  const binary = await preparing;
  const [first] = await binary.execute();
  assert.deepEqual(first.columns.map((c) => [c.typeOid, c.typeSize, c.format]),
    [[25, -1, 1], [21, 2, 1], [23, 4, 1], [20, 8, 1], [20, 8, 1]]);
  const hex = first.rows.map((row) => row.map((v) => v === null ? null : v.toString('hex')));
  assert.deepEqual(hex, [
    ['5ac3bc72696368', '8000', '7fffffff', '8000000000000000', null],
    ['e69db1e4baac', '7fff', '80000000', '7fffffffffffffff', 'ffffffffffffffff'],
    ['', '0000', 'ffffffff', '0020000000000001', '000000000000002a'],
  ]);
  assert.deepEqual((await binary.execute())[0], first);
  await binary.close();
  const mixed = await client.prepare('select * from sales', { resultFormats: [0, 0, 1, 1, 0] });
  const [result] = await mixed.execute();
  assert.deepEqual(result.columns.map((c) => c.format), [0, 0, 1, 1, 0]);
  assert.deepEqual(result.rows, first.rows.map((row, i) => [text[i][0], text[i][1], row[2], row[3], text[i][4]]));
  await mixed.close();
});

test('binary rows span batch boundaries and preserve client-encoded text', async (t) => {
  const rows = Array.from({ length: 2800 }, (_, i) => ['été', i, -i, 9007199254740993n + BigInt(i), null]);
  rows[1377][0] = 'é'.repeat(70000);
  const client = await connect(t, rows, { clientEncoding: 'LATIN1' });
  const stmt = await client.prepare('select * from sales', { resultFormats: [1] });
  const [result] = await stmt.execute();
  assert.equal(result.rowCount, rows.length);
  for (const [i, [name, small, bucket, amount, refund]] of result.rows.entries()) {
    assert.equal(name.toString('latin1'), rows[i][0]);
    assert.equal(small.readInt16BE(), i);
    assert.equal(bucket.readInt32BE(), i === 0 ? 0 : -i);
    assert.equal(amount.readBigInt64BE(), rows[i][3]);
    assert.equal(refund, null);
  }
  await stmt.close();
});

test('format checks preserve the connection across local failures and a rejected Bind', async (t) => {
  const client = await connect(t, records);
  await assert.rejects(client.prepare('invalid', { resultFormats: [2] }), TypeError);
  await assert.rejects(client.prepare('invalid', { resultFormats: new Array(65536).fill(0) }), { code: '54000' });
  const wrong = await client.prepare('wrong count', { resultFormats: [0, 1] });
  await assert.rejects(wrong.execute(), { code: '08P01' });
  await wrong.close();
  const valid = await client.prepare('ready');
  const [result] = await valid.execute();
  assert.equal(result.rows[2][3], '9007199254740993');
  await valid.close();
});

test('integer ranges, OID compatibility and explicit binary bytes are checked independently', () => {
  for (const formats of [[], [1]]) {
    for (const [oid, invalid] of [
      [20, [9223372036854775808n, -9223372036854775809n, 9007199254740992, 0.5, NaN, Infinity]],
      [21, [-32769, 32768n]],
      [23, [-2147483649n, 2147483648]],
    ]) {
      for (const value of invalid) {
        assert.throws(() => encodeDataRow([value], [{ name: 'n', typeOid: oid }], formats), { code: '22003' });
      }
    }
    assert.throws(() => encodeDataRow([1n], [{ name: 'v', typeOid: 1700 }], formats), { code: '42804' });
    assert.throws(() => encodeDataRow([1], 1, formats), { code: '42804' });
  }
  assert.throws(() => encodeDataRow(['3'], [{ name: 'n', typeOid: 20 }], [1]), { code: '0A000' });
  assert.throws(() => encodeDataRow(['hello'], 1, [1]), { code: '0A000' });
  for (const typeOid of [25, 1042, 1043]) {
    assert.deepEqual(encodeDataRow(['été'], [{ name: 'v', typeOid }], [1]),
      encodeDataRow([{ text: 'été', binary: Buffer.from('été') }], 1, [1]));
  }
});
