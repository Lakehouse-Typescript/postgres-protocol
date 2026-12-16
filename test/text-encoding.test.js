import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  createPostgresProtocolServer, getPostgresTextCodec, PgOutputDecoder, PostgresError, PostgresProtocolClient,
} from '../dist/index.js';
import { BufferWriter } from '../dist/protocol/index.js';

test('PostgreSQL text codecs use PostgreSQL byte mappings', () => {
  const cases = [
    ['unicode', 'café 😀', '636166c3a920f09f9880'],
    ['ISO-8859-1', 'café', '636166e9'],
    ['windows-1252', '€ café', '8020636166e9'],
    ['EUC_JP', '日本語', 'c6fccbdcb8ec'],
    ['shift-jis', '日本語', '93fa967b8cea'],
    ['JOHAB', '한국어', 'd0658a82b4e1'],
    ['EUC_TW', '丄', '8eaea1a6'],
    ['EUC_JIS_2004', 'か゚', 'a4f7'],
    ['SHIFT_JIS_2004', 'か゚', '82f5'],
    ['GB18030', '你好𠀀😀', undefined],
  ];
  for (const [name, value, hex] of cases) {
    const codec = getPostgresTextCodec(name);
    const bytes = codec.encode(value);
    if (hex !== undefined) assert.equal(bytes.toString('hex'), hex, name);
    assert.equal(codec.decode(bytes), value, name);
    assert.equal(codec.decode(codec.encode('ASCII 123')), 'ASCII 123');
  }
  assert.equal(getPostgresTextCodec('UTF-8'), getPostgresTextCodec('unicode'));
  assert.equal(getPostgresTextCodec('SQL_ASCII').decode(Buffer.from([0x80, 0xff])), '\u0080ÿ');
  const mule = getPostgresTextCodec('MULE_INTERNAL');
  assert.deepEqual(mule.encode(mule.decode(Buffer.from([0x81, 0xa0, 0xff]))), Buffer.from([0x81, 0xa0, 0xff]));
  assert.throws(() => getPostgresTextCodec('LATIN1').encode('😀'), { code: '22P05' });
  assert.throws(() => getPostgresTextCodec('EUC_JP').decode(Buffer.from([0xff])), { code: '22021' });
  assert.throws(() => getPostgresTextCodec('unknown'), { code: '22023' });
});

test('pgoutput decodes metadata using the replication connection encoding', () => {
  const encoding = getPostgresTextCodec('LATIN1');
  const message = new BufferWriter(encoding)
    .writeBytes(Buffer.from('R')).writeUInt32(42)
    .writeCString('schéma').writeCString('café')
    .writeBytes(Buffer.from('d')).writeUInt16(1)
    .writeBytes(Buffer.from([1])).writeCString('clé').writeUInt32(25).writeInt32(-1)
    .toBuffer();
  const decoded = new PgOutputDecoder({ encoding: 'LATIN1' }).decode(message);
  assert.equal(decoded.relation.namespace, 'schéma');
  assert.equal(decoded.relation.name, 'café');
  assert.equal(decoded.relation.columns[0].name, 'clé');
});

test('encoding changes apply to queued queries, metadata, notices and errors', { timeout: 5000 }, async () => {
  const notices = [];
  const notifications = [];
  const server = createPostgresProtocolServer({
    host: '127.0.0.1', port: 0, authentication: { mode: 'trust' },
    execute: async ({ input, context }) => {
      if (input.query === 'switch') {
        await context.setClientEncoding('WIN1252');
        await context.sendNotice('prix €');
        await context.sendNotification('café', '€');
        return { commandTag: 'SET' };
      }
      if (input.query === 'fail') {
        throw new PostgresError('unavailable 😀', { code: '22000', detail: 'prix €' });
      }
      const value = input.parameters[0] === undefined
        ? input.query
        : getPostgresTextCodec(context.clientEncoding).decode(input.parameters[0].value);
      return { columns: [{ name: 'café' }], rows: [[value]], commandTag: 'SELECT 1' };
    },
  });
  let client;
  try {
    const address = await server.listen();
    client = await PostgresProtocolClient.connect({
      host: '127.0.0.1', port: address.port, user: 'demo',
      clientEncoding: 'LATIN1', onNotice: (notice) => notices.push(notice),
      onNotification: (notification) => notifications.push(notification),
    });
    assert.equal(client.clientEncoding, 'LATIN1');
    const first = await client.query('café', ['été']);
    assert.equal(first[0].columns[0].name, 'café');
    assert.equal(first[0].rows[0][0], 'été');
    const [, second] = await Promise.all([client.query('switch'), client.query('€')]);
    assert.equal(client.clientEncoding, 'WIN1252');
    assert.equal(second[0].rows[0][0], '€');
    assert.equal(notices[0].message, 'prix €');
    assert.equal(notifications[0].channel, 'café');
    assert.equal(notifications[0].payload, '€');
    await assert.rejects(client.query('fail'), (error) => {
      assert.equal(error.code, '22000');
      assert.equal(error.message, 'unavailable \\u{1f600}');
      assert.equal(error.detail, 'prix €');
      return true;
    });
    assert.equal((await client.query('café'))[0].rows[0][0], 'café');
  } finally {
    await client?.close();
    await server.close();
  }
});
