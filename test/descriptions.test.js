import assert from 'node:assert/strict';
import { test } from 'node:test';
import { encodeParameterDescription, encodeRowDescription } from '../dist/protocol/index.js';
import { getPostgresTextCodec } from '../dist/text-encoding.js';

test('parameter descriptions encode the count and unsigned type OIDs in network order', () => {
  assert.equal(encodeParameterDescription([]).toString('hex'), '74000000060000');
  assert.equal(encodeParameterDescription([23, 0xffffffff]).toString('hex'), '740000000e000200000017ffffffff');
  assert.throws(() => encodeParameterDescription(Array(65536)), { code: '54000' });
});

test('row descriptions count encoded name bytes and preserve signed metadata and formats', () => {
  const columns = [{ name: 'é', tableOid: 42, attributeNumber: -2, typeOid: 23 }, { name: '' }];
  const first = '0000002afffe000000170004ffffffff0001';
  const second = '00000000000000000019ffffffffffff0000';
  assert.equal(encodeRowDescription(columns, [1, 0]).toString('hex'),
    '540000002e0002c3a900' + first + '00' + second);
  assert.equal(encodeRowDescription(columns, [1, 0], getPostgresTextCodec('LATIN1')).toString('hex'),
    '540000002d0002e900' + first + '00' + second);
  assert.deepEqual(encodeRowDescription(columns, [1]), encodeRowDescription(columns, [1, 1]));
  assert.deepEqual(encodeRowDescription(columns, []), encodeRowDescription(columns, [0, 0]));
  assert.throws(() => encodeRowDescription([{ name: 'a\0b' }], []), TypeError);
  assert.throws(() => encodeRowDescription(columns, [0, 1, 0]), { code: '08P01' });
});
