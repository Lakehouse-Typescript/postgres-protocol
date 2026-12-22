import assert from 'node:assert/strict';
import { PassThrough } from 'node:stream';
import { test } from 'node:test';
import { PgOutputReplicationStream } from '../dist/output/pgoutput-stream.js';
import { SocketReader } from '../dist/protocol/index.js';

test('reads many small buffered socket chunks in order', async () => {
  const stream = new PassThrough();
  const reader = new SocketReader(stream, 30_000);
  const reading = reader.readExactly(20_000);
  for (let index = 0; index < 20_000; index++) stream.write(Buffer.from([index % 256]));
  const result = await reading;
  assert.equal(result.length, 20_000);
  for (let index = 0; index < result.length; index++) assert.equal(result[index], index % 256);
  assert.equal(reader.bufferedLength, 0);
  reader.detach();
  stream.destroy();
});

test('drains a large logical replication batch in order', async () => {
  const count = 5000;
  const data = Buffer.alloc(count * 21);
  for (let index = 0; index < count; index++) {
    const offset = index * 21;
    data[offset] = 0x42;
    data.writeUInt32BE(index, offset + 17);
  }
  let sent = false;
  const replication = {
    async next() {
      if (sent) return { done: true };
      sent = true;
      return { done: false, value: { kind: 'xlogData', data, walStart: 0n, walEnd: 1n, serverTime: 0n } };
    },
    async close() {},
  };
  const stream = new PgOutputReplicationStream(replication, {});
  for (let index = 0; index < count; index++) {
    const result = await stream.next();
    assert.equal(result.done, false);
    assert.equal(result.value.message.xid, index);
  }
  assert.equal((await stream.next()).done, true);
});
