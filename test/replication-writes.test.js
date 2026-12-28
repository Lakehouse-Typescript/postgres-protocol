import assert from 'node:assert/strict';
import { test } from 'node:test';
import { PostgresReplicationStream } from '../dist/index.js';

function status(writeLsn, flushLsn = writeLsn, applyLsn = flushLsn) {
  return { writeLsn, flushLsn, applyLsn };
}

function delayedStream(messages = []) {
  const first = Promise.withResolvers();
  const started = Promise.withResolvers();
  const writes = [];
  const stream = new PostgresReplicationStream({
    async sendCopyData(bytes) {
      const type = String.fromCharCode(bytes[0]);
      writes.push(type === 'r' ? [1, 9, 17].map((offset) => bytes.readBigUInt64BE(offset)) : type);
      if (writes.length === 1) {
        started.resolve();
        await first.promise;
      }
    },
    async readMessage() {
      assert.ok(messages.length, 'unexpected read');
      return messages.shift();
    },
    async sendCopyDone() { writes.push('done'); },
    onReadyStatus() { writes.push('ready'); },
    destroy() { writes.push('destroy'); },
  });
  return { stream, first, started: started.promise, writes };
}

test('concurrent updates compare every position against the last successful send', async () => {
  const { stream, first, started, writes } = delayedStream();
  const sending = stream.sendStandbyStatusUpdate(status(100n, 80n, 60n));
  const stale = [status(99n, 80n, 60n), status(100n, 79n, 60n), status(100n, 80n, 59n)]
    .map((update) => assert.rejects(stream.sendStandbyStatusUpdate(update), /backwards/u));
  const invalid = assert.rejects(stream.sendStandbyStatusUpdate(status(100n, 101n)), /write >= flush >= apply/u);
  const update = status(120n, 95n, 90n);
  const next = stream.sendStandbyStatusUpdate(update);
  update.applyLsn = 0n;
  await started;
  assert.deepEqual(writes, [[100n, 80n, 60n]]);
  first.resolve();
  await Promise.all([sending, ...stale, invalid, next]);
  assert.deepEqual(writes, [[100n, 80n, 60n], [120n, 95n, 90n]]);
});

test('a keepalive waits for pending progress and replies with the completed positions', async () => {
  const body = Buffer.alloc(18);
  body.write('k');
  body.writeBigUInt64BE(300n, 1);
  body[17] = 1;
  const { stream, first, started, writes } = delayedStream([{ type: 'd', body }]);
  const sending = stream.sendStandbyStatusUpdate(status(100n, 90n, 50n));
  await started;
  const reading = stream.next();
  await Promise.resolve();
  assert.deepEqual(writes, [[100n, 90n, 50n]]);
  first.resolve();
  await sending;
  assert.equal((await reading).value.kind, 'keepalive');
  assert.deepEqual(writes, [[100n, 90n, 50n], [100n, 90n, 50n]]);
});

for (const serverFirst of [true, false]) {
  test(`${serverFirst ? 'server' : 'client'} shutdown drains accepted writes before CopyDone`, async () => {
    const { stream, first, started, writes } = delayedStream([
      { type: 'c', body: Buffer.alloc(0) },
      { type: 'Z', body: Buffer.from('I') },
    ]);
    const ack = stream.sendStandbyStatusUpdate(status(1n));
    const feedback = stream.sendHotStandbyFeedback({
      globalXmin: 1, globalXminEpoch: 0, catalogXmin: 2, catalogXminEpoch: 0,
    });
    const request = stream.requestPrimaryStatusUpdate();
    await started;
    const ending = serverFirst ? stream.next() : stream.end();
    await Promise.resolve();
    await assert.rejects(stream.sendStandbyStatusUpdate(status(2n)), /ending/u);
    assert.deepEqual(writes, [[1n, 1n, 1n]]);
    first.resolve();
    await Promise.all([ack, feedback, request, ending]);
    assert.deepEqual(writes, [[1n, 1n, 1n], 'h', 'p', 'done', 'ready']);
    assert.equal((await stream.next()).done, true);
  });
}

for (const failure of [true, false]) {
  test(`${failure ? 'a transport error' : 'close'} stops queued sends and pending CopyDone`, async () => {
    const { stream, first, started, writes } = delayedStream();
    const sending = stream.sendStandbyStatusUpdate(status(1n));
    const queued = stream.sendStandbyStatusUpdate(status(2n));
    const ending = stream.end();
    await started;
    if (failure) first.reject(new Error('send failed'));
    else {
      await stream.close();
      first.resolve();
    }
    await Promise.all([
      assert.rejects(sending, failure ? /send failed/u : /closed/u),
      assert.rejects(queued, /closed/u),
      assert.rejects(ending, /closed/u),
    ]);
    await assert.rejects(stream.requestPrimaryStatusUpdate(), /closed/u);
    await stream.close();
    assert.deepEqual(writes, [[1n, 1n, 1n], 'destroy']);
  });
}
