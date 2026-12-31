import assert from 'node:assert/strict';
import { once } from 'node:events';
import { createServer } from 'node:net';
import { test } from 'node:test';
import { PostgresProtocolClient, PostgresProtocolPool } from '../dist/index.js';
import { encodeBackendMessage } from '../dist/protocol/codec.js';

function ready(socket) {
  socket.write(Buffer.concat([
    encodeBackendMessage('R', Buffer.alloc(4)),
    encodeBackendMessage('Z', Buffer.from('I')),
  ]));
}

async function startupServer(t, onStartup) {
  const sockets = new Set();
  let attempts = 0;
  const server = createServer((socket) => {
    sockets.add(socket);
    socket.once('close', () => sockets.delete(socket));
    socket.once('data', () => onStartup(socket, ++attempts));
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(async () => {
    for (const socket of sockets) {
      socket.destroy();
    }
    await new Promise((resolve) => server.close(resolve));
  });
  return { port: server.address().port, user: 'demo', connectionTimeoutMs: 0 };
}

test('a checkout deadline cancels stalled startup and gives the slot to the next waiter', { timeout: 5000 }, async (t) => {
  const stalled = Promise.withResolvers();
  const options = await startupServer(t, (socket, attempt) => {
    if (attempt === 1) {
      stalled.resolve(socket);
    } else {
      ready(socket);
    }
  });
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const pool = new PostgresProtocolPool({ ...options, max: 1, acquireTimeoutMs: 100, idleTimeoutMs: 0 });
  const first = assert.rejects(pool.connect(), { code: '08001' });
  const closed = once(await stalled.promise, 'close');
  t.mock.timers.tick(50);
  const second = pool.connect();
  assert.equal(pool.waitingCount, 1);
  t.mock.timers.tick(50);
  await first;
  const lease = await second;
  try {
    await closed;
    assert.equal(pool.totalCount, 1);
    assert.equal(pool.waitingCount, 0);
    assert.equal(pool.busyCount, 1);
    t.mock.timers.tick(100);
    assert.ok(lease.isConnected);
  } finally {
    lease.release();
    await pool.end();
  }
  assert.equal(pool.totalCount, 0);
});

test('shutdown cancels opening and queued checkouts but waits for borrowed clients', { timeout: 5000 }, async (t) => {
  const stalled = Promise.withResolvers();
  const options = await startupServer(t, (socket, attempt) => {
    if (attempt === 1) {
      ready(socket);
    } else {
      stalled.resolve(socket);
    }
  });
  const pool = new PostgresProtocolPool({ ...options, max: 2, acquireTimeoutMs: 0 });
  const lease = await pool.connect();
  const opening = assert.rejects(pool.connect(), { code: '08003' });
  const closed = once(await stalled.promise, 'close');
  const queued = assert.rejects(pool.connect(), { code: '08003' });
  assert.equal(pool.waitingCount, 1);
  const ending = pool.end();
  assert.equal(ending, pool.end());
  try {
    await Promise.all([opening, queued, closed]);
    assert.equal(pool.totalCount, 1);
    assert.equal(pool.busyCount, 1);
    assert.equal(pool.waitingCount, 0);
    assert.ok(lease.isConnected);
  } finally {
    lease.release();
    await ending;
  }
  assert.equal(pool.totalCount, 0);
});

test('a connection signal only applies until startup completes', { timeout: 5000 }, async (t) => {
  const options = await startupServer(t, ready);
  const controller = new AbortController();
  const client = await PostgresProtocolClient.connect(options, controller.signal);
  try {
    const reason = new Error('stop opening');
    controller.abort(reason);
    assert.ok(client.isConnected);
    await assert.rejects(PostgresProtocolClient.connect(options, controller.signal), (error) => error === reason);
  } finally {
    await client.close();
  }
});

test('a saturated pool hands out one connection in FIFO order across a large queue', { timeout: 10000 }, async (t) => {
  const options = await startupServer(t, ready);
  const pool = new PostgresProtocolPool({ ...options, max: 1, acquireTimeoutMs: 0, idleTimeoutMs: 0 });
  const lease = await pool.connect();
  const order = [];
  const pending = Array.from({ length: 5000 }, (_, i) =>
    pool.connect().then((connection) => {
      order.push(i);
      connection.release();
    }),
  );
  assert.equal(pool.waitingCount, pending.length);
  lease.release();
  try {
    await Promise.all(pending);
    assert.deepEqual(order, Array.from(pending.keys()));
    assert.equal(pool.waitingCount, 0);
    assert.equal(pool.idleCount, 1);
    assert.equal(pool.totalCount, 1);
  } finally {
    await pool.end();
  }
});
