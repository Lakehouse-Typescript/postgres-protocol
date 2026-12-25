import assert from 'node:assert/strict';
import { createConnection, createServer } from 'node:net';
import { test } from 'node:test';
import { createPostgresProtocolServer, PostgresError, PostgresProtocolClient, PostgresProtocolPool, PostgresReplicationStream, prepareScramPassword } from '../dist/index.js';
import { BufferReader, BufferWriter, encodeBackendMessage } from '../dist/protocol/codec.js';
import { decodeErrorResponse, encodeDataRow } from '../dist/protocol/messages.js';

const columns = [{ name: 'value', typeOid: 25, typeSize: -1 }];

test('SCRAM password preparation uses PostgreSQL-compatible SASLprep tables and fallback', () => {
  assert.equal(prepareScramPassword('I\u00ADX'), 'IX');
  assert.equal(prepareScramPassword('\u00A0'), ' ');
  assert.equal(prepareScramPassword('a\u0007b'), 'a\u0007b');
  assert.equal(prepareScramPassword('a\u{1F600}b'), 'a\u{1F600}b');
  assert.equal(prepareScramPassword('\u00AD'), '\u00AD');
});

test('DataRow encoding preserves UTF-8, binary, and null fields', () => {
  const textFrame = encodeDataRow(['café', null], 2, []);
  assert.equal(textFrame.toString('ascii', 0, 1), 'D');
  const textReader = new BufferReader(textFrame.subarray(5));
  assert.equal(textReader.readInt16(), 2);
  const textLength = textReader.readInt32();
  assert.equal(textReader.readBytes(textLength).toString('utf8'), 'café');
  assert.equal(textReader.readInt32(), -1);
  textReader.assertDone();

  const binaryValue = Buffer.from([0, 255, 7]);
  const binaryFrame = encodeDataRow([{ text: 'ignored', binary: binaryValue }], 1, [1]);
  const binaryReader = new BufferReader(binaryFrame.subarray(5));
  assert.equal(binaryReader.readInt16(), 1);
  const binaryLength = binaryReader.readInt32();
  assert.deepEqual(binaryReader.readBytes(binaryLength), binaryValue);
  binaryReader.assertDone();
});

test('server batches text rows and preserves oversized and null fields', async () => {
  const values = Array.from({ length: 6_000 }, (_, index) => String(index));
  const oversizedValue = 'é'.repeat(33_000);
  const rows = [...values.map((value) => [value]), [oversizedValue], [null], ['last']];
  const server = createPostgresProtocolServer({
    host: '127.0.0.1',
    port: 0,
    authentication: { mode: 'trust' },
    execute: () => ({ commandTag: 'SELECT ' + String(rows.length), columns, rows }),
  });
  let client;
  try {
    const address = await server.listen();
    client = await PostgresProtocolClient.connect({ host: '127.0.0.1', port: address.port, user: 'demo' });
    const [result] = await client.query('select value');
    assert.equal(result?.rows.length, rows.length);
    assert.equal(result?.rows[0]?.[0], '0');
    assert.equal(result?.rows[5_999]?.[0], '5999');
    assert.equal(result?.rows[6_000]?.[0], oversizedValue);
    assert.equal(result?.rows[6_001]?.[0], null);
    assert.equal(result?.rows[6_002]?.[0], 'last');
  } finally {
    await client?.close().catch(() => undefined);
    await server.close();
  }
});

test('parameterized and prepared queries describe the bound portal and accept inferred parameter types', async () => {
  const observedTypeOids = [];
  const server = createPostgresProtocolServer({
    host: '127.0.0.1',
    port: 0,
    authentication: { mode: 'trust' },
    describe: ({ parameterTypes }) => ({ parameterTypes, columns }),
    execute: ({ input }) => {
      observedTypeOids.push(input.parameters.map(({ typeOid }) => typeOid));
      const value = input.parameters[0]?.value;
      return {
        commandTag: 'SELECT 1',
        columns,
        rows: [[value === null || value === undefined ? null : value.toString('utf8')]],
      };
    },
  });
  let client;
  try {
    const address = await server.listen();
    client = await PostgresProtocolClient.connect({ host: '127.0.0.1', port: address.port, user: 'demo' });

    const [parameterized] = await client.query('select $1::text as value', ['bound']);
    assert.equal(parameterized?.rows[0]?.[0], 'bound');

    const streamedRows = [];
    const streamSummaries = await client.queryStream(
      'select $1::text as value',
      ({ row }) => { streamedRows.push(row[0]); },
      ['streamed'],
    );
    assert.deepEqual(streamedRows, ['streamed']);
    assert.equal(streamSummaries[0]?.commandTag, 'SELECT 1');

    const statement = await client.prepare('select $1::text as value');
    const [prepared] = await statement.execute(['prepared']);
    assert.equal(prepared?.rows[0]?.[0], 'prepared');
    await statement.close();
    assert.deepEqual(observedTypeOids, [[0], [0], [0]]);
  } finally {
    await client?.close().catch(() => undefined);
    await server.close();
  }
});

test('replication end consumes final CopyData, CopyDone, and a result set', async () => {
  const messages = replicationEndMessages();
  const transport = makeReplicationTransport(messages);
  const stream = new PostgresReplicationStream(transport);

  await stream.end();

  assert.equal(transport.copyDoneCount(), 1);
  assert.equal(transport.destroyed(), false);
});

test('breaking a replication loop ends CopyBoth cleanly', async () => {
  const messages = replicationEndMessages();
  const transport = makeReplicationTransport(messages);
  const stream = new PostgresReplicationStream(transport);

  for await (const message of stream) {
    assert.equal(message.kind, 'unknown');
    break;
  }

  assert.equal(transport.copyDoneCount(), 1);
  assert.equal(transport.destroyed(), false);
});

test('notifications arrive while the client is idle', async () => {
  let resolveNotification;
  const notification = new Promise((resolve) => { resolveNotification = resolve; });
  const mock = await startMockPostgres((socket) => {
    setTimeout(() => {
      const body = new BufferWriter().writeUInt32(42).writeCString('events').writeCString('ready').toBuffer();
      socket.write(encodeBackendMessage('A', body));
    }, 10);
  });
  let client;
  try {
    client = await PostgresProtocolClient.connect({
      host: '127.0.0.1',
      port: mock.port,
      user: 'demo',
      onNotification: resolveNotification,
    });
    assert.deepEqual(await withTimeout(notification, 1_000), {
      processId: 42,
      channel: 'events',
      payload: 'ready',
    });
  } finally {
    await client?.close().catch(() => undefined);
    await mock.close();
  }
});

test('idle client notices a server-side close', async () => {
  const mock = await startMockPostgres((socket) => setTimeout(() => socket.end(), 10));
  let client;
  try {
    client = await PostgresProtocolClient.connect({ host: '127.0.0.1', port: mock.port, user: 'demo' });
    await waitUntil(() => !client.isConnected, 1_000);
    assert.equal(client.isConnected, false);
  } finally {
    await client?.close().catch(() => undefined);
    await mock.close();
  }
});

test('the pool replaces a server-closed idle connection', async () => {
  let connectionCount = 0;
  const mock = await startMockPostgres((socket) => {
    connectionCount += 1;
    if (connectionCount === 1) {
      setTimeout(() => socket.end(), 10);
    }
  });
  const pool = new PostgresProtocolPool({ host: '127.0.0.1', port: mock.port, user: 'demo', max: 1 });
  try {
    const first = await pool.connect();
    first.release();
    await waitUntil(() => !first.isConnected, 1_000);

    const second = await pool.connect();
    assert.equal(connectionCount, 2);
    assert.equal(second.isConnected, true);
    second.release();
  } finally {
    await pool.end();
    await mock.close();
  }
});

test('a streaming callback failure closes the connection', async () => {
  const server = createPostgresProtocolServer({
    host: '127.0.0.1',
    port: 0,
    authentication: { mode: 'trust' },
    execute: () => ({ commandTag: 'SELECT 2', columns, rows: [['one'], ['two']] }),
  });
  let client;
  try {
    const address = await server.listen();
    client = await PostgresProtocolClient.connect({ host: '127.0.0.1', port: address.port, user: 'demo' });
    await assert.rejects(
      client.queryStream('select value', () => { throw new Error('consumer stopped'); }),
      /consumer stopped/,
    );
    assert.equal(client.isConnected, false);
  } finally {
    await client?.close().catch(() => undefined);
    await server.close();
  }
});

test('unknown SCRAM users receive username-specific mock salts', async () => {
  const server = createPostgresProtocolServer({
    host: '127.0.0.1',
    port: 0,
    maxConnections: 0,
    authenticationTimeoutMs: 0,
    authentication: { mode: 'scram-sha-256', getVerifier: () => null },
    execute: () => ({ commandTag: 'OK' }),
  });
  try {
    const address = await server.listen();
    const firstSalt = await readUnknownUserScramSalt(address.port, 'unknown-one');
    const secondSalt = await readUnknownUserScramSalt(address.port, 'unknown-two');
    assert.notEqual(firstSalt, secondSalt);
  } finally {
    await server.close();
  }
});

test('unauthenticated SCRAM messages are capped at 64 KB', async () => {
  const server = createPostgresProtocolServer({
    host: '127.0.0.1',
    port: 0,
    maxConnections: 0,
    authenticationTimeoutMs: 0,
    authentication: { mode: 'scram-sha-256', getVerifier: () => null },
    execute: () => ({ commandTag: 'OK' }),
  });
  let socket;
  try {
    const address = await server.listen();
    socket = createConnection({ host: '127.0.0.1', port: address.port });
    socket.on('error', () => undefined);
    await new Promise((resolve, reject) => {
      socket.once('connect', resolve);
      socket.once('error', reject);
    });
    const frames = new BackendFrameReader(socket);
    socket.write(makeStartupPacket('demo', 'UTF8'));
    const sasl = await withTimeout(frames.read(), 1_000);
    assert.equal(sasl.type, 'R');
    assert.equal(sasl.body.readInt32BE(0), 10);

    const closed = new Promise((resolve) => socket.once('close', resolve));
    socket.write(encodeBackendMessage('p', Buffer.alloc(64 * 1024 + 1)));
    await withTimeout(closed, 1_000);
  } finally {
    socket?.destroy();
    await server.close();
  }
});

test('server accepts PostgreSQL UTF-8 client encoding aliases', async () => {
  const server = createPostgresProtocolServer({
    host: '127.0.0.1',
    port: 0,
    maxConnections: 0,
    authenticationTimeoutMs: 0,
    authentication: { mode: 'trust' },
    execute: () => ({ commandTag: 'OK' }),
  });
  const sockets = [];
  try {
    const address = await server.listen();
    for (const encoding of ['UTF-8', 'unicode']) {
      const socket = createConnection({ host: '127.0.0.1', port: address.port });
      sockets.push(socket);
      socket.on('error', () => undefined);
      await new Promise((resolve, reject) => {
        socket.once('connect', resolve);
        socket.once('error', reject);
      });
      const frames = new BackendFrameReader(socket);
      socket.write(makeStartupPacket('demo', encoding));
      let ready = false;
      while (!ready) {
        const frame = await withTimeout(frames.read(), 1_000);
        assert.notEqual(frame.type, 'E');
        ready = frame.type === 'Z';
      }
      socket.destroy();
    }
  } finally {
    for (const socket of sockets) {
      socket.destroy();
    }
    await server.close();
  }
});

test('startup packets are capped at PostgreSQL size and authentication has a deadline', async () => {
  const server = createPostgresProtocolServer({
    host: '127.0.0.1',
    port: 0,
    maxConnections: 0,
    authenticationTimeoutMs: 40,
    authentication: { mode: 'trust' },
    execute: () => ({ commandTag: 'OK' }),
  });
  try {
    const address = await server.listen();
    const slowClient = await openSocket(address.port);
    await withTimeout(slowClient.closed, 1_000);

    const oversizedClient = await openSocket(address.port);
    const header = Buffer.alloc(4);
    header.writeInt32BE(10_001, 0);
    oversizedClient.socket.write(header);
    await withTimeout(oversizedClient.closed, 1_000);
  } finally {
    await server.close();
  }
});

test('server enforces the configured connection cap', async () => {
  const server = createPostgresProtocolServer({
    host: '127.0.0.1',
    port: 0,
    maxConnections: 1,
    authenticationTimeoutMs: 0,
    authentication: { mode: 'trust' },
    execute: () => ({ commandTag: 'OK' }),
  });
  try {
    const address = await server.listen();
    const first = await openSocket(address.port);
    await new Promise((resolve) => setTimeout(resolve, 10));
    const second = await openSocket(address.port);
    await withTimeout(second.closed, 1_000);
    assert.equal(second.socket.destroyed, true);
    first.socket.destroy();
  } finally {
    await server.close();
  }
});

test('format-count errors keep the server connection recoverable', async () => {
  const server = createPostgresProtocolServer({
    host: '127.0.0.1',
    port: 0,
    authentication: { mode: 'trust' },
    describe: () => ({ parameterTypes: [], columns }),
    execute: () => ({ commandTag: 'SELECT 0' }),
  });
  let socket;
  try {
    const address = await server.listen();
    socket = createConnection({ host: '127.0.0.1', port: address.port });
    socket.on('error', () => undefined);
    await new Promise((resolve, reject) => {
      socket.once('connect', resolve);
      socket.once('error', reject);
    });
    const frames = new BackendFrameReader(socket);
    socket.write(makeStartupPacket('demo', 'UTF8'));
    let ready = false;
    while (!ready) {
      const frame = await withTimeout(frames.read(), 1_000);
      assert.notEqual(frame.type, 'E');
      ready = frame.type === 'Z';
    }

    const parse = encodeBackendMessage('P', new BufferWriter()
      .writeCString('')
      .writeCString('select value')
      .writeInt16(0)
      .toBuffer());
    const bind = encodeBackendMessage('B', new BufferWriter()
      .writeCString('')
      .writeCString('')
      .writeInt16(0)
      .writeInt16(0)
      .writeInt16(2)
      .writeInt16(0)
      .writeInt16(0)
      .toBuffer());
    socket.write(Buffer.concat([parse, bind, encodeBackendMessage('S')]));
    const extendedResponses = [];
    for (;;) {
      const frame = await withTimeout(frames.read(), 1_000);
      extendedResponses.push(frame);
      if (frame.type === 'Z') {
        break;
      }
    }
    const errorFrame = extendedResponses.find(({ type }) => type === 'E');
    assert.ok(errorFrame);
    const error = decodeErrorResponse(errorFrame.body);
    assert.equal(error.code, '08P01');
    assert.equal(error.severity, 'ERROR');

    socket.write(encodeBackendMessage('Q', new BufferWriter().writeCString('select 1').toBuffer()));
    const simpleResponses = [];
    for (;;) {
      const frame = await withTimeout(frames.read(), 1_000);
      simpleResponses.push(frame);
      if (frame.type === 'Z') {
        break;
      }
    }
    assert.ok(simpleResponses.some(({ type }) => type === 'C'));
  } finally {
    socket?.destroy();
    await server.close();
  }
});

function replicationEndMessages() {
  const rowDescription = new BufferWriter()
    .writeInt16(1)
    .writeCString('value')
    .writeUInt32(0)
    .writeInt16(0)
    .writeUInt32(25)
    .writeInt16(-1)
    .writeInt32(-1)
    .writeInt16(0)
    .toBuffer();
  const dataRow = new BufferWriter().writeInt16(1).writeInt32(1).writeBytes(Buffer.from('1')).toBuffer();
  return [
    { type: 'd', body: Buffer.from([0x78, 1]) },
    { type: 'c', body: Buffer.alloc(0) },
    { type: 'T', body: rowDescription },
    { type: 'D', body: dataRow },
    { type: 'C', body: new BufferWriter().writeCString('SELECT 1').toBuffer() },
    { type: 'Z', body: Buffer.from('I') },
  ];
}

function makeReplicationTransport(messages) {
  let copyDoneCount = 0;
  let wasDestroyed = false;
  return {
    readMessage: async () => {
      const message = messages.shift();
      if (message === undefined) {
        throw new Error('No replication message remains');
      }
      return message;
    },
    sendCopyData: async () => undefined,
    sendCopyDone: async () => { copyDoneCount += 1; },
    onParameterStatus: () => undefined,
    onBackendKey: () => undefined,
    onReadyStatus: () => undefined,
    onNotification: () => undefined,
    cancel: async () => undefined,
    destroy: () => { wasDestroyed = true; },
    copyDoneCount: () => copyDoneCount,
    destroyed: () => wasDestroyed,
  };
}

async function startMockPostgres(afterStartup) {
  const sockets = new Set();
  const server = createServer((socket) => {
    sockets.add(socket);
    socket.once('close', () => sockets.delete(socket));
    let buffered = Buffer.alloc(0);
    const onData = (chunk) => {
      buffered = Buffer.concat([buffered, chunk]);
      if (buffered.length < 4) {
        return;
      }
      const startupLength = buffered.readUInt32BE(0);
      if (startupLength < 8 || buffered.length < startupLength) {
        return;
      }
      socket.off('data', onData);
      const authenticationOk = encodeBackendMessage('R', new BufferWriter().writeInt32(0).toBuffer());
      const backendKey = encodeBackendMessage('K', new BufferWriter().writeUInt32(123).writeUInt32(456).toBuffer());
      const ready = encodeBackendMessage('Z', Buffer.from('I'));
      socket.write(Buffer.concat([authenticationOk, backendKey, ready]));
      afterStartup(socket);
    };
    socket.on('data', onData);
  });
  const port = await new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(0, '127.0.0.1', () => {
      server.off('error', reject);
      resolve(server.address().port);
    });
  });
  return {
    port,
    close: async () => {
      for (const socket of sockets) {
        socket.destroy();
      }
      await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
    },
  };
}

async function readUnknownUserScramSalt(port, username) {
  const socket = createConnection({ host: '127.0.0.1', port });
  socket.on('error', () => undefined);
  await new Promise((resolve, reject) => {
    socket.once('connect', resolve);
    socket.once('error', reject);
  });
  const frames = new BackendFrameReader(socket);
  socket.write(makeStartupPacket(username, 'UTF8'));

  const authentication = await withTimeout(frames.read(), 1_000);
  assert.equal(authentication.type, 'R');
  assert.equal(authentication.body.readInt32BE(0), 10);
  const nonce = 'client-' + username;
  const initialResponse = Buffer.from('n,,n=' + username + ',r=' + nonce, 'utf8');
  const saslInitial = new BufferWriter()
    .writeCString('SCRAM-SHA-256')
    .writeInt32(initialResponse.length)
    .writeBytes(initialResponse)
    .toBuffer();
  socket.write(encodeBackendMessage('p', saslInitial));

  const challenge = await withTimeout(frames.read(), 1_000);
  assert.equal(challenge.type, 'R');
  assert.equal(challenge.body.readInt32BE(0), 11);
  const serverFirst = challenge.body.subarray(4).toString('utf8');
  const salt = serverFirst.split(',').find((attribute) => attribute.startsWith('s='));
  assert.ok(salt);

  const closed = new Promise((resolve) => socket.once('close', resolve));
  socket.destroy();
  await withTimeout(closed, 1_000);
  return salt.slice(2);
}

class BackendFrameReader {
  buffer = Buffer.alloc(0);
  waiters = [];

  constructor(socket) {
    this.socket = socket;
    socket.on('data', (chunk) => {
      this.buffer = Buffer.concat([this.buffer, chunk]);
      this.flush();
    });
  }

  read() {
    const frame = this.take();
    if (frame !== undefined) {
      return Promise.resolve(frame);
    }
    return new Promise((resolve) => this.waiters.push(resolve));
  }

  flush() {
    while (this.waiters.length > 0) {
      const frame = this.take();
      if (frame === undefined) {
        return;
      }
      this.waiters.shift()(frame);
    }
  }

  take() {
    if (this.buffer.length < 5) {
      return undefined;
    }
    const length = this.buffer.readUInt32BE(1);
    const frameLength = length + 1;
    if (length < 4 || this.buffer.length < frameLength) {
      return undefined;
    }
    const frame = {
      type: this.buffer.toString('ascii', 0, 1),
      body: this.buffer.subarray(5, frameLength),
    };
    this.buffer = this.buffer.subarray(frameLength);
    return frame;
  }
}

function makeStartupPacket(username, encoding) {
  const body = new BufferWriter()
    .writeUInt32(0x00030000)
    .writeCString('user').writeCString(username)
    .writeCString('database').writeCString(username)
    .writeCString('client_encoding').writeCString(encoding)
    .writeCString('')
    .toBuffer();
  return new BufferWriter().writeInt32(body.length + 4).writeBytes(body).toBuffer();
}

async function openSocket(port) {
  const socket = createConnection({ host: '127.0.0.1', port });
  socket.on('error', () => undefined);
  socket.on('data', () => undefined);
  const closed = new Promise((resolve) => socket.once('close', resolve));
  await new Promise((resolve, reject) => {
    socket.once('connect', resolve);
    socket.once('error', reject);
  });
  return { socket, closed };
}

async function waitUntil(predicate, timeoutMs) {
  const deadline = Date.now() + timeoutMs;
  while (!predicate()) {
    if (Date.now() >= deadline) {
      throw new Error('Timed out waiting for the condition');
    }
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
}

function withTimeout(promise, timeoutMs) {
  return new Promise((resolve, reject) => {
    const timeout = setTimeout(() => reject(new Error('Timed out waiting for the socket')), timeoutMs);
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

test('pool disposal returns each lease once and permits reuse after a failed query', async () => {
  for (const value of [-1, 0.5, NaN, Infinity, 2 ** 31]) {
    assert.throws(() => new PostgresProtocolPool({ idleTimeoutMs: value }), RangeError);
    assert.throws(() => new PostgresProtocolPool({ acquireTimeoutMs: value }), RangeError);
  }
  const server = createPostgresProtocolServer({
    host: '127.0.0.1', port: 0, authentication: { mode: 'trust' },
    execute: ({ input }) => {
      if (input.query === 'fail') throw new PostgresError('test failure', { code: '22000' });
      return { commandTag: 'SELECT 1', columns, rows: [['ok']] };
    },
  });
  const { port } = await server.listen();
  const pool = new PostgresProtocolPool({ host: '127.0.0.1', port, user: 'test', max: 1, acquireTimeoutMs: 2000 });
  try {
    const lease = await pool.connect();
    try {
      await assert.rejects(lease.query('fail'), /test failure/);
    } finally {
      await lease[Symbol.asyncDispose]();
    }
    const next = await pool.connect();
    try {
      assert.equal((await next.query('SELECT 1'))[0].rows[0][0], 'ok');
    } finally {
      next.release();
      await next[Symbol.asyncDispose]();
    }
    assert.equal(pool.busyCount, 0);
  } finally {
    await pool[Symbol.asyncDispose]();
    await pool.end();
    await server.close();
  }
});

test('concurrent shutdown drains a failing query and rejects waiting leases', { timeout: 5000 }, async () => {
  const started = Promise.withResolvers();
  const finish = Promise.withResolvers();
  const server = createPostgresProtocolServer({
    host: '127.0.0.1', port: 0, authentication: { mode: 'trust' },
    execute: async () => {
      started.resolve();
      await finish.promise;
      throw new PostgresError('statement failed', { code: '22000' });
    },
  });
  const { port } = await server.listen();
  const pool = new PostgresProtocolPool({ host: '127.0.0.1', port, user: 'test', max: 1 });
  try {
    const query = assert.rejects(pool.query('fail'), { code: '22000' });
    await started.promise;
    const waiting = assert.rejects(pool.connect(), { code: '08003' });
    const closing = pool.end();
    assert.equal(pool[Symbol.asyncDispose](), closing);
    await waiting;
    assert.equal(pool.busyCount, 1);
    finish.resolve();
    await Promise.all([query, closing]);
    assert.equal(pool.busyCount, 0);
    await assert.rejects(pool.connect(), { code: '08003' });
  } finally {
    finish.resolve();
    await pool.end();
    await server.close();
  }
});
