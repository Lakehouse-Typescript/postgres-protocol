import assert from 'node:assert/strict';
import { once } from 'node:events';
import { createConnection } from 'node:net';
import { test } from 'node:test';
import { createPostgresProtocolServer, PgOutputDecoder, PostgresError, PostgresProtocolClient, PostgresReplicationStream } from '../dist/index.js';
import { BufferWriter, encodeBackendMessage, SocketReader } from '../dist/protocol/index.js';

test('protocol negotiation exposes the selected version and unsupported options', { timeout: 5000 }, async () => {
  for (const version of ['3.0', '3.2']) {
    const server = createPostgresProtocolServer({
      host: '127.0.0.1', port: 0, protocolVersion: version,
      authentication: { mode: 'trust' }, execute: () => ({ commandTag: 'OK' }),
    });
    let client;
    try {
      const address = await server.listen();
      client = await PostgresProtocolClient.connect({
        host: '127.0.0.1', port: address.port, user: 'demo', protocolVersion: '3.2',
        startupParameters: { '_pq_.example': 'on' },
      });
      assert.equal(client.protocolVersion, version);
      assert.deepEqual(client.unsupportedProtocolOptions, ['_pq_.example']);
      assert.equal((await client.query('select 1'))[0].commandTag, 'OK');
    } finally {
      await client?.close();
      await server.close();
    }
  }
});

test('COPY streams in both directions and recovers from input failures', { timeout: 5000 }, async () => {
  const chunks = [];
  const aborts = [];
  const server = createPostgresProtocolServer({
    host: '127.0.0.1', port: 0, authentication: { mode: 'trust' },
    execute: ({ input }) => {
      if (input.query === 'copy in') {
        return {
          copy: 'in', columnFormats: [0],
          write: (chunk) => { chunks.push(chunk.toString()); },
          finish: () => 'COPY 2',
          abort: (error) => { aborts.push(error); },
        };
      }
      if (input.query === 'copy fail') {
        return {
          copy: 'in', write: () => { throw new PostgresError('import failed', { code: '22000' }); },
          finish: () => 'COPY 0', abort: (error) => { aborts.push(error); },
        };
      }
      if (input.query === 'copy out') {
        return { copy: 'out', columnFormats: [0], source: [Buffer.from('one\n'), Buffer.from('two\n')], commandTag: 'COPY 2' };
      }
      return { commandTag: 'OK' };
    },
  });
  let client;
  try {
    const address = await server.listen();
    client = await PostgresProtocolClient.connect({ host: '127.0.0.1', port: address.port, user: 'demo' });
    const imported = await client.copyFrom('copy in', [Buffer.from('one\n'), Buffer.from('two\n')]);
    assert.equal(imported.rowCount, 2);
    assert.deepEqual(chunks, ['one\n', 'two\n']);
    const output = [];
    assert.equal((await client.copyTo('copy out', (chunk) => { output.push(chunk); })).rowCount, 2);
    assert.equal(Buffer.concat(output).toString(), 'one\ntwo\n');

    let sourceClosed = false;
    let reads = 0;
    const source = {
      [Symbol.asyncIterator]() { return this; },
      next() {
        reads += 1;
        return reads === 1 ? Promise.resolve({ value: Buffer.from('bad'), done: false }) : new Promise(() => {});
      },
      return() { sourceClosed = true; return Promise.resolve({ done: true }); },
    };
    await assert.rejects(client.copyFrom('copy fail', source), { code: '22000' });
    assert.equal(sourceClosed, true);
    assert.equal(aborts.length, 1);
    assert.equal((await client.query('after failure'))[0].commandTag, 'OK');

    async function* brokenSource() {
      yield Buffer.from('partial');
      throw new Error('source failed');
    }
    await assert.rejects(client.copyFrom('copy in', brokenSource()), /source failed/);
    assert.equal(aborts.length, 2);
    assert.equal((await client.query('after source failure'))[0].commandTag, 'OK');
  } finally {
    await client?.close();
    await server.close();
  }
});

test('COPY cancellation releases the pending server read and permits reuse', { timeout: 5000 }, async () => {
  let wrote;
  const firstWrite = new Promise((resolve) => { wrote = resolve; });
  let aborted = false;
  const server = createPostgresProtocolServer({
    host: '127.0.0.1', port: 0, authentication: { mode: 'trust' },
    execute: ({ input }) => input.query === 'copy in' ? {
      copy: 'in', write: () => wrote(), finish: () => 'COPY 1', abort: () => { aborted = true; },
    } : { commandTag: 'OK' },
  });
  let client;
  try {
    const address = await server.listen();
    client = await PostgresProtocolClient.connect({ host: '127.0.0.1', port: address.port, user: 'demo' });
    const source = {
      count: 0,
      [Symbol.asyncIterator]() { return this; },
      next() { return ++this.count === 1 ? Promise.resolve({ value: Buffer.from('x'), done: false }) : new Promise(() => {}); },
      return() { return Promise.resolve({ done: true }); },
    };
    const copy = client.copyFrom('copy in', source);
    const rejected = assert.rejects(copy, { code: '57014' });
    await firstWrite;
    await client.cancel();
    await rejected;
    assert.equal(aborted, true);
    assert.equal((await client.query('after cancellation'))[0].commandTag, 'OK');
  } finally {
    await client?.close();
    await server.close();
  }
});

test('extended query handles close, unnamed statements and empty queries', { timeout: 5000 }, async () => {
  let executions = 0;
  const server = createPostgresProtocolServer({
    host: '127.0.0.1', port: 0, authentication: { mode: 'trust' },
    describe: () => ({ parameterTypes: [] }),
    execute: () => { executions += 1; return { commandTag: 'OK' }; },
  });
  let socket;
  try {
    const address = await server.listen();
    socket = createConnection({ host: '127.0.0.1', port: address.port });
    await once(socket, 'connect');
    const reader = new SocketReader(socket, 1024 * 1024);
    const startup = new BufferWriter().writeUInt32(0x30000).writeCString('user').writeCString('demo').writeCString('').toBuffer();
    socket.write(new BufferWriter().writeInt32(startup.length + 4).writeBytes(startup).toBuffer());
    await readThroughReady(reader);
    const parse = (name, query) => encodeBackendMessage('P', new BufferWriter().writeCString(name).writeCString(query).writeUInt16(0).toBuffer());
    const bind = (portal, statement) => encodeBackendMessage('B', new BufferWriter().writeCString(portal).writeCString(statement).writeUInt16(0).writeUInt16(0).writeUInt16(0).toBuffer());
    const target = (type, kind, name) => encodeBackendMessage(type, new BufferWriter().writeBytes(Buffer.from(kind)).writeCString(name).toBuffer());
    const sync = encodeBackendMessage('S');
    socket.write(Buffer.concat([parse('named', 'select 1'), bind('portal', 'named'), target('C', 'S', 'named'), target('D', 'P', 'portal'), sync]));
    const closed = await readThroughReady(reader);
    assert.deepEqual(closed.map(({ type }) => type), ['1', '2', '3', 'E', 'Z']);
    socket.write(Buffer.concat([target('C', 'S', 'missing'), target('C', 'P', 'missing'), sync]));
    assert.deepEqual((await readThroughReady(reader)).map(({ type }) => type), ['3', '3', 'Z']);
    socket.write(Buffer.concat([parse('', '  '), bind('', ''), target('D', 'P', ''), encodeBackendMessage('E', new BufferWriter().writeCString('').writeInt32(0).toBuffer()), sync]));
    assert.deepEqual((await readThroughReady(reader)).map(({ type }) => type), ['1', '2', 'n', 'I', 'Z']);
    socket.write(Buffer.concat([parse('', 'select 1'), sync]));
    await readThroughReady(reader);
    socket.write(encodeBackendMessage('Q', new BufferWriter().writeCString('select 2').toBuffer()));
    await readThroughReady(reader);
    socket.write(Buffer.concat([bind('', ''), sync]));
    assert.deepEqual((await readThroughReady(reader)).map(({ type }) => type), ['E', 'Z']);
    assert.equal(executions, 1);
    reader.detach();
  } finally {
    socket?.destroy();
    await server.close();
  }
});

test('extended queries accept unsigned parameter counts', { timeout: 10000 }, async () => {
  const count = 32768;
  const server = createPostgresProtocolServer({
    host: '127.0.0.1', port: 0, authentication: { mode: 'trust' },
    describe: ({ parameterTypes }) => ({ parameterTypes }),
    execute: ({ input }) => ({ commandTag: 'COPY ' + String(input.parameters.length) }),
  });
  let client;
  try {
    const address = await server.listen();
    client = await PostgresProtocolClient.connect({ host: '127.0.0.1', port: address.port, user: 'demo' });
    const parameters = Array(count).fill({ value: Buffer.from('x'), format: 0, typeOid: 25 });
    assert.equal((await client.query('parameters', parameters))[0].rowCount, count);
    await assert.rejects(client.query('parameters', Array(65536).fill(null)), { code: '54000' });
  } finally {
    await client?.close();
    await server.close();
  }
});

test('pgoutput associates streamed changes with their subtransaction', () => {
  const decoder = new PgOutputDecoder({ protocolVersion: 2, streaming: true });
  const start = new BufferWriter().writeBytes(Buffer.from('S')).writeUInt32(10).writeBytes(Buffer.from([1])).toBuffer();
  const relation = new BufferWriter().writeBytes(Buffer.from('R')).writeUInt32(11).writeUInt32(42)
    .writeCString('public').writeCString('items').writeBytes(Buffer.from('d')).writeUInt16(1)
    .writeBytes(Buffer.from([1])).writeCString('id').writeUInt32(23).writeInt32(-1).toBuffer();
  const insert = new BufferWriter().writeBytes(Buffer.from('I')).writeUInt32(11).writeUInt32(42)
    .writeBytes(Buffer.from('N')).writeUInt16(1).writeBytes(Buffer.from('t')).writeInt32(1).writeBytes(Buffer.from('1')).toBuffer();
  const stop = Buffer.from('E');
  const messages = decoder.decodeAll(Buffer.concat([start, relation, insert, stop]));
  assert.deepEqual(messages.map(({ kind }) => kind), ['streamStart', 'relation', 'insert', 'streamStop']);
  assert.equal(messages[1].xid, 11);
  assert.equal(messages[2].xid, 11);
});

test('replication shutdown accepts a final keepalive after CopyDone', async () => {
  const keepalive = Buffer.alloc(18);
  keepalive[0] = 'k'.charCodeAt(0);
  const messages = [
    { type: 'c', body: Buffer.alloc(0) },
    { type: 'd', body: keepalive },
    { type: 'C', body: Buffer.from('START_REPLICATION\0') },
    { type: 'Z', body: Buffer.from('I') },
  ];
  let ready = false;
  const stream = new PostgresReplicationStream({
    readMessage: async () => messages.shift(),
    sendCopyDone: async () => {},
    onReadyStatus: () => { ready = true; },
    destroy: () => { throw new Error('Connection was destroyed'); },
  });
  await stream.end();
  assert.equal(ready, true);
});

async function readThroughReady(reader) {
  const messages = [];
  for (;;) {
    const header = await reader.readExactly(5);
    const type = header.toString('ascii', 0, 1);
    const length = header.readUInt32BE(1);
    assert.ok(length >= 4);
    const body = await reader.readExactly(length - 4);
    messages.push({ type, body });
    if (type === 'Z') return messages;
  }
}

test('function calls return values and recover after errors', { timeout: 5000 }, async () => {
  const calls = [];
  const server = createPostgresProtocolServer({
    host: '127.0.0.1', port: 0, authentication: { mode: 'trust' },
    execute: () => ({ commandTag: 'OK' }),
    executeFunction: ({ input }) => {
      calls.push(input);
      if (input.functionOid === 2) throw new PostgresError('Function failed', { code: '22000' });
      return input.parameters[0]?.value ?? null;
    },
  });
  let client;
  try {
    const address = await server.listen();
    client = await PostgresProtocolClient.connect({ host: '127.0.0.1', port: address.port, user: 'demo' });
    const value = Buffer.from('hello');
    assert.deepEqual(await client.callFunction(1, [{ value, format: 0 }], 0), value);
    assert.equal(await client.callFunction(1, [{ value: null, format: 1 }]), null);
    await assert.rejects(client.callFunction(2), { code: '22000' });
    assert.equal((await client.query('after function error'))[0].commandTag, 'OK');
    assert.equal(calls[0].resultFormat, 0);
    assert.equal(calls[0].parameters[0].format, 0);
  } finally {
    await client?.close();
    await server.close();
  }
});

test('function calls without a handler return ReadyForQuery', { timeout: 5000 }, async () => {
  const server = createPostgresProtocolServer({
    host: '127.0.0.1', port: 0, authentication: { mode: 'trust' },
    execute: () => ({ commandTag: 'OK' }),
  });
  let client;
  try {
    const address = await server.listen();
    client = await PostgresProtocolClient.connect({ host: '127.0.0.1', port: address.port, user: 'demo' });
    await assert.rejects(client.callFunction(1), { code: '0A000' });
    assert.equal((await client.query('after function error'))[0].commandTag, 'OK');
  } finally {
    await client?.close();
    await server.close();
  }
});

test('bidirectional COPY supports either side ending replication', { timeout: 5000 }, async () => {
  const received = [];
  const keepalive = Buffer.alloc(18);
  keepalive[0] = 'k'.charCodeAt(0);
  const server = createPostgresProtocolServer({
    host: '127.0.0.1', port: 0, authentication: { mode: 'trust' },
    execute: ({ input }) => input.query.startsWith('START_REPLICATION') ? {
      copy: 'both',
      run: async (channel) => {
        await channel.write(keepalive);
        if (input.query.endsWith('/00000000')) {
          for (;;) {
            const data = await channel.read();
            if (data === null) break;
            received.push(data);
          }
        }
        return 'START_REPLICATION';
      },
    } : { commandTag: 'OK' },
  });
  let client;
  try {
    const address = await server.listen();
    client = await PostgresProtocolClient.connect({
      host: '127.0.0.1', port: address.port, user: 'demo', replication: 'physical',
    });
    const first = await client.startPhysicalReplication({ startLsn: '0/0' });
    assert.equal((await first.next()).value.kind, 'keepalive');
    await first.sendStandbyStatusUpdate({ writeLsn: '0/0', flushLsn: '0/0', applyLsn: '0/0' });
    await first.end();
    assert.equal(received[0][0], 'r'.charCodeAt(0));
    const second = await client.startPhysicalReplication({ startLsn: '0/1' });
    assert.equal((await second.next()).value.kind, 'keepalive');
    assert.equal((await second.next()).done, true);
    assert.equal((await client.query('after replication'))[0].commandTag, 'OK');
  } finally {
    await client?.close();
    await server.close();
  }
});

test('server sends notices and notifications during startup and while idle', { timeout: 5000 }, async () => {
  let context;
  const notifications = [];
  const notices = [];
  let receivedIdle;
  const idle = new Promise((resolve) => { receivedIdle = resolve; });
  const server = createPostgresProtocolServer({
    host: '127.0.0.1', port: 0, authentication: { mode: 'trust' },
    onConnect: async (session) => {
      context = session;
      await session.sendNotification('events', 'startup', 42);
      await session.sendNotice('welcome', { detail: 'session ready' });
    },
    execute: () => ({ commandTag: 'OK' }),
  });
  let client;
  try {
    const address = await server.listen();
    client = await PostgresProtocolClient.connect({
      host: '127.0.0.1', port: address.port, user: 'demo',
      onNotification: (notification) => {
        notifications.push(notification);
        if (notification.payload === 'idle') receivedIdle();
      },
      onNotice: (notice) => { notices.push(notice); },
    });
    await context.sendNotification('events', 'idle', 43);
    await idle;
    assert.deepEqual(notifications, [
      { processId: 42, channel: 'events', payload: 'startup' },
      { processId: 43, channel: 'events', payload: 'idle' },
    ]);
    assert.equal(notices[0].severity, 'NOTICE');
    assert.equal(notices[0].code, '00000');
    assert.equal(notices[0].detail, 'session ready');
    assert.equal((await client.query('after notification'))[0].commandTag, 'OK');
  } finally {
    await client?.close();
    await server.close();
  }
});
