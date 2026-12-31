import assert from 'node:assert/strict';
import { once } from 'node:events';
import { createConnection, createServer } from 'node:net';
import { PassThrough } from 'node:stream';
import { test } from 'node:test';
import { createPostgresProtocolServer, PostgresError, PostgresProtocolClient } from '../dist/index.js';
import { BufferReader, BufferWriter, decodeErrorResponse, encodeBackendMessage, encodeErrorResponse, SocketReader } from '../dist/protocol/index.js';

const listen = async (server) => (await server.listen()).port;
const serverWith = (options) => createPostgresProtocolServer({
  host: '127.0.0.1', port: 0, authentication: { mode: 'trust' },
  execute: () => ({ commandTag: 'OK' }), ...options,
});
const connect = (port, options = {}) => PostgresProtocolClient.connect({
  host: '127.0.0.1', port, user: 'demo', ...options,
});
const deferred = () => {
  let resolve;
  const promise = new Promise((done) => { resolve = done; });
  return { promise, resolve };
};

async function rawConnection(port, encoding = 'UTF8') {
  const socket = createConnection({ host: '127.0.0.1', port });
  await once(socket, 'connect');
  const reader = new SocketReader(socket, 1024 * 1024);
  const frame = async () => {
    const header = await reader.readExactly(5);
    return { type: header.toString('ascii', 0, 1), body: await reader.readExactly(header.readUInt32BE(1) - 4) };
  };
  const throughReady = async () => {
    const messages = [];
    for (;;) {
      const message = await frame();
      messages.push(message);
      if (message.type === 'Z') return messages;
    }
  };
  const startup = new BufferWriter().writeUInt32(0x30000).writeCString('user').writeCString('demo')
    .writeCString('client_encoding').writeCString(encoding).writeCString('').toBuffer();
  socket.write(new BufferWriter().writeInt32(startup.length + 4).writeBytes(startup).toBuffer());
  return { socket, reader, frame, throughReady };
}

const query = (text) => encodeBackendMessage('Q', new BufferWriter().writeCString(text).toBuffer());
const parse = (name, text) => encodeBackendMessage('P', new BufferWriter().writeCString(name).writeCString(text).writeUInt16(0).toBuffer());
const bind = (portal, statement) => encodeBackendMessage('B', new BufferWriter().writeCString(portal).writeCString(statement).writeUInt16(0).writeUInt16(0).writeUInt16(0).toBuffer());
const describe = (portal) => encodeBackendMessage('D', new BufferWriter().writeBytes(Buffer.from('P')).writeCString(portal).toBuffer());
const execute = (portal) => encodeBackendMessage('E', new BufferWriter().writeCString(portal).writeInt32(0).toBuffer());
const sync = encodeBackendMessage('S');

test('query errors preserve explicit SQLSTATE and hide unexpected details', { timeout: 5000 }, async () => {
  const reported = [];
  const server = serverWith({
    execute: ({ input }) => {
      if (input.query === 'unsupported') {
        throw new PostgresError('This query is not supported', { code: '0A000' });
      }
      if (input.query === 'private failure') throw new Error('private database detail');
      return { commandTag: 'OK' };
    },
    onError: (error) => reported.push(error.message),
  });
  let client;
  try {
    client = await connect(await listen(server));
    await assert.rejects(client.query('unsupported'), {
      code: '0A000', message: 'This query is not supported',
    });
    assert.equal((await client.query('select 1'))[0].commandTag, 'OK');

    await assert.rejects(client.query('private failure', []), {
      code: 'XX000', message: 'Internal server error',
    });
    assert.equal((await client.query('select 1'))[0].commandTag, 'OK');
    assert.ok(reported.includes('private database detail'));
  } finally {
    await client?.close();
    await server.close();
  }
});

test('invalid simple-query encoding returns ReadyForQuery and allows reuse', { timeout: 5000 }, async () => {
  const server = serverWith();
  let raw;
  try {
    raw = await rawConnection(await listen(server), 'SJIS');
    await raw.throughReady();
    raw.socket.write(encodeBackendMessage('Q', Buffer.from([0x81, 0])));
    const messages = await raw.throughReady();
    assert.deepEqual(messages.map((message) => message.type), ['E', 'Z']);
    assert.equal(decodeErrorResponse(messages[0].body).code, '22021');
    raw.socket.write(query('select 1'));
    assert.deepEqual((await raw.throughReady()).map((message) => message.type), ['C', 'Z']);
  } finally {
    raw?.reader.detach();
    raw?.socket.destroy();
    await server.close();
  }
});

test('simple queries preserve named portals from unnamed statements in a transaction', { timeout: 5000 }, async () => {
  const server = serverWith({
    describe: () => ({ parameterTypes: [], columns: [{ name: '漢' }] }),
    execute: ({ input }) => input.query === 'begin' || input.query === 'simple'
      ? { commandTag: 'OK', transactionStatus: 'T' }
      : { columns: [{ name: '漢' }], rows: [['value']], commandTag: 'SELECT 1' },
  });
  let raw;
  try {
    raw = await rawConnection(await listen(server), 'SQL_ASCII');
    await raw.throughReady();
    raw.socket.write(query('begin'));
    await raw.throughReady();
    raw.socket.write(Buffer.concat([parse('', 'select'), bind('named', ''), sync]));
    assert.deepEqual((await raw.throughReady()).map((message) => message.type), ['1', '2', 'Z']);
    raw.socket.write(query('simple'));
    await raw.throughReady();
    raw.socket.write(Buffer.concat([describe('named'), execute('named'), sync]));
    const messages = await raw.throughReady();
    assert.deepEqual(messages.map((message) => message.type), ['T', 'D', 'C', 'Z']);
    const fields = new BufferReader(messages[0].body);
    assert.equal(fields.readUInt16(), 1);
    assert.equal(fields.readCString(), '漢');
  } finally {
    raw?.reader.detach();
    raw?.socket.destroy();
    await server.close();
  }
});

test('prepared results treat omitted type modifiers as -1', async (t) => {
  const server = serverWith({
    describe: () => ({ parameterTypes: [], columns: [{ name: 'v' }] }),
    execute: () => ({ columns: [{ name: 'v', typeModifier: -1 }], rows: [['ok']], commandTag: 'SELECT 1' }),
  });
  const port = await listen(server);
  t.after(() => server.close());
  const client = await connect(port);
  t.after(() => client.close());
  assert.deepEqual((await client.query('select', []))[0].rows, [['ok']]);
});

test('a failed Execute closes its named portal even in a transaction', { timeout: 5000 }, async () => {
  let reads = 0;
  let closes = 0;
  const server = serverWith({
    describe: () => ({ parameterTypes: [], columns: [{ name: 'expected' }] }),
    execute: ({ input }) => input.query === 'begin'
      ? { commandTag: 'BEGIN', transactionStatus: 'T' }
      : {
        columns: [{ name: 'actual' }],
        commandTag: 'SELECT 1',
        rows: {
          [Symbol.asyncIterator]() { return this; },
          async next() { return { done: reads++ > 0, value: ['unexpected'] }; },
          async return() { closes++; return { done: true }; },
        },
      },
  });
  let raw;
  try {
    raw = await rawConnection(await listen(server));
    await raw.throughReady();
    raw.socket.write(query('begin'));
    await raw.throughReady();
    raw.socket.write(Buffer.concat([parse('s', 'select'), bind('p', 's'), describe('p'), execute('p'), sync]));
    const failed = await raw.throughReady();
    assert.deepEqual(failed.map(({ type }) => type), ['1', '2', 'T', 'E', 'Z']);
    assert.match(decodeErrorResponse(failed[3].body).message, /do not match the portal description/);
    assert.equal(failed[4].body.toString(), 'E');
    raw.socket.write(Buffer.concat([execute('p'), sync]));
    const retry = await raw.throughReady();
    assert.deepEqual(retry.map(({ type }) => type), ['E', 'Z']);
    assert.equal(decodeErrorResponse(retry[0].body).code, '34000');
    assert.equal(reads, 0);
    assert.equal(closes, 1);
  } finally {
    raw?.reader.detach();
    raw?.socket.destroy();
    await server.close();
  }
});

test('unsupported startup encoding is fatal', { timeout: 5000 }, async () => {
  const server = serverWith();
  let raw;
  try {
    raw = await rawConnection(await listen(server), 'UNKNOWN_ENCODING');
    const message = await raw.frame();
    assert.equal(message.type, 'E');
    const error = decodeErrorResponse(message.body);
    assert.equal(error.severity, 'FATAL');
    assert.equal(error.code, '22023');
  } finally {
    raw?.reader.detach();
    raw?.socket.destroy();
    await server.close();
  }
});

test('unexpected startup callback errors stay on the server', { timeout: 5000 }, async () => {
  const reported = [];
  const server = serverWith({
    onConnect: () => { throw new Error('private startup detail'); },
    onError: (error) => reported.push(error.message),
  });
  try {
    await assert.rejects(connect(await listen(server)), {
      code: 'XX000', message: 'Internal server error',
    });
    assert.deepEqual(reported, ['private startup detail']);
  } finally {
    await server.close();
  }
});

test('MD5 verifier failures and malformed verifiers use the same public error as unknown users', { timeout: 5000 }, async () => {
  const reported = [];
  const server = serverWith({
    authentication: { mode: 'md5', getVerifier: ({ user }) => {
      if (user === 'broken') throw new Error('private database failure');
      return user === 'malformed' ? 'private invalid verifier' : null;
    } },
    onError: (error) => reported.push(error.message),
  });
  try {
    const port = await listen(server);
    const errors = [];
    for (const user of ['unknown', 'broken', 'malformed']) {
      try {
        await connect(port, { user, password: 'wrong' });
        assert.fail('Authentication succeeded');
      } catch (error) {
        errors.push([error.code, error.severity, error.message]);
      }
    }
    assert.deepEqual(errors, Array(3).fill(['28P01', 'FATAL', 'Password authentication failed']));
    assert.ok(reported.some((message) => message.includes('private database failure')));
  } finally {
    await server.close();
  }
});

test('GSS callback errors stay on the server', { timeout: 5000 }, async () => {
  const server = serverWith({
    authentication: {
      mode: 'gss',
      createContext: () => { throw new Error('private GSS failure'); },
      authorize: () => true,
    },
  });
  try {
    const port = await listen(server);
    await assert.rejects(connect(port), { code: '28P01', severity: 'FATAL', message: 'GSS authentication failed' });
  } finally {
    await server.close();
  }
});

test('GSS prefer reconnects after provider failure for both query and cancel', { timeout: 5000 }, async () => {
  const started = deferred();
  let attempts = 0;
  const server = serverWith({
    gssEncryption: { createContext: () => ({}) },
    execute: async ({ input, signal }) => {
      if (input.query !== 'wait') return { commandTag: 'OK' };
      started.resolve();
      await new Promise((resolve) => signal.addEventListener('abort', resolve, { once: true }));
      return { commandTag: 'OK' };
    },
  });
  let client;
  try {
    const port = await listen(server);
    client = await connect(port, { gssEncryption: { mode: 'prefer', createContext: () => {
      attempts++;
      throw new Error('No Kerberos credentials');
    } } });
    const pending = assert.rejects(client.query('wait'), { code: '57014' });
    await started.promise;
    await client.cancel();
    await pending;
    assert.equal(attempts, 2);
    assert.equal((await client.query('after cancel'))[0].commandTag, 'OK');
  } finally {
    await client?.close();
    await server.close();
  }
});

test('GSS prefer reconnects when an older server rejects the request', { timeout: 5000 }, async () => {
  const server = serverWith();
  const backendPort = await listen(server);
  let requests = 0;
  const proxy = createServer((socket) => {
    socket.once('data', (first) => {
      if (first.length >= 8 && first.readUInt32BE(4) === 80877104) {
        requests++;
        socket.end(encodeErrorResponse(new PostgresError('private server error', { severity: 'FATAL' })));
        return;
      }
      const upstream = createConnection({ host: '127.0.0.1', port: backendPort });
      upstream.on('error', () => socket.destroy());
      socket.on('error', () => upstream.destroy());
      upstream.write(first);
      socket.pipe(upstream).pipe(socket);
    });
  });
  proxy.listen(0, '127.0.0.1');
  await once(proxy, 'listening');
  let client;
  try {
    client = await connect(proxy.address().port, { gssEncryption: { mode: 'prefer', createContext: () => assert.fail() } });
    assert.equal((await client.query('ok'))[0].commandTag, 'OK');
    await client.cancel();
    assert.equal(requests, 2);
    await assert.rejects(connect(proxy.address().port, {
      gssEncryption: { mode: 'require', createContext: () => assert.fail() },
    }), { code: '08004', message: 'PostgreSQL server rejected GSS encryption' });
  } finally {
    await client?.close();
    await new Promise((resolve) => proxy.close(resolve));
    await server.close();
  }
});

test('unreached COPY results are released after a simple query fails', { timeout: 5000 }, async () => {
  let aborted = 0;
  let returned = 0;
  const server = serverWith({ execute: () => [
    { columns: [{ name: 'x' }], rows: (async function* () { throw new Error('row failed'); })(), commandTag: 'SELECT 1' },
    { copy: 'in', write: () => {}, finish: () => 'COPY 0', abort: () => { aborted++; } },
    { copy: 'out', commandTag: 'COPY 0', source: { [Symbol.iterator]() { return {
      next: () => ({ done: true }), return: () => { returned++; return { done: true }; },
    }; } } },
  ] });
  let client;
  try {
    client = await connect(await listen(server));
    await assert.rejects(client.query('multiple'), {
      code: 'XX000', message: 'Internal server error',
    });
    assert.equal(aborted, 1);
    assert.equal(returned, 1);
  } finally {
    await client?.close();
    await server.close();
  }
});

test('canceled portal releases a result delivered after cancellation', { timeout: 5000 }, async () => {
  const started = deferred();
  const result = deferred();
  const aborted = deferred();
  const server = serverWith({
    describe: () => ({ parameterTypes: [] }),
    execute: ({ input }) => {
      if (input.query !== 'wait') return { commandTag: 'OK' };
      started.resolve();
      return result.promise;
    },
  });
  let client;
  try {
    client = await connect(await listen(server));
    const pending = assert.rejects(client.query('wait', []), { code: '57014' });
    await started.promise;
    await client.cancel();
    await pending;
    result.resolve({ copy: 'in', write: () => {}, finish: () => 'COPY 0', abort: () => aborted.resolve() });
    await aborted.promise;
    assert.equal((await client.query('after cancel'))[0].commandTag, 'OK');
  } finally {
    await client?.close();
    await server.close();
  }
});

test('COPY IN does not abort after finish succeeds', { timeout: 5000 }, async () => {
  let aborted = 0;
  const server = serverWith({ execute: () => ({
    copy: 'in', write: () => {}, finish: () => '', abort: () => { aborted++; },
  }) });
  let client;
  try {
    client = await connect(await listen(server));
    await assert.rejects(client.copyFrom('copy', []));
    assert.equal(aborted, 0);
  } finally {
    await client?.close();
    await server.close();
  }
});

test('unrepresentable COPY failure messages still send CopyFail', { timeout: 5000 }, async () => {
  let abortMessage;
  const server = serverWith({ execute: ({ input }) => input.query === 'copy' ? {
    copy: 'in', write: () => {}, finish: () => 'COPY 0', abort: (error) => { abortMessage = error.message; },
  } : { commandTag: 'OK' } });
  let client;
  try {
    client = await connect(await listen(server), { clientEncoding: 'LATIN1' });
    const source = (async function* () { throw new Error('failure 😀'); })();
    await assert.rejects(client.copyFrom('copy', source), /failure 😀/);
    assert.match(abortMessage, /COPY input failed/);
    assert.equal((await client.query('after failure'))[0].commandTag, 'OK');
  } finally {
    await client?.close();
    await server.close();
  }
});

test('COPY IN preserves the source error and connection when the encoded reason exceeds the frame budget', { timeout: 5000 }, async () => {
  const aborts = [];
  const server = serverWith({ maxMessageBytes: 256, execute: ({ input }) => input.query === 'copy' ? {
    copy: 'in', write: () => {}, finish: () => 'COPY 0', abort: (error) => aborts.push(error.message),
  } : { commandTag: 'OK' } });
  let client;
  try {
    client = await connect(await listen(server), { maxMessageBytes: 256 });
    // The first reason fits in CopyFail, but its echo with diagnostic fields would exceed 256 bytes.
    for (const cause of [new Error('🍊'.repeat(60)), new Error('a'.repeat(512)), new Error('short reason')]) {
      async function* source() {
        yield Buffer.from('partial\n');
        throw cause;
      }
      await assert.rejects(client.copyFrom('copy', source()), (error) => error === cause);
      assert.equal((await client.query('after failure'))[0].commandTag, 'OK');
    }
    assert.equal(aborts.length, 3);
    assert.match(aborts[0], /COPY input failed/);
    assert.match(aborts[1], /COPY input failed/);
    assert.match(aborts[2], /short reason/);
  } finally {
    await client?.close();
    await server.close();
  }
});

test('COPY IN frames only the visible bytes of a reusable cursor buffer', { timeout: 5000 }, async () => {
  const chunks = [];
  const server = serverWith({ maxMessageBytes: 256, execute: () => ({
    copy: 'in', write: (chunk) => { chunks.push(chunk); }, finish: () => 'COPY 2',
  }) });
  let client;
  try {
    client = await connect(await listen(server), { maxMessageBytes: 256 });
    const bytes = new Uint8Array(512).fill(255).subarray(3, 509);
    function* source() {
      yield bytes.fill(1);
      yield bytes.fill(2);
      bytes.fill(3);
    }
    assert.equal((await client.copyFrom('copy', source())).rowCount, 2);
    assert.deepEqual(chunks.map((chunk) => chunk.length), [252, 252, 2, 252, 252, 2]);
    assert.deepEqual(Buffer.concat(chunks), Buffer.concat([Buffer.alloc(506, 1), Buffer.alloc(506, 2)]));
  } finally {
    await client?.close();
    await server.close();
  }
});

test('small socket reads release large backing buffers', { timeout: 5000 }, async () => {
  const stream = new PassThrough();
  const reader = new SocketReader(stream, 2 * 1024 * 1024);
  const input = Buffer.allocUnsafeSlow(1024 * 1024);
  input.fill(7);
  stream.write(input);
  try {
    const head = await reader.readExactly(8);
    assert.deepEqual([...head], Array(8).fill(7));
    assert.ok(head.buffer.byteLength < input.buffer.byteLength);
    await reader.readExactly(input.length - 16);
    const tail = await reader.readExactly(8);
    assert.ok(tail.buffer.byteLength < input.buffer.byteLength);
  } finally {
    reader.detach();
    stream.destroy();
  }
});

test('SQL_ASCII portal descriptions use the reported server encoding', { timeout: 5000 }, async () => {
  const server = serverWith({
    parameterStatus: { server_encoding: 'WIN1252' },
    describe: () => ({ parameterTypes: [], columns: [{ name: '€' }] }),
    execute: () => ({ columns: [{ name: '€' }], rows: [['€']], commandTag: 'SELECT 1' }),
  });
  let client;
  try {
    client = await connect(await listen(server), { clientEncoding: 'SQL_ASCII' });
    const [result] = await client.query('select', []);
    assert.equal(result.columns[0].name, '€');
    assert.equal(result.rows[0][0], '€');
  } finally {
    await client?.close();
    await server.close();
  }
});

test('cancellation closes an active portal row iterator', { timeout: 5000 }, async () => {
  const started = deferred();
  const closed = deferred();
  const columns = [{ name: 'x' }];
  const server = serverWith({
    describe: () => ({ parameterTypes: [], columns }),
    execute: ({ input }) => input.query === 'wait' ? {
      columns, commandTag: 'SELECT 1', rows: {
        [Symbol.asyncIterator]() { return this; },
        next() { started.resolve(); return new Promise(() => {}); },
        return() { closed.resolve(); return Promise.resolve({ done: true }); },
      },
    } : { columns, rows: [['ok']], commandTag: 'SELECT 1' },
  });
  let client;
  try {
    client = await connect(await listen(server));
    const pending = assert.rejects(client.query('wait', []), { code: '57014' });
    await started.promise;
    await client.cancel();
    await pending;
    await closed.promise;
    assert.equal((await client.query('after cancel', []))[0].rows[0][0], 'ok');
  } finally {
    await client?.close();
    await server.close();
  }
});

test('replication errors use the message encoding', { timeout: 5000 }, async () => {
  const { PostgresReplicationStream, getPostgresTextCodec } = await import('../dist/index.js');
  const encoding = getPostgresTextCodec('LATIN1');
  for (const operation of ['next', 'end']) {
    const stream = new PostgresReplicationStream({
      readMessage: async () => ({
        type: 'E', encoding,
        body: encodeErrorResponse(new PostgresError('échec', { code: '22000' }), 'E', encoding).subarray(5),
      }),
      sendCopyDone: async () => {},
      destroy: () => {},
    });
    await assert.rejects(stream[operation](), { code: '22000', message: 'échec' });
  }
});

test('GSS step and authorization errors use the public authentication failure', { timeout: 5000 }, async () => {
  for (const failure of ['step', 'authorize']) {
    const server = serverWith({ authentication: {
      mode: 'gss',
      createContext: () => ({
        step: () => {
          if (failure === 'step') throw new Error('private step failure');
          return { token: Buffer.alloc(0), complete: true };
        },
      }),
      authorize: () => { throw new Error('private authorization failure'); },
    } });
    try {
      const port = await listen(server);
      await assert.rejects(connect(port, { gss: {
        createContext: () => ({ step: () => ({ token: Buffer.from('token'), complete: true }) }),
      } }), { code: '28P01', severity: 'FATAL', message: 'GSS authentication failed' });
    } finally {
      await server.close();
    }
  }
});
