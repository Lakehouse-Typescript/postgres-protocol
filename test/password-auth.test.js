import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { test } from 'node:test';
import { promisify } from 'node:util';
import { createMd5Verifier, createPostgresProtocolServer, createScramVerifier, PostgresProtocolClient, ScramClientExchange } from '../dist/index.js';
import { BufferWriter, encodeBackendMessage, SocketReader } from '../dist/protocol/index.js';
import { createConnection } from 'node:net';
import { once } from 'node:events';

const fixture = (name) => readFileSync(new URL('./fixtures/tls/' + name, import.meta.url));
const cert = fixture('test-sha384.pem');
const key = fixture('test-key.pem');
const password = 'test-password';

test('SCRAM accepts an omitted SASL initial response', { timeout: 5000 }, async () => {
  const verifier = createScramVerifier(password);
  const server = createPostgresProtocolServer({
    host: '127.0.0.1', port: 0,
    authentication: { mode: 'scram-sha-256', getVerifier: () => verifier },
    execute: () => ({ commandTag: 'OK' }),
  });
  let socket;
  try {
    const { port } = await server.listen();
    socket = createConnection({ host: '127.0.0.1', port });
    await once(socket, 'connect');
    const reader = new SocketReader(socket, 65536);
    async function frame() {
      const header = await reader.readExactly(5);
      return { type: header.toString('ascii', 0, 1), body: await reader.readExactly(header.readInt32BE(1) - 4) };
    }
    async function auth(code) {
      const message = await frame();
      assert.equal(message.type, 'R');
      assert.equal(message.body.readInt32BE(0), code);
      return message.body.subarray(4);
    }
    const body = new BufferWriter().writeInt32(0x00030000)
      .writeCString('user').writeCString('demo').writeCString('').toBuffer();
    socket.write(new BufferWriter().writeInt32(body.length + 4).writeBytes(body).toBuffer());
    await auth(10);
    socket.write(encodeBackendMessage('p', new BufferWriter().writeCString('SCRAM-SHA-256').writeInt32(-1).toBuffer()));
    assert.equal((await auth(11)).length, 0);
    const exchange = new ScramClientExchange('demo', password);
    socket.write(encodeBackendMessage('p', exchange.initialResponse));
    socket.write(encodeBackendMessage('p', await exchange.receiveServerFirst(await auth(11))));
    exchange.verifyServerFinal(await auth(12));
    await auth(0);
    while ((await frame()).type !== 'Z') {}
    socket.write(encodeBackendMessage('X'));
    reader.detach();
  } finally {
    socket?.destroy();
    await server.close();
  }
});

test('password and MD5 authentication accept valid credentials and reject failures', { timeout: 10000 }, async () => {
  for (const mode of ['password', 'md5']) {
    const authentication = mode === 'password'
      ? { mode, verifyPassword: (value, request) => request.user === 'demo' && value === password }
      : { mode, getVerifier: ({ user }) => user === 'demo' ? createMd5Verifier(password, user) : null };
    const server = createPostgresProtocolServer({
      host: '127.0.0.1', port: 0, tls: { key, cert }, authentication,
      execute: () => ({ commandTag: 'OK' }),
    });
    let client;
    try {
      const { port } = await server.listen();
      const options = { host: '127.0.0.1', port, user: 'demo', password, ssl: { ca: cert } };
      client = await PostgresProtocolClient.connect(options);
      assert.equal((await client.query('select 1'))[0].commandTag, 'OK');
      await assert.rejects(PostgresProtocolClient.connect({ ...options, password: 'wrong' }), { code: '28P01' });
      await assert.rejects(PostgresProtocolClient.connect({ ...options, user: 'unknown' }), { code: '28P01' });
      if (mode === 'password') {
        await assert.rejects(PostgresProtocolClient.connect({ ...options, ssl: false }), { code: '28000' });
      } else {
        const plain = await PostgresProtocolClient.connect({ ...options, ssl: false });
        await plain.close();
      }
      if (process.env.POSTGRES_PROTOCOL_PSQL_TEST === '1') {
        await promisify(execFile)('psql', [
          '-X', '-q', '-v', 'ON_ERROR_STOP=1',
          'host=127.0.0.1 port=' + port + ' user=demo dbname=demo sslmode=require',
          '-c', 'select 1',
        ], { env: { ...process.env, PGPASSWORD: password }, timeout: 5000 });
      }
    } finally {
      await client?.close();
      await server.close();
    }
  }
});
