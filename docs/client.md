# PostgreSQL client

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [Features](../FEATURES.md)

**PostgresProtocolClient** opens one connection to a PostgreSQL server.
**PostgresProtocolPool** manages several reusable connections. Both support
queries, query streaming, and COPY.

## Connect

~~~ts
import { PostgresProtocolClient } from 'postgres-protocol';

const client = await PostgresProtocolClient.connect({
  host: '127.0.0.1',
  port: 5432,
  user: 'app',
  ...(process.env.PG_PASSWORD === undefined
    ? {}
    : { password: process.env.PG_PASSWORD }),
  database: 'app',
  ssl: true,
});
~~~

The default host is 127.0.0.1 and the default port is 5432. The database
defaults to the user name. Set **socketPath** to connect through a Unix
socket. You can also set **host** to a Unix socket directory; the client
uses PostgreSQL's standard socket filename for the selected port.

Pass an **AbortSignal** as the second argument to **PostgresProtocolClient.connect**
to cancel startup. For example, `PostgresProtocolClient.connect(options, AbortSignal.timeout(5000))`
allows five seconds to connect. The signal applies until the client is ready.

The **ssl** option accepts:

- **true** to require TLS and verify the server certificate.
- **prefer** to verify the server certificate when TLS is available and
  continue in plaintext only when the server declines the SSL request.
  This client keeps Node.js certificate verification enabled in this mode.
- Node.js TLS options such as **ca**, **cert**, and **key** to configure TLS.
- **false** to use a plain connection.

For a private certificate authority or a self-signed local server, use the
hostname listed in the certificate and supply the trusted PEM file.

~~~ts
import { readFileSync } from 'node:fs';

const ssl = { ca: readFileSync('ca.pem') };
~~~

For PostgreSQL 17 or later, set **sslNegotiation** to **direct** with
**ssl: true** or TLS options to start the TLS handshake immediately. The
default **postgres** mode uses PostgreSQL's SSL request.

The client supports SCRAM-SHA-256, SCRAM-SHA-256-PLUS, and MD5 password authentication. It also
supports PostgreSQL clear-text password authentication over TLS. Set
**allowCleartextPassword** to **true** to permit that authentication method
without TLS. For connections across a network, configure TLS on both sides.

The **channelBinding** option defaults to **prefer** and uses TLS certificate
binding when the server offers it. Set it to **require** to require channel-bound
SCRAM authentication, or **disable** to use unbound SCRAM.

**connectionTimeoutMs** defaults to 10 seconds. Set it to 0 to wait without
a connection timeout.

Set **onNotice** to receive server notices as **PostgresError** objects,
including the SQLSTATE code and any diagnostic fields supplied by PostgreSQL.

## Client encodings

**clientEncoding** selects a PostgreSQL encoding at startup and defaults to
**UTF8**. For example, use **LATIN1**, **WIN1252**, or **SJIS** when connecting
to a session that uses those encodings. The **clientEncoding** property tracks
changes reported by the server, including changes made with
`SET client_encoding`.

Text queries, parameters, column names, results, and diagnostics use the
current encoding. Binary values and COPY chunks remain bytes. Use
**getPostgresTextCodec(name)** to encode or decode text in raw parameter buffers
and COPY data. When the client uses **SQL_ASCII**, text uses the reported
server encoding. If the server also uses **SQL_ASCII**, bytes map to U+0000–U+00FF.
**MULE_INTERNAL** also exposes a byte-preserving U+0000–U+00FF representation
for connections to databases using that encoding.

## OAuth and GSS authentication

Provide **oauth.getToken** to use OAUTHBEARER over TLS. The callback receives
the user name and, during discovery, the server's HTTPS discovery URL and scope.
Return **null** to request discovery. The client reconnects once with the token
returned for that discovery request. Validate the discovery URL against your
configured identity provider before requesting a token.

~~~ts
const client = await PostgresProtocolClient.connect({
  host: 'db.example.com',
  user: 'app',
  ssl: true,
  oauth: {
    getToken: async ({ discoveryUrl, scope }) => {
      if (discoveryUrl === undefined) return null;
      return obtainTokenFromConfiguredIssuer(discoveryUrl, scope);
    },
  },
});
~~~

For GSSAPI or SSPI, provide **gss.createContext** using your platform's
security library. Its **step** method returns the next token and whether
mutual authentication is complete. The client disposes the context after
authentication. Set **gssEncryption** with a provider implementing **wrap**
and **unwrap** to request GSS-encrypted transport. Its context must negotiate
mutual authentication, replay and sequence protection, integrity, and
confidentiality. **maxPlaintextBytes** must respect the provider's wrap-size
limit for a 16,380-byte token. Set **mode** to **require** or **prefer**.
GSS encryption takes precedence over TLS when configured.
When GSS encryption is declined, TLS uses the PostgreSQL SSL request.

## Run queries

~~~ts
const results = await client.query('SELECT $1::int4 AS value', [42]);
const value = results[0]?.rows[0]?.[0];
console.log(value); // "42"
~~~

Passing parameters uses PostgreSQL's extended-query protocol. PostgreSQL
receives parameter values separately from the SQL text. Pass user-provided
values as parameters so they stay separate from the SQL statement.

The client and pool capture the parameter list, dates and bound buffers
when you call **query()**, **queryStream()** or a prepared statement's
**execute()**. You can reuse a row or refill its buffers immediately.
Text uses the connection encoding in effect when each query runs.
Pass **null** for SQL NULL and supply a value for every parameter.

Primitive parameters such as strings, numbers, booleans, and bigints use text
format. A JavaScript **Date** is sent as a UTC timestamp, which represents
an instant. Years 1 through 9999 use ISO 8601. Other years use PostgreSQL's
extended year or BC notation, with JavaScript year zero mapping to 1 BC.
A **Date** preserves milliseconds. For microsecond precision, bind a string
with six fractional digits and keep the result in text format. Include a UTC
offset for **timestamptz**. For a local wall-clock value, use **timestamp
without time zone** as shown below.

~~~ts
await client.query(
  'SELECT $1::timestamp',
  ['2030-05-01 09:30:00.123456'],
);
~~~

By default, result fields use text format and arrive as strings. A field can
also arrive as a **Buffer** when the server selects binary format. SQL NULL
arrives as **null**.

Use **BoundParameter** when you need to choose a PostgreSQL type OID and
field format:

~~~ts
const value = Buffer.alloc(4);
value.writeInt32BE(42);

await client.query('SELECT $1::int4', [
  { value, format: 1, typeOid: 23 },
]);
~~~

## Call a PostgreSQL function

**callFunction()** sends a function-call message using the function OID.
Supply each argument as a buffer or null with format **0** for text or **1**
for binary. The result format defaults to binary.

~~~ts
const value = Buffer.alloc(4);
value.writeInt32BE(42);
const result = await client.callFunction(functionOid, [{ value, format: 1 }]);
~~~

## Reuse a prepared statement

**prepare()** creates a named server-side statement. The client generates a
unique name by default. Supply parameter OIDs when the query needs explicit
types:

~~~ts
const statement = await client.prepare(
  'SELECT $1::int4 AS value',
  { parameterTypes: [23] },
);

const [result] = await statement.execute([42]);
console.log(result?.rows[0]?.[0]); // "42"

await statement.close();
~~~

Prepared statements are scoped to their connection. Keep the connection open
while you use the statement.

You can specify the first few OIDs or use `0` for a type PostgreSQL should
infer. The client requests the [statement description](https://www.postgresql.org/docs/current/protocol-flow.html#PROTOCOL-FLOW-EXT-QUERY)
in the same round trip. For example, preparing `SELECT $1::int4, $2::text`
with `parameterTypes: [23]` gives `statement.parameterTypes` of `[23, 25]`.
Use those resolved OIDs when binding binary values.

### Read binary results

Set `resultFormats` when preparing a statement. Use `[1]` for binary on every
column or supply one code per column. Code `0` selects text and code `1`
selects binary. The default is text. Each execution uses the selected formats
and returns SQL nulls as `null`.

~~~ts
const statement = await client.prepare(
  'SELECT $1::text AS city, $2::bigint AS cents',
  { resultFormats: [0, 1] },
);
try {
  const [result] = await statement.execute(['Zürich', 9007199254740993n]);
  const amount = result?.rows[0]?.[1];
  if (Buffer.isBuffer(amount)) {
    console.log(amount.readBigInt64BE()); // 9007199254740993n
  }
} finally {
  await statement.close();
}
~~~

Use the column's `format` and `typeOid` to select a decoder. A binary field
arrives as a `Buffer` containing PostgreSQL's bytes for that type.

## Stream query rows

**query()** buffers all rows. Use **queryStream()** when you want to process
rows as they arrive. The client awaits each callback before reading the next
row, so callback work controls backpressure.

~~~ts
const summaries = await client.queryStream(
  'SELECT id, payload FROM events',
  async ({ resultIndex, columns, row }) => {
    console.log(resultIndex, columns.map((column) => column.name), row);
  },
);

console.log(summaries.map(({ commandTag, rowCount }) => ({
  commandTag,
  rowCount,
})));
~~~

Each callback receives the result-set index, column metadata, and one row.
If a callback throws, the client closes that connection to isolate the partial
response. The pool opens a fresh connection for the next query as needed.

## Copy data

**copyFrom()** accepts a string, a `Uint8Array` (including a Node.js `Buffer`),
or a synchronous or asynchronous iterable mixing both. The client, pool,
and leased connections accept the same `ClientCopySource` type.
**copyTo()** passes each data chunk from
**COPY ... TO STDOUT** to your callback. Both methods return the command tag,
row count when PostgreSQL provides it, and COPY format details.

The client encodes strings with the session's `client_encoding` and sends
byte chunks exactly as supplied. Include row separators in your input.
Adjacent strings can split a Unicode character. Synchronous text rows
travel in batches. Async producers send complete characters before the
client requests another chunk. A single byte view is copied at call time,
and iterable input is read once the server starts COPY.

~~~ts
const loaded = await client.copyFrom(
  'COPY events (id, payload) FROM STDIN WITH (FORMAT csv)',
  ['1,hello\n', Buffer.from('2,world\n'), '3,München 🏔\n'],
);
console.log(loaded.commandTag, loaded.rowCount);

const chunks: Buffer[] = [];
await client.copyTo(
  'COPY events TO STDOUT WITH (FORMAT csv)',
  async (chunk) => { chunks.push(chunk); },
);
console.log(Buffer.concat(chunks).toString('utf8'));
~~~

The client awaits each **copyTo()** callback before reading the next chunk.
If a callback throws, the client closes the connection.
During **copyFrom()**, a server error stops consumption of the input iterable.
The client sends each visible byte range in frames up to `maxMessageBytes`,
including the four-byte length field. A producer can reuse its buffer when
the client requests the next chunk. If the producer throws, the client
sends a short diagnostic when needed to fit the message budget and returns
the original error to the caller once the server is ready.

## Close a connection

Call **await client.close()** to finish work already accepted by the connection,
then send PostgreSQL's Terminate message. New operations are rejected after
closing begins. Call **client.destroy()** to close immediately and cancel active
work.

## Use a connection pool

The pool opens up to 10 connections by default. **max** sets the limit.
**idleTimeoutMs** and **acquireTimeoutMs** default to 30 seconds.
The checkout deadline covers both the queue and connection startup. If it
expires, the pool rejects the checkout with **08001** and closes any connection
still opening for it. Set **acquireTimeoutMs** to zero to disable this deadline.

**pool.end()** rejects queued and opening checkouts with **08003**, cancels
unfinished connections and waits for borrowers to release their connections.

Use **pool.query()** for a query that can use any available connection. Use
**withConnection()** when several commands must share the same session, such
as a transaction:

~~~ts
import { PostgresProtocolPool } from 'postgres-protocol';

const pool = new PostgresProtocolPool({
  host: '127.0.0.1',
  port: 5432,
  user: 'app',
  ...(process.env.PG_PASSWORD === undefined
    ? {}
    : { password: process.env.PG_PASSWORD }),
  database: 'app',
  ssl: true,
  max: 12,
});

await pool.withConnection(async (connection) => {
  await connection.query('BEGIN');
  await connection.query(
    'UPDATE accounts SET active = true WHERE id = $1',
    [42],
  );
  await connection.query('COMMIT');
});

await pool.end();
~~~

Use **pool.connect()** when you need to manage the lease yourself. Call
**release()** when you finish with the connection. Passing an error to
**release(error)** removes that connection from the pool.

## Other client features

- **cancel()** sends PostgreSQL's cancellation request for the current
  operation.
- **onNotification** receives PostgreSQL notifications, including while the
  client is idle.
- **replication** selects a logical or physical replication connection.
  See the [replication guide](replication.md).
- **protocolVersion** accepts **3.0** or **3.2**. The client requests 3.0 by
  default; it accepts a server's 3.0 fallback when it requests 3.2.
- Read **client.protocolVersion** for the negotiated version and
  **client.unsupportedProtocolOptions** for requested protocol extensions
  outside the server’s supported set.
- Extended queries support up to 65,535 parameters, subject to PostgreSQL's
  statement and message size limits.
- **maxMessageBytes** and **maxBufferedBytes** limit message and buffered
  data sizes. The default message limit is 64 MiB.
