# PostgreSQL client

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

The **ssl** option accepts:

- **true** to require TLS.
- **prefer** to request TLS and continue without it only if the server
  declines the SSL request.
- Node.js TLS options such as **ca**, **cert**, and **key** to configure TLS.
- **false** to use a plain connection.

The client supports SCRAM-SHA-256 and MD5 password authentication. It also
supports PostgreSQL clear-text password authentication over TLS. Set
**allowCleartextPassword** to **true** to permit that authentication method
without TLS. For connections across a network, configure TLS on both sides.

**connectionTimeoutMs** defaults to 10 seconds. Set it to 0 to wait without
a connection timeout.

Set **onNotice** to receive server notices as **PostgresError** objects,
including the SQLSTATE code and any diagnostic fields supplied by PostgreSQL.

## Run queries

~~~ts
const results = await client.query('SELECT $1::int4 AS value', [42]);
const value = results[0]?.rows[0]?.[0];
console.log(value); // "42"
~~~

Passing parameters uses PostgreSQL's extended-query protocol. PostgreSQL
receives parameter values separately from the SQL text. Pass user-provided
values as parameters so they stay separate from the SQL statement.

Primitive parameters such as strings, numbers, booleans, and bigints use text
format. A JavaScript **Date** is sent as a UTC ISO 8601 timestamp, which
represents an instant. Use it with **timestamptz**. Pass a wall-clock
**timestamp without time zone** as a string:

~~~ts
await client.query(
  'SELECT $1::timestamp',
  ['2030-05-01 09:30:00'],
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
If a callback throws, the client closes that connection so a later query
cannot read an incomplete response. A pool removes that connection and opens
another when needed.

## Copy data

**copyFrom()** sends chunks from an iterable or async iterable to
**COPY ... FROM STDIN**. **copyTo()** passes each data chunk from
**COPY ... TO STDOUT** to your callback. Both methods return the command tag,
row count when PostgreSQL provides it, and COPY format details.

~~~ts
import { Readable } from 'node:stream';

const loaded = await client.copyFrom(
  'COPY events (id, payload) FROM STDIN WITH (FORMAT csv)',
  Readable.from([Buffer.from('1,hello\\n')]),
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

## Close a connection

Call **await client.close()** to finish work already accepted by the connection,
then send PostgreSQL's Terminate message. New operations are rejected after
closing begins. Call **client.destroy()** to close immediately and cancel active
work.

## Use a connection pool

The pool opens up to 10 connections by default. **max** sets the limit.
**idleTimeoutMs** and **acquireTimeoutMs** default to 30 seconds.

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
- **maxMessageBytes** and **maxBufferedBytes** limit message and buffered
  data sizes. The default message limit is 64 MiB.
