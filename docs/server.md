# PostgreSQL protocol server

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [Features](../FEATURES.md)

**createPostgresProtocolServer()** accepts connections from tools such as
psql and PostgreSQL drivers. Your application supplies query execution,
storage, transaction behavior, and access-control decisions.

## Start a server

This example accepts SCRAM-SHA-256 authentication and returns one row for
**SELECT 1**:

~~~ts
import {
  createPostgresProtocolServer,
  createScramVerifier,
  PostgresError,
} from 'postgres-protocol';

const password = process.env.PG_PASSWORD;
if (password === undefined) {
  throw new Error('Set PG_PASSWORD before starting the server');
}

const verifier = createScramVerifier(password);
const columns = [{ name: 'value', typeOid: 25, typeSize: -1 }];

const server = createPostgresProtocolServer({
  host: '127.0.0.1',
  port: 5433,
  authentication: {
    mode: 'scram-sha-256',
    getVerifier: ({ user }) => user === 'demo' ? verifier : null,
  },
  describe: ({ parameterTypes }) => ({ parameterTypes, columns }),
  execute: ({ input }) => {
    if (input.query.trim().replace(/;$/, '').toLowerCase() === 'select 1') {
      return { commandTag: 'SELECT 1', columns, rows: [['1']] };
    }
    throw new PostgresError('This example supports only SELECT 1', { code: '0A000' });
  },
});

await server.listen();
~~~

Connect with psql:

~~~sh
PGPASSWORD="$PG_PASSWORD" psql \
  "host=127.0.0.1 port=5433 user=demo dbname=demo"
~~~

Call **await server.close()** during shutdown to stop accepting connections,
close active sessions, and wait for their **onClose** callbacks to finish.

## OAuth and GSS authentication

Set **authentication.mode** to **oauth** with an HTTPS **discoveryUrl**,
**scope**, and **validateToken** callback. The callback receives the token and
startup request and returns whether the user may connect. OAuth requires TLS.

For GSSAPI or SSPI, set **authentication.mode** to **gss** or **sspi**.
Provide **createContext** to exchange tokens with a platform security library
and **authorize** to map the established identity to the requested user.
The context is disposed after authentication.

Set **gssEncryption.createContext** to accept GSS-encrypted connections.
The provider supplies **step**, **wrap**, **unwrap**, and **maxPlaintextBytes**.
The transport requires confidential messages and enforces PostgreSQL's packet
size limit. GSS authentication can reuse the established encryption context.
**requireTls** selects TLS specifically.

## Password authentication

For clear-text password authentication over an encrypted connection, set
**authentication.mode** to **password** and provide **verifyPassword**.
The callback receives the password and startup request and returns whether
the connection is authorized. **allowUnencrypted** explicitly enables this
mode on an unencrypted connection.

For PostgreSQL MD5 authentication, set **authentication.mode** to **md5**
and provide **getVerifier**. Use **createMd5Verifier(password, user)** to
create a PostgreSQL-compatible verifier. SCRAM-SHA-256 is also available
through **scram-sha-256**.

## Client encodings

The session's **clientEncoding** identifies the encoding used for text on the
wire. Call **await context.setClientEncoding(name)** to change it and notify
the client. Query text, result fields, metadata, notices, and notifications use
the selected encoding. Bound parameters and COPY chunks remain bytes.
Use **getPostgresTextCodec(context.clientEncoding)** to read text parameters.

## Handle queries

The **execute** callback receives:

- **input.mode**: **simple** or **extended** protocol.
- **input.query**: SQL text supplied by the client.
- **input.parameters**: parameter bytes, formats, and PostgreSQL type OIDs.
- **context**: the session's user, database, startup parameters, and
  transaction status.
- **signal**: an **AbortSignal** for the active query.

Return one **QueryResult** or an array of results. A simple query can contain
several commands, so the callback can return several results. An extended
query returns one result set.

Use **PostgresError** to send the client a SQLSTATE **code**, a message, and
optional **detail** and **hint** fields. For example, **0A000** identifies a
query outside the example server’s supported set.

~~~ts
throw new PostgresError('This example supports only SELECT 1', { code: '0A000' });
~~~

The server sends these errors to the client and calls **onError**. An ordinary
**Error** is reported through **onError** with its original details, while the
client receives **Internal server error** with SQLSTATE **XX000**. This keeps
unexpected internal details on the server. Use **PostgresError** when you want
to send a specific message to the client.

A result can include **columns**, **rows**, a **commandTag**, and
**transactionStatus**. A row is an array of values. Rows may be an array or
an **AsyncIterable**. With an **AsyncIterable**, the server streams each row
as your application produces it.

Text values can be strings. Use a **Buffer** for exact field bytes. Use
**FieldValue** to provide text and binary representations of the same value.
For example, this field represents the PostgreSQL `int4` value 42.

~~~ts
import type { FieldValue } from 'postgres-protocol';

const field: FieldValue = {
  text: '42',
  binary: Buffer.from([0, 0, 0, 42]),
};
~~~

For a result with columns, include its **commandTag**. For a result with
zero columns, the tag defaults to **OK**.

## Serve a Trino or DuckDB result

`toPostgresResult` accepts `{ columns, rows }` from `trino-typescript` or
`duckdb-typescript`. Columns have a `name` and SQL `type`. Rows can be
positional arrays or objects keyed by column name. The adapter reads an
async source on demand and keeps the schema for an empty result.

These callbacks serve a fixed report using a Trino `QueryManager` named
`queries` and an application session. Pass them to `createPostgresProtocolServer`.

```ts
import { toPostgresColumns, toPostgresResult } from 'postgres-protocol';

const fields = [{ name: 'id', type: 'BIGINT' }];
const report = {
  describe: () => ({ parameterTypes: [], columns: toPostgresColumns(fields) }),
  execute: async ({ signal }: { signal: AbortSignal }) =>
    toPostgresResult(await queries.stream('SELECT id FROM orders', session, { signal })),
};
```

For DuckDB, return `toPostgresResult(await db.query('SELECT id FROM orders'))`.
Use `bigint` for wide integers, strings for decimals and `Uint8Array` for bytes.
Dates use UTC for JavaScript `Date` values. Local timestamps support up to six
fractional digits. Cast nested values to `VARCHAR` in the query for text output.

PostgreSQL uses `numeric` for unsigned 64-bit and wider integers. The adapter
supplies text and binary fields and reports the final `SELECT` count.

### Return integer results

Use JavaScript `bigint` or a safe integer `number` for PostgreSQL `int2`
(OID 21), `int4` (OID 23) and `int8` (OID 20). The server derives the column
size from the OID, checks the signed range and writes decimal text or
big-endian bytes according to the client's Bind request. Use `bigint` for
the full 64-bit range.

~~~ts
const columns = [
  { name: 'city', typeOid: 25 },
  { name: 'bucket', typeOid: 23 },
  { name: 'cents', typeOid: 20 },
];
const result = {
  columns,
  rows: [['Zürich', 5, 9007199254740993n], ['東京', 6, null]],
  commandTag: 'SELECT 2',
};
~~~

String fields for `text`, `varchar` and `bpchar` use the session encoding in
both formats. For low-level encoding, pass the same column definitions to
`encodeDataRow(row, columns, formats)` so it can choose each integer width.

## Describe extended queries

PostgreSQL drivers ask for parameter types and result columns before running
an extended query. The **describe** callback receives SQL text, declared
parameter OIDs, and the session context. It returns parameter OIDs and,
when the query returns rows, column metadata.

Return the result columns from **describe** so the client receives a
**RowDescription** before the first row. Include a PostgreSQL type OID for
each result column. OID 25 is **text**.

The columns returned by **execute** must match **describe** in count, order,
name, type OID and type modifier. An omitted modifier is equivalent to `-1`.
For example, changing `DECIMAL(6,2)` to `DECIMAL(6,3)` changes the scale even
though both use OID 1700. The server rejects the mismatch before reading rows
and closes the failed portal.

The **describe** callback is optional and applies only to extended queries.
When you omit it, the server runs the bound query when the client asks to
describe its portal, derives the row metadata from that result, and reuses the
cached result when the client executes the portal. The **execute** callback may
run even if the client later skips Execute. Provide **describe** to return row
metadata while leaving execution until Execute.

## Handle function calls

Provide **executeFunction** to handle PostgreSQL function-call messages.
The callback receives the function OID, arguments, requested result format,
session context, and cancellation signal. Return a buffer in the requested
format or null.

## Stream COPY data

Return a COPY result from **execute** to handle `COPY FROM STDIN` or
`COPY TO STDOUT`. For input, each **write** call receives a chunk of bytes.
Chunks can cross row boundaries. **finish** returns the PostgreSQL command tag,
such as `COPY 42`. **abort** releases resources when a transfer ends early.

~~~ts
return {
  copy: 'in',
  write: async (chunk, signal) => importStream.writeChunk(chunk, signal),
  finish: async (signal) => `COPY ${await importStream.finish(signal)}`,
  abort: async (error) => importStream.abort(error),
};
~~~

For output, return an iterable of byte chunks and the command tag:

~~~ts
return {
  copy: 'out',
  source: exportStream,
  commandTag: 'COPY 42',
};
~~~

Set **overallFormat** and **columnFormats** for binary COPY. Text format is
the default. For extended queries, describe COPY with an empty list of result columns.
The application supplies the import and export streams and the final row count.

For replication and other bidirectional streams, return **copy: 'both'** with
a **run** callback. Each **write** sends one CopyData message. **read** receives
one message and returns null when the client ends its input. Return a command
tag from **run** to finish the stream.

~~~ts
return {
  copy: 'both',
  run: async (channel, signal) => {
    await channel.write(firstMessage);
    while (!signal.aborted) {
      const message = await channel.read();
      if (message === null) break;
      await handleFeedback(message);
    }
    return 'START_REPLICATION';
  },
};
~~~

## SCRAM, trust, and TLS

For SCRAM-SHA-256, set **authentication.mode** to **scram-sha-256** and return
a stored **ScramVerifier** from **getVerifier**. Use
**createScramVerifier(password)** to create one. It generates a random salt
and uses 4096 iterations by default. With TLS, SCRAM also offers
**SCRAM-SHA-256-PLUS** using the server certificate for channel binding.

Set **authentication.mode** to **trust** to skip the password challenge and
delegate access-control checks to the host application.

Set **tls** to Node.js TLS key and certificate options to support PostgreSQL
SSL requests and direct TLS connections using PostgreSQL ALPN. Set
**requireTls: true** to require TLS before authentication.
The client can require TLS with **ssl: true**.

For network-facing services, bind to the intended interface, configure TLS,
use SCRAM authentication, and enforce authorization in the host application.

## Connections and limits

- **maxConnections** defaults to 100 accepted connections, including clients
  that are still starting up. Set it to 0 for unlimited connections.
- **authenticationTimeoutMs** defaults to 60 seconds and covers startup and
  authentication. Set it to 0 to disable this deadline.
- Startup packets are limited to 10 KB. Authentication messages are limited
  to 64 KB.
- **maxMessageBytes** defaults to 64 MiB. Set **maxBufferedBytes** to control
  how much incoming data can be buffered.

The server listens on TCP by default. Set **socketPath** to bind an exact
Unix socket path. You can also set **host** to a Unix socket directory; the
server uses PostgreSQL's standard socket filename for the selected port.

## Session lifecycle

Use **sendNotification()** and **sendNotice()** on a session context to deliver
asynchronous messages to that connection. The application selects the
recipients for notifications. Messages sent during **onConnect** are delivered
after startup completes.

~~~ts
await context.sendNotification('events', 'ready');
await context.sendNotice('Import complete', { detail: '42 rows received' });
~~~

**onConnect** runs after authentication. **onClose** runs when that session
ends. **onError** receives server errors, with session context when
available. Update **context.transactionStatus** when the host engine changes
the transaction state.

The server supports protocol versions **3.0** and **3.2**. By default, it
can negotiate 3.2 when the client supports it. Set **protocolVersion** to
**3.0** to cap the server at that version.

Closing a prepared statement also closes its portals. Closing an unknown
statement or portal succeeds. A simple query releases the unnamed statement
and portal, and an empty extended query returns an empty query response.
