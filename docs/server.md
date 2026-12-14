# PostgreSQL protocol server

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
    if (input.query.trim().toLowerCase() === 'select 1') {
      return { commandTag: 'SELECT 1', columns, rows: [['1']] };
    }
    return { commandTag: 'OK' };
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

A result can include **columns**, **rows**, a **commandTag**, and
**transactionStatus**. A row is an array of values. Rows may be an array or
an **AsyncIterable**, so the server can send large results without building
them all in memory.

Text values can be strings. Use a **Buffer** for exact field bytes. Use
**FieldValue** when you have separate text and binary representations:

~~~ts
{
  text: '42',
  binary: Buffer.from([0, 0, 0, 42]),
}
~~~

For a result with columns, include its **commandTag**. A result without
columns can omit the tag; the server uses **OK**.

## Describe extended queries

PostgreSQL drivers ask for parameter types and result columns before running
an extended query. The **describe** callback receives SQL text, declared
parameter OIDs, and the session context. It returns parameter OIDs and,
when the query returns rows, column metadata.

Return the result columns from **describe** so the client receives a
**RowDescription** before the first row. Include a PostgreSQL type OID for
each result column; for example, OID 25 is **text**.

The **describe** callback is optional. Simple queries run as usual without it.
For an extended query, the server runs the bound query when the client asks to
describe its portal, derives the row metadata from that result, and reuses the
cached result when the client executes the portal. The **execute** callback may
run even if the client later skips Execute. Provide **describe** to return row
metadata while leaving execution until Execute.

## Authentication and TLS

The server supports two authentication modes:

- **scram-sha-256**: return a stored **ScramVerifier** from **getVerifier**.
  Use **createScramVerifier(password)** to create one. It generates a random
  salt and uses 4096 iterations by default.
- **trust**: accept the connection without a PostgreSQL password challenge.
  The host application supplies the access-control checks for this mode.

Set **tls** to Node.js TLS key and certificate options to support PostgreSQL
SSL requests. Set **requireTls: true** to require TLS before authentication.
The client can require TLS with **ssl: true**.

For network-facing services, bind to the intended interface, configure TLS,
use SCRAM authentication, and enforce authorization in the host application.

## Connections and limits

- **maxConnections** defaults to 100 accepted connections, including clients
  that are still starting up. Set it to 0 for no connection-count limit.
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

**onConnect** runs after authentication. **onClose** runs when that session
ends. **onError** receives server errors, with session context when
available. Update **context.transactionStatus** when the host engine changes
the transaction state.

The server supports protocol versions **3.0** and **3.2**. By default, it
can negotiate 3.2 when the client supports it. Set **protocolVersion** to
**3.0** to cap the server at that version.
