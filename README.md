# Postgres Protocol — PostgreSQL clients and servers

Build PostgreSQL wire protocol clients and servers in TypeScript for Node.js, with `COPY` and replication support.

Node.js 22.15.0+ · [`postgres-protocol` on npm][lh-pkg] · [Ecosystem][lh-hub]

[Quick start](#connect-to-postgresql) · [Features](https://github.com/Lakehouse-Typescript/postgres-protocol/blob/main/FEATURES.md) · [Guides](#guides) · [Development](#development) · [License](LICENSE)

Use the client to connect to PostgreSQL. Use the server to let tools such as
psql and PostgreSQL drivers connect to your application. The library handles
the PostgreSQL wire protocol; your application supplies SQL execution,
storage, transaction rules, and access control.

Requires Node.js 22.15 or later. The package is ESM and includes TypeScript
declarations.

## Install

~~~sh
npm install postgres-protocol
~~~

For a self-contained example, [start a local server and query it](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs/blob/main/docs/guides/postgres-local.md)
with `postgres-database` and this client. The server chooses a free port and
stops after the query.

## Connect to PostgreSQL

Use a TLS-enabled server on `127.0.0.1:5432` with a trusted certificate,
a `demo` database, and a `demo` user. Set `PG_PASSWORD` in your shell if
the server uses password authentication. Save this as `query.mjs` and run
`node query.mjs`. The query returns the text `42`. Change the value in
`[42]` to try another integer with the same parameterized statement.

~~~ts
import { PostgresProtocolClient } from 'postgres-protocol';

const client = await PostgresProtocolClient.connect({
  host: '127.0.0.1',
  port: 5432,
  user: 'demo',
  ...(process.env.PG_PASSWORD === undefined
    ? {}
    : { password: process.env.PG_PASSWORD }),
  database: 'demo',
  ssl: true,
});

try {
  const [result] = await client.query('SELECT $1::int4 AS value', [42]);
  console.log(result?.rows[0]?.[0]); // "42"
} finally {
  await client.close();
}
~~~

Query results use PostgreSQL's text format by default. Values arrive as
strings, buffers, or null. The client also supports prepared statements,
streaming queries, COPY, notifications, cancellation, and connection pools.
See the [client guide](docs/client.md).

For a large result, replace the query inside `try` with this loop.
`queryStream` waits for each callback before delivering the next row.
Await your destination write inside the callback to pace the reader.

~~~js
await client.queryStream('SELECT generate_series(1, 3)', async ({ row }) => {
  console.log(row[0]);
});
~~~

## Build a PostgreSQL server

The server connects PostgreSQL clients to your query handler. This small
example returns one row for SELECT 1:

~~~ts
import {
  createPostgresProtocolServer,
  createScramVerifier,
  PostgresError,
} from 'postgres-protocol';

const password = process.env.PG_PASSWORD;
if (password === undefined) {
  throw new Error('Set PG_PASSWORD before starting the example');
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

The [server guide](docs/server.md) explains authentication, TLS, query
descriptions, result values, and connection limits.

## Replicate PostgreSQL changes

Connect a client with replication enabled, then use
**startPgOutputReplication()** to read decoded logical changes. The
[replication guide](docs/replication.md) covers slots, publications, WAL
positions, and acknowledgements.

## Guides

- [Client: queries, COPY, prepared statements, and pools](docs/client.md)
- [Server: authentication, SQL callbacks, and TLS](docs/server.md)
- [Replication: physical WAL and decoded pgoutput](docs/replication.md)
- [Development and integration checks](docs/development.md)

## Import paths

The main package exports the client, pool, server, authentication helpers,
replication helpers, and shared types. Advanced integrations can import
focused modules:

- **postgres-protocol/client**
- **postgres-protocol/pool**
- **postgres-protocol/server**
- **postgres-protocol/replication**
- **postgres-protocol/output**
- **postgres-protocol/auth**
- **postgres-protocol/protocol** and **postgres-protocol/wire**
- **postgres-protocol/types**

## Protocol references

The implementation follows PostgreSQL's
[protocol overview](https://www.postgresql.org/docs/current/protocol-overview.html),
[message flow](https://www.postgresql.org/docs/current/protocol-flow.html),
[message formats](https://www.postgresql.org/docs/current/protocol-message-formats.html),
[streaming replication protocol](https://www.postgresql.org/docs/current/protocol-replication.html),
[logical replication protocol](https://www.postgresql.org/docs/current/protocol-logical-replication.html),
and [pgoutput message formats](https://www.postgresql.org/docs/current/protocol-logicalrep-message-formats.html).
SCRAM password preparation follows
[RFC 4013](https://www.rfc-editor.org/rfc/rfc4013.html).

## Resource cleanup

Use `await using` with `PostgresPreparedStatement`, `PostgresProtocolClient` and
`PostgresProtocolServer` to call `close()` on scope exit. Use `await using` with
`PgOutputReplicationStream` and `PostgresReplicationStream` to call `end()` on scope
exit.

Declare the connection before prepared statements and replication streams. Scope exit
ends replication and closes statements before closing the connection.

## Narrow caught errors

Import `isPostgresError` from `postgres-protocol` or
`postgres-protocol/errors`. `isPostgresError(error, '23505')` narrows
`error.code` to `'23505'`. Pass several values to match any of them, or just
`error` to match the class.

## Development

~~~sh
npm ci
npm run typecheck
npm test
~~~

The optional PostgreSQL and psql checks are described in the
[development guide](docs/development.md).

### Check replication order

The queue tests feed the connection many small socket chunks and drain a
large logical replication batch. They check the order of both byte delivery
and replication messages.

~~~sh
npm run build
node --test test/queue-regressions.test.js
~~~

[lh-pkg]: https://www.npmjs.com/package/postgres-protocol
[lh-hub]: https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs
