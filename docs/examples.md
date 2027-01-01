# PostgreSQL wire protocol examples

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [Features](../FEATURES.md)

[Stream query results](#stream-query-results) · [Build a PostgreSQL server](#build-a-postgresql-server) · [Import paths](#import-paths) · [Protocol references](#protocol-references)

## Stream query results

Begin with the [client example](../README.md#connect-to-postgresql).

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

The [server guide](server.md) explains authentication, TLS, query
descriptions, result values, and connection limits.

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
`error.code` to `'23505'`. Pass `error` alone to match the class. Pass several values to match any one of them.

## Development

~~~sh
npm ci
npm run typecheck
npm test
~~~

The optional PostgreSQL and psql checks are described in the
[development guide](development.md).

### Check replication order

The queue tests feed the connection many small socket chunks and drain a
large logical replication batch. They check the order of both byte delivery
and replication messages.

~~~sh
npm run build
node --test test/queue-regressions.test.js
~~~
