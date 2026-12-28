# Postgres Protocol — PostgreSQL wire clients and servers for TypeScript

Send parameterized queries, stream rows and replicate changes from PostgreSQL in Node.js. The server API also lets psql and PostgreSQL drivers connect to your own query engine.

Node.js 22.15+ · [`postgres-protocol` on npm](https://www.npmjs.com/package/postgres-protocol) · [Quick start](#quick-start) · [Features](https://github.com/Lakehouse-Typescript/postgres-protocol/blob/main/FEATURES.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

<a id="install"></a>

## Quick start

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

~~~js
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

## Build a PostgreSQL server

Supply query handlers for your engine and choose authentication and TLS settings. The [server example](docs/examples.md#build-a-postgresql-server) accepts `SELECT 1` from psql.

## Replicate PostgreSQL changes

Connect a client with replication enabled, then use
`startPgOutputReplication()` to read decoded logical changes. The
[replication guide](docs/replication.md) covers slots, publications, WAL
positions, and acknowledgements.

[Client and pool API](docs/client.md) · [Server API](docs/server.md) · [Development](docs/development.md)
