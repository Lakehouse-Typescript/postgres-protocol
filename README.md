# Postgres Protocol - Build PostgreSQL wire clients and servers in TypeScript

Run parameterized queries, stream rows and follow changes from PostgreSQL in Node.js. If you’re building a query engine, the server API lets `psql` and PostgreSQL drivers connect to it.

Node.js 22.15+ · [`postgres-protocol` on npm](https://www.npmjs.com/package/postgres-protocol) · [Quick start](#quick-start) · [Install from source](#install-from-source) · [Check a parameter round trip](#check-a-parameter-round-trip) · [Features](https://github.com/Lakehouse-Typescript/postgres-protocol/blob/main/FEATURES.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

<a id="install"></a>

## Quick start

Send a parameterized query to a local PostgreSQL server and check the returned value. Start by installing the wire client.

~~~sh
npm install postgres-protocol
~~~

To try both sides of the connection, [start a local server and query it](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs/blob/main/docs/guides/postgres-local.md) with `postgres-database` and this client. The server picks a free port and stops after the query.

## Connect to PostgreSQL

For this example, you’ll need a PostgreSQL server at `127.0.0.1:5432` with TLS and a trusted certificate. Use a `demo` database and a `demo` user. If the server requires a password, set `PG_PASSWORD` in your shell.

Save this as `query.mjs` and run `node query.mjs`. You’ll get `42` back as text. Try another integer by changing `[42]` and keeping the SQL as written.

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

PostgreSQL uses text format by default here. Values arrive as strings, buffers or `null`. The [client guide](docs/client.md) covers prepared statements, streaming queries, COPY, notifications, cancellation and connection pools.

## Build a PostgreSQL server

Supply query handlers for your engine and choose authentication and TLS settings. The [server example](docs/examples.md#build-a-postgresql-server) accepts `SELECT 1` from psql.

## Replicate PostgreSQL changes

Connect a client with replication enabled, then use
`startPgOutputReplication()` to read decoded logical changes. The
[replication guide](docs/replication.md) covers slots, publications, WAL
positions, and acknowledgements.

## Check a parameter round trip

In the [local client and server example](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs/blob/main/docs/guides/postgres-local.md), the client binds `41` to `$1` and receives `42`. Change just the bound value to `99` and check for `100` using the same SQL.

[Client and pool API](docs/client.md) · [Server API](docs/server.md) · [Development](docs/development.md)

## Install from source

Run these commands from the repository root to test the package in a temporary project. The final command prints `PostgresProtocolClient`, confirming that the installed package exports it.

```sh
npm install
app=$(mktemp -d)
npm pack --silent --pack-destination "$app"
npm --prefix "$app" install "$app"/*.tgz
(cd "$app" && node --input-type=module -e "import { PostgresProtocolClient } from 'postgres-protocol'; console.log(PostgresProtocolClient.name)")
```
