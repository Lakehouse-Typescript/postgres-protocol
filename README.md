# postgres-protocol

`postgres-protocol` is a TypeScript library for PostgreSQL frontend/backend protocol clients and servers in Node.js. It provides TCP framing, TLS negotiation, SCRAM-SHA-256 authentication, simple queries, extended queries, prepared statements, portals, result formats, and cancellation keys.

The host application supplies query execution, transaction behavior, and prepared-query metadata through callbacks. This lets the wire server connect clients such as `psql` and PostgreSQL drivers to an application-specific engine.

## Quick start

Install Node.js 22.15 or later, then install the package:

```sh
npm install postgres-protocol
```

Create a server with SCRAM authentication and a query handler:

```ts
import { createPostgresProtocolServer, createScramVerifier } from 'postgres-protocol';

const verifier = createScramVerifier(process.env.PG_PASSWORD ?? '');

const server = createPostgresProtocolServer({
  host: '127.0.0.1',
  port: 5433,
  authentication: {
    mode: 'scram-sha-256',
    getVerifier: ({ user }) => user === 'demo' ? verifier : null,
  },
  describe: ({ query, parameterTypes }) => ({
    parameterTypes,
    ...(query.trim().toLowerCase().startsWith('select')
      ? { columns: [{ name: 'result', typeOid: 25, typeSize: -1 }] }
      : {}),
  }),
  execute: async ({ input }) => {
    if (input.query.trim().toLowerCase() === 'select 1') {
      return {
        commandTag: 'SELECT 1',
        columns: [{ name: 'result', typeOid: 25, typeSize: -1 }],
        rows: [['1']],
      };
    }
    return { commandTag: 'OK' };
  },
});

await server.listen();
```

Connect with a PostgreSQL client:

```sh
PGPASSWORD="$PG_PASSWORD" psql "host=127.0.0.1 port=5433 user=demo dbname=demo"
```

Configure `tls` with Node.js TLS key and certificate options to accept SSLRequest upgrades. Set `requireTls: true` to require TLS before authentication. Select `authentication: { mode: 'trust' }` for environments where the host application performs access control outside the wire connection.

The server listens on TCP by default. Set `host` to a Unix socket directory such as `/var/run/postgresql` to listen at `.s.PGSQL.<port>` in that directory, or set `socketPath` to bind an exact socket path.

## Client

`PostgresProtocolClient` connects to an existing PostgreSQL server. It negotiates TLS when configured, authenticates with SCRAM-SHA-256, MD5, or clear-text password authentication over TLS, and supports simple and parameterized extended queries.

```ts
import { PostgresProtocolClient } from 'postgres-protocol';

const client = await PostgresProtocolClient.connect({
  host: '127.0.0.1',
  port: 5432,
  user: 'demo',
  ...(process.env.PG_PASSWORD === undefined ? {} : { password: process.env.PG_PASSWORD }),
  database: 'demo',
  ssl: 'prefer',
});

const [result] = await client.query('select $1::int4 as value', [42]);
console.log(result?.rows[0]?.[0]);
await client.close();
```

Use `ssl: true` or a TLS options object to require TLS. `ssl: 'prefer'` requests TLS and continues without it only when the server declines the SSLRequest. Parameterized queries use PostgreSQL's extended-query protocol; values are sent separately from SQL text.

Primitive query parameters use text format. Pass a `BoundParameter` to choose a PostgreSQL type OID and text or binary format for an individual value:

```ts
const value = Buffer.alloc(4);
value.writeInt32BE(42);
await client.query('select $1::int4', [{ value, format: 1, typeOid: 23 }]);
```

`query()` buffers returned rows. Use `queryStream()` when results should be processed as they arrive. It awaits each callback before reading the next row, so slow processing applies backpressure. Each callback receives the result-set index, column metadata, and row values; the method resolves with command summaries after the query completes.

```ts
const summaries = await client.queryStream('select id, payload from events', async ({ columns, row }) => {
  console.log(columns.map((column) => column.name), row);
});
console.log(summaries.map(({ commandTag, rowCount }) => ({ commandTag, rowCount })));
```

Use `prepare()` to reuse a named server-side statement. The client generates a unique name unless you supply one, and `execute()` binds fresh values for each run:

```ts
const statement = await client.prepare('select $1::int4 as value', { parameterTypes: [23] });
const [result] = await statement.execute([42]);
console.log(result?.rows[0]?.[0]);
await statement.close();
```

Set parameter OIDs in `prepare()` when a query needs explicit types. Binary `BoundParameter` values use the matching OID from the prepared statement.

For a local server, set `host` to the Unix socket directory and `port` to the PostgreSQL port. Set `socketPath` when connecting to an exact socket path.

`PostgresProtocolPool` manages reusable SQL connections. `max` sets the connection limit, `idleTimeoutMs` controls how long unused connections remain open, and `acquireTimeoutMs` limits how long a caller waits for a lease. Defaults are 10 connections and 30 seconds for both timeouts. Use `connect()` or `withConnection()` when several commands need to share one session, such as a transaction:

```ts
import { PostgresProtocolPool } from 'postgres-protocol';

const pool = new PostgresProtocolPool({
  host: '127.0.0.1',
  port: 5432,
  user: 'demo',
  ...(process.env.PG_PASSWORD === undefined ? {} : { password: process.env.PG_PASSWORD }),
  database: 'demo',
  max: 12,
});

await pool.withConnection(async (connection) => {
  await connection.query('BEGIN');
  await connection.query('UPDATE accounts SET active = true WHERE id = $1', [42]);
  await connection.query('COMMIT');
});

await pool.end();
```

The pool also provides `queryStream()`, `copyFrom()`, and `copyTo()`. Each convenience method leases one connection for the operation; `connect()` keeps one session available for a sequence of commands.

`copyFrom()` and `copyTo()` stream raw COPY data as byte chunks. The returned `ClientCopyResult` includes the overall and per-column formats, command tag, and row count when the server reports it. The `copyTo()` callback is awaited for each chunk, so its completion controls read backpressure.

```ts
import { Readable } from 'node:stream';

const result = await client.copyFrom(
  'COPY events (id, payload) FROM STDIN WITH (FORMAT csv)',
  Readable.from([Buffer.from('1,hello\n')]),
);
console.log(result.commandTag, result.rowCount, result.response);

const chunks: Buffer[] = [];
await client.copyTo('COPY events TO STDOUT WITH (FORMAT csv)', (chunk) => {
  chunks.push(chunk);
});
console.log(Buffer.concat(chunks).toString('utf8'));
```

The client defaults to PostgreSQL protocol 3.0 for compatibility with older servers. Set `protocolVersion: '3.2'` to request the current protocol version; the client accepts a server's negotiated 3.0 fallback. The server accepts both versions and defaults to 3.2.

## Query results

The `execute` callback receives the query text, bound parameter bytes and formats, session context, and an `AbortSignal`. It returns one or more `QueryResult` values for the simple-query protocol. An extended-query portal returns one result set. Rows may be arrays or asynchronous iterables, so engines can stream large results.

Each result can include column metadata, rows, a command tag, and transaction status. Results with columns include a `commandTag` so clients receive the command's actual completion status. Results without columns can omit it and use the default `OK` tag. Text values can be returned as strings. A `Buffer` supplies the exact field bytes for the requested format. `FieldValue` can provide both text and binary representations:

```ts
{
  text: '42',
  binary: Buffer.from([0, 0, 0, 42]),
}
```

The optional `describe` callback supplies parameter type OIDs and result columns for Parse and Describe messages. The callback receives the query, declared parameter types, and session context.

`createScramVerifier(password, { salt, iterations })` creates a SCRAM-SHA-256 verifier. `parseScramVerifierString` reads PostgreSQL's stored verifier format, and `formatScramVerifier` serializes a verifier in that format. Reuse a verifier for the account rather than storing a plaintext password in the server configuration. Omitting `salt` generates a random salt; the default work factor is 4096 iterations.

## Replication

Connect with `replication: 'database'` for logical replication or `replication: 'physical'` for a raw WAL stream. `startLogicalReplication()` builds a quoted `START_REPLICATION` command for `pgoutput`, and `startPhysicalReplication()` starts physical WAL streaming. Both return an async iterable that yields WAL data, keepalives, and primary status updates. Use the stream methods to send standby acknowledgements, hot standby feedback, status requests, or a cancellation request. Call `end()` to finish CopyBoth cleanly and return the connection to query mode; `close()` destroys the connection immediately.

`PgOutputDecoder` parses logical replication messages and retains Relation and Type metadata across messages. Set its protocol options to match those used to start replication. `decodeAll()` handles a payload containing one or more pgoutput messages. `mapPgOutputTuple()` maps full tuples and replica-identity key tuples to column names while preserving each value's text, binary, null, or unchanged-TOAST marker. `startPgOutputReplication()` combines logical replication with the decoder and yields decoded pgoutput events alongside keepalives and other replication events:

```ts
import { mapPgOutputTuple, PostgresProtocolClient } from 'postgres-protocol';

const client = await PostgresProtocolClient.connect({
  host: '127.0.0.1',
  port: 5432,
  user: 'replicator',
  ...(process.env.PG_PASSWORD === undefined ? {} : { password: process.env.PG_PASSWORD }),
  database: 'demo',
  replication: 'database',
  ssl: 'prefer',
});

const options = {
  slotName: 'demo_slot',
  startLsn: '0/0',
  publicationNames: ['demo_publication'],
  protocolVersion: 4 as const,
  streaming: 'parallel' as const,
};
const stream = await client.startPgOutputReplication(options);

for await (const event of stream) {
  if (event.kind === 'pgoutput' && event.message.kind === 'insert') {
    const row = mapPgOutputTuple(event.message.relation, event.message.newTuple);
    console.log(row);
  } else if (event.kind === 'keepalive' && event.replyRequested) {
    // The stream automatically replies using its last acknowledged LSNs.
    console.log('Primary requested a status reply');
  }
}
```

Logical replication exposes the standard pgoutput message formats, including relation metadata, row changes, transaction boundaries, streaming segments, and two-phase events. Replication LSN acknowledgements should advance only after the corresponding changes are safely processed.

## Protocol reference

The package follows PostgreSQL's [frontend/backend protocol overview](https://www.postgresql.org/docs/current/protocol-overview.html), [message flow](https://www.postgresql.org/docs/current/protocol-flow.html), [message formats](https://www.postgresql.org/docs/current/protocol-message-formats.html), [streaming replication protocol](https://www.postgresql.org/docs/current/protocol-replication.html), [logical replication protocol](https://www.postgresql.org/docs/current/protocol-logical-replication.html), and [pgoutput message formats](https://www.postgresql.org/docs/current/protocol-logicalrep-message-formats.html). SCRAM password preparation follows [RFC 4013](https://www.rfc-editor.org/rfc/rfc4013.html). Low-level wire codecs are available from `postgres-protocol/wire`; backend message encoders and the pgoutput decoder are available from `postgres-protocol/output`; replication helpers are available from `postgres-protocol/replication`; authentication helpers are available from `postgres-protocol/auth`.

## Development

```sh
npm install
npm run typecheck
npm run build
```
