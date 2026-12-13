# Development

Use Node.js 22.15 or later.

## Install and run checks

~~~sh
npm ci
npm run typecheck
npm test
~~~

**npm test** builds the TypeScript project, then runs the Node.js test suite.
The protocol tests run without a PostgreSQL service. Integration checks start
when you provide the matching environment variable.

## PostgreSQL integration checks

Set **POSTGRES_TEST_URL** to run client interoperability checks against a
PostgreSQL server. These checks cover extended queries, prepared statements,
streaming, COPY, and timestamp handling.

Set **POSTGRES_REPLICATION_TEST_URL** to run physical replication shutdown
and stream checks. The database role needs physical replication permission,
and the server must allow **pg_switch_wal()**.

Set **POSTGRES_PROTOCOL_PSQL_TEST=1** to run the server interoperability
check with psql 16 or later.

~~~sh
POSTGRES_TEST_URL="postgresql://user@127.0.0.1:5432/postgres" \
POSTGRES_REPLICATION_TEST_URL="postgresql://replicator@127.0.0.1:5432/postgres" \
npm test
~~~

The test runner skips each integration check when its environment variable
is not set.
