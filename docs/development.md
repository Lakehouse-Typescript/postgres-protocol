# Development

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [Features](../FEATURES.md)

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

Set **POSTGRES_LOGICAL_TEST_URL** to run streamed logical replication checks.
The database needs logical WAL, an available replication slot, and a role that
can create tables, publications and logical replication slots.
Set **max_prepared_transactions** above zero to include two-phase decoding checks.

Set **POSTGRES_TLS_TEST_URL** to a PostgreSQL connection using SCRAM password
authentication over TLS. Set **POSTGRES_TLS_CA** to the certificate authority
file when the server uses a private CA.

Set **POSTGRES_OAUTH_TEST_URL** and **POSTGRES_OAUTH_TEST_TOKEN** to check
OAuth discovery against PostgreSQL 18 or later. Set **POSTGRES_OAUTH_TEST_CA**
when the server uses a private CA.

Set **POSTGRES_LATIN1_TEST_URL** to a LATIN1 database to check SQL_ASCII
connections against a server with a different text encoding.

Set **POSTGRES_GSS_TEST_URL** to a PostgreSQL server configured for GSS
authentication and encryption. The native check uses a C compiler and the
GSSAPI development headers and library. Configure a Kerberos credential cache
before running it. **POSTGRES_GSS_TEST_HOST** and **POSTGRES_GSS_TEST_SERVICE**
can select the service principal when it differs from the connection host and
the default service name **postgres**. The compiler accepts **CC**, **CFLAGS**,
and **LDFLAGS**.

Set **POSTGRES_PROTOCOL_PSQL_TEST=1** to run the server interoperability
checks with psql 16 or later, including channel-bound SCRAM.

~~~sh
POSTGRES_TEST_URL="postgresql://user@127.0.0.1:5432/postgres" \
POSTGRES_REPLICATION_TEST_URL="postgresql://replicator@127.0.0.1:5432/postgres" \
npm test
~~~

Set the corresponding environment variable to enable each integration check.

## Encoding tables

The conversion tables in **src/encoding-data.ts** are generated from PostgreSQL
conversions. To regenerate them, point **psql** at a UTF8 database and run

~~~sh
python3 scripts/generate-encoding-data.py --database postgres --output src/encoding-data.ts
~~~

The generator uses PostgreSQL's temporary schema and scans Unicode code points
and encoded byte sequences. Generation can take several minutes. The data
notices are in **docs/postgresql-license.txt**.
