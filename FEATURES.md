# Postgres Protocol features

[Quick start](README.md#connect-to-postgresql) · [postgres-protocol](README.md)

## Build a client

- Connect to PostgreSQL and run parameterized queries through the wire protocol.
- Share connections through a pool and drain active leases during shutdown.

## Serve a query engine

- Accept connections from PostgreSQL drivers and `psql`.
- Supply an execution callback that returns columns, rows and command tags to the client.

## Follow database changes

- Start logical replication with `pgoutput` and consume decoded events.
- Work with slots and publications and acknowledge processed WAL positions.

[Connect to PostgreSQL](README.md#connect-to-postgresql) · [Build a PostgreSQL server](README.md#build-a-postgresql-server) · [Replication guide](docs/replication.md)
