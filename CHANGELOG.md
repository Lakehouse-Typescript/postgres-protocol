# Changelog

## 0.3.0 (unreleased)

### Added

- Client access to the negotiated protocol version and unrecognized extensions.
- Server support for streaming COPY input and output.
- TLS channel binding for SCRAM client and server authentication.
- Direct TLS negotiation with PostgreSQL ALPN.
- Client and server support for function-call messages.
- Server support for bidirectional COPY streams.
- Session methods for sending notifications and notices.
- PostgreSQL client encodings and runtime encoding changes.
- OAuth bearer authentication and GSSAPI/SSPI provider hooks.
- GSS-encrypted connections and server password and MD5 authentication.

### Improved

- PostgreSQL protocol negotiation and extended query object lifecycles.
- Support for the full range of protocol parameter counts.
- Server error diagnostics and buffering of complete socket reads.
- Decoding streamed changes from PostgreSQL subtransactions.
- COPY input stops when the server reports an error.
- Cancellation connections use the configured transport encryption.
- Unexpected server exceptions return a generic client error while **onError**
  receives the original exception.
- Server examples return SQL errors for unsupported queries, with clearer
  guidance for SQLSTATEs and authentication modes.

## 0.2.0 — 2026-12-13

### Added

- Configurable server connection limits and startup/authentication deadlines.
- Protocol tests and optional PostgreSQL, replication, and psql integration
  checks.

### Improved

- Bounded buffering and backpressure for client and server message streams.
- DataRow encoding for large and multi-row results.
- SCRAM-SHA-256 password preparation with SASLprep.
- COPY and replication shutdown handling.
- Guides for client, server, replication, and development workflows.

