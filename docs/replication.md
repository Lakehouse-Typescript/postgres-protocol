# PostgreSQL replication

The client supports physical WAL streams and logical replication. Logical
replication can return raw WAL messages or decoded **pgoutput** events.

PostgreSQL must be configured for the replication mode you use. Logical
replication needs logical WAL enabled, a replication role, an existing slot
that uses the pgoutput plugin, and a publication. Physical replication needs
a replication role and, when selected, an existing physical slot. See the
[logical replication guide](https://www.postgresql.org/docs/current/logical-replication.html)
for server setup.

## Decode pgoutput changes

Use **replication: 'database'** to open a logical replication connection.
Pass the database name, an existing slot, a starting LSN, and one or more
publication names:

~~~ts
import {
  mapPgOutputTuple,
  PostgresProtocolClient,
} from 'postgres-protocol';

const client = await PostgresProtocolClient.connect({
  host: '127.0.0.1',
  port: 5432,
  user: 'replicator',
  ...(process.env.PG_PASSWORD === undefined
    ? {}
    : { password: process.env.PG_PASSWORD }),
  database: 'app',
  replication: 'database',
  ssl: true,
});

const stream = await client.startPgOutputReplication({
  slotName: 'app_slot',
  startLsn: '0/0',
  publicationNames: ['app_publication'],
});

for await (const event of stream) {
  if (event.kind !== 'pgoutput') {
    continue;
  }

  if (event.message.kind === 'insert') {
    const row = mapPgOutputTuple(
      event.message.relation,
      event.message.newTuple,
    );
    console.log(row);
  }
}

await client.close();
~~~

PostgreSQL starts at whichever is later: the requested LSN or the slot's
**confirmed_flush_lsn**. With a new slot, **0/0** lets PostgreSQL start from
the slot's consistent point. Before resuming an existing slot, compare its
confirmed position with the LSN your consumer safely stored. This check
helps you choose whether to resume or recover from a known checkpoint.

Each decoded event has **kind: 'pgoutput'** and contains a decoded message,
the WAL start and end positions, and the server timestamp. Messages include
transaction boundaries, relation metadata, inserts, updates, deletes,
truncates, logical messages, and protocol-version-specific streaming and
two-phase events.

**PgOutputDecoder** retains Relation and Type messages so later row changes
can refer to the same metadata. **mapPgOutputTuple()** maps a full row or a
replica-identity key tuple to column names. Tuple values keep their format:
text, binary, null, or unchanged TOAST.

For streamed transactions, a change's **xid** can identify a subtransaction.
Use the enclosing **streamStart** event to associate it with the top level
transaction, and handle **streamAbort** for rolled back subtransactions.

## Read raw WAL messages

Use **startLogicalReplication()** when your application needs the raw
replication stream. It returns an async iterable of:

- **xlogData** with the WAL start and end positions, server time, and raw
  payload bytes.
- **keepalive** messages from the primary.
- **primaryStatus** updates when supported by the server.
- **unknown** messages that preserve an unrecognized message type and data.

Set **protocolVersion**, **streaming**, **twoPhase**, **binary**, and
**pluginOptions** to match the logical decoding plugin and PostgreSQL setup.
The pgoutput protocol supports versions 1 through 4.

## Read physical WAL

Connect with **replication: 'physical'**, then call
**startPhysicalReplication()**:

~~~ts
const client = await PostgresProtocolClient.connect({
  host: '127.0.0.1',
  port: 5432,
  user: 'replicator',
  ...(process.env.PG_PASSWORD === undefined
    ? {}
    : { password: process.env.PG_PASSWORD }),
  replication: 'physical',
  ssl: true,
});

const stream = await client.startPhysicalReplication({
  startLsn: '0/0',
});

for await (const message of stream) {
  if (message.kind === 'xlogData') {
    await storeWalChunk(message.data);
    await stream.sendStandbyStatusUpdate({
      writeLsn: message.walEnd,
      flushLsn: message.walEnd,
      applyLsn: message.walEnd,
    });
  }
}

await client.close();
~~~

Define **storeWalChunk()** in your application so it persists the bytes before
you acknowledge their LSN.

## Acknowledge progress

Call **sendStandbyStatusUpdate()** with write, flush, and apply LSNs. The
values must not move backward and must satisfy **write >= flush >= apply**:

- **writeLsn**: WAL received by your consumer.
- **flushLsn**: WAL safely stored.
- **applyLsn**: changes applied to the destination.

Advance each position only after the matching work is complete. PostgreSQL
can resend recent changes after a server crash, so make destination writes
idempotent or track LSNs to identify changes that were already applied.
When the primary requests a keepalive reply, the stream automatically sends
the last acknowledged positions.

Call **sendHotStandbyFeedback()** to send xmin feedback when your consumer
needs it. Call **requestPrimaryStatusUpdate()** to ask the primary for a
status update.

## End a stream

Call **await stream.end()** to finish the COPY BOTH exchange cleanly and
return the connection to query mode. **await stream.close()** destroys the
connection immediately. A **for await** loop also ends the stream cleanly
when it exits early.

Replication acknowledgements are part of data safety. Persist or apply
changes before advancing the matching LSN.

For exact wire message and start-position rules, see PostgreSQL's
[streaming replication protocol](https://www.postgresql.org/docs/current/protocol-replication.html)
and [logical replication protocol](https://www.postgresql.org/docs/current/protocol-logical-replication.html).
