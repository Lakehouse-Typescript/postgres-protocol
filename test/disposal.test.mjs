import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  PostgresPreparedStatement,
  PostgresProtocolClient,
  PostgresProtocolServer,
  PgOutputReplicationStream,
  PostgresReplicationStream,
} from 'postgres-protocol';

for (const Resource of [PostgresPreparedStatement, PostgresProtocolClient, PostgresProtocolServer]) {
  test(`${Resource.name} forwards close failures on disposal`, async () => {
    const resource = Object.create(Resource.prototype);
    const failure = new Error('Cleanup failed');
    let calls = 0;
    resource.close = async () => {
      calls++;
      throw failure;
    };
    await assert.rejects(resource[Symbol.asyncDispose](), error => error === failure);
    assert.equal(calls, 1);
  });
}

for (const Resource of [PgOutputReplicationStream, PostgresReplicationStream]) {
  test(`${Resource.name} forwards end failures on disposal`, async () => {
    const resource = Object.create(Resource.prototype);
    const failure = new Error('Cleanup failed');
    let calls = 0;
    resource.end = async () => {
      calls++;
      throw failure;
    };
    await assert.rejects(resource[Symbol.asyncDispose](), error => error === failure);
    assert.equal(calls, 1);
  });
}
