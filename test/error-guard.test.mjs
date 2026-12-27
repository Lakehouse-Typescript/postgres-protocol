import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  PostgresError, isPostgresError,
} from 'postgres-protocol/errors';
import { isPostgresError as fromRoot } from 'postgres-protocol';

test('isPostgresError matches the public class and code', () => {
  assert.equal(fromRoot, isPostgresError);
  const error = new PostgresError('Duplicate key', { code: '23505' });
  assert.ok(isPostgresError(error));
  assert.ok(isPostgresError(error, '23505'));
  assert.ok(isPostgresError(error, 'different', '23505'));
  assert.equal(isPostgresError(error, 'different'), false);
  assert.equal(isPostgresError({ code: '23505' }), false);
  assert.equal(isPostgresError(null), false);
});
