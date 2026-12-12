import type { StartLogicalReplicationOptions, StartPhysicalReplicationOptions } from '../types.js';
import { formatPostgresLsn } from './lsn.js';

export function buildStartLogicalReplicationCommand(options: StartLogicalReplicationOptions): string {
  validateIdentifier(options.slotName, 'Replication slot name');
  if (options.publicationNames.length === 0) {
    throw new TypeError('At least one publication name is required');
  }
  for (const publicationName of options.publicationNames) {
    validateIdentifier(publicationName, 'Publication name');
  }
  const protocolVersion = options.protocolVersion ?? 1;
  if (!Number.isInteger(protocolVersion) || protocolVersion < 1 || protocolVersion > 4) {
    throw new RangeError('pgoutput protocolVersion must be 1, 2, 3, or 4');
  }
  if (options.streaming === true && protocolVersion < 2) {
    throw new RangeError('Streaming in-progress transactions requires pgoutput protocol version 2 or later');
  }
  if (options.streaming === 'parallel' && protocolVersion < 4) {
    throw new RangeError('Parallel pgoutput streaming requires protocol version 4');
  }
  if (options.twoPhase === true && protocolVersion < 3) {
    throw new RangeError('Two-phase replication requires pgoutput protocol version 3 or later');
  }
  const values = new Map<string, string>([
    ['proto_version', String(protocolVersion)],
    ['publication_names', options.publicationNames.map(quoteIdentifier).join(',')],
  ]);
  if (options.binary !== undefined) {
    values.set('binary', String(options.binary));
  }
  if (options.messages !== undefined) {
    values.set('messages', String(options.messages));
  }
  if (options.streaming !== undefined) {
    values.set('streaming', options.streaming === true ? 'on' : options.streaming === false ? 'off' : options.streaming);
  }
  if (options.twoPhase !== undefined) {
    values.set('two_phase', String(options.twoPhase));
  }
  if (options.origin !== undefined) {
    if (options.origin !== 'none' && options.origin !== 'any') {
      throw new TypeError('Logical replication origin must be "none" or "any"');
    }
    values.set('origin', options.origin);
  }
  for (const [name, value] of Object.entries(options.pluginOptions ?? {})) {
    validateIdentifier(name, 'Logical decoding option name');
    if (values.has(name)) {
      throw new TypeError('Logical decoding option is already set: ' + name);
    }
    values.set(name, String(value));
  }
  const pluginOptions = Array.from(values, ([name, value]) => quoteIdentifier(name) + ' ' + quoteLiteral(value)).join(', ');
  return 'START_REPLICATION SLOT ' + quoteIdentifier(options.slotName)
    + ' LOGICAL ' + formatPostgresLsn(options.startLsn)
    + ' (' + pluginOptions + ')';
}

export function buildStartPhysicalReplicationCommand(options: StartPhysicalReplicationOptions): string {
  const slot = options.slotName === undefined ? '' : ' SLOT ' + quoteIdentifier(validateAndReturn(options.slotName, 'Replication slot name'));
  let timeline = '';
  if (options.timeline !== undefined) {
    if (!Number.isInteger(options.timeline) || options.timeline < 1 || options.timeline > 0x7fff_ffff) {
      throw new RangeError('Timeline must be a positive 32-bit integer');
    }
    timeline = ' TIMELINE ' + String(options.timeline);
  }
  return 'START_REPLICATION' + slot + ' PHYSICAL ' + formatPostgresLsn(options.startLsn) + timeline;
}

function quoteIdentifier(value: string): string {
  return '"' + validateAndReturn(value, 'Identifier').replace(/"/g, '""') + '"';
}

function quoteLiteral(value: string): string {
  if (value.includes('\0')) {
    throw new TypeError('Logical decoding option values cannot contain a zero byte');
  }
  return "'" + value.replace(/'/g, "''") + "'";
}

function validateIdentifier(value: string, label: string): void {
  validateAndReturn(value, label);
}

function validateAndReturn(value: string, label: string): string {
  if (value.length === 0 || value.includes('\0')) {
    throw new TypeError(label + ' must be non-empty and contain no zero byte');
  }
  return value;
}
