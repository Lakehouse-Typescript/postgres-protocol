import type { ClientCopyChunk, ClientCopySource } from './types.js';

// Snapshot a single view before the client queues the command or the pool waits
// for a connection. Iterables keep ownership until the server requests input.
export function captureCopySource(source: ClientCopySource): Iterable<ClientCopyChunk> | AsyncIterable<ClientCopyChunk> {
  if (typeof source === 'string') return [source];
  if (source instanceof Uint8Array) return [Buffer.from(source)];
  return source;
}
