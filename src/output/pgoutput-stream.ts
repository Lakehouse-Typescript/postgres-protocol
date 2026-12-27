import type { HotStandbyFeedback, PgOutputDecoderOptions, PgOutputReplicationEvent, StartLogicalReplicationOptions, StandbyStatusUpdate } from '../types.js';
import { PgOutputDecoder } from './pgoutput.js';
import { PostgresReplicationStream } from '../replication/stream.js';

export class PgOutputReplicationStream implements AsyncIterableIterator<PgOutputReplicationEvent> {
  private readonly decoder: PgOutputDecoder;
  private readonly pending: (PgOutputReplicationEvent | undefined)[] = [];
  private pendingHead = 0;
  private reading = false;

  constructor(
    private readonly replication: PostgresReplicationStream,
    options: StartLogicalReplicationOptions,
    encoding = 'UTF8',
  ) {
    const decoderOptions: PgOutputDecoderOptions = {
      encoding,
      ...(options.protocolVersion === undefined ? {} : { protocolVersion: options.protocolVersion }),
      ...(options.streaming === undefined ? {} : { streaming: options.streaming }),
      ...(options.twoPhase === undefined ? {} : { twoPhase: options.twoPhase }),
    };
    this.decoder = new PgOutputDecoder(decoderOptions);
  }

  [Symbol.asyncIterator](): AsyncIterableIterator<PgOutputReplicationEvent> {
    return this;
  }

  getRelation(id: number) {
    return this.decoder.getRelation(id);
  }

  getType(oid: number) {
    return this.decoder.getType(oid);
  }

  async next(): Promise<IteratorResult<PgOutputReplicationEvent>> {
    if (this.reading) {
      throw new Error('PgOutputReplicationStream only supports one active read');
    }
    this.reading = true;
    try {
      const pending = this.takePending();
      if (pending !== undefined) {
        return { done: false, value: pending };
      }

      try {
        for (;;) {
          const result = await this.replication.next();
          if (result.done) {
            return { done: true, value: undefined };
          }
          const message = result.value;
          if (message.kind !== 'xlogData') {
            return { done: false, value: message };
          }
          for (const decoded of this.decoder.decodeAll(message.data)) {
            this.pending.push({
              kind: 'pgoutput',
              walStart: message.walStart,
              walEnd: message.walEnd,
              serverTime: message.serverTime,
              message: decoded,
            });
          }
          const next = this.takePending();
          if (next !== undefined) {
            return { done: false, value: next };
          }
        }
      } catch (cause) {
        await this.replication.close().catch(() => undefined);
        throw cause;
      }
    } finally {
      this.reading = false;
    }
  }

  private takePending(): PgOutputReplicationEvent | undefined {
    const value = this.pending[this.pendingHead];
    if (value === undefined) return undefined;
    this.pending[this.pendingHead++] = undefined;
    if (this.pendingHead === this.pending.length) {
      this.pending.length = 0;
      this.pendingHead = 0;
    } else if (this.pendingHead >= 1024 && this.pendingHead * 2 >= this.pending.length) {
      this.pending.splice(0, this.pendingHead);
      this.pendingHead = 0;
    }
    return value;
  }

  async sendStandbyStatusUpdate(update: StandbyStatusUpdate): Promise<void> {
    await this.replication.sendStandbyStatusUpdate(update);
  }

  async sendHotStandbyFeedback(feedback: HotStandbyFeedback): Promise<void> {
    await this.replication.sendHotStandbyFeedback(feedback);
  }

  async requestPrimaryStatusUpdate(timestamp?: bigint): Promise<void> {
    await this.replication.requestPrimaryStatusUpdate(timestamp);
  }

  async cancel(): Promise<void> {
    await this.replication.cancel();
  }

  /** Calls `end()` at the end of an `await using` scope. */
  [Symbol.asyncDispose](): Promise<void> {
    return this.end();
  }

  async end(): Promise<void> {
    this.pending.length = 0;
    this.pendingHead = 0;
    await this.replication.end();
  }

  async close(): Promise<void> {
    this.pending.length = 0;
    this.pendingHead = 0;
    await this.replication.close();
  }

  async return(): Promise<IteratorResult<PgOutputReplicationEvent>> {
    await this.end();
    return { done: true, value: undefined };
  }

  async throw(error?: unknown): Promise<IteratorResult<PgOutputReplicationEvent>> {
    await this.close();
    throw error;
  }
}
