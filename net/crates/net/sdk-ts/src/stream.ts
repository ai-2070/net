/**
 * Async streaming event consumption.
 */

import type { Net as NapiNet } from '@net-mesh/core';
import type { StoredEvent, SubscribeOpts } from './types';

// Starting backoff for idle polls and the inter-poll wait on
// partial-batch responses. `1` would have us re-issue an FFI poll
// hundreds of times per second on a near-drained stream that returns
// 1-2 events per call; `5` keeps us at a 200/s ceiling on that path
// while still feeling instant. Saturated streams (full `limit`
// batches) skip the sleep entirely and continue to drain at full
// speed.
const DEFAULT_POLL_INTERVAL = 5;
const DEFAULT_MAX_BACKOFF = 100;
const DEFAULT_LIMIT = 100;

/**
 * An async iterable stream of events from the bus.
 *
 * Uses adaptive polling — tight loop when events flow, exponential
 * backoff when idle.
 *
 * @example
 * ```typescript
 * for await (const event of node.subscribe({ limit: 100 })) {
 *   console.log(event.raw);
 * }
 * ```
 */
export class EventStream implements AsyncIterable<StoredEvent> {
  private bus: NapiNet;
  private opts: Required<Omit<SubscribeOpts, 'cursor'>>;
  private position?: string;
  private aborted = false;

  constructor(bus: NapiNet, opts: SubscribeOpts = {}) {
    this.bus = bus;
    this.opts = {
      limit: opts.limit ?? DEFAULT_LIMIT,
      filter: opts.filter ?? '',
      ordering: opts.ordering ?? 'none',
      pollIntervalMs: opts.pollIntervalMs ?? DEFAULT_POLL_INTERVAL,
      maxBackoffMs: opts.maxBackoffMs ?? DEFAULT_MAX_BACKOFF,
    };
    this.position = opts.cursor;
  }

  /**
   * The resume point after the batch this stream most recently FETCHED —
   * pass it as `SubscribeOpts.cursor` to start a new stream there instead
   * of from the beginning. Batch-granular: events of that batch not yet
   * yielded when the stream stopped are not re-delivered.
   */
  get cursor(): string | undefined {
    return this.position;
  }

  /**
   * Stop the stream. Takes effect at once: no event is yielded after
   * `stop()`, neither the rest of a batch already fetched nor the response
   * of a poll in flight (and, per `cursor`, those are not re-delivered).
   */
  stop(): void {
    this.aborted = true;
  }

  async *[Symbol.asyncIterator](): AsyncIterableIterator<StoredEvent> {
    let backoff = this.opts.pollIntervalMs;

    while (!this.aborted) {
      const response = await this.bus.poll({
        limit: this.opts.limit,
        cursor: this.position,
        filter: this.opts.filter || undefined,
        ordering: this.opts.ordering,
      });
      // A stop that landed during the poll drops its response (bug audit
      // 2026-11-14 SDK-02).
      if (this.aborted) return;

      // Adopt the core's cursor on EVERY poll, not only when events came
      // back: a filtered poll whose whole window was filtered out still
      // advances `nextId` past it (and sets `hasMore`). Dropping it re-read
      // the same window forever, so a filtered subscription behind a run of
      // non-matching events never delivered (SDK audit 2026-10-11). A null
      // `nextId` keeps the current cursor rather than restarting.
      if (response.nextId != null) {
        this.position = response.nextId;
      }

      if (response.events.length > 0) {
        backoff = this.opts.pollIntervalMs;

        for (const event of response.events) {
          // Checked before every yield: a stop between two events of one
          // batch ends the stream there.
          if (this.aborted) return;
          yield {
            id: event.id,
            raw: event.raw,
            rawBytes: event.rawBytes,
            insertionTs: event.insertionTs,
            shardId: event.shardId,
          };
        }

        // Partial-batch sleep: a poll that returned fewer than `limit`
        // events has drained (or nearly drained) the bus; re-issuing
        // immediately would just spam FFI calls for trickle streams.
        // A full-batch response means more events are queued, so we
        // skip the sleep and loop tight to keep up.
        if (response.events.length < this.opts.limit) {
          await sleep(this.opts.pollIntervalMs);
        }
      } else if (response.hasMore) {
        // Everything fetched was filtered out but the core advanced past
        // it: keep paging forward without idling.
        backoff = this.opts.pollIntervalMs;
      } else {
        // Exponential backoff when idle.
        await sleep(backoff);
        backoff = Math.min(backoff * 2, this.opts.maxBackoffMs);
      }
    }
  }
}

/**
 * A typed async iterable stream that deserializes events into `T`.
 *
 * @example
 * ```typescript
 * interface TokenEvent { token: string; index: number; }
 * for await (const token of node.subscribe<TokenEvent>({ limit: 100 })) {
 *   console.log(token.token, token.index);
 * }
 * ```
 */
export class TypedEventStream<T> implements AsyncIterable<T> {
  private inner: EventStream;
  private parse: (raw: string) => T;

  constructor(bus: NapiNet, opts: SubscribeOpts = {}, parse?: (raw: string) => T) {
    this.inner = new EventStream(bus, opts);
    this.parse = parse ?? ((raw: string) => JSON.parse(raw) as T);
  }

  /** Stop the stream. */
  stop(): void {
    this.inner.stop();
  }

  /** See {@link EventStream.cursor}. */
  get cursor(): string | undefined {
    return this.inner.cursor;
  }

  async *[Symbol.asyncIterator](): AsyncIterableIterator<T> {
    for await (const event of this.inner) {
      yield this.parse(event.raw);
    }
  }
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}
