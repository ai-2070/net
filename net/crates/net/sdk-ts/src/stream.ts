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
 * backoff when idle. An idle wait ends as soon as events arrive, so the
 * first event after a quiet spell is not held back by the backoff
 * (perf audit 86).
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
   * The resume point — pass it as `SubscribeOpts.cursor` to start a new
   * stream there instead of from the beginning. Batch-granular, and never
   * past an event this stream has not yielded: it moves past a fetched
   * batch as the batch's LAST event is yielded. A stream that stopped (or
   * was broken out of) partway through a batch resumes at the start of that
   * batch, so the events of it already yielded come again: at-least-once,
   * never lossy.
   */
  get cursor(): string | undefined {
    return this.position;
  }

  /**
   * Stop the stream. Takes effect at once: no event is yielded after
   * `stop()`, neither the rest of a batch already fetched nor the response
   * of a poll in flight. Neither is lost: `cursor` stays before both, so a
   * stream resumed from it delivers them.
   */
  stop(): void {
    this.aborted = true;
  }

  async *[Symbol.asyncIterator](): AsyncIterableIterator<StoredEvent> {
    let backoff = this.opts.pollIntervalMs;

    while (!this.aborted) {
      // Read before the poll, so events that arrive while it is in flight
      // end the idle wait after it at once.
      const mark = this.arrivalMark();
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
      //
      // A batch's cursor is adopted as its LAST event is yielded, not
      // before its first: a stop or `break` mid-batch must not move
      // `cursor` past events never yielded (code review on PR #1599).
      const adopt = () => {
        if (response.nextId != null) {
          this.position = response.nextId;
        }
      };
      if (response.events.length === 0) adopt();

      if (response.events.length > 0) {
        backoff = this.opts.pollIntervalMs;

        const last = response.events.length - 1;
        for (const [i, event] of response.events.entries()) {
          // Checked before every yield: a stop between two events of one
          // batch ends the stream there.
          if (this.aborted) return;
          if (i === last) adopt();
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
        // Exponential backoff when idle, cut short by any arrival.
        await this.idle(mark, backoff);
        backoff = Math.min(backoff * 2, this.opts.maxBackoffMs);
      }
    }
  }

  /**
   * The bus's arrival mark, or `undefined` for a binding without
   * `waitForArrivals` (an older native module, or a test double).
   */
  private arrivalMark(): string | undefined {
    const bus = this.bus as Partial<Pick<NapiNet, 'arrivalMark' | 'waitForArrivals'>>;
    if (typeof bus.arrivalMark !== 'function' || typeof bus.waitForArrivals !== 'function') {
      return undefined;
    }
    return bus.arrivalMark.call(this.bus);
  }

  /** Wait `ms`, or less if events arrive since `mark`. */
  private async idle(mark: string | undefined, ms: number): Promise<void> {
    if (mark === undefined) {
      await sleep(ms);
      return;
    }
    // `waitForArrivals` takes a u32 of milliseconds.
    const timeout = Math.min(Math.max(0, Math.round(ms)), 0xffff_ffff);
    await this.bus.waitForArrivals(mark, timeout);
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
