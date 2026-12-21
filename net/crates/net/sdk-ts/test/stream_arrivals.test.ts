/**
 * Perf audit 86: an idle `EventStream` waits through the binding's
 * `waitForArrivals`, with its backoff as the timeout, so an arrival ends the
 * wait early. On a binding without it, it sleeps as before.
 */
import { describe, expect, it } from 'vitest';
import { NetNode } from '../src/node';
import { EventStream } from '../src/stream';

type Resp = { events: { id: string; raw: string }[]; nextId: string | null; hasMore: boolean };
const empty: Resp = { events: [], nextId: null, hasMore: false };
const one: Resp = { events: [{ id: '1', raw: 'event' }], nextId: '1', hasMore: false };

// A backoff long enough that sleeping it would fail the time bounds below.
const opts = { pollIntervalMs: 5000, maxBackoffMs: 5000 };

describe('EventStream idle wait', () => {
  it('waits for arrivals instead of sleeping its backoff', async () => {
    let polls = 0;
    const waits: [string, number][] = [];
    const bus = {
      arrivalMark: () => `m${polls}`,
      waitForArrivals: async (mark: string, timeoutMs: number) => {
        waits.push([mark, timeoutMs]);
        return true;
      },
      poll: async () => (++polls === 1 ? empty : one),
    };
    const started = Date.now();
    for await (const e of new EventStream(bus as never, opts)) {
      expect(e.raw).toBe('event');
      break;
    }
    expect(Date.now() - started).toBeLessThan(2000);
    // The mark read before the empty poll, and the backoff as the timeout.
    expect(waits).toEqual([['m0', 5000]]);
  });

  it('sleeps on a binding without waitForArrivals', async () => {
    let polls = 0;
    const bus = { poll: async () => (++polls === 1 ? empty : one) };
    for await (const e of new EventStream(bus as never, { pollIntervalMs: 20, maxBackoffMs: 20 })) {
      expect(e.raw).toBe('event');
      break;
    }
    expect(polls).toBe(2);
  });
});

describe('Net.waitForArrivals (native)', () => {
  it('ends when the bus dispatches a batch, and times out otherwise', async () => {
    const node = await NetNode.create({ shards: 1, bufferCapacity: 1024 });
    const bus = (node as unknown as { bus: import('@net-mesh/core').Net }).bus;
    try {
      expect(await bus.waitForArrivals(bus.arrivalMark(), 50)).toBe(false);

      const mark = bus.arrivalMark();
      setTimeout(() => node.emitRaw('{"n":1}'), 100);
      const started = Date.now();
      expect(await bus.waitForArrivals(mark, 10_000)).toBe(true);
      expect(Date.now() - started).toBeLessThan(5000);

      await expect(bus.waitForArrivals('not a mark', 0)).rejects.toThrow();
    } finally {
      await node.shutdown();
    }
  });
});
