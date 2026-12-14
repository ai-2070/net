/**
 * Regression: a filtered subscription must advance past filtered windows.
 *
 * SDK audit 2026-10-11. When every event a poll fetched was filtered out,
 * the core still returns a `nextId` past that window (and `hasMore`).
 * `EventStream` only adopted `nextId` when events came back, so it re-read
 * the same window forever: `TypedChannel.subscribe()` (always filtered)
 * behind a run of non-matching events never delivered.
 */
import { describe, expect, it } from 'vitest';
import { EventStream } from '../src/stream';

type Resp = { events: { id: string; raw: string }[]; nextId: string | null; hasMore: boolean };

function bus(script: (cursor: string | undefined, call: number) => Resp) {
  const calls: (string | undefined)[] = [];
  return {
    calls,
    poll: async (req: { cursor?: string }) => {
      calls.push(req.cursor);
      if (calls.length > 20) throw new Error(`stream is stuck re-polling: ${calls}`);
      return script(req.cursor, calls.length);
    },
  };
}

const ev = (id: string) => ({ id, raw: id });
const opts = { filter: '{"x":1}', pollIntervalMs: 0, maxBackoffMs: 0 };

describe('EventStream cursor', () => {
  it('advances past windows whose events were all filtered out', async () => {
    const b = bus((cursor) => {
      const step = cursor === undefined ? 0 : Number(cursor.slice(1));
      return step < 3
        ? { events: [], nextId: `c${step + 1}`, hasMore: true }
        : { events: [ev('match')], nextId: 'c4', hasMore: false };
    });
    const stream = new EventStream(b as never, opts);
    for await (const e of stream) {
      expect(e.raw).toBe('match');
      break;
    }
    expect(b.calls).toEqual([undefined, 'c1', 'c2', 'c3']);
  });

  it('keeps its cursor when a stalled poll returns no nextId', async () => {
    const b = bus((_cursor, call) =>
      call === 1
        ? { events: [ev('a')], nextId: 'k1', hasMore: false }
        : call === 2
          ? { events: [], nextId: null, hasMore: false }
          : { events: [ev('b')], nextId: 'k2', hasMore: false },
    );
    const seen: string[] = [];
    for await (const e of new EventStream(b as never, opts)) {
      seen.push(e.raw);
      if (seen.length === 2) break;
    }
    expect(seen).toEqual(['a', 'b']);
    expect(b.calls).toEqual([undefined, 'k1', 'k1']);
  });
});

describe('EventStream resume', () => {
  it('exposes its cursor and resumes from SubscribeOpts.cursor', async () => {
    const b = bus((cursor) =>
      cursor === 'k1'
        ? { events: [ev('b')], nextId: 'k2', hasMore: false }
        : { events: [ev('a')], nextId: 'k1', hasMore: false },
    );
    const first = new EventStream(b as never, opts);
    for await (const e of first) {
      expect(e.raw).toBe('a');
      break;
    }
    expect(first.cursor).toBe('k1');
    const resumed = new EventStream(b as never, { ...opts, cursor: first.cursor });
    for await (const e of resumed) {
      expect(e.raw).toBe('b');
      break;
    }
  });
});

// Bug audit 2026-11-14 SDK-02: `stop()` was checked only before a poll, so
// the rest of a fetched batch, and the whole response of a poll in flight,
// still came out after it.
describe('EventStream stop', () => {
  it('yields nothing more of a fetched batch after stop', async () => {
    const b = bus(() => ({ events: [ev('a'), ev('b'), ev('c')], nextId: 'k1', hasMore: false }));
    const stream = new EventStream(b as never, opts);
    const it = stream[Symbol.asyncIterator]();
    expect((await it.next()).value?.raw).toBe('a');
    stream.stop();
    expect((await it.next()).done).toBe(true);
    expect(b.calls).toEqual([undefined]);
  });

  it('drops the response of a poll that was in flight at stop', async () => {
    let release!: () => void;
    const gate = new Promise<void>((r) => {
      release = r;
    });
    const b = {
      poll: async () => {
        await gate;
        return { events: [ev('late')], nextId: 'k1', hasMore: false };
      },
    };
    const stream = new EventStream(b as never, opts);
    const it = stream[Symbol.asyncIterator]();
    const pending = it.next();
    stream.stop();
    release();
    expect((await pending).done).toBe(true);
  });
});

// Code review on PR #1599: `cursor` moved past a fetched batch before the
// batch's first event was yielded, so a stream stopped (or broken out of)
// partway through it resumed after the batch and lost the rest. It now
// moves as the batch's last event is yielded.
describe('EventStream cursor across a stop', () => {
  const batches = () =>
    bus((cursor) =>
      cursor === 'k1'
        ? { events: [ev('d')], nextId: 'k2', hasMore: false }
        : { events: [ev('a'), ev('b'), ev('c')], nextId: 'k1', hasMore: false },
    );

  it('stays at the batch when stop lands mid-batch, and a resume loses none of it', async () => {
    const b = batches();
    const first = new EventStream(b as never, { ...opts, cursor: 'k0' });
    const it = first[Symbol.asyncIterator]();
    expect((await it.next()).value?.raw).toBe('a');
    first.stop();
    expect((await it.next()).done).toBe(true);
    expect(first.cursor).toBe('k0');

    const seen: string[] = [];
    for await (const e of new EventStream(b as never, { ...opts, cursor: first.cursor })) {
      seen.push(e.raw);
      if (seen.length === 4) break;
    }
    expect(seen).toEqual(['a', 'b', 'c', 'd']);
  });

  it('stays at the batch after a break mid-batch', async () => {
    const stream = new EventStream(batches() as never, { ...opts, cursor: 'k0' });
    for await (const e of stream) {
      expect(e.raw).toBe('a');
      break;
    }
    expect(stream.cursor).toBe('k0');
  });

  it('moves with the last event of the batch', async () => {
    const stream = new EventStream(batches() as never, { ...opts, cursor: 'k0' });
    const it = stream[Symbol.asyncIterator]();
    await it.next();
    await it.next();
    expect(stream.cursor).toBe('k0');
    expect((await it.next()).value?.raw).toBe('c');
    expect(stream.cursor).toBe('k1');
  });
});
