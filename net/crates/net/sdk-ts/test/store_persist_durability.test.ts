// persistStore's durability bookkeeping (BUG_AUDIT_2026_11_14 TSDK-01 /
// TSDK-07), against a fake RedEX file whose fsync the test completes or
// fails by hand. No native binding: `store-persist` uses only `append`,
// `sync` and `readRange`, and imports `RedexFile` as a type.

import { afterEach, describe, expect, it, vi } from 'vitest';

import type { RedexFile } from '../src/cortex';
import { persistStore, type PersistableDefinition } from '../src/store-persist';

interface Deferred {
  readonly promise: Promise<void>;
  resolve(): void;
  reject(error: Error): void;
}

function deferred(): Deferred {
  let resolve!: () => void;
  let reject!: (error: Error) => void;
  const promise = new Promise<void>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

/** A RedEX file whose fsyncs stay pending until the test settles them. */
function fakeFile() {
  const appended: Buffer[] = [];
  const syncs: Deferred[] = [];
  const sweeps = { count: 0 };
  let failAppends = 0;
  const file = {
    append(payload: Buffer): bigint {
      if (failAppends > 0) {
        failAppends -= 1;
        throw new Error('redex: append: disk full');
      }
      appended.push(payload);
      return BigInt(appended.length - 1);
    },
    sync(): Promise<void> {
      const d = deferred();
      syncs.push(d);
      return d.promise;
    },
    sweepRetention(): Promise<void> {
      sweeps.count += 1;
      return Promise.resolve();
    },
    readRange: () => [],
  };
  return {
    file: file as unknown as RedexFile,
    appended,
    syncs,
    sweeps,
    failNextAppends: (n: number) => {
      failAppends = n;
    },
  };
}

const definition: PersistableDefinition<{ n: number }> = {
  id: 'durability.test',
  version: 1,
  state: value => value as { n: number },
};

function store(initial: { n: number }) {
  let state = initial;
  return {
    definition,
    getState: () => state,
    set: (next: { n: number }) => {
      state = next;
    },
  };
}

/** Let the snapshotter's promise chain run up to its next pending fsync. */
const settle = async () => {
  for (let i = 0; i < 5; i += 1) await Promise.resolve();
};

afterEach(() => {
  vi.useRealTimers();
});

describe('persistStore durability (TSDK-01)', () => {
  it('counts a snapshot only once its fsync completes', async () => {
    const f = fakeFile();
    const saving = persistStore(store({ n: 1 }), { file: f.file, intervalMs: 0 });
    const flushed = saving.flush();
    await settle();
    expect(f.appended).toHaveLength(1);
    // Before the fix `file.sync()` dropped the native promise, so the
    // snapshot counted as saved, and a handoff's persist hook returned,
    // with its fsync still pending.
    expect(saving.snapshots).toBe(0);
    f.syncs[0]!.resolve();
    expect(await flushed).toBe(true);
    expect(saving.snapshots).toBe(1);
  });

  it('rejects a failed fsync, and an interval tick reports it to onError', async () => {
    vi.useFakeTimers();
    const errors: unknown[] = [];
    const f = fakeFile();
    const s = store({ n: 1 });
    const saving = persistStore(s, { file: f.file, intervalMs: 1000, onError: e => errors.push(e) });
    await vi.advanceTimersByTimeAsync(1000);
    expect(f.syncs).toHaveLength(1);
    f.syncs[0]!.reject(new Error('redex: sync: EIO'));
    await settle();
    expect(errors).toHaveLength(1);
    expect(saving.snapshots).toBe(0);

    // The document is still unsaved, so the next flush writes it again,
    // and its failure reaches the caller as a rejection.
    const flushed = saving.flush();
    await settle();
    f.syncs[1]!.reject(new Error('redex: sync: EIO'));
    await expect(flushed).rejects.toThrow('EIO');
    expect(f.appended).toHaveLength(2);
  });

  it('close resolves only after its final fsync', async () => {
    const f = fakeFile();
    const saving = persistStore(store({ n: 1 }), { file: f.file, intervalMs: 0 });
    let closed = false;
    const closing = saving.close().then(() => {
      closed = true;
    });
    await settle();
    expect(closed).toBe(false);
    f.syncs[0]!.resolve();
    await closing;
    expect(closed).toBe(true);
    expect(saving.snapshots).toBe(1);
  });

  it('runs one snapshot at a time, so a tick and a flush do not both write one document', async () => {
    vi.useFakeTimers();
    const f = fakeFile();
    const saving = persistStore(store({ n: 1 }), { file: f.file, intervalMs: 1000 });
    await vi.advanceTimersByTimeAsync(1000);
    const flushed = saving.flush();
    await settle();
    expect(f.appended).toHaveLength(1);
    f.syncs[0]!.resolve();
    expect(await flushed).toBe(false);
    expect(f.appended).toHaveLength(1);
    await saving.close();
  });

  it('coalesces interval ticks while a snapshot fsync is stalled', async () => {
    vi.useFakeTimers();
    const f = fakeFile();
    const s = store({ n: 1 });
    let reads = 0;
    const counted = { ...s, getState: () => ((reads += 1), s.getState()) };
    const saving = persistStore(counted, { file: f.file, intervalMs: 1000 });
    await vi.advanceTimersByTimeAsync(1000);
    expect(f.syncs).toHaveLength(1);
    // A long storage stall: 100 more intervals pass with the fsync pending.
    await vi.advanceTimersByTimeAsync(100_000);
    f.syncs[0]!.resolve();
    // A flush is serialized behind every queued run, so awaiting it drains
    // them all.
    expect(await saving.flush()).toBe(false);
    // The stalled snapshot, at most one trailing tick, and the flush. Before
    // the fix every tick queued its own run, each reading the document.
    expect(reads).toBeLessThanOrEqual(3);
    expect(f.appended).toHaveLength(1);
    await saving.close();
  });
});

describe('persistStore close retry (TSDK-07)', () => {
  it('a failed final snapshot leaves close retryable', async () => {
    const f = fakeFile();
    const saving = persistStore(store({ n: 1 }), { file: f.file, intervalMs: 0, sync: false });
    f.failNextAppends(1);
    await expect(saving.close()).rejects.toThrow('disk full');
    expect(f.appended).toHaveLength(0);
    // Before the fix the first close had already marked the snapshotter
    // closed, so this returned silently and the document was never saved.
    await saving.close();
    expect(f.appended).toHaveLength(1);
    expect(saving.snapshots).toBe(1);
    expect(await saving.flush()).toBe(false);
  });

  it('a failed final snapshot keeps the interval saving', async () => {
    vi.useFakeTimers();
    const f = fakeFile();
    const s = store({ n: 1 });
    const saving = persistStore(s, { file: f.file, intervalMs: 1000, sync: false, onError: () => {} });
    f.failNextAppends(1);
    await expect(saving.close()).rejects.toThrow('disk full');
    // Still open, so the periodic save keeps running and picks up the
    // unsaved document. Before the fix close() stopped the timer first.
    await vi.advanceTimersByTimeAsync(1000);
    expect(f.appended).toHaveLength(1);
    await saving.close();
  });

  it('sweeps the file with the first snapshot and every sixteenth after it', async () => {
    const f = fakeFile();
    const s = store({ n: 0 });
    const saving = persistStore(s, { file: f.file, intervalMs: 0, sync: false });
    for (let n = 1; n <= 17; n += 1) {
      s.set({ n });
      expect(await saving.flush()).toBe(true);
      expect(f.sweeps.count).toBe(n < 17 ? 1 : 2);
    }
    await saving.close();
  });

  it('a flush queued behind close does not write after it', async () => {
    const f = fakeFile();
    const s = store({ n: 1 });
    const saving = persistStore(s, { file: f.file, intervalMs: 0 });
    const closing = saving.close();
    await settle();
    expect(f.appended).toHaveLength(1);
    // Queued while close's final snapshot waits on its fsync, with a newer
    // document. It must not append once close has resolved.
    s.set({ n: 2 });
    const flushed = saving.flush();
    await settle();
    f.syncs[0]!.resolve();
    await closing;
    expect(await flushed).toBe(false);
    expect(f.appended).toHaveLength(1);
  });
});
