/**
 * `persistStore` / `restoreStore` — a dedicated host's store document,
 * snapshotted to RedEX and restored on start.
 *
 * ```ts
 * import { Redex, meshStoreTransport, persistStore, restoreStore } from '@net-mesh/sdk';
 * import { hostStore } from '@net-mesh/browser';
 *
 * const redex = new Redex({ persistentDir: './state' });
 * const file = redex.openFile('game/world', { persistent: true, retentionMaxEvents: 4n });
 * const restored = restoreStore(file, world);          // null on a first start
 * const host = hostStore({ definition: world, initialState: restored?.state ?? fresh(), … });
 * const saving = persistStore(host, { file, intervalMs: 5_000 });
 * // … on shutdown:
 * await saving.close();                                // one last durable snapshot, then stop
 * ```
 *
 * A snapshot is the whole document as JSON, tagged with the definition's id
 * and version. `persistStore` appends one on an interval **only when the
 * document changed** (the store keeps unchanged documents by identity, so
 * "changed" is one comparison), and again on `close()` / `flush()`. Keep the
 * file's retention small (`retentionMaxEvents`): only the newest snapshot is
 * ever read back, and older ones are only a fallback if the newest does not
 * validate. RedEX applies retention only when a file is swept, so
 * `persistStore` sweeps it now and then: the file holds the retained
 * snapshots and up to 16 more.
 *
 * `restoreStore` reads the retained snapshots newest first and returns the
 * first whose id and version match the definition AND that passes its
 * `state` validator. A snapshot from another store or another version is
 * skipped, never coerced: migrations between versions are the application's.
 *
 * Structural, like {@link meshStoreTransport}: this package does not depend on
 * `@net-mesh/browser`, so the host and definition are described by the few
 * members used here.
 */

import type { RedexFile } from './cortex';

/** What {@link persistStore} reads from a hosted store handle. */
export interface PersistableStore<S> {
  readonly definition: PersistableDefinition<S>;
  getState(): S;
}

/** What {@link restoreStore} and {@link persistStore} read from a store definition. */
export interface PersistableDefinition<S> {
  readonly id: string;
  readonly version: number;
  /** The definition's whole-document validator. */
  readonly state: (value: unknown) => S;
}

/** Options for {@link persistStore}. */
export interface PersistStoreOptions {
  /** Where snapshots go: a RedEX file, `persistent: true` to survive a restart. */
  readonly file: RedexFile;
  /** Snapshot interval, ms (default 5000). `0` disables the timer: `flush()` only. */
  readonly intervalMs?: number;
  /** Fsync after each snapshot (default `true`). */
  readonly sync?: boolean;
  /** Wall clock for the snapshot's `at` (default `Date.now`). */
  readonly now?: () => number;
  /** Told about a snapshot that could not be written; the next tick tries again. */
  readonly onError?: (error: unknown) => void;
}

/** The running snapshotter {@link persistStore} returns. */
export interface StorePersistence {
  /** Snapshot now if the document changed since the last one. Resolves
   *  `true` once one was written (and, with `sync`, fsynced); rejects if the
   *  write or fsync failed. */
  flush(): Promise<boolean>;
  /** Stop the timer and take one last snapshot. Resolves once it is
   *  durable; idempotent after that. If that final snapshot fails, rejects and
   *  stays open, so calling `close()` again retries it. */
  close(): Promise<void>;
  /** Snapshots written so far. */
  readonly snapshots: number;
}

/** A snapshot {@link restoreStore} found. */
export interface RestoredStore<S> {
  /** The document, validated by the definition. */
  readonly state: S;
  /** When it was taken (the snapshotter's clock, ms). */
  readonly at: number;
  /** Its RedEX sequence number. */
  readonly seq: bigint;
}

const KIND = 'net-store-snapshot';
const FORMAT = 1;

/** Snapshots from one retention sweep to the next. A sweep rewrites what it
 *  keeps, so it does not follow every snapshot; the first of a run is swept,
 *  so that a host restarted often is swept too. */
const SWEEP_EVERY = 16;

interface SnapshotFrame {
  readonly k: typeof KIND;
  readonly v: typeof FORMAT;
  readonly id: string;
  readonly version: number;
  readonly at: number;
  readonly state: unknown;
}

/**
 * Snapshot `store`'s document to `options.file` on an interval and on
 * `close()`. See the module comment.
 */
export function persistStore<S>(store: PersistableStore<S>, options: PersistStoreOptions): StorePersistence {
  const { file } = options;
  const now = options.now ?? Date.now;
  const sync = options.sync ?? true;
  const intervalMs = options.intervalMs ?? 5_000;
  if (!Number.isFinite(intervalMs) || intervalMs < 0) {
    throw new RangeError(`persistStore: intervalMs must be a non-negative number, got ${String(intervalMs)}`);
  }
  // The document last written. The store keeps an unchanged document by
  // identity, so this one comparison is the whole dirty check.
  let saved: S | undefined;
  let snapshots = 0;
  let closed = false;
  // Snapshots run one at a time, in call order. Each awaits its fsync before
  // the next one looks at `saved`, so an interval tick and a manual flush
  // never both write the same document, and appends stay in order.
  let tail: Promise<unknown> = Promise.resolve();
  const serialized = <T>(op: () => Promise<T>): Promise<T> => {
    const run = tail.then(op, op);
    tail = run.catch(() => undefined);
    return run;
  };

  // BUG_AUDIT_2026_11_14 TSDK-01: `saved` and the count advance only once the
  // requested durability is done. Before, `file.sync()` returned before its
  // fsync ran (the wrapper dropped the native promise), so a snapshot was
  // counted saved, and a world handoff's `persist` returned, before it was on
  // disk; a failed fsync escaped `onError` as an unhandled rejection.
  const writeSnapshot = async (): Promise<boolean> => {
    const state = store.getState();
    if (saved !== undefined && Object.is(state, saved)) return false;
    const frame: SnapshotFrame = {
      k: KIND,
      v: FORMAT,
      id: store.definition.id,
      version: store.definition.version,
      at: now(),
      state,
    };
    file.append(Buffer.from(JSON.stringify(frame), 'utf8'));
    if (sync) await file.sync();
    saved = state;
    snapshots += 1;
    // The snapshot is saved whatever becomes of this: a sweep that fails is
    // reported and tried again with a later one.
    if (snapshots % SWEEP_EVERY === 1) {
      try {
        await file.sweepRetention();
      } catch (error) {
        options.onError?.(error);
      }
    }
    return true;
  };

  // `closed` is checked when a queued snapshot RUNS, not only when it is
  // queued: a flush or tick queued behind `close()`'s final snapshot must
  // not append after the close it was queued behind.
  const snapshotUnlessClosed = (): Promise<boolean> => (closed ? Promise.resolve(false) : writeSnapshot());

  // Ticks coalesce: while one is queued and not yet running, later ticks
  // add nothing, because the queued one reads the newest document when it
  // runs. Without this a stalled `file.sync()` let every interval queue
  // another run, so pending work grew for as long as the stall lasted. A
  // tick that arrives while one is running still queues one trailing run.
  let tickQueued = false;
  const tick = (): void => {
    if (tickQueued) return;
    tickQueued = true;
    serialized(() => {
      tickQueued = false;
      return snapshotUnlessClosed();
    }).catch((error: unknown) => options.onError?.(error));
  };
  const timer = intervalMs > 0 ? setInterval(tick, intervalMs) : null;
  // A snapshotter is not a reason to keep the process alive.
  (timer as { unref?: () => void } | null)?.unref?.();

  return {
    flush: () => {
      if (closed) return Promise.resolve(false);
      return serialized(snapshotUnlessClosed);
    },
    close: async () => {
      if (closed) return;
      // TSDK-07: the snapshotter counts as closed only once its final
      // snapshot is durable. A failed final save (disk full) rejects and
      // leaves it open, interval included, so periodic saves continue and a
      // later `close()` or `flush()` retries the unsaved document instead
      // of silently succeeding. `closed` is set inside the serialized run,
      // so whatever was queued after it sees it.
      await serialized(async () => {
        if (closed) return;
        await writeSnapshot();
        closed = true;
      });
      if (timer !== null) clearInterval(timer);
    },
    get snapshots() {
      return snapshots;
    },
  };
}

/**
 * The newest retained snapshot in `file` for `definition`, validated; or
 * `null` when there is none. See the module comment.
 */
export function restoreStore<S>(file: RedexFile, definition: PersistableDefinition<S>): RestoredStore<S> | null {
  // Every retained entry; retention bounds how many that is.
  const events = file.readRange(0n, (1n << 64n) - 1n);
  for (let i = events.length - 1; i >= 0; i -= 1) {
    const event = events[i]!;
    let frame: Partial<SnapshotFrame>;
    try {
      frame = JSON.parse(event.payload.toString('utf8')) as Partial<SnapshotFrame>;
    } catch {
      continue;
    }
    if (
      frame === null ||
      typeof frame !== 'object' ||
      frame.k !== KIND ||
      frame.v !== FORMAT ||
      frame.id !== definition.id ||
      frame.version !== definition.version ||
      typeof frame.at !== 'number'
    ) {
      continue;
    }
    let state: S;
    try {
      state = definition.state(frame.state);
    } catch {
      continue;
    }
    return { state, at: frame.at, seq: event.seq };
  }
  return null;
}
