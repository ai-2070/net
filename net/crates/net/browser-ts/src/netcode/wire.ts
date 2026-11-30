/**
 * Netcode frames and the transport they ride.
 *
 * Every frame is small JSON tagged with the netcode instance's label
 * (`n`), so several netcode instances — and the store — can share one
 * node: a frame for another label is not this instance's. All frames ride
 * a fire-and-forget **lossy** stream (`openStream({ lossy: true })`): the
 * protocol is built for loss (inputs are sent redundantly, snapshots
 * supersede each other, pings are repeated).
 */

/** The structural transport netcode uses: `BrowserNode`, the local mesh,
 * `meshStoreTransport` on a native host. */
export interface NetcodeTransport {
  nodeIdHex(): string | null;
  openStream(options: {
    reliability: 'reliable' | 'fireAndForget';
    peer?: string;
    label?: string;
    lossy?: boolean;
  }): NetcodeStream | Promise<NetcodeStream>;
  onEvent(
    handler: (event: {
      readonly type: string;
      readonly streamId?: string;
      readonly peerNode?: string | null;
      readonly payload?: Uint8Array;
    }) => void,
  ): () => void;
  connectPeer?(peerHex: string): Promise<unknown>;
}

/** A stream the netcode sends on. */
export interface NetcodeStream {
  send(payload: Uint8Array): unknown;
  close(): unknown;
}

/** One player input as it travels: `seq` counts from 1 per player. */
export interface WireInput<I> {
  readonly seq: number;
  /** The host time the player was RENDERING when it issued this input —
   * what lag compensation rewinds to. */
  readonly seen: number;
  readonly data: I;
}

export type Frame<E, I> =
  /**
   * Player → host: join (repeated until the first snapshot). `f` is the
   * player's entity-codec fingerprint, if it has one: the host sends binary
   * snapshots only when it matches its own (`codec.ts`).
   */
  | { readonly n: string; readonly k: 'h'; readonly f?: string }
  /**
   * Player → host: the newest inputs, the unacknowledged ones repeated.
   * `ep`: the assignment epoch the player sent them under (sharded
   * matches); a host at another epoch drops them.
   */
  | { readonly n: string; readonly k: 'i'; readonly i: readonly WireInput<I>[]; readonly ep?: number }
  /** Player → host: clock ping, repeating the codec fingerprint (a lost join must not pin a player to JSON). */
  | { readonly n: string; readonly k: 'p'; readonly t0: number; readonly f?: string }
  /**
   * Player → host: binary-snapshot indexes it has no name for; the host
   * names them again (only indexes it showed that player, and an index at
   * most once per 100 ms).
   */
  | { readonly n: string; readonly k: 'u'; readonly u: readonly number[] }
  /**
   * Player → host: the interest keys it wants, version `v` (repeated until a
   * snapshot echoes `v` back as `iv`; the host keeps the highest version).
   */
  | { readonly n: string; readonly k: 'w'; readonly v: number; readonly w: readonly string[] }
  /** Host → player: clock pong. */
  | { readonly n: string; readonly k: 'q'; readonly t0: number; readonly t1: number; readonly t2: number }
  /**
   * Host → player: a snapshot, and the last input seq applied for them.
   *
   * A snapshot too large for one frame is sent as `of` chunks, chunk `c`
   * carrying the entities {@link chunkOf} assigns to it — each chunk
   * usable on its own, so a lost one costs part of a snapshot, not all.
   */
  | {
      readonly n: string;
      readonly k: 's';
      readonly tick: number;
      readonly t: number;
      readonly ack: number;
      readonly e: Readonly<Record<string, E>>;
      readonly c?: number;
      readonly of?: number;
      /** The interest version this snapshot was filtered by, if any. */
      readonly iv?: number;
      /** The assignment epoch the host sent it under (sharded matches). */
      readonly ep?: number;
      /**
       * The sending host's instance, the same 32-bit number its binary
       * frames carry. A host re-created under the label starts its ticks
       * over; without this a JSON player rejected the new host's chunked
       * snapshots until its tick caught up with the old one's
       * (BUG_AUDIT_2026_11_14 NC-05). Absent from hosts before it.
       */
      readonly h?: number;
    };

/** Interest keys a player may name, and the longest key, in UTF-16 units. */
export const MAX_NETCODE_INTEREST_KEYS = 256;
export const MAX_NETCODE_INTEREST_KEY_LENGTH = 64;

/** Indexes one `u` frame may ask to have named. */
export const MAX_NAME_REQUESTS = 256;

/**
 * A binary-snapshot name not used for this long, ms, is forgotten: by the
 * host for an id no player has been shown (it gets a fresh index if it
 * comes back, named again), and by the host for one player once that
 * player has not been shown it. A player keeps a name three times as long
 * from the last frame that carried the index, so it never forgets one the
 * host still counts as known to it; forgetting early would only cost a `u`.
 */
export const NAME_FORGET_MS = 10_000;

/** Chunks a snapshot may be split into, at most. */
export const MAX_SNAPSHOT_CHUNKS = 256;

/**
 * The chunk (of `of`) entity `id` travels in: FNV-1a of the id. Stable, so
 * a player missing a chunk knows which entities it would have carried.
 */
export function chunkOf(id: string, of: number): number {
  let hash = 0x811c9dc5;
  for (let i = 0; i < id.length; i += 1) {
    hash ^= id.charCodeAt(i);
    hash = Math.imul(hash, 0x01000193);
  }
  return (hash >>> 0) % of;
}

/** An `ep` field: absent, or a non-negative safe integer. */
function epochField(ep: unknown): boolean {
  return ep === undefined || (Number.isSafeInteger(ep) && (ep as number) >= 0);
}

const encoder = new TextEncoder();
const decoder = new TextDecoder('utf-8', { fatal: true });

export function encodeFrame<E, I>(frame: Frame<E, I>): Uint8Array {
  return encoder.encode(JSON.stringify(frame));
}

/** A frame for `label`, or `null` for anything else (another label, not a
 * netcode frame, malformed). */
export function decodeFrame<E, I>(payload: Uint8Array | undefined, label: string): Frame<E, I> | null {
  if (payload === undefined) return null;
  let value: unknown;
  try {
    value = JSON.parse(decoder.decode(payload));
  } catch {
    return null;
  }
  if (typeof value !== 'object' || value === null) return null;
  const frame = value as { n?: unknown; k?: unknown };
  if (frame.n !== label || typeof frame.k !== 'string') return null;
  const fingerprint = (frame as { f?: unknown }).f;
  if (fingerprint !== undefined && (typeof fingerprint !== 'string' || fingerprint.length > 64)) return null;
  switch (frame.k) {
    case 'h':
      return frame as Frame<E, I>;
    case 'u': {
      const u = (frame as { u?: unknown }).u;
      return Array.isArray(u) && u.length <= MAX_NAME_REQUESTS && u.every(index => Number.isSafeInteger(index) && index >= 0)
        ? (frame as Frame<E, I>)
        : null;
    }
    case 'i':
      return Array.isArray((frame as { i?: unknown }).i) && epochField((frame as { ep?: unknown }).ep)
        ? (frame as Frame<E, I>)
        : null;
    case 'p':
      return typeof (frame as { t0?: unknown }).t0 === 'number' ? (frame as Frame<E, I>) : null;
    case 'w': {
      const w = frame as { v?: unknown; w?: unknown };
      return Number.isSafeInteger(w.v) &&
        (w.v as number) >= 1 &&
        Array.isArray(w.w) &&
        w.w.length <= MAX_NETCODE_INTEREST_KEYS &&
        w.w.every(key => typeof key === 'string' && key.length <= MAX_NETCODE_INTEREST_KEY_LENGTH)
        ? (frame as Frame<E, I>)
        : null;
    }
    case 'q': {
      const q = frame as { t0?: unknown; t1?: unknown; t2?: unknown };
      return typeof q.t0 === 'number' && typeof q.t1 === 'number' && typeof q.t2 === 'number'
        ? (frame as Frame<E, I>)
        : null;
    }
    case 's': {
      const s = frame as {
        tick?: unknown;
        t?: unknown;
        ack?: unknown;
        e?: unknown;
        c?: unknown;
        of?: unknown;
        iv?: unknown;
        ep?: unknown;
        h?: unknown;
      };
      if (
        (s.iv !== undefined && !Number.isSafeInteger(s.iv)) ||
        (s.h !== undefined && !(Number.isInteger(s.h) && (s.h as number) >= 0 && (s.h as number) <= 0xffffffff)) ||
        !epochField(s.ep) ||
        typeof s.tick !== 'number' ||
        typeof s.t !== 'number' ||
        typeof s.ack !== 'number' ||
        typeof s.e !== 'object' ||
        s.e === null
      ) {
        return null;
      }
      if (s.c === undefined && s.of === undefined) return frame as Frame<E, I>;
      const chunked =
        Number.isInteger(s.c) &&
        Number.isInteger(s.of) &&
        (s.of as number) >= 1 &&
        (s.of as number) <= MAX_SNAPSHOT_CHUNKS &&
        (s.c as number) >= 0 &&
        (s.c as number) < (s.of as number);
      return chunked ? (frame as Frame<E, I>) : null;
    }
    default:
      return null;
  }
}

import { peerHexOf } from '../store/host.js';

/**
 * A node id the CALLER supplied (`host`, from `nodeIdHex()`): hex only, 16
 * lowercase digits out, or `null`.
 */
export function peerHex(peer: string | null | undefined): string | null {
  if (typeof peer !== 'string') return null;
  const raw = peer.startsWith('0x') ? peer.slice(2) : peer;
  return /^[0-9a-fA-F]{1,16}$/.test(raw) ? raw.toLowerCase().padStart(16, '0') : null;
}

/**
 * The authenticated sender of a transport event, 16 lowercase hex. The
 * browser node reports it as a DECIMAL u64, `meshStoreTransport` as hex —
 * read exactly the way the store reads it (`peerHexOf`), so netcode and the
 * store never disagree about who a peer is.
 */
export function eventPeer(peer: string | null | undefined): string | null {
  return typeof peer === 'string' && peer.length > 0 ? peerHexOf(peer) : null;
}

/** The time source: `performance.now()` unless a test injects one. */
export type Now = () => number;

export const defaultNow: Now = () => globalThis.performance?.now() ?? Date.now();
