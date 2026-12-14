/**
 * Handoff between real region hosts: the messages {@link handoff.ts}'s steps
 * produce, carried over the mesh, and a driver that runs the steps in the
 * order their correctness needs — commit, make durable, THEN send.
 *
 * ```ts
 * const link = handoffLink({ transport: node, label: 'my-world.handoff', peerOf: region => directory[region] });
 * const region = storeRegion(host, { region: 'r:4:7', collection: 'ships', ledger: 'handoff' });
 * const handoffs = regionHandoffs({
 *   link, region: 'r:4:7', ...region,
 *   persist: async () => { await saving.flush(); }, // persistStore(host, …): durable before any send
 *   onEvent: event => …,                       // moved / refused / unresolved / admitted
 * });
 * handoffs.handoff('ship-7', 'r:4:8');         // when the ship crosses the border
 * ```
 */

import { nodeHexOf, peerHexOf } from '../store/host.js';
import {
  type ActRecord,
  type ActionResult,
  type BorderAction,
  type ForwardedAction,
  type GhostFrame,
  MAX_ACTION_HORIZON_MS,
  ghostTargets,
  onForwardedAction,
  pruneActs,
} from './border.js';
import {
  type HandoffEvent,
  type HandoffId,
  type HandoffMessage,
  type HandoffOffer,
  type HandoffReply,
  type HandoffStep,
  type HandoffTiming,
  type Outgoing,
  type Handled,
  type RegionState,
  beginHandoff,
  locate,
  onHandoffOffer,
  onHandoffReply,
  pruneHandled,
  reofferHandoff,
  retryHandoffs,
  timing as handoffTiming,
} from './handoff.js';

/** The structural transport a link uses: `BrowserNode`, a local-mesh node, `meshStoreTransport`. */
export interface HandoffTransport {
  openStream(options: {
    reliability: 'reliable' | 'fireAndForget';
    peer?: string;
    label?: string;
  }): { send(payload: Uint8Array): unknown; close(): unknown } | Promise<{ send(payload: Uint8Array): unknown; close(): unknown }>;
  onEvent(
    handler: (event: {
      readonly type: string;
      readonly peerNode?: string | null;
      readonly payload?: Uint8Array;
    }) => void,
  ): () => void;
}

/** {@link handoffLink}'s argument. */
export interface HandoffLinkOptions {
  readonly transport: HandoffTransport;
  /** Names the world's handoff channel; every region host uses the same one. */
  readonly label: string;
  /**
   * The node (16 hex) hosting `region`, or `null` if unknown — the region
   * directory (e.g. from `query`). Also the AUTHENTICATION: a message that
   * says it comes from region X is accepted only from `peerOf(X)`.
   */
  peerOf(region: string): string | null;
  /**
   * Refresh what `peerOf` knows about a region (e.g. `directory.lookup`).
   * Called, at most once a second per region, when a message is for a region
   * `peerOf` cannot place, or from a sender `peerOf` does not name as that
   * region's host (the directory may be stale). The message itself is still
   * dropped; the protocol's retry finds the refreshed answer.
   */
  refresh?(region: string): unknown;
}

/** The running link. */
export interface HandoffLink<E> {
  /** Send one step's message to the host of `message.to`. Best effort: the protocol retries. */
  send(message: HandoffMessage<E>): void;
  /**
   * Receive authenticated offers, replies, forwarded actions and their
   * results. `to` is the region the sender addressed, or `undefined` for
   * a frame from a sender that did not name one (before
   * BUG_AUDIT_2026_11_14 WORLD-01): a driver handles only frames for its
   * own region, so two regions hosted on one node never both act on one
   * message.
   */
  onMessage(handler: (body: LinkBody<E>, to: string | undefined) => void): () => void;
  /**
   * Register `region` as served through this link on this node (a
   * {@link regionHandoffs} driver does it for its own region). A message
   * another link on the same transport and label sends to a registered
   * region is delivered in-process, not through the directory and a
   * stream: a node has no stream to itself, and its directory leaves
   * itself out (BUG_AUDIT_2026_11_14 WORLD-02). Returns the cancel.
   * Optional for a custom link, which then carries every message itself.
   */
  serve?(region: string): () => void;
  /** Messages refused, by reason. */
  readonly dropped: Readonly<Record<string, number>>;
  close(): void;
}

/**
 * The longest ghosting cadence a receiver honours, ms: a neighbour's stated
 * cadence is capped here, so its ghosts outlast its silence by at most
 * five times this.
 */
const MAX_GHOST_EVERY_MS = 10_000;

/** Everything a link carries. */
export type LinkBody<E> = HandoffOffer<E> | HandoffReply | ForwardedAction | ActionResult | GhostFrame<E>;

const encoder = new TextEncoder();
const decoder = new TextDecoder('utf-8', { fatal: true });

function isBody(value: unknown): value is LinkBody<unknown> {
  if (typeof value !== 'object' || value === null) return false;
  const body = value as Record<string, unknown>;
  if (typeof body.from !== 'string') return false;
  if (body.k !== 'ghost' && typeof body.id !== 'string') return false;
  switch (body.k) {
    case 'offer':
      return typeof body.entity === 'string' && 'state' in body;
    case 'accept':
      return true;
    case 'refuse':
      return typeof body.reason === 'string';
    case 'act':
      return (
        typeof body.name === 'string' &&
        'input' in body &&
        (body.g === undefined || (typeof body.g === 'number' && Number.isFinite(body.g) && body.g >= 0))
      );
    case 'result':
      return body.ok === true ? 'output' in body : body.ok === false && typeof body.reason === 'string';
    case 'ghost':
      return (
        Number.isSafeInteger(body.seq) &&
        typeof body.entities === 'object' &&
        body.entities !== null &&
        !Array.isArray(body.entities) &&
        (body.e === undefined || (typeof body.e === 'number' && Number.isFinite(body.e) && body.e >= 0))
      );
    default:
      return false;
  }
}

/**
 * Open links per transport and label: how many regions this node serves on
 * one label, each through its own link. A frame naming no destination can
 * be attributed only while there is one.
 */
const openLinks = new WeakMap<object, Map<string, number>>();

/**
 * Regions served on each transport and label (see {@link HandoffLink.serve}),
 * each with the in-process receiver of the link serving it.
 */
const localRegions = new WeakMap<object, Map<string, Map<string, (payload: Uint8Array) => void>>>();

function localRegionsOf(transport: object, label: string): Map<string, (payload: Uint8Array) => void> {
  let byLabel = localRegions.get(transport);
  if (byLabel === undefined) {
    byLabel = new Map();
    localRegions.set(transport, byLabel);
  }
  let regions = byLabel.get(label);
  if (regions === undefined) {
    regions = new Map();
    byLabel.set(label, regions);
  }
  return regions;
}

function countLink(transport: object, label: string, delta: 1 | -1): void {
  let byLabel = openLinks.get(transport);
  if (byLabel === undefined) {
    byLabel = new Map();
    openLinks.set(transport, byLabel);
  }
  const next = (byLabel.get(label) ?? 0) + delta;
  if (next > 0) byLabel.set(label, next);
  else byLabel.delete(label);
}

/** Carry handoff messages between region hosts over `transport`. */
export function handoffLink<E>(options: HandoffLinkOptions): HandoffLink<E> {
  const { label } = options;
  countLink(options.transport, label, 1);
  const streams = new Map<string, { send(payload: Uint8Array): unknown; close(): unknown }>();
  const opening = new Map<string, Promise<void>>();
  const handlers = new Set<(body: LinkBody<E>, to: string | undefined) => void>();
  const dropped: Record<string, number> = {};
  const drop = (reason: string) => {
    dropped[reason] = (dropped[reason] ?? 0) + 1;
  };
  let closed = false;
  const refreshedAt = new Map<string, number>();
  const refresh = (region: string) => {
    if (options.refresh === undefined) return;
    const at = Date.now();
    if (at - (refreshedAt.get(region) ?? -Infinity) < 1_000) return;
    refreshedAt.set(region, at);
    try {
      void Promise.resolve(options.refresh(region)).catch(() => undefined);
    } catch {
      // A failing refresh leaves the directory as it was.
    }
  };

  const retire = (peer: string, stream: { close(): unknown }) => {
    if (streams.get(peer) === stream) streams.delete(peer);
    try {
      stream.close();
    } catch {
      // Already unusable.
    }
  };

  const deliver = (peer: string, payload: Uint8Array) => {
    const stream = streams.get(peer);
    if (stream !== undefined) {
      try {
        void Promise.resolve(stream.send(payload)).catch(() => retire(peer, stream));
      } catch {
        retire(peer, stream);
      }
      return;
    }
    // Open once per peer; a message sent meanwhile is dropped (the
    // protocol re-sends), never queued without bound.
    if (opening.has(peer)) {
      drop('opening');
      return;
    }
    opening.set(
      peer,
      Promise.resolve()
        .then(() => options.transport.openStream({ reliability: 'reliable', peer, label }))
        .then(opened => {
          if (closed) {
            opened.close();
            return;
          }
          streams.set(peer, opened);
          try {
            void Promise.resolve(opened.send(payload)).catch(() => retire(peer, opened));
          } catch {
            retire(peer, opened);
          }
        })
        .catch(() => drop('open-failed'))
        .finally(() => opening.delete(peer)),
    );
  };

  // Regions served on this node, this transport and label: shared by
  // every link on them. `served` is the ones this link registered.
  const here = localRegionsOf(options.transport, label);
  const served = new Map<string, (payload: Uint8Array) => void>();

  /**
   * One frame, from the network (`sender`: the authenticated node) or from
   * another link on this node (`sender`: `'local'`). The same validation
   * and the same handlers either way.
   */
  const receive = (payload: Uint8Array, sender: string | null | 'local') => {
    if (closed) return;
    let frame: { n?: unknown; b?: unknown; t?: unknown };
    try {
      frame = JSON.parse(decoder.decode(payload)) as { n?: unknown; b?: unknown; t?: unknown };
    } catch {
      return; // not ours
    }
    if (typeof frame !== 'object' || frame === null || frame.n !== label) return;
    if (!isBody(frame.b) || (frame.t !== undefined && typeof frame.t !== 'string')) {
      drop('malformed');
      return;
    }
    const body = frame.b as LinkBody<E>;
    if (sender === 'local') {
      // In-process: the sending region must be one served on this node.
      if (!here.has(body.from)) {
        drop('unauthenticated');
        return;
      }
      for (const handler of [...handlers]) handler(body, frame.t as string | undefined);
      return;
    }
    // A region speaks only from the node that hosts it: a player (or any
    // other node) cannot offer an entity into a region or settle a
    // handoff on another region's behalf.
    const expected = options.peerOf(body.from);
    if (sender === null || expected === null || nodeHexOf(expected) !== sender) {
      drop('unauthenticated');
      refresh(body.from);
      return;
    }
    // A frame naming no destination comes from an older sender. With one
    // region on this node (one link on this label, one handler) it can
    // only mean that region, so it is handled as before. With several,
    // every one of them would act on it (the WORLD-01 double admit), so it
    // is refused.
    const to = frame.t as string | undefined;
    const regionsHere = (openLinks.get(options.transport)?.get(label) ?? 1) - 1 + handlers.size;
    if (to === undefined && regionsHere > 1) {
      drop('no-destination');
      return;
    }
    for (const handler of [...handlers]) handler(body, to);
  };

  const stop = options.transport.onEvent(event => {
    if (closed || event.type !== 'stream_data' || event.payload === undefined) return;
    receive(event.payload, typeof event.peerNode === 'string' ? peerHexOf(event.peerNode) : null);
  });

  return {
    send(message) {
      if (closed) return;
      // A region served on this node: delivered in-process, encoded and
      // decoded as on the wire (so no state object is shared), on a later
      // turn (so a step never re-enters another driver). Best effort, as
      // on the network: the protocol retries.
      const local = here.get(message.to);
      if (local !== undefined) {
        const payload = encoder.encode(JSON.stringify({ n: label, t: message.to, b: message.body }));
        queueMicrotask(() => local(payload));
        return;
      }
      const peer = options.peerOf(message.to);
      const hex = peer === null ? null : nodeHexOf(peer);
      if (hex === null) {
        drop('unknown-region');
        refresh(message.to);
        return;
      }
      // The destination region rides with the body: the node may host
      // several regions on this label, and the peer is only the node
      // (WORLD-01). Without it every driver on that node received the
      // message, and two of them could both admit one entity.
      deliver(hex, encoder.encode(JSON.stringify({ n: label, t: message.to, b: message.body })));
    },
    onMessage(handler) {
      handlers.add(handler);
      return () => {
        handlers.delete(handler);
      };
    },
    serve(region) {
      const deliver = (payload: Uint8Array) => receive(payload, 'local');
      if (!closed) {
        here.set(region, deliver);
        served.set(region, deliver);
      }
      return () => {
        if (served.get(region) !== deliver) return;
        served.delete(region);
        if (here.get(region) === deliver) here.delete(region);
      };
    },
    get dropped() {
      return { ...dropped };
    },
    close() {
      if (closed) return;
      closed = true;
      countLink(options.transport, label, -1);
      stop();
      for (const [region, deliver] of served) if (here.get(region) === deliver) here.delete(region);
      served.clear();
      for (const [peer, stream] of [...streams]) retire(peer, stream);
    },
  };
}

/** {@link regionHandoffs}'s argument. */
export interface RegionHandoffsOptions<E> {
  readonly link: HandoffLink<E>;
  /** This host's region. */
  readonly region: string;
  /** The region's current state (entities + ledger). */
  load(): RegionState<E>;
  /** Make `next` the region's state (e.g. commit it to the store). */
  commit(next: RegionState<E>): void;
  /**
   * Make the committed state DURABLE. Awaited after every change and before
   * that step's messages are sent — the protocol's one requirement. Omit
   * only for a world that need not survive a host restart.
   */
  persist?(): void | Promise<void>;
  /** Asked once per incoming entity: `true` to admit, or a refusal reason. */
  admit?(entity: string, state: E): true | string;
  /**
   * Cross-border actions this region serves, by name: applied ONCE per
   * action id, their effect and record committed and made durable before
   * the answer goes back.
   */
  readonly actions?: Readonly<Record<string, BorderAction<E>>>;
  /**
   * Ghosting (plan §9 item 5): send each neighbouring region this region's
   * entities within `margin` of their shared border, read-only, every
   * `everyMs` (default 100). Regions are `r:<rx>:<rz>` squares of `size`.
   * What neighbours send here is read with {@link RegionHandoffs.ghosts}.
   * Frames go out on the tick (`tickMs`), so the real cadence is `everyMs`
   * rounded up to whole ticks (`0`: every tick). Each frame states it, and
   * a neighbour's ghosts expire after five of ITS rounds without a frame,
   * whatever this region's own cadence (or none, with no `ghosting` here).
   */
  readonly ghosting?: {
    readonly size: number;
    readonly margin: number;
    positionOf(entity: E): { readonly x: number; readonly z: number } | null;
    readonly everyMs?: number;
  };
  /** Outcomes: `moved`, `refused`, `unresolved` (source), `admitted` (target). */
  onEvent?(event: HandoffEvent): void;
  /** Entity handoffs: re-offer, give up, and how long a decision is remembered. */
  readonly timing?: HandoffTiming;
  /**
   * Forwarded actions ({@link RegionHandoffs.forward}), when they need other
   * timing than entity handoffs: a hit is worthless after half a second,
   * while a moving entity must not be given up that soon (it would be live
   * nowhere) nor forgotten while its offer may still be re-sent (it could
   * be admitted twice). Default: `timing`.
   */
  readonly actionTiming?: HandoffTiming;
  /** How often to re-offer and prune, ms. Default 100. */
  readonly tickMs?: number;
  readonly now?: () => number;
  /** Handoff id source. Default: region plus 64 random bits. */
  readonly newId?: () => HandoffId;
}

/** The running handoff driver. */
export interface RegionHandoffs<E = unknown> {
  /**
   * Hand `entity` to region `to`: frozen here now, live there once it
   * accepts. Resolves with the handoff id after the freeze is durable and the
   * offer sent. Rejects if the entity is not live here.
   */
  handoff(entity: string, to: string): Promise<HandoffId>;
  /** Where an entity is from this region's view: `here`, `in-transit`, `unknown`. */
  locate(entity: string): ReturnType<typeof locate>;
  /**
   * Re-offer an `unresolved` handoff under its own id (the destination is
   * back). Rejects once the destination may have forgotten its decision
   * (see {@link reofferHandoff}): the entity then stays frozen for an
   * operator.
   */
  reoffer(id: HandoffId): Promise<void>;
  /**
   * Ask region `to` to run action `name` on something it owns; resolves
   * with its answer. Rejects with {@link BorderActionError}: `refused` (it
   * decided no — the reason), or `unresolved` (no answer within `giveUpMs`:
   * it may have happened, never twice).
   */
  forward(to: string, name: string, input: unknown): Promise<unknown>;
  /**
   * Neighbours' entities near this region's borders, read-only — the latest
   * each neighbour sent, until it goes quiet. Not authoritative here: act on
   * them with {@link forward}.
   */
  ghosts(): Readonly<Record<string, E>>;
  /** Called when a neighbour's ghosts change. */
  onGhosts(listener: () => void): () => void;
  close(): void;
}

/** Why a forwarded action did not produce an answer. */
export class BorderActionError extends Error {
  constructor(
    readonly code: 'refused' | 'unresolved',
    message: string,
  ) {
    super(message);
    this.name = 'BorderActionError';
  }
}

function randomId(region: string): HandoffId {
  const bytes = new Uint8Array(8);
  globalThis.crypto.getRandomValues(bytes);
  return `${region}:${[...bytes].map(b => b.toString(16).padStart(2, '0')).join('')}`;
}

/** Run handoffs for one region host. */
export function regionHandoffs<E>(options: RegionHandoffsOptions<E>): RegionHandoffs<E> {
  const now = options.now ?? Date.now;
  const newId = options.newId ?? (() => randomId(options.region));
  let closed = false;
  // Steps run one at a time: each loads the state the previous one
  // committed, and a slow `persist` cannot let a later step's messages
  // overtake an earlier step's durability.
  let queue: Promise<unknown> = Promise.resolve();
  // A committed state whose persist has not yet succeeded. A step that
  // changes nothing (a duplicate offer or action, answered from its
  // record) would otherwise skip persistence and answer from a decision
  // that exists only in memory: the source then discards its frozen copy,
  // and a crash here loses the entity (BUG_AUDIT_2026_11_14 WORLD-04).
  // Every step persists again while this is set, before it sends.
  let dirty = false;

  const run = <T>(step: (state: RegionState<E>) => HandoffStep<E>, result: () => T): Promise<T> => {
    const next = queue.then(async () => {
      const before = options.load();
      const done = step(before);
      if (done.state !== before || dirty) {
        if (done.state !== before) options.commit(done.state);
        if (options.persist) {
          dirty = true;
          await options.persist();
          dirty = false;
        }
      }
      for (const message of done.send) options.link.send(message);
      for (const event of done.events) options.onEvent?.(event);
      return result();
    });
    queue = next.catch(() => undefined);
    return next;
  };

  // Actions this host forwarded, awaiting an answer. In memory only: see
  // `border.ts` for why that keeps at-most-once.
  const forwarded = new Map<
    string,
    {
      readonly body: ForwardedAction;
      readonly to: string;
      readonly since: number;
      sentAt: number;
      resolve(output: unknown): void;
      reject(error: BorderActionError): void;
    }
  >();
  // Ghosts: what each neighbour last sent (with when, and its cadence), and
  // what we send.
  const received = new Map<string, { seq: number; entities: Readonly<Record<string, E>>; at: number; every: number }>();
  const ghostListeners = new Set<() => void>();
  let ghostSeq = 0;
  let ghostSentAt = -Infinity;
  const ghostEvery = options.ghosting?.everyMs ?? 100;
  const tickMs = options.tickMs ?? 100;
  // How often a frame actually goes out: `sendGhosts` runs only on the
  // tick, so the cadence is `everyMs` rounded up to whole ticks, and one
  // tick at least (`everyMs: 0` is every tick). This is what a frame states
  // (`e`) and what judges an older sender's frames: a receiver holding a
  // frame for five of the configured `everyMs` dropped it between frames
  // whenever `everyMs` was under a fifth of the tick.
  const ghostRounds = tickMs > 0 ? Math.ceil(ghostEvery / tickMs) : 1;
  const ghostCadence = Math.max(1, (Number.isFinite(ghostRounds) && ghostRounds > 1 ? ghostRounds : 1) * tickMs);
  const sendGhosts = (at: number) => {
    const ghosting = options.ghosting;
    if (ghosting === undefined || at - ghostSentAt < ghostEvery) return;
    ghostSentAt = at;
    const byNeighbour = new Map<string, Record<string, E>>();
    // Every neighbour hears from us each round, even with nothing near its
    // border: an empty frame is how ghosts that left get cleared.
    const match = /^r:(-?\d+):(-?\d+)$/.exec(options.region);
    if (match !== null) {
      for (let dx = -1; dx <= 1; dx += 1) {
        for (let dz = -1; dz <= 1; dz += 1) {
          if (dx !== 0 || dz !== 0) byNeighbour.set(`r:${Number(match[1]) + dx}:${Number(match[2]) + dz}`, {});
        }
      }
    }
    for (const [id, entity] of Object.entries(options.load().entities)) {
      const at2 = ghosting.positionOf(entity);
      if (at2 === null) continue;
      for (const target of ghostTargets(options.region, at2.x, at2.z, ghosting.size, ghosting.margin)) {
        const bucket = byNeighbour.get(target);
        if (bucket !== undefined) {
          Object.defineProperty(bucket, id, { value: entity, enumerable: true, writable: true, configurable: true });
        }
      }
    }
    ghostSeq += 1;
    for (const [to, entities] of byNeighbour) {
      const frame: GhostFrame<E> = { k: 'ghost', from: options.region, seq: ghostSeq, entities, e: ghostCadence };
      options.link.send({ to, body: frame });
    }
  };
  // Validated like handoff timing (WORLD-05): a host that forgot an
  // action id it may still be sent would run it twice.
  const { retryMs, giveUpMs, handledRetentionMs: retentionMs } = handoffTiming(options.actionTiming ?? options.timing);
  // A receiver keeps an action's record for at most MAX_ACTION_HORIZON_MS
  // of the sender's horizon; retrying longer could outlive that record and
  // run the action twice, so the sender may not.
  if (giveUpMs > MAX_ACTION_HORIZON_MS) {
    throw new RangeError(`actionTiming.giveUpMs may be at most ${MAX_ACTION_HORIZON_MS} ms (a receiver's horizon cap)`);
  }

  // This node serves the region: a colocated region's messages to it are
  // delivered in-process (WORLD-02).
  const unserve = options.link.serve?.(options.region);
  const stop = options.link.onMessage((body, to) => {
    if (closed) return;
    // Another region's message on a shared node (WORLD-01). A frame that
    // names no destination comes from an older sender and is handled as
    // before.
    if (to !== undefined && to !== options.region) return;
    switch (body.k) {
      case 'offer':
        void run(state => onHandoffOffer(state, body as HandoffOffer<E>, now(), options.admit), () => undefined);
        return;
      case 'accept':
      case 'refuse':
        void run(state => onHandoffReply(state, body), () => undefined);
        return;
      case 'act': {
        let reply: ActionResult | null = null;
        void run(
          state => {
            const done = onForwardedAction(state, body, now(), options.actions ?? {}, retentionMs);
            reply = done.reply;
            return { state: done.state, send: [{ to: body.from, body: done.reply }], events: [] };
          },
          () => reply,
        );
        return;
      }
      case 'ghost': {
        const known = received.get(body.from);
        if (known !== undefined && known.seq >= body.seq) return; // reordered or repeated
        // Fresh for five of the sender's rounds (WORLD-08): a neighbour that
        // ghosts once a second is not stale after five of ours. Never under
        // one of our ticks, though: expiry is checked only on the tick, and
        // a sender that states less (`e: 0`, or a cadence finer than its own
        // tick, from a build before the stated cadence was rounded to ticks)
        // would otherwise have its frame dropped before the next one comes.
        const every = Math.min(Math.max(body.e ?? ghostCadence, tickMs), MAX_GHOST_EVERY_MS);
        received.set(body.from, { seq: body.seq, entities: body.entities as Readonly<Record<string, E>>, at: now(), every });
        for (const listener of [...ghostListeners]) listener();
        return;
      }
      case 'result': {
        const pending = forwarded.get(body.id);
        if (pending === undefined || pending.to !== body.from) return;
        forwarded.delete(body.id);
        if (body.ok) pending.resolve(body.output);
        else pending.reject(new BorderActionError('refused', body.reason));
        return;
      }
    }
  });

  const timer = setInterval(() => {
    if (closed) return;
    const at = now();
    sendGhosts(at);
    // A neighbour gone quiet: its ghosts are stale, so they go.
    let expired = false;
    for (const [from, frame] of received) {
      if (at - frame.at > frame.every * 5) {
        received.delete(from);
        expired = true;
      }
    }
    if (expired) for (const listener of [...ghostListeners]) listener();
    for (const [id, pending] of forwarded) {
      if (at - pending.since >= giveUpMs) {
        forwarded.delete(id);
        pending.reject(
          new BorderActionError('unresolved', `no answer from ${pending.to} for action ${id}; it may have run, never twice`),
        );
      } else if (at - pending.sentAt >= retryMs) {
        pending.sentAt = at;
        options.link.send({ to: pending.to, body: pending.body });
      }
    }
    void run(state => {
      const retried = retryHandoffs(state, now(), options.timing);
      const pruned = pruneActs(pruneHandled(retried.state, now(), options.timing), now(), retentionMs);
      return { ...retried, state: pruned };
    }, () => undefined);
  }, tickMs);
  (timer as { unref?: () => void }).unref?.();

  return {
    handoff(entity, to) {
      const id = newId();
      return run(state => beginHandoff(state, entity, to, id, now()), () => id);
    },
    locate: entity => locate(options.load(), entity),
    reoffer: id => run(state => reofferHandoff(state, id, now(), options.timing), () => undefined),
    ghosts() {
      const out: Record<string, E> = {};
      for (const frame of received.values()) {
        for (const [id, entity] of Object.entries(frame.entities)) {
          Object.defineProperty(out, id, { value: entity, enumerable: true, writable: true, configurable: true });
        }
      }
      return out;
    },
    onGhosts(listener) {
      ghostListeners.add(listener);
      return () => {
        ghostListeners.delete(listener);
      };
    },
    forward(to, name, input) {
      if (closed) return Promise.reject(new BorderActionError('unresolved', 'the handoff driver is closed'));
      const id = newId();
      const body: ForwardedAction = { k: 'act', id, from: options.region, name, input, g: giveUpMs };
      return new Promise((resolve, reject) => {
        const at = now();
        forwarded.set(id, { body, to, since: at, sentAt: at, resolve, reject });
        options.link.send({ to, body });
      });
    },
    close() {
      if (closed) return;
      closed = true;
      clearInterval(timer);
      stop();
      unserve?.();
      for (const [id, pending] of forwarded) {
        forwarded.delete(id);
        pending.reject(new BorderActionError('unresolved', 'the handoff driver closed before an answer'));
      }
    },
  };
}

/** Where {@link storeRegion} keeps the handoff ledger in the document. */
export interface HandoffLedger<E> {
  readonly outgoing: Readonly<Record<HandoffId, Outgoing<E>>>;
  readonly handled: Readonly<Record<HandoffId, Handled>>;
  readonly acts?: Readonly<Record<string, ActRecord>>;
}

/**
 * A region whose entities are a hosted store's collection, with the handoff
 * ledger under another top-level key of the SAME document — so the store's
 * persistence (`persistStore`) makes both durable as one unit.
 *
 * The definition must accept the ledger key (an object of `outgoing` and
 * `handled` records; {@link parseHandoffLedger} validates one) and should
 * hide it from players (`visibility: { [ledger]: 'nobody' }`).
 */
export function storeRegion<S extends object, E>(
  host: { getState(): S; setState(next: S): void },
  options: { readonly region: string; readonly collection: string; readonly ledger: string },
): Pick<RegionHandoffsOptions<E>, 'load' | 'commit'> {
  return {
    load: () => {
      const doc = host.getState() as Record<string, unknown>;
      const entities = (doc[options.collection] ?? {}) as Readonly<Record<string, E>>;
      const ledger = (doc[options.ledger] ?? { outgoing: {}, handled: {} }) as HandoffLedger<E>;
      return {
        region: options.region,
        entities,
        outgoing: ledger.outgoing,
        handled: ledger.handled,
        acts: ledger.acts ?? {},
      };
    },
    commit: next => {
      const doc = host.getState() as Record<string, unknown>;
      host.setState({
        ...doc,
        [options.collection]: next.entities,
        [options.ledger]: { outgoing: next.outgoing, handled: next.handled, acts: next.acts ?? {} },
      } as S);
    },
  };
}

/** A persisted timestamp: a finite number, or the ledger is refused. */
function finiteTime(value: unknown, what: string): number {
  const n = Number(value);
  if (!Number.isFinite(n)) throw new Error(`${what} is not a finite time`);
  return n;
}

/** Validate a handoff ledger read from a store document; `parseEntity` validates the frozen entities. */
export function parseHandoffLedger<E>(value: unknown, parseEntity: (value: unknown) => E): HandoffLedger<E> {
  const record = (v: unknown, what: string): Record<string, unknown> => {
    if (typeof v !== 'object' || v === null || Array.isArray(v)) throw new Error(`${what} is not a record`);
    return v as Record<string, unknown>;
  };
  // An id is data from another host: `__proto__` must stay a key.
  const define = <T>(target: Record<string, T>, key: string, entry: T): void => {
    Object.defineProperty(target, key, { value: entry, enumerable: true, writable: true, configurable: true });
  };
  if (value === undefined) return { outgoing: {}, handled: {} };
  const ledger = record(value, 'the handoff ledger');
  const outgoing: Record<HandoffId, Outgoing<E>> = {};
  for (const [id, raw] of Object.entries(record(ledger.outgoing ?? {}, 'outgoing'))) {
    const o = record(raw, `outgoing ${id}`);
    if (typeof o.entity !== 'string' || typeof o.to !== 'string') throw new Error(`outgoing ${id} is malformed`);
    define(outgoing, id, {
      entity: o.entity,
      state: parseEntity(o.state),
      to: o.to,
      since: Number(o.since),
      ...(o.born === undefined ? {} : { born: finiteTime(o.born, `outgoing ${id} born`) }),
      sentAt: Number(o.sentAt),
      unresolved: o.unresolved === true,
    });
  }
  const handled: Record<HandoffId, Handled> = {};
  for (const [id, raw] of Object.entries(record(ledger.handled ?? {}, 'handled'))) {
    const h = record(raw, `handled ${id}`);
    if (h.decision !== 'accept' && h.decision !== 'refuse') throw new Error(`handled ${id} is malformed`);
    define(handled, id, {
      decision: h.decision,
      at: Number(h.at),
      ...(typeof h.reason === 'string' ? { reason: h.reason } : {}),
    });
  }
  const acts: Record<string, ActRecord> = {};
  for (const [id, raw] of Object.entries(record(ledger.acts ?? {}, 'acts'))) {
    const a = record(raw, `act ${id}`);
    if (typeof a.ok !== 'boolean') throw new Error(`act ${id} is malformed`);
    define(acts, id, {
      at: Number(a.at),
      ...(a.keep === undefined ? {} : { keep: Number(a.keep) }),
      ok: a.ok,
      ...('output' in a ? { output: a.output } : {}),
      ...(typeof a.reason === 'string' ? { reason: a.reason } : {}),
    });
  }
  return { outgoing, handled, acts };
}
