/**
 * Slice G — `hostStore` and `joinStore` over a real session.
 *
 * This is the layer where the authenticated-origin gate is either
 * satisfied or not, and it is three lines of it: a frame arrives as a
 * `stream_data` event, the event carries `peerNode` — the peer whose
 * installed session opened the packet — and that string is what goes
 * into `owner.receive(frame, peer)`. Nothing in a store frame is
 * consulted for identity, because no store frame has an originator
 * field to consult (§1.3).
 *
 * ## What this module is typed against
 *
 * Not a port, not an adapter: the structural subset of the real
 * `BrowserNode`/`MeshSession` surface that the store actually uses.
 * Both satisfy {@link StoreTransport} as they are, so there is no
 * second implementation of anything, and a test can drive the same
 * type without a mesh.
 *
 * ## The gate this slice does NOT clear
 *
 * §4 gates G on leader-proxy lifecycle: follower tabs, last-consumer
 * cleanup, the peer/stream lifecycle on a proxied handle. A
 * `ProxyStream` now carries its peer (6256f970b) which is the
 * precondition, but the *store's* use of it on a follower is not
 * established, and nothing here claims it is.
 */

import { isStaleStream, StoreError } from './errors.js';
import { StoreOwner, type Dispatched, type OwnerDeps, type Outbound, type Viewer } from './owner.js';
import type { ActionSpec, Cancel, EntityCollection, EntityOf, InputSpec, StoreDefinition } from './types.js';
import { encodeMessage, type Hex } from './wire.js';
import { applyVisibility, compileVisibility } from './visibility.js';

/** How often a host expires handles whose lease has run out (§2). */
export const HOST_SWEEP_MS = 5_000;

/**
 * How long `close()` will wait for one goodbye to flush.
 *
 * A page tearing down cannot wait forever to be polite, and a
 * transport whose `send` never settles would otherwise make `close()`
 * never return — a review probe held one and measured exactly that.
 * Short, because the alternative to a bounded wait is a hang, and the
 * frame is not retried afterwards: a farewell that missed its window
 * is a counted loss.
 *
 * HALF A SECOND, not two: the first version chose two and a review
 * probe — which allowed 750 ms for `close()` to return — read that as
 * an unbounded close, and it was right to. A page tearing down has an
 * unload budget under a second, and a frame that has not flushed on a
 * live DataChannel in 500 ms is not going to matter to the replica
 * that was going to receive it.
 */
export const FAREWELL_DEADLINE_MS = 500;

/** One frame, as the transport carries it. */
export type Frame = Uint8Array;

/** The subset of a stream the store writes to and reads from. */
export interface TransportStream {
  send(payload: Frame): Promise<void> | void;
  close(): void;
}

/** A `stream_data` arrival, narrowed to what the store reads. */
export interface TransportFrame {
  readonly type: string;
  readonly streamId?: string;
  /** The authenticated peer. The store's only source of identity. */
  readonly peerNode?: string | null;
  readonly payload?: Frame;
}

/**
 * The structural subset of `BrowserNode` / `MeshSession` the store uses.
 *
 * `openStream` is synchronous on the direct node and a promise on a
 * session, so this accepts either and the store awaits both.
 */
export interface StoreTransport {
  /** This node's id — the authority a replica is talking to. */
  nodeIdHex(): string | null;
  /**
   * Open a stream to a peer.
   *
   * **`label`, never `streamId`.** A stream id is a `u64` the leaf
   * DERIVES from the label, and it sets a discriminator bit that makes
   * an unsolicited arrival classify as stream data at the far end
   * rather than as a channel message. Passing a textual id is refused
   * by the wasm option reader outright, and passing an arbitrary
   * number loses the discriminator — so the label is the only correct
   * input and both ends derive the same id from it without exchanging
   * one.
   */
  openStream(options: {
    reliability: 'reliable' | 'fireAndForget';
    peer?: string;
    label?: string;
    /**
     * Ride the lossy carrier (fire-and-forget only): unordered, no
     * retransmits, never delaying anything else. A transport without one
     * may ignore it and send the packets like any others.
     */
    lossy?: boolean;
  }): TransportStream | Promise<TransportStream>;
  onEvent(handler: (event: TransportFrame) => void): Cancel;
  /**
   * Make sure there IS a session with this peer, if the transport can.
   *
   * `openStream({peer})` refuses a peer the node has no session with,
   * and a session — even a relayed one — is installed by a peer
   * ATTEMPT (§9 step 2, `ensure_relayed_session`), not by discovery.
   * So a store that only discovered its host still could not send it
   * anything: `session: no session with 0x…`, which is what the real
   * browser harness reports.
   *
   * Optional, because a transport that needs no such step (an
   * in-process one, or a page that already connected the peer itself)
   * should not have to pretend to offer it. When it is absent, or it
   * fails, the store still tries to open — and the typed refusal from
   * `openStream` is the honest answer rather than a second guess.
   */
  connectPeer?(peerHex: string): Promise<unknown>;
}

/**
 * The peer ON AN EVENT, in the spelling `openStream` takes: 16
 * lowercase hex. For an id the caller holds, see {@link nodeHexOf}.
 *
 * Events carry the authenticated peer as an EXACT DECIMAL string, and
 * `openStream({ peer })` requires 16 hex digits. Handing the decimal
 * straight back is rejected for a short id and — worse — names a
 * DIFFERENT peer for a 16-digit decimal one, which is a cross-peer
 * defect wearing the shape of a formatting bug. `LeafStream` already
 * reconciles the two spellings through `BigInt`; this is the same
 * reconciliation for the store's own seam.
 */
export function peerHexOf(peer: string): string | null {
  const decimal = /^\d+$/.test(peer);
  const hex = /^(0x)?[0-9a-f]{1,16}$/i.test(peer);
  let out: string;
  try {
    if (decimal) out = BigInt(peer).toString(16).padStart(16, '0');
    else if (hex) out = BigInt(peer.startsWith('0x') ? peer : `0x${peer}`).toString(16).padStart(16, '0');
    else return null;
  } catch {
    return null;
  }
  // A decimal above u64 renders as 17+ hex digits: no node has that id, so
  // it is not one — `kick('18446744073709551616')` used to target nobody
  // without an error (cubic review of PR #1228).
  return out.length === 16 ? out : null;
}

/**
 * A node id the CALLER holds, in the same spelling: 16 lowercase hex.
 *
 * Not {@link peerHexOf}, which reads an event's peer and takes digits
 * to mean decimal. An id a caller holds is nearly always one this
 * package printed — `nodeIdHex()`, a descriptor's `peerIdHex`, a
 * lobby's `host` — and one such id in ~1,800 has no letter in it. Read
 * as decimal it names a DIFFERENT node: a joiner addressed its host
 * 4798628394172323 as 00110c53bcd7ffa3, and nothing was there. So
 * sixteen hex digits are hex, whatever they are made of.
 *
 * Any other length is read as {@link peerHexOf} reads it, so an app
 * may still hand back the decimal `peerNode` an event gave it. A
 * decimal exactly sixteen digits long is the one spelling that cannot
 * be told from the canonical hex, and it is read as hex.
 */
export function nodeHexOf(id: string): string | null {
  return /^[0-9a-f]{16}$/i.test(id) ? id.toLowerCase() : peerHexOf(id);
}

/**
 * How a host decides what each replica sees: exactly one of these.
 *
 * - `project(state, audience)` — one view per audience, shared by
 *   every player reading it. The default choice.
 * - `projectFor(state, { peer, audience })` — one view per player, for
 *   what differs by who is looking (your own hand). Costs one
 *   projection per player per change.
 */
export type HostProjection<S extends object> =
  | {
      project(state: S, audience: readonly string[]): S;
      readonly projectFor?: never;
    }
  | {
      projectFor(state: S, viewer: Viewer): S;
      readonly project?: never;
    }
  | {
      /** Neither: the definition's declared `visibility` alone decides. */
      readonly project?: never;
      readonly projectFor?: never;
    };

/** What a host needs beyond the owner's own dependencies. */
export type HostStoreOptions<S extends object, A extends ActionSpec, I extends InputSpec> =
  HostStoreBaseOptions<S, A, I> & HostProjection<S>;

/** {@link HostStoreOptions} without the projection. */
export interface HostStoreBaseOptions<S extends object, A extends ActionSpec, I extends InputSpec>
  extends Omit<
    OwnerDeps<S, A, I>,
    'maxEventBytes' | 'newHandle' | 'newIncarnation' | 'now' | 'canProject' | 'store' | 'project' | 'projectFor'
  > {
  readonly transport: StoreTransport;
  /**
   * WHICH store of this definition this is — the address a joiner
   * names. Defaults to the definition id, which is what a node
   * serving a single store of it means.
   *
   * A node hosting SEVERAL stores of one definition MUST name each,
   * and their joiners must ask for them by name: every host store on
   * a node sees every frame, so this is the only thing that decides
   * which one answers.
   */
  readonly store?: string;
  /** The stream id both sides address. One label per store. */
  readonly streamId?: string;
  readonly maxEventBytes: number;
  readonly initialState: S;
  /**
   * Development checks: `true` warns through `console.warn`, a function
   * receives the messages. It says so when every player would receive
   * the whole state without the definition declaring `visibility:
   * 'open'`, and when a projection fails the state validator (which
   * otherwise sends the player `empty()` silently). Leave it off in
   * production.
   */
  readonly dev?: boolean | ((message: string) => void);
  now?: () => number;
  newHandle?: () => Hex;
  newIncarnation?: () => Hex;
  canProject?: () => boolean;
  /** Elapsed-time driver, so a test does not need real timers. */
  schedule?: (run: () => void, ms: number) => Cancel;
}

/** The authoritative store, served to whoever the transport authenticates. */
export interface HostedStoreHandle<
  S extends object,
  A extends ActionSpec = ActionSpec,
  I extends InputSpec = InputSpec,
> {
  /** This node's id: the authority every replica is talking to. */
  readonly authority: string;
  /** The definition this store serves. */
  readonly definition: StoreDefinition<S, A, I>;
  getState(): S;
  subscribe(listener: (state: S, previous: S) => void): Cancel;
  setState(next: S): void;
  /**
   * Write entities of a collection declared in the definition's
   * `entities`: `id → value`, or `id → undefined` to remove one. Only the
   * written entities are validated (by their per-entity parser); the
   * whole-document `state` validator does not run, so a tick that moves a
   * few ships out of thousands costs what it touches. One revision, one
   * delta, however many ids.
   */
  setEntities<C extends EntityCollection<S>>(
    collection: C,
    changes: Readonly<Record<string, EntityOf<S, C> | undefined>>,
  ): void;
  /** {@link setEntities} for one id; `undefined` removes it. */
  setEntity<C extends EntityCollection<S>>(collection: C, id: string, value: EntityOf<S, C> | undefined): void;
  /**
   * Handles, ledgers and pending projections, for a bounds report; and
   * `sparseViews`, how many per-view deltas were projected from the changed
   * entities alone (an entity write on a collection declared in both
   * `interest` and `entities`, with only declared visibility rules).
   */
  counts(): {
    readonly handles: number;
    readonly ledgers: number;
    readonly deferred: number;
    readonly sparseViews: number;
  };
  counters(): Readonly<Record<string, number>>;
  /**
   * Say goodbye to every replica and stop serving. From the call on,
   * `setState`, `setEntities` and `setEntity` throw `StoreError`
   * `closed` and no subscriber is called again; `getState()` keeps
   * returning the last state.
   */
  close(): Promise<void>;
}

/**
 * The store addresses live on each transport.
 *
 * A node may host several stores of one definition, and a joiner
 * names the one it wants (`join.store`). Two stores answering to the
 * SAME name on one transport make that name ambiguous: both would
 * accept the join and the first listener registered would win, which
 * is the non-determinism the address exists to remove. So the second
 * one is refused at construction, where the mistake is legible,
 * rather than silently resolved by registration order.
 *
 * Keyed weakly on the transport OBJECT, which makes this check
 * BEST-EFFORT by construction: a page that wraps its node in a fresh
 * object per store — the harness does exactly that for its joiners —
 * presents a different key each time and gets no warning. That is
 * acceptable precisely because correctness does NOT rest here. A
 * join names its store (`join.store`, `owner.ts`), and an owner that
 * is not the addressee refuses it whatever this table says. This
 * only turns one specific mistake — two stores answering to one name
 * through one transport handle — from a silent ambiguity into a
 * legible refusal.
 */
const addressesByTransport = new WeakMap<StoreTransport, Set<string>>();

/**
 * The stores hosted on each transport, in the order they started.
 *
 * Every hosted store on a node sees every frame, and every message but a
 * join names a handle that exactly one of them issued. A store that does
 * not know the handle must stay silent when a SIBLING knows it. Answering
 * `closed` on the owner's behalf refused a live player's every action on
 * a node serving two stores (two regions of a world). A handle nobody
 * knows still gets its `closed`, from the first store alone.
 */
const ownersByTransport = new WeakMap<StoreTransport, Set<{ handle(h: Hex): unknown }>>();

/** The handle a caller message names, without decoding it twice; `null` for a join or a non-message. */
function namedHandle(text: string): Hex | null {
  try {
    const value = JSON.parse(text) as { k?: unknown; h?: unknown };
    return value !== null && typeof value === 'object' && value.k !== 'join' && typeof value.h === 'string'
      ? (value.h as Hex)
      : null;
  } catch {
    return null;
  }
}

/**
 * What {@link hostPlayer} needs from a hosted store and nothing else
 * does: its owner, the path that sends what a local call dispatched,
 * and whether the store is still serving. Package-internal — keyed on
 * the handle object, so only a handle `hostStore` returned has one.
 */
export interface HostInternals<S extends object, A extends ActionSpec, I extends InputSpec> {
  readonly owner: StoreOwner<S, A, I>;
  readonly peer: string;
  readonly maxEventBytes: number;
  dispatched(result: Dispatched): void;
  isClosed(): boolean;
  onClose(listener: () => void): void;
}

const internals = new WeakMap<object, HostInternals<object, ActionSpec, InputSpec>>();

/** The internals of a handle `hostStore` returned, or `undefined`. */
export function hostInternals<S extends object, A extends ActionSpec, I extends InputSpec>(
  handle: HostedStoreHandle<S, A, I>,
): HostInternals<S, A, I> | undefined {
  return internals.get(handle) as HostInternals<S, A, I> | undefined;
}

function randomHex(bytes: number): string {
  const buffer = new Uint8Array(bytes);
  crypto.getRandomValues(buffer);
  let hex = '';
  for (const byte of buffer) hex += byte.toString(16).padStart(2, '0');
  return hex;
}

const encoder = new TextEncoder();
const decoder = new TextDecoder();

/**
 * Serve one store to the mesh.
 *
 * Every inbound frame is dispatched with the peer the TRANSPORT
 * authenticated. A frame whose event carries no peer is dropped and
 * counted rather than dispatched with a guess: on a follower's proxied
 * handle that field was once absent, and admitting those frames is the
 * cross-peer admixture the identity work removed.
 */
export function hostStore<S extends object, A extends ActionSpec, I extends InputSpec>(
  options: HostStoreOptions<S, A, I>,
): HostedStoreHandle<S, A, I> {
  const streamId = options.streamId ?? `store/${options.definition.id}`;
  const address = options.store ?? options.definition.id;
  const taken = addressesByTransport.get(options.transport) ?? new Set<string>();
  if (taken.has(address)) {
    throw new StoreError(
      'invalid-data',
      `a store named ${address} is already hosted on this transport: name each store of ` +
        'one definition, or a join for that name is ambiguous',
    );
  }

  const owner = new StoreOwner<S, A, I>({
    definition: options.definition,
    store: address,
    authorize: options.authorize,
    project: options.project,
    projectFor: options.projectFor,
    onEvent: options.onEvent,
    areaOf: options.areaOf,
    warn:
      options.dev === true
        ? message => console.warn(`[@net-mesh/browser] ${message}`)
        : typeof options.dev === 'function'
          ? options.dev
          : undefined,
    actions: options.actions,
    inputs: options.inputs,
    maxEventBytes: options.maxEventBytes,
    now: options.now ?? (() => Date.now()),
    newHandle: options.newHandle ?? (() => randomHex(16) as Hex),
    newIncarnation: options.newIncarnation ?? (() => randomHex(8) as Hex),
    canProject: options.canProject ?? (() => true),
  });
  // Declared secrets become the HIDDEN marker in a player's view, and
  // the view must pass the state validator. Checked now, against the
  // initial state as a stranger would see it, so a validator that
  // refuses the marker fails here rather than sending every player
  // `empty()` in silence.
  if (options.definition.visibility !== undefined) {
    const stranger = applyVisibility(compileVisibility(options.definition.visibility), options.initialState, null);
    try {
      options.definition.state(stranger);
    } catch (error) {
      throw new StoreError(
        'invalid-data',
        `store '${options.definition.id}': the state validator rejects a view with secrets hidden — ` +
          `wrap each field a rule hides with hiddenOr(…): ${error instanceof Error ? error.message : String(error)}`,
        { cause: error },
      );
    }
  }
  owner.commit(options.initialState);
  // The name is taken only now, once nothing above can throw (STORE-10).
  // Taken first, a failed construction — an initial state the validator
  // refuses — kept it for the life of the transport: no handle came
  // back to release it, and the corrected retry was refused as
  // `already hosted`. Nothing between the check and here awaits, so no
  // second store can take the name in between.
  taken.add(address);
  addressesByTransport.set(options.transport, taken);

  const replies = new Map<string, TransportStream>();
  /**
   * The derived stream id each PEER's store traffic arrives on, once
   * one of that peer's frames has established it.
   *
   * The label cannot be compared against an event: the event carries
   * the id the leaf DERIVED from it. And the derivation lives in Rust
   * (`stream_id_from_label`, xxh3), so this side cannot compute it
   * without duplicating that hash and inviting drift. What it can do is
   * learn it — but an accepted frame proves who sent it and which store
   * it names, NOT that it rode the configured label. So the id learned
   * from a peer binds only that peer (STORE-04): one global pin let the
   * first admitted peer, joining on a stream of its choosing, make every
   * later legitimate join on the configured label drop as
   * `foreign-stream` for the life of the host.
   *
   * What identifies this store's traffic does not depend on the id at
   * all — the peer is authenticated by the transport, a `join` must
   * name this store, definition and version, and every other kind must
   * name a handle this owner issued to that peer. The per-peer pin only
   * keeps a peer's OTHER streams out of its own subscription; it is
   * held while the peer holds a handle, so the table is bounded by live
   * peers.
   */
  const arrivesOn = new Map<string, string>();
  /**
   * The peers holding a handle, kept current by membership changes, so
   * the per-emission reclaim check below costs a lookup rather than a
   * walk of every handle.
   */
  let livePeers: ReadonlySet<string> = new Set();
  const stopPinPruning = owner.onMembership(() => {
    livePeers = new Set(owner.peers());
    // A peer's reply stream goes with its last handle (STORE-12) — a
    // turn later, so the frame the departure itself provoked (an
    // expiry notice, the answer to a `leave`) is already on its way
    // and holds the stream until it is sent.
    if (replies.size > 0) {
      queueMicrotask(() => {
        for (const peer of [...replies.keys()]) reclaimIfIdle(peer);
      });
    }
    for (const peer of [...arrivesOn.keys()]) if (!livePeers.has(peer)) arrivesOn.delete(peer);
  });
  const pendingReplies = new Map<string, Promise<TransportStream>>();
  /**
   * Emission chains running per peer: a peer's reply stream is not
   * reclaimed while one is still sending on it (STORE-12).
   */
  const sending = new Map<string, number>();
  const dropped: Record<string, number> = {};
  let closed = false;
  /** The one teardown in flight, so a second `close()` joins it. */
  let closing: Promise<void> | null = null;

  async function replyStream(peer: string): Promise<TransportStream> {
    const open = replies.get(peer);
    if (open !== undefined) return open;
    const inFlight = pendingReplies.get(peer);
    if (inFlight !== undefined) return inFlight;
    // One reply stream per peer, opened lazily: a store that never
    // answers a peer never opens one.
    // `peer` is the owner's, and the owner is only ever given the
    // normalized 16-hex form (see the dispatch below), so there is no
    // second conversion here — a conversion that cannot change its
    // input is a claim.
    const opening = Promise.resolve(
      options.transport.openStream({ reliability: 'reliable', peer, label: streamId }),
    ).then(stream => {
      pendingReplies.delete(peer);
      // An open that RESOLVES after `close()` is reclaimed, not
      // published: publishing it leaves a live stream behind a
      // closed store, which is the second half of the same defect.
      if (closed) {
        try {
          stream.close();
        } catch {
          // Nothing to do: the point was not to leave it open.
        }
        throw new StoreError('closed', 'the store closed while its stream was opening');
      }
      replies.set(peer, stream);
      return stream;
    });
    const tracked = opening.catch(error => {
      // A failed first open must not be cached as this peer's fate. The
      // success path above is what removes the entry, so without this the
      // map holds a REJECTED promise and every later frame for the peer
      // takes the `inFlight` branch and receives the same stale rejection
      // — one transient `openStream` failure during the session-replacement
      // window wedges that peer's service for the lifetime of the store,
      // with every future commit's frames counted `send-failed`. The
      // stale-send reopen path below deletes both entries; this is its
      // first-open counterpart.
      pendingReplies.delete(peer);
      throw error;
    });
    pendingReplies.set(peer, tracked);
    return tracked;
  }

  /**
   * Send one batch: every recipient on its own (STORE-03).
   *
   * A commit's batch names every installed handle, and it used to go
   * out as one sequential loop that rethrew the first permanent
   * failure. So one replica that vanished without a goodbye — the
   * first to join, its sends now failing for good — aborted every
   * commit before the frames of the replicas behind it: they missed
   * every update while the owner had already advanced their
   * revisions, until the dead one's lease ran out. Each recipient's
   * frames now go out in order on a chain of their own, and a failure
   * ends that recipient's chain alone. Its frames after the failed
   * one are not sent — a later frame over a missing one is a gap, and
   * order is the one thing a replica relies on — and each is counted
   * `send-failed`.
   */
  async function emit(out: readonly Outbound[]): Promise<void> {
    const byPeer = new Map<string, Outbound[]>();
    for (const frame of out) {
      const frames = byPeer.get(frame.peer);
      if (frames === undefined) byPeer.set(frame.peer, [frame]);
      else frames.push(frame);
    }
    await Promise.all([...byPeer.values()].map(frames => emitTo(frames)));
  }

  /**
   * Close the reply stream of a peer that holds no handle and has
   * nothing in flight (STORE-12).
   *
   * One reply stream per peer is opened lazily and, before this, kept
   * until the host closed. Handles, ledgers and leases are reclaimed
   * when a peer leaves, is expired or is refused — but its stream, the
   * native callbacks behind it and anything it buffered stayed, so a
   * host serving players over time held one per peer it had EVER
   * answered, refused joins included. A peer that comes back is served
   * on a fresh one, opened as the first one was.
   */
  function reclaimIfIdle(peer: string): void {
    if (closed || (sending.get(peer) ?? 0) > 0) return;
    const stream = replies.get(peer);
    if (stream === undefined || livePeers.has(peer)) return;
    replies.delete(peer);
    try {
      stream.close();
    } catch {
      // Already gone; the point was not to leave it open.
    }
  }

  /** One recipient's frames, in order; a failure ends this chain only. */
  async function emitTo(frames: readonly Outbound[]): Promise<void> {
    const peer = frames[0]!.peer;
    sending.set(peer, (sending.get(peer) ?? 0) + 1);
    try {
      await sendInOrder(frames);
    } finally {
      const left = (sending.get(peer) ?? 1) - 1;
      if (left > 0) sending.set(peer, left);
      else sending.delete(peer);
      reclaimIfIdle(peer);
    }
  }

  async function sendInOrder(frames: readonly Outbound[]): Promise<void> {
    for (let i = 0; i < frames.length; i += 1) {
      if (closed) return;
      const frame = frames[i]!;
      try {
        const payload = encoder.encode(frame.frame);
        const stream = await replyStream(frame.peer);
        try {
          await stream.send(payload);
        } catch (error) {
          // CLOSURE WINS OVER A LATE REJECTION. The rejection arrives
          // after an await, so `close()` can have happened in between:
          // reopening then revives a closed store's transport — a new
          // stream stays open and the frame is DELIVERED, which a
          // review probe measured on both sides (opens 1 → 2, delta
          // applied at a receiver after the host had closed).
          if (closed) return;
          // Reopen for the stale-handle refusal and nothing else: see
          // `isStaleStream`. A permanent failure that reopened per
          // frame consumed a stream handle per frame.
          if (!isStaleStream(error)) throw error;
          // A HELD STREAM HANDLE DOES NOT SURVIVE ITS SESSION.
          //
          // When a pair is promoted from relayed to direct (§9 step 4)
          // the session is REPLACED, and every stream opened on the
          // predecessor is refused: "stale stream handle: opened on
          // incarnation N … reopen the stream". A store that cached
          // one therefore stopped delivering the moment its pair got
          // better — silently, because the send is a promise nobody
          // awaited. Measured: the Stage 7 direct-path witness
          // promoted the pair, the anchor's per-pair counter went
          // exactly flat, and the replica never saw the commit.
          //
          // So a failed send drops the handle and reopens ONCE. Not a
          // retry loop: if the second attempt fails the failure is
          // real and belongs to the caller.
          // ONE reopen per peer per failure generation. `emit` runs
          // fire-and-forget once per dispatched frame, so on a session
          // replacement several emits to one peer fail at once — and
          // the first version had the second failure delete the
          // in-flight promise the first reopen registered, opening a
          // SECOND reply stream for the same peer, orphaning the loser
          // and fencing the derived id on the real leaf.
          if (replies.get(frame.peer) === stream) {
            replies.delete(frame.peer);
            pendingReplies.delete(frame.peer);
            dropped['reopened-stream'] = (dropped['reopened-stream'] ?? 0) + 1;
            try {
              stream.close();
            } catch {
              // Already gone; the point was not to leave it open.
            }
          }
          const reopened = await replyStream(frame.peer);
          await reopened.send(payload);
        }
      } catch {
        if (closed) return;
        dropped['send-failed'] = (dropped['send-failed'] ?? 0) + (frames.length - i);
        return;
      }
    }
  }

  /**
   * A detached send that failed, OWNED.
   *
   * `emit` is invoked fire-and-forget — a commit answers every
   * installed handle and nothing awaits it — so a rejected send has
   * no caller to reach. Before this it had no owner either: the
   * promise was `void`ed, and a permanent failure (an oversized
   * payload, a node that is gone) surfaced as an UNHANDLED
   * REJECTION. The store's own test run then exited non-zero with
   * five of them while reporting 667 assertions passed, and CI's
   * browser-package job failed the same way — a real defect the
   * runner was right to refuse.
   *
   * So the loss is counted where every other undeliverable frame is
   * counted, and the host stays up: one replica's dead transport is
   * not the other replicas' problem.
   */
  function detached(work: Promise<void>): void {
    void work.catch(() => {
      dropped['send-failed'] = (dropped['send-failed'] ?? 0) + 1;
    });
  }

  function dispatched(result: Dispatched): void {
    detached(emit(result.out));
    // §1.10's large-input path answers later; the transport sends that
    // reply exactly like the synchronous one, or the caller waits on a
    // result that was computed and never sent.
    if (result.deferred !== null) {
      detached(result.deferred.then(later => dispatched(later)));
    }
    flushEvents();
  }

  /**
   * Run the `onEvent` hook for whatever the frame just dispatched
   * caused — a join, a leave, an area change — AFTER that frame's own
   * output is on its way, and send what the hook changed. Never
   * re-entered: a hook's own changes are drained by the same call.
   */
  let flushing = false;
  function flushEvents(): void {
    if (flushing || closed) return;
    flushing = true;
    try {
      const drained = owner.drainEvents();
      if (drained.out.length > 0) detached(emit(drained.out));
    } finally {
      flushing = false;
    }
  }

  const siblings = ownersByTransport.get(options.transport) ?? new Set();
  siblings.add(owner);
  ownersByTransport.set(options.transport, siblings);

  const unsubscribe = options.transport.onEvent(event => {
    // No `closed` test here: `close` UNSUBSCRIBES, so a closed host
    // receives nothing to test. A second check would be a claim, and
    // the mechanism is witnessed instead ("stops serving once
    // closed").
    if (event.type !== 'stream_data') return;
    // NOT compared against the label: the event carries the leaf's
    // DERIVED numeric id, and comparing a decimal wire id with the
    // label it was derived from is never equal, so this filter used to
    // drop every store frame. What identifies this store's traffic is
    // the frame itself — `decodeMessage` refuses anything that is not
    // a caller message, `join` must name this definition and version,
    // and every other kind must name a handle THIS owner issued. The
    // stream id is a route; the peer is the identity.
    const peer = event.peerNode;
    if (typeof peer !== 'string' || peer.length === 0) {
      // No authenticated peer, no dispatch. There is no second source
      // of identity to fall back to, and inventing one is the whole
      // defect class this gate exists for.
      dropped['no-authenticated-peer'] = (dropped['no-authenticated-peer'] ?? 0) + 1;
      return;
    }
    const payload = event.payload;
    if (payload === undefined) {
      dropped['no-payload'] = (dropped['no-payload'] ?? 0) + 1;
      return;
    }
    let text: string;
    try {
      text = decoder.decode(payload);
    } catch {
      dropped['undecodable-frame'] = (dropped['undecodable-frame'] ?? 0) + 1;
      return;
    }
    // The peer in the spelling the store's contract documents — 16
    // lowercase hex — because `AccessRequest.peer` and
    // `ActionContext.peer` say so and a policy comparing against a
    // node id it printed itself must not be handed a decimal.
    const authenticated = peerHexOf(peer);
    if (authenticated === null) {
      dropped['unusable-peer'] = (dropped['unusable-peer'] ?? 0) + 1;
      return;
    }
    const arrived = event.streamId;
    const pinned = arrivesOn.get(authenticated);
    if (pinned !== undefined && arrived !== undefined && arrived !== pinned) {
      // Another stream of THIS peer's. Not its store traffic. Another
      // peer's pin never applies here (STORE-04).
      dropped['foreign-stream'] = (dropped['foreign-stream'] ?? 0) + 1;
      return;
    }
    // Pin the stream id from a frame the OWNER ACCEPTED, never from
    // one it then refuses.
    //
    // Every hostStore on a node sees every frame on it, and a node
    // may host stores of DIFFERENT definitions: pinning whatever
    // arrived first would make a store claim a stream belonging to
    // another store entirely, and then refuse all of its own traffic
    // as `foreign-stream` for the life of the page. Which store a
    // JOIN is for is decided before this, by `join.store`
    // (`owner.ts`); this is what keeps the id learned from it right.
    const siblings = ownersByTransport.get(options.transport);
    if (siblings !== undefined && siblings.size > 1) {
      const h = namedHandle(text);
      if (h !== null && owner.handle(h) === undefined) {
        // Not ours. The store that issued it answers; if none did, only
        // the first store says `closed`, so the caller hears it once.
        let ownedElsewhere = false;
        for (const sibling of siblings) {
          if (sibling !== owner && sibling.handle(h) !== undefined) ownedElsewhere = true;
        }
        if (ownedElsewhere || siblings.values().next().value !== owner) {
          dropped['sibling-handle'] = (dropped['sibling-handle'] ?? 0) + 1;
          return;
        }
      }
    }
    const outcome = owner.receive(text, authenticated);
    if (
      arrived !== undefined &&
      pinned === undefined &&
      outcome.refused === null &&
      // Only while the peer holds a handle: an accepted `leave` must not
      // leave a pin behind that membership pruning already passed over.
      owner.peers().includes(authenticated)
    ) {
      arrivesOn.set(authenticated, arrived);
    }
    dispatched(outcome);
  });

  const schedule = options.schedule ?? ((run, ms) => {
    const timer = setInterval(run, ms);
    return () => {
      clearInterval(timer);
    };
  });
  const stopSweep = schedule(() => {
    if (closed) return;
    const now = (options.now ?? (() => Date.now()))();
    const expired = owner.sweep(now);
    if (expired.length > 0) {
      // §1.6's expiry notice: a client that was merely slow learns why
      // rather than inferring it from silence. Only to a peer this host
      // already has a reply stream for — if no session is up, nothing
      // is sent and nothing is retained to announce later.
      detached(
        emit(
          expired
            .filter(entry => replies.has(entry.peer))
            .map(entry => ({
              peer: entry.peer,
              h: entry.h,
              frame: encodeMessage({ k: 'no', h: entry.h, code: 'closed' }),
            })),
        ),
      );
    }
    // A projection may have become available while a control waited.
    dispatched(owner.resumeDeferred(now));
  }, HOST_SWEEP_MS);

  /**
   * Say goodbye, then go — in that order, and with each half owned.
   *
   * Every rule here is a repaired defect, all five found by review
   * probes against the built package:
   *
   * 1. **Stop serving FIRST.** `unsubscribe()` used to run after the
   *    awaited goodbye, so for the whole duration of the farewell
   *    the host still dispatched arrivals: a `join` landing in that
   *    window was ADMITTED and BOUND, and then got nothing — its
   *    manifest dropped by the post-close reclaim, and the goodbye
   *    batch computed before its handle existed. The window was ~zero
   *    until `close()` awaited anything; awaiting opened it.
   * 2. **One frame per handle, independently.** `emit` is a
   *    sequential loop that rethrows the first permanent failure, so
   *    one replica with a dead transport silenced every handle behind
   *    it: they were forgotten by `farewell()` without being told,
   *    and fell back to the ten-second `indeterminate` this whole
   *    mechanism exists to remove.
   * 3. **On the stream that already exists, never a new one.** The
   *    previous filter (`replies.has(peer)`) did not establish that:
   *    `emit`'s stale-handle reopen lives INSIDE it, so a reply
   *    stream staled by a §9 promotion — the promotion this stage
   *    performs — had `close()` OPEN a stream while tearing streams
   *    down (measured: opens 1 → 2).
   * 4. **Bounded.** A send that never settles must not make closure
   *    never return.
   * 5. **Latched** by the caller above.
   *
   * Every undelivered goodbye is counted, one per handle, because a
   * single `farewell-failed` for an aborted batch said nothing about
   * how many replicas were skipped.
   */
  async function shutdown(): Promise<void> {
    // Serving stops here, before a single goodbye is composed: after
    // this line nothing new can be admitted, so the set of handles
    // owed a farewell cannot grow while one is being sent.
    closed = true;
    stopSweep();
    unsubscribe();
    stopPinPruning();

    const goodbye = owner.farewell();
    // The document retires with the network (STORE-13): a write after
    // `close()` is refused `closed`, never applied to a store that will
    // tell nobody. Reads keep the last state.
    owner.close();
    await Promise.all(
      goodbye.map(async out => {
        const stream = replies.get(out.peer);
        if (stream === undefined) {
          // No stream and none opened: a peer with no live reply
          // stream is unreachable, and opening one from the teardown
          // path is defect 3 above.
          dropped['farewell-unreachable'] = (dropped['farewell-unreachable'] ?? 0) + 1;
          return;
        }
        try {
          await bounded(Promise.resolve(stream.send(encoder.encode(out.frame))));
        } catch {
          // This replica's transport is gone. Counted, and the next
          // replica is still told.
          dropped['farewell-failed'] = (dropped['farewell-failed'] ?? 0) + 1;
        }
      }),
    );

    for (const stream of replies.values()) {
      try {
        stream.close();
      } catch {
        // Already gone; the point was not to leave it open — the
        // same catch `emit` and `replyStream` use, and `close()` is
        // a CONSUMER-supplied method on `TransportStream`, so this
        // file's own standard is that it may throw.
        //
        // Unwrapped, one throwing stream abandoned everything below:
        // the name stayed taken on that transport for ever, so no
        // successor could host it, and the latch cached the
        // rejection — every later `close()` returned the same
        // rejected promise, which is the exact "explicit close plus
        // an unload/dispose" pattern the latch exists to serve. Each
        // stream is closed on its own for the same reason the
        // goodbyes are sent on their own.
        dropped['stream-close-failed'] = (dropped['stream-close-failed'] ?? 0) + 1;
      }
    }
    replies.clear();
    pendingReplies.clear();
    // The name is free again, so a successor may take it.
    addressesByTransport.get(options.transport)?.delete(address);
    ownersByTransport.get(options.transport)?.delete(owner);
  }

  /**
   * The goodbye, with a deadline.
   *
   * A transport whose `send` never settles would otherwise make
   * `close()` never return, and a page tearing down cannot wait
   * forever to be polite. The frame is not retried: a farewell that
   * missed its window is a counted loss, not a queue.
   */
  function bounded(work: Promise<void>): Promise<void> {
    return new Promise<void>((resolve, reject) => {
      const expire = (): void => {
        done();
        reject(new StoreError('timeout', 'the farewell did not flush before the deadline'));
      };
      // TWO clocks, and both are needed. The injected `schedule` is
      // what a deterministic test advances, so a witness can prove
      // the bound without waiting two real seconds — but a caller
      // that injects a clock and never advances it would then have
      // an UNBOUNDED close, which is the defect. Real time is
      // therefore the floor and the injected clock is the fast path.
      const cancel = schedule(expire, FAREWELL_DEADLINE_MS);
      const timer = setTimeout(expire, FAREWELL_DEADLINE_MS);
      const done = (): void => {
        cancel();
        clearTimeout(timer);
      };
      work.then(
        () => {
          done();
          resolve();
        },
        error => {
          done();
          reject(error instanceof Error ? error : new Error(String(error)));
        },
      );
    });
  }

  const authority = options.transport.nodeIdHex() ?? owner.incarnationHex;
  const closeListeners = new Set<() => void>();
  const handle: HostedStoreHandle<S, A, I> = {
    authority,
    definition: options.definition,
    getState: () => owner.getState(),
    subscribe: listener => owner.subscribe(listener),
    setState: next => {
      // A commit tells every installed handle what changed; dropping
      // that return would leave every replica at the revision it
      // joined on.
      dispatched(owner.commit(next));
    },
    setEntities: (collection, changes) => {
      dispatched(owner.commitEntities(collection, changes));
    },
    setEntity: (collection, id, value) => {
      const changes: Record<string, unknown> = {};
      Object.defineProperty(changes, id, { value, enumerable: true, writable: true, configurable: true });
      dispatched(owner.commitEntities(collection, changes));
    },
    counts: () => ({
      handles: owner.handleCount,
      ledgers: owner.ledgerCount,
      deferred: owner.deferredCount,
      sparseViews: owner.sparseViews,
    }),
    counters: () => ({ ...owner.snapshotCounters(), ...dropped }),
    close: () => {
      // LATCHED. `close()` returns a promise and teardown paths call
      // it twice (an explicit close plus an unload/dispose): the
      // previous guard tested a flag set only AFTER the awaited
      // goodbye, so a second call re-entered, found `farewell()`
      // already spent — it is a one-shot — and closed the reply
      // streams out from under the frames still in flight. A review
      // probe measured ZERO goodbyes delivered under a concurrent
      // close where one call delivers one.
      if (closing === null) {
        closing = shutdown();
        for (const listener of [...closeListeners]) listener();
        closeListeners.clear();
      }
      return closing;
    },
  };
  internals.set(handle, {
    owner: owner as unknown as StoreOwner<object, ActionSpec, InputSpec>,
    // The spelling `AccessRequest.peer` and `ActionContext.peer`
    // promise: 16 lowercase hex, as a replica's frames are handed.
    peer: nodeHexOf(authority) ?? authority,
    maxEventBytes: options.maxEventBytes,
    dispatched,
    isClosed: () => closed,
    onClose: listener => {
      closeListeners.add(listener);
    },
  } as HostInternals<object, ActionSpec, InputSpec>);
  return handle;
}
