/**
 * Large worlds: regions, their directory, and a player's merged view
 * (browser plan §9 items 1–2).
 *
 * The map is cut into square regions of `size` units; region `r:<rx>:<rz>`
 * covers `rx*size <= x < (rx+1)*size`, the same for z. Each region is its
 * own store, hosted by whichever node announces it:
 *
 * ```ts
 * // A region host (usually a dedicated Node host):
 * hostStore({ definition: world, store: 'r:4:7', transport, … });
 * announceRegions(node, 'my-world', ['r:4:7', 'r:4:8']);
 *
 * // A player:
 * const view = joinWorld({ node, world: 'my-world', definition: world, collection: 'ships',
 *                          position: { x, z }, size: 256, key: 'player', maxEventBytes: 8104 });
 * bindEntities({ store: view, select: entities => entities, … });
 * view.setPosition(x, z);                  // as the player moves
 * await view.act('fire', { … });           // to the region the player is in
 * ```
 *
 * **The directory is discovery, not a root of trust.** Any node can
 * announce any tag. {@link regionDirectory} therefore takes `trustedHosts`,
 * the node ids that may host this world's regions. Without that list, a
 * region two nodes claim is `ambiguous` and is NOT joined, rather than
 * joining whichever answered first. A handoff link that authenticates by this
 * directory (`handoffLink({ peerOf: directory.peerOf })`) needs the list:
 * otherwise a node that announces a region could also send offers as it.
 */

import { ANNOUNCE_RETRY_MAX_MS, ANNOUNCE_RETRY_MS } from '../lobby.js';
import { nodeHexOf } from '../store/host.js';
import type { NodeDescriptor } from '../node.js';
import { joinStore, type JoinedStoreHandle } from '../store/join.js';
import type { StoreTransport } from '../store/host.js';
import type { ActionSpec, Cancel, InputSpec, StoreDefinition } from '../store/types.js';

/** A node that can join stores and use the directory. */
export interface WorldNode extends StoreTransport {
  announce(capabilities: readonly string[]): Promise<void>;
  query(capability: string): Promise<NodeDescriptor[]>;
}

/** Region `r:<rx>:<rz>` for a position, with regions `size` units square. */
export function regionOf(x: number, z: number, size: number): string {
  if (!(size > 0)) throw new RangeError('region size must be positive');
  return `r:${Math.floor(x / size)}:${Math.floor(z / size)}`;
}

/** The regions within `radius` regions of a position (a square, `(2r+1)²`). */
export function regionsAround(x: number, z: number, options: { readonly size: number; readonly radius?: number }): string[] {
  const radius = Math.max(0, Math.floor(options.radius ?? 1));
  const cx = Math.floor(x / options.size);
  const cz = Math.floor(z / options.size);
  const out: string[] = [];
  for (let dx = -radius; dx <= radius; dx += 1) {
    for (let dz = -radius; dz <= radius; dz += 1) out.push(`r:${cx + dx}:${cz + dz}`);
  }
  return out;
}

/** The directory tag a region host announces. */
export function regionTag(world: string, region: string): string {
  return `net-world:${world}:region:${region}`;
}

/**
 * The tag a player announces while in a world (see {@link joinWorld}'s
 * `announce`). Nothing looks it up: like a lobby's seek tag, it says why
 * the player announces at all.
 */
export function worldPlayerTag(world: string): string {
  return `net-world:${world}:player`;
}

/**
 * How often region hosts re-announce: an announcement is a lease, held
 * for the leaf's 300 s TTL. 30 s, not 2 s, for the reason
 * `LOBBY_ANNOUNCE_MS` gives: re-announcements flood through the anchor to
 * every peer, and at 2 s they saturated a host's anchor link at 64 nodes.
 * A failed announcement is retried sooner, as a lobby's is
 * (`ANNOUNCE_RETRY_MS`, doubling up to `ANNOUNCE_RETRY_MAX_MS`).
 */
export const REGION_ANNOUNCE_MS = 30_000;

/**
 * Announce that this node hosts `regions` of `world`, and keep announcing
 * (an announcement is a lease). `announce` replaces a node's tags, so pass
 * any other tags this node carries in `tags`. Returns a stop function.
 */
export function announceRegions(
  node: Pick<WorldNode, 'announce'>,
  world: string,
  regions: readonly string[],
  options: { readonly tags?: readonly string[]; readonly everyMs?: number } = {},
): Cancel {
  const tags = [...(options.tags ?? []), ...regions.map(region => regionTag(world, region))];
  return announceTags(node, tags, options.everyMs ?? REGION_ANNOUNCE_MS).stop;
}

/**
 * Announce `tags` now and every `everyMs` (an announcement is a lease); a
 * failed one is retried on a short doubling backoff. `settled` is called
 * once, when the first attempt succeeds or fails. `stop` ends it; `idle`
 * resolves once no announcement is in flight, so a withdrawal that follows
 * cannot be overtaken by one landing late.
 */
function announceTags(
  node: Pick<WorldNode, 'announce'>,
  tags: readonly string[],
  everyMs: number,
  settled?: () => void,
): { readonly stop: Cancel; idle(): Promise<void> } {
  let stopped = false;
  const inFlight = new Set<Promise<void>>();
  // A failed announcement is retried on a short backoff of its own: a
  // region nobody can find for a whole lease refresh is a hole in the map.
  let retry: ReturnType<typeof setTimeout> | null = null;
  let retryMs = ANNOUNCE_RETRY_MS;
  const once = () => {
    if (stopped) return;
    if (retry !== null) {
      clearTimeout(retry);
      retry = null;
    }
    const sent = node.announce(tags).then(
      () => {
        settled?.();
        retryMs = ANNOUNCE_RETRY_MS;
      },
      () => {
        settled?.();
        if (stopped || retry !== null) return;
        retry = setTimeout(() => {
          retry = null;
          once();
        }, retryMs);
        (retry as { unref?: () => void }).unref?.();
        retryMs = Math.min(retryMs * 2, ANNOUNCE_RETRY_MAX_MS);
      },
    );
    inFlight.add(sent);
    void sent.finally(() => inFlight.delete(sent));
  };
  once();
  const timer = setInterval(once, everyMs);
  (timer as { unref?: () => void }).unref?.();
  return {
    stop: () => {
      stopped = true;
      clearInterval(timer);
      if (retry !== null) clearTimeout(retry);
    },
    idle: async () => {
      await Promise.allSettled([...inFlight]);
    },
  };
}

/** What the directory knows about a region. */
export type RegionLookup =
  | { readonly status: 'hosted'; readonly host: string }
  | { readonly status: 'unhosted' }
  | { readonly status: 'ambiguous'; readonly hosts: readonly string[] };

/** A cached view of which node hosts which region. */
export interface RegionDirectory {
  /** Ask the mesh now (and cache the answer). */
  lookup(region: string): Promise<RegionLookup>;
  /** The cached host of a region, 16 hex, or `null` — synchronous, for `handoffLink`'s `peerOf`. */
  peerOf(region: string): string | null;
}

/** {@link regionDirectory}'s argument. */
export interface RegionDirectoryOptions {
  readonly node: Pick<WorldNode, 'query'>;
  readonly world: string;
  /**
   * The node ids (16 hex) that may host this world's regions. Announcements
   * from any other node are ignored. Omit, and a region more than one node
   * claims is `ambiguous`.
   */
  readonly trustedHosts?: readonly string[];
}

/** A region directory over the mesh's signed announcements. */
export function regionDirectory(options: RegionDirectoryOptions): RegionDirectory {
  const trusted =
    options.trustedHosts === undefined
      ? null
      : new Set(options.trustedHosts.map(id => nodeHexOf(id)).filter((id): id is string => id !== null));
  const cache = new Map<string, RegionLookup>();
  return {
    async lookup(region) {
      let found: NodeDescriptor[];
      try {
        found = await options.node.query(regionTag(options.world, region));
      } catch {
        found = [];
      }
      const hosts = [
        ...new Set(
          found
            .map(descriptor => nodeHexOf(descriptor.peerIdHex))
            .filter((id): id is string => id !== null && (trusted === null || trusted.has(id))),
        ),
      ].sort();
      const answer: RegionLookup =
        hosts.length === 0
          ? { status: 'unhosted' }
          : hosts.length === 1
            ? { status: 'hosted', host: hosts[0]! }
            : { status: 'ambiguous', hosts };
      cache.set(region, answer);
      return answer;
    },
    peerOf(region) {
      const known = cache.get(region);
      return known?.status === 'hosted' ? known.host : null;
    },
  };
}

/** One region of a player's world view. */
export interface WorldRegion {
  readonly region: string;
  /**
   * `looking` (directory lookup pending), `unhosted`, `ambiguous`,
   * `joining`, `ready`, or `failed`. A ready region whose replica turns
   * terminal (its host's store closed or restarted) goes back to `failed`
   * and is retried every `retryMs`, like one that never joined.
   */
  readonly phase: 'looking' | 'unhosted' | 'ambiguous' | 'joining' | 'ready' | 'failed';
  readonly host: string | null;
}

/** {@link joinWorld}'s argument. */
export interface JoinWorldOptions<S extends object, A extends ActionSpec, I extends InputSpec> {
  readonly node: WorldNode;
  readonly world: string;
  /** Every region's store definition (one definition, one store per region). */
  readonly definition: StoreDefinition<S, A, I>;
  /** The top-level entity map the view merges across regions. */
  readonly collection: string;
  readonly position: { readonly x: number; readonly z: number };
  /** Region size, the same the hosts use. */
  readonly size: number;
  /** Regions kept around the player's. Default 1 (a 3×3 block). Regions beyond `radius + 1` are released. */
  readonly radius?: number;
  readonly key: string;
  readonly audience?: readonly string[];
  readonly maxEventBytes: number;
  /** The directory to use; default one over `node` (with `trustedHosts`). */
  readonly directory?: RegionDirectory;
  readonly trustedHosts?: readonly string[];
  /**
   * An entity's position, to break a tie when it shows in two regions at
   * once (a handoff's source and destination replicas can briefly both hold
   * it): the copy from the region containing it wins. Default: the first
   * region's copy.
   */
  readonly positionOf?: (entity: unknown) => { readonly x: number; readonly z: number } | null;
  /** Retry an unhosted or failed region this often, ms. Default 2000. */
  readonly retryMs?: number;
  /**
   * Announce this player, and keep the announcement up while the view is
   * open (default `true`). A browser host accepts a relayed handshake
   * only from a peer whose signed announcement it holds, so a player that
   * has announced nothing cannot join any region (BUG_AUDIT_2026_11_14
   * WORLD-07). Each region join waits for the first announcement to
   * settle. `announce` replaces a node's tags: pass the others it should
   * keep in `tags`, which are announced again on `close()`. `false`
   * for a node that manages its own announcement.
   */
  readonly announce?: boolean;
  /** Tags announced beside the player's (see `announce`). */
  readonly tags?: readonly string[];
  /**
   * How long an entity that vanishes from a region the view still holds
   * stays in the view at its last state, ms. Default 500. A handoff freezes
   * an entity at its source before the destination's replica shows it, and
   * without this it would blink out at the border. It stops lingering as
   * soon as it appears in any region. `0` disables. Entities of a region
   * released because the player moved away go at once.
   */
  readonly lingerMs?: number;
}

/** A player's view of a world across regions. */
export interface WorldView<E, A extends ActionSpec> {
  /** Every entity in the regions held, merged by id. Satisfies `bindEntities`' store. */
  getState(): Readonly<Record<string, E>>;
  subscribe(listener: (entities: Readonly<Record<string, E>>, previous: Readonly<Record<string, E>>) => void): Cancel;
  /** Move: regions come into and go out of the view. */
  setPosition(x: number, z: number): void;
  /** The region the player is in. */
  currentRegion(): string;
  regions(): readonly WorldRegion[];
  /** An action, sent to the region the player is in. Rejects if that region is not ready. */
  act<K extends keyof A & string>(name: K, input: A[K]['input']): Promise<A[K]['output']>;
  close(): Promise<void>;
}

interface Held<S extends object, A extends ActionSpec, I extends InputSpec> {
  phase: WorldRegion['phase'];
  host: string | null;
  replica: JoinedStoreHandle<S, A, I> | null;
  stop: Cancel | null;
  retry: ReturnType<typeof setTimeout> | null;
}

/** Join a world: the player's region and its neighbours, merged into one view. */
export function joinWorld<S extends object, A extends ActionSpec, I extends InputSpec, E = unknown>(
  options: JoinWorldOptions<S, A, I>,
): WorldView<E, A> {
  const radius = Math.max(0, Math.floor(options.radius ?? 1));
  const retryMs = options.retryMs ?? 2_000;
  const directory =
    options.directory ??
    regionDirectory({
      node: options.node,
      world: options.world,
      ...(options.trustedHosts === undefined ? {} : { trustedHosts: options.trustedHosts }),
    });
  const held = new Map<string, Held<S, A, I>>();
  const listeners = new Set<(next: Readonly<Record<string, E>>, previous: Readonly<Record<string, E>>) => void>();
  let position = { x: options.position.x, z: options.position.z };
  let merged: Readonly<Record<string, E>> = {};
  let closed = false;
  // The player's announcement (WORLD-07), and the first attempt's
  // settling, which every region join waits for: discovery before connect.
  const keep = [...(options.tags ?? [])];
  let announcing: ReturnType<typeof announceTags> | null = null;
  let firstAnnounce: Promise<void> = Promise.resolve();
  if (options.announce ?? true) {
    let settle!: () => void;
    firstAnnounce = new Promise<void>(resolve => {
      settle = resolve;
    });
    announcing = announceTags(options.node, [...keep, worldPlayerTag(options.world)], REGION_ANNOUNCE_MS, settle);
  }
  const lingerMs = Math.max(0, options.lingerMs ?? 500);
  // Where each entity in `merged` came from, and entities lingering after
  // vanishing from a held region: their last state and when they vanished.
  let origin = new Map<string, string>();
  const lingering = new Map<string, { entity: E; region: string; since: number }>();
  let lingerTimer: ReturnType<typeof setTimeout> | null = null;

  const remerge = () => {
    const next: Record<string, E> = {};
    const from = new Map<string, string>();
    for (const [region, entry] of held) {
      if (entry.phase !== 'ready' || entry.replica === null) continue;
      const doc = entry.replica.getState() as Record<string, unknown>;
      const entities = doc[options.collection];
      if (typeof entities !== 'object' || entities === null) continue;
      for (const [id, entity] of Object.entries(entities as Record<string, E>)) {
        const already = from.get(id);
        if (already !== undefined) {
          // In two regions at once (mid-handoff): keep the copy from the
          // region that contains it, when we can tell.
          const at = options.positionOf?.(entity) ?? null;
          if (at === null || regionOf(at.x, at.z, options.size) !== region) continue;
        }
        Object.defineProperty(next, id, { value: entity, enumerable: true, writable: true, configurable: true });
        from.set(id, region);
      }
    }
    // Vanished from a region still held: linger. Reappeared anywhere, or its
    // region released, or its time up: gone from the lingering set.
    const at = Date.now();
    for (const [id, region] of origin) {
      if (from.has(id) || lingering.has(id) || lingerMs === 0) continue;
      if (held.get(region)?.phase === 'ready') {
        lingering.set(id, { entity: merged[id] as E, region, since: at });
      }
    }
    let soonest = Infinity;
    for (const [id, linger] of lingering) {
      if (from.has(id) || held.get(linger.region)?.phase !== 'ready' || at - linger.since >= lingerMs) {
        lingering.delete(id);
        continue;
      }
      Object.defineProperty(next, id, { value: linger.entity, enumerable: true, writable: true, configurable: true });
      soonest = Math.min(soonest, linger.since + lingerMs);
    }
    if (lingerTimer !== null) clearTimeout(lingerTimer);
    lingerTimer = null;
    if (soonest !== Infinity && !closed) {
      lingerTimer = setTimeout(remerge, Math.max(0, soonest - at) + 1);
      (lingerTimer as { unref?: () => void }).unref?.();
    }
    origin = from;
    const previous = merged;
    merged = next;
    for (const listener of [...listeners]) {
      try {
        listener(merged, previous);
      } catch {
        // One listener's bug is not the view's.
      }
    }
  };

  const release = (region: string) => {
    const entry = held.get(region);
    if (entry === undefined) return;
    held.delete(region);
    entry.stop?.();
    if (entry.retry !== null) clearTimeout(entry.retry);
    if (entry.replica !== null) void entry.replica.close().catch(() => undefined);
    remerge();
  };

  const acquire = (region: string) => {
    if (held.has(region) || closed) return;
    const entry: Held<S, A, I> = { phase: 'looking', host: null, replica: null, stop: null, retry: null };
    held.set(region, entry);
    const later = () => {
      if (held.get(region) !== entry || closed) return;
      entry.retry = setTimeout(() => {
        entry.retry = null;
        if (held.get(region) !== entry || closed) return;
        entry.phase = 'looking';
        void attempt();
      }, retryMs);
      (entry.retry as { unref?: () => void }).unref?.();
    };
    const attempt = async () => {
      await firstAnnounce;
      if (held.get(region) !== entry || closed) return;
      const found = await directory.lookup(region);
      if (held.get(region) !== entry || closed) return;
      if (found.status !== 'hosted') {
        entry.phase = found.status;
        later();
        return;
      }
      entry.host = found.host;
      entry.phase = 'joining';
      const replica = joinStore<S, A, I>({
        definition: options.definition,
        transport: options.node,
        host: found.host,
        store: region,
        audience: options.audience ?? [],
        key: options.key,
        maxEventBytes: options.maxEventBytes,
      });
      entry.replica = replica;
      entry.stop = replica.subscribe(() => {
        if (held.get(region) === entry && entry.phase === 'ready') remerge();
      });
      try {
        await replica.ready();
      } catch {
        if (held.get(region) !== entry) return;
        entry.stop?.();
        entry.stop = null;
        entry.replica = null;
        entry.phase = 'failed';
        void replica.close().catch(() => undefined);
        later();
        return;
      }
      if (held.get(region) !== entry || closed) {
        void replica.close().catch(() => undefined);
        return;
      }
      entry.phase = 'ready';
      // A ready replica that turns terminal (its host's store closed, or
      // restarted at the same node: `owner-lost`) is not coming back on
      // its own. The region is failed and acquired afresh under the retry
      // policy (WORLD-06); an action in flight on the old replica is
      // settled by its close, never re-sent.
      const lost = () => {
        if (held.get(region) !== entry || closed || entry.replica !== replica) return;
        entry.stop?.();
        entry.stop = null;
        entry.replica = null;
        entry.phase = 'failed';
        void replica.close().catch(() => undefined);
        remerge();
        later();
      };
      const terminal = (phase: string) => phase === 'failed' || phase === 'closed';
      const stopData = entry.stop;
      // Deferred: the status is published from inside the replica's own
      // frame, and the teardown closes that replica.
      const stopStatus = replica.subscribeStatus(status => {
        if (terminal(status.phase)) queueMicrotask(lost);
      });
      entry.stop = () => {
        stopData?.();
        stopStatus();
      };
      if (terminal(replica.getStatus().phase)) {
        lost();
        return;
      }
      remerge();
    };
    void attempt();
  };

  const reconcile = () => {
    const wanted = new Set(regionsAround(position.x, position.z, { size: options.size, radius }));
    const kept = new Set(regionsAround(position.x, position.z, { size: options.size, radius: radius + 1 }));
    for (const region of [...held.keys()]) if (!kept.has(region)) release(region);
    for (const region of wanted) acquire(region);
  };

  reconcile();

  return {
    getState: () => merged,
    subscribe(listener) {
      listeners.add(listener);
      return () => {
        listeners.delete(listener);
      };
    },
    setPosition(x, z) {
      if (closed) return;
      position = { x, z };
      reconcile();
    },
    currentRegion: () => regionOf(position.x, position.z, options.size),
    regions: () => [...held].map(([region, entry]) => ({ region, phase: entry.phase, host: entry.host })),
    act(name, input) {
      const region = regionOf(position.x, position.z, options.size);
      const entry = held.get(region);
      if (entry === undefined || entry.phase !== 'ready' || entry.replica === null) {
        return Promise.reject(new Error(`region ${region} is not ready (${entry?.phase ?? 'not held'})`));
      }
      return entry.replica.act(name, input);
    },
    async close() {
      if (closed) return;
      closed = true;
      if (lingerTimer !== null) clearTimeout(lingerTimer);
      for (const region of [...held.keys()]) release(region);
      listeners.clear();
      if (announcing !== null) {
        announcing.stop();
        await announcing.idle();
        // Withdraw the player tag, keeping the node's others.
        await options.node.announce(keep).catch(() => undefined);
      }
    },
  };
}

