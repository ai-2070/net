// World fixes from BUG_AUDIT_2026_11_14 (WORLD-01, -02, -03, -04, -05, -07).

import { describe, expect, it } from 'vitest';

import { createLocalMesh } from '../../src/local.js';
import {
  beginHandoff,
  handoffLink,
  onHandoffOffer,
  parseHandoffLedger,
  pruneHandled,
  regionHandoffs,
  regionState,
  reofferHandoff,
  retryHandoffs,
  type HandoffEvent,
  type HandoffTiming,
  type RegionState,
  MAX_ACTION_HORIZON_MS,
} from '../../src/world/index.js';

const A = '00000000000000a0';
const B = '00000000000000b0';
const LABEL = 'test-world.audit';

interface Ship {
  readonly hp: number;
}

async function until(check: () => boolean, ms = 3000): Promise<void> {
  const deadline = Date.now() + ms;
  while (!check()) {
    if (Date.now() > deadline) throw new Error('timed out');
    await new Promise(resolve => setTimeout(resolve, 10));
  }
}

/** A region driver over an in-memory state. */
function memoryRegion(
  transport: ReturnType<ReturnType<typeof createLocalMesh>['node']>,
  name: string,
  directory: Record<string, string>,
  ships: Record<string, Ship> = {},
  extra: { timing?: HandoffTiming; persist?: () => void | Promise<void> } = {},
) {
  let state: RegionState<Ship> = regionState(name, ships);
  const events: HandoffEvent[] = [];
  const link = handoffLink<Ship>({ transport, label: LABEL, peerOf: r => directory[r] ?? null });
  const handoffs = regionHandoffs<Ship>({
    link,
    region: name,
    load: () => state,
    commit: next => {
      state = next;
    },
    ...(extra.persist ? { persist: extra.persist } : {}),
    onEvent: event => events.push(event),
    timing: extra.timing ?? { retryMs: 50, giveUpMs: 400, handledRetentionMs: 60_000 },
    tickMs: 20,
  });
  return {
    state: () => state,
    setState: (next: RegionState<Ship>) => {
      state = next;
    },
    events,
    link,
    handoffs,
    close: () => {
      handoffs.close();
      link.close();
    },
  };
}

describe('WORLD-01: a handoff reaches its destination region, not every region on that node', () => {
  it('two regions on one node: only the addressed one admits the ship', async () => {
    const mesh = createLocalMesh();
    const directory = { west: A, east: B, north: B };
    const west = memoryRegion(mesh.node(A), 'west', directory, { s1: { hp: 7 } });
    const nodeB = mesh.node(B);
    const east = memoryRegion(nodeB, 'east', directory);
    const north = memoryRegion(nodeB, 'north', directory);
    await west.handoffs.handoff('s1', 'east');
    await until(() => west.events.some(e => e.type === 'moved'));
    // Settle any copies still in flight.
    await new Promise(resolve => setTimeout(resolve, 200));
    expect(Object.keys(east.state().entities)).toEqual(['s1']);
    expect(Object.keys(north.state().entities)).toEqual([]);
    expect(north.events).toEqual([]);
    for (const r of [west, east, north]) r.close();
  });

  it('a frame naming no destination is refused where two regions share the node, handled where one is alone', async () => {
    // An older sender: the same frames, without the destination field.
    const older = (transport: ReturnType<ReturnType<typeof createLocalMesh>['node']>) =>
      new Proxy(transport, {
        get(target, key, receiver) {
          if (key !== 'openStream') return Reflect.get(target, key, receiver) as unknown;
          return async (opts: Parameters<typeof target.openStream>[0]) => {
            const stream = await target.openStream(opts);
            return {
              send: (payload: Uint8Array) => {
                const frame = JSON.parse(new TextDecoder().decode(payload)) as Record<string, unknown>;
                delete frame.t;
                return stream.send(new TextEncoder().encode(JSON.stringify(frame)));
              },
              close: () => stream.close(),
            };
          };
        },
      });
    const shared = createLocalMesh();
    const dirShared = { west: A, east: B, north: B };
    const west = memoryRegion(older(shared.node(A)), 'west', dirShared, { s1: { hp: 7 } });
    const nodeB = shared.node(B);
    const east = memoryRegion(nodeB, 'east', dirShared);
    const north = memoryRegion(nodeB, 'north', dirShared);
    await west.handoffs.handoff('s1', 'east');
    await until(() => (east.link.dropped['no-destination'] ?? 0) > 0);
    expect(Object.keys(east.state().entities)).toEqual([]);
    expect(Object.keys(north.state().entities)).toEqual([]);
    for (const r of [west, east, north]) r.close();

    const alone = createLocalMesh();
    const dirAlone = { west: A, east: B };
    const west2 = memoryRegion(older(alone.node(A)), 'west', dirAlone, { s1: { hp: 7 } });
    const east2 = memoryRegion(alone.node(B), 'east', dirAlone);
    await west2.handoffs.handoff('s1', 'east');
    await until(() => west2.events.some(e => e.type === 'moved'));
    expect(Object.keys(east2.state().entities)).toEqual(['s1']);
    for (const r of [west2, east2]) r.close();
  });

  it('a forwarded action runs in the addressed region only', async () => {
    const mesh = createLocalMesh();
    const directory = { west: A, east: B, north: B };
    const ran: string[] = [];
    const nodeB = mesh.node(B);
    const serving = (name: string) => {
      let state: RegionState<Ship> = regionState(name, {});
      const link = handoffLink<Ship>({ transport: nodeB, label: LABEL, peerOf: r => directory[r as keyof typeof directory] ?? null });
      const handoffs = regionHandoffs<Ship>({
        link,
        region: name,
        load: () => state,
        commit: next => {
          state = next;
        },
        actions: {
          ping: entities => {
            ran.push(name);
            return { entities, output: name };
          },
        },
        tickMs: 20,
      });
      return () => {
        handoffs.close();
        link.close();
      };
    };
    const closeEast = serving('east');
    const closeNorth = serving('north');
    const west = memoryRegion(mesh.node(A), 'west', directory);
    await expect(west.handoffs.forward('east', 'ping', null)).resolves.toBe('east');
    await new Promise(resolve => setTimeout(resolve, 100));
    expect(ran).toEqual(['east']);
    west.close();
    closeEast();
    closeNorth();
  });
});

describe('WORLD-04: a duplicate request does not answer past a failed persist', () => {
  it('no accept goes back until the admission is durable', async () => {
    const mesh = createLocalMesh();
    const directory = { west: A, east: B };
    const timing = { retryMs: 30, giveUpMs: 10_000, handledRetentionMs: 60_000 };
    let durable = false;
    let durableEntities: readonly string[] = [];
    const west = memoryRegion(mesh.node(A), 'west', directory, { s1: { hp: 7 } }, { timing });
    const east = memoryRegion(mesh.node(B), 'east', directory, {}, {
      timing,
      persist: () => {
        if (!durable) throw new Error('append: disk full');
        durableEntities = Object.keys(east.state().entities);
      },
    });
    await west.handoffs.handoff('s1', 'east');
    // The offer is admitted in memory and its persist fails; the source's
    // retries are duplicates of a decision that is not durable.
    await new Promise(resolve => setTimeout(resolve, 300));
    expect(west.events.filter(e => e.type === 'moved')).toEqual([]);
    durable = true;
    await until(() => west.events.some(e => e.type === 'moved'));
    expect(durableEntities).toEqual(['s1']);
    west.close();
    east.close();
  });

  it('a duplicate forwarded action is not answered past a failed persist', async () => {
    const mesh = createLocalMesh();
    const directory: Record<string, string> = { west: A, east: B };
    let durable = false;
    let state: RegionState<Ship> = regionState('east', { s1: { hp: 7 } });
    const link = handoffLink<Ship>({ transport: mesh.node(B), label: LABEL, peerOf: r => directory[r] ?? null });
    const east = regionHandoffs<Ship>({
      link,
      region: 'east',
      load: () => state,
      commit: next => {
        state = next;
      },
      persist: () => {
        if (!durable) throw new Error('append: disk full');
      },
      actions: { hit: entities => ({ entities: { ...entities, s1: { hp: entities.s1!.hp - 1 } }, output: 'hit' }) },
      actionTiming: { retryMs: 30, giveUpMs: 10_000, handledRetentionMs: 60_000 },
      tickMs: 20,
    });
    const west = memoryRegion(mesh.node(A), 'west', directory, {}, { timing: { retryMs: 30, giveUpMs: 10_000, handledRetentionMs: 60_000 } });
    let answered = false;
    const result = west.handoffs.forward('east', 'hit', null).then(output => {
      answered = true;
      return output;
    });
    await new Promise(resolve => setTimeout(resolve, 300));
    expect(answered).toBe(false);
    durable = true;
    await expect(result).resolves.toBe('hit');
    expect(state.entities.s1!.hp).toBe(6); // applied once
    west.close();
    east.close();
    link.close();
  });
});

describe('WORLD-03: a re-offer cannot outlive the destination decision retention', () => {
  const T = { retryMs: 250, giveUpMs: 1_000, handledRetentionMs: 10_000 };

  it('the destination forgot nothing a re-offer could still reach: past the window, re-offering is refused', () => {
    let west = regionState<Ship>('west', { s1: { hp: 7 } });
    let east = regionState<Ship>('east', {});
    west = beginHandoff(west, 's1', 'east', 'h1', 0).state;
    // East admits it; the accept never reaches west.
    east = onHandoffOffer(east, { k: 'offer', id: 'h1', from: 'west', entity: 's1', state: { hp: 7 } }, 10).state;
    west = retryHandoffs(west, 1_000, T).state;
    expect(west.outgoing.h1!.unresolved).toBe(true);
    // Recovery within the window works, and restarts only the give-up clock.
    west = reofferHandoff(west, 'h1', 2_000, T).state;
    west = retryHandoffs(west, 3_000, T).state;
    expect(west.outgoing.h1!.unresolved).toBe(true);
    // East forgets its decision after its retention…
    east = pruneHandled(east, 10_011, T);
    expect(east.handled).toEqual({});
    // …so a re-offer then would be refused `occupied`, and west would
    // restore its frozen copy: the ship live twice. West refuses to send it.
    expect(() => reofferHandoff(west, 'h1', 9_500, T)).toThrow(/may have forgotten its decision/);
  });

  it('the window is counted from the first offer, which a stored ledger keeps', () => {
    let west = regionState<Ship>('west', { s1: { hp: 7 } });
    west = beginHandoff(west, 's1', 'east', 'h1', 0).state;
    west = retryHandoffs(west, 1_000, T).state;
    west = reofferHandoff(west, 'h1', 7_000, T).state; // 7 000 + 2 × 1 000 < 10 000 (send window + transit)
    const stored = parseHandoffLedger<Ship>(JSON.parse(JSON.stringify({ outgoing: west.outgoing, handled: {} })), v => v as Ship);
    expect(stored.outgoing.h1!.born).toBe(0);
    west = retryHandoffs({ ...west, outgoing: stored.outgoing }, 9_000, T).state;
    expect(() => reofferHandoff(west, 'h1', 9_000, T)).toThrow(/may have forgotten its decision/);
  });
});

describe('WORLD-05: a receiver keeps an action record for as long as its sender may retry', () => {
  it('a short local actionTiming does not let a long-retrying sender run the action twice', async () => {
    const mesh = createLocalMesh();
    const directory: Record<string, string> = { west: A, east: B };
    let clock = 0;
    const now = () => clock;
    // East: a short horizon of its own (give up 500 ms, remember 10 s).
    let east: RegionState<Ship> = regionState('east', { s1: { hp: 10 } });
    const eastLink = handoffLink<Ship>({ transport: mesh.node(B), label: LABEL, peerOf: r => directory[r] ?? null });
    let dropResults = true;
    const send = eastLink.send.bind(eastLink);
    (eastLink as { send: typeof eastLink.send }).send = message => {
      if (dropResults && message.body.k === 'result') return;
      send(message);
    };
    let runs = 0;
    const eastDriver = regionHandoffs<Ship>({
      link: eastLink,
      region: 'east',
      load: () => east,
      commit: next => {
        east = next;
      },
      actions: {
        hit: entities => {
          runs += 1;
          return { entities: { ...entities, s1: { hp: entities.s1!.hp - 1 } }, output: 'hit' };
        },
      },
      actionTiming: { retryMs: 50, giveUpMs: 500, handledRetentionMs: 10_000 },
      tickMs: 10,
      now,
    });
    // West: retries for a minute.
    let west: RegionState<Ship> = regionState('west', {});
    const westLink = handoffLink<Ship>({ transport: mesh.node(A), label: LABEL, peerOf: r => directory[r] ?? null });
    const westDriver = regionHandoffs<Ship>({
      link: westLink,
      region: 'west',
      load: () => west,
      commit: next => {
        west = next;
      },
      actionTiming: { retryMs: 50, giveUpMs: 60_000, handledRetentionMs: 600_000 },
      tickMs: 10,
      now,
    });
    const result = westDriver.forward('east', 'hit', null);
    await until(() => runs === 1);
    // Every answer is lost for 20 s of east's clock: past its own
    // retention, well inside west's give-up.
    for (let k = 0; k < 40; k += 1) {
      clock += 500;
      await new Promise(resolve => setTimeout(resolve, 15));
    }
    dropResults = false;
    clock += 100;
    await expect(result).resolves.toBe('hit');
    expect(runs).toBe(1);
    expect(east.entities.s1!.hp).toBe(9);
    for (const d of [eastDriver, westDriver]) d.close();
    eastLink.close();
    westLink.close();
  });

  it('actionTiming is validated like handoff timing', () => {
    const mesh = createLocalMesh();
    const link = handoffLink<Ship>({ transport: mesh.node(A), label: LABEL, peerOf: () => null });
    let state = regionState<Ship>('west', {});
    expect(() =>
      regionHandoffs<Ship>({
        link,
        region: 'west',
        load: () => state,
        commit: next => {
          state = next;
        },
        actionTiming: { giveUpMs: 1_000, handledRetentionMs: 500 },
      }),
    ).toThrow(RangeError);
    link.close();
  });
});

describe('review follow-ups: re-offer and action-horizon bounds', () => {
  const T = { retryMs: 250, giveUpMs: 1_000, handledRetentionMs: 10_000 };

  it('a ledger from before `born` cannot be re-offered: its age is unknown', () => {
    let west = regionState<Ship>('west', { s1: { hp: 7 } });
    west = beginHandoff(west, 's1', 'east', 'h1', 0).state;
    west = retryHandoffs(west, 1_000, T).state;
    // The stored shape an older version wrote: no `born`, `since` reset.
    const { born: _born, ...legacy } = west.outgoing.h1!;
    const old = { ...west, outgoing: { h1: { ...legacy, since: 500 } } };
    expect(() => reofferHandoff(old, 'h1', 1_500, T)).toThrow(/no recorded start/);
  });

  it('a stored ledger with a non-finite `born` is refused', () => {
    const outgoing = { h1: { entity: 's1', state: { hp: 1 }, to: 'east', since: 0, sentAt: 0, unresolved: true, born: 'soon' } };
    expect(() => parseHandoffLedger<Ship>({ outgoing, handled: {} }, v => v as Ship)).toThrow(/finite/);
  });

  it('a sender may not retry longer than a receiver keeps the record', () => {
    const mesh = createLocalMesh();
    const link = handoffLink<Ship>({ transport: mesh.node(A), label: LABEL, peerOf: () => null });
    let state = regionState<Ship>('west', {});
    expect(() =>
      regionHandoffs<Ship>({
        link,
        region: 'west',
        load: () => state,
        commit: next => {
          state = next;
        },
        actionTiming: { giveUpMs: MAX_ACTION_HORIZON_MS + 1, handledRetentionMs: MAX_ACTION_HORIZON_MS * 2 },
      }),
    ).toThrow(RangeError);
    link.close();
  });
});

describe('WORLD-02: two regions on one node hand off through a local carrier', () => {
  it('a handoff and a forwarded action between colocated regions complete, though the directory leaves the node out', async () => {
    const mesh = createLocalMesh();
    const node = mesh.node(A);
    // The node's own directory: discovery excludes the node itself, so it
    // places neither of its own regions.
    const directory: Record<string, string> = {};
    const west = memoryRegion(node, 'west', directory, { s1: { hp: 7 } });
    const east = memoryRegion(node, 'east', directory);
    await west.handoffs.handoff('s1', 'east');
    await until(() => west.events.some(e => e.type === 'moved'));
    expect(Object.keys(east.state().entities)).toEqual(['s1']);
    expect(Object.keys(west.state().entities)).toEqual([]);
    expect(west.link.dropped['unknown-region']).toBeUndefined();
    west.close();
    east.close();

    // Forwarded actions take the same carrier, and are answered.
    const ran: string[] = [];
    const serving = (name: string) => {
      let state: RegionState<Ship> = regionState(name, {});
      const link = handoffLink<Ship>({ transport: node, label: LABEL, peerOf: () => null });
      const handoffs = regionHandoffs<Ship>({
        link,
        region: name,
        load: () => state,
        commit: next => {
          state = next;
        },
        actions: {
          ping: entities => {
            ran.push(name);
            return { entities, output: name };
          },
        },
        tickMs: 20,
      });
      return { handoffs, close: () => (handoffs.close(), link.close()) };
    };
    const a = serving('a');
    const b = serving('b');
    await expect(a.handoffs.forward('b', 'ping', null)).resolves.toBe('b');
    expect(ran).toEqual(['b']);
    a.close();
    b.close();
  });

  it('a closed region is no longer delivered to in-process', async () => {
    const mesh = createLocalMesh();
    const node = mesh.node(A);
    const west = memoryRegion(node, 'west', {}, { s1: { hp: 7 } });
    const east = memoryRegion(node, 'east', {});
    east.close();
    await west.handoffs.handoff('s1', 'east');
    await new Promise(resolve => setTimeout(resolve, 100));
    // Nothing serves east here now, and the directory places it nowhere.
    expect(west.link.dropped['unknown-region']).toBeGreaterThan(0);
    expect(Object.keys(east.state().entities)).toEqual([]);
    west.close();
  });
});
