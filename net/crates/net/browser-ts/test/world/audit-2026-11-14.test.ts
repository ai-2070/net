// World fixes from BUG_AUDIT_2026_11_14 (WORLD-01, -03, -04, -05, -07).

import { describe, expect, it } from 'vitest';

import { createLocalMesh } from '../../src/local.js';
import {
  handoffLink,
  regionHandoffs,
  regionState,
  type HandoffEvent,
  type HandoffTiming,
  type RegionState,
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
