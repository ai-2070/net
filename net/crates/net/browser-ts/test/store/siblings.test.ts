/**
 * Two stores of one definition hosted on ONE node (the `store` option): a
 * player's messages reach the store that issued its handle, and a handle
 * no store issued is refused exactly once.
 *
 * Every hosted store on a node sees every frame. Before, a store that did
 * not know a handle answered `closed` on the owner's behalf, and when it
 * answered first the player's action was refused although the store it was
 * for was serving it.
 */

import { describe, expect, it } from 'vitest';

import { createLocalMesh } from '../../src/local.js';
import { defineStore } from '../../src/store/definition.js';
import { hostStore } from '../../src/store/host.js';
import { joinStore } from '../../src/store/join.js';
import { decodeMessage, encodeMessage, type Hex } from '../../src/store/wire.js';

const HOST = '00000000000000aa';
const PLAYER = '00000000000000b1';
const PROBE = '00000000000000b2';

type Actions = { name: { input: Record<string, never>; output: { readonly store: string } } };
const definition = defineStore<{ readonly n: number }, Actions, Record<string, never>>({
  id: 'siblings-test',
  version: 1,
  state: value => ({ n: Number((value as { n: unknown }).n) }),
  empty: () => ({ n: 0 }),
  visibility: 'open',
  actions: { name: { input: () => ({}), output: value => ({ store: String((value as { store: unknown }).store) }) } },
  inputs: {},
});

describe('stores sharing a node', () => {
  it('route every message to the store that issued its handle, and refuse an unknown one once', async () => {
    const mesh = createLocalMesh();
    const hostNode = mesh.node(HOST);
    const hosts = ['north', 'south'].map(store =>
      hostStore({
        definition,
        store,
        transport: hostNode,
        initialState: { n: 0 },
        maxEventBytes: 8104,
        authorize: () => true,
        actions: { name: () => ({ store }) },
        inputs: {},
      }),
    );
    const playerNode = mesh.node(PLAYER);
    const replicas = ['north', 'south'].map(store =>
      joinStore({ definition, store, transport: playerNode, host: HOST, audience: [], key: 'p', maxEventBytes: 8104 }),
    );
    await Promise.all(replicas.map(replica => replica.ready()));
    for (let round = 0; round < 5; round += 1) {
      await expect(replicas[0]!.act('name', {})).resolves.toEqual({ store: 'north' });
      await expect(replicas[1]!.act('name', {})).resolves.toEqual({ store: 'south' });
    }

    // A handle nobody issued: one `closed`, not one per store.
    const probe = mesh.node(PROBE);
    const refusals: string[] = [];
    probe.onEvent(event => {
      if (event.payload === undefined) return;
      const decoded = decodeMessage(new TextDecoder().decode(event.payload), { maxBytes: 8104, as: 'replica' });
      if (decoded.ok && decoded.message.k === 'no') refusals.push(decoded.message.code);
    });
    const stream = await probe.openStream({ reliability: 'reliable', peer: HOST, label: 'store/siblings-test' });
    await stream.send(
      new TextEncoder().encode(encodeMessage({ k: 'alive', q: '0123456789abcdef' as Hex, h: 'f'.repeat(32) as Hex })),
    );
    await new Promise(resolve => setTimeout(resolve, 50));
    expect(refusals).toEqual(['closed']);

    for (const replica of replicas) await replica.close();
    for (const host of hosts) await host.close();
  });
});

describe('a join still waiting for its handle', () => {
  it('ignores a sibling store’s terminal notice (STORE-05)', async () => {
    // The player reads `north` and starts joining `south` on the same
    // host. Before `south` has answered, `north` closes: its goodbye
    // names north's handle, and the joiner that has no handle yet must
    // not take it as its own.
    const mesh = createLocalMesh();
    const hostNode = mesh.node(HOST);
    const host = (store: string) =>
      hostStore({
        definition,
        store,
        transport: hostNode,
        initialState: { n: store === 'south' ? 2 : 1 },
        maxEventBytes: 8104,
        authorize: () => true,
        actions: { name: () => ({ store }) },
        inputs: {},
      });
    const north = host('north');
    const south = host('south');
    const playerNode = mesh.node(PLAYER);
    const join = (store: string) =>
      joinStore({ definition, store, transport: playerNode, host: HOST, audience: [], key: 'p', maxEventBytes: 8104 });
    const reader = join('north');
    await reader.ready();

    const joining = join('south');
    const goodbye = north.close();
    await goodbye;

    await expect(reader.ready()).rejects.toMatchObject({ code: 'owner-lost' });
    await expect(joining.ready()).resolves.toBeUndefined();
    expect(joining.getState()).toEqual({ n: 2 });
    await expect(joining.act('name', {})).resolves.toEqual({ store: 'south' });

    await joining.close();
    await reader.close();
    await south.close();
  });
});

describe('a peer leaving one of two sibling stores', () => {
  it('keeps the other store delivering both ways after the first reclaims its reply stream (STORE-12 review)', async () => {
    // `north` and `south` open their reply streams to the player under ONE
    // label (`store/<definition id>`), so on the leaf both are the same
    // `(peer, derived id)`. The player leaves north and stays in south:
    // north closes its reply stream, and south must not lose its own. On
    // the direct leaf a stream's close releases only its registration and
    // "the same id stays sendable" (`LeafNode::close_stream`); this pins
    // the store's half — the reclaim is per store and per handle, and
    // south's stream and the player's own upstream on that id keep going.
    const mesh = createLocalMesh();
    const base = mesh.node(HOST);
    const closes: string[] = [];
    const hostNode: typeof base = {
      ...base,
      openStream: options => {
        const opened = base.openStream(options) as Awaited<ReturnType<typeof base.openStream>>;
        return {
          send: payload => opened.send(payload),
          close: () => {
            closes.push(`${options.peer ?? ''} ${options.label ?? ''}`);
            opened.close();
          },
        };
      },
    };
    const host = (store: string) =>
      hostStore({
        definition,
        store,
        transport: hostNode,
        initialState: { n: 0 },
        maxEventBytes: 8104,
        authorize: () => true,
        actions: { name: () => ({ store }) },
        inputs: {},
      });
    const north = host('north');
    const south = host('south');
    const playerNode = mesh.node(PLAYER);
    const join = (store: string) =>
      joinStore({ definition, store, transport: playerNode, host: HOST, audience: [], key: 'p', maxEventBytes: 8104 });
    const inNorth = join('north');
    const inSouth = join('south');
    await Promise.all([inNorth.ready(), inSouth.ready()]);

    await inNorth.close();
    await new Promise(resolve => setTimeout(resolve, 50));
    expect(north.counts().handles).toBe(0);
    // North really did reclaim the shared label's stream to this peer.
    expect(closes).toEqual([`${PLAYER} store/siblings-test`]);

    south.setState({ n: 41 });
    await new Promise(resolve => setTimeout(resolve, 50));
    expect(inSouth.getState()).toEqual({ n: 41 });
    expect(inSouth.getStatus()).toMatchObject({ phase: 'ready', stale: false });
    await expect(inSouth.act('name', {})).resolves.toEqual({ store: 'south' });
    south.setState({ n: 42 });
    await new Promise(resolve => setTimeout(resolve, 50));
    expect(inSouth.getState()).toEqual({ n: 42 });
    expect(closes).toHaveLength(1);

    await inSouth.close();
    await north.close();
    await south.close();
  });
});
