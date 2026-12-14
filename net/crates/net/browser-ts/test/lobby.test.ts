/**
 * Lobbies over the local mesh: list, join by code, capacity, kick,
 * presence, and what a list refuses to believe.
 */

import { afterEach, describe, expect, it } from 'vitest';

import {
  createLobby,
  joinLobby,
  listLobbies,
  LobbyError,
  lobbyCodeFromUrl,
  normalizeLobbyCode,
  type Lobby,
} from '../src/lobby.js';
import { createLocalMesh } from '../src/local.js';
import { defineStore } from '../src/store/definition.js';

interface Room {
  readonly seats: Record<string, number>;
}
type Actions = { sit: { input: Record<string, never>; output: { readonly seat: number } } };
type Inputs = Record<string, never>;

function record(value: unknown): Record<string, unknown> {
  if (typeof value !== 'object' || value === null) throw new Error('not a record');
  return value as Record<string, unknown>;
}

const room = defineStore<Room, Actions, Inputs>({
  id: 'lobby-test.room',
  version: 1,
  state: value => {
    const seats: Record<string, number> = {};
    for (const [peer, seat] of Object.entries(record(record(value).seats))) seats[peer] = Number(seat);
    return { seats };
  },
  empty: () => ({ seats: {} }),
  actions: { sit: { input: () => ({}), output: value => ({ seat: Number(record(value).seat) }) } },
  inputs: {},
});

const open: Lobby<Room, Actions, Inputs>[] = [];
afterEach(async () => {
  await Promise.all(open.splice(0).map(lobby => lobby.close()));
});

async function lobbyOn(mesh: ReturnType<typeof createLocalMesh>, extra: Partial<Parameters<typeof createLobby>[0]> = {}) {
  const lobby = await createLobby<Room, Actions, Inputs>({
    node: mesh.node(),
    game: 'lobby-test',
    name: 'Friday arena',
    capacity: 3,
    info: { map: 'dunes' },
    definition: room,
    initialState: { seats: {} },
    project: state => state,
    actions: {
      sit: (_input, context) => {
        const seat = Object.keys(context.getState().seats).length + 1;
        context.setState({ seats: { ...context.getState().seats, [context.peer]: seat } });
        return { seat };
      },
    },
    inputs: {},
    ...(extra as object),
  });
  open.push(lobby);
  return lobby;
}

async function settle(): Promise<void> {
  for (let turn = 0; turn < 40; turn += 1) await Promise.resolve();
}

describe('lobbies', () => {
  it('lists a public lobby with its record and the announcing host', async () => {
    const mesh = createLocalMesh();
    const lobby = await lobbyOn(mesh);
    await settle();
    const lobbies = await listLobbies({ node: mesh.node(), game: 'lobby-test' });
    expect(lobbies).toEqual([
      {
        code: lobby.code,
        name: 'Friday arena',
        players: 1,
        capacity: 3,
        store: 'lobby-test.room@1',
        info: { map: 'dunes' },
        host: lobby.host.authority,
      },
    ]);
    expect(await listLobbies({ node: mesh.node(), game: 'other-game' })).toEqual([]);
  });

  // NET-3 (sharded-match review): a failed first announcement used to leave
  // the lobby unfindable until the 30 s lease refresh.
  it('retries a failed announcement soon, not at the lease refresh', async () => {
    const mesh = createLocalMesh();
    const inner = mesh.node();
    let failures = 1;
    const node = {
      ...inner,
      announce: async (tags: readonly string[]) => {
        if (failures-- > 0) throw new Error('anchor link down');
        return inner.announce(tags);
      },
    };
    const lobby = await lobbyOn(mesh, { node });
    await settle();
    expect(await listLobbies({ node: mesh.node(), game: 'lobby-test' })).toEqual([]);
    const deadline = Date.now() + 3_000;
    let listed: Awaited<ReturnType<typeof listLobbies>> = [];
    while (listed.length === 0 && Date.now() < deadline) {
      await new Promise(resolve => setTimeout(resolve, 50));
      listed = await listLobbies({ node: mesh.node(), game: 'lobby-test' });
    }
    expect(listed.map(entry => entry.code)).toEqual([lobby.code]);
  });

  it('joins by code — typed loosely — and plays; the host sees the player arrive', async () => {
    const mesh = createLocalMesh();
    const lobby = await lobbyOn(mesh);
    const seen: (readonly string[])[] = [];
    lobby.subscribePlayers(players => seen.push(players));
    const node = mesh.node();
    const typed = `${lobby.code.slice(0, 3).toLowerCase()}-${lobby.code.slice(3)}`;
    const world = await joinLobby({ node, definition: room, game: 'lobby-test', code: typed });
    await world.ready();
    await expect(world.act('sit', {})).resolves.toEqual({ seat: 1 });
    await expect(lobby.self.act('sit', {})).resolves.toEqual({ seat: 2 });
    await settle();
    expect(lobby.players()).toEqual([lobby.host.authority, node.nodeIdHex()]);
    expect(seen.at(-1)).toEqual([lobby.host.authority, node.nodeIdHex()]);
    const [listed] = await listLobbies({ node: mesh.node(), game: 'lobby-test' });
    expect(listed?.players).toBe(2);
  });

  it('turns a player away when full, the host counted', async () => {
    const mesh = createLocalMesh();
    const lobby = await lobbyOn(mesh, { capacity: 2 });
    const first = await joinLobby({ node: mesh.node(), definition: room, game: 'lobby-test', code: lobby.code });
    await first.ready();
    const second = await joinLobby({ node: mesh.node(), definition: room, game: 'lobby-test', code: lobby.code });
    await expect(second.ready()).rejects.toMatchObject({ code: 'forbidden' });
  });

  it('kicks at once, and keeps the kicked player out', async () => {
    const mesh = createLocalMesh();
    const lobby = await lobbyOn(mesh);
    const node = mesh.node();
    const world = await joinLobby({ node, definition: room, game: 'lobby-test', code: lobby.code });
    await world.ready();
    lobby.kick(node.nodeIdHex());
    await settle();
    expect(lobby.players()).toEqual([lobby.host.authority]);
    // The unsolicited `closed` makes the replica rejoin; the rejoin is refused.
    for (let i = 0; i < 20 && world.getStatus().phase !== 'failed'; i += 1) await settle();
    expect(world.getStatus().error?.code).toBe('forbidden');
    expect(() => lobby.kick(lobby.host.authority)).toThrow(LobbyError);
  });

  it('kicks a player named by the decimal peer id an event carries', async () => {
    const mesh = createLocalMesh();
    const lobby = await lobbyOn(mesh);
    // A fixed id whose decimal form is 20 digits: a random one was, about
    // one time in 2,000, a 16-digit decimal, which reads as hex by design
    // (cubic review of PR #1228).
    const node = mesh.node('beefcafe00000001');
    const world = await joinLobby({ node, definition: room, game: 'lobby-test', code: lobby.code });
    await world.ready();
    const decimal = BigInt(`0x${node.nodeIdHex()}`).toString();
    expect(decimal.length).toBeGreaterThan(16);
    lobby.kick(decimal);
    await settle();
    expect(lobby.players()).toEqual([lobby.host.authority]);
  });

  // cubic review of PR #1228: a decimal above u64 rendered as 17 hex digits
  // and kicked nobody, silently.
  it('refuses to kick a decimal id above u64', async () => {
    const mesh = createLocalMesh();
    const lobby = await lobbyOn(mesh);
    expect(() => lobby.kick('18446744073709551616')).toThrow(LobbyError);
  });

  it("tells onEvent a kicked player left because they were refused", async () => {
    const mesh = createLocalMesh();
    const events: unknown[] = [];
    const lobby = await lobbyOn(mesh, { onEvent: (event: unknown) => events.push(event) } as never);
    const node = mesh.node();
    const world = await joinLobby({ node, definition: room, game: 'lobby-test', code: lobby.code });
    await world.ready();
    lobby.kick(node.nodeIdHex());
    await settle();
    expect(events).toContainEqual({ type: 'leave', peer: node.nodeIdHex(), reason: 'refused' });
  });

  it('keeps an unlisted lobby out of the list, but joinable by code', async () => {
    const mesh = createLocalMesh();
    const lobby = await lobbyOn(mesh, { visibility: 'unlisted' });
    await settle();
    expect(await listLobbies({ node: mesh.node(), game: 'lobby-test' })).toEqual([]);
    const world = await joinLobby({ node: mesh.node(), definition: room, game: 'lobby-test', code: lobby.code });
    await world.ready();
  });

  // A random id is all digits about once in 1,800 draws, and that is
  // the id a decimal reading turns into a DIFFERENT node: the host's
  // reply to this joiner went to 001586cedd144df4, which is not on the
  // mesh (CI, release 0.39). Pinned with that id so it is not luck.
  it('joins from a node whose hex id has no letters in it', async () => {
    const mesh = createLocalMesh();
    const lobby = await lobbyOn(mesh);
    await settle();
    const world = await joinLobby({
      node: mesh.node('6059197541404148'),
      definition: room,
      game: 'lobby-test',
      code: lobby.code,
    });
    await world.ready();
  });

  // The same id, on the HOST's side. A joiner holds its host as HEX
  // (the lobby list's `peerIdHex`), and a reader that takes digits to
  // mean decimal addressed its first frame to 00110c53bcd7ffa3 — the
  // decimal reading of the host that was really there (CI, after
  // 0.40: "no local node 00110c53bcd7ffa3 on this mesh", in whichever
  // lobby test drew such a host). Pinned with that host.
  it('joins a lobby whose host hex id has no letters in it', async () => {
    const mesh = createLocalMesh();
    const lobby = await lobbyOn(mesh, { node: mesh.node('4798628394172323') });
    const node = mesh.node();
    const world = await joinLobby({ node, definition: room, game: 'lobby-test', code: lobby.code });
    await world.ready();
    await expect(world.act('sit', {})).resolves.toEqual({ seat: 1 });
    await settle();
    expect(lobby.players()).toEqual(['4798628394172323', node.nodeIdHex()]);
  });

  it('refuses a code two nodes claim, rather than guessing which host is real', async () => {
    const mesh = createLocalMesh();
    const lobby = await lobbyOn(mesh);
    await settle();
    const [codeTag] = (await mesh.node().query('net-lobby:lobby-test')).flatMap(d =>
      d.capabilities.filter(tag => tag.includes(':code:')),
    );
    const impostor = mesh.node();
    await impostor.announce([codeTag!]);
    await expect(
      joinLobby({ node: mesh.node(), definition: room, game: 'lobby-test', code: lobby.code, timeoutMs: 0 }),
    ).rejects.toMatchObject({ code: 'ambiguous' });
  });

  it('reports a code nobody answers as not-found', async () => {
    const mesh = createLocalMesh();
    await expect(
      joinLobby({ node: mesh.node(), definition: room, game: 'lobby-test', code: 'AAAAAA', timeoutMs: 0 }),
    ).rejects.toMatchObject({ code: 'not-found' });
  });

  it('skips records that do not check out', async () => {
    const mesh = createLocalMesh();
    const liar = mesh.node();
    const bad = (json: string) =>
      `net-lobby:lobby-test:rec:${btoa(json).replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '')}`;
    await liar.announce(['net-lobby:lobby-test', bad('{"v":1,"c":"AAAAAA","n":"x","p":9,"m":2,"s":"a@1","i":{}}')]);
    const other = mesh.node();
    await other.announce(['net-lobby:lobby-test', bad('not json')]);
    expect(await listLobbies({ node: mesh.node(), game: 'lobby-test' })).toEqual([]);
  });

  it('withdraws the lobby on close', async () => {
    const mesh = createLocalMesh();
    const lobby = await lobbyOn(mesh);
    await settle();
    await lobby.close();
    await settle();
    expect(await listLobbies({ node: mesh.node(), game: 'lobby-test' })).toEqual([]);
  });

  // LOBBY-02: two disposal paths close one lobby. The second must not
  // report done while the first is still closing the store or withdrawing.
  it('a second close resolves only when the whole teardown has finished', async () => {
    const mesh = createLocalMesh();
    const inner = mesh.node();
    const withdrawal = Promise.withResolvers<void>();
    let withdrawn = false;
    const node = {
      ...inner,
      announce: async (tags: readonly string[]) => {
        // Every lobby announcement carries its lookup tag; the withdrawal
        // announces only what the node keeps (nothing, here).
        if (tags.length === 0) {
          await withdrawal.promise;
          withdrawn = true;
        }
        return inner.announce(tags);
      },
    } as typeof inner;
    const lobby = await lobbyOn(mesh, { node });
    await settle();
    let firstDone = false;
    let secondDone = false;
    const first = lobby.close().then(() => (firstDone = true));
    const second = lobby.close().then(() => (secondDone = true));
    await settle();
    expect(firstDone).toBe(false);
    expect(secondDone).toBe(false);
    withdrawal.resolve();
    await second;
    expect(withdrawn).toBe(true);
    await first;
    expect(await listLobbies({ node: mesh.node(), game: 'lobby-test' })).toEqual([]);
  });

  it('refuses what it cannot publish', async () => {
    const mesh = createLocalMesh();
    await expect(lobbyOn(mesh, { game: 'Bad Game' })).rejects.toMatchObject({ code: 'invalid' });
    await expect(lobbyOn(mesh, { info: { blob: 'x'.repeat(300) } })).rejects.toMatchObject({ code: 'invalid' });
    await expect(lobbyOn(mesh, { capacity: 0 })).rejects.toMatchObject({ code: 'invalid' });
  });

  it('round-trips a code through a link', async () => {
    const mesh = createLocalMesh();
    const lobby = await lobbyOn(mesh);
    const link = lobby.link('https://game.example/play?x=1');
    expect(lobbyCodeFromUrl(link)).toBe(lobby.code);
    expect(lobbyCodeFromUrl('https://game.example/')).toBeNull();
    expect(normalizeLobbyCode(' k7q-p2m ')).toBe('K7QP2M');
    expect(() => normalizeLobbyCode('K7QP2O')).toThrow(LobbyError);
  });
});

// A browser node accepts a relayed handshake only from a peer whose signed
// announcement it holds (`leaf/src/node.rs`, "keys from discovery only").
// The local mesh does not model that, so these tests give the joining node a
// `connectPeer` that does: it succeeds only once the HOST can see this
// node's announcement. Measured against a real anchor in
// `examples/anchor-acceptance`: a joiner that announced nothing never
// reached the host.
describe('joining reaches a host that only accepts discovered peers', () => {
  function strictJoiner(mesh: ReturnType<typeof createLocalMesh>, hostNode: ReturnType<typeof mesh.node>) {
    const node = mesh.node();
    const attempts: boolean[] = [];
    const joiner = {
      ...node,
      connectPeer: async (peer: string) => {
        const seen = (await hostNode.query(`net-lobby:lobby-test:seek:${peer}`)).some(
          descriptor => descriptor.peerIdHex === node.nodeIdHex(),
        );
        attempts.push(seen);
        if (!seen) throw new Error('session: not discovered by the host');
        return { disposition: 'relayed' };
      },
    };
    return { joiner, attempts };
  }

  it('announces a seek tag for its host, so the handshake is accepted, and plays', async () => {
    const mesh = createLocalMesh();
    const hostNode = mesh.node();
    const lobby = await lobbyOn(mesh, { node: hostNode });
    const { joiner, attempts } = strictJoiner(mesh, hostNode);
    const world = await joinLobby({ node: joiner, definition: room, game: 'lobby-test', code: lobby.code });
    await world.ready();
    await expect(world.act('sit', {})).resolves.toEqual({ seat: 1 });
    expect(attempts.at(-1)).toBe(true);
    await world.close();
  });

  it("keeps the page's own tags while playing, and withdraws only the seek tag on close", async () => {
    const mesh = createLocalMesh();
    const hostNode = mesh.node();
    const lobby = await lobbyOn(mesh, { node: hostNode });
    const { joiner } = strictJoiner(mesh, hostNode);
    const world = await joinLobby({ node: joiner, definition: room, game: 'lobby-test', code: lobby.code, tags: ['my-app'] });
    await world.ready();
    const ids = async (tag: string) => (await hostNode.query(tag)).map(descriptor => descriptor.peerIdHex);
    const seek = `net-lobby:lobby-test:seek:${lobby.host.authority}`;
    expect(await ids('my-app')).toEqual([joiner.nodeIdHex()]);
    expect(await ids(seek)).toEqual([joiner.nodeIdHex()]);
    await world.close();
    await settle();
    expect(await ids('my-app')).toEqual([joiner.nodeIdHex()]);
    expect(await ids(seek)).toEqual([]);
  });

  // An announcement replaces the node's whole tag set, so a withdrawal still
  // in flight when the page goes on to `createLobby` lands after the new
  // listing and erases it: `close()` resolves only once it has settled.
  it('resolves close only once the seek tag is withdrawn', async () => {
    const mesh = createLocalMesh();
    const hostNode = mesh.node();
    const lobby = await lobbyOn(mesh, { node: hostNode });
    const { joiner } = strictJoiner(mesh, hostNode);
    const withdrawal = Promise.withResolvers<void>();
    const slow = {
      ...joiner,
      announce: async (tags: readonly string[]) => {
        if (tags.length === 0) await withdrawal.promise;
        return joiner.announce(tags);
      },
    };
    const world = await joinLobby({ node: slow, definition: room, game: 'lobby-test', code: lobby.code });
    await world.ready();
    let closed = false;
    const closing = world.close().then(() => {
      closed = true;
    });
    await settle();
    expect(closed).toBe(false);
    withdrawal.resolve();
    await closing;
    expect(closed).toBe(true);
  });

  // A seeking announcement still in flight at close would land after the
  // withdrawal and put the seek tag back: the withdrawal waits for it.
  it('withdraws only after the seeking announcements in flight have settled', async () => {
    const mesh = createLocalMesh();
    const hostNode = mesh.node();
    const lobby = await lobbyOn(mesh, { node: hostNode });
    const { joiner } = strictJoiner(mesh, hostNode);
    let holding: PromiseWithResolvers<void> | null = null;
    const held = Promise.withResolvers<void>();
    const order: string[] = [];
    const slow = {
      ...joiner,
      announce: async (tags: readonly string[]) => {
        const seeking = tags.length > 0;
        if (seeking && holding !== null) {
          held.resolve();
          await holding.promise;
        }
        order.push(seeking ? 'seek' : 'withdraw');
        return joiner.announce(tags);
      },
    };
    // A short refresh, so the next seeking announcement comes in test time
    // (the default is LOBBY_ANNOUNCE_MS, 30 s).
    const world = await joinLobby({ node: slow, definition: room, game: 'lobby-test', code: lobby.code, announceEveryMs: 200 });
    await world.ready();
    holding = Promise.withResolvers<void>();
    // The re-announce timer's next seeking announcement, held in flight:
    // waited for by its arrival, not by a sleep the timer might outrun.
    await held.promise;
    order.length = 0;
    const closing = world.close();
    await settle();
    expect(order).toEqual([]);
    holding.resolve();
    await closing;
    expect(order).toEqual(['seek', 'withdraw']);
  });

  // NET-3 (sharded-match review): a failed seek announcement used to wait
  // for the 30 s refresh, and the reach below gave up at its 20 s deadline.
  it('retries a failed seek announcement soon, so the join still lands before the deadline', async () => {
    const mesh = createLocalMesh();
    const hostNode = mesh.node();
    const lobby = await lobbyOn(mesh, { node: hostNode });
    const { joiner } = strictJoiner(mesh, hostNode);
    let failures = 1;
    const flaky = {
      ...joiner,
      announce: async (tags: readonly string[]) => {
        if (tags.length > 0 && failures-- > 0) throw new Error('anchor link down');
        return joiner.announce(tags);
      },
    };
    const world = await joinLobby({ node: flaky, definition: room, game: 'lobby-test', code: lobby.code, timeoutMs: 4_000 });
    await world.ready();
    await expect(world.act('sit', {})).resolves.toEqual({ seat: 1 });
    await world.close();
  });

  it('names an unreachable host, typed, at the deadline', async () => {
    const mesh = createLocalMesh();
    const hostNode = mesh.node();
    const lobby = await lobbyOn(mesh, { node: hostNode });
    const node = mesh.node();
    const unreachable = {
      ...node,
      connectPeer: async () => {
        throw new Error('session: not reachable');
      },
    };
    const error = await joinLobby({ node: unreachable, definition: room, game: 'lobby-test', code: lobby.code, timeoutMs: 600 }).catch(
      (e: unknown) => e,
    );
    expect(error).toBeInstanceOf(LobbyError);
    expect((error as LobbyError).code).toBe('not-found');
    expect((error as Error).message).toMatch(/could not reach the lobby's host/);
  });
});
