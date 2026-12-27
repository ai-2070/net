// Exclusive island claims over real nodes, through @net-mesh/sdk: a host that
// decides alone, and two nodes that want its island.
//
// The host has just started, so it votes for nobody during the first 30 s,
// and a loss takes up to 20 s to show. The waits are real: about a minute.

import { setFlagsFromString } from 'node:v8';
import { runInNewContext } from 'node:vm';

import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest';

import {
  ClaimLostError,
  type ExclusiveIsland,
  MeshNode,
  TooFewVotersError,
} from '../src/index';

setFlagsFromString('--expose-gc');
const gc = runInNewContext('gc') as () => void;

const PSK = '5e'.repeat(32);
const ISLAND = 0xe7n;
const criteria = { tagsAll: ['gpu:h100'] };
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

describe('claimIslandExclusive, live', () => {
  let host: MeshNode, a: MeshNode, b: MeshNode;
  let publishing: ReturnType<typeof setInterval>;

  const publish = async () => {
    await host.announceCapabilities({ tags: ['gpu:h100'] });
    await host.publishIslandTopology({
      id: ISLAND,
      units: [0],
      capabilities: [],
      load: 0.1,
      p50LatencyUs: 800,
    });
  };

  async function claimWithin(node: MeshNode, ms: number): Promise<ExclusiveIsland> {
    const deadline = Date.now() + ms;
    for (;;) {
      const claim = await node.claimIslandExclusive(criteria).catch((e) => {
        if (!(e instanceof TooFewVotersError)) throw e;
        return null;
      });
      if (claim) return claim;
      expect(Date.now(), 'a claim in time').toBeLessThan(deadline);
      await sleep(50);
    }
  }

  beforeAll(async () => {
    [host, a, b] = await Promise.all(
      [0, 1, 2].map(() => MeshNode.create({ bindAddr: '127.0.0.1:0', psk: PSK })),
    );
    for (const node of [a, b]) {
      await Promise.all([
        host.accept(node.nodeId()),
        sleep(50).then(() => node.connect(host.localAddr(), host.publicKey(), host.nodeId())),
      ]);
    }
    for (const node of [host, a, b]) await node.start();
    for (const node of [a, b]) await node.announceCapabilities({ tags: [] });
    await publish();
    publishing = setInterval(() => void publish().catch(() => {}), 1000);
    await vi.waitFor(
      () => {
        for (const node of [a, b]) expect(node.matchIslands(criteria)).toEqual([ISLAND]);
      },
      { timeout: 20_000, interval: 50 },
    );
  }, 30_000);

  afterAll(async () => {
    clearInterval(publishing);
    await Promise.allSettled([host.shutdown(), a.shutdown(), b.shutdown()]);
  });

  it('says that it is not known while the host votes for nobody', async () => {
    await expect(a.claimIslandExclusive(criteria)).rejects.toBeInstanceOf(TooFewVotersError);
  });

  it('gives the island to one of two, every time', async () => {
    await (await claimWithin(a, 45_000)).release();
    let token = 0n;
    for (let round = 0; round < 5; round++) {
      let winner: ExclusiveIsland | undefined;
      while (!winner) {
        const claims = await Promise.all([a, b].map((n) => n.claimIslandExclusive(criteria)));
        expect(claims.filter(Boolean).length, 'holders').toBeLessThan(2);
        winner = claims.find((c) => c !== null) ?? undefined;
      }
      expect(winner.island).toBe(ISLAND);
      expect(winner.fencingToken).toBeGreaterThan(token);
      expect(winner.fencingToken).toBeGreaterThan(2n ** 53n);
      token = winner.fencingToken;
      expect(await a.claimIslandExclusive(criteria)).toBeNull();
      expect(await b.claimIslandExclusive(criteria)).toBeNull();
      await winner.release();
    }
  }, 60_000);

  it('runs jobs, and releases once', async () => {
    const claim = await claimWithin(a, 10_000);
    expect(await claim.run((signal) => `${signal.aborted}`)).toBe('false');
    await expect(claim.run(() => Promise.reject(new Error('mine')))).rejects.toThrow('mine');
    claim.check();
    await expect(a.shutdown(), 'a node with a held claim').rejects.toThrow('outstanding');

    // Expected before the release: it can fail while that is still going on.
    const running = expect(claim.run(() => new Promise(() => {}))).rejects.toMatchObject({
      reason: 'released',
    });
    await claim.release();
    await claim.release();
    await running;
    await vi.waitFor(() => expect(claim.signal.aborted).toBe(true));
    expect(claim.signal.reason).toBeInstanceOf(ClaimLostError);
    expect(() => claim.check()).toThrow(ClaimLostError);
    await expect(claim.run(() => 1)).rejects.toMatchObject({ island: ISLAND });

    let next: ExclusiveIsland;
    {
      await using held = await claimWithin(b, 10_000);
      next = held;
    }
    expect(() => next.check()).toThrow('released');
  }, 30_000);

  it('releases a forgotten claim, and warns', async () => {
    const warned = vi.spyOn(process, 'emitWarning').mockImplementation(() => {});
    await (async () => void (await claimWithin(a, 10_000)))();
    await vi.waitFor(
      () => {
        gc();
        expect(warned).toHaveBeenCalledWith(expect.stringContaining('0xe7'), 'NetClaimWarning');
      },
      { timeout: 10_000, interval: 50 },
    );
    warned.mockRestore();
    await (await claimWithin(b, 10_000)).release();
  }, 30_000);

  // Last: it takes the host away.
  it('tells a running job of the loss within 20 s', async () => {
    const claim = await claimWithin(a, 10_000);
    clearInterval(publishing);
    await host.shutdown();
    const started = Date.now();
    let told: unknown;
    const job = claim.run(async (signal) => {
      await new Promise((r) => signal.addEventListener('abort', r));
      told = signal.reason;
    });
    await expect(job).rejects.toMatchObject({
      name: 'ClaimLostError',
      island: ISLAND,
      reason: 'no_majority',
    });
    expect(Date.now() - started).toBeLessThan(23_000);
    expect(told).toBeInstanceOf(ClaimLostError);
    await expect(claim.release()).rejects.toMatchObject({ reason: 'no_majority' });
  }, 40_000);
});
