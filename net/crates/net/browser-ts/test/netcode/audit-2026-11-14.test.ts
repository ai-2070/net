// Netcode fixes from BUG_AUDIT_2026_11_14 (NC-01, NC-03, NC-05): a stream
// opener that throws synchronously, a recreated client's input floor, and
// a recreated JSON host's tick counter.

import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import { decodeFrame, entityCodec, float32, hostNetcode, joinNetcode, joinShards } from '../../src/netcode/index.js';
import type { NetcodeTransport } from '../../src/netcode/index.js';
import { simNetwork } from './sim.js';

const HOST = '00000000000000aa';
const ALICE = '00000000000000a1';
const BOB = '00000000000000b1';
const LABEL = 'test.audit';

interface Ship {
  readonly x: number;
}
interface Move {
  readonly dx: number;
}
const utf8 = (text: string) => new TextEncoder().encode(text);
const json = (value: unknown) => utf8(JSON.stringify(value));

beforeEach(() => {
  vi.useFakeTimers();
});
afterEach(() => {
  vi.useRealTimers();
});

describe('NC-01: a stream opener that throws synchronously does not latch the player as opening', () => {
  it('the next send reopens, and later players in the same tick are still served', async () => {
    let handler: Parameters<NetcodeTransport['onEvent']>[0] | undefined;
    const sent: { peer: string | undefined; payload: Uint8Array }[] = [];
    let refuse = true;
    const opened: (string | undefined)[] = [];
    const transport: NetcodeTransport = {
      nodeIdHex: () => HOST,
      openStream: ({ peer }) => {
        opened.push(peer);
        // The browser node's opener refuses synchronously when the session
        // to `peer` is gone.
        if (refuse && peer === ALICE) throw new Error('session: no session to the peer');
        return {
          send: (payload: Uint8Array) => {
            sent.push({ peer, payload });
          },
          close: () => undefined,
        };
      },
      onEvent: h => {
        handler = h;
        return () => {
          handler = undefined;
        };
      },
    };
    const deliver = (from: string, payload: Uint8Array) =>
      handler?.({ type: 'stream_data', peerNode: BigInt(`0x${from}`).toString(10), payload });
    const net = hostNetcode<Ship, Move>({
      transport,
      label: LABEL,
      autoTick: false,
      now: () => Date.now(),
      step: () => undefined,
      snapshot: () => ({ s: { x: 1 } }),
    });
    deliver(ALICE, json({ n: LABEL, k: 'i', i: [{ seq: 1, seen: 0, data: { dx: 1 } }] }));
    deliver(BOB, json({ n: LABEL, k: 'i', i: [{ seq: 1, seen: 0, data: { dx: 1 } }] }));
    expect(() => net.tick()).not.toThrow();
    // The same tick still reached Bob after Alice's opener threw.
    expect(opened).toContain(BOB);
    await vi.advanceTimersByTimeAsync(0);
    expect(net.dropped['stream-open-failed']).toBe(1);
    // The session is back: the next sends reopen Alice's stream.
    refuse = false;
    for (let round = 0; round < 3; round += 1) {
      net.tick();
      await vi.advanceTimersByTimeAsync(0);
    }
    const to = (peer: string) =>
      sent.filter(entry => entry.peer === peer && decodeFrame<Ship, Move>(entry.payload, LABEL) !== null).length;
    expect(to(ALICE)).toBeGreaterThan(0);
    expect(to(BOB)).toBeGreaterThan(0);
    net.close();
  });
});

describe('NC-03: a recreated client carries on past the host retained input boundary', () => {
  it('inputs from a client recreated under the same identity are applied at once', async () => {
    const net = simNetwork({ latencyMs: 20 });
    const applied: number[] = [];
    const host = hostNetcode<Ship, Move>({
      transport: net.node(HOST),
      label: LABEL,
      now: () => Date.now(),
      step: ({ inputs }) => {
        for (const list of inputs.values()) for (const input of list) applied.push(input.data.dx);
      },
      snapshot: () => ({ s: { x: 1 } }),
    });
    const join = () => joinNetcode<Ship, Move>({ transport: net.node(ALICE), host: HOST, label: LABEL, now: () => Date.now() });
    const first = join();
    await vi.advanceTimersByTimeAsync(500);
    for (let k = 0; k < 50; k += 1) {
      first.input({ dx: 1 });
      await vi.advanceTimersByTimeAsync(20);
    }
    await vi.advanceTimersByTimeAsync(500);
    expect(applied.length).toBe(50);
    first.close();
    // A page reload: the same node identity, a fresh client.
    const second = join();
    second.input({ dx: 2 });
    second.input({ dx: 3 });
    await vi.advanceTimersByTimeAsync(1_000);
    second.input({ dx: 4 });
    await vi.advanceTimersByTimeAsync(1_000);
    expect(applied.slice(50)).toEqual([2, 3, 4]);
    expect(second.stats().inputFloorRaises).toBe(1);
    second.close();
    host.close();
  });
});

describe('NC-05: a JSON host recreated under the same label is not fenced out by its reset tick counter', () => {
  it('a chunked JSON snapshot from the new host is drawn at once', async () => {
    const net = simNetwork({ latencyMs: 20 });
    const node = net.node(HOST);
    // Enough entities that each JSON snapshot is chunked at 256 bytes.
    const worldOf = (x: number) => Object.fromEntries(Array.from({ length: 20 }, (_, k) => [`ship-${k}`, { x }]));
    let world = worldOf(1);
    const start = () =>
      hostNetcode<Ship, Move>({
        transport: node,
        label: LABEL,
        maxFrameBytes: 256,
        now: () => Date.now(),
        step: () => undefined,
        snapshot: () => world,
      });
    let host = start();
    const player = joinNetcode<Ship, Move>({ transport: net.node(ALICE), host: HOST, label: LABEL, now: () => Date.now() });
    // A long-running host: its tick counter is well ahead.
    await vi.advanceTimersByTimeAsync(5_000);
    expect(player.latest()!.entities['ship-0']?.x).toBe(1);
    expect(player.latest()!.tick).toBeGreaterThan(100);
    host.close();
    world = worldOf(2);
    host = start();
    await vi.advanceTimersByTimeAsync(1_000);
    expect(player.latest()!.entities['ship-0']?.x).toBe(2);
    player.close();
    host.close();
  });
});

describe('NC-03 review follow-up: a retained boundary equal to the first fresh seq', () => {
  it('a recreated client whose first input is numbered at the old boundary still has it applied', async () => {
    const net = simNetwork({ latencyMs: 20 });
    const applied: number[] = [];
    const host = hostNetcode<Ship, Move>({
      transport: net.node(HOST),
      label: LABEL,
      now: () => Date.now(),
      step: ({ inputs }) => {
        for (const list of inputs.values()) for (const input of list) applied.push(input.data.dx);
      },
      snapshot: () => ({ s: { x: 1 } }),
    });
    const join = () => joinNetcode<Ship, Move>({ transport: net.node(ALICE), host: HOST, label: LABEL, now: () => Date.now() });
    // The old session applied exactly one input: the host keeps boundary 1.
    const first = join();
    await vi.advanceTimersByTimeAsync(500);
    first.input({ dx: 1 });
    await vi.advanceTimersByTimeAsync(500);
    expect(applied).toEqual([1]);
    first.close();
    // A reload: the fresh client's first input is numbered 1, the boundary.
    const second = join();
    second.input({ dx: 2 });
    await vi.advanceTimersByTimeAsync(1_000);
    expect(applied).toEqual([1, 2]);
    second.close();
    host.close();
  });
});

describe('NC-05 review follow-up: the snapshot instance field is range-checked', () => {
  const frame = (h: unknown) => json({ n: LABEL, k: 's', tick: 1, t: 0, ack: 0, e: {}, h });
  it('accepts a 32-bit unsigned instance and refuses anything else', () => {
    expect(decodeFrame<Ship, Move>(frame(0), LABEL)).not.toBeNull();
    expect(decodeFrame<Ship, Move>(frame(0xffffffff), LABEL)).not.toBeNull();
    for (const bad of [-1, 2 ** 32, 1.5, 'x']) {
      expect(decodeFrame<Ship, Move>(frame(bad), LABEL), String(bad)).toBeNull();
    }
  });
});

describe('NC-08: a finite value past the float32 range takes the JSON fallback', () => {
  it('the writer refuses it, and the player still draws the entity', async () => {
    const codec = entityCodec<Ship>({ x: float32() });
    const view = new DataView(new ArrayBuffer(codec.size));
    expect(() => codec.write({ x: 1e39 }, view, 0)).toThrow(/float32 range/);
    expect(() => codec.write({ x: -1e39 }, view, 0)).toThrow(/float32 range/);
    // The largest float32 itself is still written.
    expect(() => codec.write({ x: 3.4028234663852886e38 }, view, 0)).not.toThrow();

    const net = simNetwork({ latencyMs: 20 });
    const host = hostNetcode<Ship, Move>({
      transport: net.node(HOST),
      label: LABEL,
      codec,
      now: () => Date.now(),
      step: () => undefined,
      snapshot: () => ({ far: { x: 1e39 }, near: { x: 1.5 } }),
    });
    const player = joinNetcode<Ship, Move>({ transport: net.node(ALICE), host: HOST, label: LABEL, codec, now: () => Date.now() });
    await vi.advanceTimersByTimeAsync(1_000);
    expect(host.dropped['codec-write-failed']).toBeGreaterThan(0);
    expect(player.latest()?.entities.far?.x).toBe(1e39);
    expect(player.latest()?.entities.near?.x).toBe(1.5);
    player.close();
    host.close();
  });
});

describe('NC-07: an outstanding shard ready() waits on a shard added while it waits', () => {
  it('does not resolve while the added shard has delivered nothing', async () => {
    const net = simNetwork({ latencyMs: 20 });
    const A = '00000000000000a0';
    const B = '00000000000000b0';
    const serve = (id: string, world: Record<string, Ship>) =>
      hostNetcode<Ship, Move>({
        transport: net.node(id),
        label: LABEL,
        now: () => Date.now(),
        epoch: () => 2,
        step: () => undefined,
        snapshot: () => world,
      });
    const a = serve(A, { a1: { x: 1 } });
    const match = joinShards<Ship, Move>({
      transport: net.node(ALICE),
      label: LABEL,
      now: () => Date.now(),
      assignment: { epoch: 1, hosts: { a: A }, owner: { a1: 'a' } },
    });
    let outcome: string | null = null;
    match.ready().then(
      () => (outcome = 'ready'),
      (error: unknown) => (outcome = `failed: ${String(error)}`),
    );
    // A higher assignment adds shard b; a is kept, not replaced.
    match.setAssignment({ epoch: 2, hosts: { a: A, b: B }, owner: { a1: 'a', b1: 'b' } });
    await vi.advanceTimersByTimeAsync(1_000);
    expect(match.stats().shards.a!.snapshots).toBeGreaterThan(0);
    expect(match.stats().shards.b!.snapshots).toBe(0);
    expect(outcome).toBeNull();
    // b's host comes up: now every current shard has delivered.
    const b = serve(B, { b1: { x: 2 } });
    await vi.advanceTimersByTimeAsync(2_000);
    expect(outcome).toBe('ready');
    match.close();
    a.close();
    b.close();
  });
});
