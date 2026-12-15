// Capability parts, slice 6 (CAPABILITY_ANNOUNCEMENT_FRAGMENTATION_DESIGN.md):
// the TS SDK surfaces a discovered set's `complete` flag
// (`capabilitiesOf` / `findCapabilities`) and the typed announce refusal,
// classified by Rust (`announceRefusalKind`) against the shared fixture.

import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { afterEach, describe, expect, it } from 'vitest';

import { announceRefusalKind, MeshNode } from '../src/mesh';

const PSK = '42'.repeat(32);

let portSeed = 29_700;
function nextAddr(): string {
  return `127.0.0.1:${portSeed++}`;
}

const nodes: MeshNode[] = [];
afterEach(async () => {
  while (nodes.length > 0) {
    try {
      await nodes.pop()!.shutdown();
    } catch {
      // already closed
    }
  }
});

async function node(capabilityParts?: boolean): Promise<MeshNode> {
  const n = await MeshNode.create({ bindAddr: nextAddr(), psk: PSK, capabilityParts });
  nodes.push(n);
  return n;
}

async function refusalOf(p: Promise<void>): Promise<unknown> {
  try {
    await p;
  } catch (e) {
    return e;
  }
  throw new Error('the announce was not refused');
}

const FIXTURE = resolve(
  __dirname,
  '../../tests/cross_lang_capability/announce_refusal_vectors.json',
);

describe('announce refusal (cross-binding fixture)', () => {
  const fx = JSON.parse(readFileSync(FIXTURE, 'utf-8')) as {
    vectors: { kind: string; wire: string }[];
  };

  for (const v of fx.vectors) {
    it(`classifies ${v.kind}`, () => {
      expect(announceRefusalKind(new Error(v.wire))).toBe(v.kind);
    });
  }

  it('is not fooled by other errors', () => {
    expect(announceRefusalKind(new Error('capability: something else'))).toBeNull();
    expect(announceRefusalKind('announce_refused:not_a_kind_yet: x')).toBeNull();
  });
});

describe('capability parts on a live node', () => {
  it('an announce over a budget throws the typed refusal; capabilityParts is forwarded', async () => {
    const off = await node(false);
    const tooMany = Array.from({ length: 8193 }, (_, i) => `t${i}`);
    const e1 = await refusalOf(off.announceCapabilities({ tags: tooMany }));
    expect(announceRefusalKind(e1)).toBe('too_many_tags');
    expect((e1 as Error).message.startsWith('announce_refused:too_many_tags: ')).toBe(true);

    const wide = Array.from({ length: 300 }, (_, i) => `user-tag-${i}-${'x'.repeat(28)}`);
    const e2 = await refusalOf(off.announceCapabilities({ tags: wide }));
    expect(announceRefusalKind(e2)).toBe('over_one_packet');

    const on = await node(true);
    await on.announceCapabilities({ tags: wide });
  });

  it('snapshots carry the complete flag', async () => {
    const n = await node();
    await n.announceCapabilities({ tags: ['role-a'] });
    const id = n.nodeId();
    const snap = n.capabilitiesOf(id);
    expect(snap).not.toBeNull();
    expect(snap!.nodeId).toBe(id);
    expect(snap!.complete).toBe(true);
    expect(snap!.tags).toContain('role-a');
    expect(n.capabilitiesOf(id ^ 0xdeadn)).toBeNull();
    const found = n.findCapabilities({ requireTags: ['role-a'] });
    expect(found.map((s) => [s.nodeId, s.complete])).toEqual([[id, true]]);
  });
});
