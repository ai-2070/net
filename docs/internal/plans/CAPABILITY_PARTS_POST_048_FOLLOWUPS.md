# Capability parts after 0.48: follow-ups and open decisions

## Status

**Written 2026-12-17**, at master `2790f469d`. This note records what landed after v0.48.0 ("Comin' Under Fire", tagged at `b26285528`, published 2026-12-16): the part-expiry fix, slice 11 and its org-plane follow-up, the coverage flakes, and the post-quantum plan refresh. It also lists what is still open for the owner.

The detailed records live in the design note and the plans this file links to. This file is the index, not the source of truth.

## What landed

| PR | Merge | What |
|---|---|---|
| #1621 | `cdb86afce` | 0.48.0 shipped: install pages, the C ABI baseline (`check-c-abi.py` `DEFAULT_RELEASE` = v0.48.0), the release date (2026-12-16) |
| #1623 | `1bb11ada0` | Unary nRPC timeout `elapsed_ms` covers the whole call; `LowestLatency` test premise fixed |
| #1624 | `a866edbe6` | Blind relay counts a TCP tunnel before acknowledging it; parts soak smoke runs with more threads than nodes |
| #1622 | `e117db6cf` | Public-plane capability parts stay obtainable after their TTL (catch-up and repair) |
| #1619 | `a49b58e3a` | Slice 11: org-scoped capability announcements on parts, with decision 2B |
| #1630 | `2790f469d` | Slice 11 org plane: part renewal (decision 1A) and relay-gate eviction |
| #1613 | `86a7ace69` | Post-quantum migration plans, refreshed for the merges above |

### #1622: parts past their TTL (a v0.48 bug)

In v0.48 every part kept the expiry it was first signed with, one TTL (300 s) after its era began. The session-open push, origin `Want` answers and the relay cache all re-sent parts as signed. A receiver checks a part's own expiry before anything else, so a peer attaching more than 300 s into an era could not obtain the set, and repair returned the same expired parts.

The fix changes nothing on the wire:

- the origin re-signs every held part at each keep-alive (`make_refresh`, `net_wire::cap_part::renew_part`, which changes only the expiry and the signature; the dedup key is unchanged, so peers holding a part drop the renewed copy unverified);
- the relay cache never serves or replays an expired copy: it answers `NotHeld` and pulls unexpired copies from its own source, then passes them on;
- the peer that delivered a refresh counts as a repair source.

The leaf had the same bug and is fixed by the same shared emitter. Record: "Review after v0.48: part expiry on catch-up and repair" in [`CAPABILITY_ANNOUNCEMENT_FRAGMENTATION_DESIGN.md`](CAPABILITY_ANNOUNCEMENT_FRAGMENTATION_DESIGN.md).

A v0.48 relay or origin still on the path stays affected until upgraded.

### #1619: slice 11, with the owner's review decisions

The slice-11 design (S11-1..S11-6, taken as recommended 2026-12-16) is in the design note. The review of #1619 left three open items, decided 2026-12-16:

- **1:A.** Re-sign parts with a fresh expiry at each keep-alive. Done for the public plane in #1622, and for the org plane in #1630.
- **2:B.** All of a provider's parts envelopes share one relay-gate slot (`ScopedAnnRelayGate::admit_part`), counted against the existing caps (1,024 per ingress peer, 8,192 in all). Limits: 256 parts identities per provider, and 16,384 per delivering peer and 131,072 in all. One link carries about 150 full 1,024-service sets, up from about 22. Relays without 2B still charge one slot per envelope.
- **3:A.** Accepted: sending a sealed repair reveals that the asker is a member.

### #1630: the org plane after 1A

- **Re-seal on renewal.** Each seal records the expiry of the part inside it, so a renewal triggers a re-seal; an envelope carrying an older expiry is never handed out.
- **Re-seals are unicast.** A re-sealed copy goes only to the peer missing the era, as a repair-answer frame, so it never enters a relay gate as a new identity. Flooding re-seals would have reached 264 identities per provider per 600 s, over the share.
- **`OrgCache` never serves an expired copy.** It answers `NotHeld`, fetches fresh copies over the sealed repair (at most once a second per revision, moving to the next source on each fetch, since the first may be a non-member relay), and passes them on to the members that asked, for 5 s.
- **The re-flood (S11-3) sends the current renewed era**, replacing the fresh-era behaviour of `803c96304`.
- **The relay gate evicts within a full share.** A provider whose share is full evicts its own oldest identity instead of refusing the newest. The global and per-peer caps stay fail-closed. The safety argument is in the `admit_part` comment and the design note.
- **New stats** for renewals, re-seals, unicast sends, cache fetches and pass-ons, and gate evictions and refusals (`org_relay_parts_evicted`, `org_relay_parts_refused`).

Measured with the real emitter, 1,024 services in 52 parts:

| Case | Identities per provider per 600 s |
|---|---|
| Steady set, re-flood included | 108 |
| The same, if re-seals were flooded | 264 |
| Busiest honest set (one change per 10 s announce) | 115 |

The share cap stays at 256.

### #1623 and #1624: the coverage flakes

Coverage had been red since SEL-01 (`e27b9a205`). None of the causes was a v0.48 regression:

- `lowest_latency_falls_back_to_first_when_no_proximity_data` was a false test. Before SEL-01, `LowestLatency` read latencies under the wrong key and always fell back to the first provider. After SEL-01 it reads real but noisy loopback latencies, and under llvm-cov the test spans heartbeats. Replaced by a test that judges only calls where neither latency changed, plus a unit test for the fallback.
- `rpc_deadline_surfaces_as_timeout_and_emits_cancel` exposed a real reporting bug, present since `ce17090a4`: a timeout's `elapsed_ms` left out the reply-channel setup. The deadline itself was always on time.
- `cancelling_the_relay_ends_its_accepted_tunnels`: the relay sent OK before counting the tunnel, so a stats snapshot could read one tunnel short.
- `soak_smoke_a_lossy_mesh_converges`: ten nodes on four tokio workers starved each other on a slow host. The 60 s stuck node seen once on `108d7add1` was not reproduced.

### #1613: the post-quantum plans

Refreshed for #1619 and #1622. The signed-family count is now 30, with the sealed org repair added. The full record is section 10 of [`PQ_MIGRATION_ROADMAP.md`](PQ_MIGRATION_ROADMAP.md).

## Open for the owner

1. **`MAX_PART_ADMISSIONS_PER_PROVIDER` (1,024 per 600 s), added by #1630 without being asked for.** Without it, evict-oldest lets one provider use up its link's whole parts budget and starve the other providers on that link. Past 1,024 the newest are refused again. Recommendation: confirm. It is about nine times the busiest honest set (115).
2. **0.48.1.** v0.48 relays and origins keep sending expired parts until they are upgraded. Recommendation: ship 0.48.1 with #1622, #1630 and the `elapsed_ms` fix from #1623.
3. **The `0x0C04` envelope has no post-quantum form that fits.** Both envelope versions carry a 156-byte membership certificate and a 64-byte Ed25519 outer signature. Made composite, that is about 7,000 B of fixed overhead against the 6,144 B cap, before any content. CA-D9's 5,630-byte bound holds only while the envelope stays Ed25519. Three options are recorded under HD10 / R5 ([`PQ_HYBRID_SIGNATURES_PLAN.md`](PQ_HYBRID_SIGNATURES_PLAN.md)): reference the certificate by digest, drop the outer signature on parts envelopes, or use CA-D1 (b) for scoped streams. None is recommended yet. Not urgent until post-quantum signatures land.
4. **CA-D1: one signature per part (a) or a signed root per revision (b).** Still open. New input from #1622: each keep-alive (every 150 s) re-signs every held part, so with composite signatures

   | | (a) one composite signature per part | (b) one signed root per revision |
   |---|---|---|
   | Signatures per keep-alive | one per held part | one per held revision |
   | 200 tools with schemas | about 36 (4–12 ms) | 1 |
   | 8 MiB set | about 1,800 (0.22–0.58 s, a burst under the emitter's lock) | 1 |
   | Relay whose copies expired | re-pulls and re-verifies whole eras (about 14.5 MB at 8 MiB) | pulls one root (about 3.5 KB) |

   (b)'s advantage holds only if the expiry lives in the signed root. Wire bytes are unchanged in steady state either way. Details are in [`CAPABILITY_ANNOUNCEMENT_BINARY_ENCODING_PLAN.md`](CAPABILITY_ANNOUNCEMENT_BINARY_ENCODING_PLAN.md), "New input to CA-D1".
5. **Remaining CA, R and HD decisions** in the post-quantum plans are unchanged: CA-D2..CA-D8, R4..R6, handshake D10, EQ-D7, cache D9/D10, sensing D9/D10, ID5/ID6.

## Known gaps, accepted

- **A member behind a non-member relay** that attaches after the first renewal waits for the next re-flood (up to about 600 s), because re-seals are unicast and the relay cannot forward them. Before #1630 that path did not work at all past the TTL.
- **A member revoked during the 5 s pass-on window** can still be passed an envelope it asked for. It holds the audience key until rotation anyway.
- **A provider whose set changes very fast** can exceed its 256-identity share. Relays now evict its oldest identities, and members repair whatever was lost.
- **The extra capacity from 2B needs upgraded relays.** Relays without 2B still charge one slot per envelope.
- **Worst-case relay-gate memory** rises from about 1 MiB to about 8 MiB.

## Smaller items noted, not fixed

These come from the #1619 review:

- `views` is never pruned;
- an early return in `publish_org_record` drops the pending record;
- one extra token is charged per repair request;
- `org_set_over_record_cap` counts every sync;
- two checks have no witness.

Also recorded but not fixed:

- `SUBPROTOCOLS.md` omits `0x0C01`–`0x0C03`;
- `0x0B01`–`0x0B03` are missing from `CONTROL_SUBPROTOCOL_STREAM_IDS`;
- the `GATE_MIN` / `MESH_MIN` floors quoted in AGENTS.md are stale against `ci.yml`.
