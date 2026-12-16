# Capability entry parts — the soak (slice 8)

Slice 8 of [`CAPABILITY_ANNOUNCEMENT_FRAGMENTATION_DESIGN.md`](../plans/CAPABILITY_ANNOUNCEMENT_FRAGMENTATION_DESIGN.md): run the plan's scenarios, measure what it asks, and confirm or change every default. Measured 2026-12-14.

## What ran, and where — read this first

**Nothing here ran in natsim.** The plan names natsim scenarios (`.github/workflows/natsim.yml`). natsim provisions Linux network namespaces with nftables NAT under `sudo` and models two to four hosts behind NAT gateways (`net/crates/net/tests/natsim/README.md`). It cannot run on the Windows host these numbers come from, and it has no shape for a 50- or 200-node mesh either. So:

- **Every number below is from local loopback**: real `MeshNode`s on real UDP sockets on `127.0.0.1`, all in one process, in `net/crates/net/tests/capability_parts_soak.rs`. Link loss is injected by a fixtures seam (`MeshNode::set_capability_part_loss_for_test`): each inbound part and repair message is lost with the given probability before the node sees it, on every link into every node. Loopback has no RTT to speak of and no bandwidth limit, and every node shares one machine's CPU. Times are therefore lower bounds for a real network, and they include contention that a real deployment spreads over many machines.
- **The ESP32 numbers are a model**: the leaf's real receive code (`PartsStore`, `TokenBucket`, the node's order of checks) driven in virtual time against a modelled anchor link (`leaf/src/cap_parts_tests.rs`, `simulate_embedded_receiver`). Nothing ran on an ESP32.
- **CI**: the scenarios run nightly as natsim.yml's new `capability-parts-soak` job (loopback, no netns, `--ignored`). **That job has not run yet.** Its CI-sized smoke (`soak_smoke_a_lossy_mesh_converges`, a 10-node mesh at 5 % loss) is pinned in ci.yml's `integration-net-core` job. The smoke runs on 16 tokio workers, more threads than nodes: on 4 shared workers the nodes were scheduled cooperatively, and under cargo-llvm-cov a node could hear nothing for longer than the 5 s repair window, ask for the rest of the era, and fail the resend bound on the harness's scheduling (the test's doc has the measurements).

**Host:** AMD Ryzen 9 5950X (16 cores / 32 threads), 48 GB, Windows 11. Tokio multi-thread runtime, 8 workers, all nodes in one process.

## Commands

The soak profile is release without LTO, with unwinding (the release profile's fat LTO and one codegen unit change nothing measured here and cost a quarter hour to build):

```bash
cd net/crates/net
cargo test --config 'profile.soak.inherits="release"' --config 'profile.soak.lto=false' \
  --config 'profile.soak.codegen-units=16' --config 'profile.soak.panic="unwind"' \
  --profile soak --features fixtures --test capability_parts_soak \
  -- --ignored --nocapture --test-threads=1
# one scenario: append its name, e.g. soak_chain_16_hops

# the ESP32 model (prints `SOAK esp32-model ...`)
cd leaf && cargo test --features mock-control-plane --lib an_embedded_leaf -- --nocapture
```

A first run in the dev profile was CPU-bound on Ed25519 in debug code (50 nodes, one process: a 50-node era took 150 s) and is not reported.

Every scenario prints `SOAK <scenario> <phase>: key=value ...` lines. The counters are mesh-wide sums of `CapabilityPartStats` (two were added for the soak: `part_bytes_received`, and the gauges `store_bytes` and `union_rebuilds`). `link_parts` / `link_bytes` are parts received over all links, so one part crossing one link counts once.

## The sets

| Set | Parts | Bytes on the wire (one era) |
|---|---|---|
| 1,600 tools, tags only | 267 | 295 KB |
| 200 tools with description + 5-property schema | 200 | 226 KB |
| 1,600 tools with description + 5-property schema | 2,200 | 1.92 MB |
| 320 services | 7 | 7.3 KB |
| 8,191 services (8,192 single-tag entries with the `node` entry) | 161 | 183 KB |

These are close to the plan's estimates ("The numbers"): 201 parts for the 200-schema-tool set, 133 for 1,600 tools without schemas — the measured 267 is higher because the core's tool body is the whole typed `ToolCapability` (version, `requires`, `stateless`, …), not the estimate's three fields.

## Scenarios and results

"Before" is the code as slice 7 left it; "after" is this slice. Changes are under "Defaults".

### A 50- and 200-node mesh (average degree 6)

Five origins at once: 1,600 tools, 200 schema tools, 320 services, two 10-tool sets (these also send the whole-set copy). Then a one-tool change on the schema-tool origin, then a keep-alive of the 1,600-tool origin.

| Mesh | Loss | Era converged everywhere (after) | Before | Repair (after): `Want`s / parts named / parts resent |
|---|---|---|---|---|
| 50 nodes, 150 links | 0 % | 1.1 s wall, slowest node 188 ms after the announces returned | 2.6 s | 0 / 0 / 0 |
| 50 nodes | 1 % | 2.4 s wall, slowest 1.4 s | 2.6 s + 93 ms | 3 / 10 / 6 |
| 50 nodes | 5 % | 2.2 s wall, slowest 1.3 s | 5.5 s wall | 12 / 55 / 55 |
| 200 nodes, 600 links | 1 % | 7.2 s wall, slowest 4.1 s | **149 s** wall: stragglers until the first keep-alive | 894 / 41,455 / 20,184 |

- **Link traffic of the era** (50 nodes): 146,029 parts, 133.7 MB over all links, of which 115,061 were duplicates dropped before verification (a flood sends each part on ≈ 2E − N directed links; each node verified each part once: 30,968 verifications). 200 nodes: 557,310 parts, 510 MB.
- **Verification-budget drops: 0** in every mesh run.
- **A one-tool change** (one diff part of 294 bytes): 238 parts / 70 KB over the 50-node mesh, everywhere in 72 ms; 905 parts / 266 KB over 200 nodes, everywhere in 223 ms.
- **A keep-alive** (one 121-byte refresh part): 232 parts / **28 KB** over the 50-node mesh, 887 / 107 KB over 200 nodes. §5 estimated 18 KB for 150 links, counting one transmission per link; a flood costs about 2E − N transmissions (each node forwards to every neighbour but the sender), so the measured figure is 1.6× the estimate — still five orders of magnitude under a full re-emission (27.6 MB).
- **Memory**: the largest relay cache held 618 KB, the largest per-entry store 458 KB (five origins).

### Time to complete at 16 hops

A chain of 17 nodes, the 200-schema-tool set from one end. Milliseconds from the announce until the 16th hop held the first tool / was complete:

| Loss | First tool at hop 16 | Complete at hop 16 (after) | Before |
|---|---|---|---|
| 0 % | 87 ms | 164 ms | 172 ms |
| 1 % | 722 ms | 1.3 s | 2.3 s (hop 13: 3.7 s) |
| 5 % | 671 ms | 2.9 s (slowest hop 3.4 s) | **hops 5 and 13–16 never completed in 120 s** |

Cut-through holds: lossless, hop 16 completes 7 ms after hop 1 (≈ 0.5 ms per hop on loopback).

### Era churn at the compaction threshold

70 one-tool changes in a row on a 200-tool origin, 12 nodes / 24 links: 64 revisions, then compaction into a new era at change 65, then 5 more revisions.

- A diff: 32–36 parts, ~10 KB over the mesh.
- The compaction era: 1,835 parts, 1.84 MB over the mesh — about 175 diffs' worth, once per 64 changes (≈ 2.7 diffs per change amortized).
- Receivers saw exactly 70 × 11 = 770 per-entry events: no `Removed`/`Added` flicker at the compaction.

### Late attacher and the relay cache

20 origins of 200 schema tools each, all attached to relay R (cache: 20 streams, **4.8 MB**; store: 4.0 MB; budget 64 MiB). A node then attaches to R.

| | Before | After |
|---|---|---|
| Time until the attacher holds all 20 complete | **never (120 s deadline)** | 3.9 s |
| Replayed / dropped over its verification budget | 4,040 / **1,728** | 4,020 / 0 |
| Repair | 77 `Want`s naming 3,772 parts, 1,025 served | none needed |

At 4.8 MB per 20 such origins, the 64 MiB budget holds about 260 of them.

### Broadcast fan-out

An origin with a 2,201-part era (1,600 schema tools) and 30 direct peers.

| | Before | After |
|---|---|---|
| `announce_capabilities` returned after | **49.9 s** | 1.7 s |
| Every peer complete | +93 ms | +107 ms |
| Peers' verification-budget drops / `Want`s | 0 / 0 | 0 / 0 |

### Signing, verification and the union rebuild

| Set | Parts | Build and sign the era | Verify every part | Per part (sign / verify) |
|---|---|---|---|---|
| 1,600 tools | 267 | 18 ms | 12 ms | 69 µs / 45 µs |
| 200 schema tools | 200 | 8 ms | 7 ms | 44 µs / 35 µs |
| 1,600 schema tools | 2,200 | 57 ms | 79 ms | 26 µs / 35 µs |
| 8,191 services | 161 | 6 ms | 5 ms | 38 µs / 36 µs |

At ~35 µs a verification, the 2,000/s budget (decision 12) costs a session at most 7 % of one core.

**The union rebuild (decision 7, open question 1)**, an origin with 8,192 single-tag entries: one full rebuild takes 7–9 ms. At the coalescing ceiling of 20 rebuilds a second that is 19 % of one core — but over the wire the origin's 161-part era arrived in 63 ms at two hops and cost each receiver **3 rebuilds**, not 20 a second. Every mesh scenario rebuilt each origin a handful of times (1,131 rebuilds for 245 receiver/origin pairs at 50 nodes). The rebuild is not the bottleneck: **decision 7(b) is not reopened.**

### An ESP32 (`embedded`) receiving a large anchor era — model

The anchor pushes its era at the native pacing (16 parts / 2 ms), two orders above the `embedded` verification budget (64/s). The leaf verifies one second's burst (64 parts), drops the rest unverified, and repairs by `Want`. Virtual time, 40 ms RTT, the leaf ticking every 50 ms:

| Anchor era | Complete | Anchor parts sent (before → after) | Dropped over budget (before → after) |
|---|---|---|---|
| 201 parts | 2.6 s | 475 → **337** | 274 → **136** |
| 1,001 parts | 14.7 s → 15.7 s | 4,453 → **1,931** | 3,452 → **930** |

Before, each repair round asked for up to 4 × 64 parts, the anchor answered them all, and the leaf dropped all but the few tokens it had — round after round. After, a round asks each peer for no more than its bucket can verify when the answers land; only the first push's excess is ever dropped (era − 64 parts, once). Convergence is unchanged: it is the budget's rate (1,001 parts at 64/s = 15.6 s).

## Defaults

| Default | Verdict | Evidence |
|---|---|---|
| Part datagram 1,232 B (decision 8) | Confirmed | No IP fragmentation; 10–12 % header and signature overhead on the measured sets. |
| Verification budget 2,000/s per session (decision 12) | Confirmed | No drops in any mesh, chain, fan-out or replay run once replay is paced; ≤ 7 % of a core. |
| Serve budget 256/s per peer | Confirmed, and now mirrored by the asker | See "Repair asks within the source's serve budget". |
| Relay part cache 64 MiB | Confirmed | 20 large eras = 4.8 MB; ≈ 260 such eras fit. |
| Per-origin body budget 8 MiB (slice 3) | Confirmed | The largest realistic set measured, 1,600 schema tools, is 1.9 MB on the wire. Note: the per-entry store has no budget **across** origins (only the fold's tag dictionary bounds tags); memory grows with the number of large origins, 4.0 MB for 20 of the 200-schema-tool sets. Recorded, not changed. |
| Native pacing 16 parts / 2 ms, ≤ 1,500/s past 1,000 | Confirmed; **extended to replay** | See "Late-attacher replay is paced". |
| Native partials 16 / 1 MiB / 5 s (decision 9) | Confirmed | No partial expired in any run (every miss was repaired inside the window). |
| Repair quiet period 500 ms, rounds 1/2/4 s to the 5 s window | Kept; **slow retry added after the window** | See "Repair retries slowly after its window". |
| Compaction at 64 revisions or tombstones > ¼ of live entries | Confirmed | A compaction era cost ≈ 175 diffs once per 64 changes; no flicker. |
| Keep-alive as one refresh part (decision 4) | Confirmed | 28 KB per keep-alive over 50 nodes (§5 estimated 18 KB; see the mesh section). |
| Union rebuild coalescing 50 ms (decision 7a) | Confirmed | 7–9 ms per rebuild at 8,192 entries, 3 rebuilds per receiver per era. 7(b) not reopened. |
| `embedded` verification budget 64/s | Kept (unmeasured on hardware, as in slice 7); **repair rounds sized to it** | See the ESP32 model. |
| Leaf `MAX_WANTS_PER_ROUND` 4, quiet 500 ms | Kept; a round is now also capped by the verification bucket | Same. |

### What changed, and why

1. **Late-attacher replay is paced** (`capability_parts.rs`, `Pacer`): the cache replay to a newly attached peer goes out at the same pace as a node's own parts (16 per 2 ms, ≤ 1,500/s past the first 1,000). Before, a relay holding 4,040 parts sent them at once and the attacher dropped 1,728 unverified.
2. **Repair asks within the source's serve budget** (`plan_repairs`): the client keeps a mirror of each source's 256/s serve bucket and asks it for no more than that; a revision that does not fit continues where it stopped as the bucket refills, and spends a round's back-off only once the whole revision has been asked for. Before, one round named every missing part of every stream (3,772), the source answered 256 and dropped the rest silently, and revisions whose answers never came gave up for a whole keep-alive. Witness: `mesh::capability_parts::tests::a_round_asks_a_source_for_no_more_than_its_serve_budget`.
3. **Repair retries slowly after its window** (`REPAIR_RETRY_MS` 5 s, doubling to `REPAIR_RETRY_MAX_MS` 30 s): once a revision's rounds give up (every source said `NotHeld`, or the 5 s window passed), it is asked for again after the slow retry, from every source, not only after the stream's next part or refresh (up to 150 s). This answers the plan's open question on how long `Want` keeps trying. And any part or refresh of the stream while rounds are under way starts them afresh, so progress keeps repair going. Before: 200 nodes at 1 % loss had stragglers for 142 s, and a 16-hop chain at 5 % never completed. Witnesses: `the_repair_client_backs_off_to_the_window_then_retries_slowly` (renamed from `…_then_waits_for_the_next_refresh`) and the updated `the_repair_client_waits_for_quiet_then_asks_each_source_in_order`.
4. **A broadcast sends to peers concurrently** (`broadcast_emission`, `BROADCAST_FAN_OUT` = 16) when its parts are long enough to be paced; each peer keeps its own pace and its own order (parts, then the whole-set copy, then the scoped envelopes). Before, the peers were walked one after another and `announce_capabilities` returned after the sum of their pacing.
5. **The leaf's repair rounds fit its verification budget** (`PartsStore::due_wants` takes the per-peer room; `TokenBucket::available`). Witness: `cap_parts::tests::an_embedded_leaf_repairs_a_large_anchor_era_within_its_verification_budget` (RED without the cap: the anchor resends past the bound).

Every change was confirmed RED by mutation: the ask budget off and the continuation off fail the ask-budget witness; the slow retry off fails both repair witnesses; the round reset off fails the source-order witness; the leaf cap off fails the ESP32 witness; and the scenarios themselves are the RED for replay pacing (the attacher never completes) and the fan-out (49.9 s).

### Not changed, and why

- **The anchor does not pace its push to a leaf session at the leaf's budget.** A native anchor cannot tell an ESP32 from a browser (both announce the `leaf` tag), and pacing every RTC session at 64/s would cost a browser 30 s for a 2,000-part anchor era. The cost of not doing it is one push's excess dropped unverified on an ESP32 (era − 64 parts, once); an anchor that serves ESP32s should keep its own set small, which it already must (an `embedded` leaf holds 32 entries and 16 KiB per origin).
- **The relay replay pass 0 and the session push** both go out 250 ms after a session opens; with replay paced they no longer compete for the attacher's budget in any run measured.
