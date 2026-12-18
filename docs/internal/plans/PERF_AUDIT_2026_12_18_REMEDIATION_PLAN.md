# Performance audit remediation plan (2026-12-18)

## Status

**Planned — 2026-12-18.** Targets the next 0.x release after v0.48.0; baseline
`master` `c8b113c08`. No optimization in this plan has landed yet. Each slice
re-checks its finding against current HEAD before editing and records its
proof and measurement in the audit document when it lands.

## The gap

Three performance audits now define the open work:

- [`../misc/PERF_AUDIT_2026_12_17_STREAMS_AND_NRPC.md`](../misc/PERF_AUDIT_2026_12_17_STREAMS_AND_NRPC.md)
  (Dec 17). Findings 1-3 and the peer scan in finding 6 are fixed. Open:
  finding 4 (replica catch-up), finding 5 (paid-A2A journal), finding 6's
  remaining ingress work, finding 7 (capability-parts housekeeping), finding
  8 (nRPC response/streaming/protected-path costs), and finding 9 (storage
  and payments writes).
- [`../misc/PERF_AUDIT_2026_12_18_REPLICATION_INGRESS_AND_STORAGE.md`](../misc/PERF_AUDIT_2026_12_18_REPLICATION_INGRESS_AND_STORAGE.md)
  (Dec 18, first pass). Eight sections: corrected replication catch-up
  (~15.7 KiB/s per channel from code arithmetic), inline ingress stalls,
  paid-A2A journal history cost, nRPC response/streaming overheads,
  capability-parts full scans, storage and payments write amplification,
  packet/event hot-path allocations, and stream-grant drainer traffic.
- [`../misc/PERF_AUDIT_2026_12_18_FOLLOWUP.md`](../misc/PERF_AUDIT_2026_12_18_FOLLOWUP.md)
  (Dec 18, second pass). Twelve sections covering reliable-stream per-packet
  locks/allocations and maintenance scans, router/scheduler/full-packet
  copies, Linux batched receiver latency, publish authorization verification
  and clones, capability-fold and MeshDB planning scans, MeshDB cache
  copies, protected nRPC ledger/fragments, blob/erasure/Redex paths, MeshOS
  snapshots and chain appends, payments persistence/canonical encoding,
  MCP/SDK/A2A client paths, and smaller per-packet wins.

Every finding is a static read unless the audit marks it measured or prior
measured. The confirmed ceilings are the replication catch-up cap and the
measured ingress/packet costs cited in the Dec 17 and Dec 18 first-pass
audits. Many second-pass findings (router locks, MeshDB cache copies, blob
re-hashing, Redex copies, MeshOS tick cost, payment serialization) need a
baseline measurement before investing in a structural fix.

## The design

### Working rules

1. **Re-check first.** Before fixing a finding, confirm the cited mechanism
   still exists at current HEAD. If it is gone, record "not reproduced at
   `<sha>`" in the audit and skip the code change.
2. **Measure before and after.** For every slice, take a targeted baseline
   using the nearest existing benchmark or a small microbenchmark; record the
   command, commit, machine and result. Do not publish a speedup without the
   command that produced it. Use existing targets where they exercise the
   path (`reliability`, `stream_admission`, `mesh`, `net`, `cortex`,
   `redex`, `capability_propagation`, `fold_scale`, `direct_frame_resolve`,
   and the SDK `nrpc_*` benches); add a focused bench when none covers the
   path.
3. **One mechanism per slice.** Group fixes that share a state transition or
   allocation seam; do not mix unrelated subsystems in one PR. Each slice
   leaves the tree green and carries a regression test or witness that fails
   without the change.
4. **Keep the safety boundaries.** Token signature caching applies only to
   chains already verified at install/admission and still re-checks time,
   revocation, roots, presenter binding and scope on every use. Scoped-relay
   dedup may skip verification only for a duplicate lookup, never let a
   malformed frame prime the gate. Blob verification remains independent of
   the adapter unless the adapter can return an explicit trusted-verification
   result. Redex corruption checks and payment durability/atomicity remain
   intact.
5. **Protocol changes get version boundaries.** Changes that alter wire
   bytes (replication catch-up framing, A2A raw bodies, protected-hop MAC,
   MeshDB terminal-frame removal) require a version/compatibility story and
   cross-language fixture updates before they merge.
6. **Keep proofs rate-limited when needed.** Stream, org/admission and
   security witnesses run with `--retries 0` and match the CI pins. Record
   benchmark results in `docs/internal/performance/` or the audit's
   follow-up section, not in CI as a noisy gate.

### Decisions for the maintainer

1. **Replication catch-up order.** Implement the immediate next-chunk request
   first: it needs no wire change and removes the 500 ms heartbeat gate while
   keeping one outstanding request. Measure that before choosing between
   multiple response frames per round and a reliable/fragmented response
   stream. Recommendation: do the immediate fix in this plan; decide the
   larger transport change only after its loopback measurement, and version
   the wire if the frame shape changes.
2. **Publish signature cache.** Cache a "verified" fact for an exact immutable
   `TokenChain` (for example keyed by its encoded digest) at local admission
   or install, then call `verify_authorizes_presigned` on every publish.
   Recommendation: reject any untrusted presented chain that has not passed
   full verification; never cache only by issuer or channel.
3. **Blob double verification.** Keep `resolve_payload`'s substrate-level
   verification for generic and untrusted adapters. Recommendation: add a
   typed "already verified" result/marker for built-in adapters rather than
   removing the boundary check.
4. **Linux batched receiver.** Recommendation: replace the nonblocking poll
   plus 1 ms sleep with readiness-driven receive (`AsyncFd`/epoll or a
   blocking `recvmmsg` woken through a shutdown event), and keep the
   per-packet receiver unchanged off Linux. Measure both sparse latency and
   idle CPU before shipping the switch.
5. **MeshOS snapshot gating.** Recommendation: maintain an incremental
   structural revision (including time-triggered transitions) and share
   immutable ring snapshots via `Arc`/copy-on-write, while keeping the
   current deep structural comparison as a test oracle. If that cannot be
   proved complete, gate the change on a measured tick-cost problem.
6. **A2A wire envelope.** The array-of-numbers body is kept for cross-version
   compatibility (`sdk/src/mesh_a2a.rs:730-736`). Recommendation: negotiate a
   raw/base64 body in a coordinated SDK release; do not break older peers
   from this plan.

## The slices

Order is impact-first, with no slice requiring a later one to stay green.
Slices marked *design* need a short note or decision before implementation.

### Phase 0 — Re-check and baseline

| Slice | What it does | Proof |
|---|---|---|
| 0.1 | Re-check the open findings in all three audits at current HEAD. Record already-fixed items as not reproduced. Run/record baselines for the unmeasured hotspots: replication catch-up rate, ingress stall during a 4/16 MiB blob verify, token-gated publish throughput, reliable-stream small-message cost, retransmit tick cost vs open streams, MeshDB cache-hit copy cost, blob store/fetch hash passes, Redex read/append, Linux batched-receive latency/idle CPU, and nRPC response/stream QPS. | Baseline note in the audit/`docs/internal/performance/` with commands, commit, machine, and results; no code changes required. |

### Phase 1 — Throughput ceiling and ingress stalls

| Slice | Findings and change | Proof |
|---|---|---|
| 1.1 | **Replication catch-up progress.** After `apply_sync_response_async` advances the tail and the leader remains ahead, immediately request the next chunk instead of waiting for the next 500 ms heartbeat tick (`PERF_AUDIT_2026_12_18_REPLICATION_INGRESS_AND_STORAGE.md` §1; Dec 17 finding 4). Preserve one outstanding request and the leader's bandwidth budget. | Unit/integration test with a paused heartbeat proving a second `SyncRequest` is emitted on progress without advancing the tick; loopback catch-up measurement shows the rate is no longer 500 ms-quantized. Existing replication tests stay green. |
| 1.2 | **Replication catch-up transport.** Make the configured 256 KiB chunk budget usable through multiple response frames or a reliable/fragmenting response, with a version/compatibility decision if the wire changes. | Large-backlog test over loopback; old-peer compatibility witness; bandwidth-budget test; design note recorded before the wire change. |
| 1.3 | **Ingress blocking.** Offload blob chunk verification from `finish_verified`/`dispatch_packet`; in `decide_scoped_relay`, do a read-only dedup lookup before Ed25519 verification, inserting only after a valid verified miss. (`PERF_AUDIT_2026_12_18_...` §2.1-2.2; Dec 17 finding 6.) | Scoped-relay tests prove malformed frames never prime the gate and duplicates skip signature work; multi-peer ingress test shows no stall while a 4/16 MiB blob chunk verifies; blob corruption tests still reject. |
| 1.4 | **Ingress announcement/sensing work.** Index distinct sensing capability ids instead of rescanning live interests per announcement; retain pre-encoded announcement bytes for forwarding and late-peer replay (`PERF_AUDIT_2026_12_18_...` §2.3-2.4). | Parity tests for sensing-leader selection; announcement encode-once/replay byte-identity tests; benchmark or scaled test over many distinct interests and peers. |

### Phase 2 — Message hot paths and nRPC

| Slice | Findings and change | Proof |
|---|---|---|
| 2.1 | **Publish authorization.** Share channel config and local capability snapshots via `Arc`/`ArcSwap`; cache verified local publish-chain status and use `verify_authorizes_presigned`; reuse token-candidate buffers (`PERF_AUDIT_2026_12_18_FOLLOWUP.md` §4). | Security matrix test: a chain is verified once, while expiry, revocation, root rotation, presenter/scope binding and channel binding still deny; token-gated publish benchmark before/after. |
| 2.2 | **Reliable stream per-packet cost.** Add a read fast path / `Arc<StreamState>` for existing streams, collapse RX reliability locks into one transition, carry admitted stream state in `TxTicket`, avoid per-packet descriptor `Vec` and `send_on_stream` 64-slot scratch allocation (`FOLLOWUP` §1.1). | Concurrent open/close/promotion witnesses, `stream_send_admission`/`rtc_repairs` tests, and `reliability`/`stream_admission` benchmarks; no lost timeout, reset or grant behavior. |
| 2.3 | **Reliable maintenance and grants.** Combine the three stream walks in the 25 ms retransmit tick into one pass/deadline index; index pending packets for NACK/SACK instead of scanning windows; coalesce stream grants only after measuring the latency/throughput tradeoff (`FOLLOWUP` §1.2; first Dec 18 audit §8). | Loss/reorder tests with short windows and 16k-window stress; scaled test showing idle-stream tick work does not grow with every stream; RPC/stream benchmark shows grant CPU reduction without p50 regression. |
| 2.4 | **nRPC response and streaming paths.** Encode the route once and carry the fragmentation flag; cache the streaming reply channel tuple; restrict admission-header scans to the header; bound/compile-test the protected-call `removals` ledger; prebuild large-response fragment metadata (`PERF_AUDIT_2026_12_18_FOLLOWUP.md` §7; first Dec 18 audit §4; Dec 17 finding 8). Protected streaming's per-chunk registry/byte-budget locks are included here. | Response/stream byte-parity tests, large-response fragment tests, protected-call concurrency and removal-ledger tests; `cortex` and SDK `nrpc_*` benchmarks before/after. |

### Phase 3 — Query and capability scans

| Slice | Findings and change | Proof |
|---|---|---|
| 3.1 | **MeshDB cache and plan key.** Store cached rows behind `Arc` (and share payloads), stream without cloning rows under the cache mutex, remove federated wrappers, and compute the plan key without a per-query `postcard::to_allocvec` (`FOLLOWUP` §6). | Cache hit/miss/eviction/freshness tests, capability-version tests, deterministic key test, and a large-result benchmark/allocation witness showing no full-result copy on hit/miss. |
| 3.2 | **Capability-fold routing and MeshDB planning.** Use one fold snapshot to discover and authorize `nrpc:<service>` candidates; avoid `Vec<bool>` and per-candidate allow-list copies; evaluate MeshDB coverage/children/predicate queries with borrowed fold traversal and reverse indexes instead of all-publisher scans (`FOLLOWUP` §5). | Service-routing/allow-list parity tests (`may_execute_batch` vs per-target), MeshDB planner/lineage/predicate tests, and `fold_scale`/`direct_frame_resolve` or new targeted measurements. |
| 3.3 | **Capability-parts housekeeping.** Gate whole-second expiry scans on a second-boundary change and add a deadline index for larger meshes; run receiver-window maintenance independently (`PERF_AUDIT_2026_12_18_...` §5; Dec 17 finding 7). | Existing parts expiry/soak tests; test that no expiry scan runs when the second has not changed; 20k-origin synthetic timing stays below the current 15.2 ms/50 ms pass. |

### Phase 4 — Storage, blob, Redex, payments

| Slice | Findings and change | Proof |
|---|---|---|
| 4.1 | **Blob and erasure paths.** Add a prehashed/owned-bytes store seam; stop copying chunks solely for the blocking hash and avoid the manifest full copy; batch tree leaf/stripe reads; fast-path stripe registration and share `Arc<StripeRecord>`; evaluate a trusted-verification result to avoid duplicate read hashing; move synchronous chunk-file open off the async path (`FOLLOWUP` §8.1-8.2; first Dec 18 audit §6.3). | Hash-mismatch/corruption tests, tree range parity against a serial oracle, erasure reconstruction/stripe-index tests; blob store/fetch benchmark and a witness counting hash/verification passes; no untrusted-adapter verification bypass. |
| 4.2 | **Redex storage.** Replace the contiguous copy-on-append `HeapSegment` with immutable chunks/slabs (or retain the copy only when a reader pins a slice); verify checksums after dropping the state lock; stream compaction instead of buffering the whole file; avoid copying batch payloads under the file lock and reduce single-append lock/syscall count (`FOLLOWUP` §8.3, §12; first Dec 18 audit §6.1-6.2). | Read-across-append pointer/bytes witness; corrupt-payload rejection tests; concurrent read/write test; `redex` benchmark; compaction threshold/recovery tests and batch append semantics tests. |
| 4.3 | **Payments and A2A journal.** Keep parsed payment/journal state in memory with generation/mtime refresh or WAL/snapshot persistence; reuse lock-file handles; track a clean billing tail instead of per-record `repair_torn_tail`; stream canonical encoding without `Value`/per-scalar allocations; fold the second billing-state write; make journal lookup/mutation in-memory + compact durable persistence (`PERF_AUDIT_2026_12_18_...` §3, §6.4; `FOLLOWUP` §10). | Existing injected-write-failure/crash-recovery tests and new restart/concurrency tests; corrupted billing tail still rejected/repaired; canonical encoding parity fixtures; benchmark journal lookup/mutation, redeem denial, billing append, and canonical signing/verification. |

### Phase 5 — Packet, router and runtime loops

| Slice | Findings and change | Proof |
|---|---|---|
| 5.1 | **Packet/receive allocations and Linux batched ingress.** Pool or slab the per-packet receive buffer and avoid a fresh 8 KiB buffer for every full-size builder output; avoid per-packet `EventFrame` `Vec` allocation; remove the unconditional `DropOldest` clone; make the Linux batched receiver readiness-driven with one-time slot setup and occupancy-sized batches (`FOLLOWUP` §2.2, §3, §12; first Dec 18 audit §7). | Pool-allocation witness, packet round-trip tests, `DropOldest` backpressure semantics tests; Linux sparse-latency and idle-CPU measurement; event-frame wire parity. |
| 5.2 | **Router and scheduled sends.** Make stream stats read-mostly with one combined update; drop or test-gate write-only `queued_at`; snapshot queue handles for the scheduler and notify only on empty-to-non-empty; pass owned `Bytes` into scheduled queues and build routing headers in the pooled packet buffer; measure protected-hop MAC twice-per-hop and adopt a SIMD-friendly construction only with a wire decision (`FOLLOWUP` §2.1-2.3, §12). | Router/forwarding/scheduled-stream tests (`scheduled_stream`, fairness, backpressure), `mesh`/`net` benchmarks, protected-hop vector parity tests if the MAC changes. |
| 5.3 | **MeshOS, aggregator and audit hooks.** Maintain incremental structural revisions and `Arc`/COW rings while keeping deep-eq tests; move chain appends to a bounded batching writer; make aggregator updates COW/indexed and use the Arc query accessor; invoke fold audit sinks after dropping fold write guards (`FOLLOWUP` §9, §12). | Existing MeshOS snapshot change-gating/time-progression tests plus a missed-transition witness; executor chain-append ordering/durability tests; aggregator eviction/query parity tests; fold audit re-entrancy tests. |

### Phase 6 — Client, MCP and remaining per-packet polish

| Slice | Findings and change | Proof |
|---|---|---|
| 6.1 | **MCP and SDK clients.** Cache provider catalogs/descriptors with TTL/version invalidation and single-flight fetches; don't describe before every invoke; use typed JSON-RPC encode/decode instead of `Value` round trips; move events out of `EventStream` buffers and stop cloning filters (`FOLLOWUP` §11.1-11.3). | MCP fake-gateway test asserting one describe per version and invalidation on `tools/list_changed`; stdio/shim parity tests; SDK stream move/ownership tests; gated-invoke and stream benchmarks. |
| 6.2 | **Smaller per-packet and infrastructure wins.** Skip empty partition-filter/relay-client lookups; ring-index the replay window instead of shifting all words; derive header/AAD once and verify heartbeats from a stack buffer; remove or version-gate the redundant MeshDB `End`; cache FS containment results or use dir-fd/openat (`FOLLOWUP` §12). | Replay-window exhaustive tests, crypto/wire vector parity, heartbeat tests, MeshDB old-peer compatibility test, FS containment tests, and targeted benchmarks. |
| 6.3 | **A2A wire body (deferred protocol slice).** Negotiate a raw/base64 body across Rust, Node, Python and Go instead of the array-of-numbers envelope (`FOLLOWUP` §11.4). | Cross-language fixtures and a mixed-version compatibility test; blocked on the protocol-release decision in "Decisions" above. |

## Risks

- **Benchmark noise and loopback bias.** Loopback results do not model real
  RTT or loss; use interleaved before/after runs and keep claims tied to the
  recorded machine and command. For catch-up and ingress fixes, add a
  multi-peer or delayed-link witness where practical.
- **Lock/lifetime refactors.** Changing stream-map access, `TxTicket`
  ownership or reliability locks can introduce epoch, promotion, reset or
  grant races. Keep the existing `rtc_repairs`, `stream_send_admission` and
  reliability witnesses with retries disabled.
- **Security regressions hidden as speedups.** Token-verification caching,
  dedup-before-verify and trusted-adapter verification markers are the
  highest-risk slices. Each needs an explicit negative test proving a forged,
  expired, revoked, malformed or tampered input is still refused.
- **Blocking-pool saturation.** Moving blob/Redex work to `spawn_blocking`
  can shift stalls to pool exhaustion. Bound concurrency or use an explicit
  worker limit; measure ingress and mutation latency under load.
- **Wire compatibility.** Replication multi-frame/streaming catch-up, A2A
  body encoding, protected-hop MAC and optional MeshDB `End` all have mixed
  version peers. Each requires negotiation or a deprecation window; do not
  combine a wire change with an unrelated optimization.
- **Scope creep in snapshot/storage rewrites.** MeshOS structural versioning
  and Redex/Payments persistence are larger changes. Land them behind their
  own slice and measurement; if a slice grows beyond its proof, split it
  rather than widening the PR.

## Not in scope

- Re-opening the already fixed Dec 17 findings 1-3 and the session-index peer
  scan unless a regression is found.
- ACK piggybacking (owner decision, 2026-12-17) and org credential signature
  caching covered by `ORG_CALL_CREDENTIAL_CACHE_PLAN.md`.
- Changing stable wire encodings without a version decision, or updating the
  Node/Python/Go/C bindings for a protocol change in a Rust-only slice.
- General EventBus, scheduler or storage redesigns beyond the named findings;
  unrelated correctness fixes, new APIs, or benchmark CI gates (CI does not
  gate on benchmark numbers).
