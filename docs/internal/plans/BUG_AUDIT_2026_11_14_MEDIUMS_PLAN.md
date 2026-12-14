# Bug audit 2026-11-14: the open Mediums, Lows and qualified findings (plan)

## Status

**In progress, 2026-12-14.** The maintainer took every recommendation under *Decisions for the maintainer* (2026-12-13). Phase F1 has landed (the guard plan, #1586), and M0, Phase A (#1590), Phase B (#1591) and Phase C (#1599) are done. Phases D, E and F2–F7 are on their own PRs. This is the successor plan that [`BUG_AUDIT_2026_11_14_REMEDIATION_PLAN.md`](BUG_AUDIT_2026_11_14_REMEDIATION_PLAN.md) defers to under *Not in scope*. That plan took every High through Phases A–F. What remains is in [`BUG_AUDIT_2026_11_14.md`](../misc/BUG_AUDIT_2026_11_14.md): the Mediums, the Lows, and the qualified entries whose severity or intent the audit left open.

Four items are tracked elsewhere, and only two of them are open Highs: SUBP-05 with the new SUBP-09 ([`SUBP05_MIGRATION_HANDOFF_DESIGN.md`](SUBP05_MIGRATION_HANDOFF_DESIGN.md), merged in #1583), and NHS-02 ([`NHS02_ROUTED_REPLACEMENT_DESIGN.md`](NHS02_ROUTED_REPLACEMENT_DESIGN.md), merged in #1588). The other two are ANCHOR-01, a qualified finding handled with the Highs, which still needs a design, and REPL-07 R7d, the open last slice of [`REPL07_DIVERGENCE_DESIGN.md`](REPL07_DIVERGENCE_DESIGN.md), which is not a finding of its own. Five gang Mediums (GANG-04/05/06/07/08) and the qualified GANG-10 are planned in [`GANG_CLAIM_GUARD_PLAN.md`](GANG_CLAIM_GUARD_PLAN.md) and only referenced here.

## The gap

| Severity (first word of the entry's severity line) | Open |
|---|---|
| Medium | 225 (230 when planned; F1 closed GANG-04/05/06/07/08) |
| Low | 15 |
| Qualified, potential, known limitation or unconfirmed | 93 (94 when planned; F1 closed GANG-10). ANCHOR-01 is among them, and is tracked with the Highs |
| High | 2: SUBP-05 and NHS-02, both tracked elsewhere (above) |

How these were counted, so the count can be repeated:

1. Every `### <ID> — <title>` entry before `## Security fix round` is a finding: 495 in all, which matches the document's header. Its severity is the first word of its `**Severity` line.
2. A finding counts as fixed if its ID appears after that heading (except in a round's *Left open* section), or in the remediation plan, with grouped IDs expanded (`GANG-01/02/03`, `BLOB-01, -04`, `NRTC-01..05`).
3. Every Medium that step 2 marked fixed was then checked by hand. Of the 46, 34 have a fix commit. The other twelve are PFACE-01, GRPC-01..06 and NRTC-01..05: the remediation plan names them only to say they are open (its F5 correction).

The result was 230 open Mediums when this plan was drafted, 225 once Phase F1 landed. The remediation plan estimated about 237 on a coarser basis. The difference does not matter for the work, because rule 1 below re-checks every finding at head before it is fixed. The script is [`.github/scripts/audit-inventory.mjs`](../../../.github/scripts/audit-inventory.mjs) (slice M0). The figures above are the baseline at the start of the plan. Run with `--counts`, the script prints the current figures instead: after Phase A, 203 open Mediums. `--area POL,PAY` prints one phase's open list. It reports ANCHOR-01 as qualified because that is its severity in the audit, though it is handled with the Highs.

## The design

### Working rules

Rules 1–3 are the remediation plan's, unchanged.

1. **Re-check at head first.** Every finding is re-read against the code at the head of its slice. One fixed in passing by later work is recorded with the commit that fixed it, and gets no new commit.
2. **One commit per finding,** with a regression test that fails without the fix. The RED check is noted in the commit and the audit round: reverting the fix, or, where the test needs a seam the old code lacks, disabling the one check that makes the fix.
3. **A behaviour change goes in the audit round's *Behaviour changes* list,** for the release notes, and in a package CHANGELOG where the package keeps one.
4. **Lows ride along.** A Low in the same code as a Medium is fixed in that slice, in its own commit. Each Low is assigned to a phase below; one with no Medium near it gets its own small slice at the end of its phase.
5. **A qualified finding is decided before it is fixed.** Phase Q turns each into a confirmed finding, which joins its area's phase, or a documented contract, or a closed entry with the reason.
6. **One PR per phase or half-phase.** About ten to fifteen findings per PR keeps a review readable. Phases are independent unless a dependency is named, so several can run at once.

### Shared fix shapes

Most of these Mediums are one of five defects, repeated across subsystems. Each slice applies the shape already used for it, rather than inventing a new one:

- **Cancellation strands owned state.** An async operation is cancelled between acquiring something and handing it on, and nothing releases it. The shape is Phase D's `OwnedTeardown`: one owner runs the teardown, so a cancelled caller cannot stop it, and every caller sees the same result. Examples: BLOB-02/03/08, CANCEL-02, MCP-02/04/05, LEAF-07/08, TLS-05, LOBBY-02, TVIEW-02, CTX-03.
- **A stale actor removes its successor's state.** Cleanup keyed by name alone, not by incarnation. The shape is PART-01's fence: compare the incarnation, generation or token under the same lock that replacement takes. Examples: NHS-04, NAT-09, PART-02, CHAN-02, PAY-02, RESIL-01, SUBNET-06, DISC-04, FABI-01, AGG-04, CLINK-02, BLOB-07, and GANG-06 in the guard plan.
- **A later error discards earlier success.** A batch or multi-step operation returns the first error and loses what already took effect. The shape: report the accepted prefix with the error (REPL-08's `SyncFailed`), or compensate before returning (GANG-04). Examples: AGG-01/02, LBAT-03, BACK-04/05, AGDA-01, STORE-03/14, MOS-04/08, CTX-04, A2A-03.
- **A setting is accepted and never applied.** A configuration value parses, is documented, and reaches nothing. The fix is to wire it up or reject it at configuration time. Silently ignoring it is not an option. Examples: BACK-06/07/08, CPOL-03, ING-02/03, MOS-06, POL-05/06, PLMT-05, NAT-03/14, CINF-02, GRPC-06, STORE-06, MDB-10.
- **A size or limit check counts the wrong bytes.** The shape is Phase E0's: measure the encoded frame against the real ceiling, and chunk the data or refuse it with a typed error. Examples: DISC-01, RENV-01, REPL-02, BLOB-11, MDB-08, PLMT-06, NC-08.

### Order and size

- **Order:** 0, then A, B, C, D, E, F, G and H. A goes first because it bears on authority and money. B goes next because it bears on durable state. I and Q run beside the others. F1 is the guard plan's work, and runs on its schedule.
- **Size:** 230 Mediums and 15 Lows is about 245 commits, in about 20 PRs at ten to fifteen findings each. For scale: the remediation plan's Phases A–F landed most of its 86 Highs between 2026-11-28 and 2026-12-13. These fixes are smaller, but there are nearly three times as many.
- **Parallel work:** phases touch disjoint code except where noted (B3 with the SUBP-05 work, F1 with the guard plan, D4 with NHS-02's eventual design). Two phases can run in separate worktrees.

### Decisions for the maintainer

1. **Phase order.** Recommendation: as above, with authority and money first, then durable state. The alternative is subsystem by subsystem, following whoever owns the code that quarter.
2. **Typegen (G5–G6, 17 findings; the qualified TG-15 goes to Phase Q).** Recommendation: fix them. The alternative is to mark the Python generator experimental and fix only the breaking-change gate (TG-16/17/18). That would be honest about the generator's state and saves about fifteen commits.
3. **Phase Q's bar.** Recommendation: "reachable through a supported, documented path" makes an entry confirmed. "Needs an unsupported setup" closes it, with the reason recorded.
4. **Phase I.** Recommendation: design note first, as above. The alternative is to fix the seven locally and reconcile afterwards. That is faster to start, but it risks seven definitions of causal history.

## The slices

Each phase lists its slices. A slice is a few findings in the same code, landed as one commit per finding. "Proof" is what the witnesses show.

### Phase 0: baseline

- **M0.** ✅ Commit the inventory script and re-run it at the start of each phase. It prints the open list per area. As landed: the script is Node, not Python, so it runs on a workstation with only the web toolchain (`node .github/scripts/audit-inventory.mjs --self-test` checks its parsing). The re-check pass is done per phase, at the phase's start, rather than once over the whole list here: a whole-list pass would go stale before Phase H, and rule 1 re-checks each finding at its slice's head anyway.

### Phase A: policy, payments and authority (22)

These come first because each one bears on who may do what, or on money. ✅ All 22 landed on branch `mediums-a`; the audit's round *Follow-up round — 2026-12-13, Mediums Phase A* lists the commits, witnesses and behaviour changes. One proof is only half run: the Unix half of PAY-06's same-file reopen (`#[cfg(unix)]`) was never run locally, and CI's Linux jobs are its first run (the round's *Left open* list).

| Slice | Findings | Proof |
|---|---|---|
| A1 ✅ | **POL-02/03/04/05** (kill switch and audit) | Automatic kill reset and concurrent kill checks finish under writer contention. Configuration and runtime state agree after an update, and an updated audit setting reaches the active log. |
| A2 ✅ | **POL-06/07/11** | A declared execution-time limit stops the request. A quota rollback subtracts from the window it acquired in. The strict inference default reads the right tag key. |
| A3 ✅ | **PAY-02, PAY-06** | A stale settlement owner cannot touch its successor's claim. A billing retry after a torn record repairs the tail before it appends. |
| A4 ✅ | **DECK-01/02/03/04** | With an admin verifier installed, the client signs its commits. Confirmation applies the preview the operator approved. Local maintenance shows one local node and current state. |
| A5 ✅ | **A2A-01/02/03/05** | An acknowledged cancel wins over a late result. Admission sees the cancel. Failed hold cleanup returns its capacity. A durable read error is reported as an error, not as absence. |
| A6 ✅ | **CPOL-03, ENR-02, ANCHOR-05, OLB-01, SUBNET-06** | The channel packet-rate limit is enforced. Issuance timestamps survive a clock rollback through the writer's own decoder. A rate-limited request creates no game. A retained identity pin is not treated as live reachability. An invalidation snapshot spares a newer replacement context. |

As landed, where it departs from the proof column: POL-06 refuses a claim that declares more than the limit, and nothing stops a request that overruns what it declared (the field's doc now says so). DECK-02 covers all seven ICE confirmations, not only force-restart. OLB-01 requires a live session of any transport rather than a direct (unrelayed) one, so relayed providers behave as before. PAY-06 also fixed a Windows billing-log handle that wrote at its own offset.

### Phase B: durable state, logs and replication (25)

✅ All 25 landed on branch `mediums-b`; the audit's round *Follow-up round — 2026-12-13, Mediums Phase B* lists the commits, witnesses and behaviour changes.

| Slice | Findings | Proof |
|---|---|---|
| B1 ✅ | **CTX-01/02/03/04, WFLOW-01** | Retryable failure keeps success dependencies. Concurrent joins cannot reset a running or done reducer. The last adapter's drop stops its materializer. A failed restore leaves the checkpoint as it was. An imported snapshot does not skip later writes. |
| B2 ✅ | **REPL-02/03/04/05/06/09** | An indivisible valid event always fits some bandwidth class. Advertisement recovery replays the lost role notification. Replicated managers keep their own routers. A fully evicted leader reports its real floor. Replication is registered before the file is published. `NotLeader` re-arms discovery. |
| B3 ✅ | **MIG-02/03/04, SUBP-02** | Every waiter sees the same migration outcome, a retryable failure included. A timed abort leaves the evidence other waiters read. A retry sleep cannot outlive the migration deadlines. Concurrent idempotent startup keeps the handler's partial snapshot. Coordinate with the SUBP-05 work, which changes the same handlers. |
| B4 ✅ | **BACK-04/05/06/07/08** | A fatal decode after an empty good prefix surfaces. Temporary stream creation failures are retryable. The JetStream request timeout reaches publish. Redis honours or rejects the advertised pipeline, pool and timeout settings. An existing stream is validated against the requested configuration. These need Redis and JetStream service containers; CI does not run these integration suites. |
| B5 ✅ | **PSTORE-01/02, POLL-02, TVIEW-01/02** | Pin watching ignores its own reads. A deleted watched directory ends the subscription. Paged fetches keep cross-shard order. The ASCII needle path matches Unicode lowercase. Closing an idle native iterator releases its watch. |

As landed, where it departs from the proof column: REPL-02 admits a single event beyond its class's reach at Foreground cost, rather than fitting it into some class. BACK-07 honours `pipeline_size` as a bound on `batch.max_size`, checked at configuration, because splitting a batch would lose its all-or-none write; the pool's default is one connection. BACK-08 refuses a contradicting stream and does not rewrite it. POLL-02 returns a shorter ordered page rather than refilling. The B4 service witnesses ran against local Docker containers: CI does not run `integration_redis` or `integration_jetstream`, contrary to "as in CI" above. TVIEW-02 also covers the Redex tail iterators, and its witness is Node-only.

### Phase C: RPC, cancellation and bindings (24)

| Slice | Findings | Proof |
|---|---|---|
| C1 | **CANCEL-01/02/03** | A unary cancel before `REQUEST` publication is honoured. Registry entries go with a dropped call or failed setup. Hedged calls get one token each. |
| C2 | **GRPC-01/02/03** (Go stream wakeups) | Splitting a duplex keeps context cancellation and teardown wakeups. Stream wakeups do not depend on the parent handle staying alive. Org-created streams have the wake hooks. Go race tests, cgo on. |
| C3 | **GRPC-04/05/06** | Go streaming handlers keep application error statuses. Typed request decoding emits the recognized bad-request envelope. A sub-millisecond timeout is honoured, not replaced by the default. |
| C4 | **BIND-01/02/03/04, NETDB-01, PFACE-01, SDK-03/04** (Python) | Async results keep their reactor. Close wakes pending operations. Explicit grants enter the runtime. Oversized TTLs are refused, not a panic. The NetDB helper calls the right factory. Failure hooks return integer lists. Custom parsers get payloads, not envelopes. Slot serialization keeps private slots and drops synthetic ones. |
| C5 | **SDK-02, SDKX-01, GOFFI-03, FABI-01/02, RESIL-01** | Stream stop stops buffered delivery. Manifest fetches keep the expected chunk lengths. A closed deck watch channel is not permanent readiness. Reinstalling the transfer engine keeps active fetches' responses. A concurrent start cannot resurrect router work after shutdown. A pre-reset probe cannot touch a later breaker generation. |
| C6 | **RBUD-01** (qualified in its own entry) | Decide first, under rule 5: historical Realtime debt and Foreground refunds. |

### Phase D: transport, sessions, NAT and RTC (38)

| Slice | Findings | Proof |
|---|---|---|
| D1 | **NAT-01/02/03/04/13/14** (port mapping) | Renewal keeps the external port and WAN IP. Automatic mapping uses the bound port and the listening interface's address. A sub-second NAT-PMP TTL is not a delete. A shortened granted lease is honoured. |
| D2 | **NAT-05/06/07** (relay) | TCP fallback re-proves registration for its endpoint. Switching to TCP keeps UDP joiners' channels. Stopping the accept loop stops accepted tunnels. |
| D3 | **NAT-09/10/11** (punching and probes) | An old punch timeout spares a newer observer. The train budget covers the sender. Reflex probes keep the named peer. |
| D4 | **NHS-04/05/06, PART-02/03** | Old routed cleanup spares a successor's pending state. Publication cannot repopulate sessions after shutdown. Default builds retire displaced-session receive. Late old-session heartbeats cannot replace a new incarnation. RTC close clears detector records. |
| D5 | **PART-06/07/08** | Zero tracked peers leave mass-failure mode. Recovery queue entries drain. Empty alternate updates clear obsolete reroutes. |
| D6 | **NRTC-01/02/03/04/05** | A failed enqueue leaves no unowned reservation. Completed bootstraps drop sender state. Native responders register the early inbox before publishing the Answer. The busy gate ignores control streams. Offers wait for a correlation slot. |
| D7 | **LEAF-03/04/05/06/07/08** | The incumbent dialog keeps candidates for a pending replacement. The last follower's Detach releases memberships. Follower close runs scheduled stream closes. Callbacks are released on close. A cancelled probe closes RTC and detaches. Cancelled IndexedDB awaits release their handlers. Browser witnesses where the code is wasm-only, pinned in the `wasm_*` rosters with their floors raised. |
| D8 | **LBAT-02/03, RENV-01, WIRE-13, SEL-01/02/03** | Batched IPv6 ingress decodes IPv6. A later send-chunk error keeps the accepted prefix. Routed batching counts envelope bytes. Empty-queue cleanup keeps configured weights. Proximity uses graph ids. A lost better path stops being authoritative. Dedup expiry keeps live topology. |

### Phase E: channels, discovery, sensing, placement and blobs (27)

| Slice | Findings | Proof |
|---|---|---|
| E1 | **CHAN-01/02, CLINK-02** | Concurrent roster updates keep both indexes consistent. Expiry cleanup spares a newly accepted replacement. A supervisor subscribe cannot win after an acknowledged leave. |
| E2 | **DISC-01/02/03/04** | Announcements are measured against the real packet limit. Context-length and modality filters apply. An expired announcement's version high-water goes. Dedup resets with a replacement session. |
| E3 | **SENSE-01/02/03/04/05** | An expired relay cannot promote a provisional beat. Counter eviction cannot poison equivocation detection. Rendezvous replacement does not renew abandoned consumers. Deregistration reaches the leader's rows. A short-lived consumer does not truncate shared demand. Run against the sensing CI floors. |
| E4 | **PLMT-01/03/04/05/06/07** | Greedy has no ownership cycle. Evicting one channel keeps an origin another holds. Each colocation declaration gets its own answer. The proximity RTT bound applies. Resync counts a pending append once. Disabling greedy balances blob-reference counts (PLMT-07 is qualified: decide first). |
| E5 | **BLOB-02/03/07/08/11** | Cancelled chunk fetches release pending transfers. Directory fetch cleans staging before detaching workers. Refcount replacement and shadow-set mutation are ordered. Cancelled heat publication unpins its markers. A manifest's advertised size is not preallocated before it is verified. |
| E6 | **SCODE-01/02/03/04** | Tool dependency encoding round-trips commas. Scalar hardware filters agree with the projection. Vendor fast filtering accepts codec-equivalent advertisements. The Python schema regex refuses a final newline, as Rust does. Cross-language fixtures where they exist. |

### Phase F: compute, scheduler, MeshOS, groups and aggregator (31)

| Slice | Findings | Proof |
|---|---|---|
| F1 ✅ | **GANG-04/05/06/07/08** (landed 2026-12-13, branch `gang-claim-guard`) | [`GANG_CLAIM_GUARD_PLAN.md`](GANG_CLAIM_GUARD_PLAN.md): G2 (GANG-04/05), G3 (GANG-08), G4 (GANG-06) and G5 (GANG-07). The same plan takes the qualified GANG-10 (G5–G7), so it leaves Phase Q. |
| F2 | **GANG-11** | Process errors reach the lifecycle observer (GANG-11 also needs a decision on which errors are terminal). |
| F3 | **MOS-02/04/05/06/11** | Clean shutdown delivers accepted deferred actions. Suppression commits after delivery. The SDK dispatcher passes backpressure transitions. The maintenance deadline is enforced. Failure sequence allocation and publication are ordered. |
| F4 | **MOS-07/08/09/10** | Reconciliation keeps maintenance draining. A rejected transition leaves the public mirror alone. An empty fallback name is not another daemon. Deferred actions are revalidated against changed intent. |
| F5 | **AGG-01/02/03/06/07/11** | A partial delivery is retried. A later error keeps earlier query-state updates. Exported summary targets reach authorization. History eviction keeps the current value. Audience validation respects rule order. On-demand ticks do not hide a stalled publisher. |
| F6 | **AGG-04/05, AGDA-01/02/03/04** | Scale validates and mutates the same incarnation. Drain waits for admitted spawns. Partial boot failure stops the groups it started. Empty fold lists and duplicate kinds or names are refused at load. |
| F7 | **CGRP-09/10, ING-02/03** | Replacement prefers spare nodes over co-location. Scale-down tears down the subscription ledger. Scale-down waits out the underutilization delay. Dispatch feeds flush-latency metrics. |

### Phase G: MCP, MeshDB, typegen and tooling (38)

| Slice | Findings | Proof |
|---|---|---|
| G1 | **MCP-02/03/04/05/07, MSRV-01** | Cancelled publication withdraws its contributions. Withdrawal terminates a hung child. A cancelled partial write cannot corrupt framing. Abandoned requests drop their entries. Requests after stdout closure fail. List-change notifications follow the promoted catalog. `--features fixture` for the MCP tests. |
| G2 | **MCP-06, TSDK-02/03/04/05** | Integral JSON numbers pass integer schemas. Axis predicates read every value. Numeric predicates refuse JavaScript-only syntax. Semver keeps u64 precision. Empty typed-axis values are schema errors. |
| G3 | **MDB-04/05/06** (query semantics) | Outer joins keep preserved missing-key rows. JSON nulls do not match as join keys. Payload fields cannot shadow intrinsic filter fields. |
| G4 | **MDB-07/08/09/10** (cache and memory) | Cache hits honour the caller's freshness. Evicted values release their rows. Cache bypass reaches remote execution. Exact aggregates have a working-memory budget. |
| G5 | **TG-01..09** (generated code) | Each generator defect gets a schema fixture whose generated TypeScript or Python compiles, imports and round-trips. |
| G6 | **TG-10..14, TG-16/17/18** (schema handling and the breaking-change gate) | Refs, `allOf` roots, non-object roots, enum and const values and sibling constraints are handled. Removing a tool, changing additional properties and narrowing nullability all trip the gate. |
| G7 | **CINF-02, TLS-01/05** | `--no-color` reaches tracing. ACME domain extraction drops the port. Cancelled ACME startup returns an owner for its listeners. |

### Phase H: browser stores, netcode and worlds (18)

Each fix is TypeScript in `browser-ts`, recorded in its CHANGELOG, with a vitest witness.

| Slice | Findings | Proof |
|---|---|---|
| H1 | **STORE-03/07/12/13/14** | One dead recipient does not abort fanout. Capacity-refused actions are not sent. Reply streams end with the last peer. Host shutdown closes its core. A failed send marks the replica stale. |
| H2 | **STORE-05/06/08/09** | Handle-less join ignores a sibling's terminal notice. Remote input sends coalesce as promised. Reconnect starts a fresh retry ladder. Wrapped handlers' thenables reach the transaction guard. |
| H3 | **NC-02/04/06/07/08** | Interest versions survive player lifetimes. Prediction ends with authoritative removal. Late players get NPC baseline state. Ready waits see new connections. float32 overflow takes the writer's fallback. |
| H4 | **WORLD-02/06/08, LOBBY-02** | Colocated regions get a local handoff carrier. Ready subscriptions react to terminal replica status. Ghost expiry does not depend on the receiver's sends. Concurrent lobby close shares the teardown barrier. |

### Phase I: causality and continuity (7, design first)

**CONT-01/02/03, STATE-02/04, PART-04/05.** These seven disagree about what the causal history of an event or snapshot is: transitive dependencies dropped on delivery, cone merges losing same-origin history, "exact" concurrency ignoring sequences, snapshots erasing observed dependencies, horizon bytes left out of equality, and valid pruning read as divergence. Fixing them one at a time risks seven local definitions. A short design note comes first: one statement of causal history, of what a snapshot must preserve, and of the equality reconciliation uses. The slices then follow it. CONT-01 is qualified and is decided in that note.

### Lows (15), riding along

| Low | Phase |
|---|---|
| STATE-05, CONT-05/06/07 | I |
| MCP-09 | G1 |
| GANG-12, GANG-13 (GANG-13 needs a decision: does a deadline bound a successful acquisition?) | F2 |
| CHAN-03, CLINK-01 | E1 |
| BLOB-12 | E5 |
| CTX-10 | B1 |
| GOFFI-04 | C5 |
| STORE-10/11/15 | H1/H2 |

### Phase Q: the qualified entries (92)

The audit marked these qualified, potential, a known limitation or unconfirmed. GANG-10, the 93rd, is in the guard plan. Usually that means the behaviour is confirmed but the intent is not, or the trigger needs an unsupported or unusual setup. Each gets one of three outcomes, recorded in the audit:

- **Confirmed.** It becomes a finding in its area's phase, with the same rules.
- **Contract.** The behaviour is intended. Document it where a caller will read it (rustdoc, the SDK docs), and add a test that pins it if none exists.
- **Closed.** Not reachable through a supported path. Record why.

They are triaged by area, in the same order as the phases, so a confirmed one can join its phase's PR. By prefix: STORE 7, CTX 5, A2A 5, WORLD 4, SUBP 4, SENSE/REPL/POL/PAY/PART/NC/MOS/CGRP 3 each, and 1–2 each across 32 more. The triage is reading, not coding.

## Risks

- **The list goes stale.** Other work lands while this runs. Rule 1 and the M0 script contain it: each phase starts from a fresh re-check.
- **Behaviour changes pile up.** Many of these turn a silent outcome into an error: a setting is now rejected, a later error now carries the accepted prefix, a missing value is now reported as an error. Each is listed for the release notes. Where a public error type gains a variant, the binding error mappings change in the same commit; an enum that is not `#[non_exhaustive]` breaks the bindings' exhaustive matches otherwise, as `#1505` did.
- **Service-backed and browser witnesses do not run on every workstation.** B4 needs Redis and JetStream; D7 and H need a browser or vitest. CI is their gate, and each such slice says so in its round.
- **CI floors.** New witnesses in floored suites (routing, org, sensing, `wasm_*`, leaf native) raise the floor in the same commit, or the gate stays vacuous.

## Not in scope

- The four open Highs: SUBP-05/09, NHS-02, ANCHOR-01 and REPL-07 R7d.
- Findings from audits other than 2026-11-14.
- Release notes, which are owed separately for everything since 0.47.
