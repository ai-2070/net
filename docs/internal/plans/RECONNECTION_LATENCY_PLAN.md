# Reconnection to capability-ready, at the physical floor

## Status

**In progress** (2026-12-17, revision 2). No target release assigned. Branch
`zero-drop-reconnection`. Slices 0–7 are done (5, 6 and 7 in part); slice 0's
section has the measured baseline.

- **Revision 2 (2026-12-17):** the owner set the goal. "Reconnected" means *the
  node's capabilities are advertised and can be executed by its peers*, and the
  time to get there is to be cut as far as physics allows.
- **Revision 1 (same day):** shortened timers (detection, probe round, backoff).
  It is replaced because every timer it kept was still above the floor. It also
  missed the costliest gaps: calls hanging on a stale session, capabilities not
  returning after a recovery, and the subscribe round trips on the first call.

The numbers in "The gap" come from reading the code (two traces, 2026-12-17).
Slice 0's measurements, at timers scaled 1/50, are in its section. They confirm
the gaps and add two the reading missed.

## What "reconnected" means, and where the floor is

Take a node B and a peer X. B is **reconnected at X** when two things hold: X's
capability view holds B's current set, and a call from X to a capability B
serves executes at B. `T_ready(X)` counts from one of these events:

- **crash:** B's process is running and can send. Process startup is measured,
  but not in scope.
- **network drop:** the path is usable again.
- **NAT rebind:** B sends its first packet from the new address.

Notation: `d` is the one-way delay from B to X along the path, `R` the round
trip, and `c` the crypto cost (X25519 per handshake, Ed25519 per signature, well
under 1 ms). The floors are:

- **Restart.** B and X need a new forward-secret session, which costs one Noise
  handshake. Only B knows it restarted, so B has to start that handshake.
  - X can treat B as ready when B's msg1 arrives: `t0 + d + c`.
  - X's call can travel right behind msg2 and execute at B at `t0 + R + c`.
  - The only way to be faster is to keep using keys that may be stale.
- **Drop.** Sessions and state survive the outage, so the floor is the first
  packet across the restored path: `restore + d`.
  - A local interface coming back is noticed at once.
  - Noticing a *remote* restoration takes a packet crossing it. So this floor
    also depends on how often a silent peer is probed, which trades bandwidth
    for latency (decision 3).
- **NAT rebind.** The NAT gives B no signal, so X learns the new mapping only
  from B's next packet. That is bounded by B's keep-alive cadence. Accepting the
  new address then adds `d`, and validating the new path first adds `R`.
- **First contact.** Peers that never had a session with B are not reconnecting.
  They keep today's lazy handshake.

## The gap

Default config. Paths are under `net/crates/net/`, and `mesh.rs` means
`src/adapter/net/mesh.rs`.

### Already at the floor

- **Capabilities move fast once a session exists.**
  - When a session is installed, `connect` and `accept` await
    `push_local_announcement`. That sends B's whole current capability-parts
    era with no timer: the first 16 parts unpaced, `EMIT_CHUNK`/`EMIT_PAUSE`
    after that, in `capability_parts.rs`.
  - Each hop verifies a part and forwards it cut-through
    (`forward_announcement_frame`), and a verified forwarded part installs a
    route to its origin.
  - `find_service_nodes` reads the fold directly, with no TTL cache
    (`mesh_rpc.rs`).
  - A parts era is `max(prev+1, now_ms)` (`wire/src/cap_part/emit.rs`), so a
    restarted process supersedes its old era without persisting anything. The
    fold installs the new union at the next generation.
- **A drop shorter than the 90 s Failed verdict loses nothing.** The session,
  pins and capability entries all survive, so calls made after the path comes
  back go straight through.

### Above the floor, costliest first

1. **Calls on a stale session hang until their deadline.** After B restarts, X
   still holds the old session.
   - B can't decrypt frames on it: direct dispatch finds no session for them and
     drops them (`dispatch_packet`). B sends no reset.
   - Only a new handshake retires the old session. In-flight calls then fail
     within 100 ms (`mesh_rpc.rs`).
   - The call path never opens a session. `ensure_session` has exactly one
     caller, the SDK wrapper, and even it reports the stale session as
     `Existing` until 30 s of silence.
   - So a call waits out its full deadline: 300 s for an org call
     (`DEFAULT_LIFETIME_MS`, `sdk/src/org/call.rs`). A raw call has no deadline
     at all, so it can wait until the 15-min dead-peer eviction.
2. **Nothing redials.** No core, SDK or binding code re-establishes a session.
   The only supervisor is the CLI's `spawn_joined_link`, which waits for 30 s of
   silence and backs off from 1 s to 30 s.
   - A restarted B has no record of its previous peers: nothing is persisted.
   - B gets routes only as its neighbours replay their caches to it.
3. **Capabilities don't come back after a same-session recovery.**
   - When a peer is marked Failed (90 s), each neighbour drops B's TOFU pin, its
     index entries, roster and reply subscriptions (the `on_failure` closure in
     `MeshNode::new`).
   - `on_recovery` restores only the route, and B pushes its announcements only
     on a new session.
   - So B's capabilities return only with its next keep-alive part, up to
     `capability_reannounce_interval` = 150 s later. Until then org calls fail
     with `ProviderNotDirect`.
4. **The rotation gate holds up B's redial.** X sees B's msg1 as unproven and
   runs the NHS-02 probe round (`SESSION_PROBE_WINDOW`, 1.5 s). An older peer
   refuses B outright for 15 s. Each failed attempt costs about 15 s (3 attempts
   × 5 s).
5. **The first call after a reconnect costs about 2 RTT + 8 ms extra.**
   - B answers X directly only once it has pinned X. A pin comes from X's hop-0
     announcement, an identity proof (a 4-message exchange,
     `identity/proof.rs`), or subnet admission.
   - A routed reconnect pushes no announcement, except across a blind relay.
   - So the first call goes: subscribe → `Unauthorized` → corrective
     announcement → retry after `REPLY_SUBSCRIBE_BACKOFF`.
6. **Capabilities registered after the first broadcast wait up to 10 s.**
   - `min_announce_interval` holds any change inside the window until the window
     ends (the gate in `announce_capabilities`). `announce_debounce` adds
     another 100 ms.
   - A new process's first broadcast goes out at once, even if it reaches no
     peers, and that starts the 10 s window.
   - Newly attached peers are not delayed: the session push skips the gate.
7. **X can call B before B serves.** X still holds B's previous-life entries. A
   call to a capability B hasn't re-registered yet gets a terminal `NotFound`.
8. **Restoration and rebinds are noticed late.**
   - Restoration is noticed only on the 5 s heartbeat tick.
   - A NAT rebind leaves the link one-way: a peer's address moves only when a
     re-handshake installs it (`install_peer_locked`).
9. **The legacy announcement path (0x0C00) loses restarts for 300–660 s.** This
   path is used when parts are off or the peer is older.
   - `capability_version` restarts at 0, and receivers reject any version at or
     below the one they hold (`fold/mod.rs`, `capability_bridge.rs`).
   - So a restart is invisible until the old entry expires.
10. **A lost session push costs at least 250 ms** (`REPLAY_SETTLE`). A multi-part
    era adds 500 ms of repair quiet time, and the rebuild window is 50 ms.
11. **A restarted hub that many peers redial at once is throttled** to 256
    handshakes/s across all sources (`HandshakePacer::DEFAULT_AGGREGATE_BURST`,
    `src/adapter/net/mod.rs`).

### Existing pieces to build on

- **A persisted, monotonic boot counter.** `next_incarnation` handles the boot
  side, and `IncarnationSeqGate` refuses regressions and equivocation on the
  observer side (`behavior/sensing/incarnation.rs`). Today only sensing uses it.
- **A forward-compatible handshake payload.** "Bytes past what this version
  reads are ignored" (`handshake_payload.rs`).
- **Fast failure of in-flight calls** when a session is retired by rotation.
- **The NHS-02 session probe** (`0x0A03`): only the holder of a session can
  answer it.
- **Test harnesses:** the chaos helpers in `tests/common` and the natsim netns
  matrix.

## The design

The principle: no step waits on a timer. Each step is triggered by the event
that makes it possible and runs in parallel with the others. State that a
disruption did not invalidate is kept.

1. **B announces its restart in msg1.**
   - **What msg1 carries.** In the payload trailer, every msg1 B sends includes:
     - its persisted incarnation;
     - its capability root (era, plus a hash of its current parts);
     - an entity signature over the incarnation, B's ephemeral key, the
       responder's static key and the root.
   - **Why it is safe.**
     - The session keys derive from that ephemeral key, so the signature binds
       B's entity to this one session.
     - `IncarnationSeqGate` makes a replayed msg1 stale.
     - Only a *strictly newer* incarnation skips the probe. Several handshakes
       within one incarnation, such as a direct attempt followed by a relayed
       one, go through today's rotation rules.
   - **What the responder does.** When it holds an older-incarnation session
     for B, it:
     - replaces that session at once, with no probe and no 15 s refusal;
     - retires the old session, so in-flight calls fail at once with a typed
       `PeerRestarted` error;
     - pins B;
     - marks B's cached parts current if the root matches, and otherwise fetches
       only the difference with `Want`.
   - X's view of B is then ready at `t0 + d`.
2. **B redials every previous peer at once, and survivors redial B when they
   can't be reached.**
   - **The persisted peer set.** B keeps a small record per peer: node id, Noise
     key, last direct address, last relay hop and last-active time.
   - **The fan-out.** As soon as B can serve, it sends msg1 to all of those peers
     in parallel: neighbours first, and through the last relay hop where there
     was no direct path.
   - **The survivor side.** Some survivors B can't reach: B lost its state, or it
     can't dial them. These need a cue that B is back, and a part from a newer
     B era arriving through a third party is that cue.
     - The survivor probes its old session (`0x0A03`). Only the old session's
       holder can answer, and a restarted B can't.
     - If nothing answers within an RTT-scaled window, it redials.
     - The cost is `d + R + R`, with no new wire field.
   - **Where it lives.** A core keep-attached set drives these redials, with
     jittered backoff starting at the RTT and capped low. The SDK API comes
     first and the bindings forward to it (AGENTS.md "New binding surface lands
     in `net-mesh-sdk` first"). The CLI's attach step moves onto it.
3. **The session is born authenticated.**
   - X sends its identity proof in the first transport packet right behind msg2:
     an entity signature over the full handshake binding. B therefore pins X
     before X's call arrives in the same flight.
   - This removes the subscribe round trips and the corrective announcement
     (gap 5).
   - A direct reconnect does the same in the other direction.
   - The 4-message identity proof stays as the fallback for older peers.
4. **B never advertises what it can't serve, and a restart can't produce
   `NotFound`.**
   - B sends its restart proof only after its handlers are registered. The dial
     waits for the application to be ready: the first announcement after
     `start`, or an explicit readiness call.
   - A call for a capability that is still in X's stale view but not yet
     re-registered gets a retryable error instead of a terminal `NotFound`.
   - Later registrations go out as a single diff part at once. To allow that,
     `min_announce_interval` becomes a token bucket that permits a burst and
     limits only sustained churn.
5. **A recovery restores what the failure removed, and restorations are noticed
   sooner.**
   - When a Failed peer recovers on the same session, each side pushes its
     announcements to the other from `on_recovery`, using
     `push_local_announcement` and `spawn_relay_replay`. That re-pins and
     re-indexes the peer at `restore + d`.
   - A silent peer is probed with backoff from its RTT up to a cap (decision 3),
     instead of waiting for the 5 s tick.
   - An OS network-change event sends an immediate burst of heartbeats.
6. **A NAT rebind follows the authenticated packet.** An AEAD-verified packet
   from a new source address, with a fresh counter, moves the peer's send
   address (WireGuard's rule). QUIC-style path validation runs alongside, with
   an amplification limit until it completes (decision 4).
7. **Legacy announcements survive a restart.** `capability_version` is seeded
   from wall-clock milliseconds, the same way the parts era is. The 0x0C00 path
   then supersedes the old entry too, for as long as older peers remain.

### Alternatives considered

- **Persist session keys across a crash, so no handshake is needed.** Rejected.
  AEAD nonce counters and replay windows would have to survive a crash safely,
  and a single reused nonce breaks the session's confidentiality. The handshake
  costs 1 RTT, and the restart proof overlaps readiness with it.
- **0-RTT calls (the call payload inside msg1).** Rejected. The msg1 payload has
  no forward secrecy and can be replayed, and a replayed call executes twice.
  The restart proof is idempotent and gated by incarnation; calls are neither.
- **Shorter timers only (revision 1).** Rejected as the goal. It leaves gaps 1,
  3, 5 and 7 untouched, and every timer stays above the floor.
- **Suspend capability entries on Failed instead of deleting them.** Rejected
  for now. The failure teardown is fenced, security-reviewed code (PART-01).
  Re-pushing on recovery reaches the same floor without touching it.
- **Scale the probe round to the RTT.** Kept only as the fallback for older
  peers. The restart proof removes the round for current ones.

### Decisions to make

1. **The restart proof is a wire change.** It adds the handshake payload trailer
   and a peer flag; older peers ignore the trailer.
   - It needs a security review of the rotation gate (the NHS-02/03
     invariants), cross-language fixtures for the payload, and a persisted
     incarnation on every node. Today only sensing persists one. A node without
     a store falls back to today's probe.
   - Recommendation: **do it.** Nothing else reaches `t0 + d`.
2. **Persist the peer set.** It holds node ids, public keys and addresses only.
   Recommendation: **yes, on by default with an opt-out**, stored next to the
   identity and authority state.
3. **The probe cap for silent peers.** A restoration is noticed within the cap
   plus `d`, at the cost of one small packet per cap per silent peer.
   Recommendation: **1 s by default**, configurable, and only for peers silent
   for less than the eviction age.
4. **Authenticated roaming.** Recommendation: **do it, with path validation.**
   Finding B5 was about echoing a reflex address, a different surface, but the
   review should cover both.
5. **Calls retired by a restart.** A call sent on the stale session after B
   crashed never executed, because B couldn't decrypt it. But X can't tell which
   calls B executed before crashing.
   - Recommendation: **a typed, retryable `PeerRestarted` error, with automatic
     retry only for calls marked idempotent.**
   - Exactly-once delivery stays a separate design.

## The slices

### Slice 0: measure against the floor — done (2026-12-17)

`tests/reconnect_latency.rs`, pinned in ci.yml next to
`failure_detector_matrix`.

- **Network setup.** Nodes never talk directly. Each link is an in-test UDP
  proxy (`Link`) with one socket facing each end and a fixed 10 ms one-way
  delay, so no production code changes.
  - **Restart:** the test shuts B down and builds a new process with the same
    entity and Noise key on a new port. The proxy is retargeted at it.
  - **NAT rebind:** the proxy rebinds the socket A sees B on, so A sees B's
    traffic from a new port and its sends to the old one are lost.
  - **Drop:** the proxy cuts the link.
- **Timers.** Every timer is its default divided by 50, so the ratios between
  gates match a deployment. The exception is the 1 s handshake attempt timeout.
- **Measuring a call.** The time to the first successful call comes from
  overlapping attempts, a new one every 20 ms. The resolution is 20 ms.
- **Proof:** each scenario asserts today's bound or today's failure. Later
  slices tighten each assertion toward the floor, which is 10 ms for the view
  and 20 ms for a call on one hop.

**Baseline**, from `cargo nextest run --no-capture --features fixtures --test
reconnect_latency` on the development box (Windows). Real-time equivalents (× 50)
are in brackets.

- `restart_and_redial`: call at 1.21 s, with the redial alone taking 1.15 s
  [about 60 s at defaults]. Floor: 20 ms.
- `restart_with_a_new_capability`: view at 3.05 s, the keep-alive [150 s].
  Floor: 10 ms after the session.
- `legacy_restart_with_a_new_capability`: view at 2.66 s, the keep-alive
  [150 s].
- `restart_without_a_redial`: never reconnects.
- `stale_end_to_end_session_hangs_until_the_deadline`: an 800 ms call hangs for
  815 ms, its whole deadline.
- `short_drop` (one `session_timeout`): call 95 ms after the heal. Floor:
  20 ms.
- `long_drop` (past the Failed verdict): **never recovers.**
- `nat_rebind`: never recovers.
- `late_registration`: view at 141 ms, inside the 200 ms window [10 s].
- Process startup (build plus start): 2–3 ms.

**What the measurements add to "The gap":**

1. **A long drop is permanent, not 150 s.** B's keep-alive parts do not
   restore the entries the Failed verdict removed. Thirty `session_timeout`s
   later the dead-peer sweep drops the session, and nothing redials. Gap 3 is
   therefore as costly as gap 1.
2. ~~**The redial's first handshake attempt fails outright.**~~ **Corrected in
   slice 2: this was a harness artifact.** The proxy forwarded datagrams from
   any source, and the shut-down process's socket still emitted one
   authenticated datagram. A therefore saw its old session "answer" the NHS-02
   probe round and correctly refused the new handshake. The proxy now accepts
   only each end's current address, and `restart()` cuts the link before the
   shutdown, which models a crash. The redial then takes the predicted probe
   round: 359 ms, of which 300 ms is the round.
3. **A short drop costs one heartbeat tick (95 ms against a 20 ms floor).** Not
   yet traced. Slice 6 checks the health filter in `call_service`.

**Not covered yet:** the 2-hop view; an older peer that doesn't answer probes,
which has no test hook for building one; and the natsim conntrack scenario.
Each later slice that needs one adds it.

**Two harness defects found while building the suite, both fixed in the test
itself:**
- On Windows, a send to a closed port surfaces as `WSAECONNRESET` on the next
  receive, which killed the proxy pump. The pump now skips those errors.
- A `Drop` on the proxy aborted its pumps, so a test that destructured its
  fixture with `..` silently cut its own link, and both nodes then correctly
  failed each other. The `Drop` is removed.

### Slice 1: cheap wins (no wire change) — done (2026-12-17)

Planned as design 5's re-push on recovery, design 4's token bucket, and design
7's version seed.

**Landed:**

- **A recovery restores the recovered peer's own capability state.** The
  failure path now calls `CapabilityParts::on_origin_failed` next to its
  `evict_node`. That keeps the origin's held entries (its own signed,
  unexpired claims), reports them removed to watchers, and forgets the
  origin's parts as seen.
  - `on_recovery` revives the held union (`revive_origin`), so the view is
    back at the parts plane's next tick.
  - `on_recovery` also resends this node's whole announcement to the
    recovered peer (`push_after_recovery`, which forgets the per-peer marks
    first).
  - Because the dedup was forgotten, that resent copy verifies again on the
    far side and re-pins this node there.
  - A verified direct part from a waiting origin also revives it, so it does
    not matter which side's recovery fires first.
  - This mirrors the existing rule that a recovery restores the route to the
    recovered peer itself. Downstream routes and other origins are untouched.
- **`MeshNodeConfig::announce_burst`** (default 4): an in-window announce goes
  out at once while a token remains, with one token refilling per
  `min_announce_interval`. The window still limits sustained churn. The RT-1
  coalescing witnesses in `capability_broadcast`, `capability_multihop` and
  `reflex_override` now set `with_announce_burst(0)`, because pure coalescing
  is what they witness. A new witness,
  `in_window_announces_within_the_burst_go_out_at_once`, pins the burst.

**Dropped: design 7, the legacy version seed.**
- `capability_version` also feeds sensing generations and the pingwave
  capability summary, so reseeding it reaches well beyond announcements.
- The measured legacy restart is not refused: its view arrives with the
  keep-alive, the same as the parts path. Slice 2's push on a routed reconnect
  covers both.

**Proof:**
- `long_drop`: the call 187 ms after the heal, with the pin back at the same
  moment. Before, it never recovered.
- `legacy_long_drop` (new): 172 ms, pin restored.
- What remains above the 20 ms floor is the wait for the first heartbeat after
  the heal (`heartbeat_interval`, 100 ms here), which slice 6 removes.
- `late_registration`: 28 ms, down from 141 ms. Its bound is now half the
  window.
- Unit witnesses:
  - `announce_burst_tests` (3) for the bucket;
  - `an_evicted_union_is_reinstalled_from_held_entries_on_revive` and
    `reviving_an_unknown_origin_does_nothing` for the entry store.
- Integration binaries run green: `reconnect_latency`, `capability_broadcast`,
  `capability_multihop`, `reflex_override`, `capability_exposure_revocation`,
  `capability_entry_parts`, `capability_org_parts`, `failure_detector_matrix`,
  `peer_death_clears_capability_index`, `peer_death_evicts_peer_map`,
  `integration_nrpc_service_discovery`, `cold_start_smoke` and
  `integration_tool_announce`.
- Not yet extended: org-scoped parts (`capability_parts_org`). Their failure
  path is unchanged, and the recovery push resends the org era too.

### Slice 2: redial — done (2026-12-17)

Design 2: the persisted peer set, the parallel fan-out, the survivor-side probe
and redial, the core keep-attached set, and the SDK API. One constraint shapes
it. A Noise NK handshake can be started only by the side that knows the other's
static key, so a restarted node can redial only the peers it originally dialed,
and peers that dialed it must redial it themselves. Both halves are therefore
needed.

**Landed** (`src/adapter/net/redial.rs`, a child module of `mesh`):

- **Dial recording.** Every session a node initiates (`connect`, and
  `connect_via` to a plain address) records the peer's node id, Noise key and
  the address dialed.
- **`MeshNodeConfig::peer_store`** (SDK: `MeshBuilder::peer_store`). When set,
  the recorded peers persist to a text file: one line per peer, public material
  only, replaced atomically on change. They are also kept attached. A node
  built on the same file redials all of them in parallel on its supervisor's
  first pass after `start`.
- **Keep-attached.** `MeshNode::keep_attached`, `keep_attached_via`,
  `release_attached` and `attached_peers`, mirrored on the SDK's `Mesh`. A
  supervisor pass runs every half heartbeat interval and wakes on cues. It
  checks each kept peer:
  - **Missing session:** dial.
  - **Suspect session:** probe it (NHS-02), and dial if nothing authenticated
    arrives within one probe window. A session is suspect when it is direct and
    has been silent for three heartbeat intervals, when the failure detector
    suspects or failed the peer, or when cued.
  - **The cue:** the capability-part path signals it when a kept peer's era
    advances. A replaced process starts a new era, which is how a survivor
    holding an idle routed session learns of a restart with no heartbeat to
    miss.
  - **Failed redials** back off from 100 ms, doubling to 5 s, with up to a
    quarter of jitter.
- **Push on a single-hop routed install.** A single-hop routed handshake (the
  relay is the destination: a remote attach, or a restarted node redialing its
  neighbour) is an adjacency, so it now pushes the announcement both ways, as
  `connect` and `accept` do:
  - the initiator pushes at once;
  - the responder pushes after the existing replay settle.

  Before, the far end learned the restarted node's capabilities only from its
  next keep-alive.
- **Not done here: moving the CLI's `spawn_joined_link` onto keep-attached.**
  Its loop also presents subnet credentials and renews leaves per session.
  The bindings come in slice 7.

**Proof** (`reconnect_latency`; floors are 10 ms for a view and 20 ms for a
call):
- `a_restarted_node_redials_its_peer_store` (new): session 357 ms after the
  restarted process starts, first call at 422 ms. Before, it never
  reconnected. The 300 ms of A's probe round left in it is slice 3's.
- `a_survivor_redials_a_restarted_peer_it_keeps_attached` (was
  `restart_without_a_redial`): 706 ms, against never. That is three silent
  heartbeats plus one probe window plus one handshake. A restarted peer that
  knows nothing of the survivor cannot tell it anything sooner.
- `a_stale_end_to_end_session_is_replaced_on_the_era_cue` (was
  `stale_end_to_end_session_hangs_until_the_deadline`): X's call through A
  succeeds 960 ms after the restarted B dials A. Before, every call hung to
  its deadline.
- `nothing_redials_a_peer_that_is_not_kept` (new): the old behaviour, for
  unkept peers.
- `restart_with_a_new_capability`: 3.06 s → 389 ms for the view.
  `legacy_restart_with_a_new_capability`: 2.68 s → 385 ms.
- Units in `redial::tests` (5): the backoff bounds, a store round trip, a
  damaged store line, kept versus recorded, and cues.

**Follow-up (2026-12-17), two retry defects found after the merge:**
- **A cue was forgotten after one redial.** For a session across a relay the era
  cue is the only sign of a dead peer. A redial that failed, or a cue that
  arrived while the peer was busy or backing off, left the dead session
  standing for good. A cue now names the session it doubts and counts until
  that session is replaced or answers a probe. Witness:
  `a_cued_session_is_redialed_until_it_is_replaced` (never → 962 ms after the
  heal).
- **The backoff was rounded up to the supervisor's tick** (half a heartbeat,
  2.5 s at defaults). The supervisor now sleeps until the earliest backoff
  ends. Witness: `a_failed_redial_is_retried_when_its_backoff_ends`
  (1.07 s → 158 ms).

**Follow-up (2026-12-17): a peer attached by a single-hop routed handshake
stopped being reachable through its neighbour after 3 × `session_timeout`**
(90 s at defaults). Every redial attaches this way.
- **Cause.** The neighbour installs an ordinary route for the peer, and nothing
  refreshed it. `refresh_authenticated_adjacency` touches only protected
  routes, and the peer's pingwaves are dropped because its address is not in
  `addr_to_node`. Calls between the two kept working, while traffic relayed to
  the peer was dropped at the route lookup.
- **Fix.** `RoutingTable::refresh_ordinary_neighbour`: an authenticated frame
  that arrives without a routing header, from the address the route sends to,
  renews the route. Heartbeats count, since an idle neighbour sends nothing
  else.
- **For the security review.** Only freshness moves. The route gains no
  identity, protected forwarding still cannot resolve it, and a withdrawn,
  failed or deactivated route is never brought back.
- **Witness.** `a_peer_attached_by_a_routed_handshake_stays_relayable`, idle for
  twice the route age (never → served), and two unit witnesses in `route.rs`.

### Slice 3: restart proof — done (2026-12-17)

Design 1. The incarnation, the proof, and replacement on a strictly newer
incarnation, all behind a forward-compatible trailer.

**Landed:**

- **Wire** (`handshake_payload.rs`). A routed msg1 may carry, after any
  incumbency proof, `entity (32) ‖ incarnation (u64 LE) ‖ signature (64)`,
  announced by a new flag bit, `FLAG_RESTART` (0x04).
  - The signature covers `restart_proof_message`: a domain tag, the
    responder's Noise static public key, the initiator's node id and the
    incarnation.
  - A receiver that predates the field ignores both the bit and the bytes.
    The incumbency proof still decodes at its old offset, which a witness
    pins.
  - The proof cannot sign the initiator's ephemeral key: snow generates it
    inside the same `write_message` call that encrypts the payload.
    Binding to the responder's key makes a proof worthless toward any other
    node, and the strictly-newer rule makes a replay toward the same one
    worthless.
- **Responder** (`install_routed_msg1`). A proof counts as a restart only when
  all of these hold:
  - the entity derives the msg1's node id;
  - the signature verifies for this responder;
  - `RestartGate::is_newer` holds. That means a strictly higher incarnation
    than the one last accepted from the same entity, or, with none on
    record, an entity equal to the one pinned for the node id.

  `routed_rotation_outcome` then takes a new `restarted` input and accepts at
  once: no probe round and no silence window. Busy state on the old session
  belongs to the dead process. The replay guard (`DropReplay`) still comes
  first. Every install records the accepted incarnation.
- **Initiator.** Every routed msg1 carries a proof when the node has a boot
  incarnation. That is `MeshNodeConfig::sensing_incarnation` when the caller
  supplies one (the persisted monotonic counter of the sensing plane, plan
  §4.6), else `<peer store>.incarnation`. The latter is a counter loaded,
  incremented and durably stored before use, through the sensing plane's
  `next_incarnation`. A node with neither sends no proof and is handled as
  before.

**Proof:**
- `restart_and_redial`: dial 359 ms → 46 ms, against a 20 ms round trip;
  first call 424 ms → 108 ms. What remains above the floor in the call is the
  first call's subscribe round trips, which is slice 4's work.
- `a_restarted_node_redials_its_peer_store`: session 357 ms → 32 ms, call
  422 ms → 118 ms. The proof here comes from the store-kept incarnation.
- `restart_with_a_new_capability`: view 389 ms → 90 ms.
  `legacy_restart_with_a_new_capability`: 385 ms → 129 ms.
- `a_repeated_incarnation_falls_back_to_the_probe_round` (new): a process
  claiming the incarnation already accepted gets no fast path. Its dial takes
  the probe round (377 ms) and still succeeds.
- Units:
  - `routed_rotation_outcome_accepts_a_restarted_incarnation_at_once`, which
    also covers replay before proof;
  - four codec witnesses in `handshake_payload`;
  - `the_restart_gate_wants_a_strictly_newer_incarnation_of_the_same_entity`;
  - `without_a_record_the_restart_gate_wants_the_pinned_entity`;
  - `the_boot_incarnation_rises_by_one_per_boot`.
- The existing NHS-02 and `routed_rotation_outcome_*` units pass unchanged
  apart from the added argument.

**Open for the security review** (decision 1 asked for one):
- **No record and no pin.** The restart gate trusts the entity pinned for the
  node id. With neither, a proof is ignored: a slower path, never a wrong one.
- **Rolled-back incarnation.** A persisted incarnation that goes backwards
  (restored backup, cloned identity) falls back to the probe round on every
  peer that recorded the newer one. That is the same containment the sensing
  gate relies on.
- **Gate bound.** The gate keeps at most 4,096 node ids. Past that, entries
  without a session go first.

### Slice 4: born-authenticated sessions — done (2026-12-17)

Design 3: each side pins the other's entity the moment the session is
installed, plus an event-driven push to a peer that attached through a
single-hop routed handshake.

**Landed:**

- **The msg2 identity** (`handshake_payload::Msg2Identity`, flag
  `FLAG_IDENTITY`). The responder signs its entity over the initiator's
  ephemeral key and its own node id.
  - The ephemeral key is unique to the handshake and the session keys derive
    from it, so the signature binds the entity to this one session.
  - The initiator verifies it against its own msg1 ephemeral, checks that the
    entity derives the node id it dialed, and pins it
    (`pin_announced_entity`) before `connect_via` returns.
  - An initiator that predates it reads only the flags byte. A cut-short
    identity reads as none, so the session stands and only the early pin is
    lost.
- **The responder pins the initiator** from the restart proof in the msg1
  that created the session (slice 3), since it is already verified.
- **The owed push.** A responder's push to a single-hop routed initiator is
  now paid on the initiator's first authenticated packet on the new session
  (`FirstInboundPush`, checked through one atomic load per packet). The
  250 ms settle remains as the fallback for an initiator that sends nothing.

  The push and the replay used to wait out that fixed settle, so they could
  not overtake the initiator's install of its end.

**Proof:**
- `a_routed_session_is_born_with_both_pins` (new). Neither node ever
  announces. The initiator holds the responder's pin when `connect_via`
  returns, and the responder holds the initiator's 0 ms later. Before, neither
  had a pin until an announcement or an identity-proof exchange.
- `a_restarted_node_sees_its_neighbours_capabilities_at_once` (new): the
  restarted node calls its neighbour's capability 187 ms after it dials.
  Under the settle the push alone waited 250 ms.
- Units:
  - `a_msg2_round_trips_its_identity_and_stays_readable_by_old_initiators`;
  - `the_msg2_identity_binds_the_ephemeral_and_the_node`;
  - `a_first_inbound_push_is_claimed_once_for_its_session`.

**Measured, and not closed here.** A first call after a reconnect still costs
one round trip more than a warm call.
- The rotation clears the caller's reply subscription with the old session
  (`reply_cache.on_session_replaced`), and the first call re-subscribes before
  it sends its request.
- On this harness a warm call is one round trip (31 ms, the proxy's 10 ms
  sleeps rounding up on Windows timers).
- `restart_and_redial`'s first call lands about 2.5 round trips after the
  dial.
- Sending the subscribe and the request back to back, which a pinned callee
  answers without the subscription, is an nRPC change. It is listed under
  "Not in scope" as a follow-up.

### Slice 5: serve readiness — done in part (2026-12-17)

Design 4: B never advertises what it can't serve, and a restart can't produce
`NotFound`.

**Landed: readiness by ordering, documented and witnessed.**
- The peer-store redial runs on `start`, and every new session carries what
  is registered at that moment.
- A node that registers its handlers before `start` therefore advertises a
  complete set from its first packet.
- `MeshNodeConfig::peer_store` and the SDK's `MeshBuilder::peer_store` now
  say so.

**Proof:**
- `handlers_registered_before_start_leave_no_not_found_window` (new). A
  caller hammers the service across the restart: 22 successes, 0 `NotFound`
  answers.
- The design's token bucket for registrations after start landed in slice 1
  (`announce_burst`).

**Deferred: a retryable "not serving yet" answer** for a call that races a
restart whose application registers its handlers after `start`.
- It needs a new `RpcStatus` code, which is a wire value mirrored in every
  binding's error classifier (`error_kind_mirror`, the cross-language
  fixtures).
- It belongs with slice 7's binding work, or in its own change. Until then,
  the ordering above closes the window for applications that follow it.

### Slice 6: drops and rebinds — done in part (2026-12-17)

Design 6: follow a NAT rebind. It landed through the redial machinery rather
than by moving a session's address in place, and the probing and OS-event
pieces of design 5 are deferred.

**Landed: rebind by re-handshake.**
- **The cue.** An authenticated packet arrives on a session that sends
  straight to its peer (no routing header), from a source other than the
  address this node sends to. That means the peer's mapping moved and this
  node's sends are being lost. The dispatch path found the session by id, so
  it knows which peer it is. After the packet authenticates (heartbeat or
  data), it cues the redial supervisor (`Redial::cue_moved`).
- **The redial.** A kept peer is redialed at the observed source at once.
  The routed handshake completes only if the peer holding its Noise key
  answers at that address, so a forged source cannot redirect the session.
  That is the path validation decision 4 asked for, with no new mechanism.
  On success the dial record moves to the new address.
- **Not followed: unkept peers.** Only a node holding the peer's Noise key
  can redial it.

**Proof:**
- `a_kept_peers_nat_rebind_is_followed` (new, replaces `nat_rebind`):
  recovered at 1.25 s, where before it never recovered.
- The trace shows where that time goes. B's C3 busy gate defers the rotation
  while its session with A is live and holds unacked data from just before
  the rebind. A's first attempt then retries only after its 1 s handshake
  timeout (5 s at defaults).
- The redial itself is one round trip. Attempt timeouts scaled to the round
  trip, an item in the design's re-handshake section that has not landed yet,
  would remove the timeout term.
- `an_unkept_peers_nat_rebind_is_not_repaired` (new) pins the boundary.
- Unit: `a_moved_cue_queues_only_kept_peers_at_a_new_address`.

**Landed (2026-12-17): backed-off packets ride a fresh send.**
- **The finding.** A short drop's first call landed 96 ms after the heal,
  against a 31 ms floor. A trace found head-of-line blocking on the reliable
  nRPC streams.
  - **What was ruled out.** These were measured every 10 ms through the
    outage, and none of them is the cause: the failure detector stayed
    `Healthy`, the proximity entry stayed available, and the candidates and
    the session did not change.
  - **The cause.** Reliable packets in flight at the cut lost their timeout
    resends to the outage too, and the doubling backoff pushed the next one
    past the heal.
  - **Why it cost so much.** Each stream's gap then closed only after a NACK
    round trip, request stream first, then reply stream.
  - **Confirmation:** with the link quiet before the cut, the first call
    took the floor.
- **The fix** (`ReliabilityMode::take_backed_off`,
  `NetSession::take_backed_off_resends`, `MeshNode::resend_backed_off` on the
  publish path). When a fresh packet goes out on a reliable stream, the
  stream's unacked packets that are already in timeout backoff are rebuilt
  with fresh counters and sent with it.
  - Their backoff clock restarts.
  - Their attempt count is kept, so they never yield an RTT sample (Karn).
  - This happens at most once per RTO, so a busy stream cannot turn it into a
    resend storm.

**Proof:**
- `short_drop`: 96 ms → 31 ms, the warm-call floor on this harness. Its bound
  is now 75 ms.
- `long_drop`: 187 ms → 125 ms.
- Wire unit: `backed_off_packets_ride_a_fresh_send_once_per_rto`.
- All 366 wire tests, 6736 unit tests and 1434 integration tests pass.

**Deferred:**
- Probing silent peers at a capped backoff, and reacting to OS
  network-change events, so a heal is noticed before the next heartbeat.
- ~~RTT-scaled handshake attempt timeouts.~~ Slice 8 resends within the attempt
  instead.

### Slice 7: bindings and docs — done in part (2026-12-17)

**Landed:**
- **Bindings.** The Node (`bindings/node`) and Python (`bindings/python`)
  mesh objects forward `keep_attached`, `keep_attached_via`,
  `release_attached` and `attached_peers`, and take a `peer_store` option.
  Node uses camelCase and BigInt ids. This mirrors the SDK surface from
  slice 2. Go and C have had the same since 2026-12-23
  (`net_mesh_keep_attached` and its siblings, `peer_store` in the config).
- **Docs.** TRANSPORT.md gains a "Reconnection" section: recovery revival,
  keep-attached redial, the peer store, the restart proof, born-authenticated
  sessions and the announce burst.

**Proof:** `cargo check` and `cargo clippy -D warnings` pass for `net-node`
and `net-python`. The binding test suites (vitest, pytest) were not run here,
because they need the napi and maturin builds.

**Deferred:**
- **The Go binding.** The C-ABI shim in an ffi crate, `net.h`, the Go wrapper
  and the `abi_stability_*` tests have to move together in one change.
- **`PeerRestarted` as a typed error (decision 5), and the retryable
  not-serving status (slice 5).** Both are wire or error-classifier changes
  mirrored in every binding.
- **SUBPROTOCOLS.md's handshake section.** The msg1 and msg2 trailers are
  documented in TRANSPORT.md and `handshake_payload.rs`.

### Slice 8: a lost handshake datagram costs a short resend — done (2026-12-17)

A routed attempt sent its msg1 once and then waited out `handshake_timeout`
(5 s at defaults). Losing the msg2 cost the same: the responder had installed
the session, so the rotation gate dropped the next copy as a replay, or probed
the half-open session for a fresh msg1.

**Landed. No wire change:**
- **Initiator** (`try_connect_via_once`). It resends the same msg1, byte for
  byte, after 250 ms, then on a doubling wait of at most 1 s, inside the
  attempt. No round-trip estimate is needed: whichever reply arrives, however
  late, completes the handshake, so a wait shorter than the round trip costs a
  duplicate datagram each way and nothing else.
- **Responder** (`msg2_copies.rs`). It keeps each msg2 for 10 s and answers
  another copy of the same msg1 with it, before any Noise work.

**For the security review.** A copy never reaches the rotation gate, which is
unchanged.
- It creates no session and derives no keys.
- The msg2 goes to the address the first one went to, never to the copy's own.
- It is said at most 8 more times, and not once its session is replaced.
- At most 1,024 are held.

**Changed later (2026-12-26).** The 10 s and the 8 resends did not fit a peer set
to dial for longer. TRANSPORT.md ("Handshake resends") has the rules now.

**Compatibility.** An older responder drops the copies as it did before, so a
lost msg2 still costs the attempt there. A lost msg1 does not.

**Proof** (`reconnect_latency`, at the default 5 s timeout):
- `a_lost_handshake_datagram_costs_a_short_resend`: msg1 lost 5.15 s → 303 ms,
  msg2 lost 5.15 s → 297 ms, one of each 10.4 s → 811 ms.
- `a_dial_in_flight_completes_soon_after_the_path_heals`: 3.17 s → 806 ms.
- At 1/50 timers: `a_kept_peers_nat_rebind_is_followed` 1.28 s → 924 ms.
- Units: `a_second_copy_of_a_msg1_gets_the_same_msg2_and_nothing_else`, and two
  in `msg2_copies`.

**Not changed:**
- **The probe window** (1.5 s). On the responder it is what keeps a slow peer's
  session from being taken over, so shortening it needs its own review.
- **The busy gate** (three heartbeats, 15 s at defaults). It still holds up a
  NAT rebind while the session was in use.
- **The direct handshake** (`connect`). It sends its msg1 once per attempt, and
  its responder, `accept`, answers only once.

## Risks

- **The restart proof could weaken the rotation gate.** The proof is a new way
  to replace a live session, which is exactly what NHS-02/03 guard.
  - It replaces only for a strictly newer incarnation that is signed by B's
    pinned entity and bound to the ephemeral key.
  - Cloned or rolled-back identity state is contained by `IncarnationSeqGate`'s
    equivocation poisoning, which degrades the node to Unknown rather than
    letting it flap.
  - The security review lands before the slice is enabled.
- **A persisted incarnation could go backwards** (a restored backup, cloned
  state). That case is refused as `StaleIncarnation` and falls back to the probe
  round, so the node reconnects at today's speed rather than not at all.
- **Redial storms.** A restarted hub with many peers dials out in parallel, but
  survivors redialing a hub that lost its peer set hit the 256/s pacer.
  Fallback: jitter on survivor redials, and slice 0 measures the N-peer case
  before anyone changes the pacer.
- **Probing cost.** The cap bounds it, and it covers only silent peers for a
  bounded time.
- **The born-authenticated pin.** It installs the same pin an identity proof
  installs, over the same binding. The difference is that the verifier's nonce
  is replaced by the handshake binding's freshness. The security review covers
  this.
- **CI floors and pinned witness names.** Any renamed routing or admission
  witness means updating MIN and REQUIRED in ci.yml in the same commit.

## Not in scope

- Process startup time (`MeshNode::new`, loading state from disk). Slice 0
  reports it.
- Failover when B does *not* come back: detection speed, and moving callers to
  other providers.
- Exactly-once delivery of calls across a restart (decision 5).
- First contact with peers that never had a session with B.
- WebRTC DataChannel endpoints, beyond what their sessions share with UDP.
- Reconnects in the Redis and JetStream adapters.
- Pipelining a first call's reply subscription with its request (slice 4's
  remaining round trip). It changes the nRPC call path, which deserves its own
  plan and witnesses.
