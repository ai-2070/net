# NHS-02: authorizing a routed session replacement (design note)

## Status

**Decided 2026-12-13; N2a–N2c implemented on branch `nhs-02` (PR #1588).** Written for NHS-02 of [`../misc/BUG_AUDIT_2026_11_14.md`](../misc/BUG_AUDIT_2026_11_14.md). Decision 7 of [`BUG_AUDIT_2026_11_14_REMEDIATION_PLAN.md`](BUG_AUDIT_2026_11_14_REMEDIATION_PLAN.md) asks for a design before code. Re-checked at `10e9f2205` (master, 2026-12-13): still present. A local probe confirmed the gate half: two distinct initiators both record an all-zero `remote_static_pub` at the responder, and a brand-new incumbent is replaced (`AcceptRotation`), not refused.

## The defect

A node that has started accepts routed handshakes unsolicited (`handle_routed_handshake`, `mesh.rs`). When a session for the claimed `peer_node_id` already exists, `routed_rotation_outcome` decides whether the new handshake may replace it:

- **Same `remote_static_pub`:** the same peer. Drop an exact replay (same initiator ephemeral), defer while the incumbent is live and busy, otherwise rotate.
- **Different `remote_static_pub`:** a different party. Refuse until the incumbent has timed out.

Under Noise NK the initiator has no static key, so the responder never learns one: `remote_static_pub` is all zeros on every session the responder side created, and on every new routed handshake. The comment in `wire/src/crypto.rs` claiming the responder learns it from `-> s` is wrong for this pattern. So every caller looks like "the same peer". Anyone holding the mesh PSK can claim another node's id (the id is self-asserted in the msg1 payload; the prologue binds only its routing projection to the header) and replace that node's session at any responder, as long as the incumbent is quiescent, or busy but silent for the liveness window. The genuine peer's keys and address are displaced.

The direct `accept()` path is not affected: it runs only before `start()` and the caller names the peer.

## Why the obvious fix doesn't work

Treating "unknown static" as "different party" (refuse while fresh) closes the hole but breaks the direct-path upgrade. `connect_direct` re-handshakes over `connect_via` while the relayed session is live; the same-static rotation exists for exactly that case (`routed_rotation_outcome_accepts_reinit_with_fresh_ephemeral`). The responder has to tell the incumbent's owner from a stranger, and NK gives it nothing to do that with.

The audit's repair direction is to authenticate the replacement. Only two things distinguish the genuine peer: the incumbent session's secret keys, and its entity (ed25519) identity.

## Design

### Proof of incumbency

The initiator appends a proof to the msg1 payload when it already holds a session with the destination:

```
msg1 payload = node_id (u64 LE)
             ‖ flags (u8)                                             // new; see "Capability flags"
             ‖ [ incumbent_session_id (u64 LE) ‖ tag (32 bytes) ]     // present iff flags.PROOF
tag = BLAKE2s-MAC(key = rotation_key(incumbent),
                  "net-routed-rotation-v1" ‖ node_id ‖ dest_node_id ‖ incumbent_session_id)
rotation_key = KDF(ikm = lo, info = "net-rotation-key-v1" ‖ hi)    // lo, hi = the session's two route-hop keys in byte order
```

- The payload is Noise-encrypted, and the current responder reads only the first 8 bytes, so an old responder ignores everything after the node id.
- The route-hop keys are expanded from the incumbent session's Noise Split outputs. Since NHS-01 those come from the DH chaining key, which a PSK-holding observer cannot reconstruct. The handshake hash (the session binding) can be reconstructed, so it must not be the MAC key.
- Both ends hold both route-hop keys (each end's tx key is the other's rx key). Taking them in byte order rather than by role gives both ends the same key whichever side initiated the incumbent. A session keeps its route-hop keys (it keeps no packet tx key), so `SessionKeys`, a public struct of `net-mesh-wire`, is unchanged. Route-hop MACs always start with `net.subnet.route-hop.v1`, and the KDF's extract step MACs `net-kdf-v1`, so the keys' two uses never share a message.
- The tag binds the incumbent session id, so it is worthless once that session is replaced.
- *As built, the tag does not bind the msg1's ephemeral* (the first draft did). The ephemeral does not exist until snow writes the msg1, by which time the payload is fixed; snow's only way to set it in advance is a testing-only builder call. The binding would add nothing: the payload is encrypted to the responder alone (NK's `es` DH), so no one else sees the tag, and the responder holds the incumbent's keys anyway. A replayed msg1 carries its own ephemeral either way, so replay stays out of scope as below.

### Capability flags

Every handshake message this version sends carries one flags byte after its existing payload: msg1 after the node id (routed) or as the whole payload (direct), msg2 as its whole payload.

- `0x01 ANSWERS_PROBE`: this node answers incumbency probes (below).
- `0x02 PROOF`: msg1 only; the proof follows.
- Other bits are reserved and ignored.

Every receiver today discards the payload past what it reads (`read_message`'s result is unused for msg2 and direct msg1, and the routed responder reads 8 bytes), so the byte is invisible to an old peer. The node records the peer's `ANSWERS_PROBE` bit at install, from whichever message the peer sent. A peer that sent no flags byte is an old peer and does not answer probes.

*As built:* the bit lives on the `NetSession` (`set_peer_answers_probe`, set right after install, matched by session id), not on `PeerInfo`. It describes the handshake that made that session, and no struct literal changes. Every handshake records it: routed (both ends), direct `connect`/`accept`, and RTC.

### Incumbency probe

A new control subprotocol, `0x0A03` (`SUBPROTOCOL_SESSION_PROBE`), with two messages carried on an existing session and so encrypted under its keys:

- `Probe { nonce: u64 }`, sent by a responder that is deciding an unproven replacement.
- `ProbeAck { nonce: u64 }`, the holder's reply, sent at once on the same session.

Only a party holding the incumbent session's keys can produce a `ProbeAck` that authenticates. A peer that restarted lost those keys and cannot answer; a stranger never had them. Any authenticated inbound packet on the incumbent after the first `Probe` was sent also counts as an answer, so a peer streaming data is never mistaken for a dead one. `0x0A03` is added to `CONTROL_SUBPROTOCOL_STREAM_IDS`: a probe does not make a session busy.

### The responder's gate

With an incumbent for `peer_node_id`:

0. **The msg1 that installed the incumbent** (same initiator ephemeral): drop it as a replay, proven or not.
1. **Valid proof for the incumbent:** the same peer. Today's same-peer rules: defer while live and busy, otherwise rotate.
2. **No proof, or a wrong one, and the incumbent timed out** (`session_timeout`): replace.
3. **No proof, and the incumbent's peer answers probes:** probe it, however recently it was heard. The responder holds the new handshake's reply instead of sending it, sends `Probe` three times across the probe window (1.5 s, capped at the liveness window and at half of `handshake_timeout`), and decides when the window closes:
   - answered: refuse, and drop the held reply;
   - unanswered, and the incumbent is still the one probed: install the new session and send the held msg2 then.
   The initiator is still inside its `handshake_timeout` (5 s) waiting for msg2, so a restarted peer gets back in within the probe window, on its first attempt.
4. **No proof, and the incumbent's peer does not answer probes** (an older node): replace once the incumbent is silent (no authenticated inbound for the liveness window, `session_rotation_defer_window`, 3 heartbeats, 15 s by default), otherwise refuse. 15 s is the upper bound.

*Why rule 3 probes a silent incumbent too:* heartbeats are link-local (the routed receive path drops them), so a relayed session carries authenticated inbound only when its peer has something to send. An idle relayed session looks silent after 15 s however alive its peer is. Silence is proof of nothing there; only a probe is.

*As built in N2b* (before the probe exists), every unproven msg1 takes rule 4.

`remote_static_pub` no longer enters the decision: under NK it carries no identity at the responder. The crypto comment is corrected.

Bounds on what a stranger can make the responder do:

- **One held reply and one probe round per peer at a time.** A newer unproven msg1 for the same peer replaces the held reply; it does not start a second round.
- **A global cap on held replies** (`MAX_PENDING_PROBE_REPLACEMENTS`, 64). Past it, an unproven msg1 takes rule 4.
- **No held reply outlives its window.** The decision runs once, under the same `peers.entry` guard and peer transition as today's install, against the incumbent session id that was probed. If anything replaced it meanwhile, the held reply is dropped.

#### As built in N2c

- The window and the cap are constants (`SESSION_PROBE_WINDOW`, `PROBES_PER_ROUND`, `MAX_PENDING_PROBE_REPLACEMENTS`), not configuration. The window is capped at the liveness window because probing longer than rule 4's silence would buy nothing.
- No reply tracking: "answered" means the incumbent carried any authenticated inbound packet after the round started. The `Ack` is one; so is any other traffic. The responder therefore needs no nonce table.
- `handle_routed_handshake` is split. Verification stays there; `install_routed_msg1` runs the gate and the install, either at once or at the end of a probe round (`probed_rotation_outcome`).
- **msg2's next hop is read after the install, not before.** Read before, a replacement found the displaced session's route, which for a peer that restarted on a new port pointed at the old one. msg2 then went nowhere and the peer got in only on its next attempt, 5 s later. This predates NHS-02 (any routed rotation did it), but it defeated the first-attempt recovery the probe exists for.

## What this does not cover

- **A first session.** With no incumbent, a PSK holder can still claim any node id. That is NK's anonymous-initiator property; binding node ids to entity keys is the identity-proof subprotocol's job (the audit notes it remains required).
- **A peer whose incumbent is really dead.** A timeout, an unanswered probe, or rule 4's silence admits whoever asks first, the genuine restarted peer or a stranger. That is the first-session case again.
- **Replay of an earlier valid msg1.** This is the "latest-only routed replay memory" root in the audit. Once the incumbent is silent or fails a probe, a replay is admitted too. Freshness needs state the responder doesn't keep; out of scope.
- **An on-path relay that drops the probe answers.** It can make a live incumbent look dead within the probe window. It can already blackhole the session until it times out, so the probe does not widen what an on-path relay can do; it shortens the wait.

## Compatibility

- **Old initiator, new responder:** no proof and no `ANSWERS_PROBE`. A live direct-path upgrade from an older node is refused until the relayed session goes silent (rule 4). The upgrade retries and the relayed session keeps working, so nothing fails, but the upgrade waits up to the liveness window.
- **New initiator, old responder:** the flags, proof and probe are ignored; old behaviour.
- **New node, old peer's incumbent:** that peer never answers probes, so its session is protected by rule 4 (refuse while live) rather than probed.
- No golden-vector change: the routed handshake payload has no cross-language vectors. The browser leaf does not do routed handshakes. `SUBPROTOCOLS.md` gains `0x0A03`.

## Slices

| Slice | Content | Proof |
|---|---|---|
| N2a ✅ `7cb8a005e`, `6f3a321cb` (2026-12-13) | `rotation_key` on `NetSession` (from its route-hop keys, in byte order), the proof's encode, decode and verification, and the corrected crypto comment. | Both ends of a handshake derive the same key; the tag verifies only for the node ids and incumbent session it names, under that session's keys, and does not bind the replacement msg1's ephemeral. Witnesses: `net_wire::session::tests::both_ends_of_a_session_agree_on_its_incumbency_tag`, `an_incumbency_tag_verifies_only_for_what_it_was_made_for`; the codec in `handshake_payload::tests`. |
| N2b ✅ `fdcc3cc6c` (2026-12-13) | The proof on msg1 (with its flags byte) when the initiator holds a session with the destination, and gate rules 0, 1, 2 and 4: every unproven msg1 takes rule 4 for now. This slice closes the hole. | A distinct PSK holder claiming a live peer's id is refused (the probe, as a regression test); the incumbent's own re-handshake still rotates; a silent incumbent is replaced without a proof; an old-format msg1 still installs a first session. Witnesses: `mesh::routed_replacement_tests` (`a_psk_holder_claiming_a_live_peers_id_is_refused`, `the_incumbents_own_rehandshake_rotates`, `an_older_peers_live_session_is_refused_without_a_probe`, `a_silent_older_incumbent_is_replaced_without_a_proof`). |
| N2c ✅ `70fcd2c73` (2026-12-13) | The flags byte on msg2 and direct handshakes, the session's probe bit from whichever message the peer sent, `LOCAL_FLAGS` gaining `ANSWERS_PROBE`, the `0x0A03` probe and rule 3: the held reply, the probe round, the decision at the window's end, and the caps. | A restarted peer (no keys) against a live-looking incumbent gets in within the probe window, on its first attempt; a stranger against a peer that answers is refused; a held reply whose incumbent changed is dropped; the caps hold. Witnesses: `mesh::routed_replacement_tests` (`a_live_peer_answers_its_probe_over_the_wire` and `a_restarted_peer_gets_back_in_on_its_first_attempt` over real UDP, `an_unanswered_probe_lets_the_new_handshake_in`, `a_held_reply_whose_incumbent_changed_is_dropped`, `the_held_handshakes_are_capped`). |

## Decisions (maintainer, 2026-12-13)

1. **Proof key:** the incumbent session's Split keys. No new key material, and it works for every peer, with or without an entity key.
2. **Unauthenticated replacement:** probe the incumbent and decide within the probe window (1.5 s by default); 15 s of silence remains the upper bound, for peers that don't answer probes.
3. **Old initiators:** no compatibility flag. Their live direct-path upgrade waits for the relayed session to fall silent.
