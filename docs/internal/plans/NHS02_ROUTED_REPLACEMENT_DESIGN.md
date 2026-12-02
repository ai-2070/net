# NHS-02: authorizing a routed session replacement (design note)

## Status

**Draft for review, 2026-12-02.** Written for NHS-02 of [`../misc/BUG_AUDIT_2026_11_14.md`](../misc/BUG_AUDIT_2026_11_14.md). Decision 7 of [`BUG_AUDIT_2026_11_14_REMEDIATION_PLAN.md`](BUG_AUDIT_2026_11_14_REMEDIATION_PLAN.md) asks for a design before code. Re-checked at `39bcaad1d`: still present. A local probe confirmed the gate half: two distinct initiators both record an all-zero `remote_static_pub` at the responder, and a brand-new incumbent is replaced (`AcceptRotation`), not refused.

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
             ‖ [ incumbent_session_id (u64 LE) ‖ tag (32 bytes) ]   // optional
tag = BLAKE2s-MAC(key = rotation_key(incumbent),
                  "net-routed-rotation-v1" ‖ initiator_ephemeral ‖ node_id ‖ dest_node_id ‖ incumbent_session_id)
rotation_key = HKDF(i2r_key ‖ r2i_key, "net-rotation-key-v1")
```

- The payload is Noise-encrypted, and the responder's current code reads only the first 8 bytes, so an old responder ignores the proof.
- `i2r_key`/`r2i_key` are the incumbent session's Noise Split keys. Since NHS-01 they come from the DH chaining key, which a PSK-holding observer cannot reconstruct. The handshake hash (the session binding) can be reconstructed, so it must not be the MAC key.
- The tag binds the new ephemeral (it cannot be lifted onto another msg1) and the incumbent session id (it cannot be used against a later incumbent).

### The responder's gate

With an incumbent for `peer_node_id`:

1. **Valid proof for the incumbent:** the same peer. Keep today's same-peer rules: drop an exact replay, defer while live and busy, otherwise rotate.
2. **No proof, or a wrong one:** an unauthenticated party. Replace the incumbent only once it has gone silent: no authenticated inbound for the liveness window (`session_rotation_defer_window`, 3 heartbeats, 15 s by default), or timed out. Otherwise refuse.

`remote_static_pub` no longer enters the decision: under NK it carries no identity at the responder. The crypto comment is corrected.

Rule 2 is what lets a genuinely restarted peer back in. It lost its keys, so it cannot prove incumbency, but its old session falls silent at once. A stranger can then only displace a peer that has stopped sending heartbeats.

### What this does not cover

- **A first session.** With no incumbent, a PSK holder can still claim any node id. That is NK's anonymous-initiator property; binding node ids to entity keys is the identity-proof subprotocol's job (the audit notes it remains required).
- **Replay of an earlier valid msg1.** This is the "latest-only routed replay memory" root in the audit. Once the incumbent goes silent, rule 2 admits a replay too. Freshness needs state the responder doesn't keep; out of scope.

## Compatibility

- **Old initiator, new responder:** no proof, so a live direct-path upgrade from an older node is refused until the relayed session goes silent. The upgrade retries and the relayed session keeps working, so nothing fails, but the upgrade waits.
- **New initiator, old responder:** the proof is ignored; old behaviour.
- No golden-vector change: the routed handshake payload has no cross-language vectors. The browser leaf does not do routed handshakes.

## Slices

| Slice | Content | Proof |
|---|---|---|
| N2a | `rotation_key` on `NetSession` (from its Split keys, role-aware), the proof's encode, decode and verification, and the corrected crypto comment. | Both ends of a handshake derive the same key; the tag verifies only for the same ephemeral, ids and session. |
| N2b | The initiator appends the proof when it holds a session with the destination; the responder gate uses it. | A distinct PSK holder claiming a live peer's id is refused (the probe, as a regression test); the incumbent's own re-handshake still rotates; a silent incumbent is replaced without a proof. |

## Decisions for the maintainer

1. **Proof key:** the incumbent session's Split keys (recommended: no new key material, works for every peer), or an entity-key (ed25519) signature, which needs the peer's entity key pinned first and so does not cover peers without one.
2. **Unauthenticated replacement:** after the liveness window, 15 s by default (recommended: the same window the busy gate uses, so a restarted peer recovers quickly), or only after `session_timeout` (30 s).
3. **Old initiators:** accept that their live direct-path upgrade waits for the relayed session to fall silent (recommended), or add an opt-in compatibility flag for one release.
