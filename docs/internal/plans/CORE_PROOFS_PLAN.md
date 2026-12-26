# Proofs about the core

**Status:** in progress. Started 2026-12-26.

Follows [`CAP_PART_PROOF_PLAN.md`](CAP_PART_PROOF_PLAN.md), which proves parts of the wire crate. This is
about rules in `net-mesh` where a mistake lets somebody in who should not get in.

## How

- One package for each area, in `net/crates/net/proofs/<area>`, never published, with a workspace and a
  lock file of its own. It compiles the real source file. `net-mesh` gains no dependency.
- Contracts are `#[cfg_attr(verus_only, ..)]` in the source; no other build sees them. Where rules are
  mixed with locks, files or signatures, the rules move into private functions that the old code calls.
- `.github/workflows/proofs-core.yml` runs `cargo nocap check` and the broken versions of each.
- The README of each package says what is proved, what is not, and what is taken for granted.

## Areas

1. **Permission tokens**, `proofs/token`, 2026-12-26. A chain that the verifier accepts allows no more
   than its root, whoever made it. 9 theorems, 38 broken versions. Old and new code agreed on 40,000
   random chains.
2. **Reservations and the task lease**, `proofs/reservation`, 2026-12-26. Entries change only as the
   documented table allows, nobody takes a resource from its holder before the deadline, and what a lease
   guarantees. 10 theorems, 32 broken versions. Old and new code agreed on 3,000,000 random inputs.
3. **The call replay guards** of the core and the leaf, `proofs/replay-guard`, 2026-12-26. Both satisfy one
   specification: a call that was admitted is not admitted again while its record stands. 15 theorems,
   44 broken versions. Old and new guards agreed on 2,768,000 random calls.
4. **Revocations**, `proofs/revocation`, 2026-12-26. Floors only rise, what is refused stays refused, and a
   revoked grant is refused while it could verify, as long as the node's clock is right. 16 theorems, 40
   broken versions. The rules of the leaf are not proved.

## Risks

- Signatures, hashes, clocks, locks and files are assumed, not proved.
- Nothing checks that a new caller goes through the rules that are proved.
