//! The origin's half of capability announcement parts (slice 5 of
//! `docs/internal/plans/CAPABILITY_ANNOUNCEMENT_FRAGMENTATION_DESIGN.md`).
//!
//! The emitter itself moved to `net-mesh-wire` in slice 7
//! ([`net_wire::cap_part::PartEmitter`]) so the leaf emits its own
//! announcement with the same implementation; this module keeps the
//! node's `emit::` path and the emitter's unit witnesses, which sign
//! with the core's real entity keys.

pub(crate) use net_wire::cap_part::{EmitEntry, PartEmitter, Signer};

#[cfg(test)]
#[path = "capability_parts_emit_tests.rs"]
mod tests;
