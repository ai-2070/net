//! Fuzz target: `net_wire::cap_part::RepairMessage::decode` — `Want`
//! and `NotHeld` on `0x0C06` (slice 1 of
//! `CAPABILITY_ANNOUNCEMENT_FRAGMENTATION_DESIGN.md`).
//!
//! A `Want` is how a session peer draws parts from a holder, so its
//! bounds are the holder's amplification bound.
//!
//! Invariants asserted:
//!
//! - No panic on any byte sequence.
//! - A message that decodes re-encodes to exactly the input bytes.
//! - A decoded `Want` names at most `MAX_WANT_RANGES` ascending,
//!   disjoint ranges and at most `MAX_WANT_PARTS` parts.

#![no_main]

use libfuzzer_sys::fuzz_target;
use net_wire::cap_part::{RepairMessage, MAX_WANT_PARTS, MAX_WANT_RANGES};

fuzz_target!(|data: &[u8]| {
    let Ok(message) = RepairMessage::decode(data) else {
        return;
    };
    assert_eq!(
        message.encode().expect("a decoded message re-encodes"),
        data
    );
    if let RepairMessage::Want(want) = &message {
        assert!(!want.ranges.is_empty() && want.ranges.len() <= MAX_WANT_RANGES);
        assert!(want.part_total() <= MAX_WANT_PARTS);
        assert!(want.ranges.windows(2).all(|w| w[0].last < w[1].first));
    }
});
