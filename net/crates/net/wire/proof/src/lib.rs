//! `net_wire::cap_part` and the proofs about it. See `../README.md`.
#![feature(allocator_api, allocator_ext, proc_macro_hygiene)]
#![allow(dead_code, unused_imports)]

#[path = "../../src/cap_part/mod.rs"]
pub mod cap_part;
#[cfg(verus_only)]
mod lemmas;
#[cfg(verus_only)]
mod models;
#[cfg(verus_only)]
mod repair;

/// The three sizes `cap_part` takes from `net_wire::protocol`. If one differs from the real one,
/// so does `MAX_PART_BYTES`, and the assertion on it in `cap_part` fails in one of the two builds.
mod protocol {
    use vstd::prelude::*;
    #[verus_verify]
    pub const HEADER_SIZE: usize = 68;
    #[verus_verify]
    pub const TAG_SIZE: usize = 16;
    #[verus_verify]
    pub struct EventFrame;
    #[verus_verify]
    impl EventFrame {
        pub const LEN_SIZE: usize = 4;
    }
}
