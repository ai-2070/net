//! `net_wire::cap_part`, the replay windows, what reliable streams count, and the proofs about them. See `../README.md`.
#![feature(allocator_api, allocator_ext, proc_macro_hygiene)]
#![allow(dead_code, unused_imports)]

#[path = "../../src/cap_part/mod.rs"]
pub mod cap_part;
// The real modules that `route_hop` and `crypto` use, not stand-ins. Their code is not checked: what
// is taken for granted of it is in `replay.rs`.
#[path = "../../src/aead.rs"]
pub mod aead;
#[path = "../../src/atomic64.rs"]
pub mod atomic64;
#[path = "../../src/crypto.rs"]
pub mod crypto;
#[path = "../../src/noise_resolver.rs"]
pub mod noise_resolver;
#[path = "../../src/peer_addr.rs"]
pub mod peer_addr;
#[path = "../../src/route_codec.rs"]
mod route_codec_real;
/// The real module, with the value of its one constant that Verus has to know.
pub mod route_codec {
    pub use crate::route_codec_real::*;
    use vstd::prelude::*;
    #[verus_verify]
    pub const ROUTING_HEADER_SIZE: usize = 18;
    const _: () = assert!(ROUTING_HEADER_SIZE == crate::route_codec_real::ROUTING_HEADER_SIZE);
}
#[path = "../../src/route_hop.rs"]
pub mod route_hop;
// The parts of `reliability` that keep the books. What has the clock and the congestion window is not
// here.
#[path = "../../src/reliability/nack.rs"]
pub(crate) mod nack;
#[path = "../../src/reliability/received.rs"]
mod received;
#[path = "../../src/reliability/window.rs"]
mod window;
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
    /// If this differs from the real one, `crypto` does not compile in one of the two builds: `aead`
    /// has the length of the nonces it takes.
    pub const NONCE_SIZE: usize = 12;
    #[verus_verify]
    pub struct EventFrame;
    #[verus_verify]
    impl EventFrame {
        pub const LEN_SIZE: usize = 4;
    }
}
