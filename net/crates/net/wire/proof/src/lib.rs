//! `net_wire::cap_part`, the replay windows, the small wire formats, what reliable streams count, and the proofs about them. See `../README.md`.
#![feature(allocator_api, allocator_ext, proc_macro_hygiene, sized_hierarchy)]
#![allow(dead_code, unused_imports)]

#[path = "../../src/cap_part/mod.rs"]
pub mod cap_part;
#[path = "../../src/crypto.rs"]
pub mod crypto;
#[path = "../../src/protocol.rs"]
pub mod protocol;
#[path = "../../src/route_codec.rs"]
pub mod route_codec;
#[path = "../../src/route_hop.rs"]
pub mod route_hop;
#[path = "../../src/rpc_fragment.rs"]
pub mod rpc_fragment;
#[path = "../../src/stream_window.rs"]
pub mod stream_window;
// The real modules that `route_hop` and `crypto` use, not stand-ins. Their code is not checked: what
// is taken for granted of it is in `replay.rs`.
#[path = "../../src/aead.rs"]
pub mod aead;
#[path = "../../src/atomic64.rs"]
pub mod atomic64;
#[path = "../../src/noise_resolver.rs"]
pub mod noise_resolver;
#[path = "../../src/peer_addr.rs"]
pub mod peer_addr;
// The parts of `reliability` that keep the books. What has the clock and the congestion window is not
// here.
#[path = "../../src/reliability/nack.rs"]
pub(crate) mod nack;
#[path = "../../src/reliability/received.rs"]
mod received;
#[path = "../../src/reliability/window.rs"]
mod window;
/// Where `protocol` looks for it.
pub(crate) mod reliability {
    pub(crate) use crate::nack;
}
#[cfg(verus_only)]
mod formats;
#[cfg(verus_only)]
mod lemmas;
#[cfg(verus_only)]
mod models;
#[cfg(verus_only)]
mod repair;
