//! `net`'s `adapter::net::identity::token`, and the proofs about it. See `../README.md`.
#![feature(allocator_ext, proc_macro_hygiene)]
#![allow(dead_code, unused_imports)]

#[path = "../../../src/adapter/net/identity/entity.rs"]
pub mod entity;
#[path = "../../../src/adapter/net/identity/token.rs"]
pub mod token;
#[cfg(verus_only)]
mod lemmas;

#[path = "../../../wire/src/channel/name.rs"]
mod name;
/// The one name that `token.rs` takes from the rest of `net`: the real one, from `net-mesh-wire`.
mod adapter {
    pub mod net {
        pub mod channel {
            pub use crate::name::ChannelHash;
        }
    }
}
