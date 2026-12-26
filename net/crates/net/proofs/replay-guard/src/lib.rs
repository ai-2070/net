//! The replay guards of the leaf and of the core, and the proofs about them. See `../README.md`.
#![feature(allocator_api, allocator_ext, proc_macro_hygiene)]
#![allow(dead_code, unused_imports, unexpected_cfgs)]

pub mod adapter;
#[cfg(verus_only)]
pub mod limiter;
#[cfg(verus_only)]
pub mod models;
#[cfg(verus_only)]
pub mod models_core;
#[cfg(verus_only)]
pub mod spec;
#[cfg(verus_only)]
pub mod sums;

pub mod org;

/// What `cert.rs` and `entity.rs` call. Nothing proved is about these functions.
mod identity {
    pub struct EntityKeypair;
    impl EntityKeypair {
        pub fn from_secret(_: [u8; 32]) -> Self {
            unimplemented!()
        }
        pub fn entity_id(&self) -> &[u8; 32] {
            unimplemented!()
        }
        pub fn sign(&self, _: &[u8]) -> [u8; 64] {
            unimplemented!()
        }
    }
    pub fn hex_lower(_: &[u8]) -> String {
        unimplemented!()
    }
    pub fn unhex(_: &str) -> Result<Vec<u8>, String> {
        unimplemented!()
    }
    pub fn node_id_for_entity(_: &[u8; 32]) -> u64 {
        unimplemented!()
    }
    pub fn verify_entity_signature(_: &[u8; 32], _: &[u8], _: &[u8; 64]) -> Result<(), String> {
        unimplemented!()
    }
}
