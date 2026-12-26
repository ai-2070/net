//! The reservation fold, the task lease, and the proofs about them. See `../README.md`.
#![feature(proc_macro_hygiene)]
#![allow(dead_code, unused_imports)]

#[cfg(verus_only)]
mod models;
#[cfg(verus_only)]
mod rules;
#[cfg(verus_only)]
mod theorems;

/// Net's modules at the paths the proved files name. `reservation.rs`, `lease.rs`, `state.rs`,
/// `wheel.rs`, `wire.rs` and `types.rs` are the real files. The rest are stand-ins: a signature that
/// the real files do not agree with does not compile in one of the two builds.
pub mod adapter {
    pub mod net {
        /// The real one reads the system clock. Nothing is assumed of what it returns.
        pub(crate) fn current_timestamp_micros() -> u64 {
            unimplemented!()
        }
        pub mod identity {
            pub struct EntityKeypair;
            pub struct EntityId;
            #[derive(Debug)]
            pub enum EntityError {
                InvalidPublicKey,
                Other,
            }
            impl EntityKeypair {
                pub fn sign(&self, _: &[u8]) -> ed25519_dalek::Signature {
                    unimplemented!()
                }
            }
            impl EntityId {
                pub fn verify(&self, _: &[u8], _: &ed25519_dalek::Signature) -> Result<(), EntityError> {
                    unimplemented!()
                }
                pub fn node_id(&self) -> u64 {
                    unimplemented!()
                }
            }
        }
        pub mod behavior {
            pub mod fold;
        }
        pub mod cortex {
            pub mod workflow;
        }
    }
}
