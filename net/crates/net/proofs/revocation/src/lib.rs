//! The rules by which Net keeps revocations, and the proofs about them. See `../README.md`.
#![feature(allocator_api, allocator_ext, proc_macro_hygiene)]
#![allow(dead_code, unused_imports)]

#[path = "../../../src/adapter/net/subnet/floor_rules.rs"]
mod floor_rules;
#[path = "../../../src/adapter/net/subnet/floor_queue.rs"]
mod floor_queue;
#[path = "../../../src/adapter/net/behavior/org_revocation_rules.rs"]
mod org_revocation_rules;

#[cfg(verus_only)]
mod floors;
#[cfg(verus_only)]
mod grants;
#[cfg(verus_only)]
mod log;
