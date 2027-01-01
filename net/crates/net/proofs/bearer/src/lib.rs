//! The rules for the serverless forward's credentials and quotas, and the proofs about them. See
//! `../README.md`.
#![feature(proc_macro_hygiene)]
#![allow(dead_code, unused_imports)]

#[path = "../../../adapters/serverless/src/scope_rules.rs"]
mod scope_rules;
#[path = "../../../adapters/serverless/src/quota_rules.rs"]
mod quota_rules;

#[cfg(verus_only)]
mod scope;
#[cfg(verus_only)]
mod quota;
