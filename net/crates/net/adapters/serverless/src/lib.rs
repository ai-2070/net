// SPDX-License-Identifier: MIT OR Apache-2.0
//! The serverless forward: a process that belongs to one organization and lets
//! its deployed functions offer capabilities to the mesh, and call them, over
//! HTTPS.
//!
//! A function that scales to zero cannot hold a mesh session. The forward holds
//! one for it: every registered deployment is a real member of the organization,
//! with its own node here, and the function proves to the forward that it may use
//! that identity. What crosses HTTPS is fixed by
//! `docs/internal/plans/SERVERLESS_CONTRACT_V1.md`.
//!
//! - [`contract`]: the messages, their bounds, and what is signed.
//! - [`gate`]: who sent a request, and whether it was seen before.
//! - [`scope`]: what a credential allows, as it is written in JSON.
//! - [`ledger`]: the credentials there are, and how much each has used.

pub mod contract;
pub mod gate;
pub mod ledger;
mod quota_rules;
pub mod scope;
mod scope_rules;
