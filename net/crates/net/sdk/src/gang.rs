//! Gang-claim resource-island scheduler ("Thunderdome").
//!
//! The peer-aware surface for contended resource-island arbitration: a
//! node publishes its island topology, matches islands by capability +
//! live numeric axes (load / p50 latency), and reserves/claims them
//! through the mesh's reservation fold. An island is a co-located pool
//! of exclusive units — a GPU NVLink domain is the motivating instance,
//! with GPU specifics riding plain capability tags (`gpu:h100`,
//! `model:<hex>`).
//!
//! The **live operations** hang off [`Mesh`](crate::mesh::Mesh) — they
//! need a connected node:
//!
//! - [`Mesh::publish_island_topology`](crate::mesh::Mesh::publish_island_topology)
//! - [`Mesh::match_islands`](crate::mesh::Mesh::match_islands)
//! - [`Mesh::reserve_island`](crate::mesh::Mesh::reserve_island)
//! - [`Mesh::release_island`](crate::mesh::Mesh::release_island)
//! - [`Mesh::claim_island`](crate::mesh::Mesh::claim_island)
//! - [`Mesh::claim_island_exclusive`](crate::mesh::Mesh::claim_island_exclusive):
//!   for work that must not run twice
//! - `Mesh::match_islands_sensed` / `Mesh::claim_island_sensed`: the
//!   same, ordered by an exact-provider `sensing::SensingSnapshot`, with
//!   viable hosts first and not-ready hosts last. Nothing is removed.
//!
//! This module re-exports the **value types** those methods take and
//! return. See [`crate::cortex::workflow`] for the task-lifecycle layer
//! that runs on top of a held island.
//!
//! ## A reservation is a hint
//!
//! `reserve_island` and `claim_island` decide in this node's view. Two
//! nodes that claim the same island before they hear of each other both
//! win, neither is told, and it stays so while both renew in time. Use
//! them to choose an island and to keep others away from it, not as a
//! lock. The lock is [`ExclusiveIsland`], which
//! [`Mesh::claim_island_exclusive`](crate::mesh::Mesh::claim_island_exclusive)
//! returns.
//!
//! ## Note on convergence
//!
//! `match_islands` / `claim_island` read this node's local capability +
//! island folds. A node sees its *own* announced capabilities and
//! published islands immediately; peer-hosted islands are visible only
//! after their announcements converge over the mesh. On an isolated
//! node, only self-hosted islands match.
//!
//! ## Example
//!
//! ```no_run
//! use net_sdk::gang::{CapabilityFilter, CapabilityQuery, MatchCriteria, NumericFilter, SelectionPolicy};
//!
//! let criteria = MatchCriteria {
//!     capability: CapabilityQuery::Composite(CapabilityFilter {
//!         tags_all: vec!["gpu:h100".into()],
//!         ..Default::default()
//!     }),
//!     numeric: NumericFilter { min_units: 8, ..Default::default() },
//!     selection: SelectionPolicy::LeastLoaded,
//!     prefer_capability: None,
//! };
//! # let _ = criteria;
//! ```

// The module doc links to `crate::cortex::workflow` (the task-lifecycle layer),
// which only exists under `cortex`. `gang` itself is `net`-gated, so a
// `net`-without-`cortex` doc build has a live but unresolvable link. Relax the
// check ONLY in that config — a `cortex` build (CI's `--features full`, and the
// default) still resolves and fully checks the link.
#![cfg_attr(not(feature = "cortex"), allow(rustdoc::broken_intra_doc_links))]

pub use ::net::adapter::net::behavior::gang::{
    ClaimError, ClaimLost, ClaimOutcome, ClaimWatch, ExclusiveClaimError, ExclusiveIsland,
    LossReason, MatchCriteria, NumericFilter, SelectionPolicy, EXCLUSIVE_HOLD,
};

pub use ::net::adapter::net::behavior::fold::{
    CapabilityFilter, CapabilityQuery, IslandId, IslandRecord, UnitId, UnitSet,
};
