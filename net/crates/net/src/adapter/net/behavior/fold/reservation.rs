//! `ReservationFold` — resource reservation lifecycle.
//!
//! Tracks reservation state across the mesh: each resource
//! (`u64` identifier) carries at most one entry whose payload
//! is a state-machine variant — `Free`, `Reserved`, or `Active`.
//! Holders advance their own resources through the state
//! machine; foreign publishers can claim only resources that are
//! `Free` or whose previous `Reserved` deadline has passed.
//!
//! ## State machine
//!
//! Three states:
//! - `Free` — nobody holds the resource.
//! - `Reserved { holder, until_unix_us }` — `holder` has claimed
//!   it; expires at `until_unix_us`.
//! - `Active { holder, job_id }` — `holder` has started running
//!   `job_id` against it.
//!
//! Legal transitions (publisher = `P`, existing holder = `H`):
//!
//! | from           | to             | who    | allowed |
//! |----------------|----------------|--------|---------|
//! | (no entry)     | Free / Released, or holder = P | P | yes |
//! | (no entry)     | holder ≠ P     | P      | no  (no claim on another's behalf) |
//! | Free           | Reserved{P}    | P      | yes     |
//! | Free           | Active{P}      | P      | yes (skip-Reserved fast path) |
//! | Free / Released | Reserved, Active or Activated naming ≠P | P | no |
//! | Free / Released | Free / Released | P ≠ entry publisher | no  (free-to-free no-op) |
//! | Free           | Free           | any    | no (no-op) |
//! | Reserved{H}    | Free           | P=H    | yes (release) |
//! | Reserved{H}    | Free           | P≠H    | no  (only holder releases) |
//! | Reserved{H}    | Reserved       | P=H    | yes (extend) |
//! | Reserved{H}    | Active{H}      | P=H    | yes (start job) |
//! | Reserved{H}    | Active{≠H}     | P=H    | no  (no transfer) |
//! | Reserved{H}    | Reserved       | P≠H, expired | yes (timeout takeover) |
//! | Reserved{H}    | Reserved       | P≠H, fresh   | no  (held) |
//! | Reserved{H}    | Active         | P≠H    | no |
//! | Active{H}      | Free           | P=H    | yes (complete) |
//! | Active{H}      | Free           | P≠H    | no  (only holder completes) |
//! | Active{H}      | Active{H}      | P=H    | yes (heartbeat / job_id change) |
//! | Active{H}      | Active{≠H}     | P=H    | no  (no transfer) |
//! | Active{H}      | Reserved       | P=H    | no  (illegal backward) |
//! | Active{H}      | any            | P≠H    | no |
//! | Free / Released | Activated{H, a} | P=H   | yes (commit an acquisition) |
//! | Reserved{H}    | Activated{H, a} | P=H   | yes (start job) |
//! | Activated{H, a} | Activated{H, a} | P=H  | yes (renew / job_id change, same acquisition) |
//! | Activated{H, a} | Released{a}   | P=H    | yes (release this acquisition) |
//! | Activated{H, a} | Activated{H, b≠a} or Released{b≠a} | P=H | no (GANG-06: another acquisition) |
//! | Activated{H, a} | Free, Reserved, Active | P=H | no |
//! | Activated{H, a} | any            | P≠H    | no |
//!
//! `Released` reads as `Free` everywhere ([`ReservationState::is_free`]),
//! and `Activated` as running ([`ReservationState::is_active`]).
//!
//! ## Anti-reorder
//!
//! Generation comparison kicks in only when publisher = prior
//! holder (`incoming.node_id == existing.node_id`). Cross-
//! publisher transitions (legitimate claim of a free / expired
//! resource) bypass generation comparison because the new
//! publisher's per-resource counter is independent of the prior
//! holder's. The Ed25519 verification at dispatch time
//! guarantees the publisher identity claim itself isn't forged;
//! the state-machine rules in [`ReservationFold::merge`] gate
//! whether the transition is legal.
//!
//! ## What a peer hears
//!
//! The table is for the node that acts: [`super::Fold::apply`] holds
//! this node's own announcements to it, and only what that accepted is
//! broadcast. A peer hears those announcements late, twice, out of
//! order, or not at all, so [`super::Fold::apply_heard`] does not ask
//! that one follows from the last one heard:
//!
//! - From the publisher of the entry, a later generation is the later
//!   word, whatever the step between was. It may still name only the
//!   publisher, and may not go back to an earlier acquisition (GANG-06).
//! - From anybody else, a claim follows the table. `Free` or `Released`
//!   is taken wherever that publisher's `Reserved` would be: over a free
//!   resource, and over a reservation past its deadline. It says that a
//!   claim came before it, and taking it refuses that claim when it
//!   arrives late.
//!
//! One entry remembers one publisher's generation. A claim that arrives
//! after its release *and* after another publisher's word is still taken,
//! and is kept until its retention is over.
//!
//! ## Two nodes that claim at the same time
//!
//! A node keeps the reservation it heard first until it is released or
//! its deadline passes. So if two nodes reserve a free resource before
//! they hear of each other, both hold it, each in its own view, and
//! every other node believes the one it heard first. Nobody is told, and
//! as long as both renew in time it stays that way. It ends when one of
//! them releases the resource or lets its deadline pass: the next renewal
//! of the other is then taken by every node that knows.
//!
//! There is no tie-break, on purpose. For all nodes to agree whatever the
//! order, one of the two claims has to win also where it is heard second,
//! and a node cannot tell a claim that arrives late from one that was
//! made late. All there is to compare, the node id, the generation, the
//! deadline and the time, is chosen by the claimant. So any peer could
//! take any reservation from a holder that had it undisturbed. That no
//! rule does both is proved (`no_tie_break` in `proofs/reservation`).
//!
//! `Reserved` therefore means only that this node has heard of nobody
//! else. It is good for choosing a resource and for keeping most others
//! away from it, not for work that two nodes must never do at once. For
//! that, reserve and then commit through a quorum of the resource's
//! replicas, and keep renewing there:
//! [`ExclusiveIsland`](crate::adapter::net::behavior::gang::ExclusiveIsland)
//! does, and the workflow layer's `acquire_step`. The proof of it is
//! the quorum's answer and not the `Activated` entry in a fold, which any
//! node can announce over a free resource.
//!
//! ## TTL-driven takeover
//!
//! The `until_unix_us` field on `Reserved` carries the
//! holder-declared deadline. After that wall-clock instant
//! passes, any publisher can issue a `Reserved{new_holder}`
//! announcement and merge replaces the stale reservation. This
//! is distinct from the fold-runtime's `expires_at` TTL (which
//! evicts the entry from the primary store altogether) — a
//! caller can deliberately set the fold TTL larger than the
//! reservation deadline so the Free state lingers for queries.
//!
//! No entry is kept for longer than [`ReservationFold::MAX_TTL`]
//! without a new announcement, whatever its deadline: a holder that
//! went away cannot keep a resource for good.

use std::time::Duration;

use serde::{Deserialize, Serialize};
#[cfg(verus_only)]
use vstd::prelude::*;

use crate::adapter::net::current_timestamp_micros;

use super::state::{FoldEntry, FoldState, MergeAction, NoIndex, NodeId};
use super::{FoldKind, SignedAnnouncement};

// The contracts below, `cfg_attr(verus_only, ..)`, are for Verus alone: no
// other build sees them. What they say and how to check them is in
// `proofs/reservation/README.md` of this crate.
#[cfg(verus_only)]
use crate::{models::secs_of, rules::*};
#[cfg(verus_only)]
#[path = "../../../../../proofs/reservation/src/node.rs"]
mod node;
#[cfg(verus_only)]
use node::existing_of;

/// Resource identifier — opaque `u64`. Callers map their
/// per-resource naming (host:GPU, pool/slot, ...) into this
/// space at the application layer.
pub type ResourceId = u64;

/// Job identifier — opaque `u64`. Stamped on `Active` state to
/// link the reservation to the running workload.
pub type JobId = u64;

/// Reservation lifecycle state. The fold's [`Payload`](ReservationFold)
/// is a [`ReservationAnnouncement`] that wraps one of these
/// alongside the `ResourceId` it pertains to.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum ReservationState {
    /// Nobody holds the resource.
    Free,
    /// `holder` has claimed it; the claim expires at
    /// `until_unix_us` (wall-clock micros since epoch).
    Reserved {
        /// Publisher who claimed the resource.
        holder: NodeId,
        /// Wall-clock deadline after which any publisher may
        /// take over the resource via a fresh `Reserved`.
        until_unix_us: u64,
    },
    /// `holder` is running `job_id` against the resource.
    Active {
        /// Publisher running the job.
        holder: NodeId,
        /// Job identifier the holder stamps for cross-fold
        /// correlation (e.g. with the compute fold).
        job_id: JobId,
    },
    /// `holder` is running `job_id` against the resource under one
    /// acquisition (BUG_AUDIT_2026_11_14 GANG-06). `acquisition` is the
    /// epoch at which the claim was committed. Renewals carry it
    /// unchanged while the announcement's generation moves, and only a
    /// [`Released`](Self::Released) naming it frees the resource, so a
    /// release left over from an earlier acquisition cannot free a later
    /// one. Appended after `Active` so the existing variant indices are
    /// unchanged on the wire.
    Activated {
        /// Publisher running the job.
        holder: NodeId,
        /// Job identifier, as in `Active`.
        job_id: JobId,
        /// The acquisition this entry belongs to.
        acquisition: u64,
    },
    /// The holder released acquisition `acquisition`. Nobody holds the
    /// resource: every reader treats this as `Free`
    /// ([`is_free`](ReservationState::is_free)).
    Released {
        /// The acquisition that was released.
        acquisition: u64,
    },
}

#[cfg_attr(verus_only, verus_verify)]
impl ReservationState {
    /// Publisher currently holding the resource, if any.
    /// `Free` returns `None`.
    #[cfg_attr(verus_only, verus_spec(r => ensures r == held_by(*self)))]
    pub fn holder(&self) -> Option<NodeId> {
        match self {
            ReservationState::Free | ReservationState::Released { .. } => None,
            ReservationState::Reserved { holder, .. }
            | ReservationState::Active { holder, .. }
            | ReservationState::Activated { holder, .. } => Some(*holder),
        }
    }

    /// Whether nobody holds the resource: `Free`, or a `Released`
    /// acquisition.
    #[cfg_attr(verus_only, verus_spec(r => ensures r == (held_by(*self) is None)))]
    pub fn is_free(&self) -> bool {
        matches!(
            self,
            ReservationState::Free | ReservationState::Released { .. }
        )
    }

    /// Whether a job is running against the resource: `Active` or
    /// `Activated`.
    pub fn is_active(&self) -> bool {
        matches!(
            self,
            ReservationState::Active { .. } | ReservationState::Activated { .. }
        )
    }
}

/// Wire payload for a single fold announcement: the
/// `ResourceId` being addressed plus the new
/// [`ReservationState`].
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ReservationAnnouncement {
    /// Which resource this announcement is about. The fold's
    /// [`FoldKind::Key`](ReservationFold) is `ResourceId`,
    /// derived from this field via [`ReservationFold::key_for`].
    pub resource_id: ResourceId,
    /// New state to install (subject to the merge rules).
    pub state: ReservationState,
}

/// Query shapes the [`ReservationFold`] answers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReservationQuery {
    /// Every resource nobody holds: [`ReservationState::Free`] or
    /// [`ReservationState::Released`] ([`ReservationState::is_free`]).
    /// Useful for the scheduler to pick from.
    AllFree,
    /// Every resource currently held by `node_id`, in `Reserved`,
    /// `Active` or `Activated` state. Useful for cleanup when a node
    /// leaves the mesh.
    HeldBy(NodeId),
    /// State of a single resource. Returns at most one entry.
    State(ResourceId),
    /// Every resource running a job: [`ReservationState::Active`] or
    /// [`ReservationState::Activated`] ([`ReservationState::is_active`]).
    /// Useful for operator dashboards.
    AllActive,
}

/// Query result row.
pub type ReservationRow = (ResourceId, ReservationState);

/// Who currently holds `resource_id`, or `None` if it is unheld,
/// `Free`, or absent.
///
/// The allocation-free counterpart to
/// `query(ReservationQuery::State(id))` for the callers that only
/// want the holder: that query wraps its single row in a `Vec`
/// (`.map(|e| vec![…])`), so every holder check on the release /
/// rollback paths allocated one throwaway `Vec`
/// (PERF_AUDIT_2026_07_31_GANG_SCHEDULER §7).
///
/// Goes through [`super::Fold::with_state_query`], **not**
/// `with_state`: it replaces a metered `query` call, so it must keep
/// bumping the fold's query counter or the swap silently changes
/// operational telemetry.
pub fn holder_of(fold: &super::Fold<ReservationFold>, resource_id: ResourceId) -> Option<NodeId> {
    fold.with_state_query(|state| {
        state
            .entries
            .get(&resource_id)
            .and_then(|entry| entry.payload.state.holder())
    })
}

/// [`holder_of`], but only while the holder's entry is unexpired: the
/// sweeper removes an expired entry up to a sweep interval late, and
/// [`holder_of`] reports its holder until then. A renewal must not win a
/// lease that has already lapsed (GANG-01 review follow-up).
pub fn live_holder_of(
    fold: &super::Fold<ReservationFold>,
    resource_id: ResourceId,
) -> Option<NodeId> {
    let now = std::time::Instant::now();
    fold.with_state_query(|state| {
        state
            .entries
            .get(&resource_id)
            .filter(|entry| entry.expires_at > now)
            .and_then(|entry| entry.payload.state.holder())
    })
}

/// The fold retention a `Reserved` entry needs to outlive its own
/// deadline (GANG-01): `Some(secs)` to sign into the announcement's
/// `ttl_secs`, or `None` when [`ReservationFold::DEFAULT_TTL`] already
/// covers it. The default is 30 s, independent of `until_unix_us`, so a
/// 60 s reservation used to vanish at 30 s and a second claimant could
/// take a resource still reserved. At most
/// [`ReservationFold::MAX_TTL`], which no fold exceeds: a holder that
/// needs longer reserves again before that.
#[cfg_attr(verus_only, verus_spec())]
pub(crate) fn reservation_ttl_secs(until_unix_us: u64) -> Option<u32> {
    ttl_secs_at(until_unix_us, current_timestamp_micros())
}

/// [`reservation_ttl_secs`] when the clock shows `now_unix_us`.
#[cfg_attr(verus_only, verus_spec(r =>
    ensures outlives(r, until_unix_us, now_unix_us, secs_of(<ReservationFold as FoldKind>::DEFAULT_TTL), MAX_TTL_SECS),
))]
fn ttl_secs_at(until_unix_us: u64, now_unix_us: u64) -> Option<u32> {
    let remaining_secs = until_unix_us
        .saturating_sub(now_unix_us)
        .div_ceil(1_000_000)
        + 1;
    if remaining_secs <= ReservationFold::DEFAULT_TTL.as_secs() {
        None
    } else if remaining_secs < MAX_TTL_SECS as u64 {
        Some(remaining_secs as u32)
    } else {
        Some(MAX_TTL_SECS)
    }
}

/// [`ReservationFold::MAX_TTL`] in seconds: a day.
#[cfg_attr(verus_only, verus_verify)]
const MAX_TTL_SECS: u32 = 24 * 60 * 60;

/// Marker type for the [`FoldKind`] impl. `ReservationFold`
/// itself carries no state — that lives in the
/// [`super::Fold`] instance parameterized by this type.
#[cfg_attr(verus_only, verus_verify)]
#[derive(Debug)]
pub struct ReservationFold;

#[cfg_attr(verus_only, verus_verify)]
impl FoldKind for ReservationFold {
    /// Reserved built-in fold id `3` per the plan's
    /// "Reserved range" note in [`FoldKind::KIND_ID`].
    const KIND_ID: u16 = 3;
    const CHANNEL_PREFIX: &'static str = "fold:res:";
    /// 30-second runtime TTL — entries past this age are
    /// dropped from the primary store by the background
    /// sweeper. Distinct from the `until_unix_us` deadline on
    /// `Reserved`, which controls when a foreign publisher may
    /// take the reservation over.
    #[cfg_attr(verus_only, verifier::external_body)]
    const DEFAULT_TTL: Duration = Duration::from_secs(30);
    /// A day. A deadline or a `ttl_secs` further ahead, and a running
    /// job that nobody renews, hold a resource no longer than this.
    #[cfg_attr(verus_only, verifier::external_body)]
    const MAX_TTL: Duration = Duration::from_secs(MAX_TTL_SECS as u64);

    type Key = ResourceId;
    type Payload = ReservationAnnouncement;
    type Query = ReservationQuery;
    type Result = Vec<ReservationRow>;
    type Index = NoIndex;
    type KeyHasher = std::collections::hash_map::RandomState;

    #[cfg_attr(verus_only, verus_spec(r => ensures r == payload.resource_id))]
    fn key_for(_publisher: NodeId, payload: &Self::Payload) -> Self::Key {
        payload.resource_id
    }

    #[cfg_attr(verus_only, verifier::external_body)]
    fn build_index() -> NoIndex {
        NoIndex
    }

    /// State-machine merge — see module doc for the full table.
    #[cfg_attr(verus_only, verus_spec())]
    fn merge(
        existing: Option<&FoldEntry<Self>>,
        incoming: &SignedAnnouncement<Self::Payload>,
    ) -> MergeAction {
        merge_at(existing, incoming, current_timestamp_micros)
    }

    /// What a peer hears — see "What a peer hears" in the module doc.
    #[cfg_attr(verus_only, verus_spec())]
    fn merge_heard(
        existing: Option<&FoldEntry<Self>>,
        incoming: &SignedAnnouncement<Self::Payload>,
    ) -> MergeAction {
        merge_heard_at(existing, incoming, current_timestamp_micros)
    }

    #[cfg_attr(verus_only, verifier::external_body)]
    fn query(
        state: &FoldState<Self>,
        _index: &NoIndex,
        query: ReservationQuery,
    ) -> Vec<ReservationRow> {
        match query {
            ReservationQuery::AllFree => state
                .entries
                .iter()
                .filter(|(_, e)| e.payload.state.is_free())
                .map(|(k, e)| (*k, e.payload.state.clone()))
                .collect(),
            ReservationQuery::AllActive => state
                .entries
                .iter()
                .filter(|(_, e)| e.payload.state.is_active())
                .map(|(k, e)| (*k, e.payload.state.clone()))
                .collect(),
            ReservationQuery::HeldBy(node_id) => state
                .entries
                .iter()
                .filter(|(_, e)| e.payload.state.holder() == Some(node_id))
                .map(|(k, e)| (*k, e.payload.state.clone()))
                .collect(),
            ReservationQuery::State(resource_id) => state
                .entries
                .get(&resource_id)
                .map(|e| vec![(resource_id, e.payload.state.clone())])
                .unwrap_or_default(),
        }
    }
}

/// [`ReservationFold::merge`] with the clock injected. `now` is read only
/// when a foreign `Reserved` meets a `Reserved` entry: once its
/// `until_unix_us` has passed, a foreign publisher may take it over.
#[cfg_attr(verus_only, verus_spec(r =>
    requires now.requires(()),
    ensures (forall|at: u64| r == #[trigger] verdict(existing_of(existing), heard_of(*incoming), at))
        || exists|at: u64| #[trigger] now.ensures((), at) && r == verdict(existing_of(existing), heard_of(*incoming), at),
))]
fn merge_at(
    existing: Option<&FoldEntry<ReservationFold>>,
    incoming: &SignedAnnouncement<ReservationAnnouncement>,
    now: impl FnOnce() -> u64,
) -> MergeAction {
    let publisher = incoming.node_id;
    let Some(entry) = existing else {
        // No prior entry → the first announcement installs, as
        // over `Free`: the state machine starts from whatever the
        // publisher claims, and later transitions are gated
        // against this baseline. Like a claim of a free resource,
        // it may name only the publisher as holder.
        return if names_only(&incoming.payload.state, publisher) {
            MergeAction::Insert
        } else {
            MergeAction::Reject
        };
    };

    let same_publisher = entry.node_id == publisher;

    // Same-publisher updates: gate on generation strictly
    // monotonic (the standard anti-reorder mechanism) AND
    // legal state transition.
    if same_publisher {
        if incoming.generation <= entry.generation {
            return MergeAction::Reject;
        }
        return if legal_same_publisher(&entry.payload.state, &incoming.payload.state, publisher) {
            MergeAction::Replace
        } else {
            MergeAction::Reject
        };
    }

    // Cross-publisher transitions: no generation check (the
    // new publisher's counter is independent of the prior
    // holder's). The Ed25519 verify at dispatch time
    // already authenticated the publisher claim; here we
    // only check the state-machine legality.
    match (&entry.payload.state, &incoming.payload.state) {
        // Free (or a released acquisition) → anyone can claim it for
        // themselves. A state naming a holder must name the
        // publisher: nobody installs a claim on another node's
        // behalf (an `Activated { holder: other }` would pin the
        // island to a node that never claimed it).
        // A holderless state over a free one claims nothing and is the
        // free-to-free no-op, refused as it is for the same publisher;
        // replacing would only hand the entry to another publisher.
        (ReservationState::Free | ReservationState::Released { .. }, to) => {
            if to.holder() == Some(publisher) {
                MergeAction::Replace
            } else {
                MergeAction::Reject
            }
        }
        // Reserved{H} → only legal foreign update is a
        // takeover of an expired reservation by a fresh
        // `Reserved` from the new holder.
        (
            ReservationState::Reserved {
                until_unix_us: deadline,
                ..
            },
            ReservationState::Reserved {
                holder: new_holder, ..
            },
        ) => {
            if *new_holder == publisher && now() >= *deadline {
                MergeAction::Replace
            } else {
                MergeAction::Reject
            }
        }
        // Active{H} cannot be changed by anyone but H.
        (ReservationState::Active { .. } | ReservationState::Activated { .. }, _) => {
            MergeAction::Reject
        }
        // Reserved{H} → anything-non-Reserved by ≠H is
        // rejected; only the holder can complete or release.
        (ReservationState::Reserved { .. }, _) => MergeAction::Reject,
    }
}

/// [`ReservationFold::merge_heard`] with the clock injected, which is
/// read only over another publisher's reservation.
#[cfg_attr(verus_only, verus_spec(r =>
    requires now.requires(()),
    ensures (forall|at: u64| r == #[trigger] heard_verdict(existing_of(existing), heard_of(*incoming), at))
        || exists|at: u64| #[trigger] now.ensures((), at) && r == heard_verdict(existing_of(existing), heard_of(*incoming), at),
))]
fn merge_heard_at(
    existing: Option<&FoldEntry<ReservationFold>>,
    incoming: &SignedAnnouncement<ReservationAnnouncement>,
    now: impl FnOnce() -> u64,
) -> MergeAction {
    let publisher = incoming.node_id;
    let to = &incoming.payload.state;
    let Some(entry) = existing else {
        return merge_at(existing, incoming, now);
    };
    let from = &entry.payload.state;

    let accepted = if entry.node_id == publisher {
        incoming.generation > entry.generation && names_only(to, publisher) && !goes_back(from, to)
    } else if to.is_free() {
        match from {
            ReservationState::Free | ReservationState::Released { .. } => true,
            ReservationState::Reserved { until_unix_us, .. } => now() >= *until_unix_us,
            ReservationState::Active { .. } | ReservationState::Activated { .. } => false,
        }
    } else {
        return merge_at(existing, incoming, now);
    };
    if accepted {
        MergeAction::Replace
    } else {
        MergeAction::Reject
    }
}

/// Is `to` about an acquisition before the one running in `from`? Its
/// holder numbers them upwards, so a renewal or a release that names an
/// earlier one was signed late, by a stale copy of a claim (GANG-06).
#[cfg_attr(verus_only, verus_spec(r => ensures r == earlier_acquisition(*from, *to)))]
fn goes_back(from: &ReservationState, to: &ReservationState) -> bool {
    use ReservationState::*;
    match (from, to) {
        (
            Activated {
                acquisition: held, ..
            },
            Activated { acquisition, .. } | Released { acquisition },
        ) => acquisition < held,
        _ => false,
    }
}

/// Does this state name `publisher` as holder (if it has one)? `Free`
/// has no holder and trivially passes.
#[cfg_attr(verus_only, verus_spec(r =>
    ensures r == (held_by(*state) matches Some(h) ==> h == publisher),
))]
fn names_only(state: &ReservationState, publisher: NodeId) -> bool {
    match state.holder() {
        None => true,
        Some(h) => h == publisher,
    }
}

/// Same-publisher legal transitions. `publisher` is the actor
/// who emitted the incoming announcement; for same-publisher
/// updates the caller has already established that
/// `incoming.node_id == existing.node_id`, so any state
/// referring to a holder MUST name `publisher` (else the
/// publisher is trying to claim someone else's slot via their
/// own announcement, which is illegal).
#[cfg_attr(verus_only, verus_spec(r =>
    ensures r == (publisher_may(*from, *to) && (held_by(*to) matches Some(h) ==> h == publisher)),
))]
fn legal_same_publisher(from: &ReservationState, to: &ReservationState, publisher: NodeId) -> bool {
    if !names_only(to, publisher) {
        // Publisher trying to install a state with a foreign
        // holder via their own announcement. Reject — holder
        // claims must match the publisher identity.
        return false;
    }

    use ReservationState::*;
    match (from, to) {
        // Free → Free is a no-op (Reject keeps the gauge
        // honest; no metric churn). A released acquisition is free,
        // and releasing what is not held releases nothing.
        (Free | Released { .. }, Free | Released { .. }) => false,
        // Free → Reserved / Active: same publisher claiming a
        // free resource.
        (Free | Released { .. }, Reserved { .. } | Active { .. } | Activated { .. }) => true,
        // A reservation is released with `Free`; `Released` names an
        // acquisition, and a reservation has none.
        (Reserved { .. }, Released { .. }) => false,
        // Reserved → anything else by the holder is fine (extend,
        // start, release).
        (Reserved { .. }, _) => true,
        // GANG-06: an acquisition is renewed, or its job swapped, only
        // under the same acquisition, and only a `Released` naming it
        // frees it. A plain `Free`, or a release naming another
        // acquisition (a delayed or duplicate release of an earlier
        // one), is refused, so it cannot free its successor.
        (
            Activated {
                acquisition: held, ..
            },
            Activated { acquisition, .. } | Released { acquisition },
        ) => held == acquisition,
        (Activated { .. }, Free | Reserved { .. } | Active { .. }) => false,
        // A legacy `Active` entry moves to the acquisition form under
        // its holder; it is never released by name.
        (Active { .. }, Activated { .. }) => true,
        (Active { .. }, Released { .. }) => false,
        // Active → Free: complete.
        (Active { .. }, Free) => true,
        // Active → Active: heartbeat / job_id swap by the
        // holder is allowed (operators legitimately mutate
        // job_id when a single reservation drives sequential
        // jobs).
        (Active { .. }, Active { .. }) => true,
        // Active → Reserved: illegal backward transition. A
        // holder must release (Active → Free) before re-
        // reserving.
        (Active { .. }, Reserved { .. }) => false,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use super::*;
    use crate::adapter::net::behavior::fold::{
        ApplyOutcome, EnvelopeMeta, Fold, FoldRegistry, SignedAnnouncement,
    };
    use crate::adapter::net::identity::EntityKeypair;

    /// Build a reservation announcement signed by `keypair`,
    /// claiming `node_id` as the publisher. The keypair's
    /// `EntityId` is what the dispatch path's `verify` checks;
    /// the `node_id` is the routing-layer publisher claim that
    /// merge rules compare against.
    fn sign_res(
        keypair: &EntityKeypair,
        node_id: NodeId,
        generation: u64,
        resource_id: ResourceId,
        state: ReservationState,
    ) -> SignedAnnouncement<ReservationAnnouncement> {
        SignedAnnouncement::sign(
            keypair,
            ReservationFold::KIND_ID,
            0, // class (pool) — currently unused; the wire field is reserved
            node_id,
            generation,
            EnvelopeMeta::default(),
            ReservationAnnouncement { resource_id, state },
        )
        .expect("sign succeeds")
    }

    /// Build a Fold<ReservationFold> with the background sweeper
    /// disabled — tests drive state synchronously without
    /// relying on the runtime's scheduler.
    fn new_fold() -> Fold<ReservationFold> {
        Fold::with_sweep_interval(Duration::ZERO)
    }

    fn fresh_deadline_us() -> u64 {
        current_timestamp_micros() + 60_000_000
    }

    fn expired_deadline_us() -> u64 {
        // SystemTime::now() may be near 0 in some sandboxed test
        // environments, so saturate at 0.
        current_timestamp_micros().saturating_sub(60_000_000)
    }

    // ----------------------------------------------------------
    // First-time installs: no prior entry, any state naming its
    // publisher (or no holder) lands.
    // ----------------------------------------------------------

    #[test]
    fn first_announcement_installs_regardless_of_state() {
        let fold = new_fold();
        let kp = EntityKeypair::generate();
        for (i, state) in [
            ReservationState::Free,
            ReservationState::Reserved {
                holder: 0xA,
                until_unix_us: fresh_deadline_us(),
            },
            ReservationState::Active {
                holder: 0xA,
                job_id: 7,
            },
        ]
        .into_iter()
        .enumerate()
        {
            let outcome = fold
                .apply(sign_res(&kp, 0xA, 1, i as u64, state))
                .expect("apply");
            assert_eq!(outcome, ApplyOutcome::Inserted);
        }
        assert_eq!(fold.metrics().applies_inserted(), 3);
    }

    /// Nobody installs a claim on another node's behalf. Over no entry,
    /// `Free` or `Released`, a state naming a holder other than its
    /// publisher is refused. Before the fix the cross-publisher arm
    /// replaced a free entry unconditionally, so after A released, B
    /// could install `Activated { holder: A }` and pin the resource to a
    /// node that never claimed it.
    #[test]
    fn a_claim_naming_another_holder_is_refused() {
        let fold = new_fold();
        let (kp_a, kp_b) = (EntityKeypair::generate(), EntityKeypair::generate());
        let r = 0x55;
        assert_eq!(
            fold.apply(sign_res(&kp_b, 0xB, 1, r, activated(0xA, 1)))
                .unwrap(),
            ApplyOutcome::Rejected,
            "over no entry"
        );

        // A commits acquisition 2 and releases it.
        fold.apply(sign_res(&kp_a, 0xA, 2, r, activated(0xA, 2)))
            .unwrap();
        assert_eq!(
            fold.apply(sign_res(
                &kp_a,
                0xA,
                3,
                r,
                ReservationState::Released { acquisition: 2 }
            ))
            .unwrap(),
            ApplyOutcome::Replaced
        );
        for state in [
            activated(0xA, 5),
            activated(0xC, 5),
            ReservationState::Reserved {
                holder: 0xA,
                until_unix_us: fresh_deadline_us(),
            },
            ReservationState::Active {
                holder: 0xA,
                job_id: 7,
            },
            // Holderless: the free-to-free no-op, from another publisher.
            ReservationState::Free,
            ReservationState::Released { acquisition: 9 },
        ] {
            assert_eq!(
                fold.apply(sign_res(&kp_b, 0xB, 1, r, state.clone()))
                    .unwrap(),
                ApplyOutcome::Rejected,
                "B cannot install {state:?} over A's release"
            );
        }
        // B may still claim it for itself.
        assert_eq!(
            fold.apply(sign_res(&kp_b, 0xB, 1, r, activated(0xB, 5)))
                .unwrap(),
            ApplyOutcome::Replaced
        );
    }

    // ----------------------------------------------------------
    // Acquisitions (GANG-06).
    // ----------------------------------------------------------

    fn activated(holder: NodeId, acquisition: u64) -> ReservationState {
        ReservationState::Activated {
            holder,
            job_id: 7,
            acquisition,
        }
    }

    /// BUG_AUDIT_2026_11_14 GANG-06, at the fold: an acquisition is
    /// renewed and released only under its own number. A release naming
    /// an earlier acquisition, and a plain `Free`, are refused, so a
    /// release left over from an earlier acquisition cannot free a later
    /// one. Before the fix a running entry carried no acquisition and
    /// any later `Free` from its holder freed it.
    #[test]
    fn only_a_release_naming_the_current_acquisition_frees_it() {
        let fold = new_fold();
        let kp = EntityKeypair::generate();
        let r = 0x77;
        // Acquisition 2, released; acquisition 4 committed after it.
        fold.apply(sign_res(&kp, 0xA, 2, r, activated(0xA, 2)))
            .unwrap();
        assert_eq!(
            fold.apply(sign_res(
                &kp,
                0xA,
                3,
                r,
                ReservationState::Released { acquisition: 2 }
            ))
            .unwrap(),
            ApplyOutcome::Replaced
        );
        assert!(fold.query(ReservationQuery::State(r))[0].1.is_free());
        fold.apply(sign_res(&kp, 0xA, 4, r, activated(0xA, 4)))
            .unwrap();

        // A duplicate or delayed release of acquisition 2 is refused.
        assert_eq!(
            fold.apply(sign_res(
                &kp,
                0xA,
                5,
                r,
                ReservationState::Released { acquisition: 2 }
            ))
            .unwrap(),
            ApplyOutcome::Rejected
        );
        // So is a plain Free, and a renewal under another acquisition.
        assert_eq!(
            fold.apply(sign_res(&kp, 0xA, 6, r, ReservationState::Free))
                .unwrap(),
            ApplyOutcome::Rejected
        );
        assert_eq!(
            fold.apply(sign_res(&kp, 0xA, 7, r, activated(0xA, 2)))
                .unwrap(),
            ApplyOutcome::Rejected
        );
        assert_eq!(
            fold.query(ReservationQuery::State(r))[0].1,
            activated(0xA, 4)
        );

        // The current acquisition renews and releases.
        assert_eq!(
            fold.apply(sign_res(&kp, 0xA, 8, r, activated(0xA, 4)))
                .unwrap(),
            ApplyOutcome::Replaced
        );
        assert_eq!(
            fold.apply(sign_res(
                &kp,
                0xA,
                9,
                r,
                ReservationState::Released { acquisition: 4 }
            ))
            .unwrap(),
            ApplyOutcome::Replaced
        );
        assert!(fold
            .query(ReservationQuery::AllFree)
            .iter()
            .any(|(id, _)| *id == r));
        assert!(fold.query(ReservationQuery::AllActive).is_empty());
    }

    /// A running acquisition belongs to its holder alone.
    #[test]
    fn a_foreign_publisher_cannot_touch_an_acquisition() {
        let fold = new_fold();
        let kp = EntityKeypair::generate();
        let r = 0x78;
        fold.apply(sign_res(&kp, 0xA, 2, r, activated(0xA, 2)))
            .unwrap();
        for state in [
            ReservationState::Released { acquisition: 2 },
            ReservationState::Free,
            activated(0xB, 9),
        ] {
            assert_eq!(
                fold.apply(sign_res(&kp, 0xB, 10, r, state)).unwrap(),
                ApplyOutcome::Rejected
            );
        }
        assert_eq!(fold.query(ReservationQuery::HeldBy(0xA)).len(), 1);
    }

    /// The new variants are appended, so the existing ones keep their
    /// postcard indices on the wire: an older node still decodes every
    /// state it knows.
    #[test]
    fn existing_reservation_states_keep_their_wire_indices() {
        let index = |state: &ReservationState| postcard::to_allocvec(state).unwrap()[0];
        assert_eq!(index(&ReservationState::Free), 0);
        assert_eq!(
            index(&ReservationState::Reserved {
                holder: 1,
                until_unix_us: 1
            }),
            1
        );
        assert_eq!(
            index(&ReservationState::Active {
                holder: 1,
                job_id: 1
            }),
            2
        );
        assert_eq!(index(&activated(1, 1)), 3);
        assert_eq!(index(&ReservationState::Released { acquisition: 1 }), 4);
        assert_eq!(
            postcard::to_allocvec(&ReservationState::Released { acquisition: 0x2A }).unwrap(),
            vec![4, 0x2A]
        );
    }

    // ----------------------------------------------------------
    // Same-publisher legal transitions.
    // ----------------------------------------------------------

    #[test]
    fn holder_can_reserve_then_activate_then_release() {
        let fold = new_fold();
        let kp = EntityKeypair::generate();
        let r = 0x99;

        // Start: nothing.
        // gen=1: Reserved{0xA}.
        let outcome = fold
            .apply(sign_res(
                &kp,
                0xA,
                1,
                r,
                ReservationState::Reserved {
                    holder: 0xA,
                    until_unix_us: fresh_deadline_us(),
                },
            ))
            .unwrap();
        assert_eq!(outcome, ApplyOutcome::Inserted);

        // gen=2: holder extends. Replace.
        let outcome = fold
            .apply(sign_res(
                &kp,
                0xA,
                2,
                r,
                ReservationState::Reserved {
                    holder: 0xA,
                    until_unix_us: fresh_deadline_us() + 10_000_000,
                },
            ))
            .unwrap();
        assert_eq!(outcome, ApplyOutcome::Replaced);

        // gen=3: holder starts the job → Active.
        let outcome = fold
            .apply(sign_res(
                &kp,
                0xA,
                3,
                r,
                ReservationState::Active {
                    holder: 0xA,
                    job_id: 42,
                },
            ))
            .unwrap();
        assert_eq!(outcome, ApplyOutcome::Replaced);

        // gen=4: holder bumps the job_id (sequential job on
        // the same reservation). Legal heartbeat shape.
        let outcome = fold
            .apply(sign_res(
                &kp,
                0xA,
                4,
                r,
                ReservationState::Active {
                    holder: 0xA,
                    job_id: 43,
                },
            ))
            .unwrap();
        assert_eq!(outcome, ApplyOutcome::Replaced);

        // gen=5: holder releases.
        let outcome = fold
            .apply(sign_res(&kp, 0xA, 5, r, ReservationState::Free))
            .unwrap();
        assert_eq!(outcome, ApplyOutcome::Replaced);

        // Final state: Free.
        let q = fold.query(ReservationQuery::State(r));
        assert_eq!(q, vec![(r, ReservationState::Free)]);
    }

    #[test]
    fn holder_cannot_transition_active_back_to_reserved() {
        // Backward transition is illegal — operators must
        // release first, then re-reserve.
        let fold = new_fold();
        let kp = EntityKeypair::generate();
        let r = 0x77;

        fold.apply(sign_res(
            &kp,
            0xA,
            1,
            r,
            ReservationState::Active {
                holder: 0xA,
                job_id: 1,
            },
        ))
        .unwrap();

        let outcome = fold
            .apply(sign_res(
                &kp,
                0xA,
                2,
                r,
                ReservationState::Reserved {
                    holder: 0xA,
                    until_unix_us: fresh_deadline_us(),
                },
            ))
            .unwrap();
        assert_eq!(outcome, ApplyOutcome::Rejected);

        // Active state must survive the rejected backward
        // transition.
        let q = fold.query(ReservationQuery::State(r));
        assert_eq!(
            q,
            vec![(
                r,
                ReservationState::Active {
                    holder: 0xA,
                    job_id: 1
                }
            )]
        );
    }

    #[test]
    fn publisher_cannot_install_state_naming_a_different_holder() {
        // The publisher's own announcement can't install a
        // Reserved{holder=B} from publisher=A. This guards
        // against a publisher claiming a resource on someone
        // else's behalf — the signature only authenticates
        // identity, not authorization to act on behalf of B.
        let fold = new_fold();
        let kp = EntityKeypair::generate();
        let r = 0x55;

        let outcome = fold
            .apply(sign_res(
                &kp,
                0xA,
                1,
                r,
                ReservationState::Reserved {
                    holder: 0xB,
                    until_unix_us: fresh_deadline_us(),
                },
            ))
            .unwrap();
        // Refused even as the first install: a claim of a free
        // resource names its publisher, whether or not an entry
        // exists yet (an absent entry and a `Free` one are the
        // same resource state).
        assert_eq!(outcome, ApplyOutcome::Rejected);
        assert!(fold.query(ReservationQuery::State(r)).is_empty());

        // A claims it for itself, then tries to UPDATE to
        // Reserved{holder=C} — illegal: the same publisher
        // installing a state whose holder is not A.
        fold.apply(sign_res(
            &kp,
            0xA,
            1,
            r,
            ReservationState::Reserved {
                holder: 0xA,
                until_unix_us: fresh_deadline_us(),
            },
        ))
        .unwrap();
        let outcome = fold
            .apply(sign_res(
                &kp,
                0xA,
                2,
                r,
                ReservationState::Reserved {
                    holder: 0xC,
                    until_unix_us: fresh_deadline_us(),
                },
            ))
            .unwrap();
        assert_eq!(outcome, ApplyOutcome::Rejected);
    }

    #[test]
    fn stale_generation_from_same_publisher_is_rejected() {
        let fold = new_fold();
        let kp = EntityKeypair::generate();
        let r = 0x33;

        fold.apply(sign_res(
            &kp,
            0xA,
            5,
            r,
            ReservationState::Reserved {
                holder: 0xA,
                until_unix_us: fresh_deadline_us(),
            },
        ))
        .unwrap();

        // Replay at gen=5 → rejected.
        let outcome = fold
            .apply(sign_res(
                &kp,
                0xA,
                5,
                r,
                ReservationState::Reserved {
                    holder: 0xA,
                    until_unix_us: fresh_deadline_us() + 100,
                },
            ))
            .unwrap();
        assert_eq!(outcome, ApplyOutcome::Rejected);

        // Lower gen=4 → rejected.
        let outcome = fold
            .apply(sign_res(&kp, 0xA, 4, r, ReservationState::Free))
            .unwrap();
        assert_eq!(outcome, ApplyOutcome::Rejected);
    }

    // ----------------------------------------------------------
    // Cross-publisher rules.
    // ----------------------------------------------------------

    #[test]
    fn foreign_publisher_can_claim_a_free_resource() {
        let fold = new_fold();
        let kp_a = EntityKeypair::generate();
        let kp_b = EntityKeypair::generate();
        let r = 0x11;
        // Sample the deadline ONCE so the apply and the query
        // expectation compare the same micros value — re-
        // sampling `fresh_deadline_us()` between sign and
        // assertion lets the wall clock drift the byte-level
        // shape and fails the equality check.
        let deadline = fresh_deadline_us();

        // A publishes Free.
        fold.apply(sign_res(&kp_a, 0xA, 1, r, ReservationState::Free))
            .unwrap();

        // B claims it via Reserved{holder=B}.
        let outcome = fold
            .apply(sign_res(
                &kp_b,
                0xB,
                1,
                r,
                ReservationState::Reserved {
                    holder: 0xB,
                    until_unix_us: deadline,
                },
            ))
            .unwrap();
        assert_eq!(outcome, ApplyOutcome::Replaced);

        let q = fold.query(ReservationQuery::State(r));
        assert_eq!(
            q[0].1,
            ReservationState::Reserved {
                holder: 0xB,
                until_unix_us: deadline,
            }
        );
    }

    #[test]
    fn foreign_publisher_cannot_steal_a_fresh_reservation() {
        let fold = new_fold();
        let kp_a = EntityKeypair::generate();
        let kp_b = EntityKeypair::generate();
        let r = 0x22;

        // A reserves with a fresh deadline.
        fold.apply(sign_res(
            &kp_a,
            0xA,
            1,
            r,
            ReservationState::Reserved {
                holder: 0xA,
                until_unix_us: fresh_deadline_us(),
            },
        ))
        .unwrap();

        // B tries to claim it — rejected, still held.
        let outcome = fold
            .apply(sign_res(
                &kp_b,
                0xB,
                1,
                r,
                ReservationState::Reserved {
                    holder: 0xB,
                    until_unix_us: fresh_deadline_us(),
                },
            ))
            .unwrap();
        assert_eq!(outcome, ApplyOutcome::Rejected);

        // A still holds.
        let q = fold.query(ReservationQuery::State(r));
        assert_eq!(q[0].1.holder(), Some(0xA));
    }

    #[test]
    fn foreign_publisher_can_take_over_an_expired_reservation() {
        // The reservation's `until_unix_us` is in the past →
        // B's claim is now legal.
        let fold = new_fold();
        let kp_a = EntityKeypair::generate();
        let kp_b = EntityKeypair::generate();
        let r = 0x44;

        fold.apply(sign_res(
            &kp_a,
            0xA,
            1,
            r,
            ReservationState::Reserved {
                holder: 0xA,
                until_unix_us: expired_deadline_us(),
            },
        ))
        .unwrap();

        let outcome = fold
            .apply(sign_res(
                &kp_b,
                0xB,
                1,
                r,
                ReservationState::Reserved {
                    holder: 0xB,
                    until_unix_us: fresh_deadline_us(),
                },
            ))
            .unwrap();
        assert_eq!(outcome, ApplyOutcome::Replaced);

        let q = fold.query(ReservationQuery::State(r));
        assert_eq!(q[0].1.holder(), Some(0xB));
    }

    #[test]
    fn foreign_publisher_cannot_release_someone_elses_reservation() {
        // Third-party release would silently free a resource
        // the rightful holder is still working with — security
        // boundary.
        let fold = new_fold();
        let kp_a = EntityKeypair::generate();
        let kp_b = EntityKeypair::generate();
        let r = 0x66;

        fold.apply(sign_res(
            &kp_a,
            0xA,
            1,
            r,
            ReservationState::Reserved {
                holder: 0xA,
                until_unix_us: fresh_deadline_us(),
            },
        ))
        .unwrap();

        let outcome = fold
            .apply(sign_res(&kp_b, 0xB, 1, r, ReservationState::Free))
            .unwrap();
        assert_eq!(outcome, ApplyOutcome::Rejected);
    }

    #[test]
    fn foreign_publisher_cannot_change_active_state() {
        // Active is strictly holder-controlled — only A can
        // release / extend / heartbeat A's active reservation.
        let fold = new_fold();
        let kp_a = EntityKeypair::generate();
        let kp_b = EntityKeypair::generate();
        let r = 0x88;

        fold.apply(sign_res(
            &kp_a,
            0xA,
            1,
            r,
            ReservationState::Active {
                holder: 0xA,
                job_id: 7,
            },
        ))
        .unwrap();

        // B tries to release — rejected.
        let outcome = fold
            .apply(sign_res(&kp_b, 0xB, 1, r, ReservationState::Free))
            .unwrap();
        assert_eq!(outcome, ApplyOutcome::Rejected);

        // B tries to take over via Reserved — rejected (Active
        // cannot be foreign-overridden even if expired; there's
        // no "deadline" on Active).
        let outcome = fold
            .apply(sign_res(
                &kp_b,
                0xB,
                1,
                r,
                ReservationState::Reserved {
                    holder: 0xB,
                    until_unix_us: fresh_deadline_us(),
                },
            ))
            .unwrap();
        assert_eq!(outcome, ApplyOutcome::Rejected);
    }

    // ----------------------------------------------------------
    // Concurrent-claim semantics: deterministic winner via
    // apply-order. Whoever's apply reaches Replace first
    // becomes the holder; the loser sees the post-replace
    // state and gets Rejected (not-Free anymore).
    // ----------------------------------------------------------

    #[test]
    fn first_claim_wins_on_concurrent_reservation() {
        let fold = new_fold();
        let kp_a = EntityKeypair::generate();
        let kp_b = EntityKeypair::generate();
        let r = 0xAA;

        // Both A and B see Free, both attempt Reserved. The
        // fold's `apply` serializes on the state write lock —
        // whoever lands first wins, the other is rejected.
        fold.apply(sign_res(&kp_a, 0xA, 1, r, ReservationState::Free))
            .unwrap();

        // A reserves first.
        let outcome_a = fold
            .apply(sign_res(
                &kp_a,
                0xA,
                2,
                r,
                ReservationState::Reserved {
                    holder: 0xA,
                    until_unix_us: fresh_deadline_us(),
                },
            ))
            .unwrap();
        assert_eq!(outcome_a, ApplyOutcome::Replaced);

        // B sees the reserved-by-A state, tries to claim →
        // Rejected.
        let outcome_b = fold
            .apply(sign_res(
                &kp_b,
                0xB,
                1,
                r,
                ReservationState::Reserved {
                    holder: 0xB,
                    until_unix_us: fresh_deadline_us(),
                },
            ))
            .unwrap();
        assert_eq!(outcome_b, ApplyOutcome::Rejected);
    }

    // ----------------------------------------------------------
    // TTL-driven entry expiry: the fold runtime sweeps entries
    // past `expires_at`. A reservation with very short
    // `ttl_secs` falls out of the store entirely, distinct
    // from the `until_unix_us` takeover mechanism.
    // ----------------------------------------------------------

    #[test]
    fn runtime_ttl_sweeps_stale_reservation_entries() {
        let fold = new_fold();
        let kp = EntityKeypair::generate();
        let r = 0xCC;

        // Build an announcement with ttl_secs=0 so the runtime
        // marks it expired immediately.
        let ann = SignedAnnouncement::sign(
            &kp,
            ReservationFold::KIND_ID,
            0,
            0xA,
            1,
            EnvelopeMeta {
                ttl_secs: Some(0),
                ..Default::default()
            },
            ReservationAnnouncement {
                resource_id: r,
                state: ReservationState::Reserved {
                    holder: 0xA,
                    until_unix_us: fresh_deadline_us(),
                },
            },
        )
        .unwrap();
        fold.apply(ann).unwrap();

        assert_eq!(fold.metrics().entries(), 1);
        std::thread::sleep(Duration::from_millis(10));
        let n = fold.sweep_expired_now();
        assert_eq!(n, 1);
        assert_eq!(fold.metrics().entries(), 0);
        assert_eq!(fold.metrics().expiries(), 1);
    }

    // ----------------------------------------------------------
    // Query variants.
    // ----------------------------------------------------------

    #[test]
    fn query_returns_only_free_resources_for_all_free() {
        let fold = new_fold();
        let kp = EntityKeypair::generate();
        fold.apply(sign_res(&kp, 0xA, 1, 1, ReservationState::Free))
            .unwrap();
        fold.apply(sign_res(
            &kp,
            0xA,
            1,
            2,
            ReservationState::Reserved {
                holder: 0xA,
                until_unix_us: fresh_deadline_us(),
            },
        ))
        .unwrap();
        fold.apply(sign_res(
            &kp,
            0xA,
            1,
            3,
            ReservationState::Active {
                holder: 0xA,
                job_id: 7,
            },
        ))
        .unwrap();
        fold.apply(sign_res(&kp, 0xA, 1, 4, ReservationState::Free))
            .unwrap();

        let free: Vec<_> = fold
            .query(ReservationQuery::AllFree)
            .into_iter()
            .map(|(id, _)| id)
            .collect::<std::collections::HashSet<_>>()
            .into_iter()
            .collect();
        let mut sorted = free;
        sorted.sort();
        assert_eq!(sorted, vec![1, 4]);
    }

    #[test]
    fn query_returns_only_active_resources_for_all_active() {
        let fold = new_fold();
        let kp = EntityKeypair::generate();
        fold.apply(sign_res(&kp, 0xA, 1, 1, ReservationState::Free))
            .unwrap();
        fold.apply(sign_res(
            &kp,
            0xA,
            1,
            2,
            ReservationState::Active {
                holder: 0xA,
                job_id: 7,
            },
        ))
        .unwrap();
        fold.apply(sign_res(
            &kp,
            0xA,
            1,
            3,
            ReservationState::Active {
                holder: 0xA,
                job_id: 8,
            },
        ))
        .unwrap();

        let active_ids: std::collections::HashSet<_> = fold
            .query(ReservationQuery::AllActive)
            .into_iter()
            .map(|(id, _)| id)
            .collect();
        assert_eq!(active_ids, [2, 3].into_iter().collect());
    }

    #[test]
    fn query_held_by_finds_reserved_and_active_resources() {
        let fold = new_fold();
        let kp_a = EntityKeypair::generate();
        let kp_b = EntityKeypair::generate();

        fold.apply(sign_res(
            &kp_a,
            0xA,
            1,
            1,
            ReservationState::Reserved {
                holder: 0xA,
                until_unix_us: fresh_deadline_us(),
            },
        ))
        .unwrap();
        fold.apply(sign_res(
            &kp_a,
            0xA,
            1,
            2,
            ReservationState::Active {
                holder: 0xA,
                job_id: 7,
            },
        ))
        .unwrap();
        fold.apply(sign_res(
            &kp_b,
            0xB,
            1,
            3,
            ReservationState::Reserved {
                holder: 0xB,
                until_unix_us: fresh_deadline_us(),
            },
        ))
        .unwrap();

        let held_by_a: std::collections::HashSet<_> = fold
            .query(ReservationQuery::HeldBy(0xA))
            .into_iter()
            .map(|(id, _)| id)
            .collect();
        assert_eq!(held_by_a, [1, 2].into_iter().collect());

        let held_by_b: Vec<_> = fold
            .query(ReservationQuery::HeldBy(0xB))
            .into_iter()
            .map(|(id, _)| id)
            .collect();
        assert_eq!(held_by_b, vec![3]);
    }

    #[test]
    fn reservation_fold_plugs_into_registry_and_dispatches_signed_envelopes() {
        // The runtime is fold-agnostic; this confirms
        // ReservationFold composes with the FoldRegistry +
        // dispatch path on top.
        let registry = FoldRegistry::new();
        let fold: Arc<Fold<ReservationFold>> = Arc::new(new_fold());
        registry.register(fold.clone());

        let kp = EntityKeypair::generate();
        // Dispatch verifies the publisher-binding, so an honest
        // envelope must carry the signer's own node_id.
        let nid = kp.entity_id().node_id();
        let ann = sign_res(
            &kp,
            nid,
            1,
            0x123,
            ReservationState::Reserved {
                holder: nid,
                until_unix_us: fresh_deadline_us(),
            },
        );
        let bytes = ann.encode().expect("encode");
        let outcome = registry.dispatch(&bytes, kp.entity_id()).expect("dispatch");
        assert_eq!(outcome, ApplyOutcome::Inserted);
    }

    /// `apply` keeps an announcement if and only if `merge` takes it, and
    /// `apply_heard` if and only if `merge_heard` does. They are otherwise
    /// without effect: what `proofs/reservation` takes for granted of them.
    /// Over random announcements for a few resources.
    #[test]
    fn apply_does_what_merge_says() {
        use rand::{RngExt, SeedableRng};
        let mut rng = rand::rngs::StdRng::seed_from_u64(0x5EED);
        let fold = new_fold();
        let mut taken = 0;
        for _ in 0..20_000 {
            let node = rng.random_range(1..4u64);
            let holder = if rng.random_ratio(9, 10) { node } else { 1 };
            let state = match rng.random_range(0..5) {
                0 => ReservationState::Free,
                1 => ReservationState::Reserved {
                    holder,
                    until_unix_us: [fresh_deadline_us(), expired_deadline_us()]
                        [rng.random_range(0..2usize)],
                },
                2 => ReservationState::Active { holder, job_id: 7 },
                3 => activated(holder, rng.random_range(1..3)),
                _ => ReservationState::Released {
                    acquisition: rng.random_range(1..3),
                },
            };
            let resource_id = rng.random_range(0..3);
            let ann = SignedAnnouncement::placeholder(
                ReservationFold::KIND_ID,
                0,
                node,
                rng.random_range(0..40),
                EnvelopeMeta::default(),
                ReservationAnnouncement { resource_id, state },
            );
            let entry = |id| {
                fold.with_state(|s| {
                    s.entries
                        .get(&id)
                        .map(|e| (e.node_id, e.generation, e.payload.clone()))
                })
            };
            let before = [entry(0), entry(1), entry(2)];
            let heard = rng.random_ratio(1, 2);
            let verdict = fold.with_state(|s| {
                let existing = s.entries.get(&ann.payload.resource_id);
                if heard {
                    ReservationFold::merge_heard(existing, &ann)
                } else {
                    ReservationFold::merge(existing, &ann)
                }
            });
            let outcome = if heard {
                fold.apply_heard(ann.clone())
            } else {
                fold.apply(ann.clone())
            };
            let mut after = before;
            if ann.generation == 0 {
                assert!(outcome.is_err());
            } else {
                let expected = match verdict {
                    MergeAction::Insert => ApplyOutcome::Inserted,
                    MergeAction::Replace => ApplyOutcome::Replaced,
                    MergeAction::Reject => ApplyOutcome::Rejected,
                };
                assert_eq!(outcome.expect("apply"), expected);
                if verdict != MergeAction::Reject {
                    taken += 1;
                    after[resource_id as usize] = Some((ann.node_id, ann.generation, ann.payload));
                }
            }
            assert_eq!([entry(0), entry(1), entry(2)], after);
            // Start again now and then: generations only rise.
            if rng.random_ratio(1, 50) {
                fold.evict_node(node, "test");
            }
        }
        assert!(taken > 1_000, "{taken} were taken");
    }

    // ----------------------------------------------------------
    // What a peer hears: late, twice, out of order, or not at all.
    // ----------------------------------------------------------

    fn say(
        node: NodeId,
        generation: u64,
        state: ReservationState,
    ) -> SignedAnnouncement<ReservationAnnouncement> {
        SignedAnnouncement::placeholder(
            ReservationFold::KIND_ID,
            0,
            node,
            generation,
            EnvelopeMeta::default(),
            ReservationAnnouncement {
                resource_id: 7,
                state,
            },
        )
    }

    fn reserved(holder: NodeId, until_unix_us: u64) -> ReservationState {
        ReservationState::Reserved {
            holder,
            until_unix_us,
        }
    }

    /// The publisher, generation and state a peer ends with.
    fn after_hearing(
        anns: &[&SignedAnnouncement<ReservationAnnouncement>],
    ) -> (NodeId, u64, ReservationState) {
        let fold = new_fold();
        for ann in anns {
            fold.apply_heard((*ann).clone()).expect("heard");
        }
        kept(&fold)
    }

    fn kept(fold: &Fold<ReservationFold>) -> (NodeId, u64, ReservationState) {
        fold.with_state(|s| {
            let e = &s.entries[&7];
            (e.node_id, e.generation, e.payload.state.clone())
        })
    }

    #[test]
    fn a_release_heard_before_its_reservation_still_releases() {
        let until = fresh_deadline_us();
        let r1 = say(1, 1, reserved(1, until));
        let f2 = say(1, 2, ReservationState::Free);
        let r3 = say(1, 3, reserved(1, until));
        let f4 = say(1, 4, ReservationState::Free);
        assert_eq!(after_hearing(&[&r1, &f2, &f4, &r3]).1, 4);
        // The first reservation lost, or everything the wrong way round.
        assert_eq!(after_hearing(&[&f2, &f4, &r3]).1, 4);
        assert_eq!(after_hearing(&[&f4, &r3, &f2, &r1]).1, 4);

        // Another node had it before, and freed it or let it run out.
        let free = say(2, 9, ReservationState::Free);
        assert_eq!(after_hearing(&[&free, &f4, &r3]).1, 4);
        let ran_out = say(2, 9, reserved(2, expired_deadline_us()));
        assert_eq!(after_hearing(&[&ran_out, &f4, &r3]).1, 4);

        // The same for an acquisition.
        let a3 = say(1, 3, activated(1, 3));
        let d4 = say(1, 4, ReservationState::Released { acquisition: 3 });
        assert_eq!(after_hearing(&[&free, &d4, &a3]).1, 4);
    }

    #[test]
    fn a_reservation_heard_before_the_release_before_it_is_kept() {
        let a1 = say(1, 1, activated(1, 1));
        let d2 = say(1, 2, ReservationState::Released { acquisition: 1 });
        let r3 = say(1, 3, reserved(1, fresh_deadline_us()));
        for heard in [vec![&a1, &r3, &d2], vec![&a1, &r3], vec![&r3, &d2, &a1]] {
            assert_eq!(after_hearing(&heard).1, 3);
        }
        // So nobody else gets the resource before the deadline.
        let fold = new_fold();
        for ann in [a1, r3, d2] {
            fold.apply_heard(ann).expect("heard");
        }
        let other = say(9, 1, reserved(9, fresh_deadline_us()));
        assert_eq!(fold.apply_heard(other).unwrap(), ApplyOutcome::Rejected);
    }

    /// Two nodes reserve a free resource at the same time. Each peer keeps
    /// the one it hears first, through any number of renewals, until one of
    /// the two gives up. "Two nodes that claim at the same time" in the
    /// module docs says why there is no tie-break.
    #[test]
    fn two_claims_at_once_split_the_views_until_one_gives_up() {
        let until = fresh_deadline_us();
        let (a, b) = (
            |generation| say(1, generation, reserved(1, until)),
            |generation| say(2, generation, reserved(2, until)),
        );
        let (one, other) = (new_fold(), new_fold());
        let hear = |ann: SignedAnnouncement<_>| {
            for fold in [&one, &other] {
                fold.apply_heard(ann.clone()).expect("heard");
            }
        };
        one.apply_heard(a(1)).expect("heard");
        other.apply_heard(b(1)).expect("heard");
        hear(b(1));
        hear(a(1));
        for generation in 2..20 {
            hear(a(generation));
            hear(b(generation));
        }
        assert_eq!((kept(&one).0, kept(&other).0), (1, 2));

        // At its deadline `a` can be replaced where it was believed.
        let late = |now| one.with_state(|s| merge_heard_at(s.entries.get(&7), &b(20), || now));
        assert_eq!(late(until - 1), MergeAction::Reject);
        assert_eq!(late(until), MergeAction::Replace);

        // Or it releases: the next renewal of `b` is taken by both.
        hear(say(1, 20, ReservationState::Free));
        hear(b(21));
        assert_eq!((kept(&one).0, kept(&other).0), (2, 2));
    }

    /// Whatever id, generation and deadline a claimant picks, it does not
    /// get a resource that another node holds. A tie-break would let it.
    #[test]
    fn no_choice_of_numbers_takes_a_reservation() {
        const HOLDER: NodeId = 1 << 40;
        for state in [reserved(HOLDER, fresh_deadline_us()), activated(HOLDER, 5)] {
            let fold = new_fold();
            fold.apply_heard(say(HOLDER, 5, state.clone())).unwrap();
            for node in [0, 1, HOLDER - 1, HOLDER + 1, u64::MAX] {
                for generation in [1, 4, 5, 6, u64::MAX] {
                    for until in [0, 1, fresh_deadline_us() - 1, u64::MAX] {
                        for claim in [reserved(node, until), activated(node, until)] {
                            fold.apply_heard(say(node, generation, claim)).unwrap();
                        }
                    }
                }
            }
            assert_eq!(kept(&fold), (HOLDER, 5, state));
        }
    }

    #[test]
    fn what_is_heard_from_others_frees_nothing_that_is_held() {
        let free = say(2, 99, ReservationState::Free);
        let released = say(2, 99, ReservationState::Released { acquisition: 1 });
        for state in [
            reserved(1, fresh_deadline_us()),
            ReservationState::Active {
                holder: 1,
                job_id: 7,
            },
            activated(1, 1),
        ] {
            let held = say(1, 1, state);
            assert_eq!(after_hearing(&[&held, &free, &released]).0, 1);
        }
    }

    /// GANG-06 holds for what is heard: a word on an earlier acquisition,
    /// signed late, does not touch the one that runs.
    #[test]
    fn an_earlier_acquisition_is_not_heard_over_a_later_one() {
        let running = say(1, 5, activated(1, 5));
        let release = say(1, 6, ReservationState::Released { acquisition: 2 });
        let renewal = say(1, 7, activated(1, 2));
        assert_eq!(after_hearing(&[&running, &release, &renewal]).1, 5);
        // The later acquisition itself, whose release before it was lost.
        let next = say(1, 9, activated(1, 9));
        assert_eq!(after_hearing(&[&running, &next]).1, 9);
    }

    /// A node acts at random and broadcasts what its own fold accepts. A
    /// peer that hears some of it, repeated and in any order, ends with
    /// what the node said last, if that arrived.
    #[test]
    fn a_peer_ends_with_the_last_word_in_any_order() {
        use rand::seq::SliceRandom;
        use rand::{RngExt, SeedableRng};
        let mut rng = rand::rngs::StdRng::seed_from_u64(0x0DE2);
        for _ in 0..2_000 {
            let own = new_fold();
            let mut said = Vec::new();
            for generation in 1..=rng.random_range(2..12u64) {
                let state = match rng.random_range(0..5) {
                    0 => ReservationState::Free,
                    1 => reserved(1, fresh_deadline_us()),
                    2 => ReservationState::Active {
                        holder: 1,
                        job_id: 7,
                    },
                    3 => activated(1, generation),
                    _ => match kept_if_any(&own) {
                        Some(ReservationState::Activated { acquisition, .. }) => {
                            ReservationState::Released { acquisition }
                        }
                        _ => ReservationState::Free,
                    },
                };
                let ann = say(1, generation, state);
                if own.apply(ann.clone()).unwrap() != ApplyOutcome::Rejected {
                    said.push(ann);
                }
            }
            let last = said.last().expect("the first is accepted").clone();
            let mut heard: Vec<_> = said
                .iter()
                .filter(|_| rng.random_ratio(2, 3))
                .chain(said.iter().filter(|a| a.generation % 3 == 0))
                .chain([&last])
                .collect();
            heard.shuffle(&mut rng);
            assert_eq!(after_hearing(&heard), kept(&own), "heard {heard:?}");
        }
    }

    fn kept_if_any(fold: &Fold<ReservationFold>) -> Option<ReservationState> {
        fold.with_state(|s| s.entries.get(&7).map(|e| e.payload.state.clone()))
    }

    /// The signed dispatch, where peers' announcements arrive, uses the
    /// rule for what is heard.
    #[test]
    fn the_dispatch_hears() {
        let fold = Arc::new(new_fold());
        let registry = FoldRegistry::new();
        registry.register(fold.clone());
        let kp = EntityKeypair::generate();
        let node = kp.entity_id().node_id();
        let until = fresh_deadline_us();
        for (generation, state) in [
            (1, activated(node, 1)),
            (3, reserved(node, until)),
            (2, ReservationState::Released { acquisition: 1 }),
        ] {
            let bytes = sign_res(&kp, node, generation, 7, state).encode().unwrap();
            registry.dispatch(&bytes, kp.entity_id()).expect("dispatch");
        }
        assert_eq!(kept(&fold), (node, 3, reserved(node, until)));
    }

    /// One announcement held a free resource for 136 years.
    #[test]
    fn no_announcement_holds_a_resource_for_more_than_a_day() {
        assert_eq!(reservation_ttl_secs(u64::MAX), Some(MAX_TTL_SECS));
        for state in [reserved(1, u64::MAX), activated(1, 1)] {
            for heard in [false, true] {
                let mut ann = say(1, 1, state.clone());
                ann.ttl_secs = Some(u32::MAX);
                let fold = new_fold();
                if heard {
                    fold.apply_heard(ann).unwrap();
                } else {
                    fold.apply(ann).unwrap();
                }
                fold.with_state(|s| {
                    let e = &s.entries[&7];
                    assert_eq!(e.expires_at - e.received_at, ReservationFold::MAX_TTL);
                });
            }
        }
    }
}
