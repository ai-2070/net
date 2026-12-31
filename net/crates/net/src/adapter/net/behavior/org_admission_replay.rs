//! OA-2 §2.5 of `docs/internal/plans/ORG_CAPABILITY_AUTH_PLAN.md` — the
//! admission replay guard.
//!
//! Authentication is never replay prevention (a pinned invariant):
//! a valid [`OrgCallProof`](super::org_call::OrgCallProof) can be
//! captured off the wire and re-sent byte-for-byte until it
//! expires. The §2.4 admission order therefore ends every accepted
//! proof with an ATOMIC insert-or-deny into this guard, keyed on
//! the nRPC correlation identity `(caller, call_id)` — NOT request
//! content — BEFORE the handler runs.
//!
//! ```text
//! same (caller, call_id), same binding digest      → Replay
//! same (caller, call_id), different binding digest  → CallIdCollision
//! new  (caller, call_id)                            → Admitted (recorded)
//! ```
//!
//! Keying on `(caller, call_id, binding_digest)` would be WRONG:
//! the same caller could reuse a `call_id` with a freshly signed
//! DIFFERENT binding and mint a new map key, side-stepping the
//! guard. Under correlation-identity keying, ANY reuse of
//! `(caller, call_id)` before expiry denies without a second
//! handler invocation — and the two reuse shapes are
//! distinguishable so a caller bug (id collision) reads
//! differently from an attack (replay).
//!
//! # Retention and capacity
//!
//! Entries are retained to the proof's expiry on a MONOTONIC clock
//! (a wall-clock jump must not evict a still-live guard). An
//! UNEXPIRED entry is NEVER evicted — the guard would otherwise
//! forget a proof still inside its replay window. A bounded map
//! ([`AdmissionReplayConfig::max_entries`]) caps memory against a
//! caller flooding novel `call_id`s; once full of unexpired
//! entries, new admissions DENY with [`ReplayOutcome::CapacityExhausted`]
//! and bump a metric rather than evicting a live guard.
//!
//! A proof can be good for minutes: its remaining life plus the 300 s skew
//! ceiling, about 330 s for the default 30 s proof. What the limits need to
//! know of a call, they need for its first [`HELD_FOR`] only. After that
//! [`Spent`] goes on refusing it in a tenth of the space, to the same moment.
//!
//! The caps are therefore RATE limits: a cap of N admits about N / 30 calls a
//! second for as long as a caller keeps going.
//!
//! Only the total is needed to bound memory. The per-caller and per-org
//! limits are there for fairness, because a full guard refuses everybody: they
//! apply once the guard is
//! [`AdmissionReplayConfig::fair_share_from_percent`] full, so that a lone
//! busy caller on a quiet node is not held to a share nobody else wants.
//!
//! Expired entries leave in expiry order, a few per
//! admission, so a guard running at its cap does not sweep itself on every
//! call.
//!
//! The guard
//! is VOLATILE by contract — cross-restart idempotency is the
//! application's concern (as it is for nRPC today).

use std::cmp::Reverse;
use std::collections::hash_map::RandomState;
use std::collections::{BTreeMap, BinaryHeap, HashMap};
use std::hash::{BuildHasher, BuildHasherDefault, Hasher};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use parking_lot::Mutex;

use super::org::OrgId;
use crate::adapter::net::identity::EntityId;

#[cfg(verus_only)]
use vstd::prelude::*;

// The contracts below, `cfg_attr(verus_only, ..)`, are for Verus alone: no
// other build sees them. What they say and how to check them is in
// `proofs/replay-guard/README.md` of this crate.
#[cfg(verus_only)]
include!("../../../../proofs/replay-guard/src/guard.rs");
#[cfg(verus_only)]
include!("../../../../proofs/replay-guard/src/core.rs");
#[cfg(verus_only)]
#[path = "../../../../proofs/replay-guard/src/calls.rs"]
mod calls;
#[cfg(verus_only)]
#[path = "../../../../proofs/replay-guard/src/core_calls.rs"]
mod core_calls;

/// How long the full record of an admitted call is kept, the one the limits
/// count. The call is refused for as long as its proof could be accepted,
/// which is up to minutes longer: see [`Spent`].
pub const HELD_FOR: Duration = Duration::from_secs(30);

/// Ceiling on tracked in-flight+recent admissions (plan §2.5). At
/// [`HELD_FOR`] an entry it admits ~17,000 protected calls a second per
/// provider node. With what [`Spent`] keeps that is ~500 MiB, and ~60 MiB at
/// 3,000 a second, allocated only as calls arrive. When entries were held for
/// 330 s, twice as many were ~3,100 a second in ~250 MiB, and the brake unit of
/// the `vehicle` example gets 5,600.
/// Sized so a burst of legitimate concurrent callers fits comfortably while a
/// single caller cannot exhaust process memory with novel
/// `call_id`s. Flagged for OA-2 measurement before freeze.
#[cfg_attr(verus_only, verus_verify)]
pub const DEFAULT_MAX_REPLAY_ENTRIES: usize = 524_288;

/// Per-caller ceiling (E1.5, verdict §10): ~1,100 protected calls a second
/// sustained, from one caller to one provider, once the guard is busy
/// ([`AdmissionReplayConfig::fair_share_from_percent`]). Policy runs
/// AFTER replay insertion, so even a policy-vetoed VALID proof
/// consumes a slot; without a per-caller sub-ceiling a single
/// credentialed caller could fill the whole global map and starve
/// every other org fail-closed. Sized to admit a healthy concurrent
/// burst from one caller while leaving ample global headroom for
/// everyone else (16× fits under the global default).
#[cfg_attr(verus_only, verus_verify)]
pub const DEFAULT_MAX_REPLAY_ENTRIES_PER_CALLER: usize = 32_768;

/// Entries reserved for the PROVIDER'S OWN owner org (§5).
///
/// The per-caller ceiling is correct in isolation and does not COMPOSE: with
/// `max_entries / max_entries_per_caller == 16`, sixteen identities saturate
/// the global map, after which the provider denies its OWN owner-org callers
/// fail-closed with a retryable `Unavailable`. Minting sixteen identities is
/// one org-admin action for a single grantee org, so the coalition is trivial
/// to assemble.
///
/// Raising `max_entries` does not fix that — it only changes the coalition
/// size. Partitioning does: external callers can never touch this reserve, so
/// no external coalition of any size can deny the provider's own org.
#[cfg_attr(verus_only, verus_verify)]
pub const DEFAULT_OWNER_RESERVED_REPLAY_ENTRIES: usize = 131_072;

/// Aggregate ceiling for ONE external acting organization, across ALL of its
/// member identities (§5).
///
/// This is the quota that actually defeats the coalition: sixteen identities
/// from one grantee org share ONE allocation rather than getting sixteen. It
/// is keyed on the VERIFIED acting organization — never the certificate
/// issuer, the peer/session, or any claimed wire field — because those are
/// either attacker-chosen or free to mint.
#[cfg_attr(verus_only, verus_verify)]
pub const DEFAULT_MAX_REPLAY_ENTRIES_PER_EXTERNAL_ORG: usize = 32_768;

/// How full the guard is when the per-caller and per-org limits start to
/// apply. At half, one caller alone can sustain ~8,700 calls a second (~6,500
/// from an external org, which half the external pool allows), and the other
/// half is left to be shared out.
#[cfg_attr(verus_only, verus_verify)]
pub const DEFAULT_FAIR_SHARE_FROM_PERCENT: u8 = 50;

/// Replay-guard ceilings — a global map cap plus a per-caller
/// sub-ceiling (E1.5) so one caller cannot consume another's
/// allocation.
#[cfg_attr(verus_only, verus_verify)]
#[derive(Debug, Clone, Copy)]
pub struct AdmissionReplayConfig {
    /// Maximum simultaneously-retained `(caller, call_id)`
    /// entries across ALL callers. At capacity, a novel admission
    /// denies rather than evicting an unexpired guard.
    pub max_entries: usize,
    /// Maximum simultaneously-retained entries for ONE caller, once
    /// [`Self::fair_share_from_percent`] is reached. Checked before the
    /// global cap, so a flooding caller hits its own ceiling first and
    /// never denies other callers.
    pub max_entries_per_caller: usize,
    /// Entries within [`Self::max_entries`] reserved for the provider's OWN
    /// owner org, which external callers can never consume (§5).
    ///
    /// External traffic is therefore bounded by
    /// `max_entries - owner_reserved_entries`, and no external coalition — of
    /// any size, from any number of orgs — can deny an owner-org call.
    pub owner_reserved_entries: usize,
    /// Aggregate ceiling for ONE external acting org across all of its member
    /// identities (§5), once [`Self::fair_share_from_percent`] is reached.
    /// The provider's own owner org is deliberately NOT
    /// subject to this: it is bounded per-identity and by the global cap, and
    /// may borrow whatever external capacity is idle.
    pub max_entries_per_external_org: usize,
    /// How full the guard must be, in percent, before
    /// [`Self::max_entries_per_caller`] and
    /// [`Self::max_entries_per_external_org`] apply. Below it only the total
    /// and the owner reserve do. `0` applies them always.
    ///
    /// For an external caller the external pool counts as well as the whole
    /// guard, whichever is fuller: with a large owner reserve the pool can be
    /// nearly gone while the guard still looks empty.
    ///
    /// A caller that filled the guard this far keeps what it holds until it
    /// expires, so this is also the most one caller can keep from the others.
    pub fair_share_from_percent: u8,
}

impl Default for AdmissionReplayConfig {
    fn default() -> Self {
        Self {
            max_entries: DEFAULT_MAX_REPLAY_ENTRIES,
            max_entries_per_caller: DEFAULT_MAX_REPLAY_ENTRIES_PER_CALLER,
            owner_reserved_entries: DEFAULT_OWNER_RESERVED_REPLAY_ENTRIES,
            max_entries_per_external_org: DEFAULT_MAX_REPLAY_ENTRIES_PER_EXTERNAL_ORG,
            fair_share_from_percent: DEFAULT_FAIR_SHARE_FROM_PERCENT,
        }
    }
}

impl AdmissionReplayConfig {
    /// Enforce the ceiling invariant (Kyra E1 audit): both bounds are
    /// positive AND the per-caller ceiling is STRICTLY below the
    /// global one. A `max_entries_per_caller >= max_entries` would let
    /// a single caller fill the entire global guard and starve every
    /// other org — the exact starvation the per-caller ceiling exists
    /// to prevent. Validated loudly at construction rather than
    /// silently clamped.
    pub fn validate(&self) -> Result<(), ReplayConfigError> {
        if self.max_entries == 0 {
            return Err(ReplayConfigError::ZeroGlobalCeiling);
        }
        if self.max_entries_per_caller == 0 {
            return Err(ReplayConfigError::ZeroPerCallerCeiling);
        }
        if self.max_entries_per_caller >= self.max_entries {
            return Err(ReplayConfigError::PerCallerNotBelowGlobal {
                per_caller: self.max_entries_per_caller,
                global: self.max_entries,
            });
        }
        if self.max_entries_per_external_org == 0 {
            return Err(ReplayConfigError::ZeroPerExternalOrgCeiling);
        }
        // A reserve at or above the global cap would leave external callers
        // no capacity at all — protected cross-org RPC would be dead on
        // arrival rather than merely bounded.
        if self.owner_reserved_entries >= self.max_entries {
            return Err(ReplayConfigError::OwnerReserveNotBelowGlobal {
                reserved: self.owner_reserved_entries,
                global: self.max_entries,
            });
        }
        // The per-org quota must fit inside the external pool, or the pool
        // bound would be unreachable and the org quota decorative.
        let external_pool = self.max_entries - self.owner_reserved_entries;
        if self.max_entries_per_external_org > external_pool {
            return Err(ReplayConfigError::PerExternalOrgAboveExternalPool {
                per_org: self.max_entries_per_external_org,
                external_pool,
            });
        }
        // At 100 the limits would start to apply when nothing is left to
        // share, so one caller could fill the guard.
        if self.fair_share_from_percent >= 100 {
            return Err(ReplayConfigError::FairShareNotBelowFull {
                percent: self.fair_share_from_percent,
            });
        }
        Ok(())
    }
}

#[cfg_attr(verus_only, verus_verify)]
impl AdmissionReplayConfig {
    /// Whether the guard is full enough for the per-caller and per-org limits
    /// to apply to a caller of this kind. See
    /// [`Self::fair_share_from_percent`].
    #[cfg_attr(verus_only, verus_spec(r => ensures r == self.shares(st.total as int, st.external_total as int, external)))]
    fn shares_apply(&self, st: &ReplayState, external: bool) -> bool {
        self.share_reached(st.total, self.max_entries)
            || (external && self.share_reached(st.external_total, self.external_pool()))
    }

    /// Whether `used` is the percentage of `of` from which shares apply.
    #[cfg_attr(verus_only, verus_spec(r => ensures r == (used * 100 >= of * self.fair_share_from_percent)))]
    fn share_reached(&self, used: usize, of: usize) -> bool {
        #[cfg(verus_only)]
        proof! { vstd::arithmetic::mul::lemma_mul_upper_bound(of as int, usize::MAX as int, self.fair_share_from_percent as int, 255); }
        used as u128 * 100 >= of as u128 * self.fair_share_from_percent as u128
    }

    /// What external callers may hold together.
    #[cfg_attr(verus_only, verus_spec(n => ensures n == self.pool()))]
    fn external_pool(&self) -> usize {
        self.max_entries.saturating_sub(self.owner_reserved_entries)
    }
}

/// An invalid [`AdmissionReplayConfig`] (Kyra E1 audit).
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ReplayConfigError {
    /// `max_entries == 0` — the global guard could never admit.
    #[error("replay max_entries must be > 0")]
    ZeroGlobalCeiling,
    /// `max_entries_per_caller == 0` — no caller could ever admit.
    #[error("replay max_entries_per_caller must be > 0")]
    ZeroPerCallerCeiling,
    /// `max_entries_per_caller >= max_entries` — one caller could
    /// consume the entire global guard.
    #[error("replay max_entries_per_caller ({per_caller}) must be < max_entries ({global})")]
    PerCallerNotBelowGlobal {
        /// The configured per-caller ceiling.
        per_caller: usize,
        /// The configured global ceiling.
        global: usize,
    },
    /// `max_entries_per_external_org == 0` — no external org could admit.
    #[error("replay max_entries_per_external_org must be > 0")]
    ZeroPerExternalOrgCeiling,
    /// `owner_reserved_entries >= max_entries` — external callers would have
    /// no capacity at all.
    #[error(
        "replay owner_reserved_entries ({reserved}) must be < max_entries ({global}); \
         a reserve at or above the global cap leaves external callers nothing"
    )]
    OwnerReserveNotBelowGlobal {
        /// The configured owner reserve.
        reserved: usize,
        /// The configured global ceiling.
        global: usize,
    },
    /// The per-external-org quota cannot fit inside the external pool.
    #[error(
        "replay max_entries_per_external_org ({per_org}) must be <= the external pool \
         ({external_pool} = max_entries - owner_reserved_entries)"
    )]
    PerExternalOrgAboveExternalPool {
        /// The configured per-external-org ceiling.
        per_org: usize,
        /// The derived external pool size.
        external_pool: usize,
    },
    /// `fair_share_from_percent >= 100` — one caller could fill the guard
    /// before any limit applied to it.
    #[error("replay fair_share_from_percent ({percent}) must be < 100")]
    FairShareNotBelowFull {
        /// The configured threshold.
        percent: u8,
    },
}

/// The outcome of an admission check. Only [`Self::Admitted`] lets
/// the handler run; the §2.4 engine maps the others to typed
/// `AdmissionDenied` reasons.
#[cfg_attr(verus_only, verus_verify)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplayOutcome {
    /// First sight of this `(caller, call_id)` within its window —
    /// recorded; the handler may run.
    Admitted,
    /// The SAME proof (identical binding digest) re-presented
    /// before expiry — a replay.
    Replay,
    /// The same `(caller, call_id)` with a DIFFERENT binding
    /// digest — a correlation-id collision (caller bug or a
    /// forged reuse of an id).
    CallIdCollision,
    /// The GLOBAL guard is full of still-live entries; admitting
    /// would require evicting an unexpired guard, so this call is
    /// denied fail-closed.
    CapacityExhausted,
    /// THIS caller already holds the maximum simultaneously-retained
    /// entries (E1.5). Denies only this caller — every other
    /// caller's allocation is untouched, so one flooding org cannot
    /// starve the rest.
    PerCallerCapacityExhausted,
    /// THIS external acting ORGANIZATION has consumed its aggregate
    /// allocation, across all of its member identities (§5).
    ///
    /// Distinct from [`Self::PerCallerCapacityExhausted`] and from
    /// [`Self::CapacityExhausted`] on purpose: it is the signal that one
    /// grantee org is behaving abusively, which neither of the others can
    /// express. Per-caller exhaustion names a single identity — and the whole
    /// point of the attack is that identities are free to mint — while global
    /// exhaustion suggests fleet-wide pressure the operator cannot attribute.
    PerOrganizationCapacityExhausted,
    /// The EXTERNAL pool (`max_entries - owner_reserved_entries`) is full of
    /// live entries, with no single org over its own quota (§5).
    ///
    /// Beyond the requested per-org outcome, because conflating it with either
    /// neighbour would mislead: it is not one abusive grantee, and it is NOT
    /// global exhaustion — the owner reserve is by construction still free, so
    /// the provider's own org is unaffected and no operator action against a
    /// particular org is indicated. Reaching it means genuinely many distinct
    /// external orgs are active at once.
    ExternalPoolCapacityExhausted,
}

/// The VERIFIED principal an admission is charged to (§5).
///
/// A struct rather than loose arguments because WHICH identity each quota is
/// keyed on is the whole security property, and a positional `&OrgId, &OrgId`
/// pair would be trivial to transpose at a call site.
#[cfg_attr(verus_only, verus_verify)]
#[derive(Debug, Clone, Copy)]
pub struct ReplayPrincipal<'a> {
    /// The caller entity, resolved from the AUTHENTICATED direct session —
    /// never a request-body field.
    pub caller: &'a EntityId,
    /// The org the caller is VERIFIED to be acting for: taken from the
    /// org-signed membership certificate and cross-checked against the
    /// dispatcher grant by `verify_org_admission`.
    ///
    /// Deliberately NOT the certificate ISSUER, the peer/session, or any
    /// claimed wire field. The issuer is attacker-chosen for a self-minted
    /// org; sessions and identities are free to mint, which is exactly what
    /// makes the sixteen-identity coalition cheap. The acting org is the
    /// coarsest thing an attacker cannot fabricate without the provider
    /// already trusting it.
    pub acting_org: &'a OrgId,
    /// The PROVIDER's own owner org — the beneficiary of the reserve.
    pub provider_owner_org: &'a OrgId,
}

#[cfg_attr(verus_only, verus_verify)]
impl ReplayPrincipal<'_> {
    /// Whether this admission is charged to the provider's own org, and so
    /// draws on the reserve rather than the external pool.
    #[cfg_attr(verus_only, verus_spec(r => ensures r == (*self.acting_org == *self.provider_owner_org)))]
    fn is_owner_org(&self) -> bool {
        self.acting_org == self.provider_owner_org
    }
}

#[cfg_attr(verus_only, verus_verify)]
#[derive(Clone, Copy)]
struct ReplayEntry {
    binding_digest: [u8; 32],
    /// Monotonic instant at/after which this entry is reusable.
    expires_at: Instant,
    /// The acting org this entry is charged to (§5).
    ///
    /// Carried on the ENTRY so reclamation can decrement the org counter and
    /// the external-pool counter without re-deriving anything: an expired
    /// entry must return its slot to exactly the quotas it consumed, and by
    /// the time it expires the request that created it is long gone.
    acting_org: OrgId,
    /// Whether this entry drew on the external pool (i.e. was NOT owner-org).
    ///
    /// Cached rather than recomputed at reclaim time because the provider's
    /// owner org can CHANGE under a re-adopt; recomputing would then return a
    /// slot to the wrong pool and permanently skew the accounting.
    external: bool,
}

/// The mutex-guarded state. Nested `caller → (call_id → entry)` so
/// the per-caller ceiling and per-caller reclamation touch ONLY one
/// caller's entries (E1.5); `total` mirrors the summed inner lengths
/// so the global cap is a field read, not an O(callers) sum.
#[cfg_attr(verus_only, verus_verify)]
#[derive(Default)]
struct ReplayState {
    by_caller: HashMap<EntityId, HashMap<u64, ReplayEntry>>,
    total: usize,
    /// Live entries per VERIFIED acting org (§5). The aggregate quota that
    /// makes a coalition of identities share ONE allocation.
    by_org: HashMap<OrgId, usize>,
    /// Live entries drawing on the EXTERNAL pool — i.e. every entry whose
    /// acting org is not the provider's own. Mirrors the summed external
    /// `by_org` values so the pool bound is a field read.
    external_total: usize,
    /// Every recorded window, earliest end first: `(expires_at, caller,
    /// call_id)`. Reclamation pops this instead of walking the map, so it
    /// costs O(log n) per entry reclaimed whatever is still live. An entry has
    /// exactly one record with its own `expires_at`. A call id reused after
    /// its window closed leaves the old record behind, already due, and
    /// reclamation drops it without touching the entry that took its place.
    by_expiry: BinaryHeap<Reverse<(Instant, EntityId, u64)>>,
}

/// Expired entries an admission reclaims on its way in, whoever they belong
/// to. More than one, so the guard shrinks after a burst; few, so no single
/// call pays for a large backlog under the lock.
#[cfg_attr(verus_only, verus_verify)]
const RECLAIM_PER_ADMISSION: usize = 8;

/// The most an admission reclaims to find out whether a caller or an org over
/// its share is to be refused. A caller that went quiet can leave hundreds of
/// thousands of expired entries, and clearing them all in one call would stall
/// every other protected call on the lock.
#[cfg_attr(verus_only, verus_verify)]
const RECLAIM_PER_SHARE_CHECK: usize = 256;

#[cfg_attr(verus_only, verus_verify)]
impl ReplayState {
    /// Charge one entry to every counter it consumes. The four counters move
    /// together, under the caller's lock, or not at all.
    #[cfg_attr(verus_only, verus_spec(
        requires old(self).total < usize::MAX, old(self).external_total < usize::MAX, hash_map_inv(&old(self).by_org), count_of(old(self).by_org@, *acting_org) < usize::MAX,
        ensures final(self).by_caller == old(self).by_caller, final(self).by_expiry == old(self).by_expiry, hash_map_inv(&final(self).by_org), final(self).total == old(self).total + 1,
            final(self).external_total == old(self).external_total + if entry_external { 1int } else { 0 },
            final(self).by_org@ == old(self).by_org@.insert(*acting_org, (count_of(old(self).by_org@, *acting_org) + 1) as usize),
    ))]
    fn charge(&mut self, entry_external: bool, acting_org: &OrgId) {
        self.total += 1;
        self.charge_quota(entry_external, acting_org);
    }

    /// Release one reclaimed entry from every counter it consumed.
    ///
    /// The mirror of [`Self::charge`]. `total`, the per-org count and the
    /// external pool must be decremented in step, or a quota drifts upward
    /// forever and eventually denies a legitimate caller with no live entries
    /// to justify it — a leak that only manifests under sustained load, which
    /// is when it is hardest to diagnose.
    #[cfg_attr(verus_only, verus_spec(
        requires old(self).total > 0, hash_map_inv(&old(self).by_org), entry.external ==> old(self).external_total > 0, count_of(old(self).by_org@, entry.acting_org) > 0,
            forall|o: OrgId| #[trigger] old(self).by_org@.contains_key(o) ==> old(self).by_org@[o] > 0,
        ensures final(self).total == old(self).total - 1, final(self).by_caller == old(self).by_caller, final(self).by_expiry == old(self).by_expiry, hash_map_inv(&final(self).by_org),
            final(self).external_total == old(self).external_total - if entry.external { 1int } else { 0 },
            forall|o: OrgId| #[trigger] count_of(final(self).by_org@, o) == count_of(old(self).by_org@, o) - if o == entry.acting_org { 1int } else { 0 },
            forall|o: OrgId| #[trigger] final(self).by_org@.contains_key(o) ==> final(self).by_org@[o] > 0,
    ))]
    fn release(&mut self, entry: &ReplayEntry) {
        self.total -= 1;
        self.release_quota(entry);
    }

    /// Charge one entry's per-org and external-pool share — every counter
    /// except `total`.
    #[cfg_attr(verus_only, verus_spec(
        requires old(self).external_total < usize::MAX, hash_map_inv(&old(self).by_org), count_of(old(self).by_org@, *acting_org) < usize::MAX,
        ensures final(self).by_caller == old(self).by_caller, final(self).by_expiry == old(self).by_expiry, hash_map_inv(&final(self).by_org), final(self).total == old(self).total,
            final(self).external_total == old(self).external_total + if entry_external { 1int } else { 0 },
            final(self).by_org@ == old(self).by_org@.insert(*acting_org, (count_of(old(self).by_org@, *acting_org) + 1) as usize),
    ))]
    fn charge_quota(&mut self, entry_external: bool, acting_org: &OrgId) {
        *self.by_org.entry(*acting_org).or_insert(0) += 1;
        if entry_external {
            self.external_total += 1;
        }
    }

    /// Release one entry's per-org and external-pool share — the mirror of
    /// [`Self::charge_quota`]. `external_total` is SATURATED rather than
    /// wrapped: symmetry keeps it from ever underflowing, and a wrap here
    /// would turn one accounting slip into a debug panic inside the
    /// admission path — or, in release, into `usize::MAX` and
    /// [`ReplayOutcome::ExternalPoolCapacityExhausted`] for every external
    /// caller, forever.
    #[cfg_attr(verus_only, verus_spec(
        requires hash_map_inv(&old(self).by_org), entry.external ==> old(self).external_total > 0, count_of(old(self).by_org@, entry.acting_org) > 0,
            forall|o: OrgId| #[trigger] old(self).by_org@.contains_key(o) ==> old(self).by_org@[o] > 0,
        ensures final(self).total == old(self).total, final(self).by_caller == old(self).by_caller, final(self).by_expiry == old(self).by_expiry, hash_map_inv(&final(self).by_org),
            final(self).external_total == old(self).external_total - if entry.external { 1int } else { 0 },
            forall|o: OrgId| #[trigger] count_of(final(self).by_org@, o) == count_of(old(self).by_org@, o) - if o == entry.acting_org { 1int } else { 0 },
            forall|o: OrgId| #[trigger] final(self).by_org@.contains_key(o) ==> final(self).by_org@[o] > 0,
    ))]
    fn release_quota(&mut self, entry: &ReplayEntry) {
        if let Some(count) = self.by_org.get_mut(&entry.acting_org) {
            *count -= 1;
            if *count == 0 {
                self.by_org.remove(&entry.acting_org);
            }
        }
        if entry.external {
            self.external_total = self.external_total.saturating_sub(1);
        }
    }

    /// Whether any window has closed as of `now` and is still recorded.
    #[cfg_attr(verus_only, verus_spec(expired =>
        requires self.covered(),
        ensures !expired ==> forall|c: EntityId| #[trigger] self.fresh(c, now),
            expired ==> items(self.by_expiry).contains(top(self.by_expiry)) && nanos(top(self.by_expiry).0.0) <= nanos(now),
    ))]
    fn has_expired(&self, now: Instant) -> bool {
        #[cfg(verus_only)]
        proof! { none_due(*self, now); }
        match self.by_expiry.peek() {
            Some(Reverse((expires_at, _, _))) => is_over(*expires_at, now),
            None => false,
        }
    }

    /// Take the earliest record if its window has closed as of `now`, and drop
    /// its entry. `None` if no window has; otherwise how many entries went,
    /// which is none for the record of a call id that was reused since.
    #[cfg_attr(verus_only, verus_spec(gone =>
        requires old(self).sound(),
        ensures final(self).sound(), final(self).less(*old(self), now),
            gone is None ==> *final(self) == *old(self) && forall|c: EntityId| #[trigger] final(self).fresh(c, now),
            gone matches Some(n) ==> n <= 1 && old(self).total - n == final(self).total && final(self).due_records(now) + 1 == old(self).due_records(now),
    ))]
    fn reclaim_one(&mut self, now: Instant) -> Option<usize> {
        #[cfg(verus_only)]
        proof! { less_self(*self, now); }
        if !self.has_expired(now) {
            return None;
        }
        #[cfg(verus_only)]
        proof_decl! { let ghost b = *self; }
        let Reverse((expires_at, caller, call_id)) = self.by_expiry.pop()?;
        #[cfg(verus_only)]
        proof! { popped(b, *self, now); }
        match self.recorded(&caller, call_id) {
            Some(entry) if entry.expires_at == expires_at => {}
            _ => return Some(0),
        }
        #[cfg(verus_only)]
        proof_decl! { let ghost a = *self; }
        self.remove_entry(&caller, call_id);
        #[cfg(verus_only)]
        proof! { popped_and_removed(b, a, *self, caller, call_id, now); }
        Some(1)
    }

    /// Drop one entry, releasing it from every counter it held. Its record
    /// stays: the caller has taken it, or it is due and will be skipped.
    #[cfg_attr(verus_only, verus_spec(
        requires old(self).maps_ok(), old(self).counted(seq![]),
        ensures final(self).maps_ok(), final(self).counted(seq![]), final(self).by_expiry == old(self).by_expiry, final(self).without(*old(self), *caller, call_id),
            final(self).total + (if old(self).has(*caller, call_id) { 1int } else { 0 }) == old(self).total,
    ))]
    fn remove_entry(&mut self, caller: &EntityId, call_id: u64) {
        #[cfg(verus_only)]
        proof_decl! { let ghost b = *self; }
        let Some(inner) = self.by_caller.get_mut(caller) else {
            #[cfg(verus_only)]
            proof! { reveal(ReplayState::counted); }
            return;
        };
        let removed = inner.remove(&call_id);
        #[cfg(verus_only)]
        proof_decl! { let ghost kept = *inner; }
        if inner.is_empty() {
            #[cfg(verus_only)]
            proof! { assert(self.by_caller@.contains_key(*caller)); }
            self.by_caller.remove(caller);
        }
        #[cfg(verus_only)]
        proof_decl! { let ghost a = *self; one_removed(b, a, *caller, call_id, kept, removed); }
        if let Some(entry) = removed {
            self.release(&entry);
        }
        #[cfg(verus_only)]
        proof! { counted_without(b, a, *self, *caller, call_id, removed); }
    }

    /// Take up to `max` records whose window has closed as of `now`, earliest
    /// first. Returns how many entries went with them.
    #[cfg_attr(verus_only, verus_spec(gone =>
        requires old(self).sound(),
        ensures final(self).sound(), final(self).less(*old(self), now), final(self).total + gone == old(self).total, final(self).due_records(now) <= old(self).due_records(now),
    ))]
    fn reclaim_expired(&mut self, now: Instant, max: usize) -> usize {
        let mut reclaimed = 0;
        #[cfg(verus_only)]
        proof_decl! { let ghost b = *self; less_self(b, now); }
        #[cfg_attr(verus_only, verus_spec(
            invariant b == *old(self), b.sound(), self.sound(), self.less(b, now), self.total + reclaimed == b.total, self.due_records(now) <= b.due_records(now),
        ))]
        for _ in 0..max {
            #[cfg(verus_only)]
            proof_decl! { let ghost last = *self; }
            let one = self.reclaim_one(now);
            #[cfg(verus_only)]
            proof! { less_more(b, last, *self, now); }
            match one {
                Some(entries) => reclaimed += entries,
                None => break,
            }
        }
        reclaimed
    }

    /// Whether `short` still holds once expired entries are out of the way.
    /// Reclaims only until it does not, and at most `max` records. If more
    /// than that have expired the answer is no: there is room to be had, and
    /// the admissions that follow go on reclaiming it.
    #[cfg_attr(verus_only, verus_spec(yes =>
        requires old(self).sound(), forall|s: &Self| s.maps_ok() ==> #[trigger] short.requires((s,)),
        ensures final(self).sound(), final(self).less(*old(self), now), final(self).due_records(now) <= old(self).due_records(now),
            yes ==> short.ensures((final(self),), true) && forall|c: EntityId| #[trigger] final(self).fresh(c, now),
            !yes ==> short.ensures((final(self),), false) || max < old(self).due_records(now) <= usize::MAX,
    ))]
    fn still(&mut self, now: Instant, max: usize, short: impl Fn(&Self) -> bool) -> bool {
        #[cfg(verus_only)]
        proof_decl! { let ghost b = *self; less_self(b, now); due_is_more(b, now); }
        #[cfg_attr(verus_only, verus_spec(it =>
            invariant b == *old(self), b.sound(), self.sound(), self.less(b, now), self.due_records(now) + it.index() == b.due_records(now), forall|s: &Self| s.maps_ok() ==> #[trigger] short.requires((s,)),
        ))]
        for _ in 0..max {
            #[cfg(verus_only)]
            proof_decl! { let ghost last = *self; }
            if !short(self) {
                return false;
            }
            let one = self.reclaim_one(now);
            #[cfg(verus_only)]
            proof! { less_more(b, last, *self, now); }
            if one.is_none() {
                return true;
            }
        }
        #[cfg(verus_only)]
        proof! { due_is_more(*self, now); }
        short(self) && !self.has_expired(now)
    }

    /// The entry recorded for `(caller, call_id)`, expired or not.
    #[cfg_attr(verus_only, verus_spec(r =>
        requires self.maps_ok(),
        ensures r is Some <==> self.has(*caller, call_id), r is Some ==> r->0 == self.at(*caller, call_id),
    ))]
    fn recorded(&self, caller: &EntityId, call_id: u64) -> Option<ReplayEntry> {
        self.by_caller.get(caller)?.get(&call_id).copied()
    }

    /// Live entries of one caller.
    #[cfg_attr(verus_only, verus_spec(n => requires self.maps_ok(), ensures n == self.held_by(*caller)))]
    fn caller_live(&self, caller: &EntityId) -> usize {
        match self.by_caller.get(caller) {
            Some(inner) => inner.len(),
            None => 0,
        }
    }

    /// Live entries charged to `org`.
    #[cfg_attr(verus_only, verus_spec(n => requires self.maps_ok(), ensures n == count_of(self.by_org@, *org)))]
    fn org_live(&self, org: &OrgId) -> usize {
        self.by_org.get(org).copied().unwrap_or(0)
    }

    /// What [`AdmissionReplayGuard::admit`] decides, and records if it
    /// admits. The guard holds the lock and counts the denials.
    #[cfg_attr(verus_only, verus_spec(outcome =>
        requires old(self).wf(*config),
        ensures final(self).wf(*config),
            step(old(self).book(), final(self).book(), Call::Admit { key: (principal.caller.0, call_id), rec: Rec {
                digest: binding_digest, until: ticks(expires_at), org: principal.acting_org.0, external: *principal.acting_org != *principal.provider_owner_org,
            } }, ticks(now), outcome.said()),
            final(self).refused_for(*config, principal, now, outcome),
            outcome is Admitted ==> final(self).fair_to_others(*old(self), *config, principal, now),
    ))]
    fn admit(
        &mut self,
        config: &AdmissionReplayConfig,
        principal: ReplayPrincipal<'_>,
        call_id: u64,
        binding_digest: [u8; 32],
        expires_at: Instant,
        now: Instant,
    ) -> ReplayOutcome {
        let caller = principal.caller;
        let external = !principal.is_owner_org();
        #[cfg(verus_only)]
        proof_decl! {
            less_self(*self, now);
            let ghost b = *self; let ghost mut last = *self;
            let ghost entry = ReplayEntry { binding_digest, expires_at, acting_org: *principal.acting_org, external };
            assert(EntityId(caller.0) == *caller);
        }
        self.reclaim_expired(now, RECLAIM_PER_ADMISSION);
        #[cfg(verus_only)]
        proof! { less_again(b, last, *self, now, *config); last = *self; }

        // An existing entry for this exact `(caller, call_id)`:
        // replay vs collision, UNLESS it has expired (then the window
        // closed, so this is a legitimate new call reusing the id).
        if let Some(old) = self.recorded(caller, call_id) {
            if !is_over(old.expires_at, now) {
                #[cfg(verus_only)]
                proof! { known(b, *self, *caller, call_id, entry, now); }
                return if old.binding_digest == binding_digest {
                    ReplayOutcome::Replay
                } else {
                    ReplayOutcome::CallIdCollision
                };
            }
            // Expired, behind a backlog the reclaim above did not get
            // through. Release just it and admit this call as any other: the
            // caller may have returned under a different verified acting org,
            // or a re-adopt may have flipped `external`, and the per-org and
            // external-pool limits must apply to the charge it takes now
            // (§23 audit).
            self.remove_entry(caller, call_id);
            #[cfg(verus_only)]
            proof! { expired_removed(last, *self, *caller, call_id, now); less_again(b, last, *self, now, *config); last = *self; }
        }
        #[cfg(verus_only)]
        proof! { not_there(b, *self, *caller, call_id, now); }

        // New key for this caller. Per-caller ceiling FIRST (E1.5) so
        // a flooding caller hits its own limit before it can pressure
        // the global cap. At capacity, reclaim expired slots;
        // if still full, deny only this caller — unless the guard
        // has room to spare, when its share is not what anyone is short of.
        let short = self.still(
            now,
            RECLAIM_PER_SHARE_CHECK,
            #[cfg_attr(verus_only, verus_spec(b: bool => requires st.maps_ok(), ensures b == (st.held_by(*caller) >= config.max_entries_per_caller && config.shares(st.total as int, st.external_total as int, external))))]
            |st: &ReplayState| {
                st.caller_live(caller) >= config.max_entries_per_caller
                    && config.shares_apply(st, external)
            },
        );
        #[cfg(verus_only)]
        proof! { less_again(b, last, *self, now, *config); last = *self; }
        if short {
            #[cfg(verus_only)]
            proof! { refused(b, *self, call_id, entry, now, *config, principal, ReplayOutcome::PerCallerCapacityExhausted); }
            return ReplayOutcome::PerCallerCapacityExhausted;
        }

        // §5 — the TRUST-DOMAIN quotas, checked before the global cap so a
        // flooding org exhausts its own allocation first and the owner
        // reserve is never reachable from outside.
        //
        // Both are keyed on the VERIFIED acting org. Sixteen identities from
        // one grantee org therefore share ONE allocation instead of getting
        // sixteen, which is precisely what made the coalition cheap: minting
        // identities is a single org-admin action, minting a trusted ORG is
        // not.
        //
        // Owner-org traffic is deliberately exempt from both: it is bounded
        // per-identity and by the global cap, and may borrow whatever external
        // capacity is idle. It cannot starve external callers, because the
        // external pool is a floor for them in exactly the way the reserve is
        // a floor for the owner — external entries already admitted are never
        // evicted, and a new owner entry can only consume capacity that is
        // free right now.
        if external {
            let short = self.still(
                now,
                RECLAIM_PER_SHARE_CHECK,
                #[cfg_attr(verus_only, verus_spec(b: bool => requires st.maps_ok(), ensures b == (count_of(st.by_org@, *principal.acting_org) >= config.max_entries_per_external_org && config.shares(st.total as int, st.external_total as int, external))))]
                |st: &ReplayState| {
                    st.org_live(principal.acting_org) >= config.max_entries_per_external_org
                        && config.shares_apply(st, external)
                },
            );
            #[cfg(verus_only)]
            proof! { less_again(b, last, *self, now, *config); last = *self; }
            if short {
                #[cfg(verus_only)]
                proof! { refused(b, *self, call_id, entry, now, *config, principal, ReplayOutcome::PerOrganizationCapacityExhausted); }
                return ReplayOutcome::PerOrganizationCapacityExhausted;
            }
            // A bound, not a share, so it is settled however many it takes:
            // the first expired external entry makes room.
            let external_pool = config.external_pool();
            let short = self.still(
                now,
                usize::MAX,
                #[cfg_attr(verus_only, verus_spec(b: bool => ensures b == (st.external_total >= external_pool)))]
                |st: &ReplayState| st.external_total >= external_pool,
            );
            #[cfg(verus_only)]
            proof! { less_again(b, last, *self, now, *config); last = *self; }
            if short {
                #[cfg(verus_only)]
                proof! { refused(b, *self, call_id, entry, now, *config, principal, ReplayOutcome::ExternalPoolCapacityExhausted); }
                return ReplayOutcome::ExternalPoolCapacityExhausted;
            }
        }

        // Global ceiling. Reclaim EXPIRED slots fleet-wide; if none
        // are reclaimable, deny fail-closed rather than evict a live
        // guard.
        //
        // Still reachable for OWNER traffic, which is bounded only here and
        // per-identity — an owner org with enough distinct identities can
        // legitimately fill the map, and denying fail-closed remains correct.
        // External traffic can no longer reach it: the pool bound above is
        // strictly tighter.
        let short = self.still(
            now,
            usize::MAX,
            #[cfg_attr(verus_only, verus_spec(b: bool => ensures b == (st.total >= config.max_entries)))]
            |st: &ReplayState| st.total >= config.max_entries,
        );
        #[cfg(verus_only)]
        proof! { less_again(b, last, *self, now, *config); last = *self; }
        if short {
            #[cfg(verus_only)]
            proof! { refused(b, *self, call_id, entry, now, *config, principal, ReplayOutcome::CapacityExhausted); }
            return ReplayOutcome::CapacityExhausted;
        }

        #[cfg(verus_only)]
        proof! { counts(*self, *principal.acting_org); not_there(b, *self, *caller, call_id, now); }
        self.by_caller.entry(caller.clone()).or_default().insert(
            call_id,
            ReplayEntry {
                binding_digest,
                expires_at,
                acting_org: *principal.acting_org,
                external,
            },
        );
        self.by_expiry
            .push(Reverse((expires_at, caller.clone(), call_id)));
        self.charge(external, principal.acting_org);
        #[cfg(verus_only)]
        proof! {
            inserted(last, *self, *caller, call_id, entry, *config);
            admitted(b, last, *self, *caller, call_id, entry, now);
        }
        ReplayOutcome::Admitted
    }
}

/// Whether `at` has come as of `now`.
// Its body is not checked: Verus knows no order of `Instant`s.
#[cfg_attr(verus_only, verus_spec(r => ensures r == (nanos(at) <= nanos(now))))]
#[cfg_attr(verus_only, verifier::external_body)]
fn is_over(at: Instant, now: Instant) -> bool {
    at <= now
}

/// Burst of FAILED admissions one authenticated peer may cost before it is
/// throttled (§6). See [`AdmissionFailureLimiter`].
#[cfg_attr(verus_only, verus_verify)]
pub const DEFAULT_MAX_FAILED_ADMISSIONS_PER_PEER: u32 = 64;

/// Failed-admission budget refilled per second, per peer (§6).
#[cfg_attr(verus_only, verus_verify)]
pub const DEFAULT_FAILED_ADMISSION_REFILL_PER_SEC: u32 = 8;

/// Maximum peers tracked at once; the oldest idle entry is reclaimed at
/// capacity (§6). Bounded so the limiter cannot itself become the memory
/// exhaustion it exists to prevent.
#[cfg_attr(verus_only, verus_verify)]
pub const DEFAULT_MAX_RATE_LIMITED_PEERS: usize = 4_096;

/// Per-peer throttle on the SIGNATURE work a failing caller can compel (§6).
///
/// # The asymmetry this closes
///
/// A peer needs only a TOFU-pinned session and NO org credentials to reach the
/// expensive part of the gate. It self-mints an `OrgKeypair`, issues ITSELF a
/// genuinely valid membership certificate and dispatcher grant under that key,
/// and attaches a garbage capability grant naming the provider's (public)
/// owner org. Every cheap plaintext check passes — none of them verifies a
/// signature — and the gate then performs THREE `ed25519 verify_strict`
/// operations before denying `CapabilityGrantInvalid`.
///
/// Nothing bounded that. Failed admissions deliberately consume no replay
/// slot (the guard records only ADMITTED calls, so a denial cannot evict a
/// legitimate entry), so the replay ceilings — including the §5 trust-domain
/// partition — never see this traffic at all.
///
/// # Why it charges on FAILURE rather than per attempt
///
/// A per-attempt limiter would throttle honest callers, and picking a rate
/// that suits every deployment is exactly the guess that makes such limits
/// wrong. But the attacker's distinguishing property is not its RATE — it is
/// that its admissions always FAIL. A legitimate caller's succeed.
///
/// So a successful admission costs nothing at all: an honest peer can drive
/// the gate as fast as it likes and never touch this. Only failures draw on
/// the bucket, and when it empties the peer is refused BEFORE the signature
/// work rather than after — which is the whole point, since the work is the
/// resource being protected.
///
/// A legitimately misconfigured client (expired proof, wrong capability) fails
/// at a low rate and the refill absorbs it; a client failing faster than the
/// refill is, by construction, either broken or hostile, and throttling it is
/// correct in both cases.
///
/// # These are SAFE defaults, not universal limits
///
/// 64 burst with 8/s refill bounds one peer to ~1.2 ms/s of verification CPU
/// while letting a reconnect storm through untouched. An operator running
/// protected RPC where clients legitimately fail admission in bursts can raise
/// the envelope knowingly via [`MeshNodeConfig`]; the point is that the
/// failure mode is bounded and attributable, not that the numbers suit every
/// workload.
///
/// [`MeshNodeConfig`]: crate::adapter::net::MeshNodeConfig
pub struct AdmissionFailureLimiter {
    buckets: Mutex<PeerBuckets>,
    config: AdmissionRateLimitConfig,
    /// Admissions refused because the peer's failure budget was exhausted.
    throttled: AtomicU64,
}

/// Tunables for [`AdmissionFailureLimiter`] (§6).
#[cfg_attr(verus_only, verus_verify)]
#[derive(Debug, Clone, Copy)]
pub struct AdmissionRateLimitConfig {
    /// Burst of failed admissions one peer may cost before throttling.
    pub max_failed_per_peer: u32,
    /// Budget refilled per second, per peer.
    pub refill_per_sec: u32,
    /// Maximum peers tracked simultaneously.
    pub max_tracked_peers: usize,
}

impl Default for AdmissionRateLimitConfig {
    fn default() -> Self {
        Self {
            max_failed_per_peer: DEFAULT_MAX_FAILED_ADMISSIONS_PER_PEER,
            refill_per_sec: DEFAULT_FAILED_ADMISSION_REFILL_PER_SEC,
            max_tracked_peers: DEFAULT_MAX_RATE_LIMITED_PEERS,
        }
    }
}

impl AdmissionRateLimitConfig {
    /// Reject a degenerate envelope loudly rather than clamping it.
    pub fn validate(&self) -> Result<(), ReplayConfigError> {
        if self.max_failed_per_peer == 0 {
            return Err(ReplayConfigError::ZeroPerCallerCeiling);
        }
        if self.refill_per_sec == 0 {
            // A zero refill makes the first burst permanent: a peer that
            // exhausts its budget is throttled forever, so a single expired
            // proof at startup would take a client out until restart.
            return Err(ReplayConfigError::ZeroPerCallerCeiling);
        }
        if self.max_tracked_peers == 0 {
            return Err(ReplayConfigError::ZeroGlobalCeiling);
        }
        Ok(())
    }
}

#[cfg_attr(verus_only, verus_verify)]
struct PeerBucket {
    /// Remaining failed-admission allowance.
    tokens: u32,
    /// When `tokens` was last refilled.
    last_refill: Instant,
    /// Last touch, for idle reclamation at capacity.
    last_seen: Instant,
}

/// The mutex-guarded state of [`AdmissionFailureLimiter`].
#[cfg_attr(verus_only, verus_verify)]
#[cfg_attr(verus_only, verus_verify)]
#[derive(Default)]
struct PeerBuckets {
    by_peer: HashMap<u64, PeerBucket>,
}

#[cfg_attr(verus_only, verus_verify)]
#[cfg_attr(verus_only, verus_verify)]
impl PeerBuckets {
    #[cfg_attr(verus_only, verus_spec(allowed =>
        requires old(self).wf(cfg),
        ensures final(self).wf(cfg), asked(old(self).table(), final(self).table(), cfg.limits(), from_node, ticks(now), allowed),
    ))]
    fn may_attempt(&mut self, cfg: AdmissionRateLimitConfig, from_node: u64, now: Instant) -> bool {
        match self.by_peer.get_mut(&from_node) {
            None => true, // unseen peer: no failures charged yet
            Some(bucket) => {
                Self::refill(bucket, cfg, now);
                bucket.last_seen = now;
                bucket.tokens > 0
            }
        }
    }

    #[cfg_attr(verus_only, verus_spec(
        requires old(self).wf(cfg),
        ensures final(self).wf(cfg), failed(old(self).table(), final(self).table(), cfg.limits(), from_node, ticks(now)),
    ))]
    fn on_failure(&mut self, cfg: AdmissionRateLimitConfig, from_node: u64, now: Instant) {
        if !self.by_peer.contains_key(&from_node) {
            if self.by_peer.len() >= cfg.max_tracked_peers {
                // Reclaim the least-recently-seen peer. Safe to evict: losing a
                // bucket only restores that peer's full allowance, and the
                // evicted one is by definition the least active.
                if let Some(oldest) = self.least_recent() {
                    self.by_peer.remove(&oldest);
                }
            }
            self.by_peer.insert(
                from_node,
                PeerBucket {
                    tokens: cfg.max_failed_per_peer,
                    last_refill: now,
                    last_seen: now,
                },
            );
        }
        if let Some(bucket) = self.by_peer.get_mut(&from_node) {
            Self::refill(bucket, cfg, now);
            bucket.tokens = bucket.tokens.saturating_sub(1);
            bucket.last_seen = now;
        }
    }

    /// The peer seen least recently.
    #[cfg_attr(verus_only, verus_spec(r =>
        requires hash_map_inv(&self.by_peer),
        ensures r is None ==> self.by_peer@.dom().len() == 0,
            r matches Some(p) ==> self.by_peer@.contains_key(p) && forall|q: u64| #[trigger] self.by_peer@.contains_key(q) ==> ticks(self.by_peer@[p].last_seen) <= ticks(self.by_peer@[q].last_seen),
    ))]
    fn least_recent(&self) -> Option<u64> {
        let mut oldest: Option<(u64, Instant)> = None;
        #[cfg(verus_only)]
        proof_decl! { let ghost mut seen = Map::<u64, PeerBucket>::empty(); walk_start(self.by_peer@); }
        #[cfg_attr(verus_only, verus_spec(it =>
            invariant
                walked(self.by_peer@, it.seq(), seen, it.index() as int),
                oldest is None ==> seen == Map::<u64, PeerBucket>::empty(),
                oldest matches Some((p, t)) ==> seen.contains_key(p) && seen[p].last_seen == t && forall|q: u64| #[trigger] seen.contains_key(q) ==> ticks(t) <= ticks(seen[q].last_seen),
        ))]
        for (peer, bucket) in self.by_peer.iter() {
            let older = match oldest {
                Some((_, seen)) => !is_over(seen, bucket.last_seen),
                None => true,
            };
            #[cfg(verus_only)]
            proof! { step_walk(self.by_peer@, it.seq(), seen, it.index() as int); seen = seen.insert(*peer, *bucket); }
            if older {
                oldest = Some((*peer, bucket.last_seen));
            }
        }
        oldest.map(
            #[cfg_attr(verus_only, verus_spec(p: u64 => ensures p == o.0))]
            |o: (u64, Instant)| o.0,
        )
    }

    /// Refill by whole elapsed seconds, capped at the burst.
    #[cfg_attr(verus_only, verus_spec(
        requires cfg.refill_per_sec > 0, old(bucket).tokens <= cfg.max_failed_per_peer,
        ensures final(bucket).abs() == refilled(old(bucket).abs(), cfg.limits(), ticks(now)), final(bucket).tokens <= cfg.max_failed_per_peer,
    ))]
    fn refill(bucket: &mut PeerBucket, cfg: AdmissionRateLimitConfig, now: Instant) {
        let secs = whole_secs_since(bucket.last_refill, now);
        if secs == 0 {
            return;
        }
        let gained = secs.saturating_mul(u64::from(cfg.refill_per_sec));
        let gained = u32::try_from(gained).unwrap_or(u32::MAX);
        bucket.tokens = bucket
            .tokens
            .saturating_add(gained)
            .min(cfg.max_failed_per_peer);
        bucket.last_refill = now;
    }
}

/// Whole seconds from `since` to `now`, none if `now` is the earlier.
// Its body is not checked: Verus does not know the methods it calls.
#[cfg_attr(verus_only, verus_spec(r => ensures r == if nanos(now) > nanos(since) { (nanos(now) - nanos(since)) / 1_000_000_000 } else { 0 }))]
#[cfg_attr(verus_only, verifier::external_body)]
fn whole_secs_since(since: Instant, now: Instant) -> u64 {
    now.saturating_duration_since(since).as_secs()
}

impl AdmissionFailureLimiter {
    /// A limiter with the given envelope, VALIDATED.
    pub fn try_new(config: AdmissionRateLimitConfig) -> Result<Self, ReplayConfigError> {
        config.validate()?;
        Ok(Self {
            buckets: Mutex::default(),
            config,
            throttled: AtomicU64::new(0),
        })
    }

    /// A limiter with the default envelope (always valid).
    pub fn with_defaults() -> Self {
        Self {
            buckets: Mutex::default(),
            config: AdmissionRateLimitConfig::default(),
            throttled: AtomicU64::new(0),
        }
    }

    /// May `from_node` attempt an admission right now?
    ///
    /// Call BEFORE the signature work. `false` means the peer has spent its
    /// failure budget and must be denied cheaply.
    pub fn may_attempt(&self, from_node: u64, now: Instant) -> bool {
        let mut buckets = self.buckets.lock();
        let allowed = buckets.may_attempt(self.config, from_node, now);
        if !allowed {
            self.throttled.fetch_add(1, Ordering::Relaxed);
        }
        allowed
    }

    /// Charge one failed admission to `from_node`.
    ///
    /// Called ONLY on a denial. A successful admission costs nothing, which is
    /// what keeps honest traffic entirely unaffected.
    pub fn on_failure(&self, from_node: u64, now: Instant) {
        self.buckets.lock().on_failure(self.config, from_node, now);
    }

    /// Admissions refused because the peer's failure budget was exhausted.
    pub fn throttled_denials(&self) -> u64 {
        self.throttled.load(Ordering::Relaxed)
    }

    /// Remaining failure allowance for `from_node` (test/metric surface).
    pub fn tokens_for(&self, from_node: u64) -> u32 {
        self.buckets
            .lock()
            .by_peer
            .get(&from_node)
            .map_or(self.config.max_failed_per_peer, |b| b.tokens)
    }

    /// Peers currently tracked (test/metric surface).
    pub fn tracked_peers(&self) -> usize {
        self.buckets.lock().by_peer.len()
    }
}

/// How much time one map of [`Spent`] covers. Shorter ones give memory back
/// sooner, and make every call look in more of them.
const SLICE: Duration = Duration::from_secs(60);

/// What is left of an admitted call once nothing counts it any more: that
/// there was one, until when its proof could be accepted, and enough of the
/// binding digest to tell a replay from a call id used twice.
///
/// The call is known by a keyed 64-bit hash of `(caller, call_id)`. Two calls
/// with the same one are taken for a collision, and the later is refused. With
/// five million remembered that happens to one call in 10^12.
///
/// Calls are kept by when they end, in maps of [`SLICE`] each, so what is over
/// goes all at once and nothing has to be sorted.
#[derive(Default)]
struct Spent {
    /// Slices are counted from here: the first call's time.
    start: Option<Instant>,
    slices: BTreeMap<u64, Slice>,
}

type Slice = HashMap<u64, SpentCall, BuildHasherDefault<IsHash>>;

struct SpentCall {
    /// Microseconds into its slice, rounded up.
    until: u32,
    digest: [u8; 4],
}

/// For keys that are hashes already.
#[derive(Default)]
struct IsHash(u64);

impl Hasher for IsHash {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, bytes: &[u8]) {
        for byte in bytes {
            self.0 = self.0.rotate_left(8) ^ u64::from(*byte);
        }
    }

    fn write_u64(&mut self, hash: u64) {
        self.0 = hash;
    }
}

impl Spent {
    /// The slice that `at` is in, and how far.
    fn place(&mut self, at: Instant) -> (u64, Duration) {
        let start = *self.start.get_or_insert(at);
        let since = at.saturating_duration_since(start);
        let slice = since.as_secs() / SLICE.as_secs();
        let begins = Duration::from_secs(slice * SLICE.as_secs());
        (slice, since.saturating_sub(begins))
    }

    /// Move the slices that are over as of `now` to `over`. For the caller to
    /// drop once it has let go of the lock: that can take milliseconds.
    fn forget(&mut self, now: Instant, over: &mut Vec<Slice>) {
        let (current, _) = self.place(now);
        while let Some(first) = self.slices.first_entry() {
            if *first.key() >= current {
                break;
            }
            over.push(first.remove());
        }
    }

    /// What a call that was admitted before is refused as.
    fn refuse(&self, call: u64, digest: &[u8; 32], now: Instant) -> Option<ReplayOutcome> {
        let since = now.saturating_duration_since(self.start?);
        for (slice, calls) in &self.slices {
            let Some(spent) = calls.get(&call) else {
                continue;
            };
            let begins = Duration::from_secs(slice * SLICE.as_secs());
            if begins + Duration::from_micros(spent.until.into()) > since {
                return Some(match digest.starts_with(&spent.digest) {
                    true => ReplayOutcome::Replay,
                    false => ReplayOutcome::CallIdCollision,
                });
            }
        }
        None
    }

    fn remember(&mut self, call: u64, digest: &[u8; 32], until: Instant) {
        let (slice, into) = self.place(until);
        // The last slice says how large this one will be. Growing it bit by bit
        // would move it again and again, with every other call waiting.
        let like = self.slices.range(..slice).next_back();
        let size = like.map_or(0, |(_, calls)| calls.len());
        let calls = (self.slices.entry(slice))
            .or_insert_with(|| Slice::with_capacity_and_hasher(size, Default::default()));
        let spent = SpentCall {
            until: into.as_nanos().div_ceil(1_000) as u32,
            digest: [digest[0], digest[1], digest[2], digest[3]],
        };
        calls.insert(call, spent);
    }
}

/// What the guard's one lock covers.
#[derive(Default)]
struct Remembered {
    /// Calls of the last [`HELD_FOR`], which the limits count.
    held: ReplayState,
    /// Every call that has to be refused for longer than that.
    spent: Spent,
}

/// The volatile admission replay guard. One per provider node.
pub struct AdmissionReplayGuard {
    entries: Mutex<Remembered>,
    /// Keys the hashes in [`Spent`], so that no caller can aim at one.
    hash: RandomState,
    config: AdmissionReplayConfig,
    /// Count of admissions denied for GLOBAL capacity — a metric
    /// surface (§2.5: "deny + metric on exhaustion").
    capacity_denials: AtomicU64,
    /// Count of admissions denied for PER-CALLER capacity (E1.5) —
    /// a separate metric so operators can tell a fleet-wide flood
    /// from a single abusive caller.
    per_caller_denials: AtomicU64,
    /// Count of admissions denied because ONE EXTERNAL ORG exhausted its
    /// aggregate allocation (§5) — the signal that identifies an abusive
    /// grantee, which neither the global nor the per-caller counter can.
    per_org_denials: AtomicU64,
    /// Count of admissions denied because the EXTERNAL POOL was full with no
    /// single org over quota — genuinely many active external orgs, and
    /// notably NOT a state in which the provider's own org is affected.
    external_pool_denials: AtomicU64,
}

impl AdmissionReplayGuard {
    /// A guard with the given ceilings, VALIDATED (Kyra E1 audit) —
    /// see [`AdmissionReplayConfig::validate`]. Prefer this over
    /// [`Self::new`] on any config not known-good at compile time.
    pub fn try_new(config: AdmissionReplayConfig) -> Result<Self, ReplayConfigError> {
        config.validate()?;
        Ok(Self::from_validated(config))
    }

    fn from_validated(config: AdmissionReplayConfig) -> Self {
        Self {
            entries: Mutex::default(),
            hash: RandomState::new(),
            config,
            capacity_denials: AtomicU64::new(0),
            per_caller_denials: AtomicU64::new(0),
            per_org_denials: AtomicU64::new(0),
            external_pool_denials: AtomicU64::new(0),
        }
    }

    /// A guard with the given ceilings. Panics on an invalid config
    /// (loud, not silently clamped) — use [`Self::try_new`] when the
    /// config comes from untrusted/dynamic input.
    pub fn new(config: AdmissionReplayConfig) -> Self {
        match Self::try_new(config) {
            Ok(guard) => guard,
            Err(e) => panic!("invalid AdmissionReplayConfig: {e}"),
        }
    }

    /// A guard with the default ceilings (always valid).
    pub fn with_defaults() -> Self {
        Self::from_validated(AdmissionReplayConfig::default())
    }

    /// Atomic insert-or-deny (the last step of §2.4). `now` is the
    /// monotonic clock (real callers pass `Instant::now()`;
    /// `expires_at` is `now + proof-remaining-ttl + skew`,
    /// precomputed by the caller so the guard never touches a wall
    /// clock).
    ///
    /// One lock acquisition covers eviction, the collision check,
    /// and the insert, so two concurrent presentations of one
    /// proof can never both see "absent" and both admit.
    ///
    /// The call counts towards the limits for [`HELD_FOR`] at most, and is
    /// refused until `expires_at`.
    pub fn admit(
        &self,
        principal: ReplayPrincipal<'_>,
        call_id: u64,
        binding_digest: [u8; 32],
        expires_at: Instant,
        now: Instant,
    ) -> ReplayOutcome {
        let call = self.hash.hash_one((principal.caller, call_id));
        let held_until = expires_at.min(now + HELD_FOR);
        // Made before the lock is taken, so dropped after it is let go.
        let mut over = Vec::new();
        let mut st = self.entries.lock();
        st.spent.forget(now, &mut over);
        if let Some(refused) = st.spent.refuse(call, &binding_digest, now) {
            return refused;
        }
        let outcome = st.held.admit(
            &self.config,
            principal,
            call_id,
            binding_digest,
            held_until,
            now,
        );
        if outcome == ReplayOutcome::Admitted && held_until < expires_at {
            st.spent.remember(call, &binding_digest, expires_at);
        }
        drop(st);
        let denials = match outcome {
            ReplayOutcome::Admitted | ReplayOutcome::Replay | ReplayOutcome::CallIdCollision => {
                return outcome
            }
            ReplayOutcome::CapacityExhausted => &self.capacity_denials,
            ReplayOutcome::PerCallerCapacityExhausted => &self.per_caller_denials,
            ReplayOutcome::PerOrganizationCapacityExhausted => &self.per_org_denials,
            ReplayOutcome::ExternalPoolCapacityExhausted => &self.external_pool_denials,
        };
        denials.fetch_add(1, Ordering::Relaxed);
        outcome
    }

    /// Reclaim every entry whose window has closed as of `now`.
    /// Optional maintenance — [`Self::admit`] reclaims lazily at
    /// capacity — but a periodic sweep keeps steady-state memory
    /// low. Returns how many entries were reclaimed.
    pub fn evict_expired(&self, now: Instant) -> usize {
        let mut over = Vec::new();
        let mut st = self.entries.lock();
        st.spent.forget(now, &mut over);
        st.held.reclaim_expired(now, usize::MAX)
    }

    /// Entries that count towards the limits, across all callers (test/metric
    /// surface). Calls older than [`HELD_FOR`] are not among them, and are
    /// refused all the same.
    pub fn len(&self) -> usize {
        self.entries.lock().held.total
    }

    /// `true` iff no entry counts towards the limits.
    pub fn is_empty(&self) -> bool {
        self.entries.lock().held.total == 0
    }

    /// Number of entries that count towards one caller's limit
    /// (test/metric surface).
    pub fn caller_len(&self, caller: &EntityId) -> usize {
        self.entries
            .lock()
            .held
            .by_caller
            .get(caller)
            .map_or(0, HashMap::len)
    }

    /// Total admissions denied for GLOBAL capacity since construction.
    pub fn capacity_denials(&self) -> u64 {
        self.capacity_denials.load(Ordering::Relaxed)
    }

    /// Live entries charged to one acting org, across ALL of its member
    /// identities (§5 test/metric surface).
    pub fn org_len(&self, org: &OrgId) -> usize {
        self.entries.lock().held.org_live(org)
    }

    /// Live entries drawing on the EXTERNAL pool (§5 test/metric surface).
    pub fn external_len(&self) -> usize {
        self.entries.lock().held.external_total
    }

    /// Total admissions denied because one EXTERNAL ORG exhausted its
    /// aggregate allocation (§5). Operators should read a rising value here as
    /// "one grantee is misbehaving", distinct from
    /// [`Self::capacity_denials`] ("the whole guard is under pressure").
    pub fn per_org_denials(&self) -> u64 {
        self.per_org_denials.load(Ordering::Relaxed)
    }

    /// Total admissions denied because the EXTERNAL POOL filled with no single
    /// org over quota (§5) — many active external orgs, owner org unaffected.
    pub fn external_pool_denials(&self) -> u64 {
        self.external_pool_denials.load(Ordering::Relaxed)
    }

    /// Total admissions denied for PER-CALLER capacity (E1.5) since
    /// construction.
    pub fn per_caller_denials(&self) -> u64 {
        self.per_caller_denials.load(Ordering::Relaxed)
    }
}

impl std::fmt::Debug for AdmissionReplayGuard {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AdmissionReplayGuard")
            .field("entries", &self.len())
            .field("max_entries", &self.config.max_entries)
            .field(
                "max_entries_per_caller",
                &self.config.max_entries_per_caller,
            )
            .field("capacity_denials", &self.capacity_denials())
            .field("per_caller_denials", &self.per_caller_denials())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn caller(byte: u8) -> EntityId {
        EntityId::from_bytes([byte; 32])
    }

    /// The provider's OWN org, for every pre-§5 witness.
    fn owner_org() -> OrgId {
        OrgId([0xAA; 32])
    }

    /// A distinct external org.
    fn external_org(byte: u8) -> OrgId {
        OrgId([byte; 32])
    }

    /// Pre-§5 shim: admit as the provider's OWN org.
    ///
    /// The existing witnesses are about replay / collision / per-caller
    /// ceilings — none is about trust-domain partitioning — so charging them
    /// to the owner org keeps each one testing exactly what it always did,
    /// rather than silently acquiring a second reason to fail.
    fn admit_owner(
        guard: &AdmissionReplayGuard,
        caller: &EntityId,
        call_id: u64,
        digest: [u8; 32],
        expires: Instant,
        now: Instant,
    ) -> ReplayOutcome {
        let owner = owner_org();
        guard.admit(
            ReplayPrincipal {
                caller,
                acting_org: &owner,
                provider_owner_org: &owner,
            },
            call_id,
            digest,
            expires,
            now,
        )
    }

    /// Admit as a member identity of `org`, an EXTERNAL org.
    fn admit_external(
        guard: &AdmissionReplayGuard,
        org: &OrgId,
        caller: &EntityId,
        call_id: u64,
        digest: [u8; 32],
        expires: Instant,
        now: Instant,
    ) -> ReplayOutcome {
        let owner = owner_org();
        guard.admit(
            ReplayPrincipal {
                caller,
                acting_org: org,
                provider_owner_org: &owner,
            },
            call_id,
            digest,
            expires,
            now,
        )
    }

    // ==================================================================
    // §6 — per-peer throttle on compelled signature work.
    // ==================================================================

    fn limiter() -> AdmissionFailureLimiter {
        AdmissionFailureLimiter::try_new(AdmissionRateLimitConfig {
            max_failed_per_peer: 4,
            refill_per_sec: 2,
            max_tracked_peers: 8,
        })
        .expect("valid envelope")
    }

    /// The property that makes this design defensible: an honest caller is
    /// COMPLETELY unaffected, however fast it calls.
    ///
    /// A per-attempt limiter would throttle legitimate traffic, and picking a
    /// rate that suits every deployment is exactly the guess that makes such
    /// limits wrong. Charging on FAILURE instead keys on the attacker's actual
    /// distinguishing property — its admissions fail; a real caller's succeed.
    #[test]
    fn a_peer_whose_admissions_succeed_is_never_throttled() {
        let lim = limiter();
        let now = Instant::now();
        const PEER: u64 = 7;

        // Far more attempts than the burst allowance, none of them failures.
        for _ in 0..1_000 {
            assert!(
                lim.may_attempt(PEER, now),
                "a successful caller must never be throttled — charging per \
                 ATTEMPT would penalise exactly the traffic we want",
            );
        }
        assert_eq!(lim.throttled_denials(), 0);
        assert_eq!(
            lim.tracked_peers(),
            0,
            "a peer with no failures costs nothing to track"
        );
    }

    /// A failing peer spends its burst and is then refused BEFORE the
    /// signature work — which is the resource being protected.
    #[test]
    fn a_failing_peer_exhausts_its_budget_and_is_refused() {
        let lim = limiter();
        let now = Instant::now();
        const PEER: u64 = 9;

        for _ in 0..4 {
            assert!(lim.may_attempt(PEER, now));
            lim.on_failure(PEER, now);
        }
        assert_eq!(lim.tokens_for(PEER), 0);
        assert!(
            !lim.may_attempt(PEER, now),
            "the peer must be refused once its failure budget is spent",
        );
        assert_eq!(lim.throttled_denials(), 1);
    }

    /// Throttling is per PEER: one abusive session must not deny another.
    #[test]
    fn throttling_one_peer_leaves_others_untouched() {
        let lim = limiter();
        let now = Instant::now();
        const NOISY: u64 = 1;
        const QUIET: u64 = 2;

        for _ in 0..4 {
            lim.on_failure(NOISY, now);
        }
        assert!(!lim.may_attempt(NOISY, now));
        assert!(
            lim.may_attempt(QUIET, now),
            "a second peer's allowance must be untouched by the first's abuse",
        );
    }

    /// The budget refills, so a legitimately misconfigured client recovers
    /// without operator intervention. A zero-refill envelope would make the
    /// first burst permanent, which `validate` refuses for this reason.
    #[test]
    fn the_budget_refills_over_time() {
        let lim = limiter();
        let t0 = Instant::now();
        const PEER: u64 = 3;

        for _ in 0..4 {
            lim.on_failure(PEER, t0);
        }
        assert!(!lim.may_attempt(PEER, t0));

        // 2 tokens/sec: one second restores two attempts.
        let later = t0 + Duration::from_secs(1);
        assert!(
            lim.may_attempt(PEER, later),
            "a throttled peer must recover on its own — otherwise one expired \
             proof at startup takes a client out until restart",
        );
        assert_eq!(lim.tokens_for(PEER), 2);

        // Refill saturates at the burst ceiling rather than growing unbounded.
        let much_later = t0 + Duration::from_secs(3_600);
        lim.may_attempt(PEER, much_later);
        assert_eq!(lim.tokens_for(PEER), 4);
    }

    /// The tracking map is bounded, so the limiter cannot become the memory
    /// exhaustion it exists to prevent.
    #[test]
    fn tracked_peers_are_bounded() {
        let lim = limiter();
        let now = Instant::now();
        for peer in 0..64u64 {
            lim.on_failure(peer, now + Duration::from_millis(peer));
        }
        assert!(
            lim.tracked_peers() <= 8,
            "peer tracking must stay within max_tracked_peers, got {}",
            lim.tracked_peers(),
        );
    }

    /// A degenerate envelope is refused loudly. Zero refill in particular
    /// would make the first burst permanent.
    #[test]
    fn a_degenerate_rate_limit_envelope_is_refused() {
        assert!(AdmissionRateLimitConfig {
            max_failed_per_peer: 0,
            refill_per_sec: 1,
            max_tracked_peers: 8,
        }
        .validate()
        .is_err());
        assert!(AdmissionRateLimitConfig {
            max_failed_per_peer: 4,
            refill_per_sec: 0,
            max_tracked_peers: 8,
        }
        .validate()
        .is_err());
        assert!(AdmissionRateLimitConfig::default().validate().is_ok());
    }
    // ==================================================================
    // §5 — trust-domain partitioning of the replay budget.
    //
    // The per-caller ceiling is correct in isolation and does not COMPOSE:
    // `max_entries / max_entries_per_caller == 16`, so sixteen identities
    // saturate the global map and the provider then denies its OWN owner-org
    // callers. Minting sixteen identities is one org-admin action, which is
    // what made the coalition cheap. Raising `max_entries` would only change
    // the coalition size; these tests pin the partition instead.
    // ==================================================================

    /// A tiny envelope with the same SHAPE as the shipped default
    /// (reserve < total, per-org <= external pool), so the properties are
    /// exercised without allocating 65 536 entries per test.
    ///
    /// `max_entries_per_caller` is deliberately BELOW the org quota, so
    /// filling an org's allocation requires a COALITION of identities — the
    /// realistic shape, and the one the attack exploits. With per-caller equal
    /// to per-org a single identity would trip the caller ceiling first and
    /// the org quota would never be the binding constraint under test.
    fn partitioned() -> AdmissionReplayGuard {
        AdmissionReplayGuard::new(AdmissionReplayConfig {
            max_entries: 40,
            owner_reserved_entries: 10, // external pool = 30
            max_entries_per_external_org: 8,
            max_entries_per_caller: 4, // so one org needs 2 identities
            fair_share_from_percent: 0,
        })
    }

    /// Fill `org` with up to `identities * 4` entries, using distinct member
    /// identities — the coalition shape. Returns (admitted, per-org denials).
    fn flood_org(
        guard: &AdmissionReplayGuard,
        org: &OrgId,
        identities: impl IntoIterator<Item = u8>,
        expires: Instant,
        now: Instant,
    ) -> (usize, usize) {
        let (mut admitted, mut denied) = (0usize, 0usize);
        for identity in identities {
            for call in 0..4u64 {
                match admit_external(
                    guard,
                    org,
                    &caller(identity),
                    call + u64::from(identity) * 1_000,
                    [identity; 32],
                    expires,
                    now,
                ) {
                    ReplayOutcome::Admitted => admitted += 1,
                    ReplayOutcome::PerOrganizationCapacityExhausted => denied += 1,
                    ReplayOutcome::ExternalPoolCapacityExhausted => denied += 1,
                    other => panic!("unexpected outcome {other:?}"),
                }
            }
        }
        (admitted, denied)
    }

    /// Witness 1 — sixteen identities from ONE external org collectively stop
    /// at the org quota, not at sixteen times the per-caller quota.
    ///
    /// This is the reported attack, scaled down: the coalition shares ONE
    /// allocation because the quota is keyed on the verified acting org.
    #[test]
    fn many_identities_from_one_external_org_share_one_allocation() {
        let guard = partitioned();
        let now = Instant::now();
        let expires = now + Duration::from_secs(30);
        let org = external_org(0xB1);

        let (admitted, denied) = flood_org(&guard, &org, 0..16u8, expires, now);

        assert_eq!(
            admitted, 8,
            "sixteen identities from one org must share the SINGLE 8-entry org \
             allocation — if each got its own, the coalition wins",
        );
        assert!(denied > 0);
        assert_eq!(guard.org_len(&org), 8);
        assert_eq!(
            guard.per_org_denials(),
            denied as u64,
            "the per-ORG denial metric must fire, so an operator can attribute \
             this to one grantee rather than to fleet-wide pressure",
        );
        assert_eq!(
            guard.per_caller_denials(),
            0,
            "not a per-caller denial: naming a single identity would point the \
             operator at the wrong subject, since identities are free to mint",
        );
    }

    /// Witness 2 — filling the ENTIRE external pool cannot deny a fresh
    /// owner-org call. The headline property.
    #[test]
    fn a_full_external_pool_never_denies_the_owner_org() {
        let guard = partitioned();
        let now = Instant::now();
        let expires = now + Duration::from_secs(30);

        // Enough distinct orgs (2 identities each) that the POOL, not any one
        // org quota, is what stops them.
        let mut external_admitted = 0usize;
        for org_byte in 0..8u8 {
            let org = external_org(0xC0 + org_byte);
            let (a, _) = flood_org(
                &guard,
                &org,
                [org_byte * 2 + 100, org_byte * 2 + 101],
                expires,
                now,
            );
            external_admitted += a;
        }
        assert_eq!(
            external_admitted, 30,
            "external traffic must be capped at max_entries - owner_reserved",
        );
        assert_eq!(guard.external_len(), 30);

        assert_eq!(
            admit_external(
                &guard,
                &external_org(0xFE),
                &caller(99),
                1,
                [9u8; 32],
                expires,
                now
            ),
            ReplayOutcome::ExternalPoolCapacityExhausted,
        );

        assert_eq!(
            admit_owner(&guard, &caller(200), 1, [7u8; 32], expires, now),
            ReplayOutcome::Admitted,
            "an external coalition of ANY size must never deny the provider's \
             own org — this is the entire point of the reserve",
        );
    }

    /// Witness 3 — owner traffic may BORROW unused external capacity, so the
    /// partition costs nothing when there is no external load.
    #[test]
    fn owner_traffic_borrows_idle_external_capacity() {
        let guard = partitioned();
        let now = Instant::now();
        let expires = now + Duration::from_secs(30);

        // No external traffic at all: the owner should reach the GLOBAL cap
        // (40), not stop at its 10-entry reserve. 10 identities x 4 each.
        let mut admitted = 0usize;
        for identity in 0..10u8 {
            for call in 0..4u64 {
                if admit_owner(
                    &guard,
                    &caller(identity),
                    call,
                    [identity; 32],
                    expires,
                    now,
                ) == ReplayOutcome::Admitted
                {
                    admitted += 1;
                }
            }
        }
        assert_eq!(
            admitted, 40,
            "owner traffic must borrow idle external capacity up to the global \
             cap; stopping at the 10-entry reserve would make the partition a \
             throughput regression rather than a safety property",
        );
        assert_eq!(guard.len(), 40);
    }

    /// Witness 4 — distinct external orgs have INDEPENDENT allocations. One
    /// abusive grantee must not spend another grantee's quota.
    #[test]
    fn distinct_external_orgs_have_independent_allocations() {
        let guard = partitioned();
        let now = Instant::now();
        let expires = now + Duration::from_secs(30);
        let noisy = external_org(0xB1);
        let quiet = external_org(0xB2);

        let (admitted, _) = flood_org(&guard, &noisy, [1u8, 11u8], expires, now);
        assert_eq!(admitted, 8);
        assert_eq!(
            admit_external(&guard, &noisy, &caller(21), 0, [21u8; 32], expires, now),
            ReplayOutcome::PerOrganizationCapacityExhausted,
            "a THIRD fresh identity must still be refused — the quota is the \
             org's, not the identity's",
        );

        let (quiet_admitted, quiet_denied) = flood_org(&guard, &quiet, [2u8, 12u8], expires, now);
        assert_eq!(
            quiet_admitted, 8,
            "a second org's quota must be untouched by the first's abuse",
        );
        assert_eq!(quiet_denied, 0);
        assert_eq!(guard.org_len(&noisy), 8);
        assert_eq!(guard.org_len(&quiet), 8);
    }

    /// Witness 5 — expiry reclamation decrements caller, ORG, external-pool
    /// and global counts in step.
    ///
    /// A counter that fails to decrement drifts upward forever and eventually
    /// denies a legitimate caller with no live entries to justify it — a leak
    /// that only shows up under sustained load, which is when it is hardest to
    /// diagnose. All four are asserted, before and after.
    #[test]
    fn reclamation_releases_every_counter_in_step() {
        let guard = partitioned();
        let t0 = Instant::now();
        let short = t0 + Duration::from_secs(5);
        let org = external_org(0xB1);

        let (admitted, _) = flood_org(&guard, &org, [1u8, 11u8], short, t0);
        assert_eq!(admitted, 8);
        assert_eq!(guard.len(), 8, "global");
        assert_eq!(guard.org_len(&org), 8, "per-org");
        assert_eq!(guard.external_len(), 8, "external pool");
        assert_eq!(guard.caller_len(&caller(1)), 4, "per-caller");

        let later = t0 + Duration::from_secs(6);
        assert_eq!(guard.evict_expired(later), 8);

        assert_eq!(guard.len(), 0, "global count leaked");
        assert_eq!(guard.org_len(&org), 0, "per-org count leaked");
        assert_eq!(guard.external_len(), 0, "external-pool count leaked");
        assert_eq!(guard.caller_len(&caller(1)), 0, "per-caller count leaked");

        assert_eq!(
            admit_external(
                &guard,
                &org,
                &caller(1),
                100,
                [1u8; 32],
                later + Duration::from_secs(30),
                later
            ),
            ReplayOutcome::Admitted,
            "a reclaimed org slot must be usable again, or the quota is a \
             one-way ratchet",
        );
    }

    /// Witness 6 — the three capacity outcomes are DISTINCT, so an operator
    /// can tell an abusive grantee from external saturation from true global
    /// exhaustion. Conflating them is what makes this class of incident
    /// unattributable.
    #[test]
    fn the_three_capacity_outcomes_are_distinguishable() {
        let now = Instant::now();
        let expires = now + Duration::from_secs(30);

        // (a) one org over ITS quota; pool and global both fine.
        let guard = partitioned();
        let org = external_org(0xB1);
        flood_org(&guard, &org, [1u8, 11u8], expires, now);
        assert_eq!(
            admit_external(&guard, &org, &caller(21), 0, [21u8; 32], expires, now),
            ReplayOutcome::PerOrganizationCapacityExhausted,
        );
        assert_eq!(guard.per_org_denials(), 1);
        assert_eq!(guard.external_pool_denials(), 0);
        assert_eq!(guard.capacity_denials(), 0);

        // (b) external pool full, no single org over quota.
        let guard = partitioned();
        for org_byte in 0..8u8 {
            let org = external_org(0xC0 + org_byte);
            flood_org(
                &guard,
                &org,
                [org_byte * 2 + 100, org_byte * 2 + 101],
                expires,
                now,
            );
        }
        assert_eq!(
            admit_external(
                &guard,
                &external_org(0xFE),
                &caller(99),
                1,
                [9u8; 32],
                expires,
                now
            ),
            ReplayOutcome::ExternalPoolCapacityExhausted,
        );
        assert!(guard.external_pool_denials() >= 1);
        assert_eq!(
            guard.capacity_denials(),
            0,
            "external saturation is NOT global exhaustion — the owner reserve \
             is free by construction, so reporting it as global would send an \
             operator looking for fleet-wide pressure that does not exist",
        );

        // (c) true global exhaustion, reachable only by OWNER traffic.
        let guard = partitioned();
        for identity in 0..10u8 {
            for call in 0..4u64 {
                admit_owner(
                    &guard,
                    &caller(identity),
                    call,
                    [identity; 32],
                    expires,
                    now,
                );
            }
        }
        assert_eq!(guard.len(), 40);
        assert_eq!(
            admit_owner(&guard, &caller(50), 1, [50u8; 32], expires, now),
            ReplayOutcome::CapacityExhausted,
        );
        assert_eq!(guard.capacity_denials(), 1);
        assert_eq!(guard.per_org_denials(), 0);
        assert_eq!(guard.external_pool_denials(), 0);
    }

    /// The envelope invariants are refused loudly, not clamped: a reserve at
    /// or above the total would leave external callers nothing, and a per-org
    /// quota above the external pool would make the pool bound unreachable.
    #[test]
    fn an_inconsistent_envelope_is_refused() {
        let reserve_too_big = AdmissionReplayConfig {
            max_entries: 100,
            owner_reserved_entries: 100,
            max_entries_per_external_org: 10,
            max_entries_per_caller: 10,
            fair_share_from_percent: 0,
        };
        assert!(matches!(
            reserve_too_big.validate(),
            Err(ReplayConfigError::OwnerReserveNotBelowGlobal { .. })
        ));

        let org_quota_too_big = AdmissionReplayConfig {
            max_entries: 100,
            owner_reserved_entries: 95, // external pool = 5
            max_entries_per_external_org: 10,
            max_entries_per_caller: 10,
            fair_share_from_percent: 0,
        };
        assert!(matches!(
            org_quota_too_big.validate(),
            Err(ReplayConfigError::PerExternalOrgAboveExternalPool { .. })
        ));

        // The shipped default must itself be valid.
        assert!(AdmissionReplayConfig::default().validate().is_ok());
    }

    #[test]
    fn first_admit_records_and_replay_is_denied() {
        let guard = AdmissionReplayGuard::with_defaults();
        let now = Instant::now();
        let expires = now + Duration::from_secs(30);
        let digest = [1u8; 32];

        assert_eq!(
            admit_owner(&guard, &caller(1), 7, digest, expires, now),
            ReplayOutcome::Admitted
        );
        // Same proof re-presented within the window: replay.
        assert_eq!(
            admit_owner(&guard, &caller(1), 7, digest, expires, now),
            ReplayOutcome::Replay
        );
        assert_eq!(guard.len(), 1);
    }

    #[test]
    fn same_call_id_different_binding_is_a_collision() {
        let guard = AdmissionReplayGuard::with_defaults();
        let now = Instant::now();
        let expires = now + Duration::from_secs(30);

        assert_eq!(
            admit_owner(&guard, &caller(1), 7, [1u8; 32], expires, now),
            ReplayOutcome::Admitted
        );
        assert_eq!(
            admit_owner(&guard, &caller(1), 7, [2u8; 32], expires, now),
            ReplayOutcome::CallIdCollision
        );
    }

    #[test]
    fn distinct_callers_and_call_ids_are_independent() {
        let guard = AdmissionReplayGuard::with_defaults();
        let now = Instant::now();
        let expires = now + Duration::from_secs(30);
        let digest = [1u8; 32];

        assert_eq!(
            admit_owner(&guard, &caller(1), 7, digest, expires, now),
            ReplayOutcome::Admitted
        );
        // Different call_id, same caller: independent.
        assert_eq!(
            admit_owner(&guard, &caller(1), 8, digest, expires, now),
            ReplayOutcome::Admitted
        );
        // Different caller, same call_id: independent.
        assert_eq!(
            admit_owner(&guard, &caller(2), 7, digest, expires, now),
            ReplayOutcome::Admitted
        );
        assert_eq!(guard.len(), 3);
    }

    /// How long a call with a proof of 30 s is refused if it comes again.
    const LIFE: Duration = Duration::from_secs(330);

    /// `rate` calls a second from each of `callers`, for `secs`. All have to
    /// be admitted.
    fn sustain(guard: &AdmissionReplayGuard, callers: u8, rate: u64, secs: u64, start: Instant) {
        for i in 0..rate * secs {
            let now = start + Duration::from_micros(i * 1_000_000 / rate);
            for c in 0..callers {
                let outcome = admit_owner(guard, &caller(c), i, [c; 32], now + LIFE, now);
                assert_eq!(outcome, ReplayOutcome::Admitted, "call {i} of {c}");
            }
        }
    }

    /// The defaults sustain their advertised rate for longer than an entry
    /// lives, which is what a cap of N entries has to mean: the old per-caller
    /// default refused a caller at 12 calls a second, 330 s in.
    #[test]
    fn the_default_caps_sustain_8000_calls_a_second_from_a_lone_caller() {
        let guard = AdmissionReplayGuard::with_defaults();
        sustain(&guard, 1, 8_000, 70, Instant::now());
        // Reclaimed as it went: no more than one window's worth is held.
        assert!(guard.len() <= 8_000 * 31, "{} held", guard.len());
    }

    /// Four computers read the brake unit's sensors, 5,600 times a second in
    /// all. With entries that lived for 330 s, it refused the busiest of them
    /// after a minute and a half.
    #[test]
    fn the_default_caps_carry_a_car_for_as_long_as_it_drives() {
        // A hundredth of the calls and of the room, for ten minutes.
        let all = AdmissionReplayConfig::default();
        let guard = AdmissionReplayGuard::new(AdmissionReplayConfig {
            max_entries: all.max_entries / 100,
            max_entries_per_caller: all.max_entries_per_caller / 100,
            owner_reserved_entries: all.owner_reserved_entries / 100,
            max_entries_per_external_org: all.max_entries_per_external_org / 100,
            fair_share_from_percent: all.fair_share_from_percent,
        });
        sustain(&guard, 4, 14, 600, Instant::now());
    }

    /// A call stops to count long before its proof stops to be good. It is
    /// refused to the end, by the same name as before.
    #[test]
    fn a_call_that_no_longer_counts_is_still_refused() {
        let guard = AdmissionReplayGuard::with_defaults();
        let t = Instant::now();
        let until = t + LIFE;
        let again = |digest: u8, now| admit_owner(&guard, &caller(1), 7, [digest; 32], until, now);
        assert_eq!(again(1, t), ReplayOutcome::Admitted);
        assert_eq!(guard.len(), 1);

        let quiet = t + HELD_FOR;
        assert_eq!(guard.evict_expired(quiet), 1);
        assert!(guard.is_empty());
        for now in [quiet, t + 2 * SLICE, until - Duration::from_micros(1)] {
            assert_eq!(again(1, now), ReplayOutcome::Replay);
            assert_eq!(again(2, now), ReplayOutcome::CallIdCollision);
        }
        assert!(guard.is_empty(), "a refused call takes no room");
        // Another caller's call of that number is not that call.
        let other = admit_owner(&guard, &caller(2), 7, [1; 32], quiet + LIFE, quiet);
        assert_eq!(other, ReplayOutcome::Admitted);

        let next = admit_owner(&guard, &caller(1), 7, [2; 32], until + LIFE, until);
        assert_eq!(next, ReplayOutcome::Admitted, "its window closed");
    }

    #[test]
    fn what_is_over_is_forgotten() {
        let guard = AdmissionReplayGuard::with_defaults();
        let t = Instant::now();
        sustain(&guard, 1, 10, 600, t);
        let spent = || {
            let st = guard.entries.lock();
            st.spent.slices.values().map(HashMap::len).sum::<usize>()
        };
        let most = 10 * (LIFE + SLICE).as_secs() as usize + 1;
        assert!((3_300..=most).contains(&spent()), "{}", spent());
        guard.evict_expired(t + Duration::from_secs(600) + LIFE + SLICE);
        assert_eq!(spent(), 0);
    }

    /// The guard answers as one would that keeps every call to its end, also
    /// when times go back a little, as those of two threads do.
    #[test]
    fn forgetting_the_details_changes_no_answer() {
        let mut seed = 0x9E37_79B9_7F4A_7C15_u64;
        let mut below = |n: u64| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed % n
        };
        let guard = AdmissionReplayGuard::with_defaults();
        let mut all: HashMap<(u8, u64), (u8, Instant)> = HashMap::new();
        let mut latest = Instant::now() + Duration::from_secs(1);
        let mut said = [0; 3];
        for _ in 0..50_000 {
            latest += Duration::from_millis(below(400));
            let now = latest - Duration::from_micros(below(100));
            let (c, id, digest) = (below(3) as u8, below(1_500), below(2) as u8);
            let until = now + Duration::from_millis(1 + below(630_000));
            let expected = match all.get(&(c, id)) {
                Some((same, end)) if *end > latest => match *same == digest {
                    true => ReplayOutcome::Replay,
                    false => ReplayOutcome::CallIdCollision,
                },
                // Over for one thread and not for the other: both are right.
                Some((_, end)) if *end > now => continue,
                _ => ReplayOutcome::Admitted,
            };
            let outcome = admit_owner(&guard, &caller(c), id, [digest; 32], until, now);
            assert_eq!(outcome, expected);
            match outcome {
                ReplayOutcome::Admitted => {
                    all.insert((c, id), (digest, until));
                    said[0] += 1;
                }
                ReplayOutcome::Replay => said[1] += 1,
                _ => said[2] += 1,
            }
        }
        assert!(said.iter().all(|times| *times > 5_000), "{said:?}");
    }

    fn roomy() -> AdmissionReplayConfig {
        AdmissionReplayConfig {
            max_entries: 1_000,
            max_entries_per_caller: 50,
            owner_reserved_entries: 200,
            max_entries_per_external_org: 50,
            fair_share_from_percent: 50,
        }
    }

    /// Admit call ids from `from` up until one is refused.
    fn fill(from: u64, mut call: impl FnMut(u64) -> ReplayOutcome) -> (usize, ReplayOutcome) {
        for id in from.. {
            let outcome = call(id);
            if outcome != ReplayOutcome::Admitted {
                return ((id - from) as usize, outcome);
            }
        }
        unreachable!()
    }

    /// One caller on a quiet guard may hold half of it, and no more: what is
    /// left is shared out under the limits, to callers of both kinds.
    #[test]
    fn a_lone_caller_may_use_half_the_guard_and_the_rest_is_shared() {
        let guard = AdmissionReplayGuard::new(roomy());
        let t = Instant::now();
        let (soon, later) = (t + Duration::from_secs(10), t + Duration::from_secs(60));
        let owner = |c: u8, until, now| {
            let guard = &guard;
            move |id| admit_owner(guard, &caller(c), id, [c; 32], until, now)
        };
        let full = ReplayOutcome::PerCallerCapacityExhausted;
        assert_eq!(fill(0, owner(1, soon, t)), (500, full));

        // It cannot take more, and it cannot keep the others from a share.
        assert_eq!(fill(0, owner(2, later, t)), (50, full));
        let org = external_org(0xE1);
        let external = |id| admit_external(&guard, &org, &caller(id as u8), id, [9; 32], later, t);
        let refused = ReplayOutcome::PerOrganizationCapacityExhausted;
        assert_eq!(fill(10, external), (50, refused));

        // Once its window closes the guard is quiet again, and so is free to
        // the next busy caller. Nothing live was given up on the way.
        let now = t + Duration::from_secs(11);
        assert_eq!(fill(1_000, owner(2, later, now)), (400, full));
        assert_eq!(guard.len(), 500);
        assert_eq!(guard.caller_len(&caller(2)), 450);
        assert_eq!(guard.org_len(&org), 50);
    }

    /// With a large owner reserve the external pool is small, and one external
    /// org must not take it all because the guard as a whole looks empty.
    #[test]
    fn an_external_org_may_use_half_the_external_pool_not_all_of_it() {
        let config = AdmissionReplayConfig {
            owner_reserved_entries: 800,
            ..roomy()
        };
        let guard = AdmissionReplayGuard::new(config);
        let t = Instant::now();
        let until = t + Duration::from_secs(60);
        let one_identity = |org: u8| {
            let guard = &guard;
            let external = external_org(org);
            move |id| admit_external(guard, &external, &caller(org), id, [1; 32], until, t)
        };
        let full = ReplayOutcome::PerCallerCapacityExhausted;
        assert_eq!(fill(0, one_identity(0xE1)), (100, full), "half of 200");
        assert_eq!(fill(0, one_identity(0xE2)), (50, full), "its share");
        // More identities do not get an org more.
        let org = external_org(0xE1);
        let another = admit_external(&guard, &org, &caller(7), 1, [1; 32], until, t);
        assert_eq!(another, ReplayOutcome::PerOrganizationCapacityExhausted);
        // And the owner's own callers still have what is theirs.
        let owner = |id| admit_owner(&guard, &caller(3), id, [1; 32], until, t);
        assert_eq!(fill(0, owner), (350, full), "up to half the guard");
    }

    #[test]
    fn a_fair_share_threshold_that_never_applies_is_refused() {
        for (percent, ok) in [(0, true), (99, true), (100, false), (255, false)] {
            let config = AdmissionReplayConfig {
                fair_share_from_percent: percent,
                ..roomy()
            };
            assert_eq!(config.validate().is_ok(), ok, "{percent}");
        }
    }

    /// Reclamation is in expiry order, not arrival order; a live entry is
    /// never dropped with the expired ones around it; and a re-used call id
    /// leaves with its LATER window, not with the one it replaced.
    #[test]
    fn reclaiming_follows_expiry_and_never_touches_a_live_entry() {
        let guard = AdmissionReplayGuard::with_defaults();
        let t = Instant::now();
        // Quarters of a second: none of this is about HELD_FOR.
        let at = |n: u64| t + Duration::from_millis(250 * n);
        let c = caller(2);
        for (id, expires) in [(1, 30), (2, 10), (3, 20), (4, 40)] {
            admit_owner(&guard, &c, id, [id as u8; 32], at(expires), t);
        }
        assert_eq!(guard.evict_expired(at(20)), 2, "2 and 3");
        for id in [1, 4] {
            let again = admit_owner(&guard, &c, id, [id as u8; 32], at(99), at(20));
            assert_eq!(again, ReplayOutcome::Replay, "{id} is still live");
        }
        // Call id 2's window closed, so it may be used again, until 60.
        let reused = admit_owner(&guard, &c, 2, [9; 32], at(60), at(20));
        assert_eq!(reused, ReplayOutcome::Admitted);
        assert_eq!(guard.evict_expired(at(50)), 2, "1 and 4");
        let replayed = admit_owner(&guard, &c, 2, [9; 32], at(99), at(50));
        assert_eq!(replayed, ReplayOutcome::Replay);
        assert_eq!(guard.evict_expired(at(60)), 1);
        assert!(guard.is_empty());
        assert!(guard.entries.lock().held.by_expiry.is_empty());

        // Behind a backlog longer than one admission reclaims, an expired id
        // is still reusable at once.
        for id in 0..50 {
            admit_owner(&guard, &c, id, [1; 32], at(100 + id), at(60));
        }
        let reused = admit_owner(&guard, &c, 49, [2; 32], at(300), at(200));
        assert_eq!(reused, ReplayOutcome::Admitted);
        // The record it left behind does not take the new entry with it.
        guard.evict_expired(at(200));
        assert_eq!(guard.len(), 1);
        let replayed = admit_owner(&guard, &c, 49, [2; 32], at(400), at(200));
        assert_eq!(replayed, ReplayOutcome::Replay);
        assert_eq!(guard.evict_expired(at(300)), 1);
        assert!(guard.entries.lock().held.by_expiry.is_empty());
    }

    /// No single admission clears a large backlog: it runs under the lock
    /// every other protected call needs. Not for the caller that left it, not
    /// for one at its share, and not for a reused call id.
    #[test]
    fn no_admission_pays_for_a_large_backlog() {
        let config = AdmissionReplayConfig {
            max_entries: 20_000,
            ..roomy()
        };
        let guard = AdmissionReplayGuard::new(config);
        let t = Instant::now();
        let at = |s: u64| t + Duration::from_secs(s);
        let owner = |c: u8, until: Instant, now: Instant| {
            let guard = &guard;
            move |id| admit_owner(guard, &caller(c), id, [c; 32], until, now)
        };
        // One caller takes half the guard, and others their shares of 50.
        let full = ReplayOutcome::PerCallerCapacityExhausted;
        assert_eq!(fill(0, owner(1, at(10), t)), (10_000, full));
        for c in 2..60 {
            assert_eq!(fill(0, owner(c, at(10), t)), (50, full));
        }
        assert_eq!(fill(0, owner(60, at(99), t)), (50, full));
        let org = external_org(0xE1);
        let external = |id| admit_external(&guard, &org, &caller(id as u8), id, [9; 32], at(99), t);
        let refused = ReplayOutcome::PerOrganizationCapacityExhausted;
        assert_eq!(fill(70, external), (50, refused));

        // All but the last two expire, and the guard is still over half full.
        let now = at(11);
        let reclaimed = |admitted: &dyn Fn() -> ReplayOutcome| {
            let before = guard.len();
            assert_eq!(admitted(), ReplayOutcome::Admitted);
            before + 1 - guard.len()
        };
        let most = RECLAIM_PER_ADMISSION + RECLAIM_PER_SHARE_CHECK;
        // At its share, with room behind the backlog: it is let through.
        assert_eq!(reclaimed(&|| owner(60, at(99), now)(1_000)), most);
        let external = || admit_external(&guard, &org, &caller(200), 1, [9; 32], at(99), now);
        assert_eq!(reclaimed(&external), most);
        // Its own entries, and a call id among them, which goes as well.
        assert!(reclaimed(&|| owner(1, at(99), now)(50_000)) <= most);
        assert!(reclaimed(&|| owner(1, at(99), now)(9_999)) <= most + 1);

        // It is all reclaimed in the end, and then shares are shares.
        guard.evict_expired(now);
        assert_eq!(guard.len(), 50 + 50 + 4);
        assert_eq!(guard.caller_len(&caller(1)), 2);
        assert_eq!(guard.org_len(&org), 51);
        assert_eq!(guard.external_len(), 51);
    }

    #[test]
    fn expired_entry_permits_legitimate_call_id_reuse() {
        let guard = AdmissionReplayGuard::with_defaults();
        let t0 = Instant::now();
        let expires = t0 + Duration::from_secs(30);
        let digest = [1u8; 32];

        assert_eq!(
            admit_owner(&guard, &caller(1), 7, digest, expires, t0),
            ReplayOutcome::Admitted
        );
        // Same key AFTER the window closes is a fresh, legitimate
        // call — not a replay.
        let later = t0 + Duration::from_secs(31);
        let new_expires = later + Duration::from_secs(30);
        assert_eq!(
            admit_owner(&guard, &caller(1), 7, digest, new_expires, later),
            ReplayOutcome::Admitted
        );
        // And the SAME proof within the NEW window is a replay again.
        assert_eq!(
            admit_owner(&guard, &caller(1), 7, digest, new_expires, later),
            ReplayOutcome::Replay
        );
    }

    #[test]
    fn capacity_denies_without_evicting_a_live_guard() {
        let guard = AdmissionReplayGuard::new(AdmissionReplayConfig {
            max_entries: 2,
            max_entries_per_caller: 1,
            // Pre-§5 shape: no owner reserve and a non-binding org quota, so
            // these witnesses keep testing ONLY the global and per-caller
            // ceilings they were written for rather than acquiring a second,
            // unrelated reason to deny.
            owner_reserved_entries: 0,
            max_entries_per_external_org: 2,
            fair_share_from_percent: 0,
        });
        let now = Instant::now();
        let expires = now + Duration::from_secs(30);

        assert_eq!(
            admit_owner(&guard, &caller(1), 1, [1u8; 32], expires, now),
            ReplayOutcome::Admitted
        );
        assert_eq!(
            admit_owner(&guard, &caller(2), 2, [2u8; 32], expires, now),
            ReplayOutcome::Admitted
        );
        // Full of LIVE entries: a novel admission is denied, and
        // the metric ticks — no live guard is dropped.
        assert_eq!(
            admit_owner(&guard, &caller(3), 3, [3u8; 32], expires, now),
            ReplayOutcome::CapacityExhausted
        );
        assert_eq!(guard.capacity_denials(), 1);
        assert_eq!(guard.len(), 2);
        // The still-live originals remain protected.
        assert_eq!(
            admit_owner(&guard, &caller(1), 1, [1u8; 32], expires, now),
            ReplayOutcome::Replay
        );
    }

    #[test]
    fn capacity_reclaims_expired_slots_before_denying() {
        let guard = AdmissionReplayGuard::new(AdmissionReplayConfig {
            max_entries: 2,
            max_entries_per_caller: 1,
            // Pre-§5 shape: no owner reserve and a non-binding org quota, so
            // these witnesses keep testing ONLY the global and per-caller
            // ceilings they were written for rather than acquiring a second,
            // unrelated reason to deny.
            owner_reserved_entries: 0,
            max_entries_per_external_org: 2,
            fair_share_from_percent: 0,
        });
        let t0 = Instant::now();
        let short = t0 + Duration::from_secs(10);
        let long = t0 + Duration::from_secs(60);

        assert_eq!(
            admit_owner(&guard, &caller(1), 1, [1u8; 32], short, t0),
            ReplayOutcome::Admitted
        );
        assert_eq!(
            admit_owner(&guard, &caller(2), 2, [2u8; 32], long, t0),
            ReplayOutcome::Admitted
        );
        // After caller(1)'s window closes, a novel admission at
        // capacity reclaims the expired slot instead of denying.
        let later = t0 + Duration::from_secs(11);
        assert_eq!(
            admit_owner(
                &guard,
                &caller(3),
                3,
                [3u8; 32],
                later + Duration::from_secs(30),
                later
            ),
            ReplayOutcome::Admitted
        );
        assert_eq!(guard.capacity_denials(), 0);
        // caller(2) (long window) survived; caller(1) was reclaimed.
        assert_eq!(guard.len(), 2);
    }

    #[test]
    fn evict_expired_reclaims_only_closed_windows() {
        let guard = AdmissionReplayGuard::with_defaults();
        let t0 = Instant::now();
        admit_owner(
            &guard,
            &caller(1),
            1,
            [1u8; 32],
            t0 + Duration::from_secs(10),
            t0,
        );
        admit_owner(
            &guard,
            &caller(2),
            2,
            [2u8; 32],
            t0 + Duration::from_secs(60),
            t0,
        );

        let reclaimed = guard.evict_expired(t0 + Duration::from_secs(11));
        assert_eq!(reclaimed, 1);
        assert_eq!(guard.len(), 1);
        // The unexpired one is untouched — still a replay.
        assert_eq!(
            admit_owner(
                &guard,
                &caller(2),
                2,
                [2u8; 32],
                t0 + Duration::from_secs(60),
                t0 + Duration::from_secs(11)
            ),
            ReplayOutcome::Replay
        );
    }

    #[test]
    fn concurrent_admissions_admit_exactly_once() {
        use std::sync::Arc;
        let guard = Arc::new(AdmissionReplayGuard::with_defaults());
        let now = Instant::now();
        let expires = now + Duration::from_secs(30);
        let digest = [7u8; 32];

        let admitted = Arc::new(AtomicU64::new(0));
        let replayed = Arc::new(AtomicU64::new(0));
        let mut handles = Vec::new();
        for _ in 0..16 {
            let guard = guard.clone();
            let admitted = admitted.clone();
            let replayed = replayed.clone();
            handles.push(std::thread::spawn(move || {
                match admit_owner(&guard, &caller(1), 42, digest, expires, now) {
                    ReplayOutcome::Admitted => {
                        admitted.fetch_add(1, Ordering::Relaxed);
                    }
                    ReplayOutcome::Replay => {
                        replayed.fetch_add(1, Ordering::Relaxed);
                    }
                    other => panic!("unexpected outcome {other:?}"),
                }
            }));
        }
        for h in handles {
            h.join().expect("join");
        }
        assert_eq!(admitted.load(Ordering::Relaxed), 1, "exactly one admit");
        assert_eq!(replayed.load(Ordering::Relaxed), 15, "the rest replay");
    }

    /// E1.5 witness 21 — one caller cannot consume another's replay
    /// allocation. Caller(1) fills its per-caller ceiling; a further
    /// NOVEL call from caller(1) is denied `PerCallerCapacityExhausted`,
    /// yet caller(2) admits freely and the GLOBAL capacity denial
    /// metric never ticks.
    #[test]
    fn per_caller_ceiling_isolates_a_flooding_caller() {
        let guard = AdmissionReplayGuard::new(AdmissionReplayConfig {
            max_entries: 1_000,
            max_entries_per_caller: 3,
            // Pre-§5 shape: no owner reserve, non-binding org quota.
            owner_reserved_entries: 0,
            max_entries_per_external_org: 1_000,
            fair_share_from_percent: 0,
        });
        let now = Instant::now();
        let expires = now + Duration::from_secs(30);

        // caller(1) fills its per-caller allocation with 3 novel calls.
        for call_id in 0..3u64 {
            assert_eq!(
                admit_owner(
                    &guard,
                    &caller(1),
                    call_id,
                    [call_id as u8; 32],
                    expires,
                    now
                ),
                ReplayOutcome::Admitted
            );
        }
        assert_eq!(guard.caller_len(&caller(1)), 3);

        // The 4th novel call from caller(1) is denied — only caller(1).
        assert_eq!(
            admit_owner(&guard, &caller(1), 99, [9u8; 32], expires, now),
            ReplayOutcome::PerCallerCapacityExhausted
        );
        assert_eq!(guard.per_caller_denials(), 1);
        assert_eq!(guard.capacity_denials(), 0, "global cap never fired");

        // caller(2) is entirely unaffected — its allocation is its own.
        for call_id in 0..3u64 {
            assert_eq!(
                admit_owner(
                    &guard,
                    &caller(2),
                    call_id,
                    [call_id as u8; 32],
                    expires,
                    now
                ),
                ReplayOutcome::Admitted
            );
        }
        assert_eq!(guard.caller_len(&caller(2)), 3);
        // A still-live replay from caller(1) is unchanged behavior.
        assert_eq!(
            admit_owner(&guard, &caller(1), 0, [0u8; 32], expires, now),
            ReplayOutcome::Replay
        );
    }

    /// The per-caller ceiling reclaims that caller's EXPIRED slots
    /// before denying, so a caller whose earlier calls have aged out
    /// can keep making new ones without ever touching other callers.
    #[test]
    fn per_caller_ceiling_reclaims_expired_before_denying() {
        let guard = AdmissionReplayGuard::new(AdmissionReplayConfig {
            max_entries: 1_000,
            max_entries_per_caller: 2,
            // Pre-§5 shape: no owner reserve, non-binding org quota.
            owner_reserved_entries: 0,
            max_entries_per_external_org: 1_000,
            fair_share_from_percent: 0,
        });
        let t0 = Instant::now();
        let short = t0 + Duration::from_secs(10);

        admit_owner(&guard, &caller(1), 1, [1u8; 32], short, t0);
        admit_owner(&guard, &caller(1), 2, [2u8; 32], short, t0);
        assert_eq!(guard.caller_len(&caller(1)), 2);

        // After caller(1)'s window closes, a novel call at the
        // per-caller cap reclaims the expired slots instead of denying.
        let later = t0 + Duration::from_secs(11);
        assert_eq!(
            admit_owner(
                &guard,
                &caller(1),
                3,
                [3u8; 32],
                later + Duration::from_secs(30),
                later
            ),
            ReplayOutcome::Admitted
        );
        assert_eq!(guard.per_caller_denials(), 0);
        assert_eq!(guard.caller_len(&caller(1)), 1, "expired slots reclaimed");
    }

    /// KC8 — config validation boundaries (Kyra E1 audit). The
    /// invariant is `0 < max_entries_per_caller < max_entries`, loud
    /// via `try_new`, so no config can let one caller consume the
    /// whole global guard.
    #[test]
    fn replay_config_validation_boundaries() {
        // Valid: strictly below.
        assert!(AdmissionReplayConfig {
            max_entries: 10,
            max_entries_per_caller: 9,
            // Pre-§5 shape: no owner reserve and a non-binding org quota, so
            // these witnesses keep testing ONLY the global and per-caller
            // ceilings they were written for rather than acquiring a second,
            // unrelated reason to deny.
            owner_reserved_entries: 0,
            max_entries_per_external_org: 10,
            fair_share_from_percent: 0,
        }
        .validate()
        .is_ok());
        assert!(AdmissionReplayGuard::try_new(AdmissionReplayConfig {
            max_entries: 10,
            max_entries_per_caller: 9,
            // Pre-§5 shape: no owner reserve and a non-binding org quota, so
            // these witnesses keep testing ONLY the global and per-caller
            // ceilings they were written for rather than acquiring a second,
            // unrelated reason to deny.
            owner_reserved_entries: 0,
            max_entries_per_external_org: 10,
            fair_share_from_percent: 0,
        })
        .is_ok());
        // Defaults are valid.
        assert!(AdmissionReplayConfig::default().validate().is_ok());

        // per_caller == max_entries → rejected.
        assert_eq!(
            AdmissionReplayConfig {
                max_entries: 8,
                max_entries_per_caller: 8,
                // Pre-§5 shape: no owner reserve and a non-binding org quota, so
                // these witnesses keep testing ONLY the global and per-caller
                // ceilings they were written for rather than acquiring a second,
                // unrelated reason to deny.
                owner_reserved_entries: 0,
                max_entries_per_external_org: 8,
                fair_share_from_percent: 0,
            }
            .validate(),
            Err(ReplayConfigError::PerCallerNotBelowGlobal {
                per_caller: 8,
                global: 8,
            }),
        );
        // per_caller > max_entries → rejected.
        assert!(matches!(
            AdmissionReplayConfig {
                max_entries: 8,
                max_entries_per_caller: 9,
                // Pre-§5 shape: no owner reserve and a non-binding org quota, so
                // these witnesses keep testing ONLY the global and per-caller
                // ceilings they were written for rather than acquiring a second,
                // unrelated reason to deny.
                owner_reserved_entries: 0,
                max_entries_per_external_org: 8,
                fair_share_from_percent: 0,
            }
            .validate(),
            Err(ReplayConfigError::PerCallerNotBelowGlobal { .. }),
        ));
        // Zero ceilings → rejected.
        assert_eq!(
            AdmissionReplayConfig {
                max_entries: 0,
                max_entries_per_caller: 0,
                // Pre-§5 shape: no owner reserve and a non-binding org quota, so
                // these witnesses keep testing ONLY the global and per-caller
                // ceilings they were written for rather than acquiring a second,
                // unrelated reason to deny.
                owner_reserved_entries: 0,
                max_entries_per_external_org: 0,
                fair_share_from_percent: 0,
            }
            .validate(),
            Err(ReplayConfigError::ZeroGlobalCeiling),
        );
        assert_eq!(
            AdmissionReplayConfig {
                max_entries: 4,
                max_entries_per_caller: 0,
                // Pre-§5 shape: no owner reserve and a non-binding org quota, so
                // these witnesses keep testing ONLY the global and per-caller
                // ceilings they were written for rather than acquiring a second,
                // unrelated reason to deny.
                owner_reserved_entries: 0,
                max_entries_per_external_org: 4,
                fair_share_from_percent: 0,
            }
            .validate(),
            Err(ReplayConfigError::ZeroPerCallerCeiling),
        );
        // try_new surfaces the error rather than clamping.
        assert!(AdmissionReplayGuard::try_new(AdmissionReplayConfig {
            max_entries: 8,
            max_entries_per_caller: 8,
            // Pre-§5 shape: no owner reserve and a non-binding org quota, so
            // these witnesses keep testing ONLY the global and per-caller
            // ceilings they were written for rather than acquiring a second,
            // unrelated reason to deny.
            owner_reserved_entries: 0,
            max_entries_per_external_org: 8,
            fair_share_from_percent: 0,
        })
        .is_err());
    }

    /// The loud `new` panics on an invalid config (never clamps).
    #[test]
    #[should_panic(expected = "invalid AdmissionReplayConfig")]
    fn replay_new_panics_on_invalid_config() {
        let _ = AdmissionReplayGuard::new(AdmissionReplayConfig {
            max_entries: 4,
            max_entries_per_caller: 4,
            // Pre-§5 shape: no owner reserve and a non-binding org quota, so
            // these witnesses keep testing ONLY the global and per-caller
            // ceilings they were written for rather than acquiring a second,
            // unrelated reason to deny.
            owner_reserved_entries: 0,
            max_entries_per_external_org: 4,
            fair_share_from_percent: 0,
        });
    }

    // ==================================================================
    // LEAF-2 twin — an expired overwrite must move the charge with the
    // entry.
    //
    // The `(caller, call_id)` key EXCLUDES `acting_org`, and the overwrite
    // branch runs only AFTER the window has expired, so the same caller can
    // re-present the id verified for a DIFFERENT acting org — or flip
    // `external` when the owner org changes under a re-adopt. The replaced
    // entry's counters must move with the stored entry, or its old org's
    // quota leaks upward until that org is denied with zero live entries,
    // and `release` later decrements counters the stored entry never
    // incremented — underflowing `external_total` on a flip (debug: panic
    // in the admission path; release: `usize::MAX`, every external caller
    // denied `ExternalPoolCapacityExhausted` forever).
    // ==================================================================

    /// An expired overwrite verified for a NEW acting org must free the
    /// replaced entry's quota from the old org and charge the new one.
    ///
    /// Pre-fix red: `assert_eq!(guard.org_len(&org_b), 1)` fails — the
    /// new org is never charged — and `assert_eq!(guard.org_len(&org_a),
    /// 0)` fails, stranding the old org's quota (that org is later
    /// denied `PerOrganizationCapacityExhausted` with zero live
    /// entries).
    #[test]
    fn an_expired_overwrite_frees_the_old_org_and_charges_the_new_one() {
        let guard = partitioned();
        let t0 = Instant::now();
        let short = t0 + Duration::from_secs(5);
        let org_a = external_org(0xA1);
        let org_b = external_org(0xB1);

        assert_eq!(
            admit_external(&guard, &org_a, &caller(1), 7, [1u8; 32], short, t0),
            ReplayOutcome::Admitted,
        );
        assert_eq!(guard.org_len(&org_a), 1);

        // The same key AFTER the window closes — now verified for org B.
        let later = t0 + Duration::from_secs(6);
        let new_expires = later + Duration::from_secs(5);
        assert_eq!(
            admit_external(&guard, &org_b, &caller(1), 7, [2u8; 32], new_expires, later),
            ReplayOutcome::Admitted,
        );

        assert_eq!(
            guard.org_len(&org_b),
            1,
            "the new org must be charged for the entry now stored under its name",
        );
        assert_eq!(
            guard.org_len(&org_a),
            0,
            "the replaced entry's quota must leave the old org, or the old org \
             is later denied with zero live entries",
        );
        assert_eq!(
            guard.len(),
            1,
            "the occupied key keeps its single global slot",
        );
        assert_eq!(guard.external_len(), 1);

        let last = later + Duration::from_secs(6);
        assert_eq!(guard.evict_expired(last), 1);
        assert_eq!(guard.len(), 0);
        assert_eq!(guard.org_len(&org_a), 0);
        assert_eq!(guard.org_len(&org_b), 0);
    }

    /// An expired overwrite whose `external` flag flips — the owner org
    /// can CHANGE under a re-adopt — must move the external-pool charge
    /// EXACTLY once in each direction.
    ///
    /// Pre-fix red: `assert_eq!(guard.external_len(), 1)` in the
    /// owner→external half fails (never charged) and
    /// `assert_eq!(guard.external_len(), 0)` in the external→owner half
    /// fails (never refunded) — the pool then bounds against numbers no
    /// live entry justifies.
    #[test]
    fn an_expired_overwrite_moves_the_external_pool_charge_exactly_once_each_way() {
        let t0 = Instant::now();
        let short = t0 + Duration::from_secs(5);
        let later = t0 + Duration::from_secs(6);
        let new_expires = later + Duration::from_secs(5);
        let org_b = external_org(0xB1);

        // owner → external: external_total must RISE by exactly one.
        let guard = partitioned();
        assert_eq!(
            admit_owner(&guard, &caller(1), 7, [1u8; 32], short, t0),
            ReplayOutcome::Admitted,
        );
        assert_eq!(guard.external_len(), 0);
        assert_eq!(
            admit_external(&guard, &org_b, &caller(1), 7, [2u8; 32], new_expires, later),
            ReplayOutcome::Admitted,
        );
        assert_eq!(
            guard.external_len(),
            1,
            "an owner→external flip must add exactly one external slot",
        );
        assert_eq!(guard.org_len(&owner_org()), 0);
        assert_eq!(guard.org_len(&org_b), 1);

        // external → owner: external_total must FALL by exactly one.
        let guard = partitioned();
        assert_eq!(
            admit_external(&guard, &org_b, &caller(1), 7, [1u8; 32], short, t0),
            ReplayOutcome::Admitted,
        );
        assert_eq!(guard.external_len(), 1);
        assert_eq!(
            admit_owner(&guard, &caller(1), 7, [2u8; 32], new_expires, later),
            ReplayOutcome::Admitted,
        );
        assert_eq!(
            guard.external_len(),
            0,
            "an external→owner flip must return exactly one external slot",
        );
        assert_eq!(guard.org_len(&org_b), 0);
        assert_eq!(guard.org_len(&owner_org()), 1);
    }

    /// After overwrites that moved charges (an org move and an
    /// `external` flip), releasing the live set must balance EVERY
    /// counter to zero — global, external pool, per-org, per-caller.
    ///
    /// Pre-fix red: `assert_eq!(guard.org_len(&org_a), 0)` fails with
    /// the moved-from org still charged. Remove that assertion and the
    /// run instead dies inside `evict_expired` — the flipped entry's
    /// `release` underflows `external_total` ("attempt to subtract with
    /// overflow" in debug; `usize::MAX` in release, caught by
    /// `assert_eq!(guard.external_len(), 0)`).
    #[test]
    fn release_after_overwrites_balances_to_zero_across_the_live_set() {
        let guard = partitioned();
        let t0 = Instant::now();
        let short = t0 + Duration::from_secs(5);
        let later = t0 + Duration::from_secs(6);
        let new_expires = later + Duration::from_secs(5);
        let org_a = external_org(0xA1);
        let org_b = external_org(0xB1);
        let org_c = external_org(0xC1);

        // Three live entries.
        assert_eq!(
            admit_external(&guard, &org_a, &caller(1), 7, [1u8; 32], short, t0),
            ReplayOutcome::Admitted,
        );
        assert_eq!(
            admit_owner(&guard, &caller(2), 8, [2u8; 32], short, t0),
            ReplayOutcome::Admitted,
        );
        assert_eq!(
            admit_external(&guard, &org_c, &caller(3), 9, [3u8; 32], new_expires, t0),
            ReplayOutcome::Admitted,
        );

        // Two expire and are overwritten with MOVED charges: an org
        // move (A→B) and an owner→external flip (owner→B). The third
        // entry is still live and untouched.
        assert_eq!(
            admit_external(&guard, &org_b, &caller(1), 7, [4u8; 32], new_expires, later),
            ReplayOutcome::Admitted,
        );
        assert_eq!(
            admit_external(&guard, &org_b, &caller(2), 8, [5u8; 32], new_expires, later),
            ReplayOutcome::Admitted,
        );
        assert_eq!(guard.len(), 3);
        assert_eq!(
            guard.org_len(&org_a),
            0,
            "the moved-from org's quota leaked upward",
        );

        let last = later + Duration::from_secs(6);
        assert_eq!(guard.evict_expired(last), 3);
        assert_eq!(guard.len(), 0, "global count leaked");
        assert_eq!(guard.external_len(), 0, "external-pool count leaked");
        assert_eq!(guard.org_len(&org_a), 0);
        assert_eq!(guard.org_len(&org_b), 0, "the moved-to org's quota leaked");
        assert_eq!(guard.org_len(&org_c), 0);
        assert_eq!(
            guard.org_len(&owner_org()),
            0,
            "the flipped-from owner quota leaked",
        );
        assert_eq!(guard.caller_len(&caller(1)), 0);
        assert_eq!(guard.caller_len(&caller(2)), 0);
        assert_eq!(guard.caller_len(&caller(3)), 0);
    }

    /// LEAF-2 residual (§23 audit) — an expired overwrite whose charge
    /// MOVES is a new admission for quota purposes, so the per-org and
    /// external-pool limits apply to it. The first repair moved the charge
    /// in place and skipped both checks: one reused call id could push a
    /// full org, or a full external pool, one entry over its bound.
    #[test]
    fn a_moving_expired_overwrite_is_bounded_by_the_trust_domain_quotas() {
        let t0 = Instant::now();
        let short = t0 + Duration::from_secs(5);
        let later = t0 + Duration::from_secs(6);
        let long = later + Duration::from_secs(100);
        let new_expires = later + Duration::from_secs(5);
        let org_a = external_org(0xA1);
        let org_b = external_org(0xB1);

        // Per-org: org B is already at its 8-entry limit (two identities
        // x 4). Caller 1's expired entry under org A returns under org B.
        let guard = partitioned();
        assert_eq!(
            admit_external(&guard, &org_a, &caller(1), 7, [1u8; 32], short, t0),
            ReplayOutcome::Admitted,
        );
        for id in [10u8, 11] {
            for call in 0..4u64 {
                assert_eq!(
                    admit_external(&guard, &org_b, &caller(id), call, [id; 32], long, t0),
                    ReplayOutcome::Admitted,
                );
            }
        }
        assert_eq!(
            admit_external(&guard, &org_b, &caller(1), 7, [2u8; 32], new_expires, later),
            ReplayOutcome::PerOrganizationCapacityExhausted,
            "moving the charge into a full org is refused like any new entry",
        );
        assert_eq!(guard.org_len(&org_b), 8, "org B never exceeds its bound");
        assert_eq!(guard.org_len(&org_a), 0, "the expired entry was reclaimed");

        // External pool: 30 live external entries fill the pool (four orgs,
        // eight callers x 4 - two unused). Caller 1's expired OWNER entry
        // returns external under an empty org.
        let guard = partitioned();
        assert_eq!(
            admit_owner(&guard, &caller(1), 7, [1u8; 32], short, t0),
            ReplayOutcome::Admitted,
        );
        let mut filled = 0;
        'fill: for org in [0xC1u8, 0xC2, 0xC3, 0xC4] {
            for id in [org.wrapping_add(0x10), org.wrapping_add(0x20)] {
                for call in 0..4u64 {
                    if filled == 30 {
                        break 'fill;
                    }
                    assert_eq!(
                        admit_external(
                            &guard,
                            &external_org(org),
                            &caller(id),
                            call,
                            [id; 32],
                            long,
                            t0,
                        ),
                        ReplayOutcome::Admitted,
                    );
                    filled += 1;
                }
            }
        }
        assert_eq!(guard.external_len(), 30);
        assert_eq!(
            admit_external(&guard, &org_b, &caller(1), 7, [2u8; 32], new_expires, later),
            ReplayOutcome::ExternalPoolCapacityExhausted,
            "an owner->external flip into a full pool is refused like any new entry",
        );
        assert_eq!(guard.external_len(), 30, "the pool never exceeds its bound");
    }

    /// The underflow guard: `release` must never wrap `external_total`.
    /// Driven on the private state because the guarded drift is exactly
    /// the shape the overwrite bug used to manufacture — an entry marked
    /// `external` released while `external_total` is already zero — and
    /// no public call sequence reaches it once the charge moves with the
    /// stored entry.
    ///
    /// Pre-fix red: `st.release` panics ("attempt to subtract with
    /// overflow" in debug); in a release build the wrap to `usize::MAX`
    /// is caught by `assert_eq!(st.external_total, 0)`.
    #[test]
    fn releasing_an_external_entry_with_zero_live_external_entries_saturates() {
        let owner = owner_org();
        let mut st = ReplayState::default();
        // One live OWNER entry — so `total` is sound but ZERO entries
        // draw on the external pool.
        st.charge(false, &owner);
        let stranded = ReplayEntry {
            binding_digest: [7u8; 32],
            expires_at: Instant::now(),
            acting_org: external_org(0xB1),
            external: true,
        };
        st.release(&stranded);
        assert_eq!(
            st.external_total, 0,
            "external_total wrapped instead of saturating",
        );
        assert_eq!(st.total, 0);
    }
}
