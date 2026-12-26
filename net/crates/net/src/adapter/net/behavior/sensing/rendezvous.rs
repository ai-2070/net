//! Capability-interest rendezvous: the RedEX-elected sensing leader
//! (plan §4.1, review 6).
//!
//! Provider-free capability interests need a destination; Net
//! already ships the primitive. This module REUSES
//! [`elect`] — the pure,
//! deterministic, health-filtered `(key, NodeId)` ranking whose
//! "next-ranked healthy node wins on leader loss" is exactly the
//! bully fallback — with two parameter changes and zero algorithm
//! changes:
//!
//! - the ranking key is a **shared closeness-centrality score** over
//!   the shared, pingwave-flooded proximity view (RedEX ranks by
//!   self-anchored RTT: follow-the-nearest, self-bias intended);
//! - the observer id is a **non-member sentinel**, which disables
//!   `elect`'s self-RTT-zero bias, so every node in the scope
//!   computes the identical winner from the identical view.
//!
//! The leader is island-relative, never a truth oracle: partitions
//! elect one leader per island, duplicate provider streams are
//! tolerated and expire, and failover is soft-state re-registration
//! (plan §4.1). If sensing ever needs terms/epochs, that lands in
//! RedEX — never a second election subsystem (SI-0 item 31).
//!
//! [`SensingLeader`] is the leader ROLE: rendezvous, deduplicator,
//! bounded candidate resolver, and fan-out point — composed entirely
//! from the existing spike pieces (`resolve_candidates` +
//! `SensingRelay`). The provider remains the authority (it signs the
//! proofs) and each consumer remains the judge of its own path
//! viability (§3.5).
//!
//! Feature note: this module rides the `redex` feature because the
//! reuse is real, not copied. SI-2 revisits the final layering.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use super::super::super::redex::{elect, ElectionOutcome};
use super::controller::{
    resolve_candidates, CandidatePolicy, CandidateProvider, ResolutionRefusal, ResolvedCandidates,
};
use super::delivery::{Delivery, SensingRelay};
use super::evaluator::SensingCounters;
use super::frames::{FrameSpecError, SensingInterestFrame};
use super::identity::{
    AudienceScopeCommitment, CapabilityId, CapabilityInterestKey, ConstraintError, InterestSpec,
    ProviderInterestKey, ProviderSelector, ResultMode,
};
use super::org_candidates::{
    resolve_org_candidates, OrgCapabilityCandidates, MAX_ORG_LEADER_INTERESTS,
};
use super::scope::{validate_subscriber_scope, ScopeError};
use super::table::{DownstreamId, RegisterOutcome, UpstreamAction};
use super::{AdmittedSensingRegistration, RegistrationAuthority, RegistrationLeg};
use crate::adapter::net::behavior::org::OrgId;

/// Observer id fed to [`elect`]: never a member, so the
/// self-RTT-zero bias can't fire and the ranking is identical for
/// every real observer. Members MUST NOT contain this value.
const RENDEZVOUS_OBSERVER: u64 = u64::MAX;

/// Ranking penalty for a member pair with no shared-view RTT sample:
/// large enough to push unknown-connectivity members to the back,
/// finite so sums stay comparable (saturating arithmetic caps the
/// pathological case).
const UNKNOWN_EDGE_PENALTY: Duration = Duration::from_secs(3600);

/// Closeness-centrality score for one member over the SHARED
/// proximity view: the sum of its RTTs to every other member
/// (missing samples take `UNKNOWN_EDGE_PENALTY`). Lower = more
/// central. Computed over the full member set — health changes
/// affect *eligibility*, never scores, so a leader loss reorders
/// nothing and the next-ranked member wins deterministically.
pub fn closeness_score<F>(node: u64, members: &[u64], rtt_between: &F) -> Duration
where
    F: Fn(u64, u64) -> Option<Duration>,
{
    let mut total = Duration::ZERO;
    for &peer in members {
        if peer == node {
            continue;
        }
        total = total.saturating_add(rtt_between(node, peer).unwrap_or(UNKNOWN_EDGE_PENALTY));
    }
    total
}

/// The scope's current sensing leader (plan §4.1): the healthy
/// member with the best (lowest) closeness score, ties broken by
/// NodeId — computed by delegating to the RedEX election with the
/// shared score as the ranking key and a non-member observer.
/// `None` when no member is healthy in the caller's view (isolated
/// island — sensing degrades to Unknown, never blocks on
/// consensus).
///
/// `rtt_between` MUST be the shared proximity view (symmetric), not
/// self-anchored measurements — that is what makes every observer
/// compute the same winner.
pub fn sensing_leader<F, H>(members: &[u64], rtt_between: F, health_of: H) -> Option<u64>
where
    F: Fn(u64, u64) -> Option<Duration>,
    H: Fn(u64) -> bool,
{
    debug_assert!(
        !members.contains(&RENDEZVOUS_OBSERVER),
        "RENDEZVOUS_OBSERVER sentinel must not be a member",
    );
    match elect(
        members,
        RENDEZVOUS_OBSERVER,
        |node| Some(closeness_score(node, members, &rtt_between)),
        health_of,
    ) {
        ElectionOutcome::PeerWins(node) => Some(node),
        // SelfWins is unreachable (the observer is never a member);
        // NoEligibleReplica means the island has no healthy
        // rendezvous candidate.
        ElectionOutcome::SelfWins | ElectionOutcome::NoEligibleReplica => None,
    }
}

/// The candidate universe a leader resolution runs against — and, through it,
/// the resolver (leader plan §5, Q1). Each universe pairs with exactly one
/// admitted authority: a LEGACY seed resolves against the plaintext-fold
/// snapshot with the legacy resolver; an ORG seed resolves only against its
/// owner-private projection with `resolve_org_candidates`. Any other pairing is
/// refused as [`ResolutionRefusal::AuthorityMismatch`] before resolution or
/// mutation, so no caller can feed an org interest the wrong universe.
#[derive(Clone, Copy)]
pub(crate) enum LeaderCandidates<'a> {
    /// The legacy plaintext-fold snapshot.
    Legacy(&'a [CandidateProvider]),
    /// The owner-private projection for the interest's capability.
    Org(&'a OrgCapabilityCandidates),
}

impl LeaderCandidates<'_> {
    /// Whether this universe is the one `authority` resolves against.
    fn serves(&self, authority: &RegistrationAuthority) -> bool {
        matches!(
            (self, authority),
            (Self::Legacy(_), RegistrationAuthority::Legacy { .. })
                | (Self::Org(_), RegistrationAuthority::Org { .. })
        )
    }
}

/// Whether a retained seed is an organization interest — the partition every
/// org-only leader operation (the org reconciler, the D-LS4 cap) runs over.
fn is_org_seed(seed: &AdmittedSensingRegistration) -> bool {
    matches!(seed.authority(), RegistrationAuthority::Org { .. })
}

/// Whether a retained seed is a LEGACY interest — the only kind the legacy
/// plaintext-fold reconciliation may touch (finding F3).
fn is_legacy_seed(seed: &AdmittedSensingRegistration) -> bool {
    matches!(seed.authority(), RegistrationAuthority::Legacy { .. })
}

struct LeaderInterest {
    /// The admitted seed this interest coalesced under — the validated spec AND
    /// the admitted authority provenance (org vs legacy), cached so a
    /// reconciliation-added or refusal-survivor re-registration authored HERE,
    /// after the original admitted wrapper has left scope, still carries the
    /// authority mode from admitted evidence — never re-inferred from
    /// `spec.audience` (the mesh hop keeps no cache; the leader, as first-class
    /// subscriber, must — SI-4 re-review item 4). Immutable after the first
    /// admission: a later same-key registration must MATCH this authority (org
    /// and legacy interests cannot share a `ProviderInterestKey`, so a mismatch
    /// is a defensive invariant, never honest input).
    admitted_seed: AdmittedSensingRegistration,
    active: Vec<u64>,
    standby: Vec<u64>,
    /// This interest's version (LS-3): assigned at creation from the leader's
    /// monotonic counter and re-assigned on every active/standby mutation, so an
    /// off-lock reconciliation plan built against one version can tell that the
    /// interest it planned for moved — or drained and was re-created as a new
    /// lifecycle under the same key — before it applies.
    version: u64,
}

/// Why the leader refused one [`SensingInterestFrame`] at intake
/// (gate (r), plan §4.2/§4.10). Wraps the existing failure classes;
/// each keeps its own counter discipline (see
/// [`SensingLeader::register_from_frame`]).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum FrameRejection {
    /// The frame is not a `CapabilityRegistration` — provider- or
    /// deregister-addressed frames have no business at the leader's
    /// registration intake.
    NotLeaderAddressed,
    /// The frame's `consumer` field does not name the authenticated
    /// routed origin (plan §4.10, review 7): an honest consumer's
    /// stack always binds its own id, so the mismatch is malformed
    /// or forged protocol input — protocol-invalid, exactly like a
    /// wire scope claim the session does not back.
    ConsumerMismatch {
        /// What the frame claimed.
        claimed: u64,
        /// What the routed session actually authenticated.
        authenticated: u64,
    },
    /// The inline constraint bytes failed parse or digest validation
    /// ([`super::evaluator::validate_interest_constraints`] — which
    /// already counted the rejection).
    Constraints(ConstraintError),
    /// The RE-DERIVED interest digest does not match the frame's
    /// claim (plan §4.2, review 7): the sender's bytes don't hash to
    /// the identity it asserted — protocol-invalid input. The
    /// claimed digest is never the coalescing identity, so nothing
    /// was registered.
    DigestMismatch,
    /// Scope validation from the session identity refused the
    /// registration (plan §4.10; counted by
    /// [`validate_subscriber_scope`]).
    Scope(ScopeError),
    /// The predicate was authentic and in-scope but candidate
    /// resolution refused to activate any stream (e.g. a broad
    /// `Each` selector, plan §4.7).
    Resolution(ResolutionRefusal),
}

impl FrameRejection {
    /// Whether this rejection incremented the protocol-invalid/
    /// security counter: forged or malformed protocol input, as
    /// opposed to an honest authorization or policy refusal.
    pub const fn is_security_relevant(self) -> bool {
        match self {
            Self::ConsumerMismatch { .. } | Self::DigestMismatch => true,
            Self::Constraints(error) => error.is_security_relevant(),
            Self::Scope(error) => error.is_security_relevant(),
            // The authority-mismatch and admitted-leg-mismatch invariants are
            // security failures (a would-be authority downgrade on a coalescing
            // key; a non-capability wrapper reaching capability intake), unlike
            // the ordinary resolution refusals — and each increments
            // `protocol_invalid` at the intake that maps it.
            Self::Resolution(
                ResolutionRefusal::AuthorityMismatch | ResolutionRefusal::AdmittedLegMismatch,
            ) => true,
            Self::NotLeaderAddressed | Self::Resolution(_) => false,
        }
    }
}

impl fmt::Display for FrameRejection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotLeaderAddressed => {
                f.write_str("frame is not a leader-addressed CapabilityRegistration")
            }
            Self::ConsumerMismatch {
                claimed,
                authenticated,
            } => write!(
                f,
                "frame consumer {claimed:#x} is not the authenticated routed origin \
                 {authenticated:#x}"
            ),
            Self::Constraints(error) => write!(f, "constraint intake refused: {error}"),
            Self::DigestMismatch => {
                f.write_str("re-derived interest digest does not match the frame's claim")
            }
            Self::Scope(error) => write!(f, "scope validation refused: {error}"),
            Self::Resolution(ResolutionRefusal::SelectorTooBroad { matched, cap }) => write!(
                f,
                "candidate resolution refused: selector matched {matched} providers (cap {cap})"
            ),
            Self::Resolution(ResolutionRefusal::AllBranchesRefused) => f.write_str(
                "every resolved branch refused the registration — interest not admitted",
            ),
            Self::Resolution(ResolutionRefusal::QuorumExceedsFanout { required, cap }) => write!(
                f,
                "candidate resolution refused: quorum of {required} exceeds the fanout cap {cap}"
            ),
            Self::Resolution(ResolutionRefusal::AuthorityMismatch) => f.write_str(
                "registration authority does not match the coalesced interest's admitted authority",
            ),
            Self::Resolution(ResolutionRefusal::AdmittedLegMismatch) => {
                f.write_str("admitted wrapper reached capability intake with a non-capability leg")
            }
        }
    }
}

impl std::error::Error for FrameRejection {}

/// Result of a leader-level refusal partition (SI-4 re-review
/// item 4): which REAL consumer rows fell below the provider floor
/// (forward the provider's exact signed refusal bytes to each), the
/// pending surviving transition for the mesh Leader row, and the
/// interest's cached spec for authoring the re-registration (`None`
/// once the interest itself is gone — nothing left to re-register).
#[derive(Debug)]
pub struct LeaderRefusalPartition {
    /// Leader-relay consumer rows with `D < M`, now removed — the
    /// refusal propagates to exactly these.
    pub refused: Vec<DownstreamId>,
    /// `Register { strictest }` = the surviving consumers' aggregate
    /// to re-register the mesh Leader row (and upstream demand) at;
    /// `Deregister` = every consumer was refused — the branch died
    /// at this hop; `None` = nothing changed against what was last
    /// advertised.
    pub upstream: UpstreamAction,
    /// The interest's cached spec (the leader is the spec-holding
    /// subscriber; the mesh hop caches none).
    pub spec: Option<InterestSpec>,
}

/// Outcome of one SI-6.1 fold-membership reconciliation pass — the
/// caller (the mesh hop hosting the leader) owns the mesh-table and
/// upstream consequences for both lists, and bumps the unified
/// scheduler-input generation when `changed`.
#[derive(Debug, Default)]
pub struct LeaderReconciliation {
    /// Branches torn down (provider no longer eligible): retire the
    /// mesh Leader row and the upstream demand.
    pub torn_down: Vec<ProviderInterestKey>,
    /// Branches newly opened (with the interest's cached spec):
    /// register the mesh Leader row and the upstream demand.
    pub added: Vec<(ProviderInterestKey, InterestSpec)>,
    /// Whether anything scheduler-relevant moved (including
    /// standby-list refreshes).
    pub changed: bool,
}

/// One consumer registration's outcome at the leader.
#[derive(Debug)]
pub struct LeaderRegistration {
    /// The coalescing identity this registration joined.
    pub interest: CapabilityInterestKey,
    /// The providers this interest actively senses (leader-resolved,
    /// bounded) — the SEMANTIC branch set, which other consumers may
    /// be keeping alive.
    pub branches: Vec<u64>,
    /// The branches on which THIS registration was actually admitted
    /// (`RegisterOutcome::Registered`) — the partial-admission
    /// distinction from the SI-3 sign-off residual: "at least one
    /// branch exists globally" is not "this registration was
    /// admitted on a branch". Never empty (an all-refused
    /// registration errs with
    /// [`ResolutionRefusal::AllBranchesRefused`] instead); demand
    /// derivation must use THIS set, never `branches`.
    pub admitted_branches: Vec<u64>,
    /// Whether this registration triggered candidate resolution
    /// (first consumer) or joined an existing row (coalesced).
    pub newly_resolved: bool,
    /// What the leader has for the registering downstream: provisional
    /// warm-starts for one that is new, and the update it lost for one
    /// that asks again.
    pub warm_starts: Vec<Delivery>,
}

impl LeaderRegistration {
    /// Whether the downstream gets an update of `provider` in return.
    pub(crate) fn answered(&self, provider: u64) -> bool {
        self.warm_starts
            .iter()
            .any(|sent| sent.attestation.key.provider == provider)
    }
}

/// SI-7 leader-load snapshot ([`SensingLeader::load`]). All three
/// grow with the scope's demand the leader concentrates; a
/// per-digest leader spread is a possible later refinement, not v1
/// (plan §7 leader-hotspot note).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SensingLeaderLoad {
    /// Distinct coalesced interests (one row per `(Y,C,L,selector,
    /// mode)`).
    pub interests: usize,
    /// Distinct active branches with at least one live downstream.
    pub branches: usize,
    /// Total live per-consumer downstream rows across all branches —
    /// the pre-coalescing demand the leader absorbs.
    pub downstream_rows: usize,
}

/// The sensing-leader role (plan §4.1): coalesce equivalent
/// capability interests BEFORE provider selection, resolve bounded
/// candidates once per distinct interest, open provider-targeted
/// branches, and fan identical signed proofs back — composed from
/// the existing resolver + relay machinery.
pub struct SensingLeader {
    // Review §2 (leader authority provenance): the leader deliberately holds NO
    // owner-root field. Every resolution trust anchor and every row it stamps
    // derives from the RETAINED ADMITTED SEED (`LeaderInterest::admitted_seed`)
    // — removing the field makes anchoring to the leader's own identity
    // structurally impossible, not merely reviewed against.
    policy: CandidatePolicy,
    /// The node's soft-state lifetime bound (`sensing_interest_ttl`).
    /// A wire `soft_state_ttl` is clamped to this at intake so no
    /// remote value ever reaches `Instant + Duration` scheduling
    /// unbounded (an over-long ttl would otherwise panic the leader
    /// on overflow, or pin a row past the configured lifetime) —
    /// the same cap every local registration path already applies.
    max_soft_state_ttl: Duration,
    /// Branch-level machinery: per-downstream tables, caches,
    /// schedules, and the hop-by-hop continuity rule.
    pub relay: SensingRelay,
    interests: HashMap<CapabilityInterestKey, LeaderInterest>,
    /// ORGANIZATION interests by capability (LS-3, plan §6 "SensingLeader adds
    /// `capability_id → interest keys`"): the org reconciler reaches exactly the
    /// interests on a dirty capability without visiting any unrelated interest.
    /// Maintained only by [`Self::insert_interest`] / [`Self::remove_interest`],
    /// so it can never disagree with `interests`.
    org_by_capability: HashMap<CapabilityId, HashSet<CapabilityInterestKey>>,
    /// The source of every [`LeaderInterest::version`]. Monotonic, never reused.
    next_version: u64,
    /// Test-only: interests visited by org planning, for the "reconciling one
    /// capability visits no unrelated interest" witness.
    #[cfg(test)]
    org_plan_visits: std::cell::Cell<u64>,
}

/// One org interest's planning input (LS-3): captured under a SHORT leader lock,
/// consumed off-lock by [`plan_org_reconciliation`].
#[derive(Clone, Debug)]
pub(crate) struct OrgInterestPlanInput {
    key: CapabilityInterestKey,
    version: u64,
    /// The organization the interest was admitted under (its retained seed's
    /// immutable `RegistrationAuthority::Org { org_id }`).
    org_id: OrgId,
    providers: ProviderSelector,
    result_mode: ResultMode,
}

/// An off-lock reconciliation plan for some org interests of ONE capability
/// (LS-3): each interest's fresh resolution against one shared projection,
/// tagged with the interest version it was planned for. Applied by
/// [`SensingLeader::apply_org_plan`] only where that version is still current.
#[derive(Debug)]
pub(crate) struct OrgReconcilePlan {
    entries: Vec<(
        CapabilityInterestKey,
        u64,
        Result<ResolvedCandidates, ResolutionRefusal>,
    )>,
}

/// What applying an [`OrgReconcilePlan`] did.
#[derive(Debug, Default)]
pub(crate) struct OrgPlanApplied {
    /// The branch consequences for the mesh caller (as for every reconciliation).
    pub reconciliation: LeaderReconciliation,
    /// Interests whose version moved between plan and apply: nothing was applied
    /// to them, and the caller requeues the capability for one fresh pass.
    pub stale: Vec<CapabilityInterestKey>,
}

/// Plan the reconciliation of `inputs` against `candidates`, OFF-LOCK (LS-3):
/// pure, allocation-bounded by the inputs, and never sorting — the projection is
/// already route-ranked (D-LS2) and `resolve_org_candidates` filters it in order.
///
/// `candidates` is the projection of `owner`'s owner-private partition. An
/// interest admitted under any OTHER organization — the installed owner org
/// rotated, or no authority could be captured (`owner == None`) — resolves
/// against the EMPTY set, so the apply withdraws its branches (plan §3 standing
/// reconciliation: never project through an old owner, never fall back).
pub(crate) fn plan_org_reconciliation(
    inputs: &[OrgInterestPlanInput],
    candidates: &OrgCapabilityCandidates,
    owner: Option<&OrgId>,
    policy: &CandidatePolicy,
) -> OrgReconcilePlan {
    let empty = OrgCapabilityCandidates::default();
    OrgReconcilePlan {
        entries: inputs
            .iter()
            .map(|input| {
                let universe = if owner == Some(&input.org_id) {
                    candidates
                } else {
                    &empty
                };
                (
                    input.key.clone(),
                    input.version,
                    resolve_org_candidates(&input.providers, input.result_mode, universe, policy),
                )
            })
            .collect(),
    }
}

impl SensingLeader {
    /// New leader role. Authority is NOT configured here (review §2): every
    /// interest's trust anchor is its admitted seed's proven root, carried in
    /// from the intake that admitted it.
    pub fn new(
        policy: CandidatePolicy,
        continuity_factor: u32,
        max_interests_per_peer: usize,
        max_soft_state_ttl: Duration,
    ) -> Self {
        Self {
            policy,
            max_soft_state_ttl,
            relay: SensingRelay::new(continuity_factor, max_interests_per_peer),
            interests: HashMap::new(),
            org_by_capability: HashMap::new(),
            next_version: 0,
            #[cfg(test)]
            org_plan_visits: std::cell::Cell::new(0),
        }
    }

    /// The candidate policy every resolution of this leader runs under — the
    /// off-lock planner needs it without the leader lock.
    pub(crate) fn policy(&self) -> CandidatePolicy {
        self.policy
    }

    fn mint_version(&mut self) -> u64 {
        self.next_version = self.next_version.wrapping_add(1);
        self.next_version
    }

    /// The branches an ORG registration would sense, computed WITHOUT mutating
    /// anything (LS-4) — so the dispatch layer can preflight every mesh Leader
    /// row under its held table guard before the leader commits, making the
    /// intake all-or-none. The same leg, authority, join and D-LS4 checks as
    /// [`Self::register_org_capability_interest`], in the same order: a NEW
    /// interest previews its fresh resolution's active set; a JOIN previews the
    /// interest's current active set. The committed registration may be admitted
    /// on a SUBSET (per-consumer relay caps), never on a branch outside this set.
    pub(crate) fn preview_org_registration(
        &self,
        admitted: &AdmittedSensingRegistration,
        candidates: &OrgCapabilityCandidates,
    ) -> Result<Vec<u64>, ResolutionRefusal> {
        if !matches!(admitted.leg(), RegistrationLeg::Capability { .. }) {
            return Err(ResolutionRefusal::AdmittedLegMismatch);
        }
        if !LeaderCandidates::Org(candidates).serves(admitted.authority()) {
            return Err(ResolutionRefusal::AuthorityMismatch);
        }
        match self.interests.get(&admitted.spec().key()) {
            Some(entry) if entry.admitted_seed.authority() != admitted.authority() => {
                Err(ResolutionRefusal::AuthorityMismatch)
            }
            Some(entry) => Ok(entry.active.clone()),
            None if self.org_interest_count() >= MAX_ORG_LEADER_INTERESTS => {
                Err(ResolutionRefusal::AllBranchesRefused)
            }
            None => Ok(self
                .resolve_for_seed(admitted, LeaderCandidates::Org(candidates))?
                .active),
        }
    }

    /// Withdraw ONE branch whose mesh Leader row the table refused during an org
    /// reconciliation apply (D-LS10): its relay rows and private state go, the
    /// provider leaves the active set, and an interest left with no active
    /// branch drains — so the leader never holds a branch the mesh table does
    /// not. Runs inside the same critical section as the refused register.
    pub(crate) fn withdraw_branch(&mut self, branch: &ProviderInterestKey) {
        self.relay.table.remove_branch(branch);
        self.relay.reclaim_branch(branch);
        let drained = match self.interests.get_mut(&branch.interest) {
            Some(entry) => {
                entry.active.retain(|provider| *provider != branch.provider);
                entry.active.is_empty()
            }
            None => return,
        };
        if drained {
            self.remove_interest(&branch.interest);
        } else {
            self.touch_interest(&branch.interest);
        }
    }

    /// The ONLY insertion point for an interest: assigns its version and, for an
    /// org seed, indexes it under its capability.
    fn insert_interest(&mut self, key: CapabilityInterestKey, mut interest: LeaderInterest) {
        interest.version = self.mint_version();
        if is_org_seed(&interest.admitted_seed) {
            self.org_by_capability
                .entry(interest.admitted_seed.spec().capability_id.clone())
                .or_default()
                .insert(key.clone());
        }
        self.interests.insert(key, interest);
    }

    /// The ONLY removal point for an interest: drops its org index entry with it.
    fn remove_interest(&mut self, key: &CapabilityInterestKey) -> Option<LeaderInterest> {
        let removed = self.interests.remove(key)?;
        if is_org_seed(&removed.admitted_seed) {
            let capability = &removed.admitted_seed.spec().capability_id;
            if let Some(keys) = self.org_by_capability.get_mut(capability) {
                keys.remove(key);
                if keys.is_empty() {
                    self.org_by_capability.remove(capability);
                }
            }
        }
        Some(removed)
    }

    /// Re-version an interest whose active/standby sets just moved.
    fn touch_interest(&mut self, key: &CapabilityInterestKey) {
        let version = self.mint_version();
        if let Some(entry) = self.interests.get_mut(key) {
            entry.version = version;
        }
    }

    /// The planning inputs for every ORG interest on `capability_id` (LS-3) —
    /// served from the capability index, so an unrelated interest is never
    /// visited. Taken under the SHORT leader lock; everything expensive happens
    /// in [`plan_org_reconciliation`] after the lock is released.
    pub(crate) fn org_plan_inputs(
        &self,
        capability_id: &CapabilityId,
    ) -> Vec<OrgInterestPlanInput> {
        let Some(keys) = self.org_by_capability.get(capability_id) else {
            return Vec::new();
        };
        let mut inputs: Vec<OrgInterestPlanInput> = keys
            .iter()
            .filter_map(|key| {
                #[cfg(test)]
                self.org_plan_visits.set(self.org_plan_visits.get() + 1);
                let entry = self.interests.get(key)?;
                let RegistrationAuthority::Org { org_id } = entry.admitted_seed.authority() else {
                    return None;
                };
                let spec = entry.admitted_seed.spec();
                Some(OrgInterestPlanInput {
                    key: key.clone(),
                    version: entry.version,
                    org_id: *org_id,
                    providers: spec.providers.clone(),
                    result_mode: spec.result_mode,
                })
            })
            .collect();
        // Deterministic batch order (the index is a hash set).
        inputs.sort_by_key(|input| *input.key.interest_digest.as_bytes());
        inputs
    }

    /// Apply an off-lock [`OrgReconcilePlan`] (LS-3). An entry whose interest is
    /// gone or whose version moved since planning is NOT applied and is reported
    /// `stale`, so the caller requeues one fresh pass instead of committing a
    /// resolution computed for a state that no longer exists. A planned refusal
    /// (e.g. a now-too-broad `Each`) leaves its interest untouched, exactly as
    /// the in-lock reconciliation does. The apply does no resolution, sort,
    /// projection or I/O — only the bounded branch moves.
    pub(crate) fn apply_org_plan(
        &mut self,
        plan: OrgReconcilePlan,
        now: Instant,
    ) -> OrgPlanApplied {
        let mut applied = OrgPlanApplied::default();
        for (key, version, resolution) in plan.entries {
            let current = self
                .interests
                .get(&key)
                .is_some_and(|entry| entry.version == version && is_org_seed(&entry.admitted_seed));
            if !current {
                applied.stale.push(key);
                continue;
            }
            if let Ok(resolved) = resolution {
                self.apply_reconciled_resolution(&key, resolved, now, &mut applied.reconciliation);
            }
        }
        applied
    }

    /// Register one consumer's provider-free interest under LEGACY authority
    /// (scope validation happens upstream, §4.10). Builds the legacy admitted
    /// seed from the session-proven root and delegates directly to the shared
    /// coalescing core `register_capability_interest_inner` — the intake
    /// both this legacy path and (piece 4) the org admitted path funnel into.
    /// Installing a node authority never changes this path's legacy behavior.
    #[allow(clippy::too_many_arguments)]
    pub fn register_capability_interest(
        &mut self,
        spec: &InterestSpec,
        downstream: DownstreamId,
        requested_sample_interval: Duration,
        soft_state_ttl: Duration,
        proven_root: AudienceScopeCommitment,
        snapshot: &[CandidateProvider],
        now: Instant,
    ) -> Result<LeaderRegistration, ResolutionRefusal> {
        // The capability seed's leg is provenance-only — the planner ignores a
        // capability leg and `provider_continuation` re-targets it — so its
        // consumer is the registering peer when known, else a placeholder.
        let consumer = match downstream {
            DownstreamId::Peer(node) => node,
            DownstreamId::Local | DownstreamId::LeasedLocal | DownstreamId::Leader => 0,
        };
        // 2026-07-23 §7 residual: `from_validated_legacy` DERIVES the proven root
        // from the spec now, so the two halves can no longer disagree. This is
        // the one seam still carrying both, and the invariant that makes them
        // interchangeable is `validate_subscriber_scope`'s: it returns `Ok` only
        // when `interest_audience == session_root`, so its result IS
        // `spec.audience`. Asserted rather than assumed.
        debug_assert_eq!(
            proven_root, spec.audience,
            "the proven root must be the one scope validation returned for THIS spec"
        );
        let admitted = AdmittedSensingRegistration::from_validated_legacy(
            spec.clone(),
            RegistrationLeg::Capability {
                consumer,
                requested_sample_interval,
                soft_state_ttl,
            },
        );
        self.register_capability_interest_inner(
            &admitted,
            downstream,
            requested_sample_interval,
            soft_state_ttl,
            LeaderCandidates::Legacy(snapshot),
            now,
        )
    }

    /// Register one consumer's provider-free interest from its ADMITTED wrapper
    /// against the LEGACY plaintext-fold snapshot. The wrapper's leg is the SOLE,
    /// immutable source of the registering consumer + timing: a non-capability
    /// leg is refused BEFORE any resolution or table mutation
    /// ([`ResolutionRefusal::AdmittedLegMismatch`]). An ORG seed is refused
    /// ([`ResolutionRefusal::AuthorityMismatch`]): it resolves only through
    /// [`Self::register_org_capability_interest`] (Q1).
    #[allow(dead_code)] // the in-crate witnesses; production legacy intake is `register_from_frame`
    pub(crate) fn register_admitted_capability_interest(
        &mut self,
        admitted: &AdmittedSensingRegistration,
        snapshot: &[CandidateProvider],
        now: Instant,
    ) -> Result<LeaderRegistration, ResolutionRefusal> {
        self.register_admitted_inner(admitted, LeaderCandidates::Legacy(snapshot), now)
    }

    /// Register one consumer's provider-free ORGANIZATION interest from its
    /// admitted wrapper, resolved against the interest capability's owner-private
    /// projection with `resolve_org_candidates` (leader plan §5, Q1). Leg and
    /// authority are checked before any resolution or mutation, exactly as for
    /// the legacy admitted intake; a non-org seed is refused as
    /// [`ResolutionRefusal::AuthorityMismatch`].
    ///
    /// A NEW org interest beyond [`MAX_ORG_LEADER_INTERESTS`] is refused as
    /// [`ResolutionRefusal::AllBranchesRefused`] (D-LS4) — the dispatch layer
    /// refuses it before projecting, and this is the defensive second line. A
    /// registration joining an existing interest is never capacity-gated.
    pub(crate) fn register_org_capability_interest(
        &mut self,
        admitted: &AdmittedSensingRegistration,
        candidates: &OrgCapabilityCandidates,
        now: Instant,
    ) -> Result<LeaderRegistration, ResolutionRefusal> {
        if !self.interests.contains_key(&admitted.spec().key())
            && is_org_seed(admitted)
            && self.org_interest_count() >= MAX_ORG_LEADER_INTERESTS
        {
            return Err(ResolutionRefusal::AllBranchesRefused);
        }
        self.register_admitted_inner(admitted, LeaderCandidates::Org(candidates), now)
    }

    /// The shared admitted intake: the leg check, then the coalescing core.
    fn register_admitted_inner(
        &mut self,
        admitted: &AdmittedSensingRegistration,
        candidates: LeaderCandidates<'_>,
        now: Instant,
    ) -> Result<LeaderRegistration, ResolutionRefusal> {
        let RegistrationLeg::Capability {
            consumer,
            requested_sample_interval,
            soft_state_ttl,
        } = admitted.leg()
        else {
            return Err(ResolutionRefusal::AdmittedLegMismatch);
        };
        self.register_capability_interest_inner(
            admitted,
            DownstreamId::Peer(consumer),
            requested_sample_interval,
            soft_state_ttl.min(self.max_soft_state_ttl),
            candidates,
            now,
        )
    }

    /// Whether an interest is currently held under `key`.
    pub(crate) fn has_interest(&self, key: &CapabilityInterestKey) -> bool {
        self.interests.contains_key(key)
    }

    /// Live ORGANIZATION interests (the D-LS4 cap's population).
    pub(crate) fn org_interest_count(&self) -> usize {
        self.interests
            .values()
            .filter(|entry| is_org_seed(&entry.admitted_seed))
            .count()
    }

    /// Resolve a seed against its paired candidate universe (Q1) — the ONE
    /// place a leader resolution chooses its resolver.
    fn resolve_for_seed(
        &self,
        seed: &AdmittedSensingRegistration,
        candidates: LeaderCandidates<'_>,
    ) -> Result<ResolvedCandidates, ResolutionRefusal> {
        let spec = seed.spec();
        match candidates {
            LeaderCandidates::Legacy(snapshot) if is_legacy_seed(seed) => resolve_candidates(
                &spec.providers,
                spec.result_mode,
                snapshot,
                &seed.proven_root(),
                &self.policy,
            ),
            LeaderCandidates::Org(projection) if is_org_seed(seed) => {
                resolve_org_candidates(&spec.providers, spec.result_mode, projection, &self.policy)
            }
            _ => Err(ResolutionRefusal::AuthorityMismatch),
        }
    }

    /// The shared coalescing core: only the FIRST registration resolves
    /// candidates (from the leader's fold/proximity snapshot) and seeds the
    /// [`LeaderInterest`] with the admitted evidence; every later one joins the
    /// existing row — defensively requiring a MATCHING admitted authority — and
    /// branches. The registering downstream is added to every active branch and
    /// warm-started from the branch caches. Private: only the two controlled
    /// intakes above may supply an explicit downstream + table timing.
    #[allow(clippy::too_many_arguments)]
    fn register_capability_interest_inner(
        &mut self,
        admitted: &AdmittedSensingRegistration,
        downstream: DownstreamId,
        requested_sample_interval: Duration,
        soft_state_ttl: Duration,
        candidates: LeaderCandidates<'_>,
        now: Instant,
    ) -> Result<LeaderRegistration, ResolutionRefusal> {
        // Q1: the candidate universe must be the one this seed's authority
        // resolves against — checked BEFORE the join test, so an org seed can
        // never enter (or join) through the legacy universe, nor a legacy seed
        // through an owner-private projection.
        if !candidates.serves(admitted.authority()) {
            return Err(ResolutionRefusal::AuthorityMismatch);
        }
        let spec = admitted.spec();
        let proven_root = admitted.proven_root();
        let key = spec.key();
        let newly_resolved = !self.interests.contains_key(&key);
        if newly_resolved {
            // Review §2 (leader authority provenance): candidate resolution's
            // trust anchor is the ADMITTED SEED, never the leader's own
            // `owner_root`. A legacy seed resolves against the fold snapshot
            // under its proven root (which `validate_subscriber_scope` forces to
            // equal the leader's root, so the legacy path is unchanged); an org
            // seed resolves against its owner-private projection (§5).
            let resolved = self.resolve_for_seed(admitted, candidates)?;
            self.insert_interest(
                key.clone(),
                LeaderInterest {
                    admitted_seed: admitted.clone(),
                    active: resolved.active,
                    standby: resolved.standby,
                    version: 0, // assigned by insert_interest
                },
            );
        } else if self
            .interests
            .get(&key)
            .is_some_and(|entry| entry.admitted_seed.authority() != admitted.authority())
        {
            // Defensive invariant: two registrations coalescing on one key MUST
            // share admitted authority. The key-separation proof makes a mismatch
            // unreachable in honest operation; failing closed here stops a future
            // digest/scope refactor from silently downgrading the coalesced
            // demand's authority.
            return Err(ResolutionRefusal::AuthorityMismatch);
        }
        let branches: Vec<u64> = self
            .interests
            .get(&key)
            .map(|entry| entry.active.clone())
            .unwrap_or_default();
        let mut warm_starts = Vec::new();
        let mut admitted_branches = Vec::new();
        for provider in &branches {
            let branch = ProviderInterestKey::new(key.clone(), *provider);
            let (outcome, warm) = self.relay.register_downstream(
                &branch,
                downstream,
                requested_sample_interval,
                soft_state_ttl,
                proven_root,
                now,
            );
            // SI-3 sign-off residual: record which branches admitted
            // THIS registration — a refused branch (cached floor,
            // per-downstream cap) yields no warm-start AND no
            // admitted entry, so the caller can never reconstruct
            // demand for it.
            if matches!(outcome, RegisterOutcome::Registered(_)) {
                admitted_branches.push(*provider);
            }
            if let Some(delivery) = warm {
                warm_starts.push(delivery);
            }
        }
        // A registration admitted on NO branch is refused — even
        // when other consumers keep the interest's branches live
        // (the sign-off residual's second manifestation: a ghost
        // registration would look successful while owning no
        // downstream row, visible the moment SI-4 delivers proofs).
        // Soft state: the consumer's refresh retries.
        if admitted_branches.is_empty() {
            // Standing SI-2 orphan-cap rule: the interest itself is
            // removed only when NO branch row is live globally —
            // the sweep drains interests only through branch-table
            // expiry, so a fully rowless interest would sit outside
            // expiry forever. Other consumers' live rows keep it.
            let any_branch_live = branches.iter().any(|provider| {
                let branch = ProviderInterestKey::new(key.clone(), *provider);
                self.relay.table.aggregate(&branch, now).is_some()
            });
            if !any_branch_live {
                self.remove_interest(&key);
            }
            return Err(ResolutionRefusal::AllBranchesRefused);
        }
        Ok(LeaderRegistration {
            interest: key,
            branches,
            admitted_branches,
            newly_resolved,
            warm_starts,
        })
    }

    /// Leader-side frame intake (gate (r), plan §4.2/§4.10 review
    /// 7): validate one routed [`SensingInterestFrame`] against the
    /// AUTHENTICATED transport identity, re-derive the coalescing
    /// identity, and only then delegate to
    /// [`Self::register_capability_interest`]. Order matters:
    ///
    /// 1. **Consumer binding** — `frame.consumer` must name
    ///    `authenticated_origin` (the routed end-to-end session
    ///    identity, NEVER the ingress relay). A mismatch is
    ///    protocol-invalid input: `protocol_invalid` +
    ///    `scope_refusals` both bump, mirroring the wire-scope-claim
    ///    rule.
    /// 2. **Predicate reconstruction** — the inline constraint bytes
    ///    parse and must hash to the carried `constraints_digest`
    ///    (via [`SensingInterestFrame::validated_spec`], whose
    ///    constraint intake owns the invalid-constraints/security
    ///    counting).
    /// 3. **Digest re-derivation** — the [`InterestSpec`] rebuilt
    ///    from the carried predicate + selector + mode + scope must
    ///    hash to the frame's `interest_digest`; a mismatch is
    ///    protocol-invalid. **The RE-DERIVED identity is what
    ///    coalesces** — the claim is only ever a cross-check. Steps
    ///    2–3 are [`SensingInterestFrame::validated_spec`] — the
    ///    SAME intake pipeline the provider leg runs before signing
    ///    (plan §4.2, review 7).
    /// 4. **Scope validation** — [`validate_subscriber_scope`]
    ///    against the session-proven root; the frame's
    ///    `audience_scope` is the wire claim AND the digest-bound
    ///    interest audience (v1 owner-root scope), cross-checked and
    ///    never load-bearing.
    /// 5. **Coalesce/resolve** — the existing registration path,
    ///    keyed under `DownstreamId::Peer(authenticated_origin)` with
    ///    the PROVEN root.
    ///
    /// `session_root` is derived from the authenticated routed
    /// session identity (v1:
    /// [`AudienceScopeCommitment::owner_root`] of the session's
    /// entity); `local_root` is the NODE's own sensing root, supplied
    /// by the intake caller per call — the leader stores no owner
    /// root of its own (review §2: every row/resolution anchor
    /// derives from the retained admitted seed).
    #[allow(clippy::too_many_arguments)]
    pub fn register_from_frame(
        &mut self,
        frame: &SensingInterestFrame,
        authenticated_origin: u64,
        session_root: &AudienceScopeCommitment,
        local_root: &AudienceScopeCommitment,
        counters: &SensingCounters,
        snapshot: &[CandidateProvider],
        now: Instant,
    ) -> Result<LeaderRegistration, FrameRejection> {
        let SensingInterestFrame::CapabilityRegistration {
            requested_sample_interval,
            soft_state_ttl,
            audience_scope,
            consumer,
            ..
        } = frame
        else {
            return Err(FrameRejection::NotLeaderAddressed);
        };

        // (1) The consumer field is bound to the authenticated
        // routed origin — never trusted alone (§4.10, review 7).
        if *consumer != authenticated_origin {
            counters.scope_refusals.fetch_add(1, Ordering::Relaxed);
            counters.protocol_invalid.fetch_add(1, Ordering::Relaxed);
            return Err(FrameRejection::ConsumerMismatch {
                claimed: *consumer,
                authenticated: authenticated_origin,
            });
        }

        // (2)+(3) The shared intake pipeline (frames.rs — used by
        // BOTH legs): parse + digest-validate the inline
        // constraints, reconstruct the COMPLETE spec, RE-DERIVE the
        // interest digest, and cross-check the claim. The re-derived
        // key — spec.key(), inside register_capability_interest — is
        // the ONLY identity that ever coalesces.
        let spec = frame
            .validated_spec(counters)
            .map_err(|error| match error {
                FrameSpecError::Constraints(error) => FrameRejection::Constraints(error),
                FrameSpecError::InterestDigestMismatch => FrameRejection::DigestMismatch,
                // Unreachable: the CapabilityRegistration match above
                // already excluded the spec-free variants.
                FrameSpecError::NotARegistration | FrameSpecError::NotProviderAddressed => {
                    FrameRejection::NotLeaderAddressed
                }
            })?;

        // (4) Owner-root scope from the SESSION identity; the frame
        // field is the cross-checked wire claim.
        let proven_root = validate_subscriber_scope(
            session_root,
            audience_scope,
            local_root,
            &spec.audience,
            counters,
        )
        .map_err(FrameRejection::Scope)?;

        // (5) Clamp the wire `soft_state_ttl` to this node's
        // soft-state lifetime bound BEFORE it reaches any
        // `Instant + Duration` scheduling — a near-`u64::MAX` ttl is
        // not part of `interest_digest`, so it rides the frame
        // unvalidated, and an unclamped value would overflow-panic
        // the leader (or pin a row past the configured lifetime).
        // This mirrors the cap every local registration path applies
        // (`MeshNode::register_*`); the interest interval is already
        // range-checked at the 0x0C02 dispatch gate.
        let soft_state_ttl = (*soft_state_ttl).min(self.max_soft_state_ttl);

        // The validated registration joins the ordinary coalescing
        // path under the authenticated origin.
        self.register_capability_interest(
            &spec,
            DownstreamId::Peer(authenticated_origin),
            *requested_sample_interval,
            soft_state_ttl,
            proven_root,
            snapshot,
            now,
        )
        .map_err(|refusal| {
            // The defensive authority/leg invariants are protocol-invalid input
            // when they surface at wire intake — count them, so
            // `is_security_relevant` stays truthful. (Both are unreachable on the
            // honest legacy path; piece 4's org intake maps them the same way.)
            if matches!(
                refusal,
                ResolutionRefusal::AuthorityMismatch | ResolutionRefusal::AdmittedLegMismatch
            ) {
                counters.protocol_invalid.fetch_add(1, Ordering::Relaxed);
            }
            FrameRejection::Resolution(refusal)
        })
    }

    /// The cached admitted seed for a coalesced interest, if it is still live —
    /// the authority-carrying provenance a deferred emission (the immediate
    /// leader demand, a reconciliation-added branch, or a refusal-survivor
    /// re-registration) derives its provider continuation from. `None` once the
    /// interest has drained, in which case the deferred emission authors nothing
    /// (the ordinary soft-state contract) rather than guessing an authority.
    pub(crate) fn interest_seed(
        &self,
        interest: &CapabilityInterestKey,
    ) -> Option<AdmittedSensingRegistration> {
        self.interests
            .get(interest)
            .map(|entry| entry.admitted_seed.clone())
    }

    /// Promote the next standby candidate to active for one interest
    /// and register the requesting downstream on it — the expansion
    /// path for a consumer whose own budget rejected the active
    /// proof (plan §4.1: the leader never claims a universal
    /// end-to-end result; SI-0 test 30). Returns the promoted
    /// provider and any warm-start.
    ///
    /// Review §2: the promoted row's trust anchor is the RETAINED admitted
    /// seed's proven root — authority is deliberately NOT a parameter, so no
    /// exploration caller can promote a standby branch under a root the
    /// interest was not admitted with (the last leader row-creation site to
    /// become seed-derived).
    pub fn expand_to_standby(
        &mut self,
        key: &CapabilityInterestKey,
        downstream: DownstreamId,
        requested_sample_interval: Duration,
        soft_state_ttl: Duration,
        now: Instant,
    ) -> Option<(u64, Option<Delivery>)> {
        let entry = self.interests.get_mut(key)?;
        let proven_root = entry.admitted_seed.proven_root();
        // Promote the first standby provider that is not ALREADY
        // active. reconcile_with_snapshot keeps active and standby
        // disjoint, so this skip is defence-in-depth against a stale
        // overlap — promoting an already-active provider would push a
        // duplicate into `active` (double-counted load, a redundant
        // branch re-registration).
        let promoted = loop {
            let candidate = *entry.standby.first()?;
            entry.standby.remove(0);
            if !entry.active.contains(&candidate) {
                break candidate;
            }
        };
        entry.active.push(promoted);
        self.touch_interest(key);
        let branch = ProviderInterestKey::new(key.clone(), promoted);
        let (_, warm) = self.relay.register_downstream(
            &branch,
            downstream,
            requested_sample_interval,
            soft_state_ttl,
            proven_root,
            now,
        );
        Some((promoted, warm))
    }

    /// SI-4 re-review item 4 (leader refusal partitioning): apply a
    /// provider floor M to the leader relay's REAL consumer rows.
    /// The mesh table holds ONE aggregate Leader row per branch;
    /// when the provider refuses it, the per-consumer partition must
    /// happen here, where the actual cadences live: consumers with
    /// D < M are refused (the caller forwards the provider's EXACT
    /// signed refusal bytes to each), D ≥ M survive, and the
    /// returned transition carries the surviving aggregate for the
    /// mesh Leader row's re-registration (with the interest's cached
    /// spec, so the caller can actually author it). A branch whose
    /// consumers were ALL refused dies at this hop: its private
    /// relay state reclaims and, if no other branch keeps it, the
    /// interest drops — the sweep-death semantics on the refusal
    /// path.
    pub fn on_refusal(
        &mut self,
        branch: &ProviderInterestKey,
        minimum_supported: Duration,
        now: Instant,
    ) -> LeaderRefusalPartition {
        let spec = self
            .interests
            .get(&branch.interest)
            .map(|entry| entry.admitted_seed.spec().clone());
        let partition = self.relay.table.on_refusal(branch, minimum_supported, now);
        if partition.upstream == UpstreamAction::Deregister {
            self.relay.reclaim_branch(branch);
            let interest = branch.interest.clone();
            let any_branch_live = self
                .interests
                .get(&interest)
                .map(|entry| {
                    entry.active.iter().any(|provider| {
                        let branch = ProviderInterestKey::new(interest.clone(), *provider);
                        self.relay.table.aggregate(&branch, now).is_some()
                    })
                })
                .unwrap_or(false);
            if !any_branch_live {
                self.remove_interest(&interest);
            }
        } else {
            // Partitioned-out rows leave inert slots — GC on the
            // same event (the sweep's all-slot rule) — and the
            // surviving aggregate re-anchors the relay's continuity
            // window immediately (item 5).
            self.relay.gc_dead_slots(now);
            if let Some(aggregate) = self.relay.table.aggregate(branch, now) {
                self.relay.update_branch_interval(branch, aggregate);
            }
        }
        LeaderRefusalPartition {
            refused: partition.refused,
            upstream: partition.upstream,
            spec,
        }
    }

    /// SI-5 (§4.8 downstream loss): a consumer session died — drop
    /// every leader-relay row it held, event-driven, never waiting
    /// for the ttl sweep. A branch that lost its LAST row reclaims
    /// the relay's private state (a stale cache must not warm-start
    /// a later lifecycle) and drops its interest when no other
    /// branch keeps it; a merely-loosened branch re-anchors its
    /// continuity window. Returns the branch consequences so the
    /// caller can retire or re-scope its mesh Leader-row demand.
    pub fn remove_downstream(
        &mut self,
        downstream: DownstreamId,
        now: Instant,
    ) -> Vec<(ProviderInterestKey, UpstreamAction)> {
        let actions = self.relay.table.remove_downstream(downstream, now);
        for (branch, action) in &actions {
            match action {
                UpstreamAction::Register { strictest } => {
                    self.relay.update_branch_interval(branch, *strictest);
                }
                UpstreamAction::Deregister => {
                    self.relay.reclaim_branch(branch);
                    let interest = branch.interest.clone();
                    let any_branch_live = self
                        .interests
                        .get(&interest)
                        .map(|entry| {
                            entry.active.iter().any(|provider| {
                                let branch = ProviderInterestKey::new(interest.clone(), *provider);
                                self.relay.table.aggregate(&branch, now).is_some()
                            })
                        })
                        .unwrap_or(false);
                    if !any_branch_live {
                        self.remove_interest(&interest);
                    }
                }
                UpstreamAction::None => {}
            }
        }
        self.relay.gc_dead_slots(now);
        actions
    }

    /// Ingest one provider attestation and fan it to the registered
    /// downstreams (delegates the whole store/pack/down-sample +
    /// hop-rule machinery).
    pub fn on_attestation(
        &mut self,
        now: Instant,
        attestation: &super::delivery::Attestation,
        upstream_bearing: bool,
    ) -> Vec<Delivery> {
        self.relay
            .on_attestation(now, attestation, upstream_bearing)
    }

    /// Drive schedules and continuity windows.
    pub fn poll(&mut self, now: Instant) -> Vec<Delivery> {
        self.relay.poll(now)
    }

    /// SI-6.1 (§4.7 membership dynamics): reconcile every interest
    /// on `capability_id` against a FRESH candidate snapshot — a
    /// fold-membership change can alter the resolved set, the
    /// active branches, the scheduler's population, and the
    /// selected provider, so it joins the same reconciliation seam
    /// as the failure plane instead of waiting for TTL.
    ///
    /// Per interest: providers no longer ELIGIBLE (absent from the
    /// fresh resolution's active ∪ standby) are torn down — relay
    /// branch state reclaims exactly as on branch death, and the
    /// returned keys let the caller retire its mesh Leader rows and
    /// upstream demand. When the active set is left UNDER the fresh
    /// resolution's size, newly eligible providers fill it in
    /// resolution order; the returned additions let the caller open
    /// mesh demand for them. Standby lists refresh unconditionally.
    /// A fresh resolution that REFUSES (e.g. a now-too-broad
    /// selector) leaves the interest untouched — soft state drains
    /// it if consumers stop.
    ///
    /// SI-6.1 closure (review): consumer demand is snapshotted as a
    /// DEDUPLICATED union across ALL old live branches BEFORE any
    /// teardown, and every replacement branch inherits that
    /// surviving union — deriving rows from the first KEPT branch
    /// handed a full replacement (old \[A\] → fresh \[B\]) zero rows,
    /// and lost consumers present only on another old branch
    /// (partial refusals make branch populations non-identical). A
    /// branch is reported `added` only when it actually acquired
    /// live downstream demand; if NO branch holds live demand the
    /// interest DRAINS (the sweep's rule) instead of recording a
    /// ghost active set the mesh caller skips.
    pub fn reconcile_with_snapshot(
        &mut self,
        capability_id: &super::identity::CapabilityId,
        snapshot: &[CandidateProvider],
        now: Instant,
    ) -> LeaderReconciliation {
        let mut reconciliation = LeaderReconciliation::default();
        // Finding F3: the plaintext-fold snapshot is the LEGACY universe, so it
        // reconciles legacy interests only. An org interest on the same
        // capability is never torn down for being absent from the fold, nor
        // filled from a plaintext declarer — it reconciles through
        // `reconcile_org_capability` alone.
        for key in self.interest_keys(capability_id, is_legacy_seed) {
            let Some(entry) = self.interests.get(&key) else {
                continue;
            };
            // Review §2 (leader authority provenance): the fresh resolution's
            // trust anchor is the RETAINED ADMITTED SEED's proven root (fetched
            // under the leader lock), never `self.owner_root` — reconciliation
            // must select candidates under the same authority the interest was
            // admitted with. Legacy seeds coincide with the leader root by
            // construction.
            let seed_root = entry.admitted_seed.proven_root();
            let Ok(resolved) = resolve_candidates(
                &entry.admitted_seed.spec().providers,
                entry.admitted_seed.spec().result_mode,
                snapshot,
                &seed_root,
                &self.policy,
            ) else {
                continue;
            };
            self.apply_reconciled_resolution(&key, resolved, now, &mut reconciliation);
        }
        reconciliation
    }

    /// Reconcile every ORGANIZATION interest on `capability_id` against a FRESH
    /// owner-private projection (leader plan §6), resolving each with
    /// `resolve_org_candidates` (Q1). The mutation semantics are exactly the
    /// legacy reconciliation's ([`Self::reconcile_with_snapshot`]): surviving
    /// demand is captured across every old branch before teardown, fills inherit
    /// it, orphans re-home, and an interest left with no live branch drains.
    ///
    /// An EMPTY projection — the authority was lost, the owner org rotated, or
    /// every provider left — therefore withdraws every branch and drains the
    /// interest, with no fallback to the legacy universe (§3 standing
    /// reconciliation).
    // The production reconciler runs the three steps with the leader lock
    // released between them; this in-lock composition serves the witnesses.
    #[cfg(test)]
    pub(crate) fn reconcile_org_capability(
        &mut self,
        capability_id: &super::identity::CapabilityId,
        candidates: &OrgCapabilityCandidates,
        owner: Option<&OrgId>,
        now: Instant,
    ) -> LeaderReconciliation {
        // The in-lock composition of the LS-3 pipeline: inputs → plan → apply.
        // Nothing can move between the three steps here, so nothing is stale.
        let inputs = self.org_plan_inputs(capability_id);
        let plan = plan_org_reconciliation(&inputs, candidates, owner, &self.policy);
        self.apply_org_plan(plan, now).reconciliation
    }

    /// The interests on `capability_id` whose retained seed satisfies `class`.
    fn interest_keys(
        &self,
        capability_id: &super::identity::CapabilityId,
        class: fn(&AdmittedSensingRegistration) -> bool,
    ) -> Vec<CapabilityInterestKey> {
        self.interests
            .iter()
            .filter(|(_, entry)| {
                entry.admitted_seed.spec().capability_id == *capability_id
                    && class(&entry.admitted_seed)
            })
            .map(|(key, _)| key.clone())
            .collect()
    }

    /// Apply one interest's fresh resolution — the shared mutation half of both
    /// reconciliations. Tears down branches whose provider left the eligible
    /// set, fills an under-filled active set in resolution order (registering
    /// the surviving consumer union at its captured D/ttl, under the admitted
    /// seed's proven root), re-homes orphaned consumers, refreshes the standby
    /// list, and drains the interest when no branch holds live demand.
    fn apply_reconciled_resolution(
        &mut self,
        key: &CapabilityInterestKey,
        resolved: ResolvedCandidates,
        now: Instant,
        reconciliation: &mut LeaderReconciliation,
    ) {
        let key = key.clone();
        let Some(entry) = self.interests.get(&key) else {
            return;
        };
        let seed_root = entry.admitted_seed.proven_root();
        let eligible: Vec<u64> = resolved
            .active
            .iter()
            .chain(resolved.standby.iter())
            .copied()
            .collect();
        let spec = entry.admitted_seed.spec().clone();
        let old_active = entry.active.clone();
        let old_standby = entry.standby.clone();
        // SI-6.1 closure: the surviving consumer demand,
        // deduplicated across ALL old live branches, captured
        // BEFORE any teardown drops their rows. A consumer
        // holding rows on several branches (with divergent D/ttl
        // via partial refusals) keeps its strictest interval and
        // longest remaining lifetime — the same direction the
        // aggregate and the sweep already resolve toward.
        //
        // SENSE-03: the REMAINING lifetime (`expires_at - now`), never
        // the declared ttl. A moved row is registered at `now + ttl`,
        // so carrying the declared ttl renewed a consumer that had
        // stopped refreshing: one replacement just before its expiry
        // bought it a whole new ttl, and repeated replacements kept
        // abandoned demand (and the provider work behind it) alive
        // indefinitely. A moved row now expires when the original
        // would have.
        let mut consumer_rows: Vec<(DownstreamId, Duration, Duration)> = Vec::new();
        for provider in &old_active {
            let branch = ProviderInterestKey::new(key.clone(), *provider);
            for downstream in self.relay.table.downstreams(&branch, now) {
                let Some(row) = self.relay.table.downstream_entry(&branch, downstream) else {
                    continue;
                };
                let remaining = row.expires_at.saturating_duration_since(now);
                match consumer_rows
                    .iter_mut()
                    .find(|(existing, _, _)| *existing == downstream)
                {
                    Some((_, interval, ttl)) => {
                        *interval = (*interval).min(row.requested_sample_interval);
                        *ttl = (*ttl).max(remaining);
                    }
                    None => {
                        consumer_rows.push((downstream, row.requested_sample_interval, remaining))
                    }
                }
            }
        }
        // Tear down branches whose provider fell out of the
        // eligible set.
        let mut kept: Vec<u64> = Vec::new();
        for provider in &old_active {
            if eligible.contains(provider) {
                kept.push(*provider);
                continue;
            }
            let branch = ProviderInterestKey::new(key.clone(), *provider);
            self.relay.table.remove_branch(&branch);
            self.relay.reclaim_branch(&branch);
            reconciliation.torn_down.push(branch);
        }
        // Fill an under-filled active set from the fresh
        // resolution, registering the surviving union on the
        // new branch at its captured D/ttl.
        for provider in &resolved.active {
            if kept.len() >= resolved.active.len() {
                break;
            }
            if kept.contains(provider) {
                continue;
            }
            let branch = ProviderInterestKey::new(key.clone(), *provider);
            for (downstream, interval, ttl) in &consumer_rows {
                // Review §2: a replacement row carries the admitted seed's
                // proven root — an org interest's fill rows anchor to the
                // canonical org commitment, never the leader's entity root.
                let _ = self.relay.register_downstream(
                    &branch,
                    *downstream,
                    *interval,
                    *ttl,
                    seed_root,
                    now,
                );
            }
            // `added` means "acquired live downstream demand" —
            // a demandless replacement would be a ghost active
            // branch the mesh caller skips (`aggregate` None),
            // recorded as coverage sensing never re-establishes.
            if self.relay.table.aggregate(&branch, now).is_none() {
                self.relay.table.remove_branch(&branch);
                self.relay.reclaim_branch(&branch);
                continue;
            }
            kept.push(*provider);
            reconciliation.added.push((branch, spec.clone()));
        }
        // 2026-07-15 review §6: a consumer that lived ONLY on a
        // torn-down branch (partial admission makes branch
        // populations non-identical) can end up with a row on NO
        // surviving branch — the fill loop adds the union only to
        // NEW branches, so when `kept` already fills
        // `resolved.active` no replacement is opened and the
        // orphan receives no proofs until its own ttl/2 refresh.
        // Re-register any such orphan onto a surviving branch NOW,
        // trying each until one admits (cap/floor may refuse some;
        // soft state retries the rest). Consumers still covered by
        // a surviving branch — e.g. those the fill loop just placed
        // on a replacement — are skipped, so this never diverts a
        // consumer off the branch it already reached.
        if !kept.is_empty() {
            for (downstream, interval, ttl) in &consumer_rows {
                let still_covered = kept.iter().any(|provider| {
                    let branch = ProviderInterestKey::new(key.clone(), *provider);
                    self.relay
                        .table
                        .downstream_entry(&branch, *downstream)
                        .is_some()
                });
                if still_covered {
                    continue;
                }
                for provider in &kept {
                    let branch = ProviderInterestKey::new(key.clone(), *provider);
                    // Review §2: an orphan-restored row carries the admitted
                    // seed's proven root, exactly like the fill rows above.
                    let (outcome, _) = self.relay.register_downstream(
                        &branch,
                        *downstream,
                        *interval,
                        *ttl,
                        seed_root,
                        now,
                    );
                    if matches!(outcome, RegisterOutcome::Registered(_)) {
                        break;
                    }
                }
            }
        }
        // A provider retained in `active` (`kept`) must never also
        // sit in `standby`: `resolved.standby` is the fresh
        // resolution's standby, computed independently of the
        // incumbents we kept, so the two CAN overlap (e.g. a fold
        // shift re-ranks an active provider into standby while it
        // stays eligible). Filter `kept` out — otherwise
        // expand_to_standby would later promote an already-active
        // provider and duplicate the branch in `active`.
        let new_standby: Vec<u64> = resolved
            .standby
            .into_iter()
            .filter(|provider| !kept.contains(provider))
            .collect();
        reconciliation.changed |= kept != old_active || old_standby != new_standby;
        if kept.is_empty() {
            // No branch holds live demand: the interest DRAINS —
            // the sweep's own rule — never a ghost active set.
            reconciliation.changed = true;
            self.remove_interest(&key);
            return;
        }
        if let Some(entry) = self.interests.get_mut(&key) {
            entry.active = kept;
            entry.standby = new_standby;
        }
        self.touch_interest(&key);
    }

    /// Sweep soft state: expired downstream rows drop; an interest
    /// whose branches ALL lost their last downstream is removed —
    /// emitters die when the last interest dies, and an abandoned
    /// leader drains to empty (plan §4.1 failover/suppression).
    ///
    /// SI-4 re-review (leader relay reclamation): a branch whose
    /// LAST row died reclaims the relay's private cache + schedule
    /// state with it (a stale cache must never warm-start a later
    /// same-key lifecycle, and distinct-key churn must stay
    /// bounded); rows that died while their branch survives leave
    /// inert slots, GC'd on the same clock — the mesh sweep's
    /// all-slot rule.
    pub fn sweep(&mut self, now: Instant) {
        let actions = self.relay.table.expire(now);
        for (branch, action) in actions {
            // SI-4 re-review item 5: an expiry-loosened aggregate
            // re-anchors the surviving branch's continuity window
            // immediately, never at the next beat.
            if let UpstreamAction::Register { strictest } = action {
                self.relay.update_branch_interval(&branch, strictest);
            }
            if action != UpstreamAction::Deregister {
                continue;
            }
            self.relay.reclaim_branch(&branch);
            let interest = branch.interest.clone();
            let any_branch_live = self
                .interests
                .get(&interest)
                .map(|entry| {
                    entry.active.iter().any(|provider| {
                        let branch = ProviderInterestKey::new(interest.clone(), *provider);
                        self.relay.table.aggregate(&branch, now).is_some()
                    })
                })
                .unwrap_or(false);
            if !any_branch_live {
                self.remove_interest(&interest);
            }
        }
        self.relay.gc_dead_slots(now);
    }

    /// Distinct coalesced interests currently held.
    pub fn interest_count(&self) -> usize {
        self.interests.len()
    }

    /// SI-7 (plan §7 "SI-7 must expose leader load"): a compact load
    /// snapshot for the leader hotspot — distinct coalesced
    /// interests, distinct active branches across them, and total
    /// live per-consumer downstream rows the relay carries. Demand
    /// concentrates here (bounded by scope size, per-downstream caps,
    /// and coalescing), so operators watch these three to spot a hot
    /// leader before it is a problem.
    pub fn load(&self, now: Instant) -> SensingLeaderLoad {
        let mut branches = 0usize;
        let mut downstream_rows = 0usize;
        for (interest, entry) in &self.interests {
            for provider in &entry.active {
                let branch = ProviderInterestKey::new(interest.clone(), *provider);
                let rows = self.relay.table.downstreams(&branch, now).len();
                if rows > 0 {
                    branches += 1;
                    downstream_rows += rows;
                }
            }
        }
        SensingLeaderLoad {
            interests: self.interests.len(),
            branches,
            downstream_rows,
        }
    }

    /// Distinct capability ids with live interests — the SI-6.1
    /// fold-reconciliation scan input.
    pub fn interest_capability_ids(&self) -> Vec<super::identity::CapabilityId> {
        let mut ids: Vec<super::identity::CapabilityId> = Vec::new();
        for entry in self.interests.values() {
            if !ids.contains(&entry.admitted_seed.spec().capability_id) {
                ids.push(entry.admitted_seed.spec().capability_id.clone());
            }
        }
        ids
    }

    /// Distinct capability ids with live LEGACY interests — the plaintext-fold
    /// reconciliation's scan input (finding F3: the fold reconciles nothing
    /// else, so it never even builds a snapshot for an org-only capability).
    pub fn legacy_interest_capability_ids(&self) -> Vec<super::identity::CapabilityId> {
        self.capability_ids_where(is_legacy_seed)
    }

    /// Distinct capability ids with live ORGANIZATION interests — the org
    /// reconciler's demanded set (plan §6 trigger 6).
    pub(crate) fn org_interest_capability_ids(&self) -> Vec<super::identity::CapabilityId> {
        self.capability_ids_where(is_org_seed)
    }

    fn capability_ids_where(
        &self,
        class: fn(&AdmittedSensingRegistration) -> bool,
    ) -> Vec<super::identity::CapabilityId> {
        let mut ids: Vec<super::identity::CapabilityId> = Vec::new();
        for entry in self.interests.values().filter(|e| class(&e.admitted_seed)) {
            if !ids.contains(&entry.admitted_seed.spec().capability_id) {
                ids.push(entry.admitted_seed.spec().capability_id.clone());
            }
        }
        ids
    }

    /// Active branch providers for one interest.
    pub fn branches(&self, key: &CapabilityInterestKey) -> Vec<u64> {
        self.interests
            .get(key)
            .map(|entry| entry.active.clone())
            .unwrap_or_default()
    }

    /// Whether the leader holds no interests and no branch demand —
    /// the drained state an abandoned or superseded leader converges
    /// to. HONEST about the relay's private state (SI-4 re-review):
    /// retained caches or schedules mean not-drained, table or no
    /// table.
    pub fn is_drained(&self) -> bool {
        self.interests.is_empty() && self.relay.is_drained()
    }
}

#[cfg(test)]
mod tests {
    use super::super::continuity::{AttestedStatus, ProjectedReadiness};
    use super::super::controller::{project_aggregate, AggregateView, BranchView};
    use super::super::delivery::{Attestation, SensingConsumer};
    use super::super::identity::{
        CanonicalConstraints, CapabilityId, ConsumerLatencyBudget, DisclosureClass,
        ProviderObservationKey, ProviderSelector, ResultMode, WorkLatencyEnvelope,
    };
    use super::super::incarnation::Incarnation;
    use super::*;

    const K: u32 = 3;
    const TTL: Duration = Duration::from_secs(1);

    fn ms(v: u64) -> Duration {
        Duration::from_millis(v)
    }

    fn root() -> AudienceScopeCommitment {
        AudienceScopeCommitment::from_bytes([0xAA; 32])
    }

    /// Symmetric shared RTT view over member pairs.
    fn shared_view(edges: &[(u64, u64, u64)]) -> impl Fn(u64, u64) -> Option<Duration> + '_ {
        move |a, b| {
            edges.iter().find_map(|(x, y, rtt)| {
                ((*x == a && *y == b) || (*x == b && *y == a)).then(|| ms(*rtt))
            })
        }
    }

    fn all_alive(_: u64) -> bool {
        true
    }

    fn spec() -> InterestSpec {
        InterestSpec {
            capability_id: CapabilityId::new("print.document"),
            constraints: CanonicalConstraints::from_entries([("color", "true"), ("media", "a4")])
                .unwrap(),
            work_latency: WorkLatencyEnvelope::start_within(Duration::from_secs(5)),
            providers: ProviderSelector::AnyAuthorized,
            result_mode: ResultMode::Any,
            disclosure_class: DisclosureClass::Owner,
            audience: root(),
        }
    }

    fn provider(id: u64, route_ms: u64) -> CandidateProvider {
        CandidateProvider {
            node_id: id,
            capability_generation: 1,
            authorized: true,
            reachable: true,
            route_estimate: ms(route_ms),
            tags: Vec::new(),
            groups: Vec::new(),
        }
    }

    /// SI-7: the leader-load snapshot counts distinct interests,
    /// distinct branches with live rows, and total downstream rows —
    /// the demand a hot leader concentrates. Two consumers coalescing
    /// on one interest is one interest, one branch, two rows.
    #[test]
    fn leader_load_snapshots_interest_branch_and_row_concentration() {
        let now = Instant::now();
        let mut leader = SensingLeader::new(CandidatePolicy::default(), K, 4, TTL);
        assert_eq!(
            leader.load(now),
            SensingLeaderLoad {
                interests: 0,
                branches: 0,
                downstream_rows: 0,
            },
            "an idle leader has zero load",
        );

        let snapshot = [provider(0xB1, 5)];
        leader
            .register_capability_interest(
                &spec(),
                DownstreamId::Peer(0xC1),
                ms(100),
                TTL,
                root(),
                &snapshot,
                now,
            )
            .expect("first consumer admits");
        // A second consumer on the SAME interest coalesces: still one
        // interest, one branch, now two downstream rows.
        leader
            .register_capability_interest(
                &spec(),
                DownstreamId::Peer(0xC2),
                ms(100),
                TTL,
                root(),
                &snapshot,
                now,
            )
            .expect("second consumer coalesces");
        assert_eq!(
            leader.load(now),
            SensingLeaderLoad {
                interests: 1,
                branches: 1,
                downstream_rows: 2,
            },
        );
    }

    /// Standing SI-2 orphan-cap finding, closed in the SI-3 second
    /// closure round: an interest whose EVERY branch registration
    /// is refused must not be admitted — before the fix the
    /// `LeaderInterest` stayed behind with zero branch rows,
    /// invisible to the sweep (which drains interests only through
    /// branch-table expiry) forever.
    #[test]
    fn fully_cap_refused_interest_never_becomes_orphan_leader_state() {
        let now = Instant::now();
        // Per-downstream cap of ONE row: the second distinct
        // interest from the same consumer has nowhere to register.
        let mut leader = SensingLeader::new(CandidatePolicy::default(), K, 1, TTL);
        let snapshot = [provider(0xB1, 5)];
        let consumer = DownstreamId::Peer(0xC1);

        let first = spec();
        leader
            .register_capability_interest(&first, consumer, ms(100), TTL, root(), &snapshot, now)
            .expect("first interest admits");
        assert_eq!(leader.interest_count(), 1);

        // Distinct digest, same downstream: the only branch
        // registration is OverCap — the interest must be refused
        // and leave NO leader state behind.
        let mut second = spec();
        second.constraints = CanonicalConstraints::from_entries([("media", "letter")]).unwrap();
        let refused = leader.register_capability_interest(
            &second,
            consumer,
            ms(100),
            TTL,
            root(),
            &snapshot,
            now,
        );
        assert!(
            matches!(refused, Err(ResolutionRefusal::AllBranchesRefused)),
            "expected AllBranchesRefused, got {refused:?}",
        );
        assert_eq!(
            leader.interest_count(),
            1,
            "no orphan interest outside branch-table expiry",
        );

        // A downstream with headroom admits the same spec normally.
        let other = DownstreamId::Peer(0xC2);
        leader
            .register_capability_interest(&second, other, ms(100), TTL, root(), &snapshot, now)
            .expect("fresh downstream admits");
        assert_eq!(leader.interest_count(), 2);
    }

    /// SI-3 sign-off residual: a PARTIAL admission must report
    /// exactly the branches this registration was admitted on —
    /// `branches` is the semantic set, `admitted_branches` is what
    /// the caller may derive demand from. Before the fix the caller
    /// saw all branches and reconstructed demand for the refused
    /// ones from the request interval.
    #[test]
    fn partial_admission_records_only_admitted_branches() {
        let now = Instant::now();
        // Fanout 2 → two active branches per interest; a per-
        // downstream cap of 3 leaves room for exactly ONE more row
        // after the first interest's two.
        let policy = CandidatePolicy {
            initial_fanout: 2,
            standby_count: 0,
            maximum_fanout: 3,
            each_mode_max_providers: 32,
        };
        let mut leader = SensingLeader::new(policy, K, 3, TTL);
        let snapshot = [provider(0xB1, 5), provider(0xB2, 7)];
        let consumer = DownstreamId::Peer(0xC1);

        let first = spec();
        let full = leader
            .register_capability_interest(&first, consumer, ms(100), TTL, root(), &snapshot, now)
            .expect("both branches admit under the cap");
        assert_eq!(full.branches, vec![0xB1, 0xB2]);
        assert_eq!(full.admitted_branches, vec![0xB1, 0xB2]);

        // Second interest: the third row admits, the fourth is
        // OverCap — a PARTIAL admission.
        let mut second = spec();
        second.constraints = CanonicalConstraints::from_entries([("media", "letter")]).unwrap();
        let partial = leader
            .register_capability_interest(&second, consumer, ms(100), TTL, root(), &snapshot, now)
            .expect("a partially admitted registration still succeeds");
        assert_eq!(partial.branches, vec![0xB1, 0xB2], "semantic set intact");
        assert_eq!(
            partial.admitted_branches,
            vec![0xB1],
            "demand may derive only from the admitted branch",
        );
        // The refused branch really has no row behind it — the old
        // fallback would have re-manufactured its demand.
        let refused_branch = ProviderInterestKey::new(second.key(), 0xB2);
        assert_eq!(leader.relay.table.aggregate(&refused_branch, now), None);
    }

    /// SI-3 sign-off residual, second manifestation: a consumer
    /// refused on EVERY branch of an interest that OTHER consumers
    /// keep live must be refused — not ghost-registered ("at least
    /// one branch exists globally" is not "this registration was
    /// admitted on a branch"). The interest itself stays: the live
    /// consumer owns it.
    #[test]
    fn refused_joiner_on_live_interest_is_refused_not_ghosted() {
        let now = Instant::now();
        let mut leader = SensingLeader::new(CandidatePolicy::default(), K, 1, TTL);
        let snapshot = [provider(0xB1, 5)];
        let live_consumer = DownstreamId::Peer(0xC1);
        let full_consumer = DownstreamId::Peer(0xC2);

        let shared = spec();
        leader
            .register_capability_interest(
                &shared,
                live_consumer,
                ms(100),
                TTL,
                root(),
                &snapshot,
                now,
            )
            .expect("the live consumer admits");

        // Fill the joiner's per-downstream cap elsewhere …
        let mut other = spec();
        other.constraints = CanonicalConstraints::from_entries([("media", "letter")]).unwrap();
        leader
            .register_capability_interest(
                &other,
                full_consumer,
                ms(100),
                TTL,
                root(),
                &snapshot,
                now,
            )
            .expect("the joiner's own interest admits");

        // … then join the LIVE shared interest: every branch refuses
        // (cap), so the registration must err even though the
        // interest's branch is globally live.
        let ghost = leader.register_capability_interest(
            &shared,
            full_consumer,
            ms(100),
            TTL,
            root(),
            &snapshot,
            now,
        );
        assert!(
            matches!(ghost, Err(ResolutionRefusal::AllBranchesRefused)),
            "expected AllBranchesRefused, got {ghost:?}",
        );
        // The live consumer's interest and row are untouched.
        assert_eq!(leader.interest_count(), 2);
        let branch = ProviderInterestKey::new(shared.key(), 0xB1);
        assert_eq!(
            leader.relay.table.aggregate(&branch, now),
            Some(ms(100)),
            "the live consumer's demand stands",
        );
    }

    /// SI-4 re-review (leader relay reclamation): the branch's last
    /// row death must reclaim the relay's PRIVATE state with the
    /// table — before the fix `is_drained` lied (empty table,
    /// retained cache + slot) and the dead lifecycle's cache
    /// warm-started the next same-key registration.
    #[test]
    fn sweep_reclaims_relay_state_and_re_registration_gets_no_stale_warm_start() {
        let t0 = Instant::now();
        let a = DownstreamId::Peer(0xA);
        let mut leader = SensingLeader::new(CandidatePolicy::default(), K, 512, TTL);
        let snapshot = vec![provider(7, 10)];
        let reg = leader
            .register_capability_interest(&spec(), a, ms(100), TTL, root(), &snapshot, t0)
            .unwrap();
        let key = reg.interest.clone();
        // A proof lands: the relay holds a branch cache + slot.
        let out = leader.on_attestation(t0 + ms(100), &proof(&key, 7, 1, None), true);
        assert!(!out.is_empty());
        assert_eq!(leader.relay.retained_branches(), 1);
        assert_eq!(leader.relay.retained_slots(), 1);

        // The consumer stops refreshing; the row lapses.
        leader.sweep(t0 + TTL + ms(1));
        assert_eq!(leader.interest_count(), 0);
        assert_eq!(leader.relay.retained_branches(), 0, "cache reclaimed");
        assert_eq!(leader.relay.retained_slots(), 0, "slot reclaimed");
        assert!(
            leader.is_drained(),
            "drained means EMPTY, private state included",
        );

        // A same-key re-registration is a FRESH lifecycle: nothing
        // warm-starts it from the dead branch's cache.
        let reg = leader
            .register_capability_interest(
                &spec(),
                a,
                ms(100),
                TTL,
                root(),
                &snapshot,
                t0 + TTL + ms(2),
            )
            .unwrap();
        assert!(reg.newly_resolved, "candidates re-resolve from scratch");
        assert!(
            reg.warm_starts.is_empty(),
            "no warm-start from a previous lifecycle",
        );
    }

    /// SI-4 re-review item 5: an expiry-LOOSENED aggregate must push
    /// the relay's continuity deadline outward immediately — on a
    /// quiet stream the stale strict deadline would otherwise expire
    /// continuity the surviving loose consumer never demanded.
    #[test]
    fn expiry_loosened_aggregate_re_anchors_the_window_without_a_beat() {
        use super::super::continuity::Continuity;
        let t0 = Instant::now();
        let (a, c) = (DownstreamId::Peer(0xA), DownstreamId::Peer(0xC));
        let mut leader = SensingLeader::new(CandidatePolicy::default(), K, 512, TTL);
        let snapshot = vec![provider(7, 10)];
        // Strict A carries a short ttl; loose C holds the branch.
        leader
            .register_capability_interest(&spec(), a, ms(100), ms(300), root(), &snapshot, t0)
            .unwrap();
        let reg = leader
            .register_capability_interest(&spec(), c, ms(400), TTL, root(), &snapshot, t0)
            .unwrap();
        let key = reg.interest.clone();
        let branch = ProviderInterestKey::new(key.clone(), 7);

        // One live beat establishes at aggregate 100: window =
        // 3 × max(promised 100, aggregate 100) = 300 → deadline
        // t1 + 300.
        let t1 = t0 + ms(100);
        leader.on_attestation(t1, &proof(&key, 7, 1, None), true);
        assert_eq!(
            leader.relay.upstream_continuity(&branch),
            Some(Continuity::Established),
        );

        // A's row lapses; the sweep loosens the aggregate to 400 →
        // window 1200 → the deadline shifts outward NOW.
        leader.sweep(t0 + ms(350));

        // Past the stale strict deadline, inside the loosened one:
        // continuity must hold.
        let _ = leader.poll(t1 + ms(400));
        assert_eq!(
            leader.relay.upstream_continuity(&branch),
            Some(Continuity::Established),
            "a loosened aggregate must move the deadline outward immediately",
        );
        // And the loosened window still expires honestly.
        let _ = leader.poll(t1 + ms(1250));
        assert_eq!(
            leader.relay.upstream_continuity(&branch),
            Some(Continuity::Expired),
        );
    }

    /// SI-4 re-review: distinct expired-branch churn must not grow
    /// retained relay state.
    #[test]
    fn distinct_branch_churn_leaves_no_retained_relay_state() {
        let t0 = Instant::now();
        let a = DownstreamId::Peer(0xA);
        let mut leader = SensingLeader::new(CandidatePolicy::default(), K, 512, TTL);
        let snapshot = vec![provider(7, 10)];
        for i in 0..50u64 {
            let media = format!("size-{i}");
            let mut varied = spec();
            varied.constraints =
                CanonicalConstraints::from_entries([("media", media.as_str())]).unwrap();
            let reg = leader
                .register_capability_interest(&varied, a, ms(100), TTL, root(), &snapshot, t0)
                .unwrap();
            let out = leader.on_attestation(t0 + ms(1), &proof(&reg.interest, 7, 1, None), true);
            assert!(!out.is_empty());
        }
        assert_eq!(leader.relay.retained_branches(), 50);
        leader.sweep(t0 + TTL + ms(1));
        assert!(leader.is_drained(), "expired churn must not accumulate");
        assert_eq!(leader.relay.retained_branches(), 0);
        assert_eq!(leader.relay.retained_slots(), 0);
    }

    fn proof(
        key: &CapabilityInterestKey,
        provider: u64,
        seq: u64,
        estimated_start: Option<Duration>,
    ) -> Attestation {
        Attestation::new(
            ProviderObservationKey::new(key.clone(), provider, 1),
            Incarnation::new(1),
            AttestedStatus::Ready,
            estimated_start,
            seq,
            ms(100),
        )
    }

    /// Scope members 1/2/3: node 1 sits between 2 and 3
    /// (scores: 1 → 100, 2 → 250, 3 → 250) — the proximity center.
    const EDGES: &[(u64, u64, u64)] = &[(1, 2, 50), (1, 3, 50), (2, 3, 200)];
    const MEMBERS: &[u64] = &[1, 2, 3];

    #[test]
    fn center_rendezvous_agrees_across_observers() {
        // SI-0 test 24: A and C hold DIFFERENT local provider
        // rankings — that must not matter, because the rendezvous is
        // computed from the shared membership + proximity view, not
        // from anyone's provider preference or self-anchored RTT.
        let view = shared_view(EDGES);
        let leader_seen_by_a = sensing_leader(MEMBERS, &view, all_alive);
        let leader_seen_by_c = sensing_leader(MEMBERS, &view, all_alive);
        assert_eq!(leader_seen_by_a, Some(1), "node 1 is the proximity center");
        assert_eq!(leader_seen_by_a, leader_seen_by_c);
        // The divergent local provider rankings that broke v4's
        // cross-node coalescing (review 5) play no part in the
        // computation above — both consumers address the interest to
        // the SAME leader, where test 25 shows it coalesces before
        // provider selection.
    }

    #[test]
    fn leader_coalesces_before_provider_selection() {
        // SI-0 test 25 — the restored v4 flagship: identical digests
        // from A and C → ONE interest row, ONE bounded candidate
        // branch, ONE signed stream, the identical proof to both.
        let t0 = Instant::now();
        let (a, c) = (DownstreamId::Peer(0xA), DownstreamId::Peer(0xC));
        let mut leader = SensingLeader::new(CandidatePolicy::default(), K, 512, TTL);
        let snapshot = vec![provider(7, 10), provider(8, 40)];

        let reg_a = leader
            .register_capability_interest(&spec(), a, ms(100), TTL, root(), &snapshot, t0)
            .unwrap();
        let reg_c = leader
            .register_capability_interest(&spec(), c, ms(100), TTL, root(), &snapshot, t0)
            .unwrap();
        assert!(reg_a.newly_resolved);
        assert!(!reg_c.newly_resolved, "C joined the coalesced row");
        assert_eq!(reg_a.interest, reg_c.interest);
        assert_eq!(leader.interest_count(), 1, "one interest row");
        assert_eq!(reg_a.branches, vec![7], "one bounded candidate branch");
        assert_eq!(leader.relay.table.len(), 1, "one branch entry");

        // Provider 7 signs one attestation; the leader fans the
        // identical bytes to both consumers.
        let key = reg_a.interest.clone();
        let branch = ProviderInterestKey::new(key.clone(), 7);
        let mut consumer_a = SensingConsumer::new(K);
        let mut consumer_c = SensingConsumer::new(K);
        consumer_a.register_interest(&branch, ms(100), t0);
        consumer_c.register_interest(&branch, ms(100), t0);

        let out = leader.on_attestation(t0 + ms(100), &proof(&key, 7, 1, Some(ms(300))), true);
        let to_a = out.iter().find(|d| d.to == a).expect("A gets the proof");
        let to_c = out.iter().find(|d| d.to == c).expect("C gets the proof");
        assert_eq!(to_a.attestation.fingerprint, to_c.attestation.fingerprint);
        consumer_a.on_delivery(t0 + ms(100), to_a);
        consumer_c.on_delivery(t0 + ms(100), to_c);
        assert_eq!(consumer_a.projected(&branch), ProjectedReadiness::Ready);
        assert_eq!(consumer_c.projected(&branch), ProjectedReadiness::Ready);
    }

    #[test]
    fn leader_loss_fails_over_to_next_ranked_and_recovers() {
        // SI-0 test 26: R (node 1) dies; the SAME election over the
        // health-filtered view yields the next-ranked node — the
        // bully fallback. Recovery is soft-state re-registration at
        // R₂ with NO synchronous state transfer.
        let view = shared_view(EDGES);
        assert_eq!(sensing_leader(MEMBERS, &view, all_alive), Some(1));
        // Node 1 fails: 2 and 3 tie on score (250); NodeId breaks it.
        let leader2 = sensing_leader(MEMBERS, &view, |n| n != 1);
        assert_eq!(leader2, Some(2), "next-ranked healthy member wins");

        // The consumer re-registers its (still live) interest with
        // the new leader, which starts EMPTY and rebuilds from
        // registrations.
        let t0 = Instant::now();
        let a = DownstreamId::Peer(0xA);
        let mut new_leader = SensingLeader::new(CandidatePolicy::default(), K, 512, TTL);
        assert!(new_leader.is_drained());
        let reg = new_leader
            .register_capability_interest(&spec(), a, ms(100), TTL, root(), &[provider(7, 10)], t0)
            .unwrap();
        assert!(
            reg.newly_resolved,
            "candidates re-resolve at the new leader"
        );

        let key = reg.interest.clone();
        let branch = ProviderInterestKey::new(key.clone(), 7);
        let mut consumer = SensingConsumer::new(K);
        consumer.register_interest(&branch, ms(100), t0);
        let out = new_leader.on_attestation(t0 + ms(100), &proof(&key, 7, 10, None), true);
        let to_a = out.iter().find(|d| d.to == a).expect("delivery resumes");
        consumer.on_delivery(t0 + ms(100), to_a);
        assert_eq!(consumer.projected(&branch), ProjectedReadiness::Ready);
    }

    #[test]
    fn center_change_drains_the_old_leader() {
        // SI-0 tests 27 + 29: the proximity view shifts so node 2
        // becomes center; consumers accept the new election result
        // and STOP refreshing node 1. The old leader's soft state
        // drains to empty — no duplicate permanence.
        let old_view = shared_view(EDGES);
        assert_eq!(sensing_leader(MEMBERS, &old_view, all_alive), Some(1));
        // Topology change: node 2 now sits between 1 and 3.
        let new_edges: &[(u64, u64, u64)] = &[(1, 2, 50), (1, 3, 200), (2, 3, 50)];
        let new_view = shared_view(new_edges);
        assert_eq!(
            sensing_leader(MEMBERS, &new_view, all_alive),
            Some(2),
            "the center moved with the topology",
        );

        // Old leader had live demand…
        let t0 = Instant::now();
        let a = DownstreamId::Peer(0xA);
        let mut old_leader = SensingLeader::new(CandidatePolicy::default(), K, 512, TTL);
        old_leader
            .register_capability_interest(&spec(), a, ms(100), TTL, root(), &[provider(7, 10)], t0)
            .unwrap();
        assert_eq!(old_leader.interest_count(), 1);

        // …but the consumer, having accepted the new result, never
        // refreshes it again. Two missed ttl/2 refreshes later the
        // rows expire, the branch deregisters, and the interest —
        // and with it the upstream emitter demand — is gone.
        old_leader.sweep(t0 + TTL);
        assert!(
            old_leader.is_drained(),
            "an unrefreshed old leader must drain to empty",
        );
    }

    #[test]
    fn partition_islands_elect_their_own_leaders_and_converge() {
        // SI-0 test 28: during a partition each island elects its own
        // leader from its own health view; both may sense the same
        // provider (duplicate streams tolerated — advisory plane,
        // origin-signed proofs). After healing both islands compute
        // the same winner again and the loser drains.
        let view = shared_view(EDGES);
        // Island 1 sees only node 1 healthy; island 2 sees 2 and 3.
        let island1 = sensing_leader(MEMBERS, &view, |n| n == 1);
        let island2 = sensing_leader(MEMBERS, &view, |n| n != 1);
        assert_eq!(island1, Some(1));
        assert_eq!(island2, Some(2));
        assert_ne!(island1, island2, "one leader per island");

        // Both islands' leaders open a branch to the SAME provider.
        let t0 = Instant::now();
        let snapshot = vec![provider(7, 10)];
        let mut leader1 = SensingLeader::new(CandidatePolicy::default(), K, 512, TTL);
        let mut leader2 = SensingLeader::new(CandidatePolicy::default(), K, 512, TTL);
        let reg1 = leader1
            .register_capability_interest(
                &spec(),
                DownstreamId::Peer(0xA),
                ms(100),
                TTL,
                root(),
                &snapshot,
                t0,
            )
            .unwrap();
        let reg2 = leader2
            .register_capability_interest(
                &spec(),
                DownstreamId::Peer(0xC),
                ms(100),
                TTL,
                root(),
                &snapshot,
                t0,
            )
            .unwrap();
        assert_eq!(
            reg1.branches, reg2.branches,
            "duplicate streams to provider 7"
        );
        let key = reg1.interest.clone();
        // The provider serves both streams; each island's consumers
        // get origin-signed proofs. Neither leader claims global
        // authority — aggregates stay consumer-local.
        let out1 = leader1.on_attestation(t0 + ms(100), &proof(&key, 7, 1, None), true);
        let out2 = leader2.on_attestation(t0 + ms(100), &proof(&key, 7, 1, None), true);
        assert!(!out1.is_empty() && !out2.is_empty());

        // Healing: both islands see everyone; the deterministic
        // ranking gives ONE winner; island 2's consumers re-register
        // there and leader2 drains.
        let healed1 = sensing_leader(MEMBERS, &view, all_alive);
        let healed2 = sensing_leader(MEMBERS, &view, all_alive);
        assert_eq!(healed1, healed2);
        assert_eq!(healed1, Some(1));
        leader2.sweep(t0 + TTL);
        assert!(leader2.is_drained(), "the losing island's leader drains");
    }

    #[test]
    fn reconcile_keeps_active_and_standby_disjoint_so_expansion_never_duplicates() {
        // 2026-07-15 review §4: when a fold re-ranks an active provider
        // below a standby one while the incumbent stays eligible,
        // reconcile keeps the incumbent active BUT `resolved.standby`
        // (computed independently) names that same incumbent. Assigning
        // it unfiltered left the provider in BOTH sets, and a later
        // expand_to_standby then promoted it into `active` a second
        // time (active = [A, A]). The sets must stay disjoint.
        let t0 = Instant::now();
        let policy = CandidatePolicy {
            initial_fanout: 1,
            standby_count: 2,
            maximum_fanout: 1,
            each_mode_max_providers: 32,
        };
        let mut leader = SensingLeader::new(policy, K, 3, TTL);
        let c = DownstreamId::Peer(1);
        let spec = spec();
        let key = spec.key();

        // A is closest → active=[A]; B waits in standby.
        leader
            .register_capability_interest(
                &spec,
                c,
                ms(100),
                TTL,
                root(),
                &[provider(0xA, 10), provider(0xB, 20)],
                t0,
            )
            .expect("A resolves");
        assert_eq!(leader.branches(&key), vec![0xA]);

        // The fold re-ranks: B is now closest, but A stays eligible,
        // so incumbency keeps A active and resolution offers A back as
        // standby — exactly the overlap the fix must filter out.
        leader.reconcile_with_snapshot(
            &spec.capability_id,
            &[provider(0xA, 30), provider(0xB, 5)],
            t0 + ms(10),
        );
        assert_eq!(
            leader.branches(&key),
            vec![0xA],
            "incumbent A stays active exactly once",
        );

        // A was filtered out of standby, so there is nothing to
        // promote — and, crucially, A is never duplicated into active.
        assert!(
            leader
                .expand_to_standby(&key, c, ms(100), TTL, t0 + ms(20))
                .is_none(),
            "the re-ranked incumbent is not a promotable standby",
        );
        assert_eq!(
            leader.branches(&key),
            vec![0xA],
            "active still holds A exactly once — no standby re-promotion duplicated it",
        );
    }

    #[test]
    fn latency_disagreement_expands_to_the_standby() {
        // SI-0 test 30: the leader fans ONE provider proof
        // (estimated_start = 300 ms). A (route 150 ms, budget
        // 500 ms) accepts; C (route 250 ms) rejects it under ITS
        // budget and consumes the standby candidate. The leader
        // never claims a universal end-to-end result.
        let t0 = Instant::now();
        let (a, c) = (DownstreamId::Peer(0xA), DownstreamId::Peer(0xC));
        let mut leader = SensingLeader::new(CandidatePolicy::default(), K, 512, TTL);
        // P7 ranks first at the leader; P8 is the warm standby.
        let snapshot = vec![provider(7, 10), provider(8, 20)];
        let reg = leader
            .register_capability_interest(&spec(), a, ms(100), TTL, root(), &snapshot, t0)
            .unwrap();
        leader
            .register_capability_interest(&spec(), c, ms(100), TTL, root(), &snapshot, t0)
            .unwrap();
        assert_eq!(reg.branches, vec![7]);

        let key = reg.interest.clone();
        let branch7 = ProviderInterestKey::new(key.clone(), 7);
        let mut consumer_a = SensingConsumer::new(K);
        let mut consumer_c = SensingConsumer::new(K);
        consumer_a.register_interest(&branch7, ms(100), t0);
        consumer_c.register_interest(&branch7, ms(100), t0);
        let out = leader.on_attestation(t0 + ms(100), &proof(&key, 7, 1, Some(ms(300))), true);
        for delivery in &out {
            match delivery.to {
                to if to == a => consumer_a.on_delivery(t0 + ms(100), delivery),
                to if to == c => consumer_c.on_delivery(t0 + ms(100), delivery),
                _ => {}
            }
        }

        let budget = ConsumerLatencyBudget {
            end_to_end_within: Some(ms(500)),
        };
        let selector = ProviderSelector::AnyAuthorized;
        let view_for = |consumer: &SensingConsumer, route_ms: u64| {
            let branches: Vec<BranchView> = consumer
                .branch_projections(&key)
                .into_iter()
                .map(|(provider, projection, estimated_start)| BranchView {
                    provider,
                    projection,
                    estimated_start,
                    route_estimate: ms(route_ms),
                })
                .collect();
            project_aggregate(&selector, ResultMode::Any, &budget, &branches, false)
        };
        // Same proof, opposite conclusions.
        assert_eq!(
            view_for(&consumer_a, 150),
            AggregateView::Scalar {
                status: ProjectedReadiness::Ready,
                supporting: vec![7],
            },
        );
        assert_eq!(
            view_for(&consumer_c, 250),
            AggregateView::Scalar {
                status: ProjectedReadiness::Unknown,
                supporting: vec![],
            },
        );

        // C requests expansion: the leader promotes the standby and
        // registers C on it; P8's proof makes C viable via P8.
        let (promoted, _warm) = leader
            .expand_to_standby(&key, c, ms(100), TTL, t0 + ms(150))
            .expect("a standby candidate exists");
        assert_eq!(promoted, 8);
        assert_eq!(leader.branches(&key), vec![7, 8]);
        let branch8 = ProviderInterestKey::new(key.clone(), 8);
        consumer_c.register_interest(&branch8, ms(100), t0 + ms(150));
        let out = leader.on_attestation(t0 + ms(200), &proof(&key, 8, 1, Some(ms(200))), true);
        for delivery in out.iter().filter(|d| d.to == c) {
            consumer_c.on_delivery(t0 + ms(200), delivery);
        }
        // C's route to P8 is short enough: viable via the standby.
        let branches: Vec<BranchView> = consumer_c
            .branch_projections(&key)
            .into_iter()
            .map(|(provider, projection, estimated_start)| BranchView {
                provider,
                projection,
                estimated_start,
                route_estimate: if provider == 8 { ms(100) } else { ms(250) },
            })
            .collect();
        let aggregate = project_aggregate(&selector, ResultMode::Any, &budget, &branches, false);
        assert_eq!(
            aggregate,
            AggregateView::Scalar {
                status: ProjectedReadiness::Ready,
                supporting: vec![8],
            },
        );
    }

    #[test]
    fn rendezvous_delegates_to_the_redex_election() {
        // SI-0 test 31: outcome-equivalence with a direct elect()
        // call across score spreads, ties, health filtering, and the
        // empty case — the rendezvous is a parameterization of the
        // existing election, not a second algorithm.
        type ElectionCase<'a> = (&'a [u64], &'a [(u64, u64, u64)], fn(u64) -> bool);
        let cases: &[ElectionCase] = &[
            (MEMBERS, EDGES, all_alive),
            // Tie on score: symmetric triangle → NodeId tiebreak.
            (MEMBERS, &[(1, 2, 100), (1, 3, 100), (2, 3, 100)], all_alive),
            // Health filtering removes the center.
            (MEMBERS, EDGES, |n| n != 1),
            // Missing edges take the penalty rank.
            (&[1, 2, 3, 4], EDGES, all_alive),
            // Nobody healthy.
            (MEMBERS, EDGES, |_| false),
        ];
        for (members, edges, health) in cases {
            let view = shared_view(edges);
            let ours = sensing_leader(members, &view, health);
            let direct = match elect(
                members,
                RENDEZVOUS_OBSERVER,
                |node| Some(closeness_score(node, members, &&view)),
                health,
            ) {
                ElectionOutcome::PeerWins(node) => Some(node),
                _ => None,
            };
            assert_eq!(ours, direct, "members={members:?}");
        }
        // And the tie case is decided exactly like elect decides
        // ties: lowest NodeId.
        let tie_view = shared_view(&[(1, 2, 100), (1, 3, 100), (2, 3, 100)]);
        assert_eq!(sensing_leader(MEMBERS, &tie_view, all_alive), Some(1));
    }

    // ── gate (r): leader frame intake ───────────────────────────

    use super::super::evaluator::SensingCounters;
    use super::super::frames::SensingInterestFrame;
    use super::super::identity::{ConstraintError, Digest256};
    use super::super::scope::ScopeError;

    fn other_root() -> AudienceScopeCommitment {
        AudienceScopeCommitment::from_bytes([0xBB; 32])
    }

    fn frame_for(spec: &InterestSpec, consumer: u64, d: Duration) -> SensingInterestFrame {
        SensingInterestFrame::capability_registration(spec, d, TTL, consumer)
    }

    fn count(counter: &std::sync::atomic::AtomicU64) -> u64 {
        SensingCounters::get(counter)
    }

    #[test]
    fn frame_intake_coalesces_two_authenticated_origins_into_one_row() {
        // Gate (r) happy path: two REAL frames from two authenticated
        // origins, same predicate/selector/mode, different D — the
        // leader re-derives the digest from each and coalesces them
        // into ONE row on the RE-DERIVED identity.
        let t0 = Instant::now();
        let counters = SensingCounters::default();
        let mut leader = SensingLeader::new(CandidatePolicy::default(), K, 512, TTL);
        let snapshot = vec![provider(7, 10), provider(8, 40)];

        let reg_a = leader
            .register_from_frame(
                &frame_for(&spec(), 0xA, ms(100)),
                0xA,
                &root(),
                &root(),
                &counters,
                &snapshot,
                t0,
            )
            .expect("A's frame is valid");
        let reg_c = leader
            .register_from_frame(
                &frame_for(&spec(), 0xC, ms(250)),
                0xC,
                &root(),
                &root(),
                &counters,
                &snapshot,
                t0,
            )
            .expect("C's frame is valid");

        assert!(reg_a.newly_resolved);
        assert!(!reg_c.newly_resolved, "C joined the coalesced row");
        assert_eq!(reg_a.interest, reg_c.interest);
        assert_eq!(
            reg_a.interest.interest_digest,
            spec().interest_digest(),
            "the registered identity is the re-derived digest",
        );
        assert_eq!(leader.interest_count(), 1, "one coalesced row");
        assert_eq!(reg_a.branches, vec![7], "one bounded branch");
        // Both AUTHENTICATED origins — and only they — hold table
        // rows on the branch.
        let branch = ProviderInterestKey::new(reg_a.interest.clone(), 7);
        let mut downstreams = leader.relay.table.downstreams(&branch, t0);
        downstreams.sort_by_key(|d| match d {
            DownstreamId::Local | DownstreamId::LeasedLocal | DownstreamId::Leader => 0,
            DownstreamId::Peer(id) => *id,
        });
        assert_eq!(
            downstreams,
            vec![DownstreamId::Peer(0xA), DownstreamId::Peer(0xC)],
        );
        // A clean intake moves no security or refusal counters.
        assert_eq!(count(&counters.protocol_invalid), 0);
        assert_eq!(count(&counters.scope_refusals), 0);
        assert_eq!(count(&counters.invalid_constraints), 0);
    }

    #[test]
    fn frame_intake_clamps_an_over_long_soft_state_ttl() {
        // 2026-07-15 review §1 (leader-crash DoS): `soft_state_ttl` is
        // NOT bound by `interest_digest`, so a peer can ride any value
        // on the frame unvalidated. An unclamped near-`u64::MAX` ttl
        // reaches `now + soft_state_ttl` (InterestTable::register) and
        // overflow-panics the leader. Intake must clamp the wire value
        // to the node's soft-state ceiling — here `TTL` — exactly as
        // every local registration path does; the frame is admitted,
        // never rejected, and never panics.
        let t0 = Instant::now();
        let counters = SensingCounters::default();
        let mut leader = SensingLeader::new(CandidatePolicy::default(), K, 512, TTL);
        let snapshot = vec![provider(7, 10)];

        let frame = SensingInterestFrame::capability_registration(
            &spec(),
            ms(100),
            Duration::from_secs(u64::MAX),
            0xA,
        );
        let reg = leader
            .register_from_frame(&frame, 0xA, &root(), &root(), &counters, &snapshot, t0)
            .expect("an over-long ttl is clamped, not rejected — and never panics");

        // The stored row reflects the CLAMPED lifetime, so
        // `expires_at = now + TTL` is representable and the row
        // expires on the configured schedule rather than never.
        let branch = ProviderInterestKey::new(reg.interest.clone(), 7);
        let row = leader
            .relay
            .table
            .downstream_entry(&branch, DownstreamId::Peer(0xA))
            .expect("the authenticated origin holds a row on the branch");
        assert_eq!(
            row.soft_state_ttl, TTL,
            "the wire ttl was clamped to the ceiling",
        );
        assert_eq!(row.expires_at, t0 + TTL);
    }

    #[test]
    fn frame_intake_rejects_a_consumer_field_mismatch() {
        // §4.10 review 7: the frame claims a consumer the routed
        // session did not authenticate — protocol-invalid, refused
        // before any predicate work.
        let counters = SensingCounters::default();
        let mut leader = SensingLeader::new(CandidatePolicy::default(), K, 512, TTL);
        let rejection = leader
            .register_from_frame(
                &frame_for(&spec(), 0xBAD, ms(100)),
                0xA,
                &root(),
                &root(),
                &counters,
                &[provider(7, 10)],
                Instant::now(),
            )
            .unwrap_err();
        assert_eq!(
            rejection,
            FrameRejection::ConsumerMismatch {
                claimed: 0xBAD,
                authenticated: 0xA,
            },
        );
        assert!(rejection.is_security_relevant());
        assert_eq!(count(&counters.protocol_invalid), 1);
        assert_eq!(count(&counters.scope_refusals), 1);
        assert_eq!(leader.interest_count(), 0, "nothing registered");
    }

    #[test]
    fn frame_intake_rejects_a_forged_interest_digest_claim() {
        // §4.2 review 7: the leader re-derives; a claim the carried
        // fields don't hash to is protocol-invalid, and the claimed
        // digest never becomes an identity.
        let t0 = Instant::now();
        let counters = SensingCounters::default();
        let mut leader = SensingLeader::new(CandidatePolicy::default(), K, 512, TTL);
        let snapshot = vec![provider(7, 10)];

        let forged_claim = Digest256::from_bytes([0xEE; 32]);
        let mut frame = frame_for(&spec(), 0xA, ms(100));
        let SensingInterestFrame::CapabilityRegistration {
            interest_digest, ..
        } = &mut frame
        else {
            unreachable!("helper builds the leader-addressed variant");
        };
        *interest_digest = forged_claim;

        let rejection = leader
            .register_from_frame(&frame, 0xA, &root(), &root(), &counters, &snapshot, t0)
            .unwrap_err();
        assert_eq!(rejection, FrameRejection::DigestMismatch);
        assert!(rejection.is_security_relevant());
        assert_eq!(count(&counters.protocol_invalid), 1);
        assert_eq!(leader.interest_count(), 0, "the claim registered nothing");

        // The claimed digest is IGNORED as identity: a subsequent
        // honest frame registers under the re-derived digest, which
        // is not the forged claim.
        let reg = leader
            .register_from_frame(
                &frame_for(&spec(), 0xA, ms(100)),
                0xA,
                &root(),
                &root(),
                &counters,
                &snapshot,
                t0,
            )
            .expect("honest frame registers");
        assert_eq!(reg.interest.interest_digest, spec().interest_digest());
        assert_ne!(reg.interest.interest_digest, forged_claim);
    }

    #[test]
    fn frame_intake_refuses_a_foreign_session_root() {
        // §4.10 v1 boundary: an HONEST foreign subscriber (its wire
        // claim matches its own proven root) is refused — an
        // authorization outcome, not a security event.
        let counters = SensingCounters::default();
        let mut leader = SensingLeader::new(CandidatePolicy::default(), K, 512, TTL);
        let mut foreign_spec = spec();
        foreign_spec.audience = other_root();
        let rejection = leader
            .register_from_frame(
                &frame_for(&foreign_spec, 0xA, ms(100)),
                0xA,
                &other_root(), // the session proves the foreign root
                &root(),       // this leader's owner root
                &counters,
                &[provider(7, 10)],
                Instant::now(),
            )
            .unwrap_err();
        assert_eq!(
            rejection,
            FrameRejection::Scope(ScopeError::CrossRootRefused),
        );
        assert!(!rejection.is_security_relevant());
        assert_eq!(count(&counters.scope_refusals), 1);
        assert_eq!(count(&counters.protocol_invalid), 0);
        assert_eq!(leader.interest_count(), 0);
    }

    #[test]
    fn frame_intake_rejects_a_constraints_digest_mismatch() {
        // §4.2: inline bytes that don't hash to the carried
        // constraints digest are tampered/malformed protocol input —
        // both the invalid-constraints and security counters move.
        let counters = SensingCounters::default();
        let mut leader = SensingLeader::new(CandidatePolicy::default(), K, 512, TTL);
        let mut frame = frame_for(&spec(), 0xA, ms(100));
        let SensingInterestFrame::CapabilityRegistration {
            constraints_digest, ..
        } = &mut frame
        else {
            unreachable!("helper builds the leader-addressed variant");
        };
        *constraints_digest = Digest256::from_bytes([0u8; 32]);

        let rejection = leader
            .register_from_frame(
                &frame,
                0xA,
                &root(),
                &root(),
                &counters,
                &[provider(7, 10)],
                Instant::now(),
            )
            .unwrap_err();
        assert_eq!(
            rejection,
            FrameRejection::Constraints(ConstraintError::DigestMismatch),
        );
        assert!(rejection.is_security_relevant());
        assert_eq!(count(&counters.invalid_constraints), 1);
        assert_eq!(count(&counters.protocol_invalid), 1);
        assert_eq!(leader.interest_count(), 0);
    }

    #[test]
    fn frame_intake_rejects_frames_that_are_not_leader_addressed() {
        // Provider-addressed and deregister frames have no business
        // at the registration intake.
        let counters = SensingCounters::default();
        let mut leader = SensingLeader::new(CandidatePolicy::default(), K, 512, TTL);
        let not_leader_addressed = [
            SensingInterestFrame::provider_registration(&spec(), 7, ms(100), TTL),
            SensingInterestFrame::Deregister {
                interest_digest: spec().interest_digest(),
                target: None,
            },
        ];
        for frame in not_leader_addressed {
            let rejection = leader
                .register_from_frame(
                    &frame,
                    0xA,
                    &root(),
                    &root(),
                    &counters,
                    &[provider(7, 10)],
                    Instant::now(),
                )
                .unwrap_err();
            assert_eq!(rejection, FrameRejection::NotLeaderAddressed);
            assert!(!rejection.is_security_relevant());
        }
        assert_eq!(leader.interest_count(), 0);
    }

    /// SI-6.1 closure P1 (reviewer's exact sequence): when EVERY old
    /// active provider disappears but a replacement is available,
    /// the replacement branch must inherit the surviving consumer
    /// rows — before the fix `consumer_rows` derived from
    /// `kept.first()` AFTER teardown, so a full replacement handed
    /// the new branch zero rows: the leader recorded B as active
    /// while no aggregate, mesh Leader row, or upstream demand
    /// existed behind it.
    #[test]
    fn full_active_replacement_inherits_the_surviving_consumer_rows() {
        let now = Instant::now();
        let mut leader = SensingLeader::new(CandidatePolicy::default(), K, 4, TTL);
        let consumer = DownstreamId::Peer(193);
        let shared = spec();

        leader
            .register_capability_interest(
                &shared,
                consumer,
                ms(100),
                TTL,
                root(),
                &[provider(0xA1, 5)],
                now,
            )
            .expect("registration admits");
        assert_eq!(leader.branches(&shared.key()), vec![0xA1]);

        // Fresh fold: A is gone entirely, B is the only eligible
        // provider — old active [A], fresh active [B], kept [].
        let reconciliation =
            leader.reconcile_with_snapshot(&shared.capability_id, &[provider(0xB1, 5)], now);

        let replacement = ProviderInterestKey::new(shared.key(), 0xB1);
        assert_eq!(
            leader.relay.table.downstreams(&replacement, now),
            vec![consumer],
            "the replacement branch must inherit the surviving consumer row",
        );
        assert_eq!(
            reconciliation
                .torn_down
                .iter()
                .map(|branch| branch.provider)
                .collect::<Vec<_>>(),
            vec![0xA1],
        );
        // `added` is backed by REAL demand the mesh caller can open
        // a Leader row + upstream registration from.
        assert_eq!(
            reconciliation
                .added
                .iter()
                .map(|(branch, _)| branch.provider)
                .collect::<Vec<_>>(),
            vec![0xB1],
        );
        assert_eq!(
            leader.relay.table.aggregate(&replacement, now),
            Some(ms(100)),
        );
        assert_eq!(leader.branches(&shared.key()), vec![0xB1]);
        assert!(reconciliation.changed);
    }

    /// SENSE-03: a replacement carries the consumer's REMAINING
    /// lifetime, so a consumer that stopped refreshing still expires
    /// when its original row would have, however often its provider is
    /// replaced.
    #[test]
    fn replacement_never_renews_a_consumer_that_stopped_refreshing() {
        let t0 = Instant::now();
        let mut leader = SensingLeader::new(CandidatePolicy::default(), K, 4, TTL);
        let consumer = DownstreamId::Peer(194);
        let shared = spec();
        leader
            .register_capability_interest(
                &shared,
                consumer,
                ms(100),
                TTL,
                root(),
                &[provider(0xA1, 5)],
                t0,
            )
            .expect("registration admits");

        // Just before expiry, the provider is replaced (twice).
        let late = t0 + TTL - ms(10);
        leader.reconcile_with_snapshot(&shared.capability_id, &[provider(0xB1, 5)], late);
        let replacement = ProviderInterestKey::new(shared.key(), 0xB1);
        let row = leader
            .relay
            .table
            .downstream_entry(&replacement, consumer)
            .expect("the consumer moved to the replacement");
        assert_eq!(
            row.expires_at,
            t0 + TTL,
            "the moved row keeps the original absolute expiry"
        );
        leader.reconcile_with_snapshot(&shared.capability_id, &[provider(0xC1, 5)], late + ms(5));

        // With no refresh, nothing is left once the original expiry passes.
        let after = t0 + TTL + ms(1);
        for provider in [0xA1, 0xB1, 0xC1] {
            let branch = ProviderInterestKey::new(shared.key(), provider);
            assert!(
                leader.relay.table.downstreams(&branch, after).is_empty(),
                "provider {provider:#x} still holds the abandoned consumer"
            );
        }
    }

    /// SI-6.1 closure P1, second witness: branch populations are
    /// NON-IDENTICAL under partial refusals — a consumer whose row
    /// lives only on a torn-down branch must still reach the
    /// replacement. Old active [B1, B2] where only B1 carries C2
    /// (C2's B2 registration was cap-refused); the fold drops B1
    /// and offers B3 — the replacement must receive the surviving
    /// UNION {C1, C2}, not the first kept branch's rows {C1}.
    #[test]
    fn replacement_receives_the_surviving_union_across_old_branches() {
        let now = Instant::now();
        let policy = CandidatePolicy {
            initial_fanout: 2,
            standby_count: 0,
            maximum_fanout: 3,
            each_mode_max_providers: 32,
        };
        let mut leader = SensingLeader::new(policy, K, 3, TTL);
        let snapshot = [provider(0xB1, 5), provider(0xB2, 7)];
        let c1 = DownstreamId::Peer(1);
        let c2 = DownstreamId::Peer(2);

        let shared = spec();
        leader
            .register_capability_interest(&shared, c1, ms(100), TTL, root(), &snapshot, now)
            .expect("C1 admits on both branches");
        // Fill two of C2's three row slots elsewhere …
        let mut filler = spec();
        filler.constraints = CanonicalConstraints::from_entries([("media", "letter")]).unwrap();
        leader
            .register_capability_interest(&filler, c2, ms(100), TTL, root(), &snapshot, now)
            .expect("C2's filler admits on both branches");
        // … so C2's join lands on B1 only (B2 cap-refused): the
        // shared interest's populations are B1{C1,C2}, B2{C1}.
        let join = leader
            .register_capability_interest(&shared, c2, ms(50), TTL, root(), &snapshot, now)
            .expect("a partially admitted join still succeeds");
        assert_eq!(join.admitted_branches, vec![0xB1]);

        // The fold drops B1 (the ONLY branch carrying C2) and
        // offers B3; B2 — the branch that lacks C2 — is kept.
        let reconciliation = leader.reconcile_with_snapshot(
            &shared.capability_id,
            &[provider(0xB2, 7), provider(0xB3, 9)],
            now,
        );

        let replacement = ProviderInterestKey::new(shared.key(), 0xB3);
        let mut downstreams = leader.relay.table.downstreams(&replacement, now);
        downstreams.sort_by_key(|downstream| match downstream {
            DownstreamId::Peer(node) => *node,
            _ => 0,
        });
        assert_eq!(
            downstreams,
            vec![c1, c2],
            "the replacement must receive the surviving union across \
             ALL old branches, not the first kept branch's rows",
        );
        // C2's stricter D survives onto the replacement aggregate.
        assert_eq!(
            leader.relay.table.aggregate(&replacement, now),
            Some(ms(50)),
        );
        assert_eq!(leader.branches(&shared.key()), vec![0xB2, 0xB3]);
        assert!(reconciliation.changed);
    }

    #[test]
    fn reconcile_re_registers_a_torn_down_only_consumer_onto_a_kept_branch() {
        // 2026-07-15 review §6: a consumer present ONLY on a torn-down
        // branch (partial admission makes branch populations
        // non-identical) must not go dark until its own ttl/2 refresh.
        // When the fold keeps a branch and opens no replacement, the
        // orphan is re-registered onto the surviving branch NOW.
        let now = Instant::now();
        let policy = CandidatePolicy {
            initial_fanout: 2,
            standby_count: 0,
            maximum_fanout: 2,
            each_mode_max_providers: 32,
        };
        // Per-downstream cap 3.
        let mut leader = SensingLeader::new(policy, K, 3, TTL);
        let c1 = DownstreamId::Peer(1);
        let c2 = DownstreamId::Peer(2);

        // B is closer than A → active order [B, A].
        let snapshot = [provider(0xA, 10), provider(0xB, 5)];
        let shared = spec();

        leader
            .register_capability_interest(&shared, c1, ms(100), TTL, root(), &snapshot, now)
            .expect("C1 admits on both branches");
        // Consume two of C2's three slots on a DIFFERENT capability, so
        // reconcile (filtered by the shared capability) never touches
        // them while the per-downstream cap still counts them.
        let mut filler = spec();
        filler.capability_id = CapabilityId::new("scan.document");
        leader
            .register_capability_interest(&filler, c2, ms(100), TTL, root(), &snapshot, now)
            .expect("C2's filler admits on both branches");
        // C2's shared join lands on B only (active[0]); A is cap-refused.
        let join = leader
            .register_capability_interest(&shared, c2, ms(50), TTL, root(), &snapshot, now)
            .expect("a partially admitted join still succeeds");
        assert_eq!(join.admitted_branches, vec![0xB]);

        let branch_a = ProviderInterestKey::new(shared.key(), 0xA);
        assert!(
            leader.relay.table.downstream_entry(&branch_a, c2).is_none(),
            "precondition: C2 holds no row on branch A",
        );

        // The fold drops B (C2's ONLY shared branch) and keeps A; no
        // replacement is opened (kept already fills resolved.active).
        leader.reconcile_with_snapshot(&shared.capability_id, &[provider(0xA, 10)], now);

        assert_eq!(
            leader.branches(&shared.key()),
            vec![0xA],
            "A is kept and no replacement is opened",
        );
        assert!(
            leader.relay.table.downstream_entry(&branch_a, c2).is_some(),
            "the orphaned C2 was re-registered onto the surviving branch immediately",
        );
        // C1, already on A, is untouched (it stayed covered).
        assert!(leader.relay.table.downstream_entry(&branch_a, c1).is_some());
    }

    /// SI-6.1 closure P1, drain arm: a replacement that acquires NO
    /// live downstream demand (every surviving row already expired)
    /// must not be reported `added`, and an interest left with no
    /// demand-bearing branch DRAINS — the sweep's rule — instead of
    /// recording a ghost active set the mesh caller skips.
    #[test]
    fn replacement_without_surviving_demand_drains_instead_of_ghosting() {
        let now = Instant::now();
        let mut leader = SensingLeader::new(CandidatePolicy::default(), K, 4, TTL);
        let shared = spec();
        leader
            .register_capability_interest(
                &shared,
                DownstreamId::Peer(0xC1),
                ms(100),
                TTL,
                root(),
                &[provider(0xA1, 5)],
                now,
            )
            .expect("registration admits");

        // Every consumer row is expired by reconciliation time.
        let later = now + TTL * 2;
        let reconciliation =
            leader.reconcile_with_snapshot(&shared.capability_id, &[provider(0xB1, 5)], later);

        assert!(
            reconciliation.added.is_empty(),
            "a replacement with no surviving demand is never reported added",
        );
        assert_eq!(
            leader.interest_count(),
            0,
            "the interest drains rather than retaining a ghost active branch",
        );
        assert!(reconciliation.changed);
        assert!(leader.is_drained());
    }

    // ---- piece-3.2b: leader authority provenance retention ------------
    //
    // The leader caches the admitted seed, so a deferred emission (immediate,
    // reconciliation-added, refusal-survivor) preserves the ORIGINAL admitted
    // authority — never re-inferred from `spec.audience`. End-to-end check: an
    // org seed's provider continuation, planned with a fail-closed (org-dark)
    // capture, yields NOTHING (the org arm needs relay membership and has no
    // legacy fallback), whereas a legacy seed emits the legacy frame. The
    // relay-cert and no-fallback frame CONTENTS are proven in org_gate's planner
    // witnesses; here we prove the leader retains the authority that selects the
    // arm.
    use crate::adapter::net::behavior::org::OrgKeypair;
    use crate::adapter::net::behavior::sensing::org_gate::RegistrationAuthority;
    use crate::adapter::net::behavior::sensing::{
        canonical_org_sensing_commitment, plan_provider_continuation, TagAssertion, TagMatch,
        ValidatedOrgSensingRegistration,
    };
    use crate::adapter::net::identity::EntityId;

    fn org_kp() -> OrgKeypair {
        OrgKeypair::from_bytes([0x42u8; 32])
    }

    fn org_spec() -> InterestSpec {
        let mut s = spec();
        s.audience = canonical_org_sensing_commitment(&org_kp().org_id());
        s
    }

    /// An org-authority admitted capability seed (as piece-4 org intake will
    /// produce) for the leader's authority-carrying intake — the Capability leg
    /// supplies the registering consumer + interval.
    fn org_seed(consumer: u64, interval: Duration) -> AdmittedSensingRegistration {
        AdmittedSensingRegistration::from_validated_org(
            ValidatedOrgSensingRegistration::capability_for_test(
                org_spec(),
                consumer,
                interval,
                TTL,
                EntityId::from_bytes([0x24u8; 32]),
                org_kp().org_id(),
            ),
        )
    }

    /// An owner-private projection of reachable members at `(node, route_ms)` —
    /// the universe an org seed resolves against (Q1).
    fn org_set(rows: &[(u64, u64)]) -> OrgCapabilityCandidates {
        let rows: Vec<(u64, Duration)> = rows
            .iter()
            .map(|&(node, route)| (node, ms(route)))
            .collect();
        OrgCapabilityCandidates::for_test(&rows)
    }

    /// The cached seed's authority-aware upstream continuation for `provider`,
    /// planned with a fail-closed (org-dark) capture: `None` for an org seed
    /// (needs membership; no legacy fallback), `Some` legacy frame for a legacy
    /// seed.
    fn plan_from_seed(
        seed: &AdmittedSensingRegistration,
        provider: u64,
    ) -> Option<SensingInterestFrame> {
        plan_provider_continuation(&seed.provider_continuation(provider, ms(100), TTL), |_| {
            None
        })
    }

    #[test]
    fn immediate_org_leader_demand_retains_org_authority() {
        let now = Instant::now();
        let mut leader = SensingLeader::new(CandidatePolicy::default(), K, 4, TTL);
        let reg = leader
            .register_org_capability_interest(&org_seed(0xC1, ms(100)), &org_set(&[(0xB1, 5)]), now)
            .expect("org interest admitted");
        let seed = leader.interest_seed(&reg.interest).expect("seed cached");
        assert!(matches!(
            seed.authority(),
            RegistrationAuthority::Org { .. }
        ));
        // Org demand needs relay membership to emit — the fail-closed capture
        // yields NOTHING, never a legacy downgrade of the coalesced demand.
        assert!(plan_from_seed(&seed, 0xB1).is_none());
    }

    #[test]
    fn reconciliation_added_branch_retains_org_authority() {
        let now = Instant::now();
        let mut leader = SensingLeader::new(CandidatePolicy::default(), K, 4, TTL);
        let reg = leader
            .register_org_capability_interest(&org_seed(0xC1, ms(100)), &org_set(&[(0xB1, 5)]), now)
            .expect("org interest admitted");
        let key = reg.interest.clone();
        // B1 is no longer eligible; the fold offers B2 → B1 torn down, B2 ADDED.
        // The original admitted wrapper is long gone, yet the cached seed still
        // carries org authority, so the reconciliation-ADDED branch's upstream
        // continuation (the seam re-fetches the seed by key) stays org/dark.
        //
        // RED coupling: if reconciliation stopped retaining the admitted seed
        // (the interest reset/reconstructed as legacy on the B1 teardown), this
        // added-branch witness fails — interest_seed would be absent or legacy.
        let reconciliation = leader.reconcile_org_capability(
            &org_spec().capability_id,
            &org_set(&[(0xB2, 6)]),
            Some(&org_kp().org_id()),
            now,
        );
        assert!(
            reconciliation
                .added
                .iter()
                .any(|(branch, _)| branch.provider == 0xB2),
            "reconciliation must actually add B2"
        );
        let seed = leader.interest_seed(&key).expect("seed survives reconcile");
        assert!(matches!(
            seed.authority(),
            RegistrationAuthority::Org { .. }
        ));
        assert!(plan_from_seed(&seed, 0xB2).is_none());
        // Review §2 (the frozen leader entry condition): the reconciliation-ADDED
        // branch's replacement ROW is stamped with the admitted seed's proven
        // root — the canonical org commitment — never the leader's entity root.
        // RED coupling: a fill loop stamping `self.owner_root` (the pre-§2 code)
        // fails this row assertion.
        let b2_row = leader
            .relay
            .table
            .downstream_entry(
                &ProviderInterestKey::new(key.clone(), 0xB2),
                DownstreamId::Peer(0xC1),
            )
            .expect("B2 carries the surviving consumer row");
        assert_eq!(
            b2_row.owner_root,
            canonical_org_sensing_commitment(&org_kp().org_id()),
            "the replacement row's trust anchor is the seed's org commitment"
        );
        assert_ne!(
            b2_row.owner_root,
            root(),
            "never the leader's own entity root"
        );
    }

    #[test]
    fn org_tags_interest_resolves_empty_and_retains_nothing() {
        // Q6 (superseding the pre-LS-2 tag-anchoring witness): an org interest
        // never resolves through tags at all. The leader must not even consult
        // the legacy tag assertions for an org seed — the legacy universe is
        // refused outright (Q1) — and the org projection carries no tags, so a
        // Tags selector resolves empty and takes the ordinary
        // `AllBranchesRefused` path with no immortal rowless interest.
        //
        // RED coupling: resolving an org seed through the legacy resolver (the
        // pre-LS-2 code) admits the org-commitment-tagged candidate and fails
        // the first assertion; a resolver that honoured provider-authored tags
        // fails the second.
        let now = Instant::now();
        let mut leader = SensingLeader::new(CandidatePolicy::default(), K, 4, TTL);
        let mut spec = org_spec();
        spec.providers = ProviderSelector::Tags(vec![TagMatch {
            key: "zone".into(),
            value: "eu".into(),
        }]);
        let seed = AdmittedSensingRegistration::from_validated_org(
            ValidatedOrgSensingRegistration::capability_for_test(
                spec,
                0xC1,
                ms(100),
                TTL,
                EntityId::from_bytes([0x24u8; 32]),
                org_kp().org_id(),
            ),
        );
        let mut tagged = provider(0xB1, 5);
        tagged.tags = vec![TagAssertion {
            key: "zone".into(),
            value: "eu".into(),
            asserted_by: canonical_org_sensing_commitment(&org_kp().org_id()),
        }];
        assert!(matches!(
            leader.register_admitted_capability_interest(&seed, &[tagged], now),
            Err(ResolutionRefusal::AuthorityMismatch)
        ));
        assert!(matches!(
            leader.register_org_capability_interest(&seed, &org_set(&[(0xB1, 5)]), now),
            Err(ResolutionRefusal::AllBranchesRefused)
        ));
        assert_eq!(
            leader.interest_count(),
            0,
            "no rowless interest is retained"
        );
    }

    #[test]
    fn standby_promotion_stamps_the_admitted_seed_root() {
        // Review §2 (the last leader row-creation site): `expand_to_standby`
        // derives the promoted row's trust anchor from the RETAINED admitted
        // seed — authority is not a parameter, so no exploration caller can
        // promote a standby branch under the leader/entity root when the
        // interest was admitted under an org commitment. RED coupling: stamping
        // the promoted row with any non-seed anchor fails the row assertion.
        let now = Instant::now();
        // fanout 1 leaves the farther candidate in STANDBY.
        let policy = CandidatePolicy {
            initial_fanout: 1,
            standby_count: 2,
            maximum_fanout: 1,
            each_mode_max_providers: 32,
        };
        let mut leader = SensingLeader::new(policy, K, 4, TTL);
        let reg = leader
            .register_org_capability_interest(
                &org_seed(0xC1, ms(100)),
                &org_set(&[(0xB1, 5), (0xB2, 20)]),
                now,
            )
            .expect("org interest admitted");
        let key = reg.interest.clone();
        assert_eq!(reg.branches, vec![0xB1], "B1 active, B2 in standby");

        let (promoted, _) = leader
            .expand_to_standby(&key, DownstreamId::Peer(0xC1), ms(100), TTL, now)
            .expect("B2 promotes");
        assert_eq!(promoted, 0xB2);
        let b2_row = leader
            .relay
            .table
            .downstream_entry(
                &ProviderInterestKey::new(key, 0xB2),
                DownstreamId::Peer(0xC1),
            )
            .expect("the promoted row is present");
        assert_eq!(
            b2_row.owner_root,
            canonical_org_sensing_commitment(&org_kp().org_id()),
            "the promoted row's trust anchor is the seed's org commitment"
        );
        assert_ne!(
            b2_row.owner_root,
            root(),
            "never the leader's own entity root"
        );
    }

    #[test]
    fn refusal_survivor_retains_org_authority() {
        let now = Instant::now();
        let mut leader = SensingLeader::new(CandidatePolicy::default(), K, 4, TTL);
        let snapshot = org_set(&[(0xB1, 5)]);
        // Two org consumers; a provider floor of 200ms refuses c1 (50 < 200) and
        // survives c2 (400). The leg supplies each consumer + interval.
        let reg = leader
            .register_org_capability_interest(&org_seed(0xC1, ms(50)), &snapshot, now)
            .expect("c1 admitted");
        leader
            .register_org_capability_interest(&org_seed(0xC2, ms(400)), &snapshot, now)
            .expect("c2 admitted");
        let branch = ProviderInterestKey::new(reg.interest.clone(), 0xB1);
        let partition = leader.on_refusal(&branch, ms(200), now);
        assert!(
            matches!(partition.upstream, UpstreamAction::Register { .. }),
            "interest survives the refusal"
        );
        let seed = leader
            .interest_seed(&reg.interest)
            .expect("seed survives refusal");
        assert!(matches!(
            seed.authority(),
            RegistrationAuthority::Org { .. }
        ));
        assert!(plan_from_seed(&seed, 0xB1).is_none());
    }

    #[test]
    fn same_key_authority_mismatch_is_refused() {
        let now = Instant::now();
        let mut leader = SensingLeader::new(CandidatePolicy::default(), K, 4, TTL);
        let snapshot = [provider(0xB1, 5)];
        leader
            .register_org_capability_interest(&org_seed(0xC1, ms(100)), &org_set(&[(0xB1, 5)]), now)
            .expect("org interest admitted");
        // A LEGACY seed with the SAME spec (hence the SAME ProviderInterestKey) —
        // a computationally-unreachable authority collision the defensive
        // invariant refuses rather than silently downgrading the org demand.
        let legacy_same_key = AdmittedSensingRegistration::from_validated_legacy(
            org_spec(),
            RegistrationLeg::Capability {
                consumer: 0xC2,
                requested_sample_interval: ms(100),
                soft_state_ttl: TTL,
            },
        );
        assert!(matches!(
            leader.register_admitted_capability_interest(&legacy_same_key, &snapshot, now),
            Err(ResolutionRefusal::AuthorityMismatch)
        ));
        // The original org seed is untouched.
        assert!(matches!(
            leader
                .interest_seed(&org_spec().key())
                .expect("org seed intact")
                .authority(),
            RegistrationAuthority::Org { .. }
        ));
    }

    #[test]
    fn provider_leg_wrapper_is_refused_at_capability_intake() {
        let now = Instant::now();
        let mut leader = SensingLeader::new(CandidatePolicy::default(), K, 4, TTL);
        // A provider-leg wrapper (a re-targeted continuation) is NOT admissible as
        // a capability seed — the leg is load-bearing, refused before any
        // resolution or table mutation, so a mismatched leg can never be cached.
        let provider_leg = org_seed(0xC1, ms(100)).provider_continuation(0xB1, ms(100), TTL);
        assert!(matches!(
            leader.register_org_capability_interest(&provider_leg, &org_set(&[(0xB1, 5)]), now),
            Err(ResolutionRefusal::AdmittedLegMismatch)
        ));
        assert_eq!(leader.interest_count(), 0, "nothing registered");
    }

    #[test]
    fn authority_mismatch_at_wire_intake_counts_protocol_invalid() {
        let now = Instant::now();
        let oc = canonical_org_sensing_commitment(&org_kp().org_id());
        // The wire intake is driven with the org commitment as BOTH the session
        // and local root, so a legacy frame can legitimately prove that audience
        // — the only way to synthesize a same-key org/legacy collision reaching
        // the intake. (The leader itself holds no owner root — review §2.)
        let mut leader = SensingLeader::new(CandidatePolicy::default(), K, 4, TTL);
        let snapshot = [provider(0xB1, 5)];
        // An org interest coalesces first (piece-4-style admitted intake).
        leader
            .register_org_capability_interest(&org_seed(0xC1, ms(100)), &org_set(&[(0xB1, 5)]), now)
            .expect("org interest admitted");
        // A legacy CapabilityRegistration on the SAME key (same audience) reaches
        // the WIRE intake. The defensive invariant refuses it AND counts it as
        // protocol-invalid, so `is_security_relevant` stays truthful.
        let counters = SensingCounters::default();
        let rejection = leader
            .register_from_frame(
                &frame_for(&org_spec(), 0xC2, ms(100)),
                0xC2,
                &oc,
                &oc,
                &counters,
                &snapshot,
                now,
            )
            .unwrap_err();
        assert!(matches!(
            rejection,
            FrameRejection::Resolution(ResolutionRefusal::AuthorityMismatch)
        ));
        assert!(rejection.is_security_relevant());
        assert_eq!(
            count(&counters.protocol_invalid),
            1,
            "the mismatch is counted exactly once"
        );
    }

    #[test]
    fn legacy_leader_demand_stays_legacy() {
        let now = Instant::now();
        let mut leader = SensingLeader::new(CandidatePolicy::default(), K, 4, TTL);
        let reg = leader
            .register_capability_interest(
                &spec(),
                DownstreamId::Peer(0xC1),
                ms(100),
                TTL,
                root(),
                &[provider(0xB1, 5)],
                now,
            )
            .expect("legacy interest admitted");
        let seed = leader.interest_seed(&reg.interest).expect("seed cached");
        assert!(matches!(
            seed.authority(),
            RegistrationAuthority::Legacy { .. }
        ));
        // A legacy seed emits the legacy frame (the capture is never consulted).
        assert!(matches!(
            plan_from_seed(&seed, 0xB1),
            Some(SensingInterestFrame::ProviderRegistration { .. })
        ));
    }

    // ---- LS-2: authority-paired universes and finding F3 -------------------

    use super::super::org_candidates::{OrgCapabilityCandidates, MAX_ORG_LEADER_INTERESTS};

    /// Q1: each seed resolves only against its own universe. An org seed handed
    /// the legacy snapshot, or a legacy seed handed an owner-private projection,
    /// is refused before resolution or mutation.
    #[test]
    fn a_seed_is_refused_against_the_other_authoritys_universe() {
        let now = Instant::now();
        let mut leader = SensingLeader::new(CandidatePolicy::default(), K, 4, TTL);
        assert!(matches!(
            leader.register_admitted_capability_interest(
                &org_seed(0xC1, ms(100)),
                &[provider(0xB1, 5)],
                now
            ),
            Err(ResolutionRefusal::AuthorityMismatch)
        ));
        let legacy = AdmittedSensingRegistration::from_validated_legacy(
            spec(),
            RegistrationLeg::Capability {
                consumer: 0xC2,
                requested_sample_interval: ms(100),
                soft_state_ttl: TTL,
            },
        );
        assert!(matches!(
            leader.register_org_capability_interest(&legacy, &org_set(&[(0xB1, 5)]), now),
            Err(ResolutionRefusal::AuthorityMismatch)
        ));
        assert_eq!(leader.interest_count(), 0);
    }

    /// Finding F3: the plaintext-fold reconciliation never touches an org
    /// interest. Offered a legacy snapshot that LACKS the org branch's provider
    /// and names a different one, the org interest keeps its branch and nothing
    /// is torn down or added.
    ///
    /// RED coupling: reconciling every interest on the capability (the pre-LS-2
    /// code) tears B1 down and adds the plaintext declarer B2.
    #[test]
    fn legacy_fold_reconciliation_never_touches_an_org_interest() {
        let now = Instant::now();
        let mut leader = SensingLeader::new(CandidatePolicy::default(), K, 4, TTL);
        let reg = leader
            .register_org_capability_interest(&org_seed(0xC1, ms(100)), &org_set(&[(0xB1, 5)]), now)
            .expect("org interest admitted");
        let reconciliation =
            leader.reconcile_with_snapshot(&org_spec().capability_id, &[provider(0xB2, 6)], now);
        assert!(reconciliation.torn_down.is_empty() && reconciliation.added.is_empty());
        assert!(!reconciliation.changed);
        assert_eq!(leader.branches(&reg.interest), vec![0xB1]);
        assert!(leader.legacy_interest_capability_ids().is_empty());
        assert_eq!(
            leader.org_interest_capability_ids(),
            vec![org_spec().capability_id.clone()]
        );
    }

    /// The converse: the org reconciliation never touches a LEGACY interest on
    /// the same capability, even when handed an empty projection.
    #[test]
    fn org_reconciliation_never_touches_a_legacy_interest() {
        let now = Instant::now();
        let mut leader = SensingLeader::new(CandidatePolicy::default(), K, 4, TTL);
        let reg = leader
            .register_capability_interest(
                &spec(),
                DownstreamId::Peer(0xC1),
                ms(100),
                TTL,
                root(),
                &[provider(0xB1, 5)],
                now,
            )
            .expect("legacy interest admitted");
        let reconciliation = leader.reconcile_org_capability(
            &spec().capability_id,
            &OrgCapabilityCandidates::default(),
            Some(&org_kp().org_id()),
            now,
        );
        assert!(reconciliation.torn_down.is_empty() && !reconciliation.changed);
        assert_eq!(leader.branches(&reg.interest), vec![0xB1]);
    }

    /// §3 standing reconciliation: an EMPTY projection (authority lost, owner org
    /// rotated, every provider gone) withdraws every org branch and drains the
    /// interest — no stale projection, no legacy fallback.
    #[test]
    fn an_empty_projection_withdraws_every_org_branch() {
        let now = Instant::now();
        let mut leader = SensingLeader::new(CandidatePolicy::default(), K, 4, TTL);
        let reg = leader
            .register_org_capability_interest(&org_seed(0xC1, ms(100)), &org_set(&[(0xB1, 5)]), now)
            .expect("org interest admitted");
        let reconciliation = leader.reconcile_org_capability(
            &org_spec().capability_id,
            &OrgCapabilityCandidates::default(),
            Some(&org_kp().org_id()),
            now,
        );
        assert_eq!(
            reconciliation.torn_down,
            vec![ProviderInterestKey::new(reg.interest.clone(), 0xB1)]
        );
        assert!(reconciliation.changed);
        assert_eq!(leader.interest_count(), 0, "the interest drains");
        assert!(leader.is_drained());
    }

    /// D-LS4: a NEW org interest beyond the node-wide cap is refused; a consumer
    /// joining an existing org interest is not capacity-gated.
    #[test]
    fn the_org_interest_cap_refuses_new_interests_only() {
        let now = Instant::now();
        // Per-consumer relay rows are capped separately; give the one consumer
        // headroom so only the org-interest cap is under test.
        let mut leader = SensingLeader::new(
            CandidatePolicy::default(),
            K,
            2 * MAX_ORG_LEADER_INTERESTS,
            TTL,
        );
        let members = org_set(&[(0xB1, 5)]);
        let seed_for = |index: usize, consumer: u64| {
            let mut spec = org_spec();
            spec.capability_id =
                super::super::identity::CapabilityId::new(format!("nrpc:c{index}"));
            AdmittedSensingRegistration::from_validated_org(
                ValidatedOrgSensingRegistration::capability_for_test(
                    spec,
                    consumer,
                    ms(100),
                    TTL,
                    EntityId::from_bytes([0x24u8; 32]),
                    org_kp().org_id(),
                ),
            )
        };
        for index in 0..MAX_ORG_LEADER_INTERESTS {
            leader
                .register_org_capability_interest(&seed_for(index, 0xC1), &members, now)
                .expect("under the cap");
        }
        assert_eq!(leader.org_interest_count(), MAX_ORG_LEADER_INTERESTS);
        assert!(matches!(
            leader.register_org_capability_interest(
                &seed_for(MAX_ORG_LEADER_INTERESTS, 0xC1),
                &members,
                now
            ),
            Err(ResolutionRefusal::AllBranchesRefused)
        ));
        assert!(
            leader
                .register_org_capability_interest(&seed_for(0, 0xC2), &members, now)
                .is_ok(),
            "joining an existing interest is never capacity-gated"
        );
        assert_eq!(leader.org_interest_count(), MAX_ORG_LEADER_INTERESTS);
    }

    // ---- LS-3: indexed off-lock planning ------------------------------------

    use super::{plan_org_reconciliation, OrgPlanApplied};

    fn org_seed_on(capability: &str, consumer: u64) -> AdmittedSensingRegistration {
        let mut spec = org_spec();
        spec.capability_id = super::super::identity::CapabilityId::new(capability);
        AdmittedSensingRegistration::from_validated_org(
            ValidatedOrgSensingRegistration::capability_for_test(
                spec,
                consumer,
                ms(100),
                TTL,
                EntityId::from_bytes([0x24u8; 32]),
                org_kp().org_id(),
            ),
        )
    }

    /// Plan §6: planning one capability reaches ONLY its org interests through
    /// the capability index — fifty org interests on other capabilities and a
    /// legacy interest on the same capability are never visited.
    ///
    /// RED coupling: deriving the inputs by scanning every interest (the
    /// `interest_keys` scan the in-lock reconciliation used) visits all 52.
    #[test]
    fn planning_one_capability_visits_no_unrelated_interest() {
        let now = Instant::now();
        let mut leader = SensingLeader::new(CandidatePolicy::default(), K, 1024, TTL);
        let members = org_set(&[(0xB1, 5)]);
        for index in 0..50 {
            leader
                .register_org_capability_interest(
                    &org_seed_on(&format!("nrpc:other{index}"), 0xC1),
                    &members,
                    now,
                )
                .expect("admitted");
        }
        leader
            .register_capability_interest(
                &spec(),
                DownstreamId::Peer(0xC2),
                ms(100),
                TTL,
                root(),
                &[provider(0xB1, 5)],
                now,
            )
            .expect("legacy admitted");
        leader
            .register_org_capability_interest(&org_seed(0xC3, ms(100)), &members, now)
            .expect("the target org interest");
        leader.org_plan_visits.set(0);
        let inputs = leader.org_plan_inputs(&org_spec().capability_id);
        assert_eq!(inputs.len(), 1);
        assert_eq!(
            leader.org_plan_visits.get(),
            1,
            "only the capability's own org interest"
        );
    }

    /// LS-3 race discipline: a plan built for one interest version is NOT
    /// applied once the interest moved — here a standby promotion between plan
    /// and apply. The entry is reported stale for a requeue, and the promotion
    /// survives untouched.
    #[test]
    fn a_plan_for_a_moved_interest_is_discarded_as_stale() {
        let now = Instant::now();
        let policy = CandidatePolicy {
            initial_fanout: 1,
            standby_count: 2,
            maximum_fanout: 1,
            each_mode_max_providers: 32,
        };
        let mut leader = SensingLeader::new(policy, K, 4, TTL);
        let reg = leader
            .register_org_capability_interest(
                &org_seed(0xC1, ms(100)),
                &org_set(&[(0xB1, 5), (0xB2, 20)]),
                now,
            )
            .expect("admitted");
        let inputs = leader.org_plan_inputs(&org_spec().capability_id);
        // The plan would tear B1 down (only B3 remains eligible).
        let plan = plan_org_reconciliation(
            &inputs,
            &org_set(&[(0xB3, 1)]),
            Some(&org_kp().org_id()),
            &leader.policy(),
        );
        leader
            .expand_to_standby(&reg.interest, DownstreamId::Peer(0xC1), ms(100), TTL, now)
            .expect("B2 promotes");
        let OrgPlanApplied {
            reconciliation,
            stale,
        } = leader.apply_org_plan(plan, now);
        assert_eq!(stale, vec![reg.interest.clone()]);
        assert!(reconciliation.torn_down.is_empty() && reconciliation.added.is_empty());
        assert_eq!(leader.branches(&reg.interest), vec![0xB1, 0xB2]);
    }

    /// A plan for an interest that drained and was RE-CREATED under the same key
    /// (a new lifecycle) is stale too — versions are never reused.
    #[test]
    fn a_plan_for_a_recreated_interest_is_stale() {
        let now = Instant::now();
        let mut leader = SensingLeader::new(CandidatePolicy::default(), K, 4, TTL);
        let members = org_set(&[(0xB1, 5)]);
        let reg = leader
            .register_org_capability_interest(&org_seed(0xC1, ms(100)), &members, now)
            .expect("admitted");
        let plan = plan_org_reconciliation(
            &leader.org_plan_inputs(&org_spec().capability_id),
            &OrgCapabilityCandidates::default(),
            Some(&org_kp().org_id()),
            &leader.policy(),
        );
        // Drain, then re-create under the same key.
        leader.reconcile_org_capability(
            &org_spec().capability_id,
            &OrgCapabilityCandidates::default(),
            Some(&org_kp().org_id()),
            now,
        );
        assert_eq!(leader.interest_count(), 0);
        leader
            .register_org_capability_interest(&org_seed(0xC1, ms(100)), &members, now)
            .expect("re-created");
        let applied = leader.apply_org_plan(plan, now);
        assert_eq!(applied.stale, vec![reg.interest.clone()]);
        assert_eq!(
            leader.branches(&reg.interest),
            vec![0xB1],
            "the new lifecycle is untouched"
        );
    }

    /// The off-lock pipeline commits exactly what the in-lock composition commits
    /// when nothing moves in between.
    #[test]
    fn off_lock_plan_and_apply_matches_the_in_lock_reconciliation() {
        let now = Instant::now();
        let build = || {
            let mut leader = SensingLeader::new(CandidatePolicy::default(), K, 4, TTL);
            leader
                .register_org_capability_interest(
                    &org_seed(0xC1, ms(100)),
                    &org_set(&[(0xB1, 5)]),
                    now,
                )
                .expect("admitted");
            leader
        };
        let fresh = org_set(&[(0xB2, 6)]);
        let mut in_lock = build();
        let expected = in_lock.reconcile_org_capability(
            &org_spec().capability_id,
            &fresh,
            Some(&org_kp().org_id()),
            now,
        );
        let mut off_lock = build();
        let inputs = off_lock.org_plan_inputs(&org_spec().capability_id);
        let plan = plan_org_reconciliation(
            &inputs,
            &fresh,
            Some(&org_kp().org_id()),
            &off_lock.policy(),
        );
        let applied = off_lock.apply_org_plan(plan, now);
        assert!(applied.stale.is_empty());
        assert_eq!(applied.reconciliation.torn_down, expected.torn_down);
        let added = |r: &LeaderReconciliation| -> Vec<ProviderInterestKey> {
            r.added.iter().map(|(branch, _)| branch.clone()).collect()
        };
        assert_eq!(added(&applied.reconciliation), added(&expected));
        assert!(
            !added(&expected).is_empty(),
            "the witness actually adds a branch"
        );
        assert_eq!(applied.reconciliation.changed, expected.changed);
    }

    /// The index never outlives its interests: every removal path (sweep,
    /// downstream loss, refusal) clears the capability entry.
    #[test]
    fn the_org_index_tracks_every_removal_path() {
        let now = Instant::now();
        let mut leader = SensingLeader::new(CandidatePolicy::default(), K, 4, TTL);
        let members = org_set(&[(0xB1, 5)]);
        leader
            .register_org_capability_interest(&org_seed(0xC1, ms(100)), &members, now)
            .expect("admitted");
        leader.sweep(now + TTL * 3);
        assert_eq!(leader.interest_count(), 0);
        assert!(leader.org_by_capability.is_empty(), "sweep");
        leader
            .register_org_capability_interest(&org_seed(0xC1, ms(100)), &members, now)
            .expect("admitted");
        leader.remove_downstream(DownstreamId::Peer(0xC1), now);
        assert_eq!(leader.interest_count(), 0);
        assert!(leader.org_by_capability.is_empty(), "downstream loss");
        let reg = leader
            .register_org_capability_interest(&org_seed(0xC1, ms(50)), &members, now)
            .expect("admitted");
        leader.on_refusal(&ProviderInterestKey::new(reg.interest, 0xB1), ms(200), now);
        assert_eq!(leader.interest_count(), 0);
        assert!(leader.org_by_capability.is_empty(), "refusal");
    }

    // ---- LS-4: owner binding, preview, compensation -------------------------

    /// Plan §3 standing reconciliation: a projection of a DIFFERENT owner org (the
    /// installed owner rotated) is never served to an interest admitted under the
    /// old one — the plan resolves it against the empty set and the apply
    /// withdraws it.
    ///
    /// RED coupling: planning every input against the supplied projection
    /// regardless of owner keeps the branch.
    #[test]
    fn a_plan_under_another_owner_withdraws_the_interest() {
        let now = Instant::now();
        let mut leader = SensingLeader::new(CandidatePolicy::default(), K, 4, TTL);
        let reg = leader
            .register_org_capability_interest(&org_seed(0xC1, ms(100)), &org_set(&[(0xB1, 5)]), now)
            .expect("admitted");
        let rotated = OrgKeypair::from_bytes([0x77u8; 32]).org_id();
        let plan = plan_org_reconciliation(
            &leader.org_plan_inputs(&org_spec().capability_id),
            &org_set(&[(0xB1, 5)]),
            Some(&rotated),
            &leader.policy(),
        );
        let applied = leader.apply_org_plan(plan, now);
        assert_eq!(
            applied.reconciliation.torn_down,
            vec![ProviderInterestKey::new(reg.interest, 0xB1)]
        );
        assert_eq!(leader.interest_count(), 0);
    }

    /// The preview is exactly what the commit then senses, and mutates nothing.
    #[test]
    fn preview_matches_the_committed_branches_and_mutates_nothing() {
        let now = Instant::now();
        let mut leader = SensingLeader::new(CandidatePolicy::default(), K, 4, TTL);
        let members = org_set(&[(0xB1, 5), (0xB2, 9)]);
        let seed = org_seed(0xC1, ms(100));
        let preview = leader
            .preview_org_registration(&seed, &members)
            .expect("previews");
        assert_eq!(leader.interest_count(), 0, "the preview mutates nothing");
        let reg = leader
            .register_org_capability_interest(&seed, &members, now)
            .expect("admitted");
        assert_eq!(preview, reg.branches);
        assert_eq!(
            leader.preview_org_registration(&org_seed(0xC2, ms(100)), &members),
            Ok(reg.branches.clone()),
            "a join previews the live active set"
        );
    }

    /// D-LS10: withdrawing a branch removes it from the active set and the relay,
    /// and drains an interest left with no branch.
    #[test]
    fn withdrawing_a_branch_keeps_the_leader_consistent() {
        let now = Instant::now();
        let mut leader = SensingLeader::new(CandidatePolicy::default(), K, 4, TTL);
        let reg = leader
            .register_org_capability_interest(
                &org_seed(0xC1, ms(100)),
                &org_set(&[(0xB1, 5), (0xB2, 9)]),
                now,
            )
            .expect("admitted");
        // Any → one active (B1), B2 standby.
        let branch = ProviderInterestKey::new(reg.interest.clone(), 0xB1);
        leader.withdraw_branch(&branch);
        assert!(leader.relay.table.aggregate(&branch, now).is_none());
        assert_eq!(leader.interest_count(), 0, "no active branch left: drained");
        assert!(leader.org_by_capability.is_empty());
    }
}
