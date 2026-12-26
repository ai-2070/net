//! Capability sensing — SI-0 semantic spike.
//!
//! `docs/internal/plans/SENSING_INTEREST_COALESCING_PLAN.md` (v4.1). The
//! product primitive is existential — "can any authorized provider
//! currently satisfy capability Y under characteristics C and
//! latency envelope L?" — with the provider identity in the answer,
//! and explicit provider surveillance (a node, a group, a
//! tag-selected population) as the operator override. Two layers:
//! a LOCAL capability sensing controller (interest identity,
//! candidate resolution, bounded exploration, result-mode
//! aggregation) over the routed provider-readiness protocol
//! (provider-targeted interests along `next_hop(provider)`, per-hop
//! coalescing, signed attestations, continuity).
//!
//! This module freezes that semantic model — the two-level identity
//! and digest, incarnation-scoped ordering, the continuity state
//! machine and its projection table, the evaluator contract, the
//! per-hop interest table, and the relay delivery rules — together
//! with the SI-0 test matrix (plan §6, tests 7–23) — BEFORE any wire
//! format or subprotocol id is committed.
//!
//! SI-0 was deliberately **in-process**: nothing was reachable from
//! `MeshNode` dispatch and no subprotocol ids were consumed until
//! the SI-1 gate conditions (plan §6, items (a)–(s)) held. The v4.3
//! gates (r)/(s) added the two-stage frame SHAPES (`frames.rs` —
//! semantic, serde-serializable) and the leader-side frame intake
//! with digest re-derivation + routed-origin authority
//! (`SensingLeader::register_from_frame`,
//! `tests/sensing_routed_origin.rs`).
//!
//! **SI-1 (review 7 sign-off)** commits the wire: `wire.rs` owns the
//! 0x0C02/0x0C03 subprotocol ids, the frozen postcard codec (strict
//! decode, 4 KiB cap), attestation signing + verification over the
//! §4.2 transcript, and the wire→semantic attestation bridge.
//! `frames.rs` gained the review-7 `ProviderRegistration` amendment
//! (selector/mode/class carried for COMPLETE digest verification)
//! and the shared intake pipeline both legs run
//! (`SensingInterestFrame::validated_spec`). Changing any wire-borne
//! type from here on is a wire break.

pub mod continuity;
pub mod controller;
pub mod delivery;
// SI-3: the origin-side emission scheduler — pure and crypto-free;
// the mesh signs what it produces.
pub mod emitter;
pub mod evaluator;
pub mod frames;
pub mod identity;
pub mod incarnation;
// OLB-0 / S0 §4.3: the node-global sensing-interest lease registry
// (refcount + cadence aggregation). Pure — the node performs the
// register/deregister the actions describe. Stale/foreign-token releases are
// no-ops by the node-global monotonic token mint, NOT a receiver-enforced
// installation-generation guard — that guard is explicitly deferred (see the
// `sensing_lease_apply_mu` field docs on `MeshNode`).
pub mod lease;
pub mod negotiation;
// The owner-private candidate projection for the provider-free org leader
// (leader plan LS-1). Gated with `rendezvous`, its only consumer.
#[cfg(feature = "redex")]
#[allow(dead_code)] // consumed by the org leader intake + reconciler (LS-2..LS-4)
pub(crate) mod org_candidates;
// The consumer half of coalesced (leader-backed) org sensing: the per-capability
// leader election and the node-owned demand registry (LS-7a, D-LS15/D-LS16).
#[cfg(feature = "redex")]
pub mod org_coalesced;
// OLB org-auth slice (commit 2): the organization-authenticated sensing
// registration authority gate — one transaction, attacker-controlled frame →
// narrow validated object → validated-object-only mutation.
pub mod org_gate;
// The rendezvous REUSES the RedEX election (plan §4.1, review 6) —
// the reuse is real, not copied, so the module rides the `redex`
// feature. SI-2 revisits the final layering.
#[cfg(feature = "redex")]
pub mod rendezvous;
pub mod scope;
// SI-2b: the Layer-1 candidate snapshot over the real capability
// fold + proximity + routing planes (plan §4.7/§4.10) — the
// resolver inputs `MeshNode::sensing_candidate_snapshot` assembles.
pub mod snapshot;
pub mod table;
pub mod wire;

pub use frames::{FrameSpecError, SensingInterestFrame, ValidatedProviderRegistration};
pub use lease::{
    LeaseAction, LeaseRefused, LeaseToken, SensingInterestLeases, SensingLeaseKey,
    SensingLeaseTicket,
};
pub(crate) use lease::{LeasePlane, RefreshView, MAX_HOLDERS_PER_INTEREST, MAX_LEASED_INTERESTS};
pub use negotiation::{select_sensing_path, SensingPath, SENSING_CAPABILITY_TAG};
pub use org_gate::{
    canonical_granted_sensing_commitment, canonical_org_sensing_commitment,
    verify_org_sensing_registration, GrantedSensingRefusal, LocalSensingIdentity, OrgAuthorityView,
    OrgSensingRejection, ValidatedOrgSensingRegistration,
};
pub(crate) use org_gate::{
    capture_current_sensing_stamp, capture_live_org_relay_membership,
    capture_live_org_relay_membership_seamed, capture_sensing_authority_snapshot,
    count_org_rejection, plan_local_org_provider_registration, plan_provider_continuation,
    selector_names_target, validate_org_frame_shape, verify_org_admission,
    with_fenced_current_authority, AdmittedSensingRegistration, LiveOrgRelayMembership,
    LocalOrgEgress, RegistrationAuthority, RegistrationLeg, RelayMembershipUnavailable,
    SensingAuthoritySnapshot, SensingAuthorityStamp, SensingAuthorityUnavailable,
};
#[cfg(feature = "redex")]
pub use rendezvous::{
    closeness_score, sensing_leader, FrameRejection, LeaderReconciliation, LeaderRefusalPartition,
    LeaderRegistration, SensingLeader, SensingLeaderLoad,
};
#[cfg(feature = "redex")]
pub(crate) use rendezvous::{plan_org_reconciliation, OrgReconcilePlan};
pub use scope::{validate_subscriber_scope, ScopeError};
pub(crate) use wire::ATTESTATION_BATCH_BYTES;
pub use wire::{
    decode_attestations, decode_interest_frame, encode_attestation, encode_attestations,
    encode_interest_frame, semantic_attestation, sign_attestation, sign_attestations,
    verify_attestation, AttestationBridgeError, AttestationSignError, AttestationVerifyError,
    BatchProof, ReadinessAttestation, UnsignedAttestation, WireError, ATTESTATION_BATCH_SIG_DOMAIN,
    ATTESTATION_SIG_DOMAIN, MAX_ATTESTATION_BATCH, MAX_SENSING_FRAME_BYTES,
    SENSING_PROVISIONAL_STREAM, SUBPROTOCOL_READINESS_ATTESTATION, SUBPROTOCOL_SENSING_INTEREST,
};

pub use controller::{
    classify_branch, population_is_boundable, project_aggregate, resolve_candidates, AggregateView,
    BranchViability, BranchView, CandidatePolicy, CandidateProvider, ResolutionRefusal,
    ResolvedCandidates, TagAssertion,
};

pub(crate) use delivery::LastSent;
pub use delivery::{
    Attestation, DeliveredReadiness, Delivery, SensingConsumer, SensingRelay, ESTIMATE_EDGE,
};

pub use emitter::{
    DueBeat, OriginEmitter, StreamRefusal, MAX_LIVE_SENSING_STREAMS, MAX_STREAM_SLOTS,
    STREAM_SLOTS_LOW_WATER,
};

pub use snapshot::{
    build_candidate_snapshot, declares_capability, extract_declarers, proximity_route_estimate,
    DeclaredProvider, HOP_FALLBACK_ESTIMATE, UNKNOWN_ROUTE_ESTIMATE,
};

pub use table::{
    DownstreamEntry, DownstreamId, InterestTable, RefusalPartition, RegisterOutcome, UpstreamAction,
};

// S0 item 7: only the opaque cross-crate id and its refusal are public.
// The registry itself, its storage, its mutation methods, and the
// publication fence are crate-internal — the supported surface is the
// `MeshNode` lifecycle seams, not a second registry API.
pub(crate) use evaluator::ReadinessEvaluators;
pub use evaluator::{
    check_cadence, project_evaluation, validate_interest_constraints, CadenceRefusal,
    EvaluationRequest, EvaluatorInstallRefusal, EvaluatorRegistrationId, ReadinessEvaluation,
    ReadinessEvaluator, SensingCounters, StatusReason, DEFAULT_ATTESTATION_CADENCE_FLOOR,
};

pub use continuity::{
    project, AttestedStatus, Continuity, DeliveredBeat, DisruptReason, ObservationCell,
    ProjectedReadiness, ReadinessObservation,
};

pub use incarnation::{
    next_incarnation, Admission, Incarnation, IncarnationError, IncarnationPersistence,
    IncarnationSeqGate, PersistenceFault,
};

pub use identity::{
    strictest_sample_interval, AudienceScopeCommitment, CanonicalConstraints, CapabilityId,
    CapabilityInterestKey, ConstraintError, ConsumerLatencyBudget, Digest256, DisclosureClass,
    GroupRef, InterestRegistration, InterestSpec, ProviderInterestKey, ProviderObservationKey,
    ProviderSelector, ResultMode, TagMatch, WorkLatencyEnvelope, CONSTRAINTS_DIGEST_DOMAIN,
    INTEREST_DIGEST_DOMAIN, MAX_CONSTRAINT_BYTES,
};
