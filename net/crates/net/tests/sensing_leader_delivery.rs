//! SI-4 review P0 witness: the PROVIDER-FREE production path,
//! end-to-end on real sessions.
//!
//! ```text
//!   A (D = 100 ms) ─┐
//!                   R (leader) ── P (origin, holds the owner identity)
//!   B (D = 500 ms) ─┘
//! ```
//!
//! A and B register provider-free capability interests
//! (`register_capability_interest`, real 0x0C02
//! `CapabilityRegistration` frames) with the installed leader R; R
//! re-derives + coalesces them, resolves P from its LIVE fold (P's
//! real capability announcement), registers its coalesced demand as
//! the LEADER row, and propagates one `ProviderRegistration`
//! upstream. P runs ONE signed stream back to R; R's 0x0C03 intake
//! dispatches the Leader row to `SensingLeader::on_attestation`,
//! which fans the identical signed bytes to the REAL consumer rows —
//! and both A and B receive, verify, and project the proof through
//! their digest-level provider-free expectations.
//!
//! Identity note: P is constructed WITH the owner (fleet) keypair —
//! the v1 single-owner shape where the provider is the owner's own
//! device. Its announcement therefore pins the owner entity at R, so
//! §4.10 snapshot authorization and attestation signature
//! verification agree on the same identity.
//!
//! Run: `cargo test --features redex --test sensing_leader_delivery`

#![cfg(all(feature = "net", feature = "redex"))]

mod common;
use common::*;

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use net::adapter::net::behavior::capability::CapabilitySet;
use net::adapter::net::behavior::sensing::{
    encode_attestation, sign_attestation, AggregateView, AttestedStatus, AudienceScopeCommitment,
    CanonicalConstraints, CapabilityId, ConsumerLatencyBudget, DownstreamId, EvaluationRequest,
    Incarnation, InterestSpec, ProjectedReadiness, ProviderInterestKey, ProviderSelector,
    ReadinessEvaluation, ReadinessEvaluator, ResultMode, SensingCounters, StatusReason,
    UnsignedAttestation, WorkLatencyEnvelope, SUBPROTOCOL_READINESS_ATTESTATION,
};
use net::adapter::net::{EntityKeypair, MeshNode, MeshNodeConfig, SocketBufferConfig};
use net::adapter::Adapter;

const TTL: Duration = Duration::from_millis(1500);
const REFRESH: Duration = Duration::from_millis(750);

fn base_config() -> MeshNodeConfig {
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let mut cfg = MeshNodeConfig::new(addr, CHAOS_PSK)
        .with_heartbeat_interval(Duration::from_millis(100))
        .with_session_timeout(Duration::from_secs(10))
        .with_handshake(3, Duration::from_secs(2));
    cfg.socket_buffers = SocketBufferConfig {
        send_buffer_size: CHAOS_BUFFER_SIZE,
        recv_buffer_size: CHAOS_BUFFER_SIZE,
    };
    cfg
}

fn shared_spec(owner: AudienceScopeCommitment) -> InterestSpec {
    InterestSpec {
        capability_id: CapabilityId::new("print.document"),
        constraints: CanonicalConstraints::from_entries([("media", "a4")]).unwrap(),
        work_latency: WorkLatencyEnvelope::start_within(Duration::from_secs(5)),
        providers: ProviderSelector::AnyAuthorized,
        result_mode: ResultMode::Any,
        disclosure_class: DisclosureClass::Owner,
        audience: owner,
    }
}
use net::adapter::net::behavior::sensing::DisclosureClass;

struct AlwaysReady;

impl ReadinessEvaluator for AlwaysReady {
    fn evaluate(&self, _request: &EvaluationRequest<'_>) -> ReadinessEvaluation {
        ReadinessEvaluation::Ready {
            estimated_start: Some(Duration::from_millis(3)),
        }
    }
}

#[tokio::test]
async fn provider_free_proofs_fan_back_through_the_leader() {
    // P holds the OWNER identity (module docs).
    let owner_kp = EntityKeypair::generate();
    let owner_entity = owner_kp.entity_id().clone();
    let owner = AudienceScopeCommitment::owner_root(&owner_entity);

    let mk = |kp: EntityKeypair, incarnation: Option<Incarnation>| async move {
        let mut cfg = base_config()
            .with_sensing_coalescing(true)
            .with_sensing_owner_root(owner);
        if let Some(incarnation) = incarnation {
            cfg = cfg.with_sensing_incarnation(incarnation);
        }
        Arc::new(MeshNode::new(kp, cfg).await.expect("MeshNode::new"))
    };
    let a = mk(EntityKeypair::generate(), None).await;
    let b = mk(EntityKeypair::generate(), None).await;
    let r = mk(EntityKeypair::generate(), None).await;
    let p = mk(owner_kp, Some(Incarnation::new(1))).await;
    p.register_readiness_evaluator(CapabilityId::new("print.document"), Arc::new(AlwaysReady))
        .expect("evaluator registers");

    connect_pair(&a, &r).await;
    connect_pair(&b, &r).await;
    connect_pair(&r, &p).await;
    for node in [&a, &b, &r, &p] {
        node.start();
    }
    // P's REAL capability announcement is the fold input the
    // leader's snapshot resolves from.
    for node in [&a, &b, &r] {
        node.announce_capabilities(CapabilitySet::new())
            .await
            .expect("announce");
    }
    p.announce_capabilities(CapabilitySet::new().add_tag("print.document"))
        .await
        .expect("announce P");

    let (a_id, b_id, r_id, p_id) = (a.node_id(), b.node_id(), r.node_id(), p.node_id());
    await_condition(Duration::from_secs(5), "entity pins established", || {
        r.peer_entity_id(a_id).is_some()
            && r.peer_entity_id(b_id).is_some()
            && r.peer_entity_id(p_id).is_some()
            && p.peer_entity_id(r_id).is_some()
    })
    .await;
    // The verifying-hop origin pin (the documented SI-3 seam bound):
    // A and B verify P's signatures against the owner identity.
    a.test_pin_peer_entity(p_id, owner_entity.clone());
    b.test_pin_peer_entity(p_id, owner_entity.clone());

    assert!(r.assume_sensing_leader(), "leader role installs at R");
    let cap = CapabilityId::new("print.document");
    await_condition(Duration::from_secs(5), "R's snapshot authorizes P", || {
        r.sensing_candidate_snapshot(&cap)
            .iter()
            .any(|candidate| candidate.node_id == p_id && candidate.authorized)
    })
    .await;

    let spec = shared_spec(owner);
    let branch = ProviderInterestKey::new(spec.key(), p_id);
    let interest = spec.key();

    // ── Provider-free registrations from BOTH consumers ──
    let refresher = |node: Arc<MeshNode>, interval: Duration| {
        let spec = spec.clone();
        tokio::spawn(async move {
            loop {
                let _ = node.register_capability_interest(&spec, r_id, interval, TTL);
                tokio::time::sleep(REFRESH).await;
            }
        })
    };
    let refresh_a = refresher(a.clone(), Duration::from_millis(100));
    let refresh_b = refresher(b.clone(), Duration::from_millis(500));

    // The leader coalesces both onto ONE interest, resolves P, and
    // holds its coalesced demand as the LEADER row.
    await_condition(Duration::from_secs(10), "leader coalesces", || {
        r.sensing_leader_interest_count() == Some(1)
    })
    .await;
    assert_eq!(
        r.sensing_leader_branches(&interest),
        Some(vec![p_id]),
        "the leader resolved the real announced provider",
    );
    await_condition(Duration::from_secs(10), "Leader row at R", || {
        r.sensing_downstreams(&branch) == vec![DownstreamId::Leader]
    })
    .await;
    await_condition(Duration::from_secs(10), "one stream at P", || {
        p.sensing_live_streams() == 1
    })
    .await;

    // ── THE P0 WITNESS: real signed 0x0C03 proofs return through R
    //    and fan to BOTH provider-free consumers ──
    await_condition(Duration::from_secs(10), "A receives the proof", || {
        a.sensing_latest_attestation(&branch)
            .is_some_and(|proof| proof.origin == p_id && proof.status == AttestedStatus::Ready)
    })
    .await;
    await_condition(Duration::from_secs(10), "B receives the proof", || {
        b.sensing_latest_attestation(&branch)
            .is_some_and(|proof| proof.origin == p_id && proof.status == AttestedStatus::Ready)
    })
    .await;
    // And both PROJECT it: the digest-level provider-free
    // expectation feeds each consumer's own overlay cell.
    await_condition(Duration::from_secs(5), "A projects Ready", || {
        a.sensing_projected(&branch) == ProjectedReadiness::Ready
    })
    .await;
    await_condition(Duration::from_secs(5), "B projects Ready", || {
        b.sensing_projected(&branch) == ProjectedReadiness::Ready
    })
    .await;

    // Nothing on the whole flow was protocol-invalid at any hop.
    for node in [&a, &b, &r, &p] {
        let counters = node.sensing_counters();
        assert_eq!(SensingCounters::get(&counters.protocol_invalid), 0);
        assert_eq!(SensingCounters::get(&counters.scope_refusals), 0);
    }

    // ── SI-7 observability: the coalescing-efficacy surface ──
    let r_counters = r.sensing_counters();
    // Both consumers' registrations reached the leader; the SECOND
    // JOINED the first's coalesced interest (local coalescing), and
    // the fresh resolution opened P as the one candidate branch.
    assert!(
        SensingCounters::get(&r_counters.interests_registered) >= 2,
        "both provider-free registrations counted at the leader",
    );
    assert!(
        SensingCounters::get(&r_counters.interests_coalesced) >= 1,
        "the second consumer JOINED the first's interest — a merge, not a fresh row",
    );
    assert!(
        SensingCounters::get(&r_counters.candidate_fanout_total) >= 1,
        "the fresh resolution opened at least the one announced provider",
    );
    let p_counters = p.sensing_counters();
    assert!(
        SensingCounters::get(&p_counters.attestations_emitted) >= 1,
        "P's origin emitter produced signed beats",
    );
    assert!(
        SensingCounters::get(&p_counters.provider_free_registrations) >= 1,
        "P admitted the leader's provider-free registration",
    );
    // ONE leader served the whole scope: no divergent resolution, so
    // the merge-miss stays zero — the coalesced ideal (§4.1).
    assert_eq!(
        SensingCounters::get(&p_counters.divergent_resolution_merge_miss),
        0,
        "a single leader is the merged case — zero residual divergence",
    );

    // ── Drain: consumers stop; the whole chain unwinds ──
    refresh_a.abort();
    refresh_b.abort();
    await_condition(Duration::from_secs(10), "leader drains", || {
        r.sensing_leader_interest_count() == Some(0)
    })
    .await;
    await_condition(Duration::from_secs(10), "P retires", || {
        p.sensing_live_streams() == 0
    })
    .await;

    a.shutdown().await.expect("shutdown A");
    b.shutdown().await.expect("shutdown B");
    r.shutdown().await.expect("shutdown R");
    p.shutdown().await.expect("shutdown P");
}

/// SI-7 coalescing-efficacy headline (plan §4.1): the
/// divergent-resolution MERGE-MISS. TWO leaders each resolve the
/// same provider-free interest to ONE provider P — the split-brain
/// residual §4.1 tolerates. P sees the same interest arrive from two
/// distinct upstreams and counts the miss, while a `Node`-targeted
/// direct registration to P (intended multi-surveillance, NOT a
/// miss) leaves the merge-miss counter untouched.
///
/// ```text
///   A1 ── R1 (leader) ─┐
///                       P (provider, owner identity)
///   A2 ── R2 (leader) ─┘
/// ```
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn divergent_leaders_at_one_provider_count_a_merge_miss() {
    let owner_kp = EntityKeypair::generate();
    let owner_entity = owner_kp.entity_id().clone();
    let owner = AudienceScopeCommitment::owner_root(&owner_entity);

    let mk = |kp: EntityKeypair, incarnation: Option<Incarnation>| async move {
        let mut cfg = base_config()
            .with_sensing_coalescing(true)
            .with_sensing_owner_root(owner);
        if let Some(incarnation) = incarnation {
            cfg = cfg.with_sensing_incarnation(incarnation);
        }
        Arc::new(MeshNode::new(kp, cfg).await.expect("MeshNode::new"))
    };
    let a1 = mk(EntityKeypair::generate(), None).await;
    let a2 = mk(EntityKeypair::generate(), None).await;
    let r1 = mk(EntityKeypair::generate(), None).await;
    let r2 = mk(EntityKeypair::generate(), None).await;
    let p = mk(owner_kp, Some(Incarnation::new(1))).await;
    p.register_readiness_evaluator(CapabilityId::new("print.document"), Arc::new(AlwaysReady))
        .expect("evaluator registers");

    connect_pair(&a1, &r1).await;
    connect_pair(&a2, &r2).await;
    connect_pair(&r1, &p).await;
    connect_pair(&r2, &p).await;
    for node in [&a1, &a2, &r1, &r2, &p] {
        node.start();
    }
    for node in [&a1, &a2, &r1, &r2] {
        node.announce_capabilities(CapabilitySet::new())
            .await
            .expect("announce");
    }
    p.announce_capabilities(CapabilitySet::new().add_tag("print.document"))
        .await
        .expect("announce P");

    let (r1_id, r2_id, p_id) = (r1.node_id(), r2.node_id(), p.node_id());
    await_condition(Duration::from_secs(5), "entity pins established", || {
        r1.peer_entity_id(p_id).is_some()
            && r2.peer_entity_id(p_id).is_some()
            && p.peer_entity_id(r1_id).is_some()
            && p.peer_entity_id(r2_id).is_some()
    })
    .await;

    // BOTH nodes assume the leader role — the split-brain condition
    // the metric measures (two islands each electing their own).
    assert!(r1.assume_sensing_leader(), "leader role installs at R1");
    assert!(r2.assume_sensing_leader(), "leader role installs at R2");
    let cap = CapabilityId::new("print.document");
    await_condition(Duration::from_secs(5), "both leaders authorize P", || {
        [&r1, &r2].iter().all(|r| {
            r.sensing_candidate_snapshot(&cap)
                .iter()
                .any(|candidate| candidate.node_id == p_id && candidate.authorized)
        })
    })
    .await;

    let spec = shared_spec(owner);
    let branch = ProviderInterestKey::new(spec.key(), p_id);

    // Each consumer registers its provider-free interest with its OWN
    // leader; both leaders resolve P and register upstream at P.
    let refresher = |consumer: Arc<MeshNode>, leader_id: u64| {
        let spec = spec.clone();
        tokio::spawn(async move {
            loop {
                let _ = consumer.register_capability_interest(
                    &spec,
                    leader_id,
                    Duration::from_millis(200),
                    TTL,
                );
                tokio::time::sleep(REFRESH).await;
            }
        })
    };
    let refresh_1 = refresher(a1.clone(), r1_id);
    let refresh_2 = refresher(a2.clone(), r2_id);

    // P's branch carries BOTH leaders as distinct upstreams — the
    // demand that failed to coalesce to one leader.
    await_condition(
        Duration::from_secs(10),
        "two distinct leaders registered at the provider",
        || {
            p.sensing_downstreams(&branch)
                .iter()
                .filter(|d| matches!(d, DownstreamId::Peer(_)))
                .count()
                >= 2
        },
    )
    .await;

    let p_counters = p.sensing_counters();
    await_condition(
        Duration::from_secs(5),
        "the divergent resolution is counted as a merge-miss",
        || SensingCounters::get(&p_counters.divergent_resolution_merge_miss) >= 1,
    )
    .await;
    assert!(
        SensingCounters::get(&p_counters.provider_free_registrations) >= 2,
        "both provider-free registrations counted as the merge-miss denominator",
    );

    refresh_1.abort();
    refresh_2.abort();
    a1.shutdown().await.expect("shutdown A1");
    a2.shutdown().await.expect("shutdown A2");
    r1.shutdown().await.expect("shutdown R1");
    r2.shutdown().await.expect("shutdown R2");
    p.shutdown().await.expect("shutdown P");
}

#[tokio::test]
async fn provider_free_ttl_half_refreshes_do_not_starve_leader_delivery() {
    // SI-4 re-review P1: `SensingRelay::register_downstream` reset
    // the existing delivery slot and warm-started on EVERY refresh —
    // under D > TTL/2 with ttl/2 refreshes the leader pushed
    // next_due forward forever and cleared pending live work, so a
    // provider-free consumer saw only provisional snapshots and a
    // healthy Ready degraded to permanent Unknown.
    //
    //   A (D = 1200 ms > TTL/2, refreshes every 750 ms) — R — P
    let owner_kp = EntityKeypair::generate();
    let owner_entity = owner_kp.entity_id().clone();
    let owner = AudienceScopeCommitment::owner_root(&owner_entity);

    let mk = |kp: EntityKeypair, incarnation: Option<Incarnation>| async move {
        let mut cfg = base_config()
            .with_sensing_coalescing(true)
            .with_sensing_owner_root(owner);
        if let Some(incarnation) = incarnation {
            cfg = cfg.with_sensing_incarnation(incarnation);
        }
        Arc::new(MeshNode::new(kp, cfg).await.expect("MeshNode::new"))
    };
    let a = mk(EntityKeypair::generate(), None).await;
    let r = mk(EntityKeypair::generate(), None).await;
    let p = mk(owner_kp, Some(Incarnation::new(1))).await;
    p.register_readiness_evaluator(CapabilityId::new("print.document"), Arc::new(AlwaysReady))
        .expect("evaluator registers");

    connect_pair(&a, &r).await;
    connect_pair(&r, &p).await;
    for node in [&a, &r, &p] {
        node.start();
    }
    for node in [&a, &r] {
        node.announce_capabilities(CapabilitySet::new())
            .await
            .expect("announce");
    }
    p.announce_capabilities(CapabilitySet::new().add_tag("print.document"))
        .await
        .expect("announce P");

    let (a_id, r_id, p_id) = (a.node_id(), r.node_id(), p.node_id());
    await_condition(Duration::from_secs(5), "entity pins established", || {
        r.peer_entity_id(a_id).is_some()
            && r.peer_entity_id(p_id).is_some()
            && p.peer_entity_id(r_id).is_some()
    })
    .await;
    a.test_pin_peer_entity(p_id, owner_entity.clone());

    assert!(r.assume_sensing_leader(), "leader role installs at R");
    let cap = CapabilityId::new("print.document");
    await_condition(Duration::from_secs(5), "R's snapshot authorizes P", || {
        r.sensing_candidate_snapshot(&cap)
            .iter()
            .any(|candidate| candidate.node_id == p_id && candidate.authorized)
    })
    .await;

    let spec = shared_spec(owner);
    let branch = ProviderInterestKey::new(spec.key(), p_id);
    // D strictly greater than TTL/2 — every refresh lands while the
    // previous delivery window is still open.
    let d = Duration::from_millis(1200);
    let refresh = {
        let a = a.clone();
        let spec = spec.clone();
        tokio::spawn(async move {
            loop {
                let _ = a.register_capability_interest(&spec, r_id, d, TTL);
                tokio::time::sleep(REFRESH).await;
            }
        })
    };

    await_condition(Duration::from_secs(10), "A projects Ready", || {
        a.sensing_projected(&branch) == ProjectedReadiness::Ready
    })
    .await;

    // Hold past the FULL starvation horizon: with the slot reset on
    // every refresh, A's last continuity-bearing delivery is the
    // first edge beat; its own upstream window (3 × 600 ms) carries
    // provisional warm-starts as bearing feeds for at most another
    // 1.8 s, and the consumer window (3 × 1200 ms) lapses at most
    // ~5.1 s after establishment — inside this 6 s hold, a healthy
    // Ready degrades to Unknown. Un-reset schedules keep live
    // deliveries flowing at A's own D and Ready holds throughout.
    let mut seqs = std::collections::HashSet::new();
    for poll in 0..20u32 {
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(
            a.sensing_projected(&branch),
            ProjectedReadiness::Ready,
            "healthy stream starved at poll {poll}",
        );
        if let Some(proof) = a.sensing_latest_attestation(&branch) {
            seqs.insert(proof.seq);
        }
    }
    assert!(
        seqs.len() >= 2,
        "live deliveries kept flowing at A's own D (distinct seqs: {})",
        seqs.len(),
    );

    refresh.abort();
    a.shutdown().await.expect("shutdown A");
    r.shutdown().await.expect("shutdown R");
    p.shutdown().await.expect("shutdown P");
}

#[tokio::test]
async fn watch_expiry_fully_reclaims_provider_free_observation_state() {
    // SI-4 re-review item 6: a provider-free branch has no
    // provider-keyed table row at the final consumer, so no later
    // table-expiry event cleans its observation state — before the
    // fix, watch expiry removed the expectation and consumer cells
    // but leaked latest/upstream/slots/provider epochs forever,
    // letting provider churn permanently consume
    // MAX_SENSING_OBSERVATIONS.
    //
    //   A (watch, D = 200 ms) — R (leader) — P (owner identity)
    let owner_kp = EntityKeypair::generate();
    let owner_entity = owner_kp.entity_id().clone();
    let owner = AudienceScopeCommitment::owner_root(&owner_entity);

    let mk = |kp: EntityKeypair, incarnation: Option<Incarnation>| async move {
        let mut cfg = base_config()
            .with_sensing_coalescing(true)
            .with_sensing_owner_root(owner);
        if let Some(incarnation) = incarnation {
            cfg = cfg.with_sensing_incarnation(incarnation);
        }
        Arc::new(MeshNode::new(kp, cfg).await.expect("MeshNode::new"))
    };
    let a = mk(EntityKeypair::generate(), None).await;
    let r = mk(EntityKeypair::generate(), None).await;
    let p = mk(owner_kp, Some(Incarnation::new(1))).await;
    p.register_readiness_evaluator(CapabilityId::new("print.document"), Arc::new(AlwaysReady))
        .expect("evaluator registers");

    connect_pair(&a, &r).await;
    connect_pair(&r, &p).await;
    for node in [&a, &r, &p] {
        node.start();
    }
    for node in [&a, &r] {
        node.announce_capabilities(CapabilitySet::new())
            .await
            .expect("announce");
    }
    p.announce_capabilities(CapabilitySet::new().add_tag("print.document"))
        .await
        .expect("announce P");

    let (a_id, r_id, p_id) = (a.node_id(), r.node_id(), p.node_id());
    await_condition(Duration::from_secs(5), "entity pins established", || {
        r.peer_entity_id(a_id).is_some()
            && r.peer_entity_id(p_id).is_some()
            && p.peer_entity_id(r_id).is_some()
    })
    .await;
    a.test_pin_peer_entity(p_id, owner_entity.clone());

    assert!(r.assume_sensing_leader(), "leader role installs at R");
    let cap = CapabilityId::new("print.document");
    await_condition(Duration::from_secs(5), "R's snapshot authorizes P", || {
        r.sensing_candidate_snapshot(&cap)
            .iter()
            .any(|candidate| candidate.node_id == p_id && candidate.authorized)
    })
    .await;

    let spec = shared_spec(owner);
    let branch = ProviderInterestKey::new(spec.key(), p_id);
    let refresher = |node: Arc<MeshNode>| {
        let spec = spec.clone();
        tokio::spawn(async move {
            loop {
                let _ =
                    node.register_capability_interest(&spec, r_id, Duration::from_millis(200), TTL);
                tokio::time::sleep(REFRESH).await;
            }
        })
    };

    // ── Materialize the full observation state at A ──
    let refresh_a = refresher(a.clone());
    await_condition(Duration::from_secs(10), "A materializes the branch", || {
        a.sensing_observation_count() == 1
            && a.sensing_provider_epoch_count() == 1
            && a.sensing_projected(&branch) == ProjectedReadiness::Ready
    })
    .await;
    let overlay = a.subscribe_sensing_overlay_changes();
    let generation_before = *overlay.borrow();

    // ── Expiry: the consumer stops refreshing; the watch lapses ──
    refresh_a.abort();
    await_condition(
        Duration::from_secs(10),
        "watch expiry drains ALL observation state",
        || {
            a.sensing_observation_count() == 0
                && a.sensing_provider_epoch_count() == 0
                && a.sensing_projected(&branch) == ProjectedReadiness::Unknown
        },
    )
    .await;
    assert!(
        *overlay.borrow() > generation_before,
        "a disappearing projection fires the overlay signal",
    );

    // ── Reuse: a fresh registration flows end-to-end again ──
    let refresh_a = refresher(a.clone());
    await_condition(
        Duration::from_secs(10),
        "re-registration flows again",
        || {
            a.sensing_observation_count() == 1
                && a.sensing_projected(&branch) == ProjectedReadiness::Ready
        },
    )
    .await;

    refresh_a.abort();
    a.shutdown().await.expect("shutdown A");
    r.shutdown().await.expect("shutdown R");
    p.shutdown().await.expect("shutdown P");
}

#[tokio::test]
async fn provider_refusal_partitions_the_leaders_real_consumer_rows() {
    // SI-4 re-review item 4: the mesh holds ONE aggregate Leader row
    // while the leader relay holds the real per-consumer cadences.
    // Before the fix a provider refusal reached only mesh Peer rows —
    // the leader never learned, so it could neither refuse its
    // sub-floor consumer, retain the compliant one, nor re-register
    // the surviving aggregate.
    //
    //   A (D = 10 ms  < floor 50 ms → refused, exact signed bytes)
    //   B (D = 100 ms ≥ floor        → retained, live proofs)
    //        └── R (leader) ── P (floor M = 50 ms, owner identity)
    let owner_kp = EntityKeypair::generate();
    let owner_entity = owner_kp.entity_id().clone();
    let owner = AudienceScopeCommitment::owner_root(&owner_entity);

    let mk = |kp: EntityKeypair, incarnation: Option<Incarnation>| async move {
        let mut cfg = base_config()
            .with_sensing_coalescing(true)
            .with_sensing_owner_root(owner);
        if let Some(incarnation) = incarnation {
            cfg = cfg.with_sensing_incarnation(incarnation);
        }
        Arc::new(MeshNode::new(kp, cfg).await.expect("MeshNode::new"))
    };
    let a = mk(EntityKeypair::generate(), None).await;
    let b = mk(EntityKeypair::generate(), None).await;
    let r = mk(EntityKeypair::generate(), None).await;
    let p = mk(owner_kp, Some(Incarnation::new(1))).await;
    p.register_readiness_evaluator(CapabilityId::new("print.document"), Arc::new(AlwaysReady))
        .expect("evaluator registers");

    connect_pair(&a, &r).await;
    connect_pair(&b, &r).await;
    connect_pair(&r, &p).await;
    for node in [&a, &b, &r, &p] {
        node.start();
    }
    for node in [&a, &b, &r] {
        node.announce_capabilities(CapabilitySet::new())
            .await
            .expect("announce");
    }
    p.announce_capabilities(CapabilitySet::new().add_tag("print.document"))
        .await
        .expect("announce P");

    let (a_id, b_id, r_id, p_id) = (a.node_id(), b.node_id(), r.node_id(), p.node_id());
    await_condition(Duration::from_secs(5), "entity pins established", || {
        r.peer_entity_id(a_id).is_some()
            && r.peer_entity_id(b_id).is_some()
            && r.peer_entity_id(p_id).is_some()
            && p.peer_entity_id(r_id).is_some()
    })
    .await;
    // Both consumers verify P's signatures (the SI-3 seam bound) —
    // A for the forwarded signed REFUSAL, B for the proofs.
    a.test_pin_peer_entity(p_id, owner_entity.clone());
    b.test_pin_peer_entity(p_id, owner_entity.clone());

    assert!(r.assume_sensing_leader(), "leader role installs at R");
    let cap = CapabilityId::new("print.document");
    await_condition(Duration::from_secs(5), "R's snapshot authorizes P", || {
        r.sensing_candidate_snapshot(&cap)
            .iter()
            .any(|candidate| candidate.node_id == p_id && candidate.authorized)
    })
    .await;

    let spec = shared_spec(owner);
    let branch = ProviderInterestKey::new(spec.key(), p_id);
    let refresher = |node: Arc<MeshNode>, interval: Duration| {
        let spec = spec.clone();
        tokio::spawn(async move {
            loop {
                let _ = node.register_capability_interest(&spec, r_id, interval, TTL);
                tokio::time::sleep(REFRESH).await;
            }
        })
    };
    // A demands 10 ms — below P's 50 ms attestation cadence floor.
    let refresh_a = refresher(a.clone(), Duration::from_millis(10));
    let refresh_b = refresher(b.clone(), Duration::from_millis(100));

    // ── A receives P's EXACT signed refusal through the leader ──
    await_condition(Duration::from_secs(10), "A holds the refusal", || {
        a.sensing_latest_refusal(&branch).is_some()
    })
    .await;
    let refusal = a.sensing_latest_refusal(&branch).expect("present");
    assert_eq!(refusal.origin, p_id, "origin-authored, forwarded verbatim");
    assert_eq!(
        refusal.status_reason,
        StatusReason::SamplingIntervalUnsupported,
    );
    assert_eq!(
        refusal.promised_cadence,
        Duration::from_millis(50),
        "the tagged floor M rides promised_cadence",
    );

    // ── B is retained: the surviving 100 ms aggregate re-registers
    //    and live proofs keep flowing ──
    await_condition(Duration::from_secs(10), "B projects Ready", || {
        b.sensing_projected(&branch) == ProjectedReadiness::Ready
    })
    .await;
    await_condition(Duration::from_secs(10), "one surviving stream at P", || {
        p.sensing_live_streams() == 1
    })
    .await;
    // Fresh beats past the refusal keep arriving for B.
    let seq_mark = b
        .sensing_latest_attestation(&branch)
        .expect("B holds proofs")
        .seq;
    await_condition(Duration::from_secs(10), "B's proofs advance", || {
        b.sensing_latest_attestation(&branch)
            .is_some_and(|proof| proof.seq > seq_mark)
    })
    .await;
    // A never earns a live projection: its cadence was refused and
    // the leader's cached floor refuses its refreshes locally.
    assert_ne!(a.sensing_projected(&branch), ProjectedReadiness::Ready);

    // Honest counters: a refusal is an authorization/policy outcome,
    // never protocol-invalid input.
    for node in [&a, &b, &r, &p] {
        let counters = node.sensing_counters();
        assert_eq!(SensingCounters::get(&counters.protocol_invalid), 0);
    }

    refresh_a.abort();
    refresh_b.abort();
    a.shutdown().await.expect("shutdown A");
    b.shutdown().await.expect("shutdown B");
    r.shutdown().await.expect("shutdown R");
    p.shutdown().await.expect("shutdown P");
}

#[tokio::test]
async fn leader_resolved_as_provider_serves_its_own_proofs() {
    // SI-4 re-review P0: the candidate snapshot permits the leader
    // node ITSELF to resolve as provider (R == P) — a Leader row on
    // a local-provider branch. The origin emitter must dispatch its
    // locally signed beats to the Leader destination (feed
    // `SensingLeader::on_attestation`, fan the resulting real
    // frames), exactly like Peer and Local; before the fix it
    // filtered `Leader => None` and, with no peer rows, signed
    // nothing anyone received.
    //
    //   A (D = 100 ms) ─┐
    //                   R (leader == provider, owner identity)
    //   B (D = 500 ms) ─┘
    let owner_kp = EntityKeypair::generate();
    let owner_entity = owner_kp.entity_id().clone();
    let owner = AudienceScopeCommitment::owner_root(&owner_entity);

    let mk = |kp: EntityKeypair, incarnation: Option<Incarnation>| async move {
        let mut cfg = base_config()
            .with_sensing_coalescing(true)
            .with_sensing_owner_root(owner);
        if let Some(incarnation) = incarnation {
            cfg = cfg.with_sensing_incarnation(incarnation);
        }
        Arc::new(MeshNode::new(kp, cfg).await.expect("MeshNode::new"))
    };
    // A also carries the origin role: the item-7 section below adds
    // a SELF-provider Ready cell next to the leader-delivered one.
    let a = mk(EntityKeypair::generate(), Some(Incarnation::new(1))).await;
    let b = mk(EntityKeypair::generate(), None).await;
    // R holds the owner identity AND the origin role: leader,
    // provider, and owner are one node (the v1 single-owner shape).
    let r = mk(owner_kp, Some(Incarnation::new(1))).await;
    r.register_readiness_evaluator(CapabilityId::new("print.document"), Arc::new(AlwaysReady))
        .expect("evaluator registers");
    a.register_readiness_evaluator(CapabilityId::new("print.document"), Arc::new(AlwaysReady))
        .expect("evaluator registers");

    connect_pair(&a, &r).await;
    connect_pair(&b, &r).await;
    for node in [&a, &b, &r] {
        node.start();
    }
    for node in [&a, &b] {
        node.announce_capabilities(CapabilitySet::new())
            .await
            .expect("announce");
    }
    r.announce_capabilities(CapabilitySet::new().add_tag("print.document"))
        .await
        .expect("announce R");

    let (a_id, b_id, r_id) = (a.node_id(), b.node_id(), r.node_id());
    // The origin R is ADJACENT to both consumers, so its entity pins
    // through the ordinary handshake — no seam-bound test pin.
    await_condition(Duration::from_secs(5), "entity pins established", || {
        r.peer_entity_id(a_id).is_some()
            && r.peer_entity_id(b_id).is_some()
            && a.peer_entity_id(r_id).is_some()
            && b.peer_entity_id(r_id).is_some()
    })
    .await;

    assert!(r.assume_sensing_leader(), "leader role installs at R");
    let cap = CapabilityId::new("print.document");
    await_condition(
        Duration::from_secs(5),
        "R's snapshot authorizes ITSELF",
        || {
            r.sensing_candidate_snapshot(&cap)
                .iter()
                .any(|candidate| candidate.node_id == r_id && candidate.authorized)
        },
    )
    .await;

    let spec = shared_spec(owner);
    let branch = ProviderInterestKey::new(spec.key(), r_id);
    let interest = spec.key();

    let refresher = |node: Arc<MeshNode>, interval: Duration| {
        let spec = spec.clone();
        tokio::spawn(async move {
            loop {
                let _ = node.register_capability_interest(&spec, r_id, interval, TTL);
                tokio::time::sleep(REFRESH).await;
            }
        })
    };
    let refresh_a = refresher(a.clone(), Duration::from_millis(100));
    let refresh_b = refresher(b.clone(), Duration::from_millis(500));

    // The leader coalesces both interests and resolves ITSELF.
    await_condition(Duration::from_secs(10), "leader coalesces", || {
        r.sensing_leader_interest_count() == Some(1)
    })
    .await;
    assert_eq!(
        r.sensing_leader_branches(&interest),
        Some(vec![r_id]),
        "the leader resolved itself as provider",
    );
    await_condition(Duration::from_secs(10), "Leader row at R", || {
        r.sensing_downstreams(&branch) == vec![DownstreamId::Leader]
    })
    .await;
    await_condition(Duration::from_secs(10), "one local stream at R", || {
        r.sensing_live_streams() == 1
    })
    .await;

    // ── THE WITNESS: R's locally signed proofs dispatch through the
    //    Leader destination and fan to BOTH consumers ──
    await_condition(Duration::from_secs(10), "A receives R's proof", || {
        a.sensing_latest_attestation(&branch)
            .is_some_and(|proof| proof.origin == r_id && proof.status == AttestedStatus::Ready)
    })
    .await;
    await_condition(Duration::from_secs(10), "B receives R's proof", || {
        b.sensing_latest_attestation(&branch)
            .is_some_and(|proof| proof.origin == r_id && proof.status == AttestedStatus::Ready)
    })
    .await;
    await_condition(Duration::from_secs(5), "A projects Ready", || {
        a.sensing_projected(&branch) == ProjectedReadiness::Ready
    })
    .await;
    await_condition(Duration::from_secs(5), "B projects Ready", || {
        b.sensing_projected(&branch) == ProjectedReadiness::Ready
    })
    .await;

    for node in [&a, &b, &r] {
        let counters = node.sensing_counters();
        assert_eq!(SensingCounters::get(&counters.protocol_invalid), 0);
        assert_eq!(SensingCounters::get(&counters.scope_refusals), 0);
    }

    // ── SI-4 re-review item 7: the resolved population FILTERS ──
    // A adds a SELF-provider Ready cell next to the leader-delivered
    // one: two materialized Ready branches under one digest.
    a.register_sensing_interest(&spec, a_id, Duration::from_millis(100), TTL)
        .expect("A self-registers");
    let self_branch = ProviderInterestKey::new(spec.key(), a_id);
    await_condition(Duration::from_secs(5), "A's own cell is Ready too", || {
        a.sensing_projected(&self_branch) == ProjectedReadiness::Ready
    })
    .await;
    let budget = ConsumerLatencyBudget::default();
    // Expected population [r_id]: A's OWN Ready sits outside the
    // resolved set and must contribute nowhere.
    assert_eq!(
        a.sensing_aggregate_view(&spec, &budget, Some(&[r_id])),
        AggregateView::Scalar {
            status: ProjectedReadiness::Ready,
            supporting: vec![r_id],
        },
        "a materialized provider outside the population must not support",
    );
    // Expected population naming only an UNmaterialized provider:
    // BOTH Ready cells are outside the set — nothing satisfies.
    let phantom = 0xD00D;
    assert_ne!(phantom, a_id);
    assert_ne!(phantom, r_id);
    assert_eq!(
        a.sensing_aggregate_view(&spec, &budget, Some(&[phantom])),
        AggregateView::Scalar {
            status: ProjectedReadiness::Unknown,
            supporting: vec![],
        },
        "stale Ready cells outside the population must not satisfy the aggregate",
    );

    // ── Drain: consumers stop; the self-provider chain unwinds ──
    refresh_a.abort();
    refresh_b.abort();
    await_condition(Duration::from_secs(10), "leader drains", || {
        r.sensing_leader_interest_count() == Some(0)
    })
    .await;
    await_condition(Duration::from_secs(10), "R's own stream retires", || {
        r.sensing_live_streams() == 0
    })
    .await;

    a.shutdown().await.expect("shutdown A");
    b.shutdown().await.expect("shutdown B");
    r.shutdown().await.expect("shutdown R");
}

#[tokio::test]
async fn distinct_signer_that_knows_the_digest_is_not_solicited() {
    // SI-4 re-review item 8: a digest expectation stores only "a
    // local consumer registered this digest" — before the fix, ANY
    // validly signed attestation matching the digest was treated as
    // solicited. The expectation now retains its audience, and the
    // verified signer's pinned entity must derive that owner root:
    // X — honestly pinned at A, validly signing its OWN beat for the
    // watched digest — is refused authorization (never stored, never
    // projected), while P's real proofs keep flowing.
    //
    //   A (watch) — R (leader) — P (owner identity)
    //   X (attacker adjacent to A, distinct identity)
    let owner_kp = EntityKeypair::generate();
    let owner_entity = owner_kp.entity_id().clone();
    let owner = AudienceScopeCommitment::owner_root(&owner_entity);

    let mk = |kp: EntityKeypair, incarnation: Option<Incarnation>| async move {
        let mut cfg = base_config()
            .with_sensing_coalescing(true)
            .with_sensing_owner_root(owner);
        if let Some(incarnation) = incarnation {
            cfg = cfg.with_sensing_incarnation(incarnation);
        }
        Arc::new(MeshNode::new(kp, cfg).await.expect("MeshNode::new"))
    };
    let a = mk(EntityKeypair::generate(), None).await;
    let r = mk(EntityKeypair::generate(), None).await;
    let p = mk(owner_kp, Some(Incarnation::new(1))).await;
    let x = mk(EntityKeypair::generate(), None).await;
    p.register_readiness_evaluator(CapabilityId::new("print.document"), Arc::new(AlwaysReady))
        .expect("evaluator registers");

    connect_pair(&a, &r).await;
    connect_pair(&r, &p).await;
    connect_pair(&x, &a).await;
    for node in [&a, &r, &p, &x] {
        node.start();
    }
    for node in [&a, &r, &x] {
        node.announce_capabilities(CapabilitySet::new())
            .await
            .expect("announce");
    }
    p.announce_capabilities(CapabilitySet::new().add_tag("print.document"))
        .await
        .expect("announce P");

    let (a_id, r_id, p_id, x_id) = (a.node_id(), r.node_id(), p.node_id(), x.node_id());
    await_condition(Duration::from_secs(5), "entity pins established", || {
        r.peer_entity_id(a_id).is_some()
            && r.peer_entity_id(p_id).is_some()
            && p.peer_entity_id(r_id).is_some()
            && a.peer_entity_id(x_id).is_some()
    })
    .await;
    a.test_pin_peer_entity(p_id, owner_entity.clone());

    assert!(r.assume_sensing_leader(), "leader role installs at R");
    let cap = CapabilityId::new("print.document");
    await_condition(Duration::from_secs(5), "R's snapshot authorizes P", || {
        r.sensing_candidate_snapshot(&cap)
            .iter()
            .any(|candidate| candidate.node_id == p_id && candidate.authorized)
    })
    .await;

    let spec = shared_spec(owner);
    let p_branch = ProviderInterestKey::new(spec.key(), p_id);
    let x_branch = ProviderInterestKey::new(spec.key(), x_id);
    let refresh_a = {
        let a = a.clone();
        let spec = spec.clone();
        tokio::spawn(async move {
            loop {
                let _ =
                    a.register_capability_interest(&spec, r_id, Duration::from_millis(200), TTL);
                tokio::time::sleep(REFRESH).await;
            }
        })
    };
    // The REAL provider-free path is live before the attack.
    await_condition(Duration::from_secs(10), "A projects P's proof", || {
        a.sensing_projected(&p_branch) == ProjectedReadiness::Ready
    })
    .await;

    // ── The attack: X validly signs its own Ready for the watched
    //    digest and pushes it straight at A ──
    let unsigned = UnsignedAttestation {
        interest_digest: spec.key().interest_digest,
        origin: x_id,
        origin_incarnation: Incarnation::new(1),
        capability_id: CapabilityId::new("print.document"),
        capability_generation: 1,
        status: AttestedStatus::Ready,
        status_reason: StatusReason::None,
        estimated_start: None,
        seq: 1,
        promised_cadence: Duration::from_millis(100),
        audience_scope: owner,
    };
    let signed = sign_attestation(x.entity_keypair(), unsigned).expect("sign");
    let bytes = encode_attestation(&signed).expect("encode");
    let a_addr = a.local_addr();
    let a_counters = a.sensing_counters();
    await_condition(
        Duration::from_secs(10),
        "the watch refuses the foreign signer",
        || {
            if SensingCounters::get(&a_counters.scope_refusals) == 0 {
                let x = x.clone();
                let bytes = bytes.clone();
                tokio::spawn(async move {
                    let _ = x
                        .send_subprotocol(a_addr, SUBPROTOCOL_READINESS_ATTESTATION, &bytes)
                        .await;
                });
                false
            } else {
                true
            }
        },
    )
    .await;
    assert!(
        a.sensing_latest_attestation(&x_branch).is_none(),
        "a refused signer's beat must never be stored",
    );
    assert_eq!(
        a.sensing_projected(&x_branch),
        ProjectedReadiness::Unknown,
        "a refused signer's beat must never project",
    );
    // Authorization refusal, not protocol-invalid input.
    assert_eq!(SensingCounters::get(&a_counters.protocol_invalid), 0);
    // The real path is unaffected.
    assert!(a.sensing_latest_attestation(&p_branch).is_some());

    refresh_a.abort();
    a.shutdown().await.expect("shutdown A");
    r.shutdown().await.expect("shutdown R");
    p.shutdown().await.expect("shutdown P");
    x.shutdown().await.expect("shutdown X");
}

#[tokio::test]
async fn provider_free_expectation_map_is_capped() {
    // SI-4 re-review item 9: `sensing_capability_interests` is
    // bounded by `max_interests_per_peer` — soft-state expiry bounds
    // lifetime, not cardinality inside a TTL window. New keys over
    // the cap are refused; existing-key refreshes stay admitted.
    let owner_kp = EntityKeypair::generate();
    let owner = AudienceScopeCommitment::owner_root(owner_kp.entity_id());
    let node = Arc::new(
        MeshNode::new(
            EntityKeypair::generate(),
            base_config()
                .with_sensing_coalescing(true)
                .with_sensing_owner_root(owner)
                .with_max_interests_per_peer(3),
        )
        .await
        .expect("MeshNode::new"),
    );
    let spec_n = |i: u64| {
        let media = format!("size-{i}");
        let mut spec = shared_spec(owner);
        spec.constraints = CanonicalConstraints::from_entries([("media", media.as_str())]).unwrap();
        spec
    };
    let leader = 0xBEEF;
    for i in 0..3 {
        node.register_capability_interest(&spec_n(i), leader, Duration::from_millis(100), TTL)
            .expect("under the cap");
    }
    // A NEW key at capacity is refused…
    assert!(
        matches!(
            node.register_capability_interest(&spec_n(3), leader, Duration::from_millis(100), TTL),
            Err(net::adapter::net::SensingRegistrationError::AtCapacity)
        ),
        "a new expectation over the cap must surface AtCapacity",
    );
    // …while an existing-key refresh stays admitted.
    node.register_capability_interest(&spec_n(0), leader, Duration::from_millis(100), TTL)
        .expect("refresh admitted at capacity");

    node.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn fold_withdrawal_reconciles_leader_demand() {
    // SI-6.1 (§4.7 membership dynamics, promoted by the SI-6
    // review): a capability-fold change must reconcile the leader's
    // resolved demand EVENT-DRIVEN — before the fix, a provider that
    // stopped declaring the capability kept its leader branch, mesh
    // Leader row, and origin stream alive until TTL.
    //
    //   A (provider-free, ONE long-ttl registration) — R — P
    let owner_kp = EntityKeypair::generate();
    let owner_entity = owner_kp.entity_id().clone();
    let owner = AudienceScopeCommitment::owner_root(&owner_entity);

    let mk = |kp: EntityKeypair, incarnation: Option<Incarnation>| async move {
        let mut cfg = base_config()
            .with_sensing_coalescing(true)
            .with_sensing_owner_root(owner)
            // RT-1 defers re-announcements by min_announce_interval
            // (default 10 s) — the membership CHANGE below must
            // flood inside the assertion window.
            .with_min_announce_interval(Duration::from_millis(200));
        if let Some(incarnation) = incarnation {
            cfg = cfg.with_sensing_incarnation(incarnation);
        }
        Arc::new(MeshNode::new(kp, cfg).await.expect("MeshNode::new"))
    };
    let a = mk(EntityKeypair::generate(), None).await;
    let r = mk(EntityKeypair::generate(), None).await;
    let p = mk(owner_kp, Some(Incarnation::new(1))).await;
    p.register_readiness_evaluator(CapabilityId::new("print.document"), Arc::new(AlwaysReady))
        .expect("evaluator registers");

    connect_pair(&a, &r).await;
    connect_pair(&r, &p).await;
    for node in [&a, &r, &p] {
        node.start();
    }
    for node in [&a, &r] {
        node.announce_capabilities(CapabilitySet::new())
            .await
            .expect("announce");
    }
    p.announce_capabilities(CapabilitySet::new().add_tag("print.document"))
        .await
        .expect("announce P");

    let (a_id, r_id, p_id) = (a.node_id(), r.node_id(), p.node_id());
    await_condition(Duration::from_secs(5), "entity pins established", || {
        r.peer_entity_id(a_id).is_some()
            && r.peer_entity_id(p_id).is_some()
            && p.peer_entity_id(r_id).is_some()
    })
    .await;
    a.test_pin_peer_entity(p_id, owner_entity.clone());

    assert!(r.assume_sensing_leader(), "leader role installs at R");
    let cap = CapabilityId::new("print.document");
    await_condition(Duration::from_secs(5), "R's snapshot authorizes P", || {
        r.sensing_candidate_snapshot(&cap)
            .iter()
            .any(|candidate| candidate.node_id == p_id && candidate.authorized)
    })
    .await;

    let spec = shared_spec(owner);
    let branch = ProviderInterestKey::new(spec.key(), p_id);
    let interest = spec.key();
    // ONE registration, ttl far beyond the assertion window: nothing
    // below can be soft-state expiry.
    await_condition(Duration::from_secs(10), "provider-free path live", || {
        let _ = a.register_capability_interest(&spec, r_id, Duration::from_millis(200), TTL * 6);
        r.sensing_leader_branches(&interest) == Some(vec![p_id])
            && p.sensing_live_streams() == 1
            && a.sensing_projected(&branch) == ProjectedReadiness::Ready
    })
    .await;

    // ── The membership change: P stops declaring the capability.
    //    (Announce in a retry loop: a bare-`start()` node DROPS an
    //    in-window announce — the RT-1 deferral flush needs
    //    `start` — so the retries guarantee one out-of-window
    //    broadcast actually floods the change.) ──
    let reconciled_at = std::time::Instant::now();
    await_condition(
        Duration::from_secs(5),
        "the fold change floods to the leader",
        || {
            let p = p.clone();
            tokio::spawn(async move {
                let _ = p.announce_capabilities(CapabilitySet::new()).await;
            });
            !r.sensing_candidate_snapshot(&cap)
                .iter()
                .any(|candidate| candidate.node_id == p_id)
        },
    )
    .await;

    // Event-driven teardown at the leader: the branch leaves the
    // resolved set, the mesh Leader row retires, and the upstream
    // deregister retires P's stream — far ahead of the 9 s ttl.
    await_condition(
        Duration::from_secs(5),
        "leader demand reconciles with the fold",
        || {
            r.sensing_leader_branches(&interest)
                .is_none_or(|branches| branches.is_empty())
        },
    )
    .await;
    await_condition(
        Duration::from_secs(5),
        "the withdrawn provider's stream retires",
        || p.sensing_live_streams() == 0,
    )
    .await;
    assert!(
        reconciled_at.elapsed() < Duration::from_secs(7),
        "reconciliation must be event-driven, never the ttl",
    );

    a.shutdown().await.expect("shutdown A");
    r.shutdown().await.expect("shutdown R");
    p.shutdown().await.expect("shutdown P");
}

/// SI-6.1 closure (review, second blocker): the fold-reconciliation
/// gate must have a TRAILING edge. Every announcement reconciles ALL
/// capability ids with live interests, so an UNRELATED announcement
/// stamps capability C's gate; under the plain leading-edge damper,
/// C's real membership change arriving inside the 100 ms window was
/// silently rejected — with no later announcement and no consumer
/// refresh, the leader's branch set stayed stale until soft-state
/// repair. Reviewer's witness, verbatim: consume C's leading edge
/// with an unrelated fold announcement; mutate C's eligible
/// population inside the gap; emit no later announcement and no
/// consumer refresh; verify the trailing reconciliation
/// replaces/retires branches after the gap.
///
/// Determinism note: the change must actually LAND in-window for the
/// witness to discriminate (a late landing takes the leading edge
/// and passes even without the fix), so the critical section polls
/// at 2 ms, and is run again if a busy machine took too long. Nodes
/// are bare-`start()` (no keep-alive re-announce loop) and the one
/// registration's ttl is 9 s — nothing re-drives reconciliation
/// inside the assertion window except the trailing edge itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn suppressed_in_window_fold_change_reconciles_at_the_window_boundary() {
    let owner_kp = EntityKeypair::generate();
    let owner_entity = owner_kp.entity_id().clone();
    let owner = AudienceScopeCommitment::owner_root(&owner_entity);

    let mk = |kp: EntityKeypair, incarnation: Option<Incarnation>| async move {
        let mut cfg = base_config()
            .with_sensing_coalescing(true)
            .with_sensing_owner_root(owner)
            // Both critical announcements are seconds past the
            // previous one — never deferred/dropped by RT-1.
            .with_min_announce_interval(Duration::from_millis(200));
        if let Some(incarnation) = incarnation {
            cfg = cfg.with_sensing_incarnation(incarnation);
        }
        Arc::new(MeshNode::new(kp, cfg).await.expect("MeshNode::new"))
    };
    let a = mk(EntityKeypair::generate(), None).await;
    let r = mk(EntityKeypair::generate(), None).await;
    let p = mk(owner_kp, Some(Incarnation::new(1))).await;
    p.register_readiness_evaluator(CapabilityId::new("print.document"), Arc::new(AlwaysReady))
        .expect("evaluator registers");

    connect_pair(&a, &r).await;
    connect_pair(&r, &p).await;
    for node in [&a, &r, &p] {
        node.start();
    }
    for node in [&a, &r] {
        node.announce_capabilities(CapabilitySet::new())
            .await
            .expect("announce");
    }
    p.announce_capabilities(CapabilitySet::new().add_tag("print.document"))
        .await
        .expect("announce P");

    let (a_id, r_id, p_id) = (a.node_id(), r.node_id(), p.node_id());
    await_condition(Duration::from_secs(5), "entity pins established", || {
        r.peer_entity_id(a_id).is_some()
            && r.peer_entity_id(p_id).is_some()
            && p.peer_entity_id(r_id).is_some()
    })
    .await;
    a.test_pin_peer_entity(p_id, owner_entity.clone());

    assert!(r.assume_sensing_leader(), "leader role installs at R");
    let cap = CapabilityId::new("print.document");
    await_condition(Duration::from_secs(5), "R's snapshot authorizes P", || {
        r.sensing_candidate_snapshot(&cap)
            .iter()
            .any(|candidate| candidate.node_id == p_id && candidate.authorized)
    })
    .await;

    let spec = shared_spec(owner);
    let branch = ProviderInterestKey::new(spec.key(), p_id);
    let interest = spec.key();
    let mut attempt = 0;
    let t_stamp = loop {
        attempt += 1;
        // ONE registration, ttl far beyond every assertion below.
        await_condition(Duration::from_secs(10), "provider-free path live", || {
            let _ =
                a.register_capability_interest(&spec, r_id, Duration::from_millis(200), TTL * 6);
            r.sensing_leader_branches(&interest) == Some(vec![p_id])
                && p.sensing_live_streams() == 1
                && a.sensing_projected(&branch) == ProjectedReadiness::Ready
        })
        .await;
        // Let any setup-driven gate window at R lapse, so the unrelated
        // announcement below is the LEADING edge of a fresh window.
        tokio::time::sleep(Duration::from_millis(250)).await;

        // ── [1] Consume C's leading edge with an UNRELATED fold
        //    announcement (A starts declaring an unrelated tag): the
        //    all-ids reconciliation scan stamps C's gate with zero
        //    sensing movement. ──
        let unrelated = CapabilityId::new(format!("unrelated.si61.{attempt}"));
        let t_stamp = std::time::Instant::now();
        a.announce_capabilities(CapabilitySet::new().add_tag(unrelated.as_str()))
            .await
            .expect("announce unrelated");
        while !r
            .sensing_candidate_snapshot(&unrelated)
            .iter()
            .any(|candidate| candidate.node_id == a_id)
        {
            assert!(
                t_stamp.elapsed() < Duration::from_secs(2),
                "harness: the unrelated announcement must reach R",
            );
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        assert_eq!(
            r.sensing_leader_branches(&interest),
            Some(vec![p_id]),
            "the unrelated announcement moves no sensing state",
        );

        // ── [2] C's REAL membership change, inside the stamped window:
        //    P stops declaring the capability. ──
        p.announce_capabilities(CapabilitySet::new())
            .await
            .expect("announce empty");
        while r
            .sensing_candidate_snapshot(&cap)
            .iter()
            .any(|candidate| candidate.node_id == p_id)
        {
            assert!(
                t_stamp.elapsed() < Duration::from_secs(2),
                "harness: the membership change must reach R",
            );
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        let landed = t_stamp.elapsed();
        if landed < Duration::from_millis(80) {
            break t_stamp;
        }
        // Too late: it took a leading edge of its own. Declare the capability
        // again and start over.
        assert!(
            attempt < 20,
            "harness precondition: the membership change must land inside the \
             capability's 100 ms gate window to exercise the trailing edge \
             (landed at {landed:?} — machine overloaded?)",
        );
        await_condition(Duration::from_secs(3), "the late change is applied", || {
            r.sensing_leader_branches(&interest)
                .is_none_or(|branches| branches.is_empty())
                && p.sensing_live_streams() == 0
        })
        .await;
        p.announce_capabilities(CapabilitySet::new().add_tag("print.document"))
            .await
            .expect("announce P again");
    };

    // ── [3] NO later announcement, NO consumer refresh: only the
    //    trailing edge can repair the suppressed change. ──
    await_condition(
        Duration::from_secs(3),
        "a fold change suppressed in-window reconciles at the window boundary (trailing edge)",
        || {
            r.sensing_leader_branches(&interest)
                .is_none_or(|branches| branches.is_empty())
        },
    )
    .await;
    await_condition(
        Duration::from_secs(3),
        "the withdrawn provider's stream retires off the trailing reconciliation",
        || p.sensing_live_streams() == 0,
    )
    .await;
    assert!(
        t_stamp.elapsed() < Duration::from_secs(7),
        "reconciliation must be event-driven, never the ttl",
    );

    a.shutdown().await.expect("shutdown A");
    r.shutdown().await.expect("shutdown R");
    p.shutdown().await.expect("shutdown P");
}

/// SENSE-05: a short-lived consumer cannot cut a longer-lived consumer's
/// shared leader demand short. A registers once with a 30 s ttl, B once
/// with a 1 s ttl; the leader's own (Leader) row keeps the latest expiry
/// among its consumers — A's — instead of being overwritten with B's.
#[tokio::test]
async fn a_short_lived_consumer_does_not_truncate_shared_leader_demand() {
    let owner_kp = EntityKeypair::generate();
    let owner = AudienceScopeCommitment::owner_root(owner_kp.entity_id());
    let mk = |kp: EntityKeypair, incarnation: Option<Incarnation>| async move {
        let mut cfg = base_config()
            .with_sensing_coalescing(true)
            .with_sensing_owner_root(owner);
        if let Some(incarnation) = incarnation {
            cfg = cfg.with_sensing_incarnation(incarnation);
        }
        Arc::new(MeshNode::new(kp, cfg).await.expect("MeshNode::new"))
    };
    let a = mk(EntityKeypair::generate(), None).await;
    let b = mk(EntityKeypair::generate(), None).await;
    // R is leader, provider and owner (the v1 single-owner shape).
    let r = mk(owner_kp, Some(Incarnation::new(1))).await;
    r.register_readiness_evaluator(CapabilityId::new("print.document"), Arc::new(AlwaysReady))
        .expect("evaluator registers");
    connect_pair(&a, &r).await;
    connect_pair(&b, &r).await;
    for node in [&a, &b, &r] {
        node.start();
    }
    for node in [&a, &b] {
        node.announce_capabilities(CapabilitySet::new())
            .await
            .expect("announce");
    }
    r.announce_capabilities(CapabilitySet::new().add_tag("print.document"))
        .await
        .expect("announce R");
    let (a_id, b_id, r_id) = (a.node_id(), b.node_id(), r.node_id());
    await_condition(Duration::from_secs(5), "entity pins established", || {
        r.peer_entity_id(a_id).is_some() && r.peer_entity_id(b_id).is_some()
    })
    .await;
    assert!(r.assume_sensing_leader(), "leader role installs at R");
    let cap = CapabilityId::new("print.document");
    await_condition(
        Duration::from_secs(5),
        "R's snapshot authorizes itself",
        || {
            r.sensing_candidate_snapshot(&cap)
                .iter()
                .any(|candidate| candidate.node_id == r_id && candidate.authorized)
        },
    )
    .await;

    let spec = shared_spec(owner);
    let branch = ProviderInterestKey::new(spec.key(), r_id);
    let interval = Duration::from_millis(500);
    a.register_capability_interest(&spec, r_id, interval, Duration::from_secs(30))
        .expect("A registers");
    await_condition(Duration::from_secs(10), "Leader row at R", || {
        r.sensing_downstreams(&branch) == vec![DownstreamId::Leader]
    })
    .await;
    b.register_capability_interest(&spec, r_id, interval, Duration::from_secs(1))
        .expect("B registers");
    // B's demand reached the leader (its own row in the leader's relay
    // table), so the intake that used to overwrite the Leader row ran.
    await_condition(Duration::from_secs(5), "B's interest reaches R", || {
        r.sensing_leader_branch_downstreams(&branch)
            .is_some_and(|rows| rows.contains(&DownstreamId::Peer(b_id)))
    })
    .await;
    // Past B's 1 s ttl.
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let leader_row = r
        .sensing_downstream_entry(&branch, DownstreamId::Leader)
        .expect("the Leader row survives B's expiry");
    assert!(
        leader_row.expires_at > std::time::Instant::now() + Duration::from_secs(20),
        "the Leader row carries A's expiry, not B's"
    );
    assert_eq!(r.sensing_downstreams(&branch), vec![DownstreamId::Leader]);

    a.shutdown().await.expect("shutdown A");
    b.shutdown().await.expect("shutdown B");
    r.shutdown().await.expect("shutdown R");
}
