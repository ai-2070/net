//! The gang quorum over the live subprotocol (`0x1200`):
//! BUG_AUDIT_2026_11_14 GANG-10, `GANG_CLAIM_GUARD_PLAN.md` slice G7.
//!
//! Each replica is its own `MeshNode`, voting against its own fence and
//! its own reservation fold; a proposer's `GangClaimPipeline` reaches
//! them through its node, which is the `QuorumTransport`. Before this
//! slice the "replicas" were fences inside the proposer's own process,
//! so the quorum arbitrated nothing between nodes.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use net::adapter::net::behavior::fold::{
    CapabilityFilter, CapabilityFold, CapabilityMembership, CapabilityQuery, EnvelopeMeta,
    FoldKind, IslandRecord, IslandTopologyFold, NodeState, SignedAnnouncement, UnitSet,
};
use net::adapter::net::behavior::gang::{
    MatchCriteria, NumericFilter, QuorumTransport, ReplicaSet, SelectionPolicy,
};
use net::adapter::net::cortex::workflow::{
    acquire_step, Acquired, CapabilityRequirement, ClaimPipeline, ClaimResult, ClaimedStep,
    GangClaimContext, GangClaimPipeline, Reachability, WorkflowAdapter,
};
use net::adapter::net::redex::Redex;
use net::adapter::net::{EntityKeypair, MeshNode, MeshNodeConfig};

const PSK: [u8; 32] = [0x5a; 32];
const ISLAND: u64 = 0xA0;

async fn build_node() -> Arc<MeshNode> {
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let cfg = MeshNodeConfig::new(addr, PSK)
        .with_heartbeat_interval(Duration::from_millis(200))
        .with_session_timeout(Duration::from_secs(5))
        .with_handshake(3, Duration::from_secs(2));
    Arc::new(
        MeshNode::new(EntityKeypair::generate(), cfg)
            .await
            .expect("MeshNode::new"),
    )
}

/// Start every node, once its sessions are up (the receive loop must not
/// run during the handshakes).
fn start_all(nodes: &[&Arc<MeshNode>]) {
    for node in nodes {
        node.start();
    }
}

async fn connect_pair(a: &Arc<MeshNode>, b: &Arc<MeshNode>) {
    let a_id = a.node_id();
    let b_pub = *b.public_key();
    let b_addr = b.local_addr();
    let b_id = b.node_id();
    let b_clone = b.clone();
    let accept = tokio::spawn(async move { b_clone.accept(a_id).await });
    a.connect(b_addr, &b_pub, b_id).await.expect("connect");
    accept.await.expect("accept task").expect("accept");
}

/// Give `node`'s own folds a GPU host with one island, so its scheduler
/// matches `ISLAND`.
fn prime_gpu(node: &MeshNode) {
    let gpu = EntityKeypair::generate();
    let gn = gpu.entity_id().node_id();
    let membership = CapabilityMembership {
        class_hash: 0x67_70_75,
        tags: vec!["gpu:h100".into()],
        hardware: None,
        state: NodeState::Idle,
        region: None,
        price_quote: None,
        reflex_addr: None,
        noise_pubkey: None,
        rtc_bootstrap: None,
        rtc_addr: None,
        rtc_stun_addr: None,
        allowed_nodes: Vec::new(),
        allowed_subnets: Vec::new(),
        allowed_groups: Vec::new(),
        metadata: BTreeMap::new(),
        owner: None,
        incomplete: false,
    };
    node.capability_fold()
        .apply(
            SignedAnnouncement::sign(
                &gpu,
                CapabilityFold::KIND_ID,
                membership.class_hash,
                gn,
                1,
                EnvelopeMeta::default(),
                membership,
            )
            .unwrap(),
        )
        .unwrap();
    node.island_fold()
        .apply(
            SignedAnnouncement::sign(
                &gpu,
                IslandTopologyFold::KIND_ID,
                0,
                gn,
                1,
                EnvelopeMeta::default(),
                IslandRecord {
                    id: ISLAND,
                    units: UnitSet::new((0..8).collect()),
                    host: gn,
                    capabilities: vec!["model:a1".into()],
                    load: 0.2,
                    p50_latency_us: 1_000,
                },
            )
            .unwrap(),
        )
        .unwrap();
}

fn requirement() -> CapabilityRequirement {
    CapabilityRequirement {
        criteria: MatchCriteria {
            capability: CapabilityQuery::Composite(CapabilityFilter {
                tags_all: vec!["gpu:h100".into()],
                ..Default::default()
            }),
            numeric: NumericFilter {
                min_units: 8,
                ..Default::default()
            },
            selection: SelectionPolicy::LeastLoaded,
            prefer_capability: None,
        },
        reserve_ttl_us: 60_000_000,
    }
}

/// A pipeline proposing from `node` to `replicas` over the live
/// subprotocol. It borrows the node's folds and identity, so it lives no
/// longer than the node.
fn pipeline<'n>(node: &'n Arc<MeshNode>, replicas: &[u64]) -> GangClaimPipeline<'n> {
    let quorum: Arc<dyn QuorumTransport> = node.clone();
    GangClaimPipeline::with_quorum(
        GangClaimContext {
            capability: node.capability_fold(),
            topology: node.island_fold(),
            reservations: node.reservation_fold(),
            keypair: node.entity_keypair(),
            node_id: node.node_id(),
        },
        ReplicaSet::new(replicas.iter().copied()),
        Reachability::new(replicas.to_vec()),
        quorum,
        42,
        1,
    )
}

/// Three nodes, the proposer one of the replicas: a claim commits with
/// real votes from the other two, renews through them, and a release
/// withdraws the ballot so a different node is accepted at once.
#[tokio::test]
async fn a_claim_commits_renews_and_releases_through_real_votes() {
    let (a, b, c) = (build_node().await, build_node().await, build_node().await);
    connect_pair(&a, &b).await;
    connect_pair(&a, &c).await;
    connect_pair(&b, &c).await;
    start_all(&[&a, &b, &c]);
    for node in [&a, &b, &c] {
        node.gang_replica().end_abstention();
        prime_gpu(node);
    }
    let replicas = [a.node_id(), b.node_id(), c.node_id()];

    let mut owner = pipeline(&a, &replicas);
    let claim = match owner.claim(&requirement()).await.unwrap() {
        ClaimResult::Active(claim) => claim,
        ClaimResult::Rejected => panic!("three live replicas must commit the claim"),
    };
    for remote in [&b, &c] {
        assert_eq!(
            remote.gang_replica().highest_witnessed(ISLAND),
            claim.acquisition(),
            "the remote replica voted on the commit"
        );
    }
    assert!(
        owner.renew(&claim).await.unwrap(),
        "the owner renews through the replicas"
    );

    owner.release(&claim).unwrap();
    // The withdraw is fire-and-forget, so retry the next claim until it
    // lands, well inside the 30 s lease the replicas would otherwise
    // hold: committing before the lease is over proves the withdraw
    // reached them.
    let mut next = pipeline(&b, &replicas);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        if let ClaimResult::Active(_) = next.claim(&requirement()).await.unwrap() {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "a released island is open to another node long before its lease ends"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The gang plan's brutal test #3 over the live subprotocol. Five nodes:
/// three replicas, two proposers. A real partition (packets blocked both
/// ways) leaves proposer Q reaching only one replica. Both propose at
/// once: at most one ever commits. After the partition heals, Q is still
/// refused while P's lease is live.
#[tokio::test]
async fn split_replicas_let_at_most_one_proposer_commit() {
    let replicas_nodes = [build_node().await, build_node().await, build_node().await];
    let (p, q) = (build_node().await, build_node().await);
    for r in &replicas_nodes {
        connect_pair(&p, r).await;
        connect_pair(&q, r).await;
    }
    start_all(&[
        &replicas_nodes[0],
        &replicas_nodes[1],
        &replicas_nodes[2],
        &p,
        &q,
    ]);
    for r in &replicas_nodes {
        r.gang_replica().end_abstention();
    }
    for proposer in [&p, &q] {
        proposer.gang_replica().end_abstention();
        prime_gpu(proposer);
    }
    let replicas: Vec<u64> = replicas_nodes.iter().map(|r| r.node_id()).collect();

    // Q is cut off from the first two replicas.
    for r in &replicas_nodes[..2] {
        q.block_peer(r.local_addr());
        r.block_peer(q.local_addr());
    }

    let mut p_pipeline = pipeline(&p, &replicas);
    let mut q_pipeline = pipeline(&q, &replicas);
    let req = requirement();
    let (p_result, q_result) = tokio::join!(p_pipeline.claim(&req), q_pipeline.claim(&req));
    let p_won = matches!(p_result.unwrap(), ClaimResult::Active(_));
    let q_won = matches!(q_result.unwrap(), ClaimResult::Active(_));
    assert!(
        !(p_won && q_won),
        "two proposers must never both commit one island"
    );
    assert!(p_won, "the majority side commits");

    for r in &replicas_nodes[..2] {
        q.unblock_peer(&r.local_addr());
        r.unblock_peer(&q.local_addr());
    }
    assert!(
        matches!(
            q_pipeline.claim(&requirement()).await.unwrap(),
            ClaimResult::Rejected
        ),
        "after the heal the replicas still refuse a second owner inside P's lease"
    );
}

/// A freshly started replica abstains for one lease: it answers no vote,
/// so a claim that needs it cannot commit. Once the abstention ends, the
/// same claim commits.
#[tokio::test]
async fn freshly_started_replicas_abstain() {
    let (a, b, c) = (build_node().await, build_node().await, build_node().await);
    connect_pair(&a, &b).await;
    connect_pair(&a, &c).await;
    start_all(&[&a, &b, &c]);
    prime_gpu(&a);
    let replicas = [a.node_id(), b.node_id(), c.node_id()];

    let mut owner = pipeline(&a, &replicas);
    assert!(
        matches!(
            owner.claim(&requirement()).await.unwrap(),
            ClaimResult::Rejected
        ),
        "replicas inside their restart abstention give no quorum"
    );
    for node in [&a, &b, &c] {
        node.gang_replica().end_abstention();
    }
    assert!(matches!(
        owner.claim(&requirement()).await.unwrap(),
        ClaimResult::Active(_)
    ));
}

/// Replicas that do not serve the gang quorum (a node built before it)
/// answer nothing, so the claim fails closed instead of committing on
/// the proposer's word alone.
#[tokio::test]
async fn replicas_without_the_quorum_subprotocol_fail_closed() {
    let (a, b, c) = (build_node().await, build_node().await, build_node().await);
    connect_pair(&a, &b).await;
    connect_pair(&a, &c).await;
    start_all(&[&a, &b, &c]);
    prime_gpu(&a);
    a.gang_replica().end_abstention();
    for older in [&b, &c] {
        older.gang_replica().end_abstention();
        older.gang_replica().set_enabled(false);
    }
    let replicas = [a.node_id(), b.node_id(), c.node_id()];

    let mut owner = pipeline(&a, &replicas);
    assert!(
        matches!(
            owner.claim(&requirement()).await.unwrap(),
            ClaimResult::Rejected
        ),
        "one vote of three is no quorum"
    );
}

/// An outage around the time of a renewal does not stop a workflow step.
/// When the replicas stay away, the step stops before another node can have
/// the island.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_step_survives_an_outage_and_stops_before_its_successor_starts() {
    let (a, b, c) = (build_node().await, build_node().await, build_node().await);
    connect_pair(&a, &b).await;
    connect_pair(&a, &c).await;
    connect_pair(&b, &c).await;
    start_all(&[&a, &b, &c]);
    for node in [&a, &b, &c] {
        node.gang_replica().end_abstention();
        prime_gpu(node);
    }
    let replicas = [a.node_id(), b.node_id(), c.node_id()];
    let cut = || {
        for replica in [&b, &c] {
            a.block_peer(replica.local_addr());
            replica.block_peer(a.local_addr());
        }
    };
    let heal = || {
        for replica in [&b, &c] {
            a.unblock_peer(&replica.local_addr());
            replica.unblock_peer(&a.local_addr());
        }
    };
    let redex = Redex::new();
    let wf = WorkflowAdapter::open(&redex, 0x0F10_0A47).await.unwrap();
    let seq = wf.submit(1).unwrap();
    wf.wait_for_seq(seq).await.unwrap();

    let mut owner = pipeline(&a, &replicas);
    let mut rival = pipeline(&b, &replicas);
    let started = tokio::time::Instant::now();
    let mut guard = match acquire_step(&wf, &mut owner, 1, &requirement())
        .await
        .unwrap()
    {
        Acquired::Running(guard) => guard,
        other => panic!("{other:?}"),
    };
    // The renewal is due after 10 s.
    let outage = async {
        tokio::time::sleep(Duration::from_secs(9)).await;
        cut();
        tokio::time::sleep(Duration::from_secs(4)).await;
        heal();
        tokio::time::sleep(Duration::from_secs(9)).await;
    };
    assert_eq!(
        guard.run(outage).await.unwrap(),
        ClaimedStep::Completed(()),
        "held after {:?}",
        started.elapsed()
    );
    assert!(guard.is_held());

    cut();
    let cut_at = tokio::time::Instant::now();
    let outcome = guard.run(std::future::pending::<()>()).await.unwrap();
    assert_eq!(outcome, ClaimedStep::Lost);
    let stopped = cut_at.elapsed();
    assert!(
        stopped < Duration::from_secs(21),
        "stopped after {stopped:?}"
    );
    assert!(
        matches!(
            rival.claim(&requirement()).await.unwrap(),
            ClaimResult::Rejected
        ),
        "the replicas still hold the island for the owner"
    );
}
