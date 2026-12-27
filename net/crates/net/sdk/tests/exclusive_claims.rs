//! `Mesh::claim_island_exclusive` over real nodes: one holder at a time,
//! decided by the island's host or by the configured voters.
//!
//! The tests that wait for a lease to run out take 20 to 40 s.

#![cfg(feature = "net")]

use std::sync::Arc;
use std::time::{Duration, Instant};

use net::adapter::net::behavior::gang::{
    reserve_announcement, Ballot, Proposal, QuorumTransport, Vote,
};
use net::adapter::Adapter;
use net_sdk::capabilities::CapabilitySet;
use net_sdk::gang::{
    CapabilityFilter, CapabilityQuery, ClaimOutcome, ExclusiveClaimError, ExclusiveIsland,
    IslandRecord, LossReason, MatchCriteria, NumericFilter, SelectionPolicy, UnitSet,
    EXCLUSIVE_HOLD,
};
use net_sdk::mesh::{Mesh, MeshBuilder};
use net_sdk::Identity;

const PSK: [u8; 32] = [0x5c; 32];
const ISLAND: u64 = 0xE0;

/// What a loaded machine may add to a time that a test asserts.
const SLACK: Duration = Duration::from_secs(3);

fn identity(n: u8) -> Identity {
    Identity::from_seed([n; 32])
}

async fn node(n: u8, voters: &[u8]) -> Arc<Mesh> {
    let mesh = fresh_node("127.0.0.1:0", n, voters).await.unwrap();
    // A voter that has just started abstains for 30 s.
    mesh.inner().gang_replica().end_abstention();
    mesh
}

async fn fresh_node(bind: &str, n: u8, voters: &[u8]) -> net_sdk::error::Result<Arc<Mesh>> {
    MeshBuilder::new(bind, &PSK)
        .unwrap()
        .identity(identity(n))
        // A peer that restarts is let back in after three heartbeats.
        .heartbeat_ms(500)
        .island_voters(voters.iter().map(|&v| identity(v).node_id()))
        .build()
        .await
        .map(Arc::new)
}

/// Stop node `n` and start it again at the same address, as after a crash:
/// it has forgotten everything but its identity. `peers` get it back.
async fn restart(old: Arc<Mesh>, n: u8, voters: &[u8], peers: &[&Mesh]) -> Arc<Mesh> {
    let bind = old.inner().local_addr().to_string();
    old.inner().shutdown().await.expect("shut down");
    drop(old);
    // The port is free once the last task of the old node has ended.
    let deadline = Instant::now() + SOON;
    let new = loop {
        match fresh_node(&bind, n, voters).await {
            Ok(new) => break new,
            Err(e) => assert!(Instant::now() < deadline, "{e}"),
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    new.start().expect("start");
    for peer in peers {
        let addr = peer.inner().local_addr().to_string();
        new.ensure_attached_via(&addr, peer.inner().public_key(), peer.node_id())
            .await
            .expect("connected again");
    }
    new
}

async fn connect(a: &Mesh, b: &Mesh) {
    let addr = b.inner().local_addr().to_string();
    let (accepted, connected) = tokio::join!(b.accept(a.node_id()), async {
        tokio::time::sleep(Duration::from_millis(50)).await;
        a.connect(&addr, b.inner().public_key(), b.node_id()).await
    });
    accepted.expect("accept");
    connected.expect("connect");
}

fn criteria() -> MatchCriteria {
    MatchCriteria {
        capability: CapabilityQuery::Composite(CapabilityFilter {
            tags_all: vec!["gpu:h100".into()],
            ..Default::default()
        }),
        numeric: NumericFilter::default(),
        selection: SelectionPolicy::LowestId,
        prefer_capability: None,
    }
}

/// `nodes[0]` hosts the island. The first `hubs` nodes are connected to all
/// others. Returns once everybody sees the island.
async fn cluster(nodes: &[&Arc<Mesh>], hubs: usize) {
    for (i, a) in nodes.iter().take(hubs).enumerate() {
        for b in &nodes[i + 1..] {
            connect(b, a).await;
        }
    }
    for node in nodes {
        node.start().expect("start");
    }
    host_island(nodes[0]);
    let deadline = Instant::now() + Duration::from_secs(20);
    while nodes
        .iter()
        .any(|n| n.match_islands(&criteria()).is_empty())
    {
        assert!(Instant::now() < deadline, "everybody sees the island");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Publish the island, again and again, as a host does: a record lives for
/// 30 s.
fn host_island(host: &Arc<Mesh>) {
    let host = Arc::downgrade(host);
    tokio::spawn(async move {
        while let Some(host) = host.upgrade() {
            let gpu = CapabilitySet::new().add_tag("gpu:h100");
            let _ = host.announce_capabilities(gpu).await;
            let _ = host
                .publish_island_topology(IslandRecord {
                    id: ISLAND,
                    units: UnitSet::new(vec![0, 1]),
                    host: 0,
                    capabilities: vec![],
                    load: 0.1,
                    p50_latency_us: 800,
                })
                .await;
            drop(host);
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    });
}

async fn claim(mesh: &Mesh) -> Option<ExclusiveIsland> {
    mesh.claim_island_exclusive(&criteria())
        .await
        .expect("the voters answer")
}

/// Claim until it succeeds.
async fn claim_within(mesh: &Mesh, limit: Duration) -> ExclusiveIsland {
    let started = Instant::now();
    loop {
        if let Ok(Some(claim)) = mesh.claim_island_exclusive(&criteria()).await {
            return claim;
        }
        assert!(started.elapsed() < limit, "no claim within {limit:?}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn cut(a: &Mesh, b: &Mesh) {
    a.inner().block_peer(b.inner().local_addr());
    b.inner().block_peer(a.inner().local_addr());
}

fn heal(a: &Mesh, b: &Mesh) {
    a.inner().unblock_peer(&b.inner().local_addr());
    b.inner().unblock_peer(&a.inner().local_addr());
}

const SOON: Duration = Duration::from_secs(10);

/// The voters are the host alone, or three nodes: of two claimants at once
/// one wins, every time, and each winner's token is above the last one's.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn of_two_claimants_at_once_one_wins() {
    for voters in [&[][..], &[1, 2, 3][..]] {
        let (h, v, w) = (
            node(1, voters).await,
            node(2, voters).await,
            node(3, voters).await,
        );
        let (a, b) = (node(4, voters).await, node(5, voters).await);
        cluster(&[&h, &v, &w, &a, &b], 3).await;
        let mut token = 0;
        for _ in 0..10 {
            let started = Instant::now();
            let winner = loop {
                match tokio::join!(claim(&a), claim(&b)) {
                    (Some(_a), Some(_b)) => panic!("two holders"),
                    (Some(claim), None) | (None, Some(claim)) => break claim,
                    // The last release is still on its way.
                    (None, None) => assert!(started.elapsed() < SOON),
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            };
            assert_eq!(winner.island(), ISLAND);
            assert!(winner.fencing_token() > token);
            token = winner.fencing_token();
            // Neither gets it a second time.
            assert!(claim(&a).await.is_none() && claim(&b).await.is_none());
            winner.release().await.expect("held until now");
        }
    }
}

/// Released, dropped, or never handed over: the island is free at once,
/// long before the 30 s for which a voter would hold it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_island_given_back_is_free_at_once() {
    let (h, a, b) = (node(1, &[]).await, node(2, &[]).await, node(3, &[]).await);
    cluster(&[&h, &a, &b], 1).await;

    let held = claim(&a).await.expect("free");
    assert_eq!(held.run(async { 7 }).await, Ok(7));
    held.check().expect("still held after a job");
    let watch = held.watch();
    watch.check().expect("held");
    held.release().await.expect("held until now");
    assert_eq!(watch.check().unwrap_err().reason, LossReason::Released);
    assert_eq!(watch.lost().await.reason, LossReason::Released);
    // This node may also make an ordinary reservation next.
    let until = u64::MAX;
    assert_eq!(
        a.reserve_island(ISLAND, until).await.unwrap(),
        ClaimOutcome::Won
    );
    assert_eq!(a.release_island(ISLAND).await.unwrap(), ClaimOutcome::Won);

    let held = claim_within(&b, SOON).await;
    drop(held);
    let held = claim_within(&a, SOON).await;

    // A worker that is aborted in the middle of its job.
    let worker = tokio::spawn(async move { held.run(std::future::pending::<()>()).await });
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(claim(&b).await.is_none());
    worker.abort();
    claim_within(&b, SOON).await.release().await.unwrap();

    // A caller that gives up while the votes are under way.
    for wait in [0, 1, 2, 5] {
        let _ = tokio::time::timeout(
            Duration::from_millis(wait),
            a.claim_island_exclusive(&criteria()),
        )
        .await;
        claim_within(&b, SOON).await.release().await.unwrap();
        claim_within(&a, SOON).await.release().await.unwrap();
    }
}

/// An ordinary reservation that the voter has heard of counts as taken.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reservation_known_to_the_voter_is_respected() {
    let (h, a) = (node(1, &[]).await, node(2, &[]).await);
    cluster(&[&h, &a], 1).await;
    // Known to the host alone: it has said so to nobody.
    cut(&h, &a);
    assert_eq!(
        h.reserve_island(ISLAND, u64::MAX).await.unwrap(),
        ClaimOutcome::Won
    );
    heal(&h, &a);
    assert!(claim(&a).await.is_none());
    assert_eq!(h.release_island(ISLAND).await.unwrap(), ClaimOutcome::Won);
    claim_within(&a, SOON).await.release().await.unwrap();
}

/// Cut off from the voters, the holder stops within 20 s, and before
/// anybody else gets the island, which it does within 30 s and a bit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_holder_that_is_cut_off_stops_before_the_next_one_starts() {
    let (h, a, b) = (node(1, &[]).await, node(2, &[]).await, node(3, &[]).await);
    cluster(&[&h, &a, &b], 1).await;
    let held = claim(&a).await.expect("free");
    let token = held.fencing_token();
    cut(&h, &a);
    let started = Instant::now();

    let (stopped, next) = tokio::join!(
        async {
            let lost = held.run(std::future::pending::<()>()).await.unwrap_err();
            assert_eq!((lost.island, lost.reason), (ISLAND, LossReason::NoMajority));
            started.elapsed()
        },
        async {
            let next = claim_within(&b, Duration::from_secs(30) + SLACK).await;
            (started.elapsed(), next)
        }
    );
    assert!(
        stopped <= EXCLUSIVE_HOLD + SLACK,
        "stopped after {stopped:?}"
    );
    assert!(
        next.0 >= stopped + Duration::from_secs(5),
        "stopped after {stopped:?}, taken after {:?}",
        next.0
    );
    assert!(next.1.fencing_token() > token);

    // The loss stays, and says so again.
    heal(&h, &a);
    assert!(held.check().is_err());
    assert!(held.run(async { 7 }).await.is_err());
    assert!(held.release().await.is_err());
    next.1.check().expect("the late release does not touch it");
    assert!(claim(&a).await.is_none());
}

/// A holder whose node is gone without a release: the island is free
/// within 30 s.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_island_of_a_crashed_holder_is_free_within_30_s() {
    let (h, a, b) = (node(1, &[]).await, node(2, &[]).await, node(3, &[]).await);
    cluster(&[&h, &a, &b], 1).await;
    let held = claim(&a).await.expect("free");
    let started = Instant::now();
    // The socket is closed. The guard is kept, so nothing is released.
    a.inner().shutdown().await.unwrap();
    assert!(claim(&b).await.is_none());
    let _next = claim_within(&b, Duration::from_secs(30) + SLACK).await;
    assert!(started.elapsed() > EXCLUSIVE_HOLD);
    assert!(held.check().is_err());
}

/// An outage shorter than 20 s, over a renewal, does not end a claim, and
/// neither does one voter of three that is gone for good.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_short_outage_and_a_dead_voter_are_survived() {
    let voters = &[1, 2, 3];
    let (h, v, w) = (
        node(1, voters).await,
        node(2, voters).await,
        node(3, voters).await,
    );
    let (a, b) = (node(4, voters).await, node(5, voters).await);
    cluster(&[&h, &v, &w, &a, &b], 3).await;
    let held = claim(&a).await.expect("free");
    w.inner().shutdown().await.unwrap();
    let outage = async {
        tokio::time::sleep(Duration::from_secs(9)).await;
        cut(&h, &a);
        tokio::time::sleep(Duration::from_secs(5)).await;
        heal(&h, &a);
        // Past the end of the first hold, and of the voters' first lease.
        tokio::time::sleep(Duration::from_secs(20)).await;
        assert!(claim(&b).await.is_none());
    };
    held.run(outage).await.expect("held throughout");
    held.release().await.expect("held throughout");
    claim_within(&b, SOON).await.release().await.unwrap();
}

/// Without a majority nobody gets an island: the caller hears that it is
/// not known, and not that the island is taken.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn too_few_voters_give_no_island() {
    let voters = &[1, 2, 3];
    let (h, v, w) = (
        node(1, voters).await,
        node(2, voters).await,
        node(3, voters).await,
    );
    let a = node(4, voters).await;
    cluster(&[&h, &v, &w, &a], 3).await;
    cut(&v, &a);
    cut(&w, &a);
    match a.claim_island_exclusive(&criteria()).await {
        Err(ExclusiveClaimError::TooFewVoters {
            island: ISLAND,
            answered: 1,
            needed: 2,
        }) => {}
        other => panic!("{other:?}"),
    }
    // Nothing is left behind by the attempt.
    heal(&v, &a);
    claim_within(&a, SOON).await.release().await.unwrap();
}

/// A voter that has just started may have forgotten a holder, so it
/// answers nobody.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_voter_that_has_just_started_does_not_vote() {
    let h = MeshBuilder::new("127.0.0.1:0", &PSK)
        .unwrap()
        .build()
        .await
        .unwrap();
    let (h, a) = (Arc::new(h), node(2, &[]).await);
    cluster(&[&h, &a], 1).await;
    match a.claim_island_exclusive(&criteria()).await {
        Err(ExclusiveClaimError::TooFewVoters { answered: 0, .. }) => {}
        other => panic!("{other:?}"),
    }
}

/// Two claims of one node: the second one waits for the first.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_node_holds_an_island_once() {
    let h = node(1, &[]).await;
    cluster(&[&h], 0).await;
    let (one, two) = tokio::join!(claim(&h), claim(&h));
    assert_eq!(one.is_some() as u8 + two.is_some() as u8, 1);
    let held = one.or(two).unwrap();
    assert!(claim(&h).await.is_none());
    assert_eq!(
        h.reserve_island(ISLAND, u64::MAX).await.unwrap(),
        ClaimOutcome::Lost
    );
    held.release().await.unwrap();
    assert!(claim(&h).await.is_some());
}

/// One voter of three restarts while the island is held, and another node
/// keeps trying to get it. The claim goes on, the restarted voter takes part
/// in it again, and then the claim survives the loss of another voter. The
/// other node never wins.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restarted_voter_takes_part_again() {
    let voters = &[1, 2, 3];
    let (h, v) = (node(1, voters).await, node(2, voters).await);
    let w = node(3, voters).await;
    let (a, b) = (node(4, voters).await, node(5, voters).await);
    cluster(&[&h, &v, &w, &a, &b], 3).await;
    let held = claim(&a).await.expect("free");

    let rival = {
        let b = b.clone();
        tokio::spawn(async move {
            loop {
                if let Ok(Some(_)) = b.claim_island_exclusive(&criteria()).await {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
    };
    let restarts = async {
        let w = restart(w, 3, voters, &[&a, &b]).await;
        let votes = || w.inner().gang_replica().highest_witnessed(ISLAND);
        tokio::time::sleep(Duration::from_secs(2)).await;
        assert_eq!(votes(), 0, "it abstains");
        w.inner().gang_replica().end_abstention();
        // Until a renewal has reached it.
        tokio::time::sleep(Duration::from_secs(15)).await;

        v.inner().shutdown().await.unwrap();
        // Longer than the hold that the lost voter had a part in.
        tokio::time::sleep(EXCLUSIVE_HOLD + SLACK).await;
        w
    };
    let _w = held.run(restarts).await.expect("held throughout");
    assert!(!rival.is_finished(), "nobody else ever wins");
    held.release().await.expect("held throughout");
    tokio::time::timeout(SOON, rival)
        .await
        .expect("free again")
        .unwrap();
}

/// The host is the only voter and restarts. The claim ends, and nobody has
/// the island until the host has abstained for the real 30 s, which is
/// longer than any lease it can have forgotten.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restarted_host_votes_for_nobody_for_30_s() {
    let (h, a, b) = (node(1, &[]).await, node(2, &[]).await, node(3, &[]).await);
    cluster(&[&h, &a, &b], 1).await;
    let held = claim(&a).await.expect("free");
    let started = Instant::now();
    let (ended, taken) = tokio::join!(
        async {
            let lost = held.lost().await;
            assert_eq!(lost.reason, LossReason::NoMajority);
            started.elapsed()
        },
        async {
            let h = restart(h, 1, &[], &[&a, &b]).await;
            host_island(&h);
            let next = claim_within(&b, Duration::from_secs(60)).await;
            assert!(next.fencing_token() > held.fencing_token());
            (started.elapsed(), h)
        }
    );
    assert!(ended <= EXCLUSIVE_HOLD + SLACK, "ended after {ended:?}");
    assert!(
        taken.0 >= Duration::from_secs(30),
        "taken after {:?}",
        taken.0
    );
}

/// Nobody can end a claim through a voter that has restarted. Voters refuse a
/// term more than a day ahead of their clock. A peer keeps a restarted voter
/// just below that, so that a holder which went above what the voter reports
/// would be refused by all of them. The other two carry the claim.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_term_near_the_limit_does_not_end_a_claim() {
    let voters = &[1, 2, 3];
    let (h, v) = (node(1, voters).await, node(2, voters).await);
    let w = node(3, voters).await;
    let (a, b) = (node(4, voters).await, node(5, voters).await);
    cluster(&[&h, &v, &w, &a, &b], 3).await;
    let held = claim(&a).await.expect("free");
    let w = restart(w, 3, voters, &[&a, &b]).await;
    w.inner().gang_replica().end_abstention();

    let terms_at = |ahead: Duration| {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap();
        (now + ahead).as_micros() as u64 * 1024
    };
    let day = Duration::from_secs(24 * 60 * 60);
    let attack = async {
        let peer = b.inner();
        let mut acked = 0;
        loop {
            let epoch = terms_at(day - Duration::from_millis(20));
            let ballot = Ballot {
                island: ISLAND,
                epoch,
                holder: peer.node_id(),
                acquisition: epoch,
            };
            let until = terms_at(Duration::from_secs(60)) / 1024;
            let proposal = Proposal {
                ballot,
                authority: reserve_announcement(
                    peer.entity_keypair(),
                    peer.node_id(),
                    epoch - 1,
                    ISLAND,
                    until,
                )
                .unwrap(),
                proposer: peer.entity_keypair().entity_id().clone(),
            };
            let votes = peer
                .solicit(&[w.node_id()], &proposal, peer.reservation_fold())
                .await;
            acked += votes.iter().filter(|(_, vote)| *vote == Vote::Ack).count();
            peer.withdraw(&[w.node_id()], &ballot);
            tokio::time::sleep(Duration::from_millis(20)).await;
            if acked > 100 && held.check().is_err() {
                return;
            }
        }
    };
    // Over two renewals, and past the end of the first hold.
    let attacked = tokio::time::timeout(EXCLUSIVE_HOLD + SLACK, held.run(attack)).await;
    assert!(attacked.is_err(), "the claim ended: {attacked:?}");
    held.check().expect("two of three carry it");
    let reported = w.inner().gang_replica().highest_witnessed(ISLAND);
    assert!(
        reported > terms_at(day - 2 * SLACK),
        "the attack took place"
    );
    held.release().await.expect("held throughout");
}
