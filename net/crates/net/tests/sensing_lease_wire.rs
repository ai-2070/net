//! OLB-0 §4.3 external witnesses: the node-global sensing-interest lease
//! actually drives REMOTE registration state over the wire.
//!
//! `sensing_lease.rs` proves the single-node registry/refcount behavior;
//! these are the two-node proofs Kyra's checkpoint requires — that a lease
//! acquisition installs a row at the provider, a stricter acquisition
//! tightens the provider-side cadence, the strictest release relaxes it, and
//! a last release deregisters the provider-side row promptly (not merely by
//! the ~ttl soft-state sweep).
//!
//! Topology mirrors `sensing_dispatch`: A is consumer + owner root; B is the
//! exact provider, configured to accept A's owner root. Delivery is loopback
//! with generous buffers and no chaos injection, so a single send arrives;
//! assertions poll with a timeout for scheduling. The lease does not run a
//! ttl/2 refresh loop in this slice, so each transition is a single send —
//! the tighten/relax sends are spaced past the upstream damper's min-gap.
//!
//! The second half loses single frames, straight between consumer and provider
//! and through a relay, and measures how long the consumer goes without.
//!
//! Run: `cargo test --features "net fixtures" --test sensing_lease_wire`

#![cfg(all(feature = "net", feature = "fixtures"))]

mod common;
use common::*;

use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use net::adapter::net::behavior::capability::CapabilitySet;
use net::adapter::net::behavior::sensing::{
    decode_attestations, decode_interest_frame, AudienceScopeCommitment, CanonicalConstraints,
    CapabilityId, DisclosureClass, DownstreamId, EvaluationRequest, Incarnation, InterestSpec,
    ProjectedReadiness, ProviderInterestKey, ProviderSelector, ReadinessEvaluation,
    ReadinessEvaluator, ResultMode, SensingInterestFrame, SensingLeaseTicket, WorkLatencyEnvelope,
    SUBPROTOCOL_READINESS_ATTESTATION, SUBPROTOCOL_SENSING_INTEREST,
};
use net::adapter::net::{EntityKeypair, MeshNode, MeshNodeConfig, PeerAddr, SocketBufferConfig};
use net::adapter::Adapter;
use tokio::net::UdpSocket;

const D: Duration = Duration::from_millis(200);
const STRICT: Duration = Duration::from_millis(50);
/// Comfortably past the upstream damper min-gap (100 ms) so a spaced
/// re-register is not leading-edge suppressed.
const PAST_MIN_GAP: Duration = Duration::from_millis(180);
const POLL: Duration = Duration::from_secs(3);

fn base_config() -> MeshNodeConfig {
    let addr = "127.0.0.1:0".parse().unwrap();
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

async fn build_with_keypair(keypair: EntityKeypair, cfg: MeshNodeConfig) -> Arc<MeshNode> {
    Arc::new(MeshNode::new(keypair, cfg).await.expect("MeshNode::new"))
}

async fn bring_up(a: &Arc<MeshNode>, b: &Arc<MeshNode>) {
    connect_pair(a, b).await;
    a.start();
    b.start();
    a.announce_capabilities(CapabilitySet::new())
        .await
        .expect("A announce");
    b.announce_capabilities(CapabilitySet::new())
        .await
        .expect("B announce");
    let a_id = a.node_id();
    let b_id = b.node_id();
    await_condition(Duration::from_secs(5), "entity pins established", || {
        a.peer_entity_id(b_id).is_some() && b.peer_entity_id(a_id).is_some()
    })
    .await;
}

fn spec_for(owner: AudienceScopeCommitment, provider: u64) -> InterestSpec {
    InterestSpec {
        capability_id: CapabilityId::new("gpu.infer"),
        constraints: CanonicalConstraints::from_entries([("model", "llama-70b")]).unwrap(),
        work_latency: WorkLatencyEnvelope::start_within(Duration::from_secs(2)),
        providers: ProviderSelector::Node(provider),
        result_mode: ResultMode::Any,
        disclosure_class: DisclosureClass::Owner,
        audience: owner,
    }
}

/// The provider-side registered cadence for A's interest, if the row exists.
fn peer_interval(b: &Arc<MeshNode>, key: &ProviderInterestKey, a_id: u64) -> Option<Duration> {
    b.sensing_downstream_entry(key, DownstreamId::Peer(a_id))
        .map(|row| row.requested_sample_interval)
}

/// A lease acquisition installs a provider-side row; a stricter acquisition
/// tightens the provider's cadence; the strictest release relaxes it.
#[tokio::test]
async fn lease_tighten_and_relax_reach_the_provider() {
    let a_kp = EntityKeypair::generate();
    let owner = AudienceScopeCommitment::owner_root(a_kp.entity_id());
    let a = build_with_keypair(a_kp, base_config().with_sensing_coalescing(true)).await;
    let b = build_with_keypair(
        EntityKeypair::generate(),
        base_config()
            .with_sensing_coalescing(true)
            .with_sensing_owner_root(owner),
    )
    .await;
    bring_up(&a, &b).await;

    let a_id = a.node_id();
    let b_id = b.node_id();
    let spec = spec_for(owner, b_id);
    let key = ProviderInterestKey::new(spec.key(), b_id);

    // Loose lease → the provider gains the row at the loose cadence.
    let loose = a
        .acquire_sensing_interest_lease(&spec, b_id, D)
        .expect("loose acquire registers");
    assert!(
        poll_until(POLL, || peer_interval(&b, &key, a_id) == Some(D)).await,
        "provider never saw the loose registration at {D:?}"
    );

    // A stricter holder joins (spaced past the damper min-gap) → the provider
    // tightens to the new minimum.
    tokio::time::sleep(PAST_MIN_GAP).await;
    let strict = a
        .acquire_sensing_interest_lease(&spec, b_id, STRICT)
        .expect("strict acquire re-registers tighter");
    assert!(
        poll_until(POLL, || peer_interval(&b, &key, a_id) == Some(STRICT)).await,
        "provider never tightened to {STRICT:?}"
    );

    // The strictest holder releases (spaced past the min-gap) → the provider
    // relaxes back to the surviving loose cadence.
    tokio::time::sleep(PAST_MIN_GAP).await;
    a.try_release_sensing_interest_lease(strict)
        .expect("the release must not be refused");
    assert!(
        poll_until(POLL, || peer_interval(&b, &key, a_id) == Some(D)).await,
        "provider never relaxed back to {D:?}"
    );

    a.try_release_sensing_interest_lease(loose)
        .expect("the release must not be refused");
    a.shutdown().await.expect("shutdown A");
    b.shutdown().await.expect("shutdown B");
}

/// The last release deregisters the provider-side row PROMPTLY over the wire
/// — well inside the ~ttl soft-state sweep window, so a fast disappearance
/// proves the explicit `Deregister` frame was delivered.
#[tokio::test]
async fn last_release_deregisters_the_provider_row() {
    let a_kp = EntityKeypair::generate();
    let owner = AudienceScopeCommitment::owner_root(a_kp.entity_id());
    let a = build_with_keypair(a_kp, base_config().with_sensing_coalescing(true)).await;
    let b = build_with_keypair(
        EntityKeypair::generate(),
        base_config()
            .with_sensing_coalescing(true)
            .with_sensing_owner_root(owner),
    )
    .await;
    bring_up(&a, &b).await;

    let a_id = a.node_id();
    let b_id = b.node_id();
    let spec = spec_for(owner, b_id);
    let key = ProviderInterestKey::new(spec.key(), b_id);

    let ticket = a
        .acquire_sensing_interest_lease(&spec, b_id, D)
        .expect("acquire registers");
    assert!(
        poll_until(POLL, || peer_interval(&b, &key, a_id).is_some()).await,
        "provider never gained the row"
    );

    a.try_release_sensing_interest_lease(ticket)
        .expect("the release must not be refused");
    assert!(
        poll_until(POLL, || peer_interval(&b, &key, a_id).is_none()).await,
        "provider row was not deregistered promptly (would only expire by sweep)"
    );

    a.shutdown().await.expect("shutdown A");
    b.shutdown().await.expect("shutdown B");
}

/// Forward datagrams both ways between whoever sends here and `to`, each after
/// `delay`. Returns where to send.
async fn slow_link(to: SocketAddr, delay: Duration) -> SocketAddr {
    let near = Arc::new(UdpSocket::bind("127.0.0.1:0").await.expect("bind"));
    let far = Arc::new(UdpSocket::bind("127.0.0.1:0").await.expect("bind"));
    let address = near.local_addr().expect("address");
    let sender = Arc::new(parking_lot::Mutex::new(None));
    for (from, out, back) in [(near.clone(), far.clone(), false), (far, near, true)] {
        let sender = Arc::clone(&sender);
        tokio::spawn(async move {
            let mut buffer = vec![0u8; 65_536];
            loop {
                // An unreachable port reads as an error on Windows.
                let Ok((size, source)) = from.recv_from(&mut buffer).await else {
                    continue;
                };
                if !back {
                    *sender.lock() = Some(source);
                }
                let (packet, out) = (buffer[..size].to_vec(), Arc::clone(&out));
                let target = if back { *sender.lock() } else { Some(to) };
                tokio::spawn(async move {
                    tokio::time::sleep(delay).await;
                    if let Some(target) = target {
                        let _ = out.send_to(&packet, target).await;
                    }
                });
            }
        });
    }
    address
}

/// What the loss tests ask for: an update every second.
const SAMPLE: Duration = Duration::from_secs(2);
/// More updates than fit one signature, so a new announcement takes two frames.
const STREAMS: usize = 20;
/// A repaired loss. On loopback the round trip is far below a millisecond, so
/// this is the least gap between two registrations plus scheduling. The next
/// scheduled update comes after a second.
const REPAIRED: Duration = Duration::from_millis(600);

struct AlwaysReady;

impl ReadinessEvaluator for AlwaysReady {
    fn evaluate(&self, _request: &EvaluationRequest<'_>) -> ReadinessEvaluation {
        ReadinessEvaluation::Ready {
            estimated_start: Some(Duration::from_millis(1)),
        }
    }
}

/// Consumers that hold their own leases on one provider, straight or behind a
/// relay.
struct Cell {
    fleet: AudienceScopeCommitment,
    consumers: Vec<Arc<MeshNode>>,
    relay: Option<Arc<MeshNode>>,
    provider: Arc<MeshNode>,
    tickets: Vec<(usize, SensingLeaseTicket)>,
}

impl Cell {
    async fn stand_up(consumers: usize, relayed: bool) -> Self {
        Self::stand_up_with(consumers, relayed, Duration::from_secs(30)).await
    }

    /// [`Self::stand_up`] with an explicit lifetime of a registration.
    async fn stand_up_with(consumers: usize, relayed: bool, ttl: Duration) -> Self {
        let fleet = AudienceScopeCommitment::owner_root(EntityKeypair::generate().entity_id());
        let node = |incarnation: Option<Incarnation>| {
            let mut cfg = base_config()
                .with_sensing_coalescing(true)
                .with_sensing_owner_root(fleet)
                .with_sensing_interest_ttl(ttl);
            if let Some(incarnation) = incarnation {
                cfg = cfg.with_sensing_incarnation(incarnation);
            }
            build_with_keypair(EntityKeypair::generate(), cfg)
        };
        let provider = node(Some(Incarnation::new(1))).await;
        let relay = if relayed {
            Some(node(None).await)
        } else {
            None
        };
        let mut holders = Vec::new();
        for _ in 0..consumers {
            holders.push(node(None).await);
        }
        let hop = relay.as_ref().unwrap_or(&provider);
        for consumer in &holders {
            connect_pair(consumer, hop).await;
        }
        if let Some(relay) = &relay {
            connect_pair(relay, &provider).await;
        }
        let nodes: Vec<_> = holders.iter().chain(&relay).chain([&provider]).collect();
        for node in &nodes {
            node.start();
        }
        for node in &nodes {
            let announced = node.announce_capabilities(CapabilitySet::new());
            announced.await.expect("announce");
        }
        await_condition(Duration::from_secs(5), "pins and round trips", || {
            let sees = |a: &Arc<MeshNode>, b: &Arc<MeshNode>| {
                a.peer_entity_id(b.node_id()).is_some()
                    && a.direct_round_trip(b.node_id()).is_some()
            };
            let met = |a: &Arc<MeshNode>, b: &Arc<MeshNode>| sees(a, b) && sees(b, a);
            holders.iter().all(|consumer| met(consumer, hop))
                && relay.iter().all(|relay| met(relay, &provider))
        })
        .await;
        if let Some(relay) = &relay {
            for consumer in &holders {
                let routes = consumer.router();
                routes.add_route(provider.node_id(), PeerAddr::Udp(relay.local_addr()));
                consumer.test_pin_peer_entity(provider.node_id(), provider.entity_id().clone());
            }
        }
        Self {
            fleet,
            consumers: holders,
            relay,
            provider,
            tickets: Vec::new(),
        }
    }

    fn spec(&self, name: &str) -> InterestSpec {
        InterestSpec {
            capability_id: CapabilityId::new(name),
            ..spec_for(self.fleet, self.provider.node_id())
        }
    }

    fn sees(&self, consumer: usize, name: &str) -> bool {
        let branch = ProviderInterestKey::new(self.spec(name).key(), self.provider.node_id());
        self.consumers[consumer].sensing_projected(&branch) == ProjectedReadiness::Ready
    }

    /// Lease `name` at every consumer, and how long until all of them see it.
    async fn lease(&mut self, name: &str) -> Duration {
        let ready = Arc::new(AlwaysReady);
        let served = self
            .provider
            .register_readiness_evaluator(CapabilityId::new(name), ready);
        served.expect("evaluator");
        let (spec, provider) = (self.spec(name), self.provider.node_id());
        let started = Instant::now();
        for (index, consumer) in self.consumers.iter().enumerate() {
            let ticket = consumer.acquire_sensing_interest_lease(&spec, provider, SAMPLE);
            self.tickets.push((index, ticket.expect("lease")));
        }
        while !(0..self.consumers.len()).all(|consumer| self.sees(consumer, name)) {
            if started.elapsed() > POLL {
                break;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        started.elapsed()
    }

    /// Announce anew, and how long any of `names` was out of a consumer's sight.
    async fn announce(&self, names: &[String]) -> Duration {
        let announced = self.provider.announce_capabilities(CapabilitySet::new());
        announced.await.expect("announce");
        let (mut out, started) = (Duration::ZERO, Instant::now());
        let mut last = started;
        while started.elapsed() < Duration::from_millis(2_500) {
            tokio::time::sleep(Duration::from_millis(2)).await;
            let seen = (0..self.consumers.len())
                .all(|consumer| names.iter().all(|name| self.sees(consumer, name)));
            if !seen {
                out += last.elapsed();
            }
            last = Instant::now();
        }
        out
    }

    async fn tear_down(self) {
        for (consumer, ticket) in &self.tickets {
            let _ = self.consumers[*consumer].try_release_sensing_interest_lease(*ticket);
        }
        let nodes = self.consumers.iter().chain(&self.relay);
        for node in nodes.chain([&self.provider]) {
            let _ = node.shutdown().await;
        }
    }
}

/// Lose the first `count` registrations of `name` that arrive at `node`.
/// Returns how many arrived.
fn lose_registrations(node: &Arc<MeshNode>, name: &str, count: usize) -> Arc<AtomicUsize> {
    let (seen, name) = (Arc::new(AtomicUsize::new(0)), CapabilityId::new(name));
    let counter = Arc::clone(&seen);
    node.set_sensing_frame_loss_for_test(Some(Arc::new(move |_, subprotocol, payload| {
        subprotocol == SUBPROTOCOL_SENSING_INTEREST
            && matches!(
                decode_interest_frame(payload),
                Ok(SensingInterestFrame::ProviderRegistration { capability_id, .. })
                    if capability_id == name
            )
            && counter.fetch_add(1, Ordering::SeqCst) < count
    })));
    seen
}

/// Lose the first `count` frames with an update of `name` that arrive at `node`.
/// Returns how many arrived.
fn lose_updates(node: &Arc<MeshNode>, name: &str, count: usize) -> Arc<AtomicUsize> {
    let (seen, name) = (Arc::new(AtomicUsize::new(0)), CapabilityId::new(name));
    let counter = Arc::clone(&seen);
    node.set_sensing_frame_loss_for_test(Some(Arc::new(move |_, subprotocol, payload| {
        subprotocol == SUBPROTOCOL_READINESS_ATTESTATION
            && decode_attestations(payload)
                .is_ok_and(|updates| updates.iter().any(|u| u.capability_id == name))
            && counter.fetch_add(1, Ordering::SeqCst) < count
    })));
    seen
}

/// Count the registrations that arrive at `node`.
fn count_registrations(node: &Arc<MeshNode>) -> Arc<AtomicUsize> {
    let seen = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&seen);
    node.set_sensing_frame_loss_for_test(Some(Arc::new(move |_, subprotocol, _| {
        if subprotocol == SUBPROTOCOL_SENSING_INTEREST {
            counter.fetch_add(1, Ordering::SeqCst);
        }
        false
    })));
    seen
}

/// Lose the second frame of a new announcement's updates at `node`: the first
/// has voided what it held. Returns how many updates were in it.
fn lose_second_frame(node: &Arc<MeshNode>, current: u64) -> Arc<AtomicUsize> {
    let (frames, lost) = (AtomicUsize::new(0), Arc::new(AtomicUsize::new(0)));
    let losing = Arc::clone(&lost);
    node.set_sensing_frame_loss_for_test(Some(Arc::new(move |_, subprotocol, payload| {
        if subprotocol != SUBPROTOCOL_READINESS_ATTESTATION {
            return false;
        }
        let Ok(updates) = decode_attestations(payload) else {
            return false;
        };
        let lose = updates[0].capability_generation > current
            && frames.fetch_add(1, Ordering::SeqCst) == 1;
        if lose {
            losing.store(updates.len(), Ordering::SeqCst);
        }
        lose
    })));
    lost
}

/// A caller that keeps its own lease loses the first registration, or the first
/// update. Nothing renews that lease, so nothing used to be sent again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lease_whose_first_answer_is_lost_is_asked_for_again() {
    let mut cell = Cell::stand_up(1, false).await;
    let registration = lose_registrations(&cell.provider, "lost.registration", 1);
    let took = cell.lease("lost.registration").await;
    println!("own lease, first registration lost: in sight after {took:?}");
    let asked = registration.load(Ordering::SeqCst);
    let update = lose_updates(&cell.consumers[0], "lost.update", 1);
    let took_update = cell.lease("lost.update").await;
    println!("own lease, first update lost: in sight after {took_update:?}");
    // What is answered is not asked for again.
    let clean = count_registrations(&cell.provider);
    cell.lease("not.lost").await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    let clean = clean.load(Ordering::SeqCst);
    println!("own lease, nothing lost: asked {clean} times");
    assert!(update.load(Ordering::SeqCst) >= 1, "nothing was lost");
    assert!(took < REPAIRED, "{took:?}");
    assert!(took_update < REPAIRED, "{took_update:?}");
    assert!(asked <= 3, "asked {asked} times");
    assert_eq!(clean, 1, "nothing was lost");
    cell.tear_down().await;
}

/// A caller that keeps its own leases loses updates of a new announcement.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn leased_updates_lost_after_a_new_announcement_are_asked_for_again() {
    let mut cell = Cell::stand_up(1, false).await;
    let names: Vec<String> = (0..STREAMS).map(|i| format!("many.{i}")).collect();
    for name in &names {
        cell.lease(name).await;
    }
    tokio::time::sleep(Duration::from_secs(1)).await;
    let asked = count_registrations(&cell.provider);
    let clean = cell.announce(&names).await;
    assert_eq!(asked.load(Ordering::SeqCst), 0, "nothing was lost");
    let current = cell.provider.capability_announce_version();
    let lost = lose_second_frame(&cell.consumers[0], current);
    let out = cell.announce(&names).await;
    let (lost, asked) = (lost.load(Ordering::SeqCst), asked.load(Ordering::SeqCst));
    println!(
        "own leases: {lost} updates lost, out of sight for {out:?} ({clean:?} when none is), \
         {asked} asked for"
    );
    assert!(lost > 0, "nothing was lost");
    assert!(out < REPAIRED, "{out:?}");
    assert!((lost..=3 * lost).contains(&asked), "{asked} for {lost}");
    cell.tear_down().await;
}

/// A provider that never answers is asked ever less often, and not at all once
/// the caller should have renewed the lease or has released it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lease_nobody_answers_is_asked_for_a_few_times() {
    let ttl = Duration::from_secs(4);
    let mut cell = Cell::stand_up_with(1, false, ttl).await;
    let asked = lose_registrations(&cell.provider, "silent", usize::MAX);
    cell.lease("silent").await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    let silent = asked.load(Ordering::SeqCst);
    println!("own lease, never answered: asked {silent} times in 6 s");
    // At 0, 0.1, 0.3, 0.7 and 1.5 s. The next would come after half a lifetime.
    assert!((4..=5).contains(&silent), "asked {silent} times");

    let asked = lose_registrations(&cell.provider, "released", usize::MAX);
    let (spec, provider) = (cell.spec("released"), cell.provider.node_id());
    let consumer = &cell.consumers[0];
    let ticket = consumer.acquire_sensing_interest_lease(&spec, provider, SAMPLE);
    let released = consumer.try_release_sensing_interest_lease(ticket.expect("lease"));
    released.expect("released");
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(
        asked.load(Ordering::SeqCst),
        1,
        "a released lease was renewed"
    );
    cell.tear_down().await;
}

/// The waits follow the path. Over a round trip of a fifth of a second an answer
/// is not asked for before it can have come, and a lost one is there after two
/// round trips and the provider's floor.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lost_first_answer_costs_a_round_trip_on_a_slow_path() {
    const ONE_WAY: Duration = Duration::from_millis(100);
    let fleet = AudienceScopeCommitment::owner_root(EntityKeypair::generate().entity_id());
    let config = || {
        base_config()
            .with_sensing_coalescing(true)
            .with_sensing_owner_root(fleet)
    };
    let consumer = build_with_keypair(EntityKeypair::generate(), config()).await;
    let answering = config().with_sensing_incarnation(Incarnation::new(1));
    let provider = build_with_keypair(EntityKeypair::generate(), answering).await;
    let link = slow_link(provider.local_addr(), ONE_WAY).await;
    let (key, id) = (*provider.public_key(), provider.node_id());
    let accepting = {
        let (provider, consumer) = (provider.clone(), consumer.node_id());
        tokio::spawn(async move { provider.accept(consumer).await })
    };
    consumer.connect(link, &key, id).await.expect("connect");
    accepting.await.expect("join").expect("accept");
    let nodes = [&consumer, &provider];
    for node in nodes {
        node.start();
        let announced = node.announce_capabilities(CapabilitySet::new());
        announced.await.expect("announce");
    }
    await_condition(Duration::from_secs(5), "a round trip", || {
        consumer.direct_round_trip(id).is_some() && consumer.peer_entity_id(id).is_some()
    })
    .await;
    let mut cell = Cell {
        fleet,
        consumers: vec![consumer.clone()],
        relay: None,
        provider,
        tickets: Vec::new(),
    };
    let asked = count_registrations(&cell.provider);
    let clean = cell.lease("clean").await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(asked.load(Ordering::SeqCst), 1, "nothing was lost");
    let lost = lose_updates(&consumer, "lost", 1);
    let took = cell.lease("lost").await;
    let round_trip = consumer.direct_round_trip(id).expect("measured");
    println!("round trip {round_trip:?}: in sight after {clean:?}, with a loss after {took:?}");
    assert!(lost.load(Ordering::SeqCst) >= 1, "nothing was lost");
    assert!(took < 2 * round_trip + REPAIRED / 2, "{took:?}");
    cell.tear_down().await;
}

/// Consumer, relay, provider: the first registration or the first update is
/// lost on either link.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_first_answer_lost_on_either_side_of_a_relay_is_asked_for_again() {
    let mut cell = Cell::stand_up(1, true).await;
    // One subscription that goes well, which measures the path.
    let clean = cell.lease("clean").await;
    println!("through a relay, nothing lost: in sight after {clean:?}");
    let relay = cell.relay.clone().expect("a relay");
    let consumer = cell.consumers[0].clone();
    let ends = [
        ("registration to the relay", relay.clone(), true),
        ("registration to the provider", cell.provider.clone(), true),
        ("update to the relay", relay, false),
        ("update to the consumer", consumer, false),
    ];
    let mut slow = Vec::new();
    for (index, (what, end, registration)) in ends.into_iter().enumerate() {
        let name = format!("lost.{index}");
        let lost = if registration {
            lose_registrations(&end, &name, 1)
        } else {
            lose_updates(&end, &name, 1)
        };
        let took = cell.lease(&name).await;
        println!("through a relay, {what} lost: in sight after {took:?}");
        assert!(lost.load(Ordering::SeqCst) >= 1, "nothing was lost");
        end.set_sensing_frame_loss_for_test(None);
        if took >= REPAIRED {
            slow.push((what, took));
        }
    }
    assert!(slow.is_empty(), "{slow:?}");
    cell.tear_down().await;
}

/// Several consumers behind one relay watch the same services. A frame lost
/// before the relay hides its services from all of them, and the provider is
/// asked for each about as often as for one consumer. An update lost after the
/// relay is answered by the relay.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn consumers_behind_a_relay_ask_the_provider_once_for_a_lost_update() {
    // Long enough that no renewal is due: a relay would pass that on.
    let mut cell = Cell::stand_up_with(4, true, Duration::from_secs(120)).await;
    let names: Vec<String> = (0..STREAMS).map(|i| format!("many.{i}")).collect();
    for name in &names {
        cell.lease(name).await;
    }
    tokio::time::sleep(Duration::from_secs(1)).await;
    let relay = cell.relay.clone().expect("a relay");
    let asked = count_registrations(&cell.provider);
    let clean = cell.announce(&names).await;
    assert_eq!(asked.load(Ordering::SeqCst), 0, "nothing was lost");

    let current = cell.provider.capability_announce_version();
    let lost = lose_second_frame(&relay, current);
    let out = cell.announce(&names).await;
    let lost = lost.load(Ordering::SeqCst);
    let requests = asked.swap(0, Ordering::SeqCst);
    println!(
        "before the relay: {lost} updates lost, out of sight for {out:?} ({clean:?} when none \
         is), the provider was asked {requests} times"
    );
    relay.set_sensing_frame_loss_for_test(None);
    tokio::time::sleep(Duration::from_secs(2)).await;
    asked.store(0, Ordering::SeqCst);

    // The relay forwards every update on its own, so this loses one.
    let current = cell.provider.capability_announce_version();
    let one = lose_second_frame(&cell.consumers[0], current);
    let out_after = cell.announce(&names).await;
    let requests_after = asked.load(Ordering::SeqCst);
    println!(
        "after the relay: {one:?} update lost, out of sight for {out_after:?}, the provider was \
         asked {requests_after} times"
    );
    assert!(lost > 0 && one.load(Ordering::SeqCst) == 1, "nothing lost");
    assert!(out < REPAIRED, "{out:?}");
    assert!(out_after < REPAIRED, "{out_after:?}");
    assert!((lost..=2 * lost).contains(&requests), "{requests}/{lost}");
    assert_eq!(requests_after, 0, "the relay had the update");
    cell.tear_down().await;
}
