//! Reconnect latency, measured against the physical floor.
//!
//! `docs/internal/plans/RECONNECTION_LATENCY_PLAN.md`, slice 0. A node B
//! is *reconnected* at a peer when that peer's capability view holds B's
//! current set and a call from the peer to a capability B serves executes
//! at B. Every scenario here measures that time from the event (B's new
//! process is up, the path is back, B's address moved) and asserts the
//! bound the code achieves today. Later slices tighten each bound toward
//! the floor: `d` (one-way delay) for the view, `R` (round trip) for the
//! first call.
//!
//! # Topology
//!
//! Nodes never talk to each other directly. Every link runs through a
//! [`Link`]: an in-test UDP proxy that holds one socket facing each end
//! and forwards every datagram after a fixed one-way delay. That gives
//! the test a real, known `d` on loopback without touching production
//! code, and it lets a scenario restart a node on a new port (retarget
//! the proxy), cut a link (drop everything), or move a node's apparent
//! address the way a NAT rebind does (rebind the proxy socket the far
//! side sees it on).
//!
//! # Timers
//!
//! Every timer is its production default divided by [`SCALE`], so the
//! *ratios* between the gates match a real deployment and a scenario
//! that costs `150 s` at defaults costs `3 s` here. The handshake
//! attempt timeout is the exception: it stays at 1 s so a loaded CI
//! runner does not turn a slow handshake into a spurious failure.
//!
//! Each test prints one `[reconnect]` line with its measurements; run
//! with `--no-capture` to see them.

#![cfg(all(feature = "net", feature = "cortex"))]

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use net::adapter::net::behavior::capability::CapabilitySet;
use net::adapter::net::behavior::sensing::Incarnation;
use net::adapter::net::cortex::{
    RpcContext, RpcHandler, RpcHandlerError, RpcResponsePayload, RpcStatus,
};
use net::adapter::net::mesh_rpc::CallOptions;
use net::adapter::net::{
    EntityKeypair, MeshNode, MeshNodeConfig, NodeStatus, NoiseStaticKey, SocketBufferConfig,
};
use net::adapter::Adapter;
use parking_lot::Mutex;
use tokio::net::UdpSocket;
use tokio::task::JoinHandle;

const PSK: [u8; 32] = [0x52u8; 32];

/// Production defaults divided by this. See the module docs.
const SCALE: u32 = 50;

/// One-way delay each [`Link`] adds. The floor for a view is one of
/// these per hop; for a call, two.
const ONE_WAY: Duration = Duration::from_millis(10);

/// While timing the first successful call, a new attempt starts this
/// often. It is the resolution of every call measurement below.
const PROBE_EVERY: Duration = Duration::from_millis(20);

/// Each attempt's own deadline. Long enough for a first call's setup
/// round trips across two delayed hops; short enough that attempts
/// stuck on a dead session stay well under `max_in_flight_per_target`.
const PROBE_CALL_DEADLINE: Duration = Duration::from_millis(600);

// ─────────────────────────────────────────────────────────────────────
// The delay proxy
// ─────────────────────────────────────────────────────────────────────

/// A bidirectional UDP link between two nodes, `A` and `B`, with a fixed
/// one-way delay.
///
/// `A` reaches `B` at [`Link::b_as_seen_by_a`] and `B` reaches `A` at
/// [`Link::a_as_seen_by_b`]. Each is a proxy socket: a datagram arriving
/// on one face leaves from the other face after [`ONE_WAY`], aimed at
/// the far node's real address.
struct Link {
    state: Arc<LinkState>,
    pumps: Mutex<[Option<JoinHandle<()>>; 2]>,
}

struct LinkState {
    delay: Duration,
    /// `[face A talks to, face B talks to]`.
    faces: Mutex<[Arc<UdpSocket>; 2]>,
    /// `[A's real address, B's real address]`.
    targets: Mutex<[SocketAddr; 2]>,
    /// While set, every datagram in both directions is dropped.
    cut: AtomicBool,
    /// Datagrams dropped because they came from an address that is not
    /// (or no longer) the end a face serves.
    foreign: std::sync::atomic::AtomicU64,
    /// How many of the next datagrams to lose, `[from A, from B]`.
    lose_next: [std::sync::atomic::AtomicU32; 2],
}

impl Link {
    async fn new(a_real: SocketAddr, b_real: SocketAddr) -> Arc<Self> {
        let face_a = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
        let face_b = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
        let state = Arc::new(LinkState {
            delay: ONE_WAY,
            faces: Mutex::new([face_a.clone(), face_b.clone()]),
            targets: Mutex::new([a_real, b_real]),
            cut: AtomicBool::new(false),
            foreign: std::sync::atomic::AtomicU64::new(0),
            lose_next: Default::default(),
        });
        let link = Arc::new(Self {
            state: state.clone(),
            pumps: Mutex::new([None, None]),
        });
        // Datagrams A sends arrive on face 0 and leave from face 1 to B.
        link.spawn_pump(0, face_a);
        link.spawn_pump(1, face_b);
        link
    }

    /// Run the pump that reads `face` (index `from`) and forwards to the
    /// other end.
    fn spawn_pump(&self, from: usize, face: Arc<UdpSocket>) {
        let state = self.state.clone();
        let to = 1 - from;
        let handle = tokio::spawn(async move {
            let mut buf = vec![0u8; 65_536];
            loop {
                // On Windows a send that met a closed port (a node that
                // just shut down, say) surfaces as `WSAECONNRESET` on the
                // NEXT receive. That is not this socket failing: keep
                // reading. A pump stops only when it is aborted.
                let Ok((n, src)) = face.recv_from(&mut buf).await else {
                    continue;
                };
                if state.cut.load(Ordering::Acquire) {
                    continue;
                }
                // Only the end this face serves may send through it, as
                // only the live process holds its address: whatever a
                // replaced process still emits from its old socket is not
                // on the network any more.
                if src != state.targets.lock()[from] {
                    state.foreign.fetch_add(1, Ordering::Relaxed);
                    continue;
                }
                if state.lose_next[from]
                    .try_update(Ordering::AcqRel, Ordering::Acquire, |n| n.checked_sub(1))
                    .is_ok()
                {
                    continue;
                }
                let datagram = buf[..n].to_vec();
                let out = state.faces.lock()[to].clone();
                let dest = state.targets.lock()[to];
                let delay = state.delay;
                tokio::spawn(async move {
                    tokio::time::sleep(delay).await;
                    let _ = out.send_to(&datagram, dest).await;
                });
            }
        });
        if let Some(old) = self.pumps.lock()[from].replace(handle) {
            old.abort();
        }
    }

    /// Where `A` sends to reach `B`.
    fn b_as_seen_by_a(&self) -> SocketAddr {
        self.state.faces.lock()[0].local_addr().unwrap()
    }

    /// Where `B` sends to reach `A`.
    fn a_as_seen_by_b(&self) -> SocketAddr {
        self.state.faces.lock()[1].local_addr().unwrap()
    }

    /// `B` restarted on a new socket: deliver to its new address.
    fn retarget_b(&self, b_real: SocketAddr) {
        self.state.targets.lock()[1] = b_real;
    }

    fn cut(&self) {
        self.state.cut.store(true, Ordering::Release);
    }

    fn heal(&self) {
        self.state.cut.store(false, Ordering::Release);
    }

    /// `B`'s NAT mapping moved: `A` now sees `B`'s datagrams from a new
    /// source port, and whatever `A` sends to the old one is lost, which
    /// is exactly what a rebind looks like from the far side.
    async fn rebind_b(&self) {
        let fresh = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
        self.state.faces.lock()[0] = fresh.clone();
        // Replacing the pump aborts the one reading the old socket, and
        // dropping its last handle closes that socket.
        self.spawn_pump(0, fresh);
    }
}

// No `Drop` that stops the pumps: a scenario that destructures its
// fixture with `..` would silently cut every link it did not name, and
// both ends would then (correctly) fail each other. The pumps end with
// the test's runtime.

// ─────────────────────────────────────────────────────────────────────
// Nodes
// ─────────────────────────────────────────────────────────────────────

/// What a node keeps across a restart: its entity and its Noise key.
#[derive(Clone)]
struct Ident {
    entity: EntityKeypair,
    noise: [u8; 32],
}

impl Ident {
    fn generate() -> Self {
        // Any 32 random bytes make a Noise private key; borrow the
        // entity generator's randomness rather than adding a dependency.
        let noise = *EntityKeypair::generate().secret_bytes();
        Self {
            entity: EntityKeypair::generate(),
            noise,
        }
    }
}

fn scaled(default: Duration) -> Duration {
    default / SCALE
}

fn config(ident: &Ident) -> MeshNodeConfig {
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let mut cfg = MeshNodeConfig::new(addr, PSK)
        .with_heartbeat_interval(scaled(Duration::from_secs(5)))
        .with_session_timeout(scaled(Duration::from_secs(30)))
        .with_handshake(3, Duration::from_secs(1))
        .with_min_announce_interval(scaled(Duration::from_secs(10)))
        .with_capability_reannounce_interval(scaled(Duration::from_secs(150)))
        // A direct upgrade would route around the delay proxy.
        .with_auto_direct_upgrade(false)
        .with_static_key(NoiseStaticKey::from_private(ident.noise));
    cfg.socket_buffers = SocketBufferConfig {
        send_buffer_size: 256 * 1024,
        recv_buffer_size: 256 * 1024,
    };
    cfg
}

async fn build(
    ident: &Ident,
    tweak: impl FnOnce(MeshNodeConfig) -> MeshNodeConfig,
) -> Arc<MeshNode> {
    Arc::new(
        MeshNode::new(ident.entity.clone(), tweak(config(ident)))
            .await
            .expect("MeshNode::new"),
    )
}

/// `a` dials `b` through `link` with the direct protocol (both not yet
/// started), then both start.
async fn pair(a: &Arc<MeshNode>, b: &Arc<MeshNode>, link: &Link) {
    let a_id = a.node_id();
    let b_clone = b.clone();
    let accept = tokio::spawn(async move { b_clone.accept(a_id).await });
    a.connect(link.b_as_seen_by_a(), b.public_key(), b.node_id())
        .await
        .expect("connect");
    accept.await.expect("accept task").expect("accept");
    a.start();
    b.start();
}

/// `newcomer` joins `running`, which has already started (so it can no
/// longer `accept`), through `link` with the routed protocol.
async fn join_running(newcomer: &Arc<MeshNode>, running: &Arc<MeshNode>, link: &Link) {
    newcomer.start();
    newcomer
        .connect_via(
            link.b_as_seen_by_a(),
            running.public_key(),
            running.node_id(),
        )
        .await
        .expect("connect_via");
}

struct Echo;

#[async_trait::async_trait]
impl RpcHandler for Echo {
    async fn call(&self, ctx: RpcContext) -> Result<RpcResponsePayload, RpcHandlerError> {
        Ok(RpcResponsePayload {
            status: RpcStatus::Ok,
            headers: vec![],
            body: ctx.payload.body,
        })
    }
}

/// Serve `service` and announce it.
async fn serve(node: &Arc<MeshNode>, service: &str) {
    // Keep the handler registered for the node's whole life: dropping
    // the handle unregisters it.
    std::mem::forget(node.serve_rpc(service, Arc::new(Echo)).expect("serve_rpc"));
    node.announce_capabilities(CapabilitySet::new())
        .await
        .expect("announce");
}

fn opts(deadline: Duration) -> CallOptions {
    CallOptions {
        deadline: Some(Instant::now() + deadline),
        ..CallOptions::default()
    }
}

/// Time from now until the first call that `attempt` makes succeeds.
///
/// A fresh attempt starts every [`PROBE_EVERY`], each with its own
/// [`PROBE_CALL_DEADLINE`], and the result is when the first one to
/// succeed *completed*. Overlapping the attempts keeps a failed attempt
/// (which can run to its whole deadline on a dead session) from hiding a
/// success that became possible meanwhile, so the error is at most one
/// [`PROBE_EVERY`]. `None` if nothing started within `budget` succeeds.
async fn first_success<F, Fut>(budget: Duration, attempt: F) -> Option<Duration>
where
    F: Fn() -> Fut,
    Fut: std::future::Future<Output = bool> + Send + 'static,
{
    let start = Instant::now();
    let mut running = tokio::task::JoinSet::new();
    let mut next = start;
    loop {
        if start.elapsed() < budget && Instant::now() >= next {
            running.spawn(attempt());
            next += PROBE_EVERY;
        } else if start.elapsed() >= budget && running.is_empty() {
            return None;
        }
        let wait = next
            .saturating_duration_since(Instant::now())
            .max(Duration::from_millis(1));
        tokio::select! {
            Some(done) = running.join_next() => {
                if matches!(done, Ok(true)) {
                    running.abort_all();
                    return Some(start.elapsed());
                }
            }
            _ = tokio::time::sleep(wait) => {}
        }
    }
}

/// Time from now until `caller` can run `service` through its own
/// capability view (`call_service`).
async fn time_to_call_service(
    caller: &Arc<MeshNode>,
    service: &str,
    budget: Duration,
) -> Option<Duration> {
    first_success(budget, || {
        let caller = caller.clone();
        let service = service.to_string();
        async move {
            caller
                .call_service(
                    &service,
                    Bytes::from_static(b"ping"),
                    opts(PROBE_CALL_DEADLINE),
                )
                .await
                .is_ok()
        }
    })
    .await
}

/// Time from now until a direct `call` from `caller` to `target` succeeds.
async fn time_to_call(
    caller: &Arc<MeshNode>,
    target: u64,
    service: &str,
    budget: Duration,
) -> Option<Duration> {
    first_success(budget, || {
        let caller = caller.clone();
        let service = service.to_string();
        async move {
            caller
                .call(
                    target,
                    &service,
                    Bytes::from_static(b"ping"),
                    opts(PROBE_CALL_DEADLINE),
                )
                .await
                .is_ok()
        }
    })
    .await
}

/// Time from now until `cond` holds, polled every millisecond.
async fn time_until(budget: Duration, mut cond: impl FnMut() -> bool) -> Option<Duration> {
    let start = Instant::now();
    while start.elapsed() < budget {
        if cond() {
            return Some(start.elapsed());
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    cond().then(|| start.elapsed())
}

/// Two adjacent nodes `a` (the survivor) and `b` (the one that will
/// crash, drop or move), joined by one [`Link`], with `b` serving `echo`
/// and `a` already able to call it.
struct Adjacent {
    a: Arc<MeshNode>,
    b: Arc<MeshNode>,
    b_ident: Ident,
    link: Arc<Link>,
}

async fn adjacent(tweak: fn(MeshNodeConfig) -> MeshNodeConfig) -> Adjacent {
    let a = build(&Ident::generate(), tweak).await;
    let b_ident = Ident::generate();
    let b = build(&b_ident, tweak).await;
    let link = Link::new(a.local_addr(), b.local_addr()).await;
    pair(&a, &b, &link).await;
    serve(&b, "echo").await;
    assert!(
        time_to_call_service(&a, "echo", Duration::from_secs(5))
            .await
            .is_some(),
        "precondition: a can call b's echo before any disruption"
    );
    Adjacent {
        a,
        b,
        b_ident,
        link,
    }
}

fn same(cfg: MeshNodeConfig) -> MeshNodeConfig {
    cfg
}

/// Crash `b` and bring up a new process with the same identity on a new
/// port, serving `services`. The proxy is retargeted at it. Returns the
/// new node and how long it took to build and start.
async fn restart(
    b: &Arc<MeshNode>,
    ident: &Ident,
    link: &Link,
    services: &[&str],
    tweak: fn(MeshNodeConfig) -> MeshNodeConfig,
) -> (Arc<MeshNode>, Duration) {
    // A crash, not a goodbye: cut the link first so nothing the old
    // process sends while shutting down (or still has in flight through
    // the proxy's delay) reaches its peers. A survivor that heard from the
    // old session after a new handshake's probe round began would
    // rightly refuse the new handshake (NHS-02).
    link.cut();
    b.shutdown().await.expect("shutdown");
    tokio::time::sleep(ONE_WAY * 2).await;
    let started = Instant::now();
    let b2 = build(ident, tweak).await;
    b2.start();
    for service in services {
        serve(&b2, service).await;
    }
    let startup = started.elapsed();
    link.retarget_b(b2.local_addr());
    link.heal();
    (b2, startup)
}

fn ms(d: Option<Duration>) -> String {
    d.map_or_else(|| "never".to_string(), |d| format!("{}ms", d.as_millis()))
}

// ─────────────────────────────────────────────────────────────────────
// Scenarios
// ─────────────────────────────────────────────────────────────────────

fn first_boot(cfg: MeshNodeConfig) -> MeshNodeConfig {
    cfg.with_sensing_incarnation(Incarnation::new(1))
}

fn second_boot(cfg: MeshNodeConfig) -> MeshNodeConfig {
    cfg.with_sensing_incarnation(Incarnation::new(2))
}

/// Crash `b` and redial `a` from a new process built with `boot`; return
/// (time to the dial's return, time to a's first `call_service` success),
/// both from the dial.
async fn crash_and_redial(
    a: &Arc<MeshNode>,
    b: &Arc<MeshNode>,
    b_ident: &Ident,
    link: &Link,
    boot: fn(MeshNodeConfig) -> MeshNodeConfig,
) -> (Arc<MeshNode>, Duration, Option<Duration>) {
    let (b2, _) = restart(b, b_ident, link, &["echo"], boot).await;
    let t0 = Instant::now();
    b2.connect_via(link.a_as_seen_by_b(), a.public_key(), a.node_id())
        .await
        .expect("restarted node redials its neighbour");
    let dial = t0.elapsed();
    let call = time_to_call_service(a, "echo", Duration::from_secs(10))
        .await
        .map(|_| t0.elapsed());
    (b2, dial, call)
}

/// B crashes, restarts with the same identity and the same capability,
/// and redials A. Slice 3: B's msg1 carries a restart proof — its entity
/// signing a newer boot incarnation for A — so A replaces the dead
/// session at once instead of probing it (the 300 ms probe round this
/// cost before). Floor: A can call B one round trip after B dials.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restart_and_redial() {
    let Adjacent {
        a,
        b,
        b_ident,
        link,
    } = adjacent(first_boot).await;
    let old_session = a.peer_session_id(b.node_id());
    let (b2, dial, call) = crash_and_redial(&a, &b, &b_ident, &link, second_boot).await;
    assert_ne!(a.peer_session_id(b2.node_id()), old_session);

    eprintln!(
        "[reconnect] restart_and_redial dial={} call={}",
        ms(Some(dial)),
        ms(call)
    );
    let call = call.expect("a reaches the restarted b");
    // One routed handshake (20 ms) plus the first call's setup; no probe
    // round. Before slice 3: 359 ms to the dial, 300 ms of it the round.
    assert!(
        dial < Duration::from_millis(150),
        "the restart proof did not skip the probe round: dial {dial:?}"
    );
    assert!(
        call < Duration::from_millis(300),
        "restart-and-redial regressed: {call:?}"
    );
}

/// A restart proof replaces a live session only for a strictly NEWER
/// incarnation. A process that comes back under the incarnation A already
/// accepted (a restored backup, a replayed msg1) gets no fast path: A falls
/// back to probing the old session, so the redial still succeeds, just a
/// probe round later.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_repeated_incarnation_falls_back_to_the_probe_round() {
    let Adjacent {
        a,
        b,
        b_ident,
        link,
    } = adjacent(first_boot).await;
    // Second boot: incarnation 2, accepted at once (A records it).
    let (b2, fast, _) = crash_and_redial(&a, &b, &b_ident, &link, second_boot).await;
    // Third boot claims incarnation 2 again: not newer.
    let (_b3, slow, call) = crash_and_redial(&a, &b2, &b_ident, &link, second_boot).await;
    eprintln!(
        "[reconnect] repeated_incarnation fast={} slow={} call={}",
        ms(Some(fast)),
        ms(Some(slow)),
        ms(call)
    );
    assert!(fast < Duration::from_millis(150), "precondition: {fast:?}");
    assert!(
        slow >= scaled(Duration::from_secs(5)) * 3 - Duration::from_millis(50),
        "a repeated incarnation skipped the probe round: {slow:?}"
    );
    assert!(call.is_some(), "the redial still succeeds after the probe");
}

/// B restarts serving a *different* capability. A must learn the new
/// set. Floor: one-way delay after B's session push.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restart_with_a_new_capability() {
    let Adjacent {
        a,
        b,
        b_ident,
        link,
    } = adjacent(first_boot).await;
    let (b2, _) = restart(&b, &b_ident, &link, &["echo-v2"], second_boot).await;

    let t0 = Instant::now();
    b2.connect_via(link.a_as_seen_by_b(), a.public_key(), a.node_id())
        .await
        .expect("redial");
    let view = time_until(Duration::from_secs(10), || {
        a.find_service_nodes("echo-v2").contains(&b2.node_id())
    })
    .await
    .map(|_| t0.elapsed());
    let call = time_to_call_service(&a, "echo-v2", Duration::from_secs(10))
        .await
        .map(|_| t0.elapsed());

    eprintln!(
        "[reconnect] restart_with_a_new_capability view={} call={}",
        ms(view),
        ms(call)
    );
    let call = call.expect("a learns the restarted b's new capability");
    // Slice 2's push on a single-hop routed install plus slice 3's restart
    // proof: one handshake, then the parts. Before both, the new set
    // arrived with B's next keep-alive (3 s here, 150 s at defaults).
    assert!(
        call < Duration::from_millis(600),
        "restart-with-a-new-capability regressed: {call:?}"
    );
}

/// B restarts without redialing anyone: A dialed B, so only A holds the
/// Noise key a handshake needs. Before slice 2 nothing in core redialed,
/// and A stayed on the dead session. Now A keeps B attached: three silent
/// heartbeat intervals make the session suspect, a probe goes unanswered,
/// and A redials. Floor for this direction: noticing the silence, since a
/// restarted B that knows nothing of A cannot tell it anything.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_survivor_redials_a_restarted_peer_it_keeps_attached() {
    let Adjacent {
        a,
        b,
        b_ident,
        link,
    } = adjacent(same).await;
    assert!(
        a.keep_attached(b.node_id()),
        "a dialed b, so it can keep it"
    );
    let (_b2, _) = restart(&b, &b_ident, &link, &["echo"], same).await;

    let t0 = Instant::now();
    let call = time_to_call_service(&a, "echo", Duration::from_secs(5)).await;
    eprintln!(
        "[reconnect] survivor_redials call={} ({}ms)",
        ms(call),
        t0.elapsed().as_millis()
    );
    let call = call.expect("a keeps the restarted b attached");
    // Three silent heartbeats (300 ms here), one probe window (300 ms),
    // one routed handshake.
    assert!(
        call < scaled(Duration::from_secs(5)) * 3 + Duration::from_millis(900),
        "survivor redial regressed: {call:?}"
    );
}

/// Without keep-attached nothing redials: the gap slice 2 closes only for
/// the peers a node keeps (or records in a peer store).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nothing_redials_a_peer_that_is_not_kept() {
    let Adjacent {
        a,
        b,
        b_ident,
        link,
    } = adjacent(same).await;
    let (_b2, _) = restart(&b, &b_ident, &link, &["echo"], same).await;
    let call = time_to_call_service(&a, "echo", Duration::from_secs(2)).await;
    eprintln!("[reconnect] not_kept call={}", ms(call));
    assert!(call.is_none(), "an unkept peer is not redialed");
}

/// B dialed A, recording it in its peer store. B crashes and a new process
/// starts on the same store: it redials A the moment it starts. What is
/// left above the floor is A's NHS-02 probe round on the old session
/// (slice 3 removes it).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restarted_node_redials_its_peer_store() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = dir.path().join("peers");
    let a = build(&Ident::generate(), same).await;
    let b_ident = Ident::generate();
    let with_store = {
        let store = store.clone();
        move |cfg: MeshNodeConfig| cfg.with_peer_store(store.clone())
    };
    let b = build(&b_ident, with_store.clone()).await;
    // B is the dialer here, so the link's "A" end is B.
    let link = Link::new(b.local_addr(), a.local_addr()).await;
    pair(&b, &a, &link).await;
    serve(&b, "echo").await;
    assert!(
        time_to_call_service(&a, "echo", Duration::from_secs(5))
            .await
            .is_some(),
        "precondition: a can call b"
    );
    assert_eq!(b.attached_peers(), vec![a.node_id()], "b recorded a");

    // Crash B: cut, shut down, start a new process on the same store.
    link.cut();
    b.shutdown().await.expect("shutdown");
    tokio::time::sleep(ONE_WAY * 2).await;
    let old_session = a.peer_session_id(b.node_id());
    let b2 = build(&b_ident, with_store).await;
    // The proxy's "A" end is B: point it at the new process.
    link.state.targets.lock()[0] = b2.local_addr();
    link.heal();
    serve(&b2, "echo").await;
    let t0 = Instant::now();
    b2.start();
    let session = time_until(Duration::from_secs(5), || {
        a.peer_session_id(b2.node_id()) != old_session
    })
    .await;
    let call = time_to_call_service(&a, "echo", Duration::from_secs(5))
        .await
        .map(|_| t0.elapsed());
    eprintln!(
        "[reconnect] peer_store_redial session={} call={}",
        ms(session),
        ms(call)
    );
    let call = call.expect("the restarted b redials a from its store");
    assert!(
        call < Duration::from_secs(1),
        "peer-store redial regressed: {call:?}"
    );
}

/// X holds an end-to-end session with B through A, and keeps B attached.
/// B restarts and redials A. B's new capability era reaches X through A,
/// which cues X to probe its session with B; the old process cannot
/// answer, so X redials B through A and its calls go through again. Before
/// slice 2 X's calls rode the dead session and each ran to its deadline.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stale_end_to_end_session_is_replaced_on_the_era_cue() {
    let a = build(&Ident::generate(), same).await;
    let b_ident = Ident::generate();
    let b = build(&b_ident, same).await;
    let x = build(&Ident::generate(), same).await;
    let ab = Link::new(a.local_addr(), b.local_addr()).await;
    let xa = Link::new(x.local_addr(), a.local_addr()).await;
    pair(&a, &b, &ab).await;
    join_running(&x, &a, &xa).await;
    serve(&b, "echo").await;
    x.connect_via(xa.b_as_seen_by_a(), b.public_key(), b.node_id())
        .await
        .expect("x opens an end-to-end session with b through a");
    assert!(
        x.keep_attached(b.node_id()),
        "x dialed b, so it can keep it"
    );
    assert!(
        time_to_call(&x, b.node_id(), "echo", Duration::from_secs(5))
            .await
            .is_some(),
        "precondition: x can call b"
    );

    let (b2, _) = restart(&b, &b_ident, &ab, &["echo"], same).await;
    let t0 = Instant::now();
    b2.connect_via(ab.a_as_seen_by_b(), a.public_key(), a.node_id())
        .await
        .expect("b redials a");
    let call = time_to_call(&x, b2.node_id(), "echo", Duration::from_secs(5))
        .await
        .map(|_| t0.elapsed());
    eprintln!("[reconnect] stale_end_to_end call={}", ms(call));
    let call = call.expect("x replaces its stale session with b");
    // B's redial (probe round at A), the era's flight to X, X's probe
    // window on the stale session, and X's routed handshake.
    assert!(
        call < Duration::from_millis(1500),
        "stale end-to-end session regressed: {call:?}"
    );
}

/// The era cue is the only sign X gets that its end-to-end session with B
/// is dead: heartbeats do not cross the relay. So the cue has to outlive a
/// redial that fails. Here the path beyond A is cut right after the cue, long
/// enough for X's whole redial to fail, and then heals. X used to forget the
/// cue when it started that one redial, took the dead session for a live one
/// afterwards, and never tried again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cued_session_is_redialed_until_it_is_replaced() {
    // A redial that gives up within about a second, and a verdict (3 x
    // session_timeout) far beyond the cut: only X's redial is at stake here.
    let quick: fn(MeshNodeConfig) -> MeshNodeConfig = |cfg| {
        cfg.with_session_timeout(Duration::from_secs(10))
            .with_handshake(1, Duration::from_millis(500))
    };
    let a = build(&Ident::generate(), quick).await;
    let b_ident = Ident::generate();
    let b = build(&b_ident, quick).await;
    let x = build(&Ident::generate(), quick).await;
    let ab = Link::new(a.local_addr(), b.local_addr()).await;
    let xa = Link::new(x.local_addr(), a.local_addr()).await;
    pair(&a, &b, &ab).await;
    join_running(&x, &a, &xa).await;
    serve(&b, "echo").await;
    x.connect_via(xa.b_as_seen_by_a(), b.public_key(), b.node_id())
        .await
        .expect("x opens an end-to-end session with b through a");
    assert!(x.keep_attached(b.node_id()));
    assert!(
        time_to_call(&x, b.node_id(), "echo", Duration::from_secs(5))
            .await
            .is_some(),
        "precondition: x can call b"
    );

    let (b2, _) = restart(&b, &b_ident, &ab, &["echo"], quick).await;
    b2.connect_via(ab.a_as_seen_by_b(), a.public_key(), a.node_id())
        .await
        .expect("b redials a");
    // The new era crosses two links (20 ms) and cues X, whose probe window
    // is 250 ms: the cut lands between the cue and X's redial.
    tokio::time::sleep(Duration::from_millis(120)).await;
    ab.cut();
    // X's redial is two 500 ms attempts; outlast them.
    tokio::time::sleep(Duration::from_millis(2500)).await;
    ab.heal();
    let call = time_to_call(&x, b2.node_id(), "echo", Duration::from_secs(10)).await;
    eprintln!("[reconnect] cue_outlives_failed_redial call={}", ms(call));
    assert!(
        call.is_some(),
        "x gave up on its stale session after one failed redial"
    );
}

/// A failed redial is retried when its backoff ends (100 ms, doubling), not
/// at the supervisor's next tick. The tick here is 1 s, so a retry that
/// waits for it is far outside the bound.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_redial_is_retried_when_its_backoff_ends() {
    let node = build(&Ident::generate(), |cfg| {
        cfg.with_heartbeat_interval(Duration::from_secs(2))
            // Also caps how long one redial keeps trying past its attempts.
            .with_session_timeout(Duration::from_millis(50))
            .with_handshake(1, Duration::from_millis(60))
    })
    .await;
    node.start();
    // A peer that hears every msg1 and answers none.
    let silent = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let peer = build(&Ident::generate(), same).await;
    node.keep_attached_via(
        peer.node_id(),
        silent.local_addr().unwrap(),
        *peer.public_key(),
    );

    let mut buf = vec![0u8; 2048];
    let mut heard = Vec::new();
    while heard.len() < 3 {
        tokio::time::timeout(Duration::from_secs(5), silent.recv_from(&mut buf))
            .await
            .expect("the supervisor keeps redialing")
            .expect("recv");
        heard.push(Instant::now());
    }
    let gaps: Vec<Duration> = heard.windows(2).map(|w| w[1] - w[0]).collect();
    eprintln!("[reconnect] redial_backoff gaps={gaps:?}");
    // One 60 ms attempt plus a backoff of at most 100 ms, then 200 ms.
    assert!(
        gaps.iter().all(|gap| *gap < Duration::from_millis(600)),
        "a retry waited for the 1 s tick: {gaps:?}"
    );
}

/// X attaches to A through a single-hop routed handshake, as every redial
/// does, and then nothing but heartbeats crosses their link. A must go on
/// relaying to X for as long as X is alive. A's route to X used to be stamped
/// once, at the attach, and to expire 3 x session_timeout later (90 s at
/// defaults) with X heartbeating all the while: B's answers then died at A's
/// route lookup, though A itself could still call X.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_peer_attached_by_a_routed_handshake_stays_relayable() {
    let a = build(&Ident::generate(), same).await;
    let b = build(&Ident::generate(), same).await;
    let x = build(&Ident::generate(), same).await;
    let ab = Link::new(a.local_addr(), b.local_addr()).await;
    let xa = Link::new(x.local_addr(), a.local_addr()).await;
    pair(&a, &b, &ab).await;
    join_running(&x, &a, &xa).await;
    serve(&b, "echo").await;
    x.connect_via(xa.b_as_seen_by_a(), b.public_key(), b.node_id())
        .await
        .expect("x opens an end-to-end session with b through a");
    assert!(
        time_to_call(&x, b.node_id(), "echo", Duration::from_secs(5))
            .await
            .is_some(),
        "precondition: x can call b through a"
    );

    let route_age = scaled(Duration::from_secs(30)) * 3;
    tokio::time::sleep(route_age * 2).await;
    let call = time_to_call(&x, b.node_id(), "echo", Duration::from_secs(1)).await;
    eprintln!("[reconnect] stays_relayable call={}", ms(call));
    assert!(call.is_some(), "a stopped relaying to its live neighbour x");
}

/// X and B have a session through A and nothing to say to each other. Each is
/// alive to the other for as long as it is, and failed once it is out of reach.
///
/// RED against heartbeats without a routing header: A dropped them, and either
/// end took the other for failed 3 x session_timeout after its last call, 90 s
/// at defaults.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_idle_peer_behind_a_relay_stays_alive() {
    let a = build(&Ident::generate(), same).await;
    let b = build(&Ident::generate(), same).await;
    let x = build(&Ident::generate(), same).await;
    let ab = Link::new(a.local_addr(), b.local_addr()).await;
    let xa = Link::new(x.local_addr(), a.local_addr()).await;
    pair(&a, &b, &ab).await;
    join_running(&x, &a, &xa).await;
    serve(&b, "echo").await;
    x.connect_via(xa.b_as_seen_by_a(), b.public_key(), b.node_id())
        .await
        .expect("x opens an end-to-end session with b through a");
    let call = time_to_call(&x, b.node_id(), "echo", Duration::from_secs(5)).await;
    assert!(call.is_some(), "precondition: x can call b through a");

    let status = |of: &MeshNode, peer: &MeshNode| of.failure_detector().status(peer.node_id());
    let verdict = scaled(Duration::from_secs(30)) * 3;
    let idle_since = Instant::now();
    while idle_since.elapsed() < verdict * 2 {
        for (of, peer) in [(&x, &b), (&b, &x)] {
            let after = idle_since.elapsed();
            assert_ne!(
                status(of, peer),
                NodeStatus::Failed,
                "a live peer behind a relay is taken for failed after {after:?}"
            );
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    ab.cut();
    let failed = time_until(verdict * 2, || status(&x, &b) == NodeStatus::Failed).await;
    assert!(failed.is_some(), "x never notices that b is out of reach");
}

/// X calls B through A with bodies around the size of a packet, where the
/// relay's header no longer fits beside them, and with one of many packets.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_call_of_any_size_crosses_a_relay() {
    let a = build(&Ident::generate(), same).await;
    let b = build(&Ident::generate(), same).await;
    let x = build(&Ident::generate(), same).await;
    let ab = Link::new(a.local_addr(), b.local_addr()).await;
    let xa = Link::new(x.local_addr(), a.local_addr()).await;
    pair(&a, &b, &ab).await;
    join_running(&x, &a, &xa).await;
    serve(&b, "echo").await;
    x.connect_via(xa.b_as_seen_by_a(), b.public_key(), b.node_id())
        .await
        .expect("x opens an end-to-end session with b through a");
    for size in (7_800..8_200).step_by(10).chain([100_000, 1_000_000]) {
        let body = Bytes::from(vec![7u8; size]);
        let reply = x
            .call(
                b.node_id(),
                "echo",
                body.clone(),
                opts(Duration::from_secs(2)),
            )
            .await;
        let reply = reply.unwrap_or_else(|e| panic!("{size} bytes: {e}"));
        assert_eq!(reply.body, body, "{size} bytes");
    }
}

/// The default handshake budget: three attempts of 5 s.
fn default_handshake(cfg: MeshNodeConfig) -> MeshNodeConfig {
    cfg.with_handshake(3, Duration::from_secs(5))
}

/// Lose the first `lost` datagrams `[from the dialer, from the responder]`
/// of a routed dial at the default handshake timeout; return how long the
/// dial took.
async fn dial_losing(lost: [u32; 2]) -> Duration {
    let x = build(&Ident::generate(), default_handshake).await;
    let a = build(&Ident::generate(), default_handshake).await;
    a.start();
    let link = Link::new(x.local_addr(), a.local_addr()).await;
    for (slot, n) in link.state.lose_next.iter().zip(lost) {
        slot.store(n, Ordering::Release);
    }
    let t0 = Instant::now();
    join_running(&x, &a, &link).await;
    t0.elapsed()
}

/// One lost handshake datagram costs a short resend, not the attempt's whole
/// timeout (5 s at defaults). A lost msg1 is sent again; a lost msg2 is sent
/// again by the responder when the msg1 is, instead of the copy being dropped
/// as a replay and the next attempt having to displace the half-open session.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lost_handshake_datagram_costs_a_short_resend() {
    let msg1 = dial_losing([1, 0]).await;
    let msg2 = dial_losing([0, 1]).await;
    let both = dial_losing([1, 1]).await;
    eprintln!("[reconnect] lost_datagram msg1={msg1:?} msg2={msg2:?} both={both:?}");
    assert!(msg1 < Duration::from_millis(200), "lost msg1: {msg1:?}");
    assert!(msg2 < Duration::from_millis(200), "lost msg2: {msg2:?}");
    assert!(both < Duration::from_millis(400), "lost both: {both:?}");
}

/// The same for the proof of identity that follows. And when the peer's
/// answers to the proof itself are lost, it has used up its challenge: repeats
/// are refused, and the exchange starts over while there is time.
///
/// RED against three copies at fixed thirds of a quarter of the budget: a lost
/// answer cost 167 ms, and half a second without any failed the proof.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lost_answer_does_not_fail_the_proof_of_identity() {
    let a = build(&Ident::generate(), same).await;
    let b = build(&Ident::generate(), same).await;
    let link = Link::new(a.local_addr(), b.local_addr()).await;
    pair(&a, &b, &link).await;
    a.prove_identity_to(b.node_id()).await.expect("no loss");

    let lose = |n| link.state.lose_next[1].store(n, Ordering::Release);
    let t0 = Instant::now();
    lose(1);
    a.prove_identity_to(b.node_id()).await.expect("one lost");
    let one = t0.elapsed();

    // The answer with the challenge is through after two trips, and the first
    // verdict leaves after three. None gets through for a while.
    let t0 = Instant::now();
    let (proof, ()) = tokio::join!(a.prove_identity_to(b.node_id()), async {
        tokio::time::sleep(ONE_WAY * 5 / 2).await;
        lose(u32::MAX);
        tokio::time::sleep(Duration::from_millis(450)).await;
        lose(0);
    });
    eprintln!("[reconnect] proof one={one:?} verdicts={:?}", t0.elapsed());
    proof.expect("no verdict for 450 ms");
    assert!(one < Duration::from_millis(150), "one lost: {one:?}");
}

/// A dial already running when its path comes back completes within about one
/// resend interval (1 s at most), not at its next 5 s attempt.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dial_in_flight_completes_soon_after_the_path_heals() {
    let x = build(&Ident::generate(), default_handshake).await;
    let a = build(&Ident::generate(), default_handshake).await;
    a.start();
    let link = Link::new(x.local_addr(), a.local_addr()).await;
    link.cut();
    let dial = {
        let (x, a, link) = (x.clone(), a.clone(), link.clone());
        tokio::spawn(async move {
            join_running(&x, &a, &link).await;
            Instant::now()
        })
    };
    tokio::time::sleep(Duration::from_millis(2_000)).await;
    link.heal();
    let healed = Instant::now();
    let took = dial.await.expect("dial") - healed;
    eprintln!("[reconnect] dial_across_heal {took:?}");
    assert!(
        took < Duration::from_millis(1_700),
        "{took:?} after the heal"
    );
}

/// The link drops for less than the failure detector's verdict (3 ×
/// session_timeout) and comes back. Nothing was torn down, so the floor
/// is one round trip after the heal. Reliable packets in flight at the cut
/// (here the setup's aborted probe calls) used to leave a sequence gap per
/// stream that closed only after a NACK round trip each, request stream
/// then reply stream (96 ms here); since slice 6 they ride the first fresh
/// packet on their stream.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn short_drop() {
    let Adjacent { a, link, .. } = adjacent(same).await;
    link.cut();
    tokio::time::sleep(scaled(Duration::from_secs(30))).await; // one session_timeout
    link.heal();
    let t0 = Instant::now();
    let call = time_to_call_service(&a, "echo", Duration::from_secs(5)).await;
    eprintln!("[reconnect] short_drop call={}", ms(call));
    let call = call.expect("a short drop recovers");
    // One round trip (31 ms on this harness), with headroom.
    assert!(
        call < Duration::from_millis(75),
        "short drop regressed: {call:?} after heal ({:?} since t0)",
        t0.elapsed()
    );
}

/// The link drops for longer than the failure verdict, so both ends tear
/// down the other's pin and capability entries, then it comes back on the
/// same session. Slice 1: the recovery reinstalls the recovered peer's held
/// union and each side resends its announcement whole, which re-pins it.
/// Before slice 1 the capability never came back (B's keep-alive sends no
/// part while its set is unchanged) and the dead-peer sweep later dropped
/// the session.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn long_drop() {
    let Adjacent { a, b, link, .. } = adjacent(same).await;
    let pinned_before = a.peer_entity_id(b.node_id());
    link.cut();
    // Past 3 × session_timeout plus a heartbeat tick for the sweep.
    tokio::time::sleep(scaled(Duration::from_secs(30)) * 4).await;
    let evicted = !a.find_service_nodes("echo").contains(&b.node_id());
    let unpinned = a.peer_entity_id(b.node_id()).is_none();
    link.heal();
    let t0 = Instant::now();
    let call = time_to_call_service(&a, "echo", Duration::from_secs(5)).await;
    let pin = time_until(Duration::from_secs(2), || {
        a.peer_entity_id(b.node_id()) == pinned_before
    })
    .await
    .map(|_| t0.elapsed());
    eprintln!(
        "[reconnect] long_drop evicted={evicted} unpinned={unpinned} call={} pin={}",
        ms(call),
        ms(pin)
    );
    assert!(
        evicted && unpinned,
        "precondition: the outage outlasted the failure verdict"
    );
    assert!(pin.is_some(), "the recovery re-pins the recovered peer");
    let call = call.expect("a long drop recovers");
    // The recovery fires on the first heartbeat after the heal (up to one
    // heartbeat_interval, 100 ms here), then the union is reinstalled at
    // the parts plane's next tick. Floor: 2 × ONE_WAY; noticing the heal
    // without waiting for a heartbeat tick is slice 6.
    assert!(
        call < scaled(Duration::from_secs(5)) * 4,
        "long drop regressed: {call:?}"
    );
}

/// What a peer sends is as good a sign of life as a heartbeat, also if the
/// timeout is short: none of B's heartbeats comes here, and while it calls A
/// does not take it for failed, and keeps its route to it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_peer_that_keeps_calling_is_alive_without_heartbeats() {
    let timeout = Duration::from_millis(200);
    let a = |cfg: MeshNodeConfig| {
        cfg.with_heartbeat_interval(Duration::from_millis(50))
            .with_session_timeout(timeout)
    };
    let b = |cfg: MeshNodeConfig| cfg.with_heartbeat_interval(Duration::from_secs(600));
    let a = build(&Ident::generate(), a).await;
    let b = build(&Ident::generate(), b).await;
    let link = Link::new(a.local_addr(), b.local_addr()).await;
    pair(&a, &b, &link).await;
    serve(&a, "echo").await;
    let ready = time_to_call_service(&b, "echo", Duration::from_secs(5)).await;
    assert!(ready.is_some());

    let failed = || a.failure_detector().status(b.node_id()) == NodeStatus::Failed;
    let routed = || a.router().routing_table().lookup(b.node_id()).is_some();
    let until = Instant::now() + 10 * timeout;
    while Instant::now() < until {
        let body = Bytes::from_static(b"x");
        let call = b.call_service("echo", body, opts(Duration::from_secs(1)));
        call.await.expect("call");
        assert!(!failed(), "b is calling");
        assert!(routed(), "and can be called");
        tokio::time::sleep(timeout / 10).await;
    }
    // And once it says nothing it is not.
    assert!(time_until(20 * timeout, failed).await.is_some());
}

/// Only A takes the other for failed, as when B's computer is too busy to say a
/// word, or its datagrams are lost. B hears A all the time, so it does not know
/// that A has dropped its identity and what it serves.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failure_that_only_one_side_saw_is_recovered_from() {
    // No keep-alive within the test: it would mend this by itself.
    let quiet =
        |cfg: MeshNodeConfig| cfg.with_capability_reannounce_interval(Duration::from_secs(600));
    let Adjacent { a, b, link, .. } = adjacent(quiet).await;
    serve(&a, "a-echo").await;
    let ready = time_to_call_service(&b, "a-echo", Duration::from_secs(3)).await;
    assert!(ready.is_some());
    // Past what a new session and a new set are told again.
    tokio::time::sleep(Duration::from_secs(3)).await;
    let pin = a.peer_entity_id(b.node_id());
    assert!(pin.is_some());

    link.state.lose_next[1].store(u32::MAX, Ordering::Release);
    let failed = time_until(Duration::from_secs(5), || {
        a.peer_entity_id(b.node_id()).is_none()
    });
    assert!(failed.await.is_some(), "a took b for failed");
    let to_b = b.failure_detector().status(a.node_id());
    assert_ne!(to_b, NodeStatus::Failed, "b did not fail a");
    link.state.lose_next[1].store(0, Ordering::Release);

    let pinned = time_until(Duration::from_secs(3), || {
        a.peer_entity_id(b.node_id()) == pin
    })
    .await;
    let call = time_to_call_service(&a, "echo", Duration::from_secs(3)).await;
    let back = time_to_call_service(&b, "a-echo", Duration::from_secs(3)).await;
    eprintln!(
        "[reconnect] one_sided pin={} call={} back={}",
        ms(pinned),
        ms(call),
        ms(back)
    );
    assert!(pinned.is_some(), "a knows again who b is");
    assert!(call.is_some(), "and what it serves");
    assert!(back.is_some(), "and answers it");
}

/// B's NAT mapping moves: A sees B's traffic from a new source but keeps
/// sending to the old one, so the link is one-way. Slice 6: A keeps B
/// attached, so B's next authenticated packet from the new source cues a
/// redial there; the handshake completes only with B's own key, so a forged
/// source could not move the session. Floor: B's next packet (its keep-alive
/// cadence; the NAT gives B no signal) plus one handshake.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_kept_peers_nat_rebind_is_followed() {
    let Adjacent { a, b, link, .. } = adjacent(same).await;
    assert!(a.keep_attached(b.node_id()));
    link.rebind_b().await;
    let t0 = Instant::now();
    let call = time_to_call_service(&a, "echo", Duration::from_secs(3)).await;
    eprintln!(
        "[reconnect] nat_rebind_kept call={} ({}ms)",
        ms(call),
        t0.elapsed().as_millis()
    );
    let call = call.expect("a follows b to its new address");
    // B's next heartbeat cues the redial at once, but B's session with A
    // was in use moments before the rebind: B's C3 busy gate defers the
    // rotation until it has been silent for three heartbeats (300 ms here,
    // 15 s at defaults), and the first copy of A's msg1 after that gets in
    // (slice 8: at most 1 s later).
    assert!(
        call < Duration::from_secs(1)
            + scaled(Duration::from_secs(5)) * 3
            + Duration::from_millis(500),
        "rebind recovery regressed: {call:?}"
    );
}

/// An unkept peer's rebind is still not repaired by the node that sees it:
/// only a peer this node keeps attached (it holds the peer's Noise key) is
/// redialed at its new address.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unkept_peers_nat_rebind_is_not_repaired() {
    let Adjacent { a, link, .. } = adjacent(same).await;
    link.rebind_b().await;
    let call = time_to_call_service(&a, "echo", Duration::from_secs(2)).await;
    eprintln!("[reconnect] nat_rebind_unkept call={}", ms(call));
    assert!(call.is_none(), "an unkept peer is not followed");
}

/// B registers a second capability right after its first broadcast.
/// Before slice 1, `min_announce_interval` held it until the window ended
/// (200 ms here, 10 s at defaults); the burst allowance sends it at once.
/// Floor: one-way delay plus the receiver's union rebuild.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn late_registration() {
    let Adjacent { a, b, .. } = adjacent(same).await;
    // `adjacent` announced `echo`; the window is open now.
    let t0 = Instant::now();
    std::mem::forget(b.serve_rpc("echo-late", Arc::new(Echo)).expect("serve_rpc"));
    let view = time_until(Duration::from_secs(5), || {
        a.find_service_nodes("echo-late").contains(&b.node_id())
    })
    .await;
    eprintln!(
        "[reconnect] late_registration view={} (t0 {}ms ago)",
        ms(view),
        t0.elapsed().as_millis()
    );
    let view = view.expect("a late registration is advertised");
    assert!(
        view < scaled(Duration::from_secs(10)) / 2,
        "a late registration waited for the announce window again: {view:?}"
    );
}

/// Slice 4: a routed session is born authenticated in both directions.
/// Neither node ever announces anything, which used to leave each without
/// the other's pin until an announcement or an identity-proof exchange
/// (and a first call paying the corrective round trips for it). Now the
/// initiator pins the responder from the identity its msg2 signed over the
/// initiator's ephemeral, and the responder pins the initiator from the
/// restart proof in its msg1.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_routed_session_is_born_with_both_pins() {
    let x = build(&Ident::generate(), first_boot).await;
    let y = build(&Ident::generate(), same).await;
    let link = Link::new(x.local_addr(), y.local_addr()).await;
    x.start();
    y.start();
    x.connect_via(link.b_as_seen_by_a(), y.public_key(), y.node_id())
        .await
        .expect("routed handshake");
    assert_eq!(
        x.peer_entity_id(y.node_id()).as_ref(),
        Some(y.entity_id()),
        "the initiator pinned the responder when its connect returned"
    );
    let pinned = time_until(Duration::from_millis(500), || {
        y.peer_entity_id(x.node_id()).as_ref() == Some(x.entity_id())
    })
    .await;
    eprintln!("[reconnect] born_pins responder_pin={}", ms(pinned));
    assert!(
        pinned.is_some_and(|t| t < Duration::from_millis(50)),
        "the responder pinned the initiator at install: {pinned:?}"
    );
}

/// Slice 4: the restarted node learns its neighbour's capabilities as soon
/// as its own first packet reaches the neighbour. The neighbour's push to a
/// peer that attached to it through a single-hop routed handshake used to
/// wait a fixed settle (250 ms) so it could not overtake the initiator's
/// install; the initiator's first authenticated packet now proves the
/// install, and the push goes then.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restarted_node_sees_its_neighbours_capabilities_at_once() {
    let Adjacent {
        a,
        b,
        b_ident,
        link,
    } = adjacent(first_boot).await;
    serve(&a, "a-echo").await;
    let (b2, _) = restart(&b, &b_ident, &link, &["echo"], second_boot).await;
    let t0 = Instant::now();
    b2.connect_via(link.a_as_seen_by_b(), a.public_key(), a.node_id())
        .await
        .expect("redial");
    let call = time_to_call_service(&b2, "a-echo", Duration::from_secs(5))
        .await
        .map(|_| t0.elapsed());
    eprintln!("[reconnect] restarted_sees_neighbour call={}", ms(call));
    let call = call.expect("the restarted node calls its neighbour's capability");
    assert!(
        call < Duration::from_millis(250),
        "the neighbour's push waited for the settle again: {call:?}"
    );
}

/// Slice 5: a restarted process that registers its handlers before it
/// starts advertises a complete set from its first packet, so no caller is
/// ever answered `NotFound` for a capability it still saw in the old
/// process's announcement. (The peer-store redial runs on `start`, and the
/// session push carries whatever is registered at that moment.)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn handlers_registered_before_start_leave_no_not_found_window() {
    use net::adapter::net::mesh_rpc::RpcError;
    let dir = tempfile::tempdir().expect("tempdir");
    let store = dir.path().join("peers");
    let a = build(&Ident::generate(), same).await;
    let b_ident = Ident::generate();
    let with_store = {
        let store = store.clone();
        move |cfg: MeshNodeConfig| cfg.with_peer_store(store.clone())
    };
    let b = build(&b_ident, with_store.clone()).await;
    let link = Link::new(b.local_addr(), a.local_addr()).await;
    pair(&b, &a, &link).await;
    serve(&b, "echo").await;
    assert!(time_to_call_service(&a, "echo", Duration::from_secs(5))
        .await
        .is_some());

    link.cut();
    b.shutdown().await.expect("shutdown");
    tokio::time::sleep(ONE_WAY * 2).await;
    let b2 = build(&b_ident, with_store).await;
    // Ready before start: the handler exists before any peer can hear of
    // this process.
    serve(&b2, "echo").await;
    link.state.targets.lock()[0] = b2.local_addr();
    link.heal();
    b2.start();

    let start = Instant::now();
    let (mut ok, mut not_found) = (0u32, 0u32);
    while start.elapsed() < Duration::from_millis(800) {
        match a
            .call_service(
                "echo",
                Bytes::from_static(b"x"),
                opts(Duration::from_millis(200)),
            )
            .await
        {
            Ok(_) => ok += 1,
            // 0x0001 is `RpcStatus::NotFound`.
            Err(RpcError::ServerError { status: 0x0001, .. }) => not_found += 1,
            Err(_) => {}
        }
    }
    eprintln!("[reconnect] ready_before_start ok={ok} not_found={not_found}");
    assert_eq!(
        not_found, 0,
        "a caller was told NotFound during the restart"
    );
    assert!(ok > 0, "the restarted node served");
}
