//! A node finds out how large a datagram the path to each peer takes, and what
//! it sends keeps to that.
//!
//! The path is a wire between two nodes that does what IP does: a datagram that
//! is too large for it arrives, in pieces, unless it is a probe that must not be
//! cut up. That one is lost.

#![cfg(feature = "net")]

use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use net::adapter::net::{
    EntityKeypair, MeshNode, MeshNodeConfig, Reliability, StreamConfig, DEFAULT_MAX_DATAGRAM_BYTES,
};
use tokio::net::UdpSocket;

const STREAM: u64 = 0x4000_0000_0000_0001;
const SESSION_PROBE: u16 = 0x0A03;
/// The largest packet without a routing header.
const FULL: usize = 8_192;

struct Wire {
    takes: AtomicUsize,
    /// The largest datagram that was no probe.
    largest: AtomicUsize,
    /// Lose that many of the next large ones.
    lose: AtomicUsize,
}

impl Wire {
    fn new(takes: usize) -> Arc<Self> {
        Arc::new(Self {
            takes: AtomicUsize::new(takes),
            largest: AtomicUsize::new(0),
            lose: AtomicUsize::new(0),
        })
    }

    async fn before(self: &Arc<Self>, b: SocketAddr) -> SocketAddr {
        let bind = async || Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
        let (faces_a, faces_b) = (bind().await, bind().await);
        let addr = faces_a.local_addr().unwrap();
        let a = Arc::new(parking_lot::Mutex::new(None));
        for forth in [true, false] {
            let (wire, a) = (self.clone(), a.clone());
            let (from, to) = if forth {
                (faces_a.clone(), faces_b.clone())
            } else {
                (faces_b.clone(), faces_a.clone())
            };
            tokio::spawn(async move {
                let mut buf = vec![0u8; 65_536];
                loop {
                    let Ok((n, source)) = from.recv_from(&mut buf).await else {
                        continue;
                    };
                    if forth {
                        *a.lock() = Some(source);
                    }
                    let packet = &buf[..n];
                    if is_probe(packet) {
                        if n > wire.takes.load(Ordering::SeqCst) {
                            continue;
                        }
                    } else {
                        wire.largest.fetch_max(n, Ordering::SeqCst);
                        let less = |left: usize| left.checked_sub(1);
                        let (set, get) = (Ordering::SeqCst, Ordering::SeqCst);
                        if n > 1_000 && wire.lose.try_update(set, get, less).is_ok() {
                            continue;
                        }
                    }
                    let dest = if forth { Some(b) } else { *a.lock() };
                    if let Some(dest) = dest {
                        let _ = to.send_to(packet, dest).await;
                    }
                }
            });
        }
        addr
    }
}

/// Whether a packet, behind a routing header or not, is a probe.
fn is_probe(packet: &[u8]) -> bool {
    use net::adapter::net::{NetHeader, HEADER_SIZE, ROUTING_HEADER_SIZE};
    let inner = if packet.starts_with(b"RT") {
        packet.get(ROUTING_HEADER_SIZE..).unwrap_or_default()
    } else {
        packet
    };
    (inner.get(..HEADER_SIZE).and_then(NetHeader::from_bytes))
        .is_some_and(|header| header.subprotocol_id == SESSION_PROBE)
}

fn config() -> MeshNodeConfig {
    MeshNodeConfig::new("127.0.0.1:0".parse().unwrap(), [0x42; 32])
        .with_heartbeat_interval(Duration::from_millis(200))
}

async fn node(config: MeshNodeConfig) -> Arc<MeshNode> {
    Arc::new(
        MeshNode::new(EntityKeypair::generate(), config)
            .await
            .expect("node"),
    )
}

/// Connect `a` to `b`, neither of which has started, at `addr`.
async fn connect(a: &Arc<MeshNode>, b: &Arc<MeshNode>, addr: SocketAddr) {
    let (accepting, a_id) = (b.clone(), a.node_id());
    let accept = tokio::spawn(async move { accepting.accept(a_id).await });
    a.connect(addr, b.public_key(), b.node_id())
        .await
        .expect("connect");
    accept.await.unwrap().expect("accept");
}

/// Two nodes with `wire` between them.
async fn pair(wire: &Arc<Wire>, config: MeshNodeConfig) -> (Arc<MeshNode>, Arc<MeshNode>) {
    let (a, b) = (node(config.clone()).await, node(config).await);
    connect(&a, &b, wire.before(b.local_addr()).await).await;
    a.start();
    b.start();
    (a, b)
}

/// The size that `node` has for `peer` becomes `size`.
async fn finds(node: &MeshNode, peer: u64, size: usize, within: Duration) {
    let end = Instant::now() + within;
    while node.datagram_size_towards(peer) != Some(size) {
        assert!(
            Instant::now() < end,
            "{:?} and not {size}",
            node.datagram_size_towards(peer)
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// Send much more than the window of a stream, so that most of it has to arrive.
async fn send_all(from: &MeshNode, to: u64, stream_id: u64) {
    let config = StreamConfig::new().with_reliability(Reliability::Reliable);
    let stream = from.open_stream(to, stream_id, config).expect("stream");
    let events: Vec<_> = (0..2_000).map(|_| Bytes::from(vec![7u8; 500])).collect();
    from.send_blocking(&stream, &events).await.expect("sent");
}

#[tokio::test]
async fn what_a_node_sends_keeps_to_what_the_path_takes() {
    let wire = Wire::new(1_472);
    let (a, b) = pair(&wire, config()).await;
    // The wire is on this host, so the nodes start with the most.
    finds(&a, b.node_id(), 1_472, Duration::from_secs(10)).await;
    finds(&b, a.node_id(), 1_472, Duration::from_secs(10)).await;
    wire.largest.store(0, Ordering::SeqCst);
    send_all(&a, b.node_id(), STREAM).await;
    let largest = wire.largest.load(Ordering::SeqCst);
    assert!(
        (1_000..=1_472).contains(&largest),
        "{largest} bytes in one datagram"
    );
}

#[tokio::test]
async fn a_path_that_shrinks_in_use_goes_on_working() {
    let wire = Wire::new(FULL);
    let (a, b) = pair(&wire, config()).await;
    finds(
        &a,
        b.node_id(),
        DEFAULT_MAX_DATAGRAM_BYTES,
        Duration::from_secs(5),
    )
    .await;
    // Long enough for an answer to have proven it.
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    let size = a.datagram_size_towards(b.node_id());
    assert_eq!(size, Some(DEFAULT_MAX_DATAGRAM_BYTES));
    // A path that shrinks loses packets, and that makes the node ask again.
    wire.takes.store(1_300, Ordering::SeqCst);
    wire.lose.store(20, Ordering::SeqCst);
    send_all(&a, b.node_id(), STREAM).await;
    finds(&a, b.node_id(), 1_232, Duration::from_secs(10)).await;
    // What was lost goes out again as it was, and IP cuts it up.
    let end = Instant::now() + Duration::from_secs(10);
    loop {
        wire.largest.store(0, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(500)).await;
        if wire.largest.load(Ordering::SeqCst) <= 1_232 {
            break;
        }
        assert!(Instant::now() < end, "large packets go on");
    }
    send_all(&a, b.node_id(), STREAM + 1).await;
    assert!(wire.largest.load(Ordering::SeqCst) <= 1_232);
}

#[tokio::test]
async fn the_search_goes_through_a_relay_to_the_far_end() {
    // Between the relay and the far end, where the near end cannot see it.
    let wire = Wire::new(1_472);
    let (near, relay, far) = (
        node(config()).await,
        node(config()).await,
        node(config()).await,
    );
    connect(&relay, &far, wire.before(far.local_addr()).await).await;
    connect(&near, &relay, relay.local_addr()).await;
    for node in [&near, &relay, &far] {
        node.start();
    }
    near.connect_via(relay.local_addr(), far.public_key(), far.node_id())
        .await
        .expect("connect through the relay");
    finds(&near, far.node_id(), 1_472, Duration::from_secs(15)).await;
    wire.largest.store(0, Ordering::SeqCst);
    send_all(&near, far.node_id(), STREAM).await;
    let largest = wire.largest.load(Ordering::SeqCst);
    assert!((1_000..=1_472).contains(&largest), "{largest}");
}

#[tokio::test]
async fn it_can_be_turned_off() {
    let wire = Wire::new(1_472);
    let (a, b) = pair(&wire, config().with_find_datagram_size(false)).await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(
        a.datagram_size_towards(b.node_id()),
        Some(DEFAULT_MAX_DATAGRAM_BYTES)
    );
    send_all(&a, b.node_id(), STREAM).await;
    assert!(wire.largest.load(Ordering::SeqCst) > 4_000);
}

/// The same over real links, with what the kernel makes of them.
///
/// Needs Linux, `ip`, and the right to make networks (`CAP_NET_ADMIN` and
/// `CAP_SYS_ADMIN`), so it only runs when asked to:
/// `cargo test --test path_size -- --ignored`.
#[cfg(target_os = "linux")]
mod links {
    use super::*;
    use std::os::fd::AsRawFd;
    use std::process::Command;

    fn ip(args: &str) {
        let done = Command::new("ip").args(args.split(' ')).status();
        assert!(done.expect("ip").success(), "ip {args}");
    }

    /// Networks `near` and `far`, joined by `relay`, which has a link to each.
    /// They are gone when this is.
    struct Links;

    impl Links {
        fn new() -> Self {
            for name in ["near", "relay", "far"] {
                ip(&format!("netns add {name}"));
                ip(&format!("-n {name} link set lo up"));
            }
            for (name, net) in [("near", 1), ("far", 2)] {
                ip(&format!("link add {name} type veth peer name to{name}"));
                ip(&format!("link set {name} netns {name}"));
                ip(&format!("link set to{name} netns relay"));
                ip(&format!("-n {name} addr add 10.9.{net}.2/24 dev {name}"));
                ip(&format!("-n relay addr add 10.9.{net}.1/24 dev to{name}"));
                ip(&format!("-n {name} link set {name} up"));
                ip(&format!("-n relay link set to{name} up"));
            }
            Self
        }

        fn mtu(&self, name: &str, mtu: u32) {
            ip(&format!("-n {name} link set {name} mtu {mtu}"));
            ip(&format!("-n relay link set to{name} mtu {mtu}"));
        }
    }

    impl Drop for Links {
        fn drop(&mut self) {
            for name in ["near", "relay", "far"] {
                let _ = Command::new("ip").args(["netns", "del", name]).status();
            }
        }
    }

    /// A node with its socket in the network `name`.
    fn node_in(name: &str, addr: &str) -> Arc<MeshNode> {
        extern "C" {
            fn setns(fd: std::ffi::c_int, kind: std::ffi::c_int) -> std::ffi::c_int;
        }
        let runtime = tokio::runtime::Handle::current();
        let (path, addr) = (format!("/run/netns/{name}"), addr.parse().unwrap());
        // A thread stays in the network that it has entered, so it gets one of
        // its own.
        std::thread::spawn(move || {
            let network = std::fs::File::open(path).expect("network");
            // SAFETY: the file is open for the whole call, and only this thread,
            // which ends right after, changes networks.
            assert_eq!(unsafe { setns(network.as_raw_fd(), 0) }, 0);
            let config = MeshNodeConfig::new(addr, [0x42; 32])
                .with_heartbeat_interval(Duration::from_millis(200));
            runtime.block_on(node(config))
        })
        .join()
        .expect("node")
    }

    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "needs Linux and the right to make networks"]
    async fn sizes_are_found_over_real_links_and_across_a_relay() {
        let links = Links::new();
        links.mtu("near", 9_000);
        links.mtu("far", 1_500);
        let near = node_in("near", "10.9.1.2:9000");
        let relay = node_in("relay", "0.0.0.0:9000");
        let far = node_in("far", "10.9.2.2:9000");
        let relay_seen_by_near = "10.9.1.1:9000".parse().unwrap();
        connect(&relay, &far, "10.9.2.2:9000".parse().unwrap()).await;
        connect(&near, &relay, relay_seen_by_near).await;
        for node in [&near, &relay, &far] {
            node.start();
        }
        near.connect_via(relay_seen_by_near, far.public_key(), far.node_id())
            .await
            .expect("connect through the relay");

        let within = Duration::from_secs(10);
        let most = DEFAULT_MAX_DATAGRAM_BYTES;
        finds(&near, relay.node_id(), most, within).await;
        finds(&relay, far.node_id(), 1_472, within).await;
        // The near end's own link takes more, and nobody tells it.
        finds(&near, far.node_id(), 1_472, within).await;
        finds(&far, near.node_id(), 1_472, within).await;
        send_all(&near, far.node_id(), STREAM).await;

        // Both links shrink while they are in use.
        links.mtu("near", 1_420);
        links.mtu("far", 1_300);
        let within = Duration::from_secs(25);
        finds(&near, relay.node_id(), 1_392, within).await;
        finds(&relay, far.node_id(), 1_232, within).await;
        finds(&near, far.node_id(), 1_232, within).await;
        send_all(&near, far.node_id(), STREAM + 1).await;
    }
}
