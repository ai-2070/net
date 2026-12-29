//! Federation phase 1 — blob transfer over router streams.
//!
//! Two paired `MeshNode`s. A stores a chunk and serves blob transfer;
//! B fetches it via `transfer_fetch_chunk`. The bytes move over a
//! reliable, scheduled router stream (the FairScheduler transport) —
//! NOT RedEX replication, NOT nRPC. Control rides a
//! `SUBPROTOCOL_BLOB_TRANSFER` packet; data rides the reliable stream
//! and is diverted to the engine by the transfer stream-id convention.
//!
//! Run: `cargo test --features dataforts --test blob_transfer`

#![cfg(feature = "dataforts")]

use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use net::adapter::net::behavior::capability::CapabilitySet;
use net::adapter::net::dataforts::blob::{BlobAdapter, BlobRef, MeshBlobAdapter};
use net::adapter::net::redex::Redex;
use net::adapter::net::{EntityKeypair, MeshNode, MeshNodeConfig, SocketBufferConfig};

const PSK: [u8; 32] = [0x42u8; 32];
/// macOS refuses 8 MiB.
const SOCKET_BUF: usize = 4 * 1024 * 1024;

fn test_config() -> MeshNodeConfig {
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let mut cfg = MeshNodeConfig::new(addr, PSK)
        .with_heartbeat_interval(Duration::from_millis(200))
        .with_session_timeout(Duration::from_secs(15))
        .with_handshake(3, Duration::from_secs(2));
    cfg.socket_buffers = SocketBufferConfig {
        send_buffer_size: SOCKET_BUF,
        recv_buffer_size: SOCKET_BUF,
    };
    cfg
}

async fn build_node() -> Arc<MeshNode> {
    let cfg = test_config();
    let keypair = EntityKeypair::generate();
    Arc::new(MeshNode::new(keypair, cfg).await.expect("MeshNode::new"))
}

async fn handshake(a: &Arc<MeshNode>, b: &Arc<MeshNode>) {
    let a_id = a.node_id();
    let b_id = b.node_id();
    let b_pub = *b.public_key();
    let b_addr = b.local_addr();
    let b_clone = b.clone();
    let accept = tokio::spawn(async move { b_clone.accept(a_id).await });
    a.connect(b_addr, &b_pub, b_id).await.expect("connect");
    accept.await.expect("accept task").expect("accept");
    a.start();
    b.start();
}

fn payload(len: usize) -> Vec<u8> {
    (0..len).map(|i| (i % 251) as u8).collect()
}

fn small_ref(bytes: &[u8]) -> ([u8; 32], BlobRef) {
    let hash: [u8; 32] = blake3::hash(bytes).into();
    (
        hash,
        BlobRef::small("mesh://transfer", hash, bytes.len() as u64),
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn transfer_fetch_chunk_round_trip() {
    let node_a = build_node().await;
    let node_b = build_node().await;
    // B (requester) connects to A (holder).
    handshake(&node_b, &node_a).await;
    let a_id = node_a.node_id();

    // A holds the chunk; B's adapter starts empty.
    let redex_a = Arc::new(Redex::new());
    let adapter_a = Arc::new(MeshBlobAdapter::new("a", redex_a));
    let redex_b = Arc::new(Redex::new());
    let adapter_b = Arc::new(MeshBlobAdapter::new("b", redex_b));

    // Both install the engine (A to serve, B to receive + reassemble).
    node_a.serve_blob_transfer(adapter_a.clone());
    node_b.serve_blob_transfer(adapter_b.clone());

    // ~50 KiB chunk → ~7 data packets (one per ~8000-byte frame).
    let bytes = payload(50_000);
    let (hash, blob_ref) = small_ref(&bytes);
    adapter_a.store(&blob_ref, &bytes).await.expect("A store");

    // B pulls the chunk over the stream transport.
    let got = node_b
        .transfer_fetch_chunk(a_id, hash)
        .await
        .expect("B transfer_fetch_chunk");
    assert_eq!(
        got.as_ref(),
        bytes.as_slice(),
        "transferred chunk must match byte-for-byte",
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn transfer_fetch_chunk_large_exercises_window_refill() {
    // 2 MiB ≫ the 64 KiB tx-credit window, so the send loop fills the
    // window, blocks on Backpressure, and resumes on receiver
    // StreamWindow grants — exercising flow control + ~260 packets
    // through the scheduler. This is the regime the per-chunk
    // replication path couldn't deliver.
    let node_a = build_node().await;
    let node_b = build_node().await;
    handshake(&node_b, &node_a).await;
    let a_id = node_a.node_id();

    let redex_a = Arc::new(Redex::new());
    let adapter_a = Arc::new(MeshBlobAdapter::new("a", redex_a));
    let redex_b = Arc::new(Redex::new());
    let adapter_b = Arc::new(MeshBlobAdapter::new("b", redex_b));
    node_a.serve_blob_transfer(adapter_a.clone());
    node_b.serve_blob_transfer(adapter_b);

    let bytes = payload(2 * 1024 * 1024);
    let (hash, blob_ref) = small_ref(&bytes);
    adapter_a.store(&blob_ref, &bytes).await.expect("A store");

    let got = node_b
        .transfer_fetch_chunk(a_id, hash)
        .await
        .expect("B transfer_fetch_chunk (2 MiB)");
    assert_eq!(got.len(), bytes.len(), "length match");
    assert_eq!(got.as_ref(), bytes.as_slice(), "2 MiB chunk byte-for-byte");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn transfer_fetch_chunk_discovered_finds_the_holder() {
    // B is connected to two peers: A holds the chunk, C does not. B
    // fetches by hash alone (no named holder) and discovery probes its
    // peers until one serves it — A's bytes come back, C's prompt
    // NotFound is just skipped.
    let node_a = build_node().await;
    let node_b = build_node().await;
    let node_c = build_node().await;
    // B (requester) connects to both A (holder) and C (non-holder).
    handshake(&node_b, &node_a).await;
    handshake(&node_b, &node_c).await;
    let a_id = node_a.node_id();

    let redex_a = Arc::new(Redex::new());
    let adapter_a = Arc::new(MeshBlobAdapter::new("a", redex_a));
    let redex_b = Arc::new(Redex::new());
    let adapter_b = Arc::new(MeshBlobAdapter::new("b", redex_b));
    let redex_c = Arc::new(Redex::new());
    let adapter_c = Arc::new(MeshBlobAdapter::new("c", redex_c));
    node_a.serve_blob_transfer(adapter_a.clone());
    node_b.serve_blob_transfer(adapter_b);
    node_c.serve_blob_transfer(adapter_c);

    // Only A holds the chunk.
    let bytes = payload(40_000);
    let (hash, blob_ref) = small_ref(&bytes);
    adapter_a.store(&blob_ref, &bytes).await.expect("A store");
    let _ = a_id;

    let got = node_b
        .transfer_fetch_chunk_discovered(hash)
        .await
        .expect("B discovers + fetches from whichever peer holds it");
    assert_eq!(
        got.as_ref(),
        bytes.as_slice(),
        "discovered chunk must match byte-for-byte",
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn transfer_fetch_chunk_discovered_none_hold_it() {
    // No connected peer holds the chunk → discovery exhausts its
    // candidates and returns NotFound (the caller fails over / errors).
    let node_a = build_node().await;
    let node_b = build_node().await;
    handshake(&node_b, &node_a).await;

    let redex_a = Arc::new(Redex::new());
    let adapter_a = Arc::new(MeshBlobAdapter::new("a", redex_a));
    let redex_b = Arc::new(Redex::new());
    let adapter_b = Arc::new(MeshBlobAdapter::new("b", redex_b));
    node_a.serve_blob_transfer(adapter_a);
    node_b.serve_blob_transfer(adapter_b);

    let bytes = payload(2048);
    let (hash, _) = small_ref(&bytes);
    use net::adapter::net::dataforts::blob::BlobError;
    let err = node_b
        .transfer_fetch_chunk_discovered(hash)
        .await
        .expect_err("no peer holds it");
    assert!(matches!(err, BlobError::NotFound(_)), "got {err:?}");
}

/// A peer that never called `serve_blob_transfer` answers too. It used to
/// drop the request, which cost discovery its 10 s limit for each chunk.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_peer_that_serves_no_blobs_says_so_at_once() {
    let node_a = build_node().await;
    let node_b = build_node().await;
    handshake(&node_b, &node_a).await;
    node_b.serve_blob_transfer(Arc::new(MeshBlobAdapter::new("b", Arc::new(Redex::new()))));

    let (hash, _) = small_ref(&payload(2048));
    let asked = std::time::Instant::now();
    use net::adapter::net::dataforts::blob::BlobError;
    let err = node_b
        .transfer_fetch_chunk_discovered(hash)
        .await
        .expect_err("no peer holds it");
    assert!(matches!(err, BlobError::NotFound(_)), "got {err:?}");
    assert!(
        asked.elapsed() < std::time::Duration::from_secs(5),
        "took {:?}",
        asked.elapsed()
    );
}

/// Peers that have gone silent do not hold up the search for a holder, not
/// even when one of them served the last chunk. Each used to cost 10 s.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn silent_peers_do_not_hold_up_discovery() {
    let fetcher = build_node().await;
    fetcher.serve_blob_transfer(Arc::new(MeshBlobAdapter::new("f", Arc::new(Redex::new()))));
    let mut holders = Vec::new();
    for _ in 0..4 {
        let node = build_node().await;
        handshake(&fetcher, &node).await;
        let store = Arc::new(MeshBlobAdapter::new("h", Arc::new(Redex::new())));
        node.serve_blob_transfer(store.clone());
        holders.push((node, store));
    }
    let (first, second) = (payload(3_000), payload(4_000));
    let (first_hash, first_ref) = small_ref(&first);
    let (second_hash, second_ref) = small_ref(&second);
    holders[0].1.store(&first_ref, &first).await.expect("store");
    holders[3]
        .1
        .store(&second_ref, &second)
        .await
        .expect("store");

    let got = fetcher.transfer_fetch_chunk_discovered(first_hash).await;
    assert_eq!(got.expect("all peers answer").as_ref(), first);

    for (node, _) in &holders[..3] {
        fetcher.block_peer(node.local_addr());
    }
    let asked = std::time::Instant::now();
    let got = fetcher.transfer_fetch_chunk_discovered(second_hash).await;
    assert_eq!(got.expect("one peer still answers").as_ref(), second);
    assert!(
        asked.elapsed() < Duration::from_secs(5),
        "took {:?}",
        asked.elapsed()
    );
}

/// A whole blob is fetched several chunks at a time and arrives in order,
/// from a named holder and from whichever peer has it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_whole_blob_is_fetched_several_chunks_at_a_time() {
    use net::adapter::net::dataforts::blob::{fetch_blob, publish_blob_ref, BlobSource};

    let (holder, fetcher) = (build_node().await, build_node().await);
    handshake(&fetcher, &holder).await;
    let store = Arc::new(MeshBlobAdapter::new("h", Arc::new(Redex::new())));
    holder.serve_blob_transfer(store.clone());
    let engine =
        fetcher.serve_blob_transfer(Arc::new(MeshBlobAdapter::new("f", Arc::new(Redex::new()))));

    // Every chunk differs, and the last is short.
    let bytes: Vec<u8> = (0..18u32 * 1024 * 256 + 7)
        .flat_map(|n| n.to_le_bytes())
        .collect();
    let blob_ref = publish_blob_ref(&*store, "mesh://whole", &bytes)
        .await
        .expect("publish");
    assert_eq!(blob_ref.chunks().len(), 5);

    for source in [BlobSource::Holder(holder.node_id()), BlobSource::AnyPeer] {
        let mut most = 0;
        let fetch = fetch_blob(&fetcher, source, &blob_ref);
        tokio::pin!(fetch);
        let got = loop {
            tokio::select! {
                got = &mut fetch => break got,
                _ = tokio::time::sleep(Duration::from_millis(1)) => {
                    most = most.max(engine.list_pending().len());
                }
            }
        };
        assert!(got.expect("fetch") == bytes, "{source:?}: wrong bytes");
        assert!(most > 1, "{source:?}: {most} chunk at a time");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn transfer_fetch_chunk_not_found() {
    let node_a = build_node().await;
    let node_b = build_node().await;
    handshake(&node_b, &node_a).await;
    let a_id = node_a.node_id();

    let redex_a = Arc::new(Redex::new());
    let adapter_a = Arc::new(MeshBlobAdapter::new("a", redex_a));
    let redex_b = Arc::new(Redex::new());
    let adapter_b = Arc::new(MeshBlobAdapter::new("b", redex_b));
    node_a.serve_blob_transfer(adapter_a);
    node_b.serve_blob_transfer(adapter_b);

    // A doesn't hold this chunk → holder replies NotFound.
    let bytes = payload(1024);
    let (hash, _) = small_ref(&bytes);
    use net::adapter::net::dataforts::blob::BlobError;
    let err = node_b
        .transfer_fetch_chunk(a_id, hash)
        .await
        .expect_err("unheld chunk must error");
    assert!(matches!(err, BlobError::NotFound(_)), "got {err:?}");
}

/// Bug audit 2026-11-14 FABI-01: reinstalling the transfer engine (which
/// the C header allows) started an empty pending map. A fetch in flight
/// kept waiting on the old engine while its reply went to the new one,
/// which dropped the stream it did not know, so a healthy response never
/// settled the fetch. The replacement now takes over the pending fetches.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reinstalling_the_engine_keeps_an_in_flight_fetch_answerable() {
    let node_a = build_node().await;
    let node_b = build_node().await;
    handshake(&node_b, &node_a).await;
    let a_id = node_a.node_id();

    let adapter_a = Arc::new(MeshBlobAdapter::new("a", Arc::new(Redex::new())));
    let adapter_b = Arc::new(MeshBlobAdapter::new("b", Arc::new(Redex::new())));
    node_a.serve_blob_transfer(adapter_a.clone());
    let first = node_b.serve_blob_transfer(adapter_b.clone());

    // Large enough to be in flight for a while (window refills).
    let bytes = payload(2 * 1024 * 1024);
    let (hash, blob_ref) = small_ref(&bytes);
    adapter_a.store(&blob_ref, &bytes).await.expect("A store");

    let fetch = {
        let node_b = node_b.clone();
        tokio::spawn(async move { node_b.transfer_fetch_chunk(a_id, hash).await })
    };
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while first.list_pending().is_empty() {
        assert!(
            std::time::Instant::now() < deadline,
            "the fetch never registered"
        );
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    // Reinstall the same adapter mid-fetch.
    let second = node_b.serve_blob_transfer(adapter_b.clone());
    assert!(
        fetch.is_finished() || !second.list_pending().is_empty(),
        "the replacement engine must take over the in-flight fetch"
    );
    let got = tokio::time::timeout(Duration::from_secs(20), fetch)
        .await
        .expect("the fetch must settle, not wait out its timeout")
        .expect("fetch task panicked")
        .expect("the fetch must succeed across the reinstall");
    assert_eq!(got.len(), bytes.len());
    assert_eq!(got.as_ref(), bytes.as_slice());
}

/// BLOB-02: a chunk fetch abandoned by its caller (here a timeout shorter
/// than the transfer's own idle timeout, as discovery's probe is) leaves
/// no pending transfer behind in the engine.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_abandoned_chunk_fetch_leaves_no_pending_transfer() {
    let node_a = build_node().await;
    let node_b = build_node().await;
    handshake(&node_b, &node_a).await;
    let a_id = node_a.node_id();
    // B fetches; A does not hear it, so it never answers.
    node_a.block_peer(node_b.local_addr());
    let redex_b = Arc::new(Redex::new());
    let adapter_b = Arc::new(MeshBlobAdapter::new("b", redex_b));
    let engine_b = node_b.serve_blob_transfer(adapter_b);

    let (hash, _) = small_ref(b"nobody serves this");
    let outcome = tokio::time::timeout(
        Duration::from_millis(300),
        node_b.transfer_fetch_chunk(a_id, hash),
    )
    .await;
    assert!(outcome.is_err(), "precondition: the caller gave up first");
    assert!(
        engine_b.list_pending().is_empty(),
        "the abandoned fetch's pending transfer was released: {:?}",
        engine_b.list_pending().len()
    );
}

/// The requester closes its stream on a transfer's last packet. The holder
/// hears that the packet arrived all the same, so it is done with the stream
/// then, and does not resend to a peer that has everything until it gives up.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_holder_is_done_when_the_requester_is() {
    let node_a = build_node().await;
    let node_b = build_node().await;
    handshake(&node_b, &node_a).await;
    let (a_id, b_id) = (node_a.node_id(), node_b.node_id());
    let adapter_a = Arc::new(MeshBlobAdapter::new("a", Arc::new(Redex::new())));
    node_a.serve_blob_transfer(adapter_a.clone());
    node_b.serve_blob_transfer(Arc::new(MeshBlobAdapter::new("b", Arc::new(Redex::new()))));
    for n in 0..8u8 {
        let mut bytes = payload(300_000);
        bytes[0] = n;
        let (hash, blob_ref) = small_ref(&bytes);
        adapter_a.store(&blob_ref, &bytes).await.expect("A store");
        let got = node_b
            .transfer_fetch_chunk(a_id, hash)
            .await
            .expect("fetch");
        assert_eq!(got.as_ref(), bytes.as_slice());
    }
    // Giving up takes two and a half seconds at least.
    let serving = || {
        let streams = node_a.all_stream_stats(b_id);
        let transfers = streams.iter().filter(|(id, _)| id & (1 << 61) != 0);
        transfers.filter(|(id, _)| id & (1 << 48) == 0).count()
    };
    let deadline = std::time::Instant::now() + Duration::from_millis(1_500);
    while serving() > 0 {
        assert!(
            std::time::Instant::now() < deadline,
            "{} of 8 transfers still being served",
            serving()
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// A UDP link that delivers every datagram `delay_ms` after it was sent, in
/// order. The delay may change meanwhile. Returns where the one end finds `a`,
/// and where the other finds `b`.
async fn slow_link(
    a: SocketAddr,
    b: SocketAddr,
    delay_ms: &Arc<AtomicU64>,
) -> (SocketAddr, SocketAddr) {
    use tokio::net::UdpSocket;
    // Room for a whole window at once, or the link loses some of it.
    let bind = || async {
        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let buffer = socket2::SockRef::from(&socket);
        buffer.set_recv_buffer_size(SOCKET_BUF).unwrap();
        Arc::new(socket)
    };
    let (faces_a, faces_b) = (bind().await, bind().await);
    let addrs = (faces_b.local_addr().unwrap(), faces_a.local_addr().unwrap());
    for (from, to, dest) in [(faces_a.clone(), faces_b.clone(), b), (faces_b, faces_a, a)] {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let delay_ms = Arc::clone(delay_ms);
        tokio::spawn(async move {
            let mut buf = vec![0u8; 65_536];
            loop {
                // On Windows an earlier send to a closed port fails here.
                if let Ok((n, _)) = from.recv_from(&mut buf).await {
                    let delay = Duration::from_millis(delay_ms.load(Ordering::Relaxed));
                    let due = tokio::time::Instant::now() + delay;
                    if tx.send((due, buf[..n].to_vec())).is_err() {
                        return;
                    }
                }
            }
        });
        tokio::spawn(async move {
            while let Some((due, datagram)) = rx.recv().await {
                tokio::time::sleep_until(due).await;
                let _ = to.send_to(&datagram, dest).await;
            }
        });
    }
    addrs
}

/// Two nodes at the ends of a [`slow_link`] that know of each other.
async fn slow_pair(delay_ms: &Arc<AtomicU64>) -> (Arc<MeshNode>, Arc<MeshNode>) {
    let node_a = build_node().await;
    let node_b = build_node().await;
    let (a_seen_by_b, _) = slow_link(node_a.local_addr(), node_b.local_addr(), delay_ms).await;
    let (a_id, b_id) = (node_a.node_id(), node_b.node_id());
    let accept = {
        let node_a = node_a.clone();
        tokio::spawn(async move { node_a.accept(b_id).await })
    };
    node_b
        .connect(a_seen_by_b, node_a.public_key(), a_id)
        .await
        .expect("connect");
    accept.await.unwrap().expect("accept");
    node_a.start();
    node_b.start();
    node_b
        .announce_capabilities(CapabilitySet::new())
        .await
        .expect("announce");
    let heard = async {
        while !node_a.test_capability_fold_has(b_id) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(5), heard)
        .await
        .expect("A hears B's announcement");
    (node_a, node_b)
}

/// A steady path gets 20 ms longer while packets are on it. Nothing is lost, so
/// nothing is sent again.
///
/// The packets are few and small. A blob comes in bursts of up to a window,
/// and where the system allows a socket less buffer than it asks for, a burst
/// does lose packets. It also varies the round trip so much that the timeout
/// is long enough for the step by chance.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_step_in_the_delay_is_not_taken_for_loss() {
    use net::adapter::net::{Reliability, StreamConfig};

    const STREAM: u64 = 0x4000_0000_0000_0123;
    let one_way = Arc::new(AtomicU64::new(50));
    let (node_a, node_b) = slow_pair(&one_way).await;
    let inbox = node_b.open_stream_inbox(STREAM, 1024).expect("inbox");
    let config = StreamConfig::new().with_reliability(Reliability::Reliable);
    let stream = node_a
        .open_stream(node_b.node_id(), STREAM, config)
        .expect("stream");

    let stats = node_a.control_plane_stats();
    let resent = || stats.retransmit_packets_sent.load(Ordering::Relaxed);
    let before = resent();
    for n in 0..300u32 {
        if n == 200 {
            one_way.store(60, Ordering::Relaxed);
        }
        let event = Bytes::copy_from_slice(&n.to_le_bytes());
        node_a
            .send_on_stream(&stream, &[event])
            .await
            .expect("send");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    // Until the last acknowledgement had time to arrive, or to be missed.
    tokio::time::sleep(Duration::from_millis(400)).await;
    let arrived = std::iter::from_fn(|| inbox.try_recv()).count();
    assert_eq!(arrived, 300);
    assert_eq!(resent(), before);
}

/// The window of a transfer's stream grows while it is what holds the holder
/// back, once the requester has said that it makes room for that.
///
/// The blob is small, so that no burst of it is larger than the 208 KiB of
/// buffer that Linux allows a socket by default.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_chunk_fetch_outgrows_the_default_window_on_a_slow_link() {
    let (node_a, node_b) = slow_pair(&Arc::new(AtomicU64::new(30))).await;
    let a_id = node_a.node_id();

    let adapter_a = Arc::new(MeshBlobAdapter::new("a", Arc::new(Redex::new())));
    node_a.serve_blob_transfer(adapter_a.clone());
    node_b.serve_blob_transfer(Arc::new(MeshBlobAdapter::new("b", Arc::new(Redex::new()))));
    let fetch = async |bytes: Vec<u8>| {
        let (hash, blob_ref) = small_ref(&bytes);
        adapter_a.store(&blob_ref, &bytes).await.expect("A store");
        let started = std::time::Instant::now();
        let got = node_b.transfer_fetch_chunk(a_id, hash).await;
        assert_eq!(got.expect("fetch").as_ref(), bytes.as_slice());
        started.elapsed()
    };

    // What a round trip takes here, timers included.
    let mut round_trip = Duration::MAX;
    for n in 0..5 {
        round_trip = round_trip.min(fetch(vec![n; 100]).await);
    }
    let elapsed = fetch(payload(320 * 1024)).await;
    // 5 windows of 64 KiB, or 3 that double each time, and the timers of each.
    let round_trips = elapsed.as_secs_f64() / round_trip.as_secs_f64();
    assert!(
        round_trips < 5.0,
        "{round_trips:.1} round trips of {round_trip:?}"
    );
}

/// A lost request is sent again. It went out once and untracked, so losing
/// that one packet failed the fetch after 15 s of waiting for data that
/// nobody had been asked for.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lost_chunk_request_is_sent_again() {
    use net::adapter::net::dataforts::blob::is_transfer_stream_id;
    use net::adapter::net::NetHeader;
    use std::sync::atomic::AtomicUsize;

    let (node_a, node_b) = (build_node().await, build_node().await);
    let (a_id, b_id) = (node_a.node_id(), node_b.node_id());

    // A link that loses the first `to_lose` packets of B's transfers.
    let to_lose = Arc::new(AtomicUsize::new(0));
    let bind = async || Arc::new(tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap());
    let (faces_a, faces_b) = (bind().await, bind().await);
    let a_seen_by_b = faces_b.local_addr().unwrap();
    for (from, to, dest, lossy) in [
        (faces_b.clone(), faces_a.clone(), node_a.local_addr(), true),
        (faces_a, faces_b, node_b.local_addr(), false),
    ] {
        let to_lose = to_lose.clone();
        tokio::spawn(async move {
            let mut buf = vec![0u8; 65_536];
            loop {
                let Ok((n, _)) = from.recv_from(&mut buf).await else {
                    continue;
                };
                let of_a_transfer = NetHeader::from_bytes(&buf[..n])
                    .is_some_and(|header| is_transfer_stream_id(header.stream_id));
                let lost = lossy
                    && of_a_transfer
                    && to_lose
                        .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                        .is_ok();
                if !lost {
                    let _ = to.send_to(&buf[..n], dest).await;
                }
            }
        });
    }
    let accept = {
        let node_a = node_a.clone();
        tokio::spawn(async move { node_a.accept(b_id).await })
    };
    node_b
        .connect(a_seen_by_b, node_a.public_key(), a_id)
        .await
        .expect("connect");
    accept.await.unwrap().expect("accept");
    node_a.start();
    node_b.start();

    let adapter_a = Arc::new(MeshBlobAdapter::new("a", Arc::new(Redex::new())));
    node_a.serve_blob_transfer(adapter_a.clone());
    node_b.serve_blob_transfer(Arc::new(MeshBlobAdapter::new("b", Arc::new(Redex::new()))));
    let bytes = payload(100_000);
    let (hash, blob_ref) = small_ref(&bytes);
    adapter_a.store(&blob_ref, &bytes).await.expect("A store");

    // The request, and the first time it is sent again.
    to_lose.store(2, Ordering::SeqCst);
    let fetch = node_b.transfer_fetch_chunk(a_id, hash);
    let got = tokio::time::timeout(Duration::from_secs(8), fetch)
        .await
        .expect("asked again well before the idle limit");
    assert_eq!(got.expect("fetch").as_ref(), bytes.as_slice());
    assert_eq!(to_lose.load(Ordering::SeqCst), 0, "nothing was lost");
}

/// With a limit on its datagrams, nothing of a blob goes out in a larger one,
/// and lost ones are sent again as small as they were. The receiver keeps to
/// the default: it needs to know nothing of this.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_transfer_keeps_to_the_largest_datagram() {
    use net::adapter::net::dataforts::blob::is_transfer_stream_id;
    use net::adapter::net::NetHeader;
    use std::sync::atomic::AtomicUsize;

    const MOST: usize = 1_232;
    let holder = test_config().with_max_datagram_bytes(MOST);
    let holder = MeshNode::new(EntityKeypair::generate(), holder).await;
    let (node_a, node_b) = (Arc::new(holder.expect("holder")), build_node().await);
    let (a_id, b_id) = (node_a.node_id(), node_b.node_id());

    // The largest datagram of a transfer, and how many there were. Every
    // 50th of those from A is lost.
    let seen = Arc::new((AtomicUsize::new(0), AtomicUsize::new(0)));
    let bind = async || Arc::new(tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap());
    let (faces_a, faces_b) = (bind().await, bind().await);
    let a_seen_by_b = faces_b.local_addr().unwrap();
    for (from, to, dest, watched) in [
        (faces_a.clone(), faces_b.clone(), node_b.local_addr(), true),
        (faces_b, faces_a, node_a.local_addr(), false),
    ] {
        let seen = seen.clone();
        tokio::spawn(async move {
            let mut buf = vec![0u8; 65_536];
            loop {
                let Ok((n, _)) = from.recv_from(&mut buf).await else {
                    continue;
                };
                let of_a_transfer = NetHeader::from_bytes(&buf[..n])
                    .is_some_and(|header| is_transfer_stream_id(header.stream_id));
                if watched && of_a_transfer {
                    seen.0.fetch_max(n, Ordering::SeqCst);
                    if seen.1.fetch_add(1, Ordering::SeqCst) % 50 == 49 {
                        continue;
                    }
                }
                let _ = to.send_to(&buf[..n], dest).await;
            }
        });
    }
    let accept = {
        let node_a = node_a.clone();
        tokio::spawn(async move { node_a.accept(b_id).await })
    };
    node_b
        .connect(a_seen_by_b, node_a.public_key(), a_id)
        .await
        .expect("connect");
    accept.await.unwrap().expect("accept");
    node_a.start();
    node_b.start();

    let adapter_a = Arc::new(MeshBlobAdapter::new("a", Arc::new(Redex::new())));
    node_a.serve_blob_transfer(adapter_a.clone());
    node_b.serve_blob_transfer(Arc::new(MeshBlobAdapter::new("b", Arc::new(Redex::new()))));
    let bytes = payload(300_000);
    let (hash, blob_ref) = small_ref(&bytes);
    adapter_a.store(&blob_ref, &bytes).await.expect("A store");
    let fetch = node_b.transfer_fetch_chunk(a_id, hash);
    let got = tokio::time::timeout(Duration::from_secs(10), fetch).await;
    assert_eq!(got.expect("in time").expect("fetch").as_ref(), bytes);

    let (largest, count) = (&seen.0, &seen.1);
    let largest = largest.load(Ordering::SeqCst);
    // A routing header would still have fitted.
    assert_eq!(largest, MOST - 18, "full, and no fuller");
    assert!(count.load(Ordering::SeqCst) > bytes.len() / MOST);
}
