//! End-to-end integration tests for Net adapter.
//!
//! These tests verify the full Net transport flow including:
//! - Noise handshake (NKpsk0)
//! - Encrypted packet transmission
//! - Event serialization/deserialization
//! - Reliable and unreliable modes
//!
//! Run tests:
//!   cargo test --features net --test integration_net

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use net::adapter::net::{NetAdapterConfig, PacketFlags, ReliabilityConfig, StaticKeypair};
use net::adapter::Adapter;
use net::event::{batch_process_nonce, Batch, InternalEvent};
use tokio::net::UdpSocket;
use tokio::sync::Barrier;

/// Buffer size for tests (256 KB - small enough to work on any system)
const TEST_BUFFER_SIZE: usize = 256 * 1024;

/// Helper to create a matching initiator/responder pair
fn create_config_pair(
    initiator_port: u16,
    responder_port: u16,
) -> (NetAdapterConfig, NetAdapterConfig) {
    let psk = [0x42u8; 32];
    let responder_keypair = StaticKeypair::generate();

    let initiator_addr: SocketAddr = format!("127.0.0.1:{}", initiator_port).parse().unwrap();
    let responder_addr: SocketAddr = format!("127.0.0.1:{}", responder_port).parse().unwrap();

    let initiator_config = NetAdapterConfig::initiator(
        initiator_addr,
        responder_addr,
        psk,
        responder_keypair.public,
    )
    .with_handshake(3, Duration::from_secs(2))
    .with_heartbeat_interval(Duration::from_millis(500))
    .with_session_timeout(Duration::from_secs(5))
    .with_socket_buffers(TEST_BUFFER_SIZE, TEST_BUFFER_SIZE);

    let responder_config =
        NetAdapterConfig::responder(responder_addr, initiator_addr, psk, responder_keypair)
            .with_handshake(3, Duration::from_secs(2))
            .with_heartbeat_interval(Duration::from_millis(500))
            .with_session_timeout(Duration::from_secs(5))
            .with_socket_buffers(TEST_BUFFER_SIZE, TEST_BUFFER_SIZE);

    (initiator_config, responder_config)
}

/// Find available ports for testing
async fn find_available_ports() -> (u16, u16) {
    let sock1 = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let sock2 = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let port1 = sock1.local_addr().unwrap().port();
    let port2 = sock2.local_addr().unwrap().port();
    drop(sock1);
    drop(sock2);
    // Small delay to ensure ports are released
    tokio::time::sleep(Duration::from_millis(10)).await;
    (port1, port2)
}

#[tokio::test]
async fn test_net_handshake() {
    let (port1, port2) = find_available_ports().await;
    let (initiator_config, responder_config) = create_config_pair(port1, port2);

    let barrier = Arc::new(Barrier::new(2));

    // Spawn responder
    let responder_barrier = barrier.clone();
    let responder_handle = tokio::spawn(async move {
        let mut adapter = net::adapter::net::NetAdapter::new(responder_config).unwrap();
        responder_barrier.wait().await;
        adapter.init().await
    });

    // Spawn initiator
    let initiator_barrier = barrier.clone();
    let initiator_handle = tokio::spawn(async move {
        let mut adapter = net::adapter::net::NetAdapter::new(initiator_config).unwrap();
        initiator_barrier.wait().await;
        adapter.init().await
    });

    // Wait for both to complete with timeout
    let timeout = Duration::from_secs(10);
    let results = tokio::time::timeout(
        timeout,
        futures::future::join(responder_handle, initiator_handle),
    )
    .await
    .expect("handshake timed out");

    // Check results
    let (responder_result, initiator_result) = results;
    responder_result
        .expect("responder task panicked")
        .expect("responder init failed");
    initiator_result
        .expect("initiator task panicked")
        .expect("initiator init failed");
}

/// One more foreign handshake than the responder has attempts, so a
/// responder that charges an attempt per undecryptable datagram cannot
/// survive them. `create_config_pair` pins `handshake_retries` to 3.
const FOREIGN_HANDSHAKES: usize = 4;

/// A well-formed handshake packet whose body cannot decrypt — what
/// another pairing's `msg1`, or an off-path sprayer's junk, looks like
/// to this responder.
fn foreign_handshake_packet() -> Vec<u8> {
    let mut packet = net::adapter::net::NetHeader::handshake(48)
        .to_bytes()
        .to_vec();
    packet.extend_from_slice(&[0x5a; 48]);
    packet
}

/// Handshake datagrams that belong to a different pairing must cost the
/// responder loop iterations, never attempts.
///
/// The initiator retransmits byte-identical copies of `msg1` and a
/// responder answers only the first, so leftovers routinely sit queued
/// on the socket; an off-path sender can also just spray junk. Charging
/// each one an attempt let a handful of them exhaust `handshake_retries`
/// in milliseconds, leaving no responder for the real initiator, which
/// then reported `handshake timeout` only after its whole budget.
///
/// `MeshNode` was fixed for this first; this is the same defect in
/// `NetAdapter`, whose responder had the identical shape.
#[tokio::test]
async fn test_net_handshake_survives_queued_foreign_handshakes() {
    let (port1, port2) = find_available_ports().await;
    let (initiator_config, responder_config) = create_config_pair(port1, port2);
    let responder_addr: SocketAddr = format!("127.0.0.1:{}", port2).parse().unwrap();

    let responder = net::adapter::net::NetAdapter::new(responder_config).unwrap();
    // Take the counters BEFORE the adapter moves into the task that
    // runs the handshake: they are what makes this witness real.
    let counters = responder.responder_handshake_counters();
    let responder_handle = tokio::spawn(async move {
        let mut adapter = responder;
        adapter.init().await
    });

    // Spray until the responder's OWN counters say it read them.
    //
    // A fixed sleep would not do. `send_to` to a port nothing has bound
    // yet is silently discarded, so on a slow or saturated runner — the
    // environment this whole file exists for — the junk would vanish,
    // the drain path would never run, and the test would pass while
    // proving nothing. Resending until the responder accounts for
    // `FOREIGN_HANDSHAKES` of them makes delivery an observation rather
    // than an assumption.
    let sprayer = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let junk = foreign_handshake_packet();
    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    while counters.drained() < FOREIGN_HANDSHAKES as u64 {
        assert!(
            std::time::Instant::now() < deadline,
            "the responder accounted for only {} of {} foreign handshakes (paced={}) — \
             either they were never delivered, or it stopped reading",
            counters.drained(),
            FOREIGN_HANDSHAKES,
            counters.paced(),
        );
        sprayer.send_to(&junk, responder_addr).await.unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let initiator_handle = tokio::spawn(async move {
        let mut adapter = net::adapter::net::NetAdapter::new(initiator_config).unwrap();
        adapter.init().await
    });

    let (responder_result, initiator_result) = tokio::time::timeout(
        Duration::from_secs(10),
        futures::future::join(responder_handle, initiator_handle),
    )
    .await
    .expect("handshake timed out");

    responder_result
        .expect("responder task panicked")
        .expect("queued foreign handshakes must be drained, not charged as attempts");
    initiator_result
        .expect("initiator task panicked")
        .expect("initiator init failed");

    assert!(
        counters.drained() >= FOREIGN_HANDSHAKES as u64,
        "the drain path must be what carried this test, not luck",
    );
}

#[tokio::test]
async fn test_net_send_receive_fire_and_forget() {
    let (port1, port2) = find_available_ports().await;
    let (initiator_config, responder_config) = create_config_pair(port1, port2);

    let barrier = Arc::new(Barrier::new(2));

    // Spawn responder that will receive events
    let responder_barrier = barrier.clone();
    let responder_handle = tokio::spawn(async move {
        let mut adapter = net::adapter::net::NetAdapter::new(responder_config).unwrap();
        responder_barrier.wait().await;
        adapter.init().await.expect("responder init failed");

        // Wait for events to arrive
        tokio::time::sleep(Duration::from_millis(500)).await;

        // Poll for events
        let result = adapter.poll_shard(0, None, 100).await.expect("poll failed");
        adapter.shutdown().await.expect("shutdown failed");
        result.events.len()
    });

    // Spawn initiator that will send events
    let initiator_barrier = barrier.clone();
    let initiator_handle = tokio::spawn(async move {
        let mut adapter = net::adapter::net::NetAdapter::new(initiator_config).unwrap();
        initiator_barrier.wait().await;
        adapter.init().await.expect("initiator init failed");

        // Small delay to ensure connection is ready
        tokio::time::sleep(Duration::from_millis(100)).await;

        // Send batch of events
        let events: Vec<InternalEvent> = (0..10)
            .map(|i| {
                let json = serde_json::json!({"index": i, "data": "test"});
                InternalEvent::from_value(json, i as u64, 0)
            })
            .collect();

        let batch = Batch {
            shard_id: 0,
            events,
            sequence_start: 0,
            process_nonce: batch_process_nonce(),
        };

        adapter
            .on_batch(std::sync::Arc::new(batch))
            .await
            .expect("send failed");

        // Give time for events to arrive
        tokio::time::sleep(Duration::from_millis(300)).await;

        adapter.shutdown().await.expect("shutdown failed");
    });

    // Wait for both
    let timeout = Duration::from_secs(10);
    let results = tokio::time::timeout(
        timeout,
        futures::future::join(responder_handle, initiator_handle),
    )
    .await
    .expect("test timed out");

    let (responder_result, initiator_result) = results;
    initiator_result.expect("initiator task panicked");
    let received_count = responder_result.expect("responder task panicked");

    // In fire-and-forget mode, we may not receive all events due to timing
    // but we should receive at least some
    assert!(
        received_count > 0,
        "expected to receive some events, got {}",
        received_count
    );
}

#[tokio::test]
async fn test_net_reliable_mode() {
    let (port1, port2) = find_available_ports().await;
    let (mut initiator_config, mut responder_config) = create_config_pair(port1, port2);

    // Enable reliable mode
    initiator_config.default_reliability = ReliabilityConfig::Light;
    responder_config.default_reliability = ReliabilityConfig::Light;

    let barrier = Arc::new(Barrier::new(2));

    // Spawn responder
    let responder_barrier = barrier.clone();
    let responder_handle = tokio::spawn(async move {
        let mut adapter = net::adapter::net::NetAdapter::new(responder_config).unwrap();
        responder_barrier.wait().await;
        adapter.init().await.expect("responder init failed");

        // Wait for events
        tokio::time::sleep(Duration::from_millis(500)).await;

        let result = adapter.poll_shard(0, None, 100).await.expect("poll failed");
        adapter.shutdown().await.expect("shutdown failed");
        result.events.len()
    });

    // Spawn initiator
    let initiator_barrier = barrier.clone();
    let initiator_handle = tokio::spawn(async move {
        let mut adapter = net::adapter::net::NetAdapter::new(initiator_config).unwrap();
        initiator_barrier.wait().await;
        adapter.init().await.expect("initiator init failed");

        tokio::time::sleep(Duration::from_millis(100)).await;

        // Send events
        let events: Vec<InternalEvent> = (0..5)
            .map(|i| {
                let json = serde_json::json!({"reliable_index": i});
                InternalEvent::from_value(json, i as u64, 0)
            })
            .collect();

        let batch = Batch {
            shard_id: 0,
            events,
            sequence_start: 0,
            process_nonce: batch_process_nonce(),
        };

        adapter
            .on_batch(std::sync::Arc::new(batch))
            .await
            .expect("send failed");
        tokio::time::sleep(Duration::from_millis(300)).await;
        adapter.shutdown().await.expect("shutdown failed");
    });

    let timeout = Duration::from_secs(10);
    let results = tokio::time::timeout(
        timeout,
        futures::future::join(responder_handle, initiator_handle),
    )
    .await
    .expect("test timed out");

    let (responder_result, initiator_result) = results;
    initiator_result.expect("initiator task panicked");
    let received_count = responder_result.expect("responder task panicked");

    assert!(
        received_count > 0,
        "expected to receive events in reliable mode"
    );
}

#[tokio::test]
async fn test_net_multiple_streams() {
    let (port1, port2) = find_available_ports().await;
    let (initiator_config, responder_config) = create_config_pair(port1, port2);

    let barrier = Arc::new(Barrier::new(2));

    // Spawn responder
    let responder_barrier = barrier.clone();
    let responder_handle = tokio::spawn(async move {
        let mut adapter = net::adapter::net::NetAdapter::new(responder_config).unwrap();
        responder_barrier.wait().await;
        adapter.init().await.expect("responder init failed");

        tokio::time::sleep(Duration::from_millis(500)).await;

        // Poll from multiple shards/streams
        let shard0 = adapter
            .poll_shard(0, None, 100)
            .await
            .expect("poll shard 0 failed");
        let shard1 = adapter
            .poll_shard(1, None, 100)
            .await
            .expect("poll shard 1 failed");

        adapter.shutdown().await.expect("shutdown failed");
        (shard0.events.len(), shard1.events.len())
    });

    // Spawn initiator
    let initiator_barrier = barrier.clone();
    let initiator_handle = tokio::spawn(async move {
        let mut adapter = net::adapter::net::NetAdapter::new(initiator_config).unwrap();
        initiator_barrier.wait().await;
        adapter.init().await.expect("initiator init failed");

        tokio::time::sleep(Duration::from_millis(100)).await;

        // Send to shard 0
        let events0: Vec<InternalEvent> = (0..5)
            .map(|i| {
                InternalEvent::from_value(serde_json::json!({"shard": 0, "i": i}), i as u64, 0)
            })
            .collect();
        adapter
            .on_batch(std::sync::Arc::new(Batch {
                shard_id: 0,
                events: events0,
                sequence_start: 0,
                process_nonce: batch_process_nonce(),
            }))
            .await
            .expect("send to shard 0 failed");

        // Send to shard 1
        let events1: Vec<InternalEvent> = (0..3)
            .map(|i| {
                InternalEvent::from_value(serde_json::json!({"shard": 1, "i": i}), i as u64, 1)
            })
            .collect();
        adapter
            .on_batch(std::sync::Arc::new(Batch {
                shard_id: 1,
                events: events1,
                sequence_start: 0,
                process_nonce: batch_process_nonce(),
            }))
            .await
            .expect("send to shard 1 failed");

        tokio::time::sleep(Duration::from_millis(300)).await;
        adapter.shutdown().await.expect("shutdown failed");
    });

    let timeout = Duration::from_secs(10);
    let results = tokio::time::timeout(
        timeout,
        futures::future::join(responder_handle, initiator_handle),
    )
    .await
    .expect("test timed out");

    let (responder_result, initiator_result) = results;
    initiator_result.expect("initiator task panicked");
    let (count0, count1) = responder_result.expect("responder task panicked");

    // Should receive events on both streams
    assert!(
        count0 > 0 || count1 > 0,
        "expected events on at least one stream"
    );
}

#[tokio::test]
async fn test_net_health_check() {
    let (port1, port2) = find_available_ports().await;
    let (initiator_config, responder_config) = create_config_pair(port1, port2);

    let barrier = Arc::new(Barrier::new(2));

    // Spawn responder
    let responder_barrier = barrier.clone();
    let responder_handle = tokio::spawn(async move {
        let mut adapter = net::adapter::net::NetAdapter::new(responder_config).unwrap();

        // Not healthy before init
        assert!(
            !adapter.is_healthy().await,
            "should not be healthy before init"
        );

        responder_barrier.wait().await;
        adapter.init().await.expect("init failed");

        // Healthy after init
        assert!(adapter.is_healthy().await, "should be healthy after init");

        // Keep alive for initiator
        tokio::time::sleep(Duration::from_millis(500)).await;

        adapter.shutdown().await.expect("shutdown failed");

        // Not healthy after shutdown
        assert!(
            !adapter.is_healthy().await,
            "should not be healthy after shutdown"
        );
    });

    // Spawn initiator
    let initiator_barrier = barrier.clone();
    let initiator_handle = tokio::spawn(async move {
        let mut adapter = net::adapter::net::NetAdapter::new(initiator_config).unwrap();
        initiator_barrier.wait().await;
        adapter.init().await.expect("init failed");

        assert!(adapter.is_healthy().await, "initiator should be healthy");

        tokio::time::sleep(Duration::from_millis(400)).await;
        adapter.shutdown().await.expect("shutdown failed");
    });

    let timeout = Duration::from_secs(10);
    let (r1, r2) = tokio::time::timeout(
        timeout,
        futures::future::join(responder_handle, initiator_handle),
    )
    .await
    .expect("test timed out");
    r1.expect("responder task failed");
    r2.expect("initiator task failed");
}

#[tokio::test]
async fn test_net_large_batch() {
    let (port1, port2) = find_available_ports().await;
    let (initiator_config, responder_config) = create_config_pair(port1, port2);

    let barrier = Arc::new(Barrier::new(2));

    // Spawn responder
    let responder_barrier = barrier.clone();
    let responder_handle = tokio::spawn(async move {
        let mut adapter = net::adapter::net::NetAdapter::new(responder_config).unwrap();
        responder_barrier.wait().await;
        adapter.init().await.expect("responder init failed");

        // Wait longer for large batch
        tokio::time::sleep(Duration::from_millis(1000)).await;

        let result = adapter
            .poll_shard(0, None, 1000)
            .await
            .expect("poll failed");
        adapter.shutdown().await.expect("shutdown failed");
        result.events.len()
    });

    // Spawn initiator sending large batch
    let initiator_barrier = barrier.clone();
    let initiator_handle = tokio::spawn(async move {
        let mut adapter = net::adapter::net::NetAdapter::new(initiator_config).unwrap();
        initiator_barrier.wait().await;
        adapter.init().await.expect("initiator init failed");

        tokio::time::sleep(Duration::from_millis(100)).await;

        // Send 100 events (should span multiple packets)
        let events: Vec<InternalEvent> = (0..100)
            .map(|i| {
                InternalEvent::from_value(
                    serde_json::json!({
                        "index": i,
                        "data": "some payload data to make the event larger"
                    }),
                    i as u64,
                    0,
                )
            })
            .collect();

        let batch = Batch {
            shard_id: 0,
            events,
            sequence_start: 0,
            process_nonce: batch_process_nonce(),
        };

        adapter
            .on_batch(std::sync::Arc::new(batch))
            .await
            .expect("send failed");
        tokio::time::sleep(Duration::from_millis(500)).await;
        adapter.shutdown().await.expect("shutdown failed");
    });

    let timeout = Duration::from_secs(15);
    let results = tokio::time::timeout(
        timeout,
        futures::future::join(responder_handle, initiator_handle),
    )
    .await
    .expect("test timed out");

    let (responder_result, initiator_result) = results;
    initiator_result.expect("initiator task panicked");
    let received_count = responder_result.expect("responder task panicked");

    // Should receive a significant portion of the events
    assert!(
        received_count >= 10,
        "expected at least 10 events from large batch, got {}",
        received_count
    );
}

#[tokio::test]
async fn test_net_adapter_name() {
    let psk = [0x42u8; 32];
    let peer_pubkey = [0x24u8; 32];

    let config = NetAdapterConfig::initiator(
        "127.0.0.1:0".parse().unwrap(),
        "127.0.0.1:9999".parse().unwrap(),
        psk,
        peer_pubkey,
    );

    let adapter = net::adapter::net::NetAdapter::new(config).unwrap();
    assert_eq!(adapter.name(), "net");
}

#[tokio::test]
async fn test_net_flush() {
    // This test verifies that flush() doesn't error on an initialized adapter
    let (port1, port2) = find_available_ports().await;
    let (initiator_config, responder_config) = create_config_pair(port1, port2);

    // Use barriers to synchronize: one for starting handshake, one for shutdown
    let start_barrier = Arc::new(Barrier::new(2));
    let shutdown_barrier = Arc::new(Barrier::new(2));

    // Spawn responder
    let responder_start = start_barrier.clone();
    let responder_shutdown = shutdown_barrier.clone();
    let responder_handle = tokio::spawn(async move {
        let mut adapter = net::adapter::net::NetAdapter::new(responder_config).unwrap();
        responder_start.wait().await;
        adapter.init().await.expect("responder init failed");

        // Keep connection alive while initiator does its work
        tokio::time::sleep(Duration::from_millis(200)).await;

        // Wait for initiator to finish its work before shutting down
        responder_shutdown.wait().await;
        adapter.shutdown().await.expect("responder shutdown failed");
    });

    // Spawn initiator
    let initiator_start = start_barrier.clone();
    let initiator_shutdown = shutdown_barrier.clone();
    let initiator_handle = tokio::spawn(async move {
        let mut adapter = net::adapter::net::NetAdapter::new(initiator_config).unwrap();
        initiator_start.wait().await;
        adapter.init().await.expect("initiator init failed");

        // Small delay to ensure connection is stable
        tokio::time::sleep(Duration::from_millis(50)).await;

        // Flush should not error
        adapter.flush().await.expect("flush should not fail");

        // Signal ready to shutdown, then shutdown
        initiator_shutdown.wait().await;
        adapter.shutdown().await.expect("initiator shutdown failed");
    });

    let timeout = Duration::from_secs(10);
    let results = tokio::time::timeout(
        timeout,
        futures::future::join(responder_handle, initiator_handle),
    )
    .await
    .expect("test timed out");

    results.0.expect("responder task panicked");
    results.1.expect("initiator task panicked");
}

/// Test data transfer in the reverse direction: responder → initiator.
/// The existing tests only verify initiator → responder. This catches
/// key derivation bugs where the tx/rx key swap is incorrect.
#[tokio::test]
async fn test_net_responder_to_initiator() {
    let (port1, port2) = find_available_ports().await;
    let (initiator_config, responder_config) = create_config_pair(port1, port2);

    let barrier = Arc::new(Barrier::new(2));

    // Responder: sends events
    let responder_barrier = barrier.clone();
    let responder_handle = tokio::spawn(async move {
        let mut adapter = net::adapter::net::NetAdapter::new(responder_config).unwrap();
        responder_barrier.wait().await;
        adapter.init().await.expect("responder init failed");

        tokio::time::sleep(Duration::from_millis(100)).await;

        // Send a batch (responder → initiator)
        let events: Vec<InternalEvent> = (0..5)
            .map(|i| {
                let json = serde_json::json!({"from": "responder", "i": i});
                InternalEvent::from_value(json, i as u64, 0)
            })
            .collect();
        adapter
            .on_batch(std::sync::Arc::new(Batch {
                shard_id: 0,
                events,
                sequence_start: 0,
                process_nonce: batch_process_nonce(),
            }))
            .await
            .expect("responder send failed");

        tokio::time::sleep(Duration::from_millis(300)).await;
        adapter.shutdown().await.expect("shutdown failed");
    });

    // Initiator: receives events
    let initiator_barrier = barrier.clone();
    let initiator_handle = tokio::spawn(async move {
        let mut adapter = net::adapter::net::NetAdapter::new(initiator_config).unwrap();
        initiator_barrier.wait().await;
        adapter.init().await.expect("initiator init failed");

        // Wait for responder's events to arrive
        tokio::time::sleep(Duration::from_millis(500)).await;

        let result = adapter.poll_shard(0, None, 100).await.expect("poll failed");
        adapter.shutdown().await.expect("shutdown failed");
        result.events.len()
    });

    let timeout = Duration::from_secs(10);
    let results = tokio::time::timeout(
        timeout,
        futures::future::join(responder_handle, initiator_handle),
    )
    .await
    .expect("test timed out");

    let (resp_result, init_result) = results;
    resp_result.expect("responder panicked");
    let init_received = init_result.expect("initiator panicked");

    assert!(
        init_received > 0,
        "initiator should receive responder's events, got {}",
        init_received
    );
}

// Unit tests for low-level components
mod unit {
    use super::*;
    use bytes::{Bytes, BytesMut};
    use net::adapter::net::{EventFrame, NetHeader, PacketPool, HEADER_SIZE, NONCE_SIZE};

    #[test]
    fn test_event_frame_serialization() {
        let data = Bytes::from_static(b"test event data");
        let events = vec![data.clone()];
        let mut buf = BytesMut::new();
        let written = EventFrame::write_events(&events, &mut buf);

        // Should be length prefix (4 bytes) + data
        assert_eq!(written, 4 + data.len());

        // Verify we can read it back
        let read_events = EventFrame::read_events(buf.freeze(), 1);
        assert_eq!(read_events.len(), 1);
        assert_eq!(read_events[0], data);
    }

    #[test]
    fn test_packet_header_roundtrip() {
        let nonce = [0x42u8; NONCE_SIZE];
        let header = NetHeader::new(0x1234, 0x5678, 42, nonce, 100, 5, PacketFlags::RELIABLE);

        let bytes = header.to_bytes();
        assert_eq!(bytes.len(), HEADER_SIZE);

        let parsed = NetHeader::from_bytes(&bytes).unwrap();
        assert_eq!(parsed.session_id, 0x1234);
        assert_eq!(parsed.stream_id, 0x5678);
        assert_eq!(parsed.sequence, 42);
        assert_eq!(parsed.nonce, nonce);
        assert_eq!(parsed.payload_len, 100);
        assert_eq!(parsed.event_count, 5);
        assert!(parsed.flags.is_reliable());
    }

    #[test]
    fn test_packet_pool_allocation() {
        let key = [0u8; 32];
        let pool = PacketPool::new(4, &key, 0x1234);

        // Should be able to get 4 builders
        let mut builders = Vec::new();
        for _ in 0..4 {
            builders.push(pool.get());
        }

        // Pool should now allocate new ones
        let extra = pool.get();
        drop(extra);

        // Return builders
        drop(builders);

        // Should be able to get them again
        let _b = pool.get();
    }

    #[test]
    fn test_session_keys_generation() {
        let keypair = StaticKeypair::generate();

        // Public key should be 32 bytes
        assert_eq!(keypair.public.len(), 32);

        // Private key should be 32 bytes
        assert_eq!(keypair.private.len(), 32);

        // Keys should not be all zeros
        assert!(keypair.public.iter().any(|&b| b != 0));
        assert!(keypair.private.iter().any(|&b| b != 0));
    }
}

/// A UDP path to `to` that loses one datagram in `lose`, both ways, once the
/// handshake is through. `0` loses none. The flag cuts it altogether.
///
/// Which ones follows from their number, but without a rhythm. When exactly
/// every tenth was lost, a stalled stream could fall into step with it: eight
/// heartbeats, a resend and its acknowledgement make ten, so the same
/// acknowledgement was lost each time until the sender gave up.
async fn lossy_path(to: SocketAddr, lose: u64) -> (SocketAddr, Arc<std::sync::atomic::AtomicBool>) {
    use std::sync::atomic::{AtomicBool, Ordering};
    let front = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let back = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let addr = front.local_addr().unwrap();
    let cut = Arc::new(AtomicBool::new(false));
    let is_cut = cut.clone();
    tokio::spawn(async move {
        let (mut client, mut seen) = (None, 0u64);
        let (mut up, mut down) = (vec![0u8; 65_536], vec![0u8; 65_536]);
        loop {
            let (up_len, down_len) = tokio::select! {
                Ok((n, from)) = front.recv_from(&mut up) => {
                    client = Some(from);
                    (n, 0)
                }
                Ok((n, _)) = back.recv_from(&mut down) => (0, n),
                else => continue,
            };
            seen += 1;
            if is_cut.load(Ordering::Relaxed)
                || (lose > 0 && seen > 6 && scattered(seen).is_multiple_of(lose))
            {
                continue;
            }
            if up_len > 0 {
                let _ = back.send_to(&up[..up_len], to).await;
            } else if let Some(client) = client {
                let _ = front.send_to(&down[..down_len], client).await;
            }
        }
    });
    (addr, cut)
}

/// `n` as a number that looks random (SplitMix64).
fn scattered(n: u64) -> u64 {
    let n = n.wrapping_mul(0x9E37_79B9_7F4A_7C15);
    let n = (n ^ (n >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    let n = (n ^ (n >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    n ^ (n >> 31)
}

/// Two connected adapters, the first sending to the second over a
/// [`lossy_path`].
async fn connected_over(
    lose: u64,
    sender: ReliabilityConfig,
    receiver: ReliabilityConfig,
) -> (
    net::adapter::net::NetAdapter,
    net::adapter::net::NetAdapter,
    Arc<std::sync::atomic::AtomicBool>,
) {
    let queue = NetAdapterConfig::DEFAULT_INBOUND_QUEUE_BYTES;
    connected_with_queue(lose, sender, receiver, queue).await
}

/// [`connected_over`], with a limit on the receiver's inbound queue.
async fn connected_with_queue(
    lose: u64,
    sender: ReliabilityConfig,
    receiver: ReliabilityConfig,
    queue: usize,
) -> (
    net::adapter::net::NetAdapter,
    net::adapter::net::NetAdapter,
    Arc<std::sync::atomic::AtomicBool>,
) {
    let (port1, port2) = find_available_ports().await;
    let (mut from, mut to) = create_config_pair(port1, port2);
    let (path, cut) = lossy_path(to.bind_addr, lose).await;
    from.peer_addr = path;
    from.default_reliability = sender;
    to.default_reliability = receiver;
    to.inbound_queue_bytes = queue;
    let mut from = net::adapter::net::NetAdapter::new(from).unwrap();
    let mut to = net::adapter::net::NetAdapter::new(to).unwrap();
    let (a, b) = tokio::join!(from.init(), to.init());
    a.expect("sender init");
    b.expect("receiver init");
    (from, to, cut)
}

fn numbered_batch(numbers: std::ops::Range<u64>, padding: usize) -> Arc<Batch> {
    let padding = "x".repeat(padding);
    let events = numbers
        .map(|i| InternalEvent::from_value(serde_json::json!({"n": i, "p": padding}), i, 0))
        .collect();
    Arc::new(Batch {
        shard_id: 0,
        events,
        sequence_start: 0,
        process_nonce: batch_process_nonce(),
    })
}

/// Poll shard 0 until `count` events came, and return their numbers.
async fn numbers_received(adapter: &net::adapter::net::NetAdapter, count: usize) -> Vec<u64> {
    let mut numbers = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while numbers.len() < count && tokio::time::Instant::now() < deadline {
        let polled = adapter.poll_shard(0, None, 1_000).await.expect("poll");
        for event in &polled.events {
            let value: serde_json::Value = serde_json::from_slice(&event.raw).unwrap();
            numbers.push(value["n"].as_u64().unwrap());
        }
        if polled.events.is_empty() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
    numbers
}

/// A shard used to stop for good after 128 packets, as nothing acknowledged
/// them. Many small batches and one far larger than the retransmit window get
/// through, over a path that loses one datagram in ten, once each and in
/// order.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reliable_shard_delivers_everything_in_order_over_a_lossy_path() {
    let full = ReliabilityConfig::Full;
    let (sender, receiver, _cut) = connected_over(10, full, full).await;
    let sending = async {
        for i in 0..400 {
            sender.on_batch(numbered_batch(i..i + 1, 0)).await.unwrap();
        }
        // About 400 packets of 8 KiB.
        sender
            .on_batch(numbered_batch(400..3_600, 1_000))
            .await
            .unwrap();
        sender.flush().await.expect("everything acknowledged");
    };
    let (_, numbers) = tokio::join!(sending, numbers_received(&receiver, 3_600));
    assert_eq!(numbers, (0..3_600).collect::<Vec<_>>());
    sender.shutdown().await.unwrap();
    receiver.shutdown().await.unwrap();
}

/// A limit smaller than the sender's credit is reached before the sender
/// stops: the full queue refuses its packets, and nothing is lost, repeated or
/// out of order if the reader is back in time.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_full_queue_holds_a_reliable_sender_back() {
    let (port1, port2) = find_available_ports().await;
    let (mut from, to) = create_config_pair(port1, port2);
    from.default_reliability = ReliabilityConfig::Full;
    let mut from = net::adapter::net::NetAdapter::new(from).unwrap();
    let mut to =
        net::adapter::net::NetAdapter::new(to.with_inbound_queue(100_000, usize::MAX)).unwrap();
    let (a, b) = tokio::join!(from.init(), to.init());
    a.expect("sender init");
    b.expect("receiver init");

    let sending = async {
        from.on_batch(numbered_batch(0..1_000, 1_000))
            .await
            .unwrap();
        from.flush().await.expect("everything acknowledged");
    };
    let receiving = async {
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(to.inbound_refused() > 0, "the queue filled up");
        // The limit, and the one packet that crossed it.
        assert!(to.inbound_queued_bytes() < 110_000);
        numbers_received(&to, 1_000).await
    };
    let (_, numbers) = tokio::join!(sending, receiving);
    assert_eq!(numbers, (0..1_000).collect::<Vec<_>>());
    from.shutdown().await.unwrap();
    to.shutdown().await.unwrap();
}

/// A reader that stops for longer than a packet is resent stops the sender,
/// not the connection: nothing is refused or given up on, the sender takes no
/// more, and every event comes in order once they are read. That the grants
/// which say so are lost for some seconds makes no difference.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reader_that_stops_holds_the_sender_and_not_the_connection() {
    use std::sync::atomic::{AtomicU64, Ordering};
    const LIMIT: usize = 4 << 20;
    const BATCHES: u64 = 400;
    let full = ReliabilityConfig::Full;
    let (sender, receiver, cut) = connected_with_queue(0, full, full, LIMIT).await;
    let sent = AtomicU64::new(0);

    // 12 MB, in batches of 30 events.
    let sending = async {
        for i in 0..BATCHES {
            let batch = numbered_batch(i * 30..(i + 1) * 30, 1_000);
            sender.on_batch(batch).await.expect("sent");
            sent.store(i + 1, Ordering::Relaxed);
        }
        sender.flush().await.expect("everything acknowledged");
    };
    let receiving = async {
        tokio::time::sleep(Duration::from_secs(2)).await;
        let (held, taken) = (
            receiver.inbound_queued_bytes(),
            sent.load(Ordering::Relaxed),
        );
        assert!(held >= LIMIT / 2, "the queue filled up: {held}");
        // Longer than all retries of a packet: at most 2 s for each of 8.
        tokio::time::sleep(Duration::from_secs(17)).await;
        assert_eq!(receiver.inbound_queued_bytes(), held, "the sender waits");
        assert!(held < LIMIT * 3 / 4 + 100_000, "within its credit: {held}");
        assert_eq!(sent.load(Ordering::Relaxed), taken, "and takes no more");
        assert!(taken < BATCHES);
        assert_eq!(receiver.inbound_refused(), 0);
        assert!(sender.is_healthy().await && receiver.is_healthy().await);

        cut.store(true, Ordering::Relaxed);
        let mut numbers = numbers_received(&receiver, taken as usize * 30).await;
        tokio::time::sleep(Duration::from_secs(2)).await;
        cut.store(false, Ordering::Relaxed);
        let rest = BATCHES as usize * 30 - numbers.len();
        numbers.extend(numbers_received(&receiver, rest).await);
        numbers
    };
    let (_, numbers) = tokio::join!(sending, receiving);
    assert_eq!(numbers, (0..BATCHES * 30).collect::<Vec<_>>());
    assert!(sender.is_healthy().await && receiver.is_healthy().await);
    sender.shutdown().await.unwrap();
    receiver.shutdown().await.unwrap();
}

/// The sender's setting decides: a receiver left at the default acknowledges
/// what a reliable sender sends it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_receiver_at_the_default_acknowledges_a_reliable_sender() {
    let (light, none) = (ReliabilityConfig::Light, ReliabilityConfig::None);
    let (sender, receiver, _cut) = connected_over(10, light, none).await;
    for i in 0..400 {
        sender.on_batch(numbered_batch(i..i + 1, 0)).await.unwrap();
    }
    sender.flush().await.expect("everything acknowledged");
    let numbers = numbers_received(&receiver, 400).await;
    assert_eq!(numbers, (0..400).collect::<Vec<_>>());
    sender.shutdown().await.unwrap();
    receiver.shutdown().await.unwrap();
}

/// A peer that is gone is reported. Neither a flush nor a batch that finds
/// the window full waits for ever.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_peer_that_stops_acknowledging_is_an_error() {
    let full = ReliabilityConfig::Full;
    let (sender, receiver, cut) = connected_over(0, full, full).await;
    sender.on_batch(numbered_batch(0..1, 0)).await.unwrap();
    sender.flush().await.expect("acknowledged");
    assert!(sender.is_healthy().await);

    cut.store(true, std::sync::atomic::Ordering::Relaxed);
    let slots = net_wire::reliability::ReliableStream::DEFAULT_MAX_PENDING as u64;
    let too_much = async {
        for i in 0..2 * slots {
            sender.on_batch(numbered_batch(i..i + 1, 0)).await?;
        }
        Ok::<_, net::error::AdapterError>(())
    };
    let refused = tokio::time::timeout(Duration::from_secs(60), too_much).await;
    refused
        .expect("an answer")
        .expect_err("nobody acknowledged");
    sender.flush().await.expect_err("events were lost");
    assert!(!sender.is_healthy().await);
    sender.shutdown().await.unwrap();
    receiver.shutdown().await.unwrap();
}
