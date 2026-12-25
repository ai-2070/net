//! End-to-end nRPC streaming integration tests against real
//! `MeshNode`s. Mirrors `integration_nrpc_mesh.rs` but pins the
//! streaming-response path: server emits N chunks via
//! `RpcResponseSink`, caller collects via `RpcStream`, terminal
//! frames close the stream cleanly OR with an error, and a
//! mid-stream drop emits CANCEL + cooperatively stops the handler.

#![cfg(all(feature = "net", feature = "cortex"))]

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures::StreamExt;
use net::adapter::net::behavior::CapabilitySet;
use net::adapter::net::cortex::{
    RequestStream, RpcClientStreamingHandler, RpcContext, RpcDuplexHandler, RpcHandlerError,
    RpcResponsePayload, RpcResponseSink, RpcStreamingContext, RpcStreamingHandler,
};
use net::adapter::net::mesh_rpc::{CallOptions, CodecDirection, RpcError};
use net::adapter::net::{EntityKeypair, MeshNode, MeshNodeConfig, SocketBufferConfig};

const TEST_BUFFER_SIZE: usize = 256 * 1024;
const PSK: [u8; 32] = [0x42u8; 32];

fn test_config() -> MeshNodeConfig {
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let mut cfg = MeshNodeConfig::new(addr, PSK)
        .with_heartbeat_interval(Duration::from_millis(200))
        .with_session_timeout(Duration::from_secs(5))
        .with_handshake(3, Duration::from_secs(2))
        .with_capability_gc_interval(Duration::from_millis(250));
    cfg.socket_buffers = SocketBufferConfig {
        send_buffer_size: TEST_BUFFER_SIZE,
        recv_buffer_size: TEST_BUFFER_SIZE,
    };
    cfg
}

async fn build_node() -> Arc<MeshNode> {
    let cfg = test_config();
    let keypair = EntityKeypair::generate();
    Arc::new(MeshNode::new(keypair, cfg).await.expect("MeshNode::new"))
}

async fn handshake_pair(a: &Arc<MeshNode>, b: &Arc<MeshNode>) {
    let a_id = a.node_id();
    let b_id = b.node_id();
    let b_pub = *b.public_key();
    let b_addr = b.local_addr();
    let b_clone = b.clone();
    let accept = tokio::spawn(async move { b_clone.accept(a_id).await });
    a.connect(b_addr, &b_pub, b_id)
        .await
        .expect("connect failed");
    accept
        .await
        .expect("accept task panicked")
        .expect("accept failed");
    a.start();
    b.start();
}

// ============================================================================
// Test handlers.
// ============================================================================

/// Emits `count` chunks (`chunk-0`, `chunk-1`, ...) then closes
/// the stream cleanly.
struct CounterStreamHandler {
    count: usize,
}

#[async_trait::async_trait]
impl RpcStreamingHandler for CounterStreamHandler {
    async fn call(&self, _ctx: RpcContext, sink: RpcResponseSink) -> Result<(), RpcHandlerError> {
        for i in 0..self.count {
            sink.send(format!("chunk-{i}").into_bytes());
        }
        Ok(())
    }
}

/// Emits chunks until cancelled. Sets `observed_cancel` once the
/// caller's CANCEL fires.
struct ForeverStreamHandler {
    observed_cancel: Arc<AtomicBool>,
}

#[async_trait::async_trait]
impl RpcStreamingHandler for ForeverStreamHandler {
    async fn call(&self, ctx: RpcContext, sink: RpcResponseSink) -> Result<(), RpcHandlerError> {
        let mut i: u64 = 0;
        loop {
            tokio::select! {
                _ = ctx.cancellation.cancelled() => {
                    self.observed_cancel.store(true, Ordering::SeqCst);
                    return Ok(());
                }
                _ = tokio::time::sleep(Duration::from_millis(50)) => {
                    sink.send(format!("tick-{i}").into_bytes());
                    i += 1;
                }
            }
        }
    }
}

/// Emits two chunks then returns an Err so the caller observes a
/// terminal `ServerError` after a partial stream.
struct ErrAfterTwoHandler;

#[async_trait::async_trait]
impl RpcStreamingHandler for ErrAfterTwoHandler {
    async fn call(&self, _ctx: RpcContext, sink: RpcResponseSink) -> Result<(), RpcHandlerError> {
        sink.send(Bytes::from_static(b"first"));
        sink.send(Bytes::from_static(b"second"));
        // Give the pump a beat to drain before returning Err.
        tokio::time::sleep(Duration::from_millis(20)).await;
        Err(RpcHandlerError::Internal("simulated failure".into()))
    }
}

// ============================================================================
// Tests.
// ============================================================================

/// Server emits N chunks → caller collects all N + sees clean EOF.
#[tokio::test]
async fn rpc_streaming_collects_all_chunks() {
    let server = build_node().await;
    let caller = build_node().await;
    handshake_pair(&caller, &server).await;

    let _serve = server
        .serve_rpc_streaming("counter", Arc::new(CounterStreamHandler { count: 5 }))
        .expect("serve_rpc_streaming");

    let mut stream = caller
        .call_streaming(
            server.node_id(),
            "counter",
            Bytes::from_static(b"go"),
            CallOptions::default(),
        )
        .await
        .expect("call_streaming must succeed");

    let mut collected: Vec<String> = Vec::new();
    while let Some(item) = stream.next().await {
        let chunk = item.expect("chunk must be Ok");
        collected.push(String::from_utf8(chunk.to_vec()).unwrap());
    }
    let expected: Vec<String> = (0..5).map(|i| format!("chunk-{i}")).collect();
    assert_eq!(collected, expected, "must yield all chunks in order");
}

/// Caller drops the stream mid-flight → CANCEL is emitted →
/// handler's `ctx.cancellation` fires.
#[tokio::test]
async fn rpc_streaming_drop_cancels_handler() {
    let server = build_node().await;
    let caller = build_node().await;
    handshake_pair(&caller, &server).await;

    let observed = Arc::new(AtomicBool::new(false));
    let _serve = server
        .serve_rpc_streaming(
            "forever",
            Arc::new(ForeverStreamHandler {
                observed_cancel: observed.clone(),
            }),
        )
        .expect("serve_rpc_streaming");

    let mut stream = caller
        .call_streaming(
            server.node_id(),
            "forever",
            Bytes::from_static(b"go"),
            CallOptions::default(),
        )
        .await
        .expect("call_streaming");

    // Pull a couple of chunks then drop the stream.
    let _ = stream.next().await.expect("first chunk").expect("Ok");
    let _ = stream.next().await.expect("second chunk").expect("Ok");
    drop(stream);

    // Allow the CANCEL to propagate and the handler's select! arm
    // to fire. Generous because handshake-level RTTs vary.
    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    while !observed.load(Ordering::SeqCst) && std::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        observed.load(Ordering::SeqCst),
        "handler must observe ctx.cancellation after caller drops the stream",
    );
}

/// Flow control: server emits 20 chunks back-to-back; caller
/// sets `stream_window_initial = 3` and DOES NOT consume. The
/// server-side metric `streaming_chunks_emitted_total` should
/// stall at 3 (the initial window). Pin: server pump genuinely
/// blocks on credit, not "everything goes through, caller just
/// drains slowly."
#[tokio::test]
async fn rpc_streaming_window_throttles_pump_until_grants() {
    let server = build_node().await;
    let caller = build_node().await;
    handshake_pair(&caller, &server).await;

    /// Emits N chunks back-to-back via sink.send (handler-side
    /// is non-blocking; the pump is what's flow-controlled).
    struct EmitNHandler {
        n: usize,
    }
    #[async_trait::async_trait]
    impl net::adapter::net::cortex::RpcStreamingHandler for EmitNHandler {
        async fn call(
            &self,
            _ctx: RpcContext,
            sink: net::adapter::net::cortex::RpcResponseSink,
        ) -> Result<(), RpcHandlerError> {
            for i in 0..self.n {
                sink.send(format!("chunk-{i}").into_bytes());
            }
            Ok(())
        }
    }

    let _serve = server
        .serve_rpc_streaming("throttle", Arc::new(EmitNHandler { n: 20 }))
        .expect("serve_rpc_streaming");

    let stream = caller
        .call_streaming(
            server.node_id(),
            "throttle",
            Bytes::from_static(b""),
            CallOptions {
                stream_window_initial: Some(3),
                ..Default::default()
            },
        )
        .await
        .expect("call_streaming");
    assert!(stream.flow_controlled(), "stream must be flow-controlled");

    // Two-phase poll-then-verify-stable: (1) wait until the
    // pump has emitted the initial window (proves the server
    // got the request and started streaming), (2) sleep a small
    // margin and re-read — flow control should hold the count
    // STILL at 3 (proves the pump genuinely blocks on credit,
    // not "everything goes through, caller just hasn't drained").
    // The previous version used `sleep(300ms); assert == 3`,
    // which flaked when the server was slow to emit even the
    // initial 3 (read too early → assertion saw < 3 chunks).
    let count = |service: &str| -> u64 {
        server
            .rpc_metrics_snapshot()
            .services
            .iter()
            .find(|s| s.service == service)
            .map(|s| s.streaming_chunks_emitted_total)
            .unwrap_or(0)
    };
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    while count("throttle") < 3 {
        if std::time::Instant::now() >= deadline {
            panic!(
                "pump didn't reach initial window of 3 within 2s; got {}",
                count("throttle"),
            );
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // Now verify the count stays at 3 over a stability window —
    // the server's pump should be blocked on the empty
    // semaphore, not racing toward 20.
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(
        count("throttle"),
        3,
        "pump must stop at initial_window=3 without grants",
    );

    // Hold the stream so it doesn't drop and tear down the
    // server-side handler. Drop releases the test's reference.
    drop(stream);
}

/// A caller that sets no window gets the default one: a stream it does not
/// read holds at most that many chunks, and reading it gets every chunk.
/// The server used to send them all, however slowly the caller read.
#[tokio::test]
async fn an_unread_stream_holds_at_most_the_default_window() {
    use futures::StreamExt;
    use net::adapter::net::mesh_rpc::DEFAULT_STREAM_WINDOW_CHUNKS;
    const CHUNKS: usize = 300;
    let server = build_node().await;
    let caller = build_node().await;
    handshake_pair(&caller, &server).await;

    struct EmitNHandler;
    #[async_trait::async_trait]
    impl net::adapter::net::cortex::RpcStreamingHandler for EmitNHandler {
        async fn call(
            &self,
            _ctx: RpcContext,
            sink: net::adapter::net::cortex::RpcResponseSink,
        ) -> Result<(), RpcHandlerError> {
            for i in 0..CHUNKS {
                sink.send(format!("chunk-{i}").into_bytes());
            }
            Ok(())
        }
    }
    let _serve = server
        .serve_rpc_streaming("unread", Arc::new(EmitNHandler))
        .expect("serve_rpc_streaming");
    let mut stream = caller
        .call_streaming(
            server.node_id(),
            "unread",
            Bytes::from_static(b""),
            CallOptions::default(),
        )
        .await
        .expect("call_streaming");
    assert!(stream.flow_controlled());

    let emitted = || {
        server
            .rpc_metrics_snapshot()
            .services
            .iter()
            .find(|s| s.service == "unread")
            .map(|s| s.streaming_chunks_emitted_total)
            .unwrap_or(0)
    };
    let window = u64::from(DEFAULT_STREAM_WINDOW_CHUNKS);
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while emitted() < window {
        assert!(std::time::Instant::now() < deadline, "got {}", emitted());
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(emitted(), window, "the server waits for the caller");

    let mut got = 0;
    while let Some(chunk) = tokio::time::timeout(Duration::from_secs(10), stream.next())
        .await
        .expect("the stream keeps coming")
    {
        assert_eq!(chunk.expect("chunk"), format!("chunk-{got}").into_bytes());
        got += 1;
    }
    assert_eq!(got, CHUNKS);
}

/// Flow control under auto-grant: caller sets a small window, the
/// server emits N >> window chunks, and the caller drains
/// normally. RpcStream::poll_next auto-grants 1 credit per
/// delivered chunk → server pump never starves → all N chunks
/// arrive in order.
#[tokio::test]
async fn rpc_streaming_auto_grant_drains_full_stream_under_small_window() {
    let server = build_node().await;
    let caller = build_node().await;
    handshake_pair(&caller, &server).await;

    struct EmitN {
        n: usize,
    }
    #[async_trait::async_trait]
    impl net::adapter::net::cortex::RpcStreamingHandler for EmitN {
        async fn call(
            &self,
            _ctx: RpcContext,
            sink: net::adapter::net::cortex::RpcResponseSink,
        ) -> Result<(), RpcHandlerError> {
            for i in 0..self.n {
                sink.send(format!("c-{i}").into_bytes());
            }
            Ok(())
        }
    }

    let _serve = server
        .serve_rpc_streaming("autograntn", Arc::new(EmitN { n: 25 }))
        .expect("serve_rpc_streaming");

    use futures::StreamExt;
    let mut stream = caller
        .call_streaming(
            server.node_id(),
            "autograntn",
            Bytes::from_static(b""),
            CallOptions {
                stream_window_initial: Some(2),
                ..Default::default()
            },
        )
        .await
        .expect("call_streaming");

    let mut got = Vec::new();
    while let Some(item) = stream.next().await {
        got.push(String::from_utf8(item.expect("ok").to_vec()).unwrap());
    }
    let want: Vec<String> = (0..25).map(|i| format!("c-{i}")).collect();
    assert_eq!(
        got, want,
        "auto-grant must let the full stream flow through"
    );
}

/// Explicit `RpcStream::grant(n)` adds credit on demand. Pin:
/// after open with window=2, manually granting 5 should let the
/// pump emit (2 + 5) = 7 chunks total even with no auto-grant
/// (which only fires when chunks are consumed via poll_next —
/// here we never poll until the end).
#[tokio::test]
async fn rpc_streaming_explicit_grant_unblocks_pump() {
    let server = build_node().await;
    let caller = build_node().await;
    handshake_pair(&caller, &server).await;

    struct EmitN {
        n: usize,
    }
    #[async_trait::async_trait]
    impl net::adapter::net::cortex::RpcStreamingHandler for EmitN {
        async fn call(
            &self,
            _ctx: RpcContext,
            sink: net::adapter::net::cortex::RpcResponseSink,
        ) -> Result<(), RpcHandlerError> {
            for i in 0..self.n {
                sink.send(format!("g-{i}").into_bytes());
            }
            Ok(())
        }
    }

    let _serve = server
        .serve_rpc_streaming("explicitgrant", Arc::new(EmitN { n: 20 }))
        .expect("serve_rpc_streaming");

    let stream = caller
        .call_streaming(
            server.node_id(),
            "explicitgrant",
            Bytes::from_static(b""),
            CallOptions {
                stream_window_initial: Some(2),
                ..Default::default()
            },
        )
        .await
        .expect("call_streaming");

    // Two-phase: (1) poll until initial window is consumed,
    // (2) verify stable. Same shape as the throttle test above —
    // removes the dependency on a hard-coded sleep being long
    // enough for the server to get going AND short enough that
    // the test doesn't drag.
    let count = |service: &str| -> u64 {
        server
            .rpc_metrics_snapshot()
            .services
            .iter()
            .find(|s| s.service == service)
            .map(|s| s.streaming_chunks_emitted_total)
            .unwrap_or(0)
    };
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    while count("explicitgrant") < 2 {
        if std::time::Instant::now() >= deadline {
            panic!(
                "pump didn't reach initial window of 2 within 2s; got {}",
                count("explicitgrant"),
            );
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        count("explicitgrant"),
        2,
        "pump must stall at the initial window with no consumption + no grants",
    );

    // Explicit grant of 5 → server should now emit 5 more
    // (total 7). Poll until reached, then verify stable.
    stream.grant(5);
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    while count("explicitgrant") < 7 {
        if std::time::Instant::now() >= deadline {
            panic!(
                "after grant(5), pump didn't reach 7 within 2s; got {}",
                count("explicitgrant"),
            );
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        count("explicitgrant"),
        7,
        "after grant(5), pump must emit exactly 5 more (total 7) and stop again",
    );

    drop(stream);
}

/// Server emits 2 chunks then returns Err → caller sees those 2
/// chunks then a terminal `RpcError::ServerError`.
#[tokio::test]
async fn rpc_streaming_terminal_error_after_partial_stream() {
    let server = build_node().await;
    let caller = build_node().await;
    handshake_pair(&caller, &server).await;

    let _serve = server
        .serve_rpc_streaming("err_after_two", Arc::new(ErrAfterTwoHandler))
        .expect("serve_rpc_streaming");

    let mut stream = caller
        .call_streaming(
            server.node_id(),
            "err_after_two",
            Bytes::from_static(b"go"),
            CallOptions::default(),
        )
        .await
        .expect("call_streaming");

    let mut chunks: Vec<Vec<u8>> = Vec::new();
    let mut terminal_err: Option<RpcError> = None;
    while let Some(item) = stream.next().await {
        match item {
            Ok(b) => chunks.push(b.to_vec()),
            Err(e) => {
                terminal_err = Some(e);
                break;
            }
        }
    }
    assert_eq!(
        chunks,
        vec![b"first".to_vec(), b"second".to_vec()],
        "must yield both pre-error chunks",
    );
    match terminal_err.expect("must terminate with Err") {
        RpcError::ServerError {
            status, message, ..
        } => {
            // RpcStatus::Internal = 0x0006.
            assert_eq!(status, 0x0006, "expected Internal, got {status:#06x}");
            assert!(
                message.contains("simulated failure"),
                "diagnostic must propagate, got {message:?}",
            );
        }
        other => panic!("expected ServerError, got {other:?}"),
    }
}

/// Regression: `CallOptions::stream_window_initial = Some(0)` must
/// be rejected up front. Server's response pump awaits one credit
/// per chunk; the caller's auto-grant only fires on consumed chunks,
/// so the first chunk can never be delivered. Symmetric with the
/// request-side `request_window_initial = Some(0)` guard.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn call_streaming_rejects_zero_stream_window() {
    let caller = build_node().await;
    let target = 0xC0DE_u64;
    let opts = CallOptions {
        stream_window_initial: Some(0),
        ..CallOptions::default()
    };
    let err = match caller
        .call_streaming(target, "anything", Bytes::new(), opts)
        .await
    {
        Ok(_) => panic!("Some(0) must be rejected before any wire traffic"),
        Err(e) => e,
    };
    match err {
        RpcError::Codec { direction, message } => {
            assert_eq!(direction, CodecDirection::Encode);
            assert!(
                message.contains("stream_window_initial"),
                "diagnostic must name the offending option: {message}",
            );
        }
        other => panic!("expected RpcError::Codec(Encode), got {other:?}"),
    }

    // Sanity: Some(1) passes the guard (and will fail later for an
    // unrelated reason since no peer is wired).
    let opts = CallOptions {
        stream_window_initial: Some(1),
        ..CallOptions::default()
    };
    let err = match caller
        .call_streaming(target, "anything", Bytes::new(), opts)
        .await
    {
        Ok(_) => panic!("no peer connected; must fail with a non-Codec error"),
        Err(e) => e,
    };
    assert!(
        !matches!(err, RpcError::Codec { .. }),
        "Some(1) must clear the deadlock guard; got {err:?}",
    );
}

// ============================================================================
// `call_service_streaming` — capability-routed mirror of `call_service`
// that terminates in `call_streaming` rather than the unary `call`.
//
// Two-server topology: both servers register `serve_rpc_streaming` against
// the same service name + announce capabilities, the caller calls
// `call_service_streaming` and asserts the stream collects cleanly from
// whichever server the routing policy picked. Confirms the cap-routed
// surface composes the existing health-filter + cap-auth gate from
// `call_service` with the existing chunk-streaming behavior from
// `call_streaming`.
// ============================================================================

/// Best-effort polling helper — capability propagation is async, so we
/// wait until the caller's index sees both servers before issuing calls.
async fn wait_until<F: FnMut() -> bool>(mut cond: F, timeout: Duration) -> bool {
    let deadline = std::time::Instant::now() + timeout;
    while std::time::Instant::now() < deadline {
        if cond() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    cond()
}

#[tokio::test]
async fn call_service_streaming_routes_via_capability_index() {
    let server_a = build_node().await;
    let server_b = build_node().await;
    let caller = build_node().await;

    handshake_pair(&caller, &server_a).await;
    handshake_pair(&caller, &server_b).await;

    // Both servers register the same streaming service.
    let _serve_a = server_a
        .serve_rpc_streaming("counter", Arc::new(CounterStreamHandler { count: 5 }))
        .expect("serve_rpc_streaming A");
    let _serve_b = server_b
        .serve_rpc_streaming("counter", Arc::new(CounterStreamHandler { count: 5 }))
        .expect("serve_rpc_streaming B");

    // Both announce capabilities so the caller's index sees both.
    server_a
        .announce_capabilities(CapabilitySet::new())
        .await
        .expect("announce A");
    server_b
        .announce_capabilities(CapabilitySet::new())
        .await
        .expect("announce B");

    // Wait for capability propagation before issuing the call.
    assert!(
        wait_until(
            || {
                let nodes = caller.find_service_nodes("counter");
                nodes.contains(&server_a.node_id()) && nodes.contains(&server_b.node_id())
            },
            Duration::from_secs(5),
        )
        .await,
        "capability index must discover both servers; sees {:?}",
        caller.find_service_nodes("counter"),
    );

    // Capability-routed streaming call — caller does not pick the target.
    let mut stream = caller
        .call_service_streaming("counter", Bytes::from_static(b"go"), CallOptions::default())
        .await
        .expect("call_service_streaming must succeed");

    let mut collected: Vec<String> = Vec::new();
    while let Some(item) = stream.next().await {
        let chunk = item.expect("chunk must be Ok");
        collected.push(String::from_utf8(chunk.to_vec()).unwrap());
    }
    let expected: Vec<String> = (0..5).map(|i| format!("chunk-{i}")).collect();
    assert_eq!(
        collected, expected,
        "call_service_streaming must collect all chunks from whichever \
         server the routing policy picked",
    );
}

#[tokio::test]
async fn call_service_streaming_no_servers_returns_no_route() {
    let caller = build_node().await;
    caller.start();

    let err = match caller
        .call_service_streaming(
            "nonexistent",
            Bytes::from_static(b"x"),
            CallOptions::default(),
        )
        .await
    {
        Ok(_) => panic!("call_service_streaming for unknown service must fail"),
        Err(e) => e,
    };

    match err {
        RpcError::NoRoute { reason, .. } => {
            assert!(
                reason.contains("nonexistent"),
                "NoRoute diagnostic must name the missing service: {reason}",
            );
        }
        other => panic!("expected RpcError::NoRoute, got {other:?}"),
    }
}

/// Emits `count` chunks `gap` apart, so the response is in flight for a
/// while (C3 witness below).
struct PacedStreamHandler {
    count: usize,
    gap: Duration,
}

#[async_trait::async_trait]
impl RpcStreamingHandler for PacedStreamHandler {
    async fn call(&self, _ctx: RpcContext, sink: RpcResponseSink) -> Result<(), RpcHandlerError> {
        for i in 0..self.count {
            sink.send(format!("paced-{i}").into_bytes());
            tokio::time::sleep(self.gap).await;
        }
        Ok(())
    }
}

/// C3 responder gate, live peer: while the server is mid-way through a
/// streaming response (session-bound), a same-static re-handshake from the
/// caller — still heartbeating, so still speaking on the session — is
/// deferred, and the response arrives whole on the original session. The
/// restart counterpart (a SILENT peer's re-handshake rotates within a few
/// heartbeats rather than the whole session timeout) is the unit witness
/// `busy_rotation_defers_only_while_the_peer_is_speaking`.
#[tokio::test]
async fn a_live_peers_rehandshake_does_not_cut_a_streaming_response() {
    let server = build_node().await;
    let caller = build_node().await;
    handshake_pair(&caller, &server).await;

    let _serve = server
        .serve_rpc_streaming(
            "paced",
            Arc::new(PacedStreamHandler {
                count: 20,
                gap: Duration::from_millis(100),
            }),
        )
        .expect("serve_rpc_streaming");
    let mut stream = caller
        .call_streaming(
            server.node_id(),
            "paced",
            Bytes::from_static(b"go"),
            CallOptions::default(),
        )
        .await
        .expect("call_streaming must succeed");
    let first = stream.next().await.expect("first chunk").expect("chunk ok");
    assert_eq!(&first[..], b"paced-0");

    // Mid-transfer: the caller re-handshakes with a fresh ephemeral.
    let rotated = caller
        .connect_via(server.local_addr(), server.public_key(), server.node_id())
        .await;
    assert!(
        rotated.is_err(),
        "the server must defer rotating a live peer's busy session"
    );

    let mut collected = vec![String::from_utf8(first.to_vec()).unwrap()];
    while let Some(item) = stream.next().await {
        let chunk = item.expect("chunk must be Ok");
        collected.push(String::from_utf8(chunk.to_vec()).unwrap());
    }
    let expected: Vec<String> = (0..20).map(|i| format!("paced-{i}")).collect();
    assert_eq!(collected, expected, "the response must arrive whole");
}

/// A streamed reply survives packet loss: every chunk arrives, in order,
/// when the server's link drops one reliable reply packet in seven.
/// Reply frames used to be flagged RELIABLE without being registered for
/// retransmit, so one lost datagram left a gap the caller held on and
/// then dropped behind (`APP_INTEGRATION_BLOCKERS_PLAN.md` 3c).
#[cfg(feature = "fixtures")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rpc_streaming_recovers_lost_reply_packets() {
    let server = build_node().await;
    let caller = build_node().await;
    handshake_pair(&caller, &server).await;

    const N: usize = 600;
    struct EmitWaiting;
    #[async_trait::async_trait]
    impl RpcStreamingHandler for EmitWaiting {
        async fn call(
            &self,
            _ctx: RpcContext,
            sink: RpcResponseSink,
        ) -> Result<(), RpcHandlerError> {
            for i in 0..N as u32 {
                let mut chunk = vec![0u8; 512];
                chunk[..4].copy_from_slice(&i.to_be_bytes());
                sink.send_wait(chunk)
                    .await
                    .map_err(|_| RpcHandlerError::Internal("call gone".into()))?;
            }
            Ok(())
        }
    }
    let _serve = server
        .serve_rpc_streaming("lossy", Arc::new(EmitWaiting))
        .expect("serve_rpc_streaming");
    tokio::time::sleep(Duration::from_millis(200)).await;
    server.set_publish_drop_every_n_for_test(7);

    let mut stream = caller
        .call_streaming(
            server.node_id(),
            "lossy",
            Bytes::from_static(b""),
            CallOptions {
                stream_window_initial: Some(64),
                ..Default::default()
            },
        )
        .await
        .expect("call_streaming");
    let mut got = Vec::with_capacity(N);
    let collect = async {
        while let Some(item) = stream.next().await {
            let chunk = item.expect("chunk");
            got.push(u32::from_be_bytes(chunk[..4].try_into().unwrap()));
        }
    };
    tokio::time::timeout(Duration::from_secs(60), collect)
        .await
        .expect("a lossy stream must still complete");
    let seen = server.publish_drop_seen_for_test();
    server.set_publish_drop_every_n_for_test(0);
    assert!(
        seen >= 7 * 10,
        "the loss injection must actually have dropped reply packets (saw {seen})"
    );
    assert_eq!(
        got,
        (0..N as u32).collect::<Vec<_>>(),
        "every chunk, in order"
    );
}

// ============================================================================
// Response-credit grants wait out a full request-stream window (#1511).
// ============================================================================

/// Fixtures-only: refuse the caller's next grants as backpressure, through
/// the stream deliver hook (after admission, before the socket), and count
/// what is delivered. The refusal is the exact `publish: stream …
/// backpressured` error a full retransmit window returns since #1511, and it
/// sends nothing.
#[cfg(feature = "fixtures")]
struct GrantWindow {
    refuse_left: std::sync::atomic::AtomicUsize,
    refused: std::sync::atomic::AtomicUsize,
    delivered: std::sync::atomic::AtomicUsize,
}

#[cfg(feature = "fixtures")]
impl GrantWindow {
    /// Channel-keyed publish streams carry this bit
    /// (`MeshNode::publish_stream_id`); once a streaming call is open, the
    /// caller's only ones are its grants on the call's request stream.
    const CHANNEL_STREAM_BIT: u64 = 1 << 48;

    fn install(node: &MeshNode) -> Arc<Self> {
        use net::adapter::net::{StreamDeliverHook, StreamDeliverVerdict};
        let window = Arc::new(Self {
            refuse_left: Default::default(),
            refused: Default::default(),
            delivered: Default::default(),
        });
        let hook: StreamDeliverHook = {
            let window = Arc::clone(&window);
            Arc::new(move |stream_id, _, _| {
                let verdict = if stream_id & Self::CHANNEL_STREAM_BIT == 0 {
                    StreamDeliverVerdict::Deliver
                } else if window
                    .refuse_left
                    .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                    .is_ok()
                {
                    window.refused.fetch_add(1, Ordering::SeqCst);
                    StreamDeliverVerdict::Refuse
                } else {
                    window.delivered.fetch_add(1, Ordering::SeqCst);
                    StreamDeliverVerdict::Deliver
                };
                Box::pin(async move { verdict })
            })
        };
        node.set_stream_deliver_hook_for_test(Some(hook));
        window
    }

    fn refuse_next(&self, n: usize) {
        self.refuse_left.store(n, Ordering::SeqCst);
    }

    fn refused(&self) -> usize {
        self.refused.load(Ordering::SeqCst)
    }

    fn delivered(&self) -> usize {
        self.delivered.load(Ordering::SeqCst)
    }
}

/// Emits `n` chunks, then waits `linger` before it returns.
#[cfg(feature = "fixtures")]
struct EmitThenLinger {
    n: usize,
    linger: Duration,
}

#[cfg(feature = "fixtures")]
#[async_trait::async_trait]
impl RpcStreamingHandler for EmitThenLinger {
    async fn call(&self, _ctx: RpcContext, sink: RpcResponseSink) -> Result<(), RpcHandlerError> {
        for i in 0..self.n {
            sink.send(format!("c-{i}").into_bytes());
        }
        tokio::time::sleep(self.linger).await;
        Ok(())
    }
}

/// #1511 — a response-credit grant refused by a full request-stream window
/// waits and is sent, so a flow-controlled reply completes. Pre-fix the
/// refusal dropped the grant: the server's pump ran out of credit and the
/// call stalled until its deadline.
#[cfg(feature = "fixtures")]
#[tokio::test]
async fn a_refused_stream_grant_is_retried_not_dropped() {
    let server = build_node().await;
    let caller = build_node().await;
    handshake_pair(&caller, &server).await;
    let _serve = server
        .serve_rpc_streaming(
            "emit",
            Arc::new(EmitThenLinger {
                n: 20,
                linger: Duration::ZERO,
            }),
        )
        .expect("serve_rpc_streaming");
    let window = GrantWindow::install(&caller);
    let mut stream = caller
        .call_streaming(
            server.node_id(),
            "emit",
            Bytes::new(),
            CallOptions {
                stream_window_initial: Some(2),
                ..Default::default()
            },
        )
        .await
        .expect("call_streaming");
    window.refuse_next(3);
    let mut got = Vec::new();
    while let Some(item) = tokio::time::timeout(Duration::from_secs(10), stream.next())
        .await
        .expect("the reply must not stall on a dropped grant")
    {
        got.push(String::from_utf8(item.expect("chunk").to_vec()).unwrap());
    }
    assert_eq!(window.refused(), 3, "the grants under test were refused");
    assert_eq!(got, (0..20).map(|i| format!("c-{i}")).collect::<Vec<_>>());
}

/// #1511 — a grant waiting for the window when its call ends is not sent:
/// the call has no credit left to give.
#[cfg(feature = "fixtures")]
#[tokio::test]
async fn a_stream_grant_waiting_when_its_call_ends_is_not_sent() {
    let server = build_node().await;
    let caller = build_node().await;
    handshake_pair(&caller, &server).await;
    let _serve = server
        .serve_rpc_streaming(
            "linger",
            Arc::new(EmitThenLinger {
                n: 2,
                linger: Duration::from_millis(300),
            }),
        )
        .expect("serve_rpc_streaming");
    let window = GrantWindow::install(&caller);
    let mut stream = caller
        .call_streaming(
            server.node_id(),
            "linger",
            Bytes::new(),
            CallOptions {
                stream_window_initial: Some(2),
                ..Default::default()
            },
        )
        .await
        .expect("call_streaming");
    window.refuse_next(usize::MAX);
    let mut got = 0;
    while let Some(item) = tokio::time::timeout(Duration::from_secs(10), stream.next())
        .await
        .expect("the call ends")
    {
        item.expect("chunk");
        got += 1;
    }
    assert_eq!(got, 2);
    assert!(
        window.refused() > 0,
        "the grants were waiting when it ended"
    );
    // The window refills after the call has ended: nothing may follow. The
    // stream is still held, so its CANCEL-on-drop is not in the count.
    let before = window.delivered();
    window.refuse_next(0);
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        window.delivered(),
        before,
        "a grant was sent for a call that had ended"
    );
    drop(stream);
}

// ============================================================================
// One side is gone mid-stream (failure-mode audit issues 116 and 117).
// ============================================================================

const HEARTBEAT: Duration = Duration::from_millis(200);

/// Counts the handlers that are running: a handler holds one of these.
struct Running(Arc<std::sync::atomic::AtomicUsize>);

impl Running {
    fn enter(count: &Arc<std::sync::atomic::AtomicUsize>) -> Self {
        count.fetch_add(1, Ordering::SeqCst);
        Self(Arc::clone(count))
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Serves all three streaming shapes and ignores cancellation: it stops only
/// when its input ends, its sink closes or it is dropped.
struct Endless(Arc<std::sync::atomic::AtomicUsize>);

#[async_trait::async_trait]
impl RpcStreamingHandler for Endless {
    async fn call(&self, _ctx: RpcContext, sink: RpcResponseSink) -> Result<(), RpcHandlerError> {
        let _running = Running::enter(&self.0);
        while sink.send_wait(vec![0u8; 512]).await.is_ok() {}
        Ok(())
    }
}

#[async_trait::async_trait]
impl RpcDuplexHandler for Endless {
    async fn call(
        &self,
        _ctx: RpcStreamingContext,
        mut requests: RequestStream,
        responses: RpcResponseSink,
    ) -> Result<(), RpcHandlerError> {
        let _running = Running::enter(&self.0);
        while let Some(body) = requests.next().await {
            responses.send(body);
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl RpcClientStreamingHandler for Endless {
    async fn call(
        &self,
        _ctx: RpcStreamingContext,
        mut requests: RequestStream,
    ) -> Result<RpcResponsePayload, RpcHandlerError> {
        let _running = Running::enter(&self.0);
        while requests.next().await.is_some() {}
        std::future::pending().await
    }
}

/// A caller with one call of each shape open on `server`, each past its first
/// message, and the count of the handlers running.
struct OpenCalls {
    server: Arc<MeshNode>,
    caller: Arc<MeshNode>,
    running: Arc<std::sync::atomic::AtomicUsize>,
    download: net::adapter::net::mesh_rpc::RpcStream,
    duplex: net::adapter::net::mesh_rpc::DuplexCallRaw,
    upload: net::adapter::net::mesh_rpc::ClientStreamCallRaw,
    _serving: Vec<net::adapter::net::mesh_rpc::ServeHandle>,
}

/// `deadline` counts from just before the calls open.
async fn open_calls(heartbeat: Duration, deadline: Option<Duration>) -> OpenCalls {
    let build = || async {
        let cfg = test_config().with_heartbeat_interval(heartbeat);
        let node = MeshNode::new(EntityKeypair::generate(), cfg).await;
        Arc::new(node.expect("MeshNode::new"))
    };
    let (server, caller) = (build().await, build().await);
    handshake_pair(&caller, &server).await;
    let running = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let endless = Arc::new(Endless(Arc::clone(&running)));
    let serving = vec![
        server
            .serve_rpc_streaming("download", Arc::clone(&endless))
            .expect("serve download"),
        server
            .serve_rpc_duplex("duplex", Arc::clone(&endless))
            .expect("serve duplex"),
        server
            .serve_rpc_client_stream("upload", endless)
            .expect("serve upload"),
    ];
    let id = server.node_id();
    let opts = CallOptions {
        deadline: deadline.map(|after| std::time::Instant::now() + after),
        ..Default::default()
    };
    let mut upload = caller
        .call_client_stream(id, "upload", opts.clone())
        .await
        .expect("open upload");
    upload.send(Bytes::from_static(b"a")).await.expect("send");
    let mut duplex = caller
        .call_duplex(id, "duplex", opts.clone())
        .await
        .expect("open duplex");
    duplex.send(Bytes::from_static(b"a")).await.expect("send");
    duplex.next().await.expect("echo").expect("echo is Ok");
    let mut download = caller
        .call_streaming(id, "download", Bytes::new(), opts)
        .await
        .expect("open download");
    download.next().await.expect("chunk").expect("chunk is Ok");
    let all = Arc::clone(&running);
    assert!(
        wait_until(
            move || all.load(Ordering::SeqCst) == 3,
            Duration::from_secs(2)
        )
        .await,
        "all three handlers run"
    );
    OpenCalls {
        server,
        caller,
        running,
        download,
        duplex,
        upload,
        _serving: serving,
    }
}

/// Nothing gets through between the two any more, and neither is told.
fn cut(a: &MeshNode, b: &MeshNode) {
    a.block_peer(b.local_addr());
    b.block_peer(a.local_addr());
}

/// Read `stream` to its error, which has to come.
async fn error_of<S>(mut stream: S) -> RpcError
where
    S: futures::Stream<Item = Result<Bytes, RpcError>> + Unpin,
{
    let read = async {
        while let Some(item) = stream.next().await {
            if let Err(error) = item {
                return error;
            }
        }
        panic!("the stream ended as if it were complete");
    };
    tokio::time::timeout(Duration::from_secs(10), read)
        .await
        .expect("the stream neither went on nor ended")
}

/// The caller of a provider that vanished without a word is told, on every
/// shape and with no deadline to help.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_vanished_provider_ends_its_callers_streams() {
    let calls = open_calls(HEARTBEAT, None).await;
    cut(&calls.caller, &calls.server);
    let finish = tokio::time::timeout(Duration::from_secs(10), calls.upload.finish());
    let (download, duplex, upload) =
        tokio::join!(error_of(calls.download), error_of(calls.duplex), async {
            finish.await.expect("finish() returns")
        },);
    assert!(matches!(download, RpcError::Transport(_)), "{download:?}");
    assert!(matches!(duplex, RpcError::Transport(_)), "{duplex:?}");
    assert!(matches!(upload, Err(RpcError::Transport(_))), "{upload:?}");
}

/// A stream ends at its deadline on the caller's own clock. The provider
/// enforces the deadline too, but here nothing it says arrives.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_streams_deadline_holds_when_the_provider_cannot_say_so() {
    // Slow heartbeats, so that the caller does not give the silent provider up
    // before the deadline.
    let deadline = Duration::from_secs(1);
    let calls = open_calls(Duration::from_secs(2), Some(deadline)).await;
    cut(&calls.caller, &calls.server);
    let started = std::time::Instant::now();
    let (download, duplex) = tokio::join!(error_of(calls.download), error_of(calls.duplex));
    assert!(matches!(download, RpcError::Timeout { .. }), "{download:?}");
    assert!(matches!(duplex, RpcError::Timeout { .. }), "{duplex:?}");
    assert!(started.elapsed() < Duration::from_secs(3));
}

/// A node that shuts down ends the streams it has open itself: no session
/// counts as live, and nothing more is received.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_callers_own_shutdown_ends_its_streams() {
    let calls = open_calls(HEARTBEAT, None).await;
    net::adapter::Adapter::shutdown(calls.caller.as_ref())
        .await
        .expect("shut down");
    let (download, duplex) = tokio::join!(error_of(calls.download), error_of(calls.duplex));
    assert!(matches!(download, RpcError::Transport(_)), "{download:?}");
    assert!(matches!(duplex, RpcError::Transport(_)), "{duplex:?}");
}

/// A provider does not keep the calls of a caller that vanished: no CANCEL
/// comes, no deadline was set, and the handlers wait for credit or for input.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_vanished_callers_public_streams_end() {
    let calls = open_calls(HEARTBEAT, None).await;
    cut(&calls.caller, &calls.server);
    let running = Arc::clone(&calls.running);
    // Three session timeouts of 5 s.
    let ended = wait_until(
        move || running.load(Ordering::SeqCst) == 0,
        Duration::from_secs(30),
    )
    .await;
    let left = calls.running.load(Ordering::SeqCst);
    assert!(ended, "{left} handlers still run for a caller that is gone");
}
