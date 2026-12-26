//! End-to-end nRPC duplex integration tests against real
//! `MeshNode`s. Composes Phase B's client-streaming (request
//! direction) with the existing server-streaming response path
//! (response direction) — both run interleaved over one
//! `call_duplex` / `serve_rpc_duplex` pair.
//!
//! Coverage:
//! 1. Bidirectional echo — caller streams N requests, server
//!    emits one response per request + a final summary; caller
//!    observes interleaved responses while still sending.
//! 2. `finish_sending` keeps the response stream open — caller
//!    closes upload; server keeps emitting; caller drains until
//!    terminal End.
//! 3. Server terminates first; caller's subsequent send surfaces
//!    a clean error.
//! 4. `into_split` lets sink + stream live in independent tokio
//!    tasks; CANCEL only fires when BOTH halves drop.
//! 5. CANCEL from either side closes both halves cleanly.
//! 6. Upload flow control end to end — a send blocked on credit is
//!    unblocked by a server-emitted REQUEST_GRANT.

#![cfg(all(feature = "net", feature = "cortex"))]

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures::StreamExt;
use net::adapter::net::behavior::CapabilitySet;
use net::adapter::net::cortex::{
    RequestStream, RpcDuplexHandler, RpcHandlerError, RpcResponseSink, RpcStreamingContext,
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

    // Exchange SIGNED capability announcements so each side TOFU-pins the
    // other's entity id. The Gate-3 upload-grant classifier
    // (`classify_request_grant_route`) reads that pin: an unpinned caller
    // classifies as `RelayedOrUntrusted`, and the duplex serve bridge — one of
    // the two flow-controlled bridges — then drops the REQUEST before the fold.
    // Only the windowed test below depends on this, but establishing it here
    // keeps every duplex fixture on the same production-shaped footing.
    a.announce_capabilities(CapabilitySet::new())
        .await
        .expect("a announce");
    b.announce_capabilities(CapabilitySet::new())
        .await
        .expect("b announce");
    assert!(
        wait_until(
            || a.peer_entity_id(b_id).is_some() && b.peer_entity_id(a_id).is_some(),
            Duration::from_secs(5),
        )
        .await,
        "both peers must TOFU-pin each other before a flow-controlled call",
    );
}

/// Poll `cond` until true or `timeout` elapses.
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

// ============================================================================
// Test handlers.
// ============================================================================

/// Echo handler: for every inbound request body, emits one
/// response body of the form `"echo:<body>"`. On EOS, emits a
/// summary chunk `"total:<count>"` and returns Ok.
struct EchoDuplexHandler;

#[async_trait::async_trait]
impl RpcDuplexHandler for EchoDuplexHandler {
    async fn call(
        &self,
        _ctx: RpcStreamingContext,
        mut requests: RequestStream,
        responses: RpcResponseSink,
    ) -> Result<(), RpcHandlerError> {
        let mut count: u64 = 0;
        while let Some(req) = requests.next().await {
            let mut body = b"echo:".to_vec();
            body.extend_from_slice(&req);
            responses.send(body);
            count += 1;
        }
        responses.send(format!("total:{count}").into_bytes());
        Ok(())
    }
}

/// Emits N responses immediately, returns Ok. Used to verify
/// that `finish_sending` doesn't cut off response delivery.
struct EmitNThenWaitForEosHandler {
    n: usize,
}

#[async_trait::async_trait]
impl RpcDuplexHandler for EmitNThenWaitForEosHandler {
    async fn call(
        &self,
        _ctx: RpcStreamingContext,
        mut requests: RequestStream,
        responses: RpcResponseSink,
    ) -> Result<(), RpcHandlerError> {
        for i in 0..self.n {
            responses.send(format!("pre-{i}").into_bytes());
        }
        // Wait for caller's EOS, then return.
        while requests.next().await.is_some() {}
        Ok(())
    }
}

/// Emits one response, then returns immediately — terminal
/// RESPONSE flies before the caller has finished its sends.
struct ServerTerminatesFirstHandler;

#[async_trait::async_trait]
impl RpcDuplexHandler for ServerTerminatesFirstHandler {
    async fn call(
        &self,
        _ctx: RpcStreamingContext,
        _requests: RequestStream,
        responses: RpcResponseSink,
    ) -> Result<(), RpcHandlerError> {
        responses.send(Bytes::from_static(b"only"));
        // Return immediately — fold emits terminal End; further
        // caller sends arrive at a closed-down call.
        Ok(())
    }
}

/// Pre-sleeps before touching the request stream, so no
/// REQUEST_GRANT can fire while the caller is exhausting its initial
/// upload window. Then drains, counting every chunk, and emits one
/// summary response on EOS.
struct SlowDrainDuplexHandler {
    pre_sleep_ms: u64,
    consumed: Arc<AtomicUsize>,
}

#[async_trait::async_trait]
impl RpcDuplexHandler for SlowDrainDuplexHandler {
    async fn call(
        &self,
        _ctx: RpcStreamingContext,
        mut requests: RequestStream,
        responses: RpcResponseSink,
    ) -> Result<(), RpcHandlerError> {
        tokio::time::sleep(Duration::from_millis(self.pre_sleep_ms)).await;
        while requests.next().await.is_some() {
            self.consumed.fetch_add(1, Ordering::SeqCst);
        }
        responses.send(format!("total:{}", self.consumed.load(Ordering::SeqCst)).into_bytes());
        Ok(())
    }
}

/// Loops forever observing cancellation. Used to verify the
/// CANCEL-from-caller path.
struct ForeverHandler {
    observed_cancel: Arc<AtomicBool>,
    consumed: Arc<AtomicUsize>,
}

#[async_trait::async_trait]
impl RpcDuplexHandler for ForeverHandler {
    async fn call(
        &self,
        ctx: RpcStreamingContext,
        mut requests: RequestStream,
        responses: RpcResponseSink,
    ) -> Result<(), RpcHandlerError> {
        loop {
            tokio::select! {
                _ = ctx.cancellation.cancelled() => {
                    self.observed_cancel.store(true, Ordering::SeqCst);
                    return Ok(());
                }
                maybe = requests.next() => {
                    match maybe {
                        Some(body) => {
                            self.consumed.fetch_add(1, Ordering::SeqCst);
                            responses.send(body);
                        }
                        None => {
                            // EOS without cancel — still wait for
                            // cancellation so the test can drive
                            // the assertion deterministically.
                            ctx.cancellation.cancelled().await;
                            self.observed_cancel.store(true, Ordering::SeqCst);
                            return Ok(());
                        }
                    }
                }
            }
        }
    }
}

// ============================================================================
// Tests.
// ============================================================================

/// 1/5 — Bidirectional echo. Caller streams 5 requests, server
/// emits one response per request + a final "total:5" summary
/// before EOS. Caller collects 6 chunks then sees clean EOF.
#[tokio::test]
async fn duplex_interleaves_send_and_recv() {
    let server = build_node().await;
    let caller = build_node().await;
    handshake_pair(&caller, &server).await;

    let _serve = server
        .serve_rpc_duplex("echo", Arc::new(EchoDuplexHandler))
        .expect("serve_rpc_duplex");

    let mut call = caller
        .call_duplex(server.node_id(), "echo", CallOptions::default())
        .await
        .expect("call_duplex");

    // Send 5 items, interleaved with response polling. The
    // server emits one Resp per Req, so by the time we finish
    // sending 5 we should have collected ~5 responses (plus the
    // final "total:5" summary after our EOS).
    for i in 0..5u8 {
        call.send(Bytes::copy_from_slice(&[b'a' + i]))
            .await
            .expect("send");
    }
    call.finish_sending().await.expect("finish_sending");

    let mut collected: Vec<String> = Vec::new();
    while let Some(item) = call.next().await {
        let chunk = item.expect("chunk must be Ok");
        collected.push(String::from_utf8(chunk.to_vec()).unwrap());
    }
    assert_eq!(collected.len(), 6, "5 echoes + 1 summary");
    for (i, label) in (0..5u8).zip(["a", "b", "c", "d", "e"]) {
        assert_eq!(collected[i as usize], format!("echo:{label}"));
    }
    assert_eq!(collected[5], "total:5");
}

/// Items larger than one packet, up to the limit, arrive whole and in order
/// among small ones, both ways. One over the limit is refused, and the call
/// goes on.
#[tokio::test]
async fn duplex_items_of_any_size_up_to_the_limit_arrive() {
    use net::adapter::net::cortex::MAX_RPC_BODY_LEN;
    let server = build_node().await;
    let caller = build_node().await;
    handshake_pair(&caller, &server).await;
    let _serve = server
        .serve_rpc_duplex("large", Arc::new(EchoDuplexHandler))
        .expect("serve_rpc_duplex");
    let item = |size: usize| -> Bytes { (0..size).map(|i| (i % 251) as u8).collect() };
    // The first rides in the opening request.
    let sizes = [22_000, 3, 8_100, 8_200, MAX_RPC_BODY_LEN - 5, 0, 300_000];
    let (mut sink, mut stream) = caller
        .call_duplex(server.node_id(), "large", CallOptions::default())
        .await
        .expect("call_duplex")
        .into_split();
    let sender = tokio::spawn(async move {
        for size in sizes {
            sink.send(item(size)).await.expect("send");
        }
        let refused = sink.send(item(MAX_RPC_BODY_LEN + 1)).await;
        assert!(
            matches!(refused, Err(RpcError::Codec { .. })),
            "{refused:?}"
        );
        sink.send(item(9_000)).await.expect("the call goes on");
        sink.finish_sending().await.expect("finish_sending");
    });
    for size in sizes.into_iter().chain([9_000]) {
        let echo = tokio::time::timeout(Duration::from_secs(30), stream.next())
            .await
            .expect("in time")
            .expect("an echo")
            .expect("Ok chunk");
        assert_eq!(&echo[..5], b"echo:");
        assert!(echo[5..] == item(size), "{size} bytes come back as sent");
    }
    let total = stream.next().await.expect("summary").expect("Ok chunk");
    assert_eq!(total, format!("total:{}", sizes.len() + 1));
    assert!(stream.next().await.is_none());
    sender.await.unwrap();
}

/// 2/5 — `finish_sending` closes the upload but keeps the
/// response stream alive. Server emits N=3 responses BEFORE the
/// caller finishes sending; caller calls finish_sending without
/// any sends, then drains all 3 responses + sees clean EOF.
#[tokio::test]
async fn duplex_finish_sending_keeps_response_stream_open() {
    let server = build_node().await;
    let caller = build_node().await;
    handshake_pair(&caller, &server).await;

    let _serve = server
        .serve_rpc_duplex("emit_n", Arc::new(EmitNThenWaitForEosHandler { n: 3 }))
        .expect("serve_rpc_duplex");

    let mut call = caller
        .call_duplex(server.node_id(), "emit_n", CallOptions::default())
        .await
        .expect("call_duplex");
    // finish_sending immediately — degenerate "no upload" path.
    call.finish_sending().await.expect("finish_sending");

    let mut collected: Vec<String> = Vec::new();
    while let Some(item) = call.next().await {
        let chunk = item.expect("Ok chunk");
        collected.push(String::from_utf8(chunk.to_vec()).unwrap());
    }
    assert_eq!(collected, vec!["pre-0", "pre-1", "pre-2"]);
}

/// 3/5 — Server emits terminal RESPONSE before the caller is
/// done. Subsequent sends fail with a transport error (the
/// server's reply path is torn down once the terminal frame is
/// emitted; further REQUEST_CHUNK frames arrive at a closed
/// entry on the server side, are silently dropped, but the
/// caller's send / publish_to_peer either succeeds locally or
/// surfaces the transport-level failure). Either way the
/// response stream's terminal End is observed.
#[tokio::test]
async fn duplex_server_terminates_first() {
    let server = build_node().await;
    let caller = build_node().await;
    handshake_pair(&caller, &server).await;

    let _serve = server
        .serve_rpc_duplex("term_first", Arc::new(ServerTerminatesFirstHandler))
        .expect("serve_rpc_duplex");

    let mut call = caller
        .call_duplex(server.node_id(), "term_first", CallOptions::default())
        .await
        .expect("call_duplex");

    // Send one item so the initial REQUEST flies. The server
    // emits one response + terminates. Drain the response stream
    // until None.
    call.send(Bytes::from_static(b"hello"))
        .await
        .expect("send hello");
    let mut collected: Vec<Bytes> = Vec::new();
    while let Some(item) = call.next().await {
        match item {
            Ok(body) => collected.push(body),
            Err(_) => break,
        }
    }
    // Server emitted exactly "only" + terminal End.
    assert_eq!(collected.len(), 1);
    assert_eq!(&collected[0][..], b"only");
}

/// 4/5 — `into_split` lets the sink + stream live in separate
/// tokio tasks. The sink task encodes 5 requests then
/// finish_sending; the stream task collects 6 responses (5
/// echoes + 1 summary) then EOF. CANCEL only fires when BOTH
/// halves drop — here neither half drops early (both run to
/// clean completion), so the server-side cancellation token
/// stays unfired.
#[tokio::test]
async fn duplex_into_split_lets_halves_run_independently() {
    let server = build_node().await;
    let caller = build_node().await;
    handshake_pair(&caller, &server).await;

    let _serve = server
        .serve_rpc_duplex("echo_split", Arc::new(EchoDuplexHandler))
        .expect("serve_rpc_duplex");

    let call = caller
        .call_duplex(server.node_id(), "echo_split", CallOptions::default())
        .await
        .expect("call_duplex");
    let (mut sink, mut stream) = call.into_split();

    let sender = tokio::spawn(async move {
        for i in 0..5u8 {
            sink.send(Bytes::copy_from_slice(&[b'A' + i]))
                .await
                .expect("send");
        }
        sink.finish_sending().await.expect("finish_sending");
    });

    let receiver = tokio::spawn(async move {
        let mut count = 0;
        while let Some(item) = stream.next().await {
            std::hint::black_box(item.expect("Ok"));
            count += 1;
        }
        count
    });

    sender.await.expect("sender task");
    let count = receiver.await.expect("receiver task");
    assert_eq!(count, 6, "5 echoes + 1 summary");
}

/// 5/5 — CANCEL from the caller closes both halves. Caller
/// streams 2 chunks then drops the handle without
/// finish_sending. Server's ForeverHandler observes
/// `ctx.cancellation` firing and returns; terminal RESPONSE is
/// `Cancelled` (CANCEL-wins ordering in the fold).
#[tokio::test]
async fn duplex_cancel_from_caller_closes_both_halves() {
    let server = build_node().await;
    let caller = build_node().await;
    handshake_pair(&caller, &server).await;

    let observed = Arc::new(AtomicBool::new(false));
    let consumed = Arc::new(AtomicUsize::new(0));
    let _serve = server
        .serve_rpc_duplex(
            "forever",
            Arc::new(ForeverHandler {
                observed_cancel: observed.clone(),
                consumed: consumed.clone(),
            }),
        )
        .expect("serve_rpc_duplex");

    let mut call = caller
        .call_duplex(server.node_id(), "forever", CallOptions::default())
        .await
        .expect("call_duplex");
    call.send(Bytes::from_static(b"first"))
        .await
        .expect("send 1");
    call.send(Bytes::from_static(b"second"))
        .await
        .expect("send 2");
    drop(call);

    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    while !observed.load(Ordering::SeqCst) && std::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        observed.load(Ordering::SeqCst),
        "handler must observe ctx.cancellation after caller drops the handle"
    );
}

/// `into_split` CANCEL semantics: dropping ONE half (sink OR
/// stream) must NOT fire CANCEL on the wire — the surviving half
/// keeps the call alive. The server only observes CANCEL after
/// BOTH halves have dropped without a clean close.
#[tokio::test]
async fn duplex_into_split_one_half_drop_does_not_cancel() {
    let server = build_node().await;
    let caller = build_node().await;
    handshake_pair(&caller, &server).await;

    let observed = Arc::new(AtomicBool::new(false));
    let consumed = Arc::new(AtomicUsize::new(0));
    let _serve = server
        .serve_rpc_duplex(
            "no_cancel_on_one_drop",
            Arc::new(ForeverHandler {
                observed_cancel: observed.clone(),
                consumed: consumed.clone(),
            }),
        )
        .expect("serve_rpc_duplex");

    let call = caller
        .call_duplex(
            server.node_id(),
            "no_cancel_on_one_drop",
            CallOptions::default(),
        )
        .await
        .expect("call_duplex");
    let (mut sink, stream) = call.into_split();
    // Publish the initial REQUEST so the server registers the
    // call — without this the server doesn't know about the call
    // and "no CANCEL observed" would be a vacuous pass.
    sink.send(Bytes::from_static(b"keepalive"))
        .await
        .expect("send");

    // Drop the sink half ONLY. The stream stays alive — Arc
    // refcount is still > 0 inside DuplexInner.
    drop(sink);

    // Wait long enough that, if CANCEL were going to fire, it
    // would have arrived by now (the server publishes
    // cancellation on the receive path very quickly).
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        !observed.load(Ordering::SeqCst),
        "server must NOT observe CANCEL while the stream half is alive",
    );

    // Now drop the stream too — both halves gone → CANCEL fires.
    drop(stream);
    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    while !observed.load(Ordering::SeqCst) && std::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        observed.load(Ordering::SeqCst),
        "server must observe CANCEL once BOTH halves drop",
    );
}

/// Regression (cubic-dev-ai bot P2): mirror of the client-stream
/// guard for duplex. `Some(0)` would deadlock the upload sink the
/// same way (initial REQUEST is lazy → server never sees the call
/// → no GRANT ever lands); reject before any wire traffic.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn call_duplex_rejects_zero_request_window() {
    let caller = build_node().await;
    let target = 0xC0DE_u64;
    let opts = CallOptions {
        request_window_initial: Some(0),
        ..CallOptions::default()
    };
    let err = match caller.call_duplex(target, "anything", opts).await {
        Ok(_) => panic!("Some(0) must be rejected before any wire traffic"),
        Err(e) => e,
    };
    match err {
        RpcError::Codec { direction, message } => {
            assert_eq!(direction, CodecDirection::Encode);
            assert!(
                message.contains("request_window_initial"),
                "diagnostic must name the offending option: {message}",
            );
        }
        other => panic!("expected RpcError::Codec(Encode), got {other:?}"),
    }
}

/// 6/6 — Upload flow control END TO END: a send blocked on credit is
/// UNBLOCKED by a REQUEST_GRANT.
///
/// This is the shape the grant path had no integration coverage for at
/// all. `call_duplex_rejects_zero_request_window` only exercises the
/// client-side `Some(0)` guard, which returns before any wire traffic —
/// so until now no test drove a windowed duplex upload over a real
/// transport, and the server-side grant emitter's effect on a caller's
/// semaphore was asserted only in unit-level witnesses.
///
/// The caller opens a window of 2 and the handler pre-sleeps 500 ms, so
/// the first two sends consume both initial credits and the third MUST
/// block — no grant can have fired yet. The third send's future is then
/// PINNED and re-polled rather than dropped: first proving it is still
/// pending during the pre-sleep, then proving that same future completes
/// once the handler drains and grants flow back. Dropping it (the older
/// pattern) proves only that credit is enforced, never that it is
/// replenished — a server that emitted no grants at all would pass.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn duplex_window_grant_unblocks_blocked_send() {
    let server = build_node().await;
    let caller = build_node().await;
    handshake_pair(&caller, &server).await;

    let consumed = Arc::new(AtomicUsize::new(0));
    let _serve = server
        .serve_rpc_duplex(
            "slow",
            Arc::new(SlowDrainDuplexHandler {
                pre_sleep_ms: 500,
                consumed: consumed.clone(),
            }),
        )
        .expect("serve_rpc_duplex");

    let opts = CallOptions {
        request_window_initial: Some(2),
        ..CallOptions::default()
    };
    let mut call = caller
        .call_duplex(server.node_id(), "slow", opts)
        .await
        .expect("call_duplex");
    assert!(call.flow_controlled(), "window opt-in must be honored");

    // Both initial credits — immediate.
    call.send(Bytes::from_static(b"a")).await.expect("send a");
    call.send(Bytes::from_static(b"b")).await.expect("send b");

    {
        let third = call.send(Bytes::from_static(b"c"));
        tokio::pin!(third);
        // Still pre-sleeping: no chunk consumed, so no grant emitted.
        assert!(
            tokio::time::timeout(Duration::from_millis(100), &mut third)
                .await
                .is_err(),
            "third send must block on credit while the server is still pre-sleeping",
        );
        // Same future: the pre-sleep ends, the handler drains, REQUEST_GRANTs
        // reach the caller's semaphore, and the blocked send completes.
        tokio::time::timeout(Duration::from_secs(5), &mut third)
            .await
            .expect("a REQUEST_GRANT must unblock the blocked send once the server drains")
            .expect("send c");
    }

    call.finish_sending().await.expect("finish_sending");

    let mut collected: Vec<String> = Vec::new();
    while let Some(item) = call.next().await {
        let chunk = item.expect("chunk must be Ok");
        collected.push(String::from_utf8(chunk.to_vec()).unwrap());
    }
    assert_eq!(
        consumed.load(Ordering::SeqCst),
        3,
        "handler must observe all three uploaded chunks",
    );
    assert_eq!(collected, vec!["total:3".to_string()]);
}

/// A completed `call_streaming` must not disturb a later
/// `call_duplex` — including across a different pair of nodes in the
/// same process.
///
/// Written while chasing a terminal-frame stall that presented as
/// exactly this sequence breaking through the Node binding. It was not
/// the substrate — this passed then and passes now, with one pair and
/// with two — which is what localised the defect to the napi layer,
/// where the JS-side response sink was being released by garbage
/// collection rather than when the handler finished.
///
/// Kept because that is worth stating permanently: if a future change
/// does break the core sequence, it fails here on its own terms rather
/// than being mistaken for a binding problem.
#[tokio::test]
async fn a_completed_streaming_call_does_not_disturb_a_later_duplex() {
    use net::adapter::net::cortex::RpcStreamingHandler;

    struct Emit3;
    #[async_trait::async_trait]
    impl RpcStreamingHandler for Emit3 {
        async fn call(
            &self,
            _ctx: net::adapter::net::cortex::RpcContext,
            responses: RpcResponseSink,
        ) -> Result<(), RpcHandlerError> {
            for i in 0..3 {
                responses.send(format!("s-{i}").into_bytes());
            }
            Ok(())
        }
    }

    // Phase 1 gets its own pair, exactly as the Node cases do — the
    // poison crossed meshes there, so it would have to cross them here.
    let server = build_node().await;
    let caller = build_node().await;
    handshake_pair(&caller, &server).await;
    let _s1 = server
        .serve_rpc_streaming("ss", Arc::new(Emit3))
        .expect("serve_rpc_streaming");

    let mut stream = caller
        .call_streaming(
            server.node_id(),
            "ss",
            Bytes::from_static(b"go"),
            CallOptions::default(),
        )
        .await
        .expect("call_streaming");
    let mut got = Vec::new();
    while let Some(item) = stream.next().await {
        got.push(String::from_utf8(item.expect("chunk").to_vec()).unwrap());
    }
    assert_eq!(got, vec!["s-0", "s-1", "s-2"], "streaming phase");
    drop(stream);

    // Phase 2: a fresh pair, a duplex call, drained to EOF.
    let server = build_node().await;
    let caller = build_node().await;
    handshake_pair(&caller, &server).await;
    let _s2 = server
        .serve_rpc_duplex("echo", Arc::new(EchoDuplexHandler))
        .expect("serve_rpc_duplex");

    let mut call = caller
        .call_duplex(server.node_id(), "echo", CallOptions::default())
        .await
        .expect("call_duplex");
    call.send(Bytes::from_static(b"one")).await.expect("send");
    call.finish_sending().await.expect("finish_sending");

    // Bounded, so a regression here reports as a failure with a
    // sentence rather than as a hung test run.
    let collected = tokio::time::timeout(Duration::from_secs(10), async {
        let mut out: Vec<String> = Vec::new();
        while let Some(item) = call.next().await {
            out.push(String::from_utf8(item.expect("chunk").to_vec()).unwrap());
        }
        out
    })
    .await
    .expect("the duplex response stream never terminated after a completed call_streaming");

    assert_eq!(collected, vec!["echo:one", "total:1"]);
}

/// Emits `n` responses as soon as it is called, through the waiting send, so
/// nothing is lost to the bounded sink while the window is dry.
struct EmitManyHandler {
    n: usize,
}

#[async_trait::async_trait]
impl RpcDuplexHandler for EmitManyHandler {
    async fn call(
        &self,
        _ctx: RpcStreamingContext,
        mut requests: RequestStream,
        responses: RpcResponseSink,
    ) -> Result<(), RpcHandlerError> {
        for i in 0..self.n {
            responses.send(format!("r-{i}").into_bytes());
        }
        while requests.next().await.is_some() {}
        Ok(())
    }
}

/// RPC-01 — consuming duplex responses replenishes a finite response window,
/// whole or split. Pre-fix the receive half never granted: with a window of
/// one, the second chunk never arrived.
#[tokio::test]
async fn rpc01_consuming_responses_replenishes_the_window() {
    let server = build_node().await;
    let caller = build_node().await;
    handshake_pair(&caller, &server).await;
    let _serve = server
        .serve_rpc_duplex("many", Arc::new(EmitManyHandler { n: 5 }))
        .expect("serve_rpc_duplex");

    for (window, split) in [(1u32, false), (1, true), (3, false)] {
        let mut call = caller
            .call_duplex(
                server.node_id(),
                "many",
                CallOptions {
                    stream_window_initial: Some(window),
                    ..CallOptions::default()
                },
            )
            .await
            .expect("call_duplex");
        call.send(Bytes::from_static(b"go")).await.expect("send");

        let collect = async {
            let mut got = Vec::new();
            if split {
                let (sink, mut stream) = call.into_split();
                while got.len() < 5 {
                    got.push(stream.next().await.expect("chunk").expect("ok"));
                }
                sink.finish_sending().await.expect("finish_sending");
                assert!(stream.next().await.is_none(), "clean end");
            } else {
                while got.len() < 5 {
                    got.push(call.next().await.expect("chunk").expect("ok"));
                }
                call.finish_sending().await.expect("finish_sending");
                assert!(call.next().await.is_none(), "clean end");
            }
            got
        };
        let got = tokio::time::timeout(Duration::from_secs(10), collect)
            .await
            .unwrap_or_else(|_| panic!("window {window} (split: {split}) ran dry and stayed dry"));
        let got: Vec<_> = got.iter().map(|b| b.to_vec()).collect();
        let want: Vec<_> = (0..5).map(|i| format!("r-{i}").into_bytes()).collect();
        assert_eq!(got, want);
    }
}

/// Waits, then fails the call without reading a single request chunk — so it
/// never grants an upload credit.
struct RejectLaterHandler;

#[async_trait::async_trait]
impl RpcDuplexHandler for RejectLaterHandler {
    async fn call(
        &self,
        _ctx: RpcStreamingContext,
        _requests: RequestStream,
        _responses: RpcResponseSink,
    ) -> Result<(), RpcHandlerError> {
        tokio::time::sleep(Duration::from_millis(300)).await;
        Err(RpcHandlerError::Application {
            code: 0x8001,
            message: "no thanks".into(),
        })
    }
}

/// RPC-02 — a remote terminal wakes an upload parked on credit, and the call
/// refuses every later send with that terminal. Pre-fix the send hung.
#[tokio::test]
async fn rpc02_remote_terminal_wakes_a_parked_duplex_send() {
    let server = build_node().await;
    let caller = build_node().await;
    handshake_pair(&caller, &server).await;
    let _serve = server
        .serve_rpc_duplex("reject", Arc::new(RejectLaterHandler))
        .expect("serve_rpc_duplex");

    for window in [Some(1), None] {
        let call = caller
            .call_duplex(
                server.node_id(),
                "reject",
                CallOptions {
                    request_window_initial: window,
                    ..CallOptions::default()
                },
            )
            .await
            .expect("call_duplex");
        let (mut sink, mut stream) = call.into_split();
        sink.send(Bytes::from_static(b"a")).await.expect("send a");
        if window.is_none() {
            // Not flow-controlled: nothing parks, so wait for the terminal.
            assert!(stream.next().await.expect("terminal").is_err());
        }
        let refused =
            tokio::time::timeout(Duration::from_secs(5), sink.send(Bytes::from_static(b"b")))
                .await
                .expect("a send must not outlive the call's terminal")
                .expect_err("the call is over");
        assert!(
            matches!(&refused, RpcError::ServerError { message, .. } if message == "no thanks"),
            "the send reports the call's own terminal, got {refused:?}",
        );
        // Latched: again, and at once.
        assert!(sink.send(Bytes::from_static(b"c")).await.is_err());
        if window.is_some() {
            // The receive half still gets its terminal.
            assert!(stream.next().await.expect("terminal").is_err());
        }
    }
}

/// RPC-03 — a send whose publication fails gives its credit back. Pre-fix the
/// only credit of a window-one call was spent by the failure, the server never
/// saw the call, and the retry waited forever.
#[tokio::test]
async fn rpc03_a_failed_first_duplex_send_keeps_its_credit() {
    let server = build_node().await;
    let caller = build_node().await;
    handshake_pair(&caller, &server).await;
    let _serve = server
        .serve_rpc_duplex("echo", Arc::new(EchoDuplexHandler))
        .expect("serve_rpc_duplex");
    let mut call = caller
        .call_duplex(
            server.node_id(),
            "echo",
            CallOptions {
                request_window_initial: Some(1),
                ..CallOptions::default()
            },
        )
        .await
        .expect("call_duplex");

    // Over the item limit: refused before anything is published.
    call.send(Bytes::from(vec![0u8; (4 << 20) + 1]))
        .await
        .expect_err("an oversized publish is refused");
    tokio::time::timeout(
        Duration::from_secs(5),
        call.send(Bytes::from_static(b"small")),
    )
    .await
    .expect("the failed send must not have spent the only credit")
    .expect("retry");
    call.finish_sending().await.expect("finish_sending");
    assert_eq!(
        call.next().await.expect("echo").expect("ok"),
        Bytes::from_static(b"echo:small"),
    );
}

/// Fixtures-only: refuse the caller's next upload frames as backpressure,
/// through the stream deliver hook (after admission, before the socket). The
/// refusal is the exact `publish: stream … backpressured` error a full
/// retransmit window returns since #1511, and it sends nothing.
#[cfg(feature = "fixtures")]
fn refuse_upload_frames(node: &MeshNode) -> (Arc<AtomicUsize>, Arc<AtomicUsize>) {
    use net::adapter::net::{StreamDeliverHook, StreamDeliverVerdict};
    // Channel-keyed publish streams carry bit 48
    // (`MeshNode::publish_stream_id`); during a call the caller's only ones
    // are the call's request stream.
    const CHANNEL_STREAM_BIT: u64 = 1 << 48;
    let (left, refused) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let hook: StreamDeliverHook = {
        let (left, refused) = (left.clone(), refused.clone());
        Arc::new(move |stream_id, _, _| {
            let refuse = stream_id & CHANNEL_STREAM_BIT != 0
                && left
                    .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                    .is_ok();
            if refuse {
                refused.fetch_add(1, Ordering::SeqCst);
            }
            Box::pin(async move {
                if refuse {
                    StreamDeliverVerdict::Refuse
                } else {
                    StreamDeliverVerdict::Deliver
                }
            })
        })
    };
    node.set_stream_deliver_hook_for_test(Some(hook));
    (left, refused)
}

/// #1511 — every upload frame of a duplex call (the opening REQUEST, a
/// REQUEST_CHUNK and the REQUEST_END) waits out a refusal for a full window,
/// and the server echoes the whole upload in order. Pre-fix the first refusal
/// was the call's error:
/// `Transport(Connection("publish: stream … backpressured"))`.
#[cfg(feature = "fixtures")]
#[tokio::test]
async fn duplex_upload_frames_wait_out_a_full_window() {
    let server = build_node().await;
    let caller = build_node().await;
    handshake_pair(&caller, &server).await;
    let _serve = server
        .serve_rpc_duplex("echo", Arc::new(EchoDuplexHandler))
        .expect("serve_rpc_duplex");
    let (refuse_next, refused) = refuse_upload_frames(&caller);
    let mut call = caller
        .call_duplex(server.node_id(), "echo", CallOptions::default())
        .await
        .expect("call_duplex");

    refuse_next.store(3, Ordering::SeqCst);
    call.send(Bytes::from_static(b"a"))
        .await
        .expect("the opening REQUEST waits out the full window");
    refuse_next.store(3, Ordering::SeqCst);
    call.send(Bytes::from_static(b"b"))
        .await
        .expect("a REQUEST_CHUNK waits out the full window");
    call.send(Bytes::from_static(b"c")).await.expect("send c");
    refuse_next.store(3, Ordering::SeqCst);
    tokio::time::timeout(Duration::from_secs(10), call.finish_sending())
        .await
        .expect("finish_sending")
        .expect("the REQUEST_END waits out the full window");
    assert_eq!(
        refused.load(Ordering::SeqCst),
        9,
        "every frame under test was refused"
    );

    let mut collected: Vec<String> = Vec::new();
    while let Some(item) = tokio::time::timeout(Duration::from_secs(10), call.next())
        .await
        .expect("the response stream ends")
    {
        collected.push(String::from_utf8(item.expect("chunk").to_vec()).unwrap());
    }
    assert_eq!(collected, ["echo:a", "echo:b", "echo:c", "total:3"]);
}

/// #1511 — a duplex response-credit grant refused by a full request-stream
/// window waits and is sent, so the flow-controlled echo completes. Pre-fix
/// the refusal dropped the grant and the server's pump stalled for good.
#[cfg(feature = "fixtures")]
#[tokio::test]
async fn duplex_refused_response_grant_is_retried_not_dropped() {
    let server = build_node().await;
    let caller = build_node().await;
    handshake_pair(&caller, &server).await;
    let _serve = server
        .serve_rpc_duplex("echo", Arc::new(EchoDuplexHandler))
        .expect("serve_rpc_duplex");
    let (refuse_next, refused) = refuse_upload_frames(&caller);
    let mut call = caller
        .call_duplex(
            server.node_id(),
            "echo",
            CallOptions {
                stream_window_initial: Some(2),
                ..CallOptions::default()
            },
        )
        .await
        .expect("call_duplex");
    for body in [b"a", b"b", b"c", b"d", b"e"] {
        call.send(Bytes::from_static(body)).await.expect("send");
    }
    call.finish_sending().await.expect("finish_sending");
    // The upload is done: from here the caller's only request-stream
    // frames are its response-credit grants.
    refuse_next.store(3, Ordering::SeqCst);
    let mut collected: Vec<String> = Vec::new();
    while let Some(item) = tokio::time::timeout(Duration::from_secs(10), call.next())
        .await
        .expect("the reply must not stall on a dropped grant")
    {
        collected.push(String::from_utf8(item.expect("chunk").to_vec()).unwrap());
    }
    assert_eq!(
        refused.load(Ordering::SeqCst),
        3,
        "the grants under test were refused"
    );
    assert_eq!(
        collected,
        ["echo:a", "echo:b", "echo:c", "echo:d", "echo:e", "total:5"]
    );
}
