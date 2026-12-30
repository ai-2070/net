//! End-to-end supply side for **local tool publication** (V2 Phase 2, Slice
//! A1): a node announces its *own* in-process tools via
//! `ServerPublisher::publish_tools` with a callback-backed [`ToolInvoker`] —
//! no wrapped MCP server — and another node discovers, describes, and invokes
//! them through the *same* announce/describe/serve path `net wrap` uses.
//!
//! This is the inverse of `wrap_end_to_end.rs`: the invoke seam is a plain
//! Rust closure instead of a `tools/call` on a child process, proving the
//! publication machinery is source-agnostic and — crucially — that the
//! existing demand-side discovery + describe protocol reads a local
//! publication with no consume-side change (the "Mac Hermes lists and invokes
//! pc/*" acceptance, at the wire layer).
//!
//! No fixture: the two-node mesh harness is pure SDK, so this runs on a plain
//! `cargo test -p net-mesh-mcp` (unlike the fixture-gated wrap tests).

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use net_mcp::bridge::{DescribeResponse, DESCRIBE_SERVICE};
use net_mcp::spec::{CallToolResult, Implementation, Tool};
use net_mcp::wrap::{
    CredentialStatus, InvokePolicy, LoweringContext, McpError, OwnerScope, PolicyContext,
    PolicyDecision, ServerPublisher, Substitutability, ToolInvoker, WrapConfig,
};
use net_sdk::capabilities::CapabilityFilter;
use net_sdk::mesh::{Mesh, MeshBuilder};
use net_sdk::mesh_rpc::CallOptions;
use serde_json::json;

/// A callback-backed invoker: it runs plain Rust instead of a wrapped MCP
/// server. `echo` returns its `message`; `add` sums `a` + `b` as structured
/// content; anything else is a tool-level error. A call counter proves the
/// closure actually executed for the round-trip (not a cached announcement).
#[derive(Default)]
struct LocalTools {
    calls: AtomicUsize,
}

#[async_trait]
impl ToolInvoker for LocalTools {
    async fn call_tool(
        &self,
        name: &str,
        arguments: serde_json::Value,
    ) -> Result<CallToolResult, McpError> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        match name {
            "echo" => {
                let msg = arguments
                    .get("message")
                    .and_then(|v| v.as_str())
                    .unwrap_or("");
                Ok(CallToolResult::text_ok(msg))
            }
            "add" => {
                let a = arguments.get("a").and_then(|v| v.as_i64()).unwrap_or(0);
                let b = arguments.get("b").and_then(|v| v.as_i64()).unwrap_or(0);
                let mut result = CallToolResult::text_ok((a + b).to_string());
                result.structured_content = Some(json!({ "sum": a + b }));
                Ok(result)
            }
            other => Ok(CallToolResult::text_error(format!("unknown tool: {other}"))),
        }
    }
}

fn tool(name: &str, description: &str, schema: serde_json::Value) -> Tool {
    Tool {
        name: name.to_string(),
        title: None,
        description: Some(description.to_string()),
        input_schema: schema,
        output_schema: None,
    }
}

fn local_tools() -> Vec<Tool> {
    vec![
        tool(
            "echo",
            "Return the message.",
            json!({ "type": "object", "properties": { "message": { "type": "string" } } }),
        ),
        tool(
            "add",
            "Sum two integers.",
            json!({
                "type": "object",
                "properties": { "a": { "type": "integer" }, "b": { "type": "integer" } }
            }),
        ),
    ]
}

fn ctx() -> LoweringContext {
    LoweringContext {
        server_version: "hermes-1.0".to_string(),
        credential_status: CredentialStatus::None,
        substitutability: Substitutability::ProviderLocal,
        pricing: Default::default(),
    }
}

fn hermes_impl() -> Implementation {
    Implementation {
        name: "hermes".to_string(),
        version: "1.0".to_string(),
    }
}

/// An invoke policy that denies `echo` (with a distinctive reason) but allows
/// everything else — proves flipping the preset from allow-all to a deny is a
/// config change, and that a deny surfaces as `denied`, not a tool result.
struct DenyEcho;

#[async_trait]
impl InvokePolicy for DenyEcho {
    async fn check(&self, ctx: &PolicyContext) -> PolicyDecision {
        if ctx.tool_id == "echo" {
            PolicyDecision::deny("blocked by test policy")
        } else {
            PolicyDecision::Allow
        }
    }
}

/// A repeated invoke costs one round trip, not two; and a descriptor that no
/// longer describes the tool is not decided on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_repeated_invoke_does_not_describe_again_until_something_changes() {
    use net_mcp::serve::{
        gated_invoke, CapabilityGateway, CapabilityId, ConsentPolicy, GatedOutcome, MeshGateway,
    };

    let caller = Arc::new(build_mesh(&[0x5Cu8; 32]).await);
    let host = Arc::new(build_mesh(&[0x5Cu8; 32]).await);
    handshake(&caller, &host).await;
    let host_id = host.inner().node_id();
    let publisher = ServerPublisher::new(Arc::clone(&host));
    let mut publication = publisher
        .publish_tools(
            &local_tools(),
            Arc::new(LocalTools::default()),
            ctx(),
            WrapConfig::owner_only(hermes_impl(), caller.origin_hash()),
        )
        .await
        .expect("publish");
    let announced = || fully_announced(&caller, host_id, "echo");
    assert!(wait_until(announced, Duration::from_secs(5)).await);

    let gateway = MeshGateway::new(Arc::clone(&caller));
    let id = |tool: &str| CapabilityId::new(host_id.to_string(), tool.to_string());
    let mut consent = ConsentPolicy::new();
    consent.allow(id("echo"));
    consent.allow(id("add"));
    let invoke = |tool: &str, args| {
        let (gateway, consent, id) = (&gateway, &consent, id(tool));
        async move { gated_invoke(gateway, consent, None, None, &id, args).await }
    };
    let said = |outcome: GatedOutcome| match outcome {
        GatedOutcome::Invoked(result) => result.text(),
        other => panic!("not invoked: {other:?}"),
    };

    for i in 0..10 {
        let args = json!({ "message": format!("m{i}") });
        assert_eq!(said(invoke("echo", args).await), format!("m{i}"));
    }
    assert_eq!(gateway.catalog_requests(), 1, "one describe for ten calls");
    // Each tool is its own descriptor, and validation still uses it.
    let bad = invoke("add", json!({ "a": "one", "b": 2 })).await;
    assert!(matches!(bad, GatedOutcome::ValidationFailed(_)), "{bad:?}");
    let sum = invoke("add", json!({ "a": 1, "b": 2 })).await;
    assert_eq!((said(sum).as_str(), gateway.catalog_requests()), ("3", 2));
    // What a person or model asks to see is always fetched.
    gateway.describe(&id("echo")).await.expect("describe");
    assert_eq!(gateway.catalog_requests(), 3);

    // `echo` now wants `text`. Once that is announced, the old descriptor is
    // not used: the argument it allowed is refused before it leaves.
    let schema = json!({
        "type": "object",
        "properties": { "text": { "type": "string" } },
        "required": ["text"],
    });
    let changed = [tool("echo", "Return the text.", schema)];
    publication.refresh(&changed).await.expect("refresh");
    let key = "tool::echo::schema_hash";
    let hash_seen = |mesh: &Mesh| {
        let seen = mesh.capabilities_of(host_id)?;
        seen.capabilities.metadata.get(key).cloned()
    };
    let wanted = hash_seen(&host).expect("announced on the host");
    let arrived = || hash_seen(&caller).as_ref() == Some(&wanted);
    assert!(wait_until(arrived, Duration::from_secs(20)).await);
    let old = invoke("echo", json!({ "message": "hi" })).await;
    assert!(matches!(old, GatedOutcome::ValidationFailed(_)), "{old:?}");
    assert_eq!(gateway.catalog_requests(), 4);

    // A call that does not succeed is followed by a fresh describe.
    said(invoke("echo", json!({ "text": "hi" })).await);
    assert_eq!(gateway.catalog_requests(), 4);
    drop(publication);
    let echo = id("echo");
    let once = net_mcp::serve::InvokeSafety::AtMostOnce;
    let gone = gateway.invoke(&echo, json!({ "text": "hi" }), once, None);
    let gone = tokio::time::timeout(Duration::from_secs(60), gone).await;
    let gone = gone.expect("an answer");
    assert!(!matches!(&gone, Ok(r) if !r.is_error), "{gone:?}");
    let _ = gateway.describe_for_invoke(&id("echo")).await;
    assert!(gateway.catalog_requests() > 4);
}

/// A repeated search asks a provider for its catalog once, until what the
/// provider announces changes, or it goes quiet, or a call to it fails.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_repeated_search_does_not_fetch_again_until_something_changes() {
    use net_mcp::serve::{CapabilityGateway, CapabilityId, InvokeSafety, MeshGateway};

    let caller = Arc::new(build_mesh(&[0x5Eu8; 32]).await);
    let host = Arc::new(build_mesh(&[0x5Eu8; 32]).await);
    handshake(&caller, &host).await;
    let host_id = host.inner().node_id();
    let mut publication = ServerPublisher::new(Arc::clone(&host))
        .publish_tools(
            &local_tools(),
            Arc::new(LocalTools::default()),
            ctx(),
            WrapConfig::owner_only(hermes_impl(), caller.origin_hash()),
        )
        .await
        .expect("publish");
    let announced = |tag: &str| fully_announced(&caller, host_id, tag);
    assert!(wait_until(|| announced("add"), Duration::from_secs(5)).await);
    // All of what the host announces: a later part of it is a change too.
    let set = |mesh: &Mesh| Some(mesh.capabilities_of(host_id)?.capabilities);
    let caught_up = || set(&caller) == set(&host);
    assert!(wait_until(caught_up, Duration::from_secs(20)).await);

    let gateway = MeshGateway::new(Arc::clone(&caller));
    let search = |query: &'static str| {
        let gateway = &gateway;
        async move {
            let found = gateway.search(query).await.expect("search");
            let mut ids: Vec<_> = found.into_iter().map(|s| s.id.capability).collect();
            ids.sort();
            ids
        }
    };
    assert_eq!(search("").await, ["add", "echo"]);
    for _ in 0..5 {
        assert_eq!(search("").await, ["add", "echo"]);
        assert_eq!(search("echo").await, ["echo"], "the query still filters");
    }
    assert_eq!(gateway.catalog_requests(), 1, "one fetch for 11 searches");

    // A call that fails drops the catalog along with the descriptor.
    let echo = CapabilityId::new(host_id.to_string(), "echo".to_string());
    let missing = CapabilityId::new(host_id.to_string(), "missing".to_string());
    let failed = gateway
        .invoke(&missing, json!({}), InvokeSafety::AtMostOnce, None)
        .await;
    assert!(!matches!(&failed, Ok(r) if !r.is_error), "{failed:?}");
    search("").await;
    assert_eq!(gateway.catalog_requests(), 2);
    // A describe that agrees with the catalog leaves it alone.
    gateway.describe(&echo).await.expect("describe");
    search("").await;
    assert_eq!(gateway.catalog_requests(), 3, "only the describe");

    // A changed tool set shows once it is announced.
    let one = [tool("ping", "Ping.", json!({ "type": "object" }))];
    publication.refresh(&one).await.expect("refresh");
    assert!(wait_until(|| announced("ping"), Duration::from_secs(20)).await);
    assert_eq!(search("").await, ["ping"]);
    assert_eq!(gateway.catalog_requests(), 4);
    assert_eq!(search("").await, ["ping"]);
    assert_eq!(gateway.catalog_requests(), 4);

    // The host vanishes without a word. It is asked again, and so not found,
    // rather than listed from memory for as long as its announcement lasts.
    let addr = host.inner().local_addr().to_string();
    caller.block_peer(&addr).expect("block");
    let quiet = || !caller.peer_heard_within(host_id, Duration::from_secs(15));
    assert!(wait_until(quiet, Duration::from_secs(25)).await);
    let asked = tokio::time::timeout(Duration::from_secs(1), search("")).await;
    assert!(
        asked.is_err() || asked == Ok(vec![]),
        "from memory: {asked:?}"
    );
    if announced("ping") {
        assert_eq!(gateway.catalog_requests(), 5);
    }
}

/// A provider that has gone quiet is described again before it is invoked. The
/// describe is what finds it dead, quickly and without a call whose outcome
/// nobody knows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_provider_that_went_quiet_is_described_before_it_is_invoked() {
    use net_mcp::serve::{CapabilityGateway, CapabilityId, MeshGateway};

    let caller = Arc::new(build_mesh(&[0x5Du8; 32]).await);
    let host = Arc::new(build_mesh(&[0x5Du8; 32]).await);
    handshake(&caller, &host).await;
    let host_id = host.inner().node_id();
    let _publication = ServerPublisher::new(Arc::clone(&host))
        .publish_tools(
            &local_tools(),
            Arc::new(LocalTools::default()),
            ctx(),
            WrapConfig::owner_only(hermes_impl(), caller.origin_hash()),
        )
        .await
        .expect("publish");
    let announced = || fully_announced(&caller, host_id, "echo");
    assert!(wait_until(announced, Duration::from_secs(5)).await);

    let gateway = MeshGateway::new(Arc::clone(&caller));
    let echo = CapabilityId::new(host_id.to_string(), "echo".to_string());
    for _ in 0..2 {
        gateway.describe_for_invoke(&echo).await.expect("describe");
    }
    assert_eq!(gateway.catalog_requests(), 1, "remembered");

    // The host vanishes without a word.
    let addr = host.inner().local_addr().to_string();
    caller.block_peer(&addr).expect("block");
    let quiet = || !caller.peer_heard_within(host_id, Duration::from_secs(2));
    assert!(wait_until(quiet, Duration::from_secs(10)).await);
    assert!(caller.capabilities_of(host_id).is_some(), "still announced");
    let asked = gateway.describe_for_invoke(&echo);
    let asked = tokio::time::timeout(Duration::from_secs(1), asked).await;
    assert!(!matches!(asked, Ok(Ok(_))), "answered from memory");
    assert_eq!(gateway.catalog_requests(), 2);

    // Back again, it answers as before.
    caller.unblock_peer(&addr).expect("unblock");
    gateway.describe_for_invoke(&echo).await.expect("describe");
}

/// Whether `mesh` has the whole of an announcement by `node` that carries
/// `tag`. An announcement arrives in parts, so the tag alone can be there
/// first, and the gateway remembers nothing on the strength of a partial one.
fn fully_announced(mesh: &Mesh, node: u64, tag: &str) -> bool {
    let tag = CapabilityFilter::new().require_tag(tag);
    let found = mesh.find_capabilities(&tag);
    found.iter().any(|c| c.node_id == node && c.complete)
}

async fn build_mesh(psk: &[u8; 32]) -> Mesh {
    MeshBuilder::new("127.0.0.1:0", psk)
        .expect("mesh builder")
        .build()
        .await
        .expect("build mesh")
}

/// Bidirectionally connect two meshes and start their receive loops (the SDK
/// cross-node test idiom, as `wrap_end_to_end.rs`).
async fn handshake(a: &Mesh, b: &Mesh) {
    let pub_b = *b.inner().public_key();
    let nid_b = b.inner().node_id();
    let nid_a = a.inner().node_id();
    let addr_b = b.inner().local_addr();
    let (r1, r2) = tokio::join!(b.inner().accept(nid_a), async {
        tokio::time::sleep(Duration::from_millis(50)).await;
        a.inner().connect(addr_b, &pub_b, nid_b).await
    });
    r1.expect("accept");
    r2.expect("connect");
    a.start().expect("mesh start");
    b.start().expect("mesh start");
    // A provider lets in the callers it lists once they prove who they are.
    a.prove_identity_to(nid_b).await.expect("prove identity");
}

async fn wait_until<F: FnMut() -> bool>(mut cond: F, timeout: Duration) -> bool {
    let deadline = std::time::Instant::now() + timeout;
    while std::time::Instant::now() < deadline {
        if cond() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    cond()
}

async fn call_bounded(
    caller: &Mesh,
    target: u64,
    service: &str,
    body: Bytes,
) -> Result<net_sdk::mesh_rpc::RpcReply, String> {
    match tokio::time::timeout(
        Duration::from_secs(5),
        caller.call(target, service, body, CallOptions::default()),
    )
    .await
    {
        Ok(Ok(reply)) => Ok(reply),
        Ok(Err(e)) => Err(format!("rpc error: {e:?}")),
        Err(_) => Err("call timed out".to_string()),
    }
}

/// Retry a call a few times — the first cross-node call to a freshly-served
/// handler can lose its reply before the per-caller reply subscription
/// propagates; a retry lands (same rationale as `wrap_end_to_end.rs`).
async fn call_retry(
    caller: &Mesh,
    target: u64,
    service: &str,
    body: impl Fn() -> Bytes,
) -> Result<net_sdk::mesh_rpc::RpcReply, String> {
    let mut last = String::new();
    for _ in 0..5 {
        match call_bounded(caller, target, service, body()).await {
            Ok(reply) => return Ok(reply),
            Err(e) => {
                last = e;
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    }
    Err(last)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn local_tools_are_discovered_described_and_invoked_across_two_nodes() {
    let caller = build_mesh(&[0x51u8; 32]).await; // node A (consumer)
    let host = Arc::new(build_mesh(&[0x51u8; 32]).await); // node B (provider)
    handshake(&caller, &host).await;
    let b_id = host.inner().node_id();

    // Owner-only to the caller's origin — admits it for both describe + invoke.
    let config = WrapConfig::owner_only(
        net_mcp::spec::Implementation {
            name: "hermes".to_string(),
            version: "1.0".to_string(),
        },
        caller.origin_hash(),
    );
    let invoker = Arc::new(LocalTools::default());
    let publisher = ServerPublisher::new(Arc::clone(&host));
    let publication = publisher
        .publish_tools(
            &local_tools(),
            Arc::clone(&invoker) as Arc<dyn ToolInvoker>,
            ctx(),
            config,
        )
        .await
        .expect("publish local tools on the host");
    assert!(publication.tools().iter().any(|t| t == "echo"));
    assert!(publication.tools().iter().any(|t| t == "add"));
    assert!(publication.skipped_tools().is_empty());

    // The consumer discovers the provider advertising `echo` through the fold —
    // the same discovery path a wrapped MCP server uses.
    let filter = CapabilityFilter::new().require_tag("echo");
    assert!(
        wait_until(
            || caller.find_nodes(&filter).contains(&b_id),
            Duration::from_secs(5),
        )
        .await,
        "consumer discovers the local `echo` capability",
    );

    // Describe: the consumer reads the local tool's schema + description off the
    // same `mcp.bridge.describe` service — this is what the demand-side gateway
    // fetches to validate arguments and render the tool.
    let describe_reply = call_retry(&caller, b_id, DESCRIBE_SERVICE, || {
        Bytes::from_static(b"{}")
    })
    .await
    .expect("describe succeeds");
    let described: DescribeResponse =
        serde_json::from_slice(describe_reply.body.as_ref()).expect("decode DescribeResponse");
    let echo = described
        .tools
        .iter()
        .find(|t| t.tool_id == "echo")
        .expect("echo present in the described catalog");
    assert_eq!(echo.description.as_deref(), Some("Return the message."));
    assert_eq!(echo.input_schema["properties"]["message"]["type"], "string");
    assert_eq!(echo.credential_status, "none");
    assert_eq!(echo.substitutability, "provider_local");
    // The schema content hash rides over the wire so a consumer can cache by it.
    assert_eq!(
        echo.schema_hash,
        net_mcp::wrap::schema_hash(&echo.input_schema)
    );
    assert!(!echo.schema_hash.is_empty());

    // Invoke: the mesh call reaches the callback invoker and the result
    // round-trips, structured content included.
    let reply = call_retry(&caller, b_id, "echo", || {
        Bytes::from(serde_json::to_vec(&json!({ "message": "hi local" })).unwrap())
    })
    .await
    .expect("echo call succeeds");
    let result: CallToolResult =
        serde_json::from_slice(reply.body.as_ref()).expect("decode CallToolResult");
    assert!(!result.is_error);
    assert_eq!(result.text(), "hi local");

    let add_reply = call_retry(&caller, b_id, "add", || {
        Bytes::from(serde_json::to_vec(&json!({ "a": 2, "b": 3 })).unwrap())
    })
    .await
    .expect("add call succeeds");
    let add_result: CallToolResult =
        serde_json::from_slice(add_reply.body.as_ref()).expect("decode add result");
    assert_eq!(add_result.structured_content, Some(json!({ "sum": 5 })));
    assert!(
        invoker.calls.load(Ordering::Relaxed) >= 2,
        "the callback invoker actually ran for each invoke",
    );

    // Withdraw reverses the publication (services + announcement).
    publication.withdraw().await.expect("withdraw");
    assert!(
        !host
            .find_nodes(&CapabilityFilter::new().require_tag("echo"))
            .contains(&b_id),
        "withdraw clears the announced tool set",
    );

    caller.shutdown().await.ok();
    drop(publisher);
    if let Ok(host) = Arc::try_unwrap(host) {
        host.shutdown().await.ok();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_invoke_policy_denies_an_admitted_call() {
    // The invoke-path enforcement hook: an admitted (in-scope) caller is still
    // subject to the provider's policy. `DenyEcho` allows `add` but blocks
    // `echo` — flipping the allow-all preset to a deny is a config change, not
    // new plumbing.
    let caller = build_mesh(&[0x53u8; 32]).await;
    let host = Arc::new(build_mesh(&[0x53u8; 32]).await);
    handshake(&caller, &host).await;
    let b_id = host.inner().node_id();

    let mut config = WrapConfig::owner_only(hermes_impl(), caller.origin_hash());
    config.policy = Some(Arc::new(DenyEcho)); // flip the preset
    let invoker = Arc::new(LocalTools::default());
    let publisher = ServerPublisher::new(Arc::clone(&host));
    let _publication = publisher
        .publish_tools(
            &local_tools(),
            invoker as Arc<dyn ToolInvoker>,
            ctx(),
            config,
        )
        .await
        .expect("publish local tools");

    let filter = CapabilityFilter::new().require_tag("echo");
    assert!(
        wait_until(
            || caller.find_nodes(&filter).contains(&b_id),
            Duration::from_secs(5),
        )
        .await,
        "discovery is unaffected by the invoke policy",
    );

    // `add` is allowed by the policy → it still invokes and runs.
    let add_reply = call_retry(&caller, b_id, "add", || {
        Bytes::from(serde_json::to_vec(&json!({ "a": 2, "b": 3 })).unwrap())
    })
    .await
    .expect("add is allowed by the policy");
    let add_result: CallToolResult =
        serde_json::from_slice(add_reply.body.as_ref()).expect("decode add result");
    assert_eq!(add_result.text(), "5");

    // `echo` is denied by the policy. Warm up the per-caller reply channel (a
    // fast rejection can outrace the first subscription), then the structured
    // ERR_POLICY denial lands — the caller never gets a tool result.
    let echo_body = || Bytes::from(serde_json::to_vec(&json!({ "message": "hi" })).unwrap());
    let _ = call_bounded(&caller, b_id, "echo", echo_body()).await;
    let err = call_bounded(&caller, b_id, "echo", echo_body())
        .await
        .expect_err("the policy denies echo");
    assert!(
        err.contains("blocked by test policy"),
        "expected the policy reason in the denial, got: {err}",
    );

    caller.shutdown().await.ok();
    drop(_publication);
    drop(publisher);
    if let Ok(host) = Arc::try_unwrap(host) {
        host.shutdown().await.ok();
    }
}

/// A policy that records every consultation — for proving the policy is never
/// asked about a call that can't execute.
struct CountingPolicy {
    consulted: Arc<std::sync::atomic::AtomicUsize>,
}

#[async_trait]
impl InvokePolicy for CountingPolicy {
    async fn check(&self, _ctx: &PolicyContext) -> PolicyDecision {
        self.consulted
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        PolicyDecision::deny("counted, then denied")
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_structurally_invalid_call_never_reaches_the_policy() {
    // Arguments are parsed BEFORE the policy hook: a real approval policy may
    // prompt a human operator, and a call that can never execute (non-object
    // arguments) must be rejected as ERR_BAD_REQUEST without consulting it.
    let caller = build_mesh(&[0x54u8; 32]).await;
    let host = Arc::new(build_mesh(&[0x54u8; 32]).await);
    handshake(&caller, &host).await;
    let b_id = host.inner().node_id();

    let consulted = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let mut config = WrapConfig::owner_only(hermes_impl(), caller.origin_hash());
    config.policy = Some(Arc::new(CountingPolicy {
        consulted: Arc::clone(&consulted),
    }));
    let invoker = Arc::new(LocalTools::default());
    let publisher = ServerPublisher::new(Arc::clone(&host));
    let _publication = publisher
        .publish_tools(
            &local_tools(),
            invoker as Arc<dyn ToolInvoker>,
            ctx(),
            config,
        )
        .await
        .expect("publish local tools");

    let filter = CapabilityFilter::new().require_tag("echo");
    assert!(
        wait_until(
            || caller.find_nodes(&filter).contains(&b_id),
            Duration::from_secs(5),
        )
        .await,
        "tools discovered",
    );

    // Structurally invalid arguments (a JSON array, not an object). Warm up
    // the per-caller reply channel first (a fast rejection can outrace the
    // first subscription).
    let bad_body = || Bytes::from_static(b"[1,2,3]");
    let _ = call_bounded(&caller, b_id, "echo", bad_body()).await;
    let err = call_bounded(&caller, b_id, "echo", bad_body())
        .await
        .expect_err("non-object arguments are rejected");
    assert!(
        err.contains("must be a JSON object"),
        "expected the bad-request reason, got: {err}",
    );
    assert_eq!(
        consulted.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "the policy was never consulted for a call that can't execute",
    );

    // A well-formed call DOES reach the policy (which denies it) — the hook
    // still runs, just after parsing.
    let good_body = || Bytes::from(serde_json::to_vec(&json!({ "message": "hi" })).unwrap());
    let err = call_bounded(&caller, b_id, "echo", good_body())
        .await
        .expect_err("the counting policy denies");
    assert!(err.contains("counted, then denied"), "got: {err}");
    assert!(consulted.load(std::sync::atomic::Ordering::SeqCst) >= 1);

    caller.shutdown().await.ok();
    drop(_publication);
    drop(publisher);
    if let Ok(host) = Arc::try_unwrap(host) {
        host.shutdown().await.ok();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_caller_outside_the_owner_scope_cannot_invoke_a_local_tool() {
    // The owner-scope gate applies to `publish_tools` exactly as to
    // `publish_server`: an excluded caller can discover but never invoke.
    let caller = build_mesh(&[0x52u8; 32]).await;
    let host = Arc::new(build_mesh(&[0x52u8; 32]).await);
    handshake(&caller, &host).await;
    let b_id = host.inner().node_id();

    let mut config = WrapConfig::owner_only(
        net_mcp::spec::Implementation {
            name: "hermes".to_string(),
            version: "1.0".to_string(),
        },
        0xDEAD_BEEF,
    );
    config.scope = OwnerScope::owner_only(0xDEAD_BEEF); // not the caller
    let invoker = Arc::new(LocalTools::default());
    let publisher = ServerPublisher::new(Arc::clone(&host));
    let _publication = publisher
        .publish_tools(
            &local_tools(),
            invoker as Arc<dyn ToolInvoker>,
            ctx(),
            config,
        )
        .await
        .expect("publish local tools");

    let filter = CapabilityFilter::new().require_tag("echo");
    assert!(
        wait_until(
            || caller.find_nodes(&filter).contains(&b_id),
            Duration::from_secs(5),
        )
        .await,
        "the capability is reachable (discovery never implies invocation)",
    );

    // The owner-scope gate denies the excluded caller — either a structured
    // rejection or a dropped reply (an ultra-fast rejection can outrace the
    // reply subscription), both `Err`. Either way, no result reaches it.
    let outcome = call_bounded(
        &caller,
        b_id,
        "echo",
        Bytes::from(serde_json::to_vec(&json!({ "message": "denied" })).unwrap()),
    )
    .await;
    assert!(
        outcome.is_err(),
        "a caller outside the owner scope must not get a result; got {outcome:?}",
    );

    caller.shutdown().await.ok();
    drop(_publication);
    drop(publisher);
    if let Ok(host) = Arc::try_unwrap(host) {
        host.shutdown().await.ok();
    }
}

// ---------------------------------------------------------------------
// P2 WS-C: an announced price is an enforced price on this path too
// ---------------------------------------------------------------------

const TERMS: &str = r#"{"object":"net.pricing.terms@1"}"#;

/// A payment gate that admits everything and records what it redeemed.
struct RecordingAdmission {
    redeemed: parking_lot::Mutex<Vec<(String, String, bool)>>,
    /// Every offer publication / withdrawal, in order.
    offers: parking_lot::Mutex<Vec<String>>,
}

impl RecordingAdmission {
    fn new() -> Self {
        Self {
            redeemed: parking_lot::Mutex::new(Vec::new()),
            offers: parking_lot::Mutex::new(Vec::new()),
        }
    }

    fn offers(&self) -> Vec<String> {
        self.offers.lock().clone()
    }
}

#[async_trait]
impl net_mcp::serve::PaymentAdmission for RecordingAdmission {
    async fn redeem(
        &self,
        tool_id: &str,
        quote_id: &str,
        binding: Option<&[u8]>,
    ) -> Result<(), net_sdk::tool_payment::GateDenial> {
        self.redeemed
            .lock()
            .push((tool_id.to_string(), quote_id.to_string(), binding.is_some()));
        Ok(())
    }

    fn publish_offer(&self, tool_id: &str, _pricing_terms: &str) -> Result<(), String> {
        self.offers.lock().push(format!("publish:{tool_id}"));
        Ok(())
    }

    fn withdraw_offer(&self, tool_id: &str) {
        self.offers.lock().push(format!("withdraw:{tool_id}"));
    }
}

/// `call_bounded` with caller-supplied request headers (the payment quote
/// rides as a header, exactly as the demand-side gateway attaches it).
async fn call_with_headers(
    caller: &Mesh,
    target: u64,
    service: &str,
    body: Bytes,
    headers: Vec<(String, Vec<u8>)>,
) -> Result<net_sdk::mesh_rpc::RpcReply, String> {
    let opts = CallOptions {
        request_headers: headers,
        ..CallOptions::default()
    };
    match tokio::time::timeout(
        Duration::from_secs(5),
        caller.call(target, service, body, opts),
    )
    .await
    {
        Ok(Ok(reply)) => Ok(reply),
        Ok(Err(e)) => Err(format!("rpc error: {e:?}")),
        Err(_) => Err("call timed out".to_string()),
    }
}

/// A native tool priced through `publish_tools` is payment-gated end to
/// end: the unpaid call is refused before the invoker runs, the paid call
/// redeems its quote through the admission gate exactly once per invoke,
/// and an unpriced tool in the same publication stays free. Pricing rides
/// in `WrapConfig.pricing` here, proving the config→context fold prices
/// identically to a caller-built context.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_priced_local_tool_enforces_payment_before_the_invoker() {
    let caller = build_mesh(&[0x57u8; 32]).await;
    let host = Arc::new(build_mesh(&[0x57u8; 32]).await);
    handshake(&caller, &host).await;
    let b_id = host.inner().node_id();

    let gate = Arc::new(RecordingAdmission::new());
    let mut config = WrapConfig::owner_only(hermes_impl(), caller.origin_hash());
    config.pricing.insert("add".to_string(), TERMS.to_string());
    config.payment_admission = Some(gate.clone());

    let invoker = Arc::new(LocalTools::default());
    let publisher = ServerPublisher::new(Arc::clone(&host));
    let publication = publisher
        .publish_tools(
            &local_tools(),
            invoker as Arc<dyn ToolInvoker>,
            ctx(),
            config,
        )
        .await
        .expect("a priced publication with a gate publishes");

    let filter = CapabilityFilter::new().require_tag("add");
    assert!(
        wait_until(
            || caller.find_nodes(&filter).contains(&b_id),
            Duration::from_secs(5),
        )
        .await,
        "caller discovers the priced tool",
    );

    let add_body = || Bytes::from(serde_json::to_vec(&json!({ "a": 2, "b": 3 })).unwrap());

    // Unpaid: refused before the invoker (warm up the reply channel first —
    // a fast rejection can outrace the first subscription).
    let _ = call_bounded(&caller, b_id, "add", add_body()).await;
    let err = call_bounded(&caller, b_id, "add", add_body())
        .await
        .expect_err("a paid tool must refuse an unpaid call");
    assert!(
        err.contains("payment quote"),
        "the refusal names the missing quote: {err}"
    );
    assert!(
        gate.redeemed.lock().is_empty(),
        "nothing was redeemed for an unpaid call"
    );

    // Paid: the quote header rides the call, the gate redeems, the tool runs.
    let mut paid = Err("never called".to_string());
    for _ in 0..5 {
        paid = call_with_headers(
            &caller,
            b_id,
            "add",
            add_body(),
            vec![(
                net_mcp::serve::HDR_PAYMENT_QUOTE.to_string(),
                b"q-native-1".to_vec(),
            )],
        )
        .await;
        if paid.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let reply = paid.expect("the paid call serves");
    let result: CallToolResult =
        serde_json::from_slice(reply.body.as_ref()).expect("decode add result");
    assert_eq!(result.text(), "5");
    {
        let redeemed = gate.redeemed.lock();
        assert!(!redeemed.is_empty(), "the gate redeemed the quote");
        assert!(
            redeemed
                .iter()
                .all(|r| r == &("add".to_string(), "q-native-1".to_string(), false)),
            "every redemption was for this tool + quote: {redeemed:?}"
        );
    }

    // The unpriced sibling in the same publication stays free.
    let echo_reply = call_retry(&caller, b_id, "echo", || {
        Bytes::from(serde_json::to_vec(&json!({ "message": "free" })).unwrap())
    })
    .await
    .expect("the unpriced tool serves without payment");
    let echo_result: CallToolResult =
        serde_json::from_slice(echo_reply.body.as_ref()).expect("decode echo result");
    assert_eq!(echo_result.text(), "free");

    caller.shutdown().await.ok();
    drop(publication);
    drop(publisher);
    if let Ok(host) = Arc::try_unwrap(host) {
        host.shutdown().await.ok();
    }
}

/// The publish-time pricing guards hold on `publish_tools` exactly as on
/// `publish_server`: priced-without-gate refuses, a mis-keyed pricing map
/// refuses, and two disagreeing pricing sources refuse — all before
/// anything announces or serves.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn publish_tools_pricing_guards_fail_closed() {
    use net_mcp::wrap::WrapError;

    let host = Arc::new(build_mesh(&[0x58u8; 32]).await);
    let publisher = ServerPublisher::new(Arc::clone(&host));

    // Priced (via the lowering context) with no admission gate: refused.
    let mut priced_ctx = ctx();
    priced_ctx
        .pricing
        .insert("add".to_string(), TERMS.to_string());
    let config = WrapConfig::owner_only(hermes_impl(), 0);
    match publisher
        .publish_tools(
            &local_tools(),
            Arc::new(LocalTools::default()) as Arc<dyn ToolInvoker>,
            priced_ctx.clone(),
            config,
        )
        .await
    {
        Err(WrapError::PricedWithoutPaymentGate { count }) => assert_eq!(count, 1),
        Err(other) => panic!("expected PricedWithoutPaymentGate, got {other:?}"),
        Ok(_) => panic!("a priced publication without a gate must be refused"),
    }

    // Mis-keyed pricing (no such tool): refused even with a gate.
    let mut misskeyed = WrapConfig::owner_only(hermes_impl(), 0);
    misskeyed
        .pricing
        .insert("nope".to_string(), TERMS.to_string());
    misskeyed.payment_admission = Some(Arc::new(RecordingAdmission::new()));
    match publisher
        .publish_tools(
            &local_tools(),
            Arc::new(LocalTools::default()) as Arc<dyn ToolInvoker>,
            ctx(),
            misskeyed,
        )
        .await
    {
        Err(WrapError::PricingKeyUnmatched { keys }) => {
            assert_eq!(keys, vec!["nope".to_string()])
        }
        Err(other) => panic!("expected PricingKeyUnmatched, got {other:?}"),
        Ok(_) => panic!("a mis-keyed pricing map must be refused"),
    }

    // Two disagreeing pricing sources: refused rather than silently picking.
    let mut conflicted = WrapConfig::owner_only(hermes_impl(), 0);
    conflicted
        .pricing
        .insert("echo".to_string(), TERMS.to_string());
    conflicted.payment_admission = Some(Arc::new(RecordingAdmission::new()));
    match publisher
        .publish_tools(
            &local_tools(),
            Arc::new(LocalTools::default()) as Arc<dyn ToolInvoker>,
            priced_ctx,
            conflicted,
        )
        .await
    {
        Err(WrapError::PricingSourceConflict) => {}
        Err(other) => panic!("expected PricingSourceConflict, got {other:?}"),
        Ok(_) => panic!("disagreeing pricing sources must be refused"),
    }

    // Nothing announced through all three refusals.
    assert!(
        !host
            .find_nodes(&CapabilityFilter::new().require_tag("add"))
            .contains(&host.inner().node_id()),
        "a refused publish announces nothing",
    );

    drop(publisher);
    if let Ok(host) = Arc::try_unwrap(host) {
        host.shutdown().await.ok();
    }
}

/// P2 WS-C regression (H1): an announced price is an enforced price on the
/// **refresh** path too. A priced tool withdrawn and then re-added by
/// `LocalPublicationHandle::refresh` must still redeem its quote before the
/// invoker runs — the re-served handler carries the same payment gate as the
/// initial publish, never serving a re-announced price for free. Before the
/// fix, the local refresh path rebuilt the handler without `.with_payment`,
/// so a re-appearing priced tool was discovered as paid but served free.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refreshed_priced_local_tool_still_enforces_payment() {
    let caller = build_mesh(&[0x5Au8; 32]).await;
    let host = Arc::new(build_mesh(&[0x5Au8; 32]).await);
    handshake(&caller, &host).await;
    let b_id = host.inner().node_id();

    let gate = Arc::new(RecordingAdmission::new());
    let mut config = WrapConfig::owner_only(hermes_impl(), caller.origin_hash());
    config.pricing.insert("add".to_string(), TERMS.to_string());
    config.payment_admission = Some(gate.clone());

    let invoker = Arc::new(LocalTools::default());
    let publisher = ServerPublisher::new(Arc::clone(&host));
    let mut publication = publisher
        .publish_tools(
            &local_tools(),
            invoker as Arc<dyn ToolInvoker>,
            ctx(),
            config,
        )
        .await
        .expect("a priced publication with a gate publishes");

    // Churn the inventory: withdraw `add` (refresh to the echo-only set), then
    // re-add it. The re-served handler must re-enforce the announced price.
    let echo_only: Vec<Tool> = local_tools()
        .into_iter()
        .filter(|t| t.name == "echo")
        .collect();
    publication.refresh(&echo_only).await.expect("withdraw add");
    let delta = publication
        .refresh(&local_tools())
        .await
        .expect("re-add add");
    assert!(
        delta.added.iter().any(|t| t == "add"),
        "add was re-served by the refresh: {delta:?}",
    );

    // The re-announcement carries `add` again. Asserted on the HOST's own
    // index, not the caller's, and without a `wait_until`: the origin-side
    // announce rate limit (`min_announce_interval`, 10 s by default) coalesces
    // every announce this test makes after the first, so when the peer-visible
    // set converges is a function of that window, not of the refresh. The
    // self-index is the announcement this node would ship, updated
    // synchronously by `refresh` — the same idiom the withdraw assertion in
    // `local_tools_are_discovered_described_and_invoked_across_two_nodes` uses.
    let filter = CapabilityFilter::new().require_tag("add");
    assert!(
        host.find_nodes(&filter).contains(&b_id),
        "the refreshed priced tool is re-announced",
    );

    // Cross-node, and independent of the announce window: the caller reads the
    // refreshed catalog straight off the live describe service, so `add` is
    // demand-side visible again — announced as priced — before the payment
    // assertions below.
    let describe_reply = call_retry(&caller, b_id, DESCRIBE_SERVICE, || {
        Bytes::from_static(b"{}")
    })
    .await
    .expect("describe succeeds after refresh");
    let described: DescribeResponse =
        serde_json::from_slice(describe_reply.body.as_ref()).expect("decode DescribeResponse");
    let add_described = described
        .tools
        .iter()
        .find(|t| t.tool_id == "add")
        .expect("add is back in the described catalog after refresh");
    assert_eq!(
        add_described.pricing_terms.as_deref(),
        Some(TERMS),
        "the re-described tool still announces its price",
    );

    let add_body = || Bytes::from(serde_json::to_vec(&json!({ "a": 2, "b": 3 })).unwrap());

    // Unpaid after refresh: still refused before the invoker (warm the reply
    // channel first — a fast rejection can outrace the first subscription).
    let _ = call_bounded(&caller, b_id, "add", add_body()).await;
    let err = call_bounded(&caller, b_id, "add", add_body())
        .await
        .expect_err("a re-announced priced tool must still refuse an unpaid call");
    assert!(
        err.contains("payment quote"),
        "the refusal names the missing quote: {err}"
    );
    assert!(
        gate.redeemed.lock().is_empty(),
        "nothing was redeemed for an unpaid call after refresh"
    );

    // Paid after refresh: the quote header rides the call, the gate redeems.
    let mut paid = Err("never called".to_string());
    for _ in 0..5 {
        paid = call_with_headers(
            &caller,
            b_id,
            "add",
            add_body(),
            vec![(
                net_mcp::serve::HDR_PAYMENT_QUOTE.to_string(),
                b"q-refresh-1".to_vec(),
            )],
        )
        .await;
        if paid.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let reply = paid.expect("the paid call serves after refresh");
    let result: CallToolResult =
        serde_json::from_slice(reply.body.as_ref()).expect("decode add result");
    assert_eq!(result.text(), "5");
    {
        let redeemed = gate.redeemed.lock();
        assert!(
            redeemed
                .iter()
                .all(|r| r == &("add".to_string(), "q-refresh-1".to_string(), false)),
            "every post-refresh redemption was for this tool + quote: {redeemed:?}"
        );
    }

    caller.shutdown().await.ok();
    drop(publication);
    drop(publisher);
    if let Ok(host) = Arc::try_unwrap(host) {
        host.shutdown().await.ok();
    }
}

/// SDK audit 2026-10-11: two INDEPENDENT `ServerPublisher`s over the same
/// node (the bindings built a fresh one per `publish_tools` call, so a free
/// plus a paid publication was enough) must join one merge. Before the fix
/// the second announced only its own tools — wiping the first's — then
/// failed on the already-served describe service and rolled back to an
/// empty announcement, leaving the first publication undiscoverable.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_publishers_on_one_node_merge_into_one_announcement() {
    let caller = build_mesh(&[0x5Au8; 32]).await;
    let host = Arc::new(build_mesh(&[0x5Au8; 32]).await);
    handshake(&caller, &host).await;
    let b_id = host.inner().node_id();
    let config = || WrapConfig::owner_only(hermes_impl(), caller.origin_hash());
    let invoker = Arc::new(LocalTools::default());

    let first = ServerPublisher::new(Arc::clone(&host))
        .publish_tools(
            &local_tools()[..1], // echo
            Arc::clone(&invoker) as Arc<dyn ToolInvoker>,
            ctx(),
            config(),
        )
        .await
        .expect("first publication");
    let second = ServerPublisher::new(Arc::clone(&host))
        .publish_tools(
            &local_tools()[1..], // add
            Arc::clone(&invoker) as Arc<dyn ToolInvoker>,
            ctx(),
            config(),
        )
        .await
        .expect("a second, independent publisher on the same node must succeed");

    // The second publication re-announces within the core's
    // `min_announce_interval` (10 s default), which coalesces and flushes
    // the merged set on the trailing edge — so allow for that window.
    //
    // Both tags in ONE filter: checked one at a time, `echo` could be seen
    // on the first announcement and `add` on a later one even if no single
    // announcement carried both (cubic review of PR #1228).
    let filter = CapabilityFilter::new()
        .require_tag("echo")
        .require_tag("add");
    assert!(
        wait_until(
            || caller.find_nodes(&filter).contains(&b_id),
            Duration::from_secs(15),
        )
        .await,
        "one merged announcement carries the tags of both publications",
    );
    let reply = call_retry(&caller, b_id, DESCRIBE_SERVICE, || {
        Bytes::from_static(b"{}")
    })
    .await
    .expect("describe succeeds");
    let described: DescribeResponse =
        serde_json::from_slice(reply.body.as_ref()).expect("decode DescribeResponse");
    let names: Vec<_> = described.tools.iter().map(|t| t.name.as_str()).collect();
    assert!(
        names.contains(&"echo") && names.contains(&"add"),
        "{names:?}"
    );
    drop((first, second));
}

/// A publication's quote authority follows its served tool set and its
/// lifetime. Offers are published once the publication serves the tool; a
/// colliding publication (fails at serve) publishes nothing — it used to
/// replace the running publication's terms first; a refresh that drops a
/// priced tool withdraws its offer; and dropping the publication withdraws
/// the rest. Before, every offer stayed live in the engine after its
/// handler was gone, so quotes kept being signed for an unserved tool.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_publications_offers_follow_its_tool_set_and_lifetime() {
    let host = Arc::new(build_mesh(&[0x5au8; 32]).await);
    let owner = host.origin_hash();
    let publisher = ServerPublisher::new(Arc::clone(&host));
    let priced_config = |gate: &Arc<RecordingAdmission>| {
        let mut config = WrapConfig::owner_only(hermes_impl(), owner);
        config.pricing.insert("add".to_string(), TERMS.to_string());
        config.payment_admission = Some(gate.clone());
        config
    };

    let gate = Arc::new(RecordingAdmission::new());
    let mut publication = publisher
        .publish_tools(
            &local_tools(),
            Arc::new(LocalTools::default()) as Arc<dyn ToolInvoker>,
            ctx(),
            priced_config(&gate),
        )
        .await
        .expect("publishes");
    assert_eq!(gate.offers(), ["publish:add"]);

    let rival = Arc::new(RecordingAdmission::new());
    assert!(
        publisher
            .publish_tools(
                &local_tools(),
                Arc::new(LocalTools::default()) as Arc<dyn ToolInvoker>,
                ctx(),
                priced_config(&rival),
            )
            .await
            .is_err(),
        "the tool ids are already served"
    );
    assert!(
        rival.offers().is_empty(),
        "a colliding publication must not touch quote authority: {:?}",
        rival.offers()
    );

    let only_echo: Vec<Tool> = local_tools()
        .into_iter()
        .filter(|t| t.name == "echo")
        .collect();
    publication.refresh(&only_echo).await.expect("refresh");
    assert_eq!(gate.offers(), ["publish:add", "withdraw:add"]);

    publication.refresh(&local_tools()).await.expect("refresh");
    drop(publication);
    assert_eq!(
        gate.offers(),
        ["publish:add", "withdraw:add", "publish:add", "withdraw:add"]
    );

    drop(publisher);
    if let Ok(host) = Arc::try_unwrap(host) {
        host.shutdown().await.ok();
    }
}

/// A tool that never answers, and says when its call is dropped.
#[derive(Default)]
struct Stuck {
    started: AtomicUsize,
    dropped: Arc<AtomicUsize>,
}

#[async_trait]
impl ToolInvoker for Stuck {
    async fn call_tool(
        &self,
        _name: &str,
        _arguments: serde_json::Value,
    ) -> Result<CallToolResult, McpError> {
        struct CountDrop(Arc<AtomicUsize>);
        impl Drop for CountDrop {
            fn drop(&mut self) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }
        let _dropped = CountDrop(Arc::clone(&self.dropped));
        self.started.fetch_add(1, Ordering::SeqCst);
        std::future::pending().await
    }
}

/// A caller that gives a call up ends it on the provider: the invoker's call
/// is dropped, which is what makes the stdio client tell the wrapped server.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_call_the_caller_gives_up_is_dropped_on_the_provider() {
    let caller = Arc::new(build_mesh(&[0x5Fu8; 32]).await);
    let host = Arc::new(build_mesh(&[0x5Fu8; 32]).await);
    handshake(&caller, &host).await;
    let host_id = host.inner().node_id();
    let tools = Arc::new(Stuck::default());
    let _publication = ServerPublisher::new(Arc::clone(&host))
        .publish_tools(
            &local_tools(),
            Arc::clone(&tools) as Arc<dyn ToolInvoker>,
            ctx(),
            WrapConfig::owner_only(hermes_impl(), caller.origin_hash()),
        )
        .await
        .expect("publish");
    let announced = || fully_announced(&caller, host_id, "echo");
    assert!(wait_until(announced, Duration::from_secs(5)).await);

    let call = {
        let caller = Arc::clone(&caller);
        tokio::spawn(async move {
            let args = Bytes::from_static(b"{}");
            caller
                .call(host_id, "echo", args, CallOptions::default())
                .await
        })
    };
    let started = || tools.started.load(Ordering::SeqCst) == 1;
    assert!(wait_until(started, Duration::from_secs(5)).await);
    assert_eq!(tools.dropped.load(Ordering::SeqCst), 0);

    call.abort();
    let dropped = || tools.dropped.load(Ordering::SeqCst) == 1;
    assert!(
        wait_until(dropped, Duration::from_secs(5)).await,
        "the tool goes on running for a caller that has left"
    );
}
