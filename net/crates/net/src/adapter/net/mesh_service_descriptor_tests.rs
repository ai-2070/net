// SPDX-License-Identifier: MIT OR Apache-2.0
//! A service's descriptor from the node that declares it to a peer that
//! discovers it (`docs/internal/plans/NRPC_SERVICE_RETURN_TYPES_PLAN.md`).
//! Real nodes over UDP, in both announcement formats.
use super::*;
use crate::adapter::net::behavior::fold::capability_bridge::synthesize_capability_set_if_known;
use crate::adapter::net::behavior::service_descriptor::{
    AnnouncedService, ServiceDescriptorError, ServiceSelector, MAX_SERVICE_SCHEMA_BYTES,
    SELECTOR_MISMATCH_REASON,
};
use crate::adapter::net::cortex::{
    RpcContext, RpcHandler, RpcHandlerError, RpcResponsePayload, RpcStatus,
};
use crate::adapter::net::mesh_rpc::{CallOptions, RpcError};
use crate::adapter::net::mesh_rpc::{ServeError, ServeHandle};
use crate::adapter::net::org_admission_gate::CapabilityVisibility;

const REPLY: &str = r#"{"properties":{"summary":{"type":"string"}},"type":"object"}"#;

async fn node(parts: bool) -> Arc<MeshNode> {
    Arc::new(
        MeshNode::new(
            EntityKeypair::generate(),
            MeshNodeConfig::new("127.0.0.1:0".parse().unwrap(), [0x42; 32])
                .with_heartbeat_interval(Duration::from_millis(200))
                .with_session_timeout(Duration::from_secs(10))
                .with_min_announce_interval(Duration::ZERO)
                .with_capability_parts(parts),
        )
        .await
        .unwrap(),
    )
}

/// A started provider and a peer of it, both announcing in one format.
async fn pair(parts: bool) -> (Arc<MeshNode>, Arc<MeshNode>) {
    let (provider, peer) = (node(parts).await, node(parts).await);
    let accept = {
        let (provider, peer_id) = (provider.clone(), peer.node_id());
        tokio::spawn(async move { provider.accept(peer_id).await.unwrap() })
    };
    peer.connect(
        provider.local_addr(),
        provider.public_key(),
        provider.node_id(),
    )
    .await
    .unwrap();
    accept.await.unwrap();
    provider.start();
    peer.start();
    (provider, peer)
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

fn serve(provider: &Arc<MeshNode>, service: &str) -> Result<ServeHandle, ServeError> {
    provider.serve_rpc(service, Arc::new(Echo))
}

fn described() -> ServiceDescriptor {
    ServiceDescriptor::new()
        .with_output_schema(REPLY)
        .with_codec("json")
        .with_contract("2")
}

/// What `reader` currently holds about `provider`'s `service`.
fn seen(reader: &MeshNode, provider: &MeshNode, service: &str) -> Option<AnnouncedService> {
    let caps = synthesize_capability_set_if_known(&reader.capability_fold, provider.node_id())?;
    AnnouncedService::read(service, &caps)
}

/// Announce, then wait until `reader` holds `want` about the service.
async fn announce_until(
    provider: &Arc<MeshNode>,
    reader: &MeshNode,
    service: &str,
    want: impl Fn(&AnnouncedService) -> bool,
) -> AnnouncedService {
    provider
        .announce_capabilities(provider.user_caps_snapshot())
        .await
        .expect("announce");
    for _ in 0..500 {
        if let Some(found) = seen(reader, provider, service).filter(|s| want(s)) {
            return found;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!(
        "the peer never held it; it holds {:?}",
        seen(reader, provider, service)
    );
}

async fn a_described_service_reaches_a_peer(parts: bool) {
    let (provider, peer) = pair(parts).await;
    let _description = provider
        .describe_service("summarize", described())
        .expect("describe");
    let _serving = serve(&provider, "summarize").expect("serve");
    let _plain = serve(&provider, "plain").expect("serve");

    let found = announce_until(&provider, &peer, "summarize", |s| {
        s.output_schema.is_some() && s.fingerprint.is_some()
    })
    .await;
    assert_eq!(found.output_schema.as_deref(), Some(REPLY));
    assert_eq!(found.codec.as_deref(), Some("json"));
    assert_eq!(found.contract.as_deref(), Some("2"));
    assert_eq!(found.fingerprint, described().fingerprint());
    assert!(found.fingerprint_matches());
    // The undescribed neighbour is announced by name alone. (Waited for:
    // as parts, each entry lands on its own.)
    let plain = announce_until(&provider, &peer, "plain", |_| true).await;
    assert_eq!(plain, AnnouncedService::default());
    // The selectors are tags, so the existing index finds the provider.
    let on_contract = |contract: &str| {
        peer.find_nodes_by_filter(
            &CapabilityFilter::default()
                .require_tag("nrpc:summarize")
                .require_tag(ServiceDescriptor::contract_tag("summarize", contract)),
        )
    };
    assert_eq!(on_contract("2"), vec![provider.node_id()]);
    assert!(on_contract("3").is_empty());
    // And the provider reads its own service the same way.
    assert_eq!(seen(&provider, &provider, "summarize"), Some(found));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_described_service_reaches_a_peer_as_parts() {
    a_described_service_reaches_a_peer(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_described_service_reaches_a_peer_as_a_whole_set() {
    a_described_service_reaches_a_peer(false).await;
}

async fn a_withdrawn_description_leaves_the_service_announced_by_name(parts: bool) {
    let (provider, peer) = pair(parts).await;
    let description = provider
        .describe_service("summarize", described())
        .expect("describe");
    let _serving = serve(&provider, "summarize").expect("serve");
    announce_until(&provider, &peer, "summarize", |s| s.contract.is_some()).await;

    drop(description);
    assert_eq!(provider.local_service_descriptor("summarize"), None);
    let after = announce_until(&provider, &peer, "summarize", |s| s.is_empty()).await;
    assert_eq!(after, AnnouncedService::default());
    assert!(
        peer.find_service_nodes("summarize")
            .contains(&provider.node_id()),
        "the service itself is still announced"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_withdrawn_description_is_withdrawn_from_peers_as_parts() {
    a_withdrawn_description_leaves_the_service_announced_by_name(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_withdrawn_description_is_withdrawn_from_peers_as_a_whole_set() {
    a_withdrawn_description_leaves_the_service_announced_by_name(false).await;
}

/// Opt-in: a node whose services declare nothing announces what it did
/// before descriptors existed.
#[tokio::test]
async fn undescribed_services_add_nothing_to_the_announcement() {
    let provider = node(true).await;
    let _serving = serve(&provider, "plain").expect("serve");
    let (public, _) = provider.augment_public_caps(CapabilitySet::new());
    assert!(public.has_tag("nrpc:plain"));
    assert!(public.metadata.keys().all(|k| !k.starts_with("nrpc::")));
    assert!(public
        .tags
        .iter()
        .all(|t| !t.to_string().starts_with("nrpc-")));
}

/// A descriptor names its service, so a private service's descriptor is
/// held to the projection its `nrpc:` tag is: never in the plaintext set,
/// whether it was declared or left in a caller's baseline.
#[tokio::test]
async fn a_private_services_descriptor_never_reaches_the_plaintext_set() {
    let provider = node(true).await;
    for (service, visibility) in [
        ("owned", CapabilityVisibility::OwnerScoped),
        ("granted", CapabilityVisibility::GrantedAudience),
        ("both", CapabilityVisibility::OwnerAndGranted),
    ] {
        provider
            .rpc_local_services
            .insert(service.to_owned(), 1, visibility);
        let _description = provider
            .describe_service(service, described())
            .expect("describing is allowed; sending is not");
        let residue = described().apply(
            service,
            CapabilitySet::new().add_tag(format!("nrpc:{service}")),
        );
        let (public, _) = provider.augment_public_caps(residue);
        let rendered: Vec<String> = public.tags.iter().map(|t| t.to_string()).collect();
        assert!(
            !rendered.iter().any(|t| t.contains(service))
                && !public.metadata.keys().any(|k| k.contains(service)),
            "{service}: {rendered:?} {:?}",
            public.metadata.keys()
        );
        std::mem::forget(_description);
    }
}

/// An unserved service's descriptor is kept, and sent only once it serves.
#[tokio::test]
async fn a_descriptor_is_announced_only_while_its_service_is_served() {
    let provider = node(true).await;
    let _description = provider
        .describe_service("later", described())
        .expect("describe");
    let announced = |provider: &MeshNode| {
        provider
            .augment_public_caps(CapabilitySet::new())
            .0
            .has_tag("nrpc-contract:later=2")
    };
    assert!(!announced(&provider));
    let serving = serve(&provider, "later").expect("serve");
    assert!(announced(&provider));
    drop(serving);
    assert!(!announced(&provider));
}

#[tokio::test]
async fn a_service_is_described_once() {
    let provider = node(true).await;
    let first = provider
        .describe_service("svc", described())
        .expect("describe");
    assert_eq!(first.service(), "svc");
    assert!(matches!(
        provider.describe_service("svc", ServiceDescriptor::new().with_contract("3")),
        Err(DescribeServiceError::AlreadyDescribed(service)) if service == "svc"
    ));
    assert_eq!(provider.local_service_descriptor("svc"), Some(described()));
    drop(first);
    let _second = provider
        .describe_service("svc", ServiceDescriptor::new().with_contract("3"))
        .expect("free again");
}

/// A descriptor over a limit is refused when declared, with the reason,
/// and nothing is kept.
#[tokio::test]
async fn an_oversized_schema_is_refused_when_declared() {
    let provider = node(true).await;
    let big = format!(
        r#"{{"description":"{}"}}"#,
        "x".repeat(MAX_SERVICE_SCHEMA_BYTES)
    );
    assert!(matches!(
        provider.describe_service("svc", ServiceDescriptor::new().with_output_schema(big)),
        Err(DescribeServiceError::Invalid(
            ServiceDescriptorError::SchemaTooLarge {
                which: "output",
                ..
            }
        ))
    ));
    assert_eq!(provider.local_service_descriptor("svc"), None);
}

/// A node announcing whole sets must fit one packet. A schema that would
/// not is refused at the step that would have made the announcement
/// unsendable, in either order, and never dropped silently.
#[tokio::test]
async fn a_schema_too_large_for_a_whole_set_announcement_is_refused() {
    let schema = format!(r#"{{"description":"{}"}}"#, "x".repeat(20_000));
    let descriptor = || ServiceDescriptor::new().with_output_schema(schema.clone());

    // Served first: describing is what would break the announcement.
    let provider = node(false).await;
    let _serving = serve(&provider, "svc").expect("serve");
    assert!(matches!(
        provider.describe_service("svc", descriptor()),
        Err(DescribeServiceError::Unannounceable { service, .. }) if service == "svc"
    ));
    assert_eq!(provider.local_service_descriptor("svc"), None);

    // Described first: serving is.
    let provider = node(false).await;
    let description = provider
        .describe_service("svc", descriptor())
        .expect("nothing to announce yet");
    assert!(matches!(
        serve(&provider, "svc"),
        Err(ServeError::CapabilityRefused(_))
    ));
    drop(description);
    let _serving = serve(&provider, "svc").expect("serves undescribed");

    // The same schema is fine for a node announcing parts.
    let provider = node(true).await;
    let _serving = serve(&provider, "svc").expect("serve");
    let _description = provider
        .describe_service("svc", descriptor())
        .expect("fits as parts");
}

/// A description that is going to be refused is never part of what the
/// node would announce, not even while it is being checked. One task keeps
/// declaring a description too large for this node to announce; another
/// keeps registering an unrelated service, whose own fit is checked against
/// the node's whole announcement. That registration never fails.
///
/// Inverse: publish before checking in `describe_service` (`declare` in
/// place of `reserve`) — now and then the registration sees the oversized
/// description and is refused with `CapabilityRefused`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_description_never_refuses_another_registration() {
    let schema = format!(r#"{{"description":"{}"}}"#, "x".repeat(20_000));
    let provider = node(false).await;
    let _serving = serve(&provider, "svc").expect("serve");

    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let describing = tokio::spawn({
        let (provider, stop) = (provider.clone(), stop.clone());
        async move {
            let mut refusals = 0u32;
            while !stop.load(Ordering::Relaxed) {
                let refused = provider.describe_service(
                    "svc",
                    ServiceDescriptor::new().with_output_schema(schema.clone()),
                );
                assert!(matches!(
                    refused,
                    Err(DescribeServiceError::Unannounceable { .. })
                ));
                refusals += 1;
                tokio::task::yield_now().await;
            }
            refusals
        }
    });

    for round in 0..400 {
        let other = serve(&provider, "other").unwrap_or_else(|e| {
            panic!("round {round}: an unrelated registration was refused: {e}")
        });
        drop(other);
        tokio::task::yield_now().await;
    }
    stop.store(true, Ordering::Relaxed);
    let refusals = describing.await.expect("the describing task");
    assert!(refusals > 0, "the refused description was never attempted");
    assert_eq!(provider.local_service_descriptor("svc"), None);
}

// ---------------------------------------------------------------------------
// Selecting providers by contract or schema fingerprint
// ---------------------------------------------------------------------------

/// Answers with the contract it was built for, so a test can tell which
/// provider served a call.
struct Named(&'static str);

#[async_trait::async_trait]
impl RpcHandler for Named {
    async fn call(&self, _ctx: RpcContext) -> Result<RpcResponsePayload, RpcHandlerError> {
        Ok(RpcResponsePayload {
            status: RpcStatus::Ok,
            headers: vec![],
            body: bytes::Bytes::from_static(self.0.as_bytes()),
        })
    }
}

/// Connect `peer` to an already started `provider`.
async fn join(provider: &Arc<MeshNode>, peer: &Arc<MeshNode>) {
    let accept = {
        let (provider, peer_id) = (provider.clone(), peer.node_id());
        tokio::spawn(async move { provider.accept(peer_id).await.unwrap() })
    };
    peer.connect(
        provider.local_addr(),
        provider.public_key(),
        provider.node_id(),
    )
    .await
    .unwrap();
    accept.await.unwrap();
}

/// A caller and two providers of `summarize`, one on contract `2` and one
/// on contract `3` with a different schema, in one announcement format.
/// Returns `(caller, on_two, on_three, handles)`.
async fn two_contracts(
    parts: bool,
) -> (
    Arc<MeshNode>,
    Arc<MeshNode>,
    Arc<MeshNode>,
    Vec<Box<dyn std::any::Any>>,
) {
    let (on_two, caller) = pair(parts).await;
    let on_three = node(parts).await;
    join(&on_three, &caller).await;
    on_three.start();

    let three = ServiceDescriptor::new()
        .with_output_schema(r#"{"properties":{"digest":{"type":"string"}},"type":"object"}"#)
        .with_codec("json")
        .with_contract("3");
    let mut handles: Vec<Box<dyn std::any::Any>> = Vec::new();
    for (provider, descriptor, name) in [(&on_two, described(), "2"), (&on_three, three, "3")] {
        handles.push(Box::new(
            provider.describe_service("summarize", descriptor).unwrap(),
        ));
        handles.push(Box::new(
            provider
                .serve_rpc("summarize", Arc::new(Named(name)))
                .unwrap(),
        ));
        announce_until(provider, &caller, "summarize", |s| {
            s.contract.is_some() && s.fingerprint_matches()
        })
        .await;
    }
    (caller, on_two, on_three, handles)
}

async fn routed(caller: &Arc<MeshNode>, selectors: &[ServiceSelector]) -> Result<String, RpcError> {
    let opts = CallOptions {
        request_headers: selectors.iter().map(ServiceSelector::header).collect(),
        ..Default::default()
    };
    let reply = caller
        .call_service("summarize", bytes::Bytes::new(), opts)
        .await?;
    Ok(String::from_utf8(reply.body.to_vec()).unwrap())
}

/// A caller that names a contract is routed only to a provider on it, over
/// many calls; one that names none reaches both, as before. A selector
/// nobody matches fails with a reason that says providers exist and none
/// matches, which a service nobody serves does not.
///
/// Inverse: drop the selector block from `routable_service_candidates` —
/// the calls naming contract `3` are spread over both providers and the
/// first loop sees a `2`.
async fn a_call_is_routed_by_contract(parts: bool) {
    let (caller, on_two, on_three, _handles) = two_contracts(parts).await;
    let two = ServiceSelector::contract("2").unwrap();
    let three = ServiceSelector::contract("3").unwrap();

    for _ in 0..8 {
        assert_eq!(
            routed(&caller, std::slice::from_ref(&three)).await.unwrap(),
            "3"
        );
        assert_eq!(
            routed(&caller, std::slice::from_ref(&two)).await.unwrap(),
            "2"
        );
    }
    assert_eq!(
        caller.find_service_nodes_matching("summarize", std::slice::from_ref(&three)),
        [on_three.node_id()]
    );

    // No selector: both providers are candidates, exactly as before.
    let mut served = std::collections::BTreeSet::new();
    for _ in 0..8 {
        served.insert(routed(&caller, &[]).await.unwrap());
    }
    assert_eq!(served.into_iter().collect::<Vec<_>>(), ["2", "3"]);
    let mut everyone = caller.find_service_nodes_matching("summarize", &[]);
    everyone.sort_unstable();
    let mut both = vec![on_two.node_id(), on_three.node_id()];
    both.sort_unstable();
    assert_eq!(everyone, both);

    // The schema fingerprint selects the same way, and both selectors
    // together must both match.
    let fingerprint = ServiceSelector::schema_fingerprint(described().fingerprint().unwrap());
    let fingerprint = fingerprint.unwrap();
    assert_eq!(
        routed(&caller, std::slice::from_ref(&fingerprint))
            .await
            .unwrap(),
        "2"
    );
    assert_eq!(
        routed(&caller, &[two.clone(), fingerprint.clone()])
            .await
            .unwrap(),
        "2"
    );
    let crossed = routed(&caller, &[three.clone(), fingerprint]).await;
    assert!(
        matches!(crossed, Err(RpcError::NoRoute { .. })),
        "{crossed:?}"
    );

    // Providers exist, none on contract 9: said distinctly.
    let nine = ServiceSelector::contract("9").unwrap();
    let Err(RpcError::NoRoute { reason, .. }) = routed(&caller, &[nine]).await else {
        panic!("a contract nobody is on has no route");
    };
    assert!(reason.starts_with(SELECTOR_MISMATCH_REASON), "{reason}");
    assert!(
        reason.contains("2 node(s) advertise `nrpc:summarize`, none with contract `9`"),
        "{reason}"
    );
    // Nobody serves this at all: a different reason.
    let opts = CallOptions {
        request_headers: vec![two.header()],
        ..Default::default()
    };
    let Err(RpcError::NoRoute { reason, .. }) = caller
        .call_service("absent", bytes::Bytes::new(), opts)
        .await
    else {
        panic!("nobody serves it");
    };
    assert!(!reason.starts_with(SELECTOR_MISMATCH_REASON), "{reason}");
    assert!(
        reason.contains("no nodes advertise `nrpc:absent`"),
        "{reason}"
    );

    // A header value no provider could announce matches nobody. It is not
    // dropped, which would route the call as if no contract were named.
    let opts = CallOptions {
        request_headers: vec![(
            "net-service-contract".to_owned(),
            b"NOT A CONTRACT".to_vec(),
        )],
        ..Default::default()
    };
    let unreadable = caller
        .call_service("summarize", bytes::Bytes::new(), opts)
        .await;
    assert!(
        matches!(&unreadable, Err(RpcError::NoRoute { reason, .. })
            if reason.starts_with(SELECTOR_MISMATCH_REASON)),
        "{unreadable:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_call_is_routed_by_contract_as_parts() {
    a_call_is_routed_by_contract(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_call_is_routed_by_contract_as_a_whole_set() {
    a_call_is_routed_by_contract(false).await;
}

/// A provider that serves the service without describing it is on no
/// contract: a caller that names one is not routed to it, and a caller
/// that names none still is.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_undescribed_provider_matches_no_selector() {
    let (provider, caller) = pair(true).await;
    let _serving = provider
        .serve_rpc("summarize", Arc::new(Named("plain")))
        .unwrap();
    announce_until(&provider, &caller, "summarize", |_| true).await;

    assert_eq!(routed(&caller, &[]).await.unwrap(), "plain");
    let two = ServiceSelector::contract("2").unwrap();
    let Err(RpcError::NoRoute { reason, .. }) = routed(&caller, &[two]).await else {
        panic!("an undescribed provider is on no contract");
    };
    assert!(
        reason.contains("1 node(s) advertise `nrpc:summarize`, none with contract `2`"),
        "{reason}"
    );
}
