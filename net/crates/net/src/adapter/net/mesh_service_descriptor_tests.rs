// SPDX-License-Identifier: MIT OR Apache-2.0
//! A service's descriptor from the node that declares it to a peer that
//! discovers it (`docs/internal/plans/NRPC_SERVICE_RETURN_TYPES_PLAN.md`).
//! Real nodes over UDP, in both announcement formats.
use super::*;
use crate::adapter::net::behavior::fold::capability_bridge::synthesize_capability_set_if_known;
use crate::adapter::net::behavior::service_descriptor::{
    AnnouncedService, ServiceDescriptorError, MAX_SERVICE_SCHEMA_BYTES,
};
use crate::adapter::net::cortex::{
    RpcContext, RpcHandler, RpcHandlerError, RpcResponsePayload, RpcStatus,
};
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
