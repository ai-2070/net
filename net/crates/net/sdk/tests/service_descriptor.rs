//! Describing an nRPC service through the SDK
//! (`docs/internal/plans/NRPC_SERVICE_RETURN_TYPES_PLAN.md`).

#![cfg(all(feature = "net", feature = "cortex"))]

use net_sdk::mesh::{Mesh, MeshBuilder};
use net_sdk::mesh_rpc::{Codec, ServeError};
use net_sdk::service_descriptor::{
    DescribeServiceError, DescribedServeError, ServiceDescriptor, ServiceDescriptorError,
};
use serde::{Deserialize, Serialize};

const PSK: [u8; 32] = [0x42u8; 32];
const REPLY: &str = r#"{"properties":{"summary":{"type":"string"}},"type":"object"}"#;

#[derive(Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "tool", derive(schemars::JsonSchema))]
struct Request {
    text: String,
}

#[derive(Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "tool", derive(schemars::JsonSchema))]
struct Reply {
    summary: String,
}

async fn mesh() -> Mesh {
    MeshBuilder::new("127.0.0.1:0", &PSK)
        .unwrap()
        .build()
        .await
        .unwrap()
}

async fn summarize(request: Request) -> Result<Reply, String> {
    Ok(Reply {
        summary: request.text,
    })
}

fn described() -> ServiceDescriptor {
    ServiceDescriptor::new()
        .with_output_schema(REPLY)
        .with_contract("2")
}

/// A typed serve call knows its codec, so the description says it without
/// being told.
#[tokio::test]
async fn a_typed_described_service_declares_its_codec() {
    let mesh = mesh().await;
    let serving = mesh
        .serve_rpc_typed_described("summarize", Codec::Json, described(), summarize)
        .expect("serve");
    assert_eq!(serving.service(), "summarize");
    let declared = mesh
        .inner()
        .local_service_descriptor("summarize")
        .expect("described");
    assert_eq!(declared, described().with_codec("json"));
    drop(serving);
    assert_eq!(mesh.inner().local_service_descriptor("summarize"), None);
}

/// A description that contradicts the handler is refused before anything
/// is registered.
#[tokio::test]
async fn a_description_naming_another_codec_is_refused() {
    let mesh = mesh().await;
    let refused = mesh.serve_rpc_typed_described(
        "summarize",
        Codec::Json,
        described().with_codec("postcard"),
        summarize,
    );
    assert!(matches!(
        refused,
        Err(DescribedServeError::CodecMismatch { declared, serving: "json", .. })
            if declared == "postcard"
    ));
    assert_eq!(mesh.inner().local_service_descriptor("summarize"), None);
    // Nothing was left registered: the name is free.
    let _serving = mesh
        .serve_rpc_typed("summarize", Codec::Json, summarize)
        .expect("the name is free");
}

#[tokio::test]
async fn a_refused_description_registers_nothing() {
    let mesh = mesh().await;
    let refused = mesh.serve_rpc_typed_described(
        "summarize",
        Codec::Json,
        ServiceDescriptor::new().with_output_schema("not json"),
        summarize,
    );
    assert!(matches!(
        refused,
        Err(DescribedServeError::Describe(
            DescribeServiceError::Invalid(ServiceDescriptorError::SchemaNotJson {
                which: "output",
                ..
            })
        ))
    ));
    let _serving = mesh
        .serve_rpc_typed("summarize", Codec::Json, summarize)
        .expect("the name is free");
}

/// If the service cannot be served, its description does not stay behind
/// to be announced by a later, unrelated registration of the same name.
#[tokio::test]
async fn a_failed_serve_withdraws_its_description() {
    let mesh = mesh().await;
    let _incumbent = mesh
        .serve_rpc_typed("summarize", Codec::Json, summarize)
        .expect("serve");
    let refused = mesh.serve_rpc_typed_described("summarize", Codec::Json, described(), summarize);
    assert!(matches!(
        refused,
        Err(DescribedServeError::Serve(ServeError::AlreadyServing(name))) if name == "summarize"
    ));
    assert_eq!(mesh.inner().local_service_descriptor("summarize"), None);
}

/// The two halves can be ended separately: without its description, the
/// service runs on.
#[tokio::test]
async fn the_description_can_be_withdrawn_alone() {
    let mesh = mesh().await;
    let (serving, description) = mesh
        .serve_rpc_typed_described("summarize", Codec::Json, described(), summarize)
        .expect("serve")
        .into_parts();
    drop(description);
    assert_eq!(mesh.inner().local_service_descriptor("summarize"), None);
    assert!(matches!(
        mesh.serve_rpc_typed("summarize", Codec::Json, summarize),
        Err(ServeError::AlreadyServing(_))
    ));
    drop(serving);
}

/// `serve_described` describes any serve call, including one that does not
/// know its codec.
#[tokio::test]
async fn any_serve_call_can_be_described() {
    let mesh = mesh().await;
    let descriptor = ServiceDescriptor::new()
        .with_codec("raw")
        .with_contract("1");
    let _serving = mesh
        .serve_described("blob", descriptor.clone(), |mesh| {
            mesh.serve_rpc_raw_bytes("blob", |body: Vec<u8>| async move { Ok(body) })
        })
        .expect("serve");
    assert_eq!(
        mesh.inner().local_service_descriptor("blob"),
        Some(descriptor)
    );
}

/// Derived schemas describe the handler's own types, so they cannot drift
/// from it.
#[cfg(feature = "tool")]
#[tokio::test]
async fn schemas_are_derived_from_the_handlers_types() {
    use net_sdk::service_descriptor::service_descriptor_for;

    let descriptor = service_descriptor_for::<Request, Reply>();
    let schema = |text: &Option<String>| -> serde_json::Value {
        serde_json::from_str(text.as_deref().expect("derived")).expect("json")
    };
    assert!(schema(&descriptor.input_schema)["properties"]["text"].is_object());
    assert!(schema(&descriptor.output_schema)["properties"]["summary"].is_object());

    let mesh = mesh().await;
    let _serving = mesh
        .serve_rpc_typed_described(
            "summarize",
            Codec::Json,
            descriptor.with_contract("2"),
            summarize,
        )
        .expect("a derived description is announceable");
    let declared = mesh
        .inner()
        .local_service_descriptor("summarize")
        .expect("described");
    assert!(declared.fingerprint().is_some());
}

// ---------------------------------------------------------------------------
// Reading a description from a peer
// ---------------------------------------------------------------------------

async fn connect(caller: &Mesh, provider: &Mesh) {
    let addr = provider.inner().local_addr();
    let key = *provider.inner().public_key();
    let (provider_id, caller_id) = (provider.inner().node_id(), caller.inner().node_id());
    let (accepted, connected) = tokio::join!(provider.inner().accept(caller_id), async {
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        caller.inner().connect(addr, &key, provider_id).await
    });
    accepted.expect("accept");
    connected.expect("connect");
}

/// Poll `read` until it yields a value `want` accepts.
async fn eventually<T: std::fmt::Debug>(
    mut read: impl FnMut() -> Option<T>,
    want: impl Fn(&T) -> bool,
) -> T {
    for _ in 0..500 {
        if let Some(found) = read().filter(|found| want(found)) {
            return found;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    panic!("never held; last read {:?}", read());
}

/// The point of the feature: a peer that shares no types with the provider
/// learns what the service returns from discovery alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_peer_reads_what_a_discovered_service_returns() {
    let (caller, provider) = (mesh().await, mesh().await);
    connect(&caller, &provider).await;
    caller.start().expect("start");
    provider.start().expect("start");
    let provider_id = provider.inner().node_id();

    let _described = provider
        .serve_rpc_typed_described("summarize", Codec::Json, described(), summarize)
        .expect("serve");
    let _plain = provider
        .serve_rpc_typed("plain", Codec::Json, summarize)
        .expect("serve");

    let found = eventually(
        || caller.service_descriptor(provider_id, "summarize"),
        |found| found.output_schema.is_some() && found.fingerprint_matches(),
    )
    .await;
    assert_eq!(found.output_schema.as_deref(), Some(REPLY));
    assert_eq!(found.codec.as_deref(), Some("json"));
    assert_eq!(found.contract.as_deref(), Some("2"));

    // A service that declares nothing is announced, with nothing declared.
    let plain = eventually(|| caller.service_descriptor(provider_id, "plain"), |_| true).await;
    assert!(plain.is_empty());
    // One the provider does not serve is not announced at all.
    assert_eq!(caller.service_descriptor(provider_id, "absent"), None);

    let services = caller.node_services(provider_id);
    let names: Vec<&str> = services.iter().map(|(name, _)| name.as_str()).collect();
    assert!(
        names.contains(&"plain") && names.contains(&"summarize"),
        "{names:?}"
    );
    assert_eq!(
        caller.service_descriptors("summarize"),
        vec![(provider_id, found)]
    );
}

/// Two providers of one service that disagree are two descriptions. Merging
/// them would describe a provider that does not exist.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn providers_that_disagree_are_reported_as_they_are() {
    let (caller, old, new) = (mesh().await, mesh().await, mesh().await);
    connect(&caller, &old).await;
    connect(&caller, &new).await;
    for mesh in [&caller, &old, &new] {
        mesh.start().expect("start");
    }
    let on_contract = |contract: &str| ServiceDescriptor::new().with_contract(contract);
    let _old = old
        .serve_rpc_typed_described("summarize", Codec::Json, on_contract("1"), summarize)
        .expect("serve");
    let _new = new
        .serve_rpc_typed_described("summarize", Codec::Json, on_contract("2"), summarize)
        .expect("serve");

    let seen = eventually(
        || Some(caller.service_descriptors("summarize")),
        |seen| seen.len() == 2 && seen.iter().all(|(_, found)| found.contract.is_some()),
    )
    .await;
    let contract_of = |mesh: &Mesh| {
        seen.iter()
            .find(|(node, _)| *node == mesh.inner().node_id())
            .and_then(|(_, found)| found.contract.clone())
    };
    assert_eq!(contract_of(&old).as_deref(), Some("1"));
    assert_eq!(contract_of(&new).as_deref(), Some("2"));
    assert!(
        seen.windows(2).all(|pair| pair[0].0 < pair[1].0),
        "by node id"
    );
}

// ---------------------------------------------------------------------------
// Selecting providers by contract
// ---------------------------------------------------------------------------

/// During a rolling upgrade two providers serve one service on different
/// contracts. A caller that names its contract only ever reaches a provider
/// on it; one that names none reaches both, as before; and a contract
/// nobody is on fails with a reason that is not "nobody serves this".
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_caller_selects_providers_by_contract() {
    use net_sdk::mesh_rpc::{CallOptionsExt, CallOptionsTyped, RpcError, ServiceSelector};
    use net_sdk::service_descriptor::SELECTOR_MISMATCH_REASON;

    let (caller, old, new) = (mesh().await, mesh().await, mesh().await);
    connect(&caller, &old).await;
    connect(&caller, &new).await;
    for mesh in [&caller, &old, &new] {
        mesh.start().expect("start");
    }

    // Each provider answers with the contract it is on.
    let serve = |mesh: &Mesh, contract: &'static str| {
        mesh.serve_rpc_typed_described(
            "summarize",
            Codec::Json,
            ServiceDescriptor::new()
                .with_output_schema(REPLY)
                .with_contract(contract),
            move |_request: Request| async move {
                Ok::<_, String>(Reply {
                    summary: contract.to_owned(),
                })
            },
        )
        .expect("serve")
    };
    let _old = serve(&old, "2");
    let _new = serve(&new, "3");
    for provider in [&old, &new] {
        let id = provider.inner().node_id();
        eventually(
            || caller.service_descriptor(id, "summarize"),
            |found| found.contract.is_some() && found.fingerprint_matches(),
        )
        .await;
    }

    let call = |opts: CallOptionsTyped| {
        let caller = &caller;
        async move {
            caller
                .call_service_typed::<Request, Reply>(
                    "summarize",
                    &Request { text: "t".into() },
                    opts,
                )
                .await
                .map(|reply| reply.summary)
        }
    };
    let on = |contract: &str| CallOptionsTyped::default().with_contract(contract).unwrap();

    for _ in 0..6 {
        assert_eq!(call(on("3")).await.unwrap(), "3");
        assert_eq!(call(on("2")).await.unwrap(), "2");
    }
    let mut reached = std::collections::BTreeSet::new();
    for _ in 0..8 {
        reached.insert(call(CallOptionsTyped::default()).await.unwrap());
    }
    assert_eq!(reached.into_iter().collect::<Vec<_>>(), ["2", "3"]);

    // The same lookup, without a call.
    let three = ServiceSelector::contract("3").unwrap();
    assert_eq!(
        caller.find_service_nodes_matching("summarize", &[three]),
        [new.inner().node_id()]
    );

    // Both providers declare the same schema and codec, so the fingerprint
    // does not tell them apart: that is what the contract is for.
    let fingerprint = ServiceDescriptor::new()
        .with_output_schema(REPLY)
        .with_codec("json")
        .fingerprint()
        .unwrap();
    let by_schema = CallOptionsTyped::default()
        .with_schema_fingerprint(fingerprint.clone())
        .unwrap();
    assert!(call(by_schema).await.is_ok());
    let both = ServiceSelector::schema_fingerprint(fingerprint).unwrap();
    assert_eq!(
        caller
            .find_service_nodes_matching("summarize", &[both])
            .len(),
        2
    );

    let Err(RpcError::NoRoute { reason, .. }) = call(on("9")).await else {
        panic!("nobody is on contract 9");
    };
    assert!(reason.starts_with(SELECTOR_MISMATCH_REASON), "{reason}");

    // A hedged call starts from the same lookup. It races the first
    // `1 + hedges` providers, which here would be both of them: without
    // the selector applied, whichever answers first wins, and a caller on
    // contract 3 gets a contract 2 reply as a success.
    //
    // Inverse: resolve hedge candidates with `find_service_nodes` alone —
    // some of these calls return the other contract.
    use net_sdk::mesh_rpc_resilience::HedgePolicy;
    let hedge = HedgePolicy {
        delay: std::time::Duration::ZERO,
        hedges: 1,
    };
    let hedged = |opts: CallOptionsTyped| {
        let (caller, hedge) = (&caller, &hedge);
        async move {
            caller
                .call_service_typed_with_hedge::<Request, Reply>(
                    "summarize",
                    &Request { text: "t".into() },
                    opts,
                    hedge,
                )
                .await
                .map(|reply| reply.summary)
        }
    };
    for _ in 0..12 {
        assert_eq!(hedged(on("3")).await.unwrap(), "3");
        assert_eq!(hedged(on("2")).await.unwrap(), "2");
    }
    let Err(RpcError::NoRoute { reason, .. }) = hedged(on("9")).await else {
        panic!("nobody is on contract 9");
    };
    assert!(reason.starts_with(SELECTOR_MISMATCH_REASON), "{reason}");
    // With no contract named, a hedge still races every provider.
    assert!(hedged(CallOptionsTyped::default()).await.is_ok());

    // A contract no provider could declare is refused when the options are
    // built, before any call.
    assert!(CallOptionsTyped::default()
        .with_contract("Not A Contract")
        .is_err());
    assert!(CallOptionsTyped::default()
        .with_schema_fingerprint("abc")
        .is_err());
}
