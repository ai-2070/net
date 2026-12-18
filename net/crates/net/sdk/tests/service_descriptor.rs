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
