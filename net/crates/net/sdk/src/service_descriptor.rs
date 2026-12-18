//! Describing an nRPC service: what it takes, what it returns, the codec
//! it speaks and a contract version.
//!
//! A service announces its name and nothing else unless it is described.
//! A peer that discovers a described service can read the description
//! without sharing the provider's type definitions.
//!
//! ```no_run
//! # use net_sdk::mesh::Mesh;
//! # use net_sdk::mesh_rpc::Codec;
//! # use net_sdk::service_descriptor::ServiceDescriptor;
//! # use serde::{Deserialize, Serialize};
//! # #[derive(Deserialize)] struct Request { text: String }
//! # #[derive(Serialize)] struct Reply { summary: String }
//! # fn demo(mesh: &Mesh) -> Result<(), Box<dyn std::error::Error>> {
//! let descriptor = ServiceDescriptor::new()
//!     .with_output_schema(r#"{"type":"object","properties":{"summary":{"type":"string"}}}"#)
//!     .with_contract("2");
//! let _serving = mesh.serve_rpc_typed_described(
//!     "summarize",
//!     Codec::Json,
//!     descriptor,
//!     |request: Request| async move { Ok(Reply { summary: request.text }) },
//! )?;
//! # Ok(()) }
//! ```
//!
//! With the `tool` feature, [`service_descriptor_for`] derives the schemas
//! from the request and response types, so they cannot drift from the
//! handler.
//!
//! **A description is the provider's claim.** Nothing here checks a
//! request or a reply against it, and a caller should still validate what
//! it receives.
//!
//! A description is announced only for a service served publicly. One
//! declared for an org-scoped or granted service is kept but never sent.

use serde::{de::DeserializeOwned, Serialize};

pub use net::adapter::net::behavior::service_descriptor::{
    is_valid_codec, is_valid_contract, is_valid_fingerprint, AnnouncedService, ServiceDescriptor,
    ServiceDescriptorError, MAX_SERVICE_CODEC_LEN, MAX_SERVICE_CONTRACT_LEN,
    MAX_SERVICE_SCHEMA_BYTES, NRPC_SCHEMA_REPLY_INVALID, NRPC_SCHEMA_REQUEST_REJECTED,
    SCHEMA_VIOLATION_MARKER, SERVICE_FINGERPRINT_HEX_LEN,
};
pub use net::adapter::net::behavior::service_descriptor::{
    BadServiceSelector, ServiceSelector, RPC_CONTRACT_HEADER, RPC_SCHEMA_HEADER,
    SELECTOR_MISMATCH_REASON,
};
pub use net::adapter::net::{DescribeServiceError, ServiceDescription};

use crate::mesh::Mesh;
use crate::mesh_rpc::{Codec, RequestStreamTyped, ResponseSinkTyped, ServeError, ServeHandle};

/// Why a described service could not be served.
#[derive(Debug, thiserror::Error)]
pub enum DescribedServeError {
    /// The description was refused. Nothing was registered.
    #[error(transparent)]
    Describe(#[from] DescribeServiceError),
    /// The description names another codec than the one the handler is
    /// served with. Nothing was registered.
    #[error("service `{service}` is served with the `{serving}` codec but its description says `{declared}`")]
    CodecMismatch {
        /// The service.
        service: String,
        /// The codec the description names.
        declared: String,
        /// The codec the handler is served with.
        serving: &'static str,
    },
    /// The service was refused. The description was withdrawn again.
    #[error(transparent)]
    Serve(#[from] ServeError),
    /// The checks asked for cannot run against the description: it names
    /// a codec other than JSON, has no schema for a direction to check, or
    /// a schema is not one the validator will run. Nothing was registered.
    #[cfg(feature = "validate")]
    #[error(transparent)]
    Validation(#[from] crate::service_validation::ValidatorError),
}

/// A served service and its description. Dropping it stops the service and
/// withdraws the description together.
#[must_use = "dropping a DescribedServeHandle unregisters the service at once; \
              bind it for as long as the service should run"]
pub struct DescribedServeHandle {
    // Declared first, so dropped first: the service goes before its
    // description, and the node never announces a description without it.
    serve: ServeHandle,
    description: ServiceDescription,
}

impl DescribedServeHandle {
    /// The service.
    pub fn service(&self) -> &str {
        self.description.service()
    }

    /// The two halves, to end them separately: dropping only the
    /// [`ServiceDescription`] leaves the service running, announced by
    /// name alone.
    pub fn into_parts(self) -> (ServeHandle, ServiceDescription) {
        (self.serve, self.description)
    }
}

impl std::fmt::Debug for DescribedServeHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DescribedServeHandle")
            .field("service", &self.service())
            .finish_non_exhaustive()
    }
}

/// `descriptor` with its codec set to the one a typed handler is served
/// with, or the mismatch if it already names another.
pub(crate) fn with_serving_codec(
    service: &str,
    mut descriptor: ServiceDescriptor,
    codec: Codec,
) -> Result<ServiceDescriptor, DescribedServeError> {
    let serving = codec.name();
    match &descriptor.codec {
        Some(declared) if declared != serving => Err(DescribedServeError::CodecMismatch {
            service: service.to_owned(),
            declared: declared.clone(),
            serving,
        }),
        _ => {
            descriptor.codec = Some(serving.to_owned());
            Ok(descriptor)
        }
    }
}

impl Mesh {
    /// Declare what `service` says about itself. The description is
    /// announced with the service for as long as the returned handle is
    /// held and the service is served publicly; describing and serving are
    /// independent, and either may come first.
    ///
    /// Prefer [`Self::serve_described`] or a `serve_rpc_*_described` call,
    /// which tie the two together.
    pub fn describe_service(
        &self,
        service: &str,
        descriptor: ServiceDescriptor,
    ) -> Result<ServiceDescription, DescribeServiceError> {
        self.inner().describe_service(service, descriptor)
    }

    /// What `node_id` announces about its `service`, or `None` when it is
    /// not known to announce the service at all. A service announced with
    /// no description reads back as the default value.
    ///
    /// A claim, not a guarantee: validate what a provider actually sends.
    /// Schemas can arrive a moment after the service itself;
    /// [`AnnouncedService::fingerprint_matches`] says whether the
    /// description held is whole.
    pub fn service_descriptor(&self, node_id: u64, service: &str) -> Option<AnnouncedService> {
        self.inner().service_descriptor(node_id, service)
    }

    /// What each provider of `service` announces about it, by node id.
    /// Providers that disagree are reported as they are, never merged.
    pub fn service_descriptors(&self, service: &str) -> Vec<(u64, AnnouncedService)> {
        self.inner().service_descriptors(service)
    }

    /// Every service `node_id` announces, by name, with what each declares.
    pub fn node_services(&self, node_id: u64) -> Vec<(String, AnnouncedService)> {
        self.inner().node_services(node_id)
    }

    /// Describe `service`, then serve it with `serve`: any of this type's
    /// `serve_rpc*` calls. If serving fails, the description is withdrawn.
    ///
    /// The description is used as given. The typed `serve_rpc_*_described`
    /// calls also fill in the codec.
    pub fn serve_described(
        &self,
        service: &str,
        descriptor: ServiceDescriptor,
        serve: impl FnOnce(&Self) -> Result<ServeHandle, ServeError>,
    ) -> Result<DescribedServeHandle, DescribedServeError> {
        let description = self.describe_service(service, descriptor)?;
        // On failure `description` drops here, withdrawing the descriptor.
        let serve = serve(self)?;
        Ok(DescribedServeHandle { serve, description })
    }

    /// [`Self::serve_rpc_typed`] with a description. The description's
    /// codec is set to `codec`.
    pub fn serve_rpc_typed_described<Req, Resp, F, Fut>(
        &self,
        service: &str,
        codec: Codec,
        descriptor: ServiceDescriptor,
        handler: F,
    ) -> Result<DescribedServeHandle, DescribedServeError>
    where
        Req: DeserializeOwned + Send + Sync + 'static,
        Resp: Serialize + Send + Sync + 'static,
        F: Fn(Req) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<Resp, String>> + Send + 'static,
    {
        let descriptor = with_serving_codec(service, descriptor, codec)?;
        self.serve_described(service, descriptor, |mesh| {
            mesh.serve_rpc_typed(service, codec, handler)
        })
    }

    /// [`Self::serve_rpc_streaming_typed`] with a description. The response
    /// schema describes one item of the stream.
    pub fn serve_rpc_streaming_typed_described<Req, Resp, F, Fut>(
        &self,
        service: &str,
        codec: Codec,
        descriptor: ServiceDescriptor,
        handler: F,
    ) -> Result<DescribedServeHandle, DescribedServeError>
    where
        Req: DeserializeOwned + Send + Sync + 'static,
        Resp: Serialize + Send + Sync + 'static,
        F: Fn(Req, ResponseSinkTyped<Resp>) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<(), String>> + Send + 'static,
    {
        let descriptor = with_serving_codec(service, descriptor, codec)?;
        self.serve_described(service, descriptor, |mesh| {
            mesh.serve_rpc_streaming_typed(service, codec, handler)
        })
    }

    /// [`Self::serve_rpc_client_stream_typed`] with a description. The
    /// request schema describes one item of the stream.
    pub fn serve_rpc_client_stream_typed_described<Req, Resp, F, Fut>(
        &self,
        service: &str,
        codec: Codec,
        descriptor: ServiceDescriptor,
        handler: F,
    ) -> Result<DescribedServeHandle, DescribedServeError>
    where
        Req: DeserializeOwned + Send + Sync + Unpin + 'static,
        Resp: Serialize + Send + Sync + 'static,
        F: Fn(RequestStreamTyped<Req>) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<Resp, String>> + Send + 'static,
    {
        let descriptor = with_serving_codec(service, descriptor, codec)?;
        self.serve_described(service, descriptor, |mesh| {
            mesh.serve_rpc_client_stream_typed(service, codec, handler)
        })
    }

    /// [`Self::serve_rpc_duplex_typed`] with a description. Each schema
    /// describes one item of its stream.
    pub fn serve_rpc_duplex_typed_described<Req, Resp, F, Fut>(
        &self,
        service: &str,
        codec: Codec,
        descriptor: ServiceDescriptor,
        handler: F,
    ) -> Result<DescribedServeHandle, DescribedServeError>
    where
        Req: DeserializeOwned + Send + Sync + Unpin + 'static,
        Resp: Serialize + Send + Sync + 'static,
        F: Fn(RequestStreamTyped<Req>, ResponseSinkTyped<Resp>) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<(), String>> + Send + 'static,
    {
        let descriptor = with_serving_codec(service, descriptor, codec)?;
        self.serve_described(service, descriptor, |mesh| {
            mesh.serve_rpc_duplex_typed(service, codec, handler)
        })
    }
}

/// A descriptor whose schemas are derived from the request and response
/// types, so they describe exactly what a typed handler over those types
/// accepts and returns. For a streaming service, pass the item types.
///
/// Add a contract with [`ServiceDescriptor::with_contract`]. Providers
/// written in another language derive different schema text for the same
/// types, and so a different fingerprint: across languages, the contract is
/// what callers should select on.
#[cfg(feature = "tool")]
pub fn service_descriptor_for<Req, Resp>() -> ServiceDescriptor
where
    Req: schemars::JsonSchema,
    Resp: schemars::JsonSchema,
{
    // `to_value` of a derived schema cannot fail: it is plain JSON data.
    let text = |schema: schemars::Schema| serde_json::to_value(schema).map(|v| v.to_string());
    let mut descriptor = ServiceDescriptor::new();
    if let Ok(schema) = text(schemars::schema_for!(Req)) {
        descriptor = descriptor.with_input_schema(schema);
    }
    if let Ok(schema) = text(schemars::schema_for!(Resp)) {
        descriptor = descriptor.with_output_schema(schema);
    }
    descriptor
}
