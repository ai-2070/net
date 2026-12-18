// SPDX-License-Identifier: MIT OR Apache-2.0
//! Optional runtime validation of nRPC bodies against a described
//! service's schemas.
//!
//! A service description is a claim: the mesh carries it and nothing checks
//! a call against it ([`crate::service_descriptor`]). With the `validate`
//! feature, either side can opt in to checking, in either direction, and
//! each of the four checks is switched on its own ([`Checks`]):
//!
//! | Who | Checks | A mismatch |
//! |---|---|---|
//! | Provider | requests | is answered with [`NRPC_SCHEMA_REQUEST_REJECTED`]; the handler does not run |
//! | Provider | its own replies | is answered with [`NRPC_SCHEMA_REPLY_INVALID`]; the reply is withheld |
//! | Caller | its own requests | fails before anything is sent |
//! | Caller | replies | fails instead of returning the reply |
//!
//! The same four apply to a server-streaming call, where the response
//! schema describes **one item** and every item is checked:
//!
//! - A provider that checks its replies withholds the first item that
//!   fails and every item after it, and ends the stream with
//!   [`NRPC_SCHEMA_REPLY_INVALID`]. Items before it were valid and have
//!   already gone out.
//! - A caller that checks replies gets the violation in place of the first
//!   item that fails, and the stream is cancelled: what follows a broken
//!   item from that provider is not the stream it declared.
//!
//! The provider's checks are registered with the service
//! ([`Mesh::serve_rpc_typed_validated`],
//! [`Mesh::serve_rpc_streaming_typed_validated`]). The caller's are per
//! call ([`Mesh::call_typed_validated`],
//! [`Mesh::call_streaming_typed_validated`], and their `call_service_*`
//! forms) against a [`ServiceValidator`] it built once, from what a
//! provider announced or from the description it was written against.
//!
//! Every failure is a [`SchemaViolation`] that says which side checked and
//! which body failed. A caller sees a provider's verdict the same way,
//! whether or not the caller checks anything itself.
//!
//! # Limits
//!
//! - **JSON only.** A JSON Schema describes the JSON form of a value. A
//!   description that names another codec cannot be checked, and asking to
//!   is refused when the service is registered or the validator is built.
//! - **A check needs a schema.** Asking to check a direction the
//!   description has no schema for is refused, not ignored.
//! - **Schemas are compiled once**, when the service is registered or the
//!   validator is built, not on each call or item.
//! - **One implementation.** The provider's checks are
//!   [`ValidatingHandler`] and [`ValidatingStreamingHandler`], wrappers
//!   around any handler that work on the bodies as bytes. A language
//!   binding forwards to them around its own handler and does not carry a
//!   validator of its own.
//! - **Unary and server-streaming calls.** Client-streaming and duplex
//!   calls are not integrated; check each item with [`ServiceValidator`]
//!   yourself.
//! - **Schemas are untrusted input.** One announced by another node can
//!   only refer to itself, and its patterns are matched in linear time; see
//!   the core module's notes.
//!
//! ```no_run
//! # use std::sync::Arc;
//! # use futures::StreamExt;
//! # use net_sdk::mesh::Mesh;
//! # use net_sdk::mesh_rpc::{CallOptionsTyped, Codec};
//! # use net_sdk::service_descriptor::ServiceDescriptor;
//! # use net_sdk::service_validation::{Checks, ServiceValidator, ValidatedCallError};
//! # use serde_json::{json, Value};
//! # async fn demo(provider: Mesh, caller: Mesh, provider_id: u64) -> Result<(), Box<dyn std::error::Error>> {
//! let reply_schema = r#"{"type":"object","required":["summary"]}"#;
//!
//! // Provider: check every request and every reply against the description.
//! let _serving = provider.serve_rpc_typed_validated(
//!     "summarize",
//!     Codec::Json,
//!     ServiceDescriptor::new()
//!         .with_input_schema(r#"{"type":"object","required":["text"]}"#)
//!         .with_output_schema(reply_schema),
//!     Checks::BOTH,
//!     |_request: Value| async move { Ok::<_, String>(json!({ "summary": "…" })) },
//! )?;
//!
//! // Caller: check the reply against what the provider announced.
//! let announced = caller
//!     .service_descriptor(provider_id, "summarize")
//!     .ok_or("not announced")?;
//! let validator = Arc::new(ServiceValidator::from_announced("summarize", &announced)?);
//! let reply: Result<Value, _> = caller
//!     .call_typed_validated(
//!         provider_id,
//!         "summarize",
//!         &json!({ "text": "…" }),
//!         CallOptionsTyped::default(),
//!         &validator,
//!         Checks::REPLIES,
//!     )
//!     .await;
//! if let Err(ValidatedCallError::Violation(violation)) = &reply {
//!     eprintln!("{} check of the {} failed", violation.side, violation.direction);
//! }
//!
//! // A stream: every item is checked as it arrives.
//! let mut items = caller
//!     .call_streaming_typed_validated::<Value, Value>(
//!         provider_id,
//!         "ticks",
//!         &json!({}),
//!         CallOptionsTyped::default(),
//!         validator,
//!         Checks::REPLIES,
//!     )
//!     .await?;
//! while let Some(item) = items.next().await {
//!     let _item = item?; // the first broken item is the error, and the last
//! }
//! # Ok(()) }
//! ```

use std::sync::Arc;

use bytes::Bytes;
use serde::{de::DeserializeOwned, Serialize};
use serde_json::Value;

pub use net::adapter::net::behavior::service_descriptor::{
    NRPC_SCHEMA_REPLY_INVALID, NRPC_SCHEMA_REQUEST_REJECTED, SCHEMA_VIOLATION_MARKER,
};
pub use net::adapter::net::behavior::service_validation::{
    Checks, Direction, SchemaViolation, ServiceValidator, Side, ValidatorError,
};
pub use net::adapter::net::cortex::rpc_validation::{
    ValidatingHandler, ValidatingStreamingHandler,
};

use crate::mesh::Mesh;
use crate::mesh_rpc::{
    typed_rpc_handler, typed_streaming_rpc_handler, CallOptionsTyped, Codec, CodecDirection,
    ResponseSinkTyped, RpcError, RpcHandler, RpcReply, RpcStream, RpcStreamingHandler,
};
use crate::service_descriptor::{
    with_serving_codec, DescribedServeError, DescribedServeHandle, ServiceDescriptor,
};

/// Why a validated call failed.
#[derive(Debug, thiserror::Error)]
pub enum ValidatedCallError {
    /// A body did not match the schema declared for it. The violation
    /// says who checked and which body: this caller, before sending or on
    /// the reply; or the provider, on the request or on its own reply.
    #[error(transparent)]
    Violation(#[from] SchemaViolation),
    /// `checks` asked for a direction `validator` has no schema for.
    /// Nothing was sent: passing every body would be the opposite of what
    /// was asked for.
    #[error(transparent)]
    Validator(#[from] ValidatorError),
    /// The call failed for a reason that has nothing to do with a schema.
    #[error(transparent)]
    Rpc(#[from] RpcError),
}

/// The violation a provider reported, when `error` is one: the status and
/// the marked body a checking provider answers with, together. The status
/// alone is not enough, since an application may use it for its own ends.
///
/// Useful to a caller that does not validate anything itself and wants to
/// tell a provider's schema verdict from its other errors.
pub fn provider_violation(service: &str, error: &RpcError) -> Option<SchemaViolation> {
    match error {
        RpcError::ServerError {
            status, message, ..
        } => SchemaViolation::from_provider_reply(service, *status, message),
        _ => None,
    }
}

/// A provider's verdict as the typed error, and any other failure as it is.
fn call_error(service: &str, error: RpcError) -> ValidatedCallError {
    match provider_violation(service, &error) {
        Some(violation) => violation.into(),
        None => error.into(),
    }
}

impl Mesh {
    /// [`Self::serve_rpc_typed_described`] that also checks bodies against
    /// the description: requests before the handler runs, the handler's
    /// replies before they are sent, or both, as `checks` says.
    ///
    /// The schemas are compiled here, once. Nothing is registered, and
    /// nothing is announced, when the checks cannot run: the description
    /// names a codec other than JSON, it has no schema for a direction
    /// `checks` asks for, or a schema is not one the validator will run.
    ///
    /// A request that fails is answered with
    /// [`NRPC_SCHEMA_REQUEST_REJECTED`] and the handler does not run. A
    /// reply that fails is withheld and answered with
    /// [`NRPC_SCHEMA_REPLY_INVALID`].
    pub fn serve_rpc_typed_validated<Req, Resp, F, Fut>(
        &self,
        service: &str,
        codec: Codec,
        descriptor: ServiceDescriptor,
        checks: Checks,
        handler: F,
    ) -> Result<DescribedServeHandle, DescribedServeError>
    where
        Req: DeserializeOwned + Send + Sync + 'static,
        Resp: Serialize + Send + Sync + 'static,
        F: Fn(Req) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<Resp, String>> + Send + 'static,
    {
        let descriptor = with_serving_codec(service, descriptor, codec)?;
        self.serve_rpc_validated(
            service,
            descriptor,
            checks,
            typed_rpc_handler(codec, handler),
        )
    }

    /// Describe `service` and serve it with `handler`, checking bodies
    /// against the description as `checks` says. The raw form of
    /// [`Self::serve_rpc_typed_validated`]: `handler` receives and returns
    /// the bodies as bytes, and they are checked as JSON text.
    ///
    /// The description is used as given; declare its codec, or leave it
    /// undeclared, but one that is not `json` is refused.
    pub fn serve_rpc_validated(
        &self,
        service: &str,
        descriptor: ServiceDescriptor,
        checks: Checks,
        handler: Arc<dyn RpcHandler>,
    ) -> Result<DescribedServeHandle, DescribedServeError> {
        let validator = ServiceValidator::compile(service, &descriptor)?;
        let handler = Arc::new(ValidatingHandler::new(handler, validator, checks)?);
        self.serve_described(service, descriptor, |mesh| {
            mesh.auto_register_rpc_channels(service);
            mesh.node().serve_rpc(service, handler)
        })
    }

    /// [`Self::serve_rpc_streaming_typed_described`] that also checks
    /// bodies against the description: the request before the handler
    /// runs, every item before it is queued, or both, as `checks` says.
    /// The response schema describes one item.
    ///
    /// The first item that fails is withheld, with every item after it,
    /// and the stream ends with [`NRPC_SCHEMA_REPLY_INVALID`] whatever the
    /// handler then returns. A handler that watches its sink sees it: a
    /// withheld item reports as not queued (`try_send`) or as a closed
    /// sink (`send_wait`).
    ///
    /// Refused at registration as [`Self::serve_rpc_typed_validated`] is.
    pub fn serve_rpc_streaming_typed_validated<Req, Resp, F, Fut>(
        &self,
        service: &str,
        codec: Codec,
        descriptor: ServiceDescriptor,
        checks: Checks,
        handler: F,
    ) -> Result<DescribedServeHandle, DescribedServeError>
    where
        Req: DeserializeOwned + Send + Sync + 'static,
        Resp: Serialize + Send + Sync + 'static,
        F: Fn(Req, ResponseSinkTyped<Resp>) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<(), String>> + Send + 'static,
    {
        let descriptor = with_serving_codec(service, descriptor, codec)?;
        self.serve_rpc_streaming_validated(
            service,
            descriptor,
            checks,
            typed_streaming_rpc_handler(codec, handler),
        )
    }

    /// The raw form of [`Self::serve_rpc_streaming_typed_validated`]:
    /// `handler` receives the request and emits items as bytes, and they
    /// are checked as JSON text.
    pub fn serve_rpc_streaming_validated(
        &self,
        service: &str,
        descriptor: ServiceDescriptor,
        checks: Checks,
        handler: Arc<dyn RpcStreamingHandler>,
    ) -> Result<DescribedServeHandle, DescribedServeError> {
        let validator = ServiceValidator::compile(service, &descriptor)?;
        let handler = Arc::new(ValidatingStreamingHandler::new(handler, validator, checks)?);
        self.serve_described(service, descriptor, |mesh| {
            mesh.auto_register_rpc_channels(service);
            mesh.node().serve_rpc_streaming(service, handler)
        })
    }

    /// [`Self::call_typed`] that checks this call's bodies against
    /// `validator`: the request before it is sent, the reply before it is
    /// returned, or both, as `checks` says.
    ///
    /// A request that fails is not sent. Whatever `checks` says, a
    /// violation the provider reports comes back as
    /// [`ValidatedCallError::Violation`] too, with
    /// [`Side::Provider`].
    pub async fn call_typed_validated<Req, Resp>(
        &self,
        target_node_id: u64,
        service: &str,
        request: &Req,
        opts: CallOptionsTyped,
        validator: &ServiceValidator,
        checks: Checks,
    ) -> Result<Resp, ValidatedCallError>
    where
        Req: Serialize,
        Resp: DeserializeOwned,
    {
        let body = checked_request(request, opts.codec, validator, checks)?;
        let reply = self.call(target_node_id, service, body, opts.raw).await;
        checked_reply(service, reply, validator, checks)
    }

    /// [`Self::call_service_typed`] that checks this call's bodies against
    /// `validator`; see [`Self::call_typed_validated`].
    ///
    /// The provider is picked per call, and providers of one service may
    /// describe it differently. Build `validator` from the description the
    /// caller was written against, and select providers by contract
    /// ([`crate::mesh_rpc::CallOptionsExt::with_contract`]) so the one
    /// picked is one it applies to.
    pub async fn call_service_typed_validated<Req, Resp>(
        &self,
        service: &str,
        request: &Req,
        opts: CallOptionsTyped,
        validator: &ServiceValidator,
        checks: Checks,
    ) -> Result<Resp, ValidatedCallError>
    where
        Req: Serialize,
        Resp: DeserializeOwned,
    {
        let body = checked_request(request, opts.codec, validator, checks)?;
        let reply = self.call_service(service, body, opts.raw).await;
        checked_reply(service, reply, validator, checks)
    }

    /// [`Self::call_streaming_typed`] that checks this call's bodies
    /// against `validator`: the request before it is sent, every item as
    /// it arrives, or both, as `checks` says. The response schema
    /// describes one item.
    ///
    /// A request that fails is not sent. The first item that fails is
    /// yielded as [`ValidatedCallError::Violation`] in its place, and the
    /// stream is cancelled and ends: what follows a broken item is not the
    /// stream the provider declared. Items before it were valid and have
    /// already been yielded.
    ///
    /// The validator is shared, since the stream outlives this call.
    pub async fn call_streaming_typed_validated<Req, Resp>(
        &self,
        target_node_id: u64,
        service: &str,
        request: &Req,
        opts: CallOptionsTyped,
        validator: Arc<ServiceValidator>,
        checks: Checks,
    ) -> Result<ValidatedStream<Resp>, ValidatedCallError>
    where
        Req: Serialize,
        Resp: DeserializeOwned,
    {
        let body = checked_request(request, opts.codec, &validator, checks)?;
        let inner = self
            .call_streaming(target_node_id, service, body, opts.raw)
            .await
            .map_err(|error| call_error(service, error))?;
        Ok(ValidatedStream::new(service, inner, validator, checks))
    }

    /// [`Self::call_service_streaming_typed`] that checks this call's
    /// bodies against `validator`; see
    /// [`Self::call_streaming_typed_validated`] and the note on
    /// [`Self::call_service_typed_validated`].
    pub async fn call_service_streaming_typed_validated<Req, Resp>(
        &self,
        service: &str,
        request: &Req,
        opts: CallOptionsTyped,
        validator: Arc<ServiceValidator>,
        checks: Checks,
    ) -> Result<ValidatedStream<Resp>, ValidatedCallError>
    where
        Req: Serialize,
        Resp: DeserializeOwned,
    {
        let body = checked_request(request, opts.codec, &validator, checks)?;
        let inner = self
            .call_service_streaming(service, body, opts.raw)
            .await
            .map_err(|error| call_error(service, error))?;
        Ok(ValidatedStream::new(service, inner, validator, checks))
    }
}

/// A server-streaming call whose items are checked against a schema as
/// they arrive ([`Mesh::call_streaming_typed_validated`]). Implements
/// `futures::Stream<Item = Result<Resp, ValidatedCallError>>`.
///
/// The stream ends after its first error. For a schema violation found
/// here it is also cancelled, so the provider stops producing.
pub struct ValidatedStream<Resp> {
    // `None` once the stream has ended. Dropping the raw stream is what
    // sends CANCEL.
    inner: Option<RpcStream>,
    service: String,
    validator: Arc<ServiceValidator>,
    checks: Checks,
    _resp: std::marker::PhantomData<fn() -> Resp>,
}

impl<Resp> ValidatedStream<Resp> {
    fn new(
        service: &str,
        inner: RpcStream,
        validator: Arc<ServiceValidator>,
        checks: Checks,
    ) -> Self {
        Self {
            inner: Some(inner),
            service: service.to_owned(),
            validator,
            checks,
            _resp: std::marker::PhantomData,
        }
    }

    /// The `call_id` of the underlying stream, or `None` once it has
    /// ended.
    pub fn call_id(&self) -> Option<u64> {
        self.inner.as_ref().map(RpcStream::call_id)
    }

    /// Check and decode one item.
    fn item(&self, bytes: &[u8]) -> Result<Resp, ValidatedCallError>
    where
        Resp: DeserializeOwned,
    {
        let decode_error = |e: &dyn std::fmt::Display| RpcError::Codec {
            direction: CodecDirection::Decode,
            message: format!("client decode: {e}"),
        };
        if !self.checks.replies {
            return serde_json::from_slice(bytes).map_err(|e| decode_error(&e).into());
        }
        let value: Value = serde_json::from_slice(bytes).map_err(|e| decode_error(&e))?;
        self.validator.check_reply(Side::Caller, &value)?;
        serde_json::from_value(value).map_err(|e| decode_error(&e).into())
    }
}

impl<Resp: DeserializeOwned> futures::Stream for ValidatedStream<Resp> {
    type Item = Result<Resp, ValidatedCallError>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        use std::task::Poll;
        let Some(inner) = self.inner.as_mut() else {
            return Poll::Ready(None);
        };
        let next = match std::pin::Pin::new(inner).poll_next(cx) {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(next) => next,
        };
        let item = match next {
            Some(Ok(bytes)) => self.item(&bytes),
            Some(Err(error)) => Err(call_error(&self.service, error)),
            None => {
                self.inner = None;
                return Poll::Ready(None);
            }
        };
        if item.is_err() {
            // The first error is the last item. Dropping the raw stream
            // cancels it if the provider is still producing.
            self.inner = None;
        }
        Poll::Ready(Some(item))
    }
}

/// Encode `request`, checking it first when asked. A check the validator
/// cannot run fails here, before anything is sent.
fn checked_request<Req: Serialize>(
    request: &Req,
    codec: Codec,
    validator: &ServiceValidator,
    checks: Checks,
) -> Result<Bytes, ValidatedCallError> {
    let encode_error = |e: &dyn std::fmt::Display| RpcError::Codec {
        direction: CodecDirection::Encode,
        message: format!("client encode: {e}"),
    };
    validator.require(checks)?;
    if !checks.requests {
        return Ok(Bytes::from(
            codec.encode(request).map_err(|e| encode_error(&e))?,
        ));
    }
    let value = serde_json::to_value(request).map_err(|e| encode_error(&e))?;
    validator.check_request(Side::Caller, &value)?;
    Ok(Bytes::from(
        codec.encode(&value).map_err(|e| encode_error(&e))?,
    ))
}

/// Decode a reply, checking it first when asked, and turning a provider's
/// reported violation into the typed error.
fn checked_reply<Resp: DeserializeOwned>(
    service: &str,
    reply: Result<RpcReply, RpcError>,
    validator: &ServiceValidator,
    checks: Checks,
) -> Result<Resp, ValidatedCallError> {
    let decode_error = |e: &dyn std::fmt::Display| RpcError::Codec {
        direction: CodecDirection::Decode,
        message: format!("client decode: {e}"),
    };
    let reply = reply.map_err(|error| call_error(service, error))?;
    if !checks.replies {
        return serde_json::from_slice(&reply.body).map_err(|e| decode_error(&e).into());
    }
    let value: Value = serde_json::from_slice(&reply.body).map_err(|e| decode_error(&e))?;
    validator.check_reply(Side::Caller, &value)?;
    serde_json::from_value(value).map_err(|e| decode_error(&e).into())
}
