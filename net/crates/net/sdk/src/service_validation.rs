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
//! The provider's checks are registered with the service
//! ([`Mesh::serve_rpc_typed_validated`]). The caller's are per call
//! ([`Mesh::call_typed_validated`], [`Mesh::call_service_typed_validated`])
//! against a [`ServiceValidator`] it built once, from what a provider
//! announced or from the description it was written against.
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
//!   validator is built, not on each call.
//! - **One implementation.** The provider's checks are
//!   [`ValidatingHandler`], a wrapper around any unary handler that works
//!   on the bodies as bytes. A language binding forwards to it around its
//!   own handler and does not carry a validator of its own.
//! - **Unary calls.** The integrated paths cover unary calls. For a
//!   streaming service, check each item with [`ServiceValidator`] yourself.
//! - **Schemas are untrusted input.** One announced by another node can
//!   only refer to itself, and its patterns are matched in linear time; see
//!   the core module's notes.
//!
//! ```no_run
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
//! let validator = ServiceValidator::from_announced("summarize", &announced)?;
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
//! # Ok(()) }
//! ```

use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use serde::{de::DeserializeOwned, Serialize};
use serde_json::Value;

pub use net::adapter::net::behavior::service_descriptor::{
    NRPC_SCHEMA_REPLY_INVALID, NRPC_SCHEMA_REQUEST_REJECTED, SCHEMA_VIOLATION_HEADER,
};
pub use net::adapter::net::behavior::service_validation::{
    Checks, Direction, SchemaViolation, ServiceValidator, Side, ValidatorError,
};

use crate::mesh::Mesh;
use crate::mesh_rpc::{
    typed_rpc_handler, CallOptionsTyped, Codec, CodecDirection, RpcContext, RpcError, RpcHandler,
    RpcHandlerError, RpcReply, RpcResponsePayload, RpcStatus,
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
/// the header a checking provider sets, together. Either alone is not
/// enough, since an application may use the same status for its own ends.
///
/// Useful to a caller that does not validate anything itself and wants to
/// tell a provider's schema verdict from its other errors.
pub fn provider_violation(service: &str, error: &RpcError) -> Option<SchemaViolation> {
    let RpcError::ServerError {
        status,
        message,
        headers,
    } = error
    else {
        return None;
    };
    let marked = headers
        .iter()
        .find(|(name, _)| name.eq_ignore_ascii_case(SCHEMA_VIOLATION_HEADER))
        .and_then(|(_, value)| std::str::from_utf8(value).ok())
        .and_then(Direction::parse)?;
    let expected = match marked {
        Direction::Request => NRPC_SCHEMA_REQUEST_REJECTED,
        Direction::Reply => NRPC_SCHEMA_REPLY_INVALID,
    };
    (*status == expected).then(|| SchemaViolation {
        service: service.to_owned(),
        side: Side::Provider,
        direction: marked,
        detail: message.clone(),
    })
}

/// The reply a checking provider sends for a violation: the status for the
/// direction, the header that marks it, and the detail as the body.
fn violation_reply(violation: &SchemaViolation) -> RpcResponsePayload {
    let code = match violation.direction {
        Direction::Request => NRPC_SCHEMA_REQUEST_REJECTED,
        Direction::Reply => NRPC_SCHEMA_REPLY_INVALID,
    };
    RpcResponsePayload {
        status: RpcStatus::Application(code),
        headers: vec![(
            SCHEMA_VIOLATION_HEADER.to_owned(),
            violation.direction.as_str().as_bytes().to_vec(),
        )],
        body: Bytes::from(violation.detail.clone().into_bytes()),
    }
}

/// A handler that checks bodies against a service's schemas around another
/// handler: requests before the inner handler runs, its successful replies
/// before they are sent. It works on the bodies as bytes, so it wraps any
/// unary handler: a typed one, a raw one, or a language binding's bridge.
///
/// This is the one implementation of the provider-side checks.
/// [`Mesh::serve_rpc_typed_validated`] is this around a typed handler, and
/// a language binding forwards to it around its own handler.
pub struct ValidatingHandler {
    inner: Arc<dyn RpcHandler>,
    validator: ServiceValidator,
    checks: Checks,
}

#[async_trait]
impl RpcHandler for ValidatingHandler {
    async fn call(&self, ctx: RpcContext) -> Result<RpcResponsePayload, RpcHandlerError> {
        if self.checks.requests {
            let checked =
                self.validator
                    .check_json(Side::Provider, Direction::Request, &ctx.payload.body);
            if let Err(violation) = checked {
                // The handler does not run.
                return Ok(violation_reply(&violation));
            }
        }
        let reply = self.inner.call(ctx).await?;
        // Only a success is a reply in the declared shape. An error the
        // handler returned is passed on as it is.
        if self.checks.replies && reply.status == RpcStatus::Ok {
            let checked = self
                .validator
                .check_json(Side::Provider, Direction::Reply, &reply.body);
            if let Err(violation) = checked {
                // The handler broke its own contract. The caller is told
                // so, and is never handed the reply as a success.
                return Ok(violation_reply(&violation));
            }
        }
        Ok(reply)
    }
}

impl ValidatingHandler {
    /// Wrap `handler` so it checks bodies against `validator` as `checks`
    /// says. Fails when `checks` asks for a direction `validator` has no
    /// schema for.
    pub fn new(
        handler: Arc<dyn RpcHandler>,
        validator: ServiceValidator,
        checks: Checks,
    ) -> Result<Self, ValidatorError> {
        validator.require(checks)?;
        Ok(Self {
            inner: handler,
            validator,
            checks,
        })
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
    /// caller was written against, or select providers by contract so the
    /// one picked is one it applies to.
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
    let reply = match reply {
        Ok(reply) => reply,
        Err(error) => {
            return Err(match provider_violation(service, &error) {
                Some(violation) => violation.into(),
                None => error.into(),
            })
        }
    };
    if !checks.replies {
        return serde_json::from_slice(&reply.body).map_err(|e| decode_error(&e).into());
    }
    let value: Value = serde_json::from_slice(&reply.body).map_err(|e| decode_error(&e))?;
    validator.check_reply(Side::Caller, &value)?;
    serde_json::from_value(value).map_err(|e| decode_error(&e).into())
}
