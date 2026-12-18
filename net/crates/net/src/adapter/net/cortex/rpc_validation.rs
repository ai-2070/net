// SPDX-License-Identifier: MIT OR Apache-2.0
//! Handlers that check bodies against a described service's schemas
//! (`behavior::service_validation`).
//!
//! These are the provider side of optional validation, and the one
//! implementation of it. They wrap any handler and work on the bodies as
//! bytes, so a typed Rust handler, a raw one, and a language binding's
//! bridge to JavaScript, Python or Go are all checked by the same code.
//!
//! - [`ValidatingHandler`] wraps a unary handler: the request is checked
//!   before the handler runs, and its reply before it is sent.
//! - [`ValidatingStreamingHandler`] wraps a server-streaming handler: the
//!   request is checked before the handler runs, and every item before it
//!   is queued. The response schema describes one item.
//!
//! A violation is answered with the status for its direction and a body
//! that begins with the marker
//! ([`SchemaViolation::to_reply_body`]), which a caller reads back with
//! [`SchemaViolation::from_provider_reply`].

use std::sync::Arc;

use crate::adapter::net::behavior::service_validation::{
    Checks, Direction, SchemaViolation, ServiceValidator, Side, ValidatorError,
};

use super::rpc::{
    RpcContext, RpcHandler, RpcHandlerError, RpcResponsePayload, RpcResponseSink, RpcStatus,
    RpcStreamingHandler,
};

/// The error a handler returns for a violation: the status for its
/// direction, and the marked body.
fn refused(violation: &SchemaViolation) -> RpcHandlerError {
    RpcHandlerError::Application {
        code: violation.status(),
        message: violation.to_reply_body(),
    }
}

/// A unary handler that checks bodies against a service's schemas around
/// another handler: the request before the inner handler runs, and its
/// successful reply before it is sent.
pub struct ValidatingHandler {
    inner: Arc<dyn RpcHandler>,
    validator: ServiceValidator,
    checks: Checks,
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

#[async_trait::async_trait]
impl RpcHandler for ValidatingHandler {
    async fn call(&self, ctx: RpcContext) -> Result<RpcResponsePayload, RpcHandlerError> {
        if self.checks.requests {
            // The handler does not run on a request its schema rejects.
            self.validator
                .check_json(Side::Provider, Direction::Request, &ctx.payload.body)
                .map_err(|violation| refused(&violation))?;
        }
        let reply = self.inner.call(ctx).await?;
        // Only a success is a reply in the declared shape. An error the
        // handler returned is passed on as it is.
        if self.checks.replies && reply.status == RpcStatus::Ok {
            // The handler broke its own contract. The caller is told so,
            // and is never handed the reply as a success.
            self.validator
                .check_json(Side::Provider, Direction::Reply, &reply.body)
                .map_err(|violation| refused(&violation))?;
        }
        Ok(reply)
    }
}

/// A server-streaming handler that checks bodies against a service's
/// schemas around another handler: the request before the inner handler
/// runs, and every item before it is queued.
///
/// An item that fails is not sent, and neither is any item after it. The
/// stream ends there, with the reply-invalid status instead of a clean
/// close: the inner handler is cancelled, not waited for. Items sent before
/// the failing one were valid and have already gone out.
pub struct ValidatingStreamingHandler {
    inner: Arc<dyn RpcStreamingHandler>,
    validator: Arc<ServiceValidator>,
    checks: Checks,
}

impl ValidatingStreamingHandler {
    /// Wrap `handler` so it checks bodies against `validator` as `checks`
    /// says. Fails when `checks` asks for a direction `validator` has no
    /// schema for.
    pub fn new(
        handler: Arc<dyn RpcStreamingHandler>,
        validator: ServiceValidator,
        checks: Checks,
    ) -> Result<Self, ValidatorError> {
        validator.require(checks)?;
        Ok(Self {
            inner: handler,
            validator: Arc::new(validator),
            checks,
        })
    }
}

#[async_trait::async_trait]
impl RpcStreamingHandler for ValidatingStreamingHandler {
    async fn call(&self, ctx: RpcContext, sink: RpcResponseSink) -> Result<(), RpcHandlerError> {
        if self.checks.requests {
            self.validator
                .check_json(Side::Provider, Direction::Request, &ctx.payload.body)
                .map_err(|violation| refused(&violation))?;
        }
        if !self.checks.replies {
            return self.inner.call(ctx, sink).await;
        }
        let validator = Arc::clone(&self.validator);
        let (sink, refusal) = sink.with_item_check(move |item| {
            validator
                .check_json(Side::Provider, Direction::Reply, item)
                .map_err(|violation| violation.to_reply_body())
        });
        let withheld = |message: String| RpcHandlerError::Application {
            code: crate::adapter::net::behavior::service_descriptor::NRPC_SCHEMA_REPLY_INVALID,
            message,
        };
        // The stream ends when an item is refused, not when the handler
        // next returns. A handler may not look at what its sink told it
        // (a lossy `send` reports nothing), and one that runs for minutes
        // would leave the caller waiting for a verdict that is already
        // known. The handler's future is dropped here, which is how a
        // handler is cancelled; a binding's handler runs on outside it,
        // against a sink that takes nothing more.
        let result = tokio::select! {
            biased;
            message = refusal.refused() => return Err(withheld(message)),
            result = self.inner.call(ctx, sink) => result,
        };
        match refusal.get() {
            // An item was withheld as the handler returned: the stream
            // does not close cleanly, even if it returned `Ok`.
            Some(message) => Err(withheld(message)),
            None => result,
        }
    }
}
