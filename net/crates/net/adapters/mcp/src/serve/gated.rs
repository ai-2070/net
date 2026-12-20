//! The consent-gate composition — the one place `describe → validate →
//! consent → invoke` is sequenced.
//!
//! This is the single implementation of "invoke a capability, but only after
//! the schema-validation and consent gates pass" (bridge doctrine H2: one
//! consent engine, one implementation). Two callers share it, so the gate can
//! never fork between the two demand-side surfaces:
//!
//! - the stdio [`Shim`](super::shim::Shim) (`net mcp serve`), which flattens
//!   the [`GatedOutcome`] to a [`CallToolResult`] carrying the product failure
//!   strings; and
//! - the native SDK gateway exposed to the Python / TS / Go bindings, which
//!   maps the outcome to a **structured** result the caller inspects (a model
//!   self-repairs a [`GatedOutcome::ValidationFailed`]; a plugin relays a
//!   [`GatedOutcome::RequiresApproval`] as a pin instruction).
//!
//! The composition is deliberately protocol-neutral: it takes a
//! [`CapabilityGateway`] (the mesh seam), a [`ConsentPolicy`] (config allowlist
//! plus in-memory pins), and a freshly-loaded [`PinStore`] snapshot. It knows
//! nothing about JSON-RPC, stdio, or PyO3.

use serde_json::{json, Value};

use super::backend::{CapabilityGateway, CapabilityId, GatewayError, InvokeSafety};
use super::consent::ConsentPolicy;
use super::payment::{PaymentFlow, PaymentFlowDecision, PaymentProof};
use super::pins::PinStore;
use super::validation;
use crate::spec::CallToolResult;

/// The structured outcome of a consent-gated invoke.
///
/// Every variant is a *terminal* answer — a caller maps it to its own surface
/// without re-deciding anything. The gate never trusts a wire-declared
/// credential status; a capability is invocable only when the consent policy or
/// an approved pin admits it.
#[derive(Debug)]
pub enum GatedOutcome {
    /// Consent + validation passed and the provider answered. The inner result
    /// may itself carry a **tool-level** error (`is_error = true`) — that is the
    /// provider's answer, not a gate failure, and rides back unchanged.
    Invoked(CallToolResult),
    /// Pre-flight validation failed against the descriptor's input schema. The
    /// string is the field-level reason, phrased for model self-repair; the call
    /// never reached the provider.
    ValidationFailed(String),
    /// The consent gate fired: the capability's credential status requires local
    /// approval that no allowlist entry or approved pin has granted. The caller
    /// surfaces the "request a pin" instruction; nothing was invoked.
    RequiresApproval,
    /// The payment gate fired: the capability is paid and the caller's spend
    /// policy wants a human decision on this quote. Mirrors
    /// [`GatedOutcome::RequiresApproval`]'s contract — a terminal, structured
    /// answer resolved through the SDK consent API; nothing was invoked and
    /// nothing was charged. (Pinning is capability consent, not spending
    /// consent — a pinned paid tool still lands here under policy.)
    RequiresPaymentApproval {
        /// The provider-signed quote's id, for the approval surface.
        quote_id: String,
        /// Why policy stopped (over-cap, production profile, allowlist…).
        policy_reason: String,
        /// How to approve (the payments consent API instruction).
        approve_hint: String,
    },
    /// `describe` or `invoke` failed at the gateway itself — not found, a remote
    /// wrapper owner-scope rejection ([`GatewayError::Denied`]), transport, or no
    /// daemon.
    Failed(GatewayError),
}

/// Run the consent-gated invoke of `id` with `tool_args`:
///
/// 1. **describe** — the single source of truth for the input schema (for
///    validation), the credential status (for consent), and the pricing
///    terms (for the payment gate). The gateway may answer from an earlier
///    describe while the provider still announces the same of all three
///    ([`CapabilityGateway::describe_for_invoke`]). A describe failure is
///    [`GatedOutcome::Failed`] (never a silent bypass).
/// 2. **validate** — pre-flight the arguments against the schema so a bad arg is
///    never round-tripped to the provider.
/// 3. **consent gate** — a credentialed / external / unknown / `none` capability
///    needs an allowlist entry or an approved pin. Display never implied
///    invocation.
/// 4. **payment gate** — a capability announcing `pricing_terms` is paid: the
///    configured [`PaymentFlow`] must clear it under the caller's spend policy
///    before the provider sees the call. No flow configured = fail closed
///    ([`GatewayError::Denied`]); the handler never sees an unpaid call.
///    Consent runs *before* payment — never buy access to something the user
///    hasn't consented to invoke.
/// 5. **invoke** — route to the provider with the retry safety derived from the
///    wire status (a resilience hint, *not* the security gate above).
///
/// `pins` is a **freshly-loaded** snapshot: the caller reloads the store per
/// call so an out-of-band `net mcp pin approve` takes effect immediately. A
/// `None` store keeps consent in-memory (the `consent` policy only). A store
/// that failed to read is passed as `None` by the caller — a broken store must
/// never *grant* consent (fail closed).
pub async fn gated_invoke<G: CapabilityGateway + ?Sized>(
    gateway: &G,
    consent: &ConsentPolicy,
    pins: Option<&PinStore>,
    payment: Option<&dyn PaymentFlow>,
    id: &CapabilityId,
    tool_args: Value,
) -> GatedOutcome {
    // A no-argument invocation can arrive as JSON `null`: the host omitted
    // `arguments` on a promoted pinned tool (which deserializes to
    // `Value::Null`), or passed `"arguments": null` explicitly. MCP tool
    // arguments are an object, so normalize `null` to `{}` here — the one place
    // every demand-side caller routes through — rather than at each call site.
    let tool_args = if tool_args.is_null() {
        json!({})
    } else {
        tool_args
    };

    // [0] Describe first — schema (for validation) + credential status (for
    //     consent). One source of truth for both.
    let detail = match gateway.describe_for_invoke(id).await {
        Ok(d) => d,
        Err(e) => return GatedOutcome::Failed(e),
    };

    // [1] Pre-flight validation — never round-trip a bad arg to the provider.
    if let Err(v) = validation::validate_args(&tool_args, &detail.input_schema) {
        return GatedOutcome::ValidationFailed(v.to_string());
    }
    // The gate admits `1.0` / `1e3` for an `integer` field (JSON Schema
    // does), but a typed provider's serde cannot decode an f64 into an
    // integer. Forward — and price — the canonical integer spelling.
    let mut tool_args = tool_args;
    validation::canonicalize_integers(&mut tool_args, &detail.input_schema);

    // [2] Consent gate — an allowlist entry or an approved pin admits the
    //     capability; otherwise the consent rule stands. The store snapshot is
    //     the fresh one the caller loaded.
    let gated = consent.requires_approval(id, &detail.credential_status)
        && !pins.map(|p| p.is_approved(id)).unwrap_or(false);
    if gated {
        return GatedOutcome::RequiresApproval;
    }

    // [3] Payment gate — only for capabilities that announced pricing. The
    //     model never decides payment policy: the flow enforces the spend
    //     engine and either clears silently, wants a human, or stops. A paid
    //     capability with no flow configured is fail-closed denied — the
    //     handler never sees an unpaid call.
    let mut payment_proof: Option<PaymentProof> = None;
    if let Some(terms) = detail.pricing_terms.as_deref() {
        let Some(flow) = payment else {
            return GatedOutcome::Failed(GatewayError::denied(format!(
                "capability `{}` is paid but this caller has no payment flow configured \
                 (fail-closed: paid capabilities never serve unpaid)",
                id.display()
            )));
        };
        match flow.pay(id, terms, &tool_args).await {
            PaymentFlowDecision::Paid {
                quote_id,
                binding_sig,
                proof: _proof,
            } => {
                // Cleared. The quote id (plus the paying identity's
                // signed binding) rides with the invocation so the
                // provider's own gate can redeem the payment before its
                // handler runs — the caller-side clearance alone is never
                // the provider's proof.
                payment_proof = Some(PaymentProof {
                    quote_id,
                    binding_sig,
                });
            }
            PaymentFlowDecision::RequiresPaymentApproval {
                quote_id,
                policy_reason,
                approve_hint,
            } => {
                return GatedOutcome::RequiresPaymentApproval {
                    quote_id,
                    policy_reason,
                    approve_hint,
                }
            }
            PaymentFlowDecision::Denied { policy_reason } => {
                return GatedOutcome::Failed(GatewayError::denied(policy_reason))
            }
            PaymentFlowDecision::Failed { message, retryable } => {
                return GatedOutcome::Failed(GatewayError::Transport(format!(
                    "payment flow unavailable (retryable={retryable}): {message}"
                )))
            }
        }
    }

    // [4] Route to the provider. The retry policy is derived from the provider's
    //     declared status: only an uncredentialed tool is duplicate-safe (may
    //     retry a timeout); a credentialed one is at-most-once so a lost reply
    //     never duplicates a real side effect. This is a resilience hint, NOT the
    //     security gate above (which never trusts a wire status).
    //
    //     A paid invoke is always at-most-once regardless of credential
    //     status: the money already moved and the provider's engine is
    //     at-most-once, so a retried timeout re-sends a quote the provider
    //     has already redeemed → ERR_PAYMENT → the payer loses the money
    //     with no result. Surface the timeout instead of retrying.
    let safety = if detail.pricing_terms.is_some() || payment_proof.is_some() {
        InvokeSafety::AtMostOnce
    } else {
        InvokeSafety::from_credential_status(&detail.credential_status)
    };
    match gateway.invoke(id, tool_args, safety, payment_proof).await {
        Ok(result) => GatedOutcome::Invoked(result),
        Err(e) => GatedOutcome::Failed(e),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::serve::backend::{CapabilityDetail, CapabilitySummary};
    use crate::wrap::invoke::OWNER_SCOPE_REJECTION;
    use async_trait::async_trait;

    /// A minimal gateway whose describe returns a fixed detail and whose invoke
    /// echoes the arguments (or denies, or 404s), so the gate composition can be
    /// tested in isolation from the mesh. Records the payment proof each invoke
    /// carried, so the tests can pin the gate → invoke payment binding.
    struct StubGateway {
        detail: CapabilityDetail,
        deny: bool,
        last_payment: parking_lot::Mutex<Option<Option<PaymentProof>>>,
        last_safety: parking_lot::Mutex<Option<InvokeSafety>>,
    }

    impl StubGateway {
        fn new(detail: CapabilityDetail, deny: bool) -> Self {
            Self {
                detail,
                deny,
                last_payment: parking_lot::Mutex::new(None),
                last_safety: parking_lot::Mutex::new(None),
            }
        }
    }

    #[async_trait]
    impl CapabilityGateway for StubGateway {
        async fn search(&self, _query: &str) -> Result<Vec<CapabilitySummary>, GatewayError> {
            Ok(Vec::new())
        }

        async fn describe(&self, id: &CapabilityId) -> Result<CapabilityDetail, GatewayError> {
            if id == &self.detail.id {
                Ok(self.detail.clone())
            } else {
                Err(GatewayError::NotFound(id.display()))
            }
        }

        async fn invoke(
            &self,
            id: &CapabilityId,
            arguments: Value,
            safety: InvokeSafety,
            payment: Option<PaymentProof>,
        ) -> Result<CallToolResult, GatewayError> {
            if self.deny {
                return Err(GatewayError::denied(OWNER_SCOPE_REJECTION));
            }
            *self.last_safety.lock() = Some(safety);
            *self.last_payment.lock() = Some(payment);
            Ok(CallToolResult::text_ok(format!(
                "invoked {} with {}",
                id.display(),
                arguments
            )))
        }
    }

    /// A detail with a schema that requires a string field `message`.
    fn detail(cred: &str) -> CapabilityDetail {
        CapabilityDetail {
            id: CapabilityId::parse("42/echo").unwrap(),
            name: "echo".to_string(),
            description: None,
            input_schema: json!({
                "type": "object",
                "properties": { "message": { "type": "string" } },
                "required": ["message"],
            }),
            output_schema: None,
            compat_tier: "mcp_bridge".to_string(),
            credential_status: cred.to_string(),
            substitutability: "provider_local".to_string(),
            version: String::new(),
            pricing_terms: None,
        }
    }

    fn echo_id() -> CapabilityId {
        CapabilityId::parse("42/echo").unwrap()
    }

    #[tokio::test]
    async fn unknown_capability_is_failed_not_found() {
        let gw = StubGateway::new(detail("none"), false);
        let consent = ConsentPolicy::new();
        let out = gated_invoke(
            &gw,
            &consent,
            None,
            None,
            &CapabilityId::parse("42/nope").unwrap(),
            json!({}),
        )
        .await;
        assert!(
            matches!(out, GatedOutcome::Failed(GatewayError::NotFound(_))),
            "{out:?}"
        );
    }

    #[tokio::test]
    async fn bad_arguments_fail_validation_before_the_provider() {
        // Allow the capability so the ONLY thing that can stop it is validation.
        let gw = StubGateway::new(detail("none"), false);
        let mut consent = ConsentPolicy::new();
        consent.allow(echo_id());
        // `message` is required but absent.
        let out = gated_invoke(&gw, &consent, None, None, &echo_id(), json!({})).await;
        assert!(matches!(out, GatedOutcome::ValidationFailed(_)), "{out:?}");
    }

    #[tokio::test]
    async fn a_wire_none_still_requires_approval_when_unadmitted() {
        // The trust boundary: even a self-declared `none` credential status is
        // gated until an allowlist entry or approved pin admits it.
        let gw = StubGateway::new(detail("none"), false);
        let consent = ConsentPolicy::new();
        let out = gated_invoke(
            &gw,
            &consent,
            None,
            None,
            &echo_id(),
            json!({ "message": "hi" }),
        )
        .await;
        assert!(matches!(out, GatedOutcome::RequiresApproval), "{out:?}");
    }

    #[tokio::test]
    async fn an_allowlisted_capability_invokes() {
        let gw = StubGateway::new(detail("credentialed"), false);
        let mut consent = ConsentPolicy::new();
        consent.allow(echo_id());
        let out = gated_invoke(
            &gw,
            &consent,
            None,
            None,
            &echo_id(),
            json!({ "message": "hi" }),
        )
        .await;
        match out {
            GatedOutcome::Invoked(result) => {
                assert!(!result.is_error);
                assert!(result.text().contains("hi"));
            }
            other => panic!("expected Invoked, got {other:?}"),
        }
    }

    /// MCP-06 review: an integral float the gate admits for an `integer`
    /// field reaches the provider as an integer. A typed Rust provider's
    /// serde refuses `1.0` for a `u32`, so forwarding the float spelling
    /// would fail the call after consent and payment had run.
    #[tokio::test]
    async fn an_integral_float_reaches_the_provider_as_an_integer() {
        let mut d = detail("none");
        d.input_schema = json!({
            "type": "object",
            "properties": {
                "message": { "type": "string" },
                "count": { "type": "integer" },
                "ratio": { "type": "number" }
            },
            "required": ["message"],
        });
        let gw = StubGateway::new(d, false);
        let mut consent = ConsentPolicy::new();
        consent.allow(echo_id());
        let args: Value =
            serde_json::from_str(r#"{"message":"hi","count":1e3,"ratio":2.0}"#).unwrap();
        let out = gated_invoke(&gw, &consent, None, None, &echo_id(), args).await;
        match out {
            GatedOutcome::Invoked(result) => {
                let text = result.text();
                assert!(text.contains(r#""count":1000"#), "{text}");
                assert!(!text.contains(r#""count":1000.0"#), "{text}");
                // A `number` field keeps its spelling.
                assert!(text.contains(r#""ratio":2.0"#), "{text}");
            }
            other => panic!("expected Invoked, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn a_pinned_capability_invokes() {
        // An in-memory pin (as the static consent policy carries) admits it —
        // the persistent-store path is the same predicate, exercised by the
        // shim's own pin-store tests.
        let gw = StubGateway::new(detail("external_api"), false);
        let mut consent = ConsentPolicy::new();
        consent.pin(echo_id());
        let out = gated_invoke(
            &gw,
            &consent,
            None,
            None,
            &echo_id(),
            json!({ "message": "hi" }),
        )
        .await;
        assert!(matches!(out, GatedOutcome::Invoked(_)), "{out:?}");
    }

    #[tokio::test]
    async fn a_wrapper_denied_invoke_surfaces_as_failed_denied() {
        let gw = StubGateway::new(detail("none"), true);
        let mut consent = ConsentPolicy::new();
        consent.allow(echo_id());
        let out = gated_invoke(
            &gw,
            &consent,
            None,
            None,
            &echo_id(),
            json!({ "message": "hi" }),
        )
        .await;
        assert!(
            matches!(out, GatedOutcome::Failed(GatewayError::Denied { .. })),
            "{out:?}"
        );
    }

    // --- the payment gate ---------------------------------------------------

    use std::sync::atomic::{AtomicU32, Ordering};

    /// A flow that returns a scripted decision and counts invocations.
    struct ScriptedFlow {
        decision: PaymentFlowDecision,
        calls: AtomicU32,
    }
    impl ScriptedFlow {
        fn new(decision: PaymentFlowDecision) -> Self {
            Self {
                decision,
                calls: AtomicU32::new(0),
            }
        }
    }
    #[async_trait]
    impl PaymentFlow for ScriptedFlow {
        async fn pay(
            &self,
            _id: &CapabilityId,
            _pricing_terms: &str,
            _tool_args: &Value,
        ) -> PaymentFlowDecision {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.decision.clone()
        }
    }

    fn paid_detail() -> CapabilityDetail {
        CapabilityDetail {
            pricing_terms: Some("{\"object\":\"net.pricing.terms@1\"}".to_string()),
            ..detail("none")
        }
    }

    #[tokio::test]
    async fn a_paid_capability_with_no_flow_fails_closed() {
        let gw = StubGateway::new(paid_detail(), false);
        let mut consent = ConsentPolicy::new();
        consent.allow(echo_id());
        let out = gated_invoke(
            &gw,
            &consent,
            None,
            None,
            &echo_id(),
            json!({ "message": "hi" }),
        )
        .await;
        match out {
            GatedOutcome::Failed(GatewayError::Denied {
                message: reason, ..
            }) => {
                assert!(reason.contains("no payment flow"), "{reason}");
            }
            other => panic!("paid + no flow must fail closed, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn a_cleared_payment_invokes_with_the_quote_bound_to_the_call() {
        let gw = StubGateway::new(paid_detail(), false);
        let mut consent = ConsentPolicy::new();
        consent.allow(echo_id());
        let flow = ScriptedFlow::new(PaymentFlowDecision::Paid {
            quote_id: "q-1".to_string(),
            binding_sig: Some(vec![7u8; 64]),
            proof: json!({"quote": "q-1"}),
        });
        let out = gated_invoke(
            &gw,
            &consent,
            None,
            Some(&flow),
            &echo_id(),
            json!({ "message": "hi" }),
        )
        .await;
        assert!(matches!(out, GatedOutcome::Invoked(_)), "{out:?}");
        assert_eq!(flow.calls.load(Ordering::SeqCst), 1);
        // The invoke carried the paid quote's binding — this is what the
        // provider's own gate redeems before its handler runs.
        assert_eq!(
            *gw.last_payment.lock(),
            Some(Some(PaymentProof {
                quote_id: "q-1".to_string(),
                binding_sig: Some(vec![7u8; 64]),
            }))
        );
        // M6: a paid invoke is at-most-once even though the credential
        // status is `none` (which is otherwise duplicate-safe). Retrying a
        // timed-out paid call would re-send an already-redeemed quote and
        // lose the money with no result.
        assert_eq!(*gw.last_safety.lock(), Some(InvokeSafety::AtMostOnce));
    }

    #[tokio::test]
    async fn a_free_none_tool_stays_duplicate_safe() {
        // The contrast to the paid case: an unpriced `none` tool keeps the
        // duplicate-safe retry, so the M6 override is scoped to paid calls.
        let gw = StubGateway::new(detail("none"), false);
        let mut consent = ConsentPolicy::new();
        consent.allow(echo_id());
        let out = gated_invoke(
            &gw,
            &consent,
            None,
            None,
            &echo_id(),
            json!({ "message": "hi" }),
        )
        .await;
        assert!(matches!(out, GatedOutcome::Invoked(_)), "{out:?}");
        assert_eq!(*gw.last_safety.lock(), Some(InvokeSafety::DuplicateSafe));
    }

    #[tokio::test]
    async fn a_policy_hold_surfaces_the_structured_payment_approval() {
        let gw = StubGateway::new(paid_detail(), false);
        let mut consent = ConsentPolicy::new();
        consent.allow(echo_id());
        let flow = ScriptedFlow::new(PaymentFlowDecision::RequiresPaymentApproval {
            quote_id: "q-77".into(),
            policy_reason: "over max_per_call".into(),
            approve_hint: "approve quote q-77 via the payments consent API".into(),
        });
        let out = gated_invoke(
            &gw,
            &consent,
            None,
            Some(&flow),
            &echo_id(),
            json!({ "message": "hi" }),
        )
        .await;
        match out {
            GatedOutcome::RequiresPaymentApproval {
                quote_id,
                policy_reason,
                ..
            } => {
                assert_eq!(quote_id, "q-77");
                assert!(policy_reason.contains("max_per_call"));
            }
            other => panic!("expected RequiresPaymentApproval, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn a_free_capability_never_consults_the_flow() {
        let gw = StubGateway::new(detail("none"), false);
        let mut consent = ConsentPolicy::new();
        consent.allow(echo_id());
        let flow = ScriptedFlow::new(PaymentFlowDecision::Denied {
            policy_reason: "must never be seen".into(),
        });
        let out = gated_invoke(
            &gw,
            &consent,
            None,
            Some(&flow),
            &echo_id(),
            json!({ "message": "hi" }),
        )
        .await;
        assert!(matches!(out, GatedOutcome::Invoked(_)), "{out:?}");
        assert_eq!(
            flow.calls.load(Ordering::SeqCst),
            0,
            "free tools skip the payment gate"
        );
        // And a free invoke carries no payment binding.
        assert_eq!(*gw.last_payment.lock(), Some(None));
    }

    #[tokio::test]
    async fn consent_runs_before_payment() {
        // An unadmitted paid capability stops at consent — the flow is
        // never consulted, so no quote is requested for a capability the
        // user hasn't consented to invoke.
        let gw = StubGateway::new(paid_detail(), false);
        let consent = ConsentPolicy::new();
        let flow = ScriptedFlow::new(PaymentFlowDecision::Paid {
            quote_id: "q-unused".to_string(),
            binding_sig: None,
            proof: json!({}),
        });
        let out = gated_invoke(
            &gw,
            &consent,
            None,
            Some(&flow),
            &echo_id(),
            json!({ "message": "hi" }),
        )
        .await;
        assert!(matches!(out, GatedOutcome::RequiresApproval), "{out:?}");
        assert_eq!(flow.calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn a_failed_payment_flow_is_fail_closed_transport() {
        let gw = StubGateway::new(paid_detail(), false);
        let mut consent = ConsentPolicy::new();
        consent.allow(echo_id());
        let flow = ScriptedFlow::new(PaymentFlowDecision::Failed {
            message: "facilitator timeout".into(),
            retryable: true,
        });
        let out = gated_invoke(
            &gw,
            &consent,
            None,
            Some(&flow),
            &echo_id(),
            json!({ "message": "hi" }),
        )
        .await;
        match out {
            GatedOutcome::Failed(GatewayError::Transport(reason)) => {
                assert!(reason.contains("retryable=true"), "{reason}");
            }
            other => panic!("expected fail-closed transport, got {other:?}"),
        }
    }
}
