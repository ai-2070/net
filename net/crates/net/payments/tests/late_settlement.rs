//! A payment that settled is not lost when its answer comes late.
//!
//! An attempt settles, and the facilitator's answer comes after the in-flight
//! TTL. Meanwhile the caller presents the same payload again: that attempt takes
//! the claim over and is told that the payment is already settled. The record
//! has to survive that, for the first attempt to complete it.

use std::sync::Arc;

use net::adapter::net::identity::EntityKeypair;
use net_payments::core::registry::default_mock_registry;
use net_payments::core::verification::{VerificationTier, VerifierRef};
use net_payments::engine::{AdmitAll, PaymentDecision, PaymentEngine};
use net_payments::facilitator::mock::MockFacilitator;
use net_payments::facilitator::{Facilitator, FacilitatorError, SettleOutcome, VerifyOutcome};
use net_payments::x402::payload::PaymentPayload;
use net_payments::x402::requirements::PaymentRequirements;
use net_payments::x402::X402Carry;

const MINUTE: u64 = 60_000_000_000;
const NOW: u64 = 100 * 24 * 60 * MINUTE;

fn requirements(amount: &str) -> X402Carry<PaymentRequirements> {
    X402Carry::author(&PaymentRequirements {
        scheme: "mock".into(),
        network: "mock:net".into(),
        amount: amount.into(),
        asset: "musd".into(),
        pay_to: "addr".into(),
        max_timeout_seconds: 60,
        extra: None,
    })
    .expect("author")
}

/// The mock facilitator, whose first `settle` pays at once and answers late.
struct SlowFirstAnswer {
    inner: MockFacilitator,
    first: std::sync::atomic::AtomicBool,
    settled: tokio::sync::Notify,
    answer: tokio::sync::Notify,
}

#[async_trait::async_trait]
impl Facilitator for SlowFirstAnswer {
    fn reference(&self) -> VerifierRef {
        self.inner.reference()
    }
    async fn verify(
        &self,
        p: &X402Carry<PaymentPayload>,
        r: &X402Carry<PaymentRequirements>,
    ) -> Result<VerifyOutcome, FacilitatorError> {
        self.inner.verify(p, r).await
    }
    async fn settle(
        &self,
        p: &X402Carry<PaymentPayload>,
        r: &X402Carry<PaymentRequirements>,
    ) -> Result<SettleOutcome, FacilitatorError> {
        let first = self.first.swap(false, std::sync::atomic::Ordering::SeqCst);
        let outcome = self.inner.settle(p, r).await;
        if first {
            self.settled.notify_one();
            self.answer.notified().await;
        }
        outcome
    }
}

#[tokio::test]
async fn a_takeover_by_the_same_payload_does_not_lose_a_payment_that_settled() {
    let provider = Arc::new(EntityKeypair::generate());
    let dir = tempfile::tempdir().expect("tempdir");
    let facilitator = Arc::new(SlowFirstAnswer {
        inner: MockFacilitator::new(),
        first: true.into(),
        settled: tokio::sync::Notify::new(),
        answer: tokio::sync::Notify::new(),
    });
    let engine = Arc::new(
        PaymentEngine::new(
            provider.clone(),
            facilitator.clone(),
            Arc::new(AdmitAll),
            default_mock_registry(provider.entity_id().clone()),
            dir.path().join("engine.json"),
        )
        .expect("engine"),
    );
    let quote = engine
        .issue_quote(
            EntityKeypair::generate().entity_id().clone(),
            "p/t",
            requirements("2500"),
            None,
            NOW,
            60 * MINUTE,
        )
        .expect("quote");
    let payload = X402Carry::author(&PaymentPayload {
        x402_version: 2,
        resource: None,
        accepted: quote.requirements.view().clone(),
        payload: serde_json::json!({ "mock_authorization": "payer" }),
        extensions: None,
    })
    .expect("payload");
    let first = tokio::spawn({
        let (engine, quote, payload) = (engine.clone(), quote.clone(), payload.clone());
        async move {
            engine
                .accept_payment(&quote, &payload, VerificationTier::Observed, NOW + 1)
                .await
        }
    });
    facilitator.settled.notified().await;
    let second = engine
        .accept_payment(
            &quote,
            &payload,
            VerificationTier::Observed,
            NOW + 6 * MINUTE,
        )
        .await
        .expect("engine");
    let record = engine.status(&quote.quote_id).await.expect("status");
    facilitator.answer.notify_one();
    let first = first.await.expect("join");
    assert!(record.is_some(), "the record is gone after {second:?}");
    assert!(
        matches!(first, Ok(PaymentDecision::Served { .. })),
        "the payment settled, and the provider answered {first:?}"
    );
}
