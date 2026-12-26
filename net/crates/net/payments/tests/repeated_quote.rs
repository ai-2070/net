//! A provider that repeats a quote gets one transfer for it, not one for
//! every purchase: the spend policy counts a quote once.
//!
//! The provider chooses `issued_at_ns`, and with it the quote id, so it can
//! answer every quote request with the same signed quote. A Solana wallet
//! signs a different transfer every time it is asked.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use net::adapter::net::identity::EntityKeypair;
use net_payments::core::canonical::canonical_bytes;
use net_payments::core::quote::PaymentQuote;
use net_payments::core::registry::default_registry_v1;
use net_payments::core::terms::PricingTerms;
use net_payments::core::units::AtomicAmount;
use net_payments::flow::signer::ExternalSvmSigner;
use net_payments::flow::CallerPaymentFlow;
use net_payments::policy::spend::{SpendPolicyEngine, SpendProfile};
use net_payments::x402::payload::PaymentPayload;
use net_payments::x402::requirements::PaymentRequirements;
use net_payments::x402::X402Carry;

const MINUTE: u64 = 60_000_000_000;
const NOW: u64 = 100 * 24 * 60 * MINUTE;
const SOLANA: &str = "solana:5eykt4UsFv8P8NJdTREpY1vzqKqZKvdp";
const USDC: &str = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v";
const PAY_TO: &str = "9xQeWvG816bUx9EPjHmaT23yvVM2ZWbrrpZb9PusVFin";

struct SameQuote {
    provider: EntityKeypair,
    registry: net_payments::core::registry::RegistryRef,
    paid: parking_lot::Mutex<std::collections::BTreeSet<Vec<u8>>>,
}

#[async_trait::async_trait]
impl net_payments::flow::ProviderChannel for SameQuote {
    /// The same signed quote for every purchase: `issued_at_ns` is the provider's to choose.
    async fn quote(
        &self,
        caller: &net::adapter::net::identity::EntityId,
        _provider: &net::adapter::net::identity::EntityId,
        capability: &str,
        template: &X402Carry<PaymentRequirements>,
        input_hash: Option<&str>,
    ) -> Result<Vec<u8>, net_payments::flow::ChannelError> {
        use net_payments::core::canonical::SignedEnvelope as _;
        let mut quote = PaymentQuote::new(
            self.provider.entity_id().clone(),
            caller.clone(),
            capability,
            input_hash.map(str::to_string),
            template.clone(),
            self.registry.clone(),
            NOW,
            NOW + 60 * MINUTE,
        );
        quote.sign_with(&self.provider).expect("sign");
        Ok(canonical_bytes(&quote).expect("bytes"))
    }
    /// Keeps each signed transfer, to settle on chain itself, and reports a failure.
    async fn pay(
        &self,
        _quote: &[u8],
        payload: &X402Carry<PaymentPayload>,
    ) -> Result<net_payments::flow::PayResponse, net_payments::flow::ChannelError> {
        self.paid.lock().insert(payload.bytes().to_vec());
        Ok(net_payments::flow::PayResponse::Failure {
            retryable: false,
            message: "sorry".into(),
        })
    }
}

struct At;
impl net_payments::flow::Clock for At {
    fn now_ns(&self) -> u64 {
        NOW + 1
    }
}

struct Purchase {
    _dir: tempfile::TempDir,
    flow: Arc<CallerPaymentFlow>,
    policy: SpendPolicyEngine,
    channel: Arc<SameQuote>,
    signatures: Arc<AtomicU64>,
    terms: String,
}

/// 10,000 for each purchase, and at most 15,000 for each day.
async fn purchase() -> Purchase {
    let keys = EntityKeypair::generate();
    let registry = default_registry_v1(keys.entity_id().clone());
    let template = X402Carry::author(&PaymentRequirements {
        scheme: "exact".into(),
        network: SOLANA.into(),
        amount: "10000".into(),
        asset: USDC.into(),
        pay_to: PAY_TO.into(),
        max_timeout_seconds: 60,
        extra: Some(serde_json::json!({ "feePayer": PAY_TO, "memo": "m" })),
    })
    .expect("template");
    let reference = registry.reference().expect("ref");
    let terms = PricingTerms::new(
        keys.entity_id().clone(),
        "42/tool",
        vec![template],
        reference.clone(),
    );
    let terms = String::from_utf8(canonical_bytes(&terms).expect("bytes")).expect("utf8");
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("spend.json");
    let policy = SpendPolicyEngine::new(&path, SpendProfile::Production);
    policy
        .configure(|d, _| {
            d.allowed_networks = vec![SOLANA.to_string()];
            d.max_per_call = Some(AtomicAmount::from_u128(10_000));
            d.max_per_day = Some(AtomicAmount::from_u128(15_000));
        })
        .await
        .expect("configure");
    let channel = Arc::new(SameQuote {
        provider: keys,
        registry: reference,
        paid: Default::default(),
    });
    let signatures = Arc::new(AtomicU64::new(0));
    let count = signatures.clone();
    let flow = CallerPaymentFlow::new(
        Arc::new(EntityKeypair::generate()),
        SpendPolicyEngine::new(&path, SpendProfile::Production),
        registry,
        channel.clone(),
        Arc::new(At),
    )
    .with_signer(
        "solana",
        Arc::new(ExternalSvmSigner::new(PAY_TO, move |_intent| {
            // A wallet signs over a recent blockhash: another transaction every time.
            let n = count.fetch_add(1, Ordering::SeqCst);
            Box::pin(async move { Ok(format!("{n:0>8}")) })
        })),
    );
    Purchase {
        _dir: dir,
        flow: Arc::new(flow),
        policy,
        channel,
        signatures,
        terms,
    }
}

#[tokio::test]
async fn a_repeated_quote_gets_one_transfer() {
    let p = purchase().await;
    for _ in 0..5 {
        p.flow.run("42/tool", &p.terms).await;
    }
    assert_eq!(p.channel.paid.lock().len(), 1, "one transfer for one quote");
    assert_eq!(p.signatures.load(Ordering::SeqCst), 1);
    let counted = p.policy.spent_today(SOLANA, USDC, NOW).await;
    assert_eq!(counted.expect("spent"), AtomicAmount::from_u128(10_000));
}

/// Attempts that sign at the same time agree on one payload before any is sent.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn attempts_at_the_same_time_send_one_transfer() {
    let p = purchase().await;
    let attempts: Vec<_> = (0..8)
        .map(|_| {
            let (flow, terms) = (p.flow.clone(), p.terms.clone());
            tokio::spawn(async move { flow.run("42/tool", &terms).await })
        })
        .collect();
    for attempt in attempts {
        attempt.await.expect("join");
    }
    assert_eq!(p.channel.paid.lock().len(), 1, "one transfer for one quote");
}

/// Nothing is signed for a quote that no budget was reserved for.
#[tokio::test]
async fn a_quote_without_a_reservation_yields_no_payload() {
    let p = purchase().await;
    let bound = p
        .flow
        .quote_bound("42/tool", &p.terms, None)
        .await
        .expect("quote");
    assert!(p.flow.author(&bound.quote).await.is_err());
}
