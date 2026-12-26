//! The caller-side spend policy engine (Workstream 3).
//!
//! One policy engine, one implementation: the caller's node applies this
//! before anything leaves. The model never decides payment policy — it
//! requests invocation; this engine enforces; approval prompts render in
//! agent UX and the decision lives in the shared locked store.
//!
//! Defaults are doctrine:
//! - **Real networks are config-enabled, never ambient** (the P1
//!   replacement of P0's hard deny): a real network spends only when
//!   explicitly listed in the effective `allowed_networks` — an empty
//!   allowlist enables nothing real, and neither profiles, unsafe
//!   flags, nor approvals bypass network enablement. Default: deny.
//! - **Mock auto-allows only under a dev/test profile or an explicit
//!   unsafe flag** — demos must not train the policy path wrong. In
//!   production profile, every mock spend needs an approval.
//! - Displaying a price never implies authorization to spend it.
//!
//! Auto-allow means: profile admits the network, the allowlists admit the
//! `(network, asset)`, the amount clears `max_per_call`, and the per-day
//! counter clears `max_per_day`. The counter update is a **lock-held
//! read-modify-write** on the shared store — v1-honest: coarse and
//! correct beats clever and racy; two processes hammering the cap can
//! never overspend.
//!
//! Approval mirrors the consent surface verb split: the engine (model-
//! reachable) writes only a *pending* record when it returns the
//! structured `requires_payment_approval`; [`SpendPolicyEngine::approve`]
//! is the operator-only verb, invoked through the SDK consent API by
//! Hermes/OpenClaw-rendered prompts.

use std::collections::BTreeMap;
use std::path::PathBuf;

use serde::{Deserialize, Serialize};

use super::store::{load_json, mutate_json, mutate_json_if_changed, StoreError};
use crate::core::quote::PaymentQuote;
use crate::core::registry::AssetRegistry;
use crate::core::units::AtomicAmount;

const NS_PER_DAY: u64 = 86_400_000_000_000;
/// Counter housekeeping horizon: entries older than this many days are
/// pruned on write.
const COUNTER_RETAIN_DAYS: u64 = 2;

/// Errors from the spend engine (store I/O / malformed state).
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SpendError {
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error("spend state malformed: {0}")]
    Malformed(String),
}

/// Per-scope spend limits. All amounts are atomic units of a specific
/// allowed asset; cross-asset budgets are out of scope for P0 (one mock
/// asset exists).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct SpendLimits {
    /// Require approval for any single call above this.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_per_call: Option<AtomicAmount>,
    /// Require approval once the per-day total would exceed this.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_per_day: Option<AtomicAmount>,
    /// CAIP-2 networks spending is allowed on. For the mock network an
    /// empty list defers to the profile gate; a **real** network spends
    /// only when explicitly listed here — network enablement has no
    /// approval path around it.
    #[serde(default)]
    pub allowed_networks: Vec<String>,
    /// CAIP-19 asset ids spending is allowed in. Empty defers to the
    /// profile gate for mock assets, same as networks.
    #[serde(default)]
    pub allowed_assets: Vec<String>,
}

/// Runtime posture. There is deliberately no ambient detection — the
/// embedding application states its profile explicitly, and the default
/// everywhere is [`SpendProfile::Production`] (fail-closed).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SpendProfile {
    /// Fail-closed: mock spends require approval, real networks deny.
    #[default]
    Production,
    /// Development/test: the mock network auto-allows under limits.
    DevTest,
}

/// Error from [`SpendProfile::parse`] — an unrecognized profile string.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnknownSpendProfile(pub String);

impl std::fmt::Display for UnknownSpendProfile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "unknown payment profile {:?} (expected \"production\" or \"dev_test\")",
            self.0
        )
    }
}

impl std::error::Error for UnknownSpendProfile {}

impl SpendProfile {
    /// Parse the profile string the language bindings accept. Canonical
    /// spellings are `"production"` and `"dev_test"`; `"dev-test"` / `"devtest"`
    /// are accepted aliases. Any other value is a caller error — there is
    /// deliberately **no silent fallback**, so a typo can never quietly widen
    /// the posture to `DevTest` nor quietly narrow an intended `DevTest` to
    /// `Production`.
    ///
    /// The single source of truth for every binding's `payment_profile` /
    /// `paymentProfile` kwarg, so the vocabulary cannot drift per language.
    pub fn parse(s: &str) -> Result<Self, UnknownSpendProfile> {
        match s {
            "production" => Ok(Self::Production),
            "dev_test" | "dev-test" | "devtest" => Ok(Self::DevTest),
            other => Err(UnknownSpendProfile(other.to_string())),
        }
    }
}

impl std::str::FromStr for SpendProfile {
    type Err = UnknownSpendProfile;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s)
    }
}

/// The structured caller-side gate outcome, mirroring the consent shape.
/// The gateway surfaces `RequiresPaymentApproval` as
/// `{status: "requires_payment_approval", quote, policy_reason,
/// approve_hint}` — same contract as `requires_approval`, resolved
/// through the SDK consent API.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SpendDecision {
    /// Policy admits the spend silently (and the per-day counter has
    /// already reserved it).
    Allowed,
    /// Policy wants a human: the quote, why, and how to approve. A
    /// pending approval record now exists in the shared store.
    RequiresPaymentApproval {
        quote_id: String,
        policy_reason: String,
        approve_hint: String,
    },
    /// Policy denies outright — no approval path (real networks in P0).
    Denied { policy_reason: String },
}

/// Approval lifecycle in the shared store. The engine writes `Pending`;
/// only the operator verb writes `Approved` — the model must not approve
/// its own future spending.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ApprovalState {
    Pending,
    Approved,
}

/// What the store says about one quote's approval, **including its
/// absence** — the third observable an operator decision produces.
///
/// [`ApprovalState`] cannot express "rejected": the operator verb
/// removes the record, so a caller parked on an approval has to be able
/// to tell "still waiting" from "the human said no". A purchase that
/// reads `Gone` has proof no money moved on that quote.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApprovalOutcome {
    /// Approved and still held — the purchase it authorizes may proceed.
    Approved,
    /// Recorded and waiting for a human.
    Pending,
    /// No record: rejected by the operator, cleared, or already
    /// consumed by the payment it authorized.
    Gone,
}

/// One held quote awaiting (or granted) approval. The record carries the
/// quote's canonical bytes so a retry after approval redeems **the same
/// provider-signed quote** the human saw — approval of quote X never
/// authorizes some later quote Y.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApprovalRecord {
    pub state: ApprovalState,
    /// Capability the quote binds (display form), for redemption lookup.
    #[serde(default)]
    pub capability: String,
    /// The quote envelope's canonical bytes, base64.
    ///
    /// This is the authority for **what** the approval authorizes: the
    /// provider signed it, an edited policy file cannot lie about it,
    /// and it carries the quote's input binding — which
    /// [`SpendPolicyEngine::approved_quote_for_input`] reads from here
    /// rather than from a field beside it.
    ///
    /// That binding is deliberately **not** denormalized alongside.
    /// `Option<String>` beside the envelope cannot distinguish "this
    /// quote binds no input" from "written by a build that did not
    /// record the binding": both are `None` after `#[serde(default)]`.
    /// So on upgrade an input-bound approval would read as unbound,
    /// miss the exact-match lookup, and re-park the human to approve a
    /// purchase they already authorized — the operator's decision
    /// silently discarded while the record proving it sat on disk. The
    /// envelope always knows, and records written before this lookup
    /// existed carry it too.
    #[serde(default)]
    pub quote_b64: String,
    /// Set while one payment attempt is redeeming this approval (engine
    /// time, ns), by [`SpendPolicyEngine::claim_approved_quote`].
    ///
    /// BUG_AUDIT_2026_11_14 PAY-07: the HTTP door looked the approval up,
    /// reserved, and cleared it in three separate transactions, so two
    /// concurrent fetches could both read the same approved quote. The
    /// second reservation then counted as a retry of the first (holders + 1,
    /// no new spend), and each fetch authored its own payment, so one
    /// approval paid twice wherever the authorizations differ (an opaque
    /// wallet-signed transaction). A claimed approval is skipped by every
    /// other claim until it is cleared (redeemed), released (the attempt did
    /// not reserve), or [`APPROVAL_CLAIM_TTL_NS`] old (the attempt died).
    /// `None` on every record written before the field existed; an older
    /// build ignores it.
    #[serde(default)]
    pub redeeming_since_ns: Option<u64>,
}

/// How long an approval claim holds without being cleared or released
/// before another attempt may take it over (PAY-07).
///
/// A claim spans only local work: the HTTP door claims, runs
/// `check_and_reserve` (one store transaction), then clears the approval
/// (reserved) or releases it (not reserved), all before the paid HTTP round
/// trip. The TTL is therefore far longer than a live claim ever needs, so a
/// slow but live attempt is never overtaken (a takeover would let two
/// attempts reserve the same quote and each author a payment). The cost is
/// on the crash path only: an attempt that dies between claim and clear
/// leaves the approval unusable for up to this long, after which a later
/// fetch redeems it.
pub const APPROVAL_CLAIM_TTL_NS: u64 = 300_000_000_000;

/// One outstanding reservation, keyed by the quote that took it.
///
/// The per-day counters are aggregate — `{day}|{network}|{asset}` — so on
/// their own they record *how much* was reserved and nothing about *by
/// whom*. Release then had to be told the amount and the day again, and
/// had no way to tell a first release from a second: two releases for one
/// quote subtracted twice, and an over-large release saturated the whole
/// day's counter to zero, erasing every other reservation for that pair.
///
/// This record is the ownership the counter lacks. Release looks up the
/// exact reservation, decrements what it actually reserved, and removes
/// it — so a second release finds nothing and is a no-op, and the
/// caller's clock stops being part of the correctness argument.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Reservation {
    /// The day bucket the reservation landed in, so release finds the
    /// same counter regardless of when it runs.
    pub day: u64,
    pub network: String,
    /// The x402 asset locator, as it appears in the counter key.
    pub asset: String,
    /// Atomic units reserved.
    pub amount: AtomicAmount,
    /// How many attempts currently hold this reservation.
    ///
    /// A reservation is an **in-flight claim**, not merely a record that
    /// one was taken once. Two attempts at the same quote — a retry
    /// racing the original, two flows sharing the policy file — both see
    /// the reservation and are both allowed, because the budget for that
    /// quote is already committed. Releasing on the first failure would
    /// then hand back budget the other attempt is still spending
    /// against, and remove the record that makes it a retry at all: the
    /// next attempt reserves afresh and `max_per_day` has been reopened
    /// by an attempt that failed.
    ///
    /// So the count rises on each attempt and falls on each release, and
    /// only the last release returns the amount to the counter. A
    /// process that dies mid-attempt leaks a claim, which holds budget —
    /// the fail-closed direction.
    ///
    /// Defaulted to 1 for stores written before this field existed: one
    /// recorded reservation, one holder.
    #[serde(default = "one_holder")]
    pub holders: u32,
    /// The payload signed for this quote (base64), once there is one, for a
    /// scheme whose wallet signs a different transfer every time it is asked.
    ///
    /// The budget is committed once per quote, so at most one transfer may
    /// be signed per quote: every later attempt re-presents this one. The
    /// provider chooses which quote it answers with, so without the record
    /// it could repeat one quote and collect a new transfer for every
    /// purchase, each of them a "retry" that costs the day's budget nothing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub payload_b64: Option<String>,
}

fn one_holder() -> u32 {
    1
}

fn decode_payload(b64: &str) -> Result<Vec<u8>, SpendError> {
    use base64::Engine as _;
    base64::engine::general_purpose::STANDARD
        .decode(b64)
        .map_err(|e| SpendError::Malformed(format!("signed payload on file: {e}")))
}

impl Reservation {
    fn counter_key(&self) -> String {
        format!("{}|{}|{}", self.day, self.network, self.asset)
    }
}

/// On-disk shape. Struct wrapper (not a bare map) for schema headroom,
/// per the store convention.
#[derive(Debug, Default, Serialize, Deserialize)]
pub struct SpendPolicyFile {
    /// Baseline limits for every capability without an override.
    #[serde(default)]
    pub defaults: SpendLimits,
    /// Per-capability overrides (keyed by `provider/capability` display
    /// form). An override replaces the defaults wholesale — merged-field
    /// semantics invite "which file said 500?" debugging.
    #[serde(default)]
    pub per_capability: BTreeMap<String, SpendLimits>,
    /// Per-day spend counters: `"{day}|{network}|{asset}"` → atomic total.
    #[serde(default)]
    counters: BTreeMap<String, String>,
    /// Approval records keyed by quote id.
    #[serde(default)]
    approvals: BTreeMap<String, ApprovalRecord>,
    /// Outstanding reservations, keyed by quote id — the ownership the
    /// aggregate counters cannot express. Additive: a store written by an
    /// older build simply has none, and its releases stay best-effort.
    #[serde(default)]
    reservations: BTreeMap<String, Reservation>,
}

/// The caller-side spend gate over one shared policy file.
pub struct SpendPolicyEngine {
    path: PathBuf,
    profile: SpendProfile,
    unsafe_mock_auto_allow: bool,
}

impl SpendPolicyEngine {
    pub fn new(path: impl Into<PathBuf>, profile: SpendProfile) -> Self {
        Self {
            path: path.into(),
            profile,
            unsafe_mock_auto_allow: false,
        }
    }

    /// The explicit unsafe flag: auto-allow mock spends even in a
    /// production profile. For demos that cannot run a dev profile; the
    /// name is the warning.
    pub fn with_unsafe_mock_auto_allow(mut self, unsafe_flag: bool) -> Self {
        self.unsafe_mock_auto_allow = unsafe_flag;
        self
    }

    /// Edit policy config (defaults / per-capability overrides) under the
    /// lock. Counters and approvals are engine-managed and not exposed to
    /// the closure.
    pub async fn configure<F>(&self, f: F) -> Result<(), SpendError>
    where
        F: FnOnce(&mut SpendLimits, &mut BTreeMap<String, SpendLimits>),
    {
        mutate_json::<SpendPolicyFile, _, _>(&self.path, |s| {
            f(&mut s.defaults, &mut s.per_capability)
        })
        .await?;
        Ok(())
    }

    /// The caller-side gate: decide, and **reserve** the amount in the
    /// per-day counter when allowed — check and reservation are one
    /// lock-held transaction, which is what makes concurrent callers
    /// unable to overspend.
    pub async fn check_and_reserve(
        &self,
        quote: &PaymentQuote,
        registry: &AssetRegistry,
        now_ns: u64,
    ) -> Result<SpendDecision, SpendError> {
        let requirements = quote.requirements.view();
        let network = requirements.network.clone();
        let amount = AtomicAmount::parse(&requirements.amount)
            .map_err(|e| SpendError::Malformed(e.to_string()))?;
        // Resolve the CAIP-19 identity through the registry the quote was
        // issued under; unregistered assets never reach policy.
        let asset_caip = match registry.check_requirements(requirements) {
            Ok(entry) => entry.id.as_str().to_string(),
            Err(e) => {
                return Ok(SpendDecision::Denied {
                    policy_reason: e.to_string(),
                });
            }
        };
        let is_mock = network.starts_with("mock:");
        let profile_admits_mock =
            matches!(self.profile, SpendProfile::DevTest) || self.unsafe_mock_auto_allow;

        let quote_id = quote.quote_id.clone();
        let capability = quote.capability.clone();
        let day = now_ns / NS_PER_DAY;
        let requirements_asset = requirements.asset.clone();
        let counter_key = format!("{day}|{network}|{requirements_asset}");
        // The quote's canonical bytes are held with a pending approval so a
        // post-approval retry redeems this exact provider-signed quote. They
        // are computed lazily inside `require` (below) — see the note there.
        // A canonicalization failure has no error channel out of the store
        // closure, so it parks here and is re-raised after the transaction.
        let mut canonical_failure: Option<String> = None;

        let approve_hint =
            format!("approve quote {quote_id} via the payments consent API (operator surface)");

        // Conditional-save: only persist when this transaction actually
        // changed durable state. Three independent sources of change, tracked
        // explicitly so a "clean" denial that skips the write can never drop a
        // real mutation:
        //   * housekeeping pruned an expired counter (the trap: a nominal
        //     denial is still dirty if retention removed anything);
        //   * `require` inserted a NEW pending approval (an identical
        //     already-pending record is a no-op → clean);
        //   * a reservation landed in the day counter (always dirty).
        let decision = mutate_json_if_changed::<SpendPolicyFile, _, _>(&self.path, |s| {
            // Housekeeping: drop counters beyond the retention horizon,
            // and the reservations that pointed at them.
            //
            // Reservations are only removed by an explicit release, and a
            // *successful* payment never releases — it has nothing to give
            // back. So without this the map would grow with lifetime
            // payment volume, on a file every payment parses and rewrites
            // under a lock. Once a reservation's counter has aged out it
            // can no longer be released meaningfully, so it is dead.
            //
            // `retain` only ever removes, so a shrink means we pruned.
            let counters_before = s.counters.len();
            s.counters
                .retain(|k, _| counter_day(k).is_some_and(|d| within_retention(d, day)));
            let reservations_before = s.reservations.len();
            s.reservations.retain(|_, r| within_retention(r.day, day));
            let mut dirty =
                s.counters.len() != counters_before || s.reservations.len() != reservations_before;

            let approved = s
                .approvals
                .get(&quote_id)
                .is_some_and(|r| r.state == ApprovalState::Approved);
            let limits = s
                .per_capability
                .get(&capability)
                .unwrap_or(&s.defaults)
                .clone();

            // The model-reachable side writes a pending approval — but only
            // when one is not already recorded. Sets `*dirty` iff it inserts.
            //
            // The quote is canonicalized HERE rather than before the
            // transaction: a full `to_value` + recursive canonical write +
            // base64 over the whole envelope is needed only to hold the exact
            // provider-signed quote beside a NEW pending approval. On the
            // allowed path — and on an already-pending observation, which is
            // the common case under a duplicate storm — it was pure waste.
            //
            // The tradeoff, stated because it is the one direction this is a
            // regression: that work now happens INSIDE the cross-process
            // advisory lock, whereas before it ran ahead of it. Every other
            // mutator of this store waits behind a 1ms-doubling poll loop
            // (see `payments-spend-contention.md`), so the first-approval
            // path lengthens a critical section it used to stay out of. It
            // is taken deliberately: an approval-required decision is
            // operator-gated and rare, one quote's canonical bytes are
            // small, and the paths that are actually hot — allowed, and
            // already-pending — now do none of this work at all. Moving it
            // back out would mean a speculative pre-check to guess whether
            // an approval is coming, which costs a second read on every
            // call to save a rare one.
            //
            // `canonical_bytes` can only fail on a float-bearing or
            // non-object envelope, unreachable for a `PaymentQuote`, but the
            // failure is surfaced rather than swallowed: no approval is
            // recorded (an approval holding no quote bytes is one a
            // post-approval retry cannot redeem), the reason is parked in
            // `failure`, and the caller re-raises it as `SpendError::Malformed`
            // once the transaction ends. Nothing is reserved on that path.
            let require = |s: &mut SpendPolicyFile,
                           dirty: &mut bool,
                           failure: &mut Option<String>,
                           policy_reason: String| {
                if !s.approvals.contains_key(&quote_id) {
                    match crate::core::canonical::canonical_bytes(quote) {
                        Ok(bytes) => {
                            use base64::Engine as _;
                            s.approvals.insert(
                                quote_id.clone(),
                                ApprovalRecord {
                                    state: ApprovalState::Pending,
                                    capability: capability.clone(),
                                    quote_b64: base64::engine::general_purpose::STANDARD
                                        .encode(bytes),
                                    redeeming_since_ns: None,
                                },
                            );
                            *dirty = true;
                        }
                        Err(e) => *failure = Some(e.to_string()),
                    }
                }
                SpendDecision::RequiresPaymentApproval {
                    quote_id: quote_id.clone(),
                    policy_reason,
                    approve_hint: approve_hint.clone(),
                }
            };

            let decision: SpendDecision = 'decision: {
                // Real networks are config-enabled, never ambient — the
                // network must be EXPLICITLY listed in the effective limits'
                // allowed_networks (an empty allowlist enables nothing real),
                // and neither profiles, unsafe flags, nor approvals bypass
                // network enablement itself. This replaced P0's hard deny:
                // config, not code — but default remains deny-all.
                if !is_mock && !limits.allowed_networks.contains(&network) {
                    break 'decision SpendDecision::Denied {
                        policy_reason: format!(
                            "real network `{network}` is not enabled for `{capability}` — add it \
                             to allowed_networks (plus a signer + facilitator config) to enable; \
                             the default is deny"
                        ),
                    };
                }

                if !approved {
                    if is_mock {
                        if !profile_admits_mock {
                            break 'decision require(
                                s,
                                &mut dirty,
                                &mut canonical_failure,
                                "mock-network auto-allow requires a dev/test profile or the \
                                 explicit unsafe flag; production profile requires approval per \
                                 spend"
                                    .to_string(),
                            );
                        }
                        if !limits.allowed_networks.is_empty()
                            && !limits.allowed_networks.contains(&network)
                        {
                            break 'decision require(
                                s,
                                &mut dirty,
                                &mut canonical_failure,
                                format!("network `{network}` is not in allowed_networks"),
                            );
                        }
                    }
                    if !limits.allowed_assets.is_empty()
                        && !limits.allowed_assets.contains(&asset_caip)
                    {
                        break 'decision require(
                            s,
                            &mut dirty,
                            &mut canonical_failure,
                            format!("asset `{asset_caip}` is not in allowed_assets"),
                        );
                    }
                    if let Some(cap) = &limits.max_per_call {
                        if amount > *cap {
                            break 'decision require(
                                s,
                                &mut dirty,
                                &mut canonical_failure,
                                format!(
                                    "amount {amount} exceeds max_per_call {cap} for `{capability}`"
                                ),
                            );
                        }
                    }
                }

                // Ownership first: a reservation already on file for this
                // quote means this is a retry, not a second spend.
                //
                // This has to come BEFORE the per-day cap. Checking it
                // after would re-evaluate `max_per_day` against a total
                // that already includes this very reservation, so a retry
                // of the payment that happened to reach the cap would be
                // told it needs approval — for spending it had already
                // been allowed. The record is what lets us tell a retry
                // from a second spend, so it gets consulted first.
                //
                // The holder count rises here and falls in
                // `release_reservation`. See `Reservation::holders`: the
                // claim has to outlive every attempt holding it, or one
                // attempt's failure frees budget another is still
                // spending against.
                if let Some(existing) = s.reservations.get_mut(&quote_id) {
                    existing.holders = existing.holders.saturating_add(1);
                    dirty = true;
                    break 'decision SpendDecision::Allowed;
                }

                // Per-day counter: read, check, reserve — all under this lock.
                let spent = match s.counters.get(&counter_key) {
                    Some(raw) => match AtomicAmount::parse(raw) {
                        Ok(a) => a,
                        Err(e) => {
                            break 'decision SpendDecision::Denied {
                                policy_reason: format!("spend counter corrupt: {e}"),
                            }
                        }
                    },
                    None => AtomicAmount::from_u128(0),
                };
                let new_total = match spent.checked_add(&amount) {
                    Ok(t) => t,
                    Err(_) => {
                        break 'decision SpendDecision::Denied {
                            policy_reason: "per-day counter overflow".to_string(),
                        }
                    }
                };
                if !approved {
                    if let Some(cap) = &limits.max_per_day {
                        if new_total > *cap {
                            break 'decision require(
                                s,
                                &mut dirty,
                                &mut canonical_failure,
                                format!(
                                    "spending {amount} would take today's `{}` total on \
                                     `{network}` to {new_total}, over max_per_day {cap}",
                                    counter_key.split('|').nth(2).unwrap_or("?")
                                ),
                            );
                        }
                    }
                }
                // Approved spend is still spending: it lands in the counter.
                s.counters
                    .insert(counter_key.clone(), new_total.to_canonical_string());
                s.reservations.insert(
                    quote_id.clone(),
                    Reservation {
                        day,
                        network: network.clone(),
                        asset: requirements_asset.clone(),
                        amount: amount.clone(),
                        holders: 1,
                        payload_b64: None,
                    },
                );
                dirty = true;
                SpendDecision::Allowed
            };
            (decision, dirty)
        })
        .await?;
        // Re-raise a parked canonicalization failure: `require` declined to
        // record an approval it could not attach the quote bytes to, so the
        // caller must see the error rather than a `RequiresPaymentApproval`
        // pointing at a hold that was never taken.
        if let Some(reason) = canonical_failure {
            return Err(SpendError::Malformed(reason));
        }
        Ok(decision)
    }

    /// Release the reservation this quote took, after a terminal failure
    /// where value verifiably did not move (provider rejected pre-settle,
    /// facilitator refused).
    ///
    /// **Owner-checked and refcounted.** The release drops one holder of
    /// this quote's claim (see [`Reservation::holders`]). When the last
    /// one goes it decrements exactly what [`Self::check_and_reserve`]
    /// recorded for *this quote*, from the counter it actually landed in,
    /// and forgets the record. While another attempt still holds the
    /// claim, nothing is returned — otherwise a failing retry hands back
    /// budget the attempt beside it is still spending against, and
    /// deletes the record that made it a retry. A release with no claim
    /// on file finds nothing and does nothing.
    ///
    /// That is a change from the previous behaviour, and the reason is
    /// worth stating: release used to subtract a caller-supplied amount
    /// from a counter derived from the caller's *current* clock, with no
    /// record of what had been reserved. Two releases subtracted twice,
    /// and because the underflow saturated to zero, one over-large
    /// release wiped the entire day's counter for that
    /// `(network, asset)` — freeing budget for every unrelated
    /// reservation in the same bucket and reopening `max_per_day` as a
    /// loss bound.
    ///
    /// `now_ns` no longer selects the counter — the reservation record
    /// carries its own day — and is used only to retire records whose
    /// counters have already aged out.
    pub async fn release_reservation(
        &self,
        quote: &PaymentQuote,
        now_ns: u64,
    ) -> Result<(), SpendError> {
        let quote_id = quote.quote_id.clone();
        let today = now_ns / NS_PER_DAY;
        mutate_json_if_changed::<SpendPolicyFile, _, _>(&self.path, move |s| {
            // Housekeeping: a reservation whose counter has aged past the
            // retention horizon can never be released meaningfully again.
            let before = s.reservations.len();
            s.reservations.retain(|_, r| within_retention(r.day, today));
            let mut dirty = s.reservations.len() != before;

            // One holder drops. Only when the last one does is the amount
            // returned to the counter and the record forgotten — while
            // another attempt still holds the claim, this quote's budget
            // stays committed and the record stays, so that attempt keeps
            // reading as a retry rather than a fresh spend.
            //
            // Taken out and put back rather than borrowed and then
            // removed: the removal is what lets the counter decrement
            // read the record by value, and doing it up front means
            // there is no "it must still be there" step in between.
            if let Some(mut reservation) = s.reservations.remove(&quote_id) {
                dirty = true;
                reservation.holders = reservation.holders.saturating_sub(1);
                if reservation.holders > 0 {
                    s.reservations.insert(quote_id.clone(), reservation);
                } else {
                    let key = reservation.counter_key();
                    if let Some(raw) = s.counters.get(&key) {
                        if let Ok(current) = AtomicAmount::parse(raw) {
                            // Saturating only as a floor: the reservation
                            // record means the amount is the one that went
                            // in, so an underflow here would be corruption
                            // rather than a mismatched caller.
                            let reduced = current
                                .checked_sub(&reservation.amount)
                                .unwrap_or_else(|_| AtomicAmount::from_u128(0));
                            s.counters.insert(key, reduced.to_canonical_string());
                        }
                    }
                }
            }
            ((), dirty)
        })
        .await?;
        Ok(())
    }

    /// The payload already signed for `quote_id`, if any. See
    /// [`Reservation::payload_b64`].
    pub(crate) async fn signed_payload(
        &self,
        quote_id: &str,
    ) -> Result<Option<Vec<u8>>, SpendError> {
        self.reservation(quote_id)
            .await?
            .and_then(|r| r.payload_b64)
            .map(|b64| decode_payload(&b64))
            .transpose()
    }

    /// Put the payload just signed for `quote_id` on file, **before** it is
    /// sent anywhere, and return the one to send: `payload`, or the one that
    /// another attempt put there first, in which case `payload` has to be
    /// dropped. Refused without a reservation: nothing would count it.
    pub(crate) async fn record_signed_payload(
        &self,
        quote_id: &str,
        payload: &[u8],
    ) -> Result<Vec<u8>, SpendError> {
        use base64::Engine as _;
        let b64 = base64::engine::general_purpose::STANDARD.encode(payload);
        let on_file = mutate_json_if_changed::<SpendPolicyFile, _, _>(&self.path, |s| {
            match s.reservations.get_mut(quote_id) {
                None => (None, false),
                Some(reservation) => {
                    let first = reservation.payload_b64.is_none();
                    let on_file = reservation.payload_b64.get_or_insert(b64);
                    (Some(on_file.clone()), first)
                }
            }
        })
        .await?;
        match on_file {
            Some(b64) => decode_payload(&b64),
            None => Err(SpendError::Malformed(
                "no spend reservation for this quote: reserve before signing".to_string(),
            )),
        }
    }

    /// The reservation currently on file for `quote_id`, if any.
    /// Diagnostics and tests.
    pub async fn reservation(&self, quote_id: &str) -> Result<Option<Reservation>, SpendError> {
        let state: SpendPolicyFile = load_json(&self.path).await?;
        Ok(state.reservations.get(quote_id).cloned())
    }

    /// Operator-only verb: approve a specific quote. Resolves through the
    /// SDK consent API (Hermes/OpenClaw render the prompt); the shared
    /// store holds the decision. Returns whether state changed.
    ///
    /// **Approves an existing held quote only.** An unknown `quote_id` is
    /// a no-op returning `false`, never a new record: the engine writes
    /// the pending record (with the exact provider-signed quote bytes
    /// attached) when it decides an approval is needed, so an id with no
    /// record is one nothing ever asked about.
    ///
    /// Minting one here would create a record with an empty `capability`
    /// and empty `quote_b64` that [`Self::check_and_reserve`] still reads
    /// as approved — bypassing `max_per_call`, `max_per_day`, and
    /// `allowed_assets` for whatever quote later carried that id, while
    /// [`Self::approved_quote`] skipped it (no bytes to redeem). Reaching
    /// that state requires a later quote to be issued with exactly that
    /// id, and quote ids are content-derived — so it is a quote-id
    /// collision, not something an attacker steers. This is API
    /// integrity rather than a live attack path; "approve" simply should
    /// not be able to invent the thing it approves.
    pub async fn approve(&self, quote_id: &str) -> Result<bool, SpendError> {
        let quote_id = quote_id.to_string();
        let changed = mutate_json_if_changed::<SpendPolicyFile, _, _>(&self.path, move |s| {
            let Some(record) = s.approvals.get_mut(&quote_id) else {
                return (false, false);
            };
            let changed = record.state != ApprovalState::Approved;
            record.state = ApprovalState::Approved;
            (changed, changed)
        })
        .await?;
        Ok(changed)
    }

    /// Operator verb: reject/remove an approval record.
    pub async fn reject(&self, quote_id: &str) -> Result<bool, SpendError> {
        let quote_id = quote_id.to_string();
        let changed = mutate_json::<SpendPolicyFile, _, _>(&self.path, move |s| {
            s.approvals.remove(&quote_id).is_some()
        })
        .await?;
        Ok(changed)
    }

    /// Pending approval requests, for consent UX to render.
    pub async fn pending(&self) -> Result<Vec<String>, SpendError> {
        let state: SpendPolicyFile = load_json(&self.path).await?;
        Ok(state
            .approvals
            .iter()
            .filter(|(_, v)| v.state == ApprovalState::Pending)
            .map(|(k, _)| k.clone())
            .collect())
    }

    /// Where one specific quote's approval stands — including
    /// [`ApprovalOutcome::Gone`], which is how a parked purchase learns
    /// the operator rejected it rather than has not answered yet.
    ///
    /// Keyed by quote id, not capability: an approval is for one exact
    /// purchase, so "is there an approval for this capability" is the
    /// wrong question for a caller resuming a specific attempt.
    pub async fn approval_state(&self, quote_id: &str) -> Result<ApprovalOutcome, SpendError> {
        let state: SpendPolicyFile = load_json(&self.path).await?;
        Ok(match state.approvals.get(quote_id).map(|r| r.state) {
            Some(ApprovalState::Approved) => ApprovalOutcome::Approved,
            Some(ApprovalState::Pending) => ApprovalOutcome::Pending,
            None => ApprovalOutcome::Gone,
        })
    }

    /// *Any* approved-but-unredeemed held quote for `capability`, if
    /// any: `(quote_id, canonical quote bytes)`.
    ///
    /// For a door where one capability has at most one live purchase in
    /// flight and the caller re-checks what it got against its own
    /// demand. A caller that can have **several** concurrent purchases
    /// of one capability must use
    /// [`Self::approved_quote_for_input`] instead: with more than one
    /// hold on file this answers with whichever quote id sorts first,
    /// which is not necessarily the purchase asking.
    pub async fn approved_quote(
        &self,
        capability: &str,
    ) -> Result<Option<(String, Vec<u8>)>, SpendError> {
        self.find_approved(capability, None).await
    }

    /// The approved-but-unredeemed hold for **this exact purchase** —
    /// `capability` *and* the input binding — if any.
    ///
    /// An approval authorizes one purchase, so "is there an approval
    /// for this capability" is the wrong question whenever two of them
    /// can be open at once: the capability-only lookup returns the
    /// first hold by quote id, a caller resuming a different purchase
    /// correctly declines to ride it, and then quotes fresh — leaving
    /// its own granted approval on file, unfound, and asking the human
    /// again for work they already approved.
    ///
    /// `input_hash` is matched exactly, `None` included: a
    /// capability-level hold and a bound one are different purchases.
    pub async fn approved_quote_for_input(
        &self,
        capability: &str,
        input_hash: Option<&str>,
    ) -> Result<Option<(String, Vec<u8>)>, SpendError> {
        self.find_approved(capability, Some(input_hash)).await
    }

    /// Shared scan behind the two lookups above. `required_input` is
    /// `None` to accept any hold for the capability, or `Some(binding)`
    /// to demand that exact binding (itself `Option`, since absence is
    /// a legitimate binding).
    ///
    /// The binding is read out of the held **envelope**, which is the
    /// signed authority for what the human approved, rather than out of
    /// a denormalized field beside it. A field is an index, and an
    /// index has an absent case: a record written before the index
    /// existed would read as an unbound quote and lose the exact match,
    /// discarding a live approval. The envelope has no absent case.
    ///
    /// Only the input-scoped query pays for the decode — the
    /// capability-only one never needs the binding.
    ///
    /// A held envelope that does not verify is skipped, not raised: it
    /// is not redeemable by anyone (the caller re-verifies before
    /// riding it and clears it), so it must neither hide a valid
    /// sibling hold nor fail an unrelated purchase of the same
    /// capability.
    async fn find_approved(
        &self,
        capability: &str,
        required_input: Option<Option<&str>>,
    ) -> Result<Option<(String, Vec<u8>)>, SpendError> {
        use base64::Engine as _;
        let state: SpendPolicyFile = load_json(&self.path).await?;
        for (quote_id, record) in &state.approvals {
            if record.state != ApprovalState::Approved
                || record.capability != capability
                || record.quote_b64.is_empty()
            {
                continue;
            }
            let bytes = base64::engine::general_purpose::STANDARD
                .decode(&record.quote_b64)
                .map_err(|e| SpendError::Malformed(e.to_string()))?;
            if let Some(wanted) = required_input {
                match PaymentQuote::from_json_bytes(&bytes) {
                    Ok(held) if held.input_hash.as_deref() == wanted => {}
                    _ => continue,
                }
            }
            return Ok(Some((quote_id.clone(), bytes)));
        }
        Ok(None)
    }

    /// Claim the approved-but-unredeemed hold for `capability` for ONE
    /// payment attempt, atomically (PAY-07). Returns the same shape as
    /// [`Self::approved_quote`], or `None` when there is no approved hold
    /// that another attempt is not already redeeming.
    ///
    /// The claimed record stays `Approved`, so the reservation that follows
    /// still sees the operator's approval. The attempt then either clears it
    /// ([`Self::clear_approval`], once it has reserved) or gives it back
    /// ([`Self::release_approval_claim`]).
    pub async fn claim_approved_quote(
        &self,
        capability: &str,
        now_ns: u64,
    ) -> Result<Option<(String, Vec<u8>)>, SpendError> {
        use base64::Engine as _;
        let claimable = move |record: &ApprovalRecord, capability: &str| {
            let claim_live = record
                .redeeming_since_ns
                .is_some_and(|since| now_ns.saturating_sub(since) < APPROVAL_CLAIM_TTL_NS);
            record.state == ApprovalState::Approved
                && record.capability == capability
                && !record.quote_b64.is_empty()
                && !claim_live
        };
        // Lock-free pre-check: almost every paid fetch has no approval to
        // redeem, and taking the store's exclusive lock just to learn that
        // would serialize every HTTP 402 payment behind it. A candidate
        // seen here is re-checked under the lock below.
        let snapshot: SpendPolicyFile = load_json(&self.path).await?;
        if !snapshot
            .approvals
            .values()
            .any(|record| claimable(record, capability))
        {
            return Ok(None);
        }
        let capability = capability.to_string();
        let claimed = mutate_json_if_changed::<SpendPolicyFile, _, _>(&self.path, move |s| {
            for (quote_id, record) in s.approvals.iter_mut() {
                if !claimable(record, &capability) {
                    continue;
                }
                record.redeeming_since_ns = Some(now_ns);
                return (Some((quote_id.clone(), record.quote_b64.clone())), true);
            }
            (None, false)
        })
        .await?;
        match claimed {
            Some((quote_id, b64)) => {
                let bytes = base64::engine::general_purpose::STANDARD
                    .decode(&b64)
                    .map_err(|e| SpendError::Malformed(e.to_string()))?;
                Ok(Some((quote_id, bytes)))
            }
            None => Ok(None),
        }
    }

    /// Give back an approval claimed by [`Self::claim_approved_quote`] whose
    /// attempt did not reserve, so a later attempt can redeem it.
    pub async fn release_approval_claim(&self, quote_id: &str) -> Result<(), SpendError> {
        let quote_id = quote_id.to_string();
        mutate_json_if_changed::<SpendPolicyFile, _, _>(&self.path, move |s| {
            match s.approvals.get_mut(&quote_id) {
                Some(record) if record.redeeming_since_ns.is_some() => {
                    record.redeeming_since_ns = None;
                    ((), true)
                }
                _ => ((), false),
            }
        })
        .await?;
        Ok(())
    }

    /// Drop an approval record (redeemed after a successful pay, or a
    /// stale hold for an expired quote).
    pub async fn clear_approval(&self, quote_id: &str) -> Result<(), SpendError> {
        let quote_id = quote_id.to_string();
        mutate_json::<SpendPolicyFile, _, _>(&self.path, move |s| {
            s.approvals.remove(&quote_id);
        })
        .await?;
        Ok(())
    }

    /// Today's reserved total for a `(network, x402 asset)` pair.
    pub async fn spent_today(
        &self,
        network: &str,
        asset: &str,
        now_ns: u64,
    ) -> Result<AtomicAmount, SpendError> {
        let state: SpendPolicyFile = load_json(&self.path).await?;
        let key = format!("{}|{network}|{asset}", now_ns / NS_PER_DAY);
        match state.counters.get(&key) {
            Some(raw) => AtomicAmount::parse(raw).map_err(|e| SpendError::Malformed(e.to_string())),
            None => Ok(AtomicAmount::from_u128(0)),
        }
    }
}

fn counter_day(key: &str) -> Option<u64> {
    key.split('|').next()?.parse().ok()
}

/// Is a record stamped `day` still inside the retention horizon that
/// ends at `today`?
///
/// Subtraction on `today`, never addition on `day`. `day` comes off
/// disk — a counter key, or a persisted reservation — so a corrupt or
/// hostile policy file can put `u64::MAX` there, and `day +
/// COUNTER_RETAIN_DAYS` then panics in debug and wraps in release. The
/// wrap is the worse half: it lands on a small number, the record reads
/// as ancient, and the pruning pass drops live counters along with it.
///
/// A day this can't interpret is retained rather than dropped.
/// Housekeeping's job is to remove what is provably past the horizon;
/// anything else is the audit trail's problem, not the sweeper's.
///
/// One function for all three call sites so the comparison cannot drift
/// between the two pruning passes and the release path.
fn within_retention(day: u64, today: u64) -> bool {
    day >= today.saturating_sub(COUNTER_RETAIN_DAYS)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_limits_are_fail_closed() {
        let d = SpendLimits::default();
        assert!(d.max_per_call.is_none());
        assert!(d.allowed_networks.is_empty());
    }

    #[test]
    fn counter_keys_parse_their_day() {
        assert_eq!(counter_day("11574|mock:net|musd"), Some(11_574));
        assert_eq!(counter_day("garbage"), None);
    }

    /// The retention horizon is a subtraction on today, so a day read
    /// off disk can be anything at all without arithmetic deciding the
    /// outcome.
    #[test]
    fn retention_holds_at_the_edges_of_the_day_range() {
        let today = 11_574;
        // The horizon itself is inclusive; one day past it is not.
        assert!(within_retention(today, today));
        assert!(within_retention(today - COUNTER_RETAIN_DAYS, today));
        assert!(!within_retention(today - COUNTER_RETAIN_DAYS - 1, today));

        // A corrupt or hostile policy file. `day + COUNTER_RETAIN_DAYS`
        // panicked in debug and wrapped in release here — and the wrap
        // was the dangerous half, because it read as ancient and took
        // every live counter with it. Retained instead: housekeeping
        // removes what is provably past the horizon and nothing else.
        assert!(within_retention(u64::MAX, today));
        assert!(within_retention(today + 1, today));

        // Early epoch, where the horizon would underflow.
        assert!(within_retention(0, 0));
        assert!(within_retention(0, COUNTER_RETAIN_DAYS));
        assert!(!within_retention(0, COUNTER_RETAIN_DAYS + 1));
    }

    #[test]
    fn spend_profile_parses_canonical_and_aliases_and_rejects_unknown() {
        assert_eq!(
            SpendProfile::parse("production"),
            Ok(SpendProfile::Production)
        );
        for alias in ["dev_test", "dev-test", "devtest"] {
            assert_eq!(SpendProfile::parse(alias), Ok(SpendProfile::DevTest));
        }
        // No silent fallback: an unknown profile is an error, never Production.
        assert!(SpendProfile::parse("yolo").is_err());
        assert!("prod".parse::<SpendProfile>().is_err());
        // The error names the offending value.
        assert!(SpendProfile::parse("nope")
            .unwrap_err()
            .to_string()
            .contains("nope"));
    }

    /// Two purchases of one capability can both be held and both be
    /// approved. An approval authorizes exactly **one** purchase, so
    /// the lookup has to be keyed by one too.
    ///
    /// Keyed only by capability it cannot be: that query answers with
    /// whichever hold sorts first by quote id, so the purchase that is
    /// not it correctly declines to ride a stranger's approval and then
    /// quotes fresh — abandoning its own granted approval on file and
    /// asking the human a second time for work they already authorized.
    #[tokio::test]
    async fn an_approved_hold_is_found_by_the_purchase_it_authorizes() {
        use crate::facilitator::mock::{MOCK_NETWORK, MOCK_SCHEME};
        use crate::x402::requirements::PaymentRequirements;
        use crate::x402::X402Carry;
        use net::adapter::net::identity::EntityKeypair;

        const NOW: u64 = 1_000_000_000_000_000;
        const CAPABILITY: &str = "prov/tool";
        const PURCHASE_A: &str = "a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1";
        const PURCHASE_B: &str = "b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2";

        let dir = tempfile::tempdir().expect("tempdir");
        // Production holds every mock spend for a human decision, which
        // is the state this is about.
        let engine = SpendPolicyEngine::new(
            dir.path().join("spend-policy.json"),
            SpendProfile::Production,
        );
        let provider = EntityKeypair::generate();
        let registry = crate::core::registry::default_mock_registry(provider.entity_id().clone());
        let caller = EntityKeypair::generate().entity_id().clone();
        let requirements = || {
            X402Carry::author(&PaymentRequirements {
                scheme: MOCK_SCHEME.into(),
                network: MOCK_NETWORK.into(),
                amount: "2500".into(),
                asset: "musd".into(),
                pay_to: "mock-provider-settle-addr".into(),
                max_timeout_seconds: 60,
                extra: None,
            })
            .expect("author requirements")
        };
        let purchase = |input_hash: &str| {
            let mut quote = PaymentQuote::new(
                provider.entity_id().clone(),
                caller.clone(),
                CAPABILITY,
                Some(input_hash.to_string()),
                requirements(),
                registry.reference().expect("registry ref"),
                NOW,
                NOW + 60_000_000_000,
            );
            // Signed, because what the store holds is the
            // provider-signed envelope and the resuming caller verifies
            // it before riding it.
            crate::core::canonical::SignedEnvelope::sign_with(&mut quote, &provider)
                .expect("sign quote");
            quote
        };

        let a = purchase(PURCHASE_A);
        let b = purchase(PURCHASE_B);
        assert_ne!(a.quote_id, b.quote_id, "two purchases, two quotes");
        for quote in [&a, &b] {
            assert!(
                matches!(
                    engine
                        .check_and_reserve(quote, &registry, NOW)
                        .await
                        .expect("reserve"),
                    SpendDecision::RequiresPaymentApproval { .. }
                ),
                "the production profile must hold a mock spend for approval"
            );
            assert!(engine.approve(&quote.quote_id).await.expect("approve"));
        }

        // Each purchase is handed back its own hold — id and envelope.
        // With both approved, a capability-only key can satisfy at most
        // one of these two, whichever way it breaks the tie.
        for quote in [&a, &b] {
            let (id, bytes) = engine
                .approved_quote_for_input(CAPABILITY, quote.input_hash.as_deref())
                .await
                .expect("lookup")
                .expect("this purchase's own approval is on file");
            assert_eq!(id, quote.quote_id);
            assert_eq!(
                PaymentQuote::from_json_bytes(&bytes)
                    .expect("the held envelope verifies")
                    .input_hash
                    .as_deref(),
                quote.input_hash.as_deref(),
                "the bytes handed back must be the ones the human approved",
            );
        }

        // And absence is a binding like any other, not a wildcard: a
        // capability-level purchase must not inherit a bound hold.
        assert!(engine
            .approved_quote_for_input(CAPABILITY, None)
            .await
            .expect("lookup")
            .is_none());
    }

    /// The input binding comes off the provider-signed envelope, not
    /// off a field beside it — because a record persisted before such a
    /// field existed does not have one, and `Option::default()` reads
    /// an input-**bound** approval as unbound. The exact-match lookup
    /// then misses the operator's decision, the caller quotes fresh,
    /// and the human is parked again to approve a purchase they already
    /// approved while the record proving it sits on disk.
    ///
    /// The fixture is written as the **old JSON** rather than as the
    /// struct with a field cleared: the upgrade only exists on the
    /// deserialization path, so a struct-built record cannot show it.
    #[tokio::test]
    async fn an_approval_persisted_before_the_binding_field_existed_still_binds_its_input() {
        use crate::facilitator::mock::{MOCK_NETWORK, MOCK_SCHEME};
        use crate::x402::requirements::PaymentRequirements;
        use crate::x402::X402Carry;
        use base64::Engine as _;
        use net::adapter::net::identity::EntityKeypair;

        const NOW: u64 = 1_000_000_000_000_000;
        const CAPABILITY: &str = "prov/legacy-tool";
        const BOUND: &str = "d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4";
        const OTHER: &str = "e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5";

        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("spend-policy.json");
        let provider = EntityKeypair::generate();
        let registry = crate::core::registry::default_mock_registry(provider.entity_id().clone());
        let mut quote = PaymentQuote::new(
            provider.entity_id().clone(),
            EntityKeypair::generate().entity_id().clone(),
            CAPABILITY,
            Some(BOUND.to_string()),
            X402Carry::author(&PaymentRequirements {
                scheme: MOCK_SCHEME.into(),
                network: MOCK_NETWORK.into(),
                amount: "2500".into(),
                asset: "musd".into(),
                pay_to: "mock-provider-settle-addr".into(),
                max_timeout_seconds: 60,
                extra: None,
            })
            .expect("author requirements"),
            registry.reference().expect("registry ref"),
            NOW,
            NOW + 60_000_000_000,
        );
        crate::core::canonical::SignedEnvelope::sign_with(&mut quote, &provider).expect("sign");
        let bytes = crate::core::canonical::canonical_bytes(&quote).expect("canonical bytes");
        let quote_b64 = base64::engine::general_purpose::STANDARD.encode(&bytes);

        // Exactly what the previous schema wrote: state, capability,
        // quote_b64 — and no binding key at all.
        let legacy = format!(
            r#"{{"approvals":{{"{}":{{"state":"approved","capability":"{}","quote_b64":"{}"}}}}}}"#,
            quote.quote_id, CAPABILITY, quote_b64
        );
        std::fs::write(&path, legacy.as_bytes()).expect("write pre-upgrade store");
        assert!(
            !std::fs::read_to_string(&path)
                .expect("read back")
                .contains("input_hash"),
            "the fixture must be the pre-upgrade shape: no binding field on the record"
        );

        let engine = SpendPolicyEngine::new(path, SpendProfile::Production);

        // The approval the human granted before the upgrade is still
        // this purchase's approval.
        let (id, held) = engine
            .approved_quote_for_input(CAPABILITY, Some(BOUND))
            .await
            .expect("lookup")
            .expect("an approval persisted by the previous schema must still match its own input");
        assert_eq!(id, quote.quote_id);
        assert_eq!(
            held, bytes,
            "the bytes handed back must be the envelope the human approved"
        );

        // ...and it is still exactly one purchase's approval. Absent
        // field must not degrade into a wildcard that lets a different
        // input — or a capability-level quote — ride a bound hold.
        assert!(
            engine
                .approved_quote_for_input(CAPABILITY, Some(OTHER))
                .await
                .expect("lookup")
                .is_none(),
            "a different purchase must not ride this bound approval"
        );
        assert!(
            engine
                .approved_quote_for_input(CAPABILITY, None)
                .await
                .expect("lookup")
                .is_none(),
            "a capability-level purchase must not ride an input-bound approval"
        );
    }
}
