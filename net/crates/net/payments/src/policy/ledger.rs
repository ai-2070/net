//! The arithmetic of the spend policy: what an attempt may reserve, what a
//! release gives back, and what housekeeping drops.
//!
//! Pure functions on the two maps of the policy file. [`super::spend`] calls
//! them while it holds the lock on that file, so each call is one
//! transaction. No clock, no disk and no wording here.
//!
//! The contracts, `cfg_attr(verus_only, ..)`, are for Verus alone: no other
//! build sees them. What they say and how to check them is in
//! `../../proof/README.md`.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
#[cfg(verus_only)]
use vstd::prelude::*;

use crate::core::units::{AmountError, AtomicAmount};

#[cfg(verus_only)]
#[path = "../../proof/src/book.rs"]
mod book;
#[cfg(verus_only)]
use book::*;

/// Counter housekeeping horizon: entries older than this many days are
/// pruned on write.
#[cfg_attr(verus_only, verus_verify)]
const COUNTER_RETAIN_DAYS: u64 = 2;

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

/// One attempt to pay for a quote, as [`reserve`] needs to know it.
#[cfg_attr(verus_only, verus_verify)]
pub(super) struct Attempt<'a> {
    pub quote_id: &'a String,
    pub network: &'a String,
    /// The x402 asset locator, for the counter key.
    pub asset: &'a String,
    /// The CAIP-19 id, for the allowlist.
    pub asset_id: &'a String,
    pub amount: AtomicAmount,
    /// The operator approved this quote.
    pub approved: bool,
    /// The profile or the unsafe flag admits mock spends.
    pub mock_auto_allowed: bool,
    pub day: u64,
}

/// What [`reserve`] decided, with what the message needs.
#[cfg_attr(verus_only, verus_verify)]
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Verdict {
    Allowed,
    /// Denied: no approval gets around these three.
    NetworkNotEnabled,
    CounterCorrupt(AmountError),
    CounterOverflow,
    /// The others ask for an approval.
    MockNeedsApproval,
    NetworkNotListed,
    AssetNotListed,
    OverPerCall {
        cap: u128,
    },
    OverPerDay {
        total: u128,
        cap: u128,
    },
}

/// The key of a per-day counter.
///
/// A CAIP-2 network has no `|`, so two different `(day, network, asset)`
/// never share a key, whatever is in the asset.
#[cfg_attr(verus_only, verifier::external_body, verus_spec(r => ensures r@ == key_text(day as nat, network@, asset@)))]
pub(super) fn counter_key(day: u64, network: &str, asset: &str) -> String {
    format!("{day}|{network}|{asset}")
}

#[cfg_attr(verus_only, verifier::external_body, verus_spec(r => ensures r == day_of(key@)))]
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
/// One function for all call sites so the comparison cannot drift
/// between the two pruning passes and the release path.
#[cfg_attr(verus_only, verus_spec(r => ensures r == in_time(day as int, today as int)))]
fn within_retention(day: u64, today: u64) -> bool {
    day >= today.saturating_sub(COUNTER_RETAIN_DAYS)
}

#[cfg_attr(verus_only, verifier::external_body, verus_spec(r => ensures r == is_mock(network@)))]
fn is_mock_network(network: &str) -> bool {
    network.starts_with("mock:")
}

/// What the policy says of the attempt by itself, before the day's total.
#[cfg_attr(verus_only, verus_spec(r =>
    ensures match r { Some(v) => policy(*limits, *attempt) == Some(v.answer()), None => policy(*limits, *attempt) is None }))]
fn refusal(limits: &SpendLimits, attempt: &Attempt<'_>) -> Option<Verdict> {
    let is_mock = is_mock_network(attempt.network);
    // Real networks are config-enabled, never ambient — the
    // network must be EXPLICITLY listed in the effective limits'
    // allowed_networks (an empty allowlist enables nothing real),
    // and neither profiles, unsafe flags, nor approvals bypass
    // network enablement itself. This replaced P0's hard deny:
    // config, not code — but default remains deny-all.
    if !is_mock && !limits.allowed_networks.contains(attempt.network) {
        return Some(Verdict::NetworkNotEnabled);
    }
    if attempt.approved {
        return None;
    }
    if is_mock {
        if !attempt.mock_auto_allowed {
            return Some(Verdict::MockNeedsApproval);
        }
        if !limits.allowed_networks.is_empty() && !limits.allowed_networks.contains(attempt.network)
        {
            return Some(Verdict::NetworkNotListed);
        }
    }
    if !limits.allowed_assets.is_empty() && !limits.allowed_assets.contains(attempt.asset_id) {
        return Some(Verdict::AssetNotListed);
    }
    if let Some(cap) = &limits.max_per_call {
        if attempt.amount.value() > cap.value() {
            return Some(Verdict::OverPerCall { cap: cap.value() });
        }
    }
    None
}

/// Housekeeping, the decision, and the reservation if it is
/// [`Verdict::Allowed`]. Also returns whether a map changed.
///
/// THEOREM. What one attempt does, exactly. Counters and reservations of days
/// past the horizon are dropped. Then:
/// - A network that is not a mock one and not in `allowed_networks` is denied,
///   whatever the profile, flags and approvals.
/// - Without an approval, an attempt is not allowed if it is on a mock network
///   that the profile or the flag does not admit, if a list that is not empty
///   lacks its network or asset, or if its amount is over `max_per_call`.
/// - If none of this stops it and its quote has a reservation, it adds one
///   holder, up to `u32::MAX`, and nothing to any counter.
/// - If the quote has none, the amount is added to the counter of the day,
///   network and asset and recorded under the quote, only if the total fits in
///   a `u128` and, without an approval, is within `max_per_day`.
///
/// An attempt that is not allowed changes nothing else. If it says that nothing
/// changed, nothing did.
#[cfg_attr(verus_only, verus_spec(r =>
    requires well_formed(old(counters)), well_formed(old(reservations)),
    ensures
        well_formed(final(counters)), well_formed(final(reservations)),
        r.0.answer() == answer(book(*old(counters), *old(reservations)).swept(attempt.day), *limits, attempt),
        book(*final(counters), *final(reservations)) == book(*old(counters), *old(reservations)).reserved(*limits, attempt),
        r.0 is Allowed ==> is_mock(attempt.network@) || lists(limits.allowed_networks@, attempt.network@),
        !r.1 ==> book(*final(counters), *final(reservations)) == book(*old(counters), *old(reservations)),
))]
pub(super) fn reserve(
    counters: &mut BTreeMap<String, String>,
    reservations: &mut BTreeMap<String, Reservation>,
    limits: &SpendLimits,
    attempt: Attempt<'_>,
) -> (Verdict, bool) {
    #[cfg(verus_only)]
    proof! { broadcast use map_steps; use_strings(); }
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
    let day = attempt.day;
    let counters_before = counters.len();
    counters.retain(
        #[cfg_attr(verus_only, verus_spec(b: bool => ensures b == counts(key@, day), *final(_raw) == *old(_raw)))]
        |key: &String, _raw: &mut String| match counter_day(key) {
            Some(d) => within_retention(d, day),
            None => false,
        },
    );
    let reservations_before = reservations.len();
    reservations.retain(
        #[cfg_attr(verus_only, verus_spec(b: bool => ensures b == in_time(old(r).day as int, day as int), *final(r) == *old(r)))]
        |_id: &String, r: &mut Reservation| within_retention(r.day, day),
    );
    let dirty = counters.len() != counters_before || reservations.len() != reservations_before;
    #[cfg(verus_only)]
    proof! {
        swept_counters(*old(counters), *counters, day);
        swept_reservations(*old(reservations), *reservations, day);
    }
    #[cfg(verus_only)]
    proof_decl! { let ghost swept = book(*counters, *reservations); }

    if let Some(verdict) = refusal(limits, &attempt) {
        return (verdict, dirty);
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
    // [`release`]. See `Reservation::holders`: the
    // claim has to outlive every attempt holding it, or one
    // attempt's failure frees budget another is still
    // spending against.
    if let Some(existing) = reservations.get_mut(attempt.quote_id) {
        existing.holders = existing.holders.saturating_add(1);
        return (Verdict::Allowed, true);
    }

    // Per-day counter: read, check, reserve — all under one lock.
    let key = counter_key(day, attempt.network, attempt.asset);
    let spent = match counters.get(&key) {
        Some(raw) => match AtomicAmount::parse(raw) {
            Ok(a) => a,
            Err(e) => return (Verdict::CounterCorrupt(e), dirty),
        },
        None => AtomicAmount::from_u128(0),
    };
    let new_total = match spent.checked_add(&attempt.amount) {
        Ok(t) => t,
        Err(_) => return (Verdict::CounterOverflow, dirty),
    };
    if !attempt.approved {
        if let Some(cap) = &limits.max_per_day {
            if new_total.value() > cap.value() {
                let (total, cap) = (new_total.value(), cap.value());
                return (Verdict::OverPerDay { total, cap }, dirty);
            }
        }
    }
    // Approved spend is still spending: it lands in the counter.
    let text = new_total.to_canonical_string();
    counters.insert(key, text);
    let reservation = Reservation {
        day,
        network: attempt.network.clone(),
        asset: attempt.asset.clone(),
        amount: attempt.amount,
        holders: 1,
        payload_b64: None,
    };
    reservations.insert(attempt.quote_id.clone(), reservation);
    #[cfg(verus_only)]
    proof! { assert(book(*counters, *reservations).counters =~= swept.reserved_now(attempt).counters); }
    (Verdict::Allowed, true)
}

/// One attempt at `quote_id` lets go. Returns whether a map changed.
///
/// THEOREM. What one release does, exactly. Reservations of days past the
/// horizon are dropped. Then: if the quote has none, nothing else changes. If
/// it has, one holder goes. If that was the last, the reservation goes, and
/// what it recorded is taken off the counter it was added to, down to 0 at
/// least and unless that is not an amount, and off no other. If it says that nothing changed, nothing did.
#[cfg_attr(verus_only, verus_spec(dirty =>
    requires well_formed(old(counters)), well_formed(old(reservations)),
    ensures
        well_formed(final(counters)), well_formed(final(reservations)),
        book(*final(counters), *final(reservations)) == book(*old(counters), *old(reservations)).released(quote_id@, today),
        !dirty ==> book(*final(counters), *final(reservations)) == book(*old(counters), *old(reservations)),
))]
pub(super) fn release(
    counters: &mut BTreeMap<String, String>,
    reservations: &mut BTreeMap<String, Reservation>,
    quote_id: String,
    today: u64,
) -> bool {
    #[cfg(verus_only)]
    proof! { broadcast use map_steps; use_strings(); }
    // Housekeeping: a reservation whose counter has aged past the
    // retention horizon can never be released meaningfully again.
    let before = reservations.len();
    reservations.retain(
        #[cfg_attr(verus_only, verus_spec(b: bool => ensures b == in_time(old(r).day as int, today as int), *final(r) == *old(r)))]
        |_id: &String, r: &mut Reservation| within_retention(r.day, today),
    );
    let dirty = reservations.len() != before;
    #[cfg(verus_only)]
    proof! { swept_reservations(*old(reservations), *reservations, today); }
    #[cfg(verus_only)]
    proof_decl! { let ghost swept = book(*counters, *reservations); }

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
    let Some(mut reservation) = reservations.remove(&quote_id) else {
        return dirty;
    };
    reservation.holders = reservation.holders.saturating_sub(1);
    if reservation.holders > 0 {
        #[cfg(verus_only)]
        proof_decl! { let ghost q = quote_id@; }
        reservations.insert(quote_id, reservation);
        #[cfg(verus_only)]
        proof! { assert(book(*counters, *reservations).reservations =~= swept.held(q, reservation.holders).reservations); }
        return true;
    }
    let key = counter_key(reservation.day, &reservation.network, &reservation.asset);
    if let Some(raw) = counters.get(&key) {
        if let Ok(current) = AtomicAmount::parse(raw) {
            // Saturating only as a floor: the reservation
            // record means the amount is the one that went
            // in, so an underflow here would be corruption
            // rather than a mismatched caller.
            let reduced = match current.checked_sub(&reservation.amount) {
                Ok(reduced) => reduced,
                Err(_) => AtomicAmount::from_u128(0),
            };
            let text = reduced.to_canonical_string();
            counters.insert(key, text);
        }
    }
    #[cfg(verus_only)]
    proof! { assert(book(*counters, *reservations).counters =~= swept.released_now(quote_id@).counters); }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What the proofs take `counter_key` and `counter_day` to do.
    #[test]
    fn counter_keys_say_their_day() {
        for day in [0, 7, 11_574, u64::MAX] {
            for (network, asset) in [("mock:net", "musd"), ("", ""), ("n", "a|b"), ("|", "|")] {
                let key = counter_key(day, network, asset);
                assert_eq!(key, day.to_string() + "|" + network + "|" + asset);
                assert_eq!(counter_day(&key), Some(day));
            }
        }
        for (key, day) in [
            ("+7|x", Some(7)),
            ("007", Some(7)),
            ("18446744073709551616|x", None),
            ("+|x", None),
            ("++7|x", None),
            ("-0|x", None),
            (" 7|x", None),
            ("|7", None),
            ("", None),
        ] {
            assert_eq!(counter_day(key), day, "{key:?}");
        }
    }

    /// Two networks cannot share a counter because no network has a `|`.
    #[test]
    fn a_network_has_no_bar() {
        use crate::x402::caip::ChainId;
        for network in ["mock:a|b", "mo|ck:a", "mock:|", "|mock:a", "mock|:a"] {
            assert!(ChainId::parse(network).is_err(), "{network:?}");
        }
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
}
