//! When a call proof is acceptable, and until when the replay guard has to
//! remember one that was used.
//!
//! The two belong together: a used proof must stay remembered for as long as
//! any allowed skew accepts it.

use crate::org::cert::OrgError;
use crate::org::proof::MAX_ORG_PROOF_TTL_SECS;
use crate::org::MAX_TOKEN_CLOCK_SKEW_SECS;

#[cfg(verus_only)]
use vstd::prelude::*;

// `proofs/replay-guard` states these two values for itself.
const _: () = assert!(MAX_ORG_PROOF_TTL_SECS == 30 && MAX_TOKEN_CLOCK_SKEW_SECS == 300);

// Contracts for Verus alone, as in `replay.rs`.
#[cfg(verus_only)]
include!("../../../proofs/replay-guard/src/window.rs");

/// Expiry + TTL-ceiling check with skew, shared by the unary and
/// streaming proofs (§2.3): the proof must not be expired, and its
/// claimed expiry must not exceed `now + MAX_ORG_PROOF_TTL_SECS`.
/// `pub` as the shared pin surface both proofs and the engine name.
#[cfg_attr(verus_only, verus_spec(r => ensures r is Ok <==> acceptable(proof_expires_at_unix_ns, now_ns, skew_secs)))]
pub fn check_proof_expiry_at(
    proof_expires_at_unix_ns: u64,
    now_ns: u64,
    skew_secs: u64,
) -> Result<(), OrgError> {
    if skew_secs > MAX_TOKEN_CLOCK_SKEW_SECS {
        return Err(OrgError::ClockSkewTooLarge);
    }
    let skew_ns = skew_secs.saturating_mul(1_000_000_000);
    if now_ns >= proof_expires_at_unix_ns.saturating_add(skew_ns) {
        return Err(OrgError::Expired);
    }
    let ceiling_ns = now_ns
        .saturating_add(MAX_ORG_PROOF_TTL_SECS.saturating_mul(1_000_000_000))
        .saturating_add(skew_ns);
    if proof_expires_at_unix_ns > ceiling_ns {
        return Err(OrgError::TtlTooLong);
    }
    Ok(())
}

/// Until when, on the monotonic clock, the replay guard keeps a proof that
/// expires at `expires_ns` and was used at the paired sample `now_unix_ns`
/// and `now_mono_ms`: its expiry plus [`MAX_TOKEN_CLOCK_SKEW_SECS`], the hard
/// ceiling and not the skew the provider allows.
#[cfg_attr(verus_only, verus_spec(until => ensures until == retained(expires_ns, now_unix_ns, now_mono_ms)))]
pub(crate) fn retain_until_ms(expires_ns: u64, now_unix_ns: u64, now_mono_ms: u64) -> u64 {
    let skew_ns = MAX_TOKEN_CLOCK_SKEW_SECS.saturating_mul(1_000_000_000);
    let retain_until_wall_ns = expires_ns.saturating_add(skew_ns);
    // `ClockSample::monotonic_deadline_for`, as the pair of integers
    // this port passes instead of an `Instant`: project the wall
    // retention horizon onto the monotonic sample, clamped at the
    // sample itself (an already-past horizon retains nothing).
    //
    // The projection rounds UP and one tick PAST the horizon: the
    // guard retains while `expires_at > now` (strictly) on a MILLIS
    // grid, so a floored projection can tie `expires_at == now` inside
    // the horizon's final sub-millisecond — the used entry would be
    // instantly reusable while `check_proof_expiry_at` still accepts
    // the same proof. Retention must STRICTLY dominate every
    // acceptance window ("widening skew must never re-open an
    // already-used proof"): core's ns-precision `Instant` projection
    // gets that strictness for free, the ms port must round for it.
    if retain_until_wall_ns <= now_unix_ns {
        now_mono_ms
    } else {
        let remaining_ms = (retain_until_wall_ns - now_unix_ns).div_ceil(1_000_000);
        now_mono_ms.saturating_add(remaining_ms).saturating_add(1)
    }
}
