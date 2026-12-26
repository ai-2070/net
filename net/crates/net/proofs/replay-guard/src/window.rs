// When a proof is acceptable and how long a used one is remembered, in the terms of `window.rs`,
// which includes this file.
verus! {
pub open spec fn nanos(secs: int) -> int { secs * 1_000_000_000 }
/// Sums stop at the largest `u64`.
pub open spec fn at_most_max(x: int) -> int { if x > u64::MAX { u64::MAX as int } else { x } }

/// A proof that expires at `expires_ns` passes the expiry check at `now_ns`.
pub open spec fn acceptable(expires_ns: u64, now_ns: u64, skew_secs: u64) -> bool {
    &&& skew_secs <= 300
    &&& now_ns < at_most_max(expires_ns + nanos(skew_secs as int))
    &&& expires_ns <= at_most_max(now_ns + nanos(30 + skew_secs))
}
/// Until when it is remembered: 300 s past its expiry, rounded up to a millisecond, and one more.
pub open spec fn retained(expires_ns: u64, now_ns: u64, mono_ms: u64) -> int {
    let end = at_most_max(expires_ns + nanos(300));
    if end <= now_ns { mono_ms as int } else { at_most_max(mono_ms + (end - now_ns + 999_999) / 1_000_000 + 1) }
}

/// THEOREM. A proof that was accepted at one moment, and that any skew the check allows accepts at another,
/// is still remembered at the other. A moment is a wall time in nanoseconds and a monotonic time in
/// milliseconds; between the two, the monotonic clock must not have gone further than the wall clock, but
/// for the last millisecond, and it must not be at the largest `u64`.
pub proof fn remembered_while_acceptable(expires_ns: u64, wall0: u64, mono0: u64, skew0: u64, wall: u64, mono: u64, skew: u64)
    requires acceptable(expires_ns, wall0, skew0), acceptable(expires_ns, wall, skew),
        (mono - mono0) * 1_000_000 < wall - wall0 + 1_000_000, mono < u64::MAX,
    ensures mono < retained(expires_ns, wall0, mono0)
{}
/// THEOREM. The same when both times are of one clock, the second in milliseconds: then what the theorem
/// above asks of the clocks is so.
pub proof fn one_clock_will_do(expires_ns: u64, wall0: u64, skew0: u64, wall: u64, skew: u64)
    requires acceptable(expires_ns, wall0, skew0), acceptable(expires_ns, wall, skew),
    ensures wall / 1_000_000 < retained(expires_ns, wall0, wall0 / 1_000_000)
{ remembered_while_acceptable(expires_ns, wall0, wall0 / 1_000_000, skew0, wall, wall / 1_000_000, skew); }
}
