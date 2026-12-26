//! What a failure limiter is for: one statement, which the leaf's and the core's both satisfy.
//! Nothing here is about code, and nothing is assumed.
use vstd::prelude::*;
verus! {
broadcast use {vstd::map::group_map_lemmas, vstd::set::group_set_lemmas};
pub ghost struct Bucket { pub tokens: int, pub filled: int, pub seen: int }
/// `sec` is one second in the unit of the limiter's clock.
pub ghost struct Limits { pub burst: int, pub rate: int, pub peers: int, pub sec: int }
pub type Table = Map<u64, Bucket>;
pub ghost enum Ask { May { peer: u64 }, Failed { peer: u64 } }

pub open spec fn whole_secs(b: Bucket, l: Limits, now: int) -> int { if now > b.filled { (now - b.filled) / l.sec } else { 0 } }
pub open spec fn refilled(b: Bucket, l: Limits, now: int) -> Bucket {
    let secs = whole_secs(b, l, now);
    if secs == 0 { b } else { Bucket { tokens: if b.tokens + secs * l.rate < l.burst { b.tokens + secs * l.rate } else { l.burst }, filled: now, ..b } }
}
/// May `peer` try?
pub open spec fn asked(b: Table, a: Table, l: Limits, peer: u64, now: int, allowed: bool) -> bool {
    if b.contains_key(peer) {
        let r = refilled(b[peer], l, now);
        a =~= b.insert(peer, Bucket { seen: now, ..r }) && allowed == (r.tokens > 0)
    } else { a == b && allowed }
}
/// An attempt of `peer` failed. A peer that is new when the table is full takes the place of one that
/// was not seen after any other.
pub open spec fn failed(b: Table, a: Table, l: Limits, peer: u64, now: int) -> bool {
    let full = Bucket { tokens: l.burst, filled: now, seen: now };
    let had = if b.contains_key(peer) { b[peer] } else { full };
    let r = refilled(had, l, now);
    let next = Bucket { tokens: if r.tokens > 0 { r.tokens - 1 } else { 0 }, seen: now, ..r };
    if b.contains_key(peer) || b.dom().len() < l.peers { a =~= b.insert(peer, next) }
    else { exists|gone: u64| #[trigger] b.contains_key(gone) && (forall|q: u64| #[trigger] b.contains_key(q) ==> b[gone].seen <= b[q].seen) && a =~= b.remove(gone).insert(peer, next) }
}
pub open spec fn took(b: Table, a: Table, l: Limits, ask: Ask, now: int, allowed: bool) -> bool {
    match ask { Ask::May { peer } => asked(b, a, l, peer, now, allowed), Ask::Failed { peer } => failed(b, a, l, peer, now) }
}
/// `tables[i]` is the limiter's state before call `i`; it starts empty.
pub open spec fn trace(tables: Seq<Table>, asks: Seq<Ask>, times: Seq<int>, says: Seq<bool>, l: Limits) -> bool {
    &&& l.burst > 0 && l.rate > 0 && l.peers > 0 && l.sec > 0
    &&& tables.len() == asks.len() + 1 && times.len() == asks.len() && says.len() == asks.len()
    &&& tables[0] == Table::empty()
    &&& forall|i: int| 0 <= i < asks.len() ==> took(tables[i], tables[i + 1], l, #[trigger] asks[i], times[i], says[i])
}
/// The last of the first `n` calls about `p` was a question, answered with yes.
pub open spec fn waved_on(asks: Seq<Ask>, says: Seq<bool>, p: u64, n: int) -> bool decreases n {
    if n <= 0 { false } else { match asks[n - 1] {
        Ask::May { peer } if peer == p => says[n - 1],
        Ask::Failed { peer } if peer == p => false,
        _ => waved_on(asks, says, p, n - 1),
    } }
}
/// How many of the first `n` calls are a failure of `p` right after it was let try: the expensive ones.
pub open spec fn let_through(asks: Seq<Ask>, says: Seq<bool>, p: u64, n: int) -> int decreases n {
    if n <= 0 { 0 } else { let_through(asks, says, p, n - 1) + if asks[n - 1] == (Ask::Failed { peer: p }) && waved_on(asks, says, p, n - 1) { 1int } else { 0 } }
}
/// Once `p` is tracked it stays so.
pub open spec fn kept(tables: Seq<Table>, p: u64) -> bool {
    forall|i: int| 0 <= i < tables.len() - 1 && (#[trigger] tables[i]).contains_key(p) ==> tables[i + 1].contains_key(p)
}

proof fn refill_bound(b: Bucket, l: Limits, now: int)
    requires l.burst > 0, l.rate > 0, l.sec > 0, 0 <= b.tokens <= l.burst
    ensures ({ let r = refilled(b, l, now); &&& b.tokens <= r.tokens <= l.burst &&& r.tokens * l.sec <= b.tokens * l.sec + l.rate * (r.filled - b.filled)
        &&& r.filled >= b.filled &&& r.filled == b.filled || r.filled == now })
{
    let secs = whole_secs(b, l, now);
    if now > b.filled {
        vstd::arithmetic::div_mod::lemma_fundamental_div_mod(now - b.filled, l.sec);
        vstd::arithmetic::div_mod::lemma_div_pos_is_pos(now - b.filled, l.sec);
        assert(secs * l.sec <= now - b.filled) by (nonlinear_arith) requires now - b.filled == l.sec * secs + (now - b.filled) % l.sec, (now - b.filled) % l.sec >= 0;
        assert(secs * l.rate * l.sec <= l.rate * (now - b.filled)) by (nonlinear_arith) requires secs * l.sec <= now - b.filled, l.rate > 0;
        assert(secs * l.rate >= 0) by (nonlinear_arith) requires secs >= 0, l.rate > 0;
        assert((b.tokens + secs * l.rate) * l.sec == b.tokens * l.sec + secs * l.rate * l.sec) by (nonlinear_arith);
        if b.tokens + secs * l.rate >= l.burst { assert(l.burst * l.sec <= (b.tokens + secs * l.rate) * l.sec) by (nonlinear_arith) requires l.burst <= b.tokens + secs * l.rate, l.sec > 0; }
    }
    assert(l.rate * (b.filled - b.filled) == 0) by (nonlinear_arith);
}

proof fn budget(tables: Seq<Table>, asks: Seq<Ask>, times: Seq<int>, says: Seq<bool>, l: Limits, p: u64, t0: int, t1: int, n: int)
    requires trace(tables, asks, times, says, l), kept(tables, p), 0 <= n <= asks.len(), forall|i: int| 0 <= i < asks.len() ==> t0 <= #[trigger] times[i] <= t1,
    ensures ({
        let (b, k) = (tables[n][p], let_through(asks, says, p, n));
        if tables[n].contains_key(p) {
            &&& 0 <= b.tokens <= l.burst && t0 <= b.filled <= t1
            &&& (k + b.tokens) * l.sec <= l.burst * l.sec + l.rate * (b.filled - t0)
            &&& waved_on(asks, says, p, n) ==> b.tokens > 0
        } else { k == 0 }
    })
    decreases n
{
    if n > 0 {
        let m = n - 1;
        budget(tables, asks, times, says, l, p, t0, t1, m);
        assert(took(tables[m], tables[m + 1], l, asks[m], times[m], says[m]));
        assert(t0 <= times[m] <= t1);
        let (b, k) = (tables[m][p], let_through(asks, says, p, m));
        let mine = asks[m] == (Ask::Failed { peer: p }) || asks[m] == (Ask::May { peer: p });
        if tables[m].contains_key(p) {
            assert(tables[m + 1].contains_key(p));
            if mine {
                let r = refilled(b, l, times[m]);
                refill_bound(b, l, times[m]);
                assert((k + r.tokens) * l.sec <= l.burst * l.sec + l.rate * (r.filled - t0)) by (nonlinear_arith)
                    requires (k + b.tokens) * l.sec <= l.burst * l.sec + l.rate * (b.filled - t0), r.tokens * l.sec <= b.tokens * l.sec + l.rate * (r.filled - b.filled);
                if r.tokens == 0 { assert(b.tokens == 0); }
                let k2 = let_through(asks, says, p, n);
                let t2 = tables[n][p].tokens;
                assert(k2 + t2 <= k + r.tokens);
                assert((k2 + t2) * l.sec <= (k + r.tokens) * l.sec) by (nonlinear_arith) requires k2 + t2 <= k + r.tokens, l.sec > 0;
            } else {
                assert(tables[n][p] == b);
            }
        } else if asks[m] == (Ask::Failed { peer: p }) {
            let full = Bucket { tokens: l.burst, filled: times[m], seen: times[m] };
            refill_bound(full, l, times[m]);
            assert(whole_secs(full, l, times[m]) == 0);
            let k2 = let_through(asks, says, p, n);
            assert(tables[n][p].tokens == l.burst - 1);
            assert((k2 + l.burst - 1) * l.sec <= l.burst * l.sec) by (nonlinear_arith) requires k2 <= 1, l.sec > 0;
            assert(l.rate * (times[m] - t0) >= 0) by (nonlinear_arith) requires l.rate > 0, times[m] >= t0;
        } else {
            assert(!tables[n].contains_key(p));
        }
    }
}

/// THEOREM. Take any calls to a limiter that starts empty, at any times between `t0` and `t1`, in any
/// order. As long as peer `p` is not dropped once it is tracked, the number of its attempts that were let
/// through and failed is at most the burst, plus the rate times the seconds from `t0` to `t1`.
pub proof fn failures_are_bounded(tables: Seq<Table>, asks: Seq<Ask>, times: Seq<int>, says: Seq<bool>, l: Limits, p: u64, t0: int, t1: int)
    requires trace(tables, asks, times, says, l), kept(tables, p), t0 <= t1, forall|i: int| 0 <= i < asks.len() ==> t0 <= #[trigger] times[i] <= t1,
    ensures let_through(asks, says, p, asks.len() as int) * l.sec <= l.burst * l.sec + l.rate * (t1 - t0)
{
    let n = asks.len() as int;
    budget(tables, asks, times, says, l, p, t0, t1, n);
    let k = let_through(asks, says, p, n);
    if tables[n].contains_key(p) {
        let b = tables[n][p];
        assert(k * l.sec <= l.burst * l.sec + l.rate * (t1 - t0)) by (nonlinear_arith)
            requires (k + b.tokens) * l.sec <= l.burst * l.sec + l.rate * (b.filled - t0), b.tokens >= 0, l.sec > 0, l.rate > 0, b.filled <= t1;
    } else {
        assert(l.burst * l.sec + l.rate * (t1 - t0) >= 0) by (nonlinear_arith) requires l.burst > 0, l.sec > 0, l.rate > 0, t1 >= t0;
    }
}

/// THEOREM. The limiter never tracks more peers than it was told to.
pub proof fn memory_is_bounded(tables: Seq<Table>, asks: Seq<Ask>, times: Seq<int>, says: Seq<bool>, l: Limits, n: int)
    requires trace(tables, asks, times, says, l), 0 <= n <= asks.len()
    ensures tables[n].dom().len() <= l.peers
    decreases n
{
    if n > 0 {
        memory_is_bounded(tables, asks, times, says, l, n - 1);
        assert(took(tables[n - 1], tables[n], l, asks[n - 1], times[n - 1], says[n - 1]));
    }
}

/// THEOREM. No peer is dropped as long as no more peers fail than the limiter may track.
pub proof fn few_peers_are_kept(tables: Seq<Table>, asks: Seq<Ask>, times: Seq<int>, says: Seq<bool>, l: Limits, failing: Set<u64>, p: u64)
    requires trace(tables, asks, times, says, l), failing.len() <= l.peers,
        forall|i: int| 0 <= i < asks.len() ==> (#[trigger] asks[i] matches Ask::Failed { peer } ==> failing.contains(peer)),
    ensures kept(tables, p)
{
    assert forall|i: int| 0 <= i < tables.len() - 1 && (#[trigger] tables[i]).contains_key(p) implies tables[i + 1].contains_key(p) by {
        only_failing(tables, asks, times, says, l, failing, i);
        assert(took(tables[i], tables[i + 1], l, asks[i], times[i], says[i]));
        if let Ask::Failed { peer } = asks[i] {
            if !tables[i].contains_key(peer) {
                assert(tables[i].dom().subset_of(failing.remove(peer)));
                vstd::set_lib::lemma_len_subset(tables[i].dom(), failing.remove(peer));
            }
        }
    }
}
proof fn only_failing(tables: Seq<Table>, asks: Seq<Ask>, times: Seq<int>, says: Seq<bool>, l: Limits, failing: Set<u64>, n: int)
    requires trace(tables, asks, times, says, l), 0 <= n <= asks.len(),
        forall|i: int| 0 <= i < asks.len() ==> (#[trigger] asks[i] matches Ask::Failed { peer } ==> failing.contains(peer)),
    ensures tables[n].dom().subset_of(failing)
    decreases n
{
    if n > 0 {
        only_failing(tables, asks, times, says, l, failing, n - 1);
        assert(took(tables[n - 1], tables[n], l, asks[n - 1], times[n - 1], says[n - 1]));
    }
}
}
