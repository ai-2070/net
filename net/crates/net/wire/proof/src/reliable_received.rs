// What a reliable stream says it has received, and the theorems about it. `reliability/received.rs`
// includes this file, because it is about private fields.
use super::nack::{has_bit, names};
use vstd::std_specs::bits::*;
verus! {
/// The proofs are for sequence numbers below this. The arithmetic goes up to 65 above the next one.
pub open spec fn top() -> u64 { (u64::MAX - 65) as u64 }

/// Each run has a number in it, and there is one between any two runs that is in neither.
pub open spec fn sorted(runs: Seq<(u64, u64)>) -> bool {
    &&& forall|i: int| 0 <= i < runs.len() ==> (#[trigger] runs[i]).0 < runs[i].1
    &&& forall|i: int, j: int| 0 <= i < j < runs.len() ==> (#[trigger] runs[i]).1 < (#[trigger] runs[j]).0
}
/// `n` is in one of these half-open runs.
#[verifier::opaque]
pub open spec fn within(runs: Seq<(u64, u64)>, n: u64) -> bool { exists|i: int| 0 <= i < runs.len() && (#[trigger] runs[i]).0 <= n < runs[i].1 }
/// `n` is next to one of the runs.
#[verifier::opaque]
pub open spec fn next_to(runs: Seq<(u64, u64)>, n: u64) -> bool {
    exists|i: int| 0 <= i < runs.len() && ((#[trigger] runs[i]).1 == n || runs[i].0 == n + 1)
}

impl Received {
    pub closed spec fn head(self) -> u64 { self.next_expected }
    pub closed spec fn runs(self) -> Seq<(u64, u64)> { self.ranges@ }
    pub closed spec fn counted(self) -> int { self.accepted + self.dropped_horizon + self.dropped_capacity }
    pub closed spec fn wf(self) -> bool {
        &&& self.next_expected <= top()
        &&& sorted(self.ranges@) && self.ranges@.len() <= MAX_RANGES
        &&& forall|i: int| 0 <= i < self.ranges@.len() ==> self.next_expected < (#[trigger] self.ranges@[i]).0 && self.ranges@[i].1 <= top()
    }
    /// `n` is recorded as received.
    pub open spec fn has(self, n: u64) -> bool { n < self.head() || within(self.runs(), n) }
    /// There is room to record `n`: it is the next one, or within the horizon, and next to a run if
    /// there are as many runs as there can be.
    pub open spec fn has_room(self, n: u64, horizon: u64) -> bool {
        n == self.head() || n - self.head() <= horizon && (self.runs().len() < 32 || next_to(self.runs(), n))
    }
    /// `n` has not arrived, and a later one has.
    pub open spec fn gap_at(self, n: u64) -> bool { !self.has(n) && self.runs().len() > 0 && n < self.runs().last().1 }
}

/// Bits `lo..lo + width` and no others.
proof fn run_bits(lo: u64, width: u64, i: u64)
    requires 1 <= width < 64, lo + width <= 64, i < 64
    ensures has_bit((((1u64 << width) - 1) as u64) << lo, i) <==> lo <= i < lo + width, (1u64 << width) >= 1
{
    assert((1u64 << width) >= 1) by (bit_vector) requires width < 64;
    assert((sub(1u64 << width, 1) << lo) & (1u64 << i) != 0 <==> lo <= i && i < add(lo, width)) by (bit_vector)
        requires 1 <= width < 64, add(lo, width) <= 64, lo < 64, i < 64;
}
proof fn or_bits(a: u64, b: u64, i: u64) ensures has_bit(a | b, i) <==> has_bit(a, i) || has_bit(b, i)
{ assert((a | b) & (1u64 << i) != 0 <==> a & (1u64 << i) != 0 || b & (1u64 << i) != 0) by (bit_vector); }
proof fn plain_bits(i: u64) requires i < 64 ensures has_bit(u64::MAX, i), !has_bit(0, i)
{ assert(u64::MAX & (1u64 << i) != 0 && 0u64 & (1u64 << i) == 0) by (bit_vector) requires i < 64; }
proof fn masked(sack: u64, mask: u64, i: u64) requires i < 64 ensures has_bit(!sack & mask, i) <==> !has_bit(sack, i) && has_bit(mask, i)
{ assert((!sack & mask) & (1u64 << i) != 0 <==> !(sack & (1u64 << i) != 0) && mask & (1u64 << i) != 0) by (bit_vector) requires i < 64; }
proof fn one_more(runs: Seq<(u64, u64)>, at: int, n: u64)
    requires 0 <= at < runs.len()
    ensures within(runs.take(at + 1), n) <==> within(runs.take(at), n) || runs[at].0 <= n < runs[at].1
{
    reveal(within);
    if within(runs.take(at), n) { let i = choose|i: int| 0 <= i < at && (#[trigger] runs.take(at)[i]).0 <= n < runs.take(at)[i].1; assert(runs.take(at + 1)[i] == runs[i]); }
    if runs[at].0 <= n < runs[at].1 { assert(runs.take(at + 1)[at] == runs[at]); }
    if within(runs.take(at + 1), n) { let i = choose|i: int| 0 <= i < at + 1 && (#[trigger] runs.take(at + 1)[i]).0 <= n < runs.take(at + 1)[i].1; if i < at { assert(runs.take(at)[i] == runs[i]); } }
}
/// From a run that starts at `end` or later on, every run does.
proof fn rest_beyond(runs: Seq<(u64, u64)>, at: int, end: u64)
    requires sorted(runs), 0 <= at < runs.len(), runs[at].0 >= end
    ensures runs.last().1 > end, forall|n: u64| n < end ==> (#[trigger] within(runs, n) <==> within(runs.take(at), n))
{
    reveal(within);
    assert forall|n: u64| n < end implies (#[trigger] within(runs, n) <==> within(runs.take(at), n)) by {
        if within(runs, n) { let i = choose|i: int| 0 <= i < runs.len() && (#[trigger] runs[i]).0 <= n < runs[i].1; assert(i < at) by { if i > at { assert(runs[at].1 < runs[i].0); } } assert(runs.take(at)[i] == runs[i]); }
        if within(runs.take(at), n) { let i = choose|i: int| 0 <= i < at && (#[trigger] runs.take(at)[i]).0 <= n < runs.take(at)[i].1; assert(runs[i] == runs.take(at)[i]); }
    }
    if at < runs.len() - 1 { assert(runs[at].1 < runs.last().0); }
}
/// All bits up to the highest one of `sack`.
spec fn mask_of(sack: u64) -> u64 {
    let high = (63 - u64_leading_zeros(sack)) as u32;
    if high >= 63 { u64::MAX } else { ((1u64 << ((high + 1) as u32)) - 1) as u64 }
}
/// What `missing_bitmap` returns has the right bits, from the bitmap `sack` of what was received.
proof fn shown(rx: Received, sack: u64, beyond: bool)
    requires rx.wf(), rx.ranges@.len() > 0,
        forall|i: u64| i < 64 ==> (#[trigger] has_bit(sack, i) <==> within(rx.ranges@, (rx.next_expected + 1 + i) as u64)),
        beyond ==> rx.ranges@.last().1 > rx.next_expected + 65,
        !beyond ==> rx.ranges@.last().1 <= rx.next_expected + 65,
    ensures
        sack == 0 ==> beyond,
        forall|i: u64| i < 64 ==> has_bit(u64::MAX, i),
        beyond ==> forall|i: u64| i < 64 ==> (!#[trigger] has_bit(sack, i) <==> rx.gap_at((rx.next_expected + 1 + i) as u64)),
        !beyond ==> ({
            let high = (63 - u64_leading_zeros(sack)) as u64;
            let mask = mask_of(sack);
            &&& u64_leading_zeros(sack) <= 63 && (high < 63 ==> (1u64 << (high + 1) as u64) >= 1)
            &&& forall|i: u64| i < 64 ==> (#[trigger] has_bit(!sack & mask, i) <==> rx.gap_at((rx.next_expected + 1 + i) as u64))
        }),
        forall|i: u64| i < 64 && beyond ==> (#[trigger] has_bit(!sack & u64::MAX, i) <==> rx.gap_at((rx.next_expected + 1 + i) as u64)),
        sack == 0 ==> forall|i: u64| i < 64 ==> rx.gap_at((#[trigger] (rx.next_expected + 1 + i)) as u64),
{
    reveal(within);
    let base = (rx.next_expected + 1) as u64;
    let last = rx.ranges@.last();
    assert(last == rx.ranges@[rx.ranges@.len() - 1]);
    assert forall|i: u64| i < 64 implies has_bit(u64::MAX, i) by { plain_bits(i); }
    assert forall|i: u64| i < 64 && beyond implies (#[trigger] has_bit(!sack & u64::MAX, i) <==> rx.gap_at((base + i) as u64)) by { plain_bits(i); masked(sack, u64::MAX, i); }
    if sack == 0 {
        assert forall|i: u64| i < 64 implies !#[trigger] has_bit(sack, i) by { plain_bits(i); }
        if !beyond { assert(within(rx.ranges@, (last.1 - 1) as u64)); assert(has_bit(sack, (last.1 - 1 - base) as u64)); }
        assert forall|i: u64| i < 64 implies rx.gap_at((#[trigger] (rx.next_expected + 1 + i)) as u64) by { assert(!has_bit(sack, i)); }
    }
    if !beyond {
        let top_bit = (last.1 - 1 - base) as u64;
        assert(within(rx.ranges@, (last.1 - 1) as u64));
        assert(has_bit(sack, top_bit));
        axiom_u64_leading_zeros(sack);
        let zeros = u64_leading_zeros(sack);
        assert(sack != 0);
        let high = (63 - zeros) as u64;
        assert((sack >> high) & 1 != 0 ==> sack & (1u64 << high) != 0) by (bit_vector);
        assert(has_bit(sack, high));
        assert forall|i: u64| high < i < 64 implies !#[trigger] has_bit(sack, i) by { assert((sack >> i) & 1 == 0 ==> sack & (1u64 << i) == 0) by (bit_vector); }
        assert forall|i: u64| i < 64 && has_bit(sack, i) implies i <= top_bit by {
            let n = (base + i) as u64;
            let j = choose|j: int| 0 <= j < rx.ranges@.len() && (#[trigger] rx.ranges@[j]).0 <= n < rx.ranges@[j].1;
            if j < rx.ranges@.len() - 1 { assert(rx.ranges@[j].1 < last.0); }
        }
        assert(high == top_bit);
        let mask = mask_of(sack);
        if high < 63 { run_bits(0, (high + 1) as u64, 0); }
        assert forall|i: u64| i < 64 implies (#[trigger] has_bit(!sack & mask, i) <==> rx.gap_at((base + i) as u64)) by {
            masked(sack, mask, i);
            if high >= 63 { plain_bits(i); } else {
                run_bits(0, (high + 1) as u64, i);
                assert(mask << 0u64 == mask) by (bit_vector);
            }
        }
    }
}

proof fn none_up_to(runs: Seq<(u64, u64)>, end: u64)
    requires forall|i: int| 0 <= i < runs.len() ==> (#[trigger] runs[i]).0 > end
    ensures forall|n: u64| n <= end ==> !#[trigger] within(runs, n)
{ reveal(within); }
proof fn without_first(runs: Seq<(u64, u64)>)
    requires sorted(runs), runs.len() > 0
    ensures sorted(runs[1..]), forall|n: u64| #[trigger] within(runs, n) <==> within(runs[1..], n) || runs[0].0 <= n < runs[0].1
{
    reveal(within);
    assert forall|n: u64| #[trigger] within(runs, n) <==> within(runs[1..], n) || runs[0].0 <= n < runs[0].1 by {
        if within(runs, n) { let i = choose|i: int| 0 <= i < runs.len() && (#[trigger] runs[i]).0 <= n < runs[i].1; if i > 0 { assert(runs[1..][i - 1] == runs[i]); } }
        if within(runs[1..], n) { let i = choose|i: int| 0 <= i < runs.len() - 1 && (#[trigger] runs[1..][i]).0 <= n < runs[1..][i].1; assert(runs[i + 1] == runs[1..][i]); }
    }
}
/// Run `at` has `seq` too.
proof fn grown(old: Seq<(u64, u64)>, new: Seq<(u64, u64)>, at: int, seq: u64)
    requires sorted(old), 0 <= at < old.len(), new == old.update(at, new[at]),
        at > 0 ==> old[at - 1].1 < seq, at + 1 < old.len() ==> seq + 1 < old[at + 1].0,
        new[at] == (old[at].0, (seq + 1) as u64) && old[at].1 == seq < u64::MAX || new[at] == (seq, old[at].1) && old[at].0 == seq + 1
    ensures sorted(new), forall|n: u64| #[trigger] within(new, n) <==> within(old, n) || n == seq
{
    reveal(within);
    assert forall|n: u64| #[trigger] within(new, n) <==> within(old, n) || n == seq by {
        if within(new, n) { let i = choose|i: int| 0 <= i < new.len() && (#[trigger] new[i]).0 <= n < new[i].1; if i != at { assert(old[i] == new[i]); } else { assert(old[at].0 <= n < old[at].1 || n == seq); } }
        if within(old, n) { let i = choose|i: int| 0 <= i < old.len() && (#[trigger] old[i]).0 <= n < old[i].1; if i != at { assert(new[i] == old[i]); } else { assert(new[at].0 <= n < new[at].1); } }
        if n == seq { assert(new[at].0 <= n < new[at].1); }
    }
}
/// Runs `at` and `at + 1`, with only `seq` between them, are one.
proof fn bridged(old: Seq<(u64, u64)>, new: Seq<(u64, u64)>, at: int, seq: u64)
    requires 0 <= at < old.len() - 1, sorted(old), old[at].1 == seq, old[at + 1].0 == seq + 1, new =~= old.update(at, (old[at].0, old[at + 1].1)).remove(at + 1)
    ensures sorted(new), forall|n: u64| #[trigger] within(new, n) <==> within(old, n) || n == seq
{
    reveal(within);
    assert forall|n: u64| #[trigger] within(new, n) <==> within(old, n) || n == seq by {
        if within(new, n) { let i = choose|i: int| 0 <= i < new.len() && (#[trigger] new[i]).0 <= n < new[i].1;
            if i < at { assert(old[i] == new[i]); } else if i > at { assert(old[i + 1] == new[i]); } else { assert(old[at].0 <= n < old[at].1 || n == seq || old[at + 1].0 <= n < old[at + 1].1); } }
        if within(old, n) { let i = choose|i: int| 0 <= i < old.len() && (#[trigger] old[i]).0 <= n < old[i].1;
            if i < at { assert(new[i] == old[i]); } else if i > at + 1 { assert(new[i - 1] == old[i]); } else { assert(old[at].1 < old[at + 1].0); assert(new[at].0 <= n < new[at].1); } }
        if n == seq { assert(new[at].0 <= n < new[at].1); }
    }
}
proof fn added(old: Seq<(u64, u64)>, new: Seq<(u64, u64)>, at: int, seq: u64)
    requires sorted(old), 0 <= at <= old.len(), seq < u64::MAX,
        at > 0 ==> old[at - 1].1 < seq, at < old.len() ==> seq + 1 < old[at].0, new == old.insert(at, (seq, (seq + 1) as u64))
    ensures sorted(new), forall|n: u64| #[trigger] within(new, n) <==> within(old, n) || n == seq
{
    assert(sorted(new)) by {
        assert forall|i: int, j: int| 0 <= i < j < new.len() implies (#[trigger] new[i]).1 < (#[trigger] new[j]).0 by {
            if j < at || i > at {} else if i == at { let k = j - 1; assert(new[j] == old[k]); if k > at { assert(old[at].0 < old[at].1 < old[k].0); } }
            else if j == at { if i < at - 1 { assert(old[i].1 < old[at - 1].0 < old[at - 1].1); } }
            else { assert(old[i].1 < old[j - 1].0); }
        }
    }
    added_one(old, new, at, seq);
}
proof fn added_one(old: Seq<(u64, u64)>, new: Seq<(u64, u64)>, at: int, seq: u64)
    requires 0 <= at <= old.len(), seq < u64::MAX, new == old.insert(at, (seq, (seq + 1) as u64))
    ensures forall|n: u64| #[trigger] within(new, n) <==> within(old, n) || n == seq
{
    reveal(within);
    assert forall|n: u64| #[trigger] within(new, n) implies within(old, n) || n == seq by {
        let i = choose|i: int| 0 <= i < new.len() && (#[trigger] new[i]).0 <= n < new[i].1;
        if i < at { assert(old[i] == new[i]); } else if i > at { assert(old[i - 1] == new[i]); }
    }
    assert forall|n: u64| within(old, n) || n == seq implies #[trigger] within(new, n) by {
        if n == seq { assert(new[at].0 <= n < new[at].1); } else {
            let i = choose|i: int| 0 <= i < old.len() && (#[trigger] old[i]).0 <= n < old[i].1;
            if i < at { assert(new[i] == old[i]); } else { assert(new[i + 1] == old[i]); }
        }
    }
}
/// `at` is where the runs after `seq` begin: only the one before it can have `seq` or end there, and only
/// the one at it can begin right after.
proof fn found(runs: Seq<(u64, u64)>, at: int, seq: u64)
    requires sorted(runs), 0 <= at <= runs.len(), at > 0 ==> runs[at - 1].0 <= seq, at < runs.len() ==> runs[at].0 > seq
    ensures within(runs, seq) <==> at > 0 && seq < runs[at - 1].1,
        !within(runs, seq) ==> (next_to(runs, seq) <==> at > 0 && seq == runs[at - 1].1 || at < runs.len() && runs[at].0 == seq + 1),
{
    reveal(within); reveal(next_to);
    if at > 0 { assert(runs[at - 1].0 < runs[at - 1].1); }
    if at < runs.len() { assert(runs[at].0 < runs[at].1); }
    if within(runs, seq) { let i = choose|i: int| 0 <= i < runs.len() && (#[trigger] runs[i]).0 <= seq < runs[i].1;
        if i < at - 1 { assert(runs[i].1 < runs[at - 1].0); } if i > at { assert(runs[at].1 < runs[i].0); } }
    if next_to(runs, seq) { let i = choose|i: int| 0 <= i < runs.len() && ((#[trigger] runs[i]).1 == seq || runs[i].0 == seq + 1);
        assert(runs[i].0 < runs[i].1);
        if i < at - 1 { assert(runs[i].1 < runs[at - 1].0); } if i > at { assert(runs[at].1 < runs[i].0); } }
}
/// The first run is below the next expected number now.
proof fn absorbed(b: Received, a: Received)
    requires sorted(b.ranges@), b.ranges@.len() > 0, b.ranges@[0].0 <= b.next_expected, a.ranges@ == b.ranges@[1..],
        a.next_expected == if b.ranges@[0].1 > b.next_expected { b.ranges@[0].1 } else { b.next_expected },
    ensures forall|n: u64| #[trigger] a.has(n) <==> b.has(n)
{ without_first(b.ranges@); assert forall|n: u64| #[trigger] a.has(n) <==> b.has(n) by { assert(within(b.ranges@, n) <==> within(b.ranges@[1..], n) || b.ranges@[0].0 <= n < b.ranges@[0].1); } }

/// What can happen to the receiving side of a stream.
pub enum Event {
    /// This number arrives.
    Packet(u64),
    /// The sender says that it will not send what is missing below this one: it gave up on it
    /// (`StreamReset`), or sent it without keeping a copy (`MODE_BOUNDARY`).
    Waived(u64),
    /// The stream starts over at this number.
    Restart(u64),
}
impl Event {
    pub open spec fn in_range(self) -> bool {
        match self { Event::Packet(n) => n < top(), Event::Waived(b) => b <= top(), Event::Restart(b) => b <= top() }
    }
}
/// What `Received` answers and reports after one event.
pub struct Report {
    /// Whether it took the packet in. A packet that it does not take in is dropped.
    pub taken: bool,
    /// The cumulative acknowledgement: `rx_ack_seq`.
    pub ack: u64,
    /// The selective one: `build_ack_ranges`.
    pub ranges: Vec<(u64, u64)>,
    /// The NACK, if one is due: `build_nack`.
    pub nack: Option<(u64, u64)>,
    /// How many ranges it holds.
    pub held: usize,
}
/// After the first `i` events, `n` was taken in or waived, since the stream last started over.
pub open spec fn known(events: Seq<Event>, reports: Seq<Report>, i: int, n: u64) -> bool decreases i {
    if i <= 0 { false } else {
        match events[i - 1] {
            Event::Packet(m) => reports[i - 1].taken && m == n || known(events, reports, i - 1, n),
            Event::Waived(b) => n < b || known(events, reports, i - 1, n),
            Event::Restart(b) => n < b,
        }
    }
}
pub open spec fn ack_before(reports: Seq<Report>, i: int) -> u64 { if i <= 0 { 0 } else { reports[i - 1].ack } }
pub open spec fn held_before(reports: Seq<Report>, i: int) -> usize { if i <= 0 { 0 } else { reports[i - 1].held } }

/// The report says that `n` was received, cumulatively or in a range.
pub open spec fn acknowledged(r: Report, n: u64) -> bool { n < r.ack || within(r.ranges@, n) }
/// Report `i` acknowledges what is known, and nothing else.
pub open spec fn acknowledges_right(events: Seq<Event>, reports: Seq<Report>, i: int, most: usize) -> bool {
    let r = reports[i];
    &&& forall|n: u64| #[trigger] acknowledged(r, n) ==> known(events, reports, i + 1, n)
    &&& !known(events, reports, i + 1, r.ack)
    &&& r.held <= most ==> forall|n: u64| #[trigger] known(events, reports, i + 1, n) ==> acknowledged(r, n)
}
/// The ranges are not empty, above the cumulative acknowledgement, and in descending order with a gap
/// between any two. There are at most `most`, and at most 32.
pub open spec fn well_formed(r: Report, most: usize) -> bool {
    &&& r.ranges@.len() <= most && r.ranges@.len() <= r.held <= 32
    &&& forall|i: int| 0 <= i < r.ranges@.len() ==> r.ack < (#[trigger] r.ranges@[i]).0 < r.ranges@[i].1
    &&& forall|i: int, j: int| 0 <= i < j < r.ranges@.len() ==> (#[trigger] r.ranges@[i]).0 > (#[trigger] r.ranges@[j]).1
}
/// `n` is not known, and something above it is.
pub open spec fn gap(events: Seq<Event>, reports: Seq<Report>, i: int, n: u64) -> bool {
    !known(events, reports, i, n) && exists|m: u64| m > n && #[trigger] known(events, reports, i, m)
}
/// There is a NACK if and only if there is a gap. It names every gap up to 64 above the lowest number
/// that is not known, and nothing else.
pub open spec fn nacks_right(events: Seq<Event>, reports: Seq<Report>, i: int) -> bool {
    match reports[i].nack {
        None => forall|n: u64| !#[trigger] gap(events, reports, i + 1, n),
        Some((next, bits)) => next == reports[i].ack && next < top()
            && forall|n: u64| #[trigger] names(next, bits, n) <==> gap(events, reports, i + 1, n) && n <= next + 64,
    }
}
/// A packet is taken in if and only if it is not known and there is room for it. There always is for the
/// lowest number that is not known.
pub open spec fn takes_right(events: Seq<Event>, reports: Seq<Report>, i: int, horizon: u64) -> bool {
    events[i] matches Event::Packet(n) ==> {
        &&& reports[i].taken ==> !known(events, reports, i, n) && n - ack_before(reports, i) <= horizon
        &&& !reports[i].taken ==> known(events, reports, i, n)
            || n != ack_before(reports, i) && (n - ack_before(reports, i) > horizon || held_before(reports, i) == 32)
    }
}

/// THEOREM. Let packets arrive on a new reliable stream in any order, with any losses and repeats, with
/// the sender giving up on some and the stream starting over at any point. After every event:
/// - Whatever is acknowledged, below `rx_ack_seq` or in a range of `build_ack_ranges`, was taken in or
///   waived by the sender since the stream last started over. If no range was left out for `most`, all
///   that was is acknowledged. `rx_ack_seq` itself never was.
/// - The ranges are in descending order, disjoint and not adjacent, and at most 32 are held.
/// - `build_nack` gives a NACK if and only if something is missing below what is known, and the NACK
///   names exactly what is, up to 64 above the lowest.
/// - A packet that is known is refused as a repeat. One that is not is refused only if it is not the
///   lowest missing one, and is more than `horizon` above that or 32 ranges are held.
///
/// This holds for sequence numbers below `top()`, which is 65 below `u64::MAX`.
fn any_arrivals(events: &[Event], horizon: u64, most: usize) -> (reports: Vec<Report>)
    requires forall|i: int| 0 <= i < events@.len() ==> (#[trigger] events@[i]).in_range()
    ensures reports@.len() == events@.len(),
        forall|i: int| 0 <= i < events@.len() ==> #[trigger] acknowledges_right(events@, reports@, i, most),
        forall|i: int| 0 <= i < events@.len() ==> #[trigger] well_formed(reports@[i], most),
        forall|i: int| 0 <= i < events@.len() ==> #[trigger] nacks_right(events@, reports@, i),
        forall|i: int| 0 <= i < events@.len() ==> #[trigger] takes_right(events@, reports@, i, horizon),
{
    let mut rx = Received::new();
    let mut reports: Vec<Report> = Vec::new();
    let mut at = 0;
    while at < events.len()
        invariant at <= events@.len(), reports@.len() == at, rx.wf(), rx.counted() <= at,
            forall|i: int| 0 <= i < events@.len() ==> (#[trigger] events@[i]).in_range(),
            forall|n: u64| #[trigger] rx.has(n) <==> known(events@, reports@, at as int, n),
            rx.head() == ack_before(reports@, at as int), rx.runs().len() == held_before(reports@, at as int),
            forall|i: int| 0 <= i < at ==> #[trigger] acknowledges_right(events@, reports@, i, most),
            forall|i: int| 0 <= i < at ==> #[trigger] well_formed(reports@[i], most),
            forall|i: int| 0 <= i < at ==> #[trigger] nacks_right(events@, reports@, i),
            forall|i: int| 0 <= i < at ==> #[trigger] takes_right(events@, reports@, i, horizon),
        decreases events@.len() - at
    {
        assert(events@[at as int].in_range());
        let ghost (was, earlier) = (rx, reports@);
        let taken = match events[at] {
            Event::Packet(n) => rx.on_receive(n, horizon),
            Event::Waived(b) => rx.concede_below(b),
            Event::Restart(b) => { rx.resume_at(b); false }
        };
        let nack = if rx.has_gaps() { Some((rx.next_expected(), rx.missing_bitmap())) } else { None };
        let ranges = rx.newest_ranges(most);
        reports.push(Report { taken, ack: rx.next_expected(), ranges, nack, held: rx.ranges.len() });
        proof {
            let now = reports@;
            assert forall|i: int, n: u64| 0 <= i <= at implies #[trigger] known(events@, now, i, n) == known(events@, earlier, i, n) by { same_known(events@, now, earlier, i, n); }
            assert forall|n: u64| #[trigger] rx.has(n) <==> known(events@, now, at + 1, n) by { assert(was.has(n) <==> known(events@, now, at as int, n)); }
            rx.reported(events@, now, at as int, most);
            assert forall|i: int| #![trigger acknowledges_right(events@, now, i, most)] #![trigger nacks_right(events@, now, i)] #![trigger takes_right(events@, now, i, horizon)]
                0 <= i < at + 1 implies acknowledges_right(events@, now, i, most) && nacks_right(events@, now, i) && takes_right(events@, now, i, horizon) by {
                if i < at {
                    assert(acknowledges_right(events@, earlier, i, most) && nacks_right(events@, earlier, i) && takes_right(events@, earlier, i, horizon));
                    assert(now[i] == earlier[i]);
                    same_reports(events@, now, earlier, i, most, horizon);
                } else {
                    reveal(next_to);
                    assert(now[at as int].taken == taken);
                    if events@[at as int] is Packet { assert(was.has(events@[at as int]->Packet_0) <==> known(events@, now, at as int, events@[at as int]->Packet_0)); }
                }
            }
        }
        at += 1;
    }
    reports
}
proof fn same_known(events: Seq<Event>, a: Seq<Report>, b: Seq<Report>, i: int, n: u64)
    requires 0 <= i <= b.len() <= a.len(), forall|j: int| 0 <= j < i ==> #[trigger] a[j] == b[j]
    ensures known(events, a, i, n) == known(events, b, i, n)
    decreases i
{ if i > 0 { same_known(events, a, b, i - 1, n); assert(a[i - 1] == b[i - 1]); } }
proof fn same_reports(events: Seq<Event>, a: Seq<Report>, b: Seq<Report>, i: int, most: usize, horizon: u64)
    requires 0 <= i < b.len() <= a.len(), forall|j: int| 0 <= j < b.len() ==> #[trigger] a[j] == b[j],
        acknowledges_right(events, b, i, most), nacks_right(events, b, i), takes_right(events, b, i, horizon),
    ensures acknowledges_right(events, a, i, most), nacks_right(events, a, i), takes_right(events, a, i, horizon),
{
    assert forall|j: int, n: u64| 0 <= j <= i + 1 implies #[trigger] known(events, a, j, n) == known(events, b, j, n) by { same_known(events, a, b, j, n); }
    assert forall|n: u64| #[trigger] gap(events, a, i + 1, n) == gap(events, b, i + 1, n) by {
        if gap(events, a, i + 1, n) { let m = choose|m: u64| m > n && #[trigger] known(events, a, i + 1, m); assert(known(events, b, i + 1, m)); }
        if gap(events, b, i + 1, n) { let m = choose|m: u64| m > n && #[trigger] known(events, b, i + 1, m); assert(known(events, a, i + 1, m)); }
    }
    assert(a[i] == b[i]);
    if i > 0 { assert(a[i - 1] == b[i - 1]); }
}
impl Received {
    /// Report `i` is right if it was made of `self`, and `self` has what is known.
    proof fn reported(self, events: Seq<Event>, reports: Seq<Report>, i: int, most: usize)
        requires self.wf(), 0 <= i < reports.len(), forall|n: u64| #[trigger] self.has(n) <==> known(events, reports, i + 1, n),
            ({
                let r = reports[i];
                &&& r.ack == self.head() && r.held == self.runs().len()
                &&& r.ranges@.len() == if most < self.runs().len() { most as int } else { self.runs().len() as int }
                &&& forall|j: int| 0 <= j < r.ranges@.len() ==> #[trigger] r.ranges@[j] == self.runs()[self.runs().len() - 1 - j]
                &&& r.nack is None <==> self.runs().len() == 0
                &&& r.nack matches Some((next, bits)) ==> next == self.head()
                    && forall|k: u64| k < 64 ==> (#[trigger] has_bit(bits, k) <==> self.gap_at((self.head() + 1 + k) as u64))
            }),
        ensures acknowledges_right(events, reports, i, most), well_formed(reports[i], most), nacks_right(events, reports, i),
    {
        reveal(within);
        let (r, runs) = (reports[i], self.runs());
        let count = runs.len() as int;
        none_up_to(runs, self.head());
        assert(!self.has(self.head()));
        assert forall|n: u64| #[trigger] acknowledged(r, n) implies known(events, reports, i + 1, n) by {
            if within(r.ranges@, n) { let j = choose|j: int| 0 <= j < r.ranges@.len() && (#[trigger] r.ranges@[j]).0 <= n < r.ranges@[j].1; assert(runs[count - 1 - j].0 <= n < runs[count - 1 - j].1); }
            assert(self.has(n));
        }
        if r.held <= most {
            assert forall|n: u64| #[trigger] known(events, reports, i + 1, n) implies acknowledged(r, n) by {
                assert(self.has(n));
                if n >= self.head() { let j = choose|j: int| 0 <= j < count && (#[trigger] runs[j]).0 <= n < runs[j].1; assert(r.ranges@[count - 1 - j] == runs[j]); }
            }
        }
        assert forall|n: u64| #[trigger] gap(events, reports, i + 1, n) <==> self.gap_at(n) by {
            assert(self.has(n) <==> known(events, reports, i + 1, n));
            if gap(events, reports, i + 1, n) {
                let m = choose|m: u64| m > n && #[trigger] known(events, reports, i + 1, m);
                assert(self.has(m));
                let j = choose|j: int| 0 <= j < count && (#[trigger] runs[j]).0 <= m < runs[j].1;
                if j < count - 1 { assert(runs[j].1 < runs[count - 1].0); }
            }
            if self.gap_at(n) {
                let m = (runs.last().1 - 1) as u64;
                assert(runs[count - 1].0 <= m < runs[count - 1].1);
                assert(self.has(m) && m != n);
            }
        }
        if r.nack is Some {
            let (next, bits) = r.nack->0;
            assert(runs[count - 1].0 > next);
            assert forall|n: u64| #[trigger] names(next, bits, n) <==> gap(events, reports, i + 1, n) && n <= next + 64 by {
                if next < n <= next + 64 { assert(has_bit(bits, (n - next - 1) as u64) <==> self.gap_at(n)); }
            }
        }
    }
}

/// Event `j` brought `n`, and it was taken in.
pub open spec fn arrived_at(events: Seq<Event>, reports: Seq<Report>, j: int, n: u64) -> bool { events[j] == Event::Packet(n) && reports[j].taken }
/// The sender waived `n` with event `j`, or the stream started over above it.
pub open spec fn waived_at(events: Seq<Event>, j: int, n: u64) -> bool {
    match events[j] { Event::Packet(_) => false, Event::Waived(b) => n < b, Event::Restart(b) => n < b }
}
proof fn why_known(events: Seq<Event>, reports: Seq<Report>, i: int, n: u64)
    requires 0 <= i <= events.len(), known(events, reports, i, n)
    ensures exists|j: int| 0 <= j < i && (#[trigger] arrived_at(events, reports, j, n) || waived_at(events, j, n))
    decreases i
{
    if arrived_at(events, reports, i - 1, n) || waived_at(events, i - 1, n) {} else { why_known(events, reports, i - 1, n); }
}
proof fn stays_known(events: Seq<Event>, reports: Seq<Report>, i: int, j: int, n: u64)
    requires 0 <= i < j <= events.len(), arrived_at(events, reports, i, n), forall|k: int| i < k < j ==> !(#[trigger] events[k] is Restart)
    ensures known(events, reports, j, n)
    decreases j
{ if j > i + 1 { stays_known(events, reports, i, j - 1, n); assert(!(events[j - 1] is Restart)); } }

/// THEOREM. As in `any_arrivals`: for every number that is acknowledged after event `i`, cumulatively or
/// in a range, there is an event up to then with which it was taken in, or waived. And no number is taken
/// in twice unless the stream started over in between.
fn acknowledged_has_arrived(events: &[Event], horizon: u64, most: usize) -> (reports: Vec<Report>)
    requires forall|i: int| 0 <= i < events@.len() ==> (#[trigger] events@[i]).in_range()
    ensures reports@.len() == events@.len(),
        forall|i: int, n: u64| 0 <= i < events@.len() && #[trigger] acknowledged(reports@[i], n) ==>
            exists|j: int| 0 <= j <= i && (#[trigger] arrived_at(events@, reports@, j, n) || waived_at(events@, j, n)),
        forall|i: int, j: int, n: u64| 0 <= i < j < events@.len() && #[trigger] arrived_at(events@, reports@, i, n) && #[trigger] arrived_at(events@, reports@, j, n) ==>
            exists|k: int| i < k < j && #[trigger] events@[k] is Restart,
{
    let reports = any_arrivals(events, horizon, most);
    proof {
        assert forall|i: int, n: u64| 0 <= i < events@.len() && #[trigger] acknowledged(reports@[i], n) implies
            exists|j: int| 0 <= j <= i && (#[trigger] arrived_at(events@, reports@, j, n) || waived_at(events@, j, n)) by {
            assert(acknowledges_right(events@, reports@, i, most));
            why_known(events@, reports@, i + 1, n);
        }
        assert forall|i: int, j: int, n: u64| 0 <= i < j < events@.len() && #[trigger] arrived_at(events@, reports@, i, n) && #[trigger] arrived_at(events@, reports@, j, n) implies
            exists|k: int| i < k < j && #[trigger] events@[k] is Restart by {
            if forall|k: int| i < k < j ==> !(#[trigger] events@[k] is Restart) { stays_known(events@, reports@, i, j, n); assert(takes_right(events@, reports@, j, horizon)); }
        }
    }
    reports
}
}
