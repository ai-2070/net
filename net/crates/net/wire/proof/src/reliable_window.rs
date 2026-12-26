// The packets a reliable stream may have to send again, and the theorem about them.
// `reliability/window.rs` includes this file, because it is about private fields.
use super::received::within;
use core::alloc::Allocator;
verus! {
// ASSUMPTION: a packet has one number, and `seq` gives it. `UnackedPacket::seq` reads a field of a
// descriptor behind an `Arc`, which nothing changes.
#[verifier::external_trait_specification]
#[verifier::external_trait_extension(NumberedSpec via NumberedSpecImpl)]
pub(super) trait ExNumbered {
    type ExternalTraitSpecificationFor: Numbered;
    spec fn number(&self) -> u64;
    fn seq(&self) -> (n: u64) ensures n == self.number();
}
// ASSUMPTION, from the standard library's documentation: it swaps the two, and panics only if one of
// them is not there.
pub assume_specification<T, A: Allocator> [VecDeque::<T, A>::swap] (v: &mut VecDeque<T, A>, i: usize, j: usize)
    requires i < old(v)@.len(), j < old(v)@.len(),
    ensures final(v)@ == old(v)@.update(i as int, old(v)@[j as int]).update(j as int, old(v)@[i as int]);

/// One of these packets has the number `n`.
pub(super) open spec fn has_number<P: Numbered>(packets: Seq<P>, n: u64) -> bool { exists|i: int| 0 <= i < packets.len() && (#[trigger] packets[i]).number() == n }
/// `a` is a number that is not less than `b`, if `b` is one.
pub(super) open spec fn no_less(a: Option<u64>, b: Option<u64>) -> bool { b matches Some(n) ==> (a matches Some(m) && m >= n) }

/// The packets are in the order of their numbers.
pub(super) open spec fn in_order<P: Numbered>(packets: Seq<P>) -> bool {
    forall|i: int, j: int| 0 <= i < j < packets.len() ==> (#[trigger] packets[i]).number() <= (#[trigger] packets[j]).number()
}
/// An acknowledgement of nothing from `next` on.
pub(super) open spec fn only_below(ack: u64, ranges: Seq<(u64, u64)>, next: u64) -> bool {
    ack <= next && forall|i: int| 0 <= i < ranges.len() ==> (#[trigger] ranges[i]).1 <= next
}

impl<P: Numbered> Window<P> {
    pub(super) closed spec fn wf(self) -> bool { in_order(self.pending@) }
    pub(super) closed spec fn packets_view(self) -> Seq<P> { self.pending@ }
    pub(super) closed spec fn ranges_view(self) -> Seq<(u64, u64)> { self.sacked@ }
    pub(super) closed spec fn promised(self) -> int { self.reserved as int }
    pub(super) closed spec fn limit(self) -> int { self.max_pending as int }
    pub(super) closed spec fn given_up(self) -> Option<u64> { self.abandoned_seq }
    /// Slots in use: packets, and slots reserved for more.
    pub(super) open spec fn taken(self) -> int { self.packets_view().len() + self.promised() }
    /// A packet with number `n` can still be sent again.
    pub(super) open spec fn tracks(self, n: u64) -> bool { has_number(self.packets_view(), n) }
    /// The receiver said that it has `n`.
    pub(super) closed spec fn reported(self, n: u64) -> bool { (self.ack_frontier matches Some(f) && n < f) || within(self.sacked@, n) }
    pub(super) closed spec fn is_new(self, limit: usize) -> bool {
        self.pending@.len() == 0 && self.reserved == 0 && self.max_pending == limit && self.ack_frontier is None && self.sacked@.len() == 0 && self.abandoned_seq is None
    }
    pub(super) closed spec fn only_limit(self, b: Self) -> bool { self == (Window { max_pending: self.max_pending, ..b }) }
    pub(super) closed spec fn only_reserved(self, b: Self, n: int) -> bool { self.reserved == n && self == (Window { reserved: self.reserved, ..b }) }
    pub(super) closed spec fn only_packets(self, b: Self) -> bool { self == (Window { pending: self.pending, ..b }) }
    pub(super) closed spec fn only_sacked(self, b: Self, ranges: Seq<(u64, u64)>) -> bool { self.sacked@ == ranges && self == (Window { sacked: self.sacked, ..b }) }
    /// `self` is `b` after an acknowledgement of what is below `ack`: only packets below it are gone.
    pub(super) closed spec fn only_acknowledged(self, b: Self, ack: u64) -> bool {
        &&& self == (Window { pending: self.pending, ack_frontier: self.ack_frontier, ..b })
        &&& self.ack_frontier == Some(match b.ack_frontier { Some(f) if f > ack => f, _ => ack })
        &&& self.pending@.len() <= b.pending@.len()
        &&& forall|p: P| #[trigger] self.pending@.contains(p) ==> b.pending@.contains(p)
        &&& forall|p: P| #[trigger] b.pending@.contains(p) && p.number() >= ack ==> self.pending@.contains(p)
    }
    /// Every packet of `b` is there still, by its number, or that is not above what is given up on.
    pub(super) closed spec fn gave_up_on_some(self, b: Self) -> bool {
        &&& self == (Window { pending: self.pending, abandoned_seq: self.abandoned_seq, ..b })
        &&& self.pending@.len() <= b.pending@.len() && no_less(self.abandoned_seq, b.abandoned_seq)
        &&& forall|n: u64| #[trigger] self.tracks(n) ==> b.tracks(n)
        &&& forall|n: u64| #[trigger] b.tracks(n) ==> self.tracks(n) || no_less(self.abandoned_seq, Some(n))
    }
    /// `self` is `b` without the packets below `below`, and without what was given up on there.
    pub(super) closed spec fn written_off(self, b: Self, below: u64) -> bool {
        &&& self == (Window { pending: self.pending, abandoned_seq: self.abandoned_seq, ..b })
        &&& self.abandoned_seq == match b.abandoned_seq { Some(n) if n >= below => Some(n), _ => None }
        &&& self.pending@.len() <= b.pending@.len()
        &&& forall|p: P| #[trigger] self.pending@.contains(p) <==> b.pending@.contains(p) && p.number() >= below
    }
}

/// Without packet `at`, the others are there still.
proof fn taken_out<P>(s: Seq<P>, at: int)
    requires 0 <= at < s.len()
    ensures at == 0 ==> s.remove(at) == s[1..], forall|p: P| #[trigger] s.remove(at).contains(p) ==> s.contains(p),
        forall|p: P| #[trigger] s.contains(p) && p != s[at] ==> s.remove(at).contains(p),
{
    if at == 0 { assert(s.remove(0) =~= s[1..]); }
    let r = s.remove(at);
    assert forall|p: P| #[trigger] r.contains(p) implies s.contains(p) by { let i = r.index_of(p); assert(s[if i < at { i } else { i + 1 }] == p); }
    assert forall|p: P| #[trigger] s.contains(p) && p != s[at] implies r.contains(p) by { let i = s.index_of(p); assert(r[if i < at { i } else { i - 1 }] == p); }
}
proof fn put_in<P: Numbered>(s: Seq<P>, at: int, x: P)
    requires in_order(s), 0 <= at <= s.len(), forall|i: int| 0 <= i < at ==> (#[trigger] s[i]).number() < x.number(),
        forall|i: int| at <= i < s.len() ==> (#[trigger] s[i]).number() >= x.number(),
    ensures in_order(s.insert(at, x))
{
    let r = s.insert(at, x);
    assert forall|i: int, j: int| 0 <= i < j < r.len() implies (#[trigger] r[i]).number() <= (#[trigger] r[j]).number() by {
        if i != at { assert(r[i] == s[if i < at { i } else { i - 1 }]); }
        if j != at { assert(r[j] == s[if j < at { j } else { j - 1 }]); }
    }
}
proof fn put_last<P: Numbered>(s: Seq<P>, x: P)
    requires in_order(s), s.len() > 0 ==> s.last().number() <= x.number()
    ensures in_order(s.push(x)), s.push(x) == s.insert(s.len() as int, x)
{ assert(s.push(x) =~= s.insert(s.len() as int, x)); }
/// The first `kept` of `now` are in order, and not after the packets of `old` from `at` on.
spec fn kept_in_order<P: Numbered>(old: Seq<P>, now: Seq<P>, at: int, kept: int) -> bool {
    &&& forall|i: int, j: int| 0 <= i < j < kept ==> (#[trigger] now[i]).number() <= (#[trigger] now[j]).number()
    &&& forall|i: int, j: int| 0 <= i < kept && at <= j < old.len() ==> (#[trigger] now[i]).number() <= (#[trigger] old[j]).number()
}
/// One step of `retain` leaves it so.
proof fn still_in_order<P: Numbered>(o: Seq<P>, b: Seq<P>, a: Seq<P>, was: int, at: int, kept: int)
    requires in_order(o), 0 <= was <= at < o.len() == b.len() == a.len(), kept_in_order(o, b, at, was),
        forall|i: int| 0 <= i < was ==> #[trigger] a[i] == b[i],
        kept == was || kept == was + 1 && a[was].number() == o[at].number(),
    ensures kept_in_order(o, a, at + 1, kept)
{
    assert forall|i: int, j: int| 0 <= i < j < kept implies (#[trigger] a[i]).number() <= (#[trigger] a[j]).number() by {
        assert(a[i] == b[i]); if j < was { assert(a[j] == b[j]); } else { assert(b[i].number() <= o[at].number()); }
    }
    assert forall|i: int, j: int| 0 <= i < kept && at + 1 <= j < o.len() implies (#[trigger] a[i]).number() <= (#[trigger] o[j]).number() by {
        if i < was { assert(a[i] == b[i]); } else { assert(o[at].number() <= o[j].number()); }
    }
}
proof fn contains_push<P>(s: Seq<P>, x: P) ensures forall|p: P| #[trigger] s.push(x).contains(p) <==> s.contains(p) || p == x
{
    assert forall|p: P| #[trigger] s.push(x).contains(p) <==> s.contains(p) || p == x by {
        if s.contains(p) { assert(s.push(x)[s.index_of(p)] == p); } if p == x { assert(s.push(x)[s.len() as int] == p); }
    }
}
/// One step of `acknowledge_sacked`: the packets of run `left`, which are those from `from` up to `to`, go.
proof fn one_run<P: Numbered>(o: Seq<P>, b: Seq<P>, a: Seq<P>, runs: Seq<(u64, u64)>, left: int, from: int, to: int)
    requires in_order(b), 0 <= left < runs.len(), 0 <= from <= to <= b.len(), a == b.take(from) + b.skip(to) || from == to && a == b,
        forall|i: int| 0 <= i < from ==> (#[trigger] b[i]).number() < runs[left].0,
        forall|i: int| from <= i < b.len() ==> (#[trigger] b[i]).number() >= runs[left].0,
        forall|i: int| from <= i < to ==> (#[trigger] b[i]).number() < runs[left].1,
        to < b.len() ==> b[to].number() >= runs[left].1,
        forall|p: P| #[trigger] b.contains(p) <==> o.contains(p) && !within(runs.skip(left + 1), p.number()),
    ensures in_order(a), a.len() <= b.len(), forall|p: P| #[trigger] a.contains(p) <==> o.contains(p) && !within(runs.skip(left), p.number()),
{
    reveal(within);
    let (here, later) = (runs.skip(left), runs.skip(left + 1));
    assert(a =~= b.take(from) + b.skip(to));
    let from_b = |i: int| if i < from { i } else { i + to - from };
    assert forall|i: int| 0 <= i < a.len() implies #[trigger] a[i] == b[from_b(i)] by {}
    assert forall|i: int, j: int| 0 <= i < j < a.len() implies (#[trigger] a[i]).number() <= (#[trigger] a[j]).number() by { assert(a[i] == b[from_b(i)] && a[j] == b[from_b(j)]); }
    assert forall|n: u64| #[trigger] within(here, n) <==> within(later, n) || runs[left].0 <= n < runs[left].1 by {
        if within(here, n) { let i = choose|i: int| 0 <= i < here.len() && (#[trigger] here[i]).0 <= n < here[i].1; if i > 0 { assert(later[i - 1] == here[i]); } }
        if within(later, n) { let i = choose|i: int| 0 <= i < later.len() && (#[trigger] later[i]).0 <= n < later[i].1; assert(here[i + 1] == later[i]); }
        if runs[left].0 <= n < runs[left].1 { assert(here[0] == runs[left]); }
    }
    assert forall|p: P| #[trigger] a.contains(p) <==> b.contains(p) && !(runs[left].0 <= p.number() < runs[left].1) by {
        if a.contains(p) { let i = a.index_of(p); assert(a[i] == b[from_b(i)]); assert(b.contains(p)); if i >= from { assert(b[to].number() <= b[from_b(i)].number()); } }
        if b.contains(p) && !(runs[left].0 <= p.number() < runs[left].1) { let i = b.index_of(p); assert(!(from <= i < to)); assert(a[if i < from { i } else { i - (to - from) }] == p); }
    }
}
proof fn number_push<P: Numbered>(s: Seq<P>, x: P) ensures forall|n: u64| #[trigger] has_number(s.push(x), n) <==> has_number(s, n) || n == x.number()
{
    assert forall|n: u64| #[trigger] has_number(s.push(x), n) <==> has_number(s, n) || n == x.number() by {
        if has_number(s, n) { let i = choose|i: int| 0 <= i < s.len() && (#[trigger] s[i]).number() == n; assert(s.push(x)[i] == s[i]); }
        if n == x.number() { assert(s.push(x)[s.len() as int] == x); }
        if has_number(s.push(x), n) { let i = choose|i: int| 0 <= i < s.len() + 1 && (#[trigger] s.push(x)[i]).number() == n; if i < s.len() { assert(s[i] == s.push(x)[i]); } }
    }
}
proof fn number_insert<P: Numbered>(s: Seq<P>, at: int, x: P)
    requires 0 <= at <= s.len()
    ensures forall|n: u64| #[trigger] has_number(s.insert(at, x), n) <==> has_number(s, n) || n == x.number()
{
    let r = s.insert(at, x);
    assert forall|n: u64| #[trigger] has_number(r, n) <==> has_number(s, n) || n == x.number() by {
        if has_number(s, n) { let i = choose|i: int| 0 <= i < s.len() && (#[trigger] s[i]).number() == n; assert(r[if i < at { i } else { i + 1 }] == s[i]); }
        if n == x.number() { assert(r[at] == x); }
        if has_number(r, n) { let i = choose|i: int| 0 <= i < r.len() && (#[trigger] r[i]).number() == n; if i != at { assert(s[if i < at { i } else { i - 1 }] == r[i]); } }
    }
}
/// One step of `retain`: packet `at`, maybe with new marks, is moved to the end of the kept ones, or not.
proof fn one_kept<P: Numbered>(o: Seq<P>, b: Seq<P>, a: Seq<P>, was: int, at: int, kept: int)
    requires 0 <= was <= at < o.len() == b.len() == a.len(), b[at] == o[at], kept == was || kept == was + 1,
        kept == was ==> a.take(was) == b.take(was),
        kept == was + 1 ==> a.take(was) == b.take(was) && a[was].number() == o[at].number(),
    ensures forall|n: u64| #[trigger] has_number(o.take(at + 1), n) <==> has_number(o.take(at), n) || n == o[at].number(),
        forall|n: u64| #[trigger] has_number(a.take(kept), n) <==> has_number(b.take(was), n) || kept == was + 1 && n == o[at].number(),
{
    assert(o.take(at + 1) =~= o.take(at).push(o[at]));
    number_push(o.take(at), o[at]);
    if kept == was + 1 { assert(a.take(kept) =~= b.take(was).push(a[was])); number_push(b.take(was), a[was]); }
}

/// What the rest of a stream does with its window.
pub(super) enum Call {
    /// Packets are admitted: they take slots, if as many are free.
    Reserve(usize),
    /// The packet with this number was sent, into a slot reserved for it.
    Register(u64),
    /// This many reserved slots will not be used.
    Release(usize),
    /// The packet with this number was sent without a slot.
    Send(u64),
    /// An acknowledgement of everything below the first number arrives. The second is the next one that
    /// the sender will hand out then.
    Ack(u64, u64),
    /// One that has these ranges as well.
    AckRanges(u64, Vec<(u64, u64)>, u64),
    /// The timeout gives up on the packets with these numbers. Any others may be sent again.
    TimedOut(Vec<u64>),
    /// The receiver acknowledged a reset: what is below the number it names is written off.
    Resume(u64),
    Grow(usize),
}
/// What came of a call.
pub(super) struct Outcome {
    /// Of `Reserve`, whether there was room. Of `Register` and `Release`, whether the caller had
    /// reserved enough: the driver makes no other call.
    pub done: bool,
    /// The number of the packet that `Send` took the slot of.
    pub evicted: Option<u64>,
}
/// The slots that callers hold after the first `i` calls: reserved, and neither used nor given back.
pub(super) open spec fn owed(calls: Seq<Call>, log: Seq<Outcome>, i: int) -> int decreases i {
    if i <= 0 { 0 } else {
        owed(calls, log, i - 1) + if !log[i - 1].done { 0 } else {
            match calls[i - 1] { Call::Reserve(n) => n as int, Call::Register(_) => -1, Call::Release(n) => -(n as int), _ => 0 }
        }
    }
}
/// The largest limit so far.
pub(super) open spec fn grown(calls: Seq<Call>, limit: int, i: int) -> int decreases i {
    if i <= 0 { limit } else {
        let was = grown(calls, limit, i - 1);
        match calls[i - 1] { Call::Grow(n) => if n > was { n as int } else { was }, _ => was }
    }
}
/// Call `i` sent the packet `n`.
pub(super) open spec fn sent(calls: Seq<Call>, log: Seq<Outcome>, i: int, n: u64) -> bool {
    calls[i] == Call::Send(n) || calls[i] == Call::Register(n) && log[i].done
}
/// Call `j` says that the receiver has `n`, and says so only of numbers handed out by then.
pub(super) open spec fn says_received(calls: Seq<Call>, j: int, n: u64) -> bool {
    match calls[j] {
        Call::Ack(a, next) => a <= next && n < a,
        Call::AckRanges(a, r, next) => only_below(a, r@, next) && (n < a || within(r@, n)),
        _ => false,
    }
}
/// With call `j` an acknowledgement arrived before `n` was handed out.
pub(super) open spec fn before_handed_out(calls: Seq<Call>, j: int, n: u64) -> bool {
    match calls[j] { Call::Ack(_, next) => next <= n, Call::AckRanges(_, _, next) => next <= n, _ => false }
}
/// Call `j` took the slot of packet `n`, or acknowledged a reset that wrote it off.
pub(super) open spec fn displaced(calls: Seq<Call>, log: Seq<Outcome>, j: int, n: u64) -> bool { (calls[j] matches Call::Resume(below) && n < below) || log[j].evicted == Some(n) }
/// Why packet `n`, sent with call `i`, is not kept.
pub(super) open spec fn ended(calls: Seq<Call>, log: Seq<Outcome>, i: int, j: int, n: u64) -> bool {
    says_received(calls, j, n) || i < j && displaced(calls, log, j, n)
}

/// A packet that is only its number.
struct Sent(u64);
impl NumberedSpecImpl for Sent { closed spec fn number(&self) -> u64 { self.0 } }
impl Numbered for Sent { fn seq(&self) -> (n: u64) { self.0 } }
struct Unheard;
impl Acknowledge<Sent> for Unheard { fn acknowledge(&mut self, packet: &Sent) {} }
struct GiveUpOn<'a>(&'a Vec<u64>);
impl Keep<Sent> for GiveUpOn<'_> {
    fn keep(&mut self, packet: &mut Sent) -> (yes: bool) {
        let mut at = 0;
        while at < self.0.len() invariant at <= self.0@.len(), *packet == *old(packet) decreases self.0@.len() - at {
            if self.0[at] == packet.0 { return false; }
            at += 1;
        }
        true
    }
}

/// THEOREM. Make any calls on a new window, in any order: send, reserve and give back slots, and let
/// acknowledgements arrive with any numbers and any ranges, for what was sent or was not, old or new.
/// - A packet that was sent can still be sent again, unless an acknowledgement says that the receiver
///   has it, a reset that names a later one was acknowledged after it, a packet sent without a slot took its place, or the
///   stream has given up on it or a later one, which `abandoned_seq` then says.
/// - An acknowledgement that arrived before a number was handed out is never the reason that the packet
///   with that number cannot be sent again. One that beat the registration of its packet can be.
/// - The packets are in the order of their numbers, in which a NACK looks for them.
/// - The window has no packet that was not sent.
/// - Reserved slots are exactly those reserved and neither used nor given back.
/// - Packets and reserved slots together are not above the limit, or one above it if a packet was ever
///   sent without a slot.
/// - Nothing panics or overflows.
fn any_calls(calls: &[Call], limit: usize) -> (r: (Window<Sent>, Vec<Outcome>))
    requires limit < usize::MAX, forall|i: int| 0 <= i < calls@.len() ==> match #[trigger] calls@[i] {
            Call::Reserve(n) => n <= usize::MAX - grown(calls@, limit as int, i) - 1,
            Call::Grow(n) => n < usize::MAX,
            _ => true,
        },
    ensures r.1@.len() == calls@.len(),
        forall|i: int, n: u64| 0 <= i < calls@.len() && #[trigger] sent(calls@, r.1@, i, n) ==> r.0.tracks(n) || no_less(r.0.given_up(), Some(n))
            || exists|j: int| 0 <= j < calls@.len() && #[trigger] ended(calls@, r.1@, i, j, n),
        forall|j: int, n: u64| 0 <= j < calls@.len() && #[trigger] says_received(calls@, j, n) ==> !before_handed_out(calls@, j, n),
        r.0.wf(),
        forall|n: u64| #[trigger] r.0.tracks(n) ==> exists|i: int| 0 <= i < calls@.len() && #[trigger] sent(calls@, r.1@, i, n),
        r.0.given_up() is Some ==> exists|i: int| 0 <= i < calls@.len() && #[trigger] calls@[i] is TimedOut,
        r.0.promised() == owed(calls@, r.1@, calls@.len() as int),
        r.0.limit() == grown(calls@, limit as int, calls@.len() as int),
        r.0.taken() <= r.0.limit() + 1,
        (forall|i: int| 0 <= i < calls@.len() ==> !(#[trigger] calls@[i] is Send)) ==> r.0.taken() <= r.0.limit(),
{
    let mut window: Window<Sent> = Window::new(limit);
    let mut log: Vec<Outcome> = Vec::new();
    let mut held: usize = 0;
    proof { reveal(within); }
    let mut at = 0;
    while at < calls.len()
        invariant at <= calls@.len(), log@.len() == at, window.wf(),
            forall|i: int| 0 <= i < calls@.len() ==> match #[trigger] calls@[i] {
                Call::Reserve(n) => n <= usize::MAX - grown(calls@, limit as int, i) - 1,
                Call::Grow(n) => n < usize::MAX,
                _ => true,
            },
            held == window.promised() == owed(calls@, log@, at as int), held >= 0,
            window.limit() == grown(calls@, limit as int, at as int), window.limit() < usize::MAX,
            window.taken() <= window.limit() + 1, window.promised() <= window.limit(),
            (forall|i: int| 0 <= i < at ==> !(#[trigger] calls@[i] is Send)) ==> window.taken() <= window.limit(),
            forall|n: u64| #[trigger] window.reported(n) ==> exists|j: int| 0 <= j < at && #[trigger] says_received(calls@, j, n),
            forall|i: int, n: u64| 0 <= i < at && #[trigger] sent(calls@, log@, i, n) ==> window.tracks(n) || no_less(window.given_up(), Some(n))
                || exists|j: int| 0 <= j < at && #[trigger] ended(calls@, log@, i, j, n),
            forall|n: u64| #[trigger] window.tracks(n) ==> exists|i: int| 0 <= i < at && #[trigger] sent(calls@, log@, i, n),
            window.given_up() is Some ==> exists|i: int| 0 <= i < at && #[trigger] calls@[i] is TimedOut,
        decreases calls@.len() - at
    {
        let ghost (was, earlier) = (window, log@);
        let mut outcome = Outcome { done: true, evicted: None };
        match &calls[at] {
            Call::Reserve(n) => {
                outcome.done = window.try_reserve(*n);
                if outcome.done { held += *n; }
            }
            Call::Register(n) => {
                if held == 0 { outcome.done = false; } else {
                    window.release(1);
                    held -= 1;
                    if !window.already_acknowledged(*n) { window.push(Sent(*n)); }
                }
            }
            Call::Release(n) => { if held < *n { outcome.done = false; } else { window.release(*n); held -= *n; } }
            Call::Send(n) => {
                if let Some(oldest) = window.make_room() { outcome.evicted = Some(oldest.seq()); }
                window.push(Sent(*n));
            }
            Call::Ack(a, next) => {
                let none: Vec<(u64, u64)> = Vec::new();
                if speaks_of_sent(*a, &none, *next) { window.acknowledge_below(*a, &mut Unheard); }
            }
            Call::AckRanges(a, ranges, next) => {
                if speaks_of_sent(*a, ranges, *next) {
                    window.acknowledge_below(*a, &mut Unheard);
                    window.set_sacked(ranges);
                    window.acknowledge_sacked(&mut Unheard);
                }
            }
            Call::TimedOut(numbers) => window.retain(&mut GiveUpOn(numbers)),
            Call::Resume(below) => window.forget_below(*below),
            Call::Grow(n) => window.grow(*n),
        }
        log.push(outcome);
        proof {
            let (c, now) = (calls@, log@);
            assert(now[at as int] == outcome);
            same_owed(c, now, earlier, at as int);
            let gone = |n: u64| says_received(c, at as int, n) || displaced(c, now, at as int, n);
            // What this call did to the packets.
            match c[at as int] {
                Call::Register(n) => {
                    if now[at as int].done && !was.reported(n) {
                        let i = choose|i: int| 0 <= i <= was.packets_view().len() && window.packets_view() == #[trigger] was.packets_view().insert(i, Sent(n));
                        number_insert(was.packets_view(), i, Sent(n));
                    }
                }
                Call::Send(n) => {
                    if was.packets_view().len() > 0 { taken_out(was.packets_view(), 0); }
                    let left = if outcome.evicted is Some { was.packets_view()[1..] } else { was.packets_view() };
                    let i = choose|i: int| 0 <= i <= left.len() && window.packets_view() == #[trigger] left.insert(i, Sent(n));
                    if outcome.evicted is Some { assert(gone(was.packets_view()[0].0)); }
                    by_number(left, was.packets_view(), gone);
                    number_insert(left, i, Sent(n));
                }
                Call::Ack(a, _) => { by_number(window.packets_view(), was.packets_view(), gone); }
                Call::AckRanges(a, r, _) => { by_number(window.packets_view(), was.packets_view(), gone); }
                Call::Resume(below) => { by_number(window.packets_view(), was.packets_view(), gone); }
                _ => {}
            }
            assert forall|n: u64| #[trigger] was.tracks(n) implies window.tracks(n) || gone(n) || no_less(window.given_up(), Some(n)) by {}
            assert forall|n: u64| #[trigger] window.tracks(n) implies was.tracks(n) || sent(c, now, at as int, n) by {}
            assert forall|n: u64| #[trigger] sent(c, now, at as int, n) implies window.tracks(n) || was.reported(n) by {}
            assert forall|n: u64| #[trigger] window.reported(n) implies was.reported(n) || says_received(c, at as int, n) by { reveal(within); }
            assert(no_less(window.given_up(), was.given_up()) || (c[at as int] matches Call::Resume(below) && was.given_up() matches Some(m) && m < below));
            // And so what holds after it.
            assert forall|n: u64| #[trigger] window.reported(n) implies exists|j: int| 0 <= j < at + 1 && #[trigger] says_received(c, j, n) by {
                if says_received(c, at as int, n) {} else { let j = choose|j: int| 0 <= j < at && #[trigger] says_received(c, j, n); assert(says_received(c, j, n)); }
            }
            assert forall|i: int, n: u64| 0 <= i < at + 1 && #[trigger] sent(c, now, i, n) implies window.tracks(n) || no_less(window.given_up(), Some(n))
                || exists|j: int| 0 <= j < at + 1 && #[trigger] ended(c, now, i, j, n) by {
                if i == at {
                    if !window.tracks(n) { let j = choose|j: int| 0 <= j < at && #[trigger] says_received(c, j, n); assert(ended(c, now, i, j, n)); }
                } else {
                    assert(now[i] == earlier[i]);
                    assert(sent(c, earlier, i, n));
                    if exists|j: int| 0 <= j < at && #[trigger] ended(c, earlier, i, j, n) {
                        let j = choose|j: int| 0 <= j < at && #[trigger] ended(c, earlier, i, j, n);
                        assert(now[j] == earlier[j]); assert(ended(c, now, i, j, n));
                    } else if gone(n) || !no_less(window.given_up(), was.given_up()) && no_less(was.given_up(), Some(n)) { assert(ended(c, now, i, at as int, n)); }
                }
            }
            assert forall|n: u64| #[trigger] window.tracks(n) implies exists|i: int| 0 <= i < at + 1 && #[trigger] sent(c, now, i, n) by {
                if !sent(c, now, at as int, n) { let i = choose|i: int| 0 <= i < at && #[trigger] sent(c, earlier, i, n); assert(now[i] == earlier[i]); assert(sent(c, now, i, n)); }
            }
            if window.given_up() is Some && !(c[at as int] is TimedOut) { let i = choose|i: int| 0 <= i < at && #[trigger] c[i] is TimedOut; assert(c[i] is TimedOut); }
        }
        at += 1;
    }
    proof {
        assert forall|j: int, n: u64| 0 <= j < calls@.len() && #[trigger] says_received(calls@, j, n) implies !before_handed_out(calls@, j, n) by {
            if let Call::AckRanges(a, r, next) = calls@[j] {
                if n >= a { let i = choose|i: int| 0 <= i < r@.len() && (#[trigger] r@[i]).0 <= n < r@[i].1; assert(r@[i].1 <= next); }
            }
        }
    }
    (window, log)
}
proof fn same_owed(calls: Seq<Call>, a: Seq<Outcome>, b: Seq<Outcome>, i: int)
    requires 0 <= i <= b.len() <= a.len(), forall|j: int| 0 <= j < i ==> #[trigger] a[j] == b[j]
    ensures owed(calls, a, i) == owed(calls, b, i)
    decreases i
{ if i > 0 { same_owed(calls, a, b, i - 1); assert(a[i - 1] == b[i - 1]); } }
/// What holds of packets holds of their numbers.
proof fn by_number<P: Numbered>(a: Seq<P>, b: Seq<P>, gone: spec_fn(u64) -> bool)
    requires forall|p: P| #[trigger] a.contains(p) ==> b.contains(p), forall|p: P| #[trigger] b.contains(p) && !gone(p.number()) ==> a.contains(p),
    ensures forall|n: u64| #[trigger] has_number(a, n) ==> has_number(b, n), forall|n: u64| #[trigger] has_number(b, n) && !gone(n) ==> has_number(a, n),
{
    assert forall|n: u64| #[trigger] has_number(a, n) implies has_number(b, n) by {
        let i = choose|i: int| 0 <= i < a.len() && (#[trigger] a[i]).number() == n; assert(a.contains(a[i])); assert(b.contains(a[i])); assert(b[b.index_of(a[i])].number() == n);
    }
    assert forall|n: u64| #[trigger] has_number(b, n) && !gone(n) implies has_number(a, n) by {
        let i = choose|i: int| 0 <= i < b.len() && (#[trigger] b[i]).number() == n; assert(b.contains(b[i])); assert(a.contains(b[i])); assert(a[a.index_of(b[i])].number() == n);
    }
}

// The canary for what is assumed here; it has to fail. See `invariant.rs`.
#[cfg(nocap_canary)]
proof fn canary() ensures false {
    broadcast use vstd::std_specs::vecdeque::group_vec_dequeue_axioms;
    reveal(within);
    let p = Sent(1);
    assert(NumberedSpec::number(&p) == 1);
}
}
