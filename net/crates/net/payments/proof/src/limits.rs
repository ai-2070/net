//! The spend policy over any sequence of attempts and releases, by any number of processes: the lock
//! on the policy file puts them in some order. Nothing here is assumed.
use super::*;
verus! {
/// The calls that change the two maps. `release` has its own clock: the day of the release.
pub(in crate::policy) enum Call<'a> {
    Reserve { limits: SpendLimits, attempt: Attempt<'a> },
    Release { quote_id: String, today: u64 },
}
impl Call<'_> {
    pub(in crate::policy) open spec fn today(self) -> u64 {
        match self { Call::Reserve { attempt, .. } => attempt.day, Call::Release { today, .. } => today }
    }
    pub(in crate::policy) open spec fn quote(self) -> Seq<char> {
        match self { Call::Reserve { attempt, .. } => attempt.quote_id@, Call::Release { quote_id, .. } => quote_id@ }
    }
    pub(in crate::policy) open spec fn after(self, b: Book) -> Book {
        match self {
            Call::Reserve { limits, attempt } => b.reserved(limits, attempt),
            Call::Release { quote_id, today } => b.released(quote_id@, today),
        }
    }
    /// It is an attempt, and allowed.
    pub(in crate::policy) open spec fn allowed(self, b: Book) -> bool {
        self matches Call::Reserve { limits, attempt } && answer(b.swept(attempt.day), limits, attempt) == Answer::Allowed
    }
    /// It is allowed and is not a retry: it spends anew.
    pub(in crate::policy) open spec fn takes(self, b: Book) -> bool {
        self.allowed(b) && !b.swept(self.today()).reservations.contains_key(self.quote())
    }
    /// It releases a reservation, and nobody else holds it.
    pub(in crate::policy) open spec fn gives(self, b: Book) -> bool {
        self is Release && b.swept_reservations(self.today()).reservations.contains_key(self.quote()) && b.reservations[self.quote()].holders <= 1
    }
    /// It would spend on counter `k`.
    pub(in crate::policy) open spec fn is_on(self, k: Seq<char>) -> bool { self matches Call::Reserve { attempt, .. } && attempt.key() == k }
    pub(in crate::policy) open spec fn approved(self) -> bool { self matches Call::Reserve { attempt, .. } && attempt.approved }
}
/// The book after the calls, in order.
pub(in crate::policy) open spec fn run(b: Book, calls: Seq<Call<'_>>) -> Book decreases calls.len() {
    if calls.len() == 0 { b } else { calls.last().after(run(b, calls.drop_last())) }
}
/// The quotes whose reservation was taken on an approval.
pub(in crate::policy) open spec fn by_approval(b: Book, calls: Seq<Call<'_>>) -> Set<Seq<char>> decreases calls.len() {
    if calls.len() == 0 { Set::empty() } else {
        let (call, before) = (calls.last(), by_approval(b, calls.drop_last()));
        if !call.takes(run(b, calls.drop_last())) { before } else if call.approved() { before.insert(call.quote()) } else { before.remove(call.quote()) }
    }
}
/// What was reserved on counter `k` and not given back since: what `b` held, and every new
/// reservation, less what the last release of each gave back. A reservation that housekeeping forgets
/// still counts. `approved`: whether to count reservations taken on an approval.
pub(in crate::policy) open spec fn spent(b: Book, calls: Seq<Call<'_>>, k: Seq<char>, approved: bool) -> int decreases calls.len() {
    if calls.len() == 0 { total(b.reservations, on(k)) as int } else {
        let (call, earlier) = (calls.last(), calls.drop_last());
        let (now, before) = (run(b, earlier), spent(b, earlier, k, approved));
        if call.takes(now) && call.is_on(k) && (approved || !call.approved()) { before + call->attempt.amount@ }
        else if call.gives(now) && now.reservations[call.quote()].key() == k && (approved || !by_approval(b, earlier).contains(call.quote())) { before - now.reservations[call.quote()].amount@ }
        else { before }
    }
}
/// How many allowed attempts at `q` have not let go. A release when there is none does nothing.
pub(in crate::policy) open spec fn claims(b: Book, calls: Seq<Call<'_>>, q: Seq<char>) -> nat decreases calls.len() {
    if calls.len() == 0 { 0 } else {
        let (call, before) = (calls.last(), claims(b, calls.drop_last(), q));
        if call.quote() != q { before }
        else if call is Release { if before == 0 { 0 } else { (before - 1) as nat } }
        else if call.allowed(run(b, calls.drop_last())) { before + 1 } else { before }
    }
}

// Sums over the reservations

pub(in crate::policy) open spec fn total(m: Map<Seq<char>, Reservation>, f: spec_fn(Seq<char>, Reservation) -> nat) -> nat decreases m.dom().len() {
    if m.dom().len() > 0 { let q = m.dom().choose(); f(q, m[q]) + total(m.remove(q), f) } else { 0 }
}
/// The amount, for a reservation on counter `k` whose quote is not in `skip`.
pub(in crate::policy) open spec fn on_but(k: Seq<char>, skip: Set<Seq<char>>) -> spec_fn(Seq<char>, Reservation) -> nat {
    |q: Seq<char>, r: Reservation| if r.key() == k && !skip.contains(q) { r.amount@ as nat } else { 0 }
}
pub(in crate::policy) open spec fn on(k: Seq<char>) -> spec_fn(Seq<char>, Reservation) -> nat { on_but(k, Set::empty()) }

proof fn total_remove(m: Map<Seq<char>, Reservation>, f: spec_fn(Seq<char>, Reservation) -> nat, q: Seq<char>)
    requires m.contains_key(q) ensures total(m, f) == f(q, m[q]) + total(m.remove(q), f)
    decreases m.dom().len()
{
    let c = m.dom().choose();
    assert(m.dom().contains(q)); assert(m.dom().len() > 0);
    if c != q { total_remove(m.remove(c), f, q); total_remove(m.remove(q), f, c); assert(m.remove(c).remove(q) =~= m.remove(q).remove(c)); }
}
proof fn total_insert(m: Map<Seq<char>, Reservation>, f: spec_fn(Seq<char>, Reservation) -> nat, q: Seq<char>, r: Reservation)
    ensures total(m.insert(q, r), f) == f(q, r) + total(m, f) - (if m.contains_key(q) { f(q, m[q]) as int } else { 0 })
{
    total_remove(m.insert(q, r), f, q);
    if m.contains_key(q) { total_remove(m, f, q); assert(m.insert(q, r).remove(q) =~= m.remove(q)); } else { assert(m.insert(q, r).remove(q) =~= m); }
}
/// Dropping reservations that weigh nothing leaves the sum.
proof fn total_sifted(m: Map<Seq<char>, Reservation>, n: Map<Seq<char>, Reservation>, f: spec_fn(Seq<char>, Reservation) -> nat)
    requires n.submap_of(m), forall|q: Seq<char>| #[trigger] m.contains_key(q) && !n.contains_key(q) ==> f(q, m[q]) == 0
    ensures total(m, f) == total(n, f)
    decreases m.dom().len()
{
    if m.dom().len() > 0 {
        let q = m.dom().choose();
        assert(m.contains_key(q));
        if n.contains_key(q) {
            assert(n.dom().contains(q));
            total_remove(n, f, q); total_sifted(m.remove(q), n.remove(q), f);
        } else { total_sifted(m.remove(q), n, f); }
    } else {
        assert(n.dom() =~= Set::empty()) by { assert forall|q: Seq<char>| !n.dom().contains(q) by { if n.dom().contains(q) { assert(m.dom().contains(q)); } } }
    }
}
proof fn total_same(m: Map<Seq<char>, Reservation>, f: spec_fn(Seq<char>, Reservation) -> nat, g: spec_fn(Seq<char>, Reservation) -> nat)
    requires forall|q: Seq<char>| #[trigger] m.contains_key(q) ==> f(q, m[q]) == g(q, m[q])
    ensures total(m, f) == total(m, g)
    decreases m.dom().len()
{ if m.dom().len() > 0 { let q = m.dom().choose(); assert(m.contains_key(q)); total_same(m.remove(q), f, g); } }
proof fn total_le(m: Map<Seq<char>, Reservation>, f: spec_fn(Seq<char>, Reservation) -> nat, g: spec_fn(Seq<char>, Reservation) -> nat)
    requires forall|q: Seq<char>| #[trigger] m.contains_key(q) ==> f(q, m[q]) <= g(q, m[q])
    ensures total(m, f) <= total(m, g)
    decreases m.dom().len()
{ if m.dom().len() > 0 { let q = m.dom().choose(); assert(m.contains_key(q)); total_le(m.remove(q), f, g); } }

/// Housekeeping leaves a counter whose day is in time, and the reservations on it.
proof fn sweep_leaves(b: Book, today: u64, k: Seq<char>, skip: Set<Seq<char>>)
    requires counts(k, today)
    ensures b.swept(today).counter(k) == b.counter(k), b.swept_reservations(today).counter(k) == b.counter(k),
        total(b.swept_reservations(today).reservations, on_but(k, skip)) == total(b.reservations, on_but(k, skip)),
{
    let n = b.swept_reservations(today).reservations;
    assert forall|q: Seq<char>| #[trigger] b.reservations.contains_key(q) && !n.contains_key(q) implies on_but(k, skip)(q, b.reservations[q]) == 0 by {
        let r = b.reservations[q]; day_of_key(r.day, r.network@, r.asset@);
    }
    total_sifted(b.reservations, n, on_but(k, skip));
}
/// What one call does to counter `k` and the reservations on it, while its day is in time and it
/// covers them.
proof fn one_call(b: Book, call: Call<'_>, k: Seq<char>, skip: Set<Seq<char>>)
    requires counts(k, call.today()), b.counter(k) matches Some(c) && total(b.reservations, on(k)) <= c
    ensures ({
        let (a, q, r) = (call.after(b), call.quote(), b.reservations[call.quote()]);
        let (c, d) = (b.counter(k)->0, a.counter(k)->0);
        let (s, t) = (total(b.reservations, on_but(k, skip)), total(a.reservations, on_but(k, skip)));
        &&& a.counter(k) is Some
        &&& if call.takes(b) && call.is_on(k) {
            &&& d == c + call->attempt.amount@
            &&& t == s + if skip.contains(q) { 0 } else { call->attempt.amount@ as int }
            &&& !call.approved() ==> (call->limits.max_per_day matches Some(cap) ==> d <= cap@)
        } else if call.gives(b) && r.key() == k {
            &&& c >= r.amount@ && d == c - r.amount@
            &&& t == s - if skip.contains(q) { 0 } else { r.amount@ as int }
        } else { d == c && t == s }
    })
{
    let (today, q, f) = (call.today(), call.quote(), on_but(k, skip));
    sweep_leaves(b, today, k, skip); sweep_leaves(b, today, k, Set::empty());
    let n = b.swept_reservations(today).reservations;
    let r = b.reservations[q];
    if call.takes(b) {
        let a = call->attempt;
        total_insert(n, f, q, a.reservation());
        decimal_reads((b.swept(today).counter(a.key())->0 + a.amount@) as nat);
        assert(a.reservation().key() == a.key());
    } else if n.contains_key(q) {
        assert(n[q] == r);
        assert forall|h: u32| #[trigger] f(q, Reservation { holders: h, ..r }) == f(q, r) by { assert(Reservation { holders: h, ..r }.key() == r.key()); }
        if call.gives(b) {
            total_remove(n, f, q); total_remove(n, on(k), q);
            if r.key() == k { decimal_reads((b.counter(k)->0 - r.amount@) as nat); }
            else if b.counters.contains_key(r.key()) { }
        } else if call is Release { total_insert(n, f, q, Reservation { holders: (r.holders - 1) as u32, ..r }); }
        else if call.allowed(b) {
            let h = r.holders;
            total_insert(n, f, q, Reservation { holders: if h == u32::MAX { h } else { (h + 1) as u32 }, ..r });
        }
    }
}

// The theorems

/// THEOREM. The daily limit. Take a counter `k`, that is a day, network and asset, and a book in which
/// it covers what is reserved on it, which is at most `m`: a new file is one. Then any attempts at any quotes, with any
/// limits, flags and approvals, and any releases, in any order. If every attempt on `k` without an
/// approval was made under a `max_per_day` of at most `m`, then what was reserved on `k` without an
/// approval, and not given back, is never more than `m`. That holds if the clock did not go back far:
/// no attempt on `k` comes after a call made more than two days past the day of `k`.
pub(in crate::policy) proof fn daily_limit(b: Book, calls: Seq<Call<'_>>, k: Seq<char>, m: nat)
    requires
        day_of(k) is Some, b.counter(k) matches Some(c) && total(b.reservations, on(k)) <= c, total(b.reservations, on(k)) <= m,
        forall|j: int| 0 <= j < calls.len() && (#[trigger] calls[j]).is_on(k) && !calls[j].approved() ==> (calls[j]->limits.max_per_day matches Some(cap) && cap@ <= m),
        forall|i: int, j: int| 0 <= i < j < calls.len() && (#[trigger] calls[j]).is_on(k) ==> counts(k, (#[trigger] calls[i]).today()),
    ensures spent(b, calls, k, false) <= m
    decreases calls.len()
{
    if calls.len() > 0 {
        let (call, earlier) = (calls.last(), calls.drop_last());
        assert forall|j: int| 0 <= j < earlier.len() implies #[trigger] earlier[j] == calls[j] by {}
        daily_limit(b, earlier, k, m);
        let now = run(b, earlier);
        if call.takes(now) && call.is_on(k) && !call.approved() {
            let skip = by_approval(b, earlier);
            assert forall|i: int| 0 <= i < earlier.len() implies counts(k, (#[trigger] earlier[i]).today()) by { assert(calls[calls.len() - 1].is_on(k)); assert(earlier[i] == calls[i]); }
            in_step(b, earlier, k);
            let a = call->attempt; day_of_key(a.day, a.network@, a.asset@);
            one_call(now, call, k, skip);
            total_le(now.reservations, on_but(k, skip), on(k));
        }
    }
}
/// While the day of `k` is in time, the counter, the reservations on it and what was spent move
/// together.
proof fn in_step(b: Book, calls: Seq<Call<'_>>, k: Seq<char>)
    requires b.counter(k) matches Some(c) && total(b.reservations, on(k)) <= c,
        forall|i: int| 0 <= i < calls.len() ==> counts(k, (#[trigger] calls[i]).today()),
    ensures ({
        let a = run(b, calls);
        &&& a.counter(k) is Some
        &&& a.counter(k)->0 - total(a.reservations, on(k)) == b.counter(k)->0 - total(b.reservations, on(k))
        &&& spent(b, calls, k, true) == total(a.reservations, on(k))
        &&& spent(b, calls, k, false) == total(a.reservations, on_but(k, by_approval(b, calls)))
    })
    decreases calls.len()
{
    if calls.len() > 0 {
        let (call, earlier) = (calls.last(), calls.drop_last());
        assert forall|i: int| 0 <= i < earlier.len() implies counts(k, (#[trigger] earlier[i]).today()) by { assert(earlier[i] == calls[i]); }
        in_step(b, earlier, k);
        assert(calls[calls.len() - 1] == call);
        let (now, was, skip) = (run(b, earlier), by_approval(b, earlier), by_approval(b, calls));
        one_call(now, call, k, Set::empty());
        if call.takes(now) {
            // The quote had no reservation, so whether it counts as approved made no difference.
            let n = now.swept(call.today());
            sweep_leaves(now, call.today(), k, was); sweep_leaves(now, call.today(), k, skip);
            total_same(n.reservations, on_but(k, was), on_but(k, skip));
        }
        one_call(now, call, k, skip);
    }
}
/// THEOREM. The books balance. Take a counter `k` and a book in which it covers what is reserved on it,
/// and any calls in any order, all while the day of `k` is in time, that is made no more than two days
/// after it. Then the counter has gone up by what was reserved on `k` and not given back, and what it
/// has beyond the reservations still on file is what it had beyond them at the start. So if it began
/// at zero, it is their sum.
pub(in crate::policy) proof fn books_balance(b: Book, calls: Seq<Call<'_>>, k: Seq<char>)
    requires b.counter(k) matches Some(c) && total(b.reservations, on(k)) <= c,
        forall|i: int| 0 <= i < calls.len() ==> counts(k, (#[trigger] calls[i]).today()),
    ensures ({
        let a = run(b, calls);
        &&& a.counter(k) matches Some(c) && c - b.counter(k)->0 == spent(b, calls, k, true) - total(b.reservations, on(k))
        &&& a.counter(k)->0 - total(a.reservations, on(k)) == b.counter(k)->0 - total(b.reservations, on(k))
        &&& b.counter(k) == Some(0nat) ==> a.counter(k) == Some(total(a.reservations, on(k)))
    })
{ in_step(b, calls, k); }

/// THEOREM. A release is about its own quote. No other reservation changes, except that those of days
/// out of time go. No other counter changes. If somebody else still holds the quote, no counter
/// changes at all and the reservation stays. If not, the reservation goes and its counter, if it covers
/// it, goes down by exactly its amount: so a second release finds nothing to give back.
pub(in crate::policy) proof fn a_release_is_its_own(b: Book, q: Seq<char>, today: u64)
    ensures ({
        let (a, r) = (b.released(q, today), b.reservations[q]);
        let held = b.reservations.contains_key(q) && in_time(r.day as int, today as int);
        &&& forall|o: Seq<char>| o != q ==> #[trigger] a.reservations.contains_key(o) == (b.reservations.contains_key(o) && in_time(b.reservations[o].day as int, today as int))
        &&& forall|o: Seq<char>| o != q && #[trigger] a.reservations.contains_key(o) ==> a.reservations[o] == b.reservations[o]
        &&& forall|k: Seq<char>| !(held && k == r.key()) ==> #[trigger] a.counter(k) == b.counter(k)
        &&& !held || r.holders > 1 ==> a.counters == b.counters
        &&& held && r.holders > 1 ==> a.reservations.contains_key(q) && a.reservations[q] == Reservation { holders: (r.holders - 1) as u32, ..r }
        &&& held && r.holders <= 1 ==> !a.reservations.contains_key(q)
            && (b.counter(r.key()) matches Some(c) ==> c >= r.amount@ ==> a.counter(r.key()) == Some((c - r.amount@) as nat))
            && a.released(q, today) == a
    })
{
    let (a, r) = (b.released(q, today), b.reservations[q]);
    if b.reservations.contains_key(q) && in_time(r.day as int, today as int) && r.holders <= 1 {
        if b.counter(r.key()) matches Some(c) && c >= r.amount@ { decimal_reads((b.counter(r.key())->0 - r.amount@) as nat); }
        assert(a.released(q, today).reservations =~= a.reservations);
    }
}
/// THEOREM. A retry is free, and no attempt's failure frees what another holds. Take a quote without a
/// reservation, fewer than `u32::MAX` calls about any quotes, no one of them more than two days after
/// another. Then the quote has a reservation just when some attempt at it was allowed and has not let go,
/// and its holders are the number of those. An attempt while there is one spends nothing new: it
/// changes no counter, housekeeping apart, and not what the reservation is for. (`a_release_is_its_own` says that a release changes none while others hold.)
pub(in crate::policy) proof fn who_holds(b: Book, calls: Seq<Call<'_>>, q: Seq<char>)
    requires !b.reservations.contains_key(q), calls.len() < u32::MAX,
        forall|i: int, j: int| 0 <= i < calls.len() && 0 <= j < calls.len() ==> in_time((#[trigger] calls[i]).today() as int, (#[trigger] calls[j]).today() as int),
    ensures ({
        let a = run(b, calls);
        &&& a.reservations.contains_key(q) <==> claims(b, calls, q) > 0
        &&& a.reservations.contains_key(q) ==> a.reservations[q].holders == claims(b, calls, q)
        &&& calls.len() > 0 ==> ({
            let (call, now) = (calls.last(), run(b, calls.drop_last()));
            call.quote() == q && call is Reserve && claims(b, calls.drop_last(), q) > 0 ==> !call.takes(now) && a.counters == now.swept(call.today()).counters
                && a.reservations[q].amount == now.reservations[q].amount && a.reservations[q].key() == now.reservations[q].key()
        })
    })
{ holders_count(b, calls, q); if calls.len() > 0 { holders_count(b, calls.drop_last(), q); } }
proof fn holders_count(b: Book, calls: Seq<Call<'_>>, q: Seq<char>)
    requires !b.reservations.contains_key(q), calls.len() < u32::MAX,
        forall|i: int, j: int| 0 <= i < calls.len() && 0 <= j < calls.len() ==> in_time((#[trigger] calls[i]).today() as int, (#[trigger] calls[j]).today() as int),
    ensures ({
        let a = run(b, calls);
        &&& claims(b, calls, q) <= calls.len()
        &&& a.reservations.contains_key(q) <==> claims(b, calls, q) > 0
        &&& a.reservations.contains_key(q) ==> a.reservations[q].holders == claims(b, calls, q)
            && exists|i: int| 0 <= i < calls.len() && (#[trigger] calls[i]).today() == a.reservations[q].day
        &&& calls.len() > 0 && run(b, calls.drop_last()).reservations.contains_key(q) ==> in_time(run(b, calls.drop_last()).reservations[q].day as int, calls.last().today() as int)
    })
    decreases calls.len()
{
    if calls.len() > 0 {
        let (call, earlier) = (calls.last(), calls.drop_last());
        assert forall|i: int, j: int| 0 <= i < earlier.len() && 0 <= j < earlier.len() implies in_time((#[trigger] earlier[i]).today() as int, (#[trigger] earlier[j]).today() as int) by { assert(earlier[i] == calls[i] && earlier[j] == calls[j]); }
        holders_count(b, earlier, q);
        let (now, a) = (run(b, earlier), run(b, calls));
        assert(calls[calls.len() - 1] == call);
        if now.reservations.contains_key(q) {
            let i = choose|i: int| 0 <= i < earlier.len() && (#[trigger] earlier[i]).today() == now.reservations[q].day;
            assert(earlier[i] == calls[i]);
            assert(in_time(calls[i].today() as int, calls[calls.len() - 1].today() as int));
            if a.reservations.contains_key(q) && a.reservations[q].day == now.reservations[q].day { assert(calls[i].today() == a.reservations[q].day); }
        }
    }
}
/// THEOREM. A real network is never paid on unless it is listed. After any calls, a reservation on a
/// network that is not a mock one was there at the start, or was taken by an attempt under limits that
/// list that network, whatever the profile, flags and approvals.
pub(in crate::policy) proof fn only_listed(b: Book, calls: Seq<Call<'_>>, q: Seq<char>)
    requires run(b, calls).reservations.contains_key(q), !is_mock(run(b, calls).reservations[q].network@)
    ensures ({
        let r = run(b, calls).reservations[q];
        ||| b.reservations.contains_key(q) && b.reservations[q].network@ == r.network@
        ||| exists|i: int| 0 <= i < calls.len() && (#[trigger] calls[i] matches Call::Reserve { limits, attempt } && attempt.quote_id@ == q
                && attempt.network@ == r.network@ && lists(limits.allowed_networks@, r.network@))
    })
    decreases calls.len()
{
    if calls.len() > 0 {
        let (call, earlier) = (calls.last(), calls.drop_last());
        let now = run(b, earlier);
        assert(calls[calls.len() - 1] == call);
        if !(call.takes(now) && call.quote() == q) {
            only_listed(b, earlier, q);
            assert forall|i: int| 0 <= i < earlier.len() implies #[trigger] earlier[i] == calls[i] by {}
        }
    }
}

/// THEOREM. The theorems above are about the code. `reserve` and `release`, called in any order on any
/// well-formed maps, leave the book that `run` says, and leave the maps well-formed.
fn any_calls(counters: &mut BTreeMap<String, String>, reservations: &mut BTreeMap<String, Reservation>, calls: Vec<Call<'_>>)
    requires well_formed(old(counters)), well_formed(old(reservations))
    ensures well_formed(final(counters)), well_formed(final(reservations)),
        book(*final(counters), *final(reservations)) == run(book(*old(counters), *old(reservations)), calls@),
{
    let ghost all = calls@;
    let ghost start = book(*counters, *reservations);
    assert(all.take(0) =~= Seq::empty());
    for call in it: calls
        invariant well_formed(counters), well_formed(reservations), it.seq() == all,
            book(*counters, *reservations) == run(start, all.take(it.index() as int)),
    {
        let ghost n = it.index() as int;
        match call {
            Call::Reserve { limits, attempt } => { reserve(counters, reservations, &limits, attempt); }
            Call::Release { quote_id, today } => { release(counters, reservations, quote_id, today); }
        }
        proof { assert(all.take(n + 1).drop_last() =~= all.take(n)); assert(all.take(n + 1).last() == call); }
    }
    assert(all.take(all.len() as int) =~= all);
}
/// The conditions of the theorems can be met: a new policy file, and one day of any calls.
fn one_day(calls: Vec<Call<'_>>, day: u64, network: &str, asset: &str, cap: AtomicAmount)
    requires calls@.len() < u32::MAX, forall|i: int| 0 <= i < calls@.len() ==> (#[trigger] calls@[i]).today() == day,
        forall|i: int| 0 <= i < calls@.len() ==> (#[trigger] calls@[i] matches Call::Reserve { limits, .. } ==> limits.max_per_day == Some(cap)),
{
    let (mut counters, mut reservations) = (BTreeMap::new(), BTreeMap::new());
    let ghost (b, k) = (book(counters, reservations), key_text(day as nat, network@, asset@));
    proof {
        texts_at(counters@); texts_at(reservations@); day_of_key(day, network@, asset@);
        assert forall|q: Seq<char>| !#[trigger] b.reservations.contains_key(q) by {}
        assert(b.reservations.dom() =~= Set::empty()); assert(b.counter(k) == Some(0nat));
        daily_limit(b, calls@, k, cap@ as nat); books_balance(b, calls@, k); who_holds(b, calls@, "q"@);
        assert(spent(b, calls@, k, false) <= cap@);
    }
    any_calls(&mut counters, &mut reservations, calls);
    assert(book(counters, reservations).counter(k) == Some(total(book(counters, reservations).reservations, on(k))));
}
}
