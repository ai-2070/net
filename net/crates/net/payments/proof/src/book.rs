//! What the two maps of the policy file mean, and what an attempt and a release do to them. A child
//! of `policy::ledger`, so that it can read private items; nothing in Net calls it. Nothing here is
//! assumed.
use super::*;
pub(super) use crate::core::units::*;
pub(super) use crate::models::*;
use std::alloc::Global;
use vstd::laws_cmp::*;
pub(super) use vstd::std_specs::btree::*;
pub(super) use vstd::std_specs::cmp::{OrdSpec, PartialEqSpec, PartialOrdSpec};

#[path = "limits.rs"]
mod limits;

verus! {
// The types themselves are as they are: only their `derive`s, serde's among them, are not read.
#[verifier::external_type_specification]
pub struct ExSpendLimits(SpendLimits);
#[verifier::external_type_specification]
pub struct ExReservation(Reservation);

// Texts and days

pub(in crate::policy) open spec fn bar() -> Seq<char> { seq!['|'] }
pub(in crate::policy) open spec fn key_text(day: nat, network: Seq<char>, asset: Seq<char>) -> Seq<char> {
    decimal(day) + (bar() + (network + (bar() + asset)))
}
/// The text up to the first `|`, or all of it.
pub(in crate::policy) open spec fn before_bar(s: Seq<char>) -> Seq<char> decreases s.len() {
    if s.len() == 0 || s[0] == '|' { Seq::empty() } else { seq![s[0]] + before_bar(s.drop_first()) }
}
/// The day a counter key starts with, as `u64: FromStr` reads it: it takes a `+` and leading zeros.
pub(in crate::policy) open spec fn day_of(key: Seq<char>) -> Option<u64> {
    let head = before_bar(key);
    let digits = if head.len() > 1 && head[0] == '+' { head.drop_first() } else { head };
    if digits.len() > 0 && all_digits(digits) && value(digits) <= u64::MAX { Some(value(digits) as u64) } else { None }
}
/// `day` is not more than two days before `today`.
pub(in crate::policy) open spec fn in_time(day: int, today: int) -> bool { day + 2 >= today }
pub(in crate::policy) open spec fn counts(key: Seq<char>, today: u64) -> bool { day_of(key) matches Some(d) && in_time(d as int, today as int) }
pub(in crate::policy) open spec fn is_mock(network: Seq<char>) -> bool { network.len() >= 5 && network.take(5) =~= seq!['m', 'o', 'c', 'k', ':'] }
pub(in crate::policy) open spec fn lists(list: Seq<String>, text: Seq<char>) -> bool { exists|i: int| 0 <= i < list.len() && (#[trigger] list[i])@ == text }

pub(in crate::policy) proof fn head_is(p: Seq<char>, rest: Seq<char>)
    requires forall|i: int| 0 <= i < p.len() ==> #[trigger] p[i] != '|'
    ensures before_bar(p + (bar() + rest)) == p
    decreases p.len()
{
    let s = p + (bar() + rest);
    if p.len() > 0 {
        assert(s.drop_first() =~= p.drop_first() + (bar() + rest));
        assert forall|i: int| 0 <= i < p.drop_first().len() implies #[trigger] p.drop_first()[i] != '|' by { assert(p[i + 1] != '|'); }
        head_is(p.drop_first(), rest);
        assert(s[0] == p[0]);
        assert(seq![p[0]] + p.drop_first() =~= p);
    } else { assert(s[0] == '|'); assert(before_bar(s) =~= p); }
}
pub(in crate::policy) proof fn day_of_key(day: u64, network: Seq<char>, asset: Seq<char>)
    ensures day_of(key_text(day as nat, network, asset)) == Some(day), before_bar(key_text(day as nat, network, asset)) == decimal(day as nat)
{
    decimal_reads(day as nat);
    let d = decimal(day as nat);
    assert forall|i: int| 0 <= i < d.len() implies #[trigger] d[i] != '|' by { assert(is_digit(d[i])); }
    head_is(d, network + (bar() + asset));
    assert(is_digit(d[0]));
}
/// THEOREM. Two different days, networks or assets never share a counter, if a network has no `|`,
/// which CAIP-2 rules out. An asset may have one.
pub(in crate::policy) proof fn keys_do_not_collide(d1: u64, n1: Seq<char>, a1: Seq<char>, d2: u64, n2: Seq<char>, a2: Seq<char>)
    requires key_text(d1 as nat, n1, a1) == key_text(d2 as nat, n2, a2), !n1.contains('|'), !n2.contains('|')
    ensures d1 == d2, n1 == n2, a1 == a2
{
    day_of_key(d1, n1, a1); day_of_key(d2, n2, a2);
    let (k, m) = (key_text(d1 as nat, n1, a1), decimal(d1 as nat).len() as int);
    assert(d1 == d2);
    let (t1, t2) = (n1 + (bar() + a1), n2 + (bar() + a2));
    assert(k.skip(m + 1) =~= t1); assert(k.skip(m + 1) =~= t2);
    assert forall|i: int| 0 <= i < n1.len() implies #[trigger] n1[i] != '|' by { assert(n1.contains(n1[i])); }
    assert forall|i: int| 0 <= i < n2.len() implies #[trigger] n2[i] != '|' by { assert(n2.contains(n2[i])); }
    head_is(n1, a1); head_is(n2, a2);
    assert(t1.skip(n1.len() as int + 1) =~= a1); assert(t1.skip(n1.len() as int + 1) =~= a2);
}

// The book: the two maps, by the characters of their keys

pub(in crate::policy) ghost struct Book {
    /// Counter key to the text of the total.
    pub counters: Map<Seq<char>, Seq<char>>,
    pub reservations: Map<Seq<char>, Reservation>,
}
pub(in crate::policy) enum Answer { Allowed, Ask, Denied }
impl Reservation {
    pub(in crate::policy) open spec fn key(self) -> Seq<char> { key_text(self.day as nat, self.network@, self.asset@) }
}
impl Attempt<'_> {
    pub(in crate::policy) open spec fn key(self) -> Seq<char> { key_text(self.day as nat, self.network@, self.asset@) }
    /// The reservation it takes, if it takes one.
    pub(in crate::policy) open spec fn reservation(self) -> Reservation {
        Reservation { day: self.day, network: *self.network, asset: *self.asset, amount: self.amount, holders: 1, payload_b64: None }
    }
}
impl Verdict {
    /// What a caller of the policy sees of it.
    pub(in crate::policy) open spec fn answer(self) -> Answer {
        match self {
            Verdict::Allowed => Answer::Allowed,
            Verdict::NetworkNotEnabled | Verdict::CounterCorrupt(_) | Verdict::CounterOverflow => Answer::Denied,
            _ => Answer::Ask,
        }
    }
}
/// The policy on the attempt by itself. `None`: nothing against it.
pub(in crate::policy) open spec fn policy(l: SpendLimits, a: Attempt<'_>) -> Option<Answer> {
    let (mock, listed) = (is_mock(a.network@), lists(l.allowed_networks@, a.network@));
    if !mock && !listed { Some(Answer::Denied) }
    else if a.approved { None }
    else if mock && (!a.mock_auto_allowed || (l.allowed_networks@.len() > 0 && !listed)) { Some(Answer::Ask) }
    else if l.allowed_assets@.len() > 0 && !lists(l.allowed_assets@, a.asset_id@) { Some(Answer::Ask) }
    else if l.max_per_call matches Some(cap) && a.amount@ > cap@ { Some(Answer::Ask) }
    else { None }
}
/// The whole decision, on a book that housekeeping has been through.
pub(in crate::policy) open spec fn answer(b: Book, l: SpendLimits, a: Attempt<'_>) -> Answer {
    match policy(l, a) {
        Some(answer) => answer,
        None => if b.reservations.contains_key(a.quote_id@) { Answer::Allowed } else {
            match b.counter(a.key()) {
                None => Answer::Denied,
                Some(spent) => if spent + a.amount@ > u128::MAX { Answer::Denied }
                    else if !a.approved && (l.max_per_day matches Some(cap) && spent + a.amount@ > cap@) { Answer::Ask }
                    else { Answer::Allowed },
            }
        },
    }
}
impl Book {
    /// The total of a counter: 0 if there is none, `None` if its text is not an amount.
    pub(in crate::policy) open spec fn counter(self, k: Seq<char>) -> Option<nat> {
        if self.counters.contains_key(k) { match amount(self.counters[k]) { Some(v) => Some(v as nat), None => None } } else { Some(0) }
    }
    pub(in crate::policy) open spec fn swept_reservations(self, today: u64) -> Book {
        Book { reservations: self.reservations.filter_keys(|q: Seq<char>| in_time(self.reservations[q].day as int, today as int)), ..self }
    }
    pub(in crate::policy) open spec fn swept(self, today: u64) -> Book {
        Book { counters: self.counters.filter_keys(|k: Seq<char>| counts(k, today)), ..self.swept_reservations(today) }
    }
    pub(in crate::policy) open spec fn held(self, q: Seq<char>, holders: u32) -> Book {
        Book { reservations: self.reservations.insert(q, Reservation { holders, ..self.reservations[q] }), ..self }
    }
    /// After one attempt.
    pub(in crate::policy) open spec fn reserved(self, l: SpendLimits, a: Attempt<'_>) -> Book {
        let (b, q) = (self.swept(a.day), a.quote_id@);
        if answer(b, l, a) != Answer::Allowed { b }
        else if b.reservations.contains_key(q) {
            let h = b.reservations[q].holders;
            b.held(q, if h == u32::MAX { h } else { (h + 1) as u32 })
        } else {
            b.reserved_now(a)
        }
    }
    /// The amount goes on the counter, and the reservation on file.
    pub(in crate::policy) open spec fn reserved_now(self, a: Attempt<'_>) -> Book {
        Book {
            counters: self.counters.insert(a.key(), decimal((self.counter(a.key())->0 + a.amount@) as nat)),
            reservations: self.reservations.insert(a.quote_id@, a.reservation()),
        }
    }
    /// After one release.
    pub(in crate::policy) open spec fn released(self, q: Seq<char>, today: u64) -> Book {
        let b = self.swept_reservations(today);
        if !b.reservations.contains_key(q) { b } else {
            let r = b.reservations[q];
            if r.holders > 1 { b.held(q, (r.holders - 1) as u32) } else { b.released_now(q) }
        }
    }
    /// The amount comes off its counter, down to 0 at least, and the reservation goes.
    pub(in crate::policy) open spec fn released_now(self, q: Seq<char>) -> Book {
        let r = self.reservations[q];
        Book {
            counters: if self.counters.contains_key(r.key()) && amount(self.counters[r.key()]) is Some {
                let now = amount(self.counters[r.key()])->0;
                self.counters.insert(r.key(), decimal(if now >= r.amount@ { (now - r.amount@) as nat } else { 0 }))
            } else { self.counters },
            reservations: self.reservations.remove(q),
        }
    }
}

// From the maps to the book

pub(in crate::policy) open spec fn well_formed<V>(m: &BTreeMap<String, V>) -> bool { btree_map_inv(m) }
/// No two keys with the same characters.
pub(in crate::policy) open spec fn distinct<V>(m: Map<String, V>) -> bool {
    forall|a: String, b: String| #[trigger] m.contains_key(a) && #[trigger] m.contains_key(b) && a@ == b@ ==> a == b
}
#[verifier::opaque]
pub(in crate::policy) open spec fn texts<V>(m: Map<String, V>) -> Map<Seq<char>, V> {
    Map::new(m.dom().map(|k: String| k@), |s: Seq<char>| m[choose|k: String| #[trigger] m.contains_key(k) && k@ == s])
}
pub(in crate::policy) open spec fn chars(m: Map<Seq<char>, String>) -> Map<Seq<char>, Seq<char>> { m.map_values(|v: String| v@) }
pub(in crate::policy) open spec fn book(counters: BTreeMap<String, String>, reservations: BTreeMap<String, Reservation>) -> Book {
    Book { counters: chars(texts(counters@)), reservations: texts(reservations@) }
}

/// Two strings compare as equal just when their characters are the same.
pub(in crate::policy) proof fn use_strings()
    ensures obeys_cmp::<String>(), obeys_cmp::<&String>(), key_obeys_cmp_spec::<String>(), borrowed_key_ordering_matches::<String, String>(),
        forall|a: String, b: String| (#[trigger] a.cmp_spec(&b) is Equal) <==> a@ == b@,
{
    broadcast use {strings_order, lemma_ref_obeys_cmp_spec, axiom_key_obeys_cmp_spec_meaning};
    assert(obeys_cmp::<String>());
    reveal(obeys_cmp_ord); reveal(obeys_cmp_partial_ord); reveal(obeys_partial_cmp_spec_properties);
    assert forall|a: String, b: String| (#[trigger] a.cmp_spec(&b) is Equal) <==> a@ == b@ by {
        assert(a.partial_cmp_spec(&b) == Some(a.cmp_spec(&b)));
        assert(a.eq_spec(&b) <==> a@ == b@);
    }
}
pub(in crate::policy) broadcast proof fn wf_distinct<V>(m: &BTreeMap<String, V>)
    requires #[trigger] btree_map_inv(m) ensures distinct(m@)
{ use_strings(); }
/// `texts` of a map with distinct keys, by what it has at each.
pub(in crate::policy) proof fn texts_at<V>(m: Map<String, V>)
    requires distinct(m)
    ensures forall|k: String| #[trigger] m.contains_key(k) ==> texts(m).contains_key(k@) && texts(m)[k@] == m[k],
        forall|s: Seq<char>| #[trigger] texts(m).contains_key(s) ==> exists|k: String| #[trigger] m.contains_key(k) && k@ == s,
{
    reveal(texts);
    let f = |k: String| k@;
    assert forall|k: String| #[trigger] m.contains_key(k) implies texts(m).contains_key(k@) && texts(m)[k@] == m[k] by {
        assert(m.dom().contains(k)); assert(m.dom().map(f).contains(f(k)));
        let c = choose|c: String| #[trigger] m.contains_key(c) && c@ == k@;
        assert(m.contains_key(c) && c@ == k@); assert(c == k);
    }
    assert forall|s: Seq<char>| #[trigger] texts(m).contains_key(s) implies exists|k: String| #[trigger] m.contains_key(k) && k@ == s by {
        assert(m.dom().map(f).contains(s));
        let k = choose|k: String| m.dom().contains(k) && f(k) == s; assert(m.contains_key(k));
    }
}
pub(in crate::policy) proof fn put<V>(m: Map<String, V>, k: String, v: V)
    requires distinct(m), forall|o: String| #[trigger] m.contains_key(o) && o@ == k@ ==> o == k
    ensures distinct(m.insert(k, v)), texts(m.insert(k, v)) == texts(m).insert(k@, v)
{
    let n = m.insert(k, v);
    texts_at(m); texts_at(n);
    assert(texts(n) =~= texts(m).insert(k@, v)) by {
        assert forall|s: Seq<char>| #[trigger] texts(n).contains_key(s) <==> texts(m).insert(k@, v).contains_key(s) by {
            if texts(n).contains_key(s) { let o = choose|o: String| #[trigger] n.contains_key(o) && o@ == s; if o != k { assert(m.contains_key(o)); } }
            if s == k@ { assert(n.contains_key(k)); } else if texts(m).contains_key(s) { let o = choose|o: String| #[trigger] m.contains_key(o) && o@ == s; assert(n.contains_key(o)); }
        }
        assert forall|s: Seq<char>| #[trigger] texts(n).contains_key(s) implies texts(n)[s] == texts(m).insert(k@, v)[s] by {
            let o = choose|o: String| #[trigger] n.contains_key(o) && o@ == s; if o != k { assert(m.contains_key(o)); if s == k@ { } }
        }
    }
}
pub(in crate::policy) proof fn take_out<V>(m: Map<String, V>, k: String)
    requires distinct(m), m.contains_key(k)
    ensures distinct(m.remove(k)), texts(m.remove(k)) == texts(m).remove(k@)
{
    let n = m.remove(k);
    texts_at(m); texts_at(n);
    assert forall|s: Seq<char>| #[trigger] texts(n).contains_key(s) <==> texts(m).remove(k@).contains_key(s) by {
        if texts(n).contains_key(s) { let o = choose|o: String| #[trigger] n.contains_key(o) && o@ == s; assert(m.contains_key(o)); }
        if s != k@ && texts(m).contains_key(s) { let o = choose|o: String| #[trigger] m.contains_key(o) && o@ == s; assert(n.contains_key(o)); }
    }
    assert forall|s: Seq<char>| #[trigger] texts(n).contains_key(s) implies texts(n)[s] == texts(m).remove(k@)[s] by {
        let o = choose|o: String| #[trigger] n.contains_key(o) && o@ == s; assert(m.contains_key(o));
    }
    assert(texts(n) =~= texts(m).remove(k@));
}
// What the operations of a well-formed map do, by the characters of the keys
pub(in crate::policy) broadcast proof fn got<V>(m: &BTreeMap<String, V>, k: &String, r: Option<&V>)
    requires btree_map_inv(m), #[trigger] btree_map_get_ensures::<String, V, Global, String>(m, k, r)
    ensures match r { Some(v) => texts(m@).contains_key(k@) && texts(m@)[k@] == *v, None => !texts(m@).contains_key(k@) }
{ use_strings(); texts_at(m@); }
pub(in crate::policy) broadcast proof fn inserted<V>(m: &BTreeMap<String, V>, n: &BTreeMap<String, V>, k: String, v: V, r: Option<V>)
    requires btree_map_inv(m), #[trigger] btree_map_insert_ensures::<String, V, Global>(m, n, k, v, r)
    ensures btree_map_inv(n), texts(n@) == texts(m@).insert(k@, v)
{
    use_strings();
    if r is Some {
        let o = choose|o: String| #[trigger] m@.contains_key(o) && k.cmp_spec(&o) is Equal && n@ == m@.insert(o, v);
        put(m@, o, v);
    } else { put(m@, k, v); }
}
pub(in crate::policy) broadcast proof fn removed<V>(m: &BTreeMap<String, V>, n: &BTreeMap<String, V>, k: &String, r: Option<V>)
    requires btree_map_inv(m), #[trigger] btree_map_remove_ensures::<String, V, Global, String>(m, n, k, r)
    ensures btree_map_inv(n), texts(n@) == texts(m@).remove(k@),
        match r { Some(v) => texts(m@).contains_key(k@) && texts(m@)[k@] == v, None => !texts(m@).contains_key(k@) && texts(n@) == texts(m@) }
{
    use_strings(); texts_at(m@);
    if r is Some {
        let o = choose|o: String| #[trigger] m@.contains_key(o) && k.cmp_spec(&o) is Equal && n@ == m@.remove(o);
        take_out(m@, o);
    } else { assert(texts(m@).remove(k@) =~= texts(m@)); }
}
pub(in crate::policy) broadcast proof fn changed<V>(m: &BTreeMap<String, V>, n: &BTreeMap<String, V>, k: &String, r: Option<(V, V)>)
    requires btree_map_inv(m), #[trigger] btree_map_get_mut_ensures::<String, V, Global, String>(m, n, k, r)
    ensures btree_map_inv(n),
        match r {
            Some((was, now)) => texts(m@).contains_key(k@) && texts(m@)[k@] == was && texts(n@) == texts(m@).insert(k@, now),
            None => !texts(m@).contains_key(k@) && n@ == m@,
        }
{
    use_strings(); texts_at(m@);
    if let Some((was, now)) = r {
        let o = choose|o: String| #[trigger] m@.contains_key(o) && k.cmp_spec(&o) is Equal && m@[o] == was && n@ == m@.insert(o, now);
        put(m@, o, now);
    }
}
pub(in crate::policy) broadcast group map_steps { got, inserted, removed, changed }

/// `n` is what a `retain` by `keep` leaves of `m`.
pub(in crate::policy) proof fn sifted<V>(m: Map<String, V>, n: Map<String, V>, keep: spec_fn(Seq<char>, V) -> bool)
    requires distinct(m), n.dom().subset_of(m.dom()),
        forall|k: String| #[trigger] m.contains_key(k) ==> n.contains_key(k) == keep(k@, m[k]) && (n.contains_key(k) ==> n[k] == m[k]),
    ensures distinct(n), texts(n) == texts(m).filter_keys(|s: Seq<char>| keep(s, texts(m)[s])),
        n.dom().len() == m.dom().len() ==> n == m,
{
    assert forall|a: String, b: String| #[trigger] n.contains_key(a) && #[trigger] n.contains_key(b) && a@ == b@ implies a == b by { assert(m.contains_key(a) && m.contains_key(b)); }
    texts_at(m); texts_at(n);
    let f = texts(m).filter_keys(|s: Seq<char>| keep(s, texts(m)[s]));
    assert forall|s: Seq<char>| #[trigger] texts(n).contains_key(s) <==> f.contains_key(s) by {
        if texts(n).contains_key(s) { let o = choose|o: String| #[trigger] n.contains_key(o) && o@ == s; assert(m.contains_key(o)); }
        if f.contains_key(s) { assert(texts(m).contains_key(s)); let o = choose|o: String| #[trigger] m.contains_key(o) && o@ == s; assert(n.contains_key(o)); }
    }
    assert forall|s: Seq<char>| #[trigger] texts(n).contains_key(s) implies texts(n)[s] == f[s] by {
        let o = choose|o: String| #[trigger] n.contains_key(o) && o@ == s; assert(m.contains_key(o));
    }
    assert(texts(n) =~= f);
    if n.dom().len() == m.dom().len() {
        vstd::set_lib::lemma_subset_equality(n.dom(), m.dom());
        assert forall|k: String| m.contains_key(k) implies n[k] == m[k] by { assert(n.dom().contains(k)); }
        assert(n =~= m);
    }
}
pub(in crate::policy) proof fn swept_counters(m: BTreeMap<String, String>, n: BTreeMap<String, String>, today: u64)
    requires distinct(m@), n@.dom().subset_of(m@.dom()),
        forall|k: String| #[trigger] m@.contains_key(k) ==> n@.contains_key(k) == counts(k@, today) && (n@.contains_key(k) ==> n@[k] == m@[k]),
    ensures distinct(n@), chars(texts(n@)) == chars(texts(m@)).filter_keys(|k: Seq<char>| counts(k, today)),
        n@.dom().len() == m@.dom().len() ==> n@ == m@,
{
    let keep = |s: Seq<char>, v: String| counts(s, today);
    sifted(m@, n@, keep);
    assert(chars(texts(n@)) =~= chars(texts(m@)).filter_keys(|k: Seq<char>| counts(k, today)));
}
pub(in crate::policy) proof fn swept_reservations(m: BTreeMap<String, Reservation>, n: BTreeMap<String, Reservation>, today: u64)
    requires distinct(m@), n@.dom().subset_of(m@.dom()),
        forall|k: String| #[trigger] m@.contains_key(k) ==> n@.contains_key(k) == in_time(m@[k].day as int, today as int) && (n@.contains_key(k) ==> n@[k] == m@[k]),
    ensures distinct(n@), texts(n@) == texts(m@).filter_keys(|q: Seq<char>| in_time(texts(m@)[q].day as int, today as int)),
        n@.dom().len() == m@.dom().len() ==> n@ == m@,
{
    let keep = |s: Seq<char>, r: Reservation| in_time(r.day as int, today as int);
    sifted(m@, n@, keep);
    assert(texts(n@) =~= texts(m@).filter_keys(|q: Seq<char>| in_time(texts(m@)[q].day as int, today as int)));
}
}
