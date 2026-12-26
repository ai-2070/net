//! Sums over maps, and how many records satisfy a condition. Verus checks every lemma here.
use vstd::prelude::*;
use std::collections::HashMap;
verus! {
broadcast use {vstd::map::group_map_lemmas, vstd::set::group_set_lemmas};
/// What `w` gives for the values of `m`, added up.
pub open spec fn sum<K, V>(m: Map<K, V>, w: spec_fn(V) -> nat) -> nat decreases m.dom().len() {
    if m.dom().len() > 0 { let k = m.dom().choose(); w(m[k]) + sum(m.remove(k), w) } else { 0 }
}
pub proof fn sum_remove<K, V>(m: Map<K, V>, w: spec_fn(V) -> nat, k: K)
    requires m.contains_key(k)
    ensures sum(m, w) == w(m[k]) + sum(m.remove(k), w)
    decreases m.dom().len()
{
    let c = m.dom().choose();
    assert(m.dom().contains(k)); assert(m.dom().len() > 0);
    if c != k {
        sum_remove(m.remove(c), w, k); sum_remove(m.remove(k), w, c);
        assert(m.remove(c).remove(k) =~= m.remove(k).remove(c));
    }
}
pub proof fn sum_insert<K, V>(m: Map<K, V>, w: spec_fn(V) -> nat, k: K, v: V)
    ensures sum(m.insert(k, v), w) + (if m.contains_key(k) { w(m[k]) } else { 0 }) == w(v) + sum(m, w)
{
    sum_remove(m.insert(k, v), w, k);
    if m.contains_key(k) { sum_remove(m, w, k); assert(m.insert(k, v).remove(k) =~= m.remove(k)); }
    else { assert(m.insert(k, v).remove(k) =~= m); }
}
/// `n` is `m` with less in it: what each value lost is `lost` of it.
pub proof fn sum_split<K, V>(m: Map<K, V>, n: Map<K, V>, w: spec_fn(V) -> nat, lost: spec_fn(V) -> nat)
    requires n.dom().subset_of(m.dom()),
        forall|k: K| #[trigger] m.contains_key(k) ==> w(m[k]) == (if n.contains_key(k) { w(n[k]) } else { 0 }) + lost(m[k]),
    ensures sum(m, w) == sum(n, w) + sum(m, lost)
    decreases m.dom().len()
{
    if m.dom().len() > 0 {
        let k = m.dom().choose();
        assert(m.contains_key(k));
        if n.contains_key(k) { sum_remove(n, w, k); } else { assert(n.remove(k) =~= n); }
        assert forall|j: K| #[trigger] m.remove(k).contains_key(j) implies w(m.remove(k)[j]) == (if n.remove(k).contains_key(j) { w(n.remove(k)[j]) } else { 0 }) + lost(m.remove(k)[j])
            by { assert(m.contains_key(j)); }
        sum_split(m.remove(k), n.remove(k), w, lost);
    } else { assert(n =~= Map::empty()); }
}
pub proof fn sum_le<K, V>(m: Map<K, V>, w: spec_fn(V) -> nat, x: spec_fn(V) -> nat)
    requires forall|k: K| #[trigger] m.contains_key(k) ==> w(m[k]) <= x(m[k])
    ensures sum(m, w) <= sum(m, x)
    decreases m.dom().len()
{
    if m.dom().len() > 0 {
        let k = m.dom().choose();
        assert(m.contains_key(k));
        assert forall|j: K| #[trigger] m.remove(k).contains_key(j) implies w(m.remove(k)[j]) <= x(m.remove(k)[j]) by { assert(m.contains_key(j)); }
        sum_le(m.remove(k), w, x);
    }
}

pub open spec fn one<E>(p: spec_fn(E) -> bool) -> spec_fn(E) -> nat { |e: E| if p(e) { 1 } else { 0 } }
/// How many of one caller's records satisfy `p`.
pub open spec fn held<E>(m: Map<u64, E>, p: spec_fn(E) -> bool) -> nat { sum(m, one(p)) }
pub open spec fn holds<E>(p: spec_fn(E) -> bool) -> spec_fn(HashMap<u64, E>) -> nat { |inner: HashMap<u64, E>| held(inner@, p) }
/// How many of all callers' records satisfy `p`.
pub open spec fn tally<K, E>(m: Map<K, HashMap<u64, E>>, p: spec_fn(E) -> bool) -> nat { sum(m, holds(p)) }
pub open spec fn any<E>() -> spec_fn(E) -> bool { |e: E| true }
pub open spec fn both<E>(p: spec_fn(E) -> bool, q: spec_fn(E) -> bool) -> spec_fn(E) -> bool { |e: E| p(e) && q(e) }

pub proof fn held_any<E>(m: Map<u64, E>) ensures held(m, any()) == m.dom().len() decreases m.dom().len()
{ if m.dom().len() > 0 { let k = m.dom().choose(); assert(m.contains_key(k)); held_any(m.remove(k)); } }
pub proof fn held_le<E>(m: Map<u64, E>, p: spec_fn(E) -> bool, q: spec_fn(E) -> bool)
    requires forall|e: E| #[trigger] p(e) ==> q(e) ensures held(m, p) <= held(m, q)
{ sum_le(m, one(p), one(q)); }
pub proof fn tally_le<K, E>(m: Map<K, HashMap<u64, E>>, p: spec_fn(E) -> bool, q: spec_fn(E) -> bool)
    requires forall|e: E| #[trigger] p(e) ==> q(e) ensures tally(m, p) <= tally(m, q)
{
    assert forall|k: K| #[trigger] m.contains_key(k) implies holds(p)(m[k]) <= holds(q)(m[k]) by { held_le(m[k]@, p, q); }
    sum_le(m, holds(p), holds(q));
}
/// A condition and its opposite add up to all.
pub proof fn tally_two<K, E>(m: Map<K, HashMap<u64, E>>, p: spec_fn(E) -> bool, q: spec_fn(E) -> bool)
    requires forall|e: E| #[trigger] p(e) == !q(e)
    ensures tally(m, p) + tally(m, q) == tally(m, any())
    decreases m.dom().len()
{
    if m.dom().len() > 0 { let k = m.dom().choose(); held_two(m[k]@, p, q); tally_two(m.remove(k), p, q); }
}
proof fn held_two<E>(m: Map<u64, E>, p: spec_fn(E) -> bool, q: spec_fn(E) -> bool)
    requires forall|e: E| #[trigger] p(e) == !q(e)
    ensures held(m, p) + held(m, q) == held(m, any())
    decreases m.dom().len()
{ if m.dom().len() > 0 { let k = m.dom().choose(); assert(p(m[k]) == !q(m[k])); held_two(m.remove(k), p, q); } }

/// The same for a list.
pub open spec fn cnt<E>(s: Seq<E>, p: spec_fn(E) -> bool) -> nat decreases s.len()
{ if s.len() == 0 { 0 } else { one(p)(s[0]) + cnt(s.skip(1), p) } }
pub proof fn cnt_push<E>(s: Seq<E>, e: E, p: spec_fn(E) -> bool) ensures cnt(s.push(e), p) == cnt(s, p) + one(p)(e) decreases s.len()
{
    if s.len() > 0 { cnt_push(s.skip(1), e, p); assert(s.push(e).skip(1) =~= s.skip(1).push(e)); }
    else { assert(s.push(e).skip(1) =~= s); }
}
pub proof fn cnt_any<E>(s: Seq<E>) ensures cnt(s, any()) == s.len() decreases s.len()
{ if s.len() > 0 { cnt_any(s.skip(1)); } }
}
