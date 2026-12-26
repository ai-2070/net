//! Lemmas the proof uses. Verus checks every one; nothing here is assumed.
use vstd::prelude::*;
use bytes::Bytes;
verus! {
/// How many of `0..n` satisfy `f`.
pub open spec fn count(f: spec_fn(int) -> bool, n: nat) -> nat decreases n {
    if n == 0 { 0 } else { count(f, (n - 1) as nat) + if f(n - 1) { 1nat } else { 0 } }
}
pub proof fn count_le(f: spec_fn(int) -> bool, n: nat) ensures count(f, n) <= n decreases n
{ if n > 0 { count_le(f, (n - 1) as nat) } }
pub proof fn count_same(f: spec_fn(int) -> bool, g: spec_fn(int) -> bool, n: nat)
    requires forall|i: int| 0 <= i < n ==> #[trigger] f(i) == g(i)
    ensures count(f, n) == count(g, n)
    decreases n
{ if n > 0 { count_same(f, g, (n - 1) as nat); assert(f(n - 1) == g(n - 1)); } }
pub proof fn count_none(f: spec_fn(int) -> bool, n: nat)
    requires forall|i: int| 0 <= i < n ==> !#[trigger] f(i)
    ensures count(f, n) == 0
    decreases n
{ if n > 0 { count_none(f, (n - 1) as nat); assert(!f(n - 1)); } }
/// `g` is `f` with `p` added.
pub proof fn count_add(f: spec_fn(int) -> bool, g: spec_fn(int) -> bool, n: nat, p: int)
    requires 0 <= p < n, !f(p), g(p), forall|i: int| 0 <= i < n && i != p ==> #[trigger] f(i) == g(i)
    ensures count(g, n) == count(f, n) + 1, count(f, n) < n
    decreases n
{
    count_le(g, n);
    if p == n - 1 { count_same(f, g, (n - 1) as nat); } else { count_add(f, g, (n - 1) as nat, p); assert(f(n - 1) == g(n - 1)); }
}

/// Whether bit `i` of a bitmap of 64-bit words is set.
pub open spec fn bit(bits: Seq<u64>, i: int) -> bool { bits[i / 64] & (1u64 << ((i % 64) as u64)) != 0 }
pub open spec fn bits_of(bits: Seq<u64>) -> spec_fn(int) -> bool { |i: int| bit(bits, i) }
pub proof fn or_bit(w: u64, k: u64, j: u64)
    requires k < 64, j < 64
    ensures ((w | (1u64 << k)) & (1u64 << j) != 0) <==> (w & (1u64 << j) != 0 || j == k)
{ assert(((w | (1u64 << k)) & (1u64 << j) != 0) <==> (w & (1u64 << j) != 0 || j == k)) by (bit_vector) requires k < 64, j < 64; }
pub proof fn clear_bit(w: u64, k: u64, j: u64)
    requires k < 64, j < 64
    ensures ((w & !(1u64 << k)) & (1u64 << j) != 0) <==> (w & (1u64 << j) != 0 && j != k)
{ assert(((w & !(1u64 << k)) & (1u64 << j) != 0) <==> (w & (1u64 << j) != 0 && j != k)) by (bit_vector) requires k < 64, j < 64; }
pub proof fn zero_bit(j: u64) ensures 0u64 & (1u64 << j) == 0 { assert(0u64 & (1u64 << j) == 0) by (bit_vector); }
/// Writing word `p / 64` with bit `p` set (or cleared) changes that bit alone.
pub proof fn bit_written(old: Seq<u64>, new: Seq<u64>, p: int, on: bool)
    requires 0 <= p < old.len() * 64,
        new == old.update(p / 64, if on { old[p / 64] | (1u64 << ((p % 64) as u64)) } else { old[p / 64] & !(1u64 << ((p % 64) as u64)) }),
    ensures bit(new, p) == on, forall|i: int| 0 <= i < old.len() * 64 && i != p ==> #[trigger] bit(new, i) == bit(old, i)
{
    assert forall|i: int| 0 <= i < old.len() * 64 implies #[trigger] bit(new, i) == (if i == p { on } else { bit(old, i) }) by {
        if i / 64 == p / 64 {
            if on { or_bit(old[p / 64], (p % 64) as u64, (i % 64) as u64); } else { clear_bit(old[p / 64], (p % 64) as u64, (i % 64) as u64); }
        }
    }
}

pub proof fn zeros_none(bits: Seq<u64>, n: nat)
    requires n <= bits.len() * 64, forall|i: int| 0 <= i < bits.len() ==> #[trigger] bits[i] == 0
    ensures count(bits_of(bits), n) == 0
{
    assert forall|i: int| 0 <= i < n implies !#[trigger] bits_of(bits)(i) by { zero_bit((i % 64) as u64); assert(bits[i / 64] == 0); }
    count_none(bits_of(bits), n);
}

pub proof fn values_all<K, V>(m: Map<K, V>)
    ensures forall|k: K| #[trigger] m.contains_key(k) ==> m.values().contains(m[k]),
        forall|v: V| #[trigger] m.values().contains(v) ==> exists|k: K| #[trigger] m.contains_key(k) && m[k] == v,
{}
/// What a sequence of references holds, by index.
pub proof fn refs_index<T>(s: Seq<&T>)
    ensures forall|x: T| #[trigger] s.unref().to_set().contains(x) <==> exists|i: int| 0 <= i < s.len() && *#[trigger] s[i] == x
{
    assert forall|x: T| #[trigger] s.unref().to_set().contains(x) implies exists|i: int| 0 <= i < s.len() && *#[trigger] s[i] == x by {
        let i = choose|i: int| 0 <= i < s.unref().len() && s.unref()[i] == x; assert(*s[i] == x);
    }
    assert forall|x: T| (exists|i: int| 0 <= i < s.len() && *#[trigger] s[i] == x) implies #[trigger] s.unref().to_set().contains(x) by {
        let i = choose|i: int| 0 <= i < s.len() && *#[trigger] s[i] == x; assert(s.unref()[i] == x);
    }
}

/// `HashMap::values` visits the value of every key, and nothing else.
pub proof fn values_refs<K, V>(m: Map<K, V>, s: Seq<&V>)
    requires s.unref().to_set() == m.values()
    ensures forall|k: K| #[trigger] m.contains_key(k) ==> exists|i: int| 0 <= i < s.len() && *#[trigger] s[i] == m[k],
        forall|i: int| 0 <= i < s.len() ==> m.values().contains(*#[trigger] s[i]),
        forall|v: V| #[trigger] m.values().contains(v) ==> exists|k: K| #[trigger] m.contains_key(k) && m[k] == v,
{
    values_all(m); refs_index(s);
    assert forall|k: K| #[trigger] m.contains_key(k) implies exists|i: int| 0 <= i < s.len() && *#[trigger] s[i] == m[k] by { assert(m.values().contains(m[k])); }
    assert forall|i: int| 0 <= i < s.len() implies m.values().contains(*#[trigger] s[i]) by { assert(s.unref().to_set().contains(*s[i])); }
}

/// Sorting keeps the elements.
pub proof fn same_elements<T>(a: Seq<T>, b: Seq<T>)
    requires a.to_multiset() == b.to_multiset()
    ensures forall|x: T| #[trigger] a.contains(x) <==> b.contains(x), a.len() == b.len()
{
    a.to_multiset_ensures(); b.to_multiset_ensures();
    assert forall|x: T| #[trigger] a.contains(x) <==> b.contains(x) by {
        assert(a.contains(x) <==> a.to_multiset().count(x) > 0); assert(b.contains(x) <==> b.to_multiset().count(x) > 0);
    }
}

/// `filter` keeps every element it does not reject.
pub proof fn kept_is_there<T>(all: Seq<T>, keep: Seq<bool>, kept: Seq<T>, i: int)
    requires kept == all.filter_index(|j: int| keep[j]), 0 <= i < all.len(), keep[i]
    ensures kept.contains(all[i])
{ all.lemma_filter_index(|j: int| keep[j]); }

pub open spec fn filled(slices: Seq<Option<(u16, Bytes)>>) -> spec_fn(int) -> bool { |i: int| slices[i] is Some }
}
