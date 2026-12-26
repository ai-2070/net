use vstd::prelude::*;
use std::collections::*;
use std::hash::{BuildHasher, Hash};
use std::borrow::Borrow;
use core::alloc::Allocator;
use std::collections::hash_map;
use vstd::std_specs::hash::*;
use vstd::std_specs::borrow::*;
use vstd::std_specs::cmp::*;
verus! {
#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExBytes(bytes::Bytes);
pub uninterp spec fn bytes_view(b: &bytes::Bytes) -> Seq<u8>;
pub assume_specification [bytes::Bytes::len] (b: &bytes::Bytes) -> (n: usize) ensures n == bytes_view(b).len();
pub assume_specification [bytes::Bytes::copy_from_slice] (s: &[u8]) -> (b: bytes::Bytes) ensures bytes_view(&b) == s@;
pub assume_specification<T, F: FnOnce(T) -> bool> [Option::<T>::is_some_and] (o: Option<T>, f: F) -> (r: bool)
    requires o is Some ==> f.requires((o->0,)),
    ensures o is None ==> !r, o is Some ==> f.ensures((o->0,), r);
pub assume_specification<T, U, F: FnOnce(T) -> U> [Option::<T>::map_or] (o: Option<T>, d: U, f: F) -> (r: U)
    requires o is Some ==> f.requires((o->0,)),
    ensures o is None ==> r == d, o is Some ==> f.ensures((o->0,), r);
pub assume_specification<T: Default> [std::mem::take] (x: &mut T) -> (r: T) ensures r == *old(x), T::default.ensures((), *final(x));
pub assume_specification<T, const N: usize> [<[T]>::split_first_chunk::<N>] (s: &[T]) -> (r: Option<(&[T; N], &[T])>)
    ensures r is Some <==> s@.len() >= N, r matches Some((a, b)) ==> a@ == s@.take(N as int) && b@ == s@.skip(N as int);
pub assume_specification [usize::div_ceil] (a: usize, b: usize) -> (r: usize) requires b != 0 ensures r == (a + b - 1) / b as int;

pub open spec fn get_mut_ensures<Key: Borrow<Q> + Hash + Eq, Value, S: BuildHasher, A: Allocator, Q: Hash + Eq + ?Sized>(
    old_m: &HashMap<Key, Value, S, A>, final_m: &HashMap<Key, Value, S, A>, k: &Q, r: Option<(Value, Value)>) -> bool {
    ({
        &&& obeys_key_model::<Key>()
        &&& obeys_key_model::<Q>()
        &&& builds_valid_hashers::<S>()
        &&& <Key as BorrowSpec<Q>>::obeys_borrow_spec()
        &&& hash_map_inv(old_m)
    }) ==> {
        &&& hash_map_inv(final_m)
        &&& match r {
            Some((before, after)) => exists|key: Key| {
                &&& #[trigger] old_m@.contains_key(key)
                &&& k.eq_spec(<Key as BorrowSpec<Q>>::borrow_spec(&key))
                &&& old_m@[key] == before
                &&& final_m@ == old_m@.insert(key, after)
            },
            None => {
                &&& forall|key: Key| #[trigger] old_m@.contains_key(key) ==> !k.eq_spec(<Key as BorrowSpec<Q>>::borrow_spec(&key))
                &&& final_m@ == old_m@
            },
        }
    }
}
pub assume_specification<'a, Key: Borrow<Q> + Hash + Eq, Value, S: BuildHasher, A: Allocator, Q: Hash + Eq + ?Sized>
    [HashMap::<Key, Value, S, A>::get_mut::<Q>] (m: &'a mut HashMap<Key, Value, S, A>, k: &Q) -> (r: Option<&'a mut Value>)
    requires borrowed_key_hashing_matches::<Key, Q>(),
    ensures
        hash_map_wf(old(m)) ==> hash_map_wf(final(m)),
        get_mut_ensures(old(m), final(m), k, match r { Some(v) => Some((*v, *final(v))), None => None });
pub assume_specification<Key, Value, S, A: Allocator, F: FnMut(&Key, &mut Value) -> bool>
    [HashMap::<Key, Value, S, A>::retain::<F>] (m: &mut HashMap<Key, Value, S, A>, f: F)
    requires forall|k: Key, v: &mut Value| old(m)@.contains_key(k) && *v == old(m)@[k] ==> #[trigger] f.requires((&k, v)),
    ensures
        hash_map_wf(old(m)) ==> hash_map_wf(final(m)),
        final(m)@.dom().subset_of(old(m)@.dom()),
        forall|k: Key| #[trigger] old(m)@.contains_key(k) ==> exists|v: &mut Value, keep: bool| #[trigger] f.ensures((&k, v), keep)
            && *v == old(m)@[k] && keep == final(m)@.contains_key(k) && (keep ==> final(m)@[k] == *final(v));
pub assume_specification<'a, K, V: Default> [hash_map::Entry::<'a, K, V>::or_default] (entry: hash_map::Entry<'a, K, V>) -> (value: &'a mut V)
    ensures
        entry.value() is Some ==> *value == entry.value()->0,
        entry.value() is None ==> V::default.ensures((), *value),
        entry.final_value() == Some(*final(value));
pub assume_specification<T, A: Allocator> [VecDeque::<T, A>::is_empty] (v: &VecDeque<T, A>) -> (r: bool) ensures r == (v@.len() == 0);
pub assume_specification<T, A: Allocator> [VecDeque::<T, A>::front] (v: &VecDeque<T, A>) -> (r: Option<&T>)
    ensures v@.len() == 0 ==> r is None, v@.len() > 0 ==> r == Some(&v@[0]);
pub assume_specification<T, A: Allocator, F: FnMut(&T) -> bool> [VecDeque::<T, A>::retain::<F>] (v: &mut VecDeque<T, A>, f: F)
    ensures final(v)@.len() <= old(v)@.len(), forall|x: T| final(v)@.contains(x) ==> old(v)@.contains(x);
// Weaker than the truth: some member, not that it is the least one.
pub assume_specification<T: Ord, A: std::alloc::AllocatorClone> [BTreeSet::<T, A>::first] (m: &BTreeSet<T, A>) -> (r: Option<&T>)
    ensures match r { Some(x) => m@.contains(*x), None => m@ == Set::<T>::empty() };
}
use crate::cap_part::{Entry, EntryKey, StreamId};
use vstd::std_specs::cmp::{PartialEqSpec, PartialEqSpecImpl};
verus! {
impl PartialEqSpecImpl for EntryKey {
    open spec fn obeys_eq_spec() -> bool { true }
    open spec fn eq_spec(&self, o: &EntryKey) -> bool { self.0@ =~= o.0@ }
}
impl PartialEqSpecImpl for StreamId {
    open spec fn obeys_eq_spec() -> bool { true }
    open spec fn eq_spec(&self, o: &StreamId) -> bool { *self == *o }
}
// ASSUMPTION: the derived Hash of the key types is deterministic and agrees with ==.
pub broadcast axiom fn entry_keys_hash() ensures #[trigger] obeys_key_model::<EntryKey>();
pub broadcast axiom fn stream_ids_hash() ensures #[trigger] obeys_key_model::<StreamId>();
pub broadcast proof fn entry_key_eq(a: &EntryKey, b: &EntryKey)
    ensures #[trigger] PartialEqSpec::eq_spec(a, b) <==> *a == *b
{ broadcast use vstd::array::axiom_array_ext_equal; if a.0@ =~= b.0@ { assert forall|i: int| 0 <= i < 8 implies a.0[i] == b.0[i] by { assert(a.0@[i] == b.0@[i]); } assert(a.0 =~= b.0); } }
pub broadcast proof fn stream_id_eq(a: &StreamId, b: &StreamId)
    ensures #[trigger] PartialEqSpec::eq_spec(a, b) <==> *a == *b
{}
/// Used in whole modules, so that Verus knows what `==` means where it checks a derived one.
pub broadcast group key_eqs { entry_key_eq, stream_id_eq }
pub broadcast group keys { entry_key_eq, stream_id_eq, entry_keys_hash, stream_ids_hash, axiom_key_model_implies_obeys_eq }
// ASSUMPTION: cloning Bytes gives the same bytes.
pub assume_specification [<bytes::Bytes as Clone>::clone] (b: &bytes::Bytes) -> (r: bytes::Bytes) ensures bytes_view(&r) == bytes_view(b);

pub open spec fn newer(a: (u64, u32), b: (u64, u32)) -> bool { a.0 > b.0 || (a.0 == b.0 && a.1 > b.1) }
pub open spec fn len(e: Entry) -> int { bytes_view(&e.body).len() as int }
pub open spec fn total(m: Map<EntryKey, Entry>) -> int decreases m.dom().len() {
    if m.dom().len() > 0 { let k = m.dom().choose(); len(m[k]) + total(m.remove(k)) } else { 0 }
}
pub proof fn total_remove(m: Map<EntryKey, Entry>, k: EntryKey)
    requires m.contains_key(k)
    ensures total(m) == len(m[k]) + total(m.remove(k))
    decreases m.dom().len()
{
    let c = m.dom().choose();
    assert(m.dom().contains(k)); assert(m.dom().len() > 0);
    if c != k {
        total_remove(m.remove(c), k); total_remove(m.remove(k), c);
        assert(m.remove(c).remove(k) =~= m.remove(k).remove(c));
    }
}
pub proof fn total_insert(m: Map<EntryKey, Entry>, k: EntryKey, e: Entry)
    ensures total(m.insert(k, e)) == len(e) + total(m) - (if m.contains_key(k) { len(m[k]) } else { 0 })
{
    total_remove(m.insert(k, e), k);
    if m.contains_key(k) { total_remove(m, k); assert(m.insert(k, e).remove(k) =~= m.remove(k)); }
    else { assert(m.insert(k, e).remove(k) =~= m); }
}
/// Entries with the same bodies hold the same bytes.
pub proof fn total_same(a: Map<EntryKey, Entry>, b: Map<EntryKey, Entry>)
    requires a.dom() == b.dom(), forall|k: EntryKey| #[trigger] b.contains_key(k) ==> len(a[k]) == len(b[k])
    ensures total(a) == total(b)
    decreases b.dom().len()
{
    if b.dom().len() > 0 { let k = b.dom().choose(); assert(a.remove(k).dom() =~= b.remove(k).dom()); total_same(a.remove(k), b.remove(k)); }
}
pub proof fn total_nonneg(m: Map<EntryKey, Entry>) ensures total(m) >= 0 decreases m.dom().len()
{ if m.dom().len() > 0 { total_nonneg(m.remove(m.dom().choose())) } }
}
// For the codecs (`codec.rs`, `repair.rs`).
verus! {
// The inverse of `from_le_bytes`, whose contract vstd has. vstd states the same for functions of its
// own that return a `Vec`.
pub assume_specification [<u16>::to_le_bytes] (x: u16) -> (r: [u8; 2]) ensures r@ == vstd::bytes::spec_u16_to_le_bytes(x);
pub assume_specification [<u32>::to_le_bytes] (x: u32) -> (r: [u8; 4]) ensures r@ == vstd::bytes::spec_u32_to_le_bytes(x);
pub assume_specification [<u64>::to_le_bytes] (x: u64) -> (r: [u8; 8]) ensures r@ == vstd::bytes::spec_u64_to_le_bytes(x);
#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExUtf8Error(core::str::Utf8Error);
// Accepts exactly UTF-8, and gives a string of the same bytes.
pub assume_specification [core::str::from_utf8] (v: &[u8]) -> (r: Result<&str, core::str::Utf8Error>)
    ensures r is Ok <==> vstd::utf8::valid_utf8(v@), r matches Ok(s) ==> vstd::utf8::encode_utf8(s@) == v@;
}

// What the emitter takes for granted: the order of its keys, and what collecting into a sorted map does.
use crate::cap_part::EntryKind;
use vstd::std_specs::cmp::{OrdSpec, OrdSpecImpl, PartialOrdSpec, PartialOrdSpecImpl};
verus! {
impl PartialEqSpecImpl for EntryKind {
    open spec fn obeys_eq_spec() -> bool { true }
    open spec fn eq_spec(&self, o: &EntryKind) -> bool { *self == *o }
}
impl PartialOrdSpecImpl for EntryKind {
    open spec fn obeys_partial_cmp_spec() -> bool { true }
    open spec fn partial_cmp_spec(&self, o: &EntryKind) -> Option<core::cmp::Ordering> { PartialOrdSpec::partial_cmp_spec(&self.0, &o.0) }
}
impl OrdSpecImpl for EntryKind {
    open spec fn obeys_cmp_spec() -> bool { true }
    open spec fn cmp_spec(&self, o: &EntryKind) -> core::cmp::Ordering { OrdSpec::cmp_spec(&self.0, &o.0) }
}
/// The map that pairs make, in order: the last of two equal keys wins.
pub open spec fn from_pairs<K, V>(s: Seq<(K, V)>) -> Map<K, V> decreases s.len() {
    if s.len() == 0 { Map::empty() } else { from_pairs(s.drop_last()).insert(s.last().0, s.last().1) }
}
// Documented by `BTreeMap`: collecting is inserting one pair after the other.
pub broadcast axiom fn collected_into_btree_map<K: Ord, V>(s: Seq<(K, V)>, made: Seq<bool>, m: BTreeMap<K, V>)
    requires #[trigger] vstd::std_specs::iter::FromIteratorSpec::from_iter_ensures(s, made, m),
        vstd::laws_cmp::obeys_cmp::<K>(), vstd::laws_cmp::obeys_cmp_concrete_eq::<K>(),
    ensures made.len() == s.len(), forall|i: int| 0 <= i < s.len() ==> #[trigger] made[i],
        vstd::std_specs::btree::btree_map_inv(&m), m@ == from_pairs(s);
// ASSUMPTION: the order of `String` is a total order whose equals are the same value.
pub broadcast axiom fn strings_order()
    ensures #[trigger] vstd::laws_cmp::obeys_cmp::<String>(), vstd::laws_cmp::obeys_cmp_concrete_eq::<String>();
pub broadcast proof fn kind_eq(a: &EntryKind, b: &EntryKind) ensures #[trigger] PartialEqSpec::eq_spec(a, b) <==> a.0 == b.0, <EntryKind as PartialEqSpec>::obeys_eq_spec() {}
pub broadcast proof fn kind_partial_cmp(a: &EntryKind, b: &EntryKind) ensures #[trigger] PartialOrdSpec::partial_cmp_spec(a, b) == PartialOrdSpec::partial_cmp_spec(&a.0, &b.0),
    PartialOrdSpec::partial_cmp_spec(a, b) == Some(OrdSpec::cmp_spec(a, b)), PartialOrdSpec::partial_cmp_spec(&a.0, &b.0) == Some(OrdSpec::cmp_spec(&a.0, &b.0)) {}
pub broadcast proof fn kind_cmp(a: &EntryKind, b: &EntryKind) ensures #[trigger] OrdSpec::cmp_spec(a, b) == OrdSpec::cmp_spec(&a.0, &b.0) {}
pub broadcast proof fn kind_obeys() ensures #[trigger] <EntryKind as OrdSpec>::obeys_cmp_spec(), <EntryKind as PartialOrdSpec>::obeys_partial_cmp_spec() {}
/// Used in all of `record.rs`, so that Verus can check what is derived there.
pub broadcast group kind_ops { kind_eq, kind_partial_cmp, kind_cmp, kind_obeys }
/// Checked, with the comparison that is derived for it.
pub proof fn entry_kinds_order()
    ensures vstd::laws_cmp::obeys_cmp::<EntryKind>(), vstd::laws_cmp::obeys_cmp_concrete_eq::<EntryKind>()
{
    reveal(vstd::laws_eq::obeys_eq_spec_properties); reveal(vstd::laws_cmp::obeys_partial_cmp_spec_properties);
    reveal(vstd::laws_cmp::obeys_cmp_partial_ord); reveal(vstd::laws_cmp::obeys_cmp_ord);
    assert forall|a: EntryKind, b: EntryKind| OrdSpec::cmp_spec(&a, &b) is Equal <==> a == b by {}
}
// ASSUMPTION: cloning a pair clones its two halves, and a clone of either half here is the same value.
pub axiom fn keys_clone() ensures vstd::pervasive::obeys_clone_eq::<(EntryKind, String)>();
pub assume_specification [<bytes::Bytes as core::convert::From<Vec<u8>>>::from] (v: Vec<u8>) -> (b: bytes::Bytes) ensures bytes_view(&b) == v@;
pub assume_specification [<bytes::Bytes as core::ops::Deref>::deref] (b: &bytes::Bytes) -> (s: &[u8]) ensures s@ == bytes_view(b);
pub assume_specification<T: Clone> [<[T]>::to_vec] (s: &[T]) -> (v: Vec<T>)
    ensures v@.len() == s@.len(), forall|i: int| 0 <= i < s@.len() ==> cloned(s@[i], #[trigger] v@[i]);

// Must FAIL to verify, like the one in `invariant.rs`, which is about the keys of the receiver. This one
// is about what is assumed of the library for the emitter.
#[cfg(nocap_canary)]
proof fn canary() ensures false {
    broadcast use {strings_order, collected_into_btree_map};
    keys_clone();
    reveal(vstd::laws_eq::obeys_eq_spec_properties); reveal(vstd::laws_cmp::obeys_partial_cmp_spec_properties);
    reveal(vstd::laws_cmp::obeys_cmp_partial_ord); reveal(vstd::laws_cmp::obeys_cmp_ord);
    assert(vstd::laws_cmp::obeys_cmp::<String>()); assert(vstd::laws_cmp::obeys_cmp_concrete_eq::<String>());
    assert(vstd::laws_cmp::obeys_cmp::<(EntryKind, String)>());
}
}
