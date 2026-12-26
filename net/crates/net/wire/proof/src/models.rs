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
