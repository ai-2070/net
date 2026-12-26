//! What is taken for granted of the library and of the two id types.
use vstd::prelude::*;
use std::borrow::Borrow;
use std::collections::{hash_map, HashMap};
use std::hash::{BuildHasher, Hash};
use core::alloc::Allocator;
use vstd::std_specs::borrow::*;
use vstd::std_specs::cmp::*;
use vstd::std_specs::hash::*;
use crate::org::{cert::OrgId, entity::EntityId};
verus! {
// The four contracts of `HashMap` methods that vstd does not have. They are the ones in
// `wire/proof/src/models.rs`.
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
// ASSUMPTION: `get_mut` gives the value `get` would, and only that value can change through it.
pub assume_specification<'a, Key: Borrow<Q> + Hash + Eq, Value, S: BuildHasher, A: Allocator, Q: Hash + Eq + ?Sized>
    [HashMap::<Key, Value, S, A>::get_mut::<Q>] (m: &'a mut HashMap<Key, Value, S, A>, k: &Q) -> (r: Option<&'a mut Value>)
    requires borrowed_key_hashing_matches::<Key, Q>(),
    ensures
        hash_map_wf(old(m)) ==> hash_map_wf(final(m)),
        get_mut_ensures(old(m), final(m), k, match r { Some(v) => Some((*v, *final(v))), None => None });
// ASSUMPTION: `retain` calls its closure once for every value, and drops those it says `false` to.
pub assume_specification<Key, Value, S, A: Allocator, F: FnMut(&Key, &mut Value) -> bool>
    [HashMap::<Key, Value, S, A>::retain::<F>] (m: &mut HashMap<Key, Value, S, A>, f: F)
    requires forall|k: Key, v: &mut Value| old(m)@.contains_key(k) && *v == old(m)@[k] ==> #[trigger] f.requires((&k, v)),
    ensures
        hash_map_wf(old(m)) ==> hash_map_wf(final(m)),
        final(m)@.dom().subset_of(old(m)@.dom()),
        forall|k: Key| #[trigger] old(m)@.contains_key(k) ==> exists|v: &mut Value, keep: bool| #[trigger] f.ensures((&k, v), keep)
            && *v == old(m)@[k] && keep == final(m)@.contains_key(k) && (keep ==> final(m)@[k] == *final(v));
// ASSUMPTION: `or_default` leaves a value that is there, and puts the default where there is none.
pub assume_specification<'a, K, V: Default> [hash_map::Entry::<'a, K, V>::or_default] (entry: hash_map::Entry<'a, K, V>) -> (value: &'a mut V)
    ensures
        entry.value() is Some ==> *value == entry.value()->0,
        entry.value() is None ==> V::default.ensures((), *value),
        entry.final_value() == Some(*final(value));

// ASSUMPTION: `div_ceil` rounds up.
pub assume_specification [u64::div_ceil] (a: u64, b: u64) -> (r: u64) requires b != 0 ensures r == (a + b - 1) / b as int;
#[verifier::external_type_specification]
pub struct ExOrgError(crate::org::cert::OrgError);

// The ids are 32 public bytes, and the real types: `lib.rs` compiles their files.
#[verifier::external_type_specification]
pub struct ExEntityId(EntityId);
#[verifier::external_type_specification]
pub struct ExOrgId(OrgId);
#[verifier::assume_external_impl]
impl PartialEqSpecImpl for EntityId {
    open spec fn obeys_eq_spec() -> bool { true }
    open spec fn eq_spec(&self, o: &EntityId) -> bool { self.0@ =~= o.0@ }
}
#[verifier::assume_external_impl]
impl PartialEqSpecImpl for OrgId {
    open spec fn obeys_eq_spec() -> bool { true }
    open spec fn eq_spec(&self, o: &OrgId) -> bool { self.0@ =~= o.0@ }
}
// ASSUMPTION: the derived `==` compares the bytes.
pub assume_specification [<EntityId as PartialEq>::eq] (a: &EntityId, b: &EntityId) -> (r: bool);
pub assume_specification [<OrgId as PartialEq>::eq] (a: &OrgId, b: &OrgId) -> (r: bool);
// ASSUMPTION: the derived `clone` copies the bytes.
pub assume_specification [<EntityId as Clone>::clone] (a: &EntityId) -> (r: EntityId) ensures r == *a;
// ASSUMPTION: the derived `Hash` is deterministic and agrees with `==`.
pub broadcast axiom fn entity_ids_hash() ensures #[trigger] obeys_key_model::<EntityId>();
pub broadcast axiom fn org_ids_hash() ensures #[trigger] obeys_key_model::<OrgId>();

pub proof fn same_bytes(a: [u8; 32], b: [u8; 32]) requires a@ =~= b@ ensures a == b {
    broadcast use vstd::array::axiom_array_ext_equal;
    assert forall|i: int| 0 <= i < 32 implies a[i] == b[i] by { assert(a@[i] == b@[i]); }
    assert(a =~= b);
}
pub broadcast proof fn entity_id_eq(a: &EntityId, b: &EntityId)
    ensures #[trigger] PartialEqSpec::eq_spec(a, b) <==> *a == *b
{ if a.0@ =~= b.0@ { same_bytes(a.0, b.0); } }
pub broadcast proof fn org_id_eq(a: &OrgId, b: &OrgId)
    ensures #[trigger] PartialEqSpec::eq_spec(a, b) <==> *a == *b
{ if a.0@ =~= b.0@ { same_bytes(a.0, b.0); } }
pub broadcast group keys { entity_id_eq, org_id_eq, entity_ids_hash, org_ids_hash, axiom_key_model_implies_obeys_eq }
}
