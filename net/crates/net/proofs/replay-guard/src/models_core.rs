//! What is taken for granted for the core's guard alone: its two id types, `Instant` and `BinaryHeap`.
use vstd::prelude::*;
use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::time::Instant;
use core::alloc::Allocator;
use vstd::multiset::Multiset;
use vstd::std_specs::cmp::*;
use vstd::std_specs::hash::*;
use crate::adapter::net::{behavior::org::OrgId, identity::EntityId};
pub use crate::models::same_bytes;
verus! {
#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExInstant(Instant);
/// Nanoseconds since some moment that is the same for all.
pub uninterp spec fn nanos(t: Instant) -> int;
// ASSUMPTION: two instants are `==` only if they are the same.
pub assume_specification [<Instant as PartialEq>::eq] (a: &Instant, b: &Instant) -> (r: bool) ensures r == (*a == *b);

#[verifier::external_type_specification]
pub struct ExReverse<T>(Reverse<T>);
#[verifier::external_type_specification]
#[verifier::external_body]
#[verifier::accept_recursive_types(T)]
#[verifier::reject_recursive_types(A)]
pub struct ExBinaryHeap<T, A: Allocator>(BinaryHeap<T, A>);
/// What a heap holds, and the element `peek` shows and `pop` takes.
pub uninterp spec fn items<T, A: Allocator>(h: BinaryHeap<T, A>) -> Multiset<T>;
pub uninterp spec fn top<T, A: Allocator>(h: BinaryHeap<T, A>) -> T;
// ASSUMPTION: a new heap is empty.
pub assume_specification<T> [BinaryHeap::<T>::new] () -> (h: BinaryHeap<T>) ensures items(h) == Multiset::<T>::empty();
// ASSUMPTION: `push` adds, `pop` takes one out, `peek` shows the one that `pop` would take.
pub assume_specification<T: Ord, A: Allocator> [BinaryHeap::<T, A>::push] (h: &mut BinaryHeap<T, A>, x: T)
    ensures items(*final(h)) == items(*old(h)).insert(x);
pub assume_specification<T: Ord, A: Allocator> [BinaryHeap::<T, A>::pop] (h: &mut BinaryHeap<T, A>) -> (r: Option<T>)
    ensures match r {
        Some(x) => x == top(*old(h)) && items(*old(h)).contains(x) && items(*final(h)) == items(*old(h)).remove(x),
        None => items(*old(h)).len() == 0 && items(*final(h)) == items(*old(h)),
    };
pub assume_specification<T, A: Allocator> [BinaryHeap::<T, A>::peek] (h: &BinaryHeap<T, A>) -> (r: Option<&T>)
    ensures match r { Some(x) => *x == top(*h) && items(*h).contains(*x), None => items(*h).len() == 0 };
// ASSUMPTION: a heap is a `Vec` inside, so its length fits in a `usize`.
pub broadcast axiom fn heap_len<T, A: Allocator>(h: BinaryHeap<T, A>) ensures #[trigger] items(h).len() <= usize::MAX;
// ASSUMPTION: the top is a greatest element. `Reverse` turns the order round, and tuples compare their
// first fields first, so no other is earlier.
pub broadcast axiom fn top_is_earliest<A: Allocator>(h: BinaryHeap<Reverse<(Instant, EntityId, u64)>, A>, x: Reverse<(Instant, EntityId, u64)>)
    requires #[trigger] items(h).contains(x) ensures nanos(#[trigger] top(h).0.0) <= nanos(x.0.0);

// The ids are 32 public bytes, and the real types: `lib.rs` compiles their files, and that of `EntityId`
// declares it to Verus.
#[verifier::external_type_specification]
pub struct ExCoreOrgId(OrgId);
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

pub broadcast proof fn entity_id_eq(a: &EntityId, b: &EntityId)
    ensures #[trigger] PartialEqSpec::eq_spec(a, b) <==> *a == *b
{ if a.0@ =~= b.0@ { same_bytes(a.0, b.0); } }
pub broadcast proof fn org_id_eq(a: &OrgId, b: &OrgId)
    ensures #[trigger] PartialEqSpec::eq_spec(a, b) <==> *a == *b
{ if a.0@ =~= b.0@ { same_bytes(a.0, b.0); } }
pub broadcast group keys { entity_id_eq, org_id_eq, entity_ids_hash, org_ids_hash, axiom_key_model_implies_obeys_eq }
}
