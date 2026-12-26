//! What the proofs take for granted of the standard library, beyond Verus's own library.
use std::alloc::AllocatorClone;
use std::collections::BTreeMap;
use vstd::laws_cmp::*;
use vstd::prelude::*;
use vstd::std_specs::btree::*;
use vstd::std_specs::cmp::{OrdSpec, PartialEqSpec, PartialOrdSpec};
verus! {
// ASSUMPTION: `String` is ordered as `Ord` asks: a total order in which two strings are equal just when
// their characters are. Verus's library says what `==` means for strings, and nothing of their order.
pub broadcast axiom fn strings_order()
    ensures #[trigger] obeys_cmp::<String>();

// ASSUMPTION: `retain` asks once about each entry and keeps those for which the answer is yes, with the
// value as the question left it.
pub assume_specification<K, V, A: AllocatorClone, F: FnMut(&K, &mut V) -> bool>
    [BTreeMap::<K, V, A>::retain::<F>] (m: &mut BTreeMap<K, V, A>, f: F)
    where K: Ord
    requires forall|k: K, v: &mut V| old(m)@.contains_key(k) && *v == old(m)@[k] ==> #[trigger] f.requires((&k, v)),
    ensures
        btree_map_wf(old(m)) ==> btree_map_wf(final(m)),
        final(m)@.dom().subset_of(old(m)@.dom()),
        forall|k: K| #[trigger] old(m)@.contains_key(k) ==> exists|v: &mut V, keep: bool| #[trigger] f.ensures((&k, v), keep)
            && *v == old(m)@[k] && keep == final(m)@.contains_key(k) && (keep ==> final(m)@[k] == *final(v));

// Must FAIL to verify: if it passes, the assumptions contradict each other. `cargo nocap check`
// runs it by itself.
#[cfg(nocap_canary)]
proof fn canary() ensures false {
    broadcast use {strings_order, lemma_ref_obeys_cmp_spec, axiom_key_obeys_cmp_spec_meaning, axiom_increasing_seq_meaning,
        vstd::string::group_string_axioms, vstd::std_specs::borrow::group_borrow_axioms, vstd::utf8::group_utf8_lib};
    // What the assumption is about, unfolded: a contradiction behind an opaque definition would not show
    // otherwise.
    reveal(vstd::laws_eq::obeys_eq_spec_properties); reveal(obeys_partial_cmp_spec_properties);
    reveal(obeys_cmp_partial_ord); reveal(obeys_cmp_ord);
    assert(obeys_cmp::<String>()); assert(obeys_cmp::<&String>()); assert(key_obeys_cmp_spec::<String>());
    // And at strings with known characters.
    reveal_strlit("a"); reveal_strlit("b");
    assert forall|a: String, b: String| a@ == "a"@ && b@ == "b"@ implies !(#[trigger] a.cmp_spec(&b) is Equal) by {
        assert(a@[0] != b@[0]); assert(a.partial_cmp_spec(&b) == Some(a.cmp_spec(&b)));
    }
}
}
