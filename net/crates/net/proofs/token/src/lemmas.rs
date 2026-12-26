use vstd::prelude::*;
use vstd::std_specs::cmp::PartialEqSpec;

verus! {
/// `==` on two keys is equality of their bytes.
pub broadcast proof fn same_key(a: [u8; 32], b: [u8; 32])
    ensures #[trigger] a.eq_spec(&b) <==> a == b
{ if a.eq_spec(&b) { assert(a@ =~= b@); assert(a =~= b); } }
}
