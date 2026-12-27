// Which sequence numbers a NACK names. `reliability/nack.rs` includes this file, because it is about
// private fields.
use vstd::std_specs::bits::*;
verus! {
/// Bit `i` of `bits` is set.
pub open spec fn has_bit(bits: u64, i: u64) -> bool { bits & (1u64 << i) != 0 }
/// The NACK `(next, bits)` names `n`: `n` is `next`, or it is one of the 64 numbers after it and its
/// bit is set.
pub open spec fn names(next: u64, bits: u64, n: u64) -> bool {
    n == next || next < n <= next + 64 && has_bit(bits, (n - next - 1) as u64)
}
/// The number that bit `i` stands for, if there is one: none is above `u64::MAX`.
pub open spec fn number_at(next: u64, i: u64) -> Option<u64> { if next + 1 + i > u64::MAX { None } else { Some((next + 1 + i) as u64) } }

pub proof fn lowest(bits: u64, k: u32)
    requires bits != 0, k == u64_trailing_zeros(bits)
    ensures k < 64, has_bit(bits, k as u64), forall|i: u64| i < k ==> !#[trigger] has_bit(bits, i),
        forall|i: u64| i < 64 ==> (#[trigger] has_bit(bits & (bits - 1) as u64, i) <==> has_bit(bits, i) && i != k),
{
    axiom_u64_trailing_zeros(bits);
    let k = k as u64;
    assert(has_bit(bits, k)) by { assert((bits >> k) & 1 == 1 ==> bits & (1u64 << k) != 0) by (bit_vector); }
    assert forall|i: u64| i < k implies !#[trigger] has_bit(bits, i) by {
        assert((bits >> i) & 1 == 0 ==> bits & (1u64 << i) == 0) by (bit_vector);
    }
    assert(bits << sub(64, k) == 0 && k < 64 ==> bits & sub(1u64 << k, 1) == 0) by (bit_vector);
    assert forall|i: u64| i < 64 implies (#[trigger] has_bit(bits & (bits - 1) as u64, i) <==> has_bit(bits, i) && i != k) by {
        assert(bits & (1u64 << k) != 0 && bits & sub(1u64 << k, 1) == 0 && k < 64 && i < 64 && bits != 0
            ==> ((bits & sub(bits, 1)) & (1u64 << i) != 0 <==> bits & (1u64 << i) != 0 && i != k)) by (bit_vector);
    }
}

impl Missing {
    pub closed spec fn is_new(self, next: u64, bits: u64) -> bool { self == (Missing { next_expected: next, bits, started: false }) }
    /// Naming `r` leads from `b` to `self`: the next expected first, and then the lowest bit.
    spec fn follows(self, b: Self, r: Option<u64>) -> bool {
        &&& self.next_expected == b.next_expected && self.started
        &&& !b.started ==> self.bits == b.bits && r == Some(b.next_expected)
        &&& b.started && b.bits == 0 ==> self == b && r is None
        &&& b.started && b.bits != 0 ==> exists|k: u64| {
            &&& k < 64 && #[trigger] has_bit(b.bits, k) && r == number_at(b.next_expected, k)
            &&& forall|i: u64| i < k ==> !#[trigger] has_bit(b.bits, i)
            &&& forall|i: u64| i < 64 ==> (#[trigger] has_bit(self.bits, i) <==> has_bit(b.bits, i) && i != k)
        }
    }
}

/// How many bits from `i` on are set.
spec fn left(bits: u64, i: nat) -> nat decreases 64 - i {
    if i >= 64 { 0 } else { (if has_bit(bits, i as u64) { 1nat } else { 0 }) + left(bits, i + 1) }
}
proof fn fewer(a: u64, b: u64, k: u64, i: nat)
    requires k < 64, i <= 64, has_bit(b, k), forall|j: u64| j < 64 ==> (#[trigger] has_bit(a, j) <==> has_bit(b, j) && j != k)
    ensures left(b, i) == left(a, i) + if i <= k { 1nat } else { 0 }
    decreases 64 - i
{ if i < 64 { assert(has_bit(a, i as u64) <==> has_bit(b, i as u64) && i != k); fewer(a, b, k, i + 1); } }

/// THEOREM. The sequences that `NackPayload::missing_sequences` gives for a NACK are the ones it
/// names, each once and in ascending order, and at most 65. This holds for any NACK: a bit for a number
/// above `u64::MAX` names none.
fn missing_sequences(next: u64, bits: u64) -> (all: Vec<u64>)
    ensures all@.len() <= 65,
        forall|n: u64| #[trigger] all@.contains(n) <==> names(next, bits, n),
        forall|i: int, j: int| 0 <= i < j < all@.len() ==> #[trigger] all@[i] < #[trigger] all@[j],
{
    let mut missing = Missing::new(next, bits);
    let mut all: Vec<u64> = Vec::new();
    let ghost mut from = 0nat;
    proof { at_most(bits, 0); }
    loop
        invariant all@.len() + left(missing.bits, 0) + (if missing.started { 0nat } else { 1 }) <= 65,
            missing.next_expected == next, from <= 64,
            !missing.started ==> missing.bits == bits && all@.len() == 0 && from == 0,
            forall|i: u64| i < 64 ==> (#[trigger] has_bit(missing.bits, i) <==> has_bit(bits, i) && i >= from),
            missing.started ==> {
                &&& forall|n: u64| #[trigger] all@.contains(n) <==> names(next, bits, n) && n <= next + from
                &&& forall|i: int, j: int| 0 <= i < j < all@.len() ==> #[trigger] all@[i] < #[trigger] all@[j]
            },
        decreases left(missing.bits, 0) + (if missing.started { 0nat } else { 1 })
    {
        let ghost (b, had, was) = (missing, all@, from);
        let Some(n) = missing.advance() else {
            proof {
                assert forall|i: u64| i < 64 implies !#[trigger] has_bit(0, i) by { assert(0u64 & (1u64 << i) == 0) by (bit_vector); }
                assert forall|n: u64| #[trigger] names(next, bits, n) implies n <= next + from by {
                    if n != next {
                        let i = (n - next - 1) as u64;
                        if b.bits != 0 {
                            // Naming stopped at a bit whose number is too high, and `n` is not.
                            let k = choose|k: u64| k < 64 && #[trigger] has_bit(b.bits, k) && number_at(next, k) is None
                                && (forall|i: u64| i < k ==> !#[trigger] has_bit(b.bits, i));
                            assert(i < k);
                        }
                        assert(!has_bit(b.bits, i));
                    }
                }
            }
            return all;
        };
        all.push(n);
        proof {
            assert(all@[had.len() as int] == n);
            assert forall|m: u64| #[trigger] all@.contains(m) <==> had.contains(m) || m == n by {
                if had.contains(m) { let i = had.index_of(m); assert(all@[i] == m); }
            }
            if b.started {
                let k = choose|k: u64| k < 64 && #[trigger] has_bit(b.bits, k) && Some(n) == number_at(next, k)
                    && (forall|i: u64| i < k ==> !#[trigger] has_bit(b.bits, i))
                    && (forall|i: u64| i < 64 ==> (#[trigger] has_bit(missing.bits, i) <==> has_bit(b.bits, i) && i != k));
                fewer(missing.bits, b.bits, k, 0);
                from = (k + 1) as nat;
                assert forall|i: u64| i < 64 implies (#[trigger] has_bit(missing.bits, i) <==> has_bit(bits, i) && i >= from) by {
                    if i < k { assert(!has_bit(b.bits, i)); }
                }
                {
                    assert forall|m: u64| #[trigger] all@.contains(m) <==> names(next, bits, m) && m <= next + from by {
                        assert(had.contains(m) <==> names(next, bits, m) && m <= next + was);
                        if m > next && m <= next + from { assert(has_bit(b.bits, (m - next - 1) as u64) <==> has_bit(bits, (m - next - 1) as u64) && m - next - 1 >= was); }
                    }
                    assert forall|i: int, j: int| 0 <= i < j < all@.len() implies #[trigger] all@[i] < #[trigger] all@[j] by {
                        if j == had.len() { assert(had.contains(had[i])); }
                    }
                }
            }
        }
    }
}
proof fn at_most(bits: u64, i: nat) requires i <= 64 ensures left(bits, i) <= 64 - i decreases 64 - i { if i < 64 { at_most(bits, i + 1); } }
}
