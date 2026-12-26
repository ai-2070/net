// The envelope and the replay window of one route hop, and the theorems about the window; those about
// the envelope are on `parse_prefix` and `open`. `route_hop.rs` includes this file, so that both are
// one module: the specifications are about private fields.
use crate::lemmas::*;

use vstd::std_specs::convert::TryIntoSpec;
use vstd::bytes::{spec_u16_from_le_bytes, spec_u64_from_le_bytes};

verus! {
// What the envelope takes from code that is not checked here.
#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExRoutingHeader(RoutingHeader);
/// What `RoutingHeader::from_bytes` makes of these bytes.
pub uninterp spec fn routing_header(bytes: Seq<u8>) -> Option<RoutingHeader>;
// ASSUMPTION: it is a function of the bytes, and does not panic: it checks the length first.
pub assume_specification [RoutingHeader::from_bytes] (buf: &[u8]) -> (r: Option<RoutingHeader>) ensures r == routing_header(buf@);

/// The tag `compute_tag` gives. Only that it is a function of these, not that it is hard to forge.
pub uninterp spec fn hop_tag(key: Seq<u8>, session: u64, sequence: u64, header: Seq<u8>, inner: Seq<u8>) -> Seq<u8>;

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExTryFromSliceError(core::array::TryFromSliceError);
// ASSUMPTION, from the standard library's documentation: a slice converts to an array of 8 if and
// only if it has 8 elements, and to the same ones. Stated on the specification that Verus gives to
// `try_into`, since it does not look up what a contract on `try_from` says.
pub axiom fn slice_to_eight()
    ensures <&[u8] as TryIntoSpec<[u8; 8]>>::obeys_try_into_spec(),
        forall|s: &[u8]| match #[trigger] <&[u8] as TryIntoSpec<[u8; 8]>>::try_into_spec(s) {
            Ok(a) => s@.len() == 8 && a@ == s@,
            Err(_) => s@.len() != 8,
        };

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExChoice(subtle::Choice);
pub uninterp spec fn chosen(c: subtle::Choice) -> bool;
#[verifier::external_trait_specification]
pub trait ExConstantTimeEq { type ExternalTraitSpecificationFor: subtle::ConstantTimeEq; fn ct_eq(&self, other: &Self) -> subtle::Choice; }
/// `ct_eq` finds these slices equal.
pub uninterp spec fn ct_same<T>(a: Seq<T>, b: Seq<T>) -> bool;
pub assume_specification<T: subtle::ConstantTimeEq> [<[T] as subtle::ConstantTimeEq>::ct_eq] (a: &[T], b: &[T]) -> (c: subtle::Choice) ensures chosen(c) == ct_same(a@, b@);
// ASSUMPTION, from the documentation of `subtle`: for bytes that is equality, false if the lengths differ.
pub axiom fn ct_same_bytes(a: Seq<u8>, b: Seq<u8>) ensures ct_same(a, b) <==> a == b;
pub assume_specification [<bool as From<subtle::Choice>>::from] (c: subtle::Choice) -> (r: bool) ensures r == chosen(c);

/// The bytes have the layout of a hop envelope: magic, session, sequence, routing header, inner packet, tag.
pub open spec fn is_envelope(buf: Seq<u8>) -> bool {
    &&& buf.len() >= 18 + 18 + 16
    &&& spec_u16_from_le_bytes(seq![buf[0], buf[1]]) == ROUTE_HOP_MAGIC
    &&& routing_header(buf.subrange(18, 36)) is Some
}
/// The last 16 bytes are the tag of the others under `key`.
pub open spec fn has_tag(key: Seq<u8>, buf: Seq<u8>) -> bool {
    buf.subrange(buf.len() - 16, buf.len() as int) == hop_tag(key, spec_u64_from_le_bytes(buf.subrange(2, 10)),
        spec_u64_from_le_bytes(buf.subrange(10, 18)), buf.subrange(18, 36), buf.subrange(36, buf.len() - 16))
}
impl OpenedHop<'_> {
    /// These are the fields of `buf`.
    pub open spec fn reads(self, buf: Seq<u8>) -> bool {
        &&& self.hop_session_id == spec_u64_from_le_bytes(buf.subrange(2, 10))
        &&& self.hop_sequence == spec_u64_from_le_bytes(buf.subrange(10, 18))
        &&& routing_header(buf.subrange(18, 36)) == Some(self.header)
        &&& self.inner@ == buf.subrange(36, buf.len() - 16)
    }
}

impl HopReplayWindow {
    /// Nothing is marked before the first number.
    pub closed spec fn wf(self) -> bool { !self.started ==> self.seen == 0 }
    /// The highest number admitted.
    pub closed spec fn top(self) -> Option<u64> { if self.started { Some(self.highest) } else { None } }
    /// `n` is too far behind the highest admitted number for the bitmap to have a bit for it.
    pub open spec fn is_past(self, n: u64) -> bool { self.top() matches Some(top) && top - n > ROUTE_HOP_REPLAY_WINDOW }
    /// The window has `n` marked as admitted.
    pub closed spec fn has(self, n: u64) -> bool {
        self.started && (n == self.highest
            || 1 <= self.highest - n <= ROUTE_HOP_REPLAY_WINDOW && self.seen & (1u128 << ((self.highest - n - 1) as u128)) != 0)
    }
    /// The window is what admitting exactly the numbers in `admitted` leaves.
    spec fn records(self, admitted: Set<u64>) -> bool {
        &&& self.top() matches Some(top) ==> admitted.contains(top)
        &&& forall|n: u64| #[trigger] admitted.contains(n) ==> (self.top() matches Some(top) && n <= top)
        &&& forall|n: u64| !self.is_past(n) ==> (#[trigger] self.has(n) <==> admitted.contains(n))
    }
}

/// Moving the marks up by `a` and marking the old highest.
proof fn moved_up(s: u128, a: u128, i: u128)
    requires 1 <= a < 128, i < 128
    ensures ((s << a) | (1u128 << ((a - 1) as u128))) & (1u128 << i) != 0
        <==> i == a - 1 || (i >= a && s & (1u128 << ((i - a) as u128)) != 0)
{
    assert(((s << a) | (1u128 << sub(a, 1))) & (1u128 << i) != 0
        <==> i == sub(a, 1) || (i >= a && s & (1u128 << sub(i, a)) != 0)) by (bit_vector) requires 1 <= a < 128, i < 128;
}
proof fn marked(s: u128, k: u128, i: u128)
    requires k < 128, i < 128
    ensures (s | (1u128 << k)) & (1u128 << i) != 0 <==> i == k || s & (1u128 << i) != 0
{ assert((s | (1u128 << k)) & (1u128 << i) != 0 <==> i == k || s & (1u128 << i) != 0) by (bit_vector) requires k < 128, i < 128; }
proof fn one_mark(k: u128, i: u128)
    requires k < 128, i < 128
    ensures (1u128 << k) & (1u128 << i) != 0 <==> i == k, 0u128 & (1u128 << i) == 0
{
    assert((1u128 << k) & (1u128 << i) != 0 <==> i == k) by (bit_vector) requires k < 128, i < 128;
    assert(0u128 & (1u128 << i) == 0) by (bit_vector);
}

/// The window after a number above the highest.
proof fn slid(old: HopReplayWindow, new: HopReplayWindow, n: u64)
    requires old.started, new.started, new.highest == n > old.highest,
        new.seen == ({
            let a = n - old.highest;
            if a > 128 { 0 } else if a == 128 { 1u128 << 127u64 } else { (old.seen << (a as u64)) | (1u128 << ((a - 1) as u64)) }
        }),
    ensures forall|m: u64| !new.is_past(m) ==> (#[trigger] new.has(m) <==> m == n || old.has(m))
{
    let a = n - old.highest;
    assert forall|m: u64| !new.is_past(m) implies (#[trigger] new.has(m) <==> m == n || old.has(m)) by {
        if m < n {
            let i = (n - m - 1) as u128;
            if a > 128 { one_mark(0, i); } else if a == 128 { one_mark(127, i); } else { moved_up(old.seen, a as u128, i); }
        }
    }
}
/// The window after a number below the highest.
proof fn filled_in(old: HopReplayWindow, new: HopReplayWindow, n: u64)
    requires old.started, n < old.highest, old.highest - n <= 128,
        new == (HopReplayWindow { seen: old.seen | (1u128 << ((old.highest - n - 1) as u32)), ..old }),
    ensures forall|m: u64| !new.is_past(m) ==> (#[trigger] new.has(m) <==> m == n || old.has(m))
{
    assert forall|m: u64| !new.is_past(m) implies (#[trigger] new.has(m) <==> m == n || old.has(m)) by {
        if m < old.highest { marked(old.seen, (old.highest - n - 1) as u128, (old.highest - m - 1) as u128); }
    }
}

/// One of the first `i` calls was for `n`, and was admitted.
pub open spec fn admitted_by(calls: Seq<u64>, verdicts: Seq<bool>, i: int, n: u64) -> bool {
    exists|j: int| 0 <= j < i && verdicts[j] && #[trigger] calls[j] == n
}
/// One of the first `i` calls was for a number more than `width` above `n`, and was admitted.
pub open spec fn overtaken_by(calls: Seq<u64>, verdicts: Seq<bool>, i: int, n: u64, width: int) -> bool {
    exists|j: int| 0 <= j < i && verdicts[j] && #[trigger] calls[j] - n > width
}

/// THEOREM. Offer a new `HopReplayWindow` any sequence numbers, in any order, with any gaps. Each is
/// refused if and only if the same number was admitted before, or a number more than 128 above it
/// was. No number makes it panic or overflow.
fn hop_window_is_exact(calls: &[u64]) -> (verdicts: Vec<bool>)
    ensures verdicts@.len() == calls@.len(),
        forall|i: int| 0 <= i < calls@.len() ==> (!#[trigger] verdicts@[i] <==>
            admitted_by(calls@, verdicts@, i, calls@[i]) || overtaken_by(calls@, verdicts@, i, calls@[i], 128)),
{
    let mut window = HopReplayWindow::new();
    let mut verdicts: Vec<bool> = Vec::new();
    let ghost mut admitted = Set::<u64>::empty();
    let mut at = 0;
    while at < calls.len()
        invariant at <= calls@.len(), verdicts@.len() == at, window.wf(), window.records(admitted),
            forall|n: u64| #[trigger] admitted.contains(n) <==> admitted_by(calls@, verdicts@, at as int, n),
            forall|i: int| 0 <= i < at ==> (!#[trigger] verdicts@[i] <==>
                admitted_by(calls@, verdicts@, i, calls@[i]) || overtaken_by(calls@, verdicts@, i, calls@[i], 128)),
        decreases calls@.len() - at
    {
        let n = calls[at];
        let ghost (before, had, earlier) = (window, admitted, verdicts@);
        let ok = window.admit(n).is_ok();
        verdicts.push(ok);
        proof {
            let now = verdicts@;
            if ok { admitted = admitted.insert(n); }
            assert forall|i: int, m: u64| 0 <= i <= at implies #[trigger] admitted_by(calls@, now, i, m) == admitted_by(calls@, earlier, i, m) by {
                if admitted_by(calls@, now, i, m) { let j = choose|j: int| 0 <= j < i && now[j] && #[trigger] calls@[j] == m; assert(earlier[j]); }
                if admitted_by(calls@, earlier, i, m) { let j = choose|j: int| 0 <= j < i && earlier[j] && #[trigger] calls@[j] == m; assert(now[j]); }
            }
            assert forall|i: int, m: u64| 0 <= i <= at implies #[trigger] overtaken_by(calls@, now, i, m, 128) == overtaken_by(calls@, earlier, i, m, 128) by {
                if overtaken_by(calls@, now, i, m, 128) { let j = choose|j: int| 0 <= j < i && now[j] && #[trigger] calls@[j] - m > 128; assert(earlier[j]); }
                if overtaken_by(calls@, earlier, i, m, 128) { let j = choose|j: int| 0 <= j < i && earlier[j] && #[trigger] calls@[j] - m > 128; assert(now[j]); }
            }
            assert forall|m: u64| #[trigger] admitted.contains(m) <==> admitted_by(calls@, now, at + 1, m) by {
                if admitted_by(calls@, now, at + 1, m) {
                    let j = choose|j: int| 0 <= j < at + 1 && now[j] && #[trigger] calls@[j] == m;
                    if j < at { assert(admitted_by(calls@, now, at as int, m)); }
                }
                if had.contains(m) { let j = choose|j: int| 0 <= j < at && earlier[j] && #[trigger] calls@[j] == m; assert(now[j] && calls@[j] == m); }
                if ok && m == n { assert(now[at as int] && calls@[at as int] == m); }
            }
            // The highest admitted is the one that overtakes, if any does.
            if before.is_past(n) {
                let top = before.top()->0;
                assert(had.contains(top));
                let j = choose|j: int| 0 <= j < at && earlier[j] && #[trigger] calls@[j] == top;
                assert(calls@[j] - n > 128);
            }
            if overtaken_by(calls@, earlier, at as int, n, 128) {
                let j = choose|j: int| 0 <= j < at && earlier[j] && #[trigger] calls@[j] - n > 128;
                assert(admitted_by(calls@, earlier, at as int, calls@[j]));
                assert(had.contains(calls@[j]));
            }
            assert(window.records(admitted)) by {
                assert forall|m: u64| !window.is_past(m) implies (#[trigger] window.has(m) <==> admitted.contains(m)) by {
                    assert(before.has(m) <==> had.contains(m));
                }
            }
            assert(now[at as int] == ok);
            assert forall|i: int| 0 <= i < at + 1 implies (!#[trigger] now[i] <==>
                admitted_by(calls@, now, i, calls@[i]) || overtaken_by(calls@, now, i, calls@[i], 128)) by {
                if i < at { assert(now[i] == earlier[i]); }
            }
        }
        at += 1;
    }
    verdicts
}

/// THEOREM. Whatever is offered to a new `HopReplayWindow`, and in whatever order, no sequence
/// number is admitted twice.
fn hop_never_twice(calls: &[u64]) -> (verdicts: Vec<bool>)
    ensures verdicts@.len() == calls@.len(),
        forall|i: int, j: int| 0 <= i < j < calls@.len() && #[trigger] verdicts@[i] && #[trigger] verdicts@[j] ==> calls@[i] != calls@[j],
{
    let verdicts = hop_window_is_exact(calls);
    proof {
        assert forall|i: int, j: int| 0 <= i < j < calls@.len() && #[trigger] verdicts@[i] && #[trigger] verdicts@[j] implies calls@[i] != calls@[j] by {
            if calls@[i] == calls@[j] { assert(admitted_by(calls@, verdicts@, j, calls@[j])); }
        }
    }
    verdicts
}
}
