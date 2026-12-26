//! What the small wire formats (`protocol.rs`, `route_codec.rs`, `stream_window.rs`,
//! `rpc_fragment.rs`) take from the crate `bytes`: contracts for its cursors, in terms of the bytes
//! that are left to read and of the bytes written.
use vstd::prelude::*;
use vstd::bytes::*;
use crate::models::bytes_view;
use vstd::std_specs::convert::TryIntoSpec;
use vstd::std_specs::range::{RangeBoundsSpec, slice_range_end, slice_range_start, slice_range_valid};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use std::io::Cursor;
verus! {
/// `b` begins with `p`.
pub open spec fn starts(b: Seq<u8>, p: Seq<u8>) -> bool { p.len() <= b.len() && b.take(p.len() as int) == p }

/// How long the encodings of the integers are.
pub broadcast proof fn le16_len(x: u16) ensures #[trigger] spec_u16_to_le_bytes(x).len() == 2 { lemma_auto_spec_u16_to_from_le_bytes(); }
pub broadcast proof fn le32_len(x: u32) ensures #[trigger] spec_u32_to_le_bytes(x).len() == 4 { lemma_auto_spec_u32_to_from_le_bytes(); }
pub broadcast proof fn le64_len(x: u64) ensures #[trigger] spec_u64_to_le_bytes(x).len() == 8 { lemma_auto_spec_u64_to_from_le_bytes(); }
pub broadcast group le_lens { le16_len, le32_len, le64_len }

// Reading. `left` is what `chunk` gives until the end: `get_*` and `copy_to_slice` take from its
// front, and panic if it is too short, which is why each of them requires that it is not.
// ASSUMPTION, from the documentation of `Buf`: they do this for the three types named below. For any
// other type `obeys_buf_spec` is not known, and so nothing can be called.
#[verifier::external_trait_specification]
#[verifier::external_trait_extension(BufSpec via BufSpecImpl)]
pub trait ExBuf {
    type ExternalTraitSpecificationFor: Buf;
    spec fn obeys_buf_spec() -> bool;
    spec fn left(&self) -> Seq<u8>;
    fn remaining(&self) -> (n: usize)
        ensures Self::obeys_buf_spec() ==> n == self.left().len();
    fn get_u8(&mut self) -> (x: u8)
        requires Self::obeys_buf_spec(), old(self).left().len() >= 1
        ensures old(self).left() == seq![x] + final(self).left();
    fn get_u16_le(&mut self) -> (x: u16)
        requires Self::obeys_buf_spec(), old(self).left().len() >= 2
        ensures old(self).left() == spec_u16_to_le_bytes(x) + final(self).left();
    fn get_u32_le(&mut self) -> (x: u32)
        requires Self::obeys_buf_spec(), old(self).left().len() >= 4
        ensures old(self).left() == spec_u32_to_le_bytes(x) + final(self).left();
    fn get_u64_le(&mut self) -> (x: u64)
        requires Self::obeys_buf_spec(), old(self).left().len() >= 8
        ensures old(self).left() == spec_u64_to_le_bytes(x) + final(self).left();
    fn copy_to_slice(&mut self, dst: &mut [u8])
        requires Self::obeys_buf_spec(), old(self).left().len() >= old(dst)@.len()
        ensures final(dst)@.len() == old(dst)@.len(), old(self).left() == final(dst)@ + final(self).left();
}
#[verifier::assume_external_impl]
impl BufSpecImpl for &[u8] {
    open spec fn obeys_buf_spec() -> bool { true }
    open spec fn left(&self) -> Seq<u8> { self@ }
}
#[verifier::assume_external_impl]
impl BufSpecImpl for Bytes {
    open spec fn obeys_buf_spec() -> bool { true }
    open spec fn left(&self) -> Seq<u8> { bytes_view(self) }
}
// `bytes` forwards every method to the type behind the reference.
#[verifier::assume_external_impl]
impl<T: Buf + ?Sized> BufSpecImpl for &mut T {
    open spec fn obeys_buf_spec() -> bool { T::obeys_buf_spec() }
    open spec fn left(&self) -> Seq<u8> { (**self).left() }
}
#[verifier::external_type_specification]
#[verifier::external_body]
#[verifier::reject_recursive_types(T)]
pub struct ExCursor<T>(Cursor<T>);
/// What is after the position of a cursor over bytes.
pub uninterp spec fn cursor_left<T>(c: Cursor<T>) -> Seq<u8>;
/// `as_ref` of a `T` gives the same bytes every time, `all_of` them.
pub uninterp spec fn as_ref_is_fixed<T>() -> bool;
pub uninterp spec fn all_of<T>(x: T) -> Seq<u8>;
// ASSUMPTION: so it is for a slice, whose `as_ref` is itself.
pub broadcast axiom fn slice_as_ref()
    ensures #[trigger] as_ref_is_fixed::<&[u8]>(), forall|s: &[u8]| #[trigger] all_of::<&[u8]>(s) == s@;
#[verifier::external_trait_specification]
pub trait ExAsRef<T: core::marker::PointeeSized>: core::marker::PointeeSized { type ExternalTraitSpecificationFor: AsRef<T>; }
#[verifier::assume_external_impl]
impl<T: AsRef<[u8]>> BufSpecImpl for Cursor<T> {
    open spec fn obeys_buf_spec() -> bool { as_ref_is_fixed::<T>() }
    open spec fn left(&self) -> Seq<u8> { cursor_left(*self) }
}
// A new cursor is at the start.
pub assume_specification<T> [Cursor::<T>::new] (x: T) -> (c: Cursor<T>) ensures cursor_left(c) == all_of(x);

// Writing. `wrote` relates a buffer before and after a call to the bytes that it wrote. A buffer of
// fixed size panics if they do not fit, which is what `room` is about.
// ASSUMPTION, from the documentation of `BufMut`: the same, for the three types named below.
#[verifier::external_trait_specification]
#[verifier::external_trait_extension(BufMutSpec via BufMutSpecImpl)]
pub unsafe trait ExBufMut {
    type ExternalTraitSpecificationFor: BufMut;
    spec fn obeys_buf_mut_spec() -> bool;
    spec fn room(&self, n: nat) -> bool;
    #[verifier::prophetic]
    spec fn wrote(before: &Self, after: &Self, bytes: Seq<u8>) -> bool;
    fn put_u8(&mut self, x: u8)
        requires Self::obeys_buf_mut_spec(), old(self).room(1)
        ensures Self::wrote(old(self), final(self), seq![x]);
    fn put_u16_le(&mut self, x: u16)
        requires Self::obeys_buf_mut_spec(), old(self).room(2)
        ensures Self::wrote(old(self), final(self), spec_u16_to_le_bytes(x));
    fn put_u32_le(&mut self, x: u32)
        requires Self::obeys_buf_mut_spec(), old(self).room(4)
        ensures Self::wrote(old(self), final(self), spec_u32_to_le_bytes(x));
    fn put_u64_le(&mut self, x: u64)
        requires Self::obeys_buf_mut_spec(), old(self).room(8)
        ensures Self::wrote(old(self), final(self), spec_u64_to_le_bytes(x));
    fn put_slice(&mut self, src: &[u8])
        requires Self::obeys_buf_mut_spec(), old(self).room(src@.len())
        ensures Self::wrote(old(self), final(self), src@);
}
// Writes to the front of the slice, and becomes the rest of it.
#[verifier::assume_external_impl]
impl BufMutSpecImpl for &mut [u8] {
    open spec fn obeys_buf_mut_spec() -> bool { true }
    open spec fn room(&self, n: nat) -> bool { n <= self@.len() }
    #[verifier::prophetic]
    open spec fn wrote(before: &Self, after: &Self, bytes: Seq<u8>) -> bool {
        &&& (*after)@ == (*before)@.skip(bytes.len() as int)
        &&& (*final(*before))@ == bytes + (*final(*after))@
    }
}
// Append. Running out of memory is not covered, as everywhere in vstd.
#[verifier::assume_external_impl]
impl BufMutSpecImpl for Vec<u8> {
    open spec fn obeys_buf_mut_spec() -> bool { true }
    open spec fn room(&self, n: nat) -> bool { true }
    #[verifier::prophetic]
    open spec fn wrote(before: &Self, after: &Self, bytes: Seq<u8>) -> bool { after@ == before@ + bytes }
}
#[verifier::assume_external_impl]
impl BufMutSpecImpl for BytesMut {
    open spec fn obeys_buf_mut_spec() -> bool { true }
    open spec fn room(&self, n: nat) -> bool { true }
    #[verifier::prophetic]
    open spec fn wrote(before: &Self, after: &Self, bytes: Seq<u8>) -> bool { bytes_mut_view(after) == bytes_mut_view(before) + bytes }
}
#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExBytesMut(BytesMut);
pub uninterp spec fn bytes_mut_view(b: &BytesMut) -> Seq<u8>;
pub assume_specification [BytesMut::new] () -> (b: BytesMut) ensures bytes_mut_view(&b) == Seq::<u8>::empty();
pub assume_specification [BytesMut::len] (b: &BytesMut) -> (n: usize) ensures n == bytes_mut_view(b).len();
pub assume_specification [BytesMut::freeze] (b: BytesMut) -> (r: Bytes) ensures bytes_view(&r) == bytes_mut_view(&b);

// ASSUMPTION, from the documentation of `Vec`: the capacity is at least the length, and reserving
// changes no element. As in vstd, running out of memory is not covered.
pub assume_specification<T, A: core::alloc::Allocator> [Vec::<T, A>::capacity] (v: &Vec<T, A>) -> (n: usize) ensures n >= v@.len();
pub assume_specification<T, A: core::alloc::Allocator> [Vec::<T, A>::reserve_exact] (v: &mut Vec<T, A>, more: usize) ensures final(v)@ == old(v)@;

// ASSUMPTION, from the documentation of `Bytes`: it is a slice of bytes, cut without a copy.
pub assume_specification [Bytes::split_to] (b: &mut Bytes, at: usize) -> (front: Bytes)
    requires at <= bytes_view(old(b)).len()
    ensures bytes_view(&front) == bytes_view(old(b)).take(at as int), bytes_view(final(b)) == bytes_view(old(b)).skip(at as int);
pub assume_specification<R: core::ops::RangeBounds<usize>> [Bytes::slice] (b: &Bytes, range: R) -> (r: Bytes)
    requires slice_range_valid(&range, bytes_view(b).len())
    ensures bytes_view(&r) == bytes_view(b).subrange(slice_range_start(&range), slice_range_end(&range, bytes_view(b).len()));

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExTryFromSliceError(core::array::TryFromSliceError);
// ASSUMPTION, from the standard library's documentation: a slice converts to an array of `N` if and
// only if it has `N` elements, and to the same ones. Stated on the specification that Verus gives to
// `try_into`, since it does not look up what a contract on `try_from` says.
pub axiom fn slice_to_array<const N: usize>()
    ensures <&[u8] as TryIntoSpec<[u8; N]>>::obeys_try_into_spec(),
        forall|s: &[u8]| match #[trigger] <&[u8] as TryIntoSpec<[u8; N]>>::try_into_spec(s) {
            Ok(a) => s@.len() == N && a@ == s@,
            Err(_) => s@.len() != N,
        };

// Must FAIL to verify, like the canary in `invariant.rs`: this one has the assumptions of this file.
#[cfg(nocap_canary)]
proof fn canary() ensures false {
    broadcast use {slice_as_ref, le_lens, vstd::seq::group_seq_axioms, vstd::array::axiom_array_ext_equal};
    reveal(vstd::laws_eq::obeys_eq_spec_properties); reveal(vstd::laws_cmp::obeys_partial_cmp_spec_properties);
    reveal(vstd::laws_cmp::obeys_cmp_partial_ord); reveal(vstd::laws_cmp::obeys_cmp_ord);
    lemma_auto_spec_u16_to_from_le_bytes(); lemma_auto_spec_u32_to_from_le_bytes(); lemma_auto_spec_u64_to_from_le_bytes();
    slice_to_array::<0>(); slice_to_array::<4>(); slice_to_array::<8>();
    assert(as_ref_is_fixed::<&[u8]>());
    assert(<&[u8] as BufSpec>::obeys_buf_spec() && <Bytes as BufSpec>::obeys_buf_spec() && <Cursor<&[u8]> as BufSpec>::obeys_buf_spec());
    assert(<&mut [u8] as BufMutSpec>::obeys_buf_mut_spec() && <Vec<u8> as BufMutSpec>::obeys_buf_mut_spec() && <BytesMut as BufMutSpec>::obeys_buf_mut_spec());
}
}
