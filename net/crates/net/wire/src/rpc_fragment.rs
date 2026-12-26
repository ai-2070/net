//! nRPC frames larger than one packet.
//!
//! A frame that fits one packet is sent as it is. A larger one is cut into
//! [`DISPATCH_RPC_FRAGMENT`] frames by [`split`] and put together again by an
//! [`Assembly`]. The core and the browser leaf both use this module, so the
//! two ends read one definition
//! (`docs/internal/plans/NRPC_LARGE_ITEMS_PLAN.md`).
//!
//! Every nRPC frame starts with [`RPC_FRAME_PREFIX`] bytes, the event prefix
//! (whose first byte is the dispatch code) and the route. A fragment keeps
//! them, with its own dispatch code, and adds a [`FragmentHeader`] and a slice
//! of what followed the prefix.
//!
//! nRPC streams are reliable and ordered, so an assembly only ever appends.
//! Budgets, sessions and timeouts are the receiver's business, not this
//! module's.

use bytes::Bytes;

use crate::protocol::MAX_EVENT_SIZE;

// The contracts below, `cfg_attr(verus_only, ..)`, are for Verus alone: no
// other build sees them. See `../proof/README.md`.
#[cfg(verus_only)]
use vstd::prelude::*;
#[cfg(verus_only)]
#[path = "../proof/src/formats_fragment.rs"]
pub(crate) mod formats;
#[cfg(verus_only)]
use crate::models::bytes_view;
#[cfg(verus_only)]
use formats::*;

/// The dispatch code of a fragment.
#[cfg_attr(verus_only, verus_verify)]
pub const DISPATCH_RPC_FRAGMENT: u8 = 0x17;

/// What every nRPC frame starts with: a 24-byte event prefix and an 8-byte
/// route.
#[cfg_attr(verus_only, verus_verify)]
pub const RPC_FRAME_PREFIX: usize = 24 + 8;

/// Encoded size of a [`FragmentHeader`].
#[cfg_attr(verus_only, verus_verify)]
pub const FRAGMENT_HEADER_SIZE: usize = 1 + 4 + 4 + 4;

/// The slice every fragment but the last carries: all a packet has room for.
#[cfg_attr(verus_only, verus_verify)]
pub const MAX_FRAGMENT_SLICE: usize = MAX_EVENT_SIZE - RPC_FRAME_PREFIX - FRAGMENT_HEADER_SIZE;

/// The most a frame may carry after its prefix: a 4 MiB body, and 256 KiB for
/// the service name and headers, which their own limits keep under 140 KiB.
#[cfg_attr(verus_only, verus_verify)]
pub const MAX_RPC_FRAME_PAYLOAD: usize = 4 * 1024 * 1024 + 256 * 1024;

const _: () = assert!(MAX_RPC_FRAME_PAYLOAD <= u32::MAX as usize);

/// Why a frame cannot be split, or a fragment cannot be used.
#[cfg_attr(verus_only, verus_verify)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FragmentError {
    /// Over [`MAX_RPC_FRAME_PAYLOAD`].
    TooLarge,
    /// Not a well-formed fragment.
    Malformed,
    /// Does not continue the item being assembled.
    OutOfPlace,
}

impl std::fmt::Display for FragmentError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::TooLarge => "nRPC frame exceeds the 4 MiB limit",
            Self::Malformed => "malformed nRPC fragment",
            Self::OutOfPlace => "nRPC fragment does not continue its item",
        })
    }
}

impl std::error::Error for FragmentError {}

/// What a fragment says about its slice.
#[cfg_attr(verus_only, verus_verify)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FragmentHeader {
    /// The original frame's dispatch code.
    pub dispatch: u8,
    /// Tells one item of a call from the next.
    pub item: u32,
    /// Bytes of the original frame after its prefix.
    pub total: u32,
    /// Where this slice starts in them.
    pub offset: u32,
}

#[cfg_attr(verus_only, verus_verify)]
impl FragmentHeader {
    #[cfg_attr(verus_only, verus_spec(ensures
        final(buf)@ == old(buf)@ + seq![self.dispatch] + vstd::bytes::spec_u32_to_le_bytes(self.item)
            + vstd::bytes::spec_u32_to_le_bytes(self.total) + vstd::bytes::spec_u32_to_le_bytes(self.offset),
    ))]
    fn encode_into(&self, buf: &mut Vec<u8>) {
        buf.push(self.dispatch);
        buf.extend_from_slice(&self.item.to_le_bytes());
        buf.extend_from_slice(&self.total.to_le_bytes());
        buf.extend_from_slice(&self.offset.to_le_bytes());
    }

    /// Read a whole fragment frame: its header and its slice.
    ///
    /// Everything that can be judged without the rest of the item is judged
    /// here, so a header that comes back is within the limits.
    ///
    /// THEOREM. This accepts a frame if and only if it has the dispatch code of a
    /// fragment and a header that `split` could have written with a slice of that
    /// length: the original is not a fragment, does not fit one packet and is within
    /// the limit; the offset is a multiple of `MAX_FRAGMENT_SLICE` below the total; and
    /// the slice is all that is left from there, or `MAX_FRAGMENT_SLICE` bytes of it. It
    /// gives that header and slice. It does not panic, for any bytes.
    #[cfg_attr(verus_only, verus_spec(r => ensures
        r is Ok <==> is_fragment(bytes_view(frame)),
        r matches Ok((header, slice)) ==> header == header_of(bytes_view(frame)) && bytes_view(&slice) == slice_of(bytes_view(frame))
            && placed(header, bytes_view(&slice).len() as int)
            && bytes_view(frame) == fragment_bytes(bytes_view(frame), header, bytes_view(&slice)),
    ))]
    pub fn decode(frame: &Bytes) -> Result<(Self, Bytes), FragmentError> {
        const START: usize = RPC_FRAME_PREFIX + FRAGMENT_HEADER_SIZE;
        if frame.len() <= START || frame[0] != DISPATCH_RPC_FRAGMENT {
            return Err(FragmentError::Malformed);
        }
        #[cfg(verus_only)]
        proof! { sizes(); words(bytes_view(frame)); }
        let header = Self {
            dispatch: frame[RPC_FRAME_PREFIX],
            item: word(frame, 0),
            total: word(frame, 1),
            offset: word(frame, 2),
        };
        let (total, offset) = (header.total as usize, header.offset as usize);
        if total > MAX_RPC_FRAME_PAYLOAD {
            return Err(FragmentError::TooLarge);
        }
        // A frame that fits one packet is never cut, and only the last slice
        // is short.
        if header.dispatch == DISPATCH_RPC_FRAGMENT
            || total + RPC_FRAME_PREFIX <= MAX_EVENT_SIZE
            || offset >= total
            || offset % MAX_FRAGMENT_SLICE != 0
            || frame.len() - START != (total - offset).min(MAX_FRAGMENT_SLICE)
        {
            return Err(FragmentError::Malformed);
        }
        #[cfg(verus_only)]
        proof! { fragment_written(bytes_view(frame)); }
        Ok((header, frame.slice(START..)))
    }
}

/// The `at`th of the three numbers of a [`FragmentHeader`].
#[cfg_attr(verus_only, verus_spec(r =>
    requires frame@.len() >= 45, at < 3,
    ensures r == vstd::bytes::spec_u32_from_le_bytes(four(frame@, 33 + 4 * at)),
))]
fn word(frame: &[u8], at: usize) -> u32 {
    #[cfg(verus_only)]
    proof! { sizes(); }
    let at = RPC_FRAME_PREFIX + 1 + at * 4;
    #[cfg(verus_only)]
    proof! { assert([frame[at as int], frame[at + 1], frame[at + 2], frame[at + 3]]@ =~= four(frame@, at as int)); }
    u32::from_le_bytes([frame[at], frame[at + 1], frame[at + 2], frame[at + 3]])
}

/// Whether `frame` has to be [`split`].
#[cfg_attr(verus_only, verus_spec(r => ensures r == (frame@.len() > MAX_EVENT_SIZE)))]
pub fn needs_split(frame: &[u8]) -> bool {
    frame.len() > MAX_EVENT_SIZE
}

/// Cut a complete nRPC frame into the frames to send, in order. `item` must
/// differ from that of the call's previous item. A frame that fits one packet
/// comes back as it is.
#[cfg_attr(verus_only, verus_spec(r => ensures
    r is Ok <==> can_split(bytes_view(&frame)),
    r matches Ok(sent) ==> forall|i: int| #![trigger sent@[i]] 0 <= i < sent@.len() ==> bytes_view(&sent@[i]).len() <= MAX_EVENT_SIZE,
    r matches Ok(sent) ==> if bytes_view(&frame).len() <= MAX_EVENT_SIZE {
        sent@.len() == 1 && bytes_view(&sent@[0]) == bytes_view(&frame)
    } else {
        sent@.len() == pieces(bytes_view(&frame).len() - 32)
            && forall|i: int| #![trigger sent@[i]] 0 <= i < sent@.len() ==> bytes_view(&sent@[i]) == piece(bytes_view(&frame), item, i)
    },
))]
pub fn split(frame: Bytes, item: u32) -> Result<Vec<Bytes>, FragmentError> {
    if !needs_split(&frame) {
        return Ok(vec![frame]);
    }
    let (prefix, payload) = frame.split_at(RPC_FRAME_PREFIX);
    if payload.len() > MAX_RPC_FRAME_PAYLOAD {
        return Err(FragmentError::TooLarge);
    }
    if prefix[0] == DISPATCH_RPC_FRAGMENT {
        return Err(FragmentError::Malformed);
    }
    let mut frames = Vec::with_capacity(payload.len().div_ceil(MAX_FRAGMENT_SLICE));
    #[cfg(verus_only)]
    proof_decl! {
        sizes();
        let ghost whole = bytes_view(&frame);
        assert(payload@ =~= whole.skip(32));
    }
    #[cfg_attr(verus_only, verus_spec(it =>
        invariant
            whole == bytes_view(&frame), whole.len() > MAX_EVENT_SIZE, can_split(whole), payload@ == whole.skip(32), prefix@ == whole.take(32),
            it.seq().len() == pieces(payload@.len() as int), frames@.len() == it.index(),
            forall|i: int| 0 <= i < it.seq().len() ==> #[trigger] it.seq()[i]@ == payload@.subrange(i * MAX_FRAGMENT_SLICE, piece_end(payload@.len() as int, i)),
            forall|i: int| #![trigger frames@[i]] 0 <= i < frames@.len() ==> bytes_view(&frames@[i]) == piece(whole, item, i),
    ))]
    for slice in payload.chunks(MAX_FRAGMENT_SLICE) {
        #[cfg(verus_only)]
        proof! { sizes(); piece_bounds(payload@.len() as int, it.index() as int); }
        let header = FragmentHeader {
            dispatch: prefix[0],
            item,
            total: payload.len() as u32,
            offset: (frames.len() * MAX_FRAGMENT_SLICE) as u32,
        };
        frames.push(fragment(prefix, &header, slice));
    }
    #[cfg(verus_only)]
    proof! {
        assert forall|i: int| #![trigger frames@[i]] 0 <= i < frames@.len() implies bytes_view(&frames@[i]).len() <= MAX_EVENT_SIZE by { piece_reads(whole, item, i); }
    }
    Ok(frames)
}

/// One fragment: the prefix with the dispatch code of a fragment, the header and
/// the slice.
#[cfg_attr(verus_only, verus_spec(r =>
    requires prefix@.len() == 32, slice@.len() <= MAX_FRAGMENT_SLICE,
    ensures forall|frame: Seq<u8>| frame.len() >= 32 && frame.take(32) == prefix@ ==> bytes_view(&r) == #[trigger] fragment_bytes(frame, *header, slice@),
))]
fn fragment(prefix: &[u8], header: &FragmentHeader, slice: &[u8]) -> Bytes {
    #[cfg(verus_only)]
    proof! { sizes(); }
    let mut out = Vec::with_capacity(RPC_FRAME_PREFIX + FRAGMENT_HEADER_SIZE + slice.len());
    out.push(DISPATCH_RPC_FRAGMENT);
    out.extend_from_slice(&prefix[1..]);
    header.encode_into(&mut out);
    out.extend_from_slice(slice);
    #[cfg(verus_only)]
    proof! {
        assert forall|frame: Seq<u8>| frame.len() >= 32 && frame.take(32) == prefix@ implies out@ == #[trigger] fragment_bytes(frame, *header, slice@) by {
            assert(prefix@.subrange(1, 32) =~= frame.subrange(1, 32));
            assert(out@ =~= fragment_bytes(frame, *header, slice@));
        }
    }
    Bytes::from(out)
}

/// One item being put together.
#[cfg_attr(verus_only, verus_verify(external_derive))]
#[derive(Debug)]
pub struct Assembly {
    dispatch: u8,
    item: u32,
    total: usize,
    /// The original frame so far, prefix included.
    frame: Vec<u8>,
}

#[cfg_attr(verus_only, verus_verify)]
impl Assembly {
    /// Start with an item's first fragment.
    // `placed` is what `decode` gives of a header and its slice.
    #[cfg_attr(verus_only, verus_spec(r =>
        requires placed(*header, slice@.len() as int),
        ensures
            r is Ok <==> header.offset == 0 && fragment@.len() >= 32,
            r matches Ok(assembly) ==> assembly.wf() && assembly.is_of(*header) && assembly.announced() == header.total
                && assembly.bytes() == seq![header.dispatch] + fragment@.subrange(1, 32) + slice@,
    ))]
    pub fn open(
        fragment: &[u8],
        header: &FragmentHeader,
        slice: &[u8],
    ) -> Result<Self, FragmentError> {
        if header.offset != 0 || fragment.len() < RPC_FRAME_PREFIX {
            return Err(FragmentError::OutOfPlace);
        }
        #[cfg(verus_only)]
        proof! { sizes(); }
        let room = (2 * slice.len()).min(header.total as usize);
        let mut frame = Vec::with_capacity(RPC_FRAME_PREFIX + room);
        frame.push(header.dispatch);
        frame.extend_from_slice(&fragment[1..RPC_FRAME_PREFIX]);
        frame.extend_from_slice(slice);
        #[cfg(verus_only)]
        proof! { assert(frame@ =~= seq![header.dispatch] + fragment@.subrange(1, 32) + slice@); }
        Ok(Self {
            dispatch: header.dispatch,
            item: header.item,
            total: header.total as usize,
            frame,
        })
    }

    /// Add the next fragment.
    ///
    /// THEOREM. For any header and any slice, also ones that `decode` did not give, this
    /// takes the slice exactly if the header has the dispatch code, item and total of the
    /// first fragment, its offset is the number of bytes that have arrived, and the slice
    /// does not go past the total; and then appends it. Otherwise it changes nothing. It
    /// never holds more than the prefix and the total, nor asks for memory for more, and
    /// does not panic.
    #[cfg_attr(verus_only, verus_spec(r =>
        requires old(self).wf(),
        ensures
            final(self).wf(),
            r is Ok <==> old(self).takes(*header, slice@),
            r is Ok ==> final(self).bytes() == old(self).bytes() + slice@,
            r is Err ==> final(self).bytes() == old(self).bytes(),
            final(self).announced() == old(self).announced(),
            forall|h: FragmentHeader| #[trigger] final(self).is_of(h) == old(self).is_of(h),
    ))]
    pub fn push(&mut self, header: &FragmentHeader, slice: &[u8]) -> Result<(), FragmentError> {
        #[cfg(verus_only)]
        proof! { sizes(); }
        if header.dispatch != self.dispatch
            || header.item != self.item
            || header.total as usize != self.total
            || header.offset as usize != self.received().len()
            || slice.len() > self.total - self.received().len()
        {
            return Err(FragmentError::OutOfPlace);
        }
        if self.frame.capacity() - self.frame.len() < slice.len() {
            // Double, but never past the end: what is held stays below what
            // the claim was charged for.
            let left = RPC_FRAME_PREFIX + self.total - self.frame.len();
            let more = self.frame.len().max(slice.len()).min(left);
            #[cfg(verus_only)]
            proof! { assert(self.frame@.len() + more <= RPC_FRAME_PREFIX + self.total); }
            self.frame.reserve_exact(more);
        }
        self.frame.extend_from_slice(slice);
        Ok(())
    }

    /// The item's number.
    #[cfg_attr(verus_only, verus_spec(r => ensures forall|h: FragmentHeader| #[trigger] self.is_of(h) ==> h.item == r))]
    pub fn item(&self) -> u32 {
        self.item
    }

    /// The original frame's dispatch code.
    #[cfg_attr(verus_only, verus_spec(r => ensures forall|h: FragmentHeader| #[trigger] self.is_of(h) ==> h.dispatch == r))]
    pub fn dispatch(&self) -> u8 {
        self.dispatch
    }

    /// What has arrived, without the prefix.
    #[cfg_attr(verus_only, verus_spec(r => requires self.wf(), ensures r@ == self.bytes().skip(32)))]
    pub fn received(&self) -> &[u8] {
        &self.frame[RPC_FRAME_PREFIX..]
    }

    /// The original frame's prefix.
    #[cfg_attr(verus_only, verus_spec(r => requires self.wf(), ensures r@ == self.bytes().take(32)))]
    pub fn prefix(&self) -> &[u8] {
        &self.frame[..RPC_FRAME_PREFIX]
    }

    /// Whether every byte has arrived.
    #[cfg_attr(verus_only, verus_spec(r => requires self.wf(), ensures r == (self.bytes().len() == 32 + self.announced())))]
    pub fn is_complete(&self) -> bool {
        self.received().len() == self.total
    }

    /// The original frame. Only of use once [`Self::is_complete`].
    #[cfg_attr(verus_only, verus_spec(r => ensures bytes_view(&r) == self.bytes()))]
    pub fn into_frame(self) -> Bytes {
        Bytes::from(self.frame)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn frame(payload: usize) -> Bytes {
        let mut frame = vec![0x15];
        frame.extend((1..RPC_FRAME_PREFIX).map(|i| i as u8));
        frame.extend((0..payload).map(|i| (i % 251) as u8));
        Bytes::from(frame)
    }

    fn assemble(pieces: &[Bytes]) -> Result<Bytes, FragmentError> {
        let (header, slice) = FragmentHeader::decode(&pieces[0])?;
        let mut assembly = Assembly::open(&pieces[0], &header, &slice)?;
        for piece in &pieces[1..] {
            assert!(!assembly.is_complete());
            let (header, slice) = FragmentHeader::decode(piece)?;
            assembly.push(&header, &slice)?;
            assert!(assembly.frame.capacity() <= RPC_FRAME_PREFIX + assembly.total + 64);
        }
        assert!(assembly.is_complete());
        Ok(assembly.into_frame())
    }

    #[test]
    fn a_frame_that_fits_is_not_touched() {
        let whole = frame(MAX_EVENT_SIZE - RPC_FRAME_PREFIX);
        assert_eq!(split(whole.clone(), 1).unwrap(), vec![whole]);
    }

    #[test]
    fn every_larger_frame_comes_back_as_it_was() {
        for size in [
            MAX_EVENT_SIZE - RPC_FRAME_PREFIX + 1,
            2 * MAX_FRAGMENT_SLICE,
            2 * MAX_FRAGMENT_SLICE + 1,
            MAX_RPC_FRAME_PAYLOAD,
        ] {
            let whole = frame(size);
            let pieces = split(whole.clone(), 7).unwrap();
            assert_eq!(pieces.len(), size.div_ceil(MAX_FRAGMENT_SLICE));
            assert!(pieces.iter().all(|piece| piece.len() <= MAX_EVENT_SIZE));
            assert_eq!(assemble(&pieces).unwrap(), whole);
        }
        assert_eq!(
            split(frame(MAX_RPC_FRAME_PAYLOAD + 1), 1),
            Err(FragmentError::TooLarge)
        );
    }

    #[test]
    fn a_gap_a_repeat_or_another_item_does_not_continue_an_item() {
        let pieces = split(frame(30_000), 1).unwrap();
        let other = split(frame(30_000), 2).unwrap();
        let longer = split(frame(30_001), 1).unwrap();
        for wrong in [&pieces[2], &pieces[0], &other[1], &longer[1]] {
            assert_eq!(
                assemble(&[pieces[0].clone(), wrong.clone()]),
                Err(FragmentError::OutOfPlace)
            );
        }
        let (header, slice) = FragmentHeader::decode(&pieces[1]).unwrap();
        assert!(Assembly::open(&pieces[1], &header, &slice).is_err());
    }

    #[test]
    fn a_false_header_is_refused_on_its_own() {
        let pieces = split(frame(30_000), 1).unwrap();
        let change = |at: usize, bytes: &[u8]| {
            let mut piece = pieces[1].to_vec();
            piece[RPC_FRAME_PREFIX + at..][..bytes.len()].copy_from_slice(bytes);
            FragmentHeader::decode(&Bytes::from(piece)).map(|_| ())
        };
        assert_eq!(change(0, &[0x15]), Ok(()));
        // Nested.
        assert!(change(0, &[DISPATCH_RPC_FRAGMENT]).is_err());
        // Totals: nothing, one packet's worth, and more than any frame.
        assert!(change(5, &0u32.to_le_bytes()).is_err());
        assert!(change(5, &100u32.to_le_bytes()).is_err());
        assert_eq!(
            change(5, &u32::MAX.to_le_bytes()),
            Err(FragmentError::TooLarge)
        );
        // Offsets: between slices, and past the end.
        assert!(change(9, &1u32.to_le_bytes()).is_err());
        assert!(change(9, &u32::MAX.to_le_bytes()).is_err());
        // A short slice that is not the last.
        assert!(FragmentHeader::decode(&pieces[1].slice(..100)).is_err());
        for len in 0..RPC_FRAME_PREFIX + FRAGMENT_HEADER_SIZE + 1 {
            assert!(FragmentHeader::decode(&pieces[1].slice(..len)).is_err());
        }
    }
}
