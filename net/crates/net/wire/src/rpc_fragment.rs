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

/// The dispatch code of a fragment.
pub const DISPATCH_RPC_FRAGMENT: u8 = 0x17;

/// What every nRPC frame starts with: a 24-byte event prefix and an 8-byte
/// route.
pub const RPC_FRAME_PREFIX: usize = 24 + 8;

/// Encoded size of a [`FragmentHeader`].
pub const FRAGMENT_HEADER_SIZE: usize = 1 + 4 + 4 + 4;

/// The slice every fragment but the last carries: all a packet has room for.
pub const MAX_FRAGMENT_SLICE: usize = MAX_EVENT_SIZE - RPC_FRAME_PREFIX - FRAGMENT_HEADER_SIZE;

/// The most a frame may carry after its prefix: a 4 MiB body, and 256 KiB for
/// the service name and headers, which their own limits keep under 140 KiB.
pub const MAX_RPC_FRAME_PAYLOAD: usize = 4 * 1024 * 1024 + 256 * 1024;

const _: () = assert!(MAX_RPC_FRAME_PAYLOAD <= u32::MAX as usize);

/// Why a frame cannot be split, or a fragment cannot be used.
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

impl FragmentHeader {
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
    pub fn decode(frame: &Bytes) -> Result<(Self, Bytes), FragmentError> {
        const START: usize = RPC_FRAME_PREFIX + FRAGMENT_HEADER_SIZE;
        if frame.len() <= START || frame[0] != DISPATCH_RPC_FRAGMENT {
            return Err(FragmentError::Malformed);
        }
        let word = |at: usize| {
            let at = RPC_FRAME_PREFIX + 1 + at * 4;
            u32::from_le_bytes([frame[at], frame[at + 1], frame[at + 2], frame[at + 3]])
        };
        let header = Self {
            dispatch: frame[RPC_FRAME_PREFIX],
            item: word(0),
            total: word(1),
            offset: word(2),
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
        Ok((header, frame.slice(START..)))
    }
}

/// Whether `frame` has to be [`split`].
pub fn needs_split(frame: &[u8]) -> bool {
    frame.len() > MAX_EVENT_SIZE
}

/// Cut a complete nRPC frame into the frames to send, in order. `item` must
/// differ from that of the call's previous item. A frame that fits one packet
/// comes back as it is.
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
    Ok(payload
        .chunks(MAX_FRAGMENT_SLICE)
        .enumerate()
        .map(|(index, slice)| {
            let mut out = Vec::with_capacity(RPC_FRAME_PREFIX + FRAGMENT_HEADER_SIZE + slice.len());
            out.push(DISPATCH_RPC_FRAGMENT);
            out.extend_from_slice(&prefix[1..]);
            FragmentHeader {
                dispatch: prefix[0],
                item,
                total: payload.len() as u32,
                offset: (index * MAX_FRAGMENT_SLICE) as u32,
            }
            .encode_into(&mut out);
            out.extend_from_slice(slice);
            Bytes::from(out)
        })
        .collect())
}

/// One item being put together.
#[derive(Debug)]
pub struct Assembly {
    dispatch: u8,
    item: u32,
    total: usize,
    /// The original frame so far, prefix included.
    frame: Vec<u8>,
}

impl Assembly {
    /// Start with an item's first fragment.
    pub fn open(
        fragment: &[u8],
        header: &FragmentHeader,
        slice: &[u8],
    ) -> Result<Self, FragmentError> {
        if header.offset != 0 || fragment.len() < RPC_FRAME_PREFIX {
            return Err(FragmentError::OutOfPlace);
        }
        let room = (2 * slice.len()).min(header.total as usize);
        let mut frame = Vec::with_capacity(RPC_FRAME_PREFIX + room);
        frame.push(header.dispatch);
        frame.extend_from_slice(&fragment[1..RPC_FRAME_PREFIX]);
        frame.extend_from_slice(slice);
        Ok(Self {
            dispatch: header.dispatch,
            item: header.item,
            total: header.total as usize,
            frame,
        })
    }

    /// Add the next fragment.
    pub fn push(&mut self, header: &FragmentHeader, slice: &[u8]) -> Result<(), FragmentError> {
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
            self.frame
                .reserve_exact(self.frame.len().max(slice.len()).min(left));
        }
        self.frame.extend_from_slice(slice);
        Ok(())
    }

    /// The item's number.
    pub fn item(&self) -> u32 {
        self.item
    }

    /// The original frame's dispatch code.
    pub fn dispatch(&self) -> u8 {
        self.dispatch
    }

    /// What has arrived, without the prefix.
    pub fn received(&self) -> &[u8] {
        &self.frame[RPC_FRAME_PREFIX..]
    }

    /// The original frame's prefix.
    pub fn prefix(&self) -> &[u8] {
        &self.frame[..RPC_FRAME_PREFIX]
    }

    /// Whether every byte has arrived.
    pub fn is_complete(&self) -> bool {
        self.received().len() == self.total
    }

    /// The original frame. Only of use once [`Self::is_complete`].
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
