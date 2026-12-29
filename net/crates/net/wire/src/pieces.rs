//! Events that were cut to fit the path, put together again.
//!
//! A sender that keeps its packets small cuts an event that is larger than one
//! of them. Each piece is a packet with a sequence of its own, so only a lost
//! piece is sent again. The header names its event (`fragment_id`), its place
//! in it (`fragment_offset`) and the last one (`FRAG_LAST`).
//!
//! `fragment_id` is the low half of the first piece's sequence
//! ([`fragment_id_of`]). With the piece's own sequence that gives all of it, so
//! what is left of an event that lost a piece is never taken for part of a
//! later one, however many there were in between.
//!
//! What is put together is one event frame, as an uncut packet would have
//! carried, so nothing behind this has to know of pieces.
//!
//! * On a reliable stream pieces arrive in order, after the stream has held
//!   those that did not. An event's next piece is therefore always the next
//!   one, and one event is open at most ([`InOrder`]). It is never dropped for
//!   room or age, as its pieces have been acknowledged.
//! * Any other piece may be lost or overtaken ([`AnyOrder`]). What waits for
//!   the rest is bounded, and the oldest goes first.
//!
//! Pieces that a browser sends come over a DataChannel, and the core's
//! `rtc::fragment` puts those together.

use std::collections::VecDeque;

use bytes::{BufMut, Bytes, BytesMut};

use crate::protocol::{
    EventFrame, NetHeader, FRAG_FRAGMENTED, FRAG_LAST, HEADER_SIZE, MAX_EVENT_SIZE,
    MAX_FRAGMENTED_EVENT_SIZE, TAG_SIZE,
};

/// A piece is no smaller than this, except the last of its event. So an event
/// has few, whatever its sender does.
pub const LEAST_PIECE: usize = 1_024;

/// The most that an event of [`MAX_EVENT_SIZE`] takes on the wire, in pieces. It
/// is more than one full packet, by the headers of the others.
pub const MOST_EVENT_WIRE_BYTES: usize = MAX_EVENT_SIZE
    + MAX_EVENT_SIZE.div_ceil(LEAST_PIECE) * (HEADER_SIZE + EventFrame::LEN_SIZE + TAG_SIZE);

/// What the pieces of one session may hold while others are missing.
const MOST_HELD_BYTES: usize = 1 << 20;

/// The `fragment_id` of an event whose first piece has this sequence.
pub fn fragment_id_of(first_seq: u64) -> u16 {
    first_seq as u16
}

/// The event a piece belongs to: its stream, its subprotocol, and the sequence
/// of its first piece.
type Event = (u64, u16, u64);

/// One piece of an event, as its packet names it.
#[derive(Debug, Clone)]
pub struct Piece {
    of: Event,
    offset: usize,
    last: bool,
    bytes: Bytes,
}

impl Piece {
    /// The piece in a packet with this header, or `None` if it holds none that
    /// a sender would make.
    pub fn read(header: &NetHeader, payload: Bytes) -> Option<Self> {
        if header.frag_flags & FRAG_FRAGMENTED == 0 || header.event_count != 1 {
            return None;
        }
        let bytes = EventFrame::read_events(payload, 1).pop()?;
        let offset = usize::from(header.fragment_offset);
        let last = header.frag_flags & FRAG_LAST != 0;
        let least = if last { 1 } else { LEAST_PIECE };
        if bytes.len() < least || offset + bytes.len() > MAX_FRAGMENTED_EVENT_SIZE {
            return None;
        }
        // An event has far fewer than 65,536 pieces.
        let after_first = fragment_id_of(header.sequence).wrapping_sub(header.fragment_id);
        let first_seq = header.sequence.wrapping_sub(u64::from(after_first));
        Some(Self {
            of: (header.stream_id, header.subprotocol_id, first_seq),
            offset,
            last,
            bytes,
        })
    }
}

/// What became of a piece.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome {
    /// It was the one that was missing. This is the event's frame.
    Whole(Bytes),
    /// Others are missing.
    Waits,
    /// Its event cannot be completed any more, or it is there twice.
    Dropped,
}

/// The open event of a reliable stream.
#[derive(Debug, Default)]
pub struct InOrder {
    of: Event,
    /// The event's frame so far, with room for its length in front.
    frame: BytesMut,
}

impl InOrder {
    /// Take the stream's next piece.
    pub fn push(&mut self, piece: Piece) -> Outcome {
        if piece.offset == 0 {
            // The sender gave up on an event that is still open: its call
            // failed.
            self.of = piece.of;
            self.frame.clear();
            self.frame.reserve(EventFrame::LEN_SIZE + MAX_EVENT_SIZE);
            self.frame.put_u32_le(0);
        } else if self.of != piece.of || self.frame.len() != EventFrame::LEN_SIZE + piece.offset {
            self.frame = BytesMut::new();
            return Outcome::Dropped;
        }
        self.frame.extend_from_slice(&piece.bytes);
        if !piece.last {
            return Outcome::Waits;
        }
        Outcome::Whole(framed(std::mem::take(&mut self.frame)))
    }

    /// Bytes of an event that is not complete.
    pub fn held(&self) -> usize {
        self.frame.len()
    }
}

/// Write the length of an event in front of it.
fn framed(mut frame: BytesMut) -> Bytes {
    // At most `MAX_FRAGMENTED_EVENT_SIZE`, as `Piece::read` checks.
    let length = (frame.len() - EventFrame::LEN_SIZE) as u32;
    frame[..EventFrame::LEN_SIZE].copy_from_slice(&length.to_le_bytes());
    frame.freeze()
}

#[derive(Debug)]
struct Open {
    of: Event,
    /// In the order of their offsets.
    pieces: Vec<(usize, Bytes)>,
    bytes: usize,
    /// What they count for in [`AnyOrder::held`].
    held: usize,
    /// Known once the last piece is there.
    total: Option<usize>,
}

/// The open events of a session's streams that may lose packets.
#[derive(Debug, Default)]
pub struct AnyOrder {
    /// The oldest first.
    open: VecDeque<Open>,
    held: usize,
}

impl AnyOrder {
    /// Take a piece.
    pub fn push(&mut self, piece: Piece) -> Outcome {
        let at = (self.open.iter()).rposition(|open| open.of == piece.of);
        let at = at.unwrap_or_else(|| {
            self.open.push_back(Open {
                of: piece.of,
                pieces: Vec::new(),
                bytes: 0,
                held: 0,
                total: None,
            });
            self.open.len() - 1
        });
        let open = &mut self.open[at];
        let end = piece.offset + piece.bytes.len();
        let next = (open.pieces).partition_point(|(offset, _)| *offset < piece.offset);
        let before = (next.checked_sub(1)).map(|n| &open.pieces[n]);
        let overlaps = before.is_some_and(|(offset, b)| offset + b.len() > piece.offset)
            || (open.pieces.get(next)).is_some_and(|(offset, _)| *offset < end)
            || open.total.is_some_and(|total| end > total || piece.last);
        if overlaps {
            return Outcome::Dropped;
        }
        if piece.last {
            open.total = Some(end);
        }
        // The last one may be of any size, and what keeps it is not small.
        let held = piece.bytes.len().max(LEAST_PIECE);
        open.bytes += piece.bytes.len();
        open.held += held;
        self.held += held;
        open.pieces.insert(next, (piece.offset, piece.bytes));
        // They do not overlap, so as many bytes as the whole are the whole.
        if open.total == Some(open.bytes) {
            let mut frame = BytesMut::with_capacity(EventFrame::LEN_SIZE + open.bytes);
            frame.put_u32_le(0);
            for (_, bytes) in &open.pieces {
                frame.extend_from_slice(bytes);
            }
            self.close(at);
            return Outcome::Whole(framed(frame));
        }
        while self.held > MOST_HELD_BYTES {
            self.close(0);
        }
        Outcome::Waits
    }

    fn close(&mut self, at: usize) {
        if let Some(open) = self.open.remove(at) {
            self.held -= open.held;
        }
    }

    /// Bytes of events that are not complete, a piece counting as
    /// [`LEAST_PIECE`] at least.
    pub fn held(&self) -> usize {
        self.held
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const PIECE: usize = 1_126;

    fn event(n: usize, length: usize) -> Bytes {
        (0..length).map(|i| (i * 7 + n) as u8).collect()
    }

    /// The packets of `event`, as a sender makes them.
    fn cut(event: &Bytes, first_seq: u64) -> Vec<Piece> {
        let fragment_id = fragment_id_of(first_seq);
        (0..event.len().div_ceil(PIECE))
            .map(|index| {
                let (bytes, stamp) =
                    crate::session::fragment_piece(event, PIECE, fragment_id, index);
                let mut payload = BytesMut::new();
                EventFrame::write_events(&[bytes], &mut payload);
                let header = NetHeader {
                    event_count: 1,
                    ..NetHeader::new(
                        7,
                        1,
                        first_seq + index as u64,
                        [0; 12],
                        0,
                        1,
                        Default::default(),
                    )
                }
                .with_fragment(
                    stamp.fragment_id,
                    stamp.fragment_offset,
                    stamp.frag_flags,
                );
                Piece::read(&header, payload.freeze()).expect("a piece")
            })
            .collect()
    }

    fn whole(outcome: Outcome) -> Option<Bytes> {
        match outcome {
            Outcome::Whole(frame) => {
                let events = EventFrame::read_events(frame.clone(), 2);
                assert_eq!(events.len(), 1);
                assert_eq!(frame.len(), EventFrame::LEN_SIZE + events[0].len());
                events.into_iter().next()
            }
            _ => None,
        }
    }

    #[test]
    fn a_reliable_stream_puts_every_event_together() {
        let mut stream = InOrder::default();
        for (n, length) in [1_127, PIECE * 2, MAX_EVENT_SIZE, 50_000]
            .into_iter()
            .enumerate()
        {
            let event = event(n, length);
            let pieces = cut(&event, 5);
            let last = pieces.len() - 1;
            for (at, piece) in pieces.into_iter().enumerate() {
                let got = whole(stream.push(piece));
                assert_eq!(got.as_ref(), (at == last).then_some(&event));
            }
            assert_eq!(stream.held(), 0);
        }
    }

    /// A call that failed half way leaves an event open. The next one is not
    /// harmed, and nothing is made of what is left of the first.
    #[test]
    fn an_event_given_up_does_not_reach_into_the_next() {
        let (first, second) = (event(1, 5_000), event(2, 5_000));
        let mut stream = InOrder::default();
        let mut pieces = cut(&first, 1);
        let rest = pieces.split_off(2);
        for piece in pieces {
            assert_eq!(stream.push(piece), Outcome::Waits);
        }
        let mut got = None;
        for piece in cut(&second, 6) {
            got = whole(stream.push(piece));
        }
        assert_eq!(got, Some(second));
        for piece in rest {
            assert_eq!(stream.push(piece), Outcome::Dropped);
        }
    }

    #[test]
    fn pieces_come_together_in_any_order_and_among_each_other() {
        let (one, two) = (event(1, MAX_EVENT_SIZE), event(2, 3_000));
        let mut pieces: Vec<_> = cut(&one, 65_530).into_iter().rev().collect();
        for (n, piece) in cut(&two, 65_538).into_iter().enumerate() {
            pieces.insert(n * 2, piece);
        }
        let mut session = AnyOrder::default();
        let got: Vec<_> = (pieces.into_iter())
            .filter_map(|piece| whole(session.push(piece)))
            .collect();
        assert_eq!(got, [two, one]);
        assert_eq!(session.held(), 0);
    }

    /// The number in the header comes round again after 65,536 packets. What is
    /// left of an event from then must not become part of a new one.
    #[test]
    fn a_number_used_again_does_not_mix_two_events() {
        let (old, new) = (event(1, 3_000), event(2, 3_000));
        let mut session = AnyOrder::default();
        for piece in cut(&old, 10).into_iter().skip(1) {
            assert_eq!(session.push(piece), Outcome::Waits);
        }
        let mut pieces = cut(&new, 10 + 65_536).into_iter();
        assert_eq!(session.push(pieces.next().unwrap()), Outcome::Waits);
        let got = pieces.map(|piece| session.push(piece)).last();
        assert_eq!(whole(got.unwrap()), Some(new));
    }

    #[test]
    fn a_piece_that_is_there_already_changes_nothing() {
        let event = event(3, 4_000);
        let mut session = AnyOrder::default();
        let pieces = cut(&event, 1);
        for piece in &pieces[..3] {
            assert_eq!(session.push(piece.clone()), Outcome::Waits);
            assert_eq!(session.push(piece.clone()), Outcome::Dropped);
        }
        assert_eq!(whole(session.push(pieces[3].clone())), Some(event));
    }

    /// A peer that opens events and never ends them costs no more than the
    /// limit, also with pieces of one byte, and the newest are kept.
    #[test]
    fn events_never_ended_are_bounded() {
        let mut session = AnyOrder::default();
        for n in 0..5_000 {
            let mut pieces = cut(&event(0, 2 * PIECE + 1), n * 5);
            session.push(pieces.swap_remove(if n % 2 == 0 { 0 } else { 2 }));
            assert!(session.held() <= MOST_HELD_BYTES);
            assert!(session.open.len() <= MOST_HELD_BYTES / LEAST_PIECE);
        }
        let event = event(9, 5_000);
        let got = cut(&event, 99_999).into_iter().map(|p| session.push(p));
        assert_eq!(whole(got.last().unwrap()), Some(event));
    }

    #[test]
    fn what_no_sender_makes_is_no_piece() {
        let read = |length: usize, offset: u16, flags: u8, count: u16| {
            let mut payload = BytesMut::new();
            EventFrame::write_events(&[event(0, length)], &mut payload);
            let header = NetHeader {
                event_count: count,
                ..NetHeader::new(7, 1, 0, [0; 12], 0, 1, Default::default())
            }
            .with_fragment(1, offset, flags);
            Piece::read(&header, payload.freeze()).is_some()
        };
        assert!(read(LEAST_PIECE, 0, FRAG_FRAGMENTED, 1));
        assert!(read(1, 1_126, FRAG_FRAGMENTED | FRAG_LAST, 1));
        assert!(!read(LEAST_PIECE - 1, 0, FRAG_FRAGMENTED, 1), "too small");
        assert!(!read(0, 1_126, FRAG_FRAGMENTED | FRAG_LAST, 1), "empty");
        assert!(!read(LEAST_PIECE, 0, 0, 1), "not said to be one");
        assert!(!read(LEAST_PIECE, 0, FRAG_FRAGMENTED, 2), "of two events");
        assert!(!read(2_000, 64_000, FRAG_FRAGMENTED | FRAG_LAST, 1));
    }
}
