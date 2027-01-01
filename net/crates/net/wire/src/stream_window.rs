//! Stream window subprotocol — receiver → sender credit grants.
//!
//! Ships over `SUBPROTOCOL_STREAM_WINDOW` on existing encrypted
//! sessions. Each grant carries the receiver's **absolute**
//! cumulative bytes-consumed count on the named stream; the sender
//! reconciles its credit state from that authoritative value.
//!
//! ## Why absolute, not additive
//!
//! An additive grant (`credit_bytes` added to the sender's
//! remaining credit) permanently strands credit when either a data
//! packet OR a grant is dropped on the wire. An absolute
//! `total_consumed` grant is self-healing: every arriving grant
//! carries the receiver's full accounting, so any single lost
//! grant is reconciled by the next one. Lost data packets leave
//! `tx_bytes_sent - total_consumed` elevated until recovery
//! (retransmit for `Reliable`, stream reset for `FireAndForget`),
//! but the sender's credit view converges exactly when the
//! receiver's view does.
//!
//! Wire layout: 16 bytes per message (`u64 stream_id LE` +
//! `u64 total_consumed LE`).

use bytes::{Buf, BufMut};

// The contracts below, `cfg_attr(verus_only, ..)`, are for Verus alone: no
// other build sees them. See `../proof/README.md`.
#[cfg(verus_only)]
use vstd::prelude::*;
#[cfg(verus_only)]
#[path = "../proof/src/formats_window.rs"]
pub(crate) mod formats;
#[cfg(verus_only)]
use formats::*;

/// Subprotocol ID for stream-window credit grants.
pub const SUBPROTOCOL_STREAM_WINDOW: u16 = 0x0B00;

/// Subprotocol ID for receiver → sender retransmit NACKs
/// ([`StreamNack`]). Sibling of the window grant: both are small
/// receiver-driven control messages about a stream's progress.
pub const SUBPROTOCOL_STREAM_NACK: u16 = 0x0B01;

/// Subprotocol ID for a sender → receiver stream reset ([`StreamReset`]):
/// the sender's reliable layer gave up retransmitting a gap, so the
/// receiver should fail any pending read on this stream now rather than
/// stall to a timeout (H-3).
pub const SUBPROTOCOL_STREAM_RESET: u16 = 0x0B02;

/// Subprotocol ID for receiver → sender positive SACK-range ACKs
/// ([`StreamAckRanges`]) — STREAM_ACK_BATCHING_AND_RANGES R-1.
/// Emission is capability-gated (`net.reliable.stream_ack_ranges@1`);
/// receivers accept unconditionally.
pub const SUBPROTOCOL_STREAM_ACK: u16 = 0x0B03;

/// Subprotocol ID for a receiver → sender [`StreamResetAck`].
pub const SUBPROTOCOL_STREAM_RESET_ACK: u16 = 0x0B04;

/// Subprotocol ID for a sender → receiver stream skip, which has the form of a
/// [`StreamReset`]: what lies below `resume_at` and has not arrived will not
/// come, because nobody wants it any more. The receiver goes on from there, and
/// nothing has failed: it delivers what it held behind the gaps, and its
/// readers are not told. The [`StreamWindow`] that names `resume_at` as received
/// acknowledges it; until then it is repeated. Only for a receiver that
/// announces `net.reliable.stream_skip@1`.
pub const SUBPROTOCOL_STREAM_SKIP: u16 = 0x0B05;

/// Fixed wire size of a [`StreamReset`] and a [`StreamResetAck`] in bytes.
#[cfg_attr(verus_only, verus_verify)]
pub const STREAM_RESET_SIZE: usize = 16;

/// Fixed wire size in bytes (`stream_id` + `total_consumed` + `ack_seq`).
#[cfg_attr(verus_only, verus_verify)]
pub const STREAM_WINDOW_SIZE: usize = 24;

/// Fixed wire size of a [`StreamNack`] in bytes.
#[cfg_attr(verus_only, verus_verify)]
pub const STREAM_NACK_SIZE: usize = 24;

/// Fixed header size of a [`StreamAckRanges`] (`stream_id` + `ack_seq`);
/// each range adds [`STREAM_ACK_RANGE_SIZE`] bytes.
#[cfg_attr(verus_only, verus_verify)]
pub const STREAM_ACK_HEADER_SIZE: usize = 16;

/// Wire size of one half-open `[start, end)` range in a
/// [`StreamAckRanges`].
#[cfg_attr(verus_only, verus_verify)]
pub const STREAM_ACK_RANGE_SIZE: usize = 16;

/// Max ranges carried per [`StreamAckRanges`] message. 16 ranges is
/// 272 wire bytes — comfortably one event inside a batched control
/// frame. The receiver's range index truncates newest-first to this
/// cap; the dropped oldest ranges are exactly the ones the next
/// cumulative-ack advance covers first.
#[cfg_attr(verus_only, verus_verify)]
pub const MAX_ACK_RANGES: usize = 16;

/// Receiver → sender credit grant. Authoritative: `total_consumed`
/// is the receiver's cumulative bytes-consumed count on the named
/// stream since it was opened. The sender uses this to recompute
/// `tx_credit_remaining = tx_window - (tx_bytes_sent - total_consumed)`,
/// making the mechanism self-healing against lost grants.
///
/// # Consumer-side validation
///
/// The codec accepts any `total_consumed: u64`. Pre-fix the doc-
/// comment's "self-healing" framing implied no further validation
/// was needed, but the formula
/// `tx_credit_remaining = tx_window - (tx_bytes_sent - total_consumed)`
/// underflows if a malformed or hostile peer sends
/// `total_consumed > tx_bytes_sent`. **The consumer MUST clamp
/// `total_consumed` to its local `tx_bytes_sent` watermark before
/// applying.** `StreamState::apply_authoritative_grant`
/// (`adapter/net/session.rs:1153-1154`) does this today; any
/// future consumer of this codec must do the same. The codec
/// layer cannot do the clamp itself because it doesn't know the
/// sender's local state.
#[cfg_attr(verus_only, verus_verify)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StreamWindow {
    /// Stream the grant applies to.
    pub stream_id: u64,
    /// Receiver's cumulative consumed-byte count on this stream.
    ///
    /// Consumers MUST clamp this to the local `tx_bytes_sent`
    /// watermark before deriving credit.
    pub total_consumed: u64,
    /// Receiver's cumulative reliable ack — the lowest sequence not yet
    /// contiguously received (`next_expected`). The sender prunes its
    /// retransmit window of everything below this (H-9).
    ///
    /// With the top bit set it acknowledges nothing. The rest then names how
    /// far a fire-and-forget receive half has seen, whatever it missed: one
    /// past the highest sequence it took in. A sender that opened its stream
    /// again tells by it whether the grant is from before. No sequence gets as
    /// far as that bit: at a thousand million packets a second it takes 292
    /// years. 0 if nothing has arrived.
    ///
    /// Only [`NamedSeq`] reads and writes this.
    pub ack_seq: u64,
}

/// What the `ack_seq` of a [`StreamWindow`] says. In the order of how much of
/// the stream it speaks of, an acknowledgement before a mere name.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct NamedSeq {
    /// Everything named is below this.
    pub seq: u64,
    /// Whether all of it has arrived.
    pub acknowledged: bool,
}

impl NamedSeq {
    const ONLY_SEEN: u64 = 1 << 63;

    /// A receive half that waits for nothing has seen sequences below `seq`.
    #[inline]
    pub fn seen(seq: u64) -> Self {
        Self {
            seq,
            acknowledged: seq == 0,
        }
    }

    /// Read an `ack_seq`.
    #[inline]
    pub fn decode(ack_seq: u64) -> Self {
        Self {
            seq: ack_seq & !Self::ONLY_SEEN,
            acknowledged: ack_seq & Self::ONLY_SEEN == 0,
        }
    }

    /// The `ack_seq` that says this.
    #[inline]
    pub fn encode(self) -> u64 {
        match self.acknowledged {
            true => self.seq,
            false => self.seq | Self::ONLY_SEEN,
        }
    }

    /// The `ack_seq` for a grant that takes the place of an older one not sent
    /// yet, which said `old`: the one that speaks of more of the stream. But an
    /// acknowledgement does not give way to a name from before: the grant may
    /// count more than what that had seen.
    #[inline]
    pub fn replace(old: u64, new: u64) -> u64 {
        let (before, now) = (Self::decode(old), Self::decode(new));
        if now.acknowledged && !before.acknowledged {
            return new;
        }
        before.max(now).encode()
    }
}

/// Errors produced by the codec. Shared by all three fixed-size
/// messages in this module, so the expected size is carried per
/// error rather than hardcoded in the message.
#[cfg_attr(verus_only, verus_verify(external_derive))]
#[derive(Debug, thiserror::Error)]
pub enum StreamWindowCodecError {
    /// Buffer shorter than the fixed wire size.
    #[error("truncated stream subprotocol message: {got} bytes (need {need})")]
    Truncated {
        /// Bytes received.
        got: usize,
        /// The message's fixed wire size.
        need: usize,
    },
    /// Buffer longer than the fixed wire size. Rejects garbage
    /// trailers rather than silently ignoring them.
    #[error("oversize stream subprotocol message: {got} bytes (need {need})")]
    Oversize {
        /// Bytes received.
        got: usize,
        /// The message's fixed wire size.
        need: usize,
    },
    /// Structurally invalid [`StreamAckRanges`] payload — bad length
    /// shape, range count, range bounds, ordering, or overlap.
    #[error("invalid stream-ack ranges: {reason}")]
    InvalidRanges {
        /// Which validation failed.
        reason: &'static str,
    },
}

/// Length gate shared by the three fixed-size codecs (`StreamWindow`,
/// `StreamNack`, `StreamReset`): require exactly `need` bytes, else
/// the matching `Truncated` / `Oversize` error carrying the REAL
/// expected size. Centralizing this is what stops a per-decoder size
/// literal from drifting out of sync with the wire size (the pre-fix
/// "need 16" message that outlived the 24-byte grant growth).
#[inline]
#[cfg_attr(verus_only, verus_spec(r => ensures r is Ok <==> data@.len() == need))]
fn require_exact_len(data: &[u8], need: usize) -> Result<(), StreamWindowCodecError> {
    match data.len() {
        n if n < need => Err(StreamWindowCodecError::Truncated { got: n, need }),
        n if n > need => Err(StreamWindowCodecError::Oversize { got: n, need }),
        _ => Ok(()),
    }
}

#[cfg_attr(verus_only, verus_verify)]
impl StreamWindow {
    /// Encode to a fixed 16-byte buffer.
    #[inline]
    #[cfg_attr(verus_only, verus_spec(r => ensures r@ == self.wire()))]
    pub fn encode(&self) -> [u8; STREAM_WINDOW_SIZE] {
        #[cfg(verus_only)]
        proof! { broadcast use {crate::formats::le_lens, crate::formats::slice_as_ref}; }
        let mut buf = [0u8; STREAM_WINDOW_SIZE];
        (&mut buf[..8]).put_u64_le(self.stream_id);
        (&mut buf[8..16]).put_u64_le(self.total_consumed);
        (&mut buf[16..]).put_u64_le(self.ack_seq);
        #[cfg(verus_only)]
        proof! { assert(buf@ =~= self.wire()); }
        buf
    }

    /// Decode a fixed-size message. Returns an error on truncated or
    /// oversize input.
    ///
    /// THEOREM. This accepts any 24 bytes and no others, and gives the message whose
    /// little-endian integers they are. It does not panic.
    #[cfg_attr(verus_only, verus_spec(r => ensures
        r is Ok <==> data@.len() == 24,
        r matches Ok(message) ==> message.wire() == data@,
    ))]
    pub fn decode(data: &[u8]) -> Result<Self, StreamWindowCodecError> {
        require_exact_len(data, STREAM_WINDOW_SIZE)?;
        #[cfg(verus_only)]
        proof! { broadcast use {crate::formats::le_lens, crate::formats::slice_as_ref}; }
        let mut cur = std::io::Cursor::new(data);
        let stream_id = cur.get_u64_le();
        let total_consumed = cur.get_u64_le();
        let ack_seq = cur.get_u64_le();
        #[cfg(verus_only)]
        proof! { assert(three(stream_id, total_consumed, ack_seq) =~= data@); }
        Ok(Self {
            stream_id,
            total_consumed,
            ack_seq,
        })
    }
}

/// Receiver → sender retransmit request. Names a stream and the gaps
/// the receiver is missing: `next_expected` is the lowest sequence not
/// yet received contiguously, and `missing_bitmap` bit `i` is set iff
/// `next_expected + 1 + i` is also still missing. The sender feeds this
/// to `ReliableStream::on_nack` to pull the matching retransmit
/// descriptors. Carries `stream_id` itself (rides `CONTROL_STREAM_ID`
/// like the window grant), so the sender doesn't depend on the packet
/// header's stream field.
#[cfg_attr(verus_only, verus_verify)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StreamNack {
    /// Stream the NACK applies to.
    pub stream_id: u64,
    /// Lowest sequence the receiver has not received contiguously.
    pub next_expected: u64,
    /// Bitmap of further missing sequences after `next_expected`.
    pub missing_bitmap: u64,
}

#[cfg_attr(verus_only, verus_verify)]
impl StreamNack {
    /// Encode to a fixed 24-byte buffer.
    #[inline]
    #[cfg_attr(verus_only, verus_spec(r => ensures r@ == self.wire()))]
    pub fn encode(&self) -> [u8; STREAM_NACK_SIZE] {
        #[cfg(verus_only)]
        proof! { broadcast use {crate::formats::le_lens, crate::formats::slice_as_ref}; }
        let mut buf = [0u8; STREAM_NACK_SIZE];
        (&mut buf[..8]).put_u64_le(self.stream_id);
        (&mut buf[8..16]).put_u64_le(self.next_expected);
        (&mut buf[16..]).put_u64_le(self.missing_bitmap);
        #[cfg(verus_only)]
        proof! { assert(buf@ =~= self.wire()); }
        buf
    }

    /// Decode a 24-byte message. Errors on truncated / oversize input.
    ///
    /// THEOREM. This accepts any 24 bytes and no others, and gives the message whose
    /// little-endian integers they are. It does not panic.
    #[cfg_attr(verus_only, verus_spec(r => ensures
        r is Ok <==> data@.len() == 24,
        r matches Ok(message) ==> message.wire() == data@,
    ))]
    pub fn decode(data: &[u8]) -> Result<Self, StreamWindowCodecError> {
        require_exact_len(data, STREAM_NACK_SIZE)?;
        #[cfg(verus_only)]
        proof! { broadcast use {crate::formats::le_lens, crate::formats::slice_as_ref}; }
        let mut cur = std::io::Cursor::new(data);
        let stream_id = cur.get_u64_le();
        let next_expected = cur.get_u64_le();
        let missing_bitmap = cur.get_u64_le();
        #[cfg(verus_only)]
        proof! { assert(three(stream_id, next_expected, missing_bitmap) =~= data@); }
        Ok(Self {
            stream_id,
            next_expected,
            missing_bitmap,
        })
    }
}

/// Receiver → sender positive SACK-range ACK (STREAM_ACK_BATCHING R-1).
///
/// Semantics, precisely: `ack_seq` cumulatively acknowledges every
/// sequence `< ack_seq` (identical to `StreamWindow::ack_seq` — the
/// receiver's `next_expected`). `ranges` selectively acknowledge
/// received runs **strictly above** `ack_seq` as half-open
/// `[start, end)` intervals. `ack_seq` itself is by definition the
/// missing head — it is never inside a range, and the cumulative run
/// is never duplicated as a range. Example: `ack_seq = 101`,
/// `ranges = [(102, 10001)]` ⇒ everything below 101 received, 101
/// missing, 102..=10000 received.
///
/// Wire order is DESCENDING by `end` (newest first): when the
/// receiver truncates to [`MAX_ACK_RANGES`] it drops the *oldest*
/// ranges — the ones the next cumulative advance covers first.
/// Ranges are fully merged: non-overlapping and non-adjacent.
///
/// The sender feeds this to `ReliableStream::on_ack_ranges`, which
/// removes SACKed packets from the retransmit window so one lost
/// head packet no longer RTO-floods everything behind it.
#[cfg_attr(verus_only, verus_verify)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamAckRanges {
    /// Stream the ack applies to.
    pub stream_id: u64,
    /// Cumulative ack — every sequence `< ack_seq` is received.
    pub ack_seq: u64,
    /// Received runs strictly above `ack_seq`: half-open
    /// `[start, end)`, descending by `end`, merged,
    /// `1..=MAX_ACK_RANGES` entries.
    pub ranges: Vec<(u64, u64)>,
}

#[cfg_attr(verus_only, verus_verify)]
impl StreamAckRanges {
    /// Minimum wire size: header + one range. A rangeless message is
    /// meaningless (the grant's `ack_seq` already covers the
    /// contiguous case) and is rejected by [`Self::decode`].
    pub const MIN_SIZE: usize = STREAM_ACK_HEADER_SIZE + STREAM_ACK_RANGE_SIZE;

    /// Maximum wire size (header + [`MAX_ACK_RANGES`] ranges).
    pub const MAX_SIZE: usize = STREAM_ACK_HEADER_SIZE + MAX_ACK_RANGES * STREAM_ACK_RANGE_SIZE;

    /// Encode to `16 + 16·n` bytes.
    // What it requires holds for every list of ranges that there can be:
    // `ack_ranges_round_trip` shows it from the size of an allocation.
    #[cfg_attr(verus_only, verus_spec(r =>
        requires self.ranges@.len() * 16 <= isize::MAX,
        ensures r@ == self.wire(),
    ))]
    pub fn encode(&self) -> Vec<u8> {
        let mut buf =
            Vec::with_capacity(STREAM_ACK_HEADER_SIZE + self.ranges.len() * STREAM_ACK_RANGE_SIZE);
        buf.put_u64_le(self.stream_id);
        buf.put_u64_le(self.ack_seq);
        #[cfg(verus_only)]
        proof! { assert(buf@ =~= two(self.stream_id, self.ack_seq) + ranges_wire(self.ranges@.take(0))); }
        #[cfg_attr(verus_only, verus_spec(it =>
            invariant
                it.seq().len() == self.ranges@.len(), forall|i: int| 0 <= i < it.seq().len() ==> *#[trigger] it.seq()[i] == self.ranges@[i],
                buf@ == two(self.stream_id, self.ack_seq) + ranges_wire(self.ranges@.take(it.index())),
        ))]
        for &(start, end) in &self.ranges {
            buf.put_u64_le(start);
            buf.put_u64_le(end);
            #[cfg(verus_only)]
            proof! {
                let done = self.ranges@.take(it.index());
                assert(self.ranges@.take(it.index() + 1) =~= done.push((start, end)));
                ranges_push(done, (start, end));
                assert(buf@ =~= two(self.stream_id, self.ack_seq) + ranges_wire(self.ranges@.take(it.index() + 1)));
            }
        }
        #[cfg(verus_only)]
        proof! { assert(self.ranges@.take(self.ranges@.len() as int) =~= self.ranges@); }
        buf
    }

    /// Decode with strict validation. Rejects: truncated / non-`16·n`
    /// bodies, zero or more than [`MAX_ACK_RANGES`] ranges, empty or
    /// inverted ranges, ranges not strictly above `ack_seq`, and any
    /// ordering that is not strictly-descending / merged (overlap or
    /// adjacency means the producer failed to merge — treat as
    /// malformed rather than guessing).
    ///
    /// THEOREM. This accepts bytes if and only if they are the encoding of a message
    /// with 1 to 16 ranges, none empty, all above `ack_seq`, each ending before the one
    /// before it begins with a gap between the two; and gives that message. It does not
    /// panic.
    #[cfg_attr(verus_only, verus_spec(r => ensures
        r matches Ok(message) ==> message.valid() && message.wire() == data@,
        r is Err ==> forall|message: StreamAckRanges| message.valid() ==> #[trigger] message.wire() != data@,
    ))]
    pub fn decode(data: &[u8]) -> Result<Self, StreamWindowCodecError> {
        #[cfg(verus_only)]
        proof! {
            broadcast use {crate::formats::le_lens, crate::formats::slice_as_ref};
            assert forall|m: StreamAckRanges| #[trigger] m.wire() == data@ implies data@.len() == 16 + 16 * m.ranges@.len() by { ranges_len(m.ranges@); }
        }
        if data.len() < Self::MIN_SIZE {
            return Err(StreamWindowCodecError::Truncated {
                got: data.len(),
                need: Self::MIN_SIZE,
            });
        }
        let body = data.len() - STREAM_ACK_HEADER_SIZE;
        if !body.is_multiple_of(STREAM_ACK_RANGE_SIZE) {
            return Err(StreamWindowCodecError::InvalidRanges {
                reason: "length is not header + 16*n",
            });
        }
        let n = body / STREAM_ACK_RANGE_SIZE;
        if n > MAX_ACK_RANGES {
            return Err(StreamWindowCodecError::InvalidRanges {
                reason: "range count exceeds MAX_ACK_RANGES",
            });
        }
        #[cfg(verus_only)]
        proof! { broadcast use {crate::formats::le_lens, crate::formats::slice_as_ref}; }
        let mut cur = std::io::Cursor::new(data);
        let stream_id = cur.get_u64_le();
        let ack_seq = cur.get_u64_le();
        #[cfg(verus_only)]
        proof! {
            assert(data@.take(16) =~= two(stream_id, ack_seq));
            assert(crate::formats::cursor_left(cur) =~= data@.skip(16));
            assert(data@.take(16) =~= two(stream_id, ack_seq) + ranges_wire(Seq::empty()));
        }
        let mut ranges = Vec::with_capacity(n);
        // Descending, merged: each range must end strictly below the
        // previous (newer) range's start — `end == prev_start` would
        // be adjacency the producer should have merged.
        let mut prev_start: Option<u64> = None;
        #[cfg_attr(verus_only, verus_spec(it =>
            invariant
                1 <= n <= 16, data@.len() == 16 + 16 * n, ranges@.len() == it.index(),
                data@.take(16) == two(stream_id, ack_seq),
                crate::formats::cursor_left(cur) == data@.skip(16 + 16 * it.index()),
                data@.take(16 + 16 * it.index()) == two(stream_id, ack_seq) + ranges_wire(ranges@),
                descending(ranges@, ack_seq),
                prev_start == (if it.index() == 0 { None } else { Some(ranges@[it.index() - 1].0) }),
                forall|m: StreamAckRanges| #[trigger] m.wire() == data@ ==> m.ranges@.len() == n && m.ranges@.take(it.index()) == ranges@,
        ))]
        for _ in 0..n {
            #[cfg(verus_only)]
            proof! { broadcast use {crate::formats::le_lens, crate::formats::slice_as_ref}; }
            let start = cur.get_u64_le();
            let end = cur.get_u64_le();
            #[cfg(verus_only)]
            proof_decl! {
                let ghost (i, done) = (it.index() as int, ranges@);
                let ghost left = data@.skip(16 + 16 * i);
                assert(left =~= two(start, end) + crate::formats::cursor_left(cur));
                assert(left.skip(16) =~= crate::formats::cursor_left(cur));
                assert(left.skip(16) =~= data@.skip(16 + 16 * (i + 1)));
                assert(data@.subrange(16 + 16 * i, 32 + 16 * i) =~= left.take(16));
                assert(left.take(16) =~= two(start, end));
                ranges_push(done, (start, end));
                assert(data@.take(16 + 16 * (i + 1)) =~= data@.take(16 + 16 * i) + two(start, end));
                assert(data@.take(16 + 16 * (i + 1)) =~= two(stream_id, ack_seq) + ranges_wire(done.push((start, end))));
                assert forall|m: StreamAckRanges| #[trigger] m.wire() == data@ implies m.ranges@[i] == (start, end) && m.ack_seq == ack_seq
                    && m.ranges@.take(i + 1) == done.push((start, end)) && (i > 0 ==> m.ranges@[i - 1] == done[i - 1]) by {
                    reads_head(m, data@, stream_id, ack_seq);
                    reads_range(m, data@, i, (start, end));
                    assert(m.ranges@.take(i + 1) =~= m.ranges@.take(i).push((start, end)));
                    if i > 0 { assert(m.ranges@.take(i)[i - 1] == done[i - 1]); }
                }
            }
            if start >= end {
                return Err(StreamWindowCodecError::InvalidRanges {
                    reason: "empty or inverted range",
                });
            }
            if start <= ack_seq {
                return Err(StreamWindowCodecError::InvalidRanges {
                    reason: "range not strictly above ack_seq",
                });
            }
            if let Some(ps) = prev_start {
                if end >= ps {
                    return Err(StreamWindowCodecError::InvalidRanges {
                        reason: "ranges not descending/merged",
                    });
                }
            }
            prev_start = Some(start);
            ranges.push((start, end));
        }
        #[cfg(verus_only)]
        proof! { assert(data@.take(data@.len() as int) =~= data@); }
        Ok(Self {
            stream_id,
            ack_seq,
            ranges,
        })
    }
}

/// Sender → receiver stream reset (H-3). The sender has given up on
/// everything below `resume_at`; the receiver fails any pending read on the
/// stream and continues from there.
///
/// A sender gives up because the link is down, so the first copy is usually
/// lost with it. It therefore repeats the reset until a [`StreamResetAck`]
/// comes back. Naming the sequence is what makes a repeat harmless: a receiver
/// already at or past it changes nothing, and packets from before the failure
/// that arrive late fall below it.
#[cfg_attr(verus_only, verus_verify)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StreamReset {
    /// Stream the reset applies to.
    pub stream_id: u64,
    /// The first sequence the sender may still send.
    pub resume_at: u64,
}

/// Receiver → sender: the [`StreamReset`] with these fields was applied.
#[cfg_attr(verus_only, verus_verify)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StreamResetAck {
    /// Stream that was reset.
    pub stream_id: u64,
    /// The reset's own `resume_at`.
    pub resume_at: u64,
}

#[cfg_attr(verus_only, verus_spec(r => ensures r@ == two(first, second)))]
fn encode_pair(first: u64, second: u64) -> [u8; STREAM_RESET_SIZE] {
    #[cfg(verus_only)]
    proof! { broadcast use crate::formats::le_lens; }
    let mut out = [0u8; STREAM_RESET_SIZE];
    out[..8].copy_from_slice(&first.to_le_bytes());
    out[8..].copy_from_slice(&second.to_le_bytes());
    #[cfg(verus_only)]
    proof! { assert(out@ =~= two(first, second)); }
    out
}

#[cfg_attr(verus_only, verus_verify)]
impl StreamResetAck {
    /// Encode to a fixed 16-byte buffer.
    #[cfg_attr(verus_only, verus_spec(r => ensures r@ == self.wire()))]
    pub fn encode(&self) -> [u8; STREAM_RESET_SIZE] {
        encode_pair(self.stream_id, self.resume_at)
    }

    /// Decode a 16-byte message. Errors on truncated / oversize input.
    ///
    /// THEOREM. This accepts any 16 bytes and no others, and gives the message whose
    /// little-endian integers they are. It does not panic.
    #[cfg_attr(verus_only, verus_spec(r => ensures
        r is Ok <==> data@.len() == 16,
        r matches Ok(message) ==> message.wire() == data@,
    ))]
    pub fn decode(data: &[u8]) -> Result<Self, StreamWindowCodecError> {
        let StreamReset {
            stream_id,
            resume_at,
        } = StreamReset::decode(data)?;
        Ok(Self {
            stream_id,
            resume_at,
        })
    }
}

#[cfg_attr(verus_only, verus_verify)]
impl StreamReset {
    /// Encode to a fixed 16-byte buffer.
    #[inline]
    #[cfg_attr(verus_only, verus_spec(r => ensures r@ == self.wire()))]
    pub fn encode(&self) -> [u8; STREAM_RESET_SIZE] {
        encode_pair(self.stream_id, self.resume_at)
    }

    /// Decode a 16-byte message. Errors on truncated / oversize input.
    ///
    /// THEOREM. This accepts any 16 bytes and no others, and gives the message whose
    /// little-endian integers they are. It does not panic.
    #[cfg_attr(verus_only, verus_spec(r => ensures
        r is Ok <==> data@.len() == 16,
        r matches Ok(message) ==> message.wire() == data@,
    ))]
    pub fn decode(data: &[u8]) -> Result<Self, StreamWindowCodecError> {
        require_exact_len(data, STREAM_RESET_SIZE)?;
        #[cfg(verus_only)]
        proof! { broadcast use {crate::formats::le_lens, crate::formats::slice_as_ref}; }
        let mut cur = std::io::Cursor::new(data);
        let reset = Self {
            stream_id: cur.get_u64_le(),
            resume_at: cur.get_u64_le(),
        };
        #[cfg(verus_only)]
        proof! { assert(reset.wire() =~= data@); }
        Ok(reset)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_round_trip() {
        let msg = StreamWindow {
            stream_id: 0xDEAD_BEEF_CAFE_F00D,
            total_consumed: 0x0102_0304_0506_0708,
            ack_seq: 0x1122_3344_5566_7788,
        };
        let bytes = msg.encode();
        assert_eq!(bytes.len(), STREAM_WINDOW_SIZE);
        let parsed = StreamWindow::decode(&bytes).unwrap();
        assert_eq!(parsed, msg);
    }

    #[test]
    fn test_decode_truncated_rejected() {
        let err = StreamWindow::decode(&[0u8; STREAM_WINDOW_SIZE - 1]).unwrap_err();
        assert!(matches!(
            err,
            StreamWindowCodecError::Truncated {
                need: STREAM_WINDOW_SIZE,
                ..
            }
        ));
        // The message must report the real expected size, not a
        // stale hardcoded one (pre-fix it said "need 16" while the
        // wire size had grown to 24 with `ack_seq`).
        assert!(err.to_string().contains("need 24"), "got: {err}");
    }

    #[test]
    fn test_decode_oversize_rejected() {
        let err = StreamWindow::decode(&[0u8; STREAM_WINDOW_SIZE + 1]).unwrap_err();
        assert!(matches!(
            err,
            StreamWindowCodecError::Oversize {
                need: STREAM_WINDOW_SIZE,
                ..
            }
        ));
    }

    #[test]
    fn test_decode_empty_rejected() {
        let err = StreamWindow::decode(&[]).unwrap_err();
        assert!(matches!(
            err,
            StreamWindowCodecError::Truncated { got: 0, .. }
        ));
    }

    #[test]
    fn test_endianness_is_little_endian() {
        // Explicit LE check — stream_id=1 must produce `01 00 ... 00`.
        let msg = StreamWindow {
            stream_id: 1,
            total_consumed: 1,
            ack_seq: 1,
        };
        let bytes = msg.encode();
        assert_eq!(bytes[0], 0x01);
        assert_eq!(bytes[1], 0x00);
        assert_eq!(bytes[8], 0x01);
        assert_eq!(bytes[9], 0x00);
        assert_eq!(bytes[16], 0x01);
        assert_eq!(bytes[17], 0x00);
    }

    #[test]
    fn stream_nack_round_trip() {
        let msg = StreamNack {
            stream_id: 0xABCD,
            next_expected: 7,
            missing_bitmap: 0b1010,
        };
        assert_eq!(StreamNack::decode(&msg.encode()).unwrap(), msg);
    }

    #[test]
    fn stream_reset_round_trip() {
        let msg = StreamReset {
            stream_id: 0x2000_0000_0000_0001,
            resume_at: 77,
        };
        assert_eq!(StreamReset::decode(&msg.encode()).unwrap(), msg);
        let ack = StreamResetAck {
            stream_id: msg.stream_id,
            resume_at: msg.resume_at,
        };
        assert_eq!(StreamResetAck::decode(&ack.encode()).unwrap(), ack);
        assert!(
            StreamReset::decode(&msg.encode()[..8]).is_err(),
            "the form without a sequence is refused, not read as zero"
        );
    }

    // ── StreamAckRanges (R-1) ────────────────────────────────────

    #[test]
    fn an_ack_seq_says_whether_it_acknowledges() {
        for (raw, seq, acknowledged) in [
            (0, 0, true),
            (7, 7, true),
            (1 << 63 | 7, 7, false),
            (u64::MAX, u64::MAX >> 1, false),
        ] {
            let named = NamedSeq { seq, acknowledged };
            assert_eq!(NamedSeq::decode(raw), named);
            assert_eq!(named.encode(), raw);
        }
        assert_eq!(NamedSeq::seen(7).encode(), 1 << 63 | 7);
        assert_eq!(NamedSeq::seen(0).encode(), 0, "nothing");
    }

    fn ack(ack_seq: u64, ranges: &[(u64, u64)]) -> StreamAckRanges {
        StreamAckRanges {
            stream_id: 0xF00D,
            ack_seq,
            ranges: ranges.to_vec(),
        }
    }

    #[test]
    fn ack_ranges_round_trip_single_and_max() {
        // The plan's canonical example: <101 received, 101 missing,
        // 102..=10000 received.
        let one = ack(101, &[(102, 10_001)]);
        assert_eq!(StreamAckRanges::decode(&one.encode()).unwrap(), one);

        // MAX_ACK_RANGES descending disjoint ranges.
        let ranges: Vec<(u64, u64)> = (0..MAX_ACK_RANGES as u64)
            .map(|i| {
                let hi = 10_000 - i * 100;
                (hi - 10, hi)
            })
            .collect();
        let full = ack(5, &ranges);
        let bytes = full.encode();
        assert_eq!(bytes.len(), StreamAckRanges::MAX_SIZE);
        assert_eq!(StreamAckRanges::decode(&bytes).unwrap(), full);
    }

    #[test]
    fn ack_ranges_rejects_rangeless_and_truncated() {
        // Header only (rangeless) is below MIN_SIZE.
        let err = StreamAckRanges::decode(&[0u8; STREAM_ACK_HEADER_SIZE]).unwrap_err();
        assert!(matches!(err, StreamWindowCodecError::Truncated { .. }));
        let err = StreamAckRanges::decode(&[]).unwrap_err();
        assert!(matches!(err, StreamWindowCodecError::Truncated { .. }));
    }

    #[test]
    fn ack_ranges_rejects_non_multiple_length() {
        let bytes = ack(1, &[(2, 3)]).encode();
        let mut long = bytes.clone();
        long.push(0);
        assert!(matches!(
            StreamAckRanges::decode(&long).unwrap_err(),
            StreamWindowCodecError::InvalidRanges { .. }
        ));
    }

    #[test]
    fn ack_ranges_rejects_too_many_ranges() {
        let ranges: Vec<(u64, u64)> = (0..(MAX_ACK_RANGES as u64 + 1))
            .map(|i| {
                let hi = 100_000 - i * 10;
                (hi - 2, hi)
            })
            .collect();
        let bytes = ack(1, &ranges).encode();
        assert!(matches!(
            StreamAckRanges::decode(&bytes).unwrap_err(),
            StreamWindowCodecError::InvalidRanges {
                reason: "range count exceeds MAX_ACK_RANGES"
            }
        ));
    }

    #[test]
    fn ack_ranges_rejects_bad_range_shapes() {
        // Empty range.
        assert!(matches!(
            StreamAckRanges::decode(&ack(1, &[(5, 5)]).encode()).unwrap_err(),
            StreamWindowCodecError::InvalidRanges {
                reason: "empty or inverted range"
            }
        ));
        // Inverted range.
        assert!(StreamAckRanges::decode(&ack(1, &[(9, 5)]).encode()).is_err());
        // Range at ack_seq (must be strictly above — ack_seq is the
        // missing head by definition).
        assert!(matches!(
            StreamAckRanges::decode(&ack(10, &[(10, 12)]).encode()).unwrap_err(),
            StreamWindowCodecError::InvalidRanges {
                reason: "range not strictly above ack_seq"
            }
        ));
        // Range below ack_seq (would duplicate the cumulative run).
        assert!(StreamAckRanges::decode(&ack(10, &[(3, 6)]).encode()).is_err());
    }

    #[test]
    fn ack_ranges_rejects_unmerged_or_ascending_order() {
        // Ascending (oldest first) — wire order must be newest first.
        assert!(matches!(
            StreamAckRanges::decode(&ack(1, &[(2, 4), (6, 8)]).encode()).unwrap_err(),
            StreamWindowCodecError::InvalidRanges {
                reason: "ranges not descending/merged"
            }
        ));
        // Adjacent (end == next start) — producer failed to merge.
        assert!(StreamAckRanges::decode(&ack(1, &[(6, 8), (4, 6)]).encode()).is_err());
        // Overlapping.
        assert!(StreamAckRanges::decode(&ack(1, &[(5, 9), (3, 7)]).encode()).is_err());
    }
}
