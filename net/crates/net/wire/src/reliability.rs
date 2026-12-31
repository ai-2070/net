//! Reliability modes for Net streams.
//!
//! Net supports two reliability modes:
//! - Fire-and-forget: No acknowledgments, maximum throughput
//! - Reliable: Per-stream reliability with selective NACKs

use bytes::Bytes;
use std::sync::Arc;
use std::time::Duration;

// Monotonic readings go through the `Clock` seam: `Instant` is
// `std::time::Instant` natively and `web_time::Instant` on wasm32,
// where `std::time::SystemClock::now()` compiles and then panics.
use crate::clock::{Clock, Instant, SystemClock};

use crate::path::{Loss, Path, PathShare};
use crate::protocol::{EventFrame, NackPayload, PacketFlags, HEADER_SIZE, TAG_SIZE};
use crate::stream_window::NamedSeq;

// The bookkeeping, apart from clocks and congestion: `proof/README.md` says
// what is proved of it.
pub(crate) mod nack;
mod received;
mod window;

use received::Received;
use window::{in_runs, speaks_of_sent, Numbered, Window};

/// One stream's delivery mode **and where it began** — the single
/// answer the wire's acknowledgement accounting, the consumer's
/// reorder cursor and the stream's producers all read.
///
/// A stream id is shared: a channel's publish stream id is derived
/// from the channel, so fire-and-forget and reliable producers land
/// on one id and the stronger contract wins. "This stream is
/// reliable" is therefore not enough to disposition a gap — the
/// sequences the stream carried *before* it was promoted were sent
/// by a mode that retained no descriptor, so no NACK can ever
/// produce them, while everything from the promotion on must be
/// delivered or the stream must fail. One boolean cannot separate
/// those two halves of one sequence space, and three owners each
/// guessing at the split is what produced an ACK for a packet
/// nobody received, a consumer stalled behind a fire-and-forget
/// loss, and a complete reliable message discarded as a duplicate.
///
/// So the split is a value, it is carried here, and it is
/// **signalled** rather than inferred: see
/// [`PacketFlags::MODE_BOUNDARY`].
///
/// # What a receive half promises
///
/// - **Fire-and-forget.** A packet is delivered when it arrives, at most once
///   (the replay window lets no copy in). None is held, asked for or
///   acknowledged, and nothing is ever waited for. The leaf's consumer drops
///   one that a later one overtook.
/// - **Reliable, from `boundary` on.** Each packet is delivered once and in the
///   order of the sequences. It is acknowledged once it is accepted, delivered
///   or held behind a missing one. What is missing is asked for and waited for,
///   and nothing else is: its sender keeps it until it is acknowledged or given
///   up on. What does not fit is not accepted, and so sent again.
/// - **Without the reliable flag on a reliable half.** It stays reliable if the
///   sender closes the stream and opens it again as fire-and-forget, and control
///   frames may ride on it. Such a packet is held in order like the others, but
///   nobody kept it: asked for one that is lost, its sender answers with an
///   empty packet of that sequence
///   ([`NetSession::answer_nack`](crate::session::NetSession::answer_nack)),
///   and the half goes on. A loss costs a round trip, and the reader is not
///   told, as of any fire-and-forget loss. Only the sender knows what it kept, so
///   a missing reliable packet is never given up on for this.
/// - **A reset** (`StreamReset`) gives up on what is below the sequence it
///   names. That is not waited for any more, and what was held of it is dropped,
///   acknowledged or not, and the reader told. Everything from there on is
///   kept. It does not say in which mode the sender goes on: a fire-and-forget
///   stream stays one.
/// - **Closed or evicted**, the stream goes on where it stopped once it is
///   opened again: after the last packet accepted. What was missing before that
///   is asked for, waited for, acknowledged and counted as ever, as its sender
///   keeps it and knows nothing of the close. It is not delivered: whoever closed
///   the stream asked for no more of it. If an eviction threw away
///   what was accepted and not delivered, the half has failed, which its reader
///   is told: it accepts and acknowledges nothing until the peer, which gives
///   up in time, resets the stream, or sends something new of the application
///   without the reliable flag. Then it is fire-and-forget by now, has nothing to
///   give up on, and the half goes on from there. All this is remembered for
///   [`MAX_CLOSED_TX_TAILS`](crate::session::MAX_CLOSED_TX_TAILS) streams of a
///   session.
///
/// The property test `what_is_sent_arrives_once_and_in_order` in `session` holds
/// a pair of sessions to that, and one in the leaf's `node` its consumer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamMode {
    /// Never retransmitted, never held. Every gap is a loss, and
    /// every gap is skippable.
    FireAndForget,
    /// Reliable from `boundary` on.
    Reliable {
        /// The first reliable sequence on this stream. Sequences
        /// below it were fire-and-forget: conceded, skippable,
        /// never NACKed. `boundary` and above are reliable:
        /// NACKed, held, never skipped, never acknowledged unless
        /// received.
        boundary: u64,
        /// Whether the boundary is the sender's stated one
        /// ([`PacketFlags::MODE_BOUNDARY`]) rather than the
        /// conservative one the receiver assumed until the signal
        /// arrives. An assumed boundary may be raised by the
        /// signal; a stated one is final.
        signalled: bool,
    },
}

impl StreamMode {
    /// Whether this mode retransmits, holds and NACKs.
    #[inline]
    pub const fn is_reliable(self) -> bool {
        matches!(self, Self::Reliable { .. })
    }

    /// The sequence below which a gap may be skipped without loss
    /// of a reliable obligation: the promotion boundary, or
    /// `u64::MAX` for a stream that never became reliable.
    #[inline]
    pub const fn skippable_below(self) -> u64 {
        match self {
            Self::FireAndForget => u64::MAX,
            Self::Reliable { boundary, .. } => boundary,
        }
    }
}

/// The header's fragment fields, as stamped on the original send.
///
/// `fragment_id`, `fragment_offset` and `frag_flags` are one-shot on
/// [`PacketBuilder::set_fragment`](crate::pool::PacketBuilder::set_fragment):
/// they are consumed by the build that carries them. A rebuild is a
/// second build, so a descriptor that does not carry them rebuilds
/// the piece with `frag_flags == 0` — a packet the receiver treats
/// as a whole event and hands its application as a partial payload.
/// That is why this rides the descriptor rather than a side table
/// keyed by `(stream_id, seq)`: the stamp's lifetime IS the
/// descriptor's, and a second lifetime to keep in step with it is
/// the leak shape the leaf's own stamp table had to be repaired for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct FragmentStamp {
    /// Group id within the session.
    pub fragment_id: u16,
    /// Byte offset of this piece inside the whole event.
    pub fragment_offset: u16,
    /// Raw `frag_flags` — see `protocol::FRAG_FRAGMENTED`.
    pub frag_flags: u8,
}

/// Pre-encryption inputs needed to rebuild a packet for
/// retransmission.
///
/// The reliable retransmit path used to stash the fully-encrypted
/// packet bytes, but every encrypted packet carries the cipher's
/// outer counter stamped at build time. Replaying those exact bytes
/// produces the same wire counter on the wire, which the receiver's
/// `update_rx_counter` rejects as a replay — making NACK-driven
/// recovery a no-op the first time it fired. Stashing the rebuild
/// inputs instead lets the retransmit driver call
/// `PacketBuilder::build` with a fresh counter on each retransmit,
/// so the receiver accepts the recovered packet.
#[derive(Debug, Clone)]
pub struct RetransmitDescriptor {
    /// Per-stream sequence number stamped on the packet header.
    pub seq: u64,
    /// Stream id for the rebuild call.
    pub stream_id: u64,
    /// Pre-encryption event payloads (the same `&[Bytes]` originally
    /// passed to `PacketBuilder::build`).
    pub events: Vec<Bytes>,
    /// Packet flags as stamped on the original send.
    pub flags: PacketFlags,
    /// The fragment stamp to restamp on a rebuild, or `None` for an
    /// unfragmented packet (which is every packet no fragmenting
    /// producer built).
    pub fragment: Option<FragmentStamp>,
    /// Header routing fields to restamp on a rebuild, or `None` for a
    /// packet built without them (every stream-path packet). The publish
    /// path stamps the channel and origin hashes the receiver routes on;
    /// a resend without them reaches the peer unroutable — dropped as
    /// surely as the lost original.
    pub header: Option<HeaderStamp>,
}

impl RetransmitDescriptor {
    /// The size of the packet on the wire.
    fn wire_bytes(&self) -> u64 {
        let events = self.events.iter().map(|e| EventFrame::LEN_SIZE + e.len());
        (HEADER_SIZE + TAG_SIZE + events.sum::<usize>()) as u64
    }
}

/// Header routing fields a rebuilt packet must carry again
/// ([`RetransmitDescriptor::header`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HeaderStamp {
    /// Wire `channel_hash` (the 16-bit fast-path view).
    pub channel_hash: u16,
    /// Wire `origin_hash`.
    pub origin_hash: u64,
    /// Wire `subprotocol_id`: which handler the packet is for. Zero for
    /// stream data. Without it a rebuilt packet would be delivered as data.
    pub subprotocol_id: u16,
}

/// Trait for reliability mode implementations.
///
/// Per crypto-session perf #133, the descriptor is exchanged as
/// `Arc<RetransmitDescriptor>` across the trait boundary. The
/// `RetransmitDescriptor` itself carries an inner
/// `Vec<Bytes>` of pre-encryption event payloads — at `max_pending =
/// 32` and ~10 events per packet that's ~320 `Bytes` refcounts
/// dangling off the retransmit window at any given time. Pre-fix
/// `on_send` moved the descriptor in by value (one Vec spine + one
/// refcount bump per inner `Bytes`), and `on_nack` /
/// `get_timed_out` deep-cloned the descriptor per retransmit (one
/// Vec alloc + N `Bytes` refcount bumps per emission). Wrapping in
/// `Arc` makes both paths one atomic refcount bump regardless of
/// the inner Vec's length.
pub trait ReliabilityMode: Send + Sync {
    /// Called when a packet is sent. The descriptor carries pre-
    /// encryption inputs so the retransmit path can rebuild a
    /// fresh-counter packet rather than replaying stale ciphertext.
    fn on_send(&mut self, descriptor: Arc<RetransmitDescriptor>);

    /// Called when a packet is received. Returns true if accepted.
    fn on_receive(&mut self, seq: u64) -> bool;

    /// Check if this mode requires acknowledgments
    fn needs_ack(&self) -> bool;

    /// Build a NACK payload if there are missing sequences
    fn build_nack(&self) -> Option<NackPayload>;

    /// Take-and-clear "an arrival just opened a hole no NACK has
    /// reported yet".
    ///
    /// **A cumulative ack cannot ask for a retransmit.** The
    /// receive path already sends its sender a window frame on
    /// arrival, carrying `ack_seq` — "I have everything below N" —
    /// and that is exactly the wrong shape for recovery: it says
    /// nothing about WHICH sequence at or above N is missing, so a
    /// sender holding descriptors for N..M learns only that its
    /// frontier has not moved, which is equally consistent with
    /// packets still in flight. The NACK is the actionable half,
    /// and delaying it to the next periodic sweep delays recovery
    /// by a whole tick for no reason: the arrival that revealed the
    /// hole is the moment the receiver knows.
    ///
    /// Taken, so one hole costs one report. Eight arrivals stacked
    /// behind one loss reveal the same hole once; only a NEW
    /// disjoint hole sets it again. Default `false` — a mode that
    /// tracks no gaps has none to open.
    fn take_gap_opened(&mut self) -> bool {
        false
    }

    /// Process a received NACK and return descriptors for the
    /// caller to rebuild + dispatch. The returned `Arc` clones
    /// share the inner `RetransmitDescriptor` allocation; the
    /// caller bumps the refcount instead of deep-cloning the
    /// `Vec<Bytes>` of events.
    fn on_nack(&mut self, nack: &NackPayload) -> Vec<Arc<RetransmitDescriptor>>;

    /// Get descriptors that need retransmission due to timeout. See
    /// [`Self::on_nack`] for the `Arc`-sharing contract.
    fn get_timed_out(&mut self) -> Vec<Arc<RetransmitDescriptor>>;

    /// The newest packet, to be sent once more, if its acknowledgement is late.
    ///
    /// When the last packet of a burst is lost, nothing arrives behind it and
    /// the receiver cannot ask for it. The timeout leaves room for a path that
    /// just got slower: at least 25 ms, where a round trip can take a tenth of
    /// one. This does not wait for that (RFC 8985 §7). It costs a duplicate if
    /// the packet was not lost, so it says nothing about the path: no loss, no
    /// backoff, and no attempt less. If more is missing, the receiver sees that
    /// now and asks for it. Default: nothing.
    fn take_tail_probe(&mut self) -> Option<Arc<RetransmitDescriptor>> {
        None
    }

    /// The lost packets that the congestion window has room for now, after an
    /// acknowledgement. [`Self::get_timed_out`] returns them as well, but only
    /// as often as it is called. Default: nothing.
    fn take_resends(&mut self) -> Vec<Arc<RetransmitDescriptor>> {
        Vec::new()
    }

    /// Join the path of the session's streams: start from the retransmit
    /// timeout they have learned instead of finding out again, add to it, and
    /// share their congestion window. Before anything is sent. Default:
    /// ignored.
    fn join_path(&mut self, _path: &Arc<Path>) {}

    /// Called when a fresh packet goes out on this stream: the unacked
    /// packets already waiting out a timeout backoff, to resend beside it.
    ///
    /// A packet lost to an outage has its timeout resends lost too, and
    /// each one doubles its backoff, so the next resend can land well after
    /// the path is back. Then the receiver holds everything behind the gap
    /// until a NACK round trip closes it, once per stream. A fresh send is
    /// the sender's own evidence that the path is worth trying now, so the
    /// stalled packets ride with it. Each returned packet's backoff clock
    /// restarts; its attempt count is kept, so it still never yields an RTT
    /// sample (Karn). At most once per RTO, so a busy stream cannot turn
    /// this into a resend storm. Default: nothing.
    fn take_backed_off(&mut self) -> Vec<Arc<RetransmitDescriptor>> {
        Vec::new()
    }

    /// Take-and-clear the "stream has given up" flag (H-3): `true` once
    /// after a packet exhausts `max_retries` while still unacked — the
    /// reliable layer can no longer recover that gap, so the caller
    /// should signal a stream reset to the peer rather than let it stall
    /// to a higher-level timeout. Default `false` (fire-and-forget never
    /// gives up — it tracks nothing).
    fn take_failed(&mut self) -> bool {
        false
    }

    /// The SENDER is giving up on this stream on purpose — the
    /// application stopped mid-send (e.g. a blob holder that could not
    /// push the rest of a chunk). Raises the same flag a retransmit
    /// give-up does, so the next retransmit tick tells the peer with a
    /// `StreamReset` and its pending read fails now instead of waiting
    /// out a timeout. Default no-op: fire-and-forget never promised
    /// delivery, so there is nothing to retract.
    fn abandon_send(&mut self) {}

    /// Nobody waits any more for the packet that was sent with just `event`,
    /// this very buffer. If it is unacknowledged, it is not sent again, and its
    /// sequence is returned. Default: `None`, as is the answer for any other
    /// packet.
    fn withdraw(&mut self, _event: &Bytes) -> Option<u64> {
        None
    }

    /// If the oldest packets are all withdrawn, and late enough to have been
    /// lost, forget them, and return the sequence that the receiver is to go on
    /// from.
    fn skip_withdrawn(&mut self) -> Option<u64> {
        None
    }

    /// Sender-side: the peer has acknowledged a reset, so every sequence
    /// below `resume_at`, which it named, is written off on both sides and the
    /// send half may go on. What was sent since stays, and so does a failure
    /// since. Default no-op.
    fn resume_send(&mut self, _resume_at: u64) {}

    /// Sender-side: this lifetime's send half is over — it gave up on a
    /// sequence ([`Self::abandoned_seq`]) or was abandoned on purpose
    /// ([`Self::abandon_send`]). Unlike the taken-and-cleared give-up
    /// flag, this stays: admission reads it (WIRE-12). Default `false`.
    fn send_failed(&self) -> bool {
        false
    }

    /// The receiver's cumulative ack — the lowest sequence not yet
    /// contiguously received (`next_expected`). The peer piggybacks this
    /// on its window grants so the sender can prune (H-9). Default 0
    /// (fire-and-forget tracks no sequence).
    fn rx_ack_seq(&self) -> u64 {
        0
    }

    /// The `ack_seq` of a grant for this receive half: its cumulative ack, or
    /// for one that has none, how far it has seen ([`NamedSeq`]).
    fn rx_grant_seq(&self) -> u64 {
        self.rx_ack_seq()
    }

    /// Sender-side: the peer's cumulative acknowledgement frontier
    /// as this sender applied it — every sequence below it was
    /// reported received. `None` when no cumulative ack has been
    /// applied (and always, for a mode that tracks nothing).
    ///
    /// [`Self::has_pending`] cannot stand in for this: exhausted
    /// descriptors are DELETED, so an empty window is equally
    /// consistent with "everything was acknowledged" and "the layer
    /// gave up". This is the acknowledgement half of that question
    /// and [`Self::abandoned_seq`] is the give-up half.
    fn ack_frontier(&self) -> Option<u64> {
        None
    }

    /// Sender-side: whether an acknowledgement that was applied says that
    /// the peer has `seq`. Its packet would not be sent again, and so the
    /// sequence must not go to another one. Default `false`.
    fn is_acknowledged(&self, _seq: u64) -> bool {
        false
    }

    /// Sender-side: the highest sequence this layer gave up on —
    /// deleted from the window with its retransmits exhausted.
    /// `None` when it has never given up on anything.
    fn abandoned_seq(&self) -> Option<u64> {
        None
    }

    /// Sender-side: a cumulative ack arrived — every sequence below
    /// `ack_seq` has been received, so drop them from the retransmit
    /// window (H-9). Without this, packets linger in `pending` on the
    /// happy path until they spuriously time out and get resent (and,
    /// post-H-3, spuriously give up).
    ///
    /// `next_seq` is the next sequence this side will hand out. Read it under
    /// the lock that guards this mode: whatever the peer has was handed out
    /// before. An acknowledgement of a later sequence comes from a peer that
    /// lies, or from an earlier stream with this id, so nothing of it is
    /// applied, and the answer is `false`. So it is for an `ack_seq` that
    /// acknowledges nothing ([`NamedSeq`]). Applied, it would count for packets
    /// not sent yet, which would then never be sent again.
    ///
    /// A sequence counts as handed out from its admission on, before its
    /// packet is sent and registered, so an acknowledgement that beats the
    /// registration is applied. Default: applied, as there is nothing to do.
    fn on_ack(&mut self, _ack_seq: u64, _next_seq: u64) -> bool {
        true
    }

    /// Sender-side: a positive SACK-range ack arrived (R-3).
    /// `ack_seq` carries the cumulative ack (applied exactly like
    /// [`Self::on_ack`]); `ranges` are half-open `[start, end)`
    /// received runs strictly above it. SACKed packets are REMOVED
    /// from the retransmit window — the receiver has them, so they
    /// leave in-flight accounting and are never retransmit-eligible
    /// again. This is what stops one lost head packet from RTO-
    /// flooding every tracked packet behind it. Not applied, and
    /// `false`, if it or a range is past `next_seq`, as for
    /// [`Self::on_ack`]. Default: nothing to do (fire-and-forget
    /// tracks nothing).
    fn on_ack_ranges(&mut self, _ack_seq: u64, _ranges: &[(u64, u64)], _next_seq: u64) -> bool {
        true
    }

    /// Receiver-side: the current out-of-order received runs above
    /// [`Self::rx_ack_seq`], newest-first (descending by end), at
    /// most `max_ranges` entries — the payload of an outgoing
    /// `StreamAckRanges` (R-4). Default empty (fire-and-forget
    /// tracks nothing; a gapless reliable stream has none).
    fn build_ack_ranges(&self, _max_ranges: usize) -> Vec<(u64, u64)> {
        Vec::new()
    }

    /// How many more packets may be tracked for retransmission
    /// before [`Self::on_send`] would have to evict a still-
    /// unacknowledged descriptor, or `None` when this mode tracks
    /// no descriptors at all.
    ///
    /// Byte credit and descriptor capacity are **independent
    /// bounds**, and a sender that admits on bytes alone can outrun
    /// this one: with a 512 KiB window and the default
    /// 1024-descriptor cap, 1025 one-byte reliable messages cost
    /// ~91 KiB — admitted on credit, and the last silently
    /// evicts the oldest unacknowledged descriptor, which no NACK
    /// or RTO can recover afterwards. `has_pending` cannot answer
    /// that question: it says *something* is tracked, not that
    /// *everything* accepted still is. A send path that wants
    /// ownership of every packet it admits checks this first and
    /// refuses instead.
    fn retransmit_headroom(&self) -> Option<usize> {
        None
    }

    /// Allow `max_pending` packets in the retransmit window, for a stream
    /// whose send window grew. Default no-op.
    fn grow_retransmit_window(&mut self, _max_pending: usize) {}

    /// Reserve retransmit slots for `positions` packets that are being
    /// admitted now and will register their descriptors later (RPC-06).
    ///
    /// A checked-but-unreserved headroom is stale by the time the packet
    /// is on the wire: two concurrent calls each saw room for themselves
    /// and together evicted a descriptor. A reservation is settled by
    /// [`Self::register_reserved`] or [`Self::release_reserved`].
    ///
    /// A slot is not yet room in the congestion window:
    /// [`Self::try_clear`] asks for that, packet by packet.
    ///
    /// A refusal reserves nothing. Default: this mode tracks nothing.
    fn try_reserve(&mut self, _positions: usize) -> ReserveOutcome {
        ReserveOutcome::Untracked
    }

    /// Ask the congestion window for room for one packet of `bytes` that is
    /// to be sent now. `true` puts them in flight, until
    /// [`Self::register_reserved`] or [`Self::release_cleared`] settles them:
    /// a burst of sends cannot all pass a check none of them has yet consumed
    /// (WIRE-14, in part). A stream with nothing in flight always has room.
    /// Default: no congestion state, so always.
    fn try_clear(&mut self, _bytes: u32) -> bool {
        true
    }

    /// Give back what [`Self::try_clear`] put in flight for a packet that
    /// will not be sent. Default no-op.
    fn release_cleared(&mut self, _bytes: u32) {}

    /// Register the descriptor of a packet whose slot
    /// [`Self::try_reserve`] took, consuming the reservation and the
    /// `cleared` bytes [`Self::try_clear`] put in flight for it. Zero is a
    /// packet that was not held to the congestion window, which counts in it
    /// all the same. Never evicts. Default no-op.
    fn register_reserved(&mut self, _descriptor: Arc<RetransmitDescriptor>, _cleared: u32) {}

    /// Give back `positions` reservations whose packets will not be sent.
    /// Default no-op.
    fn release_reserved(&mut self, _positions: usize) {}

    /// Check if there are unacknowledged packets
    fn has_pending(&self) -> bool;

    /// Whether this send half still owes anything: unacknowledged packets,
    /// or admitted packets that have not registered yet. A stream removed
    /// while either is true leaves its receiver a hole no successor can
    /// fill. Default: [`Self::has_pending`].
    fn has_outstanding(&self) -> bool {
        self.has_pending()
    }

    /// The wire bytes of the packets that are not acknowledged. Walks them all.
    /// Default: none are kept.
    fn unacknowledged_bytes(&self) -> u64 {
        0
    }

    /// Test-only: every retained descriptor, oldest first.
    #[cfg(test)]
    fn get_timed_out_for_test(&self) -> Vec<Arc<RetransmitDescriptor>> {
        Vec::new()
    }

    /// Receiver-side: forget everything tracked about what the peer
    /// has sent on this stream, leaving the send half untouched.
    ///
    /// Called when the peer resets the stream: the gap it gave up on
    /// will never be filled, and it may reopen the id from sequence
    /// 0, which a stale `next_expected` would reject as a duplicate.
    /// Default no-op (fire-and-forget tracks no receive state).
    fn reset_rx(&mut self) {}

    /// Receiver-side: the receive cursor a REPLACEMENT mode must
    /// resume at — the first sequence this mode cannot prove
    /// arrived. `None` when nothing has arrived at all.
    ///
    /// Read by `StreamState::ensure_reliable` when a reliable
    /// arrival lands on a stream whose sender never signalled
    /// [`crate::protocol::PacketFlags::MODE_BOUNDARY`]. Everything
    /// below the answer is treated as a conceded fire-and-forget
    /// prefix, which is a claim of receipt: it is never NACKed and
    /// the cumulative ack passes over it. So the answer must be a
    /// CONTIGUOUS frontier and never a high-water mark.
    ///
    /// **R4-1: a high-water mark here is a false ACK.** A producer
    /// that takes reliability per handle can put reliable 1 between
    /// fire-and-forget 0 and 2 on one shared sequence space. If 1
    /// is lost, answering "2 arrived, so resume at 3" concedes a
    /// reliable sequence whose sender is still holding a descriptor
    /// for it and would have rebuilt it on the first NACK.
    /// Answering "1 is the first I cannot prove" NACKs exactly the
    /// hole, and a conforming producer's later stated boundary
    /// still raises the concession to where it belongs
    /// ([`Self::concede_rx_below`]).
    ///
    /// Default `None` — "nothing accepted" is the safe answer for
    /// a mode that tracks no receive state, because it leaves the
    /// replacement's cursor at zero.
    fn rx_resume_point(&self) -> Option<u64> {
        None
    }

    /// Receiver-side: where a stream goes on that is opened again: past
    /// everything accepted, delivered or not. Default 0.
    fn rx_end(&self) -> u64 {
        0
    }

    /// Receiver-side: one past the highest sequence that has arrived.
    /// Default [`Self::rx_end`].
    fn rx_seen(&self) -> u64 {
        self.rx_end()
    }

    /// Receiver-side: go on after a half that had seen this much. Default
    /// no-op.
    fn resume_rx_seen(&mut self, _seen: u64) {}

    /// Receiver-side: what has arrived, if something is missing below
    /// [`Self::rx_end`]. Default `None`.
    fn rx_arrivals(&self) -> Option<Arrivals> {
        None
    }

    /// Receiver-side: go on with `arrivals` of an earlier half. Default no-op.
    fn resume_rx_with(&mut self, _arrivals: Arrivals) {}

    /// Receiver-side: the promotion boundary — expect
    /// `next_expected` next, with nothing recorded as missing below
    /// it.
    ///
    /// The other half of the upgrade handoff: everything below
    /// `next_expected` arrived under a mode that retained no
    /// descriptor for it, so it is as acknowledged as it will ever
    /// be and must not be NACKed. Above
    /// [`ReliableStream::SEQUENCE_END`] it changes nothing. Default no-op.
    fn resume_rx_at(&mut self, _next_expected: u64) {}

    /// Receiver-side: RAISE the promotion boundary to `boundary`,
    /// conceding the fire-and-forget sequences between the old one
    /// and the new, and keeping every reliable range above it.
    /// Returns whether the boundary moved.
    ///
    /// Only a SIGNALLED boundary
    /// ([`crate::protocol::PacketFlags::MODE_BOUNDARY`]) may call
    /// this, and only upward. Until the signal lands, a receiver
    /// that sees reliable traffic promotes at its own cursor — the
    /// conservative boundary, which concedes nothing and NACKs the
    /// hole. When the signal then names a higher boundary, the
    /// sequences below it were fire-and-forget after all, and this
    /// is what releases the stream from a hole no retransmit could
    /// ever fill. A boundary above [`ReliableStream::SEQUENCE_END`]
    /// changes nothing. Default no-op returning `false`.
    fn concede_rx_below(&mut self, _boundary: u64) -> bool {
        false
    }

    /// Receiver-side: whether this mode is still holding receive
    /// obligations for sequences it has already ACCEPTED — the
    /// out-of-order runs above its cumulative frontier.
    ///
    /// **R4-9: acceptance, not buffering, is what creates the
    /// obligation.** An accepted out-of-order sequence is reported
    /// to its sender as positively received — cumulatively by
    /// [`Self::rx_ack_seq`] and by range through
    /// [`Self::build_ack_ranges`] — and once that SACK lands the
    /// sender drops the only copy. Between acceptance here and the
    /// frame's insertion into the session's in-order hold there is
    /// an interval where the bytes are owned by neither: the hold
    /// is empty, so "is anything buffered" answers no, while the
    /// range index already says "I have it". Anything that destroys
    /// the receive half in that interval — eviction, closure —
    /// must read THIS, or it discards acknowledged data and leaves
    /// the peer waiting on a delivery nothing will ever make.
    ///
    /// Default `false`: a mode that tracks no receive ranges
    /// acknowledges nothing positively, so it owes nothing.
    fn rx_accepted_undelivered(&self) -> bool {
        false
    }

    /// Get the name of this reliability mode
    fn name(&self) -> &'static str;
}

/// What a receive half had and missed, for the one that follows it
/// ([`ReliabilityMode::rx_arrivals`]).
pub struct Arrivals(Received);

/// Outcome of [`ReliabilityMode::try_reserve`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReserveOutcome {
    /// The slots are held; settle every one of them.
    Reserved,
    /// This mode keeps no descriptors, so there is nothing to settle.
    Untracked,
    /// Not enough retransmit slots are unclaimed. Retryable: an
    /// acknowledgement frees one.
    DescriptorsFull,
}

/// Fire-and-forget reliability mode.
///
/// No acknowledgments, no retransmission, maximum throughput.
/// Suitable for:
/// - LLM token streams
/// - Embeddings
/// - Intermediate activations
/// - Metrics/telemetry
#[derive(Debug, Default)]
pub struct FireAndForget {
    /// The first sequence this receiver cannot prove arrived: the
    /// CONTIGUOUS frontier of what the peer has sent on this
    /// stream, and the cursor a reliable replacement resumes at
    /// ([`ReliabilityMode::rx_resume_point`]).
    ///
    /// A high-water mark is the wrong fact for that handoff: it
    /// cannot tell "0, 1 and 2 all arrived" from "0 and 2 arrived
    /// and 1 was lost", and the replacement treats everything
    /// below its cursor as received. One counter answers both
    /// questions this mode is asked — whether anything arrived
    /// (`received`) and how far the arrivals are unbroken — for
    /// one compare and one increment per packet, which is what a
    /// mode whose contract is "no receive bookkeeping" can afford.
    /// Out-of-order arrivals above the frontier are accepted and
    /// delivered exactly as before; they simply do not advance it,
    /// because nothing here retains the runs that would prove the
    /// hole was filled.
    next_contiguous: u64,
    /// One past the highest sequence that has arrived. Only names it
    /// ([`ReliabilityMode::rx_grant_seq`]): it proves nothing of the others.
    seen: u64,
    /// Whether anything has arrived. Sequence 0 having arrived and
    /// nothing having arrived are different facts, and a frontier
    /// of 0 is both.
    received: bool,
}

impl FireAndForget {
    /// Create a new fire-and-forget mode
    pub fn new() -> Self {
        Self::default()
    }
}

impl ReliabilityMode for FireAndForget {
    #[inline]
    fn on_send(&mut self, _descriptor: Arc<RetransmitDescriptor>) {
        // Nothing to track
    }

    #[inline]
    fn on_receive(&mut self, seq: u64) -> bool {
        self.received = true;
        // Any order will do. But what is below here has arrived, or is given up
        // on, or is of a stream that was closed: this one is late.
        if seq < self.next_contiguous {
            return false;
        }
        if seq == self.next_contiguous {
            self.next_contiguous += 1;
        }
        self.seen = self.seen.max(seq.saturating_add(1));
        true
    }

    #[inline]
    fn rx_grant_seq(&self) -> u64 {
        NamedSeq::seen(self.seen).encode()
    }

    #[inline]
    fn rx_seen(&self) -> u64 {
        self.seen
    }

    fn resume_rx_seen(&mut self, seen: u64) {
        self.seen = seen;
    }

    #[inline]
    fn rx_resume_point(&self) -> Option<u64> {
        self.received.then_some(self.next_contiguous)
    }

    #[inline]
    fn rx_end(&self) -> u64 {
        self.next_contiguous
    }

    /// Nothing below is coming. It only matters if the stream becomes
    /// reliable: then nothing below is waited for.
    fn resume_rx_at(&mut self, next_expected: u64) {
        self.received = true;
        self.next_contiguous = next_expected;
    }

    fn concede_rx_below(&mut self, boundary: u64) -> bool {
        let moves = boundary > self.next_contiguous;
        if moves {
            self.resume_rx_at(boundary);
        }
        moves
    }

    /// The peer gave up on its send half and may reopen this id
    /// from sequence 0, so the frontier the next lifetime is
    /// measured against is a fresh one.
    #[inline]
    fn reset_rx(&mut self) {
        self.next_contiguous = 0;
        self.seen = 0;
        self.received = false;
    }

    #[inline]
    fn needs_ack(&self) -> bool {
        false
    }

    #[inline]
    fn build_nack(&self) -> Option<NackPayload> {
        None
    }

    #[inline]
    fn on_nack(&mut self, _nack: &NackPayload) -> Vec<Arc<RetransmitDescriptor>> {
        Vec::new()
    }

    #[inline]
    fn get_timed_out(&mut self) -> Vec<Arc<RetransmitDescriptor>> {
        Vec::new()
    }

    #[inline]
    fn has_pending(&self) -> bool {
        false
    }

    #[inline]
    fn name(&self) -> &'static str {
        "fire-and-forget"
    }
}

/// Unacknowledged packet waiting for ACK/NACK
#[derive(Debug, Clone)]
struct UnackedPacket {
    /// Pre-encryption rebuild inputs. Stashing the descriptor (not
    /// the encrypted bytes) is what lets the retransmit path
    /// produce a fresh-counter packet on each NACK / timeout.
    ///
    /// Per crypto-session perf #133, the descriptor is held behind
    /// an `Arc` so that the retransmit emissions (`on_nack` /
    /// `get_timed_out`) clone the refcount instead of deep-cloning
    /// the inner `Vec<Bytes>` events list.
    descriptor: Arc<RetransmitDescriptor>,
    /// Time when packet was sent
    sent_at: Instant,
    /// Its size on the wire.
    bytes: u64,
    /// Taken for lost, and waiting for room to be sent again.
    lost: bool,
    /// Nobody wants it any more ([`ReliabilityMode::withdraw`]).
    withdrawn: bool,
    /// When the packet was first sent, if it was sent more than once. Its
    /// acknowledgement then gives no round trip, as it may answer either
    /// (Karn), but one that it cannot exceed.
    first_sent_at: Option<Instant>,
    /// How many times it timed out. A resend that a NACK asked for is not
    /// counted: the peer is there, and the count decides when it is not.
    retries: u8,
    /// How many resends were reported lost and repeated for it.
    resends_lost: u8,
    /// How many times the RTO is doubled for the current wait: what the
    /// stream had backed off to when the packet was sent, and one more for
    /// each timeout since.
    backoff: u8,
}

impl Numbered for UnackedPacket {
    #[inline]
    fn seq(&self) -> u64 {
        self.descriptor.seq
    }
}

impl UnackedPacket {
    /// Note that the packet is sent again at `now`.
    #[inline]
    fn sent_again(&mut self, now: Instant) {
        self.first_sent_at.get_or_insert(self.sent_at);
        self.sent_at = now;
        self.lost = false;
    }
}

/// A packet that a NACK named and that was sent again for it, but that may
/// only have been overtaken: the congestion window is not cut for it yet.
#[derive(Debug, Clone, Copy)]
struct Suspect {
    seq: u64,
    bytes: u64,
    /// When it was sent first, and when it was reported missing.
    sent_at: Instant,
    reported_at: Instant,
}

/// How many of the sequences above `seq` lie in `ranges`.
fn received_above(seq: u64, ranges: &[(u64, u64)]) -> u64 {
    ranges
        .iter()
        .map(|&(start, end)| end.saturating_sub(start.max(seq.saturating_add(1))))
        .fold(0, u64::saturating_add)
}

/// How many of the sequences above `seq` a NACK shows to have arrived: those
/// it does not name, up to one behind the last that it names.
fn shown_received_above(seq: u64, nack: &NackPayload) -> u64 {
    let named = 64 - nack.missing_bitmap.leading_zeros();
    let arrived = (0..named)
        .filter(|bit| nack.missing_bitmap & (1 << bit) == 0)
        .filter(|&bit| nack.next_expected.saturating_add(1 + u64::from(bit)) > seq)
        .count();
    arrived as u64 + 1
}

/// What the packets of one acknowledgement say about the path.
#[derive(Default)]
struct Acknowledged {
    /// The round trip of the newest one that was sent once.
    round_trip: Option<Duration>,
    /// Of those sent again: a round trip that the path's cannot exceed, and
    /// the longest backoff.
    at_most: Option<Duration>,
    backoff: u8,
    /// Wire bytes of all of them, and of those that were taken for lost.
    bytes: u64,
    lost: u64,
    /// When the newest one was sent.
    newest: Option<Instant>,
}

impl Acknowledged {
    fn add(&mut self, packet: &UnackedPacket, now: Instant) {
        self.bytes += packet.bytes;
        if packet.lost {
            self.lost += packet.bytes;
        }
        self.newest = self.newest.max(Some(packet.sent_at));
        let Some(first) = packet.first_sent_at else {
            self.round_trip = Some(now.duration_since(packet.sent_at));
            return;
        };
        let since = now.duration_since(first);
        self.at_most = Some(self.at_most.map_or(since, |least| least.min(since)));
        self.backoff = self.backoff.max(packet.backoff);
    }
}

/// Reliable stream mode with selective NACKs.
///
/// Features:
/// - Bounded retransmit window ([`Self::DEFAULT_MAX_PENDING`] packets or more)
/// - Selective NACKs (receiver-driven)
/// - Per-stream state
/// - Configurable RTO
///
/// Suitable for:
/// - Tool call results
/// - Guardrail decisions
/// - Session lifecycle events
/// - Error propagation
pub struct ReliableStream {
    /// What arrived, and what the peer is told of it.
    received: Received,
    /// NACK-vs-SACK contradictions observed: a NACK named a seq that
    /// a prior SACK (in `window`) positively acknowledged.
    /// Positive ack wins — the packet is already out of the window —
    /// so this only counts (R-3). Also counts acknowledgements of sequences
    /// not handed out yet. Best-effort signal, NOT proof of a
    /// hostile peer: the receiver's NACK and SACK for one gap travel
    /// as separate datagrams and can reorder on the wire (or a stale
    /// prior-tick NACK can arrive after a fresher SACK), so an honest
    /// receiver on a lossy/jittery path trips this too. Treat a
    /// non-zero value as "investigate," not "ban."
    protocol_anomalies: u64,
    /// The unacknowledged packets, and the slots for more.
    window: Window<UnackedPacket>,
    /// Retransmit timeout
    rto: Duration,
    /// Maximum retries per packet
    max_retries: u8,
    /// Number of unacknowledged packets evicted from `pending` because
    /// the window was full when `on_send` arrived. The evicted packet
    /// went on the wire (the caller already issued the syscall) but
    /// is no longer tracked for retransmit — a NACK for that seq can
    /// no longer recover it. This counter surfaces the silent loss
    /// to the metrics layer so operators can size `max_pending` for
    /// their actual sustained reliable-stream throughput. Pre-fix
    /// the eviction was unobservable.
    untracked_evictions: u64,
    /// Set when a packet exhausts `max_retries` while still unacked
    /// (H-3): the reliable layer has given up on that gap. Taken-and-
    /// cleared via [`Self::take_failed`] so the owning node can signal a
    /// stream reset to the peer rather than let it stall to a timeout.
    failed: bool,
    /// Smoothed RTT estimate (RFC 6298, α=1/8); `None` until the first
    /// RTT sample. Drives the adaptive `rto` (H-5).
    srtt: Option<Duration>,
    /// RTT variance estimate (RFC 6298, β=1/4).
    rttvar: Duration,
    /// Fast-recovery "recover point" (T-1): the `next_expected` of the
    /// loss episode currently being recovered. `Some(r)` means we've
    /// already reacted to the gap at `r` (resent + one window cut) and are
    /// awaiting its repair; further NACKs at `next_expected <= r` are
    /// duplicates (the receiver re-NACKs every tick, faster than one RTT
    /// on a high-RTT link) and must not re-resend, re-halve the window, or
    /// bump `retries` toward a spurious give-up. They still count for what
    /// they add: a hole not resent yet, or a resend that is overdue.
    /// Cleared (`None`) once a cumulative ack advances past `r`.
    recover: Option<u64>,
    /// Packets resent for a NACK whose loss is not certain. See
    /// [`Self::settle_suspects`].
    suspects: Vec<Suspect>,
    /// When [`ReliabilityMode::take_backed_off`] last returned packets;
    /// it returns nothing again until one RTO has passed.
    last_backed_off_resend: Option<Instant>,
    /// Set by [`ReliabilityMode::abandon_send`]; never cleared.
    send_abandoned: bool,
    /// How many times the RTO is doubled for a new packet (RFC 6298 §5.5 to
    /// §5.7). An acknowledged packet that was resent leaves its backoff here,
    /// and the next RTT sample clears it.
    ///
    /// Such a packet gives no sample (Karn). On a path slower than the
    /// initial RTO every packet is one, and with the backoff kept per packet
    /// only, each new one started over at 50 ms, was resent before its
    /// acknowledgement could arrive, and the stream never learned the RTT.
    backoff: u8,
    /// This stream's part of the session's congestion window: what `window`
    /// and the cleared packets have in flight. See
    /// [`ReliabilityMode::join_path`].
    share: PathShare,
}

impl ReliableStream {
    /// Default retransmit timeout — the starting RTO before any RTT
    /// sample, and the value used by fixed-RTO callers.
    pub const DEFAULT_RTO: Duration = Duration::from_millis(50);

    /// Lower bound on the adaptive RTO (H-5). Floors the estimate so a
    /// near-zero localhost RTT can't drive the RTO below the grant-drain
    /// + processing latency and cause spurious resends.
    pub const MIN_RTO: Duration = Duration::from_millis(10);

    /// The RTO of a stream whose session has not learned its path's round
    /// trip. [`Self::DEFAULT_RTO`] is too short for most paths between
    /// continents; QUIC assumes a round trip of 333 ms. It lasts until the
    /// session's first acknowledgement, and a lost packet with others behind
    /// it does not wait for it: the receiver asks for that one.
    pub const UNKNOWN_PATH_RTO: Duration = Duration::from_millis(300);

    /// The RTO stays above the smoothed round trip by at least this and an
    /// eighth of that round trip. The measured variance of a steady path goes
    /// to nearly nothing, and then a small step in the delay would time out
    /// everything in flight.
    const LEAST_RTO_MARGIN: Duration = Duration::from_millis(25);

    /// Upper bound on the adaptive RTO (H-5). Caps how long a genuinely
    /// lost packet waits before the timeout backstop resends it.
    pub const MAX_RTO: Duration = Duration::from_secs(2);

    /// Default max pending packets — also the floor when the window is
    /// auto-sized from a stream's tx-window (see
    /// [`Self::max_pending_for_window`]).
    ///
    /// It holds 1 MiB in the smallest packets that a sender fills, on a stream
    /// with the default window. Every receiver takes in packets this far ahead
    /// of a gap.
    pub const DEFAULT_MAX_PENDING: usize = 1_024;

    /// Lower bound on the per-packet size assumed when sizing the
    /// retransmit window from a tx-window. The window must track at least
    /// `tx_window / MIN_TRACKED_PACKET_BYTES` packets so nothing in flight
    /// is evicted before it can be retransmitted. 512 B covers bulk (MTU)
    /// and typical control packets; sub-512 B spam on a huge window is the
    /// only residual eviction risk — surfaced loudly via
    /// [`Self::untracked_evictions`] (H-2).
    pub const MIN_TRACKED_PACKET_BYTES: u32 = 512;

    /// Hard cap on the auto-sized retransmit window, bounding the pending
    /// queue's worst-case growth under sustained loss.
    pub const MAX_RETRANSMIT_WINDOW: usize = 16_384;

    /// Retransmit attempts a packet gets before the reliable layer
    /// declares its gap unrecoverable and fails the stream (H-3).
    ///
    /// **The count only means anything together with the backoff.**
    /// `retries` counts ATTEMPTS, not evidence of loss: a receiver
    /// whose acknowledgement is merely late is indistinguishable,
    /// from here, from one that never got the packet. With a fixed
    /// RTO and three attempts the budget expired 200 ms after a
    /// packet went unacked, so a browser tab starved for a second —
    /// a loaded CI runner, a GC pause, a layout storm — had its
    /// healthy reliable stream RESET with every byte delivered and
    /// nothing lost, and every later payload on that stream dropped
    /// against the receive half it had just retired. Attempts are
    /// now paced by [`Self::retransmit_timeout`]'s doubling ladder,
    /// so the budget spans a real horizon instead of a burst:
    /// `50 + 100 + 200 + 400 + 800 + 1600 + 2000 + 2000` ms
    /// = **7 150 ms** at [`Self::DEFAULT_RTO`], each attempt capped
    /// by [`Self::MAX_RTO`]. Against the same worst receiver stall
    /// the old figure divided into 5.15 s to get 25×, that is ≈35×,
    /// and it stays well inside the 30 s
    /// transfer timeout above it, while a genuinely dead peer still
    /// fails its stream loudly and bounded.
    ///
    /// **Count the terms.** This comment said 5.15 s for two rounds,
    /// and the sum was right for the list it wrote down — the list
    /// was short one term. [`Self::give_up_horizon`] sums
    /// [`Self::retransmit_timeout`] over `0..=max_retries`, which is
    /// EIGHT steps at `max_retries = 7`, because the horizon is the
    /// seven attempts *plus the final timeout that gives up*; the
    /// eighth doubling would be 6 400 ms and clamps to a second
    /// [`Self::MAX_RTO`] of 2 000 ms. Anyone re-deriving 5.15 s from
    /// a seven-term list will conclude the code is wrong; it is not,
    /// the list was. Do not restate this figure anywhere — read it
    /// from `give_up_horizon`, which is public for exactly that
    /// reason, and which `give_up_horizon_is_the_documented_ladder`
    /// pins term by term.
    pub const DEFAULT_MAX_RETRIES: u8 = 7;

    /// Cap on tracked out-of-order received ranges (R-2). An insert
    /// that would create a fresh range beyond this cap is rejected
    /// (arrival dropped + counted in
    /// [`Self::out_of_order_dropped_capacity`]), bounding both index
    /// memory and the per-packet merge cost. 32 disjoint holes in one
    /// window is pathological sustained reordering; the sender's RTO
    /// recovers whatever a reject drops.
    pub const MAX_REORDER_RANGES: usize = received::MAX_RANGES;

    /// Cap on the reorder-acceptance horizon in packets (R-2). Equal
    /// to the retransmit-window cap — accepting further ahead than
    /// the sender can even track for retransmit is pointless.
    pub const MAX_REORDER_PACKETS: u64 = Self::MAX_RETRANSMIT_WINDOW as u64;

    /// The end of the sequence numbers: a stream uses those below it. It is
    /// what a receiver can still count to without overflow, as a NACK reaches
    /// 64 past the next expected one.
    ///
    /// Nothing is sent or taken in from here on: admission refuses the stream
    /// ([`TxAdmission::SendFailed`](crate::session::TxAdmission::SendFailed)),
    /// and a receiver drops the packet, and ignores a boundary or reset that
    /// names a later one, and stands where it stood. No stream gets here by
    /// counting, only a peer that claims to.
    pub const SEQUENCE_END: u64 = received::SEQUENCE_END;

    /// Size the retransmit window to a stream's tx-credit window so the
    /// sender can never have more packets in flight than it can
    /// retransmit (the H-1 invariant: tx-window ≤ retransmit-window).
    /// `tx_window == 0` (backpressure disabled) falls back to the default.
    pub fn max_pending_for_window(tx_window: u32) -> usize {
        if tx_window == 0 {
            return Self::DEFAULT_MAX_PENDING;
        }
        // DEFAULT_MAX_PENDING (1024) <= MAX_RETRANSMIT_WINDOW (16384), so the
        // clamp bounds are well-ordered.
        ((tx_window / Self::MIN_TRACKED_PACKET_BYTES) as usize)
            .clamp(Self::DEFAULT_MAX_PENDING, Self::MAX_RETRANSMIT_WINDOW)
    }

    /// What a sender without byte backpressure may have unacknowledged on a
    /// stream of `tx_window`: as much as the retransmit window held in full
    /// packets before there were small ones, 1 MiB for the default window.
    pub(crate) fn most_unacknowledged(tx_window: u32) -> u64 {
        let packets = (tx_window / Self::MIN_TRACKED_PACKET_BYTES)
            .clamp(32, Self::MAX_RETRANSMIT_WINDOW as u32);
        u64::from(packets) * crate::protocol::MAX_PACKET_SIZE as u64
    }

    /// Create a new reliable stream with default settings.
    ///
    /// `pending` is NOT pre-reserved: it grows on demand to the actual
    /// in-flight count (itself bounded by the tx-window's bytes), so a
    /// generous `max_pending` costs nothing up front — important when
    /// thousands of small-payload streams each carry a reliability state.
    pub fn new() -> Self {
        Self::with_settings(
            Self::DEFAULT_RTO,
            Self::DEFAULT_MAX_PENDING,
            Self::DEFAULT_MAX_RETRIES,
        )
    }

    /// Create with custom settings. `pending` grows on demand (no
    /// pre-reservation) — see [`Self::new`].
    pub fn with_settings(rto: Duration, max_pending: usize, max_retries: u8) -> Self {
        Self {
            received: Received::new(),
            protocol_anomalies: 0,
            window: Window::new(max_pending),
            rto,
            max_retries,
            untracked_evictions: 0,
            failed: false,
            srtt: None,
            rttvar: Duration::ZERO,
            recover: None,
            suspects: Vec::new(),
            last_backed_off_resend: None,
            send_abandoned: false,
            backoff: 0,
            share: PathShare::default(),
        }
    }

    /// Keep the descriptor of a packet that was just sent.
    fn track(&mut self, descriptor: Arc<RetransmitDescriptor>, cleared: u32) {
        let bytes = descriptor.wire_bytes();
        self.share.replace(u64::from(cleared), bytes);
        self.window.push(UnackedPacket {
            descriptor,
            sent_at: SystemClock::now(),
            bytes,
            lost: false,
            withdrawn: false,
            first_sent_at: None,
            retries: 0,
            resends_lost: 0,
            backoff: self.backoff,
        });
    }

    /// How many lost resends of one packet are repeated because the receiver
    /// reports it missing still. After that only the timeout repeats it.
    const MAX_REPORTED_RESENDS: u8 = 4;

    /// A missing packet is lost, and not just overtaken, once this many sent
    /// after it have arrived, as for TCP and QUIC. Otherwise the answer takes
    /// until [`Self::soonest_repair`].
    const REORDER_PACKETS: u64 = 3;

    /// How many packets may be suspects at once, about two NACKs' worth. With
    /// more missing than that they are taken for lost. The list is gone
    /// through for every NACK and acknowledgement, so a peer must not be able
    /// to make it as long as the window.
    const MAX_SUSPECTS: usize = 128;

    /// How soon after a packet was reported missing an acknowledgement of it
    /// can be that of its resend: the shortest round trip of the path. One
    /// that comes sooner is of the packet as first sent, which was therefore
    /// overtaken and not lost.
    fn soonest_repair(&self) -> Duration {
        self.share.path().least_round_trip().unwrap_or(self.rto)
    }

    /// Cut the congestion window for the suspects that turn out to be lost,
    /// and forget those that `arrived`. Before the acknowledged packets are
    /// accounted for, or the cut would come after the growth.
    ///
    /// The resend does not wait for this. It costs one packet if it was not
    /// needed, while the window takes many round trips to grow back.
    fn settle_suspects(&mut self, now: Instant, arrived: impl Fn(u64) -> bool) {
        if self.suspects.is_empty() {
            return;
        }
        let soonest_repair = self.soonest_repair();
        let sacked = self.window.sacked();
        let mut newest_lost = None;
        let mut lost = 0;
        self.suspects.retain(|suspect| {
            let late = now.duration_since(suspect.reported_at) >= soonest_repair;
            if !late && arrived(suspect.seq) {
                return false;
            }
            let is_lost = late || received_above(suspect.seq, sacked) >= Self::REORDER_PACKETS;
            if is_lost {
                lost += suspect.bytes;
                newest_lost = newest_lost.max(Some(suspect.sent_at));
            }
            !is_lost
        });
        if let Some(sent_at) = newest_lost {
            self.share.cut(Loss::Packet, lost, sent_at, now);
        }
    }

    /// What a probe waits beyond the round trip: a receiver may keep an
    /// acknowledgement for 2 ms, and be as late again.
    const PROBE_MARGIN: Duration = Duration::from_millis(4);

    /// When the newest packet is late enough for
    /// [`ReliabilityMode::take_tail_probe`]. Never without a known round trip,
    /// nor on a carrier that repairs its own losses.
    fn probe_wait(&self) -> Option<Duration> {
        let path = self.share.path();
        if !path.least_timeout().is_zero() {
            return None;
        }
        let round_trip = self.srtt.or_else(|| path.round_trip())?;
        Some(round_trip + round_trip.max(self.rttvar * 4) + Self::PROBE_MARGIN)
    }

    /// How long a packet that has already been retransmitted
    /// `retries` times waits before the timeout backstop resends it
    /// again: the RTO doubled once per attempt (RFC 6298 §5.5's
    /// `RTO ← RTO * 2`), capped per attempt at [`Self::MAX_RTO`].
    ///
    /// Backoff is what makes a retransmit budget a horizon rather
    /// than a burst. Re-sending every [`Self::DEFAULT_RTO`]
    /// regardless of how many attempts have already failed spends
    /// the whole budget inside one receiver stall — and the layer
    /// then reports a gap it cannot recover for a packet the peer
    /// was about to acknowledge. The first retransmit is still
    /// prompt (one RTO), so recovery of genuine loss is unchanged;
    /// only the pacing of repeated failures stretches.
    #[inline]
    pub fn retransmit_timeout(rto: Duration, retries: u8) -> Duration {
        rto.saturating_mul(1u32 << retries.min(16))
            .min(Self::MAX_RTO)
    }

    /// How long a packet can stay unacknowledged before the layer
    /// declares its gap unrecoverable and fails the stream: the whole
    /// [`Self::retransmit_timeout`] ladder, `max_retries` attempts
    /// plus the final timeout that gives up.
    ///
    /// Public because it is the number every layer above has to
    /// reason against — how long a reliable stream keeps trying
    /// before the peer is treated as gone — and because a test that
    /// waits for a real give-up must wait THIS, not a magic constant
    /// that silently stops matching the pacing.
    pub fn give_up_horizon(rto: Duration, max_retries: u8) -> Duration {
        (0..=u32::from(max_retries))
            .map(|n| Self::retransmit_timeout(rto, n.min(u32::from(u8::MAX)) as u8))
            .fold(Duration::ZERO, |sum, step| sum.saturating_add(step))
    }

    /// Send lost packets again, the oldest first, as far as the congestion
    /// window has room. The oldest packet does not wait for that: the
    /// receiver holds everything behind it.
    ///
    /// All of them used to go at once, however many had timed out, and on a
    /// narrow link that burst was lost as well.
    fn resend_lost(&mut self, now: Instant) -> Vec<Arc<RetransmitDescriptor>> {
        let mut out = Vec::new();
        if !self.share.has_lost() {
            return out;
        }
        // Without room only the oldest can go. Do not look for the others: a
        // peer that never makes room can send NACKs all the same.
        let most = if self.share.may_resend() {
            usize::MAX
        } else {
            1
        };
        for (index, unacked) in self.window.packets_mut().0.enumerate().take(most) {
            if !unacked.lost || unacked.withdrawn {
                continue;
            }
            if !self.share.try_resend(unacked.bytes, index == 0) {
                break;
            }
            unacked.sent_again(now);
            out.push(Arc::clone(&unacked.descriptor));
            if !self.share.has_lost() {
                break;
            }
        }
        out
    }

    /// Fold an RTT sample into the smoothed estimate and recompute the
    /// RTO (RFC 6298). Called from `on_ack` for non-retransmitted
    /// packets only (Karn's algorithm — a retransmitted packet's ack is
    /// ambiguous). The variance term is at least
    /// [`Self::LEAST_RTO_MARGIN`] and `SRTT / 8`. The RTO is clamped to [`Self::MIN_RTO`, `Self::MAX_RTO`].
    fn update_rto(&mut self, rtt: Duration) {
        match self.srtt {
            None => {
                self.srtt = Some(rtt);
                self.rttvar = rtt / 2;
            }
            Some(srtt) => {
                let err = srtt.abs_diff(rtt);
                // RTTVAR = 3/4·RTTVAR + 1/4·|SRTT-RTT|
                self.rttvar = (self.rttvar * 3 + err) / 4;
                // SRTT = 7/8·SRTT + 1/8·RTT
                self.srtt = Some((srtt * 7 + rtt) / 8);
            }
        }
        let srtt = self.srtt.unwrap_or(rtt);
        let margin = (self.rttvar * 4).max(Self::LEAST_RTO_MARGIN + srtt / 8);
        self.rto = (srtt + margin).clamp(Self::MIN_RTO, Self::MAX_RTO);
        self.backoff = 0;
        self.share.path().measure(self.rto);
    }

    /// Account for one batch of acknowledged packets.
    ///
    /// Without a round trip, the stream keeps the backoff that got its
    /// packets acknowledged. If the whole session has none yet, it takes
    /// twice the bound instead, and so do the streams after it: a short
    /// stream on a slow path has nothing else to offer, and each used to
    /// start over with a timeout that its first packets could not meet.
    /// Where a round trip is known, a resent packet more likely was lost.
    fn learn_from(&mut self, said: Acknowledged) {
        if let Some(newest) = said.newest {
            self.share
                .acknowledged(said.bytes, said.lost, newest, said.round_trip);
        }
        let measured = self.srtt.is_some() || self.share.path().is_measured();
        match (said.round_trip, said.at_most) {
            (Some(round_trip), _) => self.update_rto(round_trip),
            (None, Some(at_most)) if !measured => {
                self.rto = self.rto.max(at_most * 2).min(Self::MAX_RTO);
                self.share.path().raise(self.rto);
            }
            _ => self.backoff = self.backoff.max(said.backoff),
        }
    }

    /// Number of unacknowledged packets that the stream evicted from
    /// its retransmit window because the window was full at `on_send`
    /// time. Each eviction means the caller's syscall succeeded
    /// (bytes left this node) but the packet is no longer tracked
    /// for retransmit — a NACK can no longer recover it. A non-zero
    /// value indicates `max_pending` is undersized for the stream's
    /// sustained throughput. Operators should size up or apply
    /// upstream backpressure rather than accepting silent loss.
    #[inline]
    pub fn untracked_evictions(&self) -> u64 {
        self.untracked_evictions
    }

    /// Set the retransmit timeout
    pub fn set_rto(&mut self, rto: Duration) {
        self.rto = rto;
    }

    /// Lowest sequence number we have not yet received. All sequences
    /// strictly below this value are contiguously received.
    #[inline]
    pub fn next_expected(&self) -> u64 {
        self.received.next_expected()
    }

    /// Highest contiguously-received sequence number, or `None` if no
    /// packets have been received yet.
    #[inline]
    pub fn last_received_contiguous(&self) -> Option<u64> {
        self.received.next_expected().checked_sub(1)
    }

    /// Get the current ack sequence (highest contiguously-received seq).
    /// Returns 0 when nothing has been received yet — callers that need
    /// to distinguish "received seq 0" from "received nothing" should use
    /// [`Self::last_received_contiguous`] instead.
    pub fn ack_seq(&self) -> u64 {
        self.received.next_expected().saturating_sub(1)
    }

    /// The peer's cumulative acknowledgement frontier as this sender
    /// applied it: every sequence below it was reported received.
    /// `None` until a cumulative ack arrives.
    ///
    /// Distinguishes a window that drained by ACKNOWLEDGEMENT from
    /// one the give-up emptied: an empty `pending` proves neither,
    /// because exhausted descriptors are deleted.
    #[inline]
    pub fn ack_frontier(&self) -> Option<u64> {
        self.window.ack_frontier()
    }

    /// The highest sequence this layer gave up on — deleted from the
    /// retransmit window with its retries exhausted. `None` when it
    /// has never given up on anything.
    #[inline]
    pub fn abandoned_seq(&self) -> Option<u64> {
        self.window.abandoned_seq()
    }

    /// Reorder-acceptance horizon in packets (R-2): how far above
    /// `next_expected` an out-of-order arrival is accepted.
    ///
    /// What the largest window a default stream grows to can put there, or
    /// this stream's own if that is more. The sender's window is not this
    /// side's to know: it grows while the stream runs. This bounds the index,
    /// not memory: what may be held is counted in bytes, in
    /// `StreamState::has_reorder_room`.
    pub fn reorder_horizon(&self) -> u64 {
        let grown = Self::max_pending_for_window(crate::stream::LARGEST_STREAM_WINDOW_BYTES);
        (self.window.max_pending().max(grown) as u64).min(Self::MAX_REORDER_PACKETS)
    }

    /// Out-of-order arrivals accepted into the range index (R-2).
    #[inline]
    pub fn out_of_order_accepted(&self) -> u64 {
        self.received.accepted()
    }

    /// Arrivals rejected past the reorder horizon (R-2).
    #[inline]
    pub fn out_of_order_dropped_horizon(&self) -> u64 {
        self.received.dropped_horizon()
    }

    /// Arrivals rejected at [`Self::MAX_REORDER_RANGES`] capacity.
    #[inline]
    pub fn out_of_order_dropped_capacity(&self) -> u64 {
        self.received.dropped_capacity()
    }

    /// NACK-vs-SACK contradictions observed (R-3). Positive ack wins.
    /// A best-effort anomaly signal, NOT a hostile-peer verdict: the
    /// receiver derives NACKs and SACK ranges from one range index and
    /// cannot emit both for the same seq *in a single snapshot*, but
    /// the two ride separate datagrams that reorder independently on
    /// the wire, so an honest peer on a lossy/jittery link raises this
    /// too. Alert on sustained growth, not a single count.
    /// Acknowledgements of sequences not handed out yet count here as well.
    #[inline]
    pub fn protocol_anomalies(&self) -> u64 {
        self.protocol_anomalies
    }

    /// Current out-of-order range count (index occupancy).
    #[inline]
    pub fn reorder_ranges(&self) -> usize {
        self.received.ranges().len()
    }
}

impl Default for ReliableStream {
    fn default() -> Self {
        Self::new()
    }
}

impl ReliabilityMode for ReliableStream {
    fn on_send(&mut self, descriptor: Arc<RetransmitDescriptor>) {
        // Evict oldest unacked packet if window is full so that the
        // newest packet is always tracked for retransmission.  Without
        // this, packets sent when the window is full are silently lost
        // from the retransmit buffer even though they were sent on the
        // wire — a gap the receiver can never recover via NACK.
        //
        // Bump `untracked_evictions` on every eviction so the silent
        // loss surfaces via the `untracked_evictions()` accessor (and
        // any metrics layer hooked into it). Pre-fix the eviction was
        // unobservable: a `max_pending`-undersized stream looked
        // healthy from the sender side until NACKs started arriving
        // for sequences whose retransmit had already been dropped.
        //
        // Admitted traffic never gets here full: it registers into a slot
        // `try_reserve` took. This stays for producers that register
        // without one.
        if let Some(evicted) = self.window.make_room() {
            let lost = if evicted.lost { evicted.bytes } else { 0 };
            self.share.forget(evicted.bytes, lost);
            self.untracked_evictions = self.untracked_evictions.saturating_add(1);
            // Rate-limit the warning: the first eviction is the signal,
            // then every 64th, so a stream stuck in sustained overflow
            // surfaces in logs without drowning them. With H-1 sizing the
            // window to the tx-window this should never fire for a
            // well-configured stream — if it does, the window/packet-size
            // assumption was violated and data was genuinely lost.
            if self.untracked_evictions == 1 || self.untracked_evictions.is_multiple_of(64) {
                tracing::warn!(
                    untracked_evictions = self.untracked_evictions,
                    max_pending = self.window.max_pending(),
                    "ReliableStream: retransmit window full; evicted oldest \
                     unacked packet — NACK for that seq can no longer \
                     recover it. Increase max_pending or apply upstream \
                     backpressure.",
                );
            }
        }
        self.track(descriptor, 0);
    }

    fn on_receive(&mut self, seq: u64) -> bool {
        // **No arrival count establishes receipt.** This used to
        // treat a resumed stream's first expected sequence as a
        // provisional floor and CONCEDE it once eight higher
        // sequences had arrived without it — the reasoning being
        // that a fire-and-forget sequence lost before the upgrade
        // can never be retransmitted, so waiting on it stalls the
        // stream forever. The reasoning was right; the mechanism
        // acknowledged a packet nobody received. `next_expected` is
        // the cumulative ACK ([`Self::rx_ack_seq`]), so conceding a
        // hole told the sender to retire the only copy of a
        // sequence that never arrived — and the ordinary ack path
        // then did it for a genuinely reliable packet too, on the
        // evidence of nothing but eight later arrivals.
        //
        // Where a stream became reliable is now a SIGNALLED fact,
        // not an inferred one: the sender stamps
        // [`crate::protocol::PacketFlags::MODE_BOUNDARY`] on the
        // first reliable packet it puts on the stream, and
        // `StreamState::ensure_reliable_at` turns that into
        // [`Self::resume_rx_at`] plus, if a conservative boundary
        // was assumed in the meantime,
        // [`Self::concede_rx_below`]. Everything below the boundary
        // is fire-and-forget and conceded by the boundary itself;
        // everything at or above it is reliable and is NACKed until
        // it arrives. So there is nothing left for this path to
        // guess.
        self.received.on_receive(seq, self.reorder_horizon())
    }

    #[inline]
    fn needs_ack(&self) -> bool {
        true
    }

    fn build_nack(&self) -> Option<NackPayload> {
        if self.received.has_gaps() {
            Some(NackPayload {
                next_expected: self.received.next_expected(),
                missing_bitmap: self.received.missing_bitmap(),
            })
        } else {
            None
        }
    }

    fn on_nack(&mut self, nack: &NackPayload) -> Vec<Arc<RetransmitDescriptor>> {
        // Fast-recovery dedup (T-1): react to each loss only once.
        // The receiver re-NACKs a persistent gap every tick (25 ms),
        // which on a link with RTT > tick arrives several times before
        // the first retransmit can return. Without this guard each
        // duplicate would resend the same packet (bandwidth
        // amplification), halve the window again (collapsing it far below what
        // one loss warrants), and bump `retries` — tripping a spurious
        // give-up + StreamReset while the retransmit is still in flight.
        //
        // While the head gap is the same, two kinds of packet are news: one
        // never sent again, which is a second hole behind the first, and one
        // whose resend has been out for longer than the path takes. Both used
        // to wait for the timeout, which doubles each time, with everything
        // behind them held back: seconds, on a link that loses a tenth.
        let new_loss = self.recover.is_none_or(|r| nack.next_expected > r);
        if new_loss {
            self.recover = Some(nack.next_expected);
        }

        // A resend younger than a round trip may still be on its way. Every
        // NACK lists up to 64 packets behind the first gap, and while that
        // gap moves forward each NACK is a new loss: without this, all those
        // packets were sent again for each one.
        let now = SystemClock::now();
        self.settle_suspects(now, |seq| seq < nack.next_expected);
        let round_trip = self.srtt.unwrap_or(self.rto);
        let backoff = self.backoff.saturating_add(1);
        let mut newest_lost = None;
        let mut lost = 0;

        // The packets that it can name are next to each other, as the window
        // is in order. So its cost does not depend on how full the window is:
        // a peer can put hundreds of NACKs in a packet, and keep the window
        // full by not acknowledging.
        let mut at = self.window.first_from(nack.next_expected);

        // Find packets to retransmit based on NACK. Return the
        // pre-encryption descriptors so the caller can rebuild
        // each packet with a fresh cipher counter — replaying the
        // stashed encrypted bytes would trip the receiver's replay
        // window. Per perf #133 the descriptor is `Arc`-shared, so
        // each emission is one atomic refcount bump rather than a
        // deep `Vec<Bytes>` clone.
        for missing_seq in nack.missing_sequences() {
            // R-3 contradiction rule: positive ACK wins. A NACK for a
            // seq a prior SACK already acknowledged is a best-effort
            // anomaly signal — the packet is already gone from
            // the window, so nothing could resend anyway; count it and
            // move on. This is NOT proof of a hostile peer: an honest
            // receiver's NACK and SACK for one gap are separate
            // datagrams that reorder independently, so a stale NACK
            // arriving after a fresher SACK trips this on any lossy /
            // jittery link (see `protocol_anomalies`). The same-cycle
            // build is now consistent (one reliability-lock snapshot
            // in `build_session_control_events`), so what remains is
            // wire reordering, which no receiver can prevent.
            if in_runs(self.window.sacked(), missing_seq) {
                self.protocol_anomalies = self.protocol_anomalies.saturating_add(1);
                continue;
            }
            while self
                .window
                .packets()
                .get(at)
                .is_some_and(|p| p.seq() < missing_seq)
            {
                at += 1;
            }
            let (mut packets, sacked) = self.window.packets_mut();
            if let Some(unacked) = packets.nth(at).filter(|p| p.seq() == missing_seq) {
                let since_sent = now.duration_since(unacked.sent_at);
                let was_resent = unacked.first_sent_at.is_some();
                // A packet that never gets through, while the reports of it
                // do, must run into the timeout in the end: that one gives up.
                let due = !was_resent
                    || if new_loss {
                        since_sent >= round_trip
                    } else {
                        since_sent >= self.rto.max(round_trip)
                            && unacked.resends_lost < Self::MAX_REPORTED_RESENDS
                    };
                if !unacked.lost && due {
                    unacked.resends_lost += u8::from(was_resent && !new_loss);
                    unacked.lost = true;
                    self.share.lose(unacked.bytes);
                    let behind = received_above(missing_seq, sacked)
                        .max(shown_received_above(missing_seq, nack));
                    if was_resent
                        || behind >= Self::REORDER_PACKETS
                        || self.suspects.len() >= Self::MAX_SUSPECTS
                    {
                        lost += unacked.bytes;
                        newest_lost = newest_lost.max(Some(unacked.sent_at));
                    } else {
                        self.suspects.push(Suspect {
                            seq: missing_seq,
                            bytes: unacked.bytes,
                            sent_at: unacked.sent_at,
                            reported_at: now,
                        });
                    }
                    unacked.backoff = unacked.backoff.max(backoff);
                }
            }
        }
        if let Some(sent_at) = newest_lost {
            self.share.cut(Loss::Packet, lost, sent_at, now);
        }
        self.resend_lost(now)
    }

    fn take_resends(&mut self) -> Vec<Arc<RetransmitDescriptor>> {
        self.resend_lost(SystemClock::now())
    }

    fn join_path(&mut self, path: &Arc<Path>) {
        // Only ever to wait longer: a short path is learned from the first
        // acknowledgement anyway, and a guess that is too short costs a resend
        // and the congestion window.
        self.rto = self.rto.max(path.rto().unwrap_or(Self::UNKNOWN_PATH_RTO));
        self.share = PathShare::new(Arc::clone(path));
    }

    fn take_backed_off(&mut self) -> Vec<Arc<RetransmitDescriptor>> {
        let now = SystemClock::now();
        let wait =
            Self::retransmit_timeout(self.rto, self.backoff).max(self.share.path().least_timeout());
        if self
            .last_backed_off_resend
            .is_some_and(|at| now.duration_since(at) < wait)
        {
            return Vec::new();
        }
        let max_retries = self.max_retries;
        for unacked in self.window.packets_mut().0 {
            // In backoff: resent at least once, and not yet given up on.
            if unacked.retries > 0 && unacked.retries < max_retries && !unacked.lost {
                unacked.lost = true;
                self.share.lose(unacked.bytes);
            }
        }
        let out = self.resend_lost(now);
        if !out.is_empty() {
            self.last_backed_off_resend = Some(now);
        }
        out
    }

    fn get_timed_out(&mut self) -> Vec<Arc<RetransmitDescriptor>> {
        let now = SystemClock::now();
        self.settle_suspects(now, |_| false);
        let rto = self.rto;
        let least = self.share.path().least_timeout();
        let max_retries = self.max_retries;
        let mut newest_lost = None;
        let mut lost = 0;
        let mut again = false;
        let mut forgotten = 0;
        let mut gave_up = false;

        // A packet that has timed out AND exhausted its retries is
        // dropped from the window (it can't be recovered) and flags the
        // stream as failed (H-3) — previously such packets stayed stuck
        // in `pending` forever, leaking and stalling silently.
        //
        // The due-ness test is the packet's OWN backed-off timeout
        // (`Self::retransmit_timeout`), not the bare RTO: a packet on
        // its fourth attempt waits eight RTOs, so the retry budget
        // spans seconds and a receiver that is late rather than gone
        // keeps its stream.
        //
        // One that is already waiting to be sent again has no timeout.
        // `Window::retain` notes the highest one given up on. That stays beyond
        // `failed`'s take-and-clear: "the window is empty" and "the window was
        // acknowledged" are different claims, and this is what tells them apart
        // afterwards.
        self.window.retain(&mut |unacked: &mut UnackedPacket| {
            if !unacked.lost
                && now.duration_since(unacked.sent_at)
                    > Self::retransmit_timeout(rto, unacked.backoff).max(least)
            {
                if unacked.retries < max_retries {
                    unacked.lost = true;
                    self.share.lose(unacked.bytes);
                    lost += unacked.bytes;
                    newest_lost = newest_lost.max(Some(unacked.sent_at));
                    again |= unacked.retries > 0;
                    unacked.retries += 1;
                    unacked.backoff = unacked.backoff.saturating_add(1);
                    true // keep — still recoverable
                } else {
                    gave_up = true;
                    forgotten += unacked.bytes;
                    false // drop — retransmits exhausted
                }
            } else {
                true // not yet due
            }
        });
        if gave_up {
            self.share.forget(forgotten, 0);
            self.failed = true;
        }
        if let Some(sent_at) = newest_lost {
            let loss = if again { Loss::Again } else { Loss::Packet };
            self.share.cut(loss, lost, sent_at, now);
        }
        self.resend_lost(now)
    }

    fn take_tail_probe(&mut self) -> Option<Arc<RetransmitDescriptor>> {
        let wait = self.probe_wait()?;
        let now = SystemClock::now();
        let newest = self.window.packets_mut().0.next_back()?;
        let first = newest.first_sent_at.is_none() && !newest.lost && !newest.withdrawn;
        if !first || now.duration_since(newest.sent_at) < wait {
            return None;
        }
        newest.sent_again(now);
        Some(Arc::clone(&newest.descriptor))
    }

    fn take_failed(&mut self) -> bool {
        std::mem::take(&mut self.failed)
    }

    fn abandon_send(&mut self) {
        self.failed = true;
        self.send_abandoned = true;
    }

    fn withdraw(&mut self, event: &Bytes) -> Option<u64> {
        // What carries it repairs its own losses, so it is not lost but slow.
        if !self.share.path().least_timeout().is_zero() {
            return None;
        }
        let is_it = |packet: &UnackedPacket| match &packet.descriptor.events[..] {
            [one] => one.as_ptr() == event.as_ptr() && one.len() == event.len(),
            _ => false,
        };
        // Calls are given up on in the order in which they were made, more or
        // less, so it is one of the first.
        let packet = self.window.packets_mut().0.find(|p| is_it(p))?;
        packet.withdrawn = true;
        Some(packet.seq())
    }

    fn skip_withdrawn(&mut self) -> Option<u64> {
        let (now, rto) = (SystemClock::now(), self.rto);
        let is_late = |packet: &UnackedPacket| {
            packet.lost
                || packet.first_sent_at.is_some()
                || now.duration_since(packet.sent_at) >= rto
        };
        // A sequence that is not in the window has been acknowledged, or its
        // packet is only now being sent.
        let all_registered = self.window.reserved() == 0;
        let mut below: Option<u64> = None;
        for packet in self.window.packets() {
            let next = below.is_none_or(|below| all_registered || packet.seq() == below);
            if !packet.withdrawn || !next || !is_late(packet) {
                break;
            }
            below = Some(packet.seq() + 1);
        }
        self.resume_send(below?);
        below
    }

    fn send_failed(&self) -> bool {
        self.send_abandoned || self.window.abandoned_seq().is_some()
    }

    fn resume_send(&mut self, resume_at: u64) {
        // The receiver drops what is below: give its bytes back to the path and
        // forget it.
        let old = self.window.first_from(resume_at);
        let packets = self.window.packets().iter().take(old);
        let bytes = packets.clone().map(|p| p.bytes).sum();
        let lost = packets.filter(|p| p.lost).map(|p| p.bytes).sum();
        self.window.forget_below(resume_at);
        self.share.forget(bytes, lost);
        self.suspects.retain(|suspect| suspect.seq >= resume_at);
        self.recover = self.recover.filter(|gap| *gap >= resume_at);
        // A failure that the owner has not taken is one that no reset has told
        // the peer of. It still stands, unless it was of a packet written off.
        self.send_abandoned &= self.failed;
        self.failed = self.send_abandoned || self.failed && self.abandoned_seq().is_some();
        if self.window.packets().is_empty() {
            self.last_backed_off_resend = None;
            self.backoff = 0;
        }
    }

    #[inline]
    fn take_gap_opened(&mut self) -> bool {
        self.received.take_gap_opened()
    }

    fn ack_frontier(&self) -> Option<u64> {
        self.window.ack_frontier()
    }

    fn is_acknowledged(&self, seq: u64) -> bool {
        self.window.already_acknowledged(seq)
    }

    fn abandoned_seq(&self) -> Option<u64> {
        self.window.abandoned_seq()
    }

    fn rx_ack_seq(&self) -> u64 {
        self.received.next_expected()
    }

    fn on_ack(&mut self, ack_seq: u64, next_seq: u64) -> bool {
        if !NamedSeq::decode(ack_seq).acknowledged {
            return false;
        }
        if !speaks_of_sent(ack_seq, &[], next_seq) {
            self.protocol_anomalies = self.protocol_anomalies.saturating_add(1);
            return false;
        }
        // Pop-front fast path (PERF_AUDIT §3.4): the retransmit
        // window is seq-ordered, so the acked prefix lives at the
        // head. Pre-fix
        // this was a full `pending.retain(|u| u.seq() >= ack_seq)`
        // — O(retransmit_window) per ACK, and on a busy bulk
        // stream the window can grow to MAX_RETRANSMIT_WINDOW
        // (16_384), ACKs arrive every ms via the grant drainer,
        // and the scan dominated CPU.
        //
        // Karn semantics preserved: only non-retransmitted
        // packets contribute RTT samples, and the
        // freshest such sample wins because we walk front-to-
        // back — same direction `retain` did pre-fix.
        let now = SystemClock::now();
        self.settle_suspects(now, |seq| seq < ack_seq);
        let mut said = Acknowledged::default();
        self.window
            .acknowledge_below(ack_seq, &mut |packet: &UnackedPacket| said.add(packet, now));
        self.learn_from(said);
        // Fast recovery (T-1): a cumulative ack past the recover point
        // means the loss episode is repaired — leave recovery so the
        // next genuinely-new gap reacts.
        if self.recover.is_some_and(|r| ack_seq > r) {
            self.recover = None;
        }
        true
    }

    fn on_ack_ranges(&mut self, ack_seq: u64, ranges: &[(u64, u64)], next_seq: u64) -> bool {
        if !speaks_of_sent(ack_seq, ranges, next_seq) {
            self.protocol_anomalies = self.protocol_anomalies.saturating_add(1);
            return false;
        }
        // Cumulative prune first — pop-front fast path + RTT
        // sample + window growth + fast-recovery exit.
        self.on_ack(ack_seq, next_seq);
        if ranges.is_empty() {
            return true;
        }
        // Remember the newest SACK view for the NACK contradiction
        // check (best-effort; last message wins, ≤ MAX_ACK_RANGES).
        //
        // A repeated-identical SACK is looked up like any other: a packet
        // in range that was registered after the last one has to go too.
        // It costs a search for each range, and no scan of the window.
        self.window.set_sacked(ranges);
        // Remove SACKed packets outright — no mark-and-skip. A
        // positive SACK means the receiver HAS them: they leave
        // in-flight accounting and must never be retransmit-eligible
        // again. This is what kills the RTO flood: after one head
        // loss the window holds ONLY the genuinely missing packets,
        // so `get_timed_out` resends O(lost), not O(window).
        let now = SystemClock::now();
        self.settle_suspects(now, |seq| in_runs(ranges, seq));
        let mut said = Acknowledged::default();
        // Karn: only never-retransmitted packets sample RTT.
        // Front-to-back walk ⇒ the newest such packet's
        // sample wins (same convention as `on_ack`).
        self.window
            .acknowledge_sacked(&mut |packet: &UnackedPacket| said.add(packet, now));
        self.learn_from(said);
        // `recover` is intentionally NOT cleared by ranges — only a
        // cumulative ack past the recover point ends a loss episode
        // (T-1); the head gap is by definition still missing.
        true
    }

    fn build_ack_ranges(&self, max_ranges: usize) -> Vec<(u64, u64)> {
        self.received.newest_ranges(max_ranges)
    }

    #[inline]
    fn retransmit_headroom(&self) -> Option<usize> {
        Some(self.window.headroom())
    }

    fn grow_retransmit_window(&mut self, max_pending: usize) {
        self.window.grow(max_pending);
    }

    fn try_reserve(&mut self, positions: usize) -> ReserveOutcome {
        if self.window.try_reserve(positions) {
            ReserveOutcome::Reserved
        } else {
            ReserveOutcome::DescriptorsFull
        }
    }

    fn try_clear(&mut self, bytes: u32) -> bool {
        self.share.try_send(u64::from(bytes))
    }

    fn release_cleared(&mut self, bytes: u32) {
        self.share.replace(u64::from(bytes), 0);
    }

    fn register_reserved(&mut self, descriptor: Arc<RetransmitDescriptor>, cleared: u32) {
        debug_assert!(
            self.window.reserved() > 0,
            "registering a slot nobody reserved"
        );
        self.window.release(1);
        // The ack can beat the registration: the sender commits after the
        // transport accepted the packet, and a fast peer's ack may already
        // have been applied. A descriptor kept for an acknowledged packet
        // would only be retransmitted spuriously.
        if self.window.already_acknowledged(descriptor.seq) {
            self.release_cleared(cleared);
            return;
        }
        self.track(descriptor, cleared);
    }

    fn release_reserved(&mut self, positions: usize) {
        debug_assert!(
            self.window.reserved() >= positions,
            "releasing more than was reserved"
        );
        self.window.release(positions);
    }

    #[inline]
    fn has_pending(&self) -> bool {
        !self.window.packets().is_empty()
    }

    #[inline]
    fn has_outstanding(&self) -> bool {
        self.window.in_flight() > 0
    }

    fn unacknowledged_bytes(&self) -> u64 {
        let packets = self.window.packets().iter();
        packets.map(|packet| packet.descriptor.wire_bytes()).sum()
    }

    #[cfg(test)]
    fn get_timed_out_for_test(&self) -> Vec<Arc<RetransmitDescriptor>> {
        self.window
            .packets()
            .iter()
            .map(|u| Arc::clone(&u.descriptor))
            .collect()
    }

    /// The accepted-but-undelivered set is exactly the out-of-order
    /// range index: every run in it was accepted above the
    /// cumulative frontier, is reported by `build_ack_ranges`, and
    /// has not been handed on in order.
    #[inline]
    fn rx_accepted_undelivered(&self) -> bool {
        self.received.has_gaps()
    }

    /// Only the receive half: `pending`, the RTO estimator and
    /// the give-up flag all describe what WE sent, and the peer's
    /// reset says nothing about that.
    fn reset_rx(&mut self) {
        self.received.resume_at(0);
    }

    /// `next_expected` already IS the contiguous frontier: the
    /// range index holds everything accepted above it, so the first
    /// sequence this mode cannot prove arrived is exactly it.
    #[inline]
    fn rx_resume_point(&self) -> Option<u64> {
        Some(self.received.next_expected())
    }

    fn rx_end(&self) -> u64 {
        let newest = self.received.ranges().back().map(|run| run.1);
        newest.unwrap_or(self.received.next_expected())
    }

    fn rx_arrivals(&self) -> Option<Arrivals> {
        let gapped = self.received.has_gaps();
        gapped.then(|| Arrivals(self.received.copy()))
    }

    fn resume_rx_with(&mut self, arrivals: Arrivals) {
        self.received = arrivals.0;
    }

    fn resume_rx_at(&mut self, next_expected: u64) {
        self.received.resume_at(next_expected);
    }

    fn concede_rx_below(&mut self, boundary: u64) -> bool {
        self.received.concede_below(boundary)
    }

    #[inline]
    fn name(&self) -> &'static str {
        "reliable"
    }
}

impl std::fmt::Debug for ReliableStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReliableStream")
            .field("next_expected", &self.received.next_expected())
            .field("received_ranges", self.received.ranges())
            .field("pending_count", &self.window.packets().len())
            .field("rto_ms", &self.rto.as_millis())
            .finish()
    }
}

/// Create a boxed reliability mode from configuration. For reliable
/// streams the retransmit window (`max_pending`) is supplied by the
/// caller — sized to the stream's tx-window via
/// [`ReliableStream::max_pending_for_window`] so the sender can never
/// have more in flight than it can retransmit.
pub fn create_reliability_mode(reliable: bool, max_pending: usize) -> Box<dyn ReliabilityMode> {
    if reliable {
        Box::new(ReliableStream::with_settings(
            ReliableStream::DEFAULT_RTO,
            max_pending,
            ReliableStream::DEFAULT_MAX_RETRIES,
        ))
    } else {
        Box::new(FireAndForget::new())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// For a test that acknowledges only what it sent.
    const SENT: u64 = u64::MAX;

    /// Test helper: build a `RetransmitDescriptor` from the legacy
    /// `(seq, packet_bytes)` shape these tests were written against.
    /// Wraps the bytes as a single-event payload so the in-memory
    /// shape has something to round-trip through. Returns an
    /// `Arc<...>` per perf #133 — `on_send` consumes the shared
    /// allocation.
    fn descriptor(seq: u64, packet: Bytes) -> Arc<RetransmitDescriptor> {
        Arc::new(RetransmitDescriptor {
            seq,
            stream_id: 0,
            events: vec![packet],
            flags: PacketFlags::RELIABLE,
            fragment: None,
            header: None,
        })
    }

    /// `give_up_horizon` is the ladder its own documentation
    /// describes, term by term — not merely the same total.
    ///
    /// This exists because the `DEFAULT_MAX_RETRIES` comment stated
    /// the horizon as 5.15 s for two rounds. The sum was right for
    /// the list written down; the list was one term short, because
    /// `give_up_horizon` covers `0..=max_retries` — the attempts
    /// PLUS the final timeout that gives up — and the eighth
    /// doubling clamps to a second `MAX_RTO`. A hand-summed constant
    /// is what went unchecked, so nothing here restates one: the
    /// expected value is summed from `retransmit_timeout` over the
    /// documented range.
    ///
    /// Checking the shape and not just the total is deliberate. A
    /// change that shortened the ladder by one step and lengthened
    /// another to compensate would leave a total-only assertion
    /// green while the pacing every layer above reasons against had
    /// changed.
    #[test]
    fn give_up_horizon_is_the_documented_ladder() {
        let rto = ReliableStream::DEFAULT_RTO;
        let retries = ReliableStream::DEFAULT_MAX_RETRIES;

        // The ladder, derived: one step per attempt in `0..=retries`.
        let steps: Vec<Duration> = (0..=retries)
            .map(|n| ReliableStream::retransmit_timeout(rto, n))
            .collect();
        assert_eq!(
            steps.len(),
            usize::from(retries) + 1,
            "the horizon covers the retry attempts PLUS the final timeout that \
             gives up; a ladder of {} steps for {retries} retries is the \
             off-by-one that produced the 5.15 s figure",
            steps.len()
        );

        // Each step doubles until `MAX_RTO` clamps it, and the clamp
        // is reached — the last two steps being equal is what the
        // short list lost.
        for (n, step) in steps.iter().enumerate() {
            let want = rto.saturating_mul(1u32 << n).min(ReliableStream::MAX_RTO);
            assert_eq!(*step, want, "step {n} of the backoff ladder");
        }
        assert_eq!(
            steps[steps.len() - 1],
            ReliableStream::MAX_RTO,
            "the ladder must reach the per-attempt cap, or `MAX_RTO` is not \
             bounding anything"
        );

        let summed: Duration = steps.iter().fold(Duration::ZERO, |a, b| a + *b);
        assert_eq!(
            ReliableStream::give_up_horizon(rto, retries),
            summed,
            "`give_up_horizon` must be exactly the sum of its own ladder"
        );
        // And the documented figure, stated once, here, where it is
        // checked rather than asserted in prose.
        assert_eq!(
            summed,
            Duration::from_millis(7_150),
            "50 + 100 + 200 + 400 + 800 + 1600 + 2000 + 2000 ms = 7150 ms; if \
             this moved, every doc and report that names the horizon has to \
             move with it"
        );
    }

    #[test]
    fn max_pending_scales_with_window_floored_and_capped() {
        // 0 window (backpressure disabled) → default floor.
        assert_eq!(
            ReliableStream::max_pending_for_window(0),
            ReliableStream::DEFAULT_MAX_PENDING
        );
        // Small window → floored at the default.
        assert_eq!(
            ReliableStream::max_pending_for_window(1024),
            ReliableStream::DEFAULT_MAX_PENDING
        );
        // Mid window → tx_window / MIN_TRACKED_PACKET_BYTES.
        assert_eq!(
            ReliableStream::max_pending_for_window(1024 * 1024),
            (1024 * 1024) / ReliableStream::MIN_TRACKED_PACKET_BYTES as usize
        );
        // Huge window → capped.
        assert_eq!(
            ReliableStream::max_pending_for_window(u32::MAX),
            ReliableStream::MAX_RETRANSMIT_WINDOW
        );
    }

    #[test]
    fn large_window_tracks_all_inflight_without_eviction() {
        // H-1: with a window > the legacy fixed 32, no unacked packet is
        // evicted before it can be retransmitted. Pre-H-1, packet 0 would
        // be evicted once packet 32 was sent and a NACK for it would find
        // nothing to resend.
        let mut s = ReliableStream::with_settings(Duration::from_millis(50), 100, 3);
        for seq in 0..100u64 {
            s.on_send(descriptor(seq, Bytes::from_static(b"payload")));
        }
        assert_eq!(
            s.untracked_evictions(),
            0,
            "a 100-deep window must track all 100 in-flight packets"
        );
        // A NACK for the oldest sequence still recovers it.
        let nack = NackPayload {
            next_expected: 0,
            missing_bitmap: 0,
        };
        let resent = s.on_nack(&nack);
        assert!(
            resent.iter().any(|d| d.seq == 0),
            "oldest in-flight packet must still be retransmittable"
        );
    }

    /// The newest packet goes out once more, soon after its acknowledgement is
    /// late, and that is no loss to the path or to the stream.
    #[test]
    fn a_late_tail_is_probed_once() {
        let mut s = ReliableStream::with_settings(Duration::from_secs(5), 32, 7);
        s.on_send(descriptor(0, Bytes::from_static(b"p")));
        std::thread::sleep(Duration::from_millis(15));
        assert!(s.take_tail_probe().is_none(), "no round trip is known yet");
        s.srtt = Some(Duration::from_millis(1));
        s.on_send(descriptor(1, Bytes::from_static(b"p")));
        s.on_send(descriptor(2, Bytes::from_static(b"p")));
        assert!(s.take_tail_probe().is_none(), "too early");
        std::thread::sleep(Duration::from_millis(15));
        let window = s.share.path().window();
        assert_eq!(s.take_tail_probe().unwrap().seq, 2);
        std::thread::sleep(Duration::from_millis(15));
        assert!(s.take_tail_probe().is_none(), "once");
        assert_eq!(s.share.path().window(), window);
        assert_eq!(s.share.counted().1, 0, "nothing counts as lost");
        assert!(s.window.packets().iter().all(|p| p.retries == 0));

        // The next newest one gets its own, unless the carrier is reliable.
        s.on_send(descriptor(3, Bytes::from_static(b"p")));
        std::thread::sleep(Duration::from_millis(15));
        s.share.path().set_reliable_carrier(true);
        assert!(s.take_tail_probe().is_none());
        s.share.path().set_reliable_carrier(false);
        assert_eq!(s.take_tail_probe().unwrap().seq, 3);
        assert!(s.on_ack(4, SENT));
        assert!(s.take_tail_probe().is_none());
    }

    /// RECONNECTION_LATENCY_PLAN slice 6: a fresh send collects the packets
    /// already in timeout backoff (resent at least once), never the ones
    /// still on their first flight, keeps their attempt counts, restarts
    /// their backoff clocks, and does it at most once per RTO.
    #[test]
    fn backed_off_packets_ride_a_fresh_send_once_per_rto() {
        let rto = Duration::from_millis(20);
        let mut s = ReliableStream::with_settings(rto, 32, 7);
        for seq in 0..3u64 {
            s.on_send(descriptor(seq, Bytes::from_static(b"p")));
        }
        assert!(
            s.take_backed_off().is_empty(),
            "first-flight packets are not backed off"
        );
        // Let 0..3 time out once: they are now in backoff (retries = 1).
        std::thread::sleep(rto * 2);
        assert_eq!(s.get_timed_out().len(), 3);
        // A packet still on its first flight joins the window.
        s.on_send(descriptor(3, Bytes::from_static(b"p")));
        let resent: Vec<u64> = s.take_backed_off().iter().map(|d| d.seq).collect();
        assert_eq!(resent, vec![0, 1, 2], "only the backed-off packets");
        assert!(
            s.window
                .packets()
                .iter()
                .filter(|u| u.seq() < 3)
                .all(|u| u.retries == 1),
            "the attempt count is kept (Karn: no RTT sample from a resend)"
        );
        assert!(
            s.take_backed_off().is_empty(),
            "within one RTO of the last resend: nothing"
        );
        // The backoff clocks restarted: nothing is due on the timeout path
        // right after the resend.
        assert!(s.get_timed_out().is_empty());
        std::thread::sleep(rto + Duration::from_millis(5));
        assert_eq!(s.take_backed_off().len(), 3, "one RTO later, again");
    }

    #[test]
    fn exhausted_retransmits_flag_failure_and_drop() {
        // H-3: a packet that times out past `max_retries` is dropped from
        // the window and flags the stream failed (so the owner can send a
        // reset) — instead of staying stuck forever and stalling silently.
        //
        // Each attempt waits its OWN backed-off timeout (RFC 6298 §5.5),
        // so the waits below walk the doubling ladder rather than one
        // fixed RTO. That pacing is the contract, not an artefact: a
        // budget spent at a fixed RTO expires inside a single receiver
        // stall, which is what used to reset healthy streams.
        let rto = Duration::from_millis(5);
        let max_retries = 2u8;
        let mut s = ReliableStream::with_settings(rto, 32, max_retries);
        s.on_send(descriptor(0, Bytes::from_static(b"x")));
        assert!(!s.take_failed());

        // Each backed-off timeout elapse → one retransmit, until the
        // attempts are spent. `sent_at` is reset per attempt, so attempt
        // `n` has to wait `rto << n`.
        for attempt in 0..max_retries {
            std::thread::sleep(ReliableStream::retransmit_timeout(rto, attempt) * 2);
            assert_eq!(s.get_timed_out().len(), 1, "still retransmitting");
            assert!(!s.take_failed(), "not failed while retries remain");
        }

        // Next timeout: attempts exhausted → give up.
        std::thread::sleep(ReliableStream::retransmit_timeout(rto, max_retries) * 2);
        assert!(
            s.get_timed_out().is_empty(),
            "no retransmit emitted once max_retries is hit"
        );
        assert!(s.take_failed(), "stream flagged failed after giving up");
        assert!(!s.take_failed(), "take_failed clears the flag");
        assert!(!s.has_pending(), "given-up packet dropped from the window");
    }

    /// The Stage 5 browser defect, at the unit level: a receiver that
    /// is LATE, not gone, must not cost its sender the stream.
    ///
    /// One packet goes unacknowledged for 700 ms — a browser tab
    /// starved by a loaded runner, which is what Chromium-on-Linux
    /// did to the Stage 5 direct-stream witness. Under a fixed RTO
    /// and three attempts the layer declared the gap unrecoverable
    /// ~200 ms in, the owning node reset the stream, and the
    /// receiver retired a receive half through which every byte had
    /// in fact arrived; the next payload on that stream was then
    /// dropped against the retired half, with no loss anywhere.
    /// The backed-off ladder must still be RETRYING at 700 ms, and
    /// the packet must still be recoverable when the late ack lands.
    #[test]
    fn a_slow_receiver_does_not_cost_the_sender_its_stream() {
        let mut s = ReliableStream::new();
        s.on_send(descriptor(0, Bytes::from_static(b"x")));

        // Sweep as the owning node's retransmit loop does, faster than
        // any timeout in the ladder, for the length of the stall.
        let started = std::time::Instant::now();
        let mut emitted = 0usize;
        while started.elapsed() < Duration::from_millis(700) {
            std::thread::sleep(Duration::from_millis(25));
            emitted += s.get_timed_out().len();
            assert!(
                !s.take_failed(),
                "the stream was declared failed after {:?} of receiver silence",
                started.elapsed()
            );
        }
        assert!(
            emitted >= 3,
            "the backstop must keep resending across the stall, got {emitted}"
        );
        assert!(
            s.has_pending(),
            "the packet is still owned, so a late ack can still retire it"
        );

        // The ack the old horizon never waited for.
        s.on_ack(1, SENT);
        assert!(!s.has_pending(), "a late ack retires the packet");
        assert!(!s.take_failed(), "and nothing was ever given up on");
    }

    #[test]
    fn adaptive_rto_rfc6298_and_clamps() {
        // H-5 (deterministic — drives `update_rto` directly to avoid
        // wall-clock flakiness under parallel test load).
        let mut s = ReliableStream::with_settings(Duration::from_millis(50), 32, 3);
        // First sample: srtt=rtt, rttvar=rtt/2 → rto = rtt + 4·(rtt/2) = 3·rtt.
        s.update_rto(Duration::from_millis(20));
        assert_eq!(s.rto, Duration::from_millis(60), "first sample → 3×RTT");
        // A huge RTT estimate caps at MAX_RTO.
        s.update_rto(Duration::from_secs(10));
        assert_eq!(s.rto, ReliableStream::MAX_RTO, "RTO capped at MAX");
        // A fresh stream with a tiny RTT keeps the least margin.
        let mut s2 = ReliableStream::with_settings(Duration::from_millis(50), 32, 3);
        s2.update_rto(Duration::from_micros(1));
        assert!(s2.rto >= ReliableStream::LEAST_RTO_MARGIN, "{:?}", s2.rto);
        assert!(s2.rto < ReliableStream::LEAST_RTO_MARGIN + Duration::from_millis(1));
    }

    /// On a path that never varies, a step in the delay is not a loss.
    #[test]
    fn a_steady_path_keeps_a_margin_for_a_delay_step() {
        let ms = Duration::from_millis;
        for (steady, step) in [(1, 20), (100, 30), (400, 60)] {
            let mut s = ReliableStream::new();
            (0..64).for_each(|_| s.update_rto(ms(steady)));
            assert!(s.rttvar < ms(1), "precondition: {:?}", s.rttvar);
            assert!(s.rto > ms(steady + step), "{steady} ms: {:?}", s.rto);
        }
    }

    #[test]
    fn adaptive_rto_skips_retransmitted_samples_karn() {
        // H-5 / Karn: a retransmitted packet's ack is ambiguous, so it
        // must not update the RTT estimate.
        let mut s = ReliableStream::with_settings(Duration::from_millis(10), 32, 3);
        s.on_send(descriptor(0, Bytes::from_static(b"x")));
        std::thread::sleep(Duration::from_millis(15));
        assert_eq!(s.get_timed_out().len(), 1, "timed-out packet retransmitted");
        s.on_ack(1, SENT); // ack — but seq 0 was retransmitted
        assert_eq!(
            s.srtt, None,
            "Karn: no RTT sample taken from a retransmitted packet"
        );
    }

    /// Send one packet and acknowledge it `rtt` later, sweeping for timeouts
    /// meanwhile. Returns how often it was resent.
    fn one_round_trip(s: &mut ReliableStream, seq: u64, rtt: Duration) -> usize {
        let sent = std::time::Instant::now();
        s.on_send(descriptor(seq, Bytes::from_static(b"x")));
        let mut resent = 0;
        while sent.elapsed() < rtt {
            std::thread::sleep(Duration::from_millis(5));
            resent += s.get_timed_out().len();
        }
        s.on_ack(seq + 1, SENT);
        resent
    }

    /// A path slower than the initial RTO is learned. Every packet used to be
    /// resent before its acknowledgement arrived, so none gave a sample.
    #[test]
    fn a_slow_path_is_learned_after_a_few_spurious_resends() {
        let rtt = Duration::from_millis(170);
        let mut s = ReliableStream::new();
        let resent: Vec<usize> = (0..5).map(|n| one_round_trip(&mut s, n, rtt)).collect();
        assert!(resent[0] > 0, "precondition: slower than the initial RTO");
        assert_eq!(resent[2..], [0, 0, 0], "{resent:?}");
        assert!(s.rto > rtt, "{:?}", s.rto);
        assert_eq!(s.backoff, 0);
    }

    /// What one stream learned about the path, the next one starts with, and
    /// a path learned to be fast does not shorten the initial RTO.
    #[test]
    fn a_new_stream_starts_from_the_rto_of_its_path() {
        let path = Arc::new(Path::default());
        let stream = || {
            let mut s = ReliableStream::new();
            s.join_path(&path);
            s
        };
        let mut first = stream();
        assert_eq!(first.rto, ReliableStream::UNKNOWN_PATH_RTO);
        first.update_rto(Duration::from_millis(100));
        assert_eq!(stream().rto, Duration::from_millis(300));
        assert_eq!(
            one_round_trip(&mut stream(), 0, Duration::from_millis(120)),
            0
        );
        first.srtt = None;
        first.update_rto(Duration::from_millis(1));
        assert_eq!(stream().rto, ReliableStream::DEFAULT_RTO);
    }

    /// Streams too short to ever get a packet through once still tell the
    /// next ones how long the path takes.
    #[test]
    fn short_streams_teach_a_slow_path() {
        let rtt = Duration::from_millis(400);
        let path = Arc::new(Path::default());
        let resent = [0, 1, 2].map(|_| {
            let mut s = ReliableStream::new();
            s.join_path(&path);
            one_round_trip(&mut s, 0, rtt)
        });
        assert!(resent[0] > 0, "precondition: slower than a session assumes");
        assert_eq!(resent[1..], [0, 0]);
    }

    /// What a resent packet teaches is a bound, for want of better: a real
    /// round trip replaces it, also when it is much shorter.
    #[test]
    fn a_round_trip_replaces_a_bound() {
        let path = Arc::new(Path::default());
        let mut s = ReliableStream::new();
        s.join_path(&path);
        let bound = |at_most| Acknowledged {
            at_most: Some(Duration::from_millis(at_most)),
            backoff: 2,
            ..Default::default()
        };
        s.learn_from(bound(400));
        assert_eq!((s.rto, s.backoff), (Duration::from_millis(800), 0));
        s.learn_from(bound(5_000));
        assert_eq!(s.rto, ReliableStream::MAX_RTO);
        s.update_rto(Duration::from_millis(20));
        let learned = Duration::from_millis(60);
        assert_eq!(s.rto, learned);
        assert_eq!(path.rto(), Some(learned));
        // From here on a resent packet is an outage, not a slow path, for
        // this stream and for a new one.
        let mut new = ReliableStream::new();
        new.join_path(&path);
        for mut s in [s, new] {
            s.learn_from(bound(400));
            assert_eq!((s.rto, s.backoff), (learned, 2));
        }
        assert_eq!(path.rto(), Some(learned));
    }

    fn full_packet(seq: u64) -> Arc<RetransmitDescriptor> {
        descriptor(
            seq,
            Bytes::from_static(&[0; crate::protocol::MAX_EVENT_SIZE]),
        )
    }

    /// Resends are held to the window too. A whole flight that timed out used
    /// to go again at once, and be lost again.
    #[test]
    fn a_timed_out_flight_is_resent_as_the_window_allows() {
        let ms = Duration::from_millis;
        let mut s = ReliableStream::with_settings(ms(10), 1000, 7);
        for seq in 0..40 {
            s.on_send(full_packet(seq));
        }
        let window = |s: &ReliableStream| s.share.path().window();
        let before = window(&s);
        std::thread::sleep(ms(15));
        let resent = s.get_timed_out();
        let kept = before / 2; // everything was lost
        assert_eq!(window(&s), kept);
        assert_eq!(resent.len() as u64, kept.div_ceil(resent[0].wire_bytes()));
        assert_eq!(resent[0].seq, 0, "the oldest first");
        assert!(s.get_timed_out().is_empty(), "no room until some arrive");
        s.on_ack(4, SENT);
        let more: Vec<u64> = s.take_resends().iter().map(|d| d.seq).collect();
        assert_eq!(more, [16, 17, 18, 19, 20], "four made room, and it grew");

        // What is lost again after that says the path carries next to nothing.
        std::thread::sleep(ReliableStream::retransmit_timeout(s.rto, 1) + ms(5));
        let resent = s.get_timed_out();
        assert_eq!(window(&s), crate::path::LEAST_WINDOW_BYTES);
        assert_eq!(resent[0].seq, 4);
        assert_eq!(resent.len(), 2);
        assert!(s.window.packets().iter().all(|u| u.retries <= 2));
    }

    /// A carrier that repairs its own losses is only ever late, so its
    /// packets are not sent again after an ordinary timeout. One that the
    /// receiver reports missing is.
    #[test]
    fn a_reliable_carrier_is_given_time_before_a_resend() {
        let path = Arc::new(Path::default());
        path.set_reliable_carrier(true);
        let mut s = ReliableStream::new();
        s.join_path(&path);
        s.set_rto(Duration::from_millis(5));
        s.on_send(full_packet(0));
        s.on_send(full_packet(1));
        std::thread::sleep(Duration::from_millis(20));
        assert!(s.get_timed_out().is_empty());
        let nack = NackPayload {
            next_expected: 0,
            missing_bitmap: 0,
        };
        assert_eq!(s.on_nack(&nack).len(), 1, "the receiver knows better");

        path.set_reliable_carrier(false);
        std::thread::sleep(Duration::from_millis(20));
        assert_eq!(s.get_timed_out().len(), 2);
    }

    /// The oldest packet goes out again whatever the window says, or a stream
    /// could wait for room that only its own acknowledgements would make.
    #[test]
    fn the_packet_the_receiver_waits_for_needs_no_room() {
        let path = Arc::new(Path::default());
        let [mut full, mut s] = [(); 2].map(|_| {
            let mut s = ReliableStream::new();
            s.join_path(&path);
            s
        });
        (0..32).for_each(|seq| full.on_send(full_packet(seq)));
        (0..4).for_each(|seq| s.on_send(full_packet(seq)));
        let nack = NackPayload {
            next_expected: 0,
            missing_bitmap: 1,
        };
        let resent: Vec<u64> = s.on_nack(&nack).iter().map(|d| d.seq).collect();
        assert_eq!(resent, [0]);
        full.on_ack(32, SENT);
        let resent: Vec<u64> = s.get_timed_out().iter().map(|d| d.seq).collect();
        assert_eq!(resent, [1], "the other one once there is room");
    }

    /// A NACK finds the packets it names wherever they are in the window:
    /// parallel senders register out of order.
    #[test]
    fn a_nack_finds_packets_that_were_registered_out_of_order() {
        let mut s = ReliableStream::with_settings(ReliableStream::DEFAULT_RTO, 256, 3);
        for seq in [90, 12, 11, 75, 10, 74, 200, 13] {
            s.on_send(descriptor(seq, Bytes::from_static(b"x")));
        }
        // 10 is the first gap; 11, 13, 40 and 74 are behind it. 40 was never
        // sent, and 75 is out of the NACK's reach.
        let nack = NackPayload {
            next_expected: 10,
            missing_bitmap: 1 | 1 << 2 | 1 << 29 | 1 << 63,
        };
        let mut resent: Vec<u64> = s.on_nack(&nack).iter().map(|d| d.seq).collect();
        resent.sort_unstable();
        assert_eq!(resent, [10, 11, 13, 74]);
        assert!(s.on_nack(&nack).is_empty(), "a repeat asks for nothing");
    }

    #[test]
    fn duplicate_nacks_for_same_gap_are_deduped() {
        // T-1 fast-recovery dedup: a burst of NACKs for the same head gap
        // (the receiver re-NACKs every tick, faster than one RTT) must
        // react only once — no re-resend, no further window cut, no extra
        // `retries` bump → no spurious give-up while the retransmit is in
        // flight.
        let mut s = ReliableStream::with_settings(Duration::from_millis(50), 1000, 3);
        for seq in 0..10u64 {
            s.on_send(descriptor(seq, Bytes::from_static(b"x")));
        }
        s.share
            .path()
            .set_least_round_trip(Duration::from_millis(5));
        let window = |s: &ReliableStream| s.share.path().window();
        let window0 = window(&s);
        let nack = NackPayload {
            next_expected: 3,
            missing_bitmap: 0,
        };
        // First NACK for the gap at seq 3 → one retransmit, and one window
        // cut once it is clear that seq 3 was not just overtaken.
        assert_eq!(s.on_nack(&nack).len(), 1, "first NACK retransmits seq 3");
        assert_eq!(window(&s), window0);
        std::thread::sleep(Duration::from_millis(10));
        assert!(s.on_nack(&nack).is_empty());
        let window1 = window(&s);
        assert_eq!(window1, window0 / 8 * 7, "the loss cuts the window");
        // A flood of identical NACKs → all ignored.
        for _ in 0..5 {
            assert!(
                s.on_nack(&nack).is_empty(),
                "duplicate NACK for the same gap is ignored"
            );
        }
        assert_eq!(window(&s), window1, "not cut again by duplicate NACKs");
        assert!(!s.take_failed(), "no spurious give-up from the NACK flood");

        // Once the gap is repaired (ack advances past it), a NACK for a
        // NEW, later gap reacts again.
        s.on_ack(4, SENT); // seq 3 acked → recovery ends
        std::thread::sleep(Duration::from_millis(2));
        s.on_send(descriptor(10, Bytes::from_static(b"x")));
        let nack2 = NackPayload {
            next_expected: 10,
            missing_bitmap: 0,
        };
        assert_eq!(s.on_nack(&nack2).len(), 1, "a new gap reacts");
        std::thread::sleep(Duration::from_millis(10));
        s.on_ack(11, SENT);
        assert!(window(&s) < window1, "a loss after the cut cuts it again");
    }

    /// Packets that overtake each other are not lost: the NACK gets a resend,
    /// and the window stays. Three later arrivals, or time, say otherwise.
    #[test]
    fn an_overtaken_packet_does_not_cut_the_window() {
        let stream = || {
            let mut s = ReliableStream::with_settings(Duration::from_secs(2), 1000, 3);
            (0..10).for_each(|seq| s.on_send(descriptor(seq, Bytes::from_static(b"x"))));
            // The path is long: what is acknowledged now was sent a while ago.
            let round_trip = Duration::from_secs(8);
            s.window
                .packets_mut()
                .0
                .for_each(|p| p.sent_at -= round_trip);
            s.share.path().set_least_round_trip(round_trip);
            s
        };
        let cut = |s: &ReliableStream| s.share.path().window() < crate::path::INITIAL_WINDOW_BYTES;
        let nack = |missing_bitmap| NackPayload {
            next_expected: 3,
            missing_bitmap,
        };

        // 4 overtook 3, and 3 arrives right after, by itself or in a range.
        let mut s = stream();
        assert_eq!(s.on_nack(&nack(0)).len(), 1);
        s.on_ack_ranges(3, &[(4, 6)], SENT);
        s.on_ack(6, SENT);
        assert!(!cut(&s) && s.suspects.is_empty());
        let mut s = stream();
        assert_eq!(s.on_nack(&nack(1)).len(), 2);
        s.on_ack_ranges(3, &[(4, 10)], SENT);
        assert_eq!(s.suspects.len(), 0, "4 arrived, and 3 is lost");
        assert!(cut(&s));

        // Three later ones arrived: by the ranges, or by the NACK itself.
        let mut s = stream();
        s.on_nack(&nack(0));
        s.on_ack_ranges(3, &[(4, 6)], SENT);
        assert!(!cut(&s), "only two");
        s.on_ack_ranges(3, &[(4, 7)], SENT);
        assert!(cut(&s));
        let mut s = stream();
        assert_eq!(s.on_nack(&nack(1 << 2)).len(), 2);
        assert!(cut(&s), "4, 5 and one behind 6");

        // A lone loss is one too: the acknowledgement took a round trip after
        // the report, so it is of the resend. However short the path is.
        for round_trip in [Duration::from_micros(80), Duration::from_millis(40)] {
            let mut s = stream();
            s.share.path().set_least_round_trip(round_trip);
            s.on_nack(&nack(0));
            s.suspects[0].reported_at -= round_trip;
            s.on_ack(10, SENT);
            assert!(cut(&s) && s.suspects.is_empty(), "{round_trip:?}");
        }
    }

    /// The receiver catches up packet by packet, and each NACK on the way
    /// still lists the last packet, whose resend is under way. Each used to
    /// cost it one of its retries: they were gone within milliseconds, and
    /// the stream failed at the next timeout without trying again.
    #[test]
    fn nacks_on_the_way_to_a_packet_do_not_use_up_its_retries() {
        let rto = Duration::from_millis(40);
        let mut s = ReliableStream::with_settings(rto, 1000, 3);
        for seq in 0..20u64 {
            s.on_send(descriptor(seq, Bytes::from_static(b"x")));
        }
        let resent: usize = (1..15)
            .map(|next_expected| {
                let nack = NackPayload {
                    next_expected,
                    missing_bitmap: 1 << (19 - next_expected - 1),
                };
                let resent = s.on_nack(&nack);
                resent.iter().filter(|d| d.seq == 19).count()
            })
            .sum();
        assert_eq!(resent, 1, "its resend was still on its way");

        s.on_ack(19, SENT);
        for attempt in 1..=3 {
            let pause = ReliableStream::retransmit_timeout(rto, s.window.packets()[0].backoff);
            std::thread::sleep(pause + Duration::from_millis(5));
            assert_eq!(s.get_timed_out().len(), 1, "timeout {attempt} tries again");
            assert!(!s.take_failed());
        }
    }

    /// A resend that got lost is asked for again a round trip later.
    #[test]
    fn a_nack_resends_again_after_a_round_trip() {
        let rto = Duration::from_millis(20);
        let mut s = ReliableStream::with_settings(rto, 1000, 3);
        for seq in 0..10u64 {
            s.on_send(descriptor(seq, Bytes::from_static(b"x")));
        }
        for next_expected in 1..9 {
            let nack = NackPayload {
                next_expected,
                missing_bitmap: 1 << (9 - next_expected - 1),
            };
            assert!(s.on_nack(&nack).iter().any(|d| d.seq == 9));
            std::thread::sleep(rto);
        }
    }

    /// The resend of the packet that everything waits for is lost as well. The
    /// receiver's reports get it sent again after one timeout, not two, and
    /// not without end: a packet that never fits must still be given up on.
    #[test]
    fn a_lost_resend_of_the_head_is_repeated_on_report() {
        let rto = Duration::from_millis(40);
        let mut s = ReliableStream::with_settings(rto, 1000, 3);
        for seq in 0..10u64 {
            s.on_send(descriptor(seq, Bytes::from_static(b"x")));
        }
        let nack = NackPayload {
            next_expected: 3,
            missing_bitmap: 0,
        };
        assert_eq!(s.on_nack(&nack).len(), 1);
        assert!(s.on_nack(&nack).is_empty(), "it may still arrive");
        for _ in 0..ReliableStream::MAX_REPORTED_RESENDS {
            std::thread::sleep(rto);
            assert_eq!(s.on_nack(&nack).len(), 1);
            assert_eq!(s.window.packets()[3].retries, 0, "the peer is there");
        }
        std::thread::sleep(rto);
        assert!(s.on_nack(&nack).is_empty(), "left to the timeout");
    }

    /// A second packet is lost while the first is being repaired.
    #[test]
    fn a_hole_behind_the_head_is_repaired_at_once() {
        let mut s = ReliableStream::with_settings(Duration::from_millis(40), 1000, 3);
        for seq in 0..10u64 {
            s.on_send(descriptor(seq, Bytes::from_static(b"x")));
        }
        let nack = |missing_bitmap| NackPayload {
            next_expected: 3,
            missing_bitmap,
        };
        assert_eq!(s.on_nack(&nack(0)).len(), 1);
        let resent: Vec<u64> = s.on_nack(&nack(1 << 3)).iter().map(|d| d.seq).collect();
        assert_eq!(resent, [7]);
    }

    #[test]
    fn test_fire_and_forget() {
        let mut mode = FireAndForget::new();

        // Should always accept
        assert!(mode.on_receive(1));
        assert!(mode.on_receive(3)); // Gap is fine
        assert!(mode.on_receive(2)); // Out of order is fine

        // No acks needed
        assert!(!mode.needs_ack());
        assert!(mode.build_nack().is_none());
        assert!(!mode.has_pending());

        // No retransmits
        mode.on_send(descriptor(1, Bytes::from_static(b"test")));
        assert!(mode.get_timed_out().is_empty());
    }

    #[test]
    fn test_reliable_stream_in_order() {
        let mut mode = ReliableStream::new();

        // Receive in order starting from seq 0 (the sender always
        // begins at 0).
        assert!(mode.on_receive(0));
        assert_eq!(mode.ack_seq(), 0);
        assert_eq!(mode.last_received_contiguous(), Some(0));

        assert!(mode.on_receive(1));
        assert_eq!(mode.ack_seq(), 1);

        assert!(mode.on_receive(2));
        assert_eq!(mode.ack_seq(), 2);

        assert!(mode.on_receive(3));
        assert_eq!(mode.ack_seq(), 3);

        // No NACK needed
        assert!(mode.build_nack().is_none());
    }

    #[test]
    fn test_reliable_stream_gap() {
        let mut mode = ReliableStream::new();

        // Receive with gap (after an initial in-order seq 0 so the
        // gap is a real mid-stream hole, not a missing prefix).
        assert!(mode.on_receive(0));
        assert!(mode.on_receive(1));
        assert!(mode.on_receive(3)); // Gap at 2
        assert!(mode.on_receive(5)); // Gap at 4

        assert_eq!(mode.ack_seq(), 1);

        // Should have NACK
        let nack = mode.build_nack().unwrap();
        assert_eq!(nack.next_expected, 2);

        // Missing: 2 (the next expected — implicit), 4 (bitmap bit 1).
        let missing: Vec<_> = nack.missing_sequences().collect();
        assert!(missing.contains(&2));
        assert!(missing.contains(&4));
    }

    #[test]
    fn test_reliable_stream_fill_gap() {
        let mut mode = ReliableStream::new();

        // Receive out of order (with seq 0 so the gap is interior, not
        // a missing prefix).
        assert!(mode.on_receive(0));
        assert!(mode.on_receive(1));
        assert!(mode.on_receive(3));
        assert!(mode.on_receive(4));
        assert_eq!(mode.ack_seq(), 1);

        // Fill gap
        assert!(mode.on_receive(2));

        // Should advance
        assert_eq!(mode.ack_seq(), 4);

        // No NACK needed
        assert!(mode.build_nack().is_none());
    }

    #[test]
    fn test_reliable_stream_duplicate() {
        let mut mode = ReliableStream::new();

        assert!(mode.on_receive(0));
        assert!(mode.on_receive(1));
        assert!(mode.on_receive(2));

        // Duplicate should be rejected
        assert!(!mode.on_receive(1));
        assert!(!mode.on_receive(2));

        assert_eq!(mode.ack_seq(), 2);
    }

    /// PERF_AUDIT §3.4 — the pop-front fast path must drain the
    /// acked prefix from `pending` in one bounded sweep, leaving
    /// only the still-in-flight tail behind. This is the steady-
    /// state shape (no concurrent reorder).
    #[test]
    fn on_ack_pops_acked_prefix_and_keeps_in_flight_tail() {
        let mut mode = ReliableStream::new();
        for i in 0..10u64 {
            mode.on_send(descriptor(i, Bytes::from(format!("p{i}"))));
        }
        assert_eq!(mode.window.packets().len(), 10);
        // Ack through seq 6 (exclusive); seqs 0..=5 should be gone.
        mode.on_ack(6, SENT);
        assert_eq!(mode.window.packets().len(), 4);
        let remaining_seqs: Vec<u64> = mode.window.packets().iter().map(|u| u.seq()).collect();
        assert_eq!(remaining_seqs, vec![6, 7, 8, 9]);
    }

    /// Two senders on one stream can register their packets in another order
    /// than that of the numbers they were given. The window is in order all
    /// the same, so an acknowledgement takes exactly what it covers.
    #[test]
    fn on_ack_picks_up_a_packet_registered_behind_newer_ones() {
        let mut mode = ReliableStream::new();
        for i in [0, 1, 2, 3, 4, 7, 5, 6u64] {
            mode.on_send(descriptor(i, Bytes::from(format!("p{i}"))));
        }
        assert_eq!(mode.window.packets().len(), 8);
        mode.on_ack(6, SENT);
        let remaining_seqs: Vec<u64> = mode.window.packets().iter().map(|u| u.seq()).collect();
        assert_eq!(remaining_seqs, vec![6, 7]);
    }

    /// However many packets were registered before it. Behind more than 32
    /// such a packet used to outlive its acknowledgement, and was sent again.
    #[test]
    fn an_acknowledged_packet_is_not_resent_however_late_it_was_registered() {
        let rto = Duration::from_millis(5);
        let mut s = ReliableStream::with_settings(rto, 100, 3);
        for i in (1..=40u64).chain([0]) {
            s.on_send(descriptor(i, Bytes::from(format!("p{i}"))));
        }
        s.on_ack(1, SENT);
        assert_eq!(s.window.packets().len(), 40);
        std::thread::sleep(rto * 2);
        assert!(s.get_timed_out().iter().all(|d| d.seq != 0));

        // And a NACK finds one that was registered late.
        let mut s = ReliableStream::with_settings(rto, 100, 3);
        for i in (1..=40u64).chain([0]) {
            s.on_send(descriptor(i, Bytes::from(format!("p{i}"))));
        }
        let resent = s.on_nack(&NackPayload {
            next_expected: 0,
            missing_bitmap: 0b10,
        });
        assert_eq!(resent.iter().map(|d| d.seq).collect::<Vec<_>>(), [0, 2]);
    }

    /// An acknowledgement of sequences not handed out yet says nothing of the
    /// packets that get them later, nor of any other (finding 14).
    #[test]
    fn an_acknowledgement_of_what_was_not_sent_is_not_applied() {
        let mut s = ReliableStream::new();
        s.on_send(descriptor(0, Bytes::new()));
        assert!(!s.on_ack(2, 1));
        assert!(!s.on_ack(u64::MAX >> 1, 1));
        assert!(!s.on_ack_ranges(1, &[(3, 4), (2, 3)], 3));
        assert!(!s.on_ack_ranges(4, &[], 3));
        assert_eq!(s.protocol_anomalies(), 4);
        assert_eq!(s.ack_frontier(), None);
        assert!(s.has_pending(), "0 is waiting still");
        for seq in 1..4 {
            assert_eq!(s.try_reserve(1), ReserveOutcome::Reserved);
            s.register_reserved(descriptor(seq, Bytes::new()), 0);
        }
        assert_eq!(s.window.packets().len(), 4, "and so are the later ones");

        // Now that all are handed out, the same acknowledgement is.
        assert!(s.on_ack_ranges(1, &[(3, 4), (2, 3)], 4));
        assert_eq!(s.window.packets().len(), 1);
    }

    /// A packet that counts how often its number is read.
    struct Counted<'a>(u64, &'a std::cell::Cell<u32>);

    impl Numbered for Counted<'_> {
        fn seq(&self) -> u64 {
            self.1.set(self.1.get() + 1);
            self.0
        }
    }

    /// An acknowledgement whose ranges name nothing in the window, or little,
    /// does not go through the window. Hundreds fit in a packet.
    #[test]
    fn ranges_are_looked_up_in_a_full_window() {
        let reads = std::cell::Cell::new(0);
        let mut window = Window::new(16_384);
        for seq in 0..16_384 {
            window.push(Counted(seq, &reads));
        }
        let mut cost = |ranges: &[(u64, u64)]| {
            let mut said = Vec::new();
            reads.set(0);
            window.set_sacked(ranges);
            window.acknowledge_sacked(&mut |packet: &Counted<'_>| said.push(packet.0));
            (reads.get(), said)
        };
        for (ranges, named) in [
            (vec![(20_000, 20_001)], vec![]),
            (vec![(9_000, 9_002), (1, 3)], vec![1, 2, 9_000, 9_001]),
            (vec![(9_000, 9_002), (1, 3)], vec![]),
        ] {
            let (reads, said) = cost(&ranges);
            assert_eq!(said, named, "oldest first");
            assert!(reads < 60, "{reads} for {ranges:?}");
        }
    }

    /// Exactly the packets in a range go, and the others stay in order: for
    /// ranges at either end, next to each other, overlapping or empty, and for
    /// packets registered out of order or after the range was reported.
    #[test]
    fn ranges_take_exactly_what_they_cover() {
        let mut random = 1u64;
        let mut below = |n: u64| {
            random = random
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1);
            (random >> 33) % n
        };
        for _ in 0..2_000 {
            let mut s = ReliableStream::with_settings(Duration::from_secs(9), 64, 7);
            let mut left: Vec<u64> = Vec::new();
            for seq in 0..below(40) {
                left.insert(below(left.len() as u64 + 1) as usize, seq);
            }
            let late = left.split_off(left.len() / 2);
            let mut ranges = Vec::new();
            for _ in 0..below(5) {
                let start = below(40);
                ranges.push((start, start + below(9)));
            }
            let covered = |seq: &u64| ranges.iter().any(|r| (r.0..r.1).contains(seq));
            for batch in [left.clone(), late.clone()] {
                for seq in batch {
                    s.on_send(descriptor(seq, Bytes::new()));
                }
                s.on_ack_ranges(0, &ranges, SENT);
            }
            left.extend(late);
            left.retain(|seq| !covered(seq));
            left.sort_unstable();
            let kept: Vec<u64> = s.window.packets().iter().map(|p| p.seq()).collect();
            assert_eq!(kept, left, "{ranges:?}");
        }
    }

    /// Acknowledgements that arrive between the admission of packets and their
    /// registration, which is in another order: none of them is lost.
    #[test]
    fn an_acknowledgement_that_beats_the_registration_counts() {
        let mut s = ReliableStream::new();
        assert_eq!(s.try_reserve(6), ReserveOutcome::Reserved);
        // 0 to 5 are handed out. 0, 1 and 4 have arrived.
        s.register_reserved(descriptor(1, Bytes::new()), 0);
        assert!(s.on_ack_ranges(2, &[(4, 5)], 6));
        for seq in [5, 4, 0, 3, 2] {
            s.register_reserved(descriptor(seq, Bytes::new()), 0);
        }
        let left: Vec<u64> = s.window.packets().iter().map(|u| u.seq()).collect();
        assert_eq!(left, [2, 3, 5]);
        assert!(s.on_ack(6, 6));
        assert!(!s.has_outstanding());
    }

    /// All that belongs to what a reset wrote off goes, and nothing of what was
    /// sent after it: bytes in flight and lost, suspects, the loss episode, the
    /// backoff and a failure.
    #[test]
    fn a_reset_splits_what_a_stream_keeps_count_of() {
        let stream = || {
            let mut s = ReliableStream::with_settings(Duration::from_secs(9), 400, 0);
            for seq in 0..400 {
                s.on_send(descriptor(seq, Bytes::from(vec![0u8; 1000])));
            }
            s
        };
        let bytes = |s: &ReliableStream, lost: bool| -> u64 {
            let packets = s.window.packets().iter();
            packets.filter(|p| p.lost || !lost).map(|p| p.bytes).sum()
        };
        for resume_at in [0, 1, 30, 200, 399, 400] {
            let mut s = stream();
            // Suspects on both sides, the loss episode at 325, lost ones waiting.
            for next_expected in [20, 210] {
                s.on_nack(&NackPayload {
                    next_expected,
                    missing_bitmap: (1 << 20) - 1,
                });
            }
            for next_expected in [0, 65, 130, 260, 325] {
                s.on_nack(&NackPayload {
                    next_expected,
                    missing_bitmap: u64::MAX,
                });
            }
            assert!(s.share.has_lost());
            let suspects = s.suspects.iter().filter(|p| p.seq >= resume_at).count();
            assert!(resume_at > 0 || suspects > 30);
            s.backoff = 2;
            s.resume_send(resume_at);
            assert_eq!(s.window.packets().len() as u64, 400 - resume_at);
            assert!(s.window.packets().iter().all(|p| p.seq() >= resume_at));
            assert_eq!(s.share.counted(), (bytes(&s, false), bytes(&s, true)));
            assert!(s.suspects.iter().all(|p| p.seq >= resume_at));
            assert_eq!(s.suspects.len(), suspects);
            assert!(s.recover.is_none_or(|gap| gap >= resume_at));
            assert_eq!(s.recover.is_some(), resume_at <= 325);
            assert_eq!(s.backoff, if resume_at < 400 { 2 } else { 0 });
        }

        // A failure is written off with its packet, or once it has been told.
        let give_up = |s: &mut ReliableStream, seqs: std::ops::Range<u64>| {
            for p in s.window.packets_mut().0 {
                if seqs.contains(&p.descriptor.seq) {
                    p.sent_at -= Duration::from_secs(60);
                }
            }
            s.get_timed_out();
        };
        for (resume_at, told, fails) in [(10, false, false), (3, false, true), (3, true, true)] {
            let mut s = stream();
            give_up(&mut s, 0..5);
            assert!(!told || s.take_failed());
            s.resume_send(resume_at);
            assert_eq!(s.send_failed(), fails, "{resume_at} {told}");
            assert_eq!(s.take_failed(), fails && !told, "{resume_at} {told}");
        }
        for told in [false, true] {
            let mut s = stream();
            s.abandon_send();
            assert!(!told || s.take_failed());
            s.resume_send(400);
            assert_eq!((s.send_failed(), s.take_failed()), (!told, !told));
        }
    }

    /// The end of the sequence numbers, on the receiving side (finding 15): the
    /// last one is taken in, and none after it. Nothing panics or wraps, and
    /// neither the acknowledgement nor the NACK names what is not so.
    #[test]
    fn a_receiver_stops_at_the_last_sequence() {
        const END: u64 = ReliableStream::SEQUENCE_END;
        let mut s = ReliableStream::new();
        s.resume_rx_at(END - 10);
        assert!(s.on_receive(END - 5));
        let named: Vec<u64> = s.build_nack().unwrap().missing_sequences().collect();
        assert_eq!(named, (END - 10..END - 5).collect::<Vec<_>>());
        for seq in [END, END + 1, u64::MAX - 1, u64::MAX] {
            assert!(!s.on_receive(seq), "{seq}");
        }
        assert!((END - 10..END).all(|seq| s.on_receive(seq) == (seq != END - 5)));
        assert_eq!((s.rx_ack_seq(), s.build_nack().is_none()), (END, true));
        assert!(!s.on_receive(END), "not even as the next one");
        assert_eq!(s.rx_ack_seq(), END);

        // A boundary there leaves the stream as it is.
        let mut s = ReliableStream::new();
        assert!(s.on_receive(0));
        for beyond in [END + 1, u64::MAX] {
            assert!(!s.concede_rx_below(beyond));
            s.resume_rx_at(beyond);
            assert_eq!(s.rx_ack_seq(), 1);
        }
        assert!(s.on_receive(1));
    }

    /// A NACK that reaches past the last number names each once and no other.
    #[test]
    fn a_nack_names_no_sequence_twice() {
        for next_expected in [u64::MAX, u64::MAX - 3, u64::MAX - 64, u64::MAX - 65] {
            let nack = NackPayload {
                next_expected,
                missing_bitmap: u64::MAX,
            };
            let named: Vec<u64> = nack.missing_sequences().collect();
            let last = next_expected.saturating_add(64);
            assert_eq!(named, (next_expected..=last).collect::<Vec<_>>());
            assert!(ReliableStream::new().on_nack(&nack).is_empty());
        }
    }

    /// What a peer can make one NACK cost does not grow with the window
    /// (finding 13). Counted in suspects, the one list a NACK goes through.
    #[test]
    fn a_peer_cannot_make_the_list_of_suspects_long() {
        let mut s = ReliableStream::with_settings(Duration::from_secs(9), 2048, 7);
        for seq in 0..2048 {
            s.on_send(descriptor(seq, Bytes::new()));
        }
        // From the back, so that no NACK shows an earlier suspect to have arrived.
        for next_expected in (0..32).rev().map(|i| i * 64) {
            s.on_nack(&NackPayload {
                next_expected,
                missing_bitmap: u64::MAX,
            });
        }
        assert_eq!(s.suspects.len(), ReliableStream::MAX_SUSPECTS);
        assert!(s
            .window
            .packets()
            .iter()
            .all(|p| p.lost || p.first_sent_at.is_some()));
    }

    /// A stream that goes on after a reset has nothing lost: with bytes that
    /// still counted, every NACK would look through the window for them, and the
    /// session would resend without regard to its congestion window.
    #[test]
    fn a_resumed_stream_has_nothing_lost() {
        let mut s = ReliableStream::with_settings(Duration::from_secs(9), 400, 7);
        for seq in 0..400 {
            s.on_send(descriptor(seq, Bytes::from(vec![0u8; 1000])));
        }
        for next_expected in (0..6).map(|i| i * 65) {
            s.on_nack(&NackPayload {
                next_expected,
                missing_bitmap: u64::MAX,
            });
        }
        assert!(s.share.has_lost(), "most wait for room");
        s.abandon_send();
        s.resume_send(400);
        assert!(!s.has_pending() && !s.share.has_lost());
    }

    #[test]
    fn test_reliable_stream_pending() {
        let mut mode = ReliableStream::new();

        assert!(!mode.has_pending());

        mode.on_send(descriptor(1, Bytes::from_static(b"packet1")));
        mode.on_send(descriptor(2, Bytes::from_static(b"packet2")));

        assert!(mode.has_pending());

        // ACK should clear pending. `on_ack` takes the cumulative ack =
        // next_expected (exclusive), so 3 acks seq 1 and 2.
        mode.on_ack(3, SENT);
        assert!(!mode.has_pending());
    }

    #[test]
    fn test_reliable_stream_nack_retransmit() {
        let mut mode = ReliableStream::new();

        mode.on_send(descriptor(1, Bytes::from_static(b"packet1")));
        mode.on_send(descriptor(2, Bytes::from_static(b"packet2")));
        mode.on_send(descriptor(3, Bytes::from_static(b"packet3")));

        // NACK saying "received through seq 1, seq 2 is the next
        // expected (and therefore missing)".
        let nack = NackPayload {
            next_expected: 2,
            missing_bitmap: 0,
        };

        let retransmits = mode.on_nack(&nack);
        assert_eq!(retransmits.len(), 1);
        // The descriptor's first event is the (test-helper-built)
        // payload of the original send.
        assert_eq!(&retransmits[0].events[0][..], b"packet2");
        assert_eq!(retransmits[0].seq, 2);
    }

    #[test]
    fn test_reliable_stream_too_far_ahead() {
        let mut mode = ReliableStream::new();

        assert!(mode.on_receive(0));
        assert!(mode.on_receive(1));

        assert!(!mode.on_receive(2 + mode.reorder_horizon() + 1));

        assert_eq!(mode.ack_seq(), 1);
    }

    #[test]
    fn test_reliable_stream_nack_bitmap_full_window() {
        // Regression: when the highest received bit was 63 (full 64-bit window),
        // 1u64 << 64 overflowed, panicking in debug or producing wrong results
        // in release.
        let mut mode = ReliableStream::new();

        // Receive packet 0, 1, then packet 65 (exactly 64 past `1`, at
        // the edge of the window).
        assert!(mode.on_receive(0));
        assert!(mode.on_receive(1));
        assert!(mode.on_receive(65));

        // build_nack should not panic and should report missing sequences
        let nack = mode.build_nack();
        assert!(
            nack.is_some(),
            "NACK should be generated for a gap spanning the full window"
        );

        let missing: Vec<_> = nack.unwrap().missing_sequences().collect();
        // Sequences 2..=64 are missing
        assert!(!missing.is_empty());
    }

    /// Regression: when `pending.len() >= max_pending`, `on_send`
    /// evicts the oldest unacked packet to make room for the new
    /// one. The evicted packet went on the wire but is no longer
    /// tracked for retransmit — a NACK can no longer recover it.
    /// Pre-fix the eviction was unobservable. The fix exposes a
    /// `untracked_evictions()` counter so a metrics layer can
    /// surface the silent loss to operators.
    #[test]
    fn reliable_stream_records_untracked_evictions_when_window_full() {
        const MAX_PENDING: usize = 4;
        let mut mode = ReliableStream::with_settings(Duration::from_millis(50), MAX_PENDING, 3);
        assert_eq!(mode.untracked_evictions(), 0);

        // Fill the window — no evictions yet.
        for seq in 0..(MAX_PENDING as u64) {
            mode.on_send(descriptor(seq, Bytes::from(format!("pkt-{seq}"))));
        }
        assert_eq!(mode.untracked_evictions(), 0);

        // The next 3 sends each force an eviction.
        for seq in (MAX_PENDING as u64)..(MAX_PENDING as u64 + 3) {
            mode.on_send(descriptor(seq, Bytes::from(format!("pkt-{seq}"))));
        }
        assert_eq!(
            mode.untracked_evictions(),
            3,
            "every on_send beyond max_pending must bump untracked_evictions",
        );

        // The evicted seqs (0, 1, 2) are no longer recoverable via
        // NACK — pin that behavior so a future change that quietly
        // re-orders eviction is caught. `missing_sequences()` yields
        // `[next_expected, next_expected+1+i for set bits]`, so
        // `next_expected: 0, missing_bitmap: 0b011` requests
        // [0, 1, 2] without spilling into the still-pending seq 3.
        let nack = NackPayload {
            next_expected: 0,
            missing_bitmap: 0b011,
        };
        let retransmits = mode.on_nack(&nack);
        assert!(
            retransmits.is_empty(),
            "evicted seqs must not produce retransmit descriptors, got {} entries",
            retransmits.len(),
        );
    }

    /// A reserved slot whose ack was applied before its descriptor
    /// registered keeps nothing: a fast peer's ack can beat the sender's
    /// commit, and a descriptor kept for an acknowledged packet would only be
    /// retransmitted spuriously.
    #[test]
    fn a_registration_that_loses_the_race_with_its_ack_keeps_nothing() {
        let mut mode = ReliableStream::with_settings(Duration::from_millis(50), 8, 3);
        assert_eq!(mode.try_reserve(2), ReserveOutcome::Reserved);
        mode.on_ack(1, SENT);
        mode.register_reserved(descriptor(0, Bytes::from_static(b"acked")), 0);
        assert!(!mode.has_pending(), "acknowledged before it registered");
        mode.register_reserved(descriptor(1, Bytes::from_static(b"live")), 0);
        assert!(mode.has_pending());
        assert_eq!(mode.retransmit_headroom(), Some(7));
    }

    #[test]
    fn test_create_reliability_mode() {
        let mode = create_reliability_mode(false, ReliableStream::DEFAULT_MAX_PENDING);
        assert_eq!(mode.name(), "fire-and-forget");

        let mode = create_reliability_mode(true, ReliableStream::DEFAULT_MAX_PENDING);
        assert_eq!(mode.name(), "reliable");
    }

    #[test]
    fn test_reliable_stream_nack_retransmit_full_cycle() {
        // Full cycle: send packets, receive out of order with gaps,
        // build NACK, retransmit missing, fill gaps, verify ack_seq advances.
        let mut sender = ReliableStream::new();
        let mut receiver = ReliableStream::new();

        // Sender sends packets 0..10
        for seq in 0..10u64 {
            sender.on_send(descriptor(seq, Bytes::from(format!("pkt-{}", seq))));
        }
        assert!(sender.has_pending());

        // Receiver gets packets 0, 1, 3, 5, 6, 7, 9 (missing 2, 4, 8)
        assert!(receiver.on_receive(0));
        assert!(receiver.on_receive(1));
        assert!(receiver.on_receive(3)); // gap at 2
        assert!(receiver.on_receive(5)); // gap at 4
        assert!(receiver.on_receive(6));
        assert!(receiver.on_receive(7));
        assert!(receiver.on_receive(9)); // gap at 8

        assert_eq!(receiver.ack_seq(), 1); // contiguous through 1

        // Receiver builds NACK
        let nack = receiver.build_nack().expect("should have gaps");
        assert_eq!(nack.next_expected, 2);
        let missing: Vec<u64> = nack.missing_sequences().collect();
        assert!(missing.contains(&2), "should report seq 2 missing");
        assert!(missing.contains(&4), "should report seq 4 missing");
        assert!(missing.contains(&8), "should report seq 8 missing");

        // Sender processes NACK → retransmits missing packets
        let retransmits = sender.on_nack(&nack);
        assert_eq!(retransmits.len(), 3, "should retransmit 3 packets");

        // Receiver fills gaps
        assert!(receiver.on_receive(2));
        // After receiving 2: ack_seq should advance through 3, 5, 6, 7
        // Wait — 4 is still missing, so ack_seq advances to 3 then stops
        assert_eq!(
            receiver.ack_seq(),
            3,
            "should advance through contiguous 2,3"
        );

        assert!(receiver.on_receive(4));
        // Now 4 fills gap: ack_seq advances through 5, 6, 7
        assert_eq!(receiver.ack_seq(), 7, "should advance through 4,5,6,7");

        assert!(receiver.on_receive(8));
        // 8 fills gap: ack_seq advances through 9
        assert_eq!(receiver.ack_seq(), 9, "should advance through 8,9");

        // No more gaps
        assert!(
            receiver.build_nack().is_none(),
            "no gaps remaining after retransmit"
        );
    }

    #[test]
    fn test_reliable_stream_retransmit_timeout() {
        let mut mode = ReliableStream::with_settings(
            Duration::from_millis(50), // 50ms RTO — large enough to avoid CI jitter
            32,
            3,
        );

        mode.on_send(descriptor(0, Bytes::from_static(b"pkt-0")));
        mode.on_send(descriptor(1, Bytes::from_static(b"pkt-1")));

        // Nothing should time out yet (we just sent)
        let too_early = mode.get_timed_out();
        assert!(
            too_early.is_empty(),
            "packets should not time out before RTO"
        );

        // Wait well past RTO
        std::thread::sleep(Duration::from_millis(80));

        let timed_out = mode.get_timed_out();
        assert_eq!(timed_out.len(), 2, "both packets should time out");
        assert_eq!(&timed_out[0].events[0][..], b"pkt-0");
        assert_eq!(&timed_out[1].events[0][..], b"pkt-1");

        // Immediately after retransmit, sent_at was reset — shouldn't time out
        // again until another RTO elapses
        let again = mode.get_timed_out();
        assert!(
            again.is_empty(),
            "just retransmitted, shouldn't timeout yet"
        );
    }

    #[test]
    fn test_regression_has_gaps_misses_interior_holes() {
        // Regression: has_gaps() used `trailing_zeros() > 0` which relied
        // on the subtle invariant that bit 0 of sack_bitmap is always 0
        // after on_receive returns. The old code was accidentally correct
        // but fragile — any refactor of on_receive could silently break
        // gap detection.
        //
        // Fix: has_gaps() now delegates to missing_bitmap() != 0, which
        // is correct by construction regardless of bitmap invariants.
        let mut mode = ReliableStream::new();

        // Receive 0, 1, 2, 4 — gap at 3
        assert!(mode.on_receive(0));
        assert!(mode.on_receive(1));
        assert!(mode.on_receive(2));
        assert!(mode.on_receive(4));

        assert_eq!(mode.ack_seq(), 2);

        let nack = mode.build_nack().unwrap();
        let missing: Vec<u64> = nack.missing_sequences().collect();
        assert!(missing.contains(&3), "should detect gap at seq 3");
    }

    #[test]
    fn test_regression_has_gaps_with_filled_first_slot() {
        // Verify has_gaps detects interior holes even when sequences
        // immediately after ack_seq are present.
        let mut mode = ReliableStream::new();

        // Receive 0, 1, 3, 5, 7 — gaps at 2, 4, 6
        assert!(mode.on_receive(0));
        assert!(mode.on_receive(1));
        assert!(mode.on_receive(3));
        assert!(mode.on_receive(5));
        assert!(mode.on_receive(7));

        assert_eq!(mode.ack_seq(), 1);

        let nack = mode.build_nack().expect("should detect gaps");
        let missing: Vec<u64> = nack.missing_sequences().collect();
        assert!(missing.contains(&2), "should detect gap at seq 2");
        assert!(missing.contains(&4), "should detect gap at seq 4");
        assert!(missing.contains(&6), "should detect gap at seq 6");
        // 4 entries: next_expected=2 (implicit), plus bits for 4 and 6.
        assert_eq!(missing.len(), 3);
    }

    #[test]
    fn test_regression_on_send_evicts_oldest_when_full() {
        // Regression: on_send silently dropped packets when the pending
        // queue was full. The packet was sent on the wire but never
        // recorded for retransmission, so if lost it could never be
        // recovered via NACK — silently degrading reliability.
        //
        // Fix: on_send now evicts the oldest unacked packet to make room,
        // so the most recent packets are always tracked.
        let mut mode = ReliableStream::with_settings(
            Duration::from_millis(50),
            4, // max 4 pending
            3,
        );

        // Send 6 packets (exceeds max_pending of 4)
        for seq in 0..6u64 {
            mode.on_send(descriptor(seq, Bytes::from(format!("pkt-{}", seq))));
        }

        // Should still have exactly max_pending packets tracked
        assert_eq!(
            mode.window.packets().len(),
            4,
            "pending queue should be at max_pending"
        );

        // The oldest packets (0, 1) should have been evicted;
        // the newest (2, 3, 4, 5) should be retained.
        let seqs: Vec<u64> = mode.window.packets().iter().map(|p| p.seq()).collect();
        assert_eq!(
            seqs,
            vec![2, 3, 4, 5],
            "should retain the most recent packets"
        );

        // NACK saying "seq 5 is the next expected (and therefore
        // missing)" — receiver is asking for the retransmit.
        let nack = NackPayload {
            next_expected: 5,
            missing_bitmap: 0,
        };
        let retransmits = mode.on_nack(&nack);
        assert_eq!(retransmits.len(), 1);
        assert_eq!(&retransmits[0].events[0][..], b"pkt-5");
        assert_eq!(retransmits[0].seq, 5);
    }

    #[test]
    fn test_regression_duplicate_seq_zero_rejected() {
        // Regression: a duplicate seq 0 must be rejected for exactly-once
        // delivery. `on_receive` rejects any `seq < next_expected` as a
        // duplicate: after seq 0 is accepted, `next_expected` advances to
        // 1, so a re-delivered seq 0 (0 < 1) is rejected. (An earlier
        // impl special-cased `seq == 0 && ack_seq == 0`; since `ack_seq`
        // stayed 0 right after receiving seq 0, that path re-accepted the
        // duplicate — the `next_expected`-based check has no such hole.)
        let mut mode = ReliableStream::new();

        // First reception of seq 0 should succeed
        assert!(mode.on_receive(0), "first seq 0 should be accepted");
        assert_eq!(mode.ack_seq(), 0);

        // Duplicate seq 0 should be rejected
        assert!(
            !mode.on_receive(0),
            "duplicate seq 0 must be rejected for exactly-once delivery"
        );

        // Normal continuation should still work
        assert!(mode.on_receive(1));
        assert_eq!(mode.ack_seq(), 1);
    }

    #[test]
    fn test_regression_seq_zero_after_higher_seqs_rejected() {
        // Regression: seq 0 arriving after the window has advanced (e.g.
        // next_expected = 6) must be rejected as a duplicate. The
        // `seq < next_expected` check covers it and must not move the
        // window backwards. (An earlier seq-0 special case risked
        // resetting the window to 0.) This test ensures the fix holds.
        let mut mode = ReliableStream::new();

        // Receive 0..5 in order
        for seq in 0..=5 {
            assert!(mode.on_receive(seq));
        }
        assert_eq!(mode.ack_seq(), 5);

        // Late/replayed seq 0 must be rejected and must NOT move ack_seq backwards
        assert!(!mode.on_receive(0), "late seq 0 must be rejected");
        assert_eq!(mode.ack_seq(), 5, "ack_seq must not move backwards");
    }

    #[test]
    fn test_regression_first_received_seq_one_nacks_seq_zero() {
        // Regression (HIGH, BUGS.md): when the first received packet
        // on a reliable stream had seq > 0 (the real-world case where
        // seq 0 was lost in transit), the receiver silently advanced
        // `ack_seq` to that seq, claiming seq 0 had been acknowledged.
        // The sender's retransmit of seq 0 was then rejected as a
        // duplicate, and seq 0 was permanently lost to the application
        // — a reliability-contract violation.
        //
        // Fix: the receiver now leaves `next_expected` at 0 whenever
        // the first received seq is > 0, so the prefix gap is visible
        // to `build_nack()` and the retransmit of seq 0 is accepted
        // when it arrives.
        let mut mode = ReliableStream::new();

        // First received packet has seq 1 (seq 0 was lost in transit).
        assert!(mode.on_receive(1));
        // next_expected must stay at 0 — we haven't received seq 0.
        assert_eq!(mode.next_expected(), 0);
        assert_eq!(
            mode.last_received_contiguous(),
            None,
            "no contiguous prefix yet"
        );

        // A NACK must be generated reporting seq 0 as missing.
        let nack = mode.build_nack().expect("prefix gap must produce a NACK");
        assert_eq!(nack.next_expected, 0, "next_expected in NACK is 0");
        let missing: Vec<u64> = nack.missing_sequences().collect();
        assert!(
            missing.contains(&0),
            "NACK must report seq 0 as missing (was the lost first packet)"
        );

        // Retransmit of seq 0 must be accepted and advance the stream.
        assert!(
            mode.on_receive(0),
            "retransmit of seq 0 must be accepted after it was NACK'd"
        );
        // Now we have seq 0 and 1 contiguously; next_expected advances.
        assert_eq!(mode.next_expected(), 2);
        assert_eq!(mode.ack_seq(), 1);

        // No more gaps.
        assert!(
            mode.build_nack().is_none(),
            "no gaps after the retransmit filled the prefix"
        );
    }

    #[test]
    fn test_regression_first_received_large_seq_bounded_by_window() {
        // When the first received packet has a large seq (e.g. the
        // first 10 packets were all lost), the receiver can still
        // NACK up to the 64-bit bitmap window's worth of gaps. The
        // important property is that seq 0 is reported missing and
        // can be accepted on retransmit — not that *every* gap before
        // the first received seq fits in the bitmap.
        let mut mode = ReliableStream::new();

        // First received packet is seq 10 (0..9 all lost).
        assert!(mode.on_receive(10));
        assert_eq!(mode.next_expected(), 0);

        let nack = mode.build_nack().expect("prefix gap must produce a NACK");
        let missing: Vec<u64> = nack.missing_sequences().collect();
        // seq 0 is always reported as missing when any prefix gap exists.
        assert!(missing.contains(&0), "NACK must report seq 0 missing");
        // seq 1..9 also missing (within the 64-bit bitmap window).
        for expected in 1..=9 {
            assert!(
                missing.contains(&expected),
                "NACK must report seq {expected} missing"
            );
        }

        // Sender retransmits seq 0..9 in order.
        for seq in 0..10u64 {
            assert!(mode.on_receive(seq), "retransmit of seq {seq} accepted");
        }
        assert_eq!(mode.next_expected(), 11);
    }

    #[test]
    fn test_regression_first_received_duplicate_rejected() {
        // When seq 1 arrives first and is accepted (with seq 0 still
        // pending NACK), a subsequent duplicate of seq 1 must be
        // rejected — not double-counted in the bitmap.
        let mut mode = ReliableStream::new();

        assert!(mode.on_receive(1), "first seq 1 accepted");
        assert!(
            !mode.on_receive(1),
            "duplicate of seq 1 must be rejected for exactly-once delivery"
        );
        // State unchanged.
        assert_eq!(mode.next_expected(), 0);
    }

    /// Regression: the retransmit path now stashes pre-encryption
    /// rebuild inputs (`RetransmitDescriptor`), not encrypted bytes.
    /// Previously, `on_send` recorded the fully-encrypted packet
    /// `Bytes` and `on_nack` / `get_timed_out` returned those exact
    /// bytes. Replaying them produced the original wire counter on
    /// the wire, which the receiver's `update_rx_counter` rejects
    /// as a replay — making NACK-driven recovery dead-on-arrival.
    ///
    /// We pin the new shape: descriptors carry stream_id, seq,
    /// events, and flags; multiple retransmits of the same packet
    /// must yield the same descriptor (so the caller's
    /// re-`builder.build` produces a fresh-counter packet each
    /// time).
    #[test]
    fn retransmit_descriptors_carry_pre_encryption_inputs() {
        let mut mode = ReliableStream::with_settings(Duration::from_millis(20), 32, 5);

        // Send three packets with realistic descriptors (stream_id,
        // events list, flags).
        let events_a = vec![Bytes::from_static(b"event-A-payload")];
        let events_b = vec![Bytes::from_static(b"event-B-payload")];
        let events_c = vec![Bytes::from_static(b"event-C-payload")];
        mode.on_send(Arc::new(RetransmitDescriptor {
            seq: 0,
            stream_id: 7,
            events: events_a.clone(),
            flags: PacketFlags::RELIABLE,
            fragment: None,
            header: None,
        }));
        mode.on_send(Arc::new(RetransmitDescriptor {
            seq: 1,
            stream_id: 7,
            events: events_b.clone(),
            flags: PacketFlags::RELIABLE,
            fragment: None,
            header: None,
        }));
        mode.on_send(Arc::new(RetransmitDescriptor {
            seq: 2,
            stream_id: 7,
            events: events_c.clone(),
            flags: PacketFlags::RELIABLE,
            fragment: None,
            header: None,
        }));

        // NACK seq=1.
        let nack = NackPayload {
            next_expected: 1,
            missing_bitmap: 0,
        };
        let retransmits = mode.on_nack(&nack);
        assert_eq!(retransmits.len(), 1);
        let r = &retransmits[0];
        assert_eq!(r.seq, 1);
        assert_eq!(r.stream_id, 7);
        assert_eq!(r.events, events_b);
        assert_eq!(r.flags, PacketFlags::RELIABLE);

        // A duplicate NACK for the same head gap is deduped (T-1) — the
        // first retransmit is in flight, so re-NACKing must not re-emit.
        let dup = NackPayload {
            next_expected: 1,
            missing_bitmap: 0,
        };
        assert!(
            mode.on_nack(&dup).is_empty(),
            "duplicate NACK for the same gap is deduped"
        );

        // A NACK for a genuinely newer gap (seq 2) does re-emit, carrying
        // its own pre-encryption descriptor. Each retransmit lets the
        // caller produce a fresh-counter packet — the descriptor inputs
        // (stream_id/events/flags) are what fix the replay-window
        // rejection; cipher-counter freshness is the rebuild caller's job.
        let nack2 = NackPayload {
            next_expected: 2,
            missing_bitmap: 0,
        };
        let retransmits2 = mode.on_nack(&nack2);
        assert_eq!(retransmits2.len(), 1);
        let r2 = &retransmits2[0];
        assert_eq!(r2.seq, 2);
        assert_eq!(r2.events, events_c);
        assert_eq!(r2.flags, PacketFlags::RELIABLE);
        assert_eq!(r2.stream_id, 7);
    }

    /// Pin crypto-session perf #133: `on_nack` and `get_timed_out`
    /// must emit `Arc::clone`s of the descriptor already held in
    /// the retransmit window, not deep copies. Compare backing
    /// pointers via `Arc::as_ptr` — a regression that swaps back to
    /// `descriptor.clone()` on the inner `RetransmitDescriptor`
    /// would silently re-introduce the per-retransmit
    /// `Vec<Bytes>` allocation + N `Bytes` refcount bumps.
    #[test]
    fn retransmits_share_descriptor_via_arc_refcount_not_deep_clone() {
        let mut mode = ReliableStream::with_settings(Duration::from_millis(20), 32, 5);

        let original = Arc::new(RetransmitDescriptor {
            seq: 0,
            stream_id: 7,
            events: vec![Bytes::from_static(b"event-A")],
            flags: PacketFlags::RELIABLE,
            fragment: None,
            header: None,
        });
        let original_ptr = Arc::as_ptr(&original);
        mode.on_send(Arc::clone(&original));

        // NACK path: emitted Arc points at the same allocation as
        // the original we pushed (refcount bump, not a clone).
        let nack = NackPayload {
            next_expected: 0,
            missing_bitmap: 1,
        };
        let from_nack = mode.on_nack(&nack);
        assert_eq!(from_nack.len(), 1, "nack should produce one retransmit");
        assert_eq!(
            Arc::as_ptr(&from_nack[0]),
            original_ptr,
            "on_nack must clone the Arc, not deep-clone the descriptor"
        );

        // Timeout path: re-arm the timer, sleep, drain. Same
        // pointer-identity assertion as the NACK path. The NACK above
        // already spent one attempt, so the wait is that attempt's
        // backed-off timeout, not the bare RTO.
        std::thread::sleep(ReliableStream::retransmit_timeout(Duration::from_millis(20), 1) * 2);
        let from_timeout = mode.get_timed_out();
        assert!(
            !from_timeout.is_empty(),
            "expected at least one timed-out retransmit"
        );
        assert_eq!(
            Arc::as_ptr(&from_timeout[0]),
            original_ptr,
            "get_timed_out must clone the Arc, not deep-clone the descriptor"
        );
    }

    // ── STREAM_ACK_BATCHING Phase 2 (R-2/R-3): range index, budgeted
    //    horizon, SACK-driven pruning ────────────────────────────────

    /// R-2 head-collapse — the correctness-critical path that ends a
    /// loss episode: filling the head gap must advance `next_expected`
    /// THROUGH the range that just became contiguous, not by one.
    #[test]
    fn head_collapse_advances_through_absorbed_range() {
        let mut s = ReliableStream::new();
        for i in 0..10u64 {
            assert!(s.on_receive(i));
        }
        for i in 11..21u64 {
            assert!(s.on_receive(i), "seq {i} within horizon must be accepted");
        }
        assert_eq!(s.ack_seq(), 9, "head gap at 10 pins the cumulative ack");
        assert_eq!(s.reorder_ranges(), 1, "11..21 merged into one range");
        assert!(s.build_nack().is_some());

        assert!(s.on_receive(10), "head fill");
        assert_eq!(
            s.next_expected(),
            21,
            "next_expected must collapse through the absorbed range"
        );
        assert_eq!(s.reorder_ranges(), 0);
        assert!(s.build_nack().is_none(), "no gaps left");
    }

    /// R-2: the horizon covers the largest window that a default stream grows
    /// to, and scales with a larger one.
    #[test]
    fn reorder_horizon_covers_a_grown_window_and_scales_beyond() {
        for (max_pending, horizon) in [(32, 2048), (5000, 5000)] {
            let mut s = ReliableStream::with_settings(Duration::from_millis(50), max_pending, 3);
            assert_eq!(s.reorder_horizon(), horizon);
            assert!(s.on_receive(0)); // next_expected = 1
            assert!(s.on_receive(1 + horizon));
            assert!(!s.on_receive(2 + horizon));
            assert_eq!(s.out_of_order_dropped_horizon(), 1);
        }
    }

    /// R-2 capacity bound: a 33rd disjoint hole is rejected (counted),
    /// but an arrival that MERGES into existing ranges is always
    /// accepted — capacity gates fresh ranges, not progress.
    #[test]
    fn range_capacity_rejects_fresh_range_but_accepts_merges() {
        let mut s = ReliableStream::with_settings(Duration::from_millis(50), 16_384, 3);
        assert!(s.on_receive(0)); // next_expected = 1
        for i in 0..ReliableStream::MAX_REORDER_RANGES as u64 {
            assert!(s.on_receive(2 + i * 2), "disjoint seq {}", 2 + i * 2);
        }
        assert_eq!(s.reorder_ranges(), ReliableStream::MAX_REORDER_RANGES);

        let next_disjoint = 2 + ReliableStream::MAX_REORDER_RANGES as u64 * 2;
        assert!(!s.on_receive(next_disjoint), "fresh range at capacity");
        assert_eq!(s.out_of_order_dropped_capacity(), 1);

        // seq 3 bridges (2,3) and (4,5) into (2,5): accepted, and the
        // index SHRINKS.
        assert!(s.on_receive(3));
        assert_eq!(s.reorder_ranges(), ReliableStream::MAX_REORDER_RANGES - 1);
    }

    /// R-2: the legacy NACK bitmap derived from the range index is
    /// identical to the pre-R-2 bitmap for expressible states, and
    /// widens to all-ones when received runs live beyond the 64-seq
    /// window (everything in the window is genuinely missing).
    #[test]
    fn legacy_nack_bitmap_derives_from_ranges() {
        // Mirror of `test_reliable_stream_gap` shape: received {0, 1,
        // 3, 5} → next_expected 2, received view {3, 5} = bits 1 and 3
        // off base 3 → missing = seq 4 (bit 1).
        let mut m = ReliableStream::new();
        for seq in [0u64, 1, 3, 5] {
            assert!(m.on_receive(seq));
        }
        let nack = m.build_nack().unwrap();
        assert_eq!(nack.next_expected, 2);
        let missing: Vec<u64> = nack.missing_sequences().collect();
        assert_eq!(missing, vec![2, 4]);

        // Far-future run only: whole 64-seq window is missing.
        let mut far = ReliableStream::with_settings(Duration::from_millis(50), 1000, 3);
        assert!(far.on_receive(0));
        assert!(far.on_receive(200));
        let nack = far.build_nack().unwrap();
        assert_eq!(nack.next_expected, 1);
        assert_eq!(nack.missing_bitmap, u64::MAX);
    }

    /// R-3 — the killer demo at unit level: one lost head packet
    /// under a large in-flight, SACKed via one range, leaves O(lost)
    /// in the retransmit window; the RTO backstop resends 1 packet,
    /// not 1000 (pre-R-3 it resent everything).
    #[test]
    fn on_ack_ranges_suppresses_rto_flood_after_head_loss() {
        let rto = Duration::from_millis(5);
        let mut s = ReliableStream::with_settings(rto, 16_384, 3);
        for seq in 0..1000u64 {
            s.on_send(descriptor(seq, Bytes::from_static(b"x")));
        }
        // Receiver has 1..1000, missing only 0.
        s.on_ack_ranges(0, &[(1, 1000)], SENT);
        assert_eq!(
            s.window.packets().len(),
            1,
            "only the genuinely missing head stays tracked"
        );
        // The acknowledgement was a sample of the round trip, so the RTO is
        // no longer the one above.
        std::thread::sleep(s.rto * 2);
        let resent = s.get_timed_out();
        assert_eq!(resent.len(), 1, "RTO resends O(lost), not O(window)");
        assert_eq!(resent[0].seq, 0);
        assert!(!s.take_failed(), "retries remain — no spurious give-up");
    }

    /// R-3 (review SACKSCAN): a repeated-identical SACK is idempotent —
    /// the second application removes nothing, does not grow the window
    /// again, and refreshes `last_sacked` in place (no per-message
    /// reallocation of a fresh view). The window already holds only
    /// the genuinely-missing head after the first SACK.
    #[test]
    fn on_ack_ranges_repeated_identical_is_idempotent() {
        let mut s = ReliableStream::with_settings(Duration::from_millis(50), 16_384, 3);
        for seq in 0..1000u64 {
            s.on_send(descriptor(seq, Bytes::from_static(b"x")));
        }
        s.on_ack_ranges(0, &[(1, 1000)], SENT);
        let pending_after_first = s.window.packets().len();
        let window_after_first = s.share.path().window();
        assert_eq!(pending_after_first, 1, "only the missing head remains");
        assert_eq!(s.window.sacked(), vec![(1, 1000)]);

        // Same SACK again: no change to either window.
        s.on_ack_ranges(0, &[(1, 1000)], SENT);
        assert_eq!(
            s.window.packets().len(),
            pending_after_first,
            "repeated identical SACK removes nothing new"
        );
        assert_eq!(
            s.share.path().window(),
            window_after_first,
            "repeated identical SACK must not grow the congestion window again"
        );
        assert_eq!(
            s.window.sacked(),
            vec![(1, 1000)],
            "last_sacked stays correct"
        );
    }

    /// Review NACKMAX: a >64-deep out-of-order arrival is accepted under
    /// the lifted horizon (pre-R-2 it was dropped at offset > 64), and
    /// the derived legacy NACK widens its `missing_bitmap` to all-ones.
    /// That wide NACK may drive a one-shot fast retransmit, but repeated
    /// re-delivery of the SAME head-gap NACK is deduped by the recover
    /// point, so retries stay bounded and the stream is never spuriously
    /// given up — no `take_failed` / StreamReset / fatal path.
    #[test]
    fn deep_reorder_does_not_reset_stream() {
        // Receiver side: accept a far out-of-order seq, then derive the
        // widened legacy NACK it would emit to the sender.
        let mut rx = ReliableStream::with_settings(Duration::from_millis(50), 16_384, 3);
        assert!(rx.on_receive(0)); // next_expected = 1
        assert!(rx.on_receive(1 + 200), "offset 200 accepted (» legacy 64)");
        let nack = rx.build_nack().expect("a gap must produce a NACK");
        assert_eq!(nack.next_expected, 1);
        assert_eq!(
            nack.missing_bitmap,
            u64::MAX,
            "a run beyond the 64-seq window ⇒ whole window flagged missing"
        );

        // Sender side: the wide NACK drives ONE fast retransmit; every
        // repeat for the unchanged head gap is deduped.
        let mut tx = ReliableStream::with_settings(Duration::from_millis(50), 16_384, 3);
        for seq in 0..300u64 {
            tx.on_send(descriptor(seq, Bytes::from_static(b"x")));
        }
        assert!(
            !tx.on_nack(&nack).is_empty(),
            "first wide NACK drives a fast retransmit"
        );
        for _ in 0..5 {
            assert!(
                tx.on_nack(&nack).is_empty(),
                "duplicate head-gap NACK is deduped by the recover point"
            );
        }
        assert!(
            !tx.take_failed(),
            "repeated wide NACKs must not exhaust retries / reset the stream"
        );
        assert!(tx.has_pending(), "stream is still live, just recovering");
    }

    /// R-3 / Karn: a SACKed packet that was retransmitted must not
    /// contribute an RTT sample.
    #[test]
    fn on_ack_ranges_skips_rtt_sample_for_retransmitted_karn() {
        let mut s = ReliableStream::with_settings(Duration::from_millis(10), 32, 3);
        s.on_send(descriptor(0, Bytes::from_static(b"x")));
        s.on_send(descriptor(1, Bytes::from_static(b"x")));
        std::thread::sleep(Duration::from_millis(15));
        assert_eq!(s.get_timed_out().len(), 2, "both retransmitted");
        s.on_ack_ranges(0, &[(1, 2)], SENT);
        assert_eq!(
            s.srtt, None,
            "Karn: no RTT sample from a retransmitted SACKed packet"
        );
    }

    /// R-3 contradiction rule: a NACK claiming a seq missing that a
    /// prior SACK acknowledged resends nothing (positive ack wins)
    /// and bumps the anomaly counter.
    #[test]
    fn nack_after_sack_counts_protocol_anomaly_and_resends_nothing() {
        let mut s = ReliableStream::new();
        for seq in 0..5u64 {
            s.on_send(descriptor(seq, Bytes::from_static(b"x")));
        }
        s.on_ack_ranges(0, &[(2, 4)], SENT); // peer HAS 2 and 3
        assert_eq!(s.protocol_anomalies(), 0);
        let nack = NackPayload {
            next_expected: 2, // …and now claims 2 is missing
            missing_bitmap: 0,
        };
        assert!(
            s.on_nack(&nack).is_empty(),
            "positive ack wins — nothing resent"
        );
        assert_eq!(s.protocol_anomalies(), 1);
    }
}
