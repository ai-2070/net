//! What a reliable stream has received, and what it says about it: the
//! cumulative acknowledgement, the ranges above it and the NACK.

use std::collections::VecDeque;

#[cfg(verus_only)]
use vstd::prelude::*;

// The contracts below, `cfg_attr(verus_only, ..)`, are for Verus alone: no
// other build sees them (`proof/README.md`).
#[cfg(verus_only)]
include!("../../proof/src/reliable_received.rs");

/// See [`ReliableStream::MAX_REORDER_RANGES`](super::ReliableStream::MAX_REORDER_RANGES).
#[cfg_attr(verus_only, verus_verify)]
pub(super) const MAX_RANGES: usize = 32;

/// See [`ReliableStream::SEQUENCE_END`](super::ReliableStream::SEQUENCE_END).
#[cfg_attr(verus_only, verus_verify)]
pub(super) const SEQUENCE_END: u64 = u64::MAX - 65;

/// The sequences received on one stream.
#[cfg_attr(verus_only, verus_verify)]
pub(super) struct Received {
    /// The next sequence number we haven't yet received. All sequences
    /// `< next_expected` have been received contiguously. Starts at 0,
    /// expecting seq 0 as the first packet of the stream.
    next_expected: u64,
    /// Received-range index for out-of-order arrivals above
    /// `next_expected` (R-2): half-open `[start, end)` runs, ASCENDING
    /// by start, fully merged (non-overlapping, non-adjacent; every
    /// start > `next_expected`). Replaces the v1 64-bit SACK bitmap,
    /// whose fixed horizon turned one lost head packet into a
    /// 64-packet in-flight ceiling. This is an INDEX, not a payload
    /// buffer — per H-8, payloads are pushed to consumers in arrival
    /// order and reassembled by seq — so memory is O([`MAX_RANGES`]).
    ranges: VecDeque<(u64, u64)>,
    /// Out-of-order arrivals accepted into the range index (R-2).
    accepted: u64,
    /// Set when an arrival opened a hole nobody has reported yet
    /// (`insert`), and taken by
    /// [`ReliabilityMode::take_gap_opened`](super::ReliabilityMode::take_gap_opened).
    /// One report per hole: eight arrivals behind one loss produce one
    /// NACK, not eight.
    gap_opened: bool,
    /// Arrivals rejected past the reorder horizon (R-2).
    dropped_horizon: u64,
    /// Arrivals rejected because the range index was at [`MAX_RANGES`]
    /// capacity (R-2).
    dropped_capacity: u64,
}

#[cfg_attr(verus_only, verus_verify)]
impl Received {
    #[cfg_attr(verus_only, verus_spec(r => ensures r.wf(), r.counted() == 0, r.head() == 0, r.runs().len() == 0, forall|n: u64| !#[trigger] r.has(n)))]
    pub(super) fn new() -> Self {
        #[cfg(verus_only)]
        proof! { none_up_to(Seq::empty(), u64::MAX); }
        Self {
            next_expected: 0,
            ranges: VecDeque::new(),
            accepted: 0,
            gap_opened: false,
            dropped_horizon: 0,
            dropped_capacity: 0,
        }
    }

    #[inline]
    #[cfg_attr(verus_only, verus_spec(n => ensures n == self.head()))]
    pub(super) fn next_expected(&self) -> u64 {
        self.next_expected
    }

    #[inline]
    #[cfg_attr(verus_only, verifier::external)]
    pub(super) fn ranges(&self) -> &VecDeque<(u64, u64)> {
        &self.ranges
    }

    #[inline]
    #[cfg_attr(verus_only, verifier::external)]
    pub(super) fn accepted(&self) -> u64 {
        self.accepted
    }

    #[inline]
    #[cfg_attr(verus_only, verifier::external)]
    pub(super) fn dropped_horizon(&self) -> u64 {
        self.dropped_horizon
    }

    #[inline]
    #[cfg_attr(verus_only, verifier::external)]
    pub(super) fn dropped_capacity(&self) -> u64 {
        self.dropped_capacity
    }

    /// See [`ReliabilityMode::take_gap_opened`](super::ReliabilityMode::take_gap_opened).
    #[inline]
    #[cfg_attr(verus_only, verifier::external)]
    pub(super) fn take_gap_opened(&mut self) -> bool {
        std::mem::take(&mut self.gap_opened)
    }

    /// The same, for the half of the stream that follows this one.
    #[cfg_attr(verus_only, verifier::external)]
    pub(super) fn copy(&self) -> Self {
        Self {
            ranges: self.ranges.clone(),
            ..*self
        }
    }

    /// Check if there are gaps in received sequences.
    ///
    /// A gap exists whenever at least one future sequence has been
    /// received out of order — meaning `next_expected` itself is still
    /// pending (the implicit gap) plus any interior holes between the
    /// received ranges.
    #[inline]
    #[cfg_attr(verus_only, verus_spec(yes => ensures yes == (self.runs().len() > 0)))]
    pub(super) fn has_gaps(&self) -> bool {
        !self.ranges.is_empty()
    }

    /// Take in an arrival. `false` if it is a repeat, or if it is more than
    /// `horizon` ahead or would need one range too many: the last two are for
    /// the sender to send again. No number from [`SEQUENCE_END`] on is taken
    /// in, however often it is sent.
    #[inline]
    #[cfg_attr(verus_only, verus_spec(yes =>
        requires old(self).wf(), old(self).counted() < u64::MAX,
        ensures final(self).wf(), final(self).counted() <= old(self).counted() + 1,
            forall|n: u64| #[trigger] final(self).has(n) <==> old(self).has(n) || (yes && n == seq),
            yes <==> seq < top() && !old(self).has(seq) && old(self).has_room(seq, horizon),
            !yes ==> final(self).head() == old(self).head() && final(self).runs() == old(self).runs(),
    ))]
    pub(super) fn on_receive(&mut self, seq: u64, horizon: u64) -> bool {
        // Anything below next_expected has already been received
        // contiguously, or was conceded below the boundary; reject
        // as a duplicate either way.
        if seq < self.next_expected {
            return false;
        }
        if seq >= SEQUENCE_END {
            self.dropped_horizon += 1;
            return false;
        }
        if seq == self.next_expected {
            #[cfg(verus_only)]
            proof! { none_up_to(self.ranges@, seq); }
            // Head advance + collapse (R-2): absorb the range that
            // just became contiguous, if any. Ranges are merged and
            // non-adjacent, so at most ONE range can start at the new
            // head — absorbing it cannot expose another contiguous
            // range behind it. This is the correctness-critical path
            // that ends a loss episode: e.g. `next_expected = 10`,
            // ranges `[(11, 21)]`, receive 10 ⇒ `next_expected = 21`,
            // ranges empty.
            self.next_expected += 1;
            if let Some(&(start, end)) = self.ranges.front() {
                if start == self.next_expected {
                    #[cfg(verus_only)]
                    proof! { without_first(self.ranges@); }
                    self.next_expected = end;
                    self.ranges.pop_front();
                }
            }
            return true;
        }
        // seq > next_expected: out-of-order future sequence.
        //
        // If the first packet of a stream arrives with seq > 0, this
        // branch records it without advancing next_expected, so
        // sequences `[0, seq)` remain flagged as missing — the
        // receiver requests them via NACK instead of silently
        // skipping them.
        //
        // Budgeted acceptance horizon (R-2): replaces the fixed
        // 64-seq bitmap cap that turned one lost head packet into a
        // 64-packet in-flight ceiling — everything further ahead was
        // dropped on arrival and had to be resent even though it had
        // already crossed the wire.
        let offset = seq - self.next_expected;
        if offset > horizon {
            self.dropped_horizon += 1;
            return false;
        }
        self.insert(seq)
    }

    /// The index of the first range that starts after `seq`.
    #[inline]
    #[cfg_attr(verus_only, verus_spec(at =>
        requires sorted(self.ranges@)
        ensures at <= self.ranges@.len(),
            forall|i: int| 0 <= i < at ==> (#[trigger] self.ranges@[i]).0 <= seq,
            forall|i: int| at <= i < self.ranges@.len() ==> (#[trigger] self.ranges@[i]).0 > seq,
    ))]
    fn first_after(&self, seq: u64) -> usize {
        let mut low = 0;
        let mut high = self.ranges.len();
        #[cfg_attr(verus_only, verus_spec(
            invariant sorted(self.ranges@), low <= high <= self.ranges@.len(),
                forall|i: int| 0 <= i < low ==> (#[trigger] self.ranges@[i]).0 <= seq,
                forall|i: int| high <= i < self.ranges@.len() ==> (#[trigger] self.ranges@[i]).0 > seq,
            decreases high - low
        ))]
        while low < high {
            let middle = low + (high - low) / 2;
            if self.ranges[middle].0 <= seq {
                low = middle + 1;
            } else {
                high = middle;
            }
        }
        low
    }

    /// Insert an out-of-order received `seq` into the range index,
    /// merging with adjacent neighbors (R-2). Returns `false` for
    /// duplicates and for inserts rejected at capacity.
    #[cfg_attr(verus_only, verus_spec(yes =>
        requires old(self).wf(), old(self).next_expected < seq < top(), old(self).counted() < u64::MAX,
        ensures final(self).wf(), final(self).counted() <= old(self).counted() + 1,
            final(self).next_expected == old(self).next_expected,
            forall|n: u64| #[trigger] final(self).has(n) <==> old(self).has(n) || (yes && n == seq),
            yes <==> !old(self).has(seq) && (old(self).ranges@.len() < MAX_RANGES || next_to(old(self).ranges@, seq)),
            !yes ==> final(self).ranges@ == old(self).ranges@,
    ))]
    fn insert(&mut self, seq: u64) -> bool {
        // Index of the first range with start > seq.
        let idx = self.first_after(seq);
        #[cfg(verus_only)]
        proof! { found(self.ranges@, idx as int, seq); }
        // Left neighbor (start <= seq): duplicate or extend-right.
        if idx > 0 {
            let (_, left_end) = self.ranges[idx - 1];
            if seq < left_end {
                return false; // duplicate inside the left range
            }
            if seq == left_end {
                // Extends the left range by one; may bridge to the
                // right neighbor.
                self.ranges[idx - 1].1 = left_end + 1;
                if idx < self.ranges.len() && self.ranges[idx].0 == left_end + 1 {
                    let (_, right_end) = self.ranges[idx];
                    self.ranges[idx - 1].1 = right_end;
                    self.ranges.remove(idx);
                }
                self.accepted += 1;
                #[cfg(verus_only)]
                proof! {
                    if self.ranges@.len() < old(self).ranges@.len() { bridged(old(self).ranges@, self.ranges@, idx - 1, seq); }
                    else { grown(old(self).ranges@, self.ranges@, idx - 1, seq); }
                }
                return true;
            }
        }
        // Right neighbor (start > seq): extend-left.
        if idx < self.ranges.len() && self.ranges[idx].0 == seq + 1 {
            self.ranges[idx].0 = seq;
            self.accepted += 1;
            #[cfg(verus_only)]
            proof! { grown(old(self).ranges@, self.ranges@, idx as int, seq); }
            return true;
        }
        // Fresh disjoint range — which means this arrival did not
        // touch anything already indexed, so the sequences between
        // it and whatever precedes it are a hole nobody has reported
        // yet. THE gap-opening event, and the one the receiver owes
        // its sender a NACK for immediately: the cumulative ack it
        // sends alongside says "I have through N" and cannot say
        // which sequence above N is missing, so without this the
        // sender learns nothing actionable until the next NACK tick.
        if self.ranges.len() >= MAX_RANGES {
            self.dropped_capacity += 1;
            return false;
        }
        self.ranges.insert(idx, (seq, seq + 1));
        self.accepted += 1;
        self.gap_opened = true;
        #[cfg(verus_only)]
        proof! { added(old(self).ranges@, self.ranges@, idx as int, seq); }
        true
    }

    /// Get bitmap of missing sequences after `next_expected` for the
    /// (unchanged) legacy NACK wire form.
    ///
    /// Bit `i` set means sequence `next_expected + 1 + i` is missing.
    /// Sequence `next_expected` itself is always implicitly missing
    /// whenever `has_gaps()` returns true (that's what makes the NACK
    /// meaningful) — `missing_sequences()` on the resulting NACK emits
    /// `next_expected` first, then the bits of this bitmap.
    ///
    /// Post-R-2 this view is DERIVED from the range index and is
    /// byte-identical to the pre-R-2 bitmap for every state the old
    /// 64-seq horizon could express. When received runs extend past
    /// the 64-seq window the mask widens to all ones — every
    /// unreceived seq inside the window is genuinely missing (there
    /// is provably later data).
    #[cfg_attr(verus_only, verus_spec(bits =>
        requires self.wf()
        ensures forall|i: u64| i < 64 ==> (#[trigger] has_bit(bits, i) <==> self.gap_at((self.head() + 1 + i) as u64)),
    ))]
    pub(super) fn missing_bitmap(&self) -> u64 {
        if self.ranges.is_empty() {
            #[cfg(verus_only)]
            proof! { assert forall|i: u64| i < 64 implies !#[trigger] has_bit(0, i) by { plain_bits(i); } }
            return 0;
        }
        // Rebuild the 64-bit received view: bit i = received
        // (next_expected + 1 + i). Ranges are ascending + merged.
        let base = self.next_expected + 1;
        let mut sack: u64 = 0;
        let mut beyond = false;
        #[cfg(verus_only)]
        proof! { assert forall|i: u64| i < 64 implies !#[trigger] has_bit(sack, i) by { plain_bits(i); } none_up_to(self.ranges@.take(0), u64::MAX); assert(self.ranges@.take(self.ranges@.len() as int) == self.ranges@); }
        let mut at = 0;
        #[cfg_attr(verus_only, verus_spec(
            invariant self.wf(), self.ranges@.take(self.ranges@.len() as int) == self.ranges@, at <= self.ranges@.len() && self.ranges@.len() > 0, base == self.next_expected + 1,
                forall|i: u64| i < 64 ==> (#[trigger] has_bit(sack, i) <==> within(self.ranges@.take(at as int), (base + i) as u64)),
                beyond ==> self.ranges@.last().1 > base + 64,
                !beyond && at > 0 ==> self.ranges@[at - 1].1 <= base + 64,
            ensures !beyond ==> at == self.ranges@.len(),
                forall|i: u64| i < 64 ==> (#[trigger] has_bit(sack, i) <==> within(self.ranges@, (base + i) as u64)),
            decreases self.ranges@.len() - at
        ))]
        while at < self.ranges.len() {
            let (start, end) = self.ranges[at];
            if start >= base + 64 {
                beyond = true;
                #[cfg(verus_only)]
                proof! { rest_beyond(self.ranges@, at as int, (base + 64) as u64); }
                break; // ascending — every later range is beyond too
            }
            if end > base + 64 {
                beyond = true;
            }
            // Every range starts > next_expected, i.e. >= base, so
            // the clip below cannot underflow.
            let lo = start.max(base) - base;
            let hi = end.min(base + 64) - base;
            let width = hi - lo;
            #[cfg(verus_only)]
            proof_decl! { let ghost before = sack; }
            if width >= 64 {
                sack = u64::MAX;
            } else {
                #[cfg(verus_only)]
                proof! { run_bits(lo, width, 0); }
                sack |= ((1u64 << width) - 1) << lo;
            }
            #[cfg(verus_only)]
            proof! {
                assert forall|i: u64| i < 64 implies (#[trigger] has_bit(sack, i) <==> within(self.ranges@.take(at + 1), (base + i) as u64)) by {
                    one_more(self.ranges@, at as int, (base + i) as u64);
                    assert(has_bit(before, i) <==> within(self.ranges@.take(at as int), (base + i) as u64));
                    if width >= 64 { plain_bits(i); } else { run_bits(lo, width, i); or_bits(before, (((1u64 << width) - 1) as u64) << lo, i); }
                }
            }
            at += 1;
        }
        #[cfg(verus_only)]
        proof! { shown(*self, sack, beyond); }
        if sack == 0 {
            // Every received run lives beyond the 64-seq window: the
            // whole window is missing.
            return u64::MAX;
        }
        let mask = if beyond {
            u64::MAX
        } else {
            let highest_bit = 63 - sack.leading_zeros();
            if highest_bit >= 63 {
                u64::MAX
            } else {
                (1u64 << (highest_bit + 1)) - 1
            }
        };
        #[cfg(verus_only)]
        proof! {
            assert(beyond ==> mask == u64::MAX);
            assert(!beyond ==> mask == mask_of(sack));
            assert forall|i: u64| i < 64 implies (#[trigger] has_bit(!sack & mask, i) <==> self.gap_at((self.head() + 1 + i) as u64)) by {}
        }
        (!sack) & mask
    }

    /// The ranges, newest first, at most `max` of them: truncation under the
    /// cap drops the OLDEST ranges — the ones the next cumulative advance
    /// covers first (R-1 wire order).
    #[cfg_attr(verus_only, verus_spec(out =>
        ensures out@.len() == if max < self.runs().len() { max as int } else { self.runs().len() as int },
            forall|i: int| 0 <= i < out@.len() ==> #[trigger] out@[i] == self.runs()[self.runs().len() - 1 - i],
    ))]
    pub(super) fn newest_ranges(&self, max: usize) -> Vec<(u64, u64)> {
        let count = self.ranges.len().min(max);
        let mut out = Vec::with_capacity(count);
        #[cfg_attr(verus_only, verus_spec(
            invariant count <= self.ranges@.len(), out@.len() <= count,
                forall|i: int| 0 <= i < out@.len() ==> #[trigger] out@[i] == self.ranges@[self.ranges@.len() - 1 - i],
            decreases count - out@.len()
        ))]
        while out.len() < count {
            out.push(self.ranges[self.ranges.len() - 1 - out.len()]);
        }
        out
    }

    /// Start over: everything below `next_expected` counts as received, and
    /// nothing else does. Changes nothing if that is above [`SEQUENCE_END`].
    #[cfg_attr(verus_only, verus_spec(
        requires old(self).wf()
        ensures final(self).wf(), final(self).counted() == old(self).counted(),
            forall|n: u64| #[trigger] final(self).has(n) <==> if next_expected <= top() { n < next_expected } else { old(self).has(n) },
    ))]
    pub(super) fn resume_at(&mut self, next_expected: u64) {
        if next_expected > SEQUENCE_END {
            return;
        }
        self.next_expected = next_expected;
        self.ranges.clear();
        #[cfg(verus_only)]
        proof! { none_up_to(self.ranges@, u64::MAX); }
    }

    /// See [`ReliabilityMode::concede_rx_below`](super::ReliabilityMode::concede_rx_below).
    #[cfg_attr(verus_only, verus_spec(moved =>
        requires old(self).wf()
        ensures final(self).wf(), final(self).counted() == old(self).counted(),
            forall|n: u64| #[trigger] final(self).has(n) <==> old(self).has(n) || n < boundary <= top(),
            moved <==> old(self).head() < boundary <= top(),
    ))]
    pub(super) fn concede_below(&mut self, boundary: u64) -> bool {
        if boundary <= self.next_expected || boundary > SEQUENCE_END {
            return false;
        }
        self.next_expected = boundary;
        // Everything the index still holds below the new boundary
        // is inside conceded territory; a range straddling it keeps
        // only its upper half, and one that becomes contiguous with
        // the boundary is absorbed. Ranges are ascending and merged,
        // so this walk stops at the first range that survives whole.
        #[cfg_attr(verus_only, verus_spec(
            invariant self.counted() == old(self).counted(), old(self).wf(), boundary <= self.next_expected <= top(),
                sorted(self.ranges@), self.ranges@.len() <= MAX_RANGES,
                forall|i: int| 0 <= i < self.ranges@.len() ==> (#[trigger] self.ranges@[i]).1 <= top(),
                forall|n: u64| #[trigger] self.has(n) <==> old(self).has(n) || n < boundary,
            ensures self.wf(),
            decreases self.ranges@.len()
        ))]
        while let Some(&(start, end)) = self.ranges.front() {
            #[cfg(verus_only)]
            proof! { without_first(self.ranges@); }
            #[cfg(verus_only)]
            proof_decl! { let ghost before = *self; }
            if end <= self.next_expected {
                self.ranges.pop_front();
                #[cfg(verus_only)]
                proof! { absorbed(before, *self); }
                continue;
            }
            if start <= self.next_expected {
                self.next_expected = end;
                self.ranges.pop_front();
                #[cfg(verus_only)]
                proof! { absorbed(before, *self); }
                continue;
            }
            break;
        }
        true
    }
}
