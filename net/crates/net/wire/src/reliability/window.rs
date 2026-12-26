//! The packets a reliable stream has sent and may have to send again: the
//! slots they take, and which of them an acknowledgement ends.

use std::collections::VecDeque;

#[cfg(verus_only)]
use vstd::prelude::*;

// The contracts below, `cfg_attr(verus_only, ..)`, are for Verus alone: no
// other build sees them (`proof/README.md`).
#[cfg(verus_only)]
include!("../../proof/src/reliable_window.rs");

/// A packet with a sequence number, which never changes.
#[cfg_attr(verus_only, verifier::external)]
pub(super) trait Numbered {
    fn seq(&self) -> u64;
}

/// Is told of every packet that an acknowledgement removes, oldest first.
#[cfg_attr(verus_only, verus_verify)]
pub(super) trait Acknowledge<P> {
    #[cfg_attr(verus_only, verus_spec())]
    fn acknowledge(&mut self, packet: &P);
}

#[cfg_attr(verus_only, verifier::external)]
impl<P, F: FnMut(&P)> Acknowledge<P> for F {
    #[inline]
    fn acknowledge(&mut self, packet: &P) {
        self(packet)
    }
}

/// Decides whether to keep a packet, and may put marks on it.
#[cfg_attr(verus_only, verus_verify)]
pub(super) trait Keep<P: Numbered> {
    #[cfg_attr(verus_only, verus_spec(ensures final(packet).number() == old(packet).number()))]
    fn keep(&mut self, packet: &mut P) -> bool;
}

#[cfg_attr(verus_only, verifier::external)]
impl<P: Numbered, F: FnMut(&mut P) -> bool> Keep<P> for F {
    #[inline]
    fn keep(&mut self, packet: &mut P) -> bool {
        self(packet)
    }
}

/// Whether `seq` is in one of these half-open runs.
#[inline]
#[cfg_attr(verus_only, verus_spec(yes => ensures yes == within(runs@, seq)))]
pub(super) fn in_runs(runs: &[(u64, u64)], seq: u64) -> bool {
    #[cfg(verus_only)]
    proof! { reveal(within); }
    let mut at = 0;
    #[cfg_attr(verus_only, verus_spec(
        invariant at <= runs@.len(), forall|i: int| 0 <= i < at ==> !((#[trigger] runs@[i]).0 <= seq < runs@[i].1),
        decreases runs@.len() - at
    ))]
    while at < runs.len() {
        #[cfg(verus_only)]
        proof! { reveal(within); }
        let (start, end) = runs[at];
        if seq >= start && seq < end {
            #[cfg(verus_only)]
            proof! { assert(runs@[at as int].0 <= seq < runs@[at as int].1); }
            return true;
        }
        at += 1;
    }
    false
}

/// Whether an acknowledgement speaks only of numbers below `next_seq`, the next
/// one to be handed out. One of a later number is no receipt: the peer cannot
/// have what was not sent.
#[cfg_attr(verus_only, verus_spec(yes => ensures yes == only_below(ack_seq, ranges@, next_seq)))]
pub(super) fn speaks_of_sent(ack_seq: u64, ranges: &[(u64, u64)], next_seq: u64) -> bool {
    let mut at = 0;
    #[cfg_attr(verus_only, verus_spec(
        invariant at <= ranges@.len(), forall|i: int| 0 <= i < at ==> (#[trigger] ranges@[i]).1 <= next_seq,
        decreases ranges@.len() - at
    ))]
    while at < ranges.len() {
        if ranges[at].1 > next_seq {
            return false;
        }
        at += 1;
    }
    ack_seq <= next_seq
}

/// See the [module](self).
#[cfg_attr(verus_only, verus_verify)]
pub(super) struct Window<P> {
    /// Pending unacknowledged packets (bounded), in the order of their numbers.
    pending: VecDeque<P>,
    /// Slots of `pending` promised to admitted packets that have not
    /// registered their descriptors yet. Counted wherever `pending` is
    /// counted as in flight; `pending.len() + reserved <= max_pending`
    /// for admitted traffic.
    reserved: usize,
    /// Maximum pending packets
    max_pending: usize,
    /// Highest cumulative ack this sender has APPLIED, as an
    /// exclusive frontier: `Some(f)` means the peer reported having
    /// contiguously received every sequence below `f`. `None` until
    /// the first cumulative ack arrives.
    ///
    /// An empty `pending` does not mean the window drained by
    /// acknowledgement — [`Self::retain`] deletes exhausted
    /// descriptors, so a give-up empties it too. This is the
    /// positive half of that distinction: what the receiver actually
    /// reported. Only CUMULATIVE acks move it; a SACK names
    /// non-contiguous runs and would make the frontier a lie.
    ack_frontier: Option<u64>,
    /// Newest SACK view received via
    /// [`ReliabilityMode::on_ack_ranges`](super::ReliabilityMode::on_ack_ranges),
    /// kept (≤ 16 entries, one message's worth) for the NACK-vs-SACK
    /// contradiction check — best-effort observability, last message
    /// wins (R-3).
    sacked: Vec<(u64, u64)>,
    /// Highest sequence whose descriptor was deleted because its
    /// retransmits were exhausted (H-3) — the other half of the same
    /// distinction. `None` until the layer gives up on something.
    /// Kept beside `ReliableStream::failed`, which is taken-and-cleared by
    /// the owning node and so cannot answer the question later.
    abandoned_seq: Option<u64>,
}

#[cfg_attr(verus_only, verus_verify)]
impl<P: Numbered> Window<P> {
    #[cfg_attr(verus_only, verus_spec(w => ensures w.wf(), w.is_new(max_pending)))]
    pub(super) fn new(max_pending: usize) -> Self {
        Self {
            pending: VecDeque::new(),
            reserved: 0,
            max_pending,
            ack_frontier: None,
            sacked: Vec::new(),
            abandoned_seq: None,
        }
    }

    /// The packets, oldest first.
    #[inline]
    #[cfg_attr(verus_only, verifier::external)]
    pub(super) fn packets(&self) -> &VecDeque<P> {
        &self.pending
    }

    /// The same, to put marks on, and [`Self::sacked`].
    #[inline]
    #[cfg_attr(verus_only, verifier::external)]
    pub(super) fn packets_mut(
        &mut self,
    ) -> (std::collections::vec_deque::IterMut<'_, P>, &[(u64, u64)]) {
        (self.pending.iter_mut(), &self.sacked)
    }

    /// What the newest acknowledgement with ranges reported received.
    #[inline]
    #[cfg_attr(verus_only, verifier::external)]
    pub(super) fn sacked(&self) -> &[(u64, u64)] {
        &self.sacked
    }

    #[inline]
    #[cfg_attr(verus_only, verifier::external)]
    pub(super) fn max_pending(&self) -> usize {
        self.max_pending
    }

    #[inline]
    #[cfg_attr(verus_only, verifier::external)]
    pub(super) fn reserved(&self) -> usize {
        self.reserved
    }

    #[inline]
    #[cfg_attr(verus_only, verifier::external)]
    pub(super) fn ack_frontier(&self) -> Option<u64> {
        self.ack_frontier
    }

    #[inline]
    #[cfg_attr(verus_only, verus_spec(r => ensures r == self.given_up()))]
    pub(super) fn abandoned_seq(&self) -> Option<u64> {
        self.abandoned_seq
    }

    /// Packets this stream owns a retransmit slot for: registered and
    /// unacknowledged, plus admitted and not registered yet.
    #[inline]
    #[cfg_attr(verus_only, verus_spec(n => requires self.taken() <= usize::MAX ensures n == self.taken()))]
    pub(super) fn in_flight(&self) -> usize {
        self.pending.len() + self.reserved
    }

    #[inline]
    #[cfg_attr(verus_only, verus_spec(n =>
        requires self.taken() <= usize::MAX
        ensures n == if self.taken() < self.limit() { self.limit() - self.taken() } else { 0 }
    ))]
    pub(super) fn headroom(&self) -> usize {
        self.max_pending.saturating_sub(self.in_flight())
    }

    #[cfg_attr(verus_only, verus_spec(ensures final(self).only_limit(*old(self)), final(self).limit() == if max_pending > old(self).limit() { max_pending as int } else { old(self).limit() }))]
    pub(super) fn grow(&mut self, max_pending: usize) {
        self.max_pending = self.max_pending.max(max_pending);
    }

    /// Reserve `positions` slots, if as many are free.
    #[cfg_attr(verus_only, verus_spec(yes =>
        requires old(self).taken() + positions <= usize::MAX
        ensures yes <==> old(self).taken() + positions <= old(self).limit(),
            final(self).only_reserved(*old(self), old(self).promised() + if yes { positions as int } else { 0 }),
    ))]
    pub(super) fn try_reserve(&mut self, positions: usize) -> bool {
        if self.in_flight() + positions > self.max_pending {
            return false;
        }
        self.reserved += positions;
        true
    }

    /// Give back `positions` reserved slots.
    #[cfg_attr(verus_only, verus_spec(
        ensures final(self).only_reserved(*old(self), if positions < old(self).promised() { old(self).promised() - positions } else { 0 })
    ))]
    pub(super) fn release(&mut self, positions: usize) {
        self.reserved = self.reserved.saturating_sub(positions);
    }

    /// Whether `seq` was already reported received — cumulatively, or by
    /// the newest SACK.
    #[cfg_attr(verus_only, verus_spec(yes => ensures yes == self.reported(seq)))]
    pub(super) fn already_acknowledged(&self, seq: u64) -> bool {
        match self.ack_frontier {
            Some(frontier) if seq < frontier => true,
            _ => in_runs(&self.sacked, seq),
        }
    }

    /// Before a packet without a reserved slot: if every slot is taken, take
    /// that of the oldest packet.
    #[cfg_attr(verus_only, verus_spec(oldest =>
        requires old(self).wf(), old(self).taken() <= usize::MAX
        ensures final(self).wf(), match oldest {
            Some(p) => old(self).taken() >= old(self).limit() && old(self).packets_view().len() > 0
                && p == old(self).packets_view()[0]
                && final(self).only_packets(*old(self)) && final(self).packets_view() == old(self).packets_view()[1..],
            None => final(self).only_packets(*old(self)) && final(self).packets_view() == old(self).packets_view() && (old(self).taken() < old(self).limit() || old(self).packets_view().len() == 0),
        }
    ))]
    pub(super) fn make_room(&mut self) -> Option<P> {
        if self.in_flight() >= self.max_pending {
            self.pending.pop_front()
        } else {
            None
        }
    }

    /// The index of the first packet whose number is not below `seq`.
    #[cfg_attr(verus_only, verus_spec(at =>
        requires self.wf()
        ensures at <= self.packets_view().len(),
            forall|i: int| 0 <= i < at ==> (#[trigger] self.packets_view()[i]).number() < seq,
            forall|i: int| at <= i < self.packets_view().len() ==> (#[trigger] self.packets_view()[i]).number() >= seq,
    ))]
    pub(super) fn first_from(&self, seq: u64) -> usize {
        let mut low = 0;
        let mut high = self.pending.len();
        // Most often asked for: what an acknowledgement repeats is above the
        // few packets left.
        if high > 0 && self.pending[high - 1].seq() < seq {
            return high;
        }
        #[cfg_attr(verus_only, verus_spec(
            invariant self.wf(), low <= high <= self.pending@.len(),
                forall|i: int| 0 <= i < low ==> (#[trigger] self.pending@[i]).number() < seq,
                forall|i: int| high <= i < self.pending@.len() ==> (#[trigger] self.pending@[i]).number() >= seq,
            decreases high - low
        ))]
        while low < high {
            let middle = low + (high - low) / 2;
            if self.pending[middle].seq() < seq {
                low = middle + 1;
            } else {
                high = middle;
            }
        }
        low
    }

    /// Keep a packet that was just sent. Two senders can register theirs in
    /// another order than that of the numbers they were given (the caller
    /// awaits the transport in between), so it does not always go last.
    #[cfg_attr(verus_only, verus_spec(
        requires old(self).wf()
        ensures final(self).wf(), final(self).only_packets(*old(self)),
            exists|at: int| 0 <= at <= old(self).packets_view().len() && final(self).packets_view() == #[trigger] old(self).packets_view().insert(at, packet),
    ))]
    pub(super) fn push(&mut self, packet: P) {
        let len = self.pending.len();
        if len > 0 && self.pending[len - 1].seq() > packet.seq() {
            let at = self.first_from(packet.seq());
            #[cfg(verus_only)]
            proof! { put_in(self.pending@, at as int, packet); }
            self.pending.insert(at, packet);
            #[cfg(verus_only)]
            proof! { assert(self.packets_view() == old(self).packets_view().insert(at as int, packet)); }
        } else {
            #[cfg(verus_only)]
            proof! { put_last(self.pending@, packet); }
            self.pending.push_back(packet);
            #[cfg(verus_only)]
            proof! { assert(self.packets_view() == old(self).packets_view().insert(len as int, packet)); }
        }
    }

    /// The receiver has everything below `ack_seq`: remove it.
    #[cfg_attr(verus_only, verus_spec(
        requires old(self).wf()
        ensures final(self).wf(), final(self).only_acknowledged(*old(self), ack_seq),
            forall|i: int| 0 <= i < final(self).packets_view().len() ==> (#[trigger] final(self).packets_view()[i]).number() >= ack_seq,
    ))]
    pub(super) fn acknowledge_below<A: Acknowledge<P>>(&mut self, ack_seq: u64, said: &mut A) {
        // The positive receipt, recorded whether or not anything was
        // still in the window to prune: the receiver reported
        // contiguous receipt below `ack_seq`. A descriptor registered
        // AFTER its own ack was applied (mesh.rs awaits the socket
        // before registering) is the one case where the window
        // outlives the acknowledgement of its contents, and this
        // frontier is what still proves the acknowledgement happened.
        self.ack_frontier = match self.ack_frontier {
            Some(frontier) if frontier > ack_seq => Some(frontier),
            _ => Some(ack_seq),
        };
        #[cfg_attr(verus_only, verus_spec(
            invariant self.wf(), self.only_acknowledged(*old(self), ack_seq),
            ensures self.pending@.len() == 0 || self.pending@[0].number() >= ack_seq,
            decreases self.pending@.len()
        ))]
        while let Some(front) = self.pending.front() {
            #[cfg(verus_only)]
            proof! { taken_out(self.pending@, 0); }
            if front.seq() >= ack_seq {
                break;
            }
            said.acknowledge(front);
            self.pending.pop_front();
        }
    }

    /// Take `ranges` for what [`Self::sacked`] returns.
    ///
    /// Reuse the existing buffer instead of allocating a fresh Vec
    /// per SACK: on a loss episode these arrive at up to the drain
    /// cadence (~1 kHz) plus the 25 ms tick, and the capacity is
    /// bounded at MAX_ACK_RANGES, so `clear` and pushing them is
    /// steady-state allocation-free (review SACKSCAN/H7).
    #[cfg_attr(verus_only, verus_spec(ensures final(self).only_sacked(*old(self), ranges@)))]
    pub(super) fn set_sacked(&mut self, ranges: &[(u64, u64)]) {
        self.sacked.clear();
        #[cfg(verus_only)]
        proof! { assert(ranges@.take(0) =~= Seq::empty()); }
        self.sacked.reserve(ranges.len());
        let mut at = 0;
        #[cfg_attr(verus_only, verus_spec(
            invariant at <= ranges@.len(), self.only_sacked(*old(self), ranges@.take(at as int)),
            decreases ranges@.len() - at
        ))]
        while at < ranges.len() {
            self.sacked.push(ranges[at]);
            #[cfg(verus_only)]
            proof! { assert(ranges@.take(at + 1) =~= ranges@.take(at as int).push(ranges@[at as int])); }
            at += 1;
        }
        #[cfg(verus_only)]
        proof! { assert(ranges@.take(at as int) =~= ranges@); }
    }

    /// Remove the packets in the runs of [`Self::sacked`], the last run first,
    /// as the peer sends them in descending order. Each run is looked up, so
    /// one that names nothing costs next to nothing however full the window
    /// is. A peer can put hundreds of acknowledgements in a packet.
    #[cfg_attr(verus_only, verus_spec(
        requires old(self).wf()
        ensures final(self).wf(), final(self).only_packets(*old(self)), final(self).packets_view().len() <= old(self).packets_view().len(),
            forall|p: P| #[trigger] final(self).packets_view().contains(p) <==> old(self).packets_view().contains(p) && !within(old(self).ranges_view(), p.number()),
    ))]
    pub(super) fn acknowledge_sacked<A: Acknowledge<P>>(&mut self, said: &mut A) {
        let mut left = self.sacked.len();
        #[cfg(verus_only)]
        proof! { reveal(within); }
        #[cfg_attr(verus_only, verus_spec(
            invariant left <= self.sacked@.len(), self.wf(), self.only_packets(*old(self)), self.pending@.len() <= old(self).pending@.len(),
                forall|p: P| #[trigger] self.pending@.contains(p) <==> old(self).pending@.contains(p) && !within(self.sacked@.skip(left as int), p.number()),
            decreases left
        ))]
        while left > 0 {
            left -= 1;
            #[cfg(verus_only)]
            proof_decl! { let ghost before = self.pending@; }
            let (start, end) = self.sacked[left];
            let from = self.first_from(start);
            let mut to = from;
            #[cfg_attr(verus_only, verus_spec(
                invariant from <= to <= self.pending@.len(), self.wf(), self.pending@ == before,
                    forall|i: int| 0 <= i < from ==> (#[trigger] before[i]).number() < start,
                    forall|i: int| from <= i < before.len() ==> (#[trigger] before[i]).number() >= start,
                    forall|i: int| from <= i < to ==> (#[trigger] before[i]).number() < end,
                ensures to < before.len() ==> before[to as int].number() >= end,
                decreases self.pending@.len() - to
            ))]
            while to < self.pending.len() && self.pending[to].seq() < end {
                said.acknowledge(&self.pending[to]);
                to += 1;
            }
            if from < to {
                self.remove_run(from, to);
            }
            #[cfg(verus_only)]
            proof! { one_run(old(self).pending@, before, self.pending@, self.sacked@, left as int, from as int, to as int); }
        }
        #[cfg(verus_only)]
        proof! { assert(self.sacked@.skip(0) =~= self.sacked@); }
    }

    /// Remove the packets from index `from` up to `to`: `VecDeque::drain`,
    /// written out. It moves those before or those after them, whichever are
    /// fewer. Next to a lost packet at the head, or at the tail, that is next
    /// to none.
    #[cfg_attr(verus_only, verus_spec(
        requires from < to <= old(self).pending@.len(),
        ensures final(self).only_packets(*old(self)), final(self).pending@ == old(self).pending@.take(from as int) + old(self).pending@.skip(to as int),
    ))]
    fn remove_run(&mut self, from: usize, to: usize) {
        let len = self.pending.len();
        let gone = to - from;
        if from < len - to {
            let mut at = from;
            #[cfg_attr(verus_only, verus_spec(
                invariant at <= from < to <= len, gone == to - from, len == self.pending@.len(), len == old(self).pending@.len(), self.only_packets(*old(self)),
                    forall|i: int| 0 <= i < at || to <= i < len ==> #[trigger] self.pending@[i] == old(self).pending@[i],
                    forall|i: int| at + gone <= i < to ==> #[trigger] self.pending@[i] == old(self).pending@[i - gone],
                decreases at
            ))]
            while at > 0 {
                at -= 1;
                self.pending.swap(at, at + gone);
            }
            #[cfg(verus_only)]
            proof_decl! { let ghost moved = self.pending@; }
            let mut popped = 0;
            #[cfg_attr(verus_only, verus_spec(
                invariant popped <= gone <= moved.len(), self.only_packets(*old(self)), self.pending@ == moved.skip(popped as int),
                decreases gone - popped
            ))]
            while popped < gone {
                self.pending.pop_front();
                popped += 1;
                #[cfg(verus_only)]
                proof! { assert(self.pending@ =~= moved.skip(popped as int)); }
            }
        } else {
            let mut at = to;
            #[cfg_attr(verus_only, verus_spec(
                invariant from < to <= at <= len, gone == to - from, len == self.pending@.len(), len == old(self).pending@.len(), self.only_packets(*old(self)),
                    forall|i: int| 0 <= i < from || at <= i < len ==> #[trigger] self.pending@[i] == old(self).pending@[i],
                    forall|i: int| from <= i < at - gone ==> #[trigger] self.pending@[i] == old(self).pending@[i + gone],
                decreases len - at
            ))]
            while at < len {
                self.pending.swap(at - gone, at);
                at += 1;
            }
            self.pending.truncate(len - gone);
        }
        #[cfg(verus_only)]
        proof! { assert(self.pending@ =~= old(self).pending@.take(from as int) + old(self).pending@.skip(to as int)); }
    }

    /// Remove the packets that `judge` does not keep, and note the highest of
    /// them as abandoned: `VecDeque::retain_mut`, written out.
    #[cfg_attr(verus_only, verus_spec(
        requires old(self).wf()
        ensures final(self).wf(), final(self).gave_up_on_some(*old(self)),
    ))]
    pub(super) fn retain<K: Keep<P>>(&mut self, judge: &mut K) {
        let len = self.pending.len();
        let mut kept = 0;
        let mut at = 0;
        #[cfg_attr(verus_only, verus_spec(
            invariant kept <= at <= len, len == self.pending@.len(), len == old(self).pending@.len(),
                old(self).wf(), kept_in_order(old(self).pending@, self.pending@, at as int, kept as int),
                *self == (Window { pending: self.pending, abandoned_seq: self.abandoned_seq, ..*old(self) }),
                no_less(self.abandoned_seq, old(self).abandoned_seq),
                forall|i: int| at <= i < len ==> #[trigger] self.pending@[i] == old(self).pending@[i],
                forall|n: u64| #[trigger] has_number(self.pending@.take(kept as int), n) ==> has_number(old(self).pending@.take(at as int), n),
                forall|n: u64| #[trigger] has_number(old(self).pending@.take(at as int), n) ==> has_number(self.pending@.take(kept as int), n) || no_less(self.abandoned_seq, Some(n)),
            decreases len - at
        ))]
        while at < len {
            #[cfg(verus_only)]
            proof_decl! { let ghost (before, was) = (self.pending@, kept as int); }
            let packet = &mut self.pending[at];
            if judge.keep(packet) {
                if kept != at {
                    self.pending.swap(kept, at);
                }
                kept += 1;
            } else {
                let seq = packet.seq();
                self.abandoned_seq = match self.abandoned_seq {
                    Some(abandoned) if abandoned > seq => Some(abandoned),
                    _ => Some(seq),
                };
            }
            #[cfg(verus_only)]
            proof! {
                assert(self.pending@.take(was) =~= before.take(was));
                one_kept(old(self).pending@, before, self.pending@, was, at as int, kept as int);
                assert forall|i: int| 0 <= i < was implies #[trigger] self.pending@[i] == before[i] by { assert(self.pending@.take(was)[i] == before.take(was)[i]); }
                still_in_order(old(self).pending@, before, self.pending@, was, at as int, kept as int);
            }
            at += 1;
        }
        self.pending.truncate(kept);
        #[cfg(verus_only)]
        proof! { assert(old(self).pending@.take(len as int) == old(self).pending@); }
    }

    /// Forget every packet below `below`, and that one of them was given up on.
    /// What was reported received stays true.
    #[cfg_attr(verus_only, verus_spec(
        requires old(self).wf()
        ensures final(self).wf(), final(self).written_off(*old(self), below)
    ))]
    pub(super) fn forget_below(&mut self, below: u64) {
        #[cfg_attr(verus_only, verus_spec(
            invariant self.wf(), self.only_packets(*old(self)), self.pending@.len() <= old(self).pending@.len(),
                forall|p: P| #[trigger] self.pending@.contains(p) ==> old(self).pending@.contains(p),
                forall|p: P| #[trigger] old(self).pending@.contains(p) && p.number() >= below ==> self.pending@.contains(p),
            ensures self.pending@.len() == 0 || self.pending@[0].number() >= below,
            decreases self.pending@.len()
        ))]
        while let Some(front) = self.pending.front() {
            #[cfg(verus_only)]
            proof! { taken_out(self.pending@, 0); }
            if front.seq() >= below {
                break;
            }
            self.pending.pop_front();
        }
        self.abandoned_seq = match self.abandoned_seq {
            Some(seq) if seq >= below => Some(seq),
            _ => None,
        };
    }
}
