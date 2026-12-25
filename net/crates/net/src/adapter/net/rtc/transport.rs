//! The admission side of the RTC transport: per-peer reserved queues.
//!
//! This is the half that mesh tasks touch. It holds no `str0m::Rtc`
//! and never blocks: [`RtcTransport::submit`] is synchronous and
//! total, and every refusal happens here, before the packet is
//! anybody's responsibility. Past a successful `submit` the driver
//! owns the packet (§2, and S0b's retain-and-retry finding).
//!
//! Two gates, in this order:
//!
//! 1. **The hard bound** — reserved slots and reserved bytes
//!    (`send_queue_packets` / `send_queue_bytes`). Exact, taken under
//!    the queue lock, so a concurrent submit cannot overshoot it.
//! 2. **The advisory** — the `buffered_amount` the driver published
//!    before its last write to this peer. It may refuse *earlier* than
//!    the hard bound; it can never define the bound, because it is
//!    only refreshed while the driver is writing to that peer (S0b
//!    §4b: an idle-then-burst peer reads a stale zero).

use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;

use bytes::Bytes;
use dashmap::DashMap;
use parking_lot::Mutex;

use super::config::RtcConfig;
use super::stats::RtcStats;
use super::RtcPeerId;

/// How many times the reserved queue a packet may fill that must be
/// delivered and whose sender can no longer be told to wait
/// ([`RtcTransport::submit_owed`]). With the default 256 KiB this is 1 MiB,
/// as much as one stream's window grows to by default.
const OWED_FACTOR: usize = 4;

/// Why a submission was refused. Every variant is an admission-time
/// decision: nothing here can happen after acceptance.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RtcSubmitError {
    /// Reserved packet slots exhausted.
    QueueFull,
    /// Reserved byte budget exhausted.
    BytesFull,
    /// The driver's published `buffered_amount` is over the advisory
    /// threshold.
    AdvisoryOver,
    /// No such peer: never opened, already closed, or a handle whose
    /// generation is spent.
    UnknownPeer,
}

impl std::fmt::Display for RtcSubmitError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::QueueFull => write!(f, "rtc admission: reserved queue slots exhausted"),
            Self::BytesFull => write!(f, "rtc admission: reserved queue bytes exhausted"),
            Self::AdvisoryOver => write!(f, "rtc admission: buffered-amount advisory exceeded"),
            Self::UnknownPeer => write!(f, "rtc admission: no open channel for this peer"),
        }
    }
}

impl std::error::Error for RtcSubmitError {}

/// A driver-side transport error that is not an admission decision.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RtcError {
    /// A slot's generation counter wrapped. Reusing it would make an
    /// old handle address a new session, so the slot is retired and
    /// the caller is told rather than silently handed an ambiguous
    /// identity (R3-D).
    IdentityExhausted,
    /// Every slot is in use: `max_peers` concurrent channels, and no
    /// closed slot available to recycle.
    NoSlots,
}

impl std::fmt::Display for RtcError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::IdentityExhausted => {
                write!(f, "rtc: slot identity exhausted (generation wrapped)")
            }
            Self::NoSlots => write!(f, "rtc: no free peer slot"),
        }
    }
}

impl std::error::Error for RtcError {}

impl From<RtcSubmitError> for std::io::Error {
    /// Every admission refusal is `WouldBlock`, which is what makes
    /// the sink's RTC half indistinguishable from the UDP half at the
    /// call sites: `WouldBlock` is backpressure, per the row's
    /// disposition, never a transport error.
    fn from(e: RtcSubmitError) -> Self {
        let kind = match e {
            RtcSubmitError::UnknownPeer => std::io::ErrorKind::NotConnected,
            _ => std::io::ErrorKind::WouldBlock,
        };
        std::io::Error::new(kind, e)
    }
}

/// One peer's reserved queue.
#[derive(Debug)]
struct PeerSlot {
    generation: u32,
    /// Queue and its byte count under one lock: the reservation has to
    /// be atomic with the push or two concurrent submits can both see
    /// room for the last slot.
    queue: Mutex<(std::collections::VecDeque<Bytes>, usize)>,
    /// Last `buffered_amount` the driver published for this peer.
    /// Advisory: stale by construction between the driver's writes.
    published_buffered: AtomicUsize,
    /// Whether the open channel retransmits until a packet arrives
    /// ([`RtcTransport::is_reliable`]).
    reliable: AtomicBool,
    /// Set when the channel closes; the slot stays until it is
    /// recycled, so a late submit is refused rather than resurrecting
    /// a dead channel. Written **under `queue`** so a submit that
    /// already holds the lock cannot miss it (R3-A).
    closed: AtomicBool,
    /// A slot whose generation wrapped: never handed out again.
    retired: bool,
    /// A close whose notification the mesh never received (H3):
    /// `generation + 1` in this wider mark space, or `0` for none.
    /// The close channel is bounded and `try_send` can fail under
    /// lifetime churn — a live peer's close used to be discarded
    /// with nothing recorded and no retry, leaving the mesh's
    /// removal to the failure detector. The bit is per slot, so this
    /// is a fixed amount of state, not a queue. The mark space is
    /// wider than `generation` on purpose: encoding `generation + 1`
    /// in a `u32` saturated at `u32::MAX` and decoded to
    /// `u32::MAX - 1`, an already-spent incarnation — a deferred
    /// close at the last generation named the wrong id.
    pending_eviction: AtomicU64,
    /// Installs in flight against this exact incarnation (H2).
    /// Registered and validated **under `queue`**, the same lock
    /// `close_peer` publishes `closed` under, so a close between an
    /// installer's liveness check and its commit is observed at the
    /// commit rather than missed.
    install_intents: AtomicU32,
}

/// A claim on one exact `(slot, generation)` for the duration of an
/// install (H2).
///
/// Held from before the handshake's final liveness check until the
/// installer commits under its own entry lock. It carries no
/// exclusion — a close still wins — but it makes the close
/// *observable* at the commit point and tells the close path that
/// an installer was mid-flight.
#[derive(Debug)]
pub struct RtcInstallIntent {
    transport: Arc<RtcTransport>,
    id: RtcPeerId,
}

impl RtcInstallIntent {
    /// The incarnation this intent is for.
    #[inline]
    pub fn peer(&self) -> RtcPeerId {
        self.id
    }

    /// Re-validate at commit: `false` means the endpoint closed
    /// after the intent was taken, so nothing may be installed.
    #[inline]
    pub fn still_live(&self) -> bool {
        self.transport.intent_still_live(self.id)
    }
}

impl Drop for RtcInstallIntent {
    fn drop(&mut self) {
        self.transport.release_install_intent(self.id);
    }
}

/// The mesh-side handle on the RTC transport.
#[derive(Debug)]
pub struct RtcTransport {
    slots: DashMap<u32, PeerSlot>,
    next_slot: AtomicU32,
    stats: Arc<RtcStats>,
    send_queue_packets: usize,
    send_queue_bytes: usize,
    buffered_amount_advisory: usize,
    max_slots: usize,
    /// The driver is gone (H1). Set by teardown — cooperative or
    /// aborted — after every slot has been closed and accounted for.
    /// Terminal is permanent: a transport whose driver has exited can
    /// never carry another packet, so every historical `RtcPeerId`
    /// handle is refused rather than admitting into a queue nobody
    /// will ever pop.
    terminal: AtomicBool,
    /// Raised when a submit puts a packet into an empty queue, so a
    /// driver waiting on its socket goes round to the pump at once.
    /// A queue that already held packets has either a driver about to
    /// pump it or a channel that refused a write, and neither needs
    /// the wake.
    outbound: tokio::sync::Notify,
    /// The slots whose empty queues were filled since the driver last asked
    /// ([`Self::take_filled`]).
    filled: Mutex<Vec<u32>>,
    /// How many slots have a `pending_eviction` mark.
    owed_evictions: AtomicUsize,
    /// Test-only: a rendezvous run **between** the closed precheck and
    /// the queue lock, which is the exact window R3-A closed. Nothing
    /// else can produce that interleaving on demand.
    #[cfg(any(test, feature = "fixtures"))]
    submit_gate: Mutex<Option<(Arc<std::sync::Barrier>, usize)>>,
}

impl RtcTransport {
    /// Build the admission side from the operator's config.
    pub fn new(config: &RtcConfig, stats: Arc<RtcStats>) -> Self {
        Self {
            slots: DashMap::new(),
            next_slot: AtomicU32::new(0),
            stats,
            send_queue_packets: config.send_queue_packets,
            send_queue_bytes: config.send_queue_bytes,
            buffered_amount_advisory: config.buffered_amount_advisory,
            max_slots: config.max_peers,
            terminal: AtomicBool::new(false),
            outbound: tokio::sync::Notify::new(),
            filled: Mutex::new(Vec::new()),
            owed_evictions: AtomicUsize::new(0),
            #[cfg(any(test, feature = "fixtures"))]
            submit_gate: Mutex::new(None),
        }
    }

    /// The shared counters.
    #[inline]
    pub fn stats(&self) -> &Arc<RtcStats> {
        &self.stats
    }

    /// Open a slot for a channel the driver has just brought up.
    ///
    /// **Closed slots are recycled** (R3-D): production used to call
    /// this and nothing else, so every historical session left a
    /// permanent `PeerSlot` — 32 lifetimes, 32 slots, plus whatever
    /// deque capacity each one had grown. A recycled slot comes back
    /// at the next generation, which is what keeps a handle captured
    /// before the close from addressing its successor.
    ///
    /// Exhaustion is honest: a slot whose generation would wrap is
    /// **retired**, never silently reused, and a transport with no
    /// free slot says so.
    pub fn open_peer(&self) -> Result<RtcPeerId, RtcError> {
        if let Some(id) = self.recycle_closed_slot()? {
            return Ok(id);
        }
        let live = self.slots.len();
        if live >= self.max_slots {
            return Err(RtcError::NoSlots);
        }
        let slot = self.next_slot.fetch_add(1, Ordering::Relaxed);
        let generation = 0;
        self.slots.insert(
            slot,
            PeerSlot {
                generation,
                queue: Mutex::new((std::collections::VecDeque::new(), 0)),
                published_buffered: AtomicUsize::new(0),
                reliable: AtomicBool::new(false),
                closed: AtomicBool::new(false),
                retired: false,
                install_intents: AtomicU32::new(0),
                pending_eviction: AtomicU64::new(0),
            },
        );
        Ok(RtcPeerId { slot, generation })
    }

    /// Take the first closed, non-retired slot and bring it back at
    /// the next generation. `Err` only when every closed slot is
    /// retired *and* there is nothing else to hand out.
    fn recycle_closed_slot(&self) -> Result<Option<RtcPeerId>, RtcError> {
        let mut saw_retired = false;
        let candidate = self
            .slots
            .iter()
            .find(|e| {
                e.closed.load(Ordering::Acquire)
                    && !e.retired
                    // H3: a slot whose close the mesh has not been
                    // told about yet keeps its identity until it
                    // has been — recycling first would replace the
                    // generation the eviction names.
                    && e.pending_eviction.load(Ordering::Acquire) == 0
            })
            .map(|e| *e.key());
        let Some(slot) = candidate else {
            // Distinguish "nothing closed" from "everything closed is
            // retired": only the latter is exhaustion.
            if self.slots.len() >= self.max_slots
                && self.slots.iter().any(|e| {
                    saw_retired |= e.retired;
                    e.retired
                })
                && saw_retired
            {
                return Err(RtcError::IdentityExhausted);
            }
            return Ok(None);
        };
        let Some(mut entry) = self.slots.get_mut(&slot) else {
            return Ok(None);
        };
        if !entry.closed.load(Ordering::Acquire) || entry.retired {
            return Ok(None);
        }
        let Some(generation) = entry.generation.checked_add(1) else {
            // The wrap point. Retire rather than reuse: a wrapped
            // generation makes a stale handle valid again.
            entry.retired = true;
            return Err(RtcError::IdentityExhausted);
        };
        entry.generation = generation;
        entry.published_buffered.store(0, Ordering::Relaxed);
        entry.reliable.store(false, Ordering::Relaxed);
        {
            let mut guard = entry.queue.lock();
            guard.0 = std::collections::VecDeque::new();
            guard.1 = 0;
        }
        entry.closed.store(false, Ordering::Release);
        Ok(Some(RtcPeerId { slot, generation }))
    }

    /// Test-only: park **one** `submit` — the next one carrying a
    /// packet of exactly `packet_len` bytes — between its closed
    /// precheck and the queue lock, on `gate`.
    ///
    /// Both qualifiers matter. Gating every submit would park the
    /// node's own heartbeat on a two-party barrier and deadlock the
    /// runtime; gating more than once would park the *second*
    /// caller with nobody to meet.
    #[cfg(any(test, feature = "fixtures"))]
    pub fn set_submit_gate(&self, gate: Option<(Arc<std::sync::Barrier>, usize)>) {
        *self.submit_gate.lock() = gate;
    }

    /// Admission. Synchronous, total, and the only refusal point.
    ///
    /// On `Ok(())` the packet is the driver's: it is retained across
    /// `Channel::write` returning `Ok(false)` and is only ever lost if
    /// the channel closes with it still queued, which is counted
    /// ([`RtcStats::discarded_at_close`]).
    pub fn submit(&self, packet: &[u8], to: RtcPeerId) -> Result<(), RtcSubmitError> {
        self.submit_within(packet, to, 1)
    }

    /// [`Self::submit`] for a packet that nobody waits for any more: one the
    /// scheduler accepted earlier, or a resend. A refusal cannot slow its
    /// sender down, it can only lose the packet.
    ///
    /// If the packet says it must be delivered, it may therefore queue past
    /// the reservation, up to [`OWED_FACTOR`] times. Any other is refused as
    /// `submit` would, which is what its sender agreed to.
    pub fn submit_owed(&self, packet: &[u8], to: RtcPeerId) -> Result<(), RtcSubmitError> {
        let factor = match net_wire::carrier::needs_delivery(packet) {
            true => OWED_FACTOR,
            false => 1,
        };
        self.submit_within(packet, to, factor)
    }

    fn submit_within(
        &self,
        packet: &[u8],
        to: RtcPeerId,
        factor: usize,
    ) -> Result<(), RtcSubmitError> {
        // H1: the driver is gone. Nothing will ever pop this queue,
        // so admitting would be counting a packet as accepted that
        // cannot be written, discarded or retained.
        if self.terminal.load(Ordering::Acquire) {
            self.stats.note_refused_unknown_peer();
            return Err(RtcSubmitError::UnknownPeer);
        }
        let Some(slot) = self.slots.get(&to.slot) else {
            self.stats.note_refused_unknown_peer();
            return Err(RtcSubmitError::UnknownPeer);
        };
        if slot.generation != to.generation || slot.closed.load(Ordering::Acquire) {
            self.stats.note_refused_unknown_peer();
            return Err(RtcSubmitError::UnknownPeer);
        }

        // The advisory first: it is the cheaper read, and refusing
        // early is exactly what it is for. It would tell nobody about a
        // packet that is owed.
        if factor == 1
            && slot.published_buffered.load(Ordering::Relaxed) > self.buffered_amount_advisory
        {
            self.stats.note_refused_advisory();
            return Err(RtcSubmitError::AdvisoryOver);
        }

        #[cfg(any(test, feature = "fixtures"))]
        {
            // Take it: one-shot, and only for the packet the witness
            // named.
            let gate = {
                let mut slot = self.submit_gate.lock();
                match slot.as_ref() {
                    Some((_, len)) if *len == packet.len() => slot.take().map(|(g, _)| g),
                    _ => None,
                }
            };
            if let Some(gate) = gate {
                gate.wait();
            }
        }

        let mut guard = slot.queue.lock();
        // R3-A: re-check **under the queue lock**. `close_peer` sets
        // `closed` while holding this same lock, so the two are now
        // totally ordered: a submit that wins the race pushes into a
        // live queue, and one that loses is refused. Before this, a
        // submit that passed the precheck and then lost to a close
        // pushed into a cleared queue nobody would ever pop — a packet
        // counted `accepted`, never `written`, never
        // `discarded_at_close`.
        if slot.closed.load(Ordering::Acquire) {
            drop(guard);
            self.stats.note_refused_unknown_peer();
            return Err(RtcSubmitError::UnknownPeer);
        }
        let (queue, bytes) = &mut *guard;
        if queue.len() >= self.send_queue_packets.saturating_mul(factor) {
            drop(guard);
            self.stats.note_refused_slots();
            return Err(RtcSubmitError::QueueFull);
        }
        if *bytes + packet.len() > self.send_queue_bytes.saturating_mul(factor) {
            drop(guard);
            self.stats.note_refused_bytes();
            return Err(RtcSubmitError::BytesFull);
        }
        let was_empty = queue.is_empty();
        queue.push_back(Bytes::copy_from_slice(packet));
        *bytes += packet.len();
        drop(guard);
        self.stats.note_accepted();
        if was_empty {
            // A permit is kept if the driver is not waiting yet, so a
            // submit between its pump and its wait is not lost.
            self.filled.lock().push(to.slot);
            self.outbound.notify_one();
        }
        Ok(())
    }

    /// Driver side: resolves once a submit has put a packet into an
    /// empty queue since the last time this resolved.
    pub(super) async fn outbound_queued(&self) {
        self.outbound.notified().await;
    }

    /// Driver side: add to `slots` those whose queues a submit has filled
    /// since the last call. A queue is listed again only after it has been
    /// empty, so the driver keeps a slot until it is.
    pub(super) fn take_filled(&self, slots: &mut std::collections::BTreeSet<u32>) {
        slots.extend(self.filled.lock().drain(..));
    }

    /// Driver side: take the next packet for `slot`, if any.
    pub(super) fn pop(&self, slot: u32) -> Option<Bytes> {
        let entry = self.slots.get(&slot)?;
        let mut guard = entry.queue.lock();
        let (queue, bytes) = &mut *guard;
        let packet = queue.pop_front()?;
        *bytes = bytes.saturating_sub(packet.len());
        Some(packet)
    }

    /// Driver side: publish a fresh `buffered_amount` reading.
    pub(super) fn publish_buffered(&self, slot: u32, amount: usize) {
        if let Some(entry) = self.slots.get(&slot) {
            entry.published_buffered.store(amount, Ordering::Relaxed);
        }
        self.stats.observe_buffered(amount);
    }

    /// Driver side: whether the channel that just opened is reliable.
    pub(super) fn publish_reliable(&self, slot: u32, reliable: bool) {
        if let Some(entry) = self.slots.get(&slot) {
            entry.reliable.store(reliable, Ordering::Relaxed);
        }
    }

    /// Whether this peer's channel retransmits until a packet arrives, as
    /// the one a browser opens does. The one a native node opens does not.
    pub fn is_reliable(&self, id: RtcPeerId) -> bool {
        self.slots
            .get(&id.slot)
            .is_some_and(|e| e.generation == id.generation && e.reliable.load(Ordering::Relaxed))
    }

    /// Test-only: force the published reading to a value the driver
    /// did not publish (H5).
    ///
    /// The advisory-refresh witness needs a **stale-high** state.
    /// `open_peer` initialises this atomic to zero and recycling
    /// resets it, so `published_buffered == Some(0)` was already
    /// true before the action — the witness could pass with the
    /// entire refresh arm deleted.
    #[cfg(any(test, feature = "fixtures"))]
    pub fn poison_published_buffered(&self, id: RtcPeerId, amount: usize) {
        if let Some(entry) = self.slots.get(&id.slot) {
            if entry.generation == id.generation {
                entry.published_buffered.store(amount, Ordering::Relaxed);
                // The driver keeps a slot whose reading is above zero.
                self.filled.lock().push(id.slot);
            }
        }
    }

    /// The reading admission is currently judging this peer against.
    pub fn published_buffered(&self, id: RtcPeerId) -> Option<usize> {
        let entry = self.slots.get(&id.slot)?;
        (entry.generation == id.generation)
            .then(|| entry.published_buffered.load(Ordering::Relaxed))
    }

    /// How many packets are waiting for the driver.
    pub fn queued_packets(&self, id: RtcPeerId) -> usize {
        self.slots
            .get(&id.slot)
            .filter(|e| e.generation == id.generation)
            .map(|e| e.queue.lock().0.len())
            .unwrap_or(0)
    }

    /// How many queued bytes are outstanding.
    pub fn queued_bytes(&self, id: RtcPeerId) -> usize {
        self.slots
            .get(&id.slot)
            .filter(|e| e.generation == id.generation)
            .map(|e| e.queue.lock().1)
            .unwrap_or(0)
    }

    /// Is this handle still addressable?
    pub fn is_open(&self, id: RtcPeerId) -> bool {
        self.slots
            .get(&id.slot)
            .is_some_and(|e| e.generation == id.generation && !e.closed.load(Ordering::Acquire))
    }

    /// Close a peer: refuse further submissions immediately, discard
    /// whatever is still queued, and count it.
    ///
    /// Returns the number of packets discarded — the only place an
    /// admitted packet is lost, which is why it is a return value and
    /// a counter rather than a log line.
    pub fn close_peer(&self, id: RtcPeerId, retained: usize) -> u64 {
        let Some(entry) = self.slots.get(&id.slot) else {
            return 0;
        };
        if entry.generation != id.generation {
            return 0;
        }
        let discarded = {
            let mut guard = entry.queue.lock();
            // Under the lock, so a submit either observed this before
            // reserving (refused) or is already pushed and counted
            // below (R3-A).
            entry.closed.store(true, Ordering::Release);
            let n = guard.0.len();
            // Replace rather than `clear()`: `VecDeque::clear` keeps
            // the grown allocation, and a recycled slot has no use
            // for the previous lifetime's capacity (R3-D).
            guard.0 = std::collections::VecDeque::new();
            guard.1 = 0;
            n
        };
        drop(entry);
        // The slot object stays with `closed` set until reuse so a
        // late submit is refused; reuse bumps the generation, which is
        // what makes an id unrepeatable.
        let discarded = discarded as u64 + retained as u64;
        if discarded > 0 {
            self.stats.note_discarded_at_close_n(discarded);
        }
        discarded
    }

    /// Take an **install intent** on this exact `(slot,
    /// generation)` (H2).
    ///
    /// The liveness check and the registration happen under the
    /// slot's queue lock — the lock `close_peer` sets `closed`
    /// under — so the intent either predates the close (and
    /// [`RtcInstallIntent::still_live`] will observe it at commit)
    /// or is refused outright. A precheck that merely *read*
    /// `is_open` and released could be overtaken by a close whose
    /// notification was consumed before the installer had published
    /// anything for it to evict.
    pub fn begin_install(self: &Arc<Self>, id: RtcPeerId) -> Option<RtcInstallIntent> {
        if self.terminal.load(Ordering::Acquire) {
            return None;
        }
        let slot = self.slots.get(&id.slot)?;
        if slot.generation != id.generation {
            return None;
        }
        let _guard = slot.queue.lock();
        if slot.closed.load(Ordering::Acquire) {
            return None;
        }
        slot.install_intents.fetch_add(1, Ordering::AcqRel);
        Some(RtcInstallIntent {
            transport: Arc::clone(self),
            id,
        })
    }

    /// Is this intent's exact incarnation still installable?
    /// Re-read under the queue lock, so the answer is ordered
    /// against `close_peer` rather than racing it.
    fn intent_still_live(&self, id: RtcPeerId) -> bool {
        if self.terminal.load(Ordering::Acquire) {
            return false;
        }
        let Some(slot) = self.slots.get(&id.slot) else {
            return false;
        };
        if slot.generation != id.generation {
            return false;
        }
        let _guard = slot.queue.lock();
        !slot.closed.load(Ordering::Acquire)
    }

    fn release_install_intent(&self, id: RtcPeerId) {
        if let Some(slot) = self.slots.get(&id.slot) {
            if slot.generation == id.generation {
                let _ = slot
                    .install_intents
                    .try_update(Ordering::AcqRel, Ordering::Acquire, |n| n.checked_sub(1));
            }
        }
    }

    /// Is an install in flight against this exact incarnation
    /// (R-B)? Read by the close notifier: a close that matched no
    /// installed peer while an installer was mid-flight is re-armed
    /// rather than forgotten, so the installer's own post-publish
    /// re-read is backed by a second delivery.
    pub(crate) fn install_in_flight(&self, id: RtcPeerId) -> bool {
        self.slots
            .get(&id.slot)
            .filter(|e| e.generation == id.generation)
            .is_some_and(|e| e.install_intents.load(Ordering::Acquire) > 0)
    }

    /// Record a close notification the driver could not deliver
    /// (H3). Re-delivered on a later driver turn. The mark encodes
    /// `generation + 1` exactly, in a space wider than `generation`
    /// itself — see `PeerSlot::pending_eviction`.
    pub(crate) fn mark_pending_eviction(&self, id: RtcPeerId) {
        if let Some(slot) = self.slots.get(&id.slot) {
            if slot.generation == id.generation {
                let before = slot
                    .pending_eviction
                    .swap(u64::from(id.generation) + 1, Ordering::AcqRel);
                if before == 0 {
                    self.owed_evictions.fetch_add(1, Ordering::AcqRel);
                }
            }
        }
    }

    /// Every close still owed to the mesh, **without clearing the
    /// marks** (R-A).
    ///
    /// The previous shape swapped every mark to zero up front and
    /// handed back the vector: one refused `try_send` re-marked
    /// that id and abandoned the rest, so with three deferred
    /// closes which ones survived depended on `DashMap` iteration
    /// order. Between the swap and the re-mark the slot also looked
    /// unmarked, so the allocator could recycle it and the re-mark
    /// would then fail its generation check. A mark is now cleared
    /// only by [`Self::clear_pending_eviction`], after the
    /// notification has actually been accepted.
    pub(super) fn pending_evictions(&self) -> Vec<RtcPeerId> {
        let mut out = Vec::new();
        if self.owed_evictions.load(Ordering::Acquire) == 0 {
            return out;
        }
        for entry in self.slots.iter() {
            let marked = entry.pending_eviction.load(Ordering::Acquire);
            if marked > 0 {
                out.push(RtcPeerId {
                    slot: *entry.key(),
                    // The mark is `generation + 1` in the wider mark
                    // space; `mark_pending_eviction` is its only
                    // writer, so this is exact for every `u32`
                    // generation — including the last.
                    generation: (marked - 1) as u32,
                });
            }
        }
        out
    }

    /// Clear the mark for this exact incarnation after its close
    /// was delivered (R-A).
    ///
    /// Compare-exchange on `generation + 1`: if the slot was
    /// recycled and re-marked for a newer lifetime in the meantime,
    /// that newer mark is left standing rather than erased by a
    /// stale success.
    pub(super) fn clear_pending_eviction(&self, id: RtcPeerId) {
        if let Some(slot) = self.slots.get(&id.slot) {
            let cleared = slot.pending_eviction.compare_exchange(
                u64::from(id.generation) + 1,
                0,
                Ordering::AcqRel,
                Ordering::Acquire,
            );
            if cleared.is_ok() {
                self.owed_evictions.fetch_sub(1, Ordering::AcqRel);
            }
        }
    }

    /// Is a close still owed for this slot?
    pub fn has_pending_eviction(&self, slot: u32) -> bool {
        self.slots
            .get(&slot)
            .is_some_and(|e| e.pending_eviction.load(Ordering::Acquire) > 0)
    }

    /// Has the driver torn down? (H1.)
    #[inline]
    pub fn is_terminal(&self) -> bool {
        self.terminal.load(Ordering::Acquire)
    }

    /// Driver teardown: close **every** slot, count what was still
    /// queued into `discarded_at_close`, and make the transport
    /// terminal (H1).
    ///
    /// Called from the driver task's teardown guard, so it runs on
    /// the cooperative exit **and** on abort/unwind — the path that
    /// used to release the socket while leaving slots open, queued
    /// packets uncounted and `submit` returning `Ok(())` into a dead
    /// driver.
    ///
    /// Returns the packets discarded by this call.
    pub(super) fn shutdown_terminal(&self) -> u64 {
        // Terminal first: a submit racing this either loses the
        // slot's own `closed` check below or is refused outright, so
        // no packet can be admitted behind the drain.
        self.terminal.store(true, Ordering::Release);
        let ids: Vec<RtcPeerId> = self
            .slots
            .iter()
            .filter(|e| !e.closed.load(Ordering::Acquire))
            .map(|e| RtcPeerId {
                slot: *e.key(),
                generation: e.generation,
            })
            .collect();
        ids.into_iter().map(|id| self.close_peer(id, 0)).sum()
    }

    /// How many slots the transport is holding — live plus closed
    /// awaiting recycling. The bound R3-D put on lifetime churn.
    pub fn retained_slots(&self) -> usize {
        self.slots.len()
    }

    /// How many peers are live: slots handed out and not yet closed.
    /// Every driver session holds one from `new_session` until its
    /// close or reap, so this is the count
    /// [`RtcConfig::max_peers`](super::RtcConfig::max_peers) bounds.
    pub fn live_peers(&self) -> usize {
        self.slots
            .iter()
            .filter(|e| !e.closed.load(Ordering::Acquire))
            .count()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn transport(packets: usize, bytes: usize, advisory: usize) -> RtcTransport {
        let config = RtcConfig {
            send_queue_packets: packets,
            send_queue_bytes: bytes,
            buffered_amount_advisory: advisory,
            ..RtcConfig::new()
        };
        RtcTransport::new(&config, Arc::new(RtcStats::default()))
    }

    /// A reliable packet the scheduler already accepted goes past the
    /// reservation, to a bound of its own. Nothing else does.
    #[test]
    fn only_an_owed_packet_that_must_arrive_queues_past_the_reservation() {
        let t = transport(2, 1 << 20, 1024);
        let id = t.open_peer().expect("a slot");
        let mut packet = [0u8; net_wire::protocol::HEADER_SIZE];
        packet[..2].copy_from_slice(&net_wire::protocol::MAGIC.to_le_bytes());
        let plain = packet;
        packet[3] = net_wire::protocol::PacketFlags::RELIABLE.bits();
        assert!(t.submit(&packet, id).is_ok());
        assert!(t.submit(&packet, id).is_ok());

        assert_eq!(t.submit(&packet, id), Err(RtcSubmitError::QueueFull));
        assert_eq!(t.submit_owed(&plain, id), Err(RtcSubmitError::QueueFull));
        t.publish_buffered(id.slot, 1 << 20);
        for _ in 2..2 * OWED_FACTOR {
            assert_eq!(t.submit_owed(&packet, id), Ok(()));
        }
        assert_eq!(t.submit_owed(&packet, id), Err(RtcSubmitError::QueueFull));
    }

    #[test]
    fn the_reserved_slot_bound_refuses_at_admission_and_queues_nothing() {
        let t = transport(2, 1 << 20, usize::MAX);
        let id = t.open_peer().expect("a slot");
        assert!(t.submit(b"a", id).is_ok());
        assert!(t.submit(b"b", id).is_ok());
        assert_eq!(t.submit(b"c", id), Err(RtcSubmitError::QueueFull));
        assert_eq!(
            t.queued_packets(id),
            2,
            "a refusal must not enqueue: nothing is accepted then dropped"
        );
        assert_eq!(t.stats().accepted(), 2);
        assert_eq!(t.stats().admission_refused_slots(), 1);
    }

    #[test]
    fn the_reserved_byte_bound_is_exact_and_independent_of_the_slot_bound() {
        let t = transport(1024, 8, usize::MAX);
        let id = t.open_peer().expect("a slot");
        assert!(t.submit(&[0u8; 8], id).is_ok());
        assert_eq!(t.submit(b"x", id), Err(RtcSubmitError::BytesFull));
        assert_eq!(t.queued_bytes(id), 8);
        assert_eq!(t.stats().admission_refused_bytes(), 1);
    }

    /// The advisory refuses *earlier* than the hard bound — and only
    /// the hard bound is a bound. This is the staleness property in
    /// miniature: the reading is whatever the driver last published.
    #[test]
    fn the_advisory_refuses_before_the_hard_bound_is_reached() {
        let t = transport(1024, 1 << 20, 1024);
        let id = t.open_peer().expect("a slot");
        assert!(t.submit(b"fits", id).is_ok());
        t.publish_buffered(id.slot, 2048);
        assert_eq!(t.submit(b"nope", id), Err(RtcSubmitError::AdvisoryOver));
        assert_eq!(t.queued_packets(id), 1);

        // …and decays back to admitting once the driver publishes a
        // reading under the threshold.
        t.publish_buffered(id.slot, 0);
        assert!(t.submit(b"again", id).is_ok());
        assert_eq!(t.stats().admission_refused_advisory(), 1);
    }

    #[test]
    fn a_closed_peer_refuses_and_reports_what_it_discarded() {
        let t = transport(16, 1 << 20, usize::MAX);
        let id = t.open_peer().expect("a slot");
        assert!(t.submit(b"one", id).is_ok());
        assert!(t.submit(b"two", id).is_ok());

        // One packet is with the driver, retained across an `Ok(false)`.
        let discarded = t.close_peer(id, 1);
        assert_eq!(discarded, 3, "two queued plus the retained one");
        assert_eq!(t.stats().discarded_at_close(), 3);
        assert_eq!(t.submit(b"late", id), Err(RtcSubmitError::UnknownPeer));
        assert!(!t.is_open(id));
    }

    /// H3's deferred close must name the EXACT incarnation it was
    /// set for — at every generation, including the last one `u32`
    /// can hold. The old `generation.saturating_add(1)` mark stored
    /// `u32::MAX` at `generation == u32::MAX` and decoded to
    /// `u32::MAX - 1`, so a deferred close named an already-spent
    /// incarnation and the eviction fell back to the failure
    /// detector. Inverse: shrink the mark back to a `u32`
    /// `saturating_add(1)` and the decoded id below is wrong.
    #[test]
    fn a_deferred_close_names_its_exact_incarnation_at_the_last_generation() {
        let t = transport(16, 1 << 20, usize::MAX);
        let id = t.open_peer().expect("a slot");
        // In-module: walk the slot to the last generation u32 can
        // hold — the wrap boundary the old encoding broke at.
        t.slots.get_mut(&id.slot).expect("slot").generation = u32::MAX;
        let last = RtcPeerId {
            slot: id.slot,
            generation: u32::MAX,
        };

        t.mark_pending_eviction(last);
        assert_eq!(
            t.pending_evictions(),
            vec![last],
            "the deferred close names the exact incarnation it was set for"
        );
        t.clear_pending_eviction(last);
        assert!(
            !t.has_pending_eviction(last.slot),
            "and the clear matches the very mark the set stored"
        );
    }

    #[test]
    fn a_reused_slot_gets_a_new_generation_and_the_old_handle_stays_dead() {
        let t = transport(16, 1 << 20, usize::MAX);
        let first = t.open_peer().expect("a slot");
        t.close_peer(first, 0);
        // Recycling is the production allocator now (R3-D): the next
        // `open_peer` reuses the closed slot at the next generation
        // rather than growing the table.
        let second = t.open_peer().expect("the closed slot is recycled");

        assert_eq!(second.slot, first.slot);
        assert_ne!(
            second.generation, first.generation,
            "a spent id must never address the session that reuses its slot"
        );
        assert!(t.submit(b"new", second).is_ok());
        assert_eq!(
            t.submit(b"stale", first),
            Err(RtcSubmitError::UnknownPeer),
            "the pre-close handle is refused, not silently routed to the successor"
        );
    }

    #[test]
    fn popping_returns_packets_in_order_and_frees_the_byte_reservation() {
        let t = transport(16, 16, usize::MAX);
        let id = t.open_peer().expect("a slot");
        assert!(t.submit(b"aaaa", id).is_ok());
        assert!(t.submit(b"bbbb", id).is_ok());
        assert_eq!(t.queued_bytes(id), 8);

        assert_eq!(t.pop(id.slot).as_deref(), Some(&b"aaaa"[..]));
        assert_eq!(
            t.queued_bytes(id),
            4,
            "the reservation must be released as the driver takes packets, or the \
             bound ratchets shut"
        );
        assert_eq!(t.pop(id.slot).as_deref(), Some(&b"bbbb"[..]));
        assert_eq!(t.pop(id.slot), None);
    }

    /// Concurrency: the reservation is taken under the queue lock, so
    /// N threads racing the last slots cannot overshoot the bound.
    #[test]
    fn concurrent_submits_never_exceed_the_reserved_slots() {
        let t = Arc::new(transport(64, 1 << 20, usize::MAX));
        let id = t.open_peer().expect("a slot");
        let mut handles = Vec::new();
        for _ in 0..8 {
            let t = Arc::clone(&t);
            handles.push(std::thread::spawn(move || {
                for _ in 0..64 {
                    let _ = t.submit(b"x", id);
                }
            }));
        }
        for h in handles {
            h.join().expect("thread");
        }
        assert_eq!(t.queued_packets(id), 64);
        assert_eq!(t.stats().accepted(), 64);
        assert_eq!(t.stats().admission_refused_slots(), 8 * 64 - 64);
    }
}
