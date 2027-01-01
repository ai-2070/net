//! Session and stream state management for Net.
//!
//! This module manages session state after Noise handshake completion,
//! including per-stream state for multiplexing.

use crate::atomic64::AtomicU64;
use bytes::Bytes;
use crossbeam_queue::SegQueue;
use dashmap::DashMap;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

// Monotonic readings go through the `Clock` seam (see
// `crate::clock`): plain `std::time::SystemClock::now()` panics at
// runtime on wasm32.
use crate::clock::{Clock, Instant, SystemClock};

use crate::event::StoredEvent;

use crate::crypto::{PacketCipher, SessionKeys};
use crate::peer_addr::PeerAddr;
use crate::route_hop::SharedHopReplayWindow;
// `SharedPacketPool` is intentionally absent — `NetSession` uses
// only `SharedLocalPool` as the single TX-side AEAD source.
use crate::parsed_packet::ParsedPacket;
use crate::path::{LeastRoundTrip, Path};
use crate::pool::SharedLocalPool;
use crate::protocol::{NackPayload, PacketFlags};
use crate::reliability::nack::Missing;
use crate::reliability::{
    create_reliability_mode, Arrivals, ReliabilityMode, ReliableStream, ReserveOutcome,
    RetransmitDescriptor, StreamMode,
};
use crate::stream::{DEFAULT_STREAM_WINDOW_BYTES, LARGEST_STREAM_WINDOW_BYTES};
use crate::stream_window::{NamedSeq, StreamNack, StreamReset, StreamResetAck, StreamWindow};

/// How long a **fire-and-forget** stream's send credit may make no
/// progress, with bytes outstanding, before those bytes are written off
/// as lost and their credit reclaimed ([`StreamState`]).
///
/// Nothing retransmits on such a stream, so a byte not consumed by then
/// never will be — but without a write-off its credit was outstanding
/// forever, and a window's worth of loss wedged the stream for good.
///
/// Time only decides where no grant does. One that names a later packet tells
/// what was lost before it at once. This is for what was lost last, for a grant
/// that was lost itself, and for a receiver older than 0.51, which names nothing.
/// Once a round trip is known, the wait is four of them, but at least 20 ms. It
/// doubles while the peer stays silent, up to this.
///
/// While the round trips show a queue on the path, and for a second after,
/// nothing is written off sooner than this. Nothing else slows such a stream
/// down: what it loses to an overloaded path narrows its window, and that keeps
/// the queue short for everyone else.
pub const FIRE_AND_FORGET_RECLAIM_AFTER: Duration = Duration::from_secs(2);

/// See [`FIRE_AND_FORGET_RECLAIM_AFTER`]. It can be short: what was written off
/// and arrives after all is taken back.
const RECLAIM_ROUND_TRIPS: u32 = 4;
const LEAST_RECLAIM_AFTER: Duration = Duration::from_millis(20);

/// A round trip that is longer than the shortest by this, or by a quarter if
/// that is more, shows a queue. A receiver can take some milliseconds to grant.
const LOSSY_QUEUE: Duration = Duration::from_millis(10);

/// How long a queue counts after the last round trip that showed it. All of the
/// window can be lost to it, and then the stream stands still for as long.
const QUEUE_HOLDS: Duration = Duration::from_secs(1);

/// TIME_WAIT-style quarantine window after `close_stream`. A
/// `StreamWindow` grant that arrives for a stream closed within
/// this window is dropped — protects a reopened stream from
/// being credited by in-flight grants minted against the previous
/// lifetime.
///
/// Only for a stream that has forgotten the one before
/// ([`MAX_CLOSED_TX_TAILS`]), and starts at sequence 0 again. Any other knows
/// by the sequence that a grant names whether it is a late one
/// ([`StreamState::apply_grant`]).
///
/// Sized to comfortably exceed grant RTT on LAN / typical mesh
/// deployments.
pub const GRANT_QUARANTINE_WINDOW: Duration = Duration::from_secs(2);

/// How many closed streams' tails, of both halves, one session remembers
/// ([`NetSession::close_stream`], RPC-04). A reopen after its tail was
/// evicted starts at sequence 0 again — the pre-RPC-04 behaviour — which is
/// reachable only after this many distinct ids were closed on one session
/// while the peer still holds or remembers the oldest. Counted
/// ([`NetSession::closed_tx_evictions`]).
pub const MAX_CLOSED_TX_TAILS: usize = 4096;

/// What a closed stream's SEND half leaves for its successor under the same
/// id (RPC-04): the sequence space and the byte ledger continue.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClosedTxTail {
    /// The successor's first sequence.
    pub next_seq: u64,
    /// Bytes the predecessor sent.
    pub tx_bytes_sent: u64,
    /// The highest cumulative-consumed total it had applied.
    pub max_consumed_seen: u64,
    /// How much of that the receiver never reported, but the predecessor
    /// wrote off as lost.
    pub written_off: u64,
    /// Bytes sent up to the last time it was known that the receiver has kept
    /// its stream: all, unless the predecessor closed before it was told.
    pub sent_to_known: u64,
    /// Grants that name no sequence past this one say nothing more: 0, or the
    /// first sequence of the last lifetime whose receiver became known.
    pub ledger_from: u64,
}

impl ClosedTxTail {
    /// A grant that arrived after the close. All it counts was sent before.
    fn note_grant(&mut self, total_consumed: u64, ack_seq: u64) {
        if self.ledger_from > 0 && NamedSeq::decode(ack_seq).seq <= self.ledger_from {
            return;
        }
        let total = total_consumed.min(self.tx_bytes_sent);
        if total <= self.max_consumed_seen.saturating_sub(self.written_off) {
            return;
        }
        // What it counts of the bytes written off was not lost.
        self.written_off = self.written_off.min(self.tx_bytes_sent - total);
        self.max_consumed_seen = self.max_consumed_seen.max(total + self.written_off);
    }
}

/// What a closed stream's RECEIVE half leaves for its successor: the peer has
/// not closed anything, and goes on.
struct ClosedRxTail {
    /// The first sequence that the successor delivers
    /// ([`ReliabilityMode::rx_end`](crate::reliability::ReliabilityMode::rx_end)).
    next_seq: u64,
    /// See [`ReliabilityMode::rx_seen`].
    seen: u64,
    /// What had arrived, if anything was missing before that.
    arrivals: Option<Arrivals>,
    /// The bytes consumed, which the peer's credit counts on.
    consumed: u64,
    /// See `StreamState::rx_reset_at`: a copy of a reset is known for one.
    reset_at: u64,
}

/// Sequences that were sent without the reliable flag, so that no copy was kept
/// and nothing can be sent again: runs `[start, end)` in order, apart from each
/// other. A receive half that is reliable asks for them if they are lost
/// ([`NetSession::answer_nack`]).
#[derive(Debug, Clone, Default)]
struct Unkept {
    runs: Vec<(u64, u64)>,
    /// Bytes of the fillers sent for them that no report was seen to count yet.
    /// They are not in the ledger: a filler may be sent twice, or lost, and
    /// takes the place of more bytes as a rule. If the packet was not even sent,
    /// the peer reports more than was sent, by up to this
    /// ([`StreamState::apply_authoritative_grant`]).
    filled: u64,
}

impl Unkept {
    /// A peer that acknowledges leaves far fewer. Beyond that the oldest are
    /// forgotten.
    const MAX_RUNS: usize = 1024;

    fn add(&mut self, mut start: u64, mut end: u64) {
        if start >= end {
            return;
        }
        let from = self.runs.partition_point(|run| run.1 < start);
        let to = self.runs.partition_point(|run| run.0 <= end);
        if from < to {
            start = start.min(self.runs[from].0);
            end = end.max(self.runs[to - 1].1);
        }
        self.runs.splice(from..to, [(start, end)]);
        if self.runs.len() > Self::MAX_RUNS {
            self.runs.remove(0);
        }
    }

    fn contains(&self, seq: u64) -> bool {
        let at = self.runs.partition_point(|run| run.1 <= seq);
        self.runs.get(at).is_some_and(|run| run.0 <= seq)
    }

    /// Of `named`, those it holds or that are in `also`, which are to be filled.
    fn fill(&mut self, named: Missing, also: std::ops::Range<u64>) -> Vec<u64> {
        let unkept: Vec<u64> = named
            .filter(|seq| also.contains(seq) || self.contains(*seq))
            .collect();
        let bytes = unkept.len() as u64 * u64::from(FILLER_WIRE_BYTES);
        self.filled = self.filled.saturating_add(bytes);
        unkept
    }

    /// The peer has everything below.
    fn forget_below(&mut self, seq: u64) {
        let gone = self.runs.partition_point(|run| run.1 <= seq);
        self.runs.drain(..gone);
    }

    /// `seq`, the last one handed out, was not sent.
    fn take_back(&mut self, seq: u64) {
        if let Some(last) = self
            .runs
            .last_mut()
            .filter(|run| run.1 == seq.saturating_add(1))
        {
            last.1 = seq;
            if last.0 == seq {
                self.runs.pop();
            }
        }
    }
}

/// The sequences filled lately ([`NetSession::answer_nack`]).
#[derive(Debug)]
struct Fills {
    since: Instant,
    done: std::collections::HashSet<(u64, u64)>,
}

/// A sequence is filled once in this time, however often it is asked for, and
/// in all at most [`MAX_FILLS`] of a session.
const FILL_AGAIN_AFTER: Duration = Duration::from_millis(100);
const MAX_FILLS: usize = 1024;

#[derive(Default)]
struct ClosedTxTails {
    tails: std::collections::HashMap<u64, (ClosedTxTail, ClosedRxTail, Unkept)>,
    order: std::collections::VecDeque<u64>,
    evicted: u64,
}

/// A [`StreamReset`] waiting for its acknowledgement.
#[derive(Debug, Clone, Copy)]
struct UnackedReset {
    resume_at: u64,
    due: Instant,
    gap: Duration,
}

/// What the peer is to skip on one stream ([`NetSession::withdraw`]).
struct UnackedSkip {
    /// `0`: nothing yet, as something is wanted that was sent before.
    resume_at: u64,
    due: Instant,
    gap: Duration,
    /// The sequences that were withdrawn, and what to send once the peer has got
    /// or skipped each.
    then: std::collections::VecDeque<(u64, Bytes)>,
}

/// The wait before a skip is sent a second time; it doubles up to
/// [`SKIP_REPEAT_MAX`]. A peer that a later packet reaches asks for what is
/// missing, and is told at once.
const SKIP_REPEAT: Duration = Duration::from_millis(50);
const SKIP_REPEAT_MAX: Duration = Duration::from_millis(400);

/// The most kept of [`UnackedSkip::then`]; the oldest goes first.
const MOST_AFTER_SKIP: usize = 1_024;

/// The wait before a reset is sent a second time; it doubles up to
/// [`RESET_REPEAT_MAX`]. A link that comes back is found within the latter.
const RESET_REPEAT: Duration = Duration::from_millis(100);
const RESET_REPEAT_MAX: Duration = Duration::from_millis(500);

/// Why a stream ended terminally on one side — the
/// [`NetSession::take_stream_terminals`] record a consumer is told once.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum StreamTerminalCause {
    /// This side's SEND half failed: retransmits exhausted, abandoned, or
    /// closed with reliable data unacknowledged (WIRE-12).
    SendFailed,
    /// This side's RECEIVE half ended: it abandoned a reliable message it
    /// had already acknowledged, so the stream cannot be delivered in order
    /// past it (WIRE-11).
    ReceiveAbandoned,
}

/// One gapped stream's proactive-tick report (STREAM_ACK_BATCHING
/// R-4), produced by [`NetSession::collect_gap_reports`] under a
/// single reliability lock per stream so the NACK and the SACK ranges
/// describe the same received-range snapshot.
#[derive(Debug, Clone)]
pub struct GapReport {
    /// Stream the gap is on.
    pub stream_id: u64,
    /// Legacy negative ack for the gap (always present — every gapped
    /// stream emits one, capability-independent).
    pub nack: crate::protocol::NackPayload,
    /// Cumulative ack (`next_expected`) captured in the same snapshot
    /// as `ranges`, so the outgoing `StreamAckRanges` is internally
    /// consistent (every range strictly above `ack_seq`).
    pub ack_seq: u64,
    /// Positive SACK ranges, newest-first. Empty when the peer does
    /// not advertise the ack-ranges capability (`want_ranges = false`).
    pub ranges: Vec<(u64, u64)>,
}

/// How long an answer is owed before a session
/// [is silent](NetSession::is_silent), unless the path is known to need more.
pub const SILENT_AFTER: Duration = Duration::from_millis(500);

/// Session state after handshake completion.
pub struct NetSession {
    /// Session ID (derived from handshake)
    session_id: u64,
    /// The full 32-byte Noise handshake hash of the establishment
    /// that created this session — the session binding a protected
    /// opening signs. `None` on hand-built sessions ([`Self::new`],
    /// which fabricates keys rather than running a handshake) and on
    /// sessions whose construction predates the carriage; see
    /// [`Self::with_binding`].
    handshake_binding: Option<[u8; 32]>,
    /// Remote peer address
    peer_addr: PeerAddr,
    /// RX cipher (ChaCha20-Poly1305 with counter-based nonces)
    rx_cipher: PacketCipher,
    // No `tx_key` field: `thread_local_pool` is the only surface
    // that holds the TX key on a live `NetSession`. Storing an
    // extra copy here would re-open a cross-pool nonce-reuse
    // hazard — independent counters under the same ChaCha20-
    // Poly1305 key — and would only be read back through a
    // `tx_key()` accessor whose only consumers are misuses (e.g.
    // a fresh `PacketBuilder::new` that bypasses the
    // thread-local pool's nonce sequencing).
    /// Per-stream state
    streams: DashMap<u64, StreamState>,
    /// What the reliable streams share: the retransmit timeout they have
    /// learned and the congestion window (`ReliabilityMode::join_path`).
    path: Arc<Path>,
    /// What the streams' holds have of [`REORDER_POOL_BYTES`].
    reorder_pool: Arc<AtomicUsize>,
    /// Whether the peer makes room for windows above the default, and when
    /// that was last asked ([`Self::peer_takes_larger_windows`]).
    larger_windows: parking_lot::Mutex<(bool, Option<Instant>)>,
    /// How large a datagram the path to the peer takes.
    path_size: crate::path_size::PathSize,
    /// Out-of-order arrivals this session's reliable streams are
    /// holding, summed across streams.
    ///
    /// Exists so the dispatch path's post-delivery release check is
    /// one relaxed load on the overwhelmingly common path — no
    /// reordering in flight, nothing held, nothing to release —
    /// instead of a `DashMap` probe plus two mutex acquisitions per
    /// inbound packet. Maintained by
    /// [`Self::hold_in_order_frame`] / [`Self::take_in_order_frame`]
    /// and by every path that drops a hold.
    inorder_held: AtomicUsize,
    /// Cut events of which pieces are missing, except those of reliable
    /// streams ([`StreamState::pieces`]).
    pieces: parking_lot::Mutex<crate::pieces::AnyOrder>,
    /// Last activity timestamp (for session timeout)
    last_activity: AtomicU64,
    /// Last AUTHENTICATED inbound packet (heartbeats included). Unlike
    /// `last_activity`, sends never move it: it answers "is the far end
    /// still speaking on this session?", which is what tells a live peer
    /// from one that restarted and abandoned it.
    last_inbound: AtomicU64,
    /// Since when the far end owes an answer; older than `last_inbound` when
    /// it owes none. See [`Self::is_silent`].
    answer_owed_since: AtomicU64,
    /// How long that answer may take, in nanoseconds.
    answer_within: AtomicU64,
    /// Thread-local pool for zero-contention hot path. The single
    /// authoritative source of TX-side AEAD encryptions for this
    /// session — see the `tx_key` comment above for the
    /// cross-pool nonce-reuse rationale.
    thread_local_pool: SharedLocalPool,
    /// Default reliability mode for new streams
    default_reliable: bool,
    /// Session is active.
    ///
    /// A LOCAL, ADVISORY marker, and deliberately nothing more: it
    /// means "this handle is not currently considered live here". It
    /// is set by session replacement, by shutdown, by tests, and by
    /// the SDK on a session it no longer wants to treat as live —
    /// while the peer remains a legitimate selection and traffic on
    /// the session keeps flowing. See
    /// [`Self::is_receive_lifetime_retired`] for the DIFFERENT
    /// question "is this incarnation's receive lifetime over", which
    /// must never be answered with this flag.
    active: AtomicBool,
    /// This incarnation's RECEIVE LIFETIME is over (**NR3**).
    ///
    /// One-way, expires with nothing, and orthogonal to `active`.
    /// Where `active` says "not considered live right now", this says
    /// "this exact incarnation has been retired: nothing captured
    /// against it may be decrypted, dispatched or reassembled, ever
    /// again". Only the retirement paths set it — session
    /// replacement/eviction and node shutdown — and it is the
    /// authority the ingress uses to refuse a frame that was admitted
    /// against this handle before the retirement landed.
    ///
    /// The two are separate ON PURPOSE. They were briefly the same
    /// flag, and the conflation broke a real contract: a session the
    /// SDK had locally deactivated — still pinned, still the sensed
    /// selection, still sending — had its peer's replies silently
    /// refused at its own ingress. `active` has many local writers
    /// and no retirement meaning; this flag has exactly one meaning
    /// and only retirement writes it.
    receive_lifetime_retired: AtomicBool,
    /// Monotonic generator for per-`StreamState` epochs. Each opened
    /// stream captures a unique epoch at construction time so that
    /// stale `Stream` handles or `TxSlotGuard`s from a previous
    /// open/close cycle can't silently operate on a new stream that
    /// reuses the same `stream_id`.
    stream_epoch_counter: AtomicU64,
    /// Stream IDs closed within the last `GRANT_QUARANTINE_WINDOW`.
    /// Used to drop in-flight `StreamWindow` grants minted against a
    /// previous lifetime of a `stream_id` so they can't credit a
    /// subsequent reopen. Entries are inserted on `close_stream` and
    /// lazily garbage-collected by `is_grant_quarantined` on read.
    recently_closed: DashMap<u64, Instant>,
    /// Streams an arriving packet created since the last
    /// [`Self::enforce_stream_cap`] pass.
    peer_created_streams: AtomicUsize,
    /// Streams whose RECEIVE half ended locally and whose peer has
    /// not been told yet (NR2/NR4).
    ///
    /// The send-side give-up already has a channel — the per-stream
    /// `take_failed` flag that [`Self::take_failed_stream_ids`]
    /// collects — but a receive-half terminal has no stream state
    /// left to carry it: the reason it is terminal is that the state
    /// was destroyed (a reassembly group that acknowledged bytes it
    /// can never deliver, a cap sweep evicting frames this receiver
    /// alone still held). So it is recorded on the session, and the
    /// retransmit tick drains it into the same `StreamReset` the
    /// send-side give-up emits. Bounded by the number of distinct
    /// stream ids, deduplicated on push: one stream ends once.
    receive_terminals: parking_lot::Mutex<Vec<u64>>,
    /// Stream ids whose SEND half failed on this incarnation (WIRE-12) —
    /// the native mirror of the leaf's `send_failed`. No incarnation in
    /// the key: a `NetSession` IS one incarnation, so a new session starts
    /// without it. Opens and admissions refuse a latched id.
    ///
    /// With each, where the peer goes on, once it has acknowledged the reset:
    /// what [`Self::resume_after_reset`] opens the stream at.
    send_failed: parking_lot::Mutex<std::collections::HashMap<u64, Option<u64>>>,
    /// Stream ids whose RECEIVE half this side gave up on (WIRE-11): their
    /// non-feedback frames are refused. Cleared by the peer's
    /// `StreamReset` — the fresh receive half the latch waits for — or by a
    /// packet that shows that none will come ([`Self::refuses_packet`]). With
    /// each, the first sequence past all that the half had accepted.
    recv_failed: parking_lot::Mutex<std::collections::HashMap<u64, u64>>,
    fills: parking_lot::Mutex<Fills>,
    /// Acknowledgements owed to the peer for its resets.
    reset_acks: parking_lot::Mutex<Vec<StreamResetAck>>,
    /// Resets the peer has not acknowledged yet, by stream.
    unacked_resets: parking_lot::Mutex<std::collections::HashMap<u64, UnackedReset>>,
    unacked_skips: parking_lot::Mutex<std::collections::HashMap<u64, UnackedSkip>>,
    /// How many those are, to be read for every acknowledgement.
    skipping: AtomicUsize,
    /// Entries across both latches, so the per-packet checks cost one
    /// relaxed load while nothing is latched.
    latched: AtomicUsize,
    /// Latch transitions a consumer has not been told about yet.
    stream_terminals: parking_lot::Mutex<Vec<(u64, StreamTerminalCause)>>,
    /// Closed streams' send tails (RPC-04).
    closed_tx: parking_lot::Mutex<ClosedTxTails>,
    /// Monotonic sequence counter for subprotocol control packets
    /// (grants, membership acks, etc.) that don't belong to a
    /// user-opened stream. Using a separate counter keeps control
    /// traffic out of the `streams` map, so a caller who opens a
    /// stream with a numerically-equal id (e.g., `0x0B00`, the
    /// `SUBPROTOCOL_STREAM_WINDOW` constant) can't have their
    /// sequence space polluted by control packets.
    control_tx_seq: AtomicU64,
    /// Per-session cache of the resolved peer `NodeId`.
    ///
    /// Pre-fix [discovery-routing perf #108 in
    /// `docs/internal/performance/net-discovery-routing-analysis.md`] the
    /// inbound dispatcher's RPC hook ran the
    /// `addr_to_node → peers.get → session_id-match → fallback
    /// O(N) peer scan` resolution chain on **every** inbound RPC
    /// packet. The session itself is stable — once we've resolved
    /// `session → node_id` for an established session, that
    /// mapping doesn't change.
    ///
    /// The cache uses `0` as the "unresolved" sentinel — real
    /// `NodeId`s are non-zero in production (`0` is the test /
    /// loopback sentinel that already gets rejected by the
    /// dispatcher's `Some(from_node) else { drop }` guard).
    /// `Relaxed` ordering is enough: a tear in the published
    /// value would only manifest as a re-resolution on the next
    /// packet (which then re-publishes the same value), and the
    /// resolver itself is the source of truth.
    cached_node_id: AtomicU64,
    /// Key for MACing route-hop envelopes this node sends on this
    /// edge. See [`Self::seal_route_hop`].
    route_hop_tx_key: [u8; 32],
    /// Key for verifying route-hop envelopes received on this edge.
    route_hop_rx_key: [u8; 32],
    /// This edge's outbound hop sequence — separate from the packet
    /// AEAD counter by design.
    route_hop_tx_seq: AtomicU64,
    /// The incumbency-proof key (NHS-02), derived once from the two
    /// route-hop keys. See [`crate::crypto::rotation_key`].
    rotation_key: [u8; 32],
    /// The peer said, in the handshake that created this session, that it
    /// answers incumbency probes (NHS-02). Set once: routed installs set it
    /// before the session is published, direct and RTC installs right
    /// after.
    peer_answers_probe: AtomicBool,
    /// See [`Self::set_lease`].
    lease: std::sync::OnceLock<Box<dyn std::any::Any + Send + Sync>>,
    /// Sliding replay window over inbound hop sequences.
    ///
    /// Lock-free single-writer state, not a mutex: the production
    /// protected-ingress path is single-consumer (one receive loop,
    /// synchronous dispatch), so admission never contends there, and
    /// the ordinary path pays no locking. A second concurrent caller
    /// — only reachable by breaking that ownership rule — is refused
    /// immediately and its packet dropped
    /// ([`crate::route_hop::RouteHopError::Contended`]).
    route_hop_replay: SharedHopReplayWindow,
}

/// Sentinel `stream_id` used in the header of subprotocol control
/// packets (credit grants, etc.). Chosen at the top of the u64
/// range so it cannot collide with practical user-chosen ids or
/// with the output of `stream_id_from_key`. The receiver dispatches
/// these packets by `subprotocol_id`, not `stream_id`, so the
/// sentinel is purely there to keep sender-side per-stream state
/// clean.
pub const CONTROL_STREAM_ID: u64 = u64::MAX;

/// A per-session `DashMap`.
///
/// `DashMap::new()` sizes its shard count from the host's CPU count
/// (four per CPU, as cache-padded locks): 8 KiB per map on a 32-thread
/// host, two maps per session. The retransmit tick locks every shard of
/// every session each 25 ms, streams or none, so the count is what a tick
/// costs. It is 16, what a 4-CPU host gets by default: only the threads
/// sending to this one peer share the map. Under `compact-buffers`
/// (firmware, one or two cores, one thread driving the node) it is four,
/// the minimum that still shards.
fn session_map<K: Eq + std::hash::Hash, V>() -> DashMap<K, V> {
    const SHARDS: usize = if cfg!(feature = "compact-buffers") {
        4
    } else {
        16
    };
    DashMap::with_shard_amount(SHARDS)
}

impl NetSession {
    /// Create a new session from handshake results.
    ///
    /// Carries **no** session binding: a hand-built session has no
    /// establishment its `handshake_binding` could name, and
    /// [`Self::handshake_binding`] reports `None` faithfully. Real
    /// handshakes use [`Self::with_binding`] instead.
    pub fn new(
        keys: SessionKeys,
        peer_addr: PeerAddr,
        pool_size: usize,
        default_reliable: bool,
    ) -> Self {
        let rx_cipher = PacketCipher::new(&keys.rx_key, keys.session_id);

        // Only `thread_local_pool` is constructed with the TX key.
        // Independently constructing a `tx_cipher` and a
        // `packet_pool` with the same key but independent counters
        // would re-open a cross-pool nonce-reuse hazard — see the
        // `tx_key` comment above. The data path uses
        // `thread_local_pool` exclusively.
        let thread_local_pool =
            crate::pool::shared_local_pool(pool_size, &keys.tx_key, keys.session_id);

        // `tx_key` is consumed only by `shared_local_pool` above.
        // Copying it into a struct field would be dead storage and
        // a cross-pool footgun (see the `tx_key` comment on the
        // struct above).
        Self {
            session_id: keys.session_id,
            handshake_binding: None,
            peer_addr,
            rx_cipher,
            streams: session_map(),
            path: Arc::default(),
            reorder_pool: Arc::default(),
            larger_windows: Default::default(),
            path_size: Default::default(),
            inorder_held: AtomicUsize::new(0),
            pieces: Default::default(),
            last_activity: AtomicU64::new(current_timestamp()),
            // The handshake that created the session was itself inbound.
            last_inbound: AtomicU64::new(current_timestamp()),
            answer_owed_since: AtomicU64::new(0),
            answer_within: AtomicU64::new(0),
            thread_local_pool,
            default_reliable,
            active: AtomicBool::new(true),
            receive_lifetime_retired: AtomicBool::new(false),
            stream_epoch_counter: AtomicU64::new(1),
            recently_closed: session_map(),
            peer_created_streams: AtomicUsize::new(0),
            receive_terminals: parking_lot::Mutex::new(Vec::new()),
            send_failed: parking_lot::Mutex::default(),
            recv_failed: Default::default(),
            latched: AtomicUsize::new(0),
            stream_terminals: parking_lot::Mutex::new(Vec::new()),
            fills: parking_lot::Mutex::new(Fills {
                since: SystemClock::now(),
                done: Default::default(),
            }),
            reset_acks: parking_lot::Mutex::new(Vec::new()),
            unacked_resets: parking_lot::Mutex::new(std::collections::HashMap::new()),
            unacked_skips: parking_lot::Mutex::new(std::collections::HashMap::new()),
            skipping: AtomicUsize::new(0),
            closed_tx: parking_lot::Mutex::new(ClosedTxTails::default()),
            control_tx_seq: AtomicU64::new(0),
            cached_node_id: AtomicU64::new(0),
            // Unlike `tx_key`, the route-hop keys ARE retained: a
            // relay MACs every forwarded hop, and a MAC has no
            // nonce-reuse hazard to route around — the sequence is an
            // explicit transcript field, not derived counter state.
            rotation_key: crate::crypto::rotation_key(
                &keys.route_hop_tx_key,
                &keys.route_hop_rx_key,
            ),
            peer_answers_probe: AtomicBool::new(false),
            lease: std::sync::OnceLock::new(),
            route_hop_tx_key: keys.route_hop_tx_key,
            route_hop_rx_key: keys.route_hop_rx_key,
            route_hop_tx_seq: AtomicU64::new(0),
            route_hop_replay: SharedHopReplayWindow::new(),
        }
    }

    /// Create a new session from handshake results **and** the full
    /// Noise handshake hash of that establishment — the additive
    /// binding carriage: [`Self::new`] plus the value
    /// `NoiseHandshake::into_session_keys_with_binding` returned
    /// beside the keys, stored where [`Self::handshake_binding`] and
    /// `MeshNode::peer_session_binding` read it back.
    ///
    /// Stored verbatim, not re-derived: it is the channel binding
    /// both endpoints computed over this establishment and nothing
    /// else, so a re-handshake carries a different binding by
    /// construction.
    pub fn with_binding(
        keys: SessionKeys,
        handshake_hash: [u8; 32],
        peer_addr: PeerAddr,
        pool_size: usize,
        default_reliable: bool,
    ) -> Self {
        let mut session = Self::new(keys, peer_addr, pool_size, default_reliable);
        session.handshake_binding = Some(handshake_hash);
        session
    }

    /// Wrap `inner` in an authenticated route-hop envelope for this
    /// edge, writing into a caller-owned buffer
    /// (SUBNET_AUTH_PLAN.md D6).
    ///
    /// The sequence is this edge's own, independent of the packet
    /// AEAD counter, so hop accounting can never disturb the
    /// end-to-end session being carried.
    ///
    /// This is the form the forwarding path uses: the buffer belongs
    /// to the forwarder and is reused across packets, so relaying does
    /// not allocate. Size it with
    /// [`route_hop::sealed_len`](crate::route_hop::sealed_len).
    ///
    /// A too-small buffer is refused *before* a sequence is taken —
    /// burning one on a local sizing mistake would open a gap in this
    /// edge's sequence space for no reason.
    pub fn seal_route_hop_into(
        &self,
        out: &mut [u8],
        header: &crate::route_codec::RoutingHeader,
        inner: &[u8],
    ) -> Result<usize, crate::route_hop::RouteHopError> {
        if out.len() < crate::route_hop::sealed_len(inner.len()) {
            return Err(crate::route_hop::RouteHopError::BufferTooSmall);
        }
        let seq = self.route_hop_tx_seq.fetch_add(1, Ordering::Relaxed);
        crate::route_hop::seal_into(
            out,
            &self.route_hop_tx_key,
            self.session_id,
            seq,
            header,
            inner,
        )
    }

    /// Allocating form of [`Self::seal_route_hop_into`], for callers
    /// off the forwarding path.
    pub fn seal_route_hop(
        &self,
        header: &crate::route_codec::RoutingHeader,
        inner: &[u8],
    ) -> Vec<u8> {
        let seq = self.route_hop_tx_seq.fetch_add(1, Ordering::Relaxed);
        crate::route_hop::seal(&self.route_hop_tx_key, self.session_id, seq, header, inner)
    }

    /// Verify an inbound route-hop envelope and admit its sequence
    /// exactly once.
    ///
    /// Returns the opened hop on success. A bad tag is rejected before
    /// the replay window is touched, so a forged packet cannot burn a
    /// sequence slot the legitimate peer still needs.
    pub fn open_route_hop<'a>(
        &self,
        buf: &'a [u8],
    ) -> Result<crate::route_hop::OpenedHop<'a>, crate::route_hop::RouteHopError> {
        let opened = crate::route_hop::open(&self.route_hop_rx_key, buf)?;
        self.route_hop_replay.admit(opened.hop_sequence)?;
        Ok(opened)
    }

    /// Read the cached peer `NodeId` resolution. Returns `None`
    /// until the dispatcher's first resolution call publishes a
    /// value via [`Self::cache_node_id`]. See the field doc for
    /// the perf rationale.
    #[inline]
    pub fn cached_node_id(&self) -> Option<u64> {
        match self.cached_node_id.load(Ordering::Relaxed) {
            0 => None,
            n => Some(n),
        }
    }

    /// Publish the resolved peer `NodeId` for subsequent calls.
    /// Idempotent — concurrent first-resolution callers all write
    /// the same value (the resolver is deterministic for a given
    /// `session_id`), so a `store` over an existing identical value
    /// is correct. Callers should pass non-zero `node_id`; `0` is
    /// the reserved "unresolved" sentinel and is a no-op.
    #[inline]
    pub fn cache_node_id(&self, node_id: u64) {
        if node_id != 0 {
            self.cached_node_id.store(node_id, Ordering::Relaxed);
        }
    }

    /// Allocate the next sequence number for a subprotocol control
    /// packet. Uses a session-level counter separate from any
    /// user stream's sequence space — see `CONTROL_STREAM_ID`.
    #[inline]
    pub fn next_control_tx_seq(&self) -> u64 {
        self.control_tx_seq.fetch_add(1, Ordering::Relaxed)
    }

    /// Allocate a unique epoch for a freshly-created stream.
    ///
    /// Monotonic **within one session** — a stream closed and reopened
    /// on the same session gets a new epoch, which is how stale
    /// `Stream` handles, `TxSlotGuard`s and `ControlDebitGuard`s are
    /// kept off a different lifetime of the same `stream_id` *on that
    /// session*.
    ///
    /// Every creation path allocates one, **including the implicit
    /// ones** ([`Self::implicit_stream_state`]). An implicit stream is
    /// exactly as replaceable as an explicitly opened one — its id is
    /// derived from a channel or a subprotocol, so close+recreate
    /// under the same id is the normal case — and when implicit
    /// creation left the epoch at a shared sentinel, a predecessor's
    /// uncommitted `ControlDebitGuard` passed the equality check
    /// against its *successor* and refunded the successor's committed
    /// bytes plus its sequence (Kyra R3-5).
    ///
    /// It says nothing across sessions. The counter restarts at 1 for
    /// every `NetSession`, so the first stream of a successor session
    /// carries the same epoch as the first stream of the session it
    /// replaced. A handle is therefore only safe to resolve after its
    /// recorded session incarnation has been matched against
    /// [`Self::session_id`] — which is what
    /// [`Self::try_acquire_tx_credit_for_lifetime`] requires and
    /// `MeshNode::send_on_stream` / `close_stream` check before they
    /// touch any stream state.
    #[inline]
    fn next_stream_epoch(&self) -> u64 {
        self.stream_epoch_counter.fetch_add(1, Ordering::Relaxed)
    }

    /// Build the `StreamState` for an **implicit** creation: a control
    /// producer or an arriving packet touching a `stream_id` nobody
    /// explicitly opened.
    ///
    /// Identical to `StreamState::new(reliable)` except that it
    /// allocates a lifetime id from the same counter
    /// `open_stream_full` uses. See [`Self::next_stream_epoch`] for
    /// why sharing one sentinel across implicit lifetimes is not an
    /// ownership identity.
    #[inline]
    fn implicit_stream_state(&self, stream_id: u64, reliable: bool, window: u32) -> StreamState {
        self.continue_closed(
            stream_id,
            StreamState::new_full_with_epoch(reliable, 1, window, self.next_stream_epoch()),
        )
    }

    /// Continue a closed predecessor's send half on its successor (RPC-04).
    /// Every stream of this session is created through here, so this is also
    /// where it joins the session's [`Path`].
    ///
    /// A peer that kept its receive stream holds that predecessor's
    /// frontier, so a successor restarting at sequence 0 had every packet
    /// acknowledged as a duplicate and never delivered. Continuing the
    /// sequence space is correct for every receiver: one that kept its
    /// stream delivers in order, and a fresh one is told where reliability
    /// begins — the successor's boundary is unclaimed, so its first
    /// reliable packet states it. The ledger continues too, and
    /// [`StreamState::apply_grant`] rebases it once if the receiver turns out
    /// to be fresh. The grant quarantine is lifted for the id: a grant names
    /// a sequence, which tells there whether it is a predecessor's.
    ///
    /// The receive half goes on too, wherever the peer is by now. One that
    /// started over waited for all that the predecessor had delivered.
    fn continue_closed(&self, stream_id: u64, mut state: StreamState) -> StreamState {
        state.join_path(&self.path);
        state.inorder.get_mut().pool = Arc::clone(&self.reorder_pool);
        let tail = {
            let mut closed = self.closed_tx.lock();
            let tail = closed.tails.remove(&stream_id);
            if tail.is_some() {
                closed.order.retain(|id| *id != stream_id);
            }
            tail
        };
        if let Some((sent, received, unkept)) = tail {
            state.continue_receiving(received);
            *state.tx_starts_at.get_mut() = sent.next_seq;
            *state.unkept.get_mut() = unkept;
            state.continue_from(sent);
            self.recently_closed.remove(&stream_id);
        }
        state
    }

    /// A grant for a stream that is not open. If one with this id was closed,
    /// what it had on its way has arrived, and does not count against the one
    /// opened next.
    pub fn note_late_grant(&self, grant: &StreamWindow) {
        if let Some(tail) = self.closed_tx.lock().tails.get_mut(&grant.stream_id) {
            tail.0.note_grant(grant.total_consumed, grant.ack_seq);
        }
    }

    /// Take a stream out if it is there and `chosen`. What it leaves for a
    /// successor is stored before another can be created.
    fn remove_stream(
        &self,
        stream_id: u64,
        chosen: impl FnOnce(&StreamState) -> bool,
    ) -> Option<StreamState> {
        let dashmap::mapref::entry::Entry::Occupied(stream) = self.streams.entry(stream_id) else {
            return None;
        };
        if !chosen(stream.get()) {
            return None;
        }
        stream.get().deactivate();
        self.recently_closed.insert(stream_id, SystemClock::now());
        self.retire_halves(stream_id, stream.get());
        Some(stream.remove())
    }

    /// Whatever a removed stream leaves (RPC-04). Of its receive half, where it
    /// stopped. Of its send half, its tail for
    /// a successor, and — when it still had reliable data unacknowledged —
    /// the latch and the `StreamReset` that say its send half gave up. A
    /// receiver that kept its stream holds a reliable hole above a final
    /// boundary, and no successor's sequences can fill it.
    ///
    /// The same goes for a give-up that no tick has told the peer of yet
    /// ([`Self::abandon_stream_send`]): its flag goes with the stream.
    fn retire_halves(&self, stream_id: u64, state: &StreamState) {
        if state.with_reliability(|r| r.take_failed() || r.has_outstanding()) {
            self.latch_send_failed(stream_id);
            self.note_receive_terminal(stream_id);
        }
        let tail = (state.tail(), state.rx_tail(), state.unkept_tail());
        let mut closed = self.closed_tx.lock();
        if closed.tails.insert(stream_id, tail).is_none() {
            closed.order.push_back(stream_id);
        }
        while closed.tails.len() > MAX_CLOSED_TX_TAILS {
            let Some(oldest) = closed.order.pop_front() else {
                break;
            };
            closed.tails.remove(&oldest);
            closed.evicted += 1;
        }
    }

    /// Closed send tails dropped by the [`MAX_CLOSED_TX_TAILS`] bound.
    pub fn closed_tx_evictions(&self) -> u64 {
        self.closed_tx.lock().evicted
    }

    /// Latch `stream_id`'s send half failed (WIRE-12). `true` the first
    /// time, which also queues the one terminal record a consumer is owed.
    pub fn latch_send_failed(&self, stream_id: u64) -> bool {
        let new = self.send_failed.lock().insert(stream_id, None).is_none();
        if new {
            self.latched.fetch_add(1, Ordering::AcqRel);
            self.stream_terminals
                .lock()
                .push((stream_id, StreamTerminalCause::SendFailed));
        }
        new
    }

    /// Latch `stream_id`'s receive half abandoned (WIRE-11). `true` the
    /// first time, which also queues the one terminal record. Call it before
    /// [`Self::reset_rx_stream`], which forgets how far the half had come.
    pub fn latch_recv_failed(&self, stream_id: u64) -> bool {
        let end = self.rx_end(stream_id);
        let new = match self.recv_failed.lock().entry(stream_id) {
            std::collections::hash_map::Entry::Vacant(half) => {
                half.insert(end);
                true
            }
            std::collections::hash_map::Entry::Occupied(_) => false,
        };
        if new {
            self.latched.fetch_add(1, Ordering::AcqRel);
            self.stream_terminals
                .lock()
                .push((stream_id, StreamTerminalCause::ReceiveAbandoned));
        }
        new
    }

    /// The peer reset its send half: the fresh receive half the receive
    /// latch was waiting for. `true` when a latch was cleared.
    pub fn clear_recv_failed(&self, stream_id: u64) -> bool {
        let cleared = self.recv_failed.lock().remove(&stream_id).is_some();
        if cleared {
            self.latched.fetch_sub(1, Ordering::AcqRel);
        }
        cleared
    }

    /// Whether `stream_id`'s send half is latched failed.
    #[inline]
    pub fn is_send_failed(&self, stream_id: u64) -> bool {
        self.latched.load(Ordering::Acquire) != 0
            && self.send_failed.lock().contains_key(&stream_id)
    }

    /// Whether `stream_id`'s receive half is latched abandoned.
    #[inline]
    pub fn is_recv_failed(&self, stream_id: u64) -> bool {
        self.latched.load(Ordering::Acquire) != 0
            && self.recv_failed.lock().contains_key(&stream_id)
    }

    /// Whether `stream_id`'s receive half is latched abandoned and stays so with
    /// this packet, which is then to be dropped.
    ///
    /// `unreliable` is for a packet that carries events of the application and
    /// not the reliable flag. A sender that is reliable flags all of those, so
    /// one that lies past everything the half had accepted, of which at least
    /// one was reliable, says that the sender has closed the stream and opened it
    /// again as fire-and-forget. It will not reset what it did not keep. The
    /// reader has been told of the break, and nothing below is waited for: the
    /// half goes on with this packet. A late one from before the break lies
    /// below.
    pub fn refuses_packet(&self, stream_id: u64, seq: u64, unreliable: bool) -> bool {
        if self.latched.load(Ordering::Acquire) == 0 {
            return false;
        }
        {
            let mut failed = self.recv_failed.lock();
            let Some(end) = failed.get(&stream_id) else {
                return false;
            };
            if !unreliable || seq < *end || seq >= ReliableStream::SEQUENCE_END {
                return true;
            }
            failed.remove(&stream_id);
        }
        self.latched.fetch_sub(1, Ordering::AcqRel);
        self.receive_from(stream_id, seq);
        false
    }

    /// The first sequence past all that `stream_id`'s receive half accepted,
    /// open or closed.
    pub fn rx_end(&self, stream_id: u64) -> u64 {
        if let Some(state) = self.streams.get(&stream_id) {
            return state.with_reliability(|r| r.rx_end());
        }
        let closed = self.closed_tx.lock();
        closed.tails.get(&stream_id).map_or(0, |t| t.1.next_seq)
    }

    /// Nothing below `seq` is waited for any more, whether `stream_id` is open
    /// or is opened by the packet with it.
    pub fn receive_from(&self, stream_id: u64, seq: u64) {
        if let Some(state) = self.streams.get(&stream_id) {
            if state.with_reliability(|r| r.concede_rx_below(seq)) {
                state.end_rx_lifetime_at(seq);
                self.forget_held_below(&state, seq);
            }
        } else if let Some(tail) = self.closed_tx.lock().tails.get_mut(&stream_id) {
            if seq >= tail.1.next_seq {
                (tail.1.next_seq, tail.1.arrivals) = (seq, None);
            }
        }
    }

    /// The first sequence `stream_id` may still send: where a receiver that
    /// lost what came before continues. The peer will be told so, and from
    /// now on no send that is cancelled hands a lower one back.
    fn reset_tx_seq(&self, stream_id: u64) -> u64 {
        let of_open = || Some(self.streams.get(&stream_id)?.note_tx_reset());
        let of_closed = || Some(self.closed_tx.lock().tails.get(&stream_id)?.0.next_seq);
        // Once more, as opening it again in between takes the closed one away.
        of_open().or_else(of_closed).or_else(of_open).unwrap_or(0)
    }

    /// The reset that says this side gave up on what it sent on `stream_id`
    /// so far. Call it once admission refuses the stream, so that no sequence
    /// is handed out after the one it names.
    pub fn stream_reset(&self, stream_id: u64) -> StreamReset {
        StreamReset {
            stream_id,
            resume_at: self.reset_tx_seq(stream_id),
        }
    }

    /// Send the peer [`Self::stream_reset`] until it acknowledges: from now
    /// on [`Self::take_due_resets`] hands it out.
    pub fn begin_stream_reset(&self, stream_id: u64) {
        let resume_at = self.reset_tx_seq(stream_id);
        self.unacked_resets.lock().insert(
            stream_id,
            UnackedReset {
                resume_at,
                due: SystemClock::now(),
                gap: RESET_REPEAT,
            },
        );
    }

    /// The resets to send now, first copies and repeats alike.
    pub fn take_due_resets(&self) -> Vec<StreamReset> {
        let mut unacked = self.unacked_resets.lock();
        if unacked.is_empty() {
            return Vec::new();
        }
        let now = SystemClock::now();
        unacked
            .iter_mut()
            .filter(|(_, reset)| now >= reset.due)
            .map(|(&stream_id, reset)| {
                reset.due = now + reset.gap;
                reset.gap = (reset.gap * 2).min(RESET_REPEAT_MAX);
                StreamReset {
                    stream_id,
                    resume_at: reset.resume_at,
                }
            })
            .collect()
    }

    /// Nobody waits any more for the packet that was sent on `stream_id` with
    /// just `event`, this very buffer. It is not sent again, and if it seems to
    /// be lost, what was sent after it does not wait for it: from then on
    /// [`Self::take_due_skips`] tells the peer. Returns `false`, and does
    /// nothing, if it is known to have arrived.
    ///
    /// It may have arrived even so. `then` is for that case: it is to be sent
    /// once the peer has the packet or skipped it ([`Self::take_after_skip`]).
    pub fn withdraw(&self, stream_id: u64, event: &Bytes, then: Bytes) -> bool {
        let Some(state) = self.streams.get(&stream_id) else {
            return false;
        };
        let Some(seq) = state.with_reliability(|r| r.withdraw(event)) else {
            return false;
        };
        let resume_at = state.skip_withdrawn();
        drop(state);
        let mut skips = self.unacked_skips.lock();
        let skip = skips.entry(stream_id).or_insert_with(|| UnackedSkip {
            resume_at: 0,
            due: SystemClock::now(),
            gap: SKIP_REPEAT,
            then: Default::default(),
        });
        skip.resume_at = skip.resume_at.max(resume_at.unwrap_or(0));
        if skip.then.len() >= MOST_AFTER_SKIP {
            skip.then.pop_front();
        }
        skip.then.push_back((seq, then));
        self.skipping.store(skips.len(), Ordering::Release);
        true
    }

    /// The skips to send now, first copies and repeats alike.
    pub fn take_due_skips(&self) -> Vec<StreamReset> {
        if self.skipping.load(Ordering::Acquire) == 0 {
            return Vec::new();
        }
        let now = SystemClock::now();
        let mut due = Vec::new();
        let mut skips = self.unacked_skips.lock();
        skips.retain(|&stream_id, skip| {
            // With a closed stream goes everything that was sent on it.
            let Some(state) = self.streams.get(&stream_id) else {
                return false;
            };
            skip.resume_at = skip.resume_at.max(state.skip_withdrawn().unwrap_or(0));
            if skip.resume_at > 0 && now >= skip.due {
                skip.due = now + skip.gap;
                skip.gap = (skip.gap * 2).min(SKIP_REPEAT_MAX);
                due.push(StreamReset {
                    stream_id,
                    resume_at: skip.resume_at,
                });
            }
            true
        });
        self.skipping.store(skips.len(), Ordering::Release);
        due
    }

    /// The skip to answer a NACK with that asks for what was withdrawn.
    pub fn skip_for_nack(&self, nack: &StreamNack) -> Option<StreamReset> {
        if self.skipping.load(Ordering::Acquire) == 0 {
            return None;
        }
        let skips = self.unacked_skips.lock();
        let resume_at = skips.get(&nack.stream_id)?.resume_at;
        (nack.next_expected < resume_at).then_some(StreamReset {
            stream_id: nack.stream_id,
            resume_at,
        })
    }

    /// The peer acknowledged something on `stream_id`: what was to be sent once it
    /// has got or skipped what it has now.
    pub fn take_after_skip(&self, stream_id: u64) -> Vec<Bytes> {
        if self.skipping.load(Ordering::Acquire) == 0 {
            return Vec::new();
        }
        let mut skips = self.unacked_skips.lock();
        let (Some(skip), Some(state)) = (skips.get_mut(&stream_id), self.streams.get(&stream_id))
        else {
            return Vec::new();
        };
        let frontier = state.with_reliability(|r| r.ack_frontier().unwrap_or(0));
        drop(state);
        // In the order they were withdrawn, which is not quite that of the stream.
        let mut now = Vec::new();
        skip.then.retain(|(seq, then)| {
            let done = *seq < frontier;
            if done {
                now.push(then.clone());
            }
            !done
        });
        if skip.then.is_empty() && frontier >= skip.resume_at {
            skips.remove(&stream_id);
            self.skipping.store(skips.len(), Ordering::Release);
        }
        now
    }

    /// The peer will not send what is missing below `skip.resume_at`: go on from
    /// there. What was held behind it can be released now, and the caller asks
    /// for it ([`Self::take_in_order_frame`]). Returns what to acknowledge it
    /// with, the bytes consumed and the next sequence expected, also for a
    /// repeat. `None` for one that names a sequence no stream can have, or a
    /// stream that this side gave up on.
    pub fn apply_stream_skip(&self, skip: StreamReset) -> Option<(u64, u64)> {
        if skip.resume_at > ReliableStream::SEQUENCE_END || self.is_recv_failed(skip.stream_id) {
            return None;
        }
        // Created if unknown: all that was sent on it may be what was lost.
        let state = self.get_or_create_stream_for_packet(skip.stream_id, true, None);
        let ack_seq = state.with_reliability(|r| {
            r.concede_rx_below(skip.resume_at);
            r.rx_grant_seq()
        });
        Some((state.rx_credit().consumed(), ack_seq))
    }

    /// The peer applied a reset. A stream opened with
    /// [`Self::resume_after_reset`] sends again from here; any other stays
    /// failed for this session (WIRE-12). An acknowledgement of anything but
    /// the reset awaited is ignored.
    ///
    /// It says nothing of what was sent since the reset, which a stream that
    /// only stopped receiving may have done: that stays as it is, and so does
    /// a failure since. What was sent before is written off, whether the
    /// stream is marked or not: the receiver will never report it, and a
    /// stream that goes on would send with a smaller window from then on. One
    /// that stays failed is left as it is.
    pub fn on_stream_reset_ack(&self, ack: StreamResetAck) {
        {
            let mut unacked = self.unacked_resets.lock();
            if unacked
                .get(&ack.stream_id)
                .is_none_or(|reset| reset.resume_at != ack.resume_at)
            {
                return;
            }
            unacked.remove(&ack.stream_id);
        }
        if let Some(told) = self.send_failed.lock().get_mut(&ack.stream_id) {
            *told = Some(ack.resume_at);
        }
        if let Some(state) = self.streams.get(&ack.stream_id) {
            self.resume_send(ack.stream_id, &state, ack.resume_at);
        }
    }

    /// Let the send half go on at `resume_at`, as the peer does, if it has not
    /// failed or may go on after a failure.
    fn resume_send(&self, stream_id: u64, state: &StreamState, resume_at: u64) {
        let marked = state.resumes.load(Ordering::Acquire);
        if !marked && self.is_send_failed(stream_id) {
            return;
        }
        if state.resume_send(resume_at, marked)
            && self.send_failed.lock().remove(&stream_id).is_some()
        {
            self.latched.fetch_sub(1, Ordering::AcqRel);
        }
    }

    /// Let `stream_id` go on after a failure instead of staying failed for the
    /// session. For streams that carry independent messages of many calls,
    /// where one lost stretch must not cost every later one. Whoever reads
    /// such a stream has to be told what a reset lost.
    ///
    /// If the peer acknowledged the reset before this, the stream goes on now:
    /// it may have been closed with something unacknowledged, and is only
    /// opened again.
    pub fn resume_after_reset(&self, stream_id: u64) {
        let Some(state) = self.streams.get(&stream_id) else {
            return;
        };
        state.resumes.store(true, Ordering::Release);
        if self.latched.load(Ordering::Acquire) != 0 {
            let told = self.send_failed.lock().get(&stream_id).copied();
            if let Some(resume_at) = told.flatten() {
                self.resume_send(stream_id, &state, resume_at);
            }
        }
    }

    /// The peer gave up on everything below `reset.resume_at`: continue
    /// there, without touching what this side sends. Every copy is owed an
    /// acknowledgement ([`Self::take_reset_acks`]). Returns whether this
    /// reset is new, which a repeat of the last one is not, nor a late copy of
    /// an earlier one. Only a new one does more than that.
    ///
    /// What the peer sent from there on may have overtaken the reset. It is
    /// held, and can be released now: the caller asks for it
    /// ([`Self::take_in_order_frame`]).
    ///
    /// One that names a sequence no stream can have
    /// ([`ReliableStream::SEQUENCE_END`]) is ignored, and not acknowledged:
    /// the stream could not go on from there.
    pub fn apply_stream_reset(&self, reset: StreamReset) -> bool {
        if reset.resume_at > ReliableStream::SEQUENCE_END {
            return false;
        }
        // Created if unknown: every packet of a new stream may be what was
        // lost, and a receiver starting at zero would ask for them forever.
        // As a fire-and-forget one: whether what follows is reliable, and so to
        // be waited for, is for its packets to say.
        let state = self.get_or_create_stream_for_packet(reset.stream_id, false, None);
        // Not "did that skip anything": a sender can give up right after all
        // it sent has arrived, and its reader still has to be told.
        let new = state
            .rx_reset_at
            .try_update(Ordering::AcqRel, Ordering::Acquire, |last| {
                (last == u64::MAX || last < reset.resume_at).then_some(reset.resume_at)
            })
            .is_ok();
        if new && state.with_reliability(|r| r.concede_rx_below(reset.resume_at)) {
            state.end_rx_lifetime_at(reset.resume_at);
            let discarded = self.forget_held_below(&state, reset.resume_at);
            if discarded > 0 {
                tracing::warn!(
                    stream_id = format!("{:#x}", reset.stream_id),
                    discarded,
                    "stream reset: the sender gave up on a gap, so arrivals held \
                     behind it can never be delivered in order"
                );
            }
        }
        drop(state);
        if new {
            // One from before the half failed, which a receiver that had
            // forgotten the stream takes for new, does not say what is lost.
            let failed = self.recv_failed.lock().get(&reset.stream_id).copied();
            if failed.is_some_and(|end| end <= reset.resume_at) {
                self.clear_recv_failed(reset.stream_id);
            }
        }
        let ack = StreamResetAck {
            stream_id: reset.stream_id,
            resume_at: reset.resume_at,
        };
        let mut owed = self.reset_acks.lock();
        if !owed.contains(&ack) {
            owed.push(ack);
        }
        new
    }

    /// The acknowledgements to send the peer now.
    pub fn take_reset_acks(&self) -> Vec<StreamResetAck> {
        std::mem::take(&mut *self.reset_acks.lock())
    }

    /// Take the latch transitions not yet reported: each stream and cause
    /// once.
    pub fn take_stream_terminals(&self) -> Vec<(u64, StreamTerminalCause)> {
        std::mem::take(&mut *self.stream_terminals.lock())
    }

    /// Get the session ID
    #[inline]
    pub fn session_id(&self) -> u64 {
        self.session_id
    }

    /// The full Noise handshake hash binding this session's
    /// establishment — the session binding — or `None` when the
    /// session carries none (hand-built via [`Self::new`]). See
    /// [`Self::with_binding`].
    #[inline]
    pub fn handshake_binding(&self) -> Option<[u8; 32]> {
        self.handshake_binding
    }

    /// The tag proving this session's holder is the one asking to
    /// replace it (NHS-02), for a new handshake from
    /// `initiator_node_id` to `responder_node_id`. Only the two ends of
    /// this session can compute it.
    pub fn rotation_tag(
        &self,
        initiator_node_id: u64,
        responder_node_id: u64,
    ) -> [u8; crate::crypto::ROTATION_TAG_SIZE] {
        crate::crypto::rotation_tag(
            &self.rotation_key,
            initiator_node_id,
            responder_node_id,
            self.session_id,
        )
    }

    /// Does `tag`, claimed for `claimed_session_id`, prove incumbency
    /// of THIS session for that handshake (NHS-02)? `false` for a tag
    /// naming another session, of the wrong length, or under another
    /// key. Constant-time in the tag.
    pub fn verify_rotation_tag(
        &self,
        initiator_node_id: u64,
        responder_node_id: u64,
        claimed_session_id: u64,
        tag: &[u8],
    ) -> bool {
        if claimed_session_id != self.session_id {
            return false;
        }
        let expected = self.rotation_tag(initiator_node_id, responder_node_id);
        tag.len() == expected.len() && bool::from(subtle::ConstantTimeEq::ct_eq(&expected[..], tag))
    }

    /// Record that the peer answers incumbency probes (NHS-02): its
    /// handshake for this session said so.
    pub fn set_peer_answers_probe(&self) {
        self.peer_answers_probe.store(true, Ordering::Release);
    }

    /// Have the session keep `lease` for as long as it exists, so that what it
    /// stands for is given back when the last holder drops the session. Only
    /// the first one is kept.
    pub fn set_lease(&self, lease: Box<dyn std::any::Any + Send + Sync>) {
        let _ = self.lease.set(lease);
    }

    /// Does the peer answer incumbency probes on this session (NHS-02)?
    /// `false` for an older peer, which never says it does.
    pub fn peer_answers_probe(&self) -> bool {
        self.peer_answers_probe.load(Ordering::Acquire)
    }

    /// Get the peer address
    #[inline]
    pub fn peer_addr(&self) -> PeerAddr {
        self.peer_addr
    }

    // No `tx_key()` accessor exists — it would be a public
    // footgun with no legitimate callers. Any caller using
    // `session.tx_key()` to construct a fresh `PacketBuilder`
    // would re-introduce a cross-pool nonce-reuse hazard
    // (independent counters under the same ChaCha20-Poly1305 key).
    // All TX-side AEAD operations flow through `thread_local_pool`
    // via `build_heartbeat` and the normal `send_*` paths.

    /// Get the RX cipher
    #[inline]
    pub fn rx_cipher(&self) -> &PacketCipher {
        &self.rx_cipher
    }

    /// Get or create stream state.
    ///
    /// A stream created here is *implicit* — nobody opened it through
    /// the typed handle API — but it still gets a unique lifetime id,
    /// because guards minted against it (notably
    /// [`ControlDebitGuard`]) compare that id before they refund.
    pub fn get_or_create_stream(
        &self,
        stream_id: u64,
    ) -> dashmap::mapref::one::RefMut<'_, u64, StreamState> {
        self.streams.entry(stream_id).or_insert_with(|| {
            self.implicit_stream_state(
                stream_id,
                self.default_reliable,
                DEFAULT_STREAM_WINDOW_BYTES,
            )
        })
    }

    /// Allocate the next TX sequence on `stream_id`, debit
    /// `wire_bytes` against the same stream's send ledger under one
    /// map lookup, and return the debit **bound to the lifetime of
    /// the send it pays for**.
    ///
    /// The control-plane counterpart of the admission path
    /// ([`Self::try_acquire_tx_credit_for_lifetime`], which returns
    /// credit and sequence together for exactly this reason): a
    /// producer that took its sequence from one lookup and its debit
    /// from another could have a close+reopen land in between and
    /// charge the predecessor's ledger for the successor's sequence.
    ///
    /// See [`StreamState::note_tx_bytes_sent`] for why the debit has
    /// no refusal path. `wire_bytes` must be what the *receiver*
    /// charges for the same packet — payload plus fixed per-packet
    /// wire overhead — or the two halves of the ledger drift.
    /// `wire_bytes == 0` allocates the sequence and charges nothing,
    /// for the producers whose frames the receiver does not account.
    ///
    /// The caller MUST [`ControlDebitGuard::commit`] the returned
    /// guard once the transport has accepted the packet. Dropping it
    /// uncommitted is the never-admitted path: the bytes go back and
    /// the sequence is reclaimed. See [`ControlDebitGuard`] for why
    /// accepted-then-lost is deliberately not that path.
    pub fn next_tx_seq_charged(
        self: &Arc<Self>,
        stream_id: u64,
        wire_bytes: u32,
    ) -> ControlDebitGuard {
        let (epoch, seq) = {
            let stream = self.get_or_create_stream(stream_id);
            stream.note_tx_bytes_sent(wire_bytes);
            let seq = stream.next_tx_seq();
            // No send is admitted meanwhile, which could make the stream reliable.
            stream.note_unkept(seq);
            (stream.epoch(), seq)
        };
        ControlDebitGuard {
            session: Arc::clone(self),
            stream_id,
            epoch,
            bytes: wire_bytes,
            seq,
            active: true,
        }
    }

    /// Like [`Self::get_or_create_stream`], but the receiver-side stream
    /// is made reliable when the arriving packet is `RELIABLE`-flagged
    /// — the sender's reliability is a property of the traffic, not of
    /// the receiver's `default_reliable`. Without this the receive
    /// stream is `FireAndForget` and never builds a NACK, so a
    /// reliable sender's lost packets are unrecoverable.
    ///
    /// This holds for an **existing** stream too, not only at
    /// first-touch: a channel's publish stream id is derived from the
    /// channel, so fire-and-forget and reliable traffic to one
    /// channel share one id, and whichever arrived first used to pin
    /// the mode for the session's lifetime. See
    /// [`StreamState::ensure_reliable`] — the upgrade is one-way, so
    /// unreliable traffic on a reliable stream changes nothing.
    ///
    /// `mode_boundary` is the arriving packet's stated boundary —
    /// `Some(header.sequence)` exactly when it carries
    /// [`PacketFlags::MODE_BOUNDARY`](crate::protocol::PacketFlags::MODE_BOUNDARY)
    /// — and it is applied HERE, on the one call every receive path
    /// already makes, for two reasons.
    ///
    /// It has to be applied **before** the sequence is offered to
    /// the reliability mode: the boundary decides whether the
    /// sequences below it are a conceded fire-and-forget prefix or a
    /// reliable gap this receiver must keep NACKing, so a boundary
    /// applied afterwards measures the arrival against a cursor it
    /// was about to move.
    ///
    /// And it has to be applied by the **wire**, not by each
    /// receiver. A receive path that promotes with
    /// [`StreamState::ensure_reliable`] alone gets the conservative
    /// ASSUMED boundary — its own contiguous frontier — which names
    /// the sender's last fire-and-forget sequence whenever that
    /// sequence was lost. Nothing can ever rebuild it (its sender
    /// retained no descriptor), so every reliable arrival above it
    /// is held behind a permanent hole, the cumulative ack never
    /// advances, and the sender's retransmits exhaust into a typed
    /// stream failure on a stream that lost nothing reliable. That
    /// was live: the native core promoted here and dropped the
    /// signal on the floor, because the boundary was applied by one
    /// caller instead of by the call they share.
    pub fn get_or_create_stream_for_packet(
        &self,
        stream_id: u64,
        reliable: bool,
        mode_boundary: Option<u64>,
    ) -> dashmap::mapref::one::RefMut<'_, u64, StreamState> {
        self.get_or_create_stream_for_packet_with_window(
            stream_id,
            reliable,
            mode_boundary,
            DEFAULT_STREAM_WINDOW_BYTES,
        )
    }

    /// [`Self::get_or_create_stream_for_packet`] for a packet that says what
    /// window its stream is to have. A window is fixed when the stream is
    /// created, and the packet creates it before anyone can open it.
    pub fn get_or_create_stream_for_packet_with_window(
        &self,
        stream_id: u64,
        reliable: bool,
        mode_boundary: Option<u64>,
        window: u32,
    ) -> dashmap::mapref::one::RefMut<'_, u64, StreamState> {
        let stream = self.streams.entry(stream_id).or_insert_with(|| {
            self.peer_created_streams.fetch_add(1, Ordering::Relaxed);
            self.implicit_stream_state(stream_id, reliable, window)
        });
        match mode_boundary {
            // A stated boundary promotes as well as places: it is
            // the sender saying "reliable from here", which is
            // strictly more than `ensure_reliable` would have
            // inferred from the flag alone.
            Some(boundary) => {
                stream.ensure_reliable_at(boundary);
            }
            None if reliable => {
                stream.ensure_reliable();
            }
            None => {}
        }
        stream
    }

    /// The packets `stream_id` is waiting out a timeout backoff on, to
    /// resend beside the fresh packet the caller just sent on it (see
    /// `ReliabilityMode::take_backed_off`). Empty for an unknown or
    /// unreliable stream, or within one RTO of the last such resend.
    pub fn take_backed_off_resends(&self, stream_id: u64) -> Vec<Arc<RetransmitDescriptor>> {
        self.try_stream(stream_id)
            .map(|stream| stream.with_reliability(|r| r.take_backed_off()))
            .unwrap_or_default()
    }

    /// Say whether what carries this session's packets repairs its own
    /// losses all the way to the peer, as a browser's reliable DataChannel
    /// does. Then a timeout waits seconds before it sends a packet again. A
    /// session that is relayed onward has no such carrier.
    pub fn set_reliable_carrier(&self, reliable: bool) {
        self.path.set_reliable_carrier(reliable);
    }

    /// Collect retransmit descriptors for every reliable stream whose
    /// oldest unacked packet has exceeded its RTO. Drives the timeout
    /// backstop (STREAM_RETRANSMIT D-4) that recovers tail loss — the
    /// last packets dropped, with no later arrival to trigger a
    /// receiver NACK. Each call advances the per-packet retry clock, so
    /// a descriptor isn't re-emitted until another RTO elapses, and a
    /// packet past `max_retries` is dropped from the window. See
    /// [`Self::take_backed_off_resends`] for the resend that rides a
    /// fresh packet instead.
    pub fn collect_timed_out_retransmits(&self) -> Vec<Arc<RetransmitDescriptor>> {
        let mut out = Vec::new();
        for entry in self.streams.iter() {
            let mut due = entry.value().with_reliability(|r| r.get_timed_out());
            out.append(&mut due);
        }
        out
    }

    /// Every stream's newest packet whose acknowledgement is late, to be sent
    /// once more: see [`ReliabilityMode::take_tail_probe`].
    pub fn collect_tail_probes(&self) -> Vec<Arc<RetransmitDescriptor>> {
        if self.path.in_flight() == 0 {
            return Vec::new();
        }
        let streams = self.streams.iter();
        streams
            .filter_map(|entry| entry.value().with_reliability(|r| r.take_tail_probe()))
            .collect()
    }

    /// How many reliable packets this session has sent. Only ever grows.
    pub fn reliable_sends(&self) -> u64 {
        self.path.sends()
    }

    /// Collect the per-stream gap report for every stream that
    /// currently has a gap (H-4 + STREAM_ACK_BATCHING R-4), in ONE
    /// walk taking each stream's reliability lock exactly once.
    ///
    /// The proactive retransmit tick needs two things for a gapped
    /// stream — the legacy NACK and (for capable peers) the positive
    /// SACK ranges — and both derive from the same received-range
    /// index (`build_nack` and `build_ack_ranges` are non-empty under
    /// the identical `has_gaps()` condition). Snapshotting them under
    /// one lock keeps a tick's NACK and SACK for a stream mutually
    /// consistent and halves the tick's per-stream lock/DashMap cost
    /// versus the old two-walk shape (`collect_gap_nacks` +
    /// `collect_ack_ranges`).
    ///
    /// `ranges` is only built when `want_ranges` (the peer advertises
    /// the ack-ranges capability); otherwise it is left empty so a
    /// non-advertising peer pays nothing for the SACK build. Streams
    /// without gaps contribute nothing — the grant's piggybacked
    /// `ack_seq` already covers the contiguous case.
    pub fn collect_gap_reports(&self, want_ranges: bool, max_ranges: usize) -> Vec<GapReport> {
        let mut out = Vec::new();
        for entry in self.streams.iter() {
            let report = entry.value().with_reliability(|r| {
                r.build_nack().map(|nack| {
                    let ranges = if want_ranges {
                        r.build_ack_ranges(max_ranges)
                    } else {
                        Vec::new()
                    };
                    (nack, r.rx_ack_seq(), ranges)
                })
            });
            if let Some((nack, ack_seq, ranges)) = report {
                out.push(GapReport {
                    stream_id: *entry.key(),
                    nack,
                    ack_seq,
                    ranges,
                });
            }
        }
        out
    }

    /// Take-and-clear the "given up" flag across all streams, returning
    /// the ids of streams whose reliable layer exhausted retransmits on
    /// some packet (H-3). The caller signals a reset to the peer so the
    /// receiver fails fast instead of stalling to a timeout.
    pub fn take_failed_stream_ids(&self) -> Vec<u64> {
        let mut out = Vec::new();
        for entry in self.streams.iter() {
            if entry.value().with_reliability(|r| r.take_failed()) {
                out.push(*entry.key());
            }
        }
        out
    }

    /// This side's SEND half of `stream_id` is giving up on purpose: the
    /// next retransmit tick sends the peer a `StreamReset` (the frame
    /// that announces exactly that), so its pending read fails fast.
    /// Returns `false` when no such stream is open.
    pub fn abandon_stream_send(&self, stream_id: u64) -> bool {
        match self.streams.get(&stream_id) {
            Some(stream) => {
                stream.value().with_reliability(|r| r.abandon_send());
                true
            }
            None => false,
        }
    }

    /// Record that `stream_id`'s RECEIVE half ended locally, so the
    /// peer is told instead of waiting on data that will never come
    /// (NR2/NR4).
    ///
    /// Idempotent per stream: a burst of destroyed groups on one
    /// stream is one terminal, exactly as the leaf's receive-half
    /// latch produces one `StreamFailed` per stream rather than one
    /// per group.
    pub fn note_receive_terminal(&self, stream_id: u64) {
        let mut pending = self.receive_terminals.lock();
        if !pending.contains(&stream_id) {
            pending.push(stream_id);
        }
    }

    /// Take-and-clear the receive-half terminals this session owes
    /// its peer. Drained by the retransmit tick, which emits the
    /// `StreamReset` for each.
    pub fn take_receive_terminals(&self) -> Vec<u64> {
        std::mem::take(&mut *self.receive_terminals.lock())
    }

    /// What to send for a peer's NACK: the packets it names that were kept, and
    /// for each that was sent without the reliable flag, and so was not, an
    /// event-less packet with its sequence. The peer then has the sequence and
    /// goes on; nothing is given up on that is on its way or can be sent again.
    ///
    /// Its receive half is reliable, though what was lost was not, if the stream
    /// was closed and opened again as fire-and-forget, or a control frame rides
    /// on a reliable one. So a stream that is closed is answered for as well.
    pub fn answer_nack(&self, nack: &StreamNack) -> Vec<Arc<RetransmitDescriptor>> {
        // Don't resurrect a recently-closed stream's send state.
        let mut out = if self.is_grant_quarantined(nack.stream_id) {
            Vec::new()
        } else {
            let named = NackPayload {
                next_expected: nack.next_expected,
                missing_bitmap: nack.missing_bitmap,
            };
            self.try_stream(nack.stream_id)
                .map(|stream| stream.with_reliability(|r| r.on_nack(&named)))
                .unwrap_or_default()
        };
        let unkept: Vec<u64> = {
            let named = Missing::new(nack.next_expected, nack.missing_bitmap);
            match self.streams.get(&nack.stream_id) {
                Some(stream) => stream.unkept_of(named),
                None => {
                    let mut closed = self.closed_tx.lock();
                    let tail = closed.tails.get_mut(&nack.stream_id);
                    tail.map_or_else(Vec::new, |tail| tail.2.fill(named, 0..0))
                }
            }
        };
        if unkept.is_empty() {
            return out;
        }
        let mut fills = self.fills.lock();
        let now = SystemClock::now();
        if now.saturating_duration_since(fills.since) >= FILL_AGAIN_AFTER {
            fills.since = now;
            fills.done.clear();
        }
        for seq in unkept {
            if fills.done.len() >= MAX_FILLS {
                break;
            }
            if fills.done.insert((nack.stream_id, seq)) {
                out.push(Arc::new(RetransmitDescriptor {
                    seq,
                    stream_id: nack.stream_id,
                    events: Vec::new(),
                    flags: PacketFlags::NONE,
                    fragment: None,
                    header: None,
                }));
            }
        }
        out
    }

    /// Look up stream state without creating it. Returns `None` if the
    /// stream was never opened or has been closed.
    pub fn try_stream(
        &self,
        stream_id: u64,
    ) -> Option<dashmap::mapref::one::Ref<'_, u64, StreamState>> {
        self.streams.get(&stream_id)
    }

    /// Try to acquire `bytes` of send credit on `stream_id` with RAII
    /// refund semantics.
    ///
    /// Returns:
    ///   * [`TxAdmit::Acquired`] with a [`TxSlotGuard`] that refunds
    ///     `bytes` back to `tx_credit_remaining` when dropped —
    ///     including on async cancellation, panic, and early return —
    ///     unless the caller invokes [`TxSlotGuard::commit`] to
    ///     suppress the refund after a successful socket send. This
    ///     is the cure for the credit-leak that a plain "decrement /
    ///     await / maybe-refund" shape would hit when the sending
    ///     future is dropped mid-`.await` (e.g., `tokio::select!`
    ///     cancel).
    ///   * [`TxAdmit::WindowFull`] if `tx_credit_remaining` is below
    ///     `bytes`. `backpressure_events` has already been bumped.
    ///   * [`TxAdmit::StreamClosed`] if the stream isn't registered
    ///     (never opened, closed, or idle-evicted).
    pub fn try_acquire_tx_credit_guard(self: &Arc<Self>, stream_id: u64, bytes: u32) -> TxAdmit {
        self.try_acquire_tx_credit_inner(stream_id, None, bytes)
    }

    /// Like [`Self::try_acquire_tx_credit_guard`], but admits only for
    /// one exact stream lifetime: the caller's `session_id` must be
    /// this session's own incarnation, and the live `StreamState`'s
    /// epoch must equal `expected_epoch`.
    ///
    /// Both halves are needed and neither implies the other. The epoch
    /// catches a close+reopen *within* one session; the session id
    /// catches a handle minted against a session that has since been
    /// replaced — whose first stream reuses epoch 1 and would
    /// otherwise admit here (see `next_stream_epoch`, private).
    ///
    /// Use from the typed-handle `send_on_stream` path.
    pub fn try_acquire_tx_credit_for_lifetime(
        self: &Arc<Self>,
        stream_id: u64,
        session_id: u64,
        expected_epoch: u64,
        bytes: u32,
    ) -> TxAdmit {
        if session_id != self.session_id {
            return TxAdmit::SessionSuperseded;
        }
        self.try_acquire_tx_credit_inner(stream_id, Some(expected_epoch), bytes)
    }

    /// Like [`Self::try_acquire_tx_credit_guard`], but additionally
    /// rejects the admission if the live `StreamState`'s epoch
    /// differs from `expected_epoch`.
    ///
    /// **Epoch-only, and therefore unfenced against peer
    /// replacement.** The epoch counter restarts at 1 for every
    /// session incarnation, so a successor's first stream carries
    /// exactly the epoch the predecessor's first stream carried and
    /// admits here. Callers that hold the session incarnation their
    /// handle was minted against want
    /// [`Self::try_acquire_tx_credit_for_lifetime`], which checks
    /// both halves; this entrypoint is retained for callers
    /// addressing whatever lifetime is current under `stream_id`.
    pub fn try_acquire_tx_credit_matching_epoch(
        self: &Arc<Self>,
        stream_id: u64,
        expected_epoch: u64,
        bytes: u32,
    ) -> TxAdmit {
        self.try_acquire_tx_credit_inner(stream_id, Some(expected_epoch), bytes)
    }

    #[expect(
        clippy::expect_used,
        reason = "seq is set Some on every code path that reaches the Acquired branch; the if-admitted flow guarantees this"
    )]
    fn try_acquire_tx_credit_inner(
        self: &Arc<Self>,
        stream_id: u64,
        expected_epoch: Option<u64>,
        bytes: u32,
    ) -> TxAdmit {
        // Look up the stream and do admission + sequence allocation
        // under ONE DashMap lookup. Splitting these into two lookups
        // would allow a close+reopen race in between — credit would
        // debit the old state while the sequence came from the new
        // state, cross-contaminating accounting across lifetimes and
        // defeating the epoch guard.
        //
        // Capture the state's epoch so the guard's Drop knows whether
        // the stream has been reopened in the interim (naive refund
        // would credit back bytes on the fresh state, which never
        // saw this acquire).
        //
        // Release the DashMap ref before returning so the guard's
        // Drop doesn't deadlock trying to re-acquire it.
        let (admitted, epoch, seq) = match self.streams.get(&stream_id) {
            None => return TxAdmit::StreamClosed,
            Some(state) => {
                // Cache `epoch` once — pre-fix [perf #42 in
                // `docs/internal/performance/net-perf-analysis.md`] the field
                // was read twice through the `Ref`, once for the
                // epoch-mismatch check and once on the return tuple.
                // Trivial field access today but the cache also makes
                // it obvious that both checks observe the same
                // snapshot (rather than reading mid-mutation between
                // the two reads — a defensive read against a future
                // change that makes `epoch` mutable under `&self`).
                let current_epoch = state.epoch();
                if let Some(expected) = expected_epoch {
                    if current_epoch != expected {
                        // The handle is stale: the stream was closed
                        // and reopened since the handle was issued.
                        // Surface this as StreamClosed so the caller
                        // maps it to `StreamError::NotConnected`.
                        return TxAdmit::StreamClosed;
                    }
                }
                let admitted = state.try_acquire_tx_credit(bytes);
                // Only consume a sequence if admission succeeded —
                // otherwise we'd waste sequence numbers on rejected
                // sends.
                let seq = if admitted {
                    Some(state.next_tx_seq())
                } else {
                    None
                };
                (admitted, current_epoch, seq)
            }
        };
        if !admitted {
            return TxAdmit::WindowFull;
        }
        TxAdmit::Acquired {
            guard: TxSlotGuard {
                session: Arc::clone(self),
                stream_id,
                epoch,
                bytes,
                active: true,
            },
            seq: seq.expect("seq is Some when admitted is true"),
        }
    }

    /// Roll back a TX sequence allocated by
    /// [`Self::try_acquire_tx_credit_for_lifetime`] when the packet it
    /// was minted for never reached the wire (scheduler/socket
    /// backpressure after the seq was consumed). Guarded by `epoch` so a
    /// close+reopen race can't roll back a sequence on a fresh stream
    /// state that never issued it — the exact discipline
    /// [`TxSlotGuard::drop`] uses for the byte-credit refund.
    ///
    /// Returns `true` if the sequence was reclaimed (it was the most-
    /// recently-issued seq, no concurrent send raced ahead, and the peer
    /// was told nothing of it), leaving no receiver-visible gap; `false`
    /// otherwise.
    pub fn try_rollback_tx_seq(self: &Arc<Self>, stream_id: u64, epoch: u64, seq: u64) -> bool {
        if let Some(state) = self.try_stream(stream_id) {
            if state.epoch() == epoch {
                return state.try_rollback_tx_seq(seq);
            }
        }
        false
    }

    /// Admit one send: `positions` CONSECUTIVE sequences, their byte
    /// credit, the retransmit slots a reliable send needs, the stream's
    /// EFFECTIVE reliability, and — when these are its first reliable
    /// sequences — the mode boundary. One transition, under the stream's
    /// reliability lock; the returned [`TxTicket`] owns the outcome.
    ///
    /// **Why one lock.** Each of those used to be decided in its own place
    /// at its own time, and every gap between two of them was a defect:
    ///
    /// * a sequence allocated apart from the boundary claim let a
    ///   concurrent first reliable send claim a HIGHER boundary, and the
    ///   receiver then conceded a reliable sequence below it (RPC-05);
    /// * a mode read before admission could be stale by the time the
    ///   sequence was taken, putting an unrebuildable packet above the
    ///   boundary (WIRE-05);
    /// * descriptor room that was checked and not reserved was sold twice
    ///   (RPC-06);
    /// * a boundary remembered by the call that claimed it was lost with
    ///   that call (WIRE-06). It now belongs to the stream, and whichever
    ///   admission holds the sequence states it.
    ///
    /// **Effective reliability** is `requested_reliable` OR the stream is
    /// already promoted: the stream's mode is the contract and a caller's
    /// flag is a request ([`StreamState::tx_promoted`]).
    ///
    /// **Consecutive positions** because a fragment group is defined by
    /// them (R5-N1): taken one at a time, a concurrent send lands inside
    /// the run and every receiver refuses the group.
    ///
    /// A refusal consumes nothing. The section has no await, no allocation
    /// and no syscall; building, sealing and sending the packets stay
    /// outside it.
    pub fn admit_tx(self: &Arc<Self>, req: TxRequest<'_>) -> TxAdmission {
        if req
            .lifetime
            .is_some_and(|lifetime| lifetime.session_id != self.session_id)
        {
            return TxAdmission::SessionSuperseded;
        }
        let positions = req.positions.max(1);
        // The map ref is released before the ticket can drop, so the
        // ticket's settlement cannot deadlock re-acquiring it.
        let (epoch, first_seq, boundary, reliable, tracked, cleared) = {
            let Some(state) = self.streams.get(&req.stream_id) else {
                return TxAdmission::StreamClosed;
            };
            let epoch = state.epoch();
            if req.lifetime.is_some_and(|lifetime| lifetime.epoch != epoch) {
                return TxAdmission::StreamClosed;
            }
            let mut mode = state.reliability.lock();
            // WIRE-12: a failed send half admits nothing more. Its receiver
            // was told the half ended and has moved on.
            if mode.send_failed() || self.is_send_failed(req.stream_id) {
                return TxAdmission::SendFailed;
            }
            // Nor does one that has no sequences left. It keeps what it has
            // sent; only another stream or session can take more.
            let last = state.current_tx_seq().saturating_add(positions.into());
            if last > ReliableStream::SEQUENCE_END {
                return TxAdmission::SendFailed;
            }
            let reliable = req.requested_reliable || state.tx_promoted();
            let from_call = reliable
                && req
                    .reservation
                    .as_ref()
                    .is_some_and(|call| call.covers(self, req.stream_id, epoch, positions));
            let tracked = reliable
                && (from_call
                    || match mode.try_reserve(positions as usize) {
                        ReserveOutcome::Reserved => true,
                        ReserveOutcome::Untracked => false,
                        ReserveOutcome::DescriptorsFull => {
                            state.window_was_full.store(true, Ordering::Relaxed);
                            return TxAdmission::DescriptorsFull;
                        }
                    });
            // Without byte credit to hold it back, a batch is held to this.
            if tracked
                && req.credit == CreditMode::Unconditional
                && mode.unacknowledged_bytes() + u64::from(req.bytes)
                    > ReliableStream::most_unacknowledged(state.tx_window())
            {
                if !from_call {
                    mode.release_reserved(positions as usize);
                }
                state.window_was_full.store(true, Ordering::Relaxed);
                return TxAdmission::DescriptorsFull;
            }
            let gated = tracked && req.congestion != Congestion::Exempt;
            let cleared = match req.congestion {
                _ if !gated => 0,
                Congestion::AllPackets => req.bytes,
                // Only the first position, which is the one to be sent now.
                _ => req.bytes.div_ceil(positions),
            };
            let refusal = if gated && !mode.try_clear(cleared) {
                Some(TxAdmission::CongestionFull)
            } else if req.credit == CreditMode::Unconditional {
                state.note_tx_bytes_sent(req.bytes);
                None
            } else if !state.try_acquire_tx_credit(req.bytes)
                && !(state.write_off_lost(&**mode, reliable)
                    && state.try_acquire_tx_credit(req.bytes))
            {
                if gated {
                    mode.release_cleared(cleared);
                }
                Some(TxAdmission::WindowFull)
            } else {
                None
            };
            if let Some(refusal) = refusal {
                if tracked && !from_call {
                    mode.release_reserved(positions as usize);
                }
                return refusal;
            }
            if from_call {
                if let Some(call) = req.reservation {
                    call.slots -= positions;
                }
            }
            let first_seq = state.reserve_tx_seq_range(positions);
            if reliable {
                // Not a claim that can be lost: the lowest reliable
                // sequence is the first one taken under this lock.
                state.promote_tx_at(first_seq);
            } else {
                state.mark_sent(first_seq + u64::from(positions));
            }
            let boundary = state.tx_mode_boundary.load(Ordering::Acquire);
            (epoch, first_seq, boundary, reliable, tracked, cleared)
        };
        TxAdmission::Admitted(TxTicket {
            session: Arc::clone(self),
            stream_id: req.stream_id,
            epoch,
            first_seq,
            positions,
            settled: 0,
            bytes_left: req.bytes,
            boundary,
            base_flags: if reliable {
                PacketFlags::RELIABLE
            } else if req.lossy {
                PacketFlags::LOSSY
            } else {
                PacketFlags::NONE
            },
            tracked,
            congestion: req.congestion,
            cleared,
            group: None,
            unconditional: req.credit == CreditMode::Unconditional,
        })
    }

    /// Reserve the retransmit slots of a whole multi-packet call before
    /// any of it commits (R5-N2): past its first packet a call cannot be
    /// refused without its caller replaying what was already sent.
    ///
    /// Sequences, credit and the effective mode are still taken per packet
    /// by [`Self::admit_tx`], which draws on this reservation. They are not
    /// reserved here on purpose: byte credit for the whole slice would
    /// refuse every slice larger than the window, and a sequence range held
    /// across the call's credit waits would be a hole every concurrent
    /// send's receiver buffers behind.
    ///
    /// A call that is not reliable when it starts reserves nothing. If the
    /// stream is promoted while it runs, its remaining packets take their
    /// slots at admission like any other send.
    pub fn reserve_tx_call(
        self: &Arc<Self>,
        stream_id: u64,
        lifetime: StreamLifetime,
        packets: u32,
        requested_reliable: bool,
    ) -> Result<TxCallReservation, TxAdmission> {
        if lifetime.session_id != self.session_id {
            return Err(TxAdmission::SessionSuperseded);
        }
        let Some(state) = self.streams.get(&stream_id) else {
            return Err(TxAdmission::StreamClosed);
        };
        let epoch = state.epoch();
        if epoch != lifetime.epoch {
            return Err(TxAdmission::StreamClosed);
        }
        if self.is_send_failed(stream_id) || state.with_reliability(|r| r.send_failed()) {
            return Err(TxAdmission::SendFailed);
        }
        let mut slots = 0;
        if packets > 0 && (requested_reliable || state.tx_promoted()) {
            match state.reliability.lock().try_reserve(packets as usize) {
                ReserveOutcome::Reserved => slots = packets,
                ReserveOutcome::Untracked => {}
                ReserveOutcome::DescriptorsFull => {
                    state.window_was_full.store(true, Ordering::Relaxed);
                    return Err(TxAdmission::DescriptorsFull);
                }
            }
        }
        drop(state);
        Ok(TxCallReservation {
            session: Arc::clone(self),
            stream_id,
            epoch,
            slots,
        })
    }
}

/// One send to admit — see [`NetSession::admit_tx`].
#[derive(Debug)]
pub struct TxRequest<'a> {
    /// The stream.
    pub stream_id: u64,
    /// The exact lifetime a handle-addressed send names (R12); `None` for
    /// a producer that addresses whatever is current under the id.
    pub lifetime: Option<StreamLifetime>,
    /// Consecutive sequence positions: a fragment group's pieces, or 1.
    pub positions: u32,
    /// Wire bytes of the whole admission.
    pub bytes: u32,
    /// What the caller asked for; the stream's mode can raise it.
    pub requested_reliable: bool,
    /// Mark a fire-and-forget packet for the lossy carrier.
    pub lossy: bool,
    /// How the bytes are charged.
    pub credit: CreditMode,
    /// How a reliable admission is held to the session's congestion window.
    pub congestion: Congestion,
    /// The call's own retransmit slots, if it reserved any up front.
    pub reservation: Option<&'a mut TxCallReservation>,
}

/// How [`NetSession::admit_tx`] holds a reliable send to the session's
/// congestion window.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Congestion {
    /// Not at all, for a producer with no caller to hand a retryable refusal to.
    /// Its packets still need retransmit slots, which it is refused without, and
    /// still count in the window.
    Exempt,
    /// One position at a time, when that is to be sent: at admission for the
    /// first, and [`TxTicket::try_clear`] for the others.
    EachPacket,
    /// All positions at admission. For a send that can be refused but not wait
    /// halfway. It takes no more room than a single packet would need, as a
    /// packet may always go beyond the window that has room left.
    AllPackets,
}

/// How [`NetSession::admit_tx`] charges a send's bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CreditMode {
    /// Against the byte window: refused with [`TxAdmission::WindowFull`]
    /// when it has no room.
    Windowed,
    /// Debited without refusal, as [`StreamState::note_tx_bytes_sent`] does,
    /// for producers that never had byte backpressure. The receiver charges
    /// their packets all the same, so the ledger must see them.
    Unconditional,
}

/// Outcome of [`NetSession::admit_tx`].
///
/// The refusals are distinct facts. The first three clear on their own —
/// credit, an acknowledgement — and a caller may retry; the last two say
/// this lifetime is over.
#[derive(Debug)]
pub enum TxAdmission {
    /// Admitted; the ticket owns every position until it is settled.
    Admitted(TxTicket),
    /// Not enough byte credit. `backpressure_events` was incremented.
    WindowFull,
    /// Not enough unclaimed retransmit slots.
    DescriptorsFull,
    /// No room in the congestion window.
    CongestionFull,
    /// No stream is open under that id on this session, or the live one is
    /// a different lifetime than the request named.
    StreamClosed,
    /// The caller addressed a session incarnation this is not.
    SessionSuperseded,
    /// This stream id's send half is latched failed (WIRE-12), or has not
    /// enough sequences left ([`ReliableStream::SEQUENCE_END`]).
    SendFailed,
}

/// The unclaimed retransmit slots of one multi-packet call — see
/// [`NetSession::reserve_tx_call`]. Dropping it gives back what the call's
/// admissions did not draw.
pub struct TxCallReservation {
    session: Arc<NetSession>,
    stream_id: u64,
    epoch: u64,
    slots: u32,
}

impl TxCallReservation {
    fn covers(
        &self,
        session: &Arc<NetSession>,
        stream_id: u64,
        epoch: u64,
        positions: u32,
    ) -> bool {
        self.slots >= positions
            && self.stream_id == stream_id
            && self.epoch == epoch
            && Arc::ptr_eq(&self.session, session)
    }
}

impl std::fmt::Debug for TxCallReservation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TxCallReservation")
            .field("stream_id", &format_args!("{:#x}", self.stream_id))
            .field("epoch", &self.epoch)
            .field("slots", &self.slots)
            .finish()
    }
}

impl Drop for TxCallReservation {
    fn drop(&mut self) {
        if self.slots == 0 {
            return;
        }
        if let Some(state) = self.session.try_stream(self.stream_id) {
            if state.epoch() == self.epoch {
                state
                    .reliability
                    .lock()
                    .release_reserved(self.slots as usize);
            }
        }
    }
}

/// Credit for one event of any size, in one packet or in pieces: a stream that
/// has less for good never sends it.
const ONE_EVENT_BYTES: u32 = crate::pieces::MOST_EVENT_WIRE_BYTES as u32;

const _: () = assert!(ONE_EVENT_BYTES as usize >= crate::protocol::MAX_PACKET_SIZE);

/// Wire bytes the receiver charges for a packet that carries no events — a
/// filler ([`TxTicket`]'s settlement).
pub const FILLER_WIRE_BYTES: u32 =
    (crate::protocol::HEADER_SIZE + crate::protocol::TAG_SIZE) as u32;

/// Piece `index` of `event` sent as fragment group `fragment_id`: its bytes
/// and its stamp. Cut at `piece_size` bytes, which is
/// [`crate::protocol::MAX_EVENT_SIZE`] towards a browser,
/// [`crate::protocol::FRAG_FRAGMENTED`] on every piece and
/// [`crate::protocol::FRAG_LAST`] on the last — the one cut the sender and a
/// ticket settling the group's tail both use.
pub fn fragment_piece(
    event: &Bytes,
    piece_size: usize,
    fragment_id: u16,
    index: usize,
) -> (Bytes, crate::reliability::FragmentStamp) {
    use crate::protocol::{FRAG_FRAGMENTED, FRAG_LAST};
    let start = (index * piece_size).min(event.len());
    let end = (start + piece_size).min(event.len());
    let stamp = crate::reliability::FragmentStamp {
        fragment_id,
        // The fragmentation ceiling keeps every start offset inside the
        // header's u16 (asserted where the ceiling is defined).
        fragment_offset: start as u16,
        frag_flags: FRAG_FRAGMENTED | if end == event.len() { FRAG_LAST } else { 0 },
    };
    (event.slice(start..end), stamp)
}

/// The owner of an admitted send's positions, from admission until each is
/// settled (`RELIABLE_SEND_ADMISSION_DESIGN.md` §2).
///
/// Positions settle in order. [`Self::commit`] says the transport accepted
/// the next one. Dropping the ticket settles the rest — an error, an early
/// return, a cancelled future: the drop is synchronous and owns them all
/// (WIRE-07, WIRE-08).
///
/// * **Reclaimed:** an unsent position at the top of the sequence space is
///   taken back, with its bytes and its retransmit slot.
/// * **Filler:** a RELIABLE position that cannot be reclaimed — a later
///   admission already holds a higher sequence — is handed to retransmit as
///   a packet with no events and the position's own flags. The receiver
///   accepts the sequence and delivers nothing, so nobody waits behind a
///   hole only a dead call could have filled. The call failed or was
///   cancelled, so delivering nothing is its correct outcome; the data is
///   not sent late, where a caller that retried would see it twice.
/// * **Real tail:** once a reliable fragment group's head is on the wire,
///   its unsent pieces are handed to retransmit as they are
///   ([`Self::set_fragment_group`]): the receiver has accepted the head, so
///   only the rest of the group completes it. The call may still report
///   failure, and the caller must not replay it (#19).
///
/// Bytes are kept per position: committed bytes and a real tail's stay
/// charged, a reclaimed position's come back, and a filler is charged its
/// own size. Epoch-fenced: if the stream was closed and reopened meanwhile,
/// the successor's ledger and sequences are not touched.
pub struct TxTicket {
    session: Arc<NetSession>,
    stream_id: u64,
    epoch: u64,
    first_seq: u64,
    positions: u32,
    /// Positions committed so far; `settled..positions` are still owned.
    settled: u32,
    /// Credit of the positions not committed yet.
    bytes_left: u32,
    /// The stream's mode boundary, `u64::MAX` when it is not promoted.
    boundary: u64,
    base_flags: PacketFlags,
    /// Whether each owned position holds a reserved retransmit slot.
    tracked: bool,
    /// How they are held to the congestion window.
    congestion: Congestion,
    /// What the next position has been given of it, in bytes, or all that are
    /// left with [`Congestion::AllPackets`].
    cleared: u32,
    /// The event, when these positions are one fragment group — what lets a
    /// drop complete the group instead of breaking it.
    group: Option<Box<Group>>,
    /// The bytes were debited without admission ([`CreditMode::Unconditional`]),
    /// so an unsent position gives them back as a control debit.
    unconditional: bool,
}

/// One event over the positions of a [`TxTicket`].
struct Group {
    event: Bytes,
    piece_size: usize,
    fragment_id: u16,
    header: Option<crate::reliability::HeaderStamp>,
}

impl std::fmt::Debug for TxTicket {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TxTicket")
            .field("stream_id", &format_args!("{:#x}", self.stream_id))
            .field("epoch", &self.epoch)
            .field("first_seq", &self.first_seq)
            .field("positions", &self.positions)
            .field("settled", &self.settled)
            .field("bytes_left", &self.bytes_left)
            .field("flags", &self.base_flags)
            .finish()
    }
}

impl TxTicket {
    /// The first position's sequence.
    #[inline]
    pub fn first_seq(&self) -> u64 {
        self.first_seq
    }

    /// The next unsettled position's sequence. Stamp it on the packet.
    #[inline]
    pub fn seq(&self) -> u64 {
        self.first_seq + u64::from(self.settled)
    }

    /// Whether these positions are reliable — the EFFECTIVE mode.
    #[inline]
    pub fn reliable(&self) -> bool {
        self.base_flags.contains(PacketFlags::RELIABLE)
    }

    /// These positions are fragment group `fragment_id` of `event`, cut by
    /// [`fragment_piece`] at `piece_size`, in packets stamped with `header`. If
    /// the ticket drops after the group's head was committed, its reliable
    /// tail is handed to retransmit rather than abandoned.
    pub fn set_fragment_group(
        &mut self,
        event: Bytes,
        piece_size: usize,
        fragment_id: u16,
        header: Option<crate::reliability::HeaderStamp>,
    ) {
        self.group = Some(Box::new(Group {
            event,
            piece_size,
            fragment_id,
            header,
        }));
    }

    fn flags_at(&self, seq: u64) -> PacketFlags {
        if self.boundary == seq {
            self.base_flags.with(PacketFlags::MODE_BOUNDARY)
        } else {
            self.base_flags
        }
    }

    /// The next unsettled position's packet flags — the only place a
    /// stream packet's mode comes from. The position at the stream's
    /// boundary states it
    /// ([`MODE_BOUNDARY`](crate::protocol::PacketFlags::MODE_BOUNDARY)),
    /// whichever call or retry ends up sending it.
    #[inline]
    pub fn flags(&self) -> PacketFlags {
        self.flags_at(self.seq())
    }

    /// Whether the next position, of `bytes`, may be sent now. `false` is no
    /// room in the congestion window; ask again after an acknowledgement.
    /// [`NetSession::admit_tx`] has asked for the first position.
    pub fn try_clear(&mut self, bytes: u32) -> bool {
        if !self.tracked || self.congestion != Congestion::EachPacket || self.cleared > 0 {
            return true;
        }
        let cleared = match self.session.try_stream(self.stream_id) {
            Some(state) if state.epoch() == self.epoch => {
                state.with_reliability(|r| r.try_clear(bytes))
            }
            // Nothing to keep back: the send will find out.
            _ => return true,
        };
        if cleared {
            self.cleared = bytes;
        }
        cleared
    }

    /// The transport ACCEPTED the next position's packet. `bytes` of this
    /// ticket's credit are the receiver's now, and a reliable position's
    /// descriptor takes its reserved slot — `descriptor` is only called
    /// when one is kept.
    pub fn commit(&mut self, bytes: u32, descriptor: impl FnOnce() -> Arc<RetransmitDescriptor>) {
        debug_assert!(self.settled < self.positions, "every position is settled");
        let cleared = match self.congestion {
            Congestion::AllPackets if self.settled + 1 < self.positions => bytes.min(self.cleared),
            _ => self.cleared,
        };
        if self.reliable() {
            let descriptor = descriptor();
            if let Some(state) = self.session.try_stream(self.stream_id) {
                if state.epoch() == self.epoch {
                    let mut mode = state.reliability.lock();
                    if self.seq() < state.tx_resumed_at.load(Ordering::Acquire) {
                        // Written off in the meantime: the receiver drops it.
                        if self.tracked {
                            mode.release_cleared(cleared);
                            mode.release_reserved(1);
                        }
                    } else if self.tracked {
                        mode.register_reserved(descriptor, cleared);
                    } else {
                        // Admitted before the stream kept descriptors; a
                        // concurrent upgrade may keep them now.
                        mode.on_send(descriptor);
                    }
                }
            }
        }
        self.cleared -= cleared;
        self.bytes_left = self.bytes_left.saturating_sub(bytes);
        self.settled += 1;
        if self.settled == self.positions {
            self.bytes_left = 0;
        }
    }
}

impl Drop for TxTicket {
    fn drop(&mut self) {
        if self.settled >= self.positions {
            return;
        }
        let Some(state) = self.session.try_stream(self.stream_id) else {
            return;
        };
        if state.epoch() != self.epoch {
            return;
        }
        let mut mode = state.reliability.lock();
        if self.cleared > 0 {
            mode.release_cleared(self.cleared);
        }
        let reliable = self.reliable();
        let first_unsettled = self.first_seq + u64::from(self.settled);
        let end = self.first_seq + u64::from(self.positions);
        // A reset named a later sequence: the receiver goes on there, and these
        // are owed nothing, not even a filler. Their bytes come back, unless
        // the stream has gone on since, with a new window.
        if first_unsettled < state.tx_reset_at.load(Ordering::Acquire) {
            if first_unsettled >= state.tx_resumed_at.load(Ordering::Acquire) {
                if self.unconditional {
                    state.refund_control_debit(self.bytes_left);
                } else {
                    state.refund_tx_credit(self.bytes_left);
                }
                state.refund_below_reset(self.bytes_left);
            }
            if self.tracked {
                mode.release_reserved((end - first_unsettled) as usize);
            }
            return;
        }
        let keep = |mode: &mut Box<dyn ReliabilityMode>, descriptor| {
            if self.tracked {
                mode.register_reserved(descriptor, 0);
            } else {
                mode.on_send(descriptor);
            }
        };

        // A reliable group whose head is on the wire: complete it.
        if reliable && self.settled > 0 {
            if let Some(group) = self.group.as_ref() {
                for seq in first_unsettled..end {
                    let index = (seq - self.first_seq) as usize;
                    let (event, id) = (&group.event, group.fragment_id);
                    let (piece, stamp) = fragment_piece(event, group.piece_size, id, index);
                    keep(
                        &mut mode,
                        Arc::new(RetransmitDescriptor {
                            seq,
                            stream_id: self.stream_id,
                            events: vec![piece],
                            flags: self.flags_at(seq),
                            fragment: Some(stamp),
                            header: group.header,
                        }),
                    );
                }
                return;
            }
        }

        // Nothing of these positions is on the wire: their bytes come back,
        // and as many as are still the newest sequences are reclaimed.
        if self.unconditional {
            state.refund_control_debit(self.bytes_left);
        } else {
            state.refund_tx_credit(self.bytes_left);
        }
        let mut top = end;
        while top > first_unsettled && state.hand_back_tx_seq(&**mode, top - 1) {
            top -= 1;
        }
        if self.tracked {
            mode.release_reserved((end - top) as usize);
        }
        if !reliable {
            // Fire-and-forget never promised the sequence anything.
            return;
        }
        // The rest sit below a later admission's sequences: fillers.
        for seq in first_unsettled..top {
            state.note_tx_bytes_sent(FILLER_WIRE_BYTES);
            keep(
                &mut mode,
                Arc::new(RetransmitDescriptor {
                    seq,
                    stream_id: self.stream_id,
                    events: Vec::new(),
                    flags: self.flags_at(seq),
                    fragment: None,
                    header: None,
                }),
            );
        }
    }
}

/// An unresolved continued ledger — see [`StreamState::continue_from`].
#[derive(Debug, Clone, Copy)]
struct Continuation {
    /// What was sent of the ledger before, which a fresh receiver has not got.
    carried_sent: u64,
    /// What was sent before this lifetime. More than `carried_sent` if the
    /// predecessor was not told either what its receiver is.
    sent_before: u64,
    /// The total that the receiver had reported of what was sent before. One
    /// that kept its stream reports none below it for this lifetime.
    reported: u64,
    /// Credit held back until the receiver is known.
    withheld: u32,
    /// Credit given beyond the window until then ([`StreamState::lend`]).
    lent: u64,
}

/// Outcome of [`NetSession::close_stream_for_lifetime`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamCloseOutcome {
    /// The named lifetime was live and has been removed.
    Closed,
    /// No stream was open under that id at the instant the write
    /// guard was taken. Nothing was removed — a stream opened after
    /// that instant is a different lifetime and is left alone.
    Absent,
    /// A stream is open under that id, but it is a different
    /// lifetime (a close+reopen on this same session). Nothing was
    /// removed.
    LifetimeMismatch,
    /// The caller addressed a session incarnation this is not.
    /// Nothing was removed.
    SessionSuperseded,
}

/// Outcome of [`NetSession::drain_state_for_lifetime`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamDrainState {
    /// The named lifetime is live and its reliability layer has no
    /// unacked packets.
    Drained,
    /// The named lifetime is live and still has unacked packets.
    Pending,
    /// Nothing is open under that id — nothing left to drain.
    Absent,
    /// A different lifetime holds that id now. Its unacked data is
    /// not the caller's to wait for.
    LifetimeMismatch,
    /// The caller addressed a session incarnation this is not.
    SessionSuperseded,
}

/// Outcome of [`NetSession::try_acquire_tx_credit_for_lifetime`].
#[derive(Debug)]
pub enum TxAdmit {
    /// Admission succeeded; the guard holds the credit until dropped
    /// or committed. `seq` was allocated under the same DashMap
    /// lookup as the credit acquire — credit and sequence are
    /// guaranteed to belong to the same `StreamState` lifetime.
    Acquired {
        /// RAII credit holder.
        guard: TxSlotGuard,
        /// Sequence number for this send, allocated atomically with
        /// the admission decision.
        seq: u64,
    },
    /// `tx_credit_remaining` was below the requested bytes. The
    /// `backpressure_events` counter was incremented as a side effect.
    WindowFull,
    /// The stream isn't currently open on this session.
    StreamClosed,
    /// The caller addressed a session incarnation this is not: its
    /// handle was minted against a predecessor that has since been
    /// replaced. Never retryable with the same handle — the stream
    /// id may be open on the successor, but it is a different
    /// lifetime with its own credit, sequence space and config.
    SessionSuperseded,
}

/// RAII guard holding a byte credit acquired from a stream's
/// `tx_credit_remaining`.
///
/// On `Drop` without a preceding [`Self::commit`], the guard re-looks
/// up the stream and refunds the credit — the intended slot never
/// made it onto the wire (socket send cancelled, early return,
/// panic). After a successful socket send the caller must invoke
/// `commit()` so the bytes stay consumed; the receiver will replenish
/// them via a `StreamWindow` grant.
///
/// If the stream was closed and reopened before the guard drops, the
/// refund is suppressed — the credit belonged to a state that no
/// longer exists.
pub struct TxSlotGuard {
    session: Arc<NetSession>,
    stream_id: u64,
    /// Epoch of the `StreamState` that admitted this guard.
    epoch: u64,
    /// Byte credit this guard holds. Refunded on `Drop` unless
    /// [`Self::commit`] has cleared `active` first.
    bytes: u32,
    active: bool,
}

impl std::fmt::Debug for TxSlotGuard {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TxSlotGuard")
            .field("stream_id", &format_args!("{:#x}", self.stream_id))
            .field("epoch", &self.epoch)
            .field("bytes", &self.bytes)
            .field("active", &self.active)
            .finish()
    }
}

impl TxSlotGuard {
    /// Which stream this guard is holding credit on.
    #[inline]
    pub fn stream_id(&self) -> u64 {
        self.stream_id
    }

    /// Bytes of credit this guard holds.
    #[inline]
    pub fn bytes(&self) -> u32 {
        self.bytes
    }

    /// Mark the send as committed. The guard's Drop will NOT refund —
    /// the bytes are now the receiver's to credit back via a
    /// `StreamWindow` grant.
    #[inline]
    pub fn commit(mut self) {
        self.active = false;
    }

    /// Consume the guard without refunding. Used by tests that want
    /// to simulate a leaked slot; production code should prefer
    /// `commit`.
    #[doc(hidden)]
    pub fn forget(mut self) {
        self.active = false;
    }
}

impl Drop for TxSlotGuard {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        if let Some(state) = self.session.try_stream(self.stream_id) {
            // Only refund if the live state is the same state that
            // admitted us. After a close+reopen the new state has a
            // different epoch — refunding would spuriously credit
            // bytes on a slot we never acquired.
            if state.epoch() == self.epoch {
                state.refund_tx_credit(self.bytes);
            }
        }
    }
}

/// RAII guard over a **pre-send control debit**: the sequence a
/// control-plane producer stamped, plus the ledger coordinates needed
/// to give the debit back if the transport never took the packet.
///
/// A control producer has no caller to refuse
/// ([`StreamState::note_tx_bytes_sent`]), so it debits, stamps a
/// sequence, and only then reaches asynchronous transport admission.
/// Every outcome of that admission that is not acceptance — a refused
/// enqueue, a send that failed or exceeded its deadline, a queue that
/// evicted the datagram, a producer cancelled while suspended before
/// the send — leaves bytes recorded as sent that the receiver can
/// never report as consumed, and on a stream shared with application
/// traffic those bytes close the application window permanently.
///
/// So the debit is scoped to the send's lifetime: `Drop` without a
/// preceding [`Self::commit`] refunds the bytes
/// ([`StreamState::refund_control_debit`]) and rolls the sequence back
/// when it is still the most recently issued one, leaving no
/// receiver-visible gap.
///
/// **`commit` means the transport accepted the packet, not that the
/// peer received it.** Wire loss after acceptance is the receiver's to
/// reconcile through the next grant and must NEVER be refunded: the
/// packet may still arrive and be charged, and a sender that refunded
/// it would credit those bytes twice. Admission is the line this guard
/// draws; delivery is not.
///
/// Epoch-fenced exactly like [`TxSlotGuard`]: if the stream was closed
/// and reopened under a new epoch before the guard dropped, neither
/// the refund nor the rollback touches the successor's ledger.
pub struct ControlDebitGuard {
    session: Arc<NetSession>,
    stream_id: u64,
    /// Epoch of the `StreamState` this debit was charged against.
    epoch: u64,
    /// Wire bytes debited. `0` for a producer whose frame the receiver
    /// does not charge (the sequence is still rolled back).
    bytes: u32,
    /// The sequence stamped on the packet this debit paid for.
    seq: u64,
    active: bool,
}

impl std::fmt::Debug for ControlDebitGuard {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ControlDebitGuard")
            .field("stream_id", &format_args!("{:#x}", self.stream_id))
            .field("epoch", &self.epoch)
            .field("bytes", &self.bytes)
            .field("seq", &self.seq)
            .field("active", &self.active)
            .finish()
    }
}

impl ControlDebitGuard {
    /// The sequence this debit paid for. Stamp it on the packet.
    #[inline]
    pub fn seq(&self) -> u64 {
        self.seq
    }

    /// Which stream the debit was charged on.
    #[inline]
    pub fn stream_id(&self) -> u64 {
        self.stream_id
    }

    /// Wire bytes this guard would refund.
    #[inline]
    pub fn bytes(&self) -> u32 {
        self.bytes
    }

    /// The transport ACCEPTED the packet. Drop refunds nothing and
    /// rolls nothing back — the bytes are the receiver's to report
    /// consumed, and the sequence is on the wire.
    #[inline]
    pub fn commit(mut self) {
        self.active = false;
    }
}

impl Drop for ControlDebitGuard {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        if let Some(state) = self.session.try_stream(self.stream_id) {
            if state.epoch() == self.epoch {
                let mode = state.reliability.lock();
                if self.seq < state.tx_resumed_at.load(Ordering::Acquire) {
                    // Written off when the stream went on after a reset.
                    return;
                }
                state.refund_control_debit(self.bytes);
                if self.seq < state.tx_reset_at.load(Ordering::Acquire) {
                    state.refund_below_reset(self.bytes);
                }
                // Same order as the admitted path: refund the bytes,
                // then reclaim the sequence if nothing raced ahead.
                state.hand_back_tx_seq(&**mode, self.seq);
            }
        }
    }
}

impl NetSession {
    /// Open a stream with an explicit reliability mode and fair-scheduler
    /// weight.
    ///
    /// Idempotent for an existing stream: the window and the weight are
    /// the first opener's and a later disagreement is **ignored with a
    /// warning log**. Reliability is not first-open-wins — a reliable
    /// open UPGRADES a fire-and-forget stream in place
    /// ([`StreamState::ensure_reliable`]); a fire-and-forget open on a
    /// reliable stream is the ignored direction. Callers that want to
    /// change a stream's window or weight must close + re-open it.
    pub fn open_stream_with(&self, stream_id: u64, reliable: bool, fairness_weight: u8) -> u64 {
        // Inherit `DEFAULT_STREAM_WINDOW_BYTES` so callers that go
        // through this convenience wrapper (notably `publish_to_peer`)
        // pick up v2 backpressure by default. Callers that want the
        // v1-style unbounded-queue behavior use `open_stream_full`
        // with `tx_window = 0` explicitly.
        self.open_stream_full(
            stream_id,
            reliable,
            fairness_weight,
            DEFAULT_STREAM_WINDOW_BYTES,
        )
    }

    /// Extended open that also sets the per-stream TX window for
    /// backpressure. `tx_window == 0` keeps the pre-backpressure
    /// behavior (unbounded local queue).
    ///
    /// Returns the epoch of the live `StreamState` for `stream_id` —
    /// either the fresh one created for a new stream, or the existing
    /// one if the stream is already open (first-open-wins). Callers
    /// embed this in their `Stream` handle so later sends can reject
    /// stale handles after close+reopen.
    pub fn open_stream_full(
        &self,
        stream_id: u64,
        reliable: bool,
        fairness_weight: u8,
        tx_window: u32,
    ) -> u64 {
        // Window and weight are first-open-wins: warn when a
        // caller's disagrees with the live stream's. Shared by the
        // read-probe hit and the lost-creation-race Occupied arm
        // below so both occupied shapes keep the pre-§2.12 warning
        // behavior.
        //
        // Reliability is deliberately NOT in this comparison: a
        // reliable open is applied rather than warned about, and the
        // reverse direction is reported by `ensure_reliable`'s own
        // caller below. A warning is what a caller can do nothing
        // about; silent loss on a stream whose contract says there
        // is none is not.
        fn warn_if_config_conflicts(
            existing: &StreamState,
            stream_id: u64,
            fairness_weight: u8,
            tx_window: u32,
        ) {
            if existing.fairness_weight() != fairness_weight.max(1)
                || existing.opened_window != tx_window
            {
                tracing::warn!(
                    stream_id = format!("{:#x}", stream_id),
                    existing_weight = existing.fairness_weight(),
                    new_weight = fairness_weight,
                    existing_tx_window = existing.opened_window,
                    new_tx_window = tx_window,
                    "open_stream: ignoring conflicting config; first open wins"
                );
            }
        }

        /// Apply the reliability half of an open to a stream that
        /// already exists: upgrade to reliable, or report the
        /// downgrade that is not happening.
        fn reconcile_reliability(existing: &StreamState, stream_id: u64, reliable: bool) {
            if reliable {
                if existing.ensure_reliable() {
                    tracing::debug!(
                        stream_id = format!("{:#x}", stream_id),
                        "open_stream: upgraded a fire-and-forget stream to reliable"
                    );
                }
            } else if existing.reliable_mode() {
                tracing::warn!(
                    stream_id = format!("{:#x}", stream_id),
                    "open_stream: ignoring a fire-and-forget open on a reliable \
                     stream; reliability never downgrades"
                );
            }
        }

        // PERF_AUDIT §2.12 — read-only fast path. `publish_to_peer`
        // calls `open_stream_with` on every publish, but the stream
        // is almost always already open after the first call —
        // pre-fix this took a DashMap write `entry()` lock per
        // publish just to land in the Occupied arm and return the
        // existing epoch. The `get` probe holds a read lock so
        // concurrent opens on other streams don't contend.
        if let Some(existing_ref) = self.streams.get(&stream_id) {
            let existing = existing_ref.value();
            warn_if_config_conflicts(existing, stream_id, fairness_weight, tx_window);
            reconcile_reliability(existing, stream_id, reliable);
            return existing.epoch();
        }
        // Slow path: stream missing. Take the write lock and
        // either create the entry or pick up a concurrent
        // creator's epoch on the race.
        use dashmap::mapref::entry::Entry;
        match self.streams.entry(stream_id) {
            Entry::Occupied(existing) => {
                // Lost the creation race to a concurrent opener —
                // same first-open-wins semantics (and the same
                // conflict warning) as the read-probe hit above.
                let existing = existing.get();
                warn_if_config_conflicts(existing, stream_id, fairness_weight, tx_window);
                reconcile_reliability(existing, stream_id, reliable);
                existing.epoch()
            }
            Entry::Vacant(v) => {
                let epoch = self.next_stream_epoch();
                v.insert(self.continue_closed(
                    stream_id,
                    StreamState::new_full_with_epoch(reliable, fairness_weight, tx_window, epoch),
                ));
                epoch
            }
        }
    }

    /// Close a stream: mark it inactive and remove its state.
    ///
    /// Idempotent — closing a non-existent stream is a no-op. After
    /// close, a subsequent `open_stream_with` creates a fresh stream.
    ///
    /// Also records `stream_id` in the grant-quarantine set so that
    /// any `StreamWindow` grant still in flight from a peer who was
    /// communicating with the just-closed lifetime is dropped rather
    /// than spuriously crediting a later reopen — see
    /// `GRANT_QUARANTINE_WINDOW` and [`Self::is_grant_quarantined`].
    pub fn close_stream(&self, stream_id: u64) {
        if let Some(state) = self.remove_stream(stream_id, |_| true) {
            // Whatever it was holding goes with it: the consumer
            // that was owed those frames is the one closing.
            self.forget_in_order_hold(&state);
        }
    }

    /// Close `stream_id` **only if** the live state is the exact
    /// lifetime `(session_id, expected_epoch)` names.
    ///
    /// The unconditional [`Self::close_stream`] cannot be made safe
    /// for a handle-addressed caller by checking first and removing
    /// after: `try_stream` hands back a `DashMap` read guard that is
    /// released when the comparison ends, so a concurrent
    /// close+reopen of the same id lands in the gap and the removal
    /// takes the *successor's* state — dropping a live retransmit
    /// window, credit ledger and buffered delivery that belong to
    /// somebody else. An absent-at-check stream followed by a
    /// concurrent open in the same gap is removed the same way.
    ///
    /// The comparison and the removal therefore happen under ONE
    /// `Entry` write guard. Both halves of the lifetime are checked
    /// and neither implies the other, for the reason
    /// [`Self::try_acquire_tx_credit_for_lifetime`] documents: the
    /// epoch counter restarts at 1 per incarnation.
    pub fn close_stream_for_lifetime(
        &self,
        stream_id: u64,
        session_id: u64,
        expected_epoch: u64,
    ) -> StreamCloseOutcome {
        if session_id != self.session_id {
            return StreamCloseOutcome::SessionSuperseded;
        }
        let mut absent = true;
        let closed = self.remove_stream(stream_id, |state| {
            absent = false;
            state.epoch() == expected_epoch
        });
        match closed {
            Some(state) => {
                self.forget_in_order_hold(&state);
                StreamCloseOutcome::Closed
            }
            None if absent => StreamCloseOutcome::Absent,
            None => StreamCloseOutcome::LifetimeMismatch,
        }
    }

    /// Whether the exact lifetime `(session_id, expected_epoch)`
    /// names still has unacked reliable data.
    ///
    /// One lookup, and the guard is released before returning, so a
    /// caller polling this in a graceful-close loop holds nothing
    /// across its `await`. Distinguishing
    /// [`StreamDrainState::LifetimeMismatch`] from
    /// [`StreamDrainState::Pending`] is what stops a stale handle
    /// from waiting out its whole timeout on a *successor* stream's
    /// retransmit window.
    pub fn drain_state_for_lifetime(
        &self,
        stream_id: u64,
        session_id: u64,
        expected_epoch: u64,
    ) -> StreamDrainState {
        if session_id != self.session_id {
            return StreamDrainState::SessionSuperseded;
        }
        match self.streams.get(&stream_id) {
            None => StreamDrainState::Absent,
            Some(state) if state.epoch() != expected_epoch => StreamDrainState::LifetimeMismatch,
            Some(state) if state.with_reliability(|r| r.has_pending()) => StreamDrainState::Pending,
            Some(_) => StreamDrainState::Drained,
        }
    }

    /// Drop the **receive** half of a stream the peer has given up
    /// sending on (a `StreamReset`), leaving everything this side
    /// sends on that id untouched.
    ///
    /// A stream id names one bidirectional conversation: the same
    /// [`StreamState`] holds the sequence counter and retransmit
    /// window for what we send AND the receive tracking for what the
    /// peer sends. A reset is a statement about the peer's outbound
    /// half only, so answering it with [`Self::close_stream`] let a
    /// peer destroy our send state — restarting `tx_seq` at 0 mid-
    /// conversation (every later packet then looks like a duplicate
    /// to the peer) and quarantining the very grants that would have
    /// credited it.
    ///
    /// Resetting the receive tracking is what the reset is *for*: the
    /// gap will never be filled, and the peer may reopen the id from
    /// sequence 0. That is a whole receive LIFETIME ending, so the
    /// receive-boundary authority goes with the cursors — see
    /// [`StreamState::reset_rx_lifetime`] — and the next lifetime's
    /// `MODE_BOUNDARY` statement is the one that governs. The
    /// receive-credit ledger stays as it is — cumulative-consumed is
    /// monotonic by contract, and a reopened sender clamps our
    /// grants to its own send watermark.
    ///
    /// Idempotent; a no-op for a stream that does not exist.
    pub fn reset_rx_stream(&self, stream_id: u64) {
        if let Some(state) = self.streams.get(&stream_id) {
            state.reset_rx_seq();
            state.reset_rx_lifetime();
            // The gap those frames are queued behind is the gap the
            // peer just gave up on, so it never fills. Releasing
            // them now would be delivery out of order; keeping them
            // would be a hold nothing can drain. They are data this
            // receiver accepted and will not deliver, so the drop is
            // reported rather than silent.
            let discarded = self.forget_in_order_hold(&state);
            if discarded > 0 {
                tracing::warn!(
                    stream_id = format!("{stream_id:#x}"),
                    discarded,
                    "stream reset: the sender gave up on a gap, so arrivals held \
                     behind it can never be delivered in order"
                );
            }
        }
    }

    /// Whether the peer makes room for what a larger window than the default
    /// can leave behind a lost packet. `ask` finds out; a "no" is asked again
    /// after a second, as the peer may not have announced itself yet.
    pub fn peer_takes_larger_windows(&self, ask: impl FnOnce() -> bool) -> bool {
        const ASK_AGAIN: Duration = Duration::from_secs(1);
        let mut state = self.larger_windows.lock();
        let (yes, asked) = &mut *state;
        if !*yes && asked.is_none_or(|asked| asked.elapsed() >= ASK_AGAIN) {
            (*yes, *asked) = (ask(), Some(SystemClock::now()));
        }
        *yes
    }

    /// Take the piece of an event that a packet with this header carried, once
    /// the stream has accepted the packet and it is its turn.
    pub fn take_piece(
        &self,
        header: &crate::protocol::NetHeader,
        payload: Bytes,
    ) -> crate::pieces::Outcome {
        use crate::pieces::{Outcome, Piece};
        let Some(piece) = Piece::read(header, payload) else {
            return Outcome::Dropped;
        };
        if header.flags.is_reliable() {
            // Gone with its stream, if that was closed since.
            return (self.streams.get(&header.stream_id))
                .map_or(Outcome::Dropped, |state| state.pieces.lock().push(piece));
        }
        self.pieces.lock().push(piece)
    }

    /// Whether this stream is holding any out-of-order arrival.
    ///
    /// The dispatch path asks before delivering an in-order packet
    /// directly: if anything is already parked, the packet joins the
    /// hold instead, so ONE drain releases the whole run in sequence
    /// order. Delivering it first would put it ahead of frames that
    /// precede it — which is what a conceded boundary gap looks like.
    /// One relaxed load when nothing is held anywhere.
    pub fn holds_in_order(&self, stream_id: u64) -> bool {
        self.inorder_held.load(Ordering::Relaxed) != 0
            && self
                .streams
                .get(&stream_id)
                .is_some_and(|state| state.reorder_held() != 0)
    }

    /// Hold one out-of-order arrival on `stream_id` until the
    /// sequences in front of it have been delivered.
    ///
    /// **NR4: the hold is bound to the exact lifetime that accepted
    /// the sequence.** The accepting stream's `(session_id, epoch)`
    /// travels with the frame from acceptance to insertion, and this
    /// re-acquisition refuses to insert into anything else. Without
    /// it, the ingress dropped the stream's map guard after
    /// acceptance and looked the stream up again by ID: a
    /// close/reopen landing in between put the OLD frame into the
    /// REPLACEMENT's reorder buffer, where it could be released
    /// under a frontier that never accepted its sequence and never
    /// reserved its bytes. "The stream vanished, so the consumer is
    /// gone" was sound; "the stream was REPLACED" was not.
    ///
    /// `false` means the frame was not held: either the stream is
    /// gone (its consumer with it), the lifetime no longer matches,
    /// or the reorder buffer refused the sequence.
    pub fn hold_in_order_frame(
        &self,
        stream_id: u64,
        seq: u64,
        lifetime: StreamLifetime,
        frame: HeldFrame,
    ) -> bool {
        if lifetime.session_id != self.session_id {
            tracing::warn!(
                stream_id = format!("{stream_id:#x}"),
                seq,
                accepted_on = lifetime.session_id,
                session_id = self.session_id,
                "in-order hold refused: the frame was accepted by another \
                 session's incarnation"
            );
            return false;
        }
        let Some(state) = self.streams.get(&stream_id) else {
            return false;
        };
        if state.epoch() != lifetime.epoch {
            tracing::warn!(
                stream_id = format!("{stream_id:#x}"),
                seq,
                accepted_epoch = lifetime.epoch,
                live_epoch = state.epoch(),
                "in-order hold refused: the stream was replaced between the \
                 sequence's acceptance and its insertion, and the \
                 replacement never accepted it"
            );
            return false;
        }
        if state.hold_out_of_order(seq, frame) {
            self.inorder_held.fetch_add(1, Ordering::Relaxed);
            return true;
        }
        false
    }

    /// Take the next arrival a reliable stream is holding that is
    /// now in order, or `None` when there is nothing to release.
    ///
    /// The dispatch path calls this in a loop after every packet it
    /// delivers: one arrival filling a head gap can release
    /// everything queued behind it, and `next_expected` — the
    /// receiver's contiguous frontier — is what decides how much.
    /// Nothing held anywhere in the session is one relaxed load.
    pub fn take_in_order_frame(&self, stream_id: u64) -> Option<HeldFrame> {
        self.take_in_order_frame_with_lifetime(stream_id)
            .map(|(frame, _)| frame)
    }

    /// [`Self::take_in_order_frame`], with the receive lifetime that held —
    /// and accepted — the frame. A hold never outlives its lifetime (a
    /// close drops it), so this is the frame's accepting lifetime, carried
    /// on to whatever the release feeds (WIRE-10).
    pub fn take_in_order_frame_with_lifetime(
        &self,
        stream_id: u64,
    ) -> Option<(HeldFrame, StreamLifetime)> {
        if self.inorder_held.load(Ordering::Relaxed) == 0 {
            return None;
        }
        let state = self.streams.get(&stream_id)?;
        let next_expected = state.with_reliability(|r| r.rx_ack_seq());
        let frame = state.take_in_order_below(next_expected)?;
        self.inorder_held.fetch_sub(1, Ordering::Relaxed);
        let lifetime = StreamLifetime {
            session_id: self.session_id,
            epoch: state.epoch(),
        };
        Some((frame, lifetime))
    }

    /// Drop a stream's hold and take its frames out of the session's
    /// count. The one path allowed to discard held bytes, because it
    /// is the one place that knows they can never be released in
    /// order: the peer reset the stream, or the stream is gone.
    fn forget_in_order_hold(&self, state: &StreamState) -> usize {
        self.forget_held_below(state, u64::MAX)
    }

    /// The same for the frames below `below`, where a reset lets the stream
    /// go on: those from there on can be released.
    fn forget_held_below(&self, state: &StreamState, below: u64) -> usize {
        let dropped = state.inorder.lock().clear_below(below);
        if dropped > 0 {
            self.inorder_held.fetch_sub(dropped, Ordering::Relaxed);
        }
        dropped
    }

    /// Whether a `StreamWindow` grant for `stream_id` should be
    /// dropped because the stream was closed within
    /// `GRANT_QUARANTINE_WINDOW`. Lazily garbage-collects expired
    /// entries on call.
    pub fn is_grant_quarantined(&self, stream_id: u64) -> bool {
        let elapsed = match self.recently_closed.get(&stream_id) {
            Some(entry) => entry.value().elapsed(),
            None => return false,
        };
        if elapsed < GRANT_QUARANTINE_WINDOW {
            return true;
        }
        // Entry is past the window — clean it up so the map doesn't
        // grow with stale ids.
        self.recently_closed.remove(&stream_id);
        false
    }

    /// Remove streams whose `last_activity` is older than `max_idle`,
    /// keeping the active count at or below `max_streams` by LRU-evicting
    /// the oldest if still over cap. Returns the number of streams
    /// evicted. Called from the session owner's heartbeat loop.
    ///
    /// **NR4 / R4-9: an eviction that discards ACCEPTED data is
    /// terminal.** A gapped reliable stream can be holding arrivals
    /// this receiver has already acknowledged — after which the
    /// sender has dropped its only copy — so dropping the
    /// `StreamState` destroys data nothing can rebuild. Pre-fix both
    /// removal branches did exactly that behind an eviction log, and
    /// left the session's `inorder_held` fast-path count counting
    /// frames that no longer existed. Now the hold is released
    /// through the one path allowed to discard it (so the count
    /// stays true) and the stream's receive half ends typed: the
    /// peer gets a `StreamReset` and fails its pending read instead
    /// of waiting out a timeout for bytes this node threw away.
    ///
    /// **The obligation is acceptance, not buffering.** An arrival
    /// is accepted by the reliability mode (which records it in the
    /// range index the SACK is built from) BEFORE it reaches the
    /// in-order hold, and the ingress releases its map guard in
    /// between. An eviction landing in that interval finds an empty
    /// hold and a range index that already says "I have sequence n"
    /// — and the feedback tick may already have told the sender so,
    /// which is the moment its descriptor goes away. Keying the
    /// terminal on the discarded hold ALONE therefore lost exactly
    /// the frames whose loss cannot be recovered: positively
    /// acknowledged, never delivered, no terminal, and
    /// `hold_in_order_frame` then refusing the absent stream with
    /// nothing but a log. Both branches now ask
    /// [`ReliabilityMode::rx_accepted_undelivered`] as well, so the
    /// receive half ends typed for accepted bytes whether or not
    /// they had reached the buffer yet.
    ///
    /// The local consumer is told as well, and the half stays latched until the
    /// peer resets it or shows that it will not ([`Self::refuses_packet`]).
    pub fn evict_idle_streams(
        &self,
        max_idle: Duration,
        max_streams: usize,
        reason_tag: &'static str,
    ) -> usize {
        let mut evicted = 0;
        let now = current_timestamp();
        let max_idle_ns = u64::try_from(max_idle.as_nanos()).unwrap_or(u64::MAX);

        // Pass 1: drop idle streams.
        let idle: Vec<u64> = self
            .streams
            .iter()
            .filter(|e| now.saturating_sub(e.value().last_activity_ns()) > max_idle_ns)
            .map(|e| *e.key())
            .collect();
        for sid in idle {
            if let Some(state) = self.remove_stream(sid, |_| true) {
                evicted += 1;
                let (discarded, accepted_undelivered) = self.end_evicted(sid, &state);
                if discarded > 0 || accepted_undelivered {
                    tracing::warn!(
                        stream_id = format!("{:#x}", sid),
                        reason = reason_tag,
                        discarded,
                        accepted_undelivered,
                        "stream evicted: idle timeout discarded arrivals this \
                         receiver had accepted, so its receive half ends typed"
                    );
                } else {
                    tracing::debug!(
                        stream_id = format!("{:#x}", sid),
                        reason = reason_tag,
                        "stream evicted: idle timeout"
                    );
                }
            }
        }

        // Pass 2: if still over the cap, LRU-evict the oldest.
        evicted += self.evict_to_cap(max_streams);

        // Piggyback on this idle-stream sweep: drop any
        // `recently_closed` entry whose insertion time is past
        // `GRANT_QUARANTINE_WINDOW`. Without this sweep,
        // `recently_closed` would only get GC'd by
        // `is_grant_quarantined`, which is called only when an
        // inbound `StreamWindow` grant arrives for that exact
        // `stream_id`. A long-lived peer that opens/closes many
        // distinct stream IDs (e.g., one short-lived stream per
        // RPC) and never receives a late grant for each closed
        // stream would accumulate one entry per closed stream
        // forever — N streams/sec → ~N×T entries after T seconds,
        // unbounded. The sweep itself is bounded by the existing
        // eviction cadence so there's no extra wakeup cost.
        self.recently_closed
            .retain(|_, inserted_at| inserted_at.elapsed() < GRANT_QUARANTINE_WINDOW);

        evicted
    }

    /// Settle the receive half of an evicted stream: how many frames it held,
    /// and whether it had accepted any that was not delivered. If so the half
    /// has failed (WIRE-11), and is latched: the peer dropped its copy, so what
    /// follows would be delivered as if nothing were missing.
    fn end_evicted(&self, stream_id: u64, state: &StreamState) -> (usize, bool) {
        let discarded = self.forget_in_order_hold(state);
        let accepted_undelivered = state.accepted_undelivered();
        if discarded > 0 || accepted_undelivered {
            self.latch_recv_failed(stream_id);
            self.note_receive_terminal(stream_id);
        }
        (discarded, accepted_undelivered)
    }

    /// Evict the least recently active streams until at most `max_streams`
    /// are left. One pass: the victims are chosen together, because
    /// rescanning every stream for each victim made a large excess
    /// quadratic — on the heartbeat task, ahead of the failure detector.
    ///
    /// Each victim is removed only if its activity stamp is still the one it
    /// was chosen by. A stream touched or reopened in between is left alone
    /// (a stream that was just opened must not be torn down), so the count
    /// can stay slightly over the cap until the next pass.
    ///
    /// What an eviction owes the peer is described on
    /// [`Self::evict_idle_streams`]. The cap is the sharper half of it: it
    /// can take a gapped stream that is still owed recovery, and one whose
    /// hold is empty only because the frame that opened the gap is still on
    /// its way to `hold_in_order_frame` (NR4, R4-9).
    fn evict_to_cap(&self, max_streams: usize) -> usize {
        if self.streams.len() <= max_streams {
            return 0;
        }
        let mut by_age: Vec<(u64, u64)> = self
            .streams
            .iter()
            .map(|e| (e.value().last_activity_ns(), *e.key()))
            .collect();
        let excess = by_age.len().saturating_sub(max_streams);
        if excess == 0 {
            return 0;
        }
        if excess < by_age.len() {
            by_age.select_nth_unstable(excess);
            by_age.truncate(excess);
        }

        let mut evicted = 0;
        for (chosen_at, sid) in by_age {
            let Some(state) = self.remove_stream(sid, |v| v.last_activity_ns() == chosen_at) else {
                continue;
            };
            evicted += 1;
            let (discarded, accepted_undelivered) = self.end_evicted(sid, &state);
            tracing::debug!(
                stream_id = format!("{:#x}", sid),
                reason = "cap_exceeded",
                discarded,
                accepted_undelivered,
                "stream evicted: max_streams cap"
            );
        }
        if evicted > 0 {
            // One line per pass: a peer decides how many victims there are.
            tracing::warn!(
                reason = "cap_exceeded",
                evicted,
                total_streams = self.streams.len(),
                max_streams,
                "streams evicted: max_streams cap"
            );
        }
        evicted
    }

    /// Hold the streams a peer created to `max_streams`, between the
    /// heartbeat's passes. The receive path calls this before it lets a
    /// packet create another one. Returns how many were evicted.
    ///
    /// Any packet can name a new stream id, so waiting for the next
    /// heartbeat let one peer create as many streams as it could send
    /// packets in the meantime. A pass costs a walk over the session's
    /// streams, so it runs once per 1/16 of the cap rather than once per
    /// stream: the count stays within that much of the cap, and a packet
    /// that creates nothing pays one load.
    pub fn enforce_stream_cap(&self, max_streams: usize) -> usize {
        let slack = (max_streams / 16).max(1);
        if self.peer_created_streams.load(Ordering::Relaxed) < slack {
            return 0;
        }
        self.peer_created_streams.store(0, Ordering::Relaxed);
        self.evict_to_cap(max_streams)
    }

    /// Get stream state (read-only)
    pub fn get_stream(
        &self,
        stream_id: u64,
    ) -> Option<dashmap::mapref::one::Ref<'_, u64, StreamState>> {
        self.streams.get(&stream_id)
    }

    /// Get the thread-local pool for zero-contention packet building
    #[inline]
    pub fn thread_local_pool(&self) -> &SharedLocalPool {
        &self.thread_local_pool
    }

    /// Build an AEAD-authenticated heartbeat packet for this session.
    ///
    /// Routes through `thread_local_pool` so the heartbeat shares
    /// its TX counter with data-path packets — heartbeats and data
    /// interleave cleanly on the wire, and the receiver's replay
    /// window admits them in either order.
    ///
    /// Wrapping heartbeat construction in this method removes the
    /// surface that would otherwise let callers build heartbeats
    /// with a fresh `PacketBuilder::new(&[0u8; 32], session_id)`,
    /// which (a) would use the wrong key so the receiver's AEAD
    /// verify would reject every heartbeat, and (b) would reuse
    /// counter=0 across successive heartbeats so the replay window
    /// would reject every heartbeat after the first.
    #[inline]
    pub fn build_heartbeat(&self) -> Bytes {
        self.thread_local_pool.get().build_heartbeat()
    }

    /// Verify an inbound heartbeat's AEAD tag against this session's
    /// RX cipher, commit the counter into the replay window, and
    /// refresh `last_activity`. Returns `true` if the packet was
    /// accepted; the session is mutated only on success.
    ///
    /// Verify and touch are fused into a single call so callers
    /// cannot get the order wrong (verify-then-touch, never the
    /// reverse) or forget to touch (which would defeat session
    /// idle-timeout for legitimate heartbeats).
    ///
    /// Source-address validation (legacy adapter: 1:1 source per
    /// session) and any post-accept observation (mesh:
    /// `failure_detector.heartbeat`) remain the caller's
    /// responsibility — those policies vary by adapter and don't
    /// belong inside the helper.
    ///
    /// Heartbeats MUST decrypt the AEAD tag rather than be fast-
    /// pathed through to `failure_detector.heartbeat` and
    /// `session.touch()` based on `is_heartbeat()` alone — without
    /// the decrypt step, an off-path attacker who observed the
    /// cleartext `session_id` and source UDP address could spoof
    /// heartbeats indefinitely.
    pub fn verify_and_touch_heartbeat(&self, parsed: &ParsedPacket) -> bool {
        // A heartbeat encrypts an empty payload, so the on-wire
        // ciphertext is exactly the 16-byte AEAD tag (see
        // `PacketBuilder::build_heartbeat`). Reject any other
        // length BEFORE invoking the cipher: the AEAD will
        // catch a length mismatch on its own, but a cheap
        // up-front check shortcuts a cleartext-flood attacker
        // who sends short / empty / oversized packets to drain
        // CPU on the decrypt path. ChaCha20-Poly1305 isn't
        // hugely expensive per packet, but the gate is free
        // and removes the cipher from the per-probe budget.
        if parsed.payload.len() != crate::protocol::TAG_SIZE {
            return false;
        }
        let aad = parsed.header.aad();
        let counter = u64::from_le_bytes(parsed.header.nonce[4..12].try_into().unwrap_or([0u8; 8]));
        // Per crypto-session perf #129, route through the
        // verify-only API: heartbeats encrypt an empty plaintext
        // to a 16-byte Poly1305 tag, and the legacy
        // `decrypt(...).is_err()` materialized that empty
        // plaintext into a fresh `Vec<u8>` per call only to drop
        // it. `verify` runs the AEAD tag check without producing
        // a plaintext buffer.
        if self
            .rx_cipher
            .verify(counter, &aad, &parsed.payload)
            .is_err()
        {
            return false;
        }
        // The counter is checked and marked as seen under one lock, after
        // the AEAD (crypto-session perf #132). A replay pays for a verify
        // of 16 bytes before it is refused.
        if !self.rx_cipher.try_admit_rx_counter(counter) {
            return false;
        }
        self.note_inbound();
        true
    }

    /// Record an authenticated inbound packet (AEAD verified and its
    /// counter admitted). Also refreshes `last_activity`.
    #[inline]
    pub fn note_inbound(&self) {
        let now = current_timestamp();
        self.last_inbound.store(now, Ordering::Release);
        self.last_activity.store(now, Ordering::Release);
    }

    /// Record that the far end owes an answer now, because a packet had to be
    /// resent.
    pub fn note_awaiting_answer(&self) {
        self.note_awaiting_answer_within(SILENT_AFTER);
    }

    /// Record that the far end owes an answer now, which can take `within` on
    /// this path. It has [`SILENT_AFTER`] at least. An answer that is owed
    /// already keeps the time it has.
    pub fn note_awaiting_answer_within(&self, within: Duration) {
        if self.answer_owed_since.load(Ordering::Acquire)
            <= self.last_inbound.load(Ordering::Acquire)
        {
            let within = u64::try_from(within.max(SILENT_AFTER).as_nanos()).unwrap_or(u64::MAX);
            // First, so that nobody judges the new wait by the old limit.
            self.answer_within.store(within, Ordering::Release);
            self.answer_owed_since
                .store(current_timestamp(), Ordering::Release);
        }
    }

    /// Is the far end leaving us without an answer: one has been owed for
    /// [`SILENT_AFTER`], or longer where the path needs it, and nothing at all
    /// has arrived since?
    ///
    /// A hint that comes seconds before the session gives up on anything, and
    /// that the next inbound packet takes back. Good for choosing someone else
    /// first, not for ending what is under way. An idle session is not silent.
    pub fn is_silent(&self) -> bool {
        let since = self.answer_owed_since.load(Ordering::Acquire);
        since > self.last_inbound.load(Ordering::Acquire)
            && current_timestamp().saturating_sub(since)
                >= self.answer_within.load(Ordering::Acquire)
    }

    /// How large a datagram the path to the peer takes, and the search for it.
    #[inline]
    pub fn path_size(&self) -> &crate::path_size::PathSize {
        &self.path_size
    }

    /// Has the far end sent an authenticated packet within `window`?
    pub fn heard_within(&self, window: Duration) -> bool {
        let last = self.last_inbound.load(Ordering::Acquire);
        let window_ns = u64::try_from(window.as_nanos()).unwrap_or(u64::MAX);
        current_timestamp().saturating_sub(last) <= window_ns
    }

    /// Update last activity timestamp
    #[inline]
    pub fn touch(&self) {
        self.last_activity
            .store(current_timestamp(), Ordering::Release);
    }

    /// Nanoseconds since epoch of the last activity. Useful for
    /// tests / diagnostics that need to observe whether `touch`
    /// has been called.
    #[inline]
    pub fn last_activity_ns(&self) -> u64 {
        self.last_activity.load(Ordering::Acquire)
    }

    /// Check if session has timed out
    #[inline]
    pub fn is_timed_out(&self, timeout: Duration) -> bool {
        let last = self.last_activity.load(Ordering::Acquire);
        let now = current_timestamp();
        let timeout_ns = u64::try_from(timeout.as_nanos()).unwrap_or(u64::MAX);
        now.saturating_sub(last) > timeout_ns
    }

    /// Is this session considered live LOCALLY?
    ///
    /// Advisory local state (see the `active` field). NOT a
    /// receive-lifetime predicate: an inactive session is still a
    /// legitimate peer whose frames must be processed, so an ingress
    /// asking "may I still process work captured against this
    /// incarnation?" MUST ask
    /// [`Self::is_receive_lifetime_retired`] instead.
    #[inline]
    pub fn is_active(&self) -> bool {
        self.active.load(Ordering::Acquire)
    }

    /// Mark the session not-live locally. See [`Self::is_active`];
    /// this does NOT retire the receive lifetime.
    #[inline]
    pub fn deactivate(&self) {
        self.active.store(false, Ordering::Release);
    }

    /// End this incarnation's receive lifetime (**NR3**). One-way.
    ///
    /// Called only by the retirement paths. Deliberately distinct
    /// from [`Self::deactivate`] — see the
    /// `receive_lifetime_retired` field for why merging them is a
    /// bug, not a simplification.
    #[inline]
    pub fn retire_receive_lifetime(&self) {
        self.receive_lifetime_retired.store(true, Ordering::Release);
    }

    /// Has this incarnation's receive lifetime ended (**NR3**)?
    ///
    /// `true` ⇒ the handle a captured frame carries names a retired
    /// incarnation, and that frame must be refused before decrypt,
    /// dispatch or reassembly. Unlike the reassembly retirement
    /// marker this never expires and is never evicted, so it still
    /// answers for a frame that outlived `GROUP_TTL` or lost its
    /// marker to `MAX_RETIRED_SESSIONS` churn.
    #[inline]
    pub fn is_receive_lifetime_retired(&self) -> bool {
        self.receive_lifetime_retired.load(Ordering::Acquire)
    }

    /// Get all stream IDs
    pub fn stream_ids(&self) -> Vec<u64> {
        self.streams.iter().map(|r| *r.key()).collect()
    }

    /// Get the number of streams
    pub fn stream_count(&self) -> usize {
        self.streams.len()
    }

    /// `true` if any application stream is currently open on this
    /// session. Control-plane traffic rides a separate sequence space
    /// and is not counted. Used by the NAT-traversal direct-path
    /// upgrade's busy gate (`NAT_TRAVERSAL_V2_PLAN.md` C3): a session
    /// carrying live streams must not be swapped out from under them.
    pub fn has_open_streams(&self) -> bool {
        !self.streams.is_empty()
    }

    /// `true` if any open stream's id satisfies `counts`. Lets a caller
    /// that knows which ids are control-plane (subprotocol frames ride a
    /// stream whose id is the subprotocol id) ask about application
    /// streams only.
    pub fn has_open_streams_where(&self, counts: impl Fn(u64) -> bool) -> bool {
        self.streams.iter().any(|entry| counts(*entry.key()))
    }

    /// `true` if any stream on this session has unacked in-flight
    /// reliable data (a non-empty retransmit window). Walks the live
    /// streams and short-circuits on the first with pending packets.
    /// Companion to [`Self::has_open_streams`] for the upgrade busy
    /// gate — swapping the session would drop this in-flight data with
    /// no retransmit on the new session.
    pub fn has_unacked(&self) -> bool {
        self.streams
            .iter()
            .any(|entry| entry.value().with_reliability(|r| r.has_pending()))
    }
}

impl std::fmt::Debug for NetSession {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NetSession")
            .field("session_id", &format!("{:016x}", self.session_id))
            .field("peer_addr", &self.peer_addr)
            .field("stream_count", &self.streams.len())
            .field("active", &self.active.load(Ordering::Relaxed))
            .finish()
    }
}

/// A fire-and-forget stream's loss checkpoint: the sent watermark at
/// a monotonic instant. See
/// [`StreamState::reclaim_lost_fire_and_forget_credit`].
#[derive(Debug, Clone, Copy)]
struct ReclaimCheckpoint {
    /// `tx_bytes_sent` when the checkpoint was taken.
    sent: u64,
    /// When it was taken.
    at: Instant,
}

/// How many bytes a fire-and-forget stream had sent up to some of its
/// sequences.
///
/// A grant for such a stream says how many bytes arrived and the highest
/// sequence among them ([`NamedSeq`]). With what was sent up to there, that
/// tells what was lost. A packet that was only overtaken counts as lost until it
/// arrives, and then no more ([`StreamState::apply_grant`]).
///
/// One for each part of the window will do. A loss is then known a little later,
/// and the marks of a whole window fit in a few cache lines.
#[derive(Debug, Default)]
struct SentMarks {
    /// Oldest first.
    marks: VecDeque<SentMark>,
    /// How long it took from the newest mark that a grant named to that grant.
    /// One that names a later sequence tells nothing: that may have been sent
    /// much later, after a pause.
    round_trip: Option<Duration>,
    least_round_trip: LeastRoundTrip,
    /// Since when every round trip was long. If one that began after that is
    /// long as well, there is a queue. Otherwise something only stopped for a
    /// moment, such as a busy host, and what was on its way then was late.
    slow_since: Option<Instant>,
    /// When a round trip last showed a queue.
    queued_at: Option<Instant>,
    /// How often time has decided since the peer was heard.
    silent: u32,
}

#[derive(Debug, Clone, Copy)]
struct SentMark {
    /// The sequences below `end` have this many `bytes`.
    end: u64,
    bytes: u64,
    at: Instant,
}

impl SentMarks {
    /// Marks per window.
    const PER_WINDOW: u32 = 32;
    /// What is on its way fits in the window, but for control sends.
    const MOST: usize = 2 * Self::PER_WINDOW as usize;

    /// The sequences below `end` were sent, `bytes` in all.
    fn sent(&mut self, end: u64, bytes: u64, window: u32) {
        let apart = u64::from(window / Self::PER_WINDOW);
        if (self.marks.back()).is_some_and(|last| bytes < last.bytes.saturating_add(apart)) {
            return;
        }
        if self.marks.len() == Self::MOST {
            self.marks.pop_front();
        }
        let at = SystemClock::now();
        self.marks.push_back(SentMark { end, bytes, at });
    }

    /// The peer has seen sequences below `end`. The bytes that were sent below
    /// it: at least, if that is news, and at most, if that is known.
    fn seen(&mut self, end: u64) -> (Option<u64>, Option<u64>) {
        self.silent = 0;
        let mut newest = None;
        while let Some(mark) = self.marks.front().copied().filter(|mark| mark.end <= end) {
            newest = Some(mark);
            self.marks.pop_front();
        }
        let named = newest.filter(|mark| mark.end == end);
        if let Some(mark) = named {
            let now = SystemClock::now();
            let round_trip = now.saturating_duration_since(mark.at);
            let least = self.least_round_trip.with(round_trip, now);
            if round_trip <= least + LOSSY_QUEUE.max(least / 4) {
                self.slow_since = None;
            } else if mark.at >= *self.slow_since.get_or_insert(now) {
                self.queued_at = Some(now);
            }
            self.round_trip = Some(round_trip);
        }
        let at_most = named.or(self.marks.front().copied());
        let at_least = newest.filter(|_| !self.is_queued());
        (at_least.map(|m| m.bytes), at_most.map(|m| m.bytes))
    }

    /// Whether there is a queue on the path, or was one a moment ago.
    fn is_queued(&self) -> bool {
        self.queued_at.is_some_and(|at| at.elapsed() < QUEUE_HOLDS)
    }

    /// See [`FIRE_AND_FORGET_RECLAIM_AFTER`].
    fn reclaim_after(&self) -> Duration {
        let most = FIRE_AND_FORGET_RECLAIM_AFTER;
        let round_trip = self.round_trip.filter(|_| !self.is_queued());
        round_trip.map_or(most, |round_trip| {
            round_trip
                .saturating_mul(RECLAIM_ROUND_TRIPS)
                .max(LEAST_RECLAIM_AFTER)
                .saturating_mul(1 << self.silent.min(16))
                .min(most)
        })
    }
}

/// Per-stream state for multiplexing.
pub struct StreamState {
    /// Next sequence number to send
    tx_seq: AtomicU64,
    /// Last received sequence number
    rx_seq: AtomicU64,
    /// Reliability mode for this stream
    reliability: parking_lot::Mutex<Box<dyn ReliabilityMode>>,
    /// The session's, for a mode that replaces this one.
    path: Option<Arc<Path>>,
    /// See [`Self::set_tx_stalled`].
    tx_stalled: AtomicBool,
    /// Inbound event queue (for poll_shard)
    inbound: SegQueue<StoredEvent>,
    /// Stream is active
    active: AtomicBool,
    /// Nanoseconds since epoch of the last activity (send or receive).
    /// Used by the session's idle-eviction sweep.
    last_activity: AtomicU64,
    /// Whether this stream's reliability mode is the reliable one.
    /// Mirrors the boxed mode behind `reliability` so the common
    /// "is this stream reliable" question costs one atomic load
    /// instead of a mutex acquisition.
    ///
    /// **Monotonic, never a downgrade.** A stream opens with the
    /// mode its first opener asked for, but RELIABLE is a strictly
    /// stronger contract than fire-and-forget and the traffic, not
    /// the first open, is what decides whether it is owed: see
    /// [`Self::ensure_reliable`].
    reliable_mode: AtomicBool,
    /// **Where** this stream became reliable on the RECEIVE side:
    /// the first reliable sequence the peer put on it, or
    /// `u64::MAX` while the stream is still fire-and-forget.
    ///
    /// `reliable_mode` says the contract changed;
    /// [`Self::rx_stream_mode`] pairs it with this to say where, and
    /// that is the fact the ACK accounting and the consumer cursor
    /// both need: below the boundary a gap is a fire-and-forget loss
    /// no retransmit can fill, at or above it a gap is a reliable
    /// obligation that must never be acknowledged unreceived.
    rx_mode_boundary: AtomicU64,
    /// Whether `rx_mode_boundary` is the sender's STATED boundary
    /// ([`crate::protocol::PacketFlags::MODE_BOUNDARY`]) or the
    /// conservative one this receiver assumed on seeing reliable
    /// traffic without the signal. An assumed boundary may be
    /// raised by the signal; a stated one is final, so a peer
    /// cannot re-signal a higher boundary to make this receiver
    /// concede reliable sequences it already holds.
    rx_boundary_signalled: AtomicBool,
    /// **Where** this stream became reliable on the SEND side: the
    /// first reliable sequence this sender put on it, or `u64::MAX`
    /// while it has sent none.
    ///
    /// Tracked separately from the receive half because the two
    /// directions of one stream id are independent: a peer sending
    /// us reliable traffic does not promote what we send, and only
    /// the send half may stamp the boundary flag. Its other job is
    /// the producer contract — once a stream is promoted, a
    /// still-open fire-and-forget handle's flag is a *request* and
    /// this is the contract (see `LeafSession::build_packets`).
    tx_mode_boundary: AtomicU64,
    /// The `resume_at` of the last reset this side told the peer of, and of
    /// the last one after which the stream went on. 0 before any. No lower
    /// sequence is handed back ([`Self::hand_back_tx_seq`]). Both change only
    /// under the lock of `reliability`.
    tx_reset_at: AtomicU64,
    tx_resumed_at: AtomicU64,
    /// Of `tx_bytes_sent`, what was sent before that reset, and by a closed
    /// predecessor, which a reset may still be about.
    tx_reset_bytes: AtomicU64,
    /// Something may have been lost that nobody has written off, and which bytes
    /// it was is not to be told: among those sent before and after a reset, or
    /// before the stream became reliable, by a closed predecessor included. See
    /// [`Self::settle`].
    tx_unsettled: AtomicBool,
    /// Fair-scheduler quantum multiplier (1 = equal share).
    fairness_weight: u8,
    /// Configured initial credit window in **bytes** for this stream's
    /// send path. `0` disables backpressure entirely (v1 "unbounded"
    /// escape hatch). Non-zero: `tx_credit_remaining` starts here and
    /// is decremented on each socket send.
    tx_window: AtomicU32,
    /// `tx_window` as the stream was opened. It only grows from the default.
    opened_window: u32,
    /// Whether a send was refused for a full window since it last grew, and
    /// what had been sent then ([`Self::wants_larger_window`]).
    window_was_full: AtomicBool,
    grown_at: AtomicU64,
    /// **The credit ledger.** Every operation on it, in whatever order, keeps
    ///
    /// `tx_credit_remaining + (tx_bytes_sent - max_consumed_seen)
    /// == tx_window + overdraft`,
    ///
    /// where a successor that does not know its receiver yet has part of the
    /// left side in [`Continuation::withheld`]. `max_consumed_seen` is the
    /// highest total the receiver has reported, plus `tx_written_off`: what it
    /// will never report. So each byte sent ends in one of three ways, once:
    /// the receiver reports it, the send is cancelled and refunded, or it is
    /// written off. When nothing is on its way any more, the whole window is
    /// open again.
    ///
    /// Who writes off is whoever knows that a byte is lost: on a stream that
    /// sends fire-and-forget, time
    /// ([`Self::reclaim_lost_fire_and_forget_credit`]); below a reset, its
    /// acknowledgement ([`Self::resume_send`]). Where it cannot be told which
    /// bytes were lost, `tx_unsettled` is set, and it is done once the receiver
    /// has every sequence ([`Self::settle`]). That is not done otherwise: a
    /// receiver may hold back what it reports, to slow the sender down. If a
    /// byte written off is reported after all, the write-off is taken back
    /// ([`Self::apply_authoritative_grant`]).
    ///
    /// The property test `the_window_is_whole_once_all_is_settled` holds it to
    /// that.
    ///
    /// Bytes of send credit the sender may still use on this stream
    /// before `send_on_stream` returns `StreamError::Backpressure`.
    /// Decremented on each socket send (atomic CAS). Recomputed
    /// authoritatively from `tx_bytes_sent - max_consumed_seen` on
    /// every inbound `StreamWindow` grant. When `tx_window == 0`,
    /// admission short-circuits and this counter is not consulted.
    tx_credit_remaining: AtomicU32,
    /// Cumulative bytes this sender has committed to the wire on
    /// this stream, across all lifetime credit acquisitions. Bumped
    /// when `try_acquire_tx_credit` admits; rolled back when a
    /// guard drops without commit (refund). The grant handler
    /// reconciles `tx_credit_remaining` against this and
    /// `max_consumed_seen`, so lost grants self-heal on the next
    /// grant arrival.
    tx_bytes_sent: AtomicU64,
    /// Highest `total_consumed` observed from the receiver on this
    /// stream. Monotonic — out-of-order / duplicate grants are
    /// ignored. Updated under CAS to protect the monotonicity
    /// invariant against concurrent grant-dispatch tasks.
    max_consumed_seen: AtomicU64,
    /// Control-plane bytes this sender put on the wire that
    /// `tx_credit_remaining` could not pay for: **debt**, not
    /// forgiveness.
    ///
    /// An unconditional control debit
    /// ([`StreamState::note_tx_bytes_sent`]) has no caller to refuse,
    /// so the remaining credit floors at zero and the shortfall
    /// accrues here. Without the debt term the next authoritative
    /// grant credited the control frame's newly-consumed delta back
    /// into `tx_credit_remaining` while the application bytes that
    /// were holding the window were still outstanding — the window
    /// reopened for data the receiver had never seen.
    ///
    /// [`StreamState::apply_authoritative_grant`] retires debt before
    /// it reopens application credit, and a never-admitted control
    /// send gives its debt back through
    /// [`StreamState::refund_control_debit`].
    overdraft: AtomicU64,
    /// See [`NetSession::resume_after_reset`].
    resumes: AtomicBool,
    /// `resume_at` of the last reset the peer sent; `u64::MAX` before any.
    rx_reset_at: AtomicU64,
    /// Where a predecessor of this receive half stopped that was closed with
    /// something missing. What arrives below is accepted like the rest, and not
    /// delivered.
    rx_left_below: AtomicU64,
    /// A successor's unresolved continuation (RPC-04): `Some` from
    /// [`Self::continue_from`] until the first grant that names this
    /// lifetime tells a receiver that kept its stream from a fresh one.
    continued: parking_lot::Mutex<Option<Continuation>>,
    /// The first sequence of this lifetime.
    tx_starts_at: AtomicU64,
    /// What was sent without keeping it and is not told by
    /// [`Self::unkept_prefix`]: by predecessors, and since this stream became
    /// reliable. Taken under the lock of `reliability`, or alone.
    unkept: parking_lot::Mutex<Unkept>,
    /// The first sequence of a successor, or 0. Only a grant that names a
    /// later one speaks for this lifetime.
    tx_first_seq: AtomicU64,
    /// See [`ClosedTxTail::ledger_from`].
    tx_ledger_from: AtomicU64,
    /// When this lifetime began.
    tx_opened_at: Instant,
    /// Bytes this sender has **written off as lost** on a
    /// fire-and-forget stream ([`FIRE_AND_FORGET_RECLAIM_AFTER`]).
    ///
    /// A receiver's `total_consumed` counts only bytes that arrived,
    /// and on a fire-and-forget stream a lost packet never does: its
    /// bytes stayed outstanding forever, every loss shrank the window
    /// for good, and once a window's worth was lost the stream could
    /// never send again (found by the sharded-match S0b run, where a
    /// relayed player's lossy netcode stream wedged after ~64 KiB).
    /// Written-off bytes are added to every later grant's
    /// `total_consumed`, because the receiver's count now trails this
    /// sender's by exactly them. A grant whose corrected total
    /// overshoots the sent watermark proves some written-off bytes
    /// arrived after all, and gives that much back (see
    /// [`StreamState::apply_authoritative_grant`]).
    tx_written_off: AtomicU64,
    /// The loss checkpoint the write-off is measured against: the sent
    /// watermark at a monotonic instant. See
    /// [`StreamState::reclaim_lost_fire_and_forget_credit`] for the
    /// invariant. Behind a lock rather than two atomics so the pair is
    /// read and rolled as one, by one winner; it is only touched on a
    /// grant or a refused send of a fire-and-forget stream, never on
    /// the admitted-send hot path.
    tx_reclaim_checkpoint: parking_lot::Mutex<ReclaimCheckpoint>,
    /// Forgotten whenever `tx_bytes_sent` changes for sequences that were given
    /// out before: time decides about those.
    tx_marks: parking_lot::Mutex<SentMarks>,
    /// Number of `send_on_stream` calls that returned
    /// `StreamError::Backpressure` since this stream opened.
    backpressure_events: AtomicU64,
    /// Cumulative `StreamWindow` grants received on this stream
    /// (sender side). Does not count bytes — counts grant packets.
    credit_grants_received: AtomicU64,
    /// Cumulative `StreamWindow` grants emitted on this stream
    /// (receiver side). Counts grant packets, not bytes.
    credit_grants_sent: AtomicU64,
    /// Receive-side credit bookkeeping. See [`RxCreditState`].
    rx_credit: RxCreditState,
    /// Monotonic lifetime id issued by the owning `NetSession` when
    /// this state was created. Close + recreate of the same
    /// `stream_id` produces a fresh `StreamState` with a new epoch;
    /// stale `Stream` handles, `TxSlotGuard`s and `ControlDebitGuard`s
    /// must fail an equality check against this value before acting
    /// on the state.
    ///
    /// **Every** session-owned state carries a real one: the implicit
    /// creation paths (`get_or_create_stream`,
    /// `get_or_create_stream_for_packet`) allocate from the same
    /// counter `open_stream_full` uses. `0` only appears on a
    /// `StreamState` built standalone through
    /// [`Self::new`]/[`Self::new_full`] and never installed in a
    /// session's map, where there is no successor to confuse it with.
    epoch: u64,
    /// Out-of-order arrivals this receiver is holding so a reliable
    /// stream delivers in sequence order. Empty for every
    /// fire-and-forget stream and for every reliable stream on a
    /// link that is not reordering, which is why it is created lazily
    /// rather than allocated per stream. See [`InOrderBuffer`].
    inorder: parking_lot::Mutex<InOrderBuffer>,
    /// The cut event that this reliable stream is in the middle of.
    pieces: parking_lot::Mutex<crate::pieces::InOrder>,
}

/// The exact stream lifetime one arrival was accepted by (NR4).
///
/// A stream id is reusable: close and reopen produces a fresh
/// [`StreamState`] with a new [`StreamState::epoch`] under the same
/// id, and a fresh handshake produces a whole new session whose
/// epoch counter restarts. So neither half identifies a lifetime on
/// its own — the pair does. It is captured where a sequence is
/// ACCEPTED and checked where its frame is INSERTED, which is the
/// only way a receive path that releases its map guard between the
/// two can prove it is still talking to the same stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StreamLifetime {
    /// The session incarnation that accepted the sequence.
    pub session_id: u64,
    /// That session's per-stream lifetime id.
    pub epoch: u64,
}

/// One arrival a reliable stream is holding until the sequences
/// before it are delivered.
///
/// Keeps the decrypted bytes and the header they were parsed from,
/// because that is what the dispatch path consumes: the packet has
/// already paid AEAD and been admitted by the replay window, and
/// neither is repeatable.
pub struct HeldFrame {
    /// The header (and source) the frame arrived with.
    pub parsed: ParsedPacket,
    /// The frame's decrypted payload.
    pub decrypted: Bytes,
}

/// The bounded per-stream hold that makes reliable delivery FIFO.
///
/// **Why the receiver holds rather than the consumer reassembling.**
/// `Reliability::Reliable` promises gap-free delivery *in sequence
/// order*; a receiver that pushed arrivals through in wire order
/// delegated that promise to every consumer, and the consumers that
/// did not implement a reorder buffer (an nRPC service handler, for
/// one) simply observed the wire's order — so a link that reordered,
/// or a retransmit that healed a gap late, was silently delivered
/// out of order on the one mode whose contract forbids it.
///
/// **The bound is the receive window, and the refusal is the point.**
/// Capacity is reserved *before* the sequence is accepted, because
/// accepting one records it as received (and SACKs it), after which
/// the sender drops it from its retransmit window and this side is
/// the only copy. A frame that does not fit is therefore never
/// accepted: the sequence stays outstanding, the sender keeps its
/// descriptor, and the ordinary NACK/RTO path brings it back.
///
/// Every stream may hold as much as its own window. The sender's may be
/// larger, as it grows while the stream runs: beyond its own window a stream
/// holds up to [`LARGEST_STREAM_WINDOW_BYTES`], from a pool that all streams
/// of the session share.
struct InOrderBuffer {
    /// Held frames by sequence. A repeat of a held sequence replaces
    /// its entry rather than queueing a second copy of it.
    held: std::collections::BTreeMap<u64, HeldFrame>,
    /// What the held frames cost ([`Self::cost`]).
    bytes: usize,
    /// What this stream may hold without asking the pool.
    own: usize,
    /// What it has from the pool: `bytes` beyond `own`.
    pooled: usize,
    /// What all streams of the session have from it.
    pool: Arc<AtomicUsize>,
}

/// What the streams of one session may hold beyond a window each.
const REORDER_POOL_BYTES: usize = 4 << 20;

impl InOrderBuffer {
    fn new(own: usize) -> Self {
        Self {
            held: Default::default(),
            bytes: 0,
            own,
            pooled: 0,
            pool: Arc::default(),
        }
    }

    /// A frame's bytes. A small one counts as much as the retransmit window
    /// reckons with, so that many small ones are bounded too.
    fn cost(bytes: usize) -> usize {
        bytes.max(ReliableStream::MIN_TRACKED_PACKET_BYTES as usize)
    }

    fn has_room(&self, bytes: usize) -> bool {
        let total = self.bytes.saturating_add(Self::cost(bytes));
        if self.held.is_empty() || total <= self.own {
            return true;
        }
        let more = total - self.own - self.pooled;
        total <= LARGEST_STREAM_WINDOW_BYTES as usize
            && self.pool.load(Ordering::Relaxed) + more <= REORDER_POOL_BYTES
    }

    fn insert(&mut self, seq: u64, frame: HeldFrame) -> bool {
        let mut bytes = self.bytes + Self::cost(frame.decrypted.len());
        let replaced = self.held.insert(seq, frame);
        if let Some(previous) = &replaced {
            bytes -= Self::cost(previous.decrypted.len());
        }
        self.set_bytes(bytes);
        replaced.is_none()
    }

    fn remove(&mut self, seq: u64) -> Option<HeldFrame> {
        let frame = self.held.remove(&seq)?;
        self.set_bytes(self.bytes - Self::cost(frame.decrypted.len()));
        Some(frame)
    }

    /// Drop the frames below `below`.
    fn clear_below(&mut self, below: u64) -> usize {
        let kept = self.held.split_off(&below);
        let dropped = std::mem::replace(&mut self.held, kept);
        let cost = |frame: &HeldFrame| Self::cost(frame.decrypted.len());
        self.set_bytes(self.bytes - dropped.values().map(cost).sum::<usize>());
        dropped.len()
    }

    fn set_bytes(&mut self, bytes: usize) {
        self.bytes = bytes;
        let pooled = bytes.saturating_sub(self.own);
        if pooled > self.pooled {
            self.pool.fetch_add(pooled - self.pooled, Ordering::Relaxed);
        } else if pooled < self.pooled {
            self.pool.fetch_sub(self.pooled - pooled, Ordering::Relaxed);
        }
        self.pooled = pooled;
    }
}

impl Drop for InOrderBuffer {
    fn drop(&mut self) {
        self.set_bytes(0);
    }
}

/// Receive-side credit bookkeeping for the v2 round-trip window.
///
/// Tracks how much credit this receiver has extended to the sender
/// vs how much it has "consumed" (accepted off the wire).
///
/// **Accounting cadence:** this is receive-time accounting, NOT
/// application-drain accounting. Every accepted packet calls
/// [`Self::on_bytes_consumed`] from
/// the dispatch loop (`mesh.rs::process_local_packet`), which
/// bumps both `consumed` and `granted` by the on-wire byte
/// count. The "outstanding" credit (`granted - consumed`)
/// therefore stays pinned at the initial window — every byte
/// received is paired with a matching grant.
///
/// This shape exists to close the v1 io::Error-on-full-kernel-
/// buffer gap (a single serial sender used to run
/// `Transport(io::Error)` into a full kernel buffer). Per-stream
/// kernel-buffer protection comes from the round-trip grant
/// loop; per-application throttling comes from a separate
/// mechanism (per-shard queue-depth limits).
///
/// An earlier version of this docstring described a
/// threshold-emit pattern ("when outstanding dips below half
/// the window, a grant is emitted"). That description didn't
/// match the implementation and contradicted the v2 design
/// goal — it has been superseded by the description above.
///
/// `window_bytes` is the per-grant chunk size — also the size of the
/// sender's implicit initial window at open time. `0` disables
/// receive-side bookkeeping entirely (matches the "unbounded" sender
/// escape hatch).
pub struct RxCreditState {
    /// Total credit granted to the sender since stream open, including
    /// the implicit initial window. Saturating u64 — 2^64 bytes is
    /// ~18 exabytes, no realistic workload wraps.
    granted: AtomicU64,
    /// Total inbound bytes this receiver has accepted. Incremented on
    /// the receive path as packets land on this stream. Invariant:
    /// `consumed <= granted` (unless the sender overshoots the initial
    /// window before the first grant — recoverable transient).
    consumed: AtomicU64,
    /// Per-grant chunk size (bytes). Equal to the sender's initial
    /// window at open time. Used by the caller to size grant emission
    /// — see [`Self::on_bytes_consumed`]. `0` disables emission
    /// (the v1 unbounded escape hatch).
    window_bytes: u32,
}

impl RxCreditState {
    /// Go on counting from `consumed`.
    fn continue_from(&mut self, consumed: u64) {
        *self.granted.get_mut() += consumed;
        *self.consumed.get_mut() = consumed;
    }

    fn new(window_bytes: u32) -> Self {
        Self {
            // Prime `granted` with the implicit initial window —
            // matches the sender's starting `tx_credit_remaining`, so
            // the first `on_bytes_consumed` calls reduce "outstanding"
            // rather than go negative.
            granted: AtomicU64::new(window_bytes as u64),
            consumed: AtomicU64::new(0),
            window_bytes,
        }
    }

    /// Bytes of credit outstanding — what the sender believes it can
    /// still send before hitting backpressure, from this receiver's
    /// local view.
    #[inline]
    pub fn outstanding(&self) -> u64 {
        // Read `consumed` first, then `granted`. Paired with the
        // publication order in `on_bytes_consumed` (granted first,
        // then consumed), this guarantees `granted >= consumed`:
        // if our `consumed` load observes a writer's increment, the
        // writer's earlier `granted` increment is already visible to
        // our subsequent `granted` load. Pre-fix the loads ran in
        // the opposite order and `saturating_sub` masked transient
        // `consumed > granted` to zero, surfacing a false "no
        // outstanding bytes" reading to metrics during contention.
        let c = self.consumed.load(Ordering::Acquire);
        let g = self.granted.load(Ordering::Acquire);
        g.saturating_sub(c)
    }

    /// Total bytes consumed since stream open.
    #[inline]
    pub fn consumed(&self) -> u64 {
        self.consumed.load(Ordering::Acquire)
    }

    /// Total bytes granted (including the implicit initial window).
    #[inline]
    pub fn granted(&self) -> u64 {
        self.granted.load(Ordering::Acquire)
    }

    /// Per-grant chunk size this receiver extends.
    #[inline]
    pub fn window_bytes(&self) -> u32 {
        self.window_bytes
    }

    /// Record `bytes` consumed off the wire and return the receiver's
    /// new cumulative consumed-byte count, which the caller ships as
    /// the `total_consumed` field of an authoritative `StreamWindow`
    /// grant. Returns `None` when receive-side bookkeeping is
    /// disabled (`window_bytes == 0`).
    ///
    /// Authoritative grants are self-healing: each grant carries the
    /// receiver's full picture, so a single lost grant is reconciled
    /// by the next one. That's what keeps the sender's credit from
    /// permanently draining when data packets OR grants are dropped
    /// on the wire. One grant per inbound packet is the simplest
    /// cadence; on lossy links the receiver may emit more frequently,
    /// and a future enhancement can batch grants without changing
    /// the wire format.
    pub fn on_bytes_consumed(&self, bytes: u64) -> Option<u64> {
        if self.window_bytes == 0 {
            return None;
        }
        // The v2 design intentionally accounts at receive time
        // (not application-drain time) — see `mesh.rs:3110-3135`
        // ("Accounting runs at receive time (not drain time); this
        // closes the v1 gap where a single serial sender ran
        // `Transport(io::Error)` into a full kernel buffer"). The
        // credit window is for kernel-buffer protection, not
        // application-side throttling; the latter is provided by
        // per-shard queue-depth limits.
        //
        // Every call mints a matching grant of `bytes`, returning
        // the running cumulative consumed count for the caller to
        // ship as `total_consumed` in an authoritative
        // `StreamWindow` packet.
        //
        // Order matters: bump `granted` BEFORE `consumed` so a
        // concurrent `outstanding()` reader that observes the new
        // `consumed` is guaranteed to see the matching `granted`
        // bump as well. With the opposite order, the reader's
        // computation `granted - consumed` could transiently see
        // `consumed > granted` (saturated to zero), surfacing a
        // false "window drained" snapshot to metrics under
        // contention.
        self.granted.fetch_add(bytes, Ordering::AcqRel);
        let new_consumed = self.consumed.fetch_add(bytes, Ordering::AcqRel) + bytes;
        Some(new_consumed)
    }
}

impl std::fmt::Debug for RxCreditState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RxCreditState")
            .field("granted", &self.granted.load(Ordering::Relaxed))
            .field("consumed", &self.consumed.load(Ordering::Relaxed))
            .field("window_bytes", &self.window_bytes)
            .finish()
    }
}

impl StreamState {
    /// Create a new stream state
    pub fn new(reliable: bool) -> Self {
        Self::new_with_weight(reliable, 1)
    }

    /// Create a new stream state with a fair-scheduler weight.
    ///
    /// Uses [`DEFAULT_STREAM_WINDOW_BYTES`] for the initial credit
    /// window — implicitly created receive-side streams (via
    /// `NetSession::get_or_create_stream`) inherit the default so
    /// `RxCreditState` can mint grants on threshold crossings.
    /// Callers that need a specific window go through
    /// [`Self::new_full`].
    pub fn new_with_weight(reliable: bool, fairness_weight: u8) -> Self {
        Self::new_full(reliable, fairness_weight, DEFAULT_STREAM_WINDOW_BYTES)
    }

    /// Create a new stream state with full config (weight + tx window)
    /// and **no** lifetime id.
    ///
    /// Epoch `0` is only safe for a state the caller owns outright and
    /// never installs in a `NetSession`'s stream map: with no
    /// predecessor or successor under the same id, nothing compares
    /// against it. Every session-owned state — explicit
    /// (`open_stream_full`) or implicit
    /// (`NetSession::implicit_stream_state`) — allocates a real one
    /// through [`Self::new_full_with_epoch`].
    pub fn new_full(reliable: bool, fairness_weight: u8, tx_window: u32) -> Self {
        Self::new_full_with_epoch(reliable, fairness_weight, tx_window, 0)
    }

    /// Create a new stream state with a caller-supplied lifetime id.
    ///
    /// Sessions call this from `open_stream_full` and
    /// `implicit_stream_state` with a monotonic epoch; stale `Stream`
    /// handles, `TxSlotGuard`s and `ControlDebitGuard`s from a prior
    /// lifetime of the same `stream_id` fail the epoch check against
    /// the new state.
    pub fn new_full_with_epoch(
        reliable: bool,
        fairness_weight: u8,
        tx_window: u32,
        epoch: u64,
    ) -> Self {
        // Size the retransmit window to the tx-credit window so the
        // sender can never have more packets in flight than it can
        // retransmit (H-1). Cheap: `pending` grows on demand, so a large
        // window costs no up-front memory.
        let max_pending = ReliableStream::max_pending_for_window(tx_window);
        Self {
            tx_seq: AtomicU64::new(0),
            rx_seq: AtomicU64::new(0),
            reliability: parking_lot::Mutex::new(create_reliability_mode(reliable, max_pending)),
            path: None,
            tx_stalled: AtomicBool::new(false),
            inbound: SegQueue::new(),
            active: AtomicBool::new(true),
            last_activity: AtomicU64::new(current_timestamp()),
            reliable_mode: AtomicBool::new(reliable),
            rx_mode_boundary: AtomicU64::new(if reliable { 0 } else { u64::MAX }),
            rx_boundary_signalled: AtomicBool::new(false),
            tx_mode_boundary: AtomicU64::new(u64::MAX),
            tx_reset_at: AtomicU64::new(0),
            tx_resumed_at: AtomicU64::new(0),
            tx_reset_bytes: AtomicU64::new(0),
            tx_unsettled: AtomicBool::new(false),
            tx_starts_at: AtomicU64::new(0),
            unkept: Default::default(),
            tx_first_seq: AtomicU64::new(0),
            tx_ledger_from: AtomicU64::new(0),
            tx_opened_at: SystemClock::now(),
            fairness_weight: fairness_weight.max(1),
            tx_window: AtomicU32::new(tx_window),
            opened_window: tx_window,
            window_was_full: AtomicBool::new(false),
            grown_at: AtomicU64::new(0),
            // Implicit initial window: the sender starts with full
            // credit so the first send doesn't eat a handshake round
            // trip.
            tx_credit_remaining: AtomicU32::new(tx_window),
            tx_bytes_sent: AtomicU64::new(0),
            max_consumed_seen: AtomicU64::new(0),
            overdraft: AtomicU64::new(0),
            resumes: AtomicBool::new(false),
            rx_reset_at: AtomicU64::new(u64::MAX),
            rx_left_below: AtomicU64::new(0),
            continued: parking_lot::Mutex::new(None),
            tx_written_off: AtomicU64::new(0),
            tx_reclaim_checkpoint: parking_lot::Mutex::new(ReclaimCheckpoint {
                sent: 0,
                at: SystemClock::now(),
            }),
            tx_marks: Default::default(),
            backpressure_events: AtomicU64::new(0),
            credit_grants_received: AtomicU64::new(0),
            credit_grants_sent: AtomicU64::new(0),
            rx_credit: RxCreditState::new(tx_window),
            epoch,
            // A window of `0` disables backpressure, not the hold: one full
            // packet can always be held.
            inorder: parking_lot::Mutex::new(InOrderBuffer::new(
                (tx_window as usize).max(crate::protocol::MAX_PACKET_SIZE),
            )),
            pieces: Default::default(),
        }
    }

    /// See [`ReliabilityMode::join_path`].
    fn join_path(&mut self, path: &Arc<Path>) {
        self.reliability.get_mut().join_path(path);
        self.path = Some(Arc::clone(path));
    }

    /// What this stream's send half leaves for a successor (RPC-04).
    pub fn tail(&self) -> ClosedTxTail {
        let sent = self.tx_bytes_sent.load(Ordering::Acquire);
        ClosedTxTail {
            next_seq: self.tx_seq.load(Ordering::Acquire),
            tx_bytes_sent: sent,
            sent_to_known: self.continued.lock().map_or(sent, |c| c.carried_sent),
            max_consumed_seen: self.max_consumed_seen.load(Ordering::Acquire),
            written_off: self.tx_written_off.load(Ordering::Acquire),
            ledger_from: self.tx_ledger_from.load(Ordering::Acquire),
        }
    }

    /// Continue a closed predecessor's send half (RPC-04): its sequence
    /// space, and its byte ledger, which a receiver that kept its stream
    /// reports cumulatively.
    ///
    /// A FRESH receiver counts from zero again, so the first total that
    /// names this lifetime ([`Self::apply_grant`]) decides which it is: at
    /// or above the total `M` reported to the predecessor it is one that kept
    /// its stream (its total never goes down), below `M` a fresh one, and
    /// the ledger is rebased onto this lifetime's own bytes. To keep that
    /// test unambiguous, fewer than `M` bytes go in flight until then — a
    /// fresh receiver cannot have consumed more than was sent.
    ///
    /// A predecessor that was reported less than one event leaves too little
    /// for that test without starving the successor, so that nothing is kept
    /// back. A fresh receiver may then be taken for one that kept its stream.
    /// The window is a little too small after that, until the receiver has
    /// everything ([`Self::settle`]) or for [`FIRE_AND_FORGET_RECLAIM_AFTER`].
    fn continue_from(&self, tail: ClosedTxTail) {
        self.tx_seq.store(tail.next_seq, Ordering::Release);
        self.tx_first_seq.store(tail.next_seq, Ordering::Release);
        self.tx_ledger_from
            .store(tail.ledger_from, Ordering::Release);
        if self.opened_window == 0 {
            return;
        }
        let reported = tail.max_consumed_seen.saturating_sub(tail.written_off);
        let in_flight = tail.tx_bytes_sent.saturating_sub(tail.max_consumed_seen);
        let window = u64::from(self.tx_window());
        self.tx_bytes_sent
            .store(tail.tx_bytes_sent, Ordering::Release);
        // A reset of the predecessor may be on its way.
        self.tx_reset_bytes
            .store(tail.tx_bytes_sent, Ordering::Release);
        self.max_consumed_seen
            .store(tail.max_consumed_seen, Ordering::Release);
        self.tx_written_off
            .store(tail.written_off, Ordering::Release);
        self.overdraft
            .store(in_flight.saturating_sub(window), Ordering::Release);
        self.tx_credit_remaining
            .store(window.saturating_sub(in_flight) as u32, Ordering::Release);
        let mut continued = Continuation {
            carried_sent: tail.sent_to_known,
            sent_before: tail.tx_bytes_sent,
            reported,
            withheld: 0,
            lent: 0,
        };
        self.bound(&mut continued);
        *self.continued.lock() = Some(continued);
    }

    /// Apply an authoritative `StreamWindow` grant with this `ack_seq`
    /// ([`NamedSeq`]) — [`Self::apply_authoritative_grant`], first resolving
    /// the ledger that a successor continues (RPC-04).
    ///
    /// A total only counts for this lifetime if its grant names a sequence
    /// past the first one: the receiver has seen a packet of it. A
    /// predecessor's grants, however late, name at most that first one. They
    /// must not be mistaken for a fresh receiver, and pay only for what was
    /// sent before (`credit_predecessor`).
    ///
    /// A receiver that names nothing (0) is of an older version. Its grants
    /// count after [`GRANT_QUARANTINE_WINDOW`].
    pub fn apply_grant(&self, total_consumed: u64, ack_seq: u64) {
        let first_seq = self.tx_first_seq.load(Ordering::Acquire);
        let names_none = || {
            let open_for = SystemClock::now().saturating_duration_since(self.tx_opened_at);
            ack_seq == 0 && open_for >= GRANT_QUARANTINE_WINDOW
        };
        let mut continued = self.continued.lock();
        let named = NamedSeq::decode(ack_seq);
        if first_seq > 0 && named.seq <= first_seq && !names_none() {
            self.credit_grants_received.fetch_add(1, Ordering::Relaxed);
            // An acknowledgement may wait for the first packet of this lifetime
            // and count those after it. One from before the ledger is of a
            // receiver that is gone.
            let ledger_from = self.tx_ledger_from.load(Ordering::Acquire);
            let counts = !named.acknowledged && named.seq > ledger_from;
            if let Some(continued) = continued.as_mut().filter(|_| counts) {
                self.credit_predecessor(continued, total_consumed);
            }
            return;
        }
        // What was sent before a receiver that kept its stream saw a packet of
        // this lifetime, and it has not got.
        let mut left = 0;
        if let Some(c) = *continued {
            // Ordered against admissions, which take this lock to spend
            // credit.
            let _admissions = self.reliability.lock();
            let own = self.tx_bytes_sent().saturating_sub(c.carried_sent);
            if total_consumed >= c.reported {
                // The receiver kept its stream: the carried ledger stands. Or
                // it is a fresh one that was sent as much as that.
                left = c.sent_before;
                if own >= c.reported {
                    self.tx_unsettled.store(true, Ordering::Release);
                }
                self.release(c.withheld);
                self.take_back(c.lent);
            } else {
                // A fresh receiver: from here the ledger counts only this
                // lifetime's bytes, which is what it counts.
                // Any of these that a reset or time wrote off are open again,
                // as it is not known which: they are settled once the receiver
                // has every sequence. No report counted in this before, so that
                // only a write-off can have gone past what was carried.
                if self.max_consumed_seen() > c.carried_sent {
                    self.tx_unsettled.store(true, Ordering::Release);
                }
                self.tx_bytes_sent.store(own, Ordering::Release);
                self.max_consumed_seen.store(0, Ordering::Release);
                self.tx_written_off.store(0, Ordering::Release);
                for mark in [&self.tx_reset_bytes, &self.grown_at] {
                    mark.update(Ordering::AcqRel, Ordering::Acquire, |at| {
                        at.saturating_sub(c.carried_sent)
                    });
                }
                self.tx_reclaim_checkpoint.lock().sent = 0;
                self.tx_marks.lock().marks.clear();
                // The predecessor's debt is owed to a receiver that no longer
                // exists; the fresh one never reports it.
                let window = u64::from(self.tx_window());
                self.overdraft
                    .store(own.saturating_sub(window), Ordering::Release);
                self.tx_credit_remaining
                    .store(window.saturating_sub(own) as u32, Ordering::Release);
            }
            self.tx_ledger_from.store(first_seq, Ordering::Release);
            *continued = None;
        }
        drop(continued);
        let seen = (!named.acknowledged).then_some(named.seq);
        self.apply_total(total_consumed, seen);
        if left > 0 {
            // Lost, or it comes yet, out of order: then a later total gives the
            // credit for it back.
            let _admissions = self.reliability.lock();
            self.write_off(left);
        }
        if self.tx_unsettled.load(Ordering::Relaxed) {
            let _admissions = self.reliability.lock();
            self.settle(Some(ack_seq));
        }
    }

    /// A grant from before this lifetime, while the receiver is not known: some
    /// of what the predecessor had on its way has arrived. No more than that,
    /// whatever the total says.
    fn credit_predecessor(&self, continued: &mut Continuation, total_consumed: u64) {
        let _admissions = self.reliability.lock();
        let total = total_consumed.min(continued.sent_before);
        // Past `sent_before`, all of it was settled by a write-off.
        if total <= continued.reported || self.max_consumed_seen() > continued.sent_before {
            return;
        }
        self.unbound(continued);
        let written_off = self.tx_written_off();
        let paid = (continued.sent_before - total).min(written_off);
        // What it counts of the bytes written off was not lost.
        self.tx_written_off.store(paid, Ordering::Release);
        self.apply_consumed_total(total + paid);
        continued.reported = total;
        self.bound(continued);
    }

    /// Hold the credit to what a receiver that is not known may be sent. Undone
    /// before anything opens the window.
    fn bound(&self, continued: &mut Continuation) {
        self.withhold(continued);
        self.lend(continued);
    }

    fn unbound(&self, continued: &mut Continuation) {
        self.release(std::mem::take(&mut continued.withheld));
        self.take_back(std::mem::take(&mut continued.lent));
    }

    /// A predecessor's bytes may fill the window, and no grant for them come any
    /// more: it was lost, or the receiver has forgotten the stream. Let this
    /// lifetime send one event all the same. The grant for that tells what
    /// became of the others.
    fn lend(&self, continued: &mut Continuation) {
        let own = self.tx_bytes_sent().saturating_sub(continued.sent_before);
        let least = self.tx_window().min(ONE_EVENT_BYTES);
        let least = u64::from(least).saturating_sub(own) as u32;
        let had = self.tx_credit_remaining.fetch_max(least, Ordering::AcqRel);
        if had < least {
            let debt = self.overdraft.swap(0, Ordering::AcqRel);
            continued.lent += u64::from(least - had) + debt;
        }
    }

    /// Open what [`Self::withhold`] kept back, debt first.
    fn release(&self, withheld: u32) {
        let paid = self.retire_overdraft(withheld.into()) as u32;
        self.tx_credit_remaining
            .fetch_add(withheld - paid, Ordering::AcqRel);
    }

    /// Undo [`Self::lend`]: what of it was sent is debt.
    fn take_back(&self, lent: u64) {
        if lent == 0 {
            return;
        }
        let spare = u32::try_from(lent).unwrap_or(u32::MAX);
        let had = self
            .tx_credit_remaining
            .update(Ordering::AcqRel, Ordering::Acquire, |c| {
                c.saturating_sub(spare)
            });
        self.overdraft
            .fetch_add(lent.saturating_sub(had.into()), Ordering::AcqRel);
    }

    /// Refresh last-activity timestamp. Called on every send and on
    /// every receive that lands packets/events into the stream.
    #[inline]
    pub fn touch(&self) {
        self.last_activity
            .store(current_timestamp(), Ordering::Release);
    }

    /// Nanoseconds since epoch of the last activity.
    #[inline]
    pub fn last_activity_ns(&self) -> u64 {
        self.last_activity.load(Ordering::Acquire)
    }

    /// Whether this stream's reliability mode is the reliable one
    /// **right now** — see [`Self::ensure_reliable`] for why that is
    /// not always the mode it was created with.
    #[inline]
    pub fn reliable_mode(&self) -> bool {
        self.reliable_mode.load(Ordering::Acquire)
    }

    /// Make this stream reliable if it is not already. Returns
    /// whether the mode was upgraded.
    ///
    /// **Why reliability is not first-open-wins.** A stream's window
    /// and fair-share weight are the first opener's to choose: they
    /// are local resource policy, and a second opener's disagreement
    /// is nothing worse than a preference that lost. Reliability is
    /// not policy. It is the delivery contract, it is strictly
    /// stronger than fire-and-forget, and the traffic decides who is
    /// owed it: a reliable sender's packets carry
    /// `PacketFlags::RELIABLE`, register retransmit descriptors,
    /// and require the receiver to hold gap state to NACK against.
    ///
    /// Ignoring a reliable open because some earlier fire-and-forget
    /// traffic created the id first — which is ordinary, since a
    /// channel's publish stream id is derived from the channel, so
    /// every mode publishing to one channel shares one id — admitted
    /// the reliable sender onto fire-and-forget machinery:
    /// `FireAndForget::on_send` retains nothing, so nothing could
    /// be rebuilt, `FireAndForget::build_nack` is `None`, so no gap
    /// was ever reported, and the loss was therefore silent on the
    /// one mode whose whole contract is that it is not.
    ///
    /// The upgrade is one-way. A fire-and-forget open on a reliable
    /// stream stays ignored (and warned about): downgrading would
    /// abandon descriptors the peer is still owed.
    ///
    /// **What carries over.** The receive cursor, and only it.
    /// Fire-and-forget retained no descriptor for anything it sent,
    /// so there is no in-flight obligation for the new mode to
    /// inherit and `pending` starts empty. The receive half must
    /// resume at the next sequence the peer will send: starting a
    /// fresh reliable cursor at zero would open a phantom hole as
    /// deep as the traffic the id already carried, NACK sequences
    /// that were never lost, and hold every later arrival behind a
    /// gap nothing can fill.
    ///
    /// This is the **assumed** boundary — the conservative one, for
    /// a receiver that has seen reliable traffic but not yet the
    /// sender's [`crate::protocol::PacketFlags::MODE_BOUNDARY`]
    /// signal. It concedes nothing above what has already arrived
    /// contiguously, so a reliable packet lost at the boundary is
    /// NACKed rather than acknowledged away. When the signal lands,
    /// [`Self::ensure_reliable_at`] raises the boundary and concedes
    /// what was genuinely fire-and-forget.
    pub fn ensure_reliable(&self) -> bool {
        self.promote_rx(None)
    }

    /// Make this stream reliable at the sender's **stated**
    /// boundary, or raise an assumed boundary to it. Returns
    /// whether anything changed.
    ///
    /// `boundary` is the sequence of a packet carrying
    /// [`crate::protocol::PacketFlags::MODE_BOUNDARY`]: the first
    /// reliable sequence its sender put on this stream. Everything
    /// below it is fire-and-forget — unrebuildable, so conceded —
    /// and everything from it on is reliable.
    ///
    /// The first stated boundary is final, until a reset. A later one is
    /// ignored: mode promotion happens once, so a second signal naming a
    /// higher boundary could only be a peer asking this receiver to
    /// concede reliable sequences it is already holding.
    ///
    /// One below what this receiver waits for is a late copy, whose packet it
    /// has or whose sender gave up on it. It states nothing, and moves nothing
    /// back.
    ///
    /// One past [`ReliableStream::SEQUENCE_END`] states nothing: the packet
    /// that carries it is refused, and the stream becomes reliable where
    /// [`Self::ensure_reliable`] puts it.
    pub fn ensure_reliable_at(&self, boundary: u64) -> bool {
        self.promote_rx(Some(boundary))
    }

    /// The receive-side promotion, whichever half asked for it.
    ///
    /// One function because the two halves are one transition seen
    /// at different times, and splitting them is what let the wire's
    /// accounting and the consumer's cursor disagree about where the
    /// boundary was.
    fn promote_rx(&self, signalled: Option<u64>) -> bool {
        let signalled = signalled.filter(|boundary| *boundary < ReliableStream::SEQUENCE_END);
        // Lock-free fast path: every reliable arrival asks for this
        // (`get_or_create_stream_for_packet`), and for a stream
        // already promoted at a stated boundary — or asked without
        // a signal — there is nothing to do. Two atomic loads
        // instead of the reliability mutex.
        if self.reliable_mode.load(Ordering::Acquire)
            && (signalled.is_none() || self.rx_boundary_signalled.load(Ordering::Acquire))
        {
            return false;
        }
        let mut guard = self.reliability.lock();
        if self.reliable_mode.load(Ordering::Acquire) {
            // Already reliable. The only thing left to do is raise
            // an assumed boundary to a stated one.
            let Some(boundary) = signalled else {
                return false;
            };
            if guard.rx_resume_point().is_some_and(|next| boundary < next)
                || self.rx_boundary_signalled.swap(true, Ordering::AcqRel)
            {
                return false;
            }
            self.rx_mode_boundary.store(boundary, Ordering::Release);
            let moved = guard.concede_rx_below(boundary);
            drop(guard);
            return moved;
        }
        // Always a RESUME, never a fresh cursor: an upgraded stream
        // has a peer that is already mid-sequence. The boundary is
        // the sender's if it stated one, and otherwise the
        // contiguous frontier — the only sequence this receiver can
        // name without claiming receipt of something it never got.
        //
        // R4-1: that "otherwise" used to be the previous mode's
        // HIGH-WATER mark plus one, which claims receipt of every
        // hole below it. A producer taking reliability per handle
        // puts reliable sequences between fire-and-forget ones on
        // one shared space, so the hole can be reliable — held by a
        // sender that would have rebuilt it — and conceding it is a
        // false ACK for data nobody now owns.
        // `ReliabilityMode::rx_resume_point` answers with the
        // frontier instead, so the hole is NACKed and a stated
        // boundary is still free to raise the concession later.
        let next = guard.rx_resume_point().unwrap_or(0);
        let signalled = signalled.filter(|boundary| *boundary >= next);
        let boundary = signalled.unwrap_or(next);
        let mut upgraded = create_reliability_mode(
            true,
            ReliableStream::max_pending_for_window(self.tx_window()),
        );
        upgraded.resume_rx_at(boundary);
        if let Some(path) = &self.path {
            upgraded.join_path(path);
        }
        *guard = upgraded;
        self.rx_mode_boundary.store(boundary, Ordering::Release);
        self.rx_boundary_signalled
            .store(signalled.is_some(), Ordering::Release);
        self.reliable_mode.store(true, Ordering::Release);
        drop(guard);
        true
    }

    /// This stream's receive-side mode and, if it is reliable,
    /// where it became so.
    ///
    /// The single fact the wire's ACK accounting, the consumer's
    /// reorder cursor and the stream's producers all read.
    #[inline]
    pub fn rx_stream_mode(&self) -> StreamMode {
        match self.rx_mode_boundary.load(Ordering::Acquire) {
            u64::MAX => StreamMode::FireAndForget,
            boundary => StreamMode::Reliable {
                boundary,
                signalled: self.rx_boundary_signalled.load(Ordering::Acquire),
            },
        }
    }

    /// Whether this sender has already promoted its send half of
    /// this stream to reliable.
    ///
    /// **The stream's mode is the contract; a handle's flag is a
    /// request.** After promotion a still-open fire-and-forget
    /// producer's packets are sent reliable: reliability is strictly
    /// stronger, so upgrading a fire-and-forget send violates
    /// nothing its caller asked for, whereas leaving it
    /// fire-and-forget puts an unrebuildable sequence inside the
    /// reliable region of a shared sequence space — which the
    /// receiver must then either hold forever or skip, and skipping
    /// it discards the reliable records behind it.
    #[inline]
    pub fn tx_promoted(&self) -> bool {
        self.tx_mode_boundary.load(Ordering::Acquire) != u64::MAX
    }

    /// Claim `seq` as this send half's reliable-mode boundary.
    ///
    /// `true` exactly once per stream — for the first reliable
    /// packet it sends, whose header then carries
    /// [`crate::protocol::PacketFlags::MODE_BOUNDARY`] so the
    /// receiver never has to infer the split.
    #[inline]
    pub fn promote_tx_at(&self, seq: u64) -> bool {
        let first = self
            .tx_mode_boundary
            .compare_exchange(u64::MAX, seq, Ordering::AcqRel, Ordering::Acquire)
            .is_ok();
        // What was lost before is not sent again, and no longer written off
        // after a while as on a fire-and-forget stream.
        if first && seq > 0 && self.tx_bytes_sent() > self.max_consumed_seen() {
            self.tx_unsettled.store(true, Ordering::Release);
        }
        first
    }

    /// Whether a `bytes`-long frame can be held without exceeding
    /// this stream's own window and what the session's pool has left.
    ///
    /// Asked BEFORE the sequence is offered to the reliability mode:
    /// a sequence that is accepted is recorded as received and
    /// SACKed, and the sender then stops owning it.
    #[inline]
    pub fn has_reorder_room(&self, bytes: usize) -> bool {
        self.inorder.lock().has_room(bytes)
    }

    /// Hold one out-of-order arrival until the sequences before it
    /// have been delivered. Returns whether this was a NEW hold.
    ///
    /// A repeat of a sequence already held replaces it: the bytes are
    /// the same bytes, and a second copy would be delivered twice.
    /// Prefer [`NetSession::hold_in_order_frame`], which keeps the
    /// session's release fast path in step.
    pub fn hold_out_of_order(&self, seq: u64, frame: HeldFrame) -> bool {
        self.inorder.lock().insert(seq, frame)
    }

    /// Take the lowest held frame whose sequence is now covered —
    /// strictly below `next_expected`, the receiver's contiguous
    /// frontier — or `None` when the hold is empty or still gapped.
    ///
    /// Called in a loop by the dispatch path, so one arrival that
    /// fills a gap releases everything that was queued behind it, in
    /// sequence order.
    pub fn take_in_order_below(&self, next_expected: u64) -> Option<HeldFrame> {
        let mut buffer = self.inorder.lock();
        let &seq = buffer.held.keys().next()?;
        if seq >= next_expected {
            return None;
        }
        buffer.remove(seq)
    }

    /// How many out-of-order arrivals this stream is holding.
    #[inline]
    pub fn reorder_held(&self) -> usize {
        self.inorder.lock().held.len()
    }

    /// Drop everything held, returning how many frames went. The
    /// peer reset the stream or gave up on the gap, so the sequences
    /// in front of these frames are never arriving and releasing
    /// them would be delivery out of order.
    pub fn clear_in_order_hold(&self) -> usize {
        self.inorder.lock().clear_below(u64::MAX)
    }

    /// Fair-scheduler weight for this stream.
    #[inline]
    pub fn fairness_weight(&self) -> u8 {
        self.fairness_weight
    }

    /// Monotonic per-session lifetime id captured at construction
    /// time. Unique across every creation on its session, explicit or
    /// implicit. `0` only on a session-less standalone state
    /// ([`Self::new_full`]).
    #[inline]
    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    /// Configured initial credit window in bytes. `0` means "no limit"
    /// — backpressure is disabled for this stream (v1 escape hatch).
    #[inline]
    pub fn tx_window(&self) -> u32 {
        self.tx_window.load(Ordering::Acquire)
    }

    /// Whether [`Self::grow_tx_window`] would help: the window has been what
    /// held a send back, for a whole round trip since it last grew.
    ///
    /// Only a reliable stream with the default window. A refusal for a full
    /// window means that the session's congestion window had room, which is
    /// asked first, so losses need no further look here.
    pub fn wants_larger_window(&self) -> bool {
        self.window_was_full.load(Ordering::Relaxed)
            && self.opened_window == DEFAULT_STREAM_WINDOW_BYTES
            && self.tx_window() < LARGEST_STREAM_WINDOW_BYTES
            && self.tx_promoted()
            && self.max_consumed_seen() >= self.grown_at.load(Ordering::Relaxed)
    }

    /// Double the send window, up to [`LARGEST_STREAM_WINDOW_BYTES`], if
    /// [`Self::wants_larger_window`]. Only for a peer that makes room for
    /// what may then arrive behind a lost packet
    /// ([`NetSession::peer_takes_larger_windows`]): one that does not refuses
    /// it, and it has to be sent again.
    pub fn grow_tx_window(&self) {
        let mut mode = self.reliability.lock();
        if !self.wants_larger_window() {
            return;
        }
        let window = self.tx_window();
        let larger = window.saturating_mul(2).min(LARGEST_STREAM_WINDOW_BYTES);
        mode.grow_retransmit_window(ReliableStream::max_pending_for_window(larger));
        self.window_was_full.store(false, Ordering::Relaxed);
        self.grown_at.store(self.tx_bytes_sent(), Ordering::Relaxed);
        // The window before the credit, which a grant cuts to the window.
        self.tx_window.store(larger, Ordering::Release);
        let more = larger - window;
        let paid = self.retire_overdraft(u64::from(more)) as u32;
        self.tx_credit_remaining
            .fetch_add(more - paid, Ordering::AcqRel);
    }

    /// Note that a sender waited for this stream's full window in vain, so
    /// that the next one need not. Holds until the receiver takes something.
    #[inline]
    pub fn set_tx_stalled(&self) {
        self.tx_stalled.store(true, Ordering::Release);
    }

    /// Whether a sender waited in vain ([`Self::set_tx_stalled`]) and the
    /// receiver has taken nothing since.
    #[inline]
    pub fn tx_stalled(&self) -> bool {
        self.tx_stalled.load(Ordering::Acquire)
    }

    /// Current remaining send credit in bytes. Approaches `0` as the
    /// sender pushes packets without a corresponding receiver grant;
    /// the next acquire at `0` returns Backpressure.
    #[inline]
    pub fn tx_credit_remaining(&self) -> u32 {
        self.tx_credit_remaining.load(Ordering::Acquire)
    }

    /// Cumulative number of Backpressure rejections since the stream opened.
    #[inline]
    pub fn backpressure_events(&self) -> u64 {
        self.backpressure_events.load(Ordering::Relaxed)
    }

    /// Cumulative `StreamWindow` grants received on this stream.
    #[inline]
    pub fn credit_grants_received(&self) -> u64 {
        self.credit_grants_received.load(Ordering::Relaxed)
    }

    /// Cumulative `StreamWindow` grants emitted on this stream.
    #[inline]
    pub fn credit_grants_sent(&self) -> u64 {
        self.credit_grants_sent.load(Ordering::Relaxed)
    }

    /// Access the receive-side credit bookkeeping.
    #[inline]
    pub fn rx_credit(&self) -> &RxCreditState {
        &self.rx_credit
    }

    /// Try to acquire `bytes` of send credit via a CAS loop.
    ///
    /// Returns `true` on success — `tx_credit_remaining` is
    /// decremented and `tx_bytes_sent` is bumped so the
    /// authoritative-grant reconciliation sees a consistent view.
    /// Returns `false` when remaining credit is below `bytes`;
    /// caller returns `StreamError::Backpressure` and the rejection
    /// counter bumps.
    ///
    /// `tx_window == 0` disables the check; all requests admit and
    /// the counter is not touched.
    pub fn try_acquire_tx_credit(&self, bytes: u32) -> bool {
        if self.opened_window == 0 {
            return true;
        }
        loop {
            let cur = self.tx_credit_remaining.load(Ordering::Acquire);
            if cur < bytes {
                // A fire-and-forget stream whose loss checkpoint has
                // matured writes its lost bytes off and retries. This
                // is the full-stall path (no grant arrives to run the
                // check); under steady loss the grant handler has
                // already done it. At most once per horizon — the
                // write-off rolls the checkpoint.
                if self.reclaim_lost_fire_and_forget_credit(SystemClock::now()) > 0 {
                    continue;
                }
                self.backpressure_events.fetch_add(1, Ordering::Relaxed);
                self.window_was_full.store(true, Ordering::Relaxed);
                return false;
            }
            if self
                .tx_credit_remaining
                .compare_exchange_weak(cur, cur - bytes, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                // Bump the committed-bytes counter only after the
                // CAS wins. The reverse order (bump then CAS) lets
                // a concurrent grant observe the bumped watermark,
                // mint credit up to the window, and then the
                // pending admission's CAS subtracts that credit —
                // net loss of one unit per grant-vs-admission race.
                // The narrow truncation window the audit highlighted
                // (#97) is self-healing via the next grant; the
                // window-invariant violation in the alternative
                // ordering is not.
                self.tx_bytes_sent
                    .fetch_add(bytes as u64, Ordering::Relaxed);
                return true;
            }
            // CAS lost — retry with the fresh value.
        }
    }

    /// Debit `bytes` against this stream's send ledger **without
    /// admission** — the ledger half of [`Self::try_acquire_tx_credit`]
    /// with no refusal path.
    ///
    /// Sender and receiver keep two halves of one ledger. The receiver
    /// charges every packet it accepts on a stream to
    /// `rx_credit.consumed` and ships that cumulative total in its
    /// authoritative `StreamWindow` grant; the sender reconciles the
    /// grant against `tx_bytes_sent`. A producer that puts bytes on the
    /// wire without moving `tx_bytes_sent` therefore lets the
    /// receiver's total run ahead of the sender's watermark, and the
    /// next grant refunds credit for bytes some *other* producer on
    /// that stream still has in flight — the window re-opens for data
    /// the receiver never saw. Clamping the grant to `tx_bytes_sent`
    /// bounds the total at the ceiling; it does not make the refunded
    /// bytes have arrived.
    ///
    /// Control-plane producers have no caller to return
    /// `Backpressure` to (a membership ack or a capability
    /// announcement is protocol progress, not application traffic), so
    /// they debit unconditionally and the remaining credit floors at
    /// zero rather than refusing. Feedback is never put behind the
    /// window it exists to refill.
    ///
    /// Flooring at zero is not forgiveness. The part of the debit the
    /// remaining credit could not pay for is carried as
    /// [`overdraft`](Self::tx_overdraft) — debt the next
    /// authoritative grant retires *before* it reopens application
    /// credit. Forgetting it let a grant reporting only the control
    /// frame's own bytes as consumed hand that credit to the
    /// application window while every admitted application byte was
    /// still outstanding.
    ///
    /// Same publication order as `try_acquire_tx_credit`: remaining
    /// first, then the watermark.
    pub fn note_tx_bytes_sent(&self, bytes: u32) {
        if self.opened_window == 0 {
            return;
        }
        // `update` returns the PREVIOUS value, so `prev` is always
        // the credit this debit found. `prev.min(bytes)` is what the window
        // actually paid; the rest is the overdraft.
        let prev = self
            .tx_credit_remaining
            .update(Ordering::AcqRel, Ordering::Acquire, |v| {
                v.saturating_sub(bytes)
            });
        let shortfall = bytes.saturating_sub(prev);
        if shortfall > 0 {
            self.overdraft.fetch_add(shortfall as u64, Ordering::AcqRel);
        }
        self.tx_bytes_sent
            .fetch_add(bytes as u64, Ordering::Relaxed);
    }

    /// Give back a control debit taken by
    /// [`Self::note_tx_bytes_sent`] for work the transport **never
    /// admitted** — a refused enqueue, a send that failed its
    /// deadline, or a producer cancelled while suspended before
    /// admission.
    ///
    /// It reverses a debit that may have landed partly or wholly in
    /// [`overdraft`](Self::tx_overdraft), so it pays the debt down
    /// first and only returns the remainder to
    /// `tx_credit_remaining`. Applied in that order it is the exact
    /// inverse of the debit: a frame whose whole cost floored at zero
    /// clears exactly its own debt and mints no credit.
    ///
    /// **Never call this for a packet the transport accepted.** Wire
    /// loss after admission is the receiver's to reconcile through the
    /// next grant — refunding it would credit the sender for bytes
    /// that may still arrive and be charged, which is the
    /// double-credit this whole ledger exists to prevent. The
    /// distinction is admission, not delivery.
    pub fn refund_control_debit(&self, bytes: u32) {
        if self.opened_window == 0 {
            return;
        }
        let paid = self.retire_overdraft(bytes as u64) as u32;
        let back = bytes - paid;
        if back > 0 {
            self.tx_credit_remaining
                .update(Ordering::AcqRel, Ordering::Acquire, |v| {
                    v.saturating_add(back)
                });
        }
        self.tx_bytes_sent
            .update(Ordering::Relaxed, Ordering::Relaxed, |v| {
                v.saturating_sub(bytes as u64)
            });
        self.tx_marks.lock().marks.clear();
        self.take_back_write_off();
    }

    /// A fire-and-forget send was given the sequences before `end`. Under the
    /// lock of `reliability`.
    fn mark_sent(&self, end: u64) {
        if self.opened_window > 0 {
            let mut marks = self.tx_marks.lock();
            // Read under the lock: a refund changes it and then forgets the marks.
            let bytes = self.tx_bytes_sent.load(Ordering::Acquire);
            marks.sent(end, bytes, self.tx_window());
        }
    }

    /// How long what was sent may be neither reported nor overtaken.
    fn reclaim_after(&self) -> Duration {
        match self.tx_promoted() {
            true => FIRE_AND_FORGET_RECLAIM_AFTER,
            false => self.tx_marks.lock().reclaim_after(),
        }
    }

    /// After a refund: a send that took long enough was written off already, or
    /// a total that counts a predecessor's bytes too covered it. Its bytes must
    /// not come back twice.
    fn take_back_write_off(&self) {
        let sent = self.tx_bytes_sent.load(Ordering::Acquire);
        let twice = self.max_consumed_seen().saturating_sub(sent);
        if twice == 0 {
            return;
        }
        self.tx_written_off
            .update(Ordering::AcqRel, Ordering::Acquire, |w| {
                w.saturating_sub(twice)
            });
        self.max_consumed_seen.fetch_sub(twice, Ordering::AcqRel);
        self.tx_credit_remaining
            .update(Ordering::AcqRel, Ordering::Acquire, |v| {
                v.saturating_sub(u32::try_from(twice).unwrap_or(u32::MAX))
            });
    }

    /// Pay up to `amount` off the outstanding control overdraft and
    /// return how much was actually retired. The remainder is the
    /// caller's to spend on application credit.
    fn retire_overdraft(&self, amount: u64) -> u64 {
        if amount == 0 {
            return 0;
        }
        let prev = self
            .overdraft
            .update(Ordering::AcqRel, Ordering::Acquire, |d| {
                d.saturating_sub(amount)
            });
        prev.min(amount)
    }

    /// Refund `bytes` of send credit. Called by `TxSlotGuard::drop`
    /// when a previously acquired slot never made it to the wire
    /// (socket send cancelled, early return, etc.). Rolls back both
    /// `tx_credit_remaining` and the `tx_bytes_sent` bump recorded at
    /// admission — the bytes never left the sender, so neither
    /// counter should reflect them. No clamp at `tx_window`: grants
    /// may have pushed the counter past the initial window, and
    /// refunding those bytes back to a `tx_window` ceiling would
    /// strand legitimately-granted credit.
    ///
    /// Debt first, as for [`Self::refund_control_debit`]: a control send may
    /// have gone into debt because this one had the credit.
    pub fn refund_tx_credit(&self, bytes: u32) {
        self.refund_control_debit(bytes);
    }

    /// Attempt to roll back a TX sequence number that was allocated via
    /// [`Self::next_tx_seq`] but whose packet never reached the wire
    /// (e.g. the FairScheduler queue was full and `deliver_stream_packet`
    /// returned `Backpressure` *after* the seq was consumed). Unlike the
    /// byte credit — which `TxSlotGuard::drop` always refunds — the seq
    /// is a monotonic `fetch_add` counter, so a blind decrement is unsafe:
    /// a concurrent sender on the same stream may already have consumed
    /// `seq + 1`, and decrementing would re-issue that sender's sequence.
    ///
    /// We therefore roll back **only** via a CAS `seq + 1 -> seq`, which
    /// succeeds exactly when `seq` was the most-recently-issued sequence
    /// (the common case for the backpressure-on-the-last-flush scenario)
    /// and no other send has advanced the counter in between. Returns
    /// `true` if the rollback won the CAS (no gap left behind), `false`
    /// if another allocation raced ahead — in which case the gap is
    /// genuinely unavoidable and the reliable-stream retransmit/NACK
    /// machinery must recover it instead.
    ///
    /// Also `false` if something was settled for `seq` in the meantime: a
    /// reset told the peer to go on after it, or the peer acknowledged it.
    /// The next packet with that sequence would be taken for a repeat, or
    /// for delivered.
    pub fn try_rollback_tx_seq(&self, seq: u64) -> bool {
        self.hand_back_tx_seq(&**self.reliability.lock(), seq)
    }

    /// [`Self::try_rollback_tx_seq`] for a caller that has the lock, which
    /// keeps a reset from being decided in between.
    fn hand_back_tx_seq(&self, mode: &dyn ReliabilityMode, seq: u64) -> bool {
        if seq < self.tx_reset_at.load(Ordering::Acquire) || mode.is_acknowledged(seq) {
            return false;
        }
        let back = self
            .tx_seq
            .compare_exchange(
                seq.wrapping_add(1),
                seq,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_ok();
        if back {
            self.unkept.lock().take_back(seq);
        }
        // The boundary, if it was given out after this and handed back before:
        // the next sequence is reliable, and is the one to state it.
        if back && self.tx_promoted() {
            self.tx_mode_boundary.fetch_min(seq, Ordering::AcqRel);
        }
        back
    }

    /// Apply a receiver grant reporting the receiver's **absolute**
    /// cumulative consumed-byte count on this stream. Monotonic —
    /// grants arriving with `total_consumed` below the already-observed
    /// maximum are treated as stale duplicates and only bump the
    /// `credit_grants_received` counter. Self-healing: a single lost
    /// grant is reconciled by the next one because each grant carries
    /// the receiver's full accounting.
    ///
    /// Reconciliation adds the **delta** of newly-acknowledged bytes
    /// (`total_consumed - prev_max_consumed`) to `tx_credit_remaining`
    /// via `update`. The additive form composes atomically with
    /// the CAS in `try_acquire_tx_credit` and the `update` in
    /// `refund_tx_credit`: every operation preserves the invariant
    /// `remaining + (sent - max_consumed) == window + overdraft`
    /// regardless of interleaving. An earlier `.store()`-based
    /// implementation recomputed from a racy snapshot of
    /// `tx_bytes_sent`, which could silently overwrite a concurrent
    /// acquire's CAS result.
    ///
    /// **The delta pays control debt first.** Newly-consumed bytes
    /// are the sender's only evidence that anything left the window,
    /// and an unconditional control debit
    /// ([`Self::note_tx_bytes_sent`]) can have spent window the
    /// application had already been admitted against. Crediting the
    /// delta straight into `tx_credit_remaining` therefore reopened
    /// the window for application bytes the receiver had never seen —
    /// the grant "refunded" a debit that was only floored, not paid.
    /// So the delta retires [`overdraft`](Self::tx_overdraft) first
    /// and only the remainder becomes application credit. The
    /// `min(window)` clamp bounds a hostile grant; it never
    /// substituted for this.
    ///
    /// **And it pays at full width.** The debt ledger is `u64`; the
    /// application-credit representation is `u32`. Narrowing the delta
    /// before repayment capped one grant's repayment at `u32::MAX`
    /// while the *full* consumed total had already advanced
    /// `max_consumed_seen` — so the unpaid excess could never be
    /// re-presented and the window stayed shut forever. Settle from
    /// the `u64` delta, then narrow what survives.
    pub fn apply_authoritative_grant(&self, total_consumed: u64) {
        self.apply_total(total_consumed, None);
    }

    /// [`Self::apply_authoritative_grant`], from a receiver that waits for
    /// nothing and has `seen` sequences below that. What it did not count of
    /// those is lost, and is written off.
    fn apply_total(&self, total_consumed: u64, seen: Option<u64>) {
        self.credit_grants_received.fetch_add(1, Ordering::Relaxed);
        if self.opened_window == 0 {
            return;
        }
        // The receiver never counts bytes this sender wrote off as
        // lost, so its total trails ours by exactly them.
        let written_off = self.tx_written_off.load(Ordering::Acquire);
        let corrected = total_consumed.saturating_add(written_off);
        // Under honest accounting the receiver's raw total never
        // exceeds what was sent (but for fillers, below), so a corrected
        // total past the sent watermark means the receiver consumed bytes this sender had
        // written off — they arrived late, or the grants covering them
        // were lost on the reverse path for a horizon. Give back the
        // overshoot (never more than was written off) so a wrong
        // write-off does not stay in every later grant and add up
        // with the next one.
        //
        // If it says how far it has seen, no more than that was sent can have
        // been consumed, unless it was written off before. A stream that always
        // has something on its way never comes to the sent watermark.
        let sent = self.tx_bytes_sent.load(Ordering::Acquire);
        let seen = seen.filter(|_| !self.tx_promoted());
        let (at_least, at_most) = match seen {
            Some(end) => self.tx_marks.lock().seen(end),
            None => (None, None),
        };
        let most = at_most.map_or(sent, |most| most.max(self.max_consumed_seen()).min(sent));
        let mut corrected = corrected;
        if written_off > 0 && corrected > most {
            let overshoot = (corrected - most).min(written_off);
            corrected -= overshoot;
            self.tx_written_off
                .update(Ordering::AcqRel, Ordering::Acquire, |w| {
                    w.saturating_sub(overshoot)
                });
        }
        // More than was sent, even so: the peer counts fillers for packets
        // that were cancelled, whose bytes were given back. They were sent.
        let unsent = total_consumed.saturating_sub(sent);
        if unsent > 0 {
            let mut unkept = self.unkept.lock();
            let fillers = unsent.min(unkept.filled);
            unkept.filled -= fillers;
            self.tx_bytes_sent.fetch_add(fillers, Ordering::AcqRel);
            self.tx_marks.lock().marks.clear();
        }
        self.apply_consumed_total(corrected);
        if let Some(sent) = at_least {
            self.write_off(sent);
        }
        // Steady loss is reclaimed here, while grants still flow, so a
        // lossy stream never drains its window just from loss. Only a
        // fire-and-forget stream ever reads the clock.
        if !self.tx_promoted() {
            self.reclaim_lost_fire_and_forget_credit(SystemClock::now());
        }
    }

    /// The ledger half of [`Self::apply_authoritative_grant`]: advance
    /// `max_consumed_seen` to `total_consumed` (clamped to what was
    /// sent) and reopen credit for the delta, debt first. Returns the
    /// delta it advanced `max_consumed_seen` by (0 for a stale or
    /// duplicate total).
    fn apply_consumed_total(&self, total_consumed: u64) -> u64 {
        // Clamp `total_consumed` to the sender-side `tx_bytes_sent`
        // watermark before the CAS. Without this, a malformed or
        // hostile grant carrying `total_consumed = u64::MAX` advanced
        // `max_consumed_seen` to MAX, and every subsequent honest
        // grant tripped the `total_consumed <= prev` early-return —
        // the stream stalled forever. The clamp is safe under honest
        // operation (a receiver can't have consumed bytes the sender
        // hasn't committed) and acts as a safety bound
        // otherwise.
        let sent_watermark = self.tx_bytes_sent.load(Ordering::Acquire);
        let total_consumed = total_consumed.min(sent_watermark);
        // Monotonic CAS update — the value advanced by the successful
        // CAS is the amount of newly-acknowledged bytes.
        let mut prev = self.max_consumed_seen.load(Ordering::Acquire);
        let delta = loop {
            if total_consumed <= prev {
                return 0; // stale / duplicate grant — ignore
            }
            match self.max_consumed_seen.compare_exchange_weak(
                prev,
                total_consumed,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break total_consumed - prev,
                Err(current) => prev = current,
            }
        };
        if self.tx_stalled() {
            self.tx_stalled.store(false, Ordering::Release);
        }
        // Order matters, and so does width. `overdraft` and the
        // consumed watermarks are `u64`; only the application-credit
        // *representation* (`tx_credit_remaining`) is `u32`. So the
        // delta settles control debt at full width first, and only the
        // surviving remainder is narrowed to that representation.
        //
        // Clamping first was Kyra R3-6: a debt above `u32::MAX` got
        // `u32::MAX` of repayment out of a larger delta, the excess
        // was dropped on the floor, and because the *full* consumed
        // total had already advanced `max_consumed_seen`, no later
        // grant could re-present those bytes — the remaining debt was
        // stranded and the application window never reopened.
        //
        // Under honest receiver accounting
        // (`total_consumed <= tx_bytes_sent`) the remainder is bounded
        // by the outstanding window, so `saturating_add` is a no-op
        // against overflow and the final value naturally stays at or
        // below `tx_window`.
        //
        // A malformed or buggy grant can report `total_consumed`
        // above what the sender has actually committed, which would
        // otherwise mint credit past the window and let the sender
        // exceed its configured ceiling. The `min(self.tx_window)`
        // clamp caps credit at the configured window regardless of
        // the reported delta — a safety bound, not a correctness
        // requirement under honest operation.
        //
        // `retire_overdraft` returns `prev.min(amount)`, so the
        // subtraction cannot underflow.
        let paid = self.retire_overdraft(delta);
        let credit_add = (delta - paid).min(u32::MAX as u64) as u32;
        if credit_add == 0 {
            return delta;
        }
        let window = self.tx_window();
        self.tx_credit_remaining
            .update(Ordering::AcqRel, Ordering::Acquire, |v| {
                v.saturating_add(credit_add).min(window)
            });
        delta
    }

    /// Cumulative bytes committed to the wire on this stream.
    /// Admission bumps it; uncommitted-guard drops roll it back.
    #[inline]
    pub fn tx_bytes_sent(&self) -> u64 {
        self.tx_bytes_sent.load(Ordering::Relaxed)
    }

    /// Highest `total_consumed` this sender has observed from the
    /// receiver on this stream. Monotonic.
    #[inline]
    pub fn max_consumed_seen(&self) -> u64 {
        self.max_consumed_seen.load(Ordering::Acquire)
    }

    /// Outstanding control debt in bytes: the part of the
    /// unconditional control debits on this stream that
    /// `tx_credit_remaining` could not pay for.
    ///
    /// Non-zero means the application window is closed *and* owes
    /// bytes — the next grant retires this before it reopens
    /// application credit. Zero on a stream that has never
    /// overdrawn, which is every stream carrying application traffic
    /// alone.
    #[inline]
    pub fn tx_overdraft(&self) -> u64 {
        self.overdraft.load(Ordering::Acquire)
    }

    /// Bytes written off as lost on this fire-and-forget stream.
    #[inline]
    pub fn tx_written_off(&self) -> u64 {
        self.tx_written_off.load(Ordering::Acquire)
    }

    /// Write off a fire-and-forget stream's lost bytes against its loss
    /// checkpoint. Returns the bytes written off (0: not
    /// fire-and-forget, checkpoint not yet mature, nothing lost, or
    /// another caller is evaluating it right now).
    ///
    /// **Invariant.** The checkpoint is `(S, t)`: `S` is the sent
    /// watermark at monotonic instant `t`. Once
    /// `now - t` is at least [`Self::reclaim_after`], every byte sent by
    /// `t` has had the whole horizon to arrive and be granted, so
    /// whatever of the first `S` bytes the ledger still counts as
    /// outstanding — `S - max_consumed_seen`, where
    /// `max_consumed_seen` already includes earlier write-offs — is
    /// presumed lost and written off. The checkpoint then rolls to
    /// `(sent now, now)`. Bytes sent after `t` are never written off by
    /// this checkpoint, so a sender that has just filled its window is
    /// refused, not written off. Because it compares against a
    /// watermark, not against "time since the last grant", steady loss
    /// is reclaimed while traffic flows: it runs on every grant (see
    /// [`Self::apply_authoritative_grant`]), and a lost byte is written
    /// off within two horizons of being sent. A full stall (no grants
    /// at all) reaches it from the refused send instead, recovering
    /// within two horizons of the stall.
    ///
    /// **Single winner.** The checkpoint is taken with `try_lock`, its
    /// maturity rechecked under the lock, and the amount written off is
    /// exactly the delta [`Self::apply_consumed_total`]'s CAS advanced
    /// `max_consumed_seen` by — so two concurrent callers, or a caller
    /// racing a grant, never count the same bytes twice.
    ///
    /// **Clock.** Monotonic ([`Instant`], `web_time` on wasm32), not
    /// the wall clock: a wall step backward would hold the write-off
    /// off for the size of the step, and one forward would write off
    /// bytes still in flight.
    ///
    /// **Bound on a wrong write-off.** A write-off is wrong when the
    /// grants covering bytes that did arrive were lost on the reverse
    /// path for a whole horizon, or a byte arrived later than that.
    /// The sender then holds credit for those bytes early — at most one
    /// checkpoint's worth, so never more than the window plus control
    /// overdraft — and it does not accumulate: `max_consumed_seen` is
    /// inflated by exactly those bytes, so the next checkpoint writes
    /// off that much less, and a grant whose corrected total overshoots
    /// the sent watermark hands the overshoot back out of
    /// `tx_written_off`.
    ///
    /// On a stream that has sent anything reliable only while the peer has all
    /// of that ([`NetSession::admit_tx`]): retransmission
    /// delivers its bytes, so they are never lost for good. That the peer
    /// sends reliably on it says nothing of what this side sends.
    fn reclaim_lost_fire_and_forget_credit(&self, now: Instant) -> u64 {
        if self.tx_promoted() {
            return 0;
        }
        self.write_off_after_horizon(now)
    }

    /// A send was refused for want of credit: write off what is known to be
    /// lost. Under the lock of `reliability`, as `mode` says. Returns whether
    /// there was any.
    fn write_off_lost(&self, mode: &dyn ReliabilityMode, reliable: bool) -> bool {
        // Whoever holds it is applying a grant, and that comes first.
        if let Some(mut continued) = self.continued.try_lock() {
            if self.settles(mode.ack_frontier()) {
                if let Some(continued) = continued.as_mut() {
                    self.unbound(continued);
                }
                self.settle(mode.ack_frontier());
                if let Some(continued) = continued.as_mut() {
                    self.bound(continued);
                }
                return true;
            }
        }
        // The peer has every packet that was kept. What it is not known to have
        // was not, and if that came last, nobody will ask for it.
        reliable && !mode.has_pending() && self.write_off_after_horizon(SystemClock::now()) > 0
    }

    /// See [`Self::reclaim_lost_fire_and_forget_credit`].
    fn write_off_after_horizon(&self, now: Instant) -> u64 {
        if self.opened_window == 0 {
            return 0;
        }
        // As in `write_off_lost`.
        let Some(mut continued) = self.continued.try_lock() else {
            return 0;
        };
        let Some(mut checkpoint) = self.tx_reclaim_checkpoint.try_lock() else {
            // Another caller holds the checkpoint: it is the winner.
            return 0;
        };
        if now.saturating_duration_since(checkpoint.at) < self.reclaim_after() {
            return 0;
        }
        let sent_now = self.tx_bytes_sent.load(Ordering::Acquire);
        // A refund after `t` can pull the watermark below `S`; those
        // bytes never reached the wire, so they are not lost.
        let sent_then = checkpoint.sent.min(sent_now);
        let mut continued = continued
            .as_mut()
            .filter(|_| sent_then > self.max_consumed_seen());
        if let Some(continued) = continued.as_mut() {
            self.unbound(continued);
        }
        let lost = self.apply_consumed_total(sent_then);
        self.tx_written_off.fetch_add(lost, Ordering::AcqRel);
        if let Some(continued) = continued.as_mut() {
            self.bound(continued);
        }
        *checkpoint = ReclaimCheckpoint {
            sent: sent_now,
            at: now,
        };
        if lost > 0 {
            self.tx_marks.lock().silent += 1;
        }
        lost
    }

    /// Record that the receiver side has accepted `bytes` off the
    /// wire on this stream. Returns `Some(total_consumed)` — the
    /// receiver's new cumulative consumed count — so the caller can
    /// emit an authoritative `StreamWindow` grant. Returns `None`
    /// when receive-side bookkeeping is disabled (`window_bytes == 0`).
    pub fn on_bytes_consumed(&self, bytes: u64) -> Option<u64> {
        self.rx_credit.on_bytes_consumed(bytes)
    }

    /// Increment the "grants emitted" counter. Called after a grant
    /// packet has been successfully handed to the socket send path.
    #[inline]
    pub fn note_grant_sent(&self) {
        self.credit_grants_sent.fetch_add(1, Ordering::Relaxed);
    }

    /// Get and increment the TX sequence number. Refreshes `last_activity`.
    #[inline]
    pub fn next_tx_seq(&self) -> u64 {
        self.touch();
        self.tx_seq.fetch_add(1, Ordering::Relaxed)
    }

    /// The packet with `seq`, just taken, goes out without the reliable flag.
    /// Before the stream is reliable that need not be said.
    pub fn note_unkept(&self, seq: u64) {
        // The first reliable send was cancelled, and its sequence is this one:
        // the boundary is the next one that is taken for a reliable packet, and
        // the peer will not ask for this one (see `promote_tx_at`).
        let boundary = &self.tx_mode_boundary;
        let next = seq.saturating_add(1);
        if boundary
            .compare_exchange(seq, next, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            self.tx_unsettled.store(true, Ordering::Release);
        } else if self.tx_promoted() {
            let acknowledged = self.with_reliability(|r| r.ack_frontier());
            let mut unkept = self.unkept.lock();
            unkept.forget_below(acknowledged.unwrap_or(0));
            unkept.add(seq, next);
        }
    }

    /// Until it became reliable, this lifetime kept nothing it sent.
    fn unkept_prefix(&self) -> (u64, u64) {
        let boundary = self.tx_mode_boundary.load(Ordering::Acquire);
        let start = self.tx_starts_at.load(Ordering::Acquire);
        (start, boundary.min(self.current_tx_seq()))
    }

    /// Those of `named` that were sent and not kept. If there are any, their
    /// bytes are lost, and are written off once the receiver has the rest.
    fn unkept_of(&self, named: Missing) -> Vec<u64> {
        // A send that makes the stream reliable takes its sequence and says so
        // under this lock.
        let _admissions = self.reliability.lock();
        let (start, end) = self.unkept_prefix();
        let unkept = self.unkept.lock().fill(named, start..end);
        if !unkept.is_empty() {
            self.tx_unsettled.store(true, Ordering::Release);
        }
        unkept
    }

    /// What a successor, or nobody, is to answer for.
    fn unkept_tail(&self) -> Unkept {
        let acknowledged = self.with_reliability(|r| r.ack_frontier());
        let mut unkept = self.unkept.lock().clone();
        let (start, end) = self.unkept_prefix();
        unkept.add(start, end);
        unkept.forget_below(acknowledged.unwrap_or(0));
        unkept
    }

    /// Reserve `count` CONSECUTIVE send sequences and return the
    /// first. `count == 0` reserves one.
    ///
    /// The indivisible form of [`Self::next_tx_seq`], for a message
    /// whose pieces are only a message if their sequences are
    /// consecutive. Taking them one at a time lets a concurrent
    /// send on the same stream land inside the run, which every
    /// receiver refuses and no retransmission repairs. One
    /// `fetch_add`, so the reservation is atomic without any lock
    /// the caller could hold across an await.
    #[inline]
    pub fn reserve_tx_seq_range(&self, count: u32) -> u64 {
        self.touch();
        self.tx_seq
            .fetch_add(u64::from(count.max(1)), Ordering::Relaxed)
    }

    /// Get the current TX sequence number
    #[inline]
    pub fn current_tx_seq(&self) -> u64 {
        self.tx_seq.load(Ordering::Relaxed)
    }

    /// Update the RX sequence number. Refreshes `last_activity`.
    #[inline]
    pub fn update_rx_seq(&self, seq: u64) {
        self.touch();
        self.rx_seq.fetch_max(seq, Ordering::Relaxed);
    }

    /// Get the current RX sequence number
    #[inline]
    pub fn current_rx_seq(&self) -> u64 {
        self.rx_seq.load(Ordering::Relaxed)
    }

    /// Forget the highest received sequence, so a peer that reopens
    /// this stream id from 0 is not measured against the previous
    /// lifetime's high-water mark. Send-side state is untouched —
    /// see [`NetSession::reset_rx_stream`].
    #[inline]
    pub fn reset_rx_seq(&self) {
        self.touch();
        self.rx_seq.store(0, Ordering::Relaxed);
    }

    /// The peer's reset named `boundary`: nothing below it is coming. If this
    /// half is reliable it is so from there on, until the peer states a later
    /// boundary, for a stream that it closed and opened again.
    pub fn end_rx_lifetime_at(&self, boundary: u64) {
        self.touch();
        // Nothing below the boundary is coming any more.
        self.rx_seq
            .fetch_max(boundary.saturating_sub(1), Ordering::Relaxed);
        if self.reliable_mode() {
            self.rx_mode_boundary.store(boundary, Ordering::Release);
            self.rx_boundary_signalled.store(false, Ordering::Release);
        }
    }

    /// Whether a packet with `seq`, which arrives now, is from before a close by
    /// this side ([`NetSession::close_stream`]): it is counted and acknowledged,
    /// for its sender, and not delivered.
    #[inline]
    pub fn is_left_behind(&self, seq: u64) -> bool {
        seq < self.rx_left_below.load(Ordering::Relaxed)
    }

    /// Whether this receive half has accepted anything that it still has to
    /// deliver.
    fn accepted_undelivered(&self) -> bool {
        self.with_reliability(|r| {
            r.rx_accepted_undelivered() && !self.is_left_behind(r.rx_end() - 1)
        })
    }

    /// What this stream's receive half leaves for a successor.
    fn rx_tail(&self) -> ClosedRxTail {
        let (next_seq, seen, arrivals) =
            self.with_reliability(|r| (r.rx_end(), r.rx_seen(), r.rx_arrivals()));
        ClosedRxTail {
            next_seq,
            seen,
            arrivals,
            consumed: self.rx_credit.consumed(),
            reset_at: self.rx_reset_at.load(Ordering::Acquire),
        }
    }

    /// Go on receiving where a closed predecessor stopped.
    fn continue_receiving(&mut self, tail: ClosedRxTail) {
        *self.rx_reset_at.get_mut() = tail.reset_at;
        self.rx_credit.continue_from(tail.consumed);
        self.reliability.get_mut().resume_rx_seen(tail.seen);
        if let Some(arrivals) = tail.arrivals {
            self.ensure_reliable();
            let mode = self.reliability.get_mut();
            mode.resume_rx_with(arrivals);
            *self.rx_mode_boundary.get_mut() = mode.rx_ack_seq();
            *self.rx_left_below.get_mut() = tail.next_seq;
        } else if tail.next_seq > 0 {
            self.reliability.get_mut().resume_rx_at(tail.next_seq);
            if *self.reliable_mode.get_mut() {
                *self.rx_mode_boundary.get_mut() = tail.next_seq;
            }
        }
    }

    /// The next sequence, which a reset is to name as the one to go on at.
    fn note_tx_reset(&self) -> u64 {
        let _no_hand_back = self.reliability.lock();
        let next = self.tx_seq.load(Ordering::Acquire);
        self.tx_reset_at.store(next, Ordering::Release);
        self.tx_reset_bytes
            .store(self.tx_bytes_sent(), Ordering::Release);
        next
    }

    /// Refund a send of a sequence below the reset: it was never made, so it is
    /// not among what the reset gives up on.
    fn refund_below_reset(&self, bytes: u32) {
        self.tx_reset_bytes
            .update(Ordering::AcqRel, Ordering::Acquire, |v| {
                v.saturating_sub(u64::from(bytes))
            });
    }

    /// The send half goes on after a reset acknowledged at `resume_at`. What was
    /// sent before it and not reported consumed is written off, so the
    /// receiver's later totals, which never count it, still open the window
    /// fully. `false` if the stream stays closed: a later reset was decided on,
    /// or it has failed again, or at all and is not `marked` to go on then, in
    /// which case nothing changes.
    ///
    /// The receiver's total does not say which bytes it is of. If it counts any
    /// that were sent after the reset, they are taken for older ones, and as
    /// much too little is written off, never too much:
    /// [`Self::settle`] makes up for it.
    fn resume_send(&self, resume_at: u64, marked: bool) -> bool {
        let mut continued = self.continued.lock();
        // Admissions spend credit under this lock.
        let mut reliability = self.reliability.lock();
        if self.tx_reset_at.load(Ordering::Acquire) > resume_at
            || !marked && reliability.send_failed()
        {
            return false;
        }
        reliability.resume_send(resume_at);
        self.tx_resumed_at.store(resume_at, Ordering::Release);
        let before = self.tx_reset_bytes.load(Ordering::Acquire);
        if let Some(continued) = continued.as_mut() {
            self.unbound(continued);
        }
        self.write_off(before);
        if let Some(continued) = continued.as_mut() {
            self.bound(continued);
        }
        drop(continued);
        if self.tx_bytes_sent() > before {
            self.tx_unsettled.store(true, Ordering::Release);
        }
        self.settle(reliability.ack_frontier());
        !reliability.send_failed()
    }

    /// While the receiver is not known, fewer bytes of this lifetime than
    /// [`Continuation::reported`] may be on their way: keep back what a
    /// write-off opened beyond that. But an event, as only the grant for one
    /// tells what the receiver is. Nothing if too little was reported
    /// ([`Self::continue_from`]).
    fn withhold(&self, continued: &mut Continuation) {
        if continued.reported <= u64::from(ONE_EVENT_BYTES) {
            return;
        }
        let own = self.tx_bytes_sent().saturating_sub(continued.carried_sent);
        let most = (continued.reported - 1).saturating_sub(own);
        let most = most.max(u64::from(ONE_EVENT_BYTES));
        let most = u32::try_from(most).unwrap_or(u32::MAX);
        let had = self.tx_credit_remaining.fetch_min(most, Ordering::AcqRel);
        continued.withheld += had.saturating_sub(most);
    }

    /// Forget the withdrawn packets that were sent before everything that is
    /// still wanted, and return where the peer is to go on. The peer will not
    /// report their bytes, so those are written off once nothing is on its way.
    fn skip_withdrawn(&self) -> Option<u64> {
        let resume_at = self.with_reliability(|r| r.skip_withdrawn())?;
        self.tx_unsettled.store(true, Ordering::Release);
        Some(resume_at)
    }

    /// Of the first `sent` bytes, those not reported consumed are lost.
    fn write_off(&self, sent: u64) {
        let lost = self.apply_consumed_total(sent);
        self.tx_written_off.fetch_add(lost, Ordering::AcqRel);
    }

    /// Once the receiver has every sequence handed out so far, nothing is on its
    /// way, and what it has not reported consumed was written off or is by now.
    /// The first such moment after `tx_unsettled` was set settles what was open.
    /// Under the lock of `reliability`.
    fn settle(&self, ack_frontier: Option<u64>) {
        if self.settles(ack_frontier) {
            self.tx_unsettled.store(false, Ordering::Release);
            self.write_off(self.tx_bytes_sent());
        }
    }

    fn settles(&self, ack_frontier: Option<u64>) -> bool {
        self.tx_unsettled.load(Ordering::Acquire) && ack_frontier == Some(self.current_tx_seq())
    }

    /// End the RECEIVE lifetime this stream has been tracking: drop
    /// the mode's receive cursor AND the receive-boundary authority,
    /// so the next lifetime's own statement governs.
    ///
    /// **The boundary is part of the receive lifetime, not of the
    /// stream id.** `rx_mode_boundary`/`rx_boundary_signalled` name
    /// where the PEER's send half became reliable, and the first
    /// stated boundary is final *within one lifetime* — that is what
    /// stops a peer conceding reliable sequences this receiver is
    /// already holding. A reset says the lifetime those sequences
    /// belonged to is over and the peer may reopen the id from zero,
    /// so keeping its boundary latched made `promote_rx` treat the
    /// NEXT lifetime's `MODE_BOUNDARY` as that forbidden second
    /// statement and ignore it: cursors restarted at zero while the
    /// feedback half still answered to the previous statement, and a
    /// fresh consumer that accepted the new boundary got an ACK
    /// stream that never conceded the new lifetime's
    /// fire-and-forget prefix.
    ///
    /// The SEND half is untouched — `reliable_mode` (which owns the
    /// retransmit window), `tx_seq` and `tx_mode_boundary` all
    /// belong to what THIS side sends, and a peer's reset is not a
    /// statement about them. The boundary returns to the unstated
    /// value for the mode the receive half is in, exactly as
    /// `NetSession::implicit_stream_state` starts it, so a
    /// reliable stream keeps a coherent `rx_stream_mode` (assumed
    /// boundary 0 against a cursor at 0) instead of claiming to be
    /// fire-and-forget while reliable machinery tracks it.
    ///
    /// Taken under the reliability lock together with the cursor
    /// reset: an arrival that promotes concurrently then sees both
    /// halves of one lifetime, never a new cursor against an old
    /// boundary.
    pub fn reset_rx_lifetime(&self) {
        let mut guard = self.reliability.lock();
        guard.reset_rx();
        let unstated = if self.reliable_mode.load(Ordering::Acquire) {
            0
        } else {
            u64::MAX
        };
        self.rx_mode_boundary.store(unstated, Ordering::Release);
        self.rx_boundary_signalled.store(false, Ordering::Release);
        drop(guard);
    }

    /// Access the reliability mode
    #[inline]
    pub fn with_reliability<F, R>(&self, f: F) -> R
    where
        F: FnOnce(&mut Box<dyn ReliabilityMode>) -> R,
    {
        let mut guard = self.reliability.lock();
        f(&mut guard)
    }

    /// Push an event to the inbound queue
    #[inline]
    pub fn push_event(&self, event: StoredEvent) {
        self.inbound.push(event);
    }

    /// Pop an event from the inbound queue
    #[inline]
    pub fn pop_event(&self) -> Option<StoredEvent> {
        self.inbound.pop()
    }

    /// Get the number of pending inbound events
    #[inline]
    pub fn inbound_len(&self) -> usize {
        self.inbound.len()
    }

    /// Check if stream is active
    #[inline]
    pub fn is_active(&self) -> bool {
        self.active.load(Ordering::Acquire)
    }

    /// Deactivate the stream
    #[inline]
    pub fn deactivate(&self) {
        self.active.store(false, Ordering::Release);
    }
}

impl std::fmt::Debug for StreamState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StreamState")
            .field("tx_seq", &self.tx_seq.load(Ordering::Relaxed))
            .field("rx_seq", &self.rx_seq.load(Ordering::Relaxed))
            .field("inbound_len", &self.inbound.len())
            .field("active", &self.active.load(Ordering::Relaxed))
            .finish()
    }
}

/// Session manager for handling multiple sessions.
///
/// Currently supports single-peer operation, but designed for
/// future multi-peer extension.
pub struct SessionManager {
    /// Current session (single-peer mode)
    session: parking_lot::RwLock<Option<Arc<NetSession>>>,
    /// Session timeout
    timeout: Duration,
}

impl SessionManager {
    /// Create a new session manager
    pub fn new(timeout: Duration) -> Self {
        Self {
            session: parking_lot::RwLock::new(None),
            timeout,
        }
    }

    /// Set the current session
    pub fn set_session(&self, session: NetSession) {
        let mut guard = self.session.write();
        *guard = Some(Arc::new(session));
    }

    /// Set the current session from an existing Arc
    pub fn set_session_arc(&self, session: Arc<NetSession>) {
        let mut guard = self.session.write();
        *guard = Some(session);
    }

    /// Get the current session
    pub fn get_session(&self) -> Option<Arc<NetSession>> {
        self.session.read().clone()
    }

    /// Clear the current session
    pub fn clear_session(&self) {
        let mut guard = self.session.write();
        if let Some(session) = guard.take() {
            session.deactivate();
        }
    }

    /// Check if there's an active session
    pub fn has_session(&self) -> bool {
        self.session.read().is_some()
    }

    /// Check session health and clean up if timed out
    pub fn check_session(&self) -> bool {
        let guard = self.session.read();
        if let Some(session) = guard.as_ref() {
            if session.is_timed_out(self.timeout) {
                drop(guard);
                self.clear_session();
                return false;
            }
            session.is_active()
        } else {
            false
        }
    }
}

impl std::fmt::Debug for SessionManager {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SessionManager")
            .field("has_session", &self.has_session())
            .field("timeout", &self.timeout)
            .finish()
    }
}

use crate::time::current_timestamp;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crypto::{NoiseHandshake, StaticKeypair};

    fn test_keys() -> SessionKeys {
        SessionKeys {
            tx_key: [0x42u8; 32],
            rx_key: [0x24u8; 32],
            session_id: 0x1234567890ABCDEF,
            // Zero-filled sentinel — this helper bypasses the Noise
            // handshake, so there is no real X25519 peer key to
            // surface. `MeshNode::peer_static_x25519` treats zeros
            // as "not available" and returns `None`.
            remote_static_pub: [0u8; 32],
            // Same story: no handshake hash to derive route-hop keys
            // from. Distinct constants rather than zeros so a test
            // that accidentally relied on tx == rx would fail.
            route_hop_tx_key: [0x51u8; 32],
            route_hop_rx_key: [0x15u8; 32],
        }
    }

    /// Drive one full NKpsk0 handshake to completion and return both
    /// finished, still-unconsumed handshake states (initiator first).
    /// Fresh static and ephemeral keys per call: every run is a
    /// distinct establishment.
    fn finished_handshakes() -> (NoiseHandshake, NoiseHandshake) {
        let psk = [0x42u8; 32];
        let responder_keypair = StaticKeypair::generate();
        let mut initiator = NoiseHandshake::initiator(&psk, &responder_keypair.public).unwrap();
        let mut responder = NoiseHandshake::responder(&psk, &responder_keypair).unwrap();
        let msg1 = initiator.write_message(b"").unwrap();
        responder.read_message(&msg1).unwrap();
        let msg2 = responder.write_message(b"").unwrap();
        initiator.read_message(&msg2).unwrap();
        (initiator, responder)
    }

    /// Stage 1 slice 1.1 witness (a): the binding a session stores is
    /// the FULL Noise handshake hash of its establishment — asserted
    /// against an independently captured transcript read
    /// (`NoiseHandshake::handshake_hash`, taken before finalization,
    /// not through the finalizer's own return value), not merely
    /// against the peer's binding. Peer-vs-peer equality alone would
    /// hold for any truncation both sides share (e.g. the 8-byte
    /// session id widened to 32 bytes); equality to the transcript
    /// value cannot.
    #[test]
    fn the_stored_binding_is_the_full_independently_captured_noise_handshake_hash() {
        let peer_addr = PeerAddr::Udp("127.0.0.1:9999".parse().unwrap());
        let (initiator, responder) = finished_handshakes();

        // Independent capture of each side's transcript value, read
        // before finalization consumes the handshake state.
        let init_transcript = initiator.handshake_hash().unwrap();
        let resp_transcript = responder.handshake_hash().unwrap();
        assert_eq!(
            init_transcript, resp_transcript,
            "one transcript, both sides"
        );

        let (init_keys, init_binding) = initiator.into_session_keys_with_binding().unwrap();
        let (resp_keys, resp_binding) = responder.into_session_keys_with_binding().unwrap();
        let init_session = NetSession::with_binding(init_keys, init_binding, peer_addr, 4, false);
        let resp_session = NetSession::with_binding(resp_keys, resp_binding, peer_addr, 4, false);

        assert_eq!(
            init_session.handshake_binding(),
            Some(init_transcript),
            "the stored binding must be the full transcript hash, not a projection of it"
        );
        assert_eq!(resp_session.handshake_binding(), Some(resp_transcript));
    }

    /// Stage 1 slice 1.1 witness (b): a re-handshake between the same
    /// peers yields a DIFFERENT binding — the binding names one fresh
    /// establishment, not a peer pair or a key set, so nothing signed
    /// for one handshake can ride the next.
    #[test]
    fn a_re_handshake_yields_a_different_binding() {
        let peer_addr = PeerAddr::Udp("127.0.0.1:9999".parse().unwrap());
        let (first, _) = finished_handshakes();
        let (second, _) = finished_handshakes();
        let (keys_a, binding_a) = first.into_session_keys_with_binding().unwrap();
        let (keys_b, binding_b) = second.into_session_keys_with_binding().unwrap();
        let session_a = NetSession::with_binding(keys_a, binding_a, peer_addr, 4, false);
        let session_b = NetSession::with_binding(keys_b, binding_b, peer_addr, 4, false);
        assert_ne!(
            session_a.handshake_binding(),
            session_b.handshake_binding(),
            "a fresh establishment must bind differently"
        );
    }

    /// Stage 1 slice 1.1 witness (c): a hand-built session carries NO
    /// binding, and the accessor reports exactly that — the fail-closed
    /// input every establishment-bound check must refuse (the "never
    /// admits" half of that refusal is slice 1.2's witness).
    #[test]
    fn a_hand_built_session_carries_no_binding() {
        let session = NetSession::new(
            test_keys(),
            PeerAddr::Udp("127.0.0.1:9999".parse().unwrap()),
            4,
            false,
        );
        assert_eq!(
            session.handshake_binding(),
            None,
            "a session with no establishment binding must read as None, faithfully"
        );
    }

    /// A refused seal must not consume a hop sequence.
    ///
    /// `seal_route_hop_into` takes the next sequence with a
    /// `fetch_add`, which is not undoable. Checking capacity after
    /// taking it would burn a sequence number on a purely local sizing
    /// mistake, opening a gap in this edge's sequence space that the
    /// peer's replay window then has to absorb for no reason. The
    /// capacity check therefore runs first, and this pins that ordering
    /// by observing the sequence actually emitted.
    #[test]
    fn a_refused_seal_does_not_consume_a_hop_sequence() {
        use crate::route_codec::RoutingHeader;
        use crate::route_hop::{parse_prefix, sealed_len, RouteHopError};

        let session = NetSession::new(
            test_keys(),
            PeerAddr::Udp("127.0.0.1:9999".parse().unwrap()),
            4,
            false,
        );
        let header = RoutingHeader::new(0xDEAD_BEEF, 0x1234, 8);
        let inner = b"an inner packet the relay never looks inside";
        let needed = sealed_len(inner.len());

        // Burn sequence 0 so the test is about the *next* one rather
        // than about a fresh counter reading zero either way.
        let mut ok_buf = vec![0u8; needed];
        session
            .seal_route_hop_into(&mut ok_buf, &header, inner)
            .expect("exact size fits");
        assert_eq!(sequence_of(&ok_buf), 0);

        // Several refusals, each one byte short of enough.
        for short in [0usize, 1, needed - 1] {
            let mut tiny = vec![0u8; short];
            assert_eq!(
                session.seal_route_hop_into(&mut tiny, &header, inner),
                Err(RouteHopError::BufferTooSmall),
                "a {short}-byte buffer must be refused",
            );
        }

        // The next accepted seal gets sequence 1, not 4.
        let mut next_buf = vec![0u8; needed];
        session
            .seal_route_hop_into(&mut next_buf, &header, inner)
            .expect("exact size fits");
        assert_eq!(
            sequence_of(&next_buf),
            1,
            "refused seals must not advance the hop sequence",
        );

        fn sequence_of(buf: &[u8]) -> u64 {
            // The sequence sits in the prefix; read it back off the
            // wire rather than trusting an internal counter.
            parse_prefix(buf).expect("a sealed envelope parses");
            u64::from_le_bytes(buf[10..18].try_into().expect("8 bytes"))
        }
    }

    #[test]
    fn a_session_is_silent_only_while_a_resend_goes_unanswered() {
        let peer = PeerAddr::Udp("127.0.0.1:9999".parse().unwrap());
        let session = NetSession::new(test_keys(), peer, 4, false);
        let ago = |by: Duration| current_timestamp() - by.as_nanos() as u64;

        // Idle for a minute, with nothing asked.
        let minute_ago = ago(Duration::from_secs(60));
        session.last_inbound.store(minute_ago, Ordering::Release);
        assert!(!session.is_silent());

        // One resend may be a lost packet.
        session.note_awaiting_answer();
        assert!(!session.is_silent());

        // Later resends do not restart the wait.
        let long_enough = ago(SILENT_AFTER);
        session
            .answer_owed_since
            .store(long_enough, Ordering::Release);
        session.note_awaiting_answer();
        assert!(session.is_silent());

        // Any packet takes it back, and the next resend starts anew.
        session.note_inbound();
        assert!(!session.is_silent());
        session.note_awaiting_answer();
        assert!(!session.is_silent());

        // On a long path an answer may take longer, and a resend meanwhile
        // does not shorten that.
        session.note_inbound();
        session.note_awaiting_answer_within(3 * SILENT_AFTER);
        let owed = |by| session.answer_owed_since.store(ago(by), Ordering::Release);
        session.last_inbound.store(minute_ago, Ordering::Release);
        owed(2 * SILENT_AFTER);
        session.note_awaiting_answer();
        assert!(!session.is_silent());
        owed(3 * SILENT_AFTER);
        assert!(session.is_silent());

        // The next one starts with its own limit, never below the usual one.
        session.note_inbound();
        session.note_awaiting_answer_within(Duration::ZERO);
        session.last_inbound.store(minute_ago, Ordering::Release);
        assert!(!session.is_silent());
        owed(SILENT_AFTER);
        assert!(session.is_silent());
    }

    #[test]
    fn test_session_creation() {
        let keys = test_keys();
        let peer_addr: PeerAddr = PeerAddr::Udp("127.0.0.1:9999".parse().unwrap());

        let session = NetSession::new(keys.clone(), peer_addr, 4, false);

        assert_eq!(session.session_id(), keys.session_id);
        assert_eq!(session.peer_addr(), peer_addr);
        assert!(session.is_active());
        assert_eq!(session.stream_count(), 0);
    }

    /// Review GRANTLOSS: a batched grant datagram carries many streams'
    /// credit grants at once, and a lost one is NOT re-queued by the
    /// drainer. That is safe because grants are AUTHORITATIVE and
    /// cumulative — any later grant for the stream carries the full
    /// `total_consumed`, so a dropped grant is subsumed by the next one
    /// and the stream never wedges. This pins the per-stream property
    /// (a dropped batch is just N of these); the 30 s committed-flush
    /// budget is the backstop for the pathological "no later grant ever
    /// arrives" case.
    #[test]
    fn dropped_grant_recovers_via_next_authoritative_grant() {
        let st = StreamState::new_full(true, 1, 1000);
        assert_eq!(st.tx_credit_remaining(), 1000, "full initial window");

        // Sender commits 600 bytes to the wire → credit falls, the
        // committed-bytes watermark rises.
        assert!(st.try_acquire_tx_credit(600));
        assert_eq!(st.tx_credit_remaining(), 400);

        // The receiver consumed 300, then 600. Its first grant
        // (total_consumed = 300) rode a batched datagram that was
        // dropped — never applied. Only the second, cumulative grant
        // (total_consumed = 600) lands.
        st.apply_authoritative_grant(600);

        // Credit fully recovers to the window despite the dropped
        // grant: the later authoritative grant conveyed the whole
        // cumulative amount. The stream is not wedged.
        assert_eq!(
            st.tx_credit_remaining(),
            1000,
            "dropped grant is subsumed by the next authoritative grant"
        );
        assert_eq!(
            st.credit_grants_received(),
            1,
            "only the second grant applied"
        );

        // A late-arriving straggler of the dropped grant is an
        // idempotent no-op (monotonic `max_consumed_seen`) — it cannot
        // double-credit past the window.
        st.apply_authoritative_grant(300);
        assert_eq!(st.tx_credit_remaining(), 1000, "stale grant ignored");
    }

    /// Review HORIZON: how far ahead of a gap a receiver accepts does not
    /// depend on its own window, which says nothing about the sender's: a
    /// default one grows. A larger one of its own counts.
    #[test]
    fn the_reorder_horizon_covers_a_grown_window() {
        for (tx_window, horizon) in [
            (0u32, 2048),
            (DEFAULT_STREAM_WINDOW_BYTES, 2048),
            (1 << 22, 8192),
            (u32::MAX, ReliableStream::MAX_REORDER_PACKETS),
        ] {
            let st = StreamState::new_full(true, 1, tx_window);
            st.with_reliability(|r| {
                assert!(r.on_receive(0)); // next_expected = 1
                assert!(r.on_receive(1 + horizon), "window={tx_window}");
                assert!(!r.on_receive(2 + horizon), "window={tx_window}");
            });
        }
    }

    /// A default window doubles once per round trip while it is what holds a
    /// reliable stream back, and takes the retransmit window with it.
    #[test]
    fn a_default_window_grows_while_it_holds_the_stream_back() {
        const KIB: u32 = 1024;
        let (session, _) = admission_session(5, true, DEFAULT_STREAM_WINDOW_BYTES);
        let state = || session.try_stream(5).unwrap();
        let fill = |piece: u32| {
            while state().try_acquire_tx_credit(piece) {}
        };
        drop(admit(&session, request(5, 1, 1, true)));
        state().apply_authoritative_grant(0);
        assert!(!state().wants_larger_window(), "nothing was refused");
        fill(KIB);
        for window in [128 * KIB, 256 * KIB, 512 * KIB, 1024 * KIB] {
            assert!(state().wants_larger_window());
            state().grow_tx_window();
            assert_eq!(state().tx_window(), window);
            assert_eq!(state().tx_credit_remaining(), window / 2);
            let slots = state().with_reliability(|r| r.retransmit_headroom());
            assert_eq!(slots, Some((window as usize / 512).max(1_024)));
            fill(KIB);
            let sent = state().tx_bytes_sent();
            state().apply_authoritative_grant(sent - u64::from(window / 2) - 1);
            assert!(!state().wants_larger_window(), "not a round trip yet");
            state().apply_authoritative_grant(sent);
            fill(KIB);
        }
        assert!(!state().wants_larger_window(), "as large as they get");
        session.open_stream_with(5, true, 1);
        assert_eq!(state().tx_window(), 1024 * KIB, "a reopen changes nothing");
    }

    #[test]
    fn a_chosen_window_and_a_fire_and_forget_one_stay() {
        for (reliable, window) in [
            (true, 32 * 1024),
            (true, 128 * 1024),
            (false, DEFAULT_STREAM_WINDOW_BYTES),
        ] {
            let (session, _) = admission_session(6, reliable, window);
            drop(admit(&session, request(6, 1, 1, reliable)));
            let state = session.try_stream(6).unwrap();
            while state.try_acquire_tx_credit(1024) {}
            state.apply_authoritative_grant(u64::from(window));
            state.grow_tx_window();
            assert_eq!(state.tx_window(), window);
        }
    }

    fn held_frame(bytes: usize) -> HeldFrame {
        let header = crate::protocol::NetHeader::new(
            1,
            1,
            1,
            [0; crate::protocol::NONCE_SIZE],
            bytes as u16,
            1,
            PacketFlags::RELIABLE,
        );
        HeldFrame {
            parsed: ParsedPacket {
                header,
                payload: Bytes::new(),
                source: PeerAddr::Udp("127.0.0.1:1".parse().unwrap()),
            },
            decrypted: Bytes::from(vec![0; bytes]),
        }
    }

    /// Beyond a window of its own, each stream holds up to 1 MiB from a pool
    /// of the session, which gets it back however the hold ends.
    #[test]
    fn holds_beyond_the_window_share_a_pool() {
        const PIECE: usize = 8 * 1024;
        let session = admission_session(1, true, DEFAULT_STREAM_WINDOW_BYTES).0;
        let hold = |id: u64| {
            session.open_stream_with(id, true, 1);
            let state = session.try_stream(id).unwrap();
            let mut held = 0;
            while state.has_reorder_room(PIECE) {
                assert!(state.hold_out_of_order(held + 1, held_frame(PIECE)));
                held += 1;
            }
            held as usize * PIECE
        };
        const MIB: usize = 1 << 20;
        let own = DEFAULT_STREAM_WINDOW_BYTES as usize;
        for id in 1..=4 {
            assert_eq!(hold(id), MIB, "stream {id}");
        }
        assert_eq!(hold(5), own + 4 * own, "what the pool has left");
        assert_eq!(hold(6), own, "a window of its own all the same");
        session.try_stream(1).unwrap().clear_in_order_hold();
        session.close_stream(2);
        let state = session.try_stream(3).unwrap();
        while state.take_in_order_below(u64::MAX).is_some() {}
        drop(state);
        session.close_stream(5);
        let pooled = session.reorder_pool.load(Ordering::Relaxed);
        assert_eq!(pooled, MIB - own, "only stream 4 has any");
    }

    /// Pin discovery-routing perf #108: the per-session NodeId
    /// cache starts empty, accepts the first non-zero publish,
    /// and ignores the `0` sentinel.
    #[test]
    fn cached_node_id_returns_none_until_published_then_caches() {
        let keys = test_keys();
        let peer_addr: PeerAddr = PeerAddr::Udp("127.0.0.1:9999".parse().unwrap());
        let session = NetSession::new(keys, peer_addr, 4, false);

        // Fresh session: no cached resolution.
        assert_eq!(session.cached_node_id(), None);

        // `0` is the "unresolved" sentinel — callers passing it
        // should be a no-op so the cache stays empty.
        session.cache_node_id(0);
        assert_eq!(
            session.cached_node_id(),
            None,
            "0 is the unresolved sentinel; caching it must be a no-op",
        );

        // First real publish lands.
        session.cache_node_id(0xDEAD_BEEF_CAFE_F00D);
        assert_eq!(session.cached_node_id(), Some(0xDEAD_BEEF_CAFE_F00D));

        // Subsequent publish of the same value is a no-op (writes
        // are idempotent for a stable session — see field doc).
        session.cache_node_id(0xDEAD_BEEF_CAFE_F00D);
        assert_eq!(session.cached_node_id(), Some(0xDEAD_BEEF_CAFE_F00D));
    }

    #[test]
    fn test_stream_state() {
        let stream = StreamState::new(false);

        // TX sequence
        assert_eq!(stream.next_tx_seq(), 0);
        assert_eq!(stream.next_tx_seq(), 1);
        assert_eq!(stream.current_tx_seq(), 2);

        // RX sequence
        stream.update_rx_seq(5);
        assert_eq!(stream.current_rx_seq(), 5);
        stream.update_rx_seq(3); // Lower value ignored
        assert_eq!(stream.current_rx_seq(), 5);

        // Inbound queue
        // `StoredEvent::new` rather than `from_value`: the queue
        // never inspects the payload, and `from_value` rides the
        // `json` feature the wasm build deliberately does not enable.
        let event = StoredEvent::new("1".into(), Bytes::from_static(br#"{"test":1}"#), 100, 0);
        stream.push_event(event);
        assert_eq!(stream.inbound_len(), 1);

        let popped = stream.pop_event().unwrap();
        assert_eq!(popped.id, "1");
        assert_eq!(stream.inbound_len(), 0);
    }

    #[test]
    fn test_session_streams() {
        let keys = test_keys();
        let peer_addr: PeerAddr = PeerAddr::Udp("127.0.0.1:9999".parse().unwrap());

        let session = NetSession::new(keys, peer_addr, 4, false);

        // Create streams
        {
            let stream = session.get_or_create_stream(0);
            assert_eq!(stream.next_tx_seq(), 0);
        }

        {
            let stream = session.get_or_create_stream(1);
            assert_eq!(stream.next_tx_seq(), 0);
        }

        assert_eq!(session.stream_count(), 2);

        let ids = session.stream_ids();
        assert!(ids.contains(&0));
        assert!(ids.contains(&1));
    }

    /// **A reliable open is applied, not warned about.** A channel's
    /// publish stream id is derived from the channel, so
    /// fire-and-forget and reliable traffic to one channel share one
    /// id. First-open-wins on the reliability mode left the reliable
    /// half on fire-and-forget machinery: nothing retained to
    /// retransmit, and `build_nack` permanently `None`, so its loss
    /// was silent.
    ///
    /// The cursor half matters as much as the mode: the upgrade must
    /// resume where the peer's traffic actually is. Starting a fresh
    /// reliable cursor at zero would report the sequences the
    /// fire-and-forget half already delivered as a hole nothing can
    /// fill.
    #[test]
    fn a_reliable_open_upgrades_a_fire_and_forget_stream_and_keeps_its_cursor() {
        let keys = test_keys();
        let peer_addr: PeerAddr = PeerAddr::Udp("127.0.0.1:9999".parse().unwrap());
        let session = NetSession::new(keys, peer_addr, 4, false);
        let id = 0x5B;

        // Three fire-and-forget arrivals, then the reliable open.
        session.open_stream_with(id, false, 1);
        for seq in 0..3 {
            let stream = session.get_or_create_stream_for_packet(id, false, None);
            assert!(stream.with_reliability(|r| r.on_receive(seq)));
        }
        assert!(!session.try_stream(id).expect("open").reliable_mode());

        session.open_stream_with(id, true, 1);
        let stream = session.try_stream(id).expect("still open");
        assert!(stream.reliable_mode(), "a reliable open must be applied");
        assert!(
            session.collect_gap_reports(false, 0).is_empty(),
            "the sequences the fire-and-forget half delivered are not a gap"
        );

        // The next sequence the peer sends is the one the upgraded
        // cursor expects, and only a genuine hole after it reports.
        assert!(
            stream.with_reliability(|r| r.on_receive(3)),
            "sequence 3 is the peer's next, not a duplicate"
        );
        assert!(session.collect_gap_reports(false, 0).is_empty());
        assert!(stream.with_reliability(|r| r.on_receive(5)));
        let gaps = session.collect_gap_reports(false, 0);
        assert_eq!(gaps.len(), 1, "sequence 4 is missing and must be NACKed");
        assert_eq!(gaps[0].nack.next_expected, 4);
        drop(stream);

        // One-way: a later fire-and-forget open cannot abandon the
        // descriptors the peer is owed.
        session.open_stream_with(id, false, 1);
        assert!(session.try_stream(id).expect("open").reliable_mode());
    }

    #[test]
    fn test_session_timeout() {
        let keys = test_keys();
        let peer_addr: PeerAddr = PeerAddr::Udp("127.0.0.1:9999".parse().unwrap());

        let session = NetSession::new(keys, peer_addr, 4, false);

        // Should not be timed out immediately
        assert!(!session.is_timed_out(Duration::from_secs(1)));

        // Touch and verify
        session.touch();
        assert!(!session.is_timed_out(Duration::from_secs(1)));
    }

    #[test]
    fn test_session_manager() {
        let manager = SessionManager::new(Duration::from_secs(30));

        assert!(!manager.has_session());

        let keys = test_keys();
        let peer_addr: PeerAddr = PeerAddr::Udp("127.0.0.1:9999".parse().unwrap());
        let session = NetSession::new(keys, peer_addr, 4, false);

        manager.set_session(session);
        assert!(manager.has_session());

        let retrieved = manager.get_session().unwrap();
        assert!(retrieved.is_active());

        manager.clear_session();
        assert!(!manager.has_session());
    }

    #[test]
    fn test_open_stream_with_idempotent() {
        let keys = test_keys();
        let peer_addr: PeerAddr = PeerAddr::Udp("127.0.0.1:9999".parse().unwrap());
        let session = NetSession::new(keys, peer_addr, 4, false);

        // First open creates state.
        session.open_stream_with(42, true, 3);
        assert_eq!(session.stream_count(), 1);
        let state = session.get_stream(42).unwrap();
        assert!(state.reliable_mode());
        assert_eq!(state.fairness_weight(), 3);
        drop(state);

        // Second open with matching config is a no-op.
        session.open_stream_with(42, true, 3);
        assert_eq!(session.stream_count(), 1);

        // Second open with DIFFERENT config is also a no-op
        // (first open wins). We log a warning but don't mutate.
        session.open_stream_with(42, false, 7);
        let state = session.get_stream(42).unwrap();
        assert!(
            state.reliable_mode(),
            "first open wins — reliable still true"
        );
        assert_eq!(
            state.fairness_weight(),
            3,
            "first open wins — weight still 3"
        );
    }

    /// PERF_AUDIT §2.12 regression: `open_stream_full` now probes
    /// with a read-only `get` before falling back to the write
    /// `entry()`. Two racers that both miss the probe must NOT
    /// duplicate the stream or observe different epochs — the
    /// `entry()` fallback serializes creation, and the loser picks
    /// up the winner's epoch. Hammer the race across many fresh
    /// stream ids; any TOCTOU between the probe and the entry
    /// surfaces as an epoch mismatch or a stream-count anomaly.
    #[test]
    fn open_stream_full_racing_creators_agree_on_one_epoch() {
        use std::sync::Barrier;
        use std::thread;

        let keys = test_keys();
        let peer_addr: PeerAddr = PeerAddr::Udp("127.0.0.1:9999".parse().unwrap());
        let session = Arc::new(NetSession::new(keys, peer_addr, 4, false));

        const RACERS: usize = 4;
        const ROUNDS: u64 = 200;
        for round in 0..ROUNDS {
            let stream_id = 0x1000 + round; // fresh id per round
            let barrier = Arc::new(Barrier::new(RACERS));
            let handles: Vec<_> = (0..RACERS)
                .map(|_| {
                    let session = Arc::clone(&session);
                    let barrier = Arc::clone(&barrier);
                    thread::spawn(move || {
                        barrier.wait();
                        session.open_stream_full(stream_id, true, 2, 0)
                    })
                })
                .collect();
            let epochs: Vec<u64> = handles.into_iter().map(|h| h.join().unwrap()).collect();
            assert!(
                epochs.windows(2).all(|w| w[0] == w[1]),
                "round {round}: all racers must observe the creation winner's epoch, got {epochs:?}"
            );
            let live = session
                .get_stream(stream_id)
                .expect("stream must exist after the race");
            assert_eq!(
                live.epoch(),
                epochs[0],
                "round {round}: live stream's epoch must match what the racers returned"
            );
        }
        assert_eq!(
            session.stream_count() as u64,
            ROUNDS,
            "exactly one stream per id — racing creators must never duplicate"
        );
    }

    #[test]
    fn test_close_stream_removes_state() {
        let keys = test_keys();
        let peer_addr: PeerAddr = PeerAddr::Udp("127.0.0.1:9999".parse().unwrap());
        let session = NetSession::new(keys, peer_addr, 4, false);

        session.open_stream_with(1, false, 1);
        session.open_stream_with(2, true, 2);
        assert_eq!(session.stream_count(), 2);

        session.close_stream(1);
        assert_eq!(session.stream_count(), 1);
        assert!(session.get_stream(1).is_none());
        assert!(session.get_stream(2).is_some());

        // Closing a non-existent stream is a no-op.
        session.close_stream(99);
        assert_eq!(session.stream_count(), 1);

        // Re-open after close creates fresh state with new config.
        session.close_stream(2);
        session.open_stream_with(2, false, 5);
        let state = session.get_stream(2).unwrap();
        assert!(!state.reliable_mode());
        assert_eq!(state.fairness_weight(), 5);
    }

    #[test]
    fn test_evict_idle_streams_timeout_and_cap() {
        let keys = test_keys();
        let peer_addr: PeerAddr = PeerAddr::Udp("127.0.0.1:9999".parse().unwrap());
        let session = NetSession::new(keys, peer_addr, 4, false);

        // Open three streams; touch only one so the other two look idle.
        session.open_stream_with(1, false, 1);
        session.open_stream_with(2, false, 1);
        session.open_stream_with(3, false, 1);
        std::thread::sleep(Duration::from_millis(10));
        session.get_or_create_stream(2).touch();

        // With a tight idle timeout, streams 1 and 3 should be evicted;
        // stream 2 was just touched so it survives.
        let evicted = session.evict_idle_streams(Duration::from_millis(5), usize::MAX, "test");
        assert_eq!(evicted, 2);
        assert_eq!(session.stream_count(), 1);
        assert!(session.get_stream(2).is_some());

        // Cap eviction: open two more streams so we have 3, then cap at 1.
        session.open_stream_with(4, false, 1);
        session.open_stream_with(5, false, 1);
        assert_eq!(session.stream_count(), 3);
        let evicted = session.evict_idle_streams(Duration::from_nanos(u64::MAX), 1, "test");
        assert_eq!(evicted, 2);
        assert_eq!(session.stream_count(), 1);
    }

    /// The cap pass takes the oldest streams and only those, however many
    /// there are.
    #[test]
    fn cap_eviction_takes_the_oldest_streams_in_one_pass() {
        let peer_addr: PeerAddr = PeerAddr::Udp("127.0.0.1:9999".parse().unwrap());
        let session = NetSession::new(test_keys(), peer_addr, 4, false);
        for sid in 0..1_000u64 {
            session.get_or_create_stream(sid);
        }
        // Stamps in the reverse order of the ids, so id order is not age order.
        for sid in 0..1_000u64 {
            session
                .get_stream(sid)
                .unwrap()
                .last_activity
                .store(1_000_000 - sid, Ordering::Release);
        }

        let evicted = session.evict_idle_streams(Duration::from_nanos(u64::MAX), 100, "test");

        assert_eq!(evicted, 900);
        assert_eq!(session.stream_count(), 100);
        for sid in 0..1_000u64 {
            assert_eq!(session.get_stream(sid).is_some(), sid < 100, "stream {sid}");
        }
    }

    /// A peer that names a new stream in every packet is held near the cap
    /// by the receive path itself, not by the next heartbeat.
    #[test]
    fn streams_created_by_arriving_packets_stay_near_the_cap() {
        const CAP: usize = 64;
        let peer_addr: PeerAddr = PeerAddr::Udp("127.0.0.1:9999".parse().unwrap());
        let session = NetSession::new(test_keys(), peer_addr, 4, false);
        let mut most = 0;
        for sid in 0..10_000u64 {
            session.enforce_stream_cap(CAP);
            session
                .get_or_create_stream_for_packet(sid, false, None)
                .touch();
            most = most.max(session.stream_count());
        }
        assert!(most >= CAP, "the cap itself is usable, saw {most}");
        assert!(most <= CAP + CAP / 16, "saw {most} streams at once");

        // Packets on streams that exist never trigger a pass.
        let pending = session.peer_created_streams.load(Ordering::Relaxed);
        let live = *session.streams.iter().next().unwrap().key();
        for _ in 0..1_000 {
            session.get_or_create_stream_for_packet(live, false, None);
        }
        assert_eq!(
            session.peer_created_streams.load(Ordering::Relaxed),
            pending
        );
    }

    /// Regression for BUG_AUDIT_2026_04_30_CORE.md #105: pre-fix
    /// `recently_closed` only got garbage-collected by
    /// `is_grant_quarantined` on inbound `StreamWindow` grants.
    /// A peer churning short-lived streams without receiving a
    /// late grant for each accumulates one entry per closed
    /// stream forever. Post-fix `evict_idle_streams` also
    /// sweeps `recently_closed`, dropping entries past
    /// `GRANT_QUARANTINE_WINDOW`.
    #[test]
    fn evict_idle_streams_sweeps_recently_closed_past_quarantine_window() {
        let keys = test_keys();
        let peer_addr: PeerAddr = PeerAddr::Udp("127.0.0.1:9999".parse().unwrap());
        let session = NetSession::new(keys, peer_addr, 4, false);

        // Manually pre-populate `recently_closed` with entries
        // whose timestamps are well past the quarantine window.
        let stale_inserted_at =
            SystemClock::now() - GRANT_QUARANTINE_WINDOW - Duration::from_secs(1);
        session.recently_closed.insert(0xAAAA, stale_inserted_at);
        session.recently_closed.insert(0xBBBB, stale_inserted_at);

        // Add a fresh entry that should NOT be swept yet.
        session
            .recently_closed
            .insert(0xFEEDC0DE, SystemClock::now());

        assert_eq!(session.recently_closed.len(), 3);

        // Run the sweep. No streams to evict (we didn't open
        // any), but the recently_closed sweep should still fire.
        session.evict_idle_streams(Duration::from_millis(1), usize::MAX, "test");

        // Stale entries dropped; fresh entry kept.
        assert!(
            !session.recently_closed.contains_key(&0xAAAA),
            "stale recently_closed entry past quarantine window must be swept"
        );
        assert!(
            !session.recently_closed.contains_key(&0xBBBB),
            "stale recently_closed entry past quarantine window must be swept"
        );
        assert!(
            session.recently_closed.contains_key(&0xFEEDC0DE),
            "fresh recently_closed entry within quarantine window must survive"
        );
    }

    #[test]
    fn test_session_manager_arc_shares_touch_updates() {
        let manager = SessionManager::new(Duration::from_millis(50));

        let keys = test_keys();
        let peer_addr: PeerAddr = PeerAddr::Udp("127.0.0.1:9999".parse().unwrap());
        let session = Arc::new(NetSession::new(keys, peer_addr, 4, false));

        manager.set_session_arc(session.clone());

        std::thread::sleep(Duration::from_millis(30));
        session.touch();

        assert!(
            manager.check_session(),
            "session should be healthy because touch() updated the shared Arc"
        );

        std::thread::sleep(Duration::from_millis(60));
        assert!(
            !manager.check_session(),
            "session should have timed out after 60ms with no touch"
        );
    }

    /// An instant one reclaim horizon (plus a margin) in the past.
    fn a_horizon_ago() -> Instant {
        SystemClock::now()
            .checked_sub(FIRE_AND_FORGET_RECLAIM_AFTER + Duration::from_millis(1))
            .expect("the monotonic clock is older than one horizon")
    }

    /// Mature a loss checkpoint over everything sent so far: as if a
    /// checkpoint taken after these sends had aged past the horizon
    /// with no progress since.
    fn stall_past_reclaim_horizon(st: &StreamState) {
        *st.tx_reclaim_checkpoint.lock() = ReclaimCheckpoint {
            sent: st.tx_bytes_sent(),
            at: a_horizon_ago(),
        };
    }

    /// Let one horizon pass for the current checkpoint, keeping the
    /// watermark it recorded.
    fn let_a_horizon_pass(st: &StreamState) {
        st.tx_reclaim_checkpoint.lock().at = a_horizon_ago();
    }

    /// Sharded-match S0b: a relayed player's lossy netcode stream
    /// wedged for good after ~64 KiB, because on a FIRE-AND-FORGET
    /// stream a lost packet is never consumed, so no grant ever covered
    /// its bytes and every loss shrank the window permanently. Past
    /// [`FIRE_AND_FORGET_RECLAIM_AFTER`] without progress they are
    /// written off and the stream sends again — and later grants, which
    /// never count the lost bytes, still reopen credit normally.
    ///
    /// Inverse: make `reclaim_lost_fire_and_forget_credit` return 0 —
    /// the send after the stall stays refused; or drop the written-off
    /// offset from `apply_authoritative_grant` — the last grant leaves
    /// the window short by the lost bytes.
    #[test]
    fn lost_fire_and_forget_credit_is_reclaimed_after_the_horizon() {
        let st = StreamState::new_full(false, 1, 100);
        // Ten 10-byte frames; the path loses every other one.
        for i in 0..10u64 {
            assert!(st.try_acquire_tx_credit(10), "frame {i} admitted");
        }
        st.apply_authoritative_grant(50);
        assert_eq!(st.tx_credit_remaining(), 50, "lost bytes outstanding");
        for _ in 0..5 {
            assert!(st.try_acquire_tx_credit(10));
        }
        assert!(!st.try_acquire_tx_credit(10), "window drained by loss");

        // No progress for the horizon: the 50 lost bytes are written off.
        stall_past_reclaim_horizon(&st);
        assert!(
            st.try_acquire_tx_credit(10),
            "sends again after the write-off"
        );
        assert_eq!(
            st.tx_written_off(),
            100,
            "everything outstanding was presumed lost"
        );
        assert_eq!(st.tx_credit_remaining(), 90);

        // The path heals: the receiver consumes that one frame and
        // grants its OWN total (it never counted the lost 100 bytes).
        st.apply_authoritative_grant(60);
        assert_eq!(st.tx_credit_remaining(), 100, "the window is whole again");
        assert_eq!(st.max_consumed_seen(), st.tx_bytes_sent());
    }

    /// The horizon is the guard: a sender that has merely filled its
    /// window — bytes still genuinely in flight — is refused, not
    /// written off.
    #[test]
    fn a_full_window_inside_the_horizon_is_backpressure_not_loss() {
        let st = StreamState::new_full(false, 1, 100);
        for _ in 0..10 {
            assert!(st.try_acquire_tx_credit(10));
        }
        assert!(!st.try_acquire_tx_credit(10));
        assert!(!st.try_acquire_tx_credit(10));
        assert_eq!(st.tx_written_off(), 0);
        assert_eq!(st.backpressure_events(), 2);
    }

    /// Both ends of a fire-and-forget stream, for the tests below. Its window
    /// is as large as a hundred packets.
    struct Lossy {
        sender: Arc<NetSession>,
        /// The bytes that arrived, and one past the highest sequence.
        consumed: u64,
        seen: u64,
    }

    impl Lossy {
        const ID: u64 = 60;
        const PACKET: u32 = 1_000;
        const WINDOW: u32 = 100 * Self::PACKET;

        fn new() -> Self {
            Self {
                sender: admission_session(Self::ID, false, Self::WINDOW).0,
                consumed: 0,
                seen: 0,
            }
        }

        fn state(&self) -> dashmap::mapref::one::Ref<'_, u64, StreamState> {
            self.sender.try_stream(Self::ID).expect("open")
        }

        /// The sequence of a packet that went out, unless the window is full.
        fn send(&self) -> Option<u64> {
            let TxAdmission::Admitted(mut ticket) =
                self.sender
                    .admit_tx(request(Self::ID, 1, Self::PACKET, false))
            else {
                return None;
            };
            let (seq, descriptor) = (ticket.seq(), tx_descriptor(&ticket));
            ticket.commit(Self::PACKET, || descriptor);
            Some(seq)
        }

        fn arrive(&mut self, seq: u64) {
            self.consumed += u64::from(Self::PACKET);
            self.seen = self.seen.max(seq + 1);
        }

        fn grant(&self) {
            let named = NamedSeq::seen(self.seen).encode();
            self.state().apply_grant(self.consumed, named);
        }

        /// How much of the window is not to be had, in packets.
        fn taken(&self) -> u32 {
            (Self::WINDOW - self.state().tx_credit_remaining()) / Self::PACKET
        }
    }

    /// A camera on a cable that loses packets came to a halt every 64 KiB of
    /// loss, for 2 to 4 s: only time told what was lost. What a grant names is
    /// written off by that grant, so that no loss ever takes from the window.
    #[test]
    fn what_was_lost_before_a_packet_that_arrived_takes_no_credit() {
        let (mut link, mut lost) = (Lossy::new(), 0);
        // Half of 40 windows is lost, 30 packets at a time.
        for n in 0..4_000 {
            let seq = link.send().expect("the window is open");
            if n % 60 < 30 {
                lost += u64::from(Lossy::PACKET);
                continue;
            }
            link.arrive(seq);
            link.grant();
            // Marks are three packets apart, or four with rounding up.
            assert!(link.taken() <= 4, "{n}: {} packets", link.taken());
        }
        let state = link.state();
        assert_eq!(state.backpressure_events(), 0);
        let left = lost - state.tx_written_off();
        assert!(left <= 4 * u64::from(Lossy::PACKET), "{left}");
    }

    /// Packets that were only overtaken are written off, and arrive after all.
    /// If they stayed written off, the window would be wider by as much for good:
    /// a stream that always has something on its way never reports all it sent.
    #[test]
    fn packets_that_were_overtaken_do_not_widen_the_window() {
        let mut link = Lossy::new();
        let mut on_its_way = VecDeque::new();
        for n in 0..1_000 {
            while let Some(seq) = link.send() {
                on_its_way.push_back(seq);
            }
            if n % 250 == 249 {
                assert!(on_its_way.len() <= 104, "{n}: {}", on_its_way.len());
            }
            // Now and then, one passes the 80 before it.
            let at = if n % 250 == 0 { 80 } else { 0 };
            let seq = on_its_way.remove(at).expect("a window is on its way");
            link.arrive(seq);
            link.grant();
        }
        for seq in on_its_way {
            link.arrive(seq);
            link.grant();
        }
        assert_eq!((link.taken(), link.state().tx_written_off()), (0, 0));
    }

    /// A receiver older than 0.51 does not say what it has seen.
    #[test]
    fn a_grant_that_names_nothing_leaves_loss_to_time() {
        let mut link = Lossy::new();
        for _ in 0..50 {
            link.send().expect("open");
        }
        let seq = link.send().expect("open");
        link.arrive(seq);
        link.state().apply_grant(link.consumed, 0);
        assert_eq!(link.taken(), 50);
        let_a_horizon_pass(&link.state());
        link.state().apply_grant(link.consumed, 0);
        let_a_horizon_pass(&link.state());
        link.state().apply_grant(link.consumed, 0);
        assert_eq!(link.taken(), 0);
    }

    /// A packet that was admitted and not sent gives its bytes back. Those that
    /// come after it are then not where they were marked.
    #[test]
    fn a_cancelled_send_is_not_written_off_as_well() {
        let mut link = Lossy::new();
        let cancelled = link
            .sender
            .admit_tx(request(Lossy::ID, 1, 40 * Lossy::PACKET, false));
        let seqs: Vec<_> = (0..20).map(|_| link.send().expect("open")).collect();
        drop(cancelled);
        link.arrive(seqs[9]);
        link.grant();
        assert_eq!(link.taken(), 19, "nothing is known of the others yet");
        for (n, seq) in seqs.into_iter().enumerate().filter(|(n, _)| *n != 9) {
            link.arrive(seq);
            link.grant();
            assert!(link.taken() <= 19, "{n}");
        }
        assert_eq!((link.taken(), link.state().tx_written_off()), (0, 0));
    }

    /// Nothing overtakes what was lost last. The wait for it follows the round
    /// trip once one is known.
    #[test]
    fn a_silent_path_is_waited_for_by_its_round_trip() {
        let mut link = Lossy::new();
        assert_eq!(link.state().reclaim_after(), FIRE_AND_FORGET_RECLAIM_AFTER);
        let seq = link.send().expect("open");
        link.arrive(seq);
        link.grant();
        assert_eq!(link.state().reclaim_after(), LEAST_RECLAIM_AFTER);
        let set = |change: fn(&mut SentMarks)| change(&mut link.state().tx_marks.lock());
        set(|marks| marks.round_trip = Some(Duration::from_millis(100)));
        assert_eq!(link.state().reclaim_after(), Duration::from_millis(400));
        set(|marks| marks.silent = 2);
        assert_eq!(link.state().reclaim_after(), Duration::from_millis(1_600));
        set(|marks| marks.silent = 100);
        assert_eq!(link.state().reclaim_after(), FIRE_AND_FORGET_RECLAIM_AFTER);

        // The link is cut: each window is lost. The next one is sent soon, and
        // the one after that later, as a peer may only be busy.
        set(|marks| (marks.round_trip, marks.silent) = (Some(Duration::from_millis(1)), 0));
        let cut = Instant::now();
        let mut windows = 0;
        while cut.elapsed() < Duration::from_millis(600) {
            while link.send().is_some() {
                windows += 1;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        let windows = windows / 100;
        assert!((2..=6).contains(&windows), "{windows} windows into nothing");
    }

    /// On an overloaded path, giving back what was lost would only keep the
    /// queue full, and everything else on that path waits in it.
    #[test]
    fn loss_with_a_queue_on_the_path_narrows_the_window() {
        let mut link = Lossy::new();
        // Twelve packets are lost and the next arrives. It has a mark, as the
        // first and then each fourth has.
        let lose = |link: &mut Lossy, wait: Duration| {
            for _ in 0..12 {
                link.send().expect("open");
            }
            let seq = link.send().expect("open");
            std::thread::sleep(wait);
            link.arrive(seq);
            link.grant();
        };
        let slow = 2 * LOSSY_QUEUE;
        lose(&mut link, Duration::ZERO);
        assert_eq!(link.taken(), 0, "a bad cable");
        lose(&mut link, slow);
        assert_eq!(link.taken(), 0, "it may only have stopped for a moment");
        lose(&mut link, Duration::ZERO);
        lose(&mut link, slow);
        assert_eq!(link.taken(), 0, "and once more");
        lose(&mut link, slow);
        assert_eq!(link.taken(), 12, "a queue");
        assert_eq!(link.state().reclaim_after(), FIRE_AND_FORGET_RECLAIM_AFTER);
        lose(&mut link, Duration::ZERO);
        assert_eq!(link.taken(), 24, "it may be back at once");

        let long_ago = SystemClock::now() - QUEUE_HOLDS;
        link.state().tx_marks.lock().queued_at = Some(long_ago);
        lose(&mut link, Duration::ZERO);
        assert_eq!(link.taken(), 0, "it is gone");
    }

    /// The time between two pictures of a camera is no round trip, though a
    /// grant for the second is the first to go past what the first one sent.
    #[test]
    fn a_pause_between_sends_is_no_queue() {
        let mut link = Lossy::new();
        for _ in 0..4 {
            // The last ones are lost, or the grant for them is. The next one that
            // arrives has no mark of its own, as only each fourth has.
            let seqs: Vec<_> = (0..17).map(|_| link.send().expect("open")).collect();
            link.arrive(seqs[0]);
            link.grant();
            std::thread::sleep(2 * LOSSY_QUEUE);
        }
        assert!(link.state().tx_marks.lock().queued_at.is_none());
        assert!(link.taken() <= 20, "{}", link.taken());
    }

    /// Only fire-and-forget bytes are ever presumed lost: a reliable
    /// stream's are retransmitted until delivered, so its credit waits
    /// for the grant however long it takes.
    #[test]
    fn a_reliable_stream_is_never_written_off() {
        let st = StreamState::new_full(true, 1, 100);
        assert!(st.promote_tx_at(0));
        for _ in 0..10 {
            assert!(st.try_acquire_tx_credit(10));
        }
        stall_past_reclaim_horizon(&st);
        assert!(!st.try_acquire_tx_credit(10));
        assert_eq!(st.tx_written_off(), 0);

        // A fire-and-forget stream promoted to reliable is the same.
        let promoted = StreamState::new_full(false, 1, 100);
        assert!(promoted.ensure_reliable());
        for _ in 0..10 {
            assert!(promoted.try_acquire_tx_credit(10));
        }
        assert!(promoted.promote_tx_at(0));
        stall_past_reclaim_horizon(&promoted);
        assert!(!promoted.try_acquire_tx_credit(10));
        assert_eq!(promoted.tx_written_off(), 0);
    }

    /// A written-off byte that arrives late after all makes the
    /// receiver's total overshoot; credit still never exceeds the
    /// window, and the ledger never claims more consumed than sent.
    #[test]
    fn a_late_arrival_after_a_write_off_never_opens_credit_past_the_window() {
        let st = StreamState::new_full(false, 1, 100);
        for _ in 0..10 {
            assert!(st.try_acquire_tx_credit(10));
        }
        stall_past_reclaim_horizon(&st);
        assert!(st.try_acquire_tx_credit(10));
        assert_eq!(st.tx_written_off(), 100);
        // Every "lost" byte arrives after all, plus the new frame.
        st.apply_authoritative_grant(110);
        assert!(st.tx_credit_remaining() <= 100);
        assert!(st.max_consumed_seen() <= st.tx_bytes_sent());
        assert_eq!(st.tx_written_off(), 0, "the late bytes were not lost");
    }

    /// Review WIRE-1: steady loss on a stream whose grants keep
    /// flowing is written off while it flows. Before, every grant
    /// restamped the progress clock, so the write-off only fired after a
    /// full stall: the lossy stream drained its whole window, froze for
    /// a horizon, recovered, and repeated.
    ///
    /// A low-rate stream (20 B per horizon on a 100 B window) loses one
    /// 10 B frame every other horizon — 150 B over the run, more than
    /// the window. The window never drains: credit after every grant
    /// stays above the loss of the last few horizons.
    ///
    /// Inverse: drop the reclaim call from `apply_authoritative_grant`
    /// — the lost bytes stay outstanding until the window is short, and
    /// the credit floor assertion fails.
    #[test]
    fn steady_loss_is_written_off_while_grants_flow() {
        let st = StreamState::new_full(false, 1, 100);
        let mut received = 0u64;
        let mut lost = 0u64;
        for round in 0..30u64 {
            assert!(st.try_acquire_tx_credit(10), "round {round} frame 1");
            assert!(st.try_acquire_tx_credit(10), "round {round} frame 2");
            if round % 2 == 1 {
                received += 10;
                lost += 10;
            } else {
                received += 20;
            }
            st.apply_authoritative_grant(received);
            assert!(
                st.tx_credit_remaining() >= 60,
                "round {round}: credit {} drained by loss (written off {})",
                st.tx_credit_remaining(),
                st.tx_written_off(),
            );
            let_a_horizon_pass(&st);
        }
        assert_eq!(st.backpressure_events(), 0, "never refused");
        assert!(st.tx_written_off() <= lost, "never more than was lost");
        assert!(
            st.tx_written_off() + 30 >= lost,
            "all but the last horizons' loss written off: {} of {lost}",
            st.tx_written_off()
        );
        assert!(st.max_consumed_seen() <= st.tx_bytes_sent());
    }

    /// Bytes sent after the checkpoint are not written off by it, even
    /// once it matures: they have not had the horizon to arrive.
    #[test]
    fn bytes_sent_after_the_checkpoint_are_not_written_off() {
        let st = StreamState::new_full(false, 1, 100);
        for _ in 0..4 {
            assert!(st.try_acquire_tx_credit(10));
        }
        // Checkpoint over the first 40 B, then 60 B more in flight.
        stall_past_reclaim_horizon(&st);
        for _ in 0..6 {
            assert!(st.try_acquire_tx_credit(10));
        }
        // The receiver has the first 30 B so far: 10 B of the
        // checkpointed 40 are lost; the later 60 are still in flight.
        st.apply_authoritative_grant(30);
        assert_eq!(st.tx_written_off(), 10);
        assert_eq!(st.max_consumed_seen(), 40);
        assert_eq!(st.tx_credit_remaining(), 40);
    }

    /// Review WIRE-2: a write-off that turns out wrong — the bytes did
    /// arrive, but the grants covering them were lost on the reverse
    /// path for a horizon — is handed back by the first grant that
    /// overshoots the sent watermark, so wrong write-offs never add up.
    /// Before, `tx_written_off` only grew: every later grant was
    /// overstated by it, and each such episode added to it.
    ///
    /// Inverse: drop the overshoot give-back from
    /// `apply_authoritative_grant` — `tx_written_off` ends at 200, not
    /// 0.
    #[test]
    fn a_grant_overshooting_the_sent_watermark_gives_the_write_off_back() {
        let st = StreamState::new_full(false, 1, 100);
        let mut received = 0u64;
        for episode in 0..2 {
            // A window's worth arrives; every grant for it is lost.
            for _ in 0..10 {
                assert!(st.try_acquire_tx_credit(10));
            }
            received += 100;
            stall_past_reclaim_horizon(&st);
            assert!(st.try_acquire_tx_credit(10), "episode {episode}");
            received += 10;
            assert_eq!(st.tx_written_off(), 100, "episode {episode}: written off");
            // The reverse path heals: the grant reports everything.
            st.apply_authoritative_grant(received);
            assert_eq!(
                st.tx_written_off(),
                0,
                "episode {episode}: the overshoot was given back"
            );
            assert_eq!(st.max_consumed_seen(), st.tx_bytes_sent());
            assert_eq!(st.tx_credit_remaining(), 100);
        }
        // An honest later grant is not overstated.
        assert!(st.try_acquire_tx_credit(10));
        st.apply_authoritative_grant(received + 10);
        assert_eq!(st.tx_credit_remaining(), 100);
        assert_eq!(st.tx_written_off(), 0);
    }

    /// Review WIRE-3: a write-off is single-winner. While one caller
    /// holds the checkpoint, another writes nothing off; and when
    /// several race a matured checkpoint, the lost bytes are counted
    /// once in total.
    ///
    /// Inverse: read the checkpoint, drop the lock, then write off —
    /// concurrent callers each count the same outstanding bytes.
    #[test]
    fn a_write_off_is_counted_once_across_concurrent_callers() {
        // Deterministic half: a held checkpoint is someone else's win.
        let st = StreamState::new_full(false, 1, 100);
        for _ in 0..10 {
            assert!(st.try_acquire_tx_credit(10));
        }
        stall_past_reclaim_horizon(&st);
        {
            let _held = st.tx_reclaim_checkpoint.lock();
            assert_eq!(
                st.reclaim_lost_fire_and_forget_credit(SystemClock::now()),
                0
            );
        }
        let now = SystemClock::now();
        assert_eq!(st.reclaim_lost_fire_and_forget_credit(now), 100);
        assert_eq!(st.reclaim_lost_fire_and_forget_credit(now), 0, "duplicate");
        assert_eq!(st.tx_written_off(), 100);

        // Racing half.
        for _ in 0..200 {
            let st = Arc::new(StreamState::new_full(false, 1, 100));
            for _ in 0..10 {
                assert!(st.try_acquire_tx_credit(10));
            }
            st.apply_authoritative_grant(40);
            stall_past_reclaim_horizon(&st);
            let barrier = Arc::new(std::sync::Barrier::new(8));
            let now = SystemClock::now();
            let handles: Vec<_> = (0..8)
                .map(|_| {
                    let st = st.clone();
                    let barrier = barrier.clone();
                    std::thread::spawn(move || {
                        barrier.wait();
                        st.reclaim_lost_fire_and_forget_credit(now)
                    })
                })
                .collect();
            let total: u64 = handles.into_iter().map(|h| h.join().unwrap()).sum();
            assert_eq!(total, 60, "the 60 lost bytes are written off once");
            assert_eq!(st.tx_written_off(), 60);
            assert_eq!(st.tx_credit_remaining(), 100);
        }
    }

    /// One write-off per horizon: it rolls the checkpoint, so a
    /// path that stays dead costs one window per horizon, not a spin.
    #[test]
    fn a_dead_path_is_written_off_once_per_horizon() {
        let st = StreamState::new_full(false, 1, 100);
        for _ in 0..10 {
            assert!(st.try_acquire_tx_credit(10));
        }
        stall_past_reclaim_horizon(&st);
        for _ in 0..10 {
            assert!(st.try_acquire_tx_credit(10));
        }
        assert!(
            !st.try_acquire_tx_credit(10),
            "the new window is not written off at once"
        );
        assert_eq!(st.tx_written_off(), 100);
    }

    #[test]
    fn test_stream_state_tx_credit_trips_backpressure() {
        // 100-byte window: two 40-byte acquires fit; third fails.
        let state = StreamState::new_full(false, 1, 100);
        assert!(state.try_acquire_tx_credit(40), "first acquire fits");
        assert!(state.try_acquire_tx_credit(40), "second acquire fits");
        assert!(
            !state.try_acquire_tx_credit(40),
            "third acquire must be refused — only 20 bytes remain"
        );
        assert_eq!(state.backpressure_events(), 1);
        assert_eq!(state.tx_credit_remaining(), 20);
    }

    #[test]
    fn test_stream_state_refund_restores_credit() {
        let state = StreamState::new_full(false, 1, 100);
        assert!(state.try_acquire_tx_credit(80));
        assert!(
            !state.try_acquire_tx_credit(40),
            "window saturated after 80-byte acquire"
        );

        // Refund simulates a cancelled send — credit flows back.
        state.refund_tx_credit(80);
        assert_eq!(state.tx_credit_remaining(), 100);
        assert!(state.try_acquire_tx_credit(100));
    }

    #[test]
    fn test_stream_state_tx_window_zero_is_unbounded() {
        let state = StreamState::new_full(false, 1, 0);
        // `tx_window == 0` short-circuits — no admission check at all.
        for _ in 0..10_000 {
            assert!(state.try_acquire_tx_credit(1));
        }
        assert_eq!(state.backpressure_events(), 0);
    }

    #[test]
    fn test_stream_state_refund_saturates_at_u32_max() {
        // Refund uses saturating u32 addition with no clamp at
        // `tx_window`: a refunded uncommitted guard must return
        // bytes to `tx_credit_remaining` without stranding any
        // credit, and a pathological caller must not wrap the
        // counter.
        let state = StreamState::new_full(false, 1, 100);
        // Manually push tx_credit_remaining near the top so we can
        // exercise the saturating edge.
        state
            .tx_credit_remaining
            .store(u32::MAX - 50, Ordering::Release);
        state.refund_tx_credit(1000);
        assert_eq!(state.tx_credit_remaining(), u32::MAX);
    }

    #[test]
    fn test_authoritative_grant_recomputes_from_absolute_consumed() {
        // Commit 60 bytes, then apply an authoritative grant
        // reporting `total_consumed = 60`. Outstanding = 0, so the
        // sender's remaining credit returns to the full 100-byte
        // window — even though the grant didn't "add" anything.
        let state = StreamState::new_full(false, 1, 100);
        assert!(state.try_acquire_tx_credit(60));
        assert_eq!(state.tx_credit_remaining(), 40);
        assert_eq!(state.tx_bytes_sent(), 60);

        state.apply_authoritative_grant(60);
        assert_eq!(state.tx_credit_remaining(), 100);
        assert_eq!(state.max_consumed_seen(), 60);
        assert_eq!(state.credit_grants_received(), 1);
    }

    #[test]
    fn test_authoritative_grant_self_heals_lost_grants() {
        // Simulate a lost grant: sender commits 30 bytes, grant A
        // (total_consumed = 30) is "lost" — never applied. Sender
        // commits another 40 bytes (total = 70 on sender's side).
        // Grant B arrives with total_consumed = 70; sender
        // reconciles directly to remaining = 100 - (70 - 70) = 100,
        // fully recovering the credit that Grant A would have
        // refunded. This is the self-healing property.
        let state = StreamState::new_full(false, 1, 100);
        assert!(state.try_acquire_tx_credit(30));
        assert!(state.try_acquire_tx_credit(40));
        assert_eq!(state.tx_credit_remaining(), 30);
        assert_eq!(state.tx_bytes_sent(), 70);

        state.apply_authoritative_grant(70); // Grant B — Grant A was dropped
        assert_eq!(state.tx_credit_remaining(), 100);
    }

    #[test]
    fn test_authoritative_grant_monotonic_ignores_stale() {
        // Out-of-order grants: apply 60, then a stale grant of 40.
        // The stale one must be ignored — `max_consumed_seen` stays
        // at 60 and `tx_credit_remaining` is unchanged.
        let state = StreamState::new_full(false, 1, 100);
        assert!(state.try_acquire_tx_credit(80));
        state.apply_authoritative_grant(60);
        let remaining = state.tx_credit_remaining();

        state.apply_authoritative_grant(40); // stale
        assert_eq!(state.max_consumed_seen(), 60);
        assert_eq!(state.tx_credit_remaining(), remaining);
    }

    #[test]
    fn test_authoritative_grant_clamps_to_window_on_malformed_total_consumed() {
        // Regression: a malformed or buggy grant whose
        // `total_consumed` claims more bytes than the sender has
        // actually committed would otherwise mint credit above
        // `tx_window` — the sender could then exceed its configured
        // ceiling on subsequent admits.
        //
        // BUG_REPORT.md #12 (additional fix): we now clamp
        // `total_consumed.min(tx_bytes_sent)` *before* the CAS so
        // the malformed advancement isn't sticky either. Previously
        // a single malformed grant of `u64::MAX` advanced
        // `max_consumed_seen` to MAX, and every subsequent honest
        // grant tripped the `total_consumed <= prev` early-return
        // — the stream stalled forever. With the clamp, a
        // malformed `total_consumed` is bounded by the actual
        // sender-side watermark, so honest grants below the
        // (genuinely sent) watermark remain admittable.
        let state = StreamState::new_full(false, 1, 100);
        assert!(state.try_acquire_tx_credit(40));
        assert_eq!(state.tx_credit_remaining(), 60);
        assert_eq!(state.tx_bytes_sent(), 40);

        // Malformed grant: reports 500 consumed against only 40 sent.
        state.apply_authoritative_grant(500);

        assert_eq!(
            state.tx_credit_remaining(),
            100,
            "malformed grant must not push credit above tx_window",
        );
        // Per the #12 clamp, max_consumed_seen advances to the
        // sender-side watermark (40), NOT to the malformed value.
        assert_eq!(
            state.max_consumed_seen(),
            40,
            "max_consumed_seen must be clamped to tx_bytes_sent (#12)",
        );
        // A subsequent honest grant of 50 — but only after another
        // 50 bytes are actually sent (so tx_bytes_sent rises to 90).
        // The clamp keeps the watermark accurate.
        assert!(state.try_acquire_tx_credit(50));
        state.apply_authoritative_grant(70);
        assert_eq!(state.max_consumed_seen(), 70);
    }

    /// Regression: BUG_REPORT.md #12 — a single malformed grant
    /// claiming `total_consumed = u64::MAX` used to permanently
    /// lock out future grants. The clamp prevents the stuck-state.
    #[test]
    fn test_authoritative_grant_u64_max_does_not_lock_out_future_grants() {
        let state = StreamState::new_full(false, 1, 100);
        assert!(state.try_acquire_tx_credit(40));

        // Hostile grant: claims the receiver consumed every
        // representable byte. Pre-fix this would set
        // max_consumed_seen to u64::MAX and every subsequent
        // grant would early-return.
        state.apply_authoritative_grant(u64::MAX);
        assert_eq!(
            state.max_consumed_seen(),
            40,
            "max_consumed_seen must be clamped to tx_bytes_sent, \
             not advanced to u64::MAX"
        );

        // Send more, then the receiver issues an honest grant.
        // Pre-fix: rejected as stale because 80 < u64::MAX.
        // Post-fix: accepted because max_consumed_seen is at 40.
        assert!(state.try_acquire_tx_credit(40));
        state.apply_authoritative_grant(80);
        assert_eq!(
            state.max_consumed_seen(),
            80,
            "honest grants must not be locked out by a prior malformed \
             u64::MAX grant (#12)"
        );
    }

    #[test]
    fn test_authoritative_grant_does_not_clobber_concurrent_acquire() {
        // Regression: the earlier `.store()`-based reconciliation
        // computed `remaining = window - (sent - consumed)` from a
        // racy snapshot of `tx_bytes_sent` and then *overwrote*
        // `tx_credit_remaining`. A concurrent `try_acquire_tx_credit`
        // that had already CAS'd its debit but not yet bumped
        // `tx_bytes_sent` would have its debit silently undone — the
        // sender could then exceed its window.
        //
        // Hand-drive the interleaving by performing the first half of
        // an acquire (the CAS on `tx_credit_remaining`) before
        // applying the grant, and the second half (the bump of
        // `tx_bytes_sent`) after. If the invariant
        // `remaining + (sent - max_consumed) == window` still holds
        // at the end, the grant respected the in-flight acquire.
        let state = StreamState::new_full(false, 1, 100);
        // Commit 60 bytes up front so `tx_bytes_sent` is non-zero.
        assert!(state.try_acquire_tx_credit(60));
        assert_eq!(state.tx_credit_remaining(), 40);
        assert_eq!(state.tx_bytes_sent(), 60);

        // Step 1 of a would-be `try_acquire_tx_credit(30)`: CAS the
        // credit debit. Defer the `tx_bytes_sent` bump to simulate a
        // thread that has stalled between the two atomic ops.
        state
            .tx_credit_remaining
            .compare_exchange(40, 10, Ordering::AcqRel, Ordering::Acquire)
            .expect("no contention in test harness");

        // Grant arrives while the acquire is mid-flight: sees
        // `tx_bytes_sent = 60` (pre-bump), advances `max_consumed` to 60.
        state.apply_authoritative_grant(60);

        // Step 2: finish the acquire by bumping `tx_bytes_sent`.
        state.tx_bytes_sent.fetch_add(30, Ordering::Relaxed);

        let remaining = state.tx_credit_remaining() as u64;
        let sent = state.tx_bytes_sent();
        let consumed = state.max_consumed_seen();
        assert_eq!(
            remaining + (sent - consumed),
            100,
            "invariant violated: remaining={} sent={} consumed={} (grant clobbered the in-flight acquire)",
            remaining,
            sent,
            consumed,
        );
    }

    #[test]
    fn test_authoritative_grant_invariant_under_thread_contention() {
        // Stress: many interleaved acquires and grants must preserve
        // the end-state invariant `remaining + (sent - consumed) == window`.
        // Each acquire takes 1 byte and each grant advances consumed
        // by 1; running both loops to completion on separate threads
        // exercises the ordering between the acquire's two-step
        // (CAS remaining, then bump sent) and the grant's credit
        // update.
        //
        // The granter mirrors honest receiver accounting by waiting
        // until the sender has actually committed `target` bytes
        // before reporting `total_consumed = target`. Without this
        // ordering the test would synthesize malformed grants that
        // report consumption ahead of sent bytes — the window clamp
        // would then strand the over-grant and fail the equality
        // check even though both operations are behaving correctly.
        use std::sync::atomic::AtomicBool;
        use std::sync::Arc;
        use std::thread;

        const WINDOW: u32 = 64;
        const ITERATIONS: u64 = 2_000;

        for _trial in 0..8 {
            let state = Arc::new(StreamState::new_full(false, 1, WINDOW));
            let go = Arc::new(AtomicBool::new(false));

            let state_a = state.clone();
            let go_a = go.clone();
            let acquirer = thread::spawn(move || {
                while !go_a.load(Ordering::Acquire) {
                    std::hint::spin_loop();
                }
                for _ in 0..ITERATIONS {
                    while !state_a.try_acquire_tx_credit(1) {
                        std::hint::spin_loop();
                    }
                }
            });

            let state_g = state.clone();
            let go_g = go.clone();
            let granter = thread::spawn(move || {
                while !go_g.load(Ordering::Acquire) {
                    std::hint::spin_loop();
                }
                for target in 1..=ITERATIONS {
                    while state_g.tx_bytes_sent() < target {
                        std::hint::spin_loop();
                    }
                    state_g.apply_authoritative_grant(target);
                }
            });

            go.store(true, Ordering::Release);
            acquirer.join().unwrap();
            granter.join().unwrap();

            let remaining = state.tx_credit_remaining() as u64;
            let sent = state.tx_bytes_sent();
            let consumed = state.max_consumed_seen();
            assert_eq!(sent, ITERATIONS);
            assert_eq!(consumed, ITERATIONS);
            assert_eq!(
                remaining + (sent - consumed),
                WINDOW as u64,
                "invariant violated after contention: remaining={} sent={} consumed={}",
                remaining,
                sent,
                consumed,
            );
        }
    }

    #[test]
    fn test_rx_credit_emits_authoritative_total_consumed() {
        // Every `on_bytes_consumed` returns the receiver's running
        // cumulative consumed count, which the caller ships as the
        // `total_consumed` field of an authoritative grant. The
        // function bumps both `consumed` and `granted` by `bytes`
        // — receive-time accounting, see `RxCreditState` rustdoc
        // and BUG_AUDIT_2026_04_30_CORE.md.
        let state = StreamState::new_full(false, 1, 100);
        assert_eq!(state.on_bytes_consumed(60), Some(60));
        assert_eq!(state.on_bytes_consumed(14), Some(74));
        assert_eq!(state.on_bytes_consumed(1), Some(75));
    }

    /// Regression: the v2 receive-time-accounting design
    /// keeps `outstanding = granted - consumed`
    /// pinned at the initial window size. The credit window is
    /// for kernel-buffer protection — application-side throttling
    /// is provided by per-shard queue-depth limits, not this
    /// counter. This test pins the invariant.
    #[test]
    fn rx_credit_outstanding_stays_at_window_under_receive_time_accounting() {
        let state = StreamState::new_full(false, 1, 100);
        let rx = state.rx_credit();
        // Initial: granted=100, consumed=0, outstanding=100.
        assert_eq!(rx.outstanding(), 100);

        state.on_bytes_consumed(30);
        // Receive-time grant: granted=130, consumed=30. outstanding=100.
        assert_eq!(rx.outstanding(), 100);

        state.on_bytes_consumed(70);
        // granted=200, consumed=100. outstanding=100.
        assert_eq!(rx.outstanding(), 100);

        // The pre-fix audit framing claimed this was a bug; closer
        // inspection showed it's the documented v2 design. See
        // `RxCreditState` rustdoc + `mesh.rs:3110-3135`.
    }

    /// Regression (#19): a TX sequence consumed for a packet that never
    /// reached the wire (scheduler/socket backpressure after the seq was
    /// allocated) must be reclaimable so the receiver sees no permanent
    /// gap. `try_rollback_tx_seq` rolls the counter back exactly when the
    /// seq was the most-recently-issued one.
    #[test]
    fn try_rollback_tx_seq_reclaims_last_issued_seq() {
        let state = StreamState::new_full(true, 1, 100);

        // Consume two sequences (0 then 1).
        let s0 = state.next_tx_seq();
        let s1 = state.next_tx_seq();
        assert_eq!(s0, 0);
        assert_eq!(s1, 1);

        // The packet for s1 hit backpressure and never went out. Roll it
        // back: the CAS `2 -> 1` wins because s1 was the last seq issued.
        assert!(
            state.try_rollback_tx_seq(s1),
            "rolling back the most-recent seq must succeed"
        );

        // No gap: the next allocation re-uses the reclaimed value.
        assert_eq!(
            state.next_tx_seq(),
            s1,
            "after rollback the counter must re-issue the reclaimed seq, leaving no hole"
        );
    }

    /// Regression (#19): if a *concurrent* sender on the same stream
    /// already consumed the next sequence, the rollback must NOT corrupt
    /// the counter — a blind decrement would re-issue the concurrent
    /// sender's seq as a duplicate. The CAS-guarded rollback fails
    /// cleanly and leaves the counter untouched.
    #[test]
    fn try_rollback_tx_seq_refuses_when_a_newer_seq_was_issued() {
        let state = StreamState::new_full(true, 1, 100);

        let stale = state.next_tx_seq(); // 0 — this packet hit backpressure
        let newer = state.next_tx_seq(); // 1 — a concurrent send already took it
        assert_eq!(stale, 0);
        assert_eq!(newer, 1);

        // Rolling back the stale seq must fail: the counter is at 2, not
        // `stale + 1`, so the CAS cannot win.
        assert!(
            !state.try_rollback_tx_seq(stale),
            "rollback must refuse once a newer seq has been issued"
        );

        // Counter is intact — the next allocation is still 2, so the
        // concurrent sender's seq 1 is never re-issued as a duplicate.
        assert_eq!(state.next_tx_seq(), 2);
    }

    /// The session-level wrapper is epoch-guarded: a rollback aimed at a
    /// different epoch (post close+reopen) is a no-op and never touches
    /// the live stream state, mirroring the credit-refund discipline in
    /// `TxSlotGuard::drop`.
    #[test]
    fn session_try_rollback_tx_seq_is_epoch_guarded() {
        let keys = test_keys();
        let addr: PeerAddr = PeerAddr::Udp("127.0.0.1:9000".parse().unwrap());
        let session = Arc::new(NetSession::new(keys, addr, 4, false));

        let stream_id = 0x55;
        // Consume a seq, then release the DashMap `RefMut` before the
        // session-level rollback re-locks the same map.
        let (epoch, seq) = {
            let state = session.get_or_create_stream(stream_id);
            (state.epoch(), state.next_tx_seq())
        };

        // Wrong epoch: no-op, returns false, counter untouched.
        assert!(!session.try_rollback_tx_seq(stream_id, epoch.wrapping_add(1), seq));
        assert_eq!(session.try_stream(stream_id).unwrap().current_tx_seq(), 1);

        // Correct epoch: reclaims the seq.
        assert!(session.try_rollback_tx_seq(stream_id, epoch, seq));
        assert_eq!(session.try_stream(stream_id).unwrap().current_tx_seq(), 0);
    }

    /// Regression: `outstanding()` must never observe a transient
    /// `consumed > granted` inversion under contention.
    ///
    /// Pre-fix `on_bytes_consumed` bumped `consumed` before
    /// `granted`, while `outstanding()` loaded `granted` then
    /// `consumed`. A reader catching the in-flight window saw
    /// `granted` from before a writer's bump but `consumed` from
    /// after — `consumed > granted`, masked by `saturating_sub` to
    /// zero. With the writer-side priming `granted = window_bytes`,
    /// the post-fix invariant is `outstanding() >= window_bytes` at
    /// every instant: the publication order (granted first, then
    /// consumed) plus the matching reader order (consumed first,
    /// then granted) guarantees any observed `consumed` increment is
    /// paired with its `granted` increment by the time the reader
    /// loads `granted`.
    ///
    /// Setup: `window_bytes = K`, every writer call mints `K`
    /// matched bytes. Pre-fix the reader sees outstanding=0 mid-flight;
    /// post-fix the reader always sees outstanding >= K.
    #[test]
    fn rx_credit_outstanding_never_inverts_under_contention() {
        use std::sync::atomic::{AtomicBool, AtomicU64};
        use std::sync::Arc;
        use std::thread;

        const WINDOW: u32 = 64;
        const WRITERS: usize = 6;
        const ITERATIONS: usize = 50_000;
        const READS: u64 = 1_000;

        let state = Arc::new(StreamState::new_full(false, 1, WINDOW));
        let stop = Arc::new(AtomicBool::new(false));
        let min_seen = Arc::new(AtomicU64::new(u64::MAX));
        let reader_loops = Arc::new(AtomicU64::new(0));

        // Reader: spin on `outstanding()` and record the minimum
        // value observed. Stops as soon as the writers signal done.
        let reader = {
            let state = Arc::clone(&state);
            let stop = Arc::clone(&stop);
            let min_seen = Arc::clone(&min_seen);
            let reader_loops = Arc::clone(&reader_loops);
            thread::spawn(move || {
                while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                    let v = state.rx_credit().outstanding();
                    let mut current = min_seen.load(std::sync::atomic::Ordering::Relaxed);
                    while v < current {
                        match min_seen.compare_exchange_weak(
                            current,
                            v,
                            std::sync::atomic::Ordering::Relaxed,
                            std::sync::atomic::Ordering::Relaxed,
                        ) {
                            Ok(_) => break,
                            Err(seen) => current = seen,
                        }
                    }
                    reader_loops.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
            })
        };

        // Writers: pound `on_bytes_consumed(WINDOW)` so each call
        // moves both counters by exactly the priming window. With
        // K == WINDOW, any inversion of the publication order
        // surfaces as `consumed > granted` and saturates to zero.
        let writers: Vec<_> = (0..WRITERS)
            .map(|_| {
                let state = Arc::clone(&state);
                let reader_loops = Arc::clone(&reader_loops);
                thread::spawn(move || {
                    // And on until the reader has had its turn, which can take
                    // a while on a busy machine.
                    let mut i = 0;
                    while i < ITERATIONS
                        || reader_loops.load(std::sync::atomic::Ordering::Relaxed) <= READS
                    {
                        let _ = state.on_bytes_consumed(WINDOW as u64);
                        i += 1;
                    }
                })
            })
            .collect();

        for w in writers {
            w.join().unwrap();
        }
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        reader.join().unwrap();

        // The strong invariant: outstanding never drops below the
        // priming window. Pre-fix this falls to 0 under contention.
        let observed_min = min_seen.load(std::sync::atomic::Ordering::Relaxed);
        assert!(
            observed_min >= WINDOW as u64,
            "outstanding() inverted under contention: min observed = {} (must be >= {})",
            observed_min,
            WINDOW,
        );
    }

    #[test]
    fn test_rx_credit_window_zero_disables_grants() {
        let state = StreamState::new_full(false, 1, 0);
        // No backpressure → no grants.
        assert_eq!(state.on_bytes_consumed(1_000_000), None);
    }

    #[test]
    fn test_regression_reliable_duplicate_must_not_mint_grant() {
        // Regression: the mesh dispatcher (`process_local_packet`)
        // must gate `on_bytes_consumed` on the reliability layer's
        // `on_receive` return. Otherwise retransmissions / replays
        // of already-acked sequences on Reliable streams refund
        // sender credit through the grant path, inflating
        // `tx_credit_remaining` on the sender and distorting the
        // `backpressure_events` picture.
        //
        // This test exercises the primitives the dispatcher
        // composes. The dispatcher's gate itself is verified
        // implicitly by the three-node integration suite; this
        // primitive-level check is the tight loop that fails
        // fastest if the invariant regresses.
        let state = StreamState::new_full(true, 1, 100); // reliable

        // First packet at seq=0: accepted → credit the bytes.
        assert!(
            state.with_reliability(|r| r.on_receive(0)),
            "new seq must be accepted"
        );
        assert_eq!(state.on_bytes_consumed(40), Some(40));

        // Replay of seq=0: rejected. The dispatcher MUST NOT call
        // `on_bytes_consumed` in this branch. We document that
        // invariant by NOT calling it here — if the dispatcher
        // ever un-gates, the matching integration test would
        // observe inflated grants / distorted credit accounting.
        assert!(
            !state.with_reliability(|r| r.on_receive(0)),
            "duplicate seq must be rejected by the reliability layer"
        );

        // Sanity: the rx-credit state reflects only the one
        // accepted packet — `granted = window_bytes + 40`,
        // `consumed = 40`.
        let rx = state.rx_credit();
        assert_eq!(rx.consumed(), 40);
        assert_eq!(rx.granted(), 100 + 40);
    }

    fn session_with_stream(stream_id: u64, tx_window: u32) -> Arc<NetSession> {
        let session = Arc::new(NetSession::new(
            test_keys(),
            PeerAddr::Udp("127.0.0.1:9999".parse().unwrap()),
            4,
            false,
        ));
        session.open_stream_full(stream_id, false, 1, tx_window);
        session
    }

    #[test]
    fn test_regression_tx_credit_guard_refunds_on_drop() {
        // Regression: without the RAII guard, `send_on_stream`'s
        // acquire-await-commit shape leaks credit if the send future
        // is dropped mid-`.await` (tokio::select! racing a shutdown,
        // caller abort, panic). Over many cancellations the window
        // would drift toward permanent exhaustion.
        //
        // Fix: `try_acquire_tx_credit_guard` returns a `TxSlotGuard`
        // that refunds the acquired bytes in its Drop impl — unless
        // the caller calls `commit()` first to signal a successful
        // wire send.
        let stream_id = 0x7u64;
        let session = session_with_stream(stream_id, 100);

        let guard = match session.try_acquire_tx_credit_guard(stream_id, 100) {
            TxAdmit::Acquired { guard, .. } => guard,
            other => panic!("expected Acquired, got {:?}", other),
        };
        assert_eq!(
            session.try_stream(stream_id).unwrap().tx_credit_remaining(),
            0,
            "guard's acquire drained the window"
        );
        assert!(matches!(
            session.try_acquire_tx_credit_guard(stream_id, 1),
            TxAdmit::WindowFull
        ));

        // Drop without commit → bytes flow back.
        drop(guard);
        assert_eq!(
            session.try_stream(stream_id).unwrap().tx_credit_remaining(),
            100,
            "dropping an uncommitted guard refunds the credit"
        );
        assert!(matches!(
            session.try_acquire_tx_credit_guard(stream_id, 50),
            TxAdmit::Acquired { .. }
        ));
    }

    #[test]
    fn test_tx_credit_guard_commit_suppresses_refund() {
        // commit() marks the bytes as "gone on the wire" — Drop must
        // NOT refund them. The receiver is responsible for replenishing
        // via a StreamWindow grant.
        let stream_id = 0x17u64;
        let session = session_with_stream(stream_id, 100);

        let guard = match session.try_acquire_tx_credit_guard(stream_id, 40) {
            TxAdmit::Acquired { guard, .. } => guard,
            other => panic!("expected Acquired, got {:?}", other),
        };
        guard.commit();
        assert_eq!(
            session.try_stream(stream_id).unwrap().tx_credit_remaining(),
            60,
            "committed bytes stay consumed"
        );
    }

    #[test]
    fn test_tx_credit_guard_stream_closed_variant() {
        let session = session_with_stream(0x9, 100);
        session.close_stream(0x9);
        assert!(matches!(
            session.try_acquire_tx_credit_guard(0x9, 10),
            TxAdmit::StreamClosed
        ));
    }

    #[test]
    fn test_tx_credit_guard_close_between_acquire_and_drop_no_panic() {
        // Scenario: caller acquires, another task closes, caller
        // drops. The Drop impl's `try_stream` lookup returns None →
        // no-op. Must not panic / resurrect state.
        let stream_id = 0xAu64;
        let session = session_with_stream(stream_id, 100);
        let guard = match session.try_acquire_tx_credit_guard(stream_id, 40) {
            TxAdmit::Acquired { guard, .. } => guard,
            other => panic!("expected Acquired, got {:?}", other),
        };
        session.close_stream(stream_id);
        assert!(session.try_stream(stream_id).is_none());
        drop(guard); // no-op (state is gone); must not panic
        assert!(session.try_stream(stream_id).is_none());
    }

    #[test]
    fn test_tx_credit_guard_forget_leaves_credit_consumed() {
        // forget() is a test-only escape hatch simulating a leaked
        // slot — same effect as commit() but semantically labelled as
        // "don't refund because the bytes are lost, not sent."
        let session = session_with_stream(0xF, 100);
        let g = match session.try_acquire_tx_credit_guard(0xF, 40) {
            TxAdmit::Acquired { guard, .. } => guard,
            other => panic!("expected Acquired, got {:?}", other),
        };
        g.forget();
        assert_eq!(
            session.try_stream(0xF).unwrap().tx_credit_remaining(),
            60,
            "forget() skips the Drop refund"
        );
    }

    #[test]
    fn test_regression_guard_drop_after_reopen_does_not_corrupt_new_stream() {
        // Regression: `TxSlotGuard::drop` must not refund credit onto
        // a fresh `StreamState` that never issued the guard. Epoch
        // check gates the refund.
        let sid = 0x42u64;
        let session = session_with_stream(sid, 100);

        let g = match session.try_acquire_tx_credit_guard(sid, 60) {
            TxAdmit::Acquired { guard, .. } => guard,
            other => panic!("expected Acquired, got {:?}", other),
        };
        let first_epoch = g.epoch_for_test();
        assert_eq!(session.try_stream(sid).unwrap().tx_credit_remaining(), 40);

        // Close + reopen → fresh state with a new epoch. The window is less
        // than a packet, which is open to it whatever is on its way.
        session.close_stream(sid);
        session.open_stream_full(sid, false, 1, 100);
        let second_epoch = session.try_stream(sid).unwrap().epoch();
        assert_ne!(first_epoch, second_epoch, "reopen allocates a new epoch");
        assert_eq!(
            session.try_stream(sid).unwrap().tx_credit_remaining(),
            100,
            "a packet can be sent"
        );

        // Drop the stale guard — must NOT inflate the new stream's
        // credit beyond its configured window.
        drop(g);
        assert_eq!(
            session.try_stream(sid).unwrap().tx_credit_remaining(),
            100,
            "stale guard must NOT refund onto the new stream's counter"
        );
    }

    #[test]
    fn test_regression_acquire_with_expected_epoch_rejects_after_reopen() {
        let sid = 0x88u64;
        let session = session_with_stream(sid, 100);
        let original_epoch = session.try_stream(sid).unwrap().epoch();

        session.close_stream(sid);
        session.open_stream_full(sid, false, 1, 100);

        assert!(matches!(
            session.try_acquire_tx_credit_for_lifetime(
                sid,
                session.session_id(),
                original_epoch,
                10
            ),
            TxAdmit::StreamClosed
        ));
        assert_eq!(
            session.try_stream(sid).unwrap().tx_credit_remaining(),
            100,
            "rejected acquire leaves new stream's credit untouched"
        );

        let cur_epoch = session.try_stream(sid).unwrap().epoch();
        assert!(matches!(
            session.try_acquire_tx_credit_for_lifetime(sid, session.session_id(), cur_epoch, 10),
            TxAdmit::Acquired { .. }
        ));
    }

    /// The stream epoch restarts at 1 for every session, so a
    /// successor's first stream carries the *same* epoch as the
    /// predecessor's first stream. The epoch check alone therefore
    /// admits a handle from the displaced session. Only the session
    /// incarnation separates them.
    ///
    /// Inverse: drop the `session_id != self.session_id` guard in
    /// `try_acquire_tx_credit_for_lifetime` — the first assertion
    /// gets `Acquired` and the predecessor's handle debits the
    /// successor's credit.
    #[test]
    fn test_regression_equal_epochs_across_sessions_are_not_the_same_lifetime() {
        let sid = 0x776u64;
        let incarnation = |session_id: u64| {
            let mut keys = test_keys();
            keys.session_id = session_id;
            let session = Arc::new(NetSession::new(
                keys,
                PeerAddr::Udp("127.0.0.1:9999".parse().unwrap()),
                4,
                false,
            ));
            session.open_stream_full(sid, false, 1, 100);
            session
        };
        let predecessor = incarnation(0xAAAA_0000_0000_0001);
        let successor = incarnation(0xBBBB_0000_0000_0002);
        assert_eq!(
            predecessor.try_stream(sid).unwrap().epoch(),
            successor.try_stream(sid).unwrap().epoch(),
            "the premise: per-session epochs collide across incarnations",
        );
        assert_ne!(
            predecessor.session_id(),
            successor.session_id(),
            "two incarnations must be distinguishable at all",
        );

        let stale_epoch = predecessor.try_stream(sid).unwrap().epoch();
        assert!(
            matches!(
                successor.try_acquire_tx_credit_for_lifetime(
                    sid,
                    predecessor.session_id(),
                    stale_epoch,
                    10
                ),
                TxAdmit::SessionSuperseded
            ),
            "a predecessor's lifetime must not admit on the successor",
        );
        assert_eq!(
            successor.try_stream(sid).unwrap().tx_credit_remaining(),
            100,
            "and it must not have debited the successor's credit",
        );

        assert!(matches!(
            successor.try_acquire_tx_credit_for_lifetime(
                sid,
                successor.session_id(),
                stale_epoch,
                10
            ),
            TxAdmit::Acquired { .. }
        ));
    }

    #[test]
    fn test_regression_no_double_counting_grant_and_refund() {
        // Double-counting trap: if both a grant AND a successful-send
        // refund credit the window for the same bytes, every round
        // trip doubles effective capacity. The v2 invariant: commit()
        // suppresses the refund; only a grant replenishes committed
        // bytes.
        let stream_id = 0x100u64;
        let session = session_with_stream(stream_id, 200);

        // Send: acquire 100 bytes, commit.
        let g = match session.try_acquire_tx_credit_guard(stream_id, 100) {
            TxAdmit::Acquired { guard, .. } => guard,
            other => panic!("expected Acquired, got {:?}", other),
        };
        g.commit();
        assert_eq!(
            session.try_stream(stream_id).unwrap().tx_credit_remaining(),
            100,
            "after commit, 100 bytes consumed against a 200-byte window"
        );

        // Authoritative grant reporting total_consumed=100: the
        // receiver has accepted the 100 bytes we committed, so
        // outstanding = 0 and credit returns to the full window.
        session
            .try_stream(stream_id)
            .unwrap()
            .apply_authoritative_grant(100);
        assert_eq!(
            session.try_stream(stream_id).unwrap().tx_credit_remaining(),
            200,
            "grant restores committed credit exactly once"
        );

        // CRITICAL: replaying the same grant (stale duplicate) is
        // ignored by the monotonic `max_consumed_seen` check. No
        // spurious inflation past the original window — the
        // authoritative-grant design makes double-counting
        // impossible even if the grant arrives multiple times.
        session
            .try_stream(stream_id)
            .unwrap()
            .apply_authoritative_grant(100);
        assert_eq!(
            session.try_stream(stream_id).unwrap().tx_credit_remaining(),
            200,
            "replaying a stale grant must not inflate credit",
        );
    }

    /// Only the ids of closed streams, and of those opened again whose
    /// predecessor is forgotten: any other knows a late grant by what it names.
    #[test]
    fn grants_are_kept_away_from_a_stream_that_forgot_the_one_before() {
        let sid = 0x2077u64;
        let session = session_with_stream(sid, 100);
        session.close_stream(sid);
        assert!(session.is_grant_quarantined(sid));
        session.open_stream_full(sid, false, 1, 100);
        assert!(!session.is_grant_quarantined(sid));
        session.close_stream(sid);
        *session.closed_tx.lock() = Default::default();
        session.open_stream_full(sid, false, 1, 100);
        assert!(session.is_grant_quarantined(sid));
    }

    #[test]
    fn test_grant_quarantine_does_not_fire_without_close() {
        // Baseline: streams that were never closed aren't in the
        // quarantine set. Grants flow normally.
        let sid = 0x2099u64;
        let session = session_with_stream(sid, 100);
        assert!(!session.is_grant_quarantined(sid));
    }

    #[test]
    fn test_regression_control_seq_isolated_from_user_stream() {
        // Regression: `spawn_stream_window_grant` used to draw the
        // grant packet's sequence from
        // `get_or_create_stream(SUBPROTOCOL_STREAM_WINDOW as u64)`,
        // so a user stream opened with the numerically-equal id
        // (0x0B00) would share sequence state with control traffic.
        //
        // Fix: grants ride on the `CONTROL_STREAM_ID` sentinel
        // (`u64::MAX`) with a dedicated session-level
        // `next_control_tx_seq` counter. This test verifies that
        // opening a user stream at the old-collision id leaves its
        // tx_seq untouched while control-seq advances independently.
        let session = Arc::new(NetSession::new(
            test_keys(),
            PeerAddr::Udp("127.0.0.1:9999".parse().unwrap()),
            4,
            false,
        ));
        let user_sid = 0x0B00u64; // the old collision target
        session.open_stream_full(user_sid, false, 1, 100);
        let user_tx_seq_before = session.try_stream(user_sid).unwrap().current_tx_seq();

        // Burn some control-seq as though grants had gone out.
        let ctrl_a = session.next_control_tx_seq();
        let ctrl_b = session.next_control_tx_seq();
        let ctrl_c = session.next_control_tx_seq();
        assert_eq!((ctrl_a, ctrl_b, ctrl_c), (0, 1, 2));

        // User stream's tx_seq must NOT have moved.
        assert_eq!(
            session.try_stream(user_sid).unwrap().current_tx_seq(),
            user_tx_seq_before,
        );

        // Conversely, a user send on the same stream must not
        // advance the control-seq counter.
        session.try_stream(user_sid).unwrap().next_tx_seq();
        assert_eq!(session.next_control_tx_seq(), 3);
    }

    #[test]
    fn test_regression_admit_and_seq_atomic_across_reopen_race() {
        // Regression (P2): `send_on_stream` used to acquire credit
        // and then re-look up the stream to fetch `next_tx_seq`.
        // A concurrent close+reopen between the two lookups would
        // debit credit on the old state while the sequence came
        // from the new state — crossing lifetimes and defeating
        // the epoch guard's safety.
        //
        // Fix: `try_acquire_tx_credit_*` now returns both the guard
        // and the sequence under one DashMap lookup. This test
        // verifies that the admitted sequence belongs to the same
        // `StreamState` as the one that was debited.
        let sid = 0x3141u64;
        let session = session_with_stream(sid, 100);
        let epoch_before = session.try_stream(sid).unwrap().epoch();
        let tx_seq_before = session.try_stream(sid).unwrap().current_tx_seq();

        let (guard, seq) = match session.try_acquire_tx_credit_for_lifetime(
            sid,
            session.session_id(),
            epoch_before,
            40,
        ) {
            TxAdmit::Acquired { guard, seq } => (guard, seq),
            other => panic!("expected Acquired, got {:?}", other),
        };
        guard.commit();

        // The sequence must come from the state that was debited —
        // i.e., the next `current_tx_seq` is one greater than the
        // value observed before, not zero (as it would be if the
        // seq had come from a fresh state after an intervening
        // reopen).
        let after = session.try_stream(sid).unwrap();
        assert_eq!(seq, tx_seq_before);
        assert_eq!(after.current_tx_seq(), tx_seq_before + 1);
        assert_eq!(after.epoch(), epoch_before);
        assert_eq!(after.tx_credit_remaining(), 60);
    }

    impl TxSlotGuard {
        /// Test-only accessor for the captured epoch.
        fn epoch_for_test(&self) -> u64 {
            self.epoch
        }
    }

    /// CR-12: pin that no `tx_key` method exists on `NetSession`.
    /// This is a source-string tripwire — if a future maintainer
    /// reintroduces the accessor, the test fires loudly. The hazard
    /// it gates (cross-pool nonce reuse) is dormant
    /// unless someone calls a `tx_key()` method, so a behavioural
    /// test would not catch the regression in time. We assemble
    /// the forbidden token at runtime so the test's OWN source
    /// doesn't contain the literal it scans for.
    #[test]
    fn cr12_tx_key_accessor_must_not_exist_on_net_session() {
        // Build the forbidden token at runtime: `fn` + space + `tx_key` + `(`.
        // The literal `fn tx_key(` shape is what we must NOT see in
        // a non-comment line in the source.
        let needle = format!("{} {}{}", "fn", "tx_key", "(");

        let src = include_str!("session.rs");
        for line in src.lines() {
            let trimmed = line.trim_start();
            if trimmed.starts_with("//") {
                continue; // doc-comment / line comment
            }
            assert!(
                !trimmed.contains(&needle),
                "CR-12 regression: tx_key accessor reintroduced into session.rs:\n  {}",
                line
            );
        }
    }

    /// Regression: `verify_and_touch_heartbeat` short-circuits
    /// any `parsed.payload.len() != TAG_SIZE` packet before
    /// invoking the cipher. AEAD decryption would catch the
    /// mismatch on its own, but the pre-check shortcuts a
    /// cleartext-flood attacker spamming undersized / oversized
    /// payloads to drain CPU on the decrypt path. The
    /// session must be unmutated on rejection — a flood that
    /// nudged `last_activity` would still be a side-channel for
    /// liveness inference.
    #[test]
    fn verify_and_touch_heartbeat_rejects_wrong_length_before_decrypt() {
        use crate::protocol::{NetHeader, PacketFlags, TAG_SIZE};
        use bytes::Bytes;

        let keys = test_keys();
        let peer_addr: PeerAddr = PeerAddr::Udp("127.0.0.1:9999".parse().unwrap());
        let session = NetSession::new(keys.clone(), peer_addr, 4, false);

        // Capture last_activity before the spoof attempts so we
        // can assert no mutation.
        let baseline_activity = session.last_activity.load(Ordering::Acquire);

        // Build a fake heartbeat header with a ciphertext that
        // ISN'T 16 bytes — the AEAD would reject this anyway,
        // but we want to assert the length gate fires first
        // (no cipher work, no last_activity nudge).
        let mut nonce = [0u8; 12];
        nonce[0..4].copy_from_slice(&crate::crypto::session_prefix_from_id(keys.session_id));
        nonce[4..12].copy_from_slice(&0u64.to_le_bytes());

        let header = NetHeader::new(
            keys.session_id,
            0, // stream_id
            0, // sequence
            nonce,
            0, // payload_len
            0, // event_count
            PacketFlags::HEARTBEAT,
        );

        for bad_len in [0usize, 1, TAG_SIZE - 1, TAG_SIZE + 1, 64] {
            let parsed = ParsedPacket {
                header,
                payload: Bytes::from(vec![0u8; bad_len]),
                source: peer_addr,
            };
            assert!(
                !session.verify_and_touch_heartbeat(&parsed),
                "wrong-length payload ({bad_len} bytes, expected {TAG_SIZE}) \
                 must be rejected before AEAD decrypt"
            );
            assert_eq!(
                session.last_activity.load(Ordering::Acquire),
                baseline_activity,
                "rejected heartbeat must not advance last_activity ({bad_len} bytes)"
            );
        }
    }

    /// A peer can put any counter in a packet that it seals. One at the end
    /// of `u64` is refused and changes nothing, and the session goes on.
    #[test]
    fn a_heartbeat_at_the_end_of_the_counter_does_not_end_the_session() {
        use crate::protocol::{NetHeader, PacketFlags};

        let keys = test_keys();
        let peer_addr = PeerAddr::Udp("127.0.0.1:9999".parse().unwrap());
        let session = NetSession::new(keys.clone(), peer_addr, 4, false);
        let far_key = crate::aead::AeadKey::new(&keys.rx_key);
        let arrive = |counter: u64| {
            let mut nonce = [0u8; 12];
            nonce[..4].copy_from_slice(&crate::crypto::session_prefix_from_id(keys.session_id));
            nonce[4..].copy_from_slice(&counter.to_le_bytes());
            let flags = PacketFlags::HEARTBEAT;
            let header = NetHeader::new(keys.session_id, 0, 0, nonce, 0, 0, flags);
            let tag = far_key.seal_detached(nonce, &header.aad(), &mut []);
            session.verify_and_touch_heartbeat(&ParsedPacket {
                header,
                payload: Bytes::copy_from_slice(&tag.unwrap()),
                source: peer_addr,
            })
        };
        assert!(arrive(0));
        for back in 0..2_000 {
            assert!(!arrive(u64::MAX - back), "u64::MAX - {back}");
        }
        assert!(arrive(2), "the next one");
        assert!(arrive(1), "a late one");
        assert!(!arrive(2), "a replay");
    }

    /// N2: the four outcomes of a lifetime-conditional close, and the
    /// one that matters — a stale epoch must leave the live state
    /// alone rather than remove "whatever is current".
    #[test]
    fn a_conditional_close_removes_only_the_lifetime_it_names() {
        let session = Arc::new(NetSession::new(
            test_keys(),
            PeerAddr::Udp("127.0.0.1:9001".parse().unwrap()),
            4,
            false,
        ));
        let sid = session.session_id();
        let e1 = session.open_stream_full(7, true, 1, 4096);

        // Wrong incarnation: refused, nothing removed.
        assert_eq!(
            session.close_stream_for_lifetime(7, sid ^ 1, e1),
            StreamCloseOutcome::SessionSuperseded
        );
        assert!(
            session.try_stream(7).is_some(),
            "a predecessor's close must not remove the current lifetime"
        );

        // Right incarnation, wrong epoch: refused, nothing removed.
        assert_eq!(
            session.close_stream_for_lifetime(7, sid, e1 + 1),
            StreamCloseOutcome::LifetimeMismatch
        );
        assert_eq!(
            session.try_stream(7).map(|s| s.epoch()),
            Some(e1),
            "a stale epoch must not remove the live stream"
        );

        // Exact lifetime: removed.
        assert_eq!(
            session.close_stream_for_lifetime(7, sid, e1),
            StreamCloseOutcome::Closed
        );
        assert!(session.try_stream(7).is_none());

        // Idempotent: closing a lifetime that is already gone is
        // `Absent`, not an error.
        assert_eq!(
            session.close_stream_for_lifetime(7, sid, e1),
            StreamCloseOutcome::Absent
        );

        // Reopen allocates a new epoch, and the old handle's close
        // cannot reach it.
        let e2 = session.open_stream_full(7, true, 1, 4096);
        assert_ne!(e2, e1, "a reopen is a new lifetime");
        assert_eq!(
            session.close_stream_for_lifetime(7, sid, e1),
            StreamCloseOutcome::LifetimeMismatch
        );
        assert!(session.try_stream(7).is_some());
    }

    /// N2, the race itself: a close that names one lifetime must
    /// never remove a successor installed between its comparison and
    /// its removal.
    ///
    /// Pre-fix these were two operations —
    /// `try_stream(id).is_some_and(|s| s.epoch() != want)` released
    /// its read guard, then `close_stream(id)` removed
    /// **unconditionally**. Two reachable schedules follow, and Kyra
    /// named both:
    ///
    /// - The close observes its own matching epoch, a concurrent
    ///   close+reopen installs a successor, and the resumed close
    ///   removes the successor — returning `Ok(())` while a live
    ///   stream's credit ledger, sequence space and retransmit
    ///   window are destroyed.
    /// - The close observes *nothing* open (not stale either), a
    ///   concurrent open lands, and the same unconditional removal
    ///   takes it.
    ///
    /// Each round drives one of the two, and the invariant is the
    /// one the gap breaks: **the reopener's stream is always open at
    /// the end of a round.** The reopener installs its lifetime
    /// last, so the only way for it to be missing is a close that
    /// removed state it does not own.
    ///
    /// Inverse: replace the `Entry`-guarded body of
    /// `close_stream_for_lifetime` with the two-step
    /// check-then-`close_stream` form.
    #[test]
    fn a_conditional_close_never_removes_a_concurrent_reopen() {
        use std::sync::atomic::AtomicUsize;
        use std::sync::Barrier;

        let session = Arc::new(NetSession::new(
            test_keys(),
            PeerAddr::Udp("127.0.0.1:9002".parse().unwrap()),
            4,
            false,
        ));
        let sid = session.session_id();
        const ROUNDS: usize = 20_000;

        let barrier = Arc::new(Barrier::new(2));
        // The epoch the closing side will name this round: the live
        // one, so its comparison PASSES and it proceeds to remove.
        let target_epoch = Arc::new(AtomicU64::new(0));
        let lost = Arc::new(AtomicUsize::new(0));

        let reopener = {
            let session = Arc::clone(&session);
            let barrier = Arc::clone(&barrier);
            let lost = Arc::clone(&lost);
            std::thread::spawn(move || {
                for round in 0..ROUNDS {
                    barrier.wait();
                    if round % 2 == 0 {
                        // Successor under the same id.
                        session.close_stream(1_000);
                    }
                    session.open_stream_full(1_000, true, 1, 4096);
                    barrier.wait();
                    if session.try_stream(1_000).is_none() {
                        lost.fetch_add(1, Ordering::Relaxed);
                    }
                    barrier.wait();
                }
            })
        };

        for round in 0..ROUNDS {
            // Set up this round's starting lifetime. On odd rounds
            // leave the id ABSENT so the closing side sees nothing
            // open — the second schedule above.
            if round % 2 == 0 {
                let epoch = session.open_stream_full(1_000, true, 1, 4096);
                target_epoch.store(epoch, Ordering::Relaxed);
            } else {
                session.close_stream(1_000);
                target_epoch.store(u64::MAX, Ordering::Relaxed);
            }
            barrier.wait();
            let _ =
                session.close_stream_for_lifetime(1_000, sid, target_epoch.load(Ordering::Relaxed));
            barrier.wait();
            barrier.wait();
        }
        reopener.join().expect("reopener thread");
        assert_eq!(
            lost.load(Ordering::Relaxed),
            0,
            "a lifetime-conditional close removed a stream it does not \
             own in {} of {ROUNDS} races",
            lost.load(Ordering::Relaxed)
        );
    }

    /// N2 complement: the lifetime-scoped drain probe distinguishes
    /// "my stream still has unacked data" from "a different lifetime
    /// holds this id now", so a graceful close cannot wait out its
    /// timeout on a successor's retransmit window.
    #[test]
    fn the_drain_probe_separates_pending_from_a_replaced_lifetime() {
        let session = Arc::new(NetSession::new(
            test_keys(),
            PeerAddr::Udp("127.0.0.1:9003".parse().unwrap()),
            4,
            false,
        ));
        let sid = session.session_id();
        let e1 = session.open_stream_full(11, true, 1, 4096);

        assert_eq!(
            session.drain_state_for_lifetime(11, sid, e1),
            StreamDrainState::Drained,
            "a stream with nothing outstanding is drained"
        );
        assert_eq!(
            session.drain_state_for_lifetime(11, sid ^ 1, e1),
            StreamDrainState::SessionSuperseded
        );
        assert_eq!(
            session.drain_state_for_lifetime(11, sid, e1 + 1),
            StreamDrainState::LifetimeMismatch
        );
        assert_eq!(
            session.drain_state_for_lifetime(404, sid, e1),
            StreamDrainState::Absent
        );

        // Register one unacked reliable packet, then re-probe.
        {
            let state = session.try_stream(11).expect("stream");
            let descriptor = Arc::new(RetransmitDescriptor {
                seq: 0,
                stream_id: 11,
                events: vec![Bytes::from_static(b"x")],
                flags: crate::protocol::PacketFlags::RELIABLE,
                fragment: None,
                header: None,
            });
            state.with_reliability(|r| r.on_send(descriptor));
        }
        assert_eq!(
            session.drain_state_for_lifetime(11, sid, e1),
            StreamDrainState::Pending,
            "an unacked packet is what a graceful close waits for"
        );
        // And a reopen under the same id stops being our wait:
        // the successor's unacked data is not ours to drain.
        session.close_stream(11);
        session.open_stream_full(11, true, 1, 4096);
        assert_eq!(
            session.drain_state_for_lifetime(11, sid, e1),
            StreamDrainState::LifetimeMismatch
        );
    }

    /// N1: the unconditional ledger debit moves BOTH halves, so the
    /// grant that reports those bytes consumed refunds exactly them
    /// — a control frame costs the application window only while it
    /// is in flight.
    #[test]
    fn an_unadmitted_debit_is_refunded_by_the_grant_that_reports_it() {
        let state = StreamState::new_full(false, 1, 100);

        // 30 bytes of control traffic: no refusal, ledger moves.
        state.note_tx_bytes_sent(30);
        assert_eq!(state.tx_credit_remaining(), 70);
        assert_eq!(state.tx_bytes_sent(), 30);

        // 50 bytes of application traffic through admission.
        assert!(state.try_acquire_tx_credit(50));
        assert_eq!(state.tx_credit_remaining(), 20);
        assert_eq!(state.tx_bytes_sent(), 80);

        // The receiver consumed the control frame and the first 50
        // application bytes: full window back.
        state.apply_authoritative_grant(80);
        assert_eq!(
            state.tx_credit_remaining(),
            100,
            "every byte the receiver charged was debited here, so the \
             grant returns the whole window"
        );

        // Now the discriminating half: 40 bytes sent, only the
        // control-free prefix of 10 consumed. Credit must be the
        // window minus the 30 bytes still unconsumed — a grant can
        // only refund what it reports.
        state.note_tx_bytes_sent(10);
        assert!(state.try_acquire_tx_credit(30));
        state.apply_authoritative_grant(90);
        assert_eq!(
            state.tx_credit_remaining(),
            70,
            "remaining + (sent - consumed) == window at every settled point"
        );
        assert_eq!(state.tx_bytes_sent(), 120);
        assert_eq!(state.max_consumed_seen(), 90);
    }

    /// The debit floors at zero instead of refusing: a control frame
    /// has no caller to return `Backpressure` to, and wedging the
    /// credit loop behind the window it refills would deadlock the
    /// stream.
    #[test]
    fn an_unadmitted_debit_floors_at_zero_and_never_refuses() {
        let state = StreamState::new_full(false, 1, 10);
        state.note_tx_bytes_sent(4);
        assert_eq!(state.tx_credit_remaining(), 6);
        state.note_tx_bytes_sent(100);
        assert_eq!(
            state.tx_credit_remaining(),
            0,
            "remaining floors at zero rather than wrapping"
        );
        assert_eq!(
            state.tx_bytes_sent(),
            104,
            "the watermark records what actually went on the wire"
        );
        // An unbounded stream keeps ignoring the ledger entirely.
        let unbounded = StreamState::new_full(false, 1, 0);
        unbounded.note_tx_bytes_sent(1234);
        assert_eq!(unbounded.tx_bytes_sent(), 0);
    }

    /// R4-2: the receive boundary is part of the receive LIFETIME.
    ///
    /// Her schedule: a lifetime that stated "reliable from 0" ends
    /// with `reset_rx_stream`, and the peer's next lifetime states
    /// "reliable from 1" after losing its fire-and-forget 0. The
    /// second statement is the one that governs, and the send half
    /// — sequence counter and unacknowledged descriptors — is not a
    /// party to any of it.
    ///
    /// Inverse: drop `state.reset_rx_lifetime()` back to a bare
    /// `with_reliability(|r| r.reset_rx())` and the latched
    /// `rx_boundary_signalled` makes `promote_rx` discard the new
    /// statement as a forbidden second one — the cursor restarts at
    /// 0 while feedback still answers to boundary 0, so the ACK
    /// never concedes the new lifetime's fire-and-forget prefix
    /// (ACK 0 where 2 is owed).
    #[test]
    fn a_reset_receive_lifetime_answers_to_the_next_boundary_statement() {
        let session = NetSession::new(
            test_keys(),
            PeerAddr::Udp("127.0.0.1:9104".parse().unwrap()),
            4,
            false,
        );
        const ID: u64 = 73;

        // Lifetime 1: the peer stated reliable-from-0 and we took it.
        session.get_or_create_stream_for_packet(ID, true, Some(0));
        {
            let old = session.try_stream(ID).expect("stream");
            assert!(old.with_reliability(|r| r.on_receive(0)));
            assert_eq!(
                old.rx_stream_mode(),
                StreamMode::Reliable {
                    boundary: 0,
                    signalled: true
                }
            );
            // One unacknowledged packet of OUR OWN on the send half.
            old.with_reliability(|r| {
                r.on_send(Arc::new(RetransmitDescriptor {
                    seq: 0,
                    stream_id: ID,
                    events: vec![Bytes::from_static(b"ours")],
                    flags: crate::protocol::PacketFlags::RELIABLE,
                    fragment: None,
                    header: None,
                }))
            });
            assert_eq!(old.next_tx_seq(), 0);
        }

        session.reset_rx_stream(ID);

        // Lifetime 2: reliable from 1, its 0 lost as fire-and-forget.
        session.get_or_create_stream_for_packet(ID, true, Some(1));
        let new = session.try_stream(ID).expect("stream");
        assert_eq!(
            new.rx_stream_mode(),
            StreamMode::Reliable {
                boundary: 1,
                signalled: true
            },
            "the boundary that governs is the one this receive lifetime \
             was told, not the one its predecessor was"
        );
        assert!(new.with_reliability(|r| r.on_receive(1)));
        assert_eq!(
            new.with_reliability(|r| r.rx_ack_seq()),
            2,
            "sequence 1 arrived in order above a conceded fire-and-forget 0"
        );
        assert!(
            new.with_reliability(|r| r.build_nack()).is_none(),
            "a conceded fire-and-forget prefix is not a reliable gap to NACK"
        );

        // And the send half never moved.
        assert_eq!(
            new.current_tx_seq(),
            1,
            "a peer's receive reset does not rewind our sequence counter"
        );
        assert!(
            new.with_reliability(|r| r.has_pending()),
            "nor does it discard descriptors the peer is still owed"
        );
    }

    /// R4-9: a positively SACKed arrival keeps delivery-or-terminal
    /// ownership across eviction-before-hold.
    ///
    /// The production interval: ingress accepts out-of-order
    /// reliable 1 under this lifetime and releases the state guard,
    /// so the frame is in flight to `hold_in_order_frame` and the
    /// reorder hold is still EMPTY. The feedback tick emits the
    /// positive SACK for it, which is DELIVERED to the sender here —
    /// that is the moment the sender's copy goes away, and it is
    /// what makes the loss unrecoverable rather than merely local.
    /// Cap eviction then removes the stream. Pre-fix the terminal
    /// was keyed on the discarded hold alone, which is zero in this
    /// interval, so nothing was owed: the sender had released
    /// sequence 1, the consumer never got it, and
    /// `hold_in_order_frame` refused the absent stream with a log.
    ///
    /// Inverse: remove `accepted_undelivered` from either eviction
    /// branch's condition and the terminal disappears while the
    /// SACK still leaves the sender with nothing to resend.
    #[test]
    fn a_sacked_arrival_evicted_before_its_hold_still_owes_a_terminal() {
        let receiver = NetSession::new(
            test_keys(),
            PeerAddr::Udp("127.0.0.1:9105".parse().unwrap()),
            4,
            false,
        );
        let sender = Arc::new(NetSession::new(
            test_keys(),
            PeerAddr::Udp("127.0.0.1:9106".parse().unwrap()),
            4,
            false,
        ));
        const GAPPED: u64 = 73;
        const CLEAN: u64 = 74;

        // Receiver: reliable 0 is lost in flight, reliable 1 is
        // accepted out of order. Nothing is in the hold yet.
        receiver.get_or_create_stream_for_packet(GAPPED, true, Some(0));
        assert!(receiver
            .try_stream(GAPPED)
            .expect("stream")
            .with_reliability(|r| r.on_receive(1)));
        assert!(
            !receiver.holds_in_order(GAPPED),
            "the defect's interval is exactly the one where acceptance has \
             happened and insertion has not"
        );
        // Control: a stream whose every arrival was delivered in
        // order owes nothing when it is evicted.
        receiver.get_or_create_stream_for_packet(CLEAN, true, Some(0));
        assert!(receiver
            .try_stream(CLEAN)
            .expect("stream")
            .with_reliability(|r| r.on_receive(0)));

        // Sender: both sequences are still in its retransmit window.
        sender.open_stream_full(GAPPED, true, 1, 4096);
        for seq in [0u64, 1] {
            sender
                .try_stream(GAPPED)
                .expect("stream")
                .with_reliability(|r| {
                    r.on_send(Arc::new(RetransmitDescriptor {
                        seq,
                        stream_id: GAPPED,
                        events: vec![Bytes::from_static(b"payload")],
                        flags: crate::protocol::PacketFlags::RELIABLE,
                        fragment: None,
                        header: None,
                    }))
                });
        }

        // DELIVER THE SACK: the receiver's own feedback build, applied
        // through the sender's own ack path.
        let reports = receiver.collect_gap_reports(true, 8);
        let report = reports
            .iter()
            .find(|r| r.stream_id == GAPPED)
            .expect("a gapped stream reports its gap");
        assert_eq!(report.ack_seq, 0, "nothing is contiguously received yet");
        assert_eq!(
            report.ranges,
            vec![(1, 2)],
            "sequence 1 is positively acknowledged to its sender"
        );
        sender
            .try_stream(GAPPED)
            .expect("stream")
            .with_reliability(|r| r.on_ack_ranges(report.ack_seq, &report.ranges, 2));

        // The sender's recovery surface now holds 0 and only 0.
        let recoverable: Vec<u64> =
            sender
                .try_stream(GAPPED)
                .expect("stream")
                .with_reliability(|r| {
                    r.on_nack(&crate::protocol::NackPayload {
                        next_expected: 0,
                        missing_bitmap: 0b1,
                    })
                    .iter()
                    .map(|d| d.seq)
                    .collect()
                });
        assert_eq!(
            recoverable,
            vec![0],
            "the SACK released sequence 1: no later NACK can bring it back"
        );

        // Cap eviction takes both streams, both with empty holds.
        assert_eq!(
            receiver.evict_idle_streams(Duration::from_secs(3600), 0, "cap_witness"),
            2
        );
        assert_eq!(
            receiver.take_receive_terminals(),
            vec![GAPPED],
            "an eviction that throws away an arrival this receiver had \
             accepted — and told its sender it had — ends that stream's \
             receive half typed; the stream that delivered everything it \
             accepted owes nothing"
        );
    }

    /// R4-1 (wire half): an UNSIGNALLED promotion concedes only the
    /// prefix it can prove arrived.
    ///
    /// Her schedule is a producer that takes reliability per handle
    /// on one shared sequence space: fire-and-forget 0, reliable 1
    /// LOST, fire-and-forget 2, then reliable 3, and no sender
    /// states a boundary anywhere. Conceding the high-water mark
    /// acknowledges sequence 1 — whose sender is still holding a
    /// descriptor for it — and the stream then runs on with a
    /// reliable record silently missing. The conservative frontier
    /// NACKs it instead, so the hole is the sender's to rebuild.
    ///
    /// Sequence 2 is named missing as well, and that is the honest
    /// answer rather than a second defect: nothing in this mode
    /// retains the runs that would prove 2 arrived, and a producer
    /// that states its boundary raises the concession over both
    /// (the control below, and `ensure_reliable_at`). What a
    /// receiver may not do is claim receipt to make the bookkeeping
    /// tidy.
    ///
    /// Inverse: make `FireAndForget::on_receive` advance its
    /// frontier to `seq + 1` for any `seq` at or above it — the
    /// high-water behaviour — and the ACK jumps to 4 with reliable
    /// 1 never received.
    #[test]
    fn an_unsignalled_promotion_never_concedes_a_hole_it_cannot_prove_arrived() {
        let session = NetSession::new(
            test_keys(),
            PeerAddr::Udp("127.0.0.1:9107".parse().unwrap()),
            4,
            false,
        );
        const MIXED: u64 = 73;
        const CONTIGUOUS: u64 = 74;

        for (seq, reliable) in [(0u64, false), (2, false), (3, true)] {
            session.get_or_create_stream_for_packet(MIXED, reliable, None);
            let state = session.try_stream(MIXED).expect("stream");
            assert!(state.with_reliability(|r| r.on_receive(seq)));
            state.update_rx_seq(seq);
        }
        let state = session.try_stream(MIXED).expect("stream");
        assert_eq!(
            state.with_reliability(|r| r.rx_ack_seq()),
            1,
            "sequence 1 was never received, so nothing may acknowledge it"
        );
        let missing: Vec<u64> = state
            .with_reliability(|r| r.build_nack())
            .expect("the hole is reported")
            .missing_sequences()
            .collect();
        assert!(
            missing.contains(&1),
            "the hole is NACKed, which is what lets its sender rebuild it: \
             {missing:?}"
        );
        drop(state);

        // Control: an unbroken fire-and-forget history promotes
        // exactly where it always did — the frontier and the
        // high-water mark agree when nothing was lost, so the
        // conceded prefix is the whole of it and there is no gap to
        // report.
        for (seq, reliable) in [(0u64, false), (1, false), (2, false), (3, true)] {
            session.get_or_create_stream_for_packet(CONTIGUOUS, reliable, None);
            let state = session.try_stream(CONTIGUOUS).expect("stream");
            assert!(state.with_reliability(|r| r.on_receive(seq)));
        }
        let state = session.try_stream(CONTIGUOUS).expect("stream");
        assert_eq!(state.with_reliability(|r| r.rx_ack_seq()), 4);
        assert!(
            state.with_reliability(|r| r.build_nack()).is_none(),
            "a fire-and-forget prefix that arrived whole is not a gap"
        );
    }

    /// The retransmit slots of a stream with a small window.
    const SLOTS: usize = ReliableStream::DEFAULT_MAX_PENDING;

    fn admission_session(stream_id: u64, reliable: bool, window: u32) -> (Arc<NetSession>, u64) {
        let session = Arc::new(NetSession::new(
            test_keys(),
            PeerAddr::Udp("127.0.0.1:9108".parse().unwrap()),
            4,
            false,
        ));
        let epoch = session.open_stream_full(stream_id, reliable, 1, window);
        (session, epoch)
    }

    fn request(stream_id: u64, positions: u32, bytes: u32, reliable: bool) -> TxRequest<'static> {
        TxRequest {
            stream_id,
            lifetime: None,
            positions,
            bytes,
            requested_reliable: reliable,
            lossy: false,
            credit: CreditMode::Windowed,
            congestion: Congestion::EachPacket,
            reservation: None,
        }
    }

    fn admit(session: &Arc<NetSession>, req: TxRequest<'_>) -> TxTicket {
        match session.admit_tx(req) {
            TxAdmission::Admitted(ticket) => ticket,
            other => panic!("expected admission, got {other:?}"),
        }
    }

    fn tx_descriptor(ticket: &TxTicket) -> Arc<RetransmitDescriptor> {
        Arc::new(RetransmitDescriptor {
            seq: ticket.seq(),
            stream_id: ticket.stream_id,
            events: vec![],
            flags: ticket.flags(),
            fragment: None,
            header: None,
        })
    }

    /// A failed send half that resumes: refused until the peer acknowledges
    /// exactly the reset it was sent, then open at the sequence the reset
    /// named, with a full window. A stream not marked for it stays failed.
    #[test]
    fn an_acknowledged_reset_reopens_only_a_resuming_stream() {
        for resumes in [true, false] {
            let (session, _) = admission_session(31, true, 1000);
            if resumes {
                session.resume_after_reset(31);
            }
            // Three packets, 900 of the window's 1000 bytes, then the give-up.
            for _ in 0..3 {
                drop(admit(&session, request(31, 1, 300, true)));
            }
            let next = session.try_stream(31).unwrap().current_tx_seq();
            session.latch_send_failed(31);
            session.begin_stream_reset(31);
            let refused = || {
                matches!(
                    session.admit_tx(request(31, 1, 100, true)),
                    TxAdmission::SendFailed
                )
            };
            assert!(refused());

            let sent = session.take_due_resets();
            assert_eq!(
                sent,
                [StreamReset {
                    stream_id: 31,
                    resume_at: next
                }]
            );
            assert!(session.take_due_resets().is_empty(), "paced");
            std::thread::sleep(RESET_REPEAT + Duration::from_millis(20));
            assert_eq!(session.take_due_resets(), sent, "and repeated");

            let ack = |resume_at| StreamResetAck {
                stream_id: 31,
                resume_at,
            };
            session.on_stream_reset_ack(ack(next + 1));
            assert!(refused(), "an acknowledgement of something else");
            session.on_stream_reset_ack(ack(next));
            std::thread::sleep(RESET_REPEAT_MAX + Duration::from_millis(20));
            assert!(session.take_due_resets().is_empty(), "no more repeats");
            if resumes {
                let ticket = admit(&session, request(31, 1, 1000, true));
                assert_eq!(ticket.seq(), next, "the same sequence space");
            } else {
                assert!(refused(), "WIRE-12 stands for every other stream");
            }
        }
    }

    /// Giving up is only flagged on the stream, for the next tick to tell the
    /// peer. A close before that tick has to pass it on, also when everything
    /// sent was acknowledged.
    #[test]
    fn a_stream_closed_right_after_giving_up_still_owes_a_reset() {
        for told in [false, true] {
            let (session, _) = admission_session(34, true, 1000);
            assert!(session.abandon_stream_send(34));
            if told {
                assert_eq!(session.take_failed_stream_ids(), [34]);
            }
            session.close_stream(34);
            let owed: &[u64] = if told { &[] } else { &[34] };
            assert_eq!(session.take_receive_terminals(), owed, "told: {told}");
        }
    }

    /// A send that is cancelled after a reset named the sequences behind it:
    /// none is handed out a second time, as the receiver would take its packet
    /// for a repeat. That holds before and after the stream goes on, for a
    /// group, a fire-and-forget and a control send, and when the reset is for
    /// the receive half and the stream never stopped sending.
    #[test]
    fn a_send_cancelled_after_a_reset_hands_no_sequence_back() {
        for (reliable, control, fails, late) in [
            (true, false, true, false),
            (true, false, true, true),
            (true, true, true, false),
            (true, true, true, true),
            (true, false, false, false),
            (false, false, false, false),
            (false, true, false, false),
        ] {
            let case = format!("{reliable} {control} {fails} {late}");
            let (session, _) = admission_session(35, reliable, 1000);
            session.resume_after_reset(35);
            // The group's head was sent. Of a group, that commits the rest.
            let mut group = admit(&session, request(35, 3, 300, reliable));
            let most = crate::protocol::MAX_EVENT_SIZE;
            group.set_fragment_group(Bytes::from(vec![0; 20_000]), most, 1, None);
            let d = tx_descriptor(&group);
            group.commit(100, || d);
            let single = admit(&session, request(35, 1, 100, reliable));
            let debit = control.then(|| session.next_tx_seq_charged(35, 50));
            if fails {
                assert!(session.abandon_stream_send(35));
                assert_eq!(session.take_failed_stream_ids(), [35]);
                session.latch_send_failed(35);
            }
            session.begin_stream_reset(35);
            let resume_at = session.take_due_resets()[0].resume_at;
            assert_eq!(resume_at, 4 + u64::from(control));

            let cancel = || {
                drop(debit);
                drop(single);
                drop(group);
            };
            let acknowledge = || {
                session.on_stream_reset_ack(StreamResetAck {
                    stream_id: 35,
                    resume_at,
                });
            };
            if late {
                acknowledge();
                cancel();
            } else {
                cancel();
                acknowledge();
            }
            {
                let state = session.try_stream(35).unwrap();
                assert_eq!(state.current_tx_seq(), resume_at, "{case}");
                assert!(!state.try_rollback_tx_seq(resume_at - 1), "{case}");
                assert_eq!(state.tx_credit_remaining(), 1000, "{case}");
                assert_eq!(
                    state.with_reliability(|r| (r.has_outstanding(), r.retransmit_headroom())),
                    (false, reliable.then_some(SLOTS)),
                    "{case}: nothing is sent for them, and no slot stays taken"
                );
            }
            // Past the reset it is as ever.
            let next = admit(&session, request(35, 1, 100, reliable));
            assert_eq!(next.seq(), resume_at, "{case}");
            drop(next);
            assert_eq!(session.stream_reset(35).resume_at, resume_at, "{case}");
        }
    }

    /// When only the receive half ended, the send half goes on after the reset.
    /// The acknowledgement writes off what the reset gave up on, and nothing
    /// that was sent since: packets, slots and credit alike.
    #[test]
    fn what_is_sent_after_a_reset_outlives_its_acknowledgement() {
        for consumed_early in [0, 100] {
            let (session, _) = admission_session(37, true, 1000);
            session.resume_after_reset(37);
            let send = || {
                let mut ticket = admit(&session, request(37, 1, 100, true));
                let d = tx_descriptor(&ticket);
                ticket.commit(100, || d);
                ticket.first_seq()
            };
            let state = || session.try_stream(37).unwrap();
            let credit = || state().tx_credit_remaining();
            let grant = |consumed, ack_seq| {
                state().apply_grant(consumed, ack_seq);
                state().with_reliability(|r| r.on_ack(ack_seq, 6));
            };
            let waiting = || {
                let waiting = pending_descriptors(&session, 37);
                waiting.iter().map(|d| d.0).collect::<Vec<_>>()
            };

            assert_eq!([send(), send()], [0, 1]);
            let mut old = admit(&session, request(37, 1, 100, true));
            session.note_receive_terminal(37);
            for id in session.take_receive_terminals() {
                session.begin_stream_reset(id);
            }
            let resume_at = session.take_due_resets()[0].resume_at;
            assert_eq!([send(), send()], [resume_at, 4]);
            let mut new = admit(&session, request(37, 1, 100, true));
            // The first packet behind the reset overtook it, or did not.
            grant(consumed_early, 0);
            assert_eq!(credit(), 400 + consumed_early as u32);

            session.on_stream_reset_ack(StreamResetAck {
                stream_id: 37,
                resume_at,
            });
            assert_eq!(waiting(), [3, 4]);
            assert_eq!(credit(), 700, "3, 4 and 5 are on their way");
            assert_eq!(
                state().with_reliability(|r| r.retransmit_headroom()),
                Some(SLOTS - 4)
            );

            // The one below was still being sent: it is written off as well.
            let d = tx_descriptor(&old);
            old.commit(100, || d);
            assert_eq!(waiting(), [3, 4]);
            let d = tx_descriptor(&new);
            new.commit(100, || d);
            assert_eq!(waiting(), [3, 4, 5]);
            assert_eq!(
                state().with_reliability(|r| r.retransmit_headroom()),
                Some(SLOTS - 3)
            );

            grant(200, 5);
            assert_eq!(waiting(), [5]);
            assert!(credit() <= 900 && credit() >= 800);
            grant(300, 6);
            assert_eq!(
                (waiting(), credit()),
                (vec![], 1000),
                "all is accounted for"
            );
            assert_eq!(state().tx_overdraft(), 0);
            assert_eq!(state().tx_bytes_sent(), 600);
            assert_eq!(state().tx_written_off(), 300);
        }
    }

    /// The window full of what was sent after the reset and has arrived before
    /// its acknowledgement: no grant is to come, and sending goes on.
    #[test]
    fn a_window_that_filled_after_a_reset_opens_again() {
        let (session, _) = admission_session(38, true, 1000);
        session.resume_after_reset(38);
        let send = |bytes| {
            let mut ticket = admit(&session, request(38, 1, bytes, true));
            let d = tx_descriptor(&ticket);
            ticket.commit(bytes, || d);
        };
        send(500);
        session.begin_stream_reset(38);
        let resume_at = session.take_due_resets()[0].resume_at;
        send(500);
        {
            let state = session.try_stream(38).unwrap();
            state.apply_grant(500, 2);
            state.with_reliability(|r| r.on_ack(2, 2));
        }
        session.on_stream_reset_ack(StreamResetAck {
            stream_id: 38,
            resume_at,
        });
        send(1000);
    }

    /// A stream that was closed with packets unacknowledged and opened again: the
    /// reset is of its predecessor, and its acknowledgement opens this one.
    #[test]
    fn a_reset_of_a_closed_stream_opens_its_successor() {
        let (session, _) = admission_session(40, true, 20_000);
        let mut sent = admit(&session, request(40, 2, 15_000, true));
        for bytes in [10_000, 5_000] {
            let d = tx_descriptor(&sent);
            sent.commit(bytes, || d);
        }
        {
            let state = session.try_stream(40).unwrap();
            state.apply_grant(10_000, 1);
            state.with_reliability(|r| r.on_ack(1, 2));
        }
        session.close_stream(40);
        assert_eq!(session.take_receive_terminals(), [40]);
        session.begin_stream_reset(40);
        let resume_at = session.take_due_resets()[0].resume_at;
        session.open_stream_full(40, true, 1, 20_000);
        session.resume_after_reset(40);
        assert!(matches!(
            session.admit_tx(request(40, 1, 100, true)),
            TxAdmission::SendFailed
        ));
        session.on_stream_reset_ack(StreamResetAck {
            stream_id: 40,
            resume_at,
        });
        let mut next = admit(&session, request(40, 1, 100, true));
        assert_eq!(next.first_seq(), resume_at);
        let d = tx_descriptor(&next);
        next.commit(100, || d);
        let state = session.try_stream(40).unwrap();
        // The receiver kept its stream, and never got the 5,000.
        state.apply_grant(10_100, 3);
        assert_eq!(state.tx_credit_remaining(), 20_000);
    }

    /// A second reset takes the place of one not acknowledged yet, and only
    /// its own acknowledgement counts, for all that is below it.
    #[test]
    fn a_second_reset_before_the_first_is_acknowledged() {
        let (session, _) = admission_session(39, true, 1000);
        session.resume_after_reset(39);
        let send = || {
            let mut ticket = admit(&session, request(39, 1, 100, true));
            let d = tx_descriptor(&ticket);
            ticket.commit(100, || d);
        };
        let ack = |resume_at| {
            session.on_stream_reset_ack(StreamResetAck {
                stream_id: 39,
                resume_at,
            });
            let state = session.try_stream(39).unwrap();
            (
                pending_descriptors(&session, 39).len(),
                state.tx_credit_remaining(),
            )
        };
        send();
        session.begin_stream_reset(39);
        send();
        // Given up on purpose, and the tick has not said so yet.
        assert!(session.abandon_stream_send(39));
        assert_eq!(ack(1), (1, 900));
        assert!(matches!(
            session.admit_tx(request(39, 1, 100, true)),
            TxAdmission::SendFailed
        ));
        assert_eq!(session.take_failed_stream_ids(), [39], "still to be told");
        session.latch_send_failed(39);
        session.begin_stream_reset(39);
        session.begin_stream_reset(39);
        assert_eq!(ack(1), (1, 900), "the old one says nothing of the new");
        assert_eq!(ack(2), (0, 1000));
        send();

        // The receiver's side: a late copy of the first is no news after the
        // second, and changes nothing.
        let (session, _) = admission_session(39, true, 1000);
        let reset = |resume_at| {
            session.apply_stream_reset(StreamReset {
                stream_id: 39,
                resume_at,
            })
        };
        assert!(reset(1) && reset(2));
        assert!(session.latch_recv_failed(39));
        assert!(!reset(1) && !reset(2));
        assert!(session.is_recv_failed(39), "it failed after them");
        assert!(reset(3) && !session.is_recv_failed(39));
        let acks: Vec<u64> = session
            .take_reset_acks()
            .iter()
            .map(|a| a.resume_at)
            .collect();
        assert_eq!(acks, [1, 2, 3], "each is acknowledged");
    }

    /// Nor is a sequence that the peer says it has, sent or not: the packet
    /// that got it next would count as delivered.
    #[test]
    fn an_acknowledged_sequence_is_not_handed_back() {
        for ranges in [false, true] {
            let (session, _) = admission_session(36, true, 1000);
            let cancelled = admit(&session, request(36, 2, 200, true));
            {
                let state = session.try_stream(36).unwrap();
                let next = state.current_tx_seq();
                assert!(state.with_reliability(|r| match ranges {
                    true => r.on_ack_ranges(0, &[(1, 2)], next),
                    false => r.on_ack(2, next),
                }));
            }
            drop(cancelled);
            let mut next = admit(&session, request(36, 1, 100, true));
            assert_eq!(next.seq(), 2);
            let d = tx_descriptor(&next);
            next.commit(100, || d);
            let state = session.try_stream(36).unwrap();
            assert!(state.with_reliability(|r| r.has_pending()));
        }
    }

    /// Requests nobody waits for are not sent again, and nothing waits for them:
    /// neither what arrived behind them, which is delivered, nor what comes
    /// next. What is still wanted is repaired as ever.
    #[test]
    fn what_is_withdrawn_is_skipped_and_the_rest_delivered() {
        const ID: u64 = 41;
        let (sender, _) = admission_session(ID, true, 10_000);
        let (receiver, _) = admission_session(ID, true, 10_000);
        let events: Vec<_> = (0..7_u8).map(|n| Bytes::from(vec![n; 100])).collect();
        for event in &events {
            let mut ticket = admit(&sender, request(ID, 1, 100, true));
            let descriptor = Arc::new(RetransmitDescriptor {
                events: vec![event.clone()],
                ..(*tx_descriptor(&ticket)).clone()
            });
            ticket.commit(100, || descriptor);
        }
        let withdraw = |n: usize| sender.withdraw(ID, &events[n], Bytes::from(vec![n as u8]));
        assert!(withdraw(2));
        assert!(sender.take_due_skips().is_empty(), "it may still arrive");

        // Only 0 and 3 do.
        let arrives = |seq: u64| {
            let state = receiver.get_or_create_stream_for_packet(ID, true, None);
            let took = state.with_reliability(|r| r.on_receive(seq));
            let behind_a_gap = seq >= state.with_reliability(|r| r.rx_ack_seq());
            let lifetime = StreamLifetime {
                session_id: receiver.session_id(),
                epoch: state.epoch(),
            };
            drop(state);
            if took && behind_a_gap {
                let mut frame = held_frame(100);
                frame.parsed.header.sequence = seq;
                assert!(receiver.hold_in_order_frame(ID, seq, lifetime, frame));
            }
            took
        };
        let acknowledge = |ack_seq: u64| {
            let state = sender.try_stream(ID).unwrap();
            state.with_reliability(|r| r.on_ack(ack_seq, state.current_tx_seq()));
            drop(state);
            sender.take_after_skip(ID)
        };
        assert!(arrives(0) && arrives(3));
        assert!(acknowledge(1).is_empty());
        let state = sender.try_stream(ID).unwrap();
        state.with_reliability(|r| r.on_ack_ranges(1, &[(3, 4)], 7));
        drop(state);

        std::thread::sleep(ReliableStream::UNKNOWN_PATH_RTO + Duration::from_millis(20));
        assert!(!withdraw(0), "it arrived");
        assert!(!sender.withdraw(ID, &Bytes::from(vec![1; 100]), Bytes::new()));
        assert!(sender.take_due_skips().is_empty(), "1 is still wanted");
        assert!(withdraw(1) && withdraw(4));
        let skip = StreamReset {
            stream_id: ID,
            resume_at: 5,
        };
        assert_eq!(sender.take_due_skips(), [skip]);
        assert!(sender.take_due_skips().is_empty(), "paced");
        let nack = |next_expected| StreamNack {
            stream_id: ID,
            next_expected,
            missing_bitmap: 0,
        };
        assert_eq!(sender.skip_for_nack(&nack(1)), Some(skip));
        assert_eq!(sender.skip_for_nack(&nack(5)), None);
        let again: Vec<_> = sender.collect_timed_out_retransmits();
        let again: Vec<_> = again.iter().map(|d| d.seq).collect();
        assert_eq!(again, [5, 6], "and nothing that was withdrawn");

        let delivered = || {
            std::iter::from_fn(|| receiver.take_in_order_frame(ID))
                .map(|frame| frame.parsed.header.sequence)
                .collect::<Vec<_>>()
        };
        assert!(delivered().is_empty());
        for _ in 0..2 {
            // A repeat is acknowledged as well.
            let (_, ack_seq) = receiver.apply_stream_skip(skip).expect("it goes on");
            assert_eq!(NamedSeq::decode(ack_seq).seq, 5);
        }
        assert_eq!(delivered(), [3]);
        assert!(!arrives(2), "late, and nobody waits for it");
        assert!(arrives(5));

        let then: Vec<_> = acknowledge(6).iter().map(|then| then[0]).collect();
        assert_eq!(then, [2, 1, 4], "in the order they were given up on");
        assert!(sender.take_due_skips().is_empty());

        // One that arrived after all needs no skip, and what was to follow it
        // goes out as soon as that is known.
        assert!(withdraw(6));
        assert_eq!(acknowledge(7), [Bytes::from(vec![6_u8])]);
        assert!(sender.take_due_skips().is_empty());

        // A stream the receiver never saw begins behind what is skipped.
        let all_lost = StreamReset {
            stream_id: ID + 1,
            resume_at: 3,
        };
        assert!(receiver.apply_stream_skip(all_lost).is_some());
        let state = receiver.try_stream(ID + 1).unwrap();
        assert_eq!(state.with_reliability(|r| r.rx_ack_seq()), 3);
    }

    /// The receiving side: a reset moves the cursor, a repeat is acknowledged
    /// and changes nothing, and what the sender sent before it is a duplicate.
    #[test]
    fn a_reset_is_applied_once_and_acknowledged_every_time() {
        let (session, _) = admission_session(32, true, 1000);
        let reset = |resume_at| StreamReset {
            stream_id: 32,
            resume_at,
        };
        let acked = |session: &NetSession| {
            let acks = session.take_reset_acks();
            acks.iter().map(|ack| ack.resume_at).collect::<Vec<_>>()
        };
        assert!(session.apply_stream_reset(reset(5)));
        assert_eq!(acked(&session), [5]);
        let cursor = || {
            session
                .try_stream(32)
                .unwrap()
                .with_reliability(|r| r.rx_ack_seq())
        };
        assert_eq!(cursor(), 5);

        let accepts = |seq| {
            session
                .try_stream(32)
                .unwrap()
                .with_reliability(|r| r.on_receive(seq))
        };
        assert!(!accepts(4), "late, from before the reset");
        assert!(accepts(5));
        assert!(!session.apply_stream_reset(reset(5)), "a repeat");
        assert_eq!(acked(&session), [5], "is acknowledged");
        assert_eq!(cursor(), 6, "and moves nothing back");

        // All that was sent arrived, and the sender gave up all the same.
        assert!(session.apply_stream_reset(reset(6)), "still news");
        // On a stream this side has never seen, everything was lost.
        assert!(session.apply_stream_reset(StreamReset {
            stream_id: 33,
            resume_at: 9
        }));
    }

    /// Finding 15: a boundary or a reset near `u64::MAX` neither moves a stream
    /// nor stops it, and a sender without sequences left is refused.
    #[test]
    fn a_stream_does_not_go_past_the_last_sequence() {
        const END: u64 = ReliableStream::SEQUENCE_END;
        let (session, _) = admission_session(34, true, 1000);
        let receive = |id, seq, boundary| {
            let stream = session.get_or_create_stream_for_packet(id, true, boundary);
            stream.with_reliability(|r| (r.on_receive(seq), r.rx_ack_seq()))
        };
        for (id, beyond) in [(40, END), (41, END + 9), (42, u64::MAX)] {
            assert_eq!(receive(id, beyond, Some(beyond)), (false, 0));
            assert!(session.try_stream(id).unwrap().reliable_mode());
            assert_eq!(receive(id, 0, None), (true, 1));
            // The boundary its sender really has still counts.
            assert_eq!(receive(id, 7, Some(7)), (true, 8));
        }
        for beyond in [END + 1, u64::MAX] {
            assert!(!session.apply_stream_reset(StreamReset {
                stream_id: 40,
                resume_at: beyond,
            }));
        }
        assert!(session.take_reset_acks().is_empty());
        assert_eq!(receive(40, 8, None), (true, 9), "it goes on");
        assert_eq!(receive(43, END - 1, Some(END - 1)), (true, END));
        assert_eq!(receive(43, END, None), (false, END));

        let sender = |next| {
            let state = session.try_stream(34).unwrap();
            state.tx_seq.store(next, Ordering::Release);
        };
        sender(END - 2);
        assert!(matches!(
            session.admit_tx(request(34, 3, 1, true)),
            TxAdmission::SendFailed
        ));
        let last = admit(&session, request(34, 2, 1, true));
        assert_eq!(last.first_seq(), END - 2);
        assert!(matches!(
            session.admit_tx(request(34, 1, 1, false)),
            TxAdmission::SendFailed
        ));
        assert_eq!(session.stream_reset(34).resume_at, END);
    }

    /// R5-N1 / R4-1 (send side): one send owns a CONTIGUOUS sequence range,
    /// the boundary is stated by the lowest reliable sequence, and no refusal
    /// consumes anything.
    #[test]
    fn an_admission_owns_its_range_and_a_refusal_consumes_nothing() {
        let (session, epoch) = admission_session(11, true, 64);
        let sid = session.session_id();
        let at = |session_id, epoch| Some(StreamLifetime { session_id, epoch });

        let mut req = request(11, 3, 1, true);
        req.lifetime = at(sid ^ 1, epoch);
        assert!(matches!(
            session.admit_tx(req),
            TxAdmission::SessionSuperseded
        ));
        let mut req = request(11, 3, 1, true);
        req.lifetime = at(sid, epoch + 1);
        assert!(matches!(session.admit_tx(req), TxAdmission::StreamClosed));
        assert!(matches!(
            session.admit_tx(request(404, 3, 1, true)),
            TxAdmission::StreamClosed
        ));
        assert!(matches!(
            session.admit_tx(request(11, 1, 65, true)),
            TxAdmission::WindowFull
        ));
        assert!(matches!(
            session.admit_tx(request(11, SLOTS as u32 + 1, 1, true)),
            TxAdmission::DescriptorsFull
        ));
        {
            let state = session.try_stream(11).expect("stream");
            assert_eq!(state.current_tx_seq(), 0, "no refusal burned a sequence");
            assert_eq!(state.tx_credit_remaining(), 64);
            assert!(!state.tx_promoted(), "no refusal claimed the boundary");
            assert_eq!(
                state.with_reliability(|r| r.retransmit_headroom()),
                Some(SLOTS),
                "no refusal kept a retransmit slot"
            );
        }

        let group = admit(&session, request(11, 3, 30, true));
        assert_eq!(group.first_seq(), 0);
        assert!(group.flags().contains(PacketFlags::MODE_BOUNDARY));
        assert_eq!(
            session.try_stream(11).unwrap().tx_credit_remaining(),
            34,
            "the whole group's bytes are charged once"
        );
        // The next send starts past the WHOLE group and cannot restate the
        // boundary.
        let second = admit(&session, request(11, 2, 10, true));
        assert_eq!(second.first_seq(), 3);
        assert!(!second.flags().contains(PacketFlags::MODE_BOUNDARY));

        // Neither reached the wire: everything comes back, newest first.
        drop(second);
        drop(group);
        let state = session.try_stream(11).unwrap();
        assert_eq!(state.tx_credit_remaining(), 64);
        assert_eq!(state.current_tx_seq(), 0);
        assert_eq!(
            state.with_reliability(|r| r.retransmit_headroom()),
            Some(SLOTS)
        );
    }

    /// RPC-05 — under concurrent first reliable and fire-and-forget
    /// admissions, the boundary is the LOWEST reliable sequence, exactly one
    /// admission states it, and nothing above it is fire-and-forget.
    #[test]
    fn rpc05_the_boundary_is_the_lowest_reliable_sequence() {
        for round in 0..300u64 {
            let (session, _) = admission_session(round, true, 1 << 20);
            let barrier = std::sync::Barrier::new(6);
            let admitted: Vec<(u64, bool, bool)> = std::thread::scope(|scope| {
                let handles: Vec<_> = (0..6)
                    .map(|i| {
                        let (session, barrier) = (&session, &barrier);
                        scope.spawn(move || {
                            barrier.wait();
                            let mut mine = Vec::new();
                            for _ in 0..4 {
                                let mut t = admit(session, request(round, 1, 1, i % 2 == 0));
                                mine.push((
                                    t.seq(),
                                    t.reliable(),
                                    t.flags().contains(PacketFlags::MODE_BOUNDARY),
                                ));
                                let d = tx_descriptor(&t);
                                t.commit(1, || d);
                            }
                            mine
                        })
                    })
                    .collect();
                handles
                    .into_iter()
                    .flat_map(|h| h.join().unwrap())
                    .collect()
            });
            let lowest = admitted.iter().filter(|a| a.1).map(|a| a.0).min().unwrap();
            let stated: Vec<u64> = admitted.iter().filter(|a| a.2).map(|a| a.0).collect();
            assert_eq!(stated, vec![lowest], "round {round}: {admitted:?}");
            assert!(
                admitted.iter().all(|a| a.1 || a.0 < lowest),
                "round {round}: fire-and-forget above the boundary: {admitted:?}"
            );
        }
    }

    /// RPC-06 — a call's retransmit slots are held from the moment it is
    /// admitted, drawn down by its packets, and returned when it ends.
    #[test]
    fn rpc06_call_reservations_are_held_drawn_and_returned() {
        const HALF: usize = SLOTS / 2;
        let (session, epoch) = admission_session(7, true, 0);
        let lifetime = StreamLifetime {
            session_id: session.session_id(),
            epoch,
        };
        let headroom = || {
            session
                .try_stream(7)
                .unwrap()
                .with_reliability(|r| r.retransmit_headroom())
                .unwrap()
        };
        let mut call = session
            .reserve_tx_call(7, lifetime, HALF as u32 + 1, true)
            .expect("one more than half");
        assert!(matches!(
            session.reserve_tx_call(7, lifetime, HALF as u32 + 1, true),
            Err(TxAdmission::DescriptorsFull)
        ));
        assert_eq!(headroom(), HALF - 1);
        for _ in 0..3 {
            let mut req = request(7, 1, 1, true);
            req.reservation = Some(&mut call);
            let mut ticket = admit(&session, req);
            let d = tx_descriptor(&ticket);
            ticket.commit(1, || d);
        }
        assert_eq!(headroom(), HALF - 1, "packets draw on the call's own slots");
        drop(call);
        assert_eq!(headroom(), SLOTS - 3, "the undrawn ones came back");
        // A call still in progress is owed to the peer: closing the stream
        // under it latches the id (RPC-04), and its reservation, dropped
        // afterwards, touches nothing.
        let in_progress = session.reserve_tx_call(7, lifetime, 4, true).unwrap();
        session
            .try_stream(7)
            .unwrap()
            .with_reliability(|r| r.on_ack(3, 3));
        session.close_stream(7);
        assert!(session.is_send_failed(7));
        drop(in_progress);
    }

    /// WIRE-14 — admissions count against the congestion window before they
    /// are on the wire, whichever stream they are of, and a group takes its
    /// room packet by packet.
    #[test]
    fn wire14_admissions_count_against_the_sessions_congestion_window() {
        const PACKET: u32 = 8192;
        let (session, _) = admission_session(8, true, 1 << 20);
        session.open_stream_full(9, true, 1, 1 << 20);
        let held: Vec<_> = (0..31)
            .map(|_| admit(&session, request(8, 1, PACKET, true)))
            .collect();
        let mut group = admit(&session, request(9, 3, 3 * PACKET, true));
        assert!(group.try_clear(PACKET), "admitted with it");
        for id in [8, 9] {
            assert!(matches!(
                session.admit_tx(request(id, 1, PACKET, true)),
                TxAdmission::CongestionFull
            ));
        }
        let state = session.try_stream(8).unwrap();
        assert_eq!(state.tx_credit_remaining(), (1 << 20) - 31 * PACKET);
        drop(state);
        let d = tx_descriptor(&group);
        group.commit(PACKET, || d);
        // The descriptor is empty, so the packet that went is small.
        assert!(group.try_clear(PACKET));
        let d = tx_descriptor(&group);
        group.commit(PACKET, || d);
        let mut ungated = request(8, 1, 2 * PACKET, true);
        ungated.congestion = Congestion::Exempt;
        let ungated = admit(&session, ungated);
        assert!(group.try_clear(PACKET), "it counts once it is sent");
        drop((group, ungated));
        held.into_iter().rev().for_each(drop);
        let small = u64::from(FILLER_WIRE_BYTES);
        assert_eq!(session.path.in_flight(), 2 * small, "the rest was not sent");
        session.close_stream(9);
        assert_eq!(session.path.in_flight(), 0);
    }

    /// A send that takes its room for all packets at once is refused whole, or
    /// is not held up halfway.
    #[test]
    fn a_send_of_several_packets_can_be_cleared_as_one() {
        const PACKET: u32 = 8192;
        let (session, _) = admission_session(8, true, 1 << 20);
        session.open_stream_full(9, true, 1, 1 << 20);
        let several = || {
            let mut several = request(9, 3, 3 * PACKET, true);
            several.congestion = Congestion::AllPackets;
            session.admit_tx(several)
        };
        let mut held: Vec<_> = (0..31)
            .map(|_| admit(&session, request(8, 1, PACKET, true)))
            .collect();
        let TxAdmission::Admitted(mut first) = several() else {
            panic!("there is room for a packet");
        };
        assert_eq!(session.path.in_flight(), u64::from(34 * PACKET));
        assert!(matches!(several(), TxAdmission::CongestionFull));
        let state = session.try_stream(9).unwrap();
        assert_eq!(state.tx_credit_remaining(), (1 << 20) - 3 * PACKET);
        drop(state);
        for sent in 1..=3u32 {
            assert!(first.try_clear(PACKET), "packet {sent} waits for nothing");
            let d = tx_descriptor(&first);
            first.commit(PACKET, || d);
            // What went is as small as its empty descriptor.
            let in_flight = (34 - sent) * PACKET + sent * FILLER_WIRE_BYTES;
            assert_eq!(session.path.in_flight(), u64::from(in_flight));
        }
        // The newest first: one with later ones on its stream leaves a filler.
        (0..11).for_each(|_| drop(held.pop()));
        let TxAdmission::Admitted(second) = several() else {
            panic!("there is room again");
        };
        drop(second);
        held.into_iter().rev().for_each(drop);
        let sent = u64::from(3 * FILLER_WIRE_BYTES);
        assert_eq!(session.path.in_flight(), sent, "the rest came back");
    }

    /// WIRE-06 — the boundary is the stream's, not the call's: if the packet
    /// that held it is rolled back, the next admission of that sequence
    /// states it, even one that only asked for fire-and-forget.
    #[test]
    fn wire06_a_rolled_back_boundary_is_restated_by_whoever_gets_its_sequence() {
        let (session, _) = admission_session(9, true, 1 << 20);
        let mut prefix = admit(&session, request(9, 1, 1, false));
        assert!(!prefix.reliable());
        prefix.commit(1, || unreachable!("fire-and-forget keeps no descriptor"));
        let refused = admit(&session, request(9, 1, 1, true));
        assert_eq!(refused.seq(), 1);
        drop(refused);
        let next = admit(&session, request(9, 1, 1, false));
        assert_eq!(next.seq(), 1);
        assert!(next
            .flags()
            .contains(PacketFlags::RELIABLE.with(PacketFlags::MODE_BOUNDARY)));
    }

    /// A batch is not held back by credit, so it is by what is unacknowledged:
    /// 1 MiB on a stream with the default window, in packets of any size.
    #[test]
    fn a_batch_is_refused_past_what_may_be_unacknowledged() {
        for bytes in [8_192u32, 1_232] {
            let (session, _) = admission_session(14, true, DEFAULT_STREAM_WINDOW_BYTES);
            let events = vec![Bytes::from(vec![0; bytes as usize - 88])];
            let mut sent = 0;
            loop {
                let mut batch = request(14, 1, bytes, true);
                batch.credit = CreditMode::Unconditional;
                batch.congestion = Congestion::Exempt;
                match session.admit_tx(batch) {
                    TxAdmission::Admitted(mut ticket) => {
                        let mut d = (*tx_descriptor(&ticket)).clone();
                        d.events = events.clone();
                        ticket.commit(bytes, || Arc::new(d));
                    }
                    TxAdmission::DescriptorsFull => break,
                    other => panic!("{other:?}"),
                }
                sent += bytes;
            }
            assert!(sent <= 1 << 20 && sent + bytes > 1 << 20, "{sent}");
            let state = session.try_stream(14).unwrap();
            let slots = state.with_reliability(|r| r.retransmit_headroom());
            assert_eq!(slots, Some(SLOTS - (sent / bytes) as usize), "all are kept");
        }
    }

    /// WIRE-08 (the ledger half) — a group abandoned after its head refunds
    /// only the pieces that were never sent.
    #[test]
    fn wire08_an_abandoned_group_keeps_its_delivered_bytes_charged() {
        let (session, _) = admission_session(10, true, 1000);
        let mut group = admit(&session, request(10, 3, 300, true));
        let d = tx_descriptor(&group);
        group.commit(100, || d);
        drop(group);
        let state = session.try_stream(10).unwrap();
        assert_eq!(state.tx_credit_remaining(), 900);
        assert_eq!(state.current_tx_seq(), 1, "the unsent tail was reclaimed");
        assert_eq!(
            state.with_reliability(|r| r.retransmit_headroom()),
            Some(SLOTS - 1)
        );
    }

    /// Streams of one session share the retransmit timeout their path needs,
    /// however the stream came to be reliable.
    #[test]
    fn a_streams_learned_rto_reaches_the_sessions_other_streams() {
        let peer = PeerAddr::Udp("127.0.0.1:9000".parse().unwrap());
        let session = NetSession::new(test_keys(), peer, 4, false);
        session.open_stream_full(1, true, 1, 0);
        let learned = std::time::Duration::from_millis(900);
        session.path.measure(learned);
        session.open_stream_full(2, true, 1, 0);
        session.get_or_create_stream_for_packet(3, false, None);
        session.get_or_create_stream_for_packet(3, true, Some(0));
        for id in [1, 2, 3] {
            let state = session.try_stream(id).unwrap();
            state.with_reliability(|r| {
                r.on_send(Arc::new(RetransmitDescriptor {
                    seq: 0,
                    stream_id: id,
                    events: vec![Bytes::from_static(b"x")],
                    flags: crate::protocol::PacketFlags::RELIABLE,
                    fragment: None,
                    header: None,
                }))
            });
        }
        std::thread::sleep(std::time::Duration::from_millis(450));
        let due = session.collect_timed_out_retransmits();
        let due: Vec<u64> = due.iter().map(|d| d.stream_id).collect();
        assert_eq!(due, [1], "only the stream from before it was learned");
    }

    fn pending_descriptors(session: &NetSession, stream_id: u64) -> Vec<(u64, usize, bool)> {
        let state = session.try_stream(stream_id).unwrap();
        let mut nack = Vec::new();
        state.with_reliability(|r| {
            for d in r.get_timed_out_for_test() {
                nack.push((d.seq, d.events.len(), d.fragment.is_some()));
            }
        });
        nack
    }

    /// WIRE-07 — a reliable position that cannot be reclaimed is settled
    /// as a FILLER: an event-less descriptor with the position's flags, in
    /// the slot the admission reserved, charged its own size. Pre-fix it was
    /// a hole above the boundary that no descriptor could fill.
    #[test]
    fn wire07_an_unreclaimable_reliable_position_becomes_a_filler() {
        let (session, _) = admission_session(12, true, 1000);
        let cancelled = admit(&session, request(12, 1, 100, true));
        let mut later = admit(&session, request(12, 1, 100, true));
        let d = tx_descriptor(&later);
        later.commit(100, || d);
        drop(cancelled);
        let state = session.try_stream(12).unwrap();
        assert_eq!(state.current_tx_seq(), 2, "sequence 0 is below a live one");
        assert_eq!(
            state.tx_credit_remaining(),
            1000 - 100 - FILLER_WIRE_BYTES,
            "the cancelled send's bytes came back; the filler is charged"
        );
        assert_eq!(
            state.with_reliability(|r| r.retransmit_headroom()),
            Some(SLOTS - 2)
        );
        drop(state);
        assert_eq!(
            pending_descriptors(&session, 12),
            vec![(0, 0, false), (1, 0, false)],
            "the filler for sequence 0 is registered, before the later send"
        );
    }

    /// The filler is the boundary statement too, if the cancelled send held
    /// it.
    #[test]
    fn wire07_a_filler_at_the_boundary_states_it() {
        let (session, _) = admission_session(13, true, 1 << 20);
        let cancelled = admit(&session, request(13, 1, 1, true));
        let _later = admit(&session, request(13, 1, 1, true));
        drop(cancelled);
        let state = session.try_stream(13).unwrap();
        let flags = state.with_reliability(|r| {
            r.get_timed_out_for_test()
                .into_iter()
                .find(|d| d.seq == 0)
                .map(|d| d.flags)
        });
        assert_eq!(
            flags,
            Some(PacketFlags::RELIABLE.with(PacketFlags::MODE_BOUNDARY))
        );
    }

    /// A fire-and-forget position never becomes a filler: it promised
    /// nothing.
    #[test]
    fn wire07_fire_and_forget_positions_are_not_filled() {
        let (session, _) = admission_session(14, false, 1000);
        let cancelled = admit(&session, request(14, 1, 100, false));
        let _later = admit(&session, request(14, 1, 100, false));
        drop(cancelled);
        let state = session.try_stream(14).unwrap();
        assert_eq!(state.tx_credit_remaining(), 900);
        assert!(!state.with_reliability(|r| r.has_pending()));
    }

    /// WIRE-08 — a reliable fragment group abandoned after its head is
    /// completed by retransmit: its unsent pieces are registered as they
    /// are, and their bytes stay charged. Pre-fix the drop refunded the
    /// whole group, delivered prefix included, and the group was broken.
    #[test]
    fn wire08_a_group_abandoned_after_its_head_is_completed_by_retransmit() {
        let (session, _) = admission_session(15, true, 1 << 20);
        let event = Bytes::from(vec![7u8; crate::protocol::MAX_EVENT_SIZE * 2 + 10]);
        let mut group = admit(&session, request(15, 3, 300, true));
        let most = crate::protocol::MAX_EVENT_SIZE;
        group.set_fragment_group(event.clone(), most, 9, None);
        let (head, stamp) = fragment_piece(&event, most, 9, 0);
        let flags = group.flags();
        group.commit(100, || {
            Arc::new(RetransmitDescriptor {
                seq: 0,
                stream_id: 15,
                events: vec![head],
                flags,
                fragment: Some(stamp),
                header: None,
            })
        });
        drop(group);
        let state = session.try_stream(15).unwrap();
        assert_eq!(state.tx_credit_remaining(), (1 << 20) - 300);
        assert_eq!(state.current_tx_seq(), 3);
        drop(state);
        assert_eq!(
            pending_descriptors(&session, 15),
            vec![(0, 1, true), (1, 1, true), (2, 1, true)]
        );
        let tail = session.try_stream(15).unwrap().with_reliability(|r| {
            r.get_timed_out_for_test()
                .into_iter()
                .map(|d| d.fragment.unwrap().frag_flags)
                .collect::<Vec<_>>()
        });
        use crate::protocol::{FRAG_FRAGMENTED, FRAG_LAST};
        assert_eq!(
            tail,
            vec![
                FRAG_FRAGMENTED,
                FRAG_FRAGMENTED,
                FRAG_FRAGMENTED | FRAG_LAST
            ]
        );
    }

    /// RPC-04 — a successor continues its closed predecessor's sequence
    /// space and ledger; a late grant from the predecessor (an ack below
    /// the successor's first sequence) is not mistaken for a fresh receiver,
    /// and the first grant that names the successor decides.
    #[test]
    fn rpc04_a_successor_continues_and_resolves_its_ledger() {
        let (session, _) = admission_session(16, true, 100_000);
        {
            let mut t = admit(&session, request(16, 1, 20_000, true));
            let d = tx_descriptor(&t);
            t.commit(20_000, || d);
        }
        let state = session.try_stream(16).unwrap();
        state.apply_authoritative_grant(20_000);
        state.with_reliability(|r| r.on_ack(1, 1));
        drop(state);
        session.close_stream(16);
        session.open_stream_full(16, true, 1, 100_000);
        let state = session.try_stream(16).unwrap();
        assert_eq!(state.current_tx_seq(), 1, "the sequence space continues");
        assert_eq!(
            state.tx_credit_remaining(),
            19_999,
            "fewer than the carried consumed total may go in flight"
        );
        // A late grant for the predecessor: ignored.
        state.apply_grant(20_000, 1);
        assert_eq!(state.tx_credit_remaining(), 19_999);
        drop(state);
        {
            let mut t = admit(&session, request(16, 1, 100, true));
            let d = tx_descriptor(&t);
            t.commit(100, || d);
        }
        let state = session.try_stream(16).unwrap();
        // A fresh receiver: its total (100) is below the carried 20 000.
        state.apply_grant(100, 2);
        assert_eq!(state.tx_bytes_sent(), 100, "rebased onto its own bytes");
        assert_eq!(state.tx_credit_remaining(), 100_000, "and fully open");
    }

    /// RPC-04 — a receiver that kept its stream reports at or above the
    /// carried total: the carried ledger stands and the withheld credit
    /// comes back.
    #[test]
    fn rpc04_a_kept_receiver_restores_the_withheld_credit() {
        let (session, _) = admission_session(17, true, 100_000);
        {
            let mut t = admit(&session, request(17, 1, 20_000, true));
            let d = tx_descriptor(&t);
            t.commit(20_000, || d);
        }
        session
            .try_stream(17)
            .unwrap()
            .apply_authoritative_grant(20_000);
        session.close_stream(17);
        session.open_stream_full(17, true, 1, 100_000);
        let state = session.try_stream(17).unwrap();
        state.apply_grant(20_000, 2);
        assert_eq!(state.tx_credit_remaining(), 100_000);
        assert_eq!(state.tx_bytes_sent(), 20_000);
    }

    /// WIRE-12 — the latch: admission refuses, and the consumer is told
    /// once.
    #[test]
    fn wire12_a_latched_send_half_admits_nothing() {
        let (session, _) = admission_session(18, true, 1000);
        assert!(session.latch_send_failed(18));
        assert!(!session.latch_send_failed(18), "latched once");
        assert!(matches!(
            session.admit_tx(request(18, 1, 1, false)),
            TxAdmission::SendFailed
        ));
        assert_eq!(
            session.take_stream_terminals(),
            vec![(18, StreamTerminalCause::SendFailed)]
        );
        assert!(session.take_stream_terminals().is_empty());
    }

    /// RPC-04 — an admission that has not committed yet is still owed to the
    /// peer: closing the stream under it latches the id, as unacknowledged
    /// data does.
    #[test]
    fn rpc04_a_close_under_an_uncommitted_admission_latches() {
        let (session, _) = admission_session(19, true, 1 << 20);
        let in_flight = admit(&session, request(19, 1, 1, true));
        session.close_stream(19);
        drop(in_flight);
        assert!(session.is_send_failed(19));
    }

    /// Both ends of one real handshake, as sessions.
    fn session_pair() -> (NetSession, NetSession) {
        let addr = PeerAddr::Udp("127.0.0.1:9999".parse().unwrap());
        let (initiator, responder) = finished_handshakes();
        let (ik, ih) = initiator.into_session_keys_with_binding().unwrap();
        let (rk, rh) = responder.into_session_keys_with_binding().unwrap();
        (
            NetSession::with_binding(ik, ih, addr, 4, false),
            NetSession::with_binding(rk, rh, addr, 4, false),
        )
    }

    /// What a reset gave up on is written off on every stream whose
    /// send half goes on, marked to resume or not, and before it is marked. One
    /// that failed and is not marked stays as it is.
    #[test]
    fn an_acknowledged_reset_gives_back_credit_unless_the_stream_failed() {
        for (marked, fails, credit) in [
            (true, false, 1000),
            (false, false, 1000),
            (true, true, 1000),
            (false, true, 600),
        ] {
            let (session, _) = admission_session(41, true, 1000);
            let send = || {
                let mut ticket = admit(&session, request(41, 1, 400, true));
                let d = tx_descriptor(&ticket);
                ticket.commit(400, || d);
            };
            send(); // lost
            if marked {
                session.resume_after_reset(41);
            }
            session.note_receive_terminal(41);
            for id in session.take_receive_terminals() {
                session.begin_stream_reset(id);
            }
            let resume_at = session.take_due_resets()[0].resume_at;
            let ack = StreamResetAck {
                stream_id: 41,
                resume_at,
            };
            if fails {
                // After the reset, which the tick has not told of yet.
                session.latch_send_failed(41);
            }
            session.on_stream_reset_ack(ack);
            session.on_stream_reset_ack(ack);
            let left = || {
                let state = session.try_stream(41).unwrap();
                (state.tx_credit_remaining(), state.tx_written_off())
            };
            assert_eq!(
                left(),
                (credit, u64::from(credit - 600)),
                "{marked} {fails}"
            );
            assert_eq!(session.is_send_failed(41), fails && !marked);
            if fails && !marked {
                assert_eq!(pending_descriptors(&session, 41).len(), 1);
                // It goes on if it is marked now.
                session.resume_after_reset(41);
                assert!(!session.is_send_failed(41));
                assert_eq!(left(), (1000, 400));
            }
            // This one arrives, and the ledger is even.
            send();
            let state = session.try_stream(41).unwrap();
            state.apply_grant(400, 2);
            state.with_reliability(|r| r.on_ack(2, 2));
            assert_eq!(left(), (1000, 400));
        }
    }

    /// The same if the failure is not latched yet: the tick has still to tell of
    /// it, and to send the reset that is about it.
    #[test]
    fn a_failure_not_told_yet_keeps_an_unmarked_stream_as_it_is() {
        let (session, _) = admission_session(42, true, 1000);
        let mut ticket = admit(&session, request(42, 1, 400, true));
        let d = tx_descriptor(&ticket);
        ticket.commit(400, || d);
        session.begin_stream_reset(42);
        let resume_at = session.take_due_resets()[0].resume_at;
        assert!(session.abandon_stream_send(42));
        session.on_stream_reset_ack(StreamResetAck {
            stream_id: 42,
            resume_at,
        });
        let credit = session.try_stream(42).unwrap().tx_credit_remaining();
        assert_eq!(credit, 600);
        assert_eq!(pending_descriptors(&session, 42).len(), 1);
        assert_eq!(session.take_failed_stream_ids(), [42]);
    }

    /// The acknowledgement can come while the stream is closed: what was lost
    /// is carried over, and written off once the receiver has all there is.
    #[test]
    fn what_a_closed_stream_lost_does_not_narrow_its_successor() {
        let (session, _) = admission_session(43, true, 20_000);
        let send = |bytes| {
            let mut ticket = admit(&session, request(43, 1, bytes, true));
            let d = tx_descriptor(&ticket);
            ticket.commit(bytes, || d);
        };
        let grant = |consumed, ack| {
            let state = session.try_stream(43).unwrap();
            state.apply_grant(consumed, ack);
            state.with_reliability(|r| r.on_ack(ack, state.current_tx_seq()));
        };
        send(10_000);
        grant(10_000, 1);
        send(8_000); // lost, and given up on
        session.begin_stream_reset(43);
        let resume_at = session.take_due_resets()[0].resume_at;
        grant(10_000, 2); // the receiver goes on behind it
        session.close_stream(43);
        assert!(!session.is_send_failed(43), "nothing was unacknowledged");
        session.on_stream_reset_ack(StreamResetAck {
            stream_id: 43,
            resume_at,
        });
        session.open_stream_full(43, true, 1, 20_000);
        send(100);
        grant(10_100, 3);
        let state = session.try_stream(43).unwrap();
        assert_eq!(
            (state.tx_credit_remaining(), state.tx_overdraft()),
            (20_000, 0)
        );
    }

    /// What the acknowledgement of a reset gives back is held back as well until
    /// it is known whether the receiver kept its stream or lost it.
    #[test]
    fn a_successor_told_of_its_predecessors_reset_stays_unambiguous() {
        for kept in [true, false] {
            let (session, _) = admission_session(45, true, 100_000);
            let send = |bytes| {
                let mut ticket = admit(&session, request(45, 1, bytes, true));
                let d = tx_descriptor(&ticket);
                ticket.commit(bytes, || d);
            };
            send(10_000);
            session.try_stream(45).unwrap().apply_grant(10_000, 1);
            send(95_000); // lost
            session.close_stream(45);
            session.begin_stream_reset(45);
            let resume_at = session.take_due_resets()[0].resume_at;
            session.open_stream_full(45, true, 1, 100_000);
            session.resume_after_reset(45);
            session.on_stream_reset_ack(StreamResetAck {
                stream_id: 45,
                resume_at,
            });
            let credit = || session.try_stream(45).unwrap().tx_credit_remaining();
            assert_eq!(credit(), 9_999);
            send(100);
            let total = if kept { 10_100 } else { 100 };
            session.try_stream(45).unwrap().apply_grant(total, 3);
            assert_eq!(credit(), 100_000, "{kept}");
        }
    }

    /// Credit that was held back pays the debt of control sends made since.
    #[test]
    fn withheld_credit_pays_debt_first() {
        let st = StreamState::new_full(false, 1, 100_000);
        st.continue_from(ClosedTxTail {
            next_seq: 5,
            tx_bytes_sent: 10_000,
            max_consumed_seen: 10_000,
            written_off: 0,
            sent_to_known: 10_000,
            ledger_from: 0,
        });
        st.note_tx_bytes_sent(30_000);
        assert_eq!((st.tx_credit_remaining(), st.tx_overdraft()), (0, 20_001));
        st.apply_grant(10_000, 6);
        assert_eq!((st.tx_credit_remaining(), st.tx_overdraft()), (70_000, 0));
    }

    /// What the peer sends reliably on a stream does not make this side's
    /// fire-and-forget bytes safe: they are written off after a while.
    #[test]
    fn lost_bytes_are_reclaimed_on_a_stream_that_only_receives_reliably() {
        let st = StreamState::new_full(false, 1, 100);
        assert!(st.ensure_reliable());
        assert!(st.try_acquire_tx_credit(100));
        stall_past_reclaim_horizon(&st);
        assert!(st.try_acquire_tx_credit(100));
        assert_eq!(st.tx_written_off(), 100);
    }

    /// A stream became reliable at a sequence that was then handed back, and so
    /// was a lower one: the next send is the first reliable one, and says so.
    #[test]
    fn the_boundary_goes_back_with_the_sequences() {
        let (session, _) = admission_session(44, false, 1000);
        let before = admit(&session, request(44, 1, 100, false));
        session.open_stream_with(44, true, 1);
        let first = admit(&session, request(44, 1, 100, true));
        drop(first);
        drop(before);
        let next = admit(&session, request(44, 1, 100, true));
        assert_eq!(next.seq(), 0);
        assert!(next.flags().is_mode_boundary());
    }

    /// The first reliable send was cancelled, and a control frame took its
    /// sequence: the next reliable one is the first, and says so.
    #[test]
    fn a_control_frame_does_not_take_the_boundary() {
        let (session, _) = admission_session(55, false, 1000);
        session.next_tx_seq_charged(55, 100).commit();
        drop(admit(&session, request(55, 1, 100, true)));
        let control = session.next_tx_seq_charged(55, 100);
        assert_eq!(control.seq(), 1);
        control.commit();
        let first = admit(&session, request(55, 1, 100, true));
        assert_eq!(first.seq(), 2);
        assert!(first.flags().is_mode_boundary());
        // One that is cancelled gives it back.
        drop(first);
        drop(session.next_tx_seq_charged(55, 100));
        let first = admit(&session, request(55, 1, 100, true));
        assert_eq!(first.seq(), 2);
        assert!(first.flags().is_mode_boundary());
    }

    /// The application closed a stream that it receives, with packets missing.
    /// They are waited for, acknowledged and counted, once each, and not
    /// delivered. That is no failure, also if the stream is evicted meanwhile.
    #[test]
    fn what_a_closed_stream_missed_is_counted_once_and_not_delivered() {
        let (receiver, _) = admission_session(1, false, 1000);
        // Accepted, for the reader, the next to acknowledge, and bytes counted.
        let arrive = |seq, reliable| {
            let stream = receiver.get_or_create_stream_for_packet(62, reliable, None);
            let accepted = stream.with_reliability(|r| r.on_receive(seq));
            if accepted {
                stream.on_bytes_consumed(100);
            }
            let next = stream.with_reliability(|r| r.rx_ack_seq());
            let read = accepted && !stream.is_left_behind(seq);
            (accepted, read, next, stream.rx_credit().consumed())
        };
        assert_eq!(arrive(0, true), (true, true, 1, 100));
        assert_eq!(arrive(3, true), (true, true, 1, 200));
        receiver.close_stream(62);
        assert_eq!(arrive(3, true), (false, false, 1, 200), "it had this one");
        assert_eq!(arrive(2, true), (true, false, 1, 300));
        receiver.evict_idle_streams(Duration::from_secs(3600), 0, "test");
        assert!(!receiver.is_recv_failed(62));
        // Also for a control frame, which need not be reliable.
        assert_eq!(arrive(1, false), (true, false, 4, 400));
        assert_eq!(arrive(1, false), (false, false, 4, 400), "a copy");
        // Closed again: a late copy starts a half that does not take it.
        receiver.close_stream(62);
        assert_eq!(arrive(1, false), (false, false, 0, 400));
        // What is new is the reader's, and is missed if an eviction takes it.
        assert_eq!(arrive(5, true), (true, true, 4, 500));
        receiver.evict_idle_streams(Duration::from_secs(3600), 0, "test");
        assert!(receiver.is_recv_failed(62));
    }

    /// Nor does a reset from before the failure open the half.
    #[test]
    fn an_old_reset_does_not_clear_a_later_failure() {
        let (receiver, _) = admission_session(1, false, 1000);
        for seq in [0, 1, 3] {
            let stream = receiver.get_or_create_stream_for_packet(61, true, None);
            assert!(stream.with_reliability(|r| r.on_receive(seq)));
        }
        receiver.evict_idle_streams(Duration::from_secs(3600), 0, "test");
        let failed_after = |resume_at| {
            receiver.apply_stream_reset(StreamReset {
                stream_id: 61,
                resume_at,
            });
            receiver.is_recv_failed(61)
        };
        assert!(failed_after(1));
        assert!(!failed_after(4));
    }

    /// The same for a half that is still open, as after a group of fragments was
    /// lost: it goes on with the packet, not at the start.
    #[test]
    fn a_failed_half_that_is_open_goes_on_with_the_packet() {
        let (receiver, _) = admission_session(1, false, 1000);
        let next_after = |seq, reliable| {
            let stream = receiver.get_or_create_stream_for_packet(56, reliable, None);
            stream.with_reliability(|r| {
                assert!(r.on_receive(seq));
                r.rx_ack_seq()
            })
        };
        assert_eq!((next_after(0, true), next_after(2, true)), (1, 1));
        receiver.latch_recv_failed(56);
        receiver.reset_rx_stream(56);
        assert!(receiver.refuses_packet(56, 2, true));
        assert!(!receiver.refuses_packet(56, 5, true));
        assert_eq!(next_after(5, false), 6);
    }

    /// A reliable stream with 10,000 bytes sent and reported is closed and opened
    /// again, with a window of 30,000: what the receiver is, is not known yet.
    fn reopened_after_10_000_bytes(id: u64) -> Arc<NetSession> {
        let (sender, _) = admission_session(id, true, 30_000);
        send_kept(&sender, id, 10_000);
        grant(&sender, id, 10_000);
        sender.close_stream(id);
        sender.open_stream_full(id, true, 1, 30_000);
        sender
    }

    fn send_kept(sender: &Arc<NetSession>, id: u64, bytes: u32) {
        let mut ticket = admit(sender, request(id, 1, bytes, true));
        let d = tx_descriptor(&ticket);
        ticket.commit(bytes, || d);
    }

    /// The peer has everything, and counts `consumed` bytes.
    fn grant(sender: &NetSession, id: u64, consumed: u64) {
        let state = sender.try_stream(id).expect("open");
        let next = state.current_tx_seq();
        state.apply_grant(consumed, next);
        state.with_reliability(|r| r.on_ack(next, next));
    }

    /// A reset wrote off what was lost since the stream was opened again. Then
    /// the receiver turns out to have forgotten the stream, and the ledger starts
    /// over. What was lost stays lost.
    #[test]
    fn a_new_receiver_does_not_undo_a_write_off() {
        let sender = reopened_after_10_000_bytes(57);
        send_kept(&sender, 57, 3_000); // lost
        for acknowledged in [1, 2] {
            // The second time it is known that nothing is on its way.
            sender.begin_stream_reset(57);
            let open = sender.try_stream(57).expect("open");
            open.with_reliability(|r| r.on_ack(acknowledged, 2));
            drop(open);
            sender.on_stream_reset_ack(StreamResetAck {
                stream_id: 57,
                resume_at: 2,
            });
        }
        send_kept(&sender, 57, 1_000);
        grant(&sender, 57, 1_000);
        let state = sender.try_stream(57).expect("open");
        assert!(state.continued.lock().is_none());
        assert_eq!(state.tx_credit_remaining(), 30_000);
    }

    /// While the receiver is not known, time opens no more of the window than a
    /// reset does.
    #[test]
    fn a_late_write_off_keeps_to_the_bound_of_an_unknown_receiver() {
        let sender = reopened_after_10_000_bytes(58);
        sender.next_tx_seq_charged(58, 9_990).commit(); // lost
        let _sent = (0..3)
            .find_map(|_| {
                let_a_horizon_pass(&sender.try_stream(58).expect("open"));
                match sender.admit_tx(request(58, 1, 5_000, true)) {
                    TxAdmission::Admitted(ticket) => Some(ticket),
                    _ => None,
                }
            })
            .expect("written off");
        let left = sender.try_stream(58).expect("open").tx_credit_remaining();
        assert!(left + 5_000 <= ONE_EVENT_BYTES);
    }

    /// The control frame in place of the first reliable packet was lost. Nobody
    /// asks for it, and it is written off with the first grant for the rest.
    #[test]
    fn what_was_lost_before_a_moved_boundary_is_written_off() {
        let (sender, _) = admission_session(59, false, 1_000);
        drop(admit(&sender, request(59, 1, 100, true)));
        sender.next_tx_seq_charged(59, 200).commit(); // lost
        send_kept(&sender, 59, 100);
        grant(&sender, 59, 100);
        let state = sender.try_stream(59).expect("open");
        assert_eq!(state.tx_credit_remaining(), 1_000);
    }

    /// Both ends of one stream and what is on its way between them, for
    /// [`the_window_is_whole_once_all_is_settled`].
    struct Ledger {
        sender: Arc<NetSession>,
        receiver: Arc<NetSession>,
        reliable: bool,
        marked: bool,
        /// Starts with fire-and-forget sends.
        promotes: bool,
        /// Whether it is opened again in either mode, whatever it was.
        changes: bool,
        /// Bytes and flags of what was sent.
        sent: std::collections::HashMap<u64, (u32, PacketFlags)>,
        /// Those of `sent` that are not the application's.
        controls: std::collections::HashSet<u64>,
        tickets: Vec<(TxTicket, u32)>,
        packets: Vec<u64>,
        grants: Vec<(u64, u64)>,
        ranges: Vec<(u64, Vec<(u64, u64)>)>,
        nacks: Vec<StreamNack>,
        /// Those that stand for a sequence whose packet was not kept.
        fillers: Vec<u64>,
        resets: Vec<StreamReset>,
        reset_acks: Vec<StreamResetAck>,
        random: u64,
        /// Whether the receiver evicts and closes its stream at any time, and
        /// remembers it.
        evicts: bool,
        /// Whether it may have forgotten the stream when the sender opens it
        /// again.
        forgets: bool,
        /// Whether either side ends anything but by closing.
        ends: bool,
        /// What the receiver's reader got.
        delivered: Vec<u64>,
        /// The receiver closed or evicted a reliable half that had come so far.
        /// None of before is the reader's any more.
        left_below: u64,
        /// What it was told that it does not get: the peer gave up on it, or
        /// this side threw it away.
        given_up: std::collections::BTreeSet<u64>,
    }

    impl Ledger {
        const ID: u64 = 50;
        const WINDOW: u32 = 20_000;

        fn new(seed: u64, reliable: bool, marked: bool, promotes: bool) -> Self {
            let (sender, _) = admission_session(Self::ID, reliable, Self::WINDOW);
            let (receiver, _) = admission_session(1, false, Self::WINDOW);
            let ledger = Self {
                sender,
                receiver,
                reliable,
                marked,
                promotes,
                changes: false,
                sent: Default::default(),
                controls: Default::default(),
                tickets: vec![],
                packets: vec![],
                grants: vec![],
                ranges: vec![],
                nacks: vec![],
                fillers: vec![],
                resets: vec![],
                reset_acks: vec![],
                random: seed,
                evicts: false,
                forgets: true,
                ends: true,
                delivered: vec![],
                left_below: 0,
                given_up: Default::default(),
            };
            if marked {
                ledger.sender.resume_after_reset(Self::ID);
            }
            ledger
        }

        fn below(&mut self, n: usize) -> usize {
            self.random = self
                .random
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            (self.random >> 33) as usize % n
        }

        /// One that is on its way, in any order; now and then a copy stays.
        fn pick<T: Clone>(&mut self, of: fn(&mut Self) -> &mut Vec<T>) -> Option<T> {
            let len = of(self).len();
            let at = if len == 0 {
                return None;
            } else {
                self.below(len)
            };
            Some(match self.below(8) {
                0 => of(self)[at].clone(),
                _ => of(self).swap_remove(at),
            })
        }

        fn state(&self) -> dashmap::mapref::one::Ref<'_, u64, StreamState> {
            self.sender.try_stream(Self::ID).expect("open")
        }

        fn admit(&mut self, positions: u32, each: u32) -> bool {
            let mut req = request(Self::ID, positions, positions * each, self.reliable);
            req.congestion = Congestion::Exempt;
            match self.sender.admit_tx(req) {
                TxAdmission::Admitted(ticket) => self.tickets.push((ticket, each)),
                _ => return false,
            }
            true
        }

        /// The same, for a sender that waits for its credit.
        fn admit_in_time(&mut self) -> bool {
            (0..3).any(|_| {
                let_a_horizon_pass(&self.state());
                self.admit(1, 100)
            })
        }

        fn commit(&mut self, at: usize, lost: bool) {
            let (ticket, each) = &mut self.tickets[at];
            let (seq, each, d) = (ticket.seq(), *each, tx_descriptor(ticket));
            let flags = d.flags;
            ticket.commit(each, || d);
            if ticket.settled == ticket.positions {
                self.tickets.swap_remove(at);
            }
            self.sent.insert(seq, (each, flags));
            if !lost {
                self.packets.push(seq);
            }
        }

        fn control(&mut self, sent: bool, lost: bool) {
            let bytes = 100 + self.below(3_000) as u32;
            let debit = self.sender.next_tx_seq_charged(Self::ID, bytes);
            if sent {
                self.sent.insert(debit.seq(), (bytes, PacketFlags::NONE));
                self.controls.insert(debit.seq());
                if !lost {
                    self.packets.push(debit.seq());
                }
                debit.commit();
            }
        }

        fn arrive(&mut self, seq: u64) {
            let (bytes, flags) = self.sent[&seq];
            self.dispatch(seq, bytes, flags, 8);
        }

        /// What the dispatch path of the core does with a packet.
        fn dispatch(&mut self, seq: u64, bytes: u32, flags: PacketFlags, payload: usize) {
            let unreliable = !flags.is_reliable() && payload > 0 && !self.controls.contains(&seq);
            if self.receiver.refuses_packet(Self::ID, seq, unreliable) {
                return;
            }
            let boundary = flags.is_mode_boundary().then_some(seq);
            let stream = self.receiver.get_or_create_stream_for_packet_with_window(
                Self::ID,
                flags.is_reliable(),
                boundary,
                Self::WINDOW,
            );
            let accepted = stream.with_reliability(|r| r.on_receive(seq));
            if accepted {
                stream.on_bytes_consumed(bytes.into());
            }
            let left_behind = stream.is_left_behind(seq);
            let named = stream.with_reliability(|r| r.rx_grant_seq());
            self.grants.push((stream.rx_credit().consumed(), named));
            let ack = stream.with_reliability(|r| r.rx_ack_seq());
            let ranges = stream.with_reliability(|r| r.build_ack_ranges(32));
            self.ranges.push((ack, ranges));
            let lifetime = StreamLifetime {
                session_id: self.receiver.session_id(),
                epoch: stream.epoch(),
            };
            let held = stream.reliable_mode() && seq >= ack;
            drop(stream);
            // Behind what a boundary has just set free.
            let held = held || self.receiver.holds_in_order(Self::ID);
            self.ask();
            if left_behind {
                // Neither held nor delivered.
            } else if accepted && held {
                let mut frame = held_frame(payload);
                frame.parsed.header.sequence = seq;
                assert!(self
                    .receiver
                    .hold_in_order_frame(Self::ID, seq, lifetime, frame));
            } else if accepted && payload > 0 {
                self.deliver(seq);
            }
            self.release();
        }

        /// For what the receiver misses, as a node does every 25 ms.
        fn ask(&mut self) {
            for report in self.receiver.collect_gap_reports(false, 0) {
                let nack = StreamNack {
                    stream_id: report.stream_id,
                    next_expected: report.nack.next_expected,
                    missing_bitmap: report.nack.missing_bitmap,
                };
                if self.nacks.last() != Some(&nack) {
                    self.nacks.push(nack);
                }
            }
        }

        fn deliver(&mut self, seq: u64) {
            assert!(seq >= self.left_below, "{seq} is of a closed stream");
            self.delivered.push(seq);
        }

        fn release(&mut self) {
            while let Some(frame) = self.receiver.take_in_order_frame(Self::ID) {
                if !frame.decrypted.is_empty() {
                    self.deliver(frame.parsed.header.sequence);
                }
            }
        }

        fn nack(&mut self, nack: StreamNack) {
            for d in self.sender.answer_nack(&nack) {
                if d.flags.is_reliable() {
                    let filler = (FILLER_WIRE_BYTES, d.flags);
                    self.sent.entry(d.seq).or_insert(filler);
                    if !self.packets.contains(&d.seq) {
                        self.packets.push(d.seq);
                    }
                    continue;
                }
                assert!(d.events.is_empty());
                let sent = self.sent.get(&d.seq);
                let of_ticket = |(t, _): &&(TxTicket, u32)| {
                    (t.first_seq..t.first_seq + u64::from(t.positions)).contains(&d.seq)
                };
                let ticket = self.tickets.iter().find(of_ticket);
                assert!(
                    !sent.is_some_and(|sent| sent.1.is_reliable())
                        && !ticket.is_some_and(|(t, _)| t.base_flags.is_reliable()),
                    "{} was kept",
                    d.seq
                );
                self.fillers.push(d.seq);
            }
        }

        fn filler(&mut self, seq: u64) {
            self.dispatch(seq, FILLER_WIRE_BYTES, PacketFlags::NONE, 0);
        }

        /// So that a filler may be sent again.
        fn wait_for_fills(&self) {
            self.sender.fills.lock().done.clear();
        }

        fn apply_reset(&mut self, reset: StreamReset) {
            self.receiver.apply_stream_reset(reset);
            self.reset_acks.extend(self.receiver.take_reset_acks());
            self.release();
        }

        /// The receiver's stream goes, and what it held with it.
        fn evict(&mut self) {
            let Some(stream) = self.receiver.try_stream(Self::ID) else {
                return;
            };
            let gone = 0..stream.with_reliability(|r| r.rx_end());
            let gapped = stream.accepted_undelivered();
            drop(stream);
            if self.below(3) == 0 {
                self.receiver.close_stream(Self::ID);
            } else {
                self.receiver
                    .evict_idle_streams(Duration::from_secs(3600), 0, "test");
                assert!(!gapped || self.receiver.is_recv_failed(Self::ID));
            }
            if gapped {
                self.left_below = gone.end;
                self.given_up.extend(gone);
            }
        }

        fn grant(&mut self, (consumed, ack): (u64, u64)) {
            let state = self.state();
            state.apply_grant(consumed, ack);
            state.with_reliability(|r| r.on_ack(ack, state.current_tx_seq()));
        }

        fn ack_ranges(&mut self, (ack, ranges): (u64, Vec<(u64, u64)>)) {
            let state = self.state();
            state.with_reliability(|r| r.on_ack_ranges(ack, &ranges, state.current_tx_seq()));
        }

        fn reset(&mut self) {
            for id in self.sender.take_failed_stream_ids() {
                self.sender.latch_send_failed(id);
                self.sender.note_receive_terminal(id);
            }
            for id in self.sender.take_receive_terminals() {
                self.sender.begin_stream_reset(id);
            }
            let due = self.sender.take_due_resets();
            for reset in &due {
                self.given_up.extend(0..reset.resume_at);
            }
            self.resets.extend(due);
        }

        fn resend(&mut self) {
            let waiting = self
                .state()
                .with_reliability(|r| r.get_timed_out_for_test());
            for d in waiting {
                // One that was never sent is a filler.
                let filler = (FILLER_WIRE_BYTES, d.flags);
                self.sent.entry(d.seq).or_insert(filler);
                self.packets.push(d.seq);
            }
        }

        fn wait_out_a_horizon(&self) {
            let_a_horizon_pass(&self.state());
            self.state()
                .reclaim_lost_fire_and_forget_credit(SystemClock::now());
        }

        /// Close the stream and open it again, for a receiver that kept its
        /// stream or lost it.
        fn reopen(&mut self) {
            self.sender.close_stream(Self::ID);
            self.reset();
            if self.changes {
                self.reliable = self.below(2) == 0;
                for nack in std::mem::take(&mut self.nacks) {
                    self.nack(nack); // Before it is open again.
                }
            }
            // The receiver evicts its stream long after the last copy of anything
            // has arrived or was still to be sent, but for a reset that is repeated.
            let next = self.sender.reset_tx_seq(Self::ID);
            let awaited = {
                let unacked = self.sender.unacked_resets.lock();
                unacked.get(&Self::ID).map(|reset| reset.resume_at)
            };
            let forgets = self.forgets && self.below(2) == 0;
            if forgets && awaited.is_none_or(|at| at == next) {
                self.evict();
                *self.receiver.closed_tx.lock() = Default::default();
                self.packets.clear();
                self.fillers.clear();
                self.nacks.clear();
                self.tickets.clear();
                self.resets.retain(|reset| Some(reset.resume_at) == awaited);
            }
            if self.below(2) == 0 {
                self.control_messages();
            }
            while !self.grants.is_empty() && self.below(3) > 0 {
                let at = self.below(self.grants.len());
                let (total_consumed, ack_seq) = self.grants.swap_remove(at);
                self.sender.note_late_grant(&StreamWindow {
                    stream_id: Self::ID,
                    total_consumed,
                    ack_seq,
                });
            }
            self.sender
                .open_stream_full(Self::ID, self.reliable, 1, Self::WINDOW);
            assert!(!self.sender.is_grant_quarantined(Self::ID));
            if self.marked {
                self.sender.resume_after_reset(Self::ID);
            }
        }

        fn control_messages(&mut self) {
            for reset in std::mem::take(&mut self.resets) {
                self.apply_reset(reset);
            }
            for ack in std::mem::take(&mut self.reset_acks) {
                self.sender.on_stream_reset_ack(ack);
            }
        }

        fn step(&mut self) {
            let lost = self.below(5) == 0;
            if self.promotes && !self.reliable && self.below(20) == 0 {
                self.reliable = true;
                self.sender.open_stream_with(Self::ID, true, 1);
            }
            if self.changes && self.below(4) == 0 {
                match self.below(4) {
                    0 => {
                        let sent = self.below(3) > 0;
                        self.control(sent, lost);
                    }
                    1 => self.wait_for_fills(),
                    2 => {
                        if let Some(nack) = self.pick(|l| &mut l.nacks) {
                            self.nack(nack);
                        }
                    }
                    _ => {
                        // The replay window lets no copy of one in.
                        if !self.fillers.is_empty() {
                            let at = self.below(self.fillers.len());
                            let seq = self.fillers.swap_remove(at);
                            self.filler(seq);
                        }
                    }
                }
                return;
            }
            match self.below(if self.evicts { 24 } else { 21 }) {
                0..=3 => {
                    let (positions, each) = (1 + self.below(3), 100 + self.below(3_000));
                    self.admit(positions as u32, each as u32);
                }
                4..=7 if !self.tickets.is_empty() => {
                    let at = self.below(self.tickets.len());
                    self.commit(at, lost);
                }
                8 if !self.tickets.is_empty() => {
                    let at = self.below(self.tickets.len());
                    self.tickets.swap_remove(at);
                }
                9 if !self.reliable => {
                    let sent = self.below(3) > 0;
                    self.control(sent, lost);
                }
                9 => self.resend(),
                10..=12 => {
                    if let Some(seq) = self.pick(|l| &mut l.packets) {
                        if !self.sent[&seq].1.is_reliable() {
                            // The replay window lets no copy in.
                            self.packets.retain(|other| *other != seq);
                        }
                        self.arrive(seq);
                    }
                }
                13..=15 => {
                    if let Some(grant) = self.pick(|l| &mut l.grants) {
                        if !lost {
                            self.grant(grant);
                        }
                    }
                }
                16 if self.ends && (self.reliable || self.evicts) => {
                    if self.below(4) == 0 {
                        self.sender.abandon_stream_send(Self::ID);
                    }
                    self.sender.note_receive_terminal(Self::ID);
                    self.reset();
                }
                17 => {
                    if let Some(reset) = self.pick(|l| &mut l.resets) {
                        self.apply_reset(reset);
                    }
                }
                18 => {
                    if let Some(ack) = self.pick(|l| &mut l.reset_acks) {
                        self.sender.on_stream_reset_ack(ack);
                    }
                }
                19 if !self.reliable => self.wait_out_a_horizon(),
                20 if self.below(3) == 0 => self.reopen(),
                21 if self.ends && self.below(3) == 0 => self.evict(),
                22 | 23 => {
                    if let Some(ranges) = self.pick(|l| &mut l.ranges) {
                        self.ack_ranges(ranges);
                    }
                }
                _ => {}
            }
        }

        /// The identity that every operation keeps.
        fn check(&self, when: &str) {
            let state = self.state();
            let continued = *state.continued.lock();
            // Without what has been written off since, to go on at all.
            let resumed = state.tx_resumed_at.load(Ordering::Acquire) > 0;
            let strict = self.reliable && !self.promotes && !self.changes && !resumed;
            let withheld = continued.map_or(0, |c| i128::from(c.withheld) - i128::from(c.lent));
            let left = i128::from(state.tx_credit_remaining())
                + withheld
                + i128::from(state.tx_bytes_sent())
                - i128::from(state.max_consumed_seen());
            let right = i128::from(state.tx_window()) + i128::from(state.tx_overdraft());
            assert_eq!(left, right, "{when}");
            assert!(
                state.tx_credit_remaining() == 0 || state.tx_overdraft() == 0,
                "{when}: debt is paid first"
            );
            let bounded = |c: &Continuation| c.reported > u64::from(ONE_EVENT_BYTES);
            if let Some(c) = continued.filter(|c| strict && bounded(c)) {
                let own = state.tx_bytes_sent() - c.carried_sent;
                let credit = u64::from(state.tx_credit_remaining());
                assert!(
                    own + credit < c.reported || credit <= u64::from(ONE_EVENT_BYTES),
                    "{when}: what a fresh receiver reports stays below"
                );
            }
        }

        /// Let everything arrive that still can.
        fn drain(&mut self) {
            self.tickets.clear();
            for _ in 0..6 {
                // Its retries run out against a receiver that takes nothing more.
                if self.receiver.is_recv_failed(Self::ID)
                    && self.state().with_reliability(|r| r.has_outstanding())
                {
                    self.sender.abandon_stream_send(Self::ID);
                }
                self.reset();
                self.control_messages();
                self.resend();
                for seq in std::mem::take(&mut self.packets) {
                    self.arrive(seq);
                }
                self.wait_for_fills();
                self.nacks.clear();
                self.ask();
                if let Some(nack) = std::mem::take(&mut self.nacks).pop() {
                    self.nack(nack);
                }
                for seq in std::mem::take(&mut self.fillers) {
                    self.filler(seq);
                }
                for grant in std::mem::take(&mut self.grants) {
                    self.grant(grant);
                }
                // Of use until something reliable is sent.
                if !self.reliable || self.changes {
                    self.wait_out_a_horizon();
                }
            }
        }
    }

    /// Whatever happens to a stream, in whatever order: sends in one or more
    /// parts, cancelled ones, control sends, losses, repeats and late arrivals of
    /// packets, grants, resets and their acknowledgements, failures, becoming
    /// reliable, and closing
    /// and opening it again, in either mode, to a receiver that kept its stream
    /// or lost it. The
    /// ledger keeps its identity at every step, and once nothing is on its way
    /// the whole window is open, no less and no more.
    #[test]
    fn the_window_is_whole_once_all_is_settled() {
        let mut settled = 0;
        for seed in 0..6_000 {
            let (reliable, marked, promotes) = [
                (false, false, false),
                (true, false, false),
                (true, true, false),
                (false, true, true),
            ][seed as usize % 4];
            let mut ledger = Ledger::new(seed, reliable, marked, promotes);
            ledger.changes = seed % 3 == 0;
            ledger.evicts = seed % 5 > 2;
            let when = |at: &str| format!("seed {seed}, {at}");
            for step in 0..ledger.below(200) {
                ledger.step();
                ledger.check(&when(&step.to_string()));
            }
            ledger.drain();
            if ledger.sender.is_send_failed(Ledger::ID) {
                assert!(!marked, "{}", when("a marked stream goes on"));
                assert!(!ledger.admit(1, 100));
                continue;
            }
            // One more, which tells a successor what its receiver is.
            assert!(ledger.admit_in_time(), "{}", when("it can send"));
            ledger.commit(0, false);
            ledger.drain();
            if ledger.sender.is_send_failed(Ledger::ID) {
                continue; // The receive half had failed, and refused it.
            }
            let last = {
                let stream = ledger.receiver.try_stream(Ledger::ID).expect("open");
                let named = stream.with_reliability(|r| r.rx_grant_seq());
                (stream.rx_credit().consumed(), named)
            };
            ledger.check(&when("at the end"));
            let state = ledger.state();
            assert!(state.continued.lock().is_none(), "{}", when("resolved"));
            assert_eq!(
                (state.tx_credit_remaining(), state.tx_overdraft()),
                (Ledger::WINDOW, 0),
                "{}",
                when("the whole window")
            );
            drop(state);
            // And no wider: what is on its way counts, whatever is repeated.
            for _ in 0..3 {
                assert!(ledger.admit(1, 5_000));
                ledger.commit(0, true);
            }
            ledger.grant(last);
            let left = ledger.state().tx_credit_remaining();
            assert_eq!(left, 5_000, "{}", when("then"));
            settled += 1;
        }
        assert!(settled > 4_000, "{settled}");
    }

    /// What [`StreamMode`](crate::reliability::StreamMode) promises of a receive
    /// half, whatever happens to the stream on the way: losses, repeats and
    /// arrivals in any order of packets, acknowledgements and resets, the sender
    /// giving up or only ending what it receives, the stream becoming reliable,
    /// the sender closing and opening it in either mode, control frames on it, and
    /// the receiver evicting or closing it.
    #[test]
    fn what_is_sent_arrives_once_and_in_order() {
        let (mut arrived, mut went_on) = (0, 0);
        for seed in 0..12_000 {
            let (reliable, marked, promotes) = [
                (false, false, false),
                (true, false, false),
                (true, true, false),
                (false, true, true),
            ][seed as usize % 4];
            let mut link = Ledger::new(seed, reliable, marked, promotes);
            link.evicts = true;
            link.ends = seed % 5 > 0;
            link.changes = seed % 3 == 0;
            link.forgets = seed % 7 > 4;
            for _ in 0..link.below(200) {
                link.step();
            }
            link.drain();
            // The next ones arrive too, unless the stream ended for good.
            for _ in 0..3 {
                if !link.admit_in_time() {
                    break;
                }
                link.commit(0, false);
                link.drain();
            }
            let once: std::collections::BTreeSet<_> = link.delivered.iter().copied().collect();
            assert_eq!(once.len(), link.delivered.len(), "seed {seed}: once");
            let is_reliable = |seq: &&u64| link.sent[*seq].1.is_reliable();
            let in_order: Vec<_> = link.delivered.iter().filter(is_reliable).collect();
            assert!(in_order.is_sorted(), "seed {seed}: in order {in_order:?}");
            for seq in link.sent.keys().filter(is_reliable) {
                assert!(
                    once.contains(seq) || link.given_up.contains(seq),
                    "seed {seed}: {seq} is missing, and nobody was told"
                );
            }
            arrived += once.len();
            let stream = link.receiver.try_stream(Ledger::ID);
            assert_eq!(stream.as_ref().map_or(0, |s| s.reorder_held()), 0);
            if link.sender.is_send_failed(Ledger::ID) {
                assert!(!marked, "seed {seed}: a marked stream goes on");
                continue;
            }
            let next = link.state().current_tx_seq();
            assert!(once.contains(&(next - 1)), "seed {seed}: it goes on");
            let stream = stream.expect("it just took one");
            // Once reliable, it stays so for a sender that no longer is.
            let as_sent = stream.reliable_mode() == link.reliable;
            assert!(as_sent || link.changes && !link.reliable, "seed {seed}");
            if stream.reliable_mode() {
                let waits_for = stream.with_reliability(|r| r.rx_ack_seq());
                assert_eq!(waits_for, next, "seed {seed}: waits for nothing sent");
            }
            went_on += 1;
        }
        assert!(arrived > 80_000 && went_on > 8_000, "{arrived} {went_on}");
    }

    /// A control frame on a reliable stream is lost: the peer asks for it, and is
    /// told to go on, once in a while and for no other sequence.
    #[test]
    fn a_nack_for_what_was_not_kept_is_answered_with_a_filler() {
        let (sender, _) = admission_session(51, true, 1000);
        let kept = |seq| {
            let ticket = admit(&sender, request(51, 1, 100, true));
            assert_eq!(ticket.seq(), seq);
            let d = tx_descriptor(&ticket);
            let mut ticket = ticket;
            ticket.commit(100, || d);
        };
        kept(0);
        sender.next_tx_seq_charged(51, 100).commit();
        kept(2);
        let under_way = admit(&sender, request(51, 1, 100, true)); // 3
        let cancelled = sender.next_tx_seq_charged(51, 100);
        assert_eq!(cancelled.seq(), 4);
        drop(cancelled);
        let after = admit(&sender, request(51, 1, 100, true));
        assert_eq!(after.seq(), 4, "the sequence of a kept packet now");
        let fillers = || {
            let nack = StreamNack {
                stream_id: 51,
                next_expected: 0,
                missing_bitmap: u64::MAX,
            };
            let answer = sender.answer_nack(&nack).into_iter();
            let fillers = answer.filter(|d| !d.flags.is_reliable());
            fillers.map(|d| d.seq).collect::<Vec<_>>()
        };
        assert_eq!(fillers(), [1]);
        assert!(fillers().is_empty());
        sender.fills.lock().since -= FILL_AGAIN_AFTER;
        assert_eq!(fillers(), [1]);
        // Nor does closing it lose the answer.
        drop((under_way, after));
        sender.close_stream(51);
        sender.fills.lock().since -= FILL_AGAIN_AFTER;
        assert_eq!(fillers(), [1]);
    }

    /// The last control frames on a reliable stream were lost, and took the whole
    /// window. Nothing arrives after them that would make the peer ask, so their
    /// bytes are written off after a while, but not while a kept packet is out.
    #[test]
    fn control_frames_lost_at_the_end_do_not_close_the_window() {
        let (sender, _) = admission_session(53, true, 1_000);
        let send = || {
            let mut req = request(53, 1, 100, true);
            req.congestion = Congestion::Exempt;
            sender.admit_tx(req)
        };
        let TxAdmission::Admitted(mut kept) = send() else {
            panic!("the window is open");
        };
        let d = tx_descriptor(&kept);
        kept.commit(100, || d);
        sender.next_tx_seq_charged(53, 900).commit();
        let refused = |acknowledged: u64| {
            let state = sender.try_stream(53).expect("open");
            state.with_reliability(|r| r.on_ack(acknowledged, 2));
            (0..2).all(|_| {
                let_a_horizon_pass(&state);
                matches!(send(), TxAdmission::WindowFull)
            })
        };
        assert!(refused(0), "the kept packet may still count");
        assert!(!refused(1));
    }

    /// A stream that was reliable is opened again as fire-and-forget, for a
    /// receiver that evicted it: that one starts a fire-and-forget half, which
    /// acknowledges no sequence. Its grants count all the same, as they name the
    /// ones it has seen.
    #[test]
    fn a_fire_and_forget_successor_gets_its_credit_back() {
        let (sender, _) = admission_session(52, true, 30_000);
        let (receiver, _) = admission_session(1, false, 30_000);
        let send = |reliable, bytes: u32| {
            let mut ticket = admit(&sender, request(52, 1, bytes, reliable));
            let (seq, flags, d) = (ticket.seq(), ticket.flags(), tx_descriptor(&ticket));
            ticket.commit(bytes, || d);
            let boundary = flags.is_mode_boundary().then_some(seq);
            let stream =
                receiver.get_or_create_stream_for_packet(52, flags.is_reliable(), boundary);
            let ack = stream.with_reliability(|r| {
                assert!(r.on_receive(seq));
                r.rx_grant_seq()
            });
            let consumed = stream.on_bytes_consumed(bytes.into()).expect("counted");
            let state = sender.try_stream(52).expect("open");
            state.apply_grant(consumed, ack);
            state.with_reliability(|r| r.on_ack(ack, state.current_tx_seq()));
            state.tx_credit_remaining()
        };
        assert_eq!(send(true, 10_000), 30_000);
        sender.close_stream(52);
        receiver.evict_idle_streams(Duration::from_secs(3600), 0, "test");
        sender.open_stream_full(52, false, 1, 30_000);
        assert_eq!(send(false, 1_000), 30_000);
    }

    /// Fire-and-forget on both sides: 40,000 bytes sent as sequences 0 to 3, of
    /// which the first was reported, and the stream opened again.
    fn reopened_with_30_000_on_their_way(id: u64) -> Arc<NetSession> {
        let (sender, _) = admission_session(id, false, 60_000);
        for _ in 0..4 {
            sender.next_tx_seq_charged(id, 10_000).commit();
        }
        sender
            .try_stream(id)
            .expect("open")
            .apply_grant(10_000, NamedSeq::seen(1).encode());
        sender.close_stream(id);
        sender.open_stream_full(id, false, 1, 60_000);
        sender
    }

    /// `(tx_credit_remaining, withheld)` after a grant for `total` from a receive
    /// half that has seen sequences below `seen`.
    fn granted(sender: &NetSession, id: u64, total: u64, seen: u64) -> (u32, u32) {
        let state = sender.try_stream(id).expect("open");
        state.apply_grant(total, NamedSeq::seen(seen).encode());
        let withheld = state.continued.lock().map_or(0, |c| c.withheld);
        (state.tx_credit_remaining(), withheld)
    }

    /// A late grant pays for what was sent before the stream was opened again,
    /// at once, and for nothing sent since, whatever it counts.
    #[test]
    fn a_late_grant_pays_only_for_what_was_sent_before() {
        for total in [40_000, 45_000, u64::MAX] {
            let sender = reopened_with_30_000_on_their_way(60);
            let both = |(credit, withheld)| credit + withheld;
            assert_eq!(both(granted(&sender, 60, 0, 1)), 30_000);
            sender.next_tx_seq_charged(60, 5_000).commit();
            assert_eq!(both(granted(&sender, 60, 25_000, 3)), 40_000);
            assert_eq!(both(granted(&sender, 60, total, 4)), 55_000);
            assert_eq!(both(granted(&sender, 60, total, 4)), 55_000);
            // The receiver has seen the new one.
            assert_eq!(granted(&sender, 60, 45_000, 5), (60_000, 0));
            // Late ones of before do nothing now.
            sender.next_tx_seq_charged(60, 5_000).commit();
            assert_eq!(granted(&sender, 60, total, 4), (55_000, 0));
        }
    }

    /// One that arrives while the stream is closed counts for the next.
    #[test]
    fn a_grant_for_a_closed_stream_is_not_forgotten() {
        let sender = reopened_with_30_000_on_their_way(66);
        sender.close_stream(66);
        for (total_consumed, seen) in [(40_000, 4), (20_000, 2)] {
            sender.note_late_grant(&StreamWindow {
                stream_id: 66,
                total_consumed,
                ack_seq: NamedSeq::seen(seen).encode(),
            });
        }
        sender.open_stream_full(66, false, 1, 60_000);
        let (credit, withheld) = granted(&sender, 66, 0, 1);
        assert_eq!(credit + withheld, 60_000);
    }

    /// A whole window was on its way when the stream was closed, and is lost, or
    /// nobody reports it any more. The next lifetime sends a packet all the same,
    /// and the grant for that opens the window, whether the receiver kept its
    /// stream or not. All but the bytes of that one: it could be one of before
    /// that was counted.
    #[test]
    fn a_window_that_is_lost_does_not_hold_up_the_next_lifetime() {
        for total in [100, 5_100] {
            let (sender, _) = admission_session(67, false, 60_000);
            for bytes in [5_000, 55_000, 1_000] {
                sender.next_tx_seq_charged(67, bytes).commit(); // Some of it debt.
            }
            sender.close_stream(67);
            sender.open_stream_full(67, false, 1, 60_000);
            sender.next_tx_seq_charged(67, 100).commit();
            assert_eq!(granted(&sender, 67, total, 4), (59_900, 0), "{total}");
        }
    }

    /// The receiver had forgotten the stream when it was opened again, so the
    /// ledger counts from there. A grant from before that says nothing of what
    /// has been sent since, in no later lifetime either.
    #[test]
    fn a_grant_from_before_the_ledger_pays_nothing() {
        let sender = reopened_with_30_000_on_their_way(69);
        for _ in 0..3 {
            sender.next_tx_seq_charged(69, 3_000).commit(); // 4, 5, 6
        }
        assert_eq!(granted(&sender, 69, 3_000, 5), (54_000, 0));
        sender.close_stream(69);
        sender.note_late_grant(&StreamWindow {
            stream_id: 69,
            total_consumed: 40_000,
            ack_seq: NamedSeq::seen(4).encode(),
        });
        sender.open_stream_full(69, false, 1, 60_000);
        assert_eq!(granted(&sender, 69, 40_000, 4), (54_000, 0));
        assert_eq!(granted(&sender, 69, 6_000, 6), (57_000, 0));
    }

    /// A receiver that had forgotten the stream is taken for one that kept it, as
    /// it was sent more since than was reported before. Its total is too low for
    /// that, which is made up for once it has everything.
    #[test]
    fn a_receiver_taken_for_one_that_kept_its_stream_costs_no_window_for_long() {
        let (sender, _) = admission_session(70, true, 30_000);
        send_kept(&sender, 70, 1_000);
        grant(&sender, 70, 1_000);
        sender.close_stream(70);
        sender.open_stream_full(70, true, 1, 30_000);
        for _ in 0..2 {
            send_kept(&sender, 70, 2_000);
        }
        let state = sender.try_stream(70).expect("open");
        // As if a first send, which made the stream reliable, was cancelled.
        state.tx_unsettled.store(false, Ordering::Release);
        state.apply_grant(2_000, 2);
        assert_eq!(state.tx_credit_remaining(), 27_000);
        state.apply_grant(4_000, 3);
        assert_eq!(state.tx_credit_remaining(), 30_000);
    }

    /// However often a stream is closed and opened again, what no grant was seen
    /// for grows by an event each time, not by a window.
    #[test]
    fn reopening_does_not_get_around_the_window() {
        let (sender, _) = admission_session(68, false, 60_000);
        for reopened in 0..20 {
            while let TxAdmission::Admitted(mut ticket) =
                sender.admit_tx(request(68, 1, 1_000, false))
            {
                let d = tx_descriptor(&ticket);
                ticket.commit(1_000, || d);
            }
            let sent = sender.try_stream(68).expect("open").tx_bytes_sent();
            let event = u64::from(ONE_EVENT_BYTES);
            assert!(sent <= 60_000 + reopened * event, "{reopened}: {sent}");
            sender.close_stream(68);
            sender.open_stream_full(68, false, 1, 60_000);
        }
    }

    /// The same with bytes that were taken for lost and arrived after all, and
    /// with debt.
    #[test]
    fn a_late_grant_pays_debt_and_takes_a_write_off_back() {
        let (sender, _) = admission_session(61, false, 20_000);
        let send = |bytes| sender.next_tx_seq_charged(61, bytes).commit();
        let balance = || {
            let state = sender.try_stream(61).expect("open");
            (
                state.tx_credit_remaining(),
                state.tx_overdraft(),
                state.tx_written_off(),
            )
        };
        send(10_000);
        for _ in 0..2 {
            let state = sender.try_stream(61).expect("open");
            let_a_horizon_pass(&state);
            state.reclaim_lost_fire_and_forget_credit(SystemClock::now());
        }
        assert_eq!(balance(), (20_000, 0, 10_000));
        send(25_000);
        sender.close_stream(61);
        sender.open_stream_full(61, false, 1, 20_000);
        // 5,000 more than the window are on their way, and one event is lent.
        assert_eq!(balance(), (ONE_EVENT_BYTES, 0, 10_000));
        send(1_000);
        granted(&sender, 61, 8_000, 1);
        assert_eq!(balance(), (ONE_EVENT_BYTES - 1_000, 0, 10_000));
        // All of it arrived, also what was written off.
        granted(&sender, 61, 35_000, 2);
        assert_eq!(balance(), (19_000, 0, 0));
        granted(&sender, 61, 36_000, 3);
        assert_eq!(balance(), (20_000, 0, 0));
    }

    /// Grants of two lifetimes before, one of which sent nothing, are late ones
    /// all the same.
    #[test]
    fn two_reopenings_in_a_row_know_the_grants_of_both_before() {
        let sender = reopened_with_30_000_on_their_way(62);
        let reopen = || {
            sender.close_stream(62);
            sender.open_stream_full(62, false, 1, 60_000);
        };
        reopen(); // That one sent nothing.
        sender.next_tx_seq_charged(62, 1_000).commit();
        reopen();
        sender.next_tx_seq_charged(62, 2_000).commit();
        let both = |(credit, withheld)| credit + withheld;
        assert_eq!(both(granted(&sender, 62, 40_000, 4)), 57_000);
        assert_eq!(both(granted(&sender, 62, 41_000, 5)), 58_000);
        assert_eq!(granted(&sender, 62, 43_000, 6), (60_000, 0));
    }

    /// A cancelled send, the last before the close or the first after it, leaves
    /// the first sequence where the successor began: what names it is late, and
    /// what names the next is not.
    #[test]
    fn a_cancelled_send_does_not_move_where_a_lifetime_begins() {
        for close_first in [false, true] {
            let (sender, _) = admission_session(63, false, 20_000);
            sender.next_tx_seq_charged(63, 1_000).commit();
            let cancelled = admit(&sender, request(63, 1, 1_000, false));
            assert_eq!(cancelled.seq(), 1);
            let mut cancelled = Some(cancelled);
            if !close_first {
                drop(cancelled.take());
            }
            sender.close_stream(63);
            sender.open_stream_full(63, false, 1, 20_000);
            drop(cancelled.take());
            drop(admit(&sender, request(63, 1, 1_000, false)));
            let first = admit(&sender, request(63, 1, 1_000, false)).seq();
            assert_eq!(first, if close_first { 2 } else { 1 });
            sender.next_tx_seq_charged(63, 1_000).commit();
            let known = || sender.try_stream(63).unwrap().continued.lock().is_none();
            granted(&sender, 63, 1_000, first);
            assert!(!known());
            granted(&sender, 63, 2_000, first + 1);
            assert!(known());
        }
    }

    /// A mark on what a reliable stream sent, or a name for what was never sent,
    /// acknowledges nothing, and opens no more than the window.
    #[test]
    fn a_nonsense_name_takes_no_packet() {
        let (sender, _) = admission_session(64, true, 20_000);
        for seen in [1, 1_000, u64::MAX >> 1] {
            send_kept(&sender, 64, 100);
            assert_eq!(granted(&sender, 64, u64::MAX, seen), (20_000, 0));
            let state = sender.try_stream(64).expect("open");
            let raw = NamedSeq::seen(seen).encode();
            let next = state.current_tx_seq();
            assert!(!state.with_reliability(|r| r.on_ack(raw, next)));
            assert!(!state.with_reliability(|r| r.on_ack_ranges(raw, &[], next)));
        }
        let state = sender.try_stream(64).expect("open");
        let kept = state.with_reliability(|r| r.get_timed_out_for_test().len());
        assert_eq!(kept, 3);
    }

    /// The highest sequence seen, not where the first gap is, and it goes on
    /// after this side has closed the stream. It proves nothing of the others.
    #[test]
    fn a_receive_half_that_waits_for_nothing_names_what_it_has_seen() {
        let (receiver, _) = admission_session(65, false, 20_000);
        let named = |seq| {
            let stream = receiver.get_or_create_stream_for_packet(65, false, None);
            stream.with_reliability(|r| {
                r.on_receive(seq);
                NamedSeq::decode(r.rx_grant_seq())
            })
        };
        for (seq, seen) in [(5, 6), (0, 6), (9, 10)] {
            assert_eq!(named(seq), NamedSeq::seen(seen));
        }
        receiver.close_stream(65);
        assert_eq!(named(3), NamedSeq::seen(10));
        let stream = receiver.try_stream(65).expect("open");
        assert_eq!(stream.with_reliability(|r| r.rx_ack_seq()), 0);
    }

    /// An eviction threw away what the receiver had acknowledged, and the sender,
    /// fire-and-forget by now, has nothing to reset. What it sends next opens
    /// the half again. A late packet from before does not, nor a control frame.
    #[test]
    fn a_failed_half_goes_on_with_a_sender_that_keeps_nothing() {
        let (sender, _) = admission_session(54, true, 1000);
        let (receiver, _) = admission_session(1, false, 1000);
        let send = |reliable| {
            let mut ticket = admit(&sender, request(54, 1, 100, reliable));
            let (seq, flags, d) = (ticket.seq(), ticket.flags(), tx_descriptor(&ticket));
            ticket.commit(100, || d);
            (seq, flags)
        };
        let arrives = |(seq, flags): (u64, PacketFlags)| {
            if receiver.refuses_packet(54, seq, !flags.is_reliable()) {
                return false;
            }
            let boundary = flags.is_mode_boundary().then_some(seq);
            let stream =
                receiver.get_or_create_stream_for_packet(54, flags.is_reliable(), boundary);
            stream.with_reliability(|r| r.on_receive(seq))
        };
        assert!(arrives(send(true)));
        sender
            .try_stream(54)
            .expect("open")
            .with_reliability(|r| r.on_ack(1, 1));
        sender.close_stream(54);
        sender.open_stream_with(54, false, 1);
        let late = send(false);
        assert!(arrives(send(false)));
        receiver.evict_idle_streams(Duration::from_secs(3600), 0, "test");
        assert!(receiver.is_recv_failed(54));
        let told = [(54, StreamTerminalCause::ReceiveAbandoned)];
        assert_eq!(receiver.take_stream_terminals(), told);
        assert!(!arrives(late));
        assert!(
            receiver.refuses_packet(54, 3, false),
            "a reliable or control one"
        );
        assert!(arrives(send(false)));
        assert!(!receiver.is_recv_failed(54));
        let stream = receiver.try_stream(54).expect("open");
        assert!(!stream.with_reliability(|r| r.rx_accepted_undelivered()));
    }

    /// The runs of what was not kept, against a plain set.
    #[test]
    fn the_runs_of_unkept_sequences_are_a_set() {
        let mut random = 1u64;
        let mut below = |n: u64| {
            random = random
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1);
            (random >> 33) % n
        };
        for _ in 0..300 {
            let (mut runs, mut set) = (Unkept::default(), std::collections::BTreeSet::new());
            for _ in 0..40 {
                let (start, len) = (below(60), below(5));
                match below(8) {
                    0 => {
                        // Whole runs go: the one that `start` is in stays.
                        runs.forget_below(start);
                        let kept_from = runs.runs.first().map_or(u64::MAX, |run| run.0);
                        assert!(set.range(start..).next().is_none_or(|s| *s >= kept_from));
                        set.retain(|seq| *seq >= kept_from);
                    }
                    1 => {
                        if let Some(last) = set.pop_last() {
                            runs.take_back(last);
                        }
                    }
                    _ => {
                        runs.add(start, start + len);
                        set.extend(start..start + len);
                    }
                }
                assert!((0..70).all(|seq| runs.contains(seq) == set.contains(&seq)));
                assert!(runs.runs.is_sorted_by(|a, b| a.1 < b.0), "{runs:?}");
            }
        }
        let mut runs = Unkept::default();
        for seq in 0..2 * Unkept::MAX_RUNS as u64 {
            runs.add(2 * seq, 2 * seq + 1);
        }
        assert_eq!(runs.runs.len(), Unkept::MAX_RUNS);
    }

    /// A reset does not make a fire-and-forget stream wait for anything.
    #[test]
    fn a_reset_leaves_a_fire_and_forget_stream_one() {
        let (receiver, _) = admission_session(1, false, 1000);
        let arrive = |seq| {
            let stream = receiver.get_or_create_stream_for_packet(46, false, None);
            let accepted = stream.with_reliability(|r| r.on_receive(seq));
            (accepted, stream.reliable_mode())
        };
        assert_eq!(arrive(0), (true, false));
        receiver.apply_stream_reset(StreamReset {
            stream_id: 46,
            resume_at: 1,
        });
        assert_eq!(arrive(2), (true, false)); // 1 is lost and never sent again
    }

    /// A late reset does not outrank what the next stream says of itself, and
    /// neither does a late packet from before the reset.
    #[test]
    fn an_old_reset_does_not_block_a_reopened_stream() {
        let (receiver, _) = admission_session(1, false, 1000);
        receiver.apply_stream_reset(StreamReset {
            stream_id: 47,
            resume_at: 19,
        });
        let next_after = |seq| {
            let stream = receiver.get_or_create_stream_for_packet(47, true, Some(seq));
            stream.with_reliability(|r| {
                r.on_receive(seq);
                r.rx_ack_seq()
            })
        };
        assert_eq!(next_after(10), 19); // It becomes reliable by a late one,
        assert_eq!(next_after(10), 19); // and is.
        assert_eq!(next_after(20), 21);
    }

    /// A receiver that evicted a stream does not ask again for what it had.
    #[test]
    fn an_evicted_receiver_goes_on_where_it_stopped() {
        let (receiver, _) = admission_session(1, false, 1000);
        let next_after = |seq| {
            let stream = receiver.get_or_create_stream_for_packet(48, true, None);
            stream.with_reliability(|r| {
                r.on_receive(seq);
                r.rx_ack_seq()
            })
        };
        assert!((0..5).map(next_after).eq(1..=5));
        receiver.evict_idle_streams(Duration::from_secs(3600), 0, "test");
        assert!(!receiver.is_recv_failed(48));
        assert_eq!(next_after(5), 6);
        // With one missing, what came after it is lost with the stream.
        assert_eq!(next_after(7), 6);
        receiver.evict_idle_streams(Duration::from_secs(3600), 0, "test");
        assert!(receiver.is_recv_failed(48));
    }

    /// Nor does it take what it knew for new, or count the bytes again: the
    /// peer's credit is what it sent less what was consumed.
    #[test]
    fn an_evicted_receiver_remembers_its_resets_and_bytes() {
        let (receiver, _) = admission_session(1, false, 1000);
        let reset = |resume_at| {
            receiver.apply_stream_reset(StreamReset {
                stream_id: 49,
                resume_at,
            })
        };
        let consume = || {
            let stream = receiver.get_or_create_stream_for_packet(49, true, None);
            stream.on_bytes_consumed(100)
        };
        assert!(reset(3));
        assert_eq!(consume(), Some(100));
        receiver.evict_idle_streams(Duration::from_secs(3600), 0, "test");
        assert_eq!(consume(), Some(200));
        receiver.latch_recv_failed(49);
        assert!(!reset(3) && receiver.is_recv_failed(49));
        assert!(reset(4) && !receiver.is_recv_failed(49));
    }

    /// NHS-02: the two ends of a session compute the same incumbency
    /// tag, whichever of them initiated, and each verifies the other's.
    #[test]
    fn both_ends_of_a_session_agree_on_its_incumbency_tag() {
        let (init, resp) = session_pair();
        assert_eq!(init.session_id(), resp.session_id());
        let tag = init.rotation_tag(0xA, 0xB);
        assert_eq!(tag, resp.rotation_tag(0xA, 0xB));
        assert!(resp.verify_rotation_tag(0xA, 0xB, init.session_id(), &tag));
        // The responder of the incumbent may be the one re-initiating.
        let back = resp.rotation_tag(0xB, 0xA);
        assert!(init.verify_rotation_tag(0xB, 0xA, resp.session_id(), &back));
    }

    /// NHS-02: a tag proves incumbency only for the ids and the session
    /// it was made for, and only under that session's keys.
    #[test]
    fn an_incumbency_tag_verifies_only_for_what_it_was_made_for() {
        let (init, resp) = session_pair();
        let (other, _) = session_pair();
        let sid = init.session_id();
        let tag = init.rotation_tag(0xA, 0xB);
        assert!(resp.verify_rotation_tag(0xA, 0xB, sid, &tag));
        // Another claimed initiator or responder.
        assert!(!resp.verify_rotation_tag(0xC, 0xB, sid, &tag));
        assert!(!resp.verify_rotation_tag(0xA, 0xC, sid, &tag));
        // Another incumbent session named.
        assert!(!resp.verify_rotation_tag(0xA, 0xB, sid ^ 1, &tag));
        // A tag made under another session's keys, even when it names
        // this session.
        let forged = other.rotation_tag(0xA, 0xB);
        assert_ne!(forged, tag);
        assert!(!resp.verify_rotation_tag(0xA, 0xB, sid, &forged));
        // Truncated or empty.
        assert!(!resp.verify_rotation_tag(0xA, 0xB, sid, &tag[..31]));
        assert!(!resp.verify_rotation_tag(0xA, 0xB, sid, &[]));
    }

    /// NHS-02: the incumbency key is not one of the session's other
    /// keys, and it does not depend on which route-hop key is "tx".
    #[test]
    fn the_rotation_key_is_order_independent_and_distinct() {
        let a = [1u8; 32];
        let b = [2u8; 32];
        let k = crate::crypto::rotation_key(&a, &b);
        assert_eq!(k, crate::crypto::rotation_key(&b, &a));
        assert_ne!(k, a);
        assert_ne!(k, b);
        assert_ne!(k, crate::crypto::rotation_key(&a, &[3u8; 32]));
    }
}
