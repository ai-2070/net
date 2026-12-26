//! RedEX Distributed wire protocol — `SUBPROTOCOL_REDEX` and the four
//! `DISPATCH_REPLICA_SYNC` codes that ride on top of the existing
//! reliable-stream `Mesh::publish` machinery.
//!
//! Phase A scaffold of `docs/internal/plans/REDEX_DISTRIBUTED_PLAN.md`. Implements
//! the byte layouts pinned in §2 of that plan:
//!
//! - `SyncRequest`   (`0x20`, replica → leader)  — 55, 56 or 64 bytes
//!   (legacy, with the class byte, with the REPL-07 prefix digest).
//! - `SyncResponse`  (`0x21`, leader → replica) — variable; bounded by
//!   the matching request's `chunk_max`, plus an optional 8-byte
//!   prev digest (REPL-07).
//! - `SyncHeartbeat` (`0x22`, bidirectional)    — 52 bytes, plus one
//!   feature byte.
//! - `SyncNack`      (`0x23`, leader → replica) — variable; carries
//!   an optional UTF-8 diagnostic.
//! - `SyncRangeRequest` (`0x24`, replica → leader) and `SyncRangePart`
//!   (`0x25`, leader → replica): a byte range of the log in as many packets
//!   as it needs. Sent only to a leader whose heartbeat says it serves them.
//! - `SyncStateRequest` (`0x26`, replica → leader) and `SyncStatePart`
//!   (`0x27`, leader → replica): the same for the state of the typed store that
//!   folds the log, for a replica whose store needs events that the leader has
//!   trimmed.
//!
//! Encoding conventions (LOCKED, mirroring §2 of the plan):
//!
//! - Multi-byte integers are **little-endian, fixed-width** — no varints.
//! - The standard subprotocol header (`subprotocol_id: u16 LE` +
//!   `dispatch_code: u8`) prefixes every message — 3 bytes.
//! - `ChannelId` is the 32-byte BLAKE2s hash of the channel name.
//! - Length-prefixed strings: `(u16 LE len, [len] utf-8 bytes)`.
//! - Range encoding (used by future reserved variants): `(u64 LE start,
//!   u64 LE end)`, half-open `[start, end)`.
//!
//! Election is wire-free — `StandbyGroup` invokes RedEX's deterministic
//! `elect()` selection function from local state, so no `LEADER_ELECTION`
//! dispatch code exists. Reserved range `0x28..=0x2F` (8 codes) is held
//! for future variants.
//!
//! Codec layer only — daemon, heartbeat loop, election integration, and
//! `ReplicationCoordinator` itself land in Phases C / D / E.

use blake2::{
    digest::{consts::U32, FixedOutput, KeyInit, Mac},
    Blake2sMac,
};
use bytes::{Buf, BufMut};

use super::super::channel::ChannelName;

/// Subprotocol ID for RedEX Distributed replication. Claims `0x0E00`
/// in the `SUBPROTOCOLS.md` registry; the high byte (`0x0E`) is the
/// next free family above capability (`0x0C`) and reflex (`0x0D`).
pub const SUBPROTOCOL_REDEX: u16 = 0x0E00;

/// Replica → leader: ask for events `[since_seq, since_seq + chunk_max)`.
pub const DISPATCH_SYNC_REQUEST: u8 = 0x20;
/// Leader → replica: bounded chunk of events.
pub const DISPATCH_SYNC_RESPONSE: u8 = 0x21;
/// Bidirectional liveness + tail-seq heartbeat.
pub const DISPATCH_SYNC_HEARTBEAT: u8 = 0x22;
/// Leader → replica: structured rejection (typed `error_code`).
pub const DISPATCH_SYNC_NACK: u8 = 0x23;

/// Replica → leader: ask for a byte range of the log.
pub const DISPATCH_SYNC_RANGE_REQUEST: u8 = 0x24;
/// Leader → replica: one packet of the answer to a range request.
pub const DISPATCH_SYNC_RANGE_PART: u8 = 0x25;

/// Replica → leader: ask for a byte range of a typed store's state.
pub const DISPATCH_SYNC_STATE_REQUEST: u8 = 0x26;
/// Leader → replica: one packet of the answer to a state request.
pub const DISPATCH_SYNC_STATE_PART: u8 = 0x27;

/// [`SyncHeartbeat::features`]: the sender answers [`SyncRangeRequest`]s.
pub const SYNC_FEATURE_RANGES: u8 = 1;

/// [`SyncHeartbeat::features`]: the sender understands [`SYNC_FLAG_QUIET`].
/// A channel goes quiet only when every peer says so, because a peer
/// that predates the flag would take a quiet sender for a failed one.
pub const SYNC_FEATURE_QUIET: u8 = 2;

/// [`SyncHeartbeat::features`]: the sender answers [`SyncStateRequest`]s, if
/// only to say that it has no state to give.
pub const SYNC_FEATURE_STATE: u8 = 4;

/// The features of this version, for its heartbeats.
pub(super) const SYNC_FEATURES: u8 = SYNC_FEATURE_RANGES | SYNC_FEATURE_QUIET | SYNC_FEATURE_STATE;

/// [`SyncHeartbeat::features`]: not a capability but the sender's
/// state. It is quiet: its next heartbeat may be up to
/// [`QUIET_HEARTBEAT_FACTOR`] heartbeat intervals away, so its
/// receivers stretch its silence threshold by that much. Its next
/// heartbeat without the flag ends that.
pub const SYNC_FLAG_QUIET: u8 = 0x80;

/// How many heartbeat intervals apart a quiet sender's heartbeats are
/// (see [`SYNC_FLAG_QUIET`]). Fixed by the protocol, because a
/// receiver needs it to judge a sender's silence.
pub const QUIET_HEARTBEAT_FACTOR: u64 = 20;

/// Reserved range upper bound (exclusive) for future
/// `DISPATCH_REPLICA_SYNC` variants. `0x28..0x2F` is unassigned;
/// document each new code in `SUBPROTOCOLS.md` as it lands.
pub const DISPATCH_REPLICA_SYNC_RESERVED_END: u8 = 0x30;

/// Fixed encoded size of a v0.2 [`SyncRequest`] message including
/// the 3-byte subprotocol header. Legacy peers serialize at this
/// size; v0.3 Phase D adds one trailing class byte (see
/// [`SYNC_REQUEST_SIZE_V2_CLASS`]). The decoder accepts both
/// sizes — frames missing the trailing byte decode as
/// [`BandwidthClass::Foreground`](super::bandwidth::BandwidthClass::Foreground).
pub const SYNC_REQUEST_SIZE: usize = 3 + 32 + 8 + 4 + 8; // 55

/// v0.3 Phase D encoded size — `SYNC_REQUEST_SIZE` plus one byte
/// for the wire-encoded [`BandwidthClass`](super::bandwidth::BandwidthClass).
/// New senders always emit this size; new readers accept both
/// sizes (legacy 55-byte frames degrade to `Foreground`).
pub const SYNC_REQUEST_SIZE_V2_CLASS: usize = SYNC_REQUEST_SIZE + 1; // 56

/// Encoded size of a [`SyncRequest`] that carries a
/// [`prefix_digest`](SyncRequest::prefix_digest) (BUG_AUDIT_2026_11_14
/// REPL-07): [`SYNC_REQUEST_SIZE_V2_CLASS`] plus the 8-byte digest. A
/// request without one is still sent at the 56-byte size, and a decoder
/// that predates the field reads the class byte and ignores the rest.
pub const SYNC_REQUEST_SIZE_V3_DIGEST: usize = SYNC_REQUEST_SIZE_V2_CLASS + 8; // 64

/// Encoded size of a [`SyncHeartbeat`] message without features,
/// including the 3-byte subprotocol header. One that has any is a byte
/// longer; a decoder that predates the byte ignores it.
pub const SYNC_HEARTBEAT_SIZE: usize = 3 + 32 + 8 + 1 + 8; // 52

/// Domain-separation label for the BLAKE2s hash that turns a channel
/// name into a 32-byte `ChannelId`. Picked once, frozen — changing it
/// would invalidate every `ChannelId` on the wire.
const CHANNEL_ID_LABEL: &[u8] = b"redex-channel-id-v1";

/// 32-byte channel identifier — BLAKE2s of the channel name with a
/// domain-separation label. Distinct from `ChannelName::hash() -> u16`
/// (the routing hint), which has routine collisions at mesh scale.
/// The replication protocol needs an identifier with negligible
/// collision probability so two channels can't accidentally observe
/// each other's heartbeats.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ChannelId([u8; 32]);

impl ChannelId {
    /// Compute the `ChannelId` for a channel name.
    pub fn from_name(name: &ChannelName) -> Self {
        Self::from_str_internal(name.as_str())
    }

    /// Internal helper so tests can hash literal strings without
    /// constructing a [`ChannelName`].
    #[expect(
        clippy::expect_used,
        reason = "Blake2sMac::new_from_slice rejects only keys longer than 32 bytes; CHANNEL_ID_LABEL is a short compile-time-constant label"
    )]
    fn from_str_internal(s: &str) -> Self {
        let mut mac = <Blake2sMac<U32> as KeyInit>::new_from_slice(CHANNEL_ID_LABEL)
            .expect("BLAKE2s accepts variable-length keys");
        Mac::update(&mut mac, s.as_bytes());
        let bytes = mac.finalize_fixed();
        let mut out = [0u8; 32];
        out.copy_from_slice(&bytes);
        Self(out)
    }

    /// Construct from raw bytes — used by the decode path.
    pub const fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    /// Borrow the 32-byte representation.
    pub fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }
}

/// `ReplicaState` discriminator carried on the wire in
/// [`SyncHeartbeat`] messages. The four-state model is pinned at §3 of
/// the plan; this enum is the encoding view of those states.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplicaRole {
    /// Sole appender for the channel.
    Leader = 0,
    /// Catching up or steady-state lagging by ≤ 1 heartbeat.
    Replica = 1,
    /// Brief transient: leader-loss detected, computing the
    /// deterministic election winner. Microseconds; not a broadcast wait.
    Candidate = 2,
    /// Holds the channel's storage but has no replica role.
    Idle = 3,
}

impl ReplicaRole {
    fn from_wire(byte: u8) -> Option<Self> {
        match byte {
            0 => Some(Self::Leader),
            1 => Some(Self::Replica),
            2 => Some(Self::Candidate),
            3 => Some(Self::Idle),
            _ => None,
        }
    }

    fn to_wire(self) -> u8 {
        self as u8
    }
}

/// Typed rejection error in [`SyncNack`]. Replicas key their retry
/// policy on the variant — never silently treat as transport-level
/// failure (the reliable-stream layer surfaces transport errors
/// separately).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SyncNackError {
    /// Receiver is not the leader for this channel. Replica should
    /// re-resolve leadership via `Mesh::find_chain_holders`.
    NotLeader = 1,
    /// `since_seq` lies outside the leader's retained range. Replica
    /// should trim its local tail and retry from the leader's first
    /// available seq.
    BadRange = 2,
    /// Leader is currently saturated. Replica should exponentially
    /// back off and retry the same request.
    Backpressure = 3,
    /// Channel was closed. Replica withdraws its role and emits a
    /// metric.
    ChannelClosed = 4,
    /// BUG_AUDIT_2026_11_14 REPL-01: the event at `since_seq` is too
    /// large for a [`SyncResponse`] to carry in one subprotocol event,
    /// the only transport replication has. The replica must not skip it
    /// (that would lose it): it holds position and reports, as for
    /// `Backpressure`. A replica that predates this code fails to
    /// decode the NACK and drops it, which is the old outcome.
    EventTooLarge = 5,
    /// BUG_AUDIT_2026_11_14 REPL-07: the replica's log disagrees with
    /// the leader's below `since_seq`: its
    /// [`prefix_digest`](SyncRequest::prefix_digest) differs from the
    /// leader's chain digest there, or it holds entries past the
    /// leader's tail. Appending anything after that point would serve a
    /// history the leader never had, so the replica must stop and be
    /// rebuilt. A replica that predates this code fails to decode the
    /// NACK and drops it; its request then simply goes unanswered.
    Diverged = 6,
    /// The leader cannot give the state that a [`SyncStateRequest`] asks for:
    /// it has no such store open, or one that skipped an event. The detail
    /// says why. Only ever an answer to that request, so a replica that
    /// predates this code never gets it.
    NoState = 7,
    /// The snapshot that a [`SyncStateRequest`] names is not served any more:
    /// the leader has trimmed what follows it, or let it go. The replica starts
    /// over with another. Like `NoState`, only an answer to that request.
    StateGone = 8,
}

impl SyncNackError {
    fn from_wire(byte: u8) -> Option<Self> {
        match byte {
            1 => Some(Self::NotLeader),
            2 => Some(Self::BadRange),
            3 => Some(Self::Backpressure),
            4 => Some(Self::ChannelClosed),
            5 => Some(Self::EventTooLarge),
            6 => Some(Self::Diverged),
            7 => Some(Self::NoState),
            8 => Some(Self::StateGone),
            _ => None,
        }
    }

    fn to_wire(self) -> u8 {
        self as u8
    }
}

/// One event record inside a [`SyncResponse`] chunk. `event_seq`
/// values are strictly increasing across a chunk; gaps within a chunk
/// are not permitted (gaps come as explicit skip-ahead in Phase D).
///
/// `payload` is a [`bytes::Bytes`] so the leader can carry a refcount
/// slice of the heap-segment zero-copy through `to_bytes`, and the
/// replica can pass it into `append_batch` without re-allocating.
/// Pre-fix (`payload: Vec<u8>`) the leader copied each payload twice
/// (segment→Vec at `handle_sync_request`, Vec→wire at `to_bytes`) and
/// the replica copied once more (`Bytes::from(payload.clone())` in
/// `apply_sync_response`, which is a Vec clone + alloc, NOT a
/// refcount bump). Per PERF_AUDIT_2026_06_10_FULL_CRATE.md §5.2/§5.4.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SyncEvent {
    /// Monotonic sequence number assigned by the channel's leader.
    pub event_seq: u64,
    /// Opaque event body bytes — the layer-7 payload.
    pub payload: bytes::Bytes,
}

/// Replica → leader: pull request for events
/// `[since_seq, since_seq + chunk_max)`. 55 bytes (v0.2 legacy),
/// 56 bytes (v0.3 Phase D with trailing class byte), or 64 bytes
/// with the trailing REPL-07 prefix digest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SyncRequest {
    /// 32-byte BLAKE2s hash of the channel name.
    pub channel_id: ChannelId,
    /// First sequence number the replica wants from the leader's
    /// retained range. Inclusive.
    pub since_seq: u64,
    /// Maximum payload bytes the leader may send in the matching
    /// [`SyncResponse`].
    pub chunk_max: u32,
    /// Replica-minted correlation token. The leader echoes it
    /// verbatim on the matching `SyncResponse` / `SyncNack`. The
    /// replica's `OutstandingRequests` set holds the minted token
    /// until the response lands; responses or NACKs whose token
    /// is not in the set are dropped. Random 64-bit value drawn
    /// from `getrandom` per request so a stale NACK from a prior
    /// epoch (or any peer that observed wire traffic) cannot match
    /// an in-flight request the replica is currently waiting on.
    pub request_id: u64,
    /// v0.3 Phase D per-request bandwidth-class hint. Receiver-
    /// stamped; the leader's admission gate honors this in
    /// preference to the channel's
    /// [`ReplicationConfig::default_bandwidth_class`](super::replication_config::ReplicationConfig).
    /// Encoded as a 1-byte trailing field on the wire; legacy
    /// 55-byte frames omit it and decode as
    /// [`BandwidthClass::Foreground`](super::bandwidth::BandwidthClass::Foreground).
    pub class: super::bandwidth::BandwidthClass,
    /// BUG_AUDIT_2026_11_14 REPL-07: the replica's chain digest of
    /// everything below `since_seq`
    /// ([`RedexFile::chain_digest_before`](super::RedexFile::chain_digest_before)).
    /// The leader compares it with its own and answers
    /// [`SyncNackError::Diverged`] on a mismatch, so a replica whose
    /// log differs anywhere below the join point is told so instead of
    /// appending the leader's events after it. `None` (the replica
    /// cannot vouch for its prefix, or predates the field) skips the
    /// check. Encoded as 8 trailing bytes after `class`.
    pub prefix_digest: Option<u64>,
}

/// Leader → replica: bounded chunk of events answering the matching
/// [`SyncRequest`]. Variable size; bounded by `chunk_max` from the
/// request side.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SyncResponse {
    /// 32-byte BLAKE2s hash of the channel name.
    pub channel_id: ChannelId,
    /// Sequence number of `events[0]` in this chunk. Replicas use
    /// this to detect server-side trimming (`first_seq` greater than
    /// the request's `since_seq` means the leader no longer retains
    /// the requested range).
    pub first_seq: u64,
    /// **R-5 disambiguation:** leader's first retained seq at the
    /// time of this response. Lets the replica tell a legitimate
    /// retention trim (`first_seq == leader_first_retained_seq`) from
    /// a divergent-log split-brain (`first_seq >
    /// leader_first_retained_seq` AND replica's local tail had data
    /// in `[leader_first_retained_seq, first_seq)`). The replica
    /// still does the skip-ahead in both cases (safety) but
    /// observability-wise the divergence case is flagged with a
    /// distinct metric for operator review.
    pub leader_first_retained_seq: u64,
    /// Echo of the matching `SyncRequest::request_id`. Replicas
    /// drop responses whose token is not in their in-flight set
    /// (per-leader pending state). Without this, a stale response
    /// from a prior request the replica had already timed out and
    /// re-issued would land on the current request's apply path.
    pub request_id: u64,
    /// In-order event records. `event_seq` increases monotonically
    /// across the slice; no gaps within a chunk.
    pub events: Vec<SyncEvent>,
    /// BUG_AUDIT_2026_11_14 REPL-07: the leader's chain digest of
    /// everything below `first_seq`. A replica that holds that prefix
    /// checks it against its own; one that holds nothing there (after a
    /// skip-ahead) adopts it, so its later requests can be checked.
    /// `None` when the leader cannot vouch for the prefix or predates the
    /// field. Encoded as 8 trailing bytes after the events, which a
    /// decoder that predates the field ignores.
    pub prev_digest: Option<u64>,
}

/// Bidirectional liveness heartbeat. Leader emits these to all
/// replicas at `heartbeat_ms` cadence; replicas emit their own
/// `tail_seq` back to the leader so the leader can observe lag.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SyncHeartbeat {
    /// 32-byte BLAKE2s hash of the channel name.
    pub channel_id: ChannelId,
    /// Sender's current tail sequence number.
    pub tail_seq: u64,
    /// Sender's `ReplicaState` — operator-facing observability only;
    /// receivers don't make routing decisions on this field (those
    /// route through the capability layer's `causal:` tags).
    pub role: ReplicaRole,
    /// Sender's monotonic-clock milliseconds. Used **only** for drift
    /// detection (operator-facing); never consumed for ordering or
    /// liveness logic — those route through `tail_seq` + reliable-
    /// stream ack accounting.
    pub wall_clock_ms: u64,
    /// What the sender can do beyond the original protocol, as
    /// `SYNC_FEATURE_*` bits. Zero from a peer that predates the field.
    pub features: u8,
}

/// Replica → leader: ask for `len` bytes of the log seen as a byte stream
/// from `since_seq`, starting `offset` bytes in. The stream is each event in
/// order as `event_seq (u64 LE) ‖ payload_len (u32 LE) ‖ payload`, so it can
/// carry an event of any size and any number of events. Answered by
/// [`SyncRangePart`]s, or refused by a [`SyncNack`] as a [`SyncRequest`] is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SyncRangeRequest {
    /// 32-byte BLAKE2s hash of the channel name.
    pub channel_id: ChannelId,
    /// The event the byte stream starts at: the replica's tail.
    pub since_seq: u64,
    /// First byte wanted, counted from the start of the stream.
    pub offset: u64,
    /// Bytes wanted. The leader may send fewer.
    pub len: u32,
    /// Replica-minted correlation token, echoed on every part.
    pub request_id: u64,
    /// Bandwidth class, as on [`SyncRequest::class`].
    pub class: super::bandwidth::BandwidthClass,
    /// The replica's chain digest below `since_seq`, checked as
    /// [`SyncRequest::prefix_digest`] is.
    pub prefix_digest: Option<u64>,
}

/// Leader → replica: one packet of the answer to a [`SyncRangeRequest`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SyncRangePart {
    /// 32-byte BLAKE2s hash of the channel name.
    pub channel_id: ChannelId,
    /// Echo of [`SyncRangeRequest::request_id`].
    pub request_id: u64,
    /// Echo of [`SyncRangeRequest::since_seq`].
    pub since_seq: u64,
    /// Where `bytes` start in the stream.
    pub offset: u64,
    /// Where the whole answer ends in the stream, the same on every part.
    pub reply_end: u64,
    /// The leader's chain digest below `since_seq`, as on
    /// [`SyncResponse::prev_digest`].
    pub prev_digest: Option<u64>,
    /// Stream bytes. Empty only when the leader has nothing at `offset`.
    pub bytes: bytes::Bytes,
}

/// Replica → leader: ask for `len` bytes, from `offset` on, of a snapshot of
/// the typed store that folds this log on the leader. Answered by
/// [`SyncStatePart`]s, or refused by a [`SyncNack`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SyncStateRequest {
    /// 32-byte BLAKE2s hash of the channel name.
    pub channel_id: ChannelId,
    /// The replica's tail. For the operator; the leader does not need it.
    pub since_seq: u64,
    /// The kind of store: 1 for tasks, 2 for memories.
    pub kind: u8,
    /// The snapshot asked for ([`SyncStatePart::digest`]). `None` for the one
    /// the leader has or makes, with `offset` 0. Zero on the wire.
    pub snapshot: Option<[u8; 32]>,
    /// First byte wanted.
    pub offset: u64,
    /// Bytes wanted. The leader may send fewer.
    pub len: u32,
    /// Replica-minted correlation token, echoed on every part.
    pub request_id: u64,
    /// Bandwidth class, as on [`SyncRequest::class`].
    pub class: super::bandwidth::BandwidthClass,
}

/// Leader → replica: one packet of the answer to a [`SyncStateRequest`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SyncStatePart {
    /// 32-byte BLAKE2s hash of the channel name.
    pub channel_id: ChannelId,
    /// Echo of [`SyncStateRequest::request_id`].
    pub request_id: u64,
    /// The last event the state reflects. The leader has every later one.
    pub through_seq: u64,
    /// The leader's chain digest below `through_seq + 1`.
    pub chain_digest: u64,
    /// The length of the whole snapshot.
    pub total_len: u64,
    /// The digest of the whole snapshot, with the channel, the kind of store
    /// and the two fields above it. It also names the snapshot.
    pub digest: [u8; 32],
    /// Where `bytes` start in the snapshot.
    pub offset: u64,
    /// Where the whole answer ends in the snapshot, the same on every part.
    pub reply_end: u64,
    /// Snapshot bytes.
    pub bytes: bytes::Bytes,
}

/// Leader → replica: structured rejection. The leader MUST emit this
/// (rather than silently closing the stream) on every rejection
/// reason that isn't a transport-level failure — silent close is
/// reserved for the latter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SyncNack {
    /// 32-byte BLAKE2s hash of the channel name.
    pub channel_id: ChannelId,
    /// Echoes the rejected request's `since_seq` so the replica can
    /// correlate the NACK with the in-flight request that triggered
    /// it.
    pub since_seq: u64,
    /// Typed rejection reason. Replicas key their retry policy here.
    pub error_code: SyncNackError,
    /// Leader's first-retained sequence at the time of the reject.
    /// Populated by the leader on `BadRange` so the replica can
    /// `skip_to(leader_first_retained_seq)` in one round trip
    /// instead of advancing by one per `BadRange` cycle. Set to
    /// `0` on other error codes; receivers ignore it outside the
    /// `BadRange` arm.
    pub leader_first_retained_seq: u64,
    /// Echo of the matching `SyncRequest::request_id`. Replicas
    /// drop NACKs whose token is not in their in-flight set.
    /// Without this, a stale `BadRange` NACK from a prior request
    /// the replica had timed out and re-issued would still drive
    /// `skip_to` on the local file — destructive on retry.
    pub request_id: u64,
    /// Optional human-readable diagnostic. UTF-8 encoded; may be
    /// empty. The replica's retry policy keys off `error_code` only —
    /// `detail` is for operator logs.
    pub detail: String,
}

/// Errors surfacing from the decode path. Mirrors the typed-error
/// shape the rest of the substrate uses for fallible decoders.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum WireError {
    /// Buffer is shorter than the encoded message demands.
    #[error("redex wire truncated: need {need} bytes, have {have}")]
    Truncated {
        /// Minimum bytes the decoder needed to make progress.
        need: usize,
        /// Bytes actually available in the input.
        have: usize,
    },
    /// Subprotocol header doesn't match `SUBPROTOCOL_REDEX`.
    #[error("redex wire subprotocol mismatch: got {got:#06x}, expected {SUBPROTOCOL_REDEX:#06x}")]
    SubprotocolMismatch {
        /// Subprotocol id observed in the header.
        got: u16,
    },
    /// Dispatch code doesn't match the decoder being invoked, or
    /// falls outside the reserved `0x20..=0x2F` range entirely.
    #[error("redex wire dispatch code {got:#04x} does not match expected {expected:#04x}")]
    DispatchMismatch {
        /// Dispatch byte observed in the header.
        got: u8,
        /// Dispatch byte the decoder being invoked is keyed on.
        expected: u8,
    },
    /// `role` byte in a [`SyncHeartbeat`] is outside the `0..=3`
    /// range the four-state model pins.
    #[error("redex wire role byte {0} is not a valid ReplicaRole (0..=3)")]
    BadRole(u8),
    /// `error_code` byte in a [`SyncNack`] is outside the `1..=6`
    /// range the typed-error variants pin.
    #[error("redex wire error_code {0} is not a valid SyncNackError (1..=6)")]
    BadErrorCode(u8),
    /// `detail` bytes in a [`SyncNack`] are not valid UTF-8.
    #[error("redex wire NACK detail is not valid UTF-8")]
    InvalidUtf8,
}

/// Write the standard 3-byte subprotocol header
/// (`SUBPROTOCOL_REDEX` + `dispatch_code`) to `buf`.
fn put_header(buf: &mut Vec<u8>, dispatch: u8) {
    buf.put_u16_le(SUBPROTOCOL_REDEX);
    buf.put_u8(dispatch);
}

/// Validate the standard 3-byte subprotocol header on `data` and
/// return the remaining payload slice. Errors on truncation,
/// subprotocol mismatch, or dispatch-code mismatch.
fn check_header(data: &[u8], expected_dispatch: u8) -> Result<&[u8], WireError> {
    if data.len() < 3 {
        return Err(WireError::Truncated {
            need: 3,
            have: data.len(),
        });
    }
    let mut cursor = &data[..3];
    let subprotocol = cursor.get_u16_le();
    let dispatch = cursor.get_u8();
    if subprotocol != SUBPROTOCOL_REDEX {
        return Err(WireError::SubprotocolMismatch { got: subprotocol });
    }
    if dispatch != expected_dispatch {
        return Err(WireError::DispatchMismatch {
            got: dispatch,
            expected: expected_dispatch,
        });
    }
    Ok(&data[3..])
}

/// Read a `ChannelId` from `cursor`. Caller is responsible for
/// ensuring `cursor.remaining() >= 32`.
fn get_channel_id(cursor: &mut &[u8]) -> ChannelId {
    let mut id = [0u8; 32];
    id.copy_from_slice(&cursor[..32]);
    cursor.advance(32);
    ChannelId::from_bytes(id)
}

// ============================================================================
// SyncRequest — 0x20, replica → leader
// ============================================================================

impl SyncRequest {
    /// Serialize to bytes: [`SYNC_REQUEST_SIZE_V2_CLASS`] (56 bytes),
    /// or [`SYNC_REQUEST_SIZE_V3_DIGEST`] (64 bytes) when a
    /// [`prefix_digest`](Self::prefix_digest) is present.
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut buf = Vec::with_capacity(SYNC_REQUEST_SIZE_V3_DIGEST);
        put_header(&mut buf, DISPATCH_SYNC_REQUEST);
        buf.put_slice(self.channel_id.as_bytes());
        buf.put_u64_le(self.since_seq);
        buf.put_u32_le(self.chunk_max);
        buf.put_u64_le(self.request_id);
        buf.put_u8(self.class.as_u8());
        if let Some(digest) = self.prefix_digest {
            buf.put_u64_le(digest);
            debug_assert_eq!(buf.len(), SYNC_REQUEST_SIZE_V3_DIGEST);
        } else {
            debug_assert_eq!(buf.len(), SYNC_REQUEST_SIZE_V2_CLASS);
        }
        buf
    }

    /// Deserialize from bytes. Accepts v0.2 (55 bytes), v0.3 Phase D
    /// (56 bytes) and REPL-07 (64 bytes) frames. A frame without the
    /// 8-byte trailer decodes with `prefix_digest = None`; a v0.2 frame
    /// missing the trailing class byte decodes as
    /// [`BandwidthClass::Foreground`](super::bandwidth::BandwidthClass::Foreground)
    /// for backward compat. An unknown class discriminant value
    /// (forward-compat) also decodes as `Foreground` — see
    /// [`BandwidthClass::from_wire_or_default`](super::bandwidth::BandwidthClass::from_wire_or_default).
    pub fn from_bytes(data: &[u8]) -> Result<Self, WireError> {
        let payload = check_header(data, DISPATCH_SYNC_REQUEST)?;
        if payload.len() < SYNC_REQUEST_SIZE - 3 {
            return Err(WireError::Truncated {
                need: SYNC_REQUEST_SIZE,
                have: data.len(),
            });
        }
        let mut cursor = payload;
        let channel_id = get_channel_id(&mut cursor);
        let since_seq = cursor.get_u64_le();
        let chunk_max = cursor.get_u32_le();
        let request_id = cursor.get_u64_le();
        // Trailing class byte (v0.3+ Phase D). Absent on legacy
        // 55-byte frames; defaults to Foreground.
        let class = if cursor.has_remaining() {
            super::bandwidth::BandwidthClass::from_wire_or_default(cursor.get_u8())
        } else {
            super::bandwidth::BandwidthClass::default()
        };
        // Trailing prefix digest (REPL-07). Absent on 55- and 56-byte
        // frames. A partial one is malformed, not "no digest": read as
        // absent it would silently skip the divergence check. Bytes past
        // a whole digest are left for future fields.
        let prefix_digest = match cursor.remaining() {
            0 => None,
            n if n < 8 => {
                return Err(WireError::Truncated {
                    need: SYNC_REQUEST_SIZE_V3_DIGEST,
                    have: data.len(),
                })
            }
            _ => Some(cursor.get_u64_le()),
        };
        Ok(Self {
            channel_id,
            since_seq,
            chunk_max,
            request_id,
            class,
            prefix_digest,
        })
    }
}

// ============================================================================
// SyncResponse — 0x21, leader → replica
// ============================================================================

/// A [`SyncResponse`]'s fixed bytes: the 3-byte subprotocol header,
/// `channel_id` (32), `first_seq`, `leader_first_retained_seq` and
/// `request_id` (8 each), the event count (4) and the trailing
/// `prev_digest` (8, REPL-07). Each event adds 8 + 4 + its payload.
pub const SYNC_RESPONSE_FIXED_BYTES: usize = 3 + 32 + 8 + 8 + 8 + 4 + 8;

impl SyncResponse {
    /// Serialize to bytes. Variable size: header + 32 + 8 + 8 + 8 +
    /// 4 + Σ(8 + 4 + payload.len()) over events, + 8 when
    /// [`prev_digest`](Self::prev_digest) is present (REPL-07).
    /// (R-23: added 8 bytes for `request_id` echo.)
    pub fn to_bytes(&self) -> Vec<u8> {
        // Cap the pre-allocation against `u32::MAX` — `event_count`
        // is the wire-format width, so we can't honestly encode
        // more than `u32::MAX` events anyway, and on 32-bit hosts
        // the multiplication below would overflow `usize` otherwise.
        let events_size: usize = self.events.iter().map(|e| 8 + 4 + e.payload.len()).sum();
        let mut buf = Vec::with_capacity(SYNC_RESPONSE_FIXED_BYTES + events_size);
        put_header(&mut buf, DISPATCH_SYNC_RESPONSE);
        buf.put_slice(self.channel_id.as_bytes());
        buf.put_u64_le(self.first_seq);
        buf.put_u64_le(self.leader_first_retained_seq);
        buf.put_u64_le(self.request_id);
        // `events.len()` wider than u32::MAX is impossible to
        // represent on the wire — clamp via saturating cast. In
        // practice callers honor `chunk_max` (bounded u32) so the
        // saturation is dead code, but stay safe.
        debug_assert!(
            self.events.len() <= u32::MAX as usize,
            "events.len() {} exceeds u32::MAX",
            self.events.len()
        );
        let event_count = u32::try_from(self.events.len()).unwrap_or(u32::MAX);
        buf.put_u32_le(event_count);
        for event in &self.events {
            buf.put_u64_le(event.event_seq);
            debug_assert!(event.payload.len() <= u32::MAX as usize);
            let payload_len = u32::try_from(event.payload.len()).unwrap_or(u32::MAX);
            buf.put_u32_le(payload_len);
            buf.put_slice(&event.payload);
        }
        if let Some(digest) = self.prev_digest {
            buf.put_u64_le(digest);
        }
        buf
    }

    /// Deserialize from bytes. Errors on truncation or header
    /// mismatch. Validates each event-record's length prefix
    /// against the remaining buffer so a malformed `payload_len`
    /// can't trigger a panic.
    pub fn from_bytes(data: &[u8]) -> Result<Self, WireError> {
        let payload = check_header(data, DISPATCH_SYNC_RESPONSE)?;
        let prefix_needed = 32 + 8 + 8 + 8 + 4;
        if payload.len() < prefix_needed {
            return Err(WireError::Truncated {
                need: 3 + prefix_needed,
                have: data.len(),
            });
        }
        let mut cursor = payload;
        let channel_id = get_channel_id(&mut cursor);
        let first_seq = cursor.get_u64_le();
        let leader_first_retained_seq = cursor.get_u64_le();
        let request_id = cursor.get_u64_le();
        let event_count = cursor.get_u32_le() as usize;
        // R-36: cap the pre-allocation at 4096 events to bound a
        // hostile `event_count` (e.g. peer sending a maximum-u32
        // count without the matching payload bytes). Legitimate
        // chunks above 4096 events incur progressive grow-and-
        // copy, but the byte budget (`chunk_max` ≤ 64 MiB)
        // means an over-4096-event chunk averages payload <
        // 16 KiB / event, which is comfortably small.
        let mut events = Vec::with_capacity(event_count.min(4096));
        for _ in 0..event_count {
            if cursor.remaining() < 8 + 4 {
                // Report total bytes needed correctly —
                // consumed-so-far + still-needed.
                let consumed = data.len() - cursor.remaining();
                return Err(WireError::Truncated {
                    need: consumed + (8 + 4),
                    have: data.len(),
                });
            }
            let event_seq = cursor.get_u64_le();
            let payload_len = cursor.get_u32_le() as usize;
            if cursor.remaining() < payload_len {
                let consumed = data.len() - cursor.remaining();
                // checked_add — on 32-bit targets a u32 payload_len
                // close to u32::MAX would overflow the plain `+`
                // expression (consumed ≥ payload_len lower-bound
                // doesn't shrink the danger window). Same fix shape
                // as the umbrella's L-9 for BufferedEvents.
                let need = consumed
                    .checked_add(payload_len)
                    .ok_or(WireError::Truncated {
                        need: usize::MAX,
                        have: data.len(),
                    })?;
                return Err(WireError::Truncated {
                    need,
                    have: data.len(),
                });
            }
            // Wire input is borrowed — there's no zero-copy slice
            // we could hand out without keeping `data` alive across
            // the return. Materialize once into a `Bytes` so the
            // downstream apply path (`apply_sync_response` →
            // `append_batch`) gets refcount semantics from here
            // forward. Per §5.2 — the wire→Bytes alloc is the one
            // unavoidable copy on the replica receive path; the
            // rest of the apply pipeline is now refcount-clones.
            let event_payload = bytes::Bytes::copy_from_slice(&cursor[..payload_len]);
            cursor.advance(payload_len);
            events.push(SyncEvent {
                event_seq,
                payload: event_payload,
            });
        }
        // Trailing prev digest (REPL-07), absent from older leaders.
        let prev_digest = (cursor.remaining() >= 8).then(|| cursor.get_u64_le());
        Ok(Self {
            channel_id,
            first_seq,
            leader_first_retained_seq,
            request_id,
            events,
            prev_digest,
        })
    }
}

// ============================================================================
// SyncHeartbeat — 0x22, bidirectional
// ============================================================================

impl SyncHeartbeat {
    /// Serialize to bytes: [`SYNC_HEARTBEAT_SIZE`] (52), and one more when
    /// [`features`](Self::features) has any.
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut buf = Vec::with_capacity(SYNC_HEARTBEAT_SIZE + 1);
        put_header(&mut buf, DISPATCH_SYNC_HEARTBEAT);
        buf.put_slice(self.channel_id.as_bytes());
        buf.put_u64_le(self.tail_seq);
        buf.put_u8(self.role.to_wire());
        buf.put_u64_le(self.wall_clock_ms);
        debug_assert_eq!(buf.len(), SYNC_HEARTBEAT_SIZE);
        if self.features != 0 {
            buf.put_u8(self.features);
        }
        buf
    }

    /// Deserialize from bytes. Errors on truncation, header
    /// mismatch, or `role` byte outside `0..=3`.
    pub fn from_bytes(data: &[u8]) -> Result<Self, WireError> {
        let payload = check_header(data, DISPATCH_SYNC_HEARTBEAT)?;
        if payload.len() < SYNC_HEARTBEAT_SIZE - 3 {
            return Err(WireError::Truncated {
                need: SYNC_HEARTBEAT_SIZE,
                have: data.len(),
            });
        }
        let mut cursor = payload;
        let channel_id = get_channel_id(&mut cursor);
        let tail_seq = cursor.get_u64_le();
        let role_byte = cursor.get_u8();
        let role = ReplicaRole::from_wire(role_byte).ok_or(WireError::BadRole(role_byte))?;
        let wall_clock_ms = cursor.get_u64_le();
        let features = if cursor.has_remaining() {
            cursor.get_u8()
        } else {
            0
        };
        Ok(Self {
            channel_id,
            tail_seq,
            role,
            wall_clock_ms,
            features,
        })
    }
}

// ============================================================================
// SyncRangeRequest — 0x24, replica → leader
// SyncRangePart    — 0x25, leader → replica
// ============================================================================

/// Encoded size of a [`SyncRangeRequest`], including the 3-byte header.
pub const SYNC_RANGE_REQUEST_SIZE: usize = 3 + 32 + 8 + 8 + 4 + 8 + 1 + 1 + 8;

/// A [`SyncRangePart`]'s bytes besides the stream bytes it carries.
const SYNC_RANGE_PART_FIXED_BYTES: usize = 3 + 32 + 8 + 8 + 8 + 8 + 1 + 8;

/// The most stream bytes one [`SyncRangePart`] carries: what fits one packet.
pub const SYNC_RANGE_PART_MAX_BYTES: usize =
    net_wire::protocol::MAX_EVENT_SIZE - SYNC_RANGE_PART_FIXED_BYTES;

/// Write an optional digest at a fixed width: a presence byte, then the value.
fn put_digest(buf: &mut Vec<u8>, digest: Option<u64>) {
    buf.put_u8(u8::from(digest.is_some()));
    buf.put_u64_le(digest.unwrap_or(0));
}

/// The inverse of [`put_digest`]. Caller ensures 9 bytes remain.
fn get_digest(cursor: &mut &[u8]) -> Option<u64> {
    let present = cursor.get_u8() != 0;
    let value = cursor.get_u64_le();
    present.then_some(value)
}

impl SyncRangeRequest {
    /// Serialize to [`SYNC_RANGE_REQUEST_SIZE`] bytes.
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut buf = Vec::with_capacity(SYNC_RANGE_REQUEST_SIZE);
        put_header(&mut buf, DISPATCH_SYNC_RANGE_REQUEST);
        buf.put_slice(self.channel_id.as_bytes());
        buf.put_u64_le(self.since_seq);
        buf.put_u64_le(self.offset);
        buf.put_u32_le(self.len);
        buf.put_u64_le(self.request_id);
        buf.put_u8(self.class.as_u8());
        put_digest(&mut buf, self.prefix_digest);
        debug_assert_eq!(buf.len(), SYNC_RANGE_REQUEST_SIZE);
        buf
    }

    /// Deserialize from bytes. Bytes past the known fields are left for
    /// future ones.
    pub fn from_bytes(data: &[u8]) -> Result<Self, WireError> {
        let mut cursor = check_header(data, DISPATCH_SYNC_RANGE_REQUEST)?;
        if data.len() < SYNC_RANGE_REQUEST_SIZE {
            return Err(WireError::Truncated {
                need: SYNC_RANGE_REQUEST_SIZE,
                have: data.len(),
            });
        }
        Ok(Self {
            channel_id: get_channel_id(&mut cursor),
            since_seq: cursor.get_u64_le(),
            offset: cursor.get_u64_le(),
            len: cursor.get_u32_le(),
            request_id: cursor.get_u64_le(),
            class: super::bandwidth::BandwidthClass::from_wire_or_default(cursor.get_u8()),
            prefix_digest: get_digest(&mut cursor),
        })
    }
}

impl SyncRangePart {
    /// Serialize to bytes: a fixed header, then the stream bytes.
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut buf = Vec::with_capacity(SYNC_RANGE_PART_FIXED_BYTES + self.bytes.len());
        put_header(&mut buf, DISPATCH_SYNC_RANGE_PART);
        buf.put_slice(self.channel_id.as_bytes());
        buf.put_u64_le(self.request_id);
        buf.put_u64_le(self.since_seq);
        buf.put_u64_le(self.offset);
        buf.put_u64_le(self.reply_end);
        put_digest(&mut buf, self.prev_digest);
        debug_assert_eq!(buf.len(), SYNC_RANGE_PART_FIXED_BYTES);
        buf.put_slice(&self.bytes);
        buf
    }

    /// Deserialize from bytes. Everything after the header is stream bytes.
    pub fn from_bytes(data: &[u8]) -> Result<Self, WireError> {
        let mut cursor = check_header(data, DISPATCH_SYNC_RANGE_PART)?;
        if data.len() < SYNC_RANGE_PART_FIXED_BYTES {
            return Err(WireError::Truncated {
                need: SYNC_RANGE_PART_FIXED_BYTES,
                have: data.len(),
            });
        }
        Ok(Self {
            channel_id: get_channel_id(&mut cursor),
            request_id: cursor.get_u64_le(),
            since_seq: cursor.get_u64_le(),
            offset: cursor.get_u64_le(),
            reply_end: cursor.get_u64_le(),
            prev_digest: get_digest(&mut cursor),
            bytes: bytes::Bytes::copy_from_slice(cursor),
        })
    }
}

// ============================================================================
// SyncStateRequest — 0x26, replica → leader
// SyncStatePart    — 0x27, leader → replica
// ============================================================================

/// Encoded size of a [`SyncStateRequest`], including the 3-byte header.
pub const SYNC_STATE_REQUEST_SIZE: usize = 3 + 32 + 8 + 1 + 32 + 8 + 4 + 8 + 1;

/// A [`SyncStatePart`]'s bytes besides the snapshot bytes it carries.
const SYNC_STATE_PART_FIXED_BYTES: usize = 3 + 32 + 8 + 8 + 8 + 8 + 32 + 8 + 8;

/// The most snapshot bytes one [`SyncStatePart`] carries: what fits one packet.
pub const SYNC_STATE_PART_MAX_BYTES: usize =
    net_wire::protocol::MAX_EVENT_SIZE - SYNC_STATE_PART_FIXED_BYTES;

/// Caller ensures 32 bytes remain.
fn get_digest_32(cursor: &mut &[u8]) -> [u8; 32] {
    let mut digest = [0; 32];
    cursor.copy_to_slice(&mut digest);
    digest
}

impl SyncStateRequest {
    /// Serialize to [`SYNC_STATE_REQUEST_SIZE`] bytes.
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut buf = Vec::with_capacity(SYNC_STATE_REQUEST_SIZE);
        put_header(&mut buf, DISPATCH_SYNC_STATE_REQUEST);
        buf.put_slice(self.channel_id.as_bytes());
        buf.put_u64_le(self.since_seq);
        buf.put_u8(self.kind);
        buf.put_slice(&self.snapshot.unwrap_or([0; 32]));
        buf.put_u64_le(self.offset);
        buf.put_u32_le(self.len);
        buf.put_u64_le(self.request_id);
        buf.put_u8(self.class.as_u8());
        debug_assert_eq!(buf.len(), SYNC_STATE_REQUEST_SIZE);
        buf
    }

    /// Deserialize from bytes. Bytes past the known fields are left for
    /// future ones.
    pub fn from_bytes(data: &[u8]) -> Result<Self, WireError> {
        let mut cursor = check_header(data, DISPATCH_SYNC_STATE_REQUEST)?;
        if data.len() < SYNC_STATE_REQUEST_SIZE {
            return Err(WireError::Truncated {
                need: SYNC_STATE_REQUEST_SIZE,
                have: data.len(),
            });
        }
        Ok(Self {
            channel_id: get_channel_id(&mut cursor),
            since_seq: cursor.get_u64_le(),
            kind: cursor.get_u8(),
            snapshot: Some(get_digest_32(&mut cursor)).filter(|digest| *digest != [0; 32]),
            offset: cursor.get_u64_le(),
            len: cursor.get_u32_le(),
            request_id: cursor.get_u64_le(),
            class: super::bandwidth::BandwidthClass::from_wire_or_default(cursor.get_u8()),
        })
    }
}

impl SyncStatePart {
    /// Serialize to bytes: a fixed header, then the snapshot bytes.
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut buf = Vec::with_capacity(SYNC_STATE_PART_FIXED_BYTES + self.bytes.len());
        put_header(&mut buf, DISPATCH_SYNC_STATE_PART);
        buf.put_slice(self.channel_id.as_bytes());
        buf.put_u64_le(self.request_id);
        buf.put_u64_le(self.through_seq);
        buf.put_u64_le(self.chain_digest);
        buf.put_u64_le(self.total_len);
        buf.put_slice(&self.digest);
        buf.put_u64_le(self.offset);
        buf.put_u64_le(self.reply_end);
        debug_assert_eq!(buf.len(), SYNC_STATE_PART_FIXED_BYTES);
        buf.put_slice(&self.bytes);
        buf
    }

    /// Deserialize from bytes. Everything after the header is snapshot bytes.
    pub fn from_bytes(data: &[u8]) -> Result<Self, WireError> {
        let mut cursor = check_header(data, DISPATCH_SYNC_STATE_PART)?;
        if data.len() < SYNC_STATE_PART_FIXED_BYTES {
            return Err(WireError::Truncated {
                need: SYNC_STATE_PART_FIXED_BYTES,
                have: data.len(),
            });
        }
        Ok(Self {
            channel_id: get_channel_id(&mut cursor),
            request_id: cursor.get_u64_le(),
            through_seq: cursor.get_u64_le(),
            chain_digest: cursor.get_u64_le(),
            total_len: cursor.get_u64_le(),
            digest: get_digest_32(&mut cursor),
            offset: cursor.get_u64_le(),
            reply_end: cursor.get_u64_le(),
            bytes: bytes::Bytes::copy_from_slice(cursor),
        })
    }
}

// ============================================================================
// SyncNack — 0x23, leader → replica
// ============================================================================

/// Maximum permitted length of a [`SyncNack::detail`] string on the
/// wire. The `detail_len` field is u16 LE, so the absolute ceiling
/// is `u16::MAX`; this constant matches that and lives here so
/// callers can opt to truncate diagnostic text rather than failing
/// the encode.
pub const SYNC_NACK_DETAIL_MAX: usize = u16::MAX as usize;

impl SyncNack {
    /// Serialize to bytes. Variable size: header + 32 + 8 + 1 + 8 +
    /// 8 + 2 + detail.len(). Truncates `detail` to
    /// [`SYNC_NACK_DETAIL_MAX`] if longer — the protocol can't
    /// represent a longer string and silently truncating the
    /// diagnostic is preferable to losing the structured error
    /// code entirely.
    pub fn to_bytes(&self) -> Vec<u8> {
        // Truncate `detail` at a UTF-8 char boundary ≤ the wire cap.
        // A byte-aligned cut can split a multi-byte codepoint,
        // producing invalid UTF-8 that the decoder's `from_utf8`
        // check then rejects — losing the structured error code.
        let detail_str = if self.detail.len() <= SYNC_NACK_DETAIL_MAX {
            self.detail.as_str()
        } else {
            let mut cut = SYNC_NACK_DETAIL_MAX;
            while cut > 0 && !self.detail.is_char_boundary(cut) {
                cut -= 1;
            }
            &self.detail[..cut]
        };
        let detail_bytes = detail_str.as_bytes();
        let detail_len = detail_bytes.len();
        let mut buf = Vec::with_capacity(3 + 32 + 8 + 1 + 8 + 8 + 2 + detail_len);
        put_header(&mut buf, DISPATCH_SYNC_NACK);
        buf.put_slice(self.channel_id.as_bytes());
        buf.put_u64_le(self.since_seq);
        buf.put_u8(self.error_code.to_wire());
        buf.put_u64_le(self.leader_first_retained_seq);
        buf.put_u64_le(self.request_id);
        buf.put_u16_le(detail_len as u16);
        buf.put_slice(detail_bytes);
        buf
    }

    /// Deserialize from bytes. Errors on truncation, header
    /// mismatch, `error_code` outside `1..=8`, or non-UTF-8 detail.
    pub fn from_bytes(data: &[u8]) -> Result<Self, WireError> {
        let payload = check_header(data, DISPATCH_SYNC_NACK)?;
        let prefix_needed = 32 + 8 + 1 + 8 + 8 + 2;
        if payload.len() < prefix_needed {
            return Err(WireError::Truncated {
                need: 3 + prefix_needed,
                have: data.len(),
            });
        }
        let mut cursor = payload;
        let channel_id = get_channel_id(&mut cursor);
        let since_seq = cursor.get_u64_le();
        let code_byte = cursor.get_u8();
        let error_code =
            SyncNackError::from_wire(code_byte).ok_or(WireError::BadErrorCode(code_byte))?;
        let leader_first_retained_seq = cursor.get_u64_le();
        let request_id = cursor.get_u64_le();
        let detail_len = cursor.get_u16_le() as usize;
        if cursor.remaining() < detail_len {
            // Report total bytes needed correctly: consumed-so-far +
            // still-needed. The previous formula double-counted the
            // consumed prefix.
            let consumed = data.len() - cursor.remaining();
            return Err(WireError::Truncated {
                need: consumed + detail_len,
                have: data.len(),
            });
        }
        let detail_bytes = &cursor[..detail_len];
        let detail = std::str::from_utf8(detail_bytes)
            .map_err(|_| WireError::InvalidUtf8)?
            .to_string();
        Ok(Self {
            channel_id,
            since_seq,
            error_code,
            leader_first_retained_seq,
            request_id,
            detail,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_channel_id() -> ChannelId {
        ChannelId::from_str_internal("net/redex/example")
    }

    // ----------------------------------------------------------------
    // ChannelId
    // ----------------------------------------------------------------

    #[test]
    fn channel_id_is_deterministic() {
        let a = ChannelId::from_str_internal("payments/settlements");
        let b = ChannelId::from_str_internal("payments/settlements");
        assert_eq!(a, b);
    }

    #[test]
    fn channel_id_is_unique_per_name() {
        let a = ChannelId::from_str_internal("payments/settlements");
        let b = ChannelId::from_str_internal("payments/refunds");
        assert_ne!(a, b);
    }

    // ----------------------------------------------------------------
    // SyncRequest round-trip
    // ----------------------------------------------------------------

    #[test]
    fn sync_request_round_trip() {
        let original = SyncRequest {
            channel_id: sample_channel_id(),
            since_seq: 0xDEAD_BEEF_CAFE_BABE,
            chunk_max: 1_048_576,
            request_id: 0xAA55_AA55_AA55_AA55,
            class: super::super::bandwidth::BandwidthClass::Background,
            prefix_digest: None,
        };
        let bytes = original.to_bytes();
        // v0.3 Phase D2: new senders emit the v2 56-byte frame
        // (trailing class byte). Legacy 55-byte frames decode
        // cleanly too — covered by
        // `sync_request_decodes_legacy_55_byte_frame_as_foreground`
        // below.
        assert_eq!(bytes.len(), SYNC_REQUEST_SIZE_V2_CLASS);
        let decoded = SyncRequest::from_bytes(&bytes).expect("decode");
        assert_eq!(decoded, original);
    }

    /// v0.3 Phase D2 backward-compat: a legacy 55-byte
    /// SyncRequest (no trailing class byte) decodes cleanly with
    /// `class = BandwidthClass::Foreground` defaulted in.
    #[test]
    fn sync_request_decodes_legacy_55_byte_frame_as_foreground() {
        let original = SyncRequest {
            channel_id: sample_channel_id(),
            since_seq: 7,
            chunk_max: 1024,
            request_id: 0xBEEF,
            class: super::super::bandwidth::BandwidthClass::Realtime,
            prefix_digest: None,
        };
        // Encode v2 then truncate the trailing class byte to
        // simulate a legacy 55-byte frame.
        let mut bytes = original.to_bytes();
        bytes.pop(); // drop the class byte
        assert_eq!(bytes.len(), SYNC_REQUEST_SIZE);
        let decoded = SyncRequest::from_bytes(&bytes).expect("legacy decode");
        // Everything else round-trips; class defaults to Foreground.
        assert_eq!(decoded.channel_id, original.channel_id);
        assert_eq!(decoded.since_seq, original.since_seq);
        assert_eq!(decoded.chunk_max, original.chunk_max);
        assert_eq!(decoded.request_id, original.request_id);
        assert_eq!(
            decoded.class,
            super::super::bandwidth::BandwidthClass::Foreground
        );
    }

    #[test]
    fn sync_request_byte_layout_pinned() {
        // Pin the byte layout exactly. Drift here is a wire-protocol
        // break — every fielded peer would fail to decode.
        let req = SyncRequest {
            channel_id: ChannelId::from_bytes([0xAB; 32]),
            since_seq: 0x0102_0304_0506_0708,
            chunk_max: 0x1122_3344,
            request_id: 0,
            class: Default::default(),
            prefix_digest: None,
        };
        let bytes = req.to_bytes();
        // Subprotocol header is u16 LE = 0x0E00 → bytes [0x00, 0x0E];
        // followed by dispatch_code 0x20.
        assert_eq!(&bytes[..3], &[0x00, 0x0E, 0x20]);
        assert_eq!(&bytes[3..35], &[0xAB; 32]);
        assert_eq!(
            &bytes[35..43],
            &[0x08, 0x07, 0x06, 0x05, 0x04, 0x03, 0x02, 0x01]
        );
        assert_eq!(&bytes[43..47], &[0x44, 0x33, 0x22, 0x11]);
    }

    #[test]
    fn sync_request_rejects_wrong_dispatch() {
        let mut bytes = SyncRequest {
            channel_id: sample_channel_id(),
            since_seq: 0,
            chunk_max: 1,
            request_id: 0,
            class: Default::default(),
            prefix_digest: None,
        }
        .to_bytes();
        bytes[2] = DISPATCH_SYNC_RESPONSE; // wrong code
        let err = SyncRequest::from_bytes(&bytes).expect_err("must reject");
        assert!(matches!(err, WireError::DispatchMismatch { .. }));
    }

    #[test]
    fn sync_request_rejects_wrong_subprotocol() {
        let mut bytes = SyncRequest {
            channel_id: sample_channel_id(),
            since_seq: 0,
            chunk_max: 1,
            request_id: 0,
            class: Default::default(),
            prefix_digest: None,
        }
        .to_bytes();
        bytes[0] = 0x00;
        bytes[1] = 0x05; // SUBPROTOCOL_MIGRATION
        let err = SyncRequest::from_bytes(&bytes).expect_err("must reject");
        assert!(matches!(
            err,
            WireError::SubprotocolMismatch { got: 0x0500 }
        ));
    }

    #[test]
    fn sync_request_rejects_truncation() {
        let bytes = SyncRequest {
            channel_id: sample_channel_id(),
            since_seq: 0,
            chunk_max: 1,
            request_id: 0,
            class: Default::default(),
            prefix_digest: None,
        }
        .to_bytes();
        // v0.3 Phase D2 backward-compat: cuts at or above the
        // legacy SYNC_REQUEST_SIZE (55 bytes) are valid frames
        // — the v0.3 56-byte size includes a trailing class
        // byte that legacy peers don't emit, so the decoder
        // accepts both lengths. Only cuts below the legacy
        // size are true truncations.
        for cut in 0..SYNC_REQUEST_SIZE {
            let err = SyncRequest::from_bytes(&bytes[..cut]).expect_err("must reject");
            assert!(matches!(err, WireError::Truncated { .. }));
        }
        // Cut at SYNC_REQUEST_SIZE (legacy form) decodes cleanly.
        let _legacy =
            SyncRequest::from_bytes(&bytes[..SYNC_REQUEST_SIZE]).expect("legacy length decodes");
    }

    // ----------------------------------------------------------------
    // SyncResponse round-trip
    // ----------------------------------------------------------------

    #[test]
    fn sync_response_round_trip_empty_chunk() {
        let original = SyncResponse {
            channel_id: sample_channel_id(),
            first_seq: 42,
            leader_first_retained_seq: 42,
            events: vec![],
            request_id: 7,
            prev_digest: None,
        };
        let bytes = original.to_bytes();
        let decoded = SyncResponse::from_bytes(&bytes).expect("decode");
        assert_eq!(decoded, original);
    }

    #[test]
    fn sync_response_round_trip_with_events() {
        let original = SyncResponse {
            channel_id: sample_channel_id(),
            first_seq: 100,
            leader_first_retained_seq: 50,
            events: vec![
                SyncEvent {
                    event_seq: 100,
                    payload: bytes::Bytes::from_static(b"hello"),
                },
                SyncEvent {
                    event_seq: 101,
                    payload: bytes::Bytes::from_static(b"world"),
                },
                SyncEvent {
                    event_seq: 102,
                    payload: bytes::Bytes::new(), // empty payload — explicitly representable
                },
            ],
            request_id: 123,
            prev_digest: None,
        };
        let bytes = original.to_bytes();
        let decoded = SyncResponse::from_bytes(&bytes).expect("decode");
        assert_eq!(decoded, original);
    }

    /// R-5 codec pin: the new `leader_first_retained_seq` field
    /// sits at offset 3 + 32 + 8 = 43 (after subprotocol header,
    /// channel id, first_seq) and is u64 LE.
    #[test]
    fn sync_response_leader_first_retained_seq_byte_offset() {
        let original = SyncResponse {
            channel_id: sample_channel_id(),
            first_seq: 0x0102_0304_0506_0708,
            leader_first_retained_seq: 0x1112_1314_1516_1718,
            events: vec![],
            request_id: 0,
            prev_digest: None,
        };
        let bytes = original.to_bytes();
        // Header (3) + channel_id (32) = 35; first_seq (8) at 35..43;
        // leader_first_retained_seq (8) at 43..51.
        assert_eq!(
            &bytes[43..51],
            &0x1112_1314_1516_1718_u64.to_le_bytes(),
            "leader_first_retained_seq must be at offset 43..51 in LE form"
        );
    }

    #[test]
    fn sync_response_rejects_truncated_event_record() {
        // Build a valid bytes buffer, then truncate inside the
        // last event's payload to make sure the decoder doesn't
        // panic on a malformed `payload_len`.
        let bytes = SyncResponse {
            channel_id: sample_channel_id(),
            first_seq: 1,
            leader_first_retained_seq: 0,
            events: vec![SyncEvent {
                event_seq: 1,
                payload: bytes::Bytes::from_static(b"truncated"),
            }],
            request_id: 0,
            prev_digest: None,
        }
        .to_bytes();
        // Cut off the last 3 bytes of the payload.
        let err = SyncResponse::from_bytes(&bytes[..bytes.len() - 3]).expect_err("must reject");
        assert!(matches!(err, WireError::Truncated { .. }));
    }

    /// PERF_AUDIT §5.2 decode robustness: a forged `payload_len`
    /// (hostile peer claims u32::MAX bytes for an event the frame
    /// doesn't carry) must error as Truncated — never panic on the
    /// `&cursor[..payload_len]` slice that builds the payload
    /// `Bytes`.
    #[test]
    fn sync_response_rejects_forged_payload_len() {
        let mut bytes = SyncResponse {
            channel_id: sample_channel_id(),
            first_seq: 1,
            leader_first_retained_seq: 0,
            events: vec![SyncEvent {
                event_seq: 1,
                payload: bytes::Bytes::from_static(b"victim"),
            }],
            request_id: 0,
            prev_digest: None,
        }
        .to_bytes();
        // Layout: header(3) + channel_id(32) + first_seq(8) +
        // leader_first_retained_seq(8) + request_id(8) +
        // event_count(4) = 63; event_seq at 63..71; payload_len at
        // 71..75. Forge it to u32::MAX.
        bytes[71..75].copy_from_slice(&u32::MAX.to_le_bytes());
        let err = SyncResponse::from_bytes(&bytes).expect_err("forged payload_len must reject");
        assert!(matches!(err, WireError::Truncated { .. }));
    }

    /// PERF_AUDIT §5.2 decode robustness: a hostile `event_count`
    /// with no matching event bytes must error as Truncated without
    /// attempting a u32::MAX-element pre-allocation (R-36 caps the
    /// `Vec::with_capacity` at 4096).
    #[test]
    fn sync_response_rejects_hostile_event_count() {
        let mut bytes = SyncResponse {
            channel_id: sample_channel_id(),
            first_seq: 0,
            leader_first_retained_seq: 0,
            events: vec![],
            request_id: 0,
            prev_digest: None,
        }
        .to_bytes();
        // event_count lives at offset 59..63 (see layout above).
        bytes[59..63].copy_from_slice(&u32::MAX.to_le_bytes());
        let err = SyncResponse::from_bytes(&bytes).expect_err("hostile event_count must reject");
        assert!(matches!(err, WireError::Truncated { .. }));
    }

    // ----------------------------------------------------------------
    // SyncHeartbeat round-trip
    // ----------------------------------------------------------------

    #[test]
    fn sync_heartbeat_round_trip_each_role() {
        for role in [
            ReplicaRole::Leader,
            ReplicaRole::Replica,
            ReplicaRole::Candidate,
            ReplicaRole::Idle,
        ] {
            let original = SyncHeartbeat {
                channel_id: sample_channel_id(),
                tail_seq: 0xCAFE,
                role,
                wall_clock_ms: 1_700_000_000_000,
                features: 0,
            };
            let bytes = original.to_bytes();
            assert_eq!(bytes.len(), SYNC_HEARTBEAT_SIZE);
            let decoded = SyncHeartbeat::from_bytes(&bytes).expect("decode");
            assert_eq!(decoded, original);
        }
    }

    #[test]
    fn sync_heartbeat_rejects_unknown_role() {
        let mut bytes = SyncHeartbeat {
            channel_id: sample_channel_id(),
            tail_seq: 0,
            role: ReplicaRole::Leader,
            wall_clock_ms: 0,
            features: 0,
        }
        .to_bytes();
        // role byte is at offset 3 + 32 + 8 = 43
        bytes[43] = 99;
        let err = SyncHeartbeat::from_bytes(&bytes).expect_err("must reject");
        assert!(matches!(err, WireError::BadRole(99)));
    }

    // ----------------------------------------------------------------
    // SyncNack round-trip
    // ----------------------------------------------------------------

    #[test]
    fn sync_nack_round_trip_each_error() {
        for error_code in [
            SyncNackError::NotLeader,
            SyncNackError::BadRange,
            SyncNackError::Backpressure,
            SyncNackError::ChannelClosed,
            SyncNackError::EventTooLarge,
        ] {
            let original = SyncNack {
                channel_id: sample_channel_id(),
                since_seq: 12345,
                error_code,
                leader_first_retained_seq: 9999,
                detail: format!("test detail for {:?}", error_code),
                request_id: 0,
            };
            let bytes = original.to_bytes();
            let decoded = SyncNack::from_bytes(&bytes).expect("decode");
            assert_eq!(decoded, original);
        }
    }

    #[test]
    fn sync_nack_empty_detail_round_trips() {
        let original = SyncNack {
            channel_id: sample_channel_id(),
            since_seq: 0,
            error_code: SyncNackError::NotLeader,
            leader_first_retained_seq: 0,
            detail: String::new(),
            request_id: 0,
        };
        let bytes = original.to_bytes();
        let decoded = SyncNack::from_bytes(&bytes).expect("decode");
        assert_eq!(decoded, original);
    }

    #[test]
    fn sync_nack_truncates_oversized_detail() {
        // detail longer than u16::MAX gets silently truncated rather
        // than failing the encode — the structured error code is the
        // load-bearing part; detail is operator-facing logging.
        let huge = "x".repeat(SYNC_NACK_DETAIL_MAX + 1000);
        let original = SyncNack {
            channel_id: sample_channel_id(),
            since_seq: 0,
            error_code: SyncNackError::Backpressure,
            leader_first_retained_seq: 0,
            detail: huge.clone(),
            request_id: 0,
        };
        let bytes = original.to_bytes();
        let decoded = SyncNack::from_bytes(&bytes).expect("decode");
        assert_eq!(decoded.detail.len(), SYNC_NACK_DETAIL_MAX);
        assert!(huge.starts_with(&decoded.detail));
    }

    #[test]
    fn sync_nack_rejects_unknown_error_code() {
        let mut bytes = SyncNack {
            channel_id: sample_channel_id(),
            since_seq: 0,
            error_code: SyncNackError::NotLeader,
            leader_first_retained_seq: 0,
            detail: String::new(),
            request_id: 0,
        }
        .to_bytes();
        // error_code byte is at offset 3 + 32 + 8 = 43
        bytes[43] = 0;
        let err = SyncNack::from_bytes(&bytes).expect_err("must reject");
        assert!(matches!(err, WireError::BadErrorCode(0)));
    }

    #[test]
    fn sync_nack_truncated_payload_reports_correct_need() {
        // Build a valid encoding then chop bytes off the tail. The
        // reported `need` must equal the full encoded length — i.e.
        // consumed-so-far + still-needed — not a double-counted value
        // that overstates the requirement.
        let original = SyncNack {
            channel_id: sample_channel_id(),
            since_seq: 0x4242_4242_4242_4242,
            error_code: SyncNackError::BadRange,
            leader_first_retained_seq: 100,
            detail: "hello".to_string(),
            request_id: 0,
        };
        let full = original.to_bytes();
        // Lop one byte off so the detail body is short. We expect
        // `need == full.len()` and `have == truncated.len()`.
        let truncated = &full[..full.len() - 1];
        match SyncNack::from_bytes(truncated).expect_err("must error") {
            WireError::Truncated { need, have } => {
                assert_eq!(need, full.len());
                assert_eq!(have, truncated.len());
            }
            other => panic!("unexpected error: {other:?}"),
        }
    }

    #[test]
    fn sync_nack_truncates_oversized_detail_at_char_boundary() {
        // Build a detail string whose byte cut at SYNC_NACK_DETAIL_MAX
        // would split a multi-byte codepoint. The encoder must back
        // off to a valid UTF-8 boundary so the decoder accepts the
        // frame.
        // "é" is 2 bytes (0xC3 0xA9). Pad with ASCII so the offset
        // exactly straddles the cut.
        let pad_len = SYNC_NACK_DETAIL_MAX - 1;
        let mut detail = "a".repeat(pad_len);
        detail.push('é'); // 2 bytes; the second byte falls past the cap
        debug_assert!(detail.len() > SYNC_NACK_DETAIL_MAX);
        let original = SyncNack {
            channel_id: sample_channel_id(),
            since_seq: 0,
            error_code: SyncNackError::Backpressure,
            leader_first_retained_seq: 0,
            detail,
            request_id: 0,
        };
        let bytes = original.to_bytes();
        let decoded = SyncNack::from_bytes(&bytes).expect("decode after truncate");
        assert_eq!(decoded.detail.len(), pad_len);
    }

    #[test]
    fn sync_nack_rejects_invalid_utf8() {
        let mut bytes = SyncNack {
            channel_id: sample_channel_id(),
            since_seq: 0,
            error_code: SyncNackError::BadRange,
            leader_first_retained_seq: 0,
            detail: "ascii".to_string(),
            request_id: 0,
        }
        .to_bytes();
        // detail starts at offset 3 + 32 + 8 + 1 + 8 + 8 + 2 = 62
        // (the extra 8 is the request_id echo);
        // replace with an invalid UTF-8 byte sequence of the same
        // length.
        let detail_start = 62;
        let detail_len = bytes.len() - detail_start;
        for i in 0..detail_len {
            bytes[detail_start + i] = 0xC0; // invalid lead byte
        }
        let err = SyncNack::from_bytes(&bytes).expect_err("must reject");
        assert!(matches!(err, WireError::InvalidUtf8));
    }

    // ----------------------------------------------------------------
    // Dispatch-code reservations — pin the constants so a renumbering
    // surface change in a future slice is loud.
    // ----------------------------------------------------------------

    #[test]
    fn dispatch_codes_pinned() {
        assert_eq!(DISPATCH_SYNC_REQUEST, 0x20);
        assert_eq!(DISPATCH_SYNC_RESPONSE, 0x21);
        assert_eq!(DISPATCH_SYNC_HEARTBEAT, 0x22);
        assert_eq!(DISPATCH_SYNC_NACK, 0x23);
        assert_eq!(DISPATCH_REPLICA_SYNC_RESERVED_END, 0x30);
    }

    #[test]
    fn subprotocol_id_pinned() {
        assert_eq!(SUBPROTOCOL_REDEX, 0x0E00);
    }

    // ── REPL-07: digests on the wire ──────────────────────────────

    #[test]
    fn a_sync_request_carries_its_prefix_digest_in_eight_trailing_bytes() {
        let with = SyncRequest {
            channel_id: sample_channel_id(),
            since_seq: 7,
            chunk_max: 1024,
            request_id: 9,
            class: super::super::bandwidth::BandwidthClass::Foreground,
            prefix_digest: Some(0x0123_4567_89ab_cdef),
        };
        let bytes = with.to_bytes();
        assert_eq!(bytes.len(), SYNC_REQUEST_SIZE_V3_DIGEST);
        assert_eq!(SyncRequest::from_bytes(&bytes).unwrap(), with);
        // A decoder that predates the field reads the 56-byte prefix
        // only; that prefix is exactly the frame without a digest.
        let without = SyncRequest {
            prefix_digest: None,
            ..with.clone()
        };
        assert_eq!(
            &bytes[..SYNC_REQUEST_SIZE_V2_CLASS],
            without.to_bytes().as_slice()
        );
        assert_eq!(
            SyncRequest::from_bytes(&without.to_bytes())
                .unwrap()
                .prefix_digest,
            None
        );
    }

    #[test]
    fn a_sync_response_carries_its_prev_digest_after_the_events() {
        let with = SyncResponse {
            channel_id: sample_channel_id(),
            first_seq: 3,
            leader_first_retained_seq: 0,
            request_id: 5,
            events: vec![SyncEvent {
                event_seq: 3,
                payload: bytes::Bytes::from_static(b"payload"),
            }],
            prev_digest: Some(0xfeed_f00d),
        };
        let bytes = with.to_bytes();
        assert_eq!(SyncResponse::from_bytes(&bytes).unwrap(), with);
        let without = SyncResponse {
            prev_digest: None,
            ..with.clone()
        };
        let old_shape = without.to_bytes();
        assert_eq!(&bytes[..old_shape.len()], old_shape.as_slice());
        assert_eq!(bytes.len(), old_shape.len() + 8);
        assert_eq!(SyncResponse::from_bytes(&old_shape).unwrap(), without);
        assert!(bytes.len() <= SYNC_RESPONSE_FIXED_BYTES + 8 + 4 + 7);
    }

    #[test]
    fn a_diverged_nack_round_trips_as_code_six() {
        let nack = SyncNack {
            channel_id: sample_channel_id(),
            since_seq: 4,
            error_code: SyncNackError::Diverged,
            leader_first_retained_seq: 0,
            request_id: 1,
            detail: "differs".into(),
        };
        let bytes = nack.to_bytes();
        assert_eq!(bytes[3 + 32 + 8], 6);
        assert_eq!(SyncNack::from_bytes(&bytes).unwrap(), nack);
    }

    #[test]
    fn a_partial_prefix_digest_is_refused_not_read_as_absent() {
        let full = SyncRequest {
            channel_id: sample_channel_id(),
            since_seq: 7,
            chunk_max: 1024,
            request_id: 9,
            class: super::super::bandwidth::BandwidthClass::Foreground,
            prefix_digest: Some(42),
        }
        .to_bytes();
        for cut in SYNC_REQUEST_SIZE_V2_CLASS + 1..SYNC_REQUEST_SIZE_V3_DIGEST {
            assert!(
                matches!(
                    SyncRequest::from_bytes(&full[..cut]),
                    Err(WireError::Truncated { .. })
                ),
                "{cut}-byte frame"
            );
        }
    }

    #[test]
    fn range_messages_round_trip_and_refuse_every_truncation() {
        for digest in [None, Some(0), Some(u64::MAX)] {
            let request = SyncRangeRequest {
                channel_id: ChannelId::from_bytes([7; 32]),
                since_seq: 11,
                offset: u64::MAX - 1,
                len: 262_144,
                request_id: 99,
                class: super::super::bandwidth::BandwidthClass::Background,
                prefix_digest: digest,
            };
            let wire = request.to_bytes();
            assert_eq!(wire.len(), SYNC_RANGE_REQUEST_SIZE);
            assert_eq!(SyncRangeRequest::from_bytes(&wire), Ok(request));
            for cut in 0..wire.len() {
                assert!(SyncRangeRequest::from_bytes(&wire[..cut]).is_err());
            }

            let part = SyncRangePart {
                channel_id: ChannelId::from_bytes([7; 32]),
                request_id: 99,
                since_seq: 11,
                offset: 5,
                reply_end: 5 + SYNC_RANGE_PART_MAX_BYTES as u64,
                prev_digest: digest,
                bytes: vec![3u8; SYNC_RANGE_PART_MAX_BYTES].into(),
            };
            let wire = part.to_bytes();
            assert_eq!(wire.len(), net_wire::protocol::MAX_EVENT_SIZE);
            assert_eq!(SyncRangePart::from_bytes(&wire), Ok(part));
            for cut in 0..SYNC_RANGE_PART_FIXED_BYTES {
                assert!(SyncRangePart::from_bytes(&wire[..cut]).is_err());
            }
        }
    }

    /// The feature byte is how a replica learns what its leader can serve, so
    /// both directions of a mixed-version pair have to read it right.
    #[test]
    fn state_messages_round_trip_and_refuse_every_truncation() {
        let request = SyncStateRequest {
            channel_id: sample_channel_id(),
            since_seq: 7,
            kind: 2,
            snapshot: Some([9; 32]),
            offset: 1 << 40,
            len: 262_144,
            request_id: 0xDEAD_BEEF,
            class: Default::default(),
        };
        let wire = request.to_bytes();
        assert_eq!(wire.len(), SYNC_STATE_REQUEST_SIZE);
        assert_eq!(wire[..3], [0x00, 0x0E, 0x26]);
        assert_eq!(wire[43], 2, "the kind, after the channel and the tail");
        assert_eq!(wire[44..76], [9; 32]);
        assert_eq!(SyncStateRequest::from_bytes(&wire).unwrap(), request);
        let any = SyncStateRequest {
            snapshot: None,
            ..request
        };
        assert_eq!(SyncStateRequest::from_bytes(&any.to_bytes()).unwrap(), any);
        for len in 0..wire.len() {
            assert!(SyncStateRequest::from_bytes(&wire[..len]).is_err());
        }

        let part = SyncStatePart {
            channel_id: sample_channel_id(),
            request_id: 0xDEAD_BEEF,
            through_seq: 41,
            chain_digest: 5,
            total_len: 1_000,
            digest: [9; 32],
            offset: 990,
            reply_end: 1_000,
            bytes: bytes::Bytes::from_static(b"0123456789"),
        };
        let wire = part.to_bytes();
        assert_eq!(wire[..3], [0x00, 0x0E, 0x27]);
        assert_eq!(wire.len(), SYNC_STATE_PART_FIXED_BYTES + 10);
        assert_eq!(SyncStatePart::from_bytes(&wire).unwrap(), part);
        for len in 0..SYNC_STATE_PART_FIXED_BYTES {
            assert!(SyncStatePart::from_bytes(&wire[..len]).is_err());
        }
        assert!(SyncRangePart::from_bytes(&wire).is_err());
    }

    #[test]
    fn the_heartbeat_feature_byte_is_optional_both_ways() {
        let mut hb = SyncHeartbeat {
            channel_id: ChannelId::from_bytes([7; 32]),
            tail_seq: 3,
            role: ReplicaRole::Leader,
            wall_clock_ms: 5,
            features: SYNC_FEATURE_RANGES,
        };
        let wire = hb.to_bytes();
        assert_eq!(wire.len(), SYNC_HEARTBEAT_SIZE + 1);
        assert_eq!(SyncHeartbeat::from_bytes(&wire), Ok(hb.clone()));
        // An older sender's frame, which is also all an older receiver reads.
        hb.features = 0;
        assert_eq!(hb.to_bytes(), wire[..SYNC_HEARTBEAT_SIZE]);
        assert_eq!(
            SyncHeartbeat::from_bytes(&wire[..SYNC_HEARTBEAT_SIZE]),
            Ok(hb)
        );
    }
}
