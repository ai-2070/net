//! Migration orchestrator — coordinates all 6 phases of daemon migration.
//!
//! The orchestrator runs on the controller node (which may be the source,
//! target, or a third-party coordinator). It sequences phase transitions,
//! routes migration messages, and handles failures/timeouts.

use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Buf;
use dashmap::DashMap;
use parking_lot::Mutex;

use super::bindings::{MoveEntry, SubscriptionChange};
use super::handover::{HandoverStatus, HeldCopy};
use super::large_snapshot::{ChunkWriter, SnapshotRef};
use super::migration::{MigrationError, MigrationFailureReason, MigrationPhase, MigrationState};
use super::migration_source::{MigrationSourceHandler, Replays, TakenSnapshot};
use super::migration_target::SnapshotId;
use super::registry::DaemonRegistry;
use super::snapshot_proof::SnapshotProof;
use crate::adapter::net::continuity::superposition::SuperpositionState;
use crate::adapter::net::identity::EntityId;
use crate::adapter::net::state::causal::{CausalEvent, CausalLink};
use crate::adapter::net::state::snapshot::{StateSnapshot, SNAPSHOT_VERSION};

/// Snapshot wire-format magic bytes — duplicated locally from
/// `crate::adapter::net::state::snapshot` (the constant is
/// module-private there). Mirror of `V1_MAGIC = *b"CDS1"`.
const SNAPSHOT_WIRE_MAGIC: &[u8; 4] = b"CDS1";

/// Validate a chunk's wire envelope without forcing the
/// orchestrator to reassemble the full snapshot.
///
/// On `chunk_index == 0` (the chunk that carries the snapshot
/// header — single-chunk OR first piece of a multi-chunk send),
/// confirm:
/// - The first 4 bytes match the snapshot wire magic.
/// - Byte 4 is the expected SNAPSHOT_VERSION.
/// - Bytes 5..37 carry an `entity_id` whose `origin_hash()` matches
///   the migration's recorded `daemon_origin`.
///
/// On `chunk_index > 0`, the chunk is a raw payload fragment with
/// no envelope — return Ok and let the target's reassembler verify
/// the assembled snapshot.
///
/// Strictly weaker than `StateSnapshot::from_bytes` for the
/// single-chunk path (from_bytes parses everything past byte 37
/// too), but matters for multi-chunk where from_bytes can't run
/// at the orchestrator. Closes the asymmetry where single-chunk
/// corruption caught at the orchestrator while multi-chunk
/// corruption deferred entirely to the target.
#[expect(
    clippy::expect_used,
    reason = "snapshot_bytes.len() >= 37 checked above; slicing [5..37] yields exactly 32 bytes"
)]
fn validate_chunk_header(
    chunk_index: u32,
    snapshot_bytes: &[u8],
    expected_daemon_origin: u64,
) -> Result<(), MigrationError> {
    if chunk_index != 0 {
        return Ok(());
    }
    // Magic (4) + version (1) + entity_id (32) = 37 bytes minimum
    // for the validator to do anything useful.
    if snapshot_bytes.len() < 37 {
        return Err(MigrationError::StateFailed(format!(
            "SnapshotReady chunk 0 is {} bytes — too short for snapshot envelope (need >= 37)",
            snapshot_bytes.len()
        )));
    }
    if &snapshot_bytes[..4] != SNAPSHOT_WIRE_MAGIC {
        return Err(MigrationError::StateFailed(format!(
            "SnapshotReady chunk 0 has wrong magic bytes: {:?}",
            &snapshot_bytes[..4]
        )));
    }
    let version = snapshot_bytes[4];
    if version != SNAPSHOT_VERSION {
        return Err(MigrationError::StateFailed(format!(
            "SnapshotReady chunk 0 carries snapshot version {} (expected {})",
            version, SNAPSHOT_VERSION
        )));
    }
    let entity_bytes: [u8; 32] = snapshot_bytes[5..37].try_into().expect("range is 32 bytes");
    let claimed_origin = EntityId::from_bytes(entity_bytes).origin_hash();
    if claimed_origin != expected_daemon_origin {
        return Err(MigrationError::StateFailed(format!(
            "SnapshotReady chunk 0 entity_id origin {:#x} does not match daemon_origin {:#x}",
            claimed_origin, expected_daemon_origin
        )));
    }
    Ok(())
}

// ── Migration message protocol ──────────────────────────────────────────────

/// Wire message types for the migration subprotocol (0x0500).
#[derive(Debug, Clone)]
pub enum MigrationMessage {
    /// Phase 0→1: Request snapshot on source.
    TakeSnapshot {
        /// Origin hash of daemon to migrate.
        daemon_origin: u64,
        /// Destination node ID.
        target_node: u64,
    },

    /// Phase 1→2: Snapshot taken, payload included.
    ///
    /// Large snapshots are chunked across multiple `SnapshotReady` messages.
    /// The receiver must reassemble all chunks (0..total_chunks) before
    /// deserializing the snapshot. Single-chunk snapshots have
    /// `chunk_index = 0, total_chunks = 1`.
    SnapshotReady {
        /// Origin hash of daemon being migrated.
        daemon_origin: u64,
        /// Serialized `StateSnapshot` bytes (or chunk thereof).
        snapshot_bytes: Vec<u8>,
        /// Sequence number the snapshot covers through.
        seq_through: u64,
        /// Zero-based index of this chunk.
        chunk_index: u32,
        /// Total number of chunks for this snapshot.
        total_chunks: u32,
        /// The daemon's signature over the whole snapshot. Without one, the
        /// target takes the snapshot only from an orchestrator it has named
        /// itself. Trailing on the wire, ignored by older decoders.
        proof: Option<SnapshotProof>,
    },

    /// Phase 1→2, instead of [`Self::SnapshotReady`] for a snapshot too large
    /// for it: the target fetches the snapshot from its source. Never sent to a
    /// node that has not announced that it knows this message.
    SnapshotByRef {
        /// Origin hash of daemon being migrated.
        daemon_origin: u64,
        /// What to fetch, signed by the daemon.
        snapshot: Box<SnapshotRef>,
    },

    /// Source to target, after the cutover: what the daemon has done since its
    /// snapshot, for the target to fetch. Instead of the events themselves, if
    /// they are too many. Only sent to a node that announces a limit for it.
    LogByRef {
        /// Origin hash of daemon being migrated.
        daemon_origin: u64,
        /// What to fetch, signed by the daemon.
        log: Box<SnapshotRef>,
    },

    /// Source or target to orchestrator: a large snapshot is being written or
    /// fetched, or a log fetched or replayed. Only sent to a node that has
    /// announced that it knows this message.
    SnapshotProgress {
        /// Origin hash of daemon being migrated.
        daemon_origin: u64,
        /// How many bytes of it are through.
        done: u64,
    },

    /// Phase 2→3: Target restored daemon from snapshot.
    RestoreComplete {
        /// Origin hash of daemon being migrated.
        daemon_origin: u64,
        /// Sequence number restored through.
        restored_seq: u64,
    },

    /// Phase 3→4: Target finished replaying buffered events.
    ReplayComplete {
        /// Origin hash of daemon being migrated.
        daemon_origin: u64,
        /// Sequence number replayed through.
        replayed_seq: u64,
        /// Target's chain head after replay. The orchestrator stamps
        /// this into its `SuperpositionState` so continuity proofs
        /// carry the real cryptographic anchor even when the
        /// orchestrator lives on a third node and has no local
        /// daemon registry entry to read from.
        target_head: CausalLink,
        /// Whether the target replays events by the `first` of
        /// [`Self::BufferedEvents`]. `false` from a target that predates it
        /// (the flag is trailing on the wire, ignored by older decoders).
        replays: bool,
        /// Whether the target answers [`Self::JoinChannel`]. A second bit of
        /// the byte that has `replays`; older nodes drop it.
        joins: bool,
        /// Whether the target takes [`Self::EventPart`], and a large event in
        /// a [`Self::LogByRef`]. A third bit of that byte.
        event_parts: bool,
        /// Whether the target knows [`Self::HandoverStatus`]. A fourth bit.
        reports: bool,
    },

    /// Phase 4: Source stops accepting writes, routing switches.
    CutoverNotify {
        /// Origin hash of daemon being migrated.
        daemon_origin: u64,
        /// Target node that is now authoritative.
        target_node: u64,
        /// The flag of [`Self::ReplayComplete`], passed on to the source.
        replays: bool,
        /// Likewise.
        joins: bool,
        /// Likewise. An orchestrator that predates it drops it, and the source
        /// then does not send any.
        event_parts: bool,
        /// Likewise. Without it the source keeps no frozen copy.
        reports: bool,
    },

    /// Phase 5: Source cleaned up.
    CleanupComplete {
        /// Origin hash of daemon whose migration is complete.
        daemon_origin: u64,
        /// The last event sequence the source accepted for this daemon
        /// (BUG_AUDIT_2026_11_14 SUBP-05). The source's final events reach
        /// the target on their own session, and the orchestrator's
        /// `ActivateTarget` can overtake them; the target does not activate
        /// until events through this sequence have arrived. `None` from a
        /// source before this field (an optional trailing `u64` on the
        /// wire, ignored by older decoders): no barrier.
        final_through: Option<u64>,
        /// The frozen copy that the source keeps. Trailing on the wire, after
        /// `final_through`, and not sent without that.
        held: Option<HeldCopy>,
    },

    /// Any phase: Abort migration.
    MigrationFailed {
        /// Origin hash of daemon whose migration failed.
        daemon_origin: u64,
        /// Structured reason code — source dispatches on this to
        /// decide whether the migration is retriable. See
        /// [`MigrationFailureReason`].
        reason: MigrationFailureReason,
    },

    /// Buffered events from source for replay on target.
    BufferedEvents {
        /// Origin hash of daemon being migrated.
        daemon_origin: u64,
        /// Events to replay, in the order the source processed them.
        events: Vec<CausalEvent>,
        /// The position of the first event. Positions count on from the
        /// snapshot's `through_seq`. `None` from a source that predates it
        /// (trailing on the wire), which never had events to send.
        first: Option<u64>,
        /// The daemon's source, named by the orchestrator in the message
        /// without events that follows a restore. The target takes entries to
        /// replay from that node only. Trailing on the wire, after `first`.
        source: Option<u64>,
    },

    /// Part of an event that is too large for [`Self::BufferedEvents`], for
    /// replay on the target. Ordered among the other events by its position.
    /// Only sent to a target that takes `event_parts`.
    EventPart {
        /// Origin hash of daemon being migrated.
        daemon_origin: u64,
        /// The part.
        part: EventPart,
    },

    /// A subscription that the daemon took or left at its source after the
    /// snapshot. Sent along with [`Self::BufferedEvents`] to a target that
    /// `replays`, and ordered among them by `position`.
    SubscriptionChanged {
        /// Origin hash of daemon being migrated.
        daemon_origin: u64,
        /// Its place, counted as `first` is in [`Self::BufferedEvents`].
        position: u64,
        /// What changed.
        change: SubscriptionChange,
    },

    /// Source to target, before the source stops: join the channel of a
    /// subscription that the daemon has taken since the snapshot. The target
    /// answers with [`Self::ChannelJoined`]. If it joined only once it is
    /// live, neither node would get what is published in between.
    JoinChannel {
        /// Origin hash of daemon being migrated.
        daemon_origin: u64,
        /// The subscription, `held`.
        change: SubscriptionChange,
    },

    /// Target to source: it is done with a [`Self::JoinChannel`], whether or
    /// not the publisher has let it join.
    ChannelJoined {
        /// Origin hash of daemon being migrated.
        daemon_origin: u64,
        /// The subscription without its token.
        change: SubscriptionChange,
    },

    /// Phase 5→6: Source has cleaned up; target should now go live.
    ///
    /// Emitted by the orchestrator once it observes `CleanupComplete`. The
    /// target calls `MigrationTargetHandler::activate` in response and
    /// replies with `ActivateAck`.
    ActivateTarget {
        /// Origin hash of daemon whose target should activate.
        daemon_origin: u64,
        /// The source's final frontier, from `CleanupComplete`: the target
        /// defers activation until it has received events through it.
        final_through: Option<u64>,
        /// The source's frozen copy, from `CleanupComplete`: the target tells
        /// the source once the daemon is live.
        held: Option<HeldCopy>,
    },

    /// Phase 6: Target has activated and is now authoritative.
    ActivateAck {
        /// Origin hash of daemon whose migration is complete.
        daemon_origin: u64,
        /// Sequence number the target is authoritative through.
        replayed_seq: u64,
    },

    /// Between the source and the target after the cutover, and from the
    /// orchestrator to the source: what has become of the daemon, and of the
    /// frozen copy that the source keeps. Only sent if both know it.
    HandoverStatus {
        /// Origin hash of the daemon.
        daemon_origin: u64,
        /// The handover ([`HeldCopy::handover`]).
        handover: u64,
        /// What is asked or told.
        status: HandoverStatus,
    },
}

/// One of the parts that a large event is cut into. Each says what event it is
/// of, as they may arrive in any order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventPart {
    /// The event's place, counted as `first` is in
    /// [`MigrationMessage::BufferedEvents`].
    pub position: u64,
    /// How long the event's whole payload is.
    pub payload_len: u32,
    /// Which part this is. Each but the last has [`MAX_SNAPSHOT_CHUNK_SIZE`]
    /// bytes.
    pub index: u32,
    /// The event's link.
    pub link: CausalLink,
    /// The event's `received_at`.
    pub received_at: u64,
    /// This part of the payload.
    pub bytes: bytes::Bytes,
}

impl EventPart {
    /// Cut `event` into parts.
    fn cut(position: u64, event: &CausalEvent) -> impl Iterator<Item = Self> + '_ {
        let len = event.payload.len();
        (0..len.div_ceil(MAX_SNAPSHOT_CHUNK_SIZE)).map(move |index| {
            let from = index * MAX_SNAPSHOT_CHUNK_SIZE;
            let to = len.min(from + MAX_SNAPSHOT_CHUNK_SIZE);
            Self {
                position,
                payload_len: len as u32,
                index: index as u32,
                link: event.link,
                received_at: event.received_at,
                bytes: event.payload.slice(from..to),
            }
        })
    }

    /// How many bytes part `index` of a payload has, or `None` if there is no
    /// such part, or no source would cut such a payload.
    fn len_of(payload_len: u32, index: u32) -> Option<usize> {
        let len = payload_len as usize;
        if !(wire::MAX_BUFFERED_EVENT_PAYLOAD + 1..=MAX_LOGGED_EVENT_PAYLOAD).contains(&len) {
            return None;
        }
        let from = (index as usize).checked_mul(MAX_SNAPSHOT_CHUNK_SIZE)?;
        let rest = len.checked_sub(from).filter(|rest| *rest > 0)?;
        Some(rest.min(MAX_SNAPSHOT_CHUNK_SIZE))
    }

    /// Whether this is a part that a source may have cut.
    pub(crate) fn is_valid(&self) -> bool {
        Self::len_of(self.payload_len, self.index) == Some(self.bytes.len())
    }
}

/// The largest payload of an event that a daemon takes with it: as much as all
/// that a source keeps in memory of a move, and that a target holds.
pub const MAX_LOGGED_EVENT_PAYLOAD: usize = 64 * 1024 * 1024;

// ── Wire format ─────────────────────────────────────────────────────────────

/// Wire format encode/decode for migration messages.
pub mod wire {
    use super::*;
    use bytes::{Buf, BufMut};

    /// Wire type: request snapshot on source.
    pub const MSG_TAKE_SNAPSHOT: u8 = 0;
    /// Wire type: snapshot taken, payload included.
    pub const MSG_SNAPSHOT_READY: u8 = 1;
    /// Wire type: target restored daemon from snapshot.
    pub const MSG_RESTORE_COMPLETE: u8 = 2;
    /// Wire type: target finished replaying buffered events.
    pub const MSG_REPLAY_COMPLETE: u8 = 3;
    /// Wire type: source stops writes, routing switches.
    pub const MSG_CUTOVER_NOTIFY: u8 = 4;
    /// Wire type: source cleaned up.
    pub const MSG_CLEANUP_COMPLETE: u8 = 5;
    /// Wire type: migration failed/aborted.
    pub const MSG_FAILED: u8 = 6;
    /// Wire type: buffered events for replay.
    pub const MSG_BUFFERED_EVENTS: u8 = 7;
    /// Wire type: orchestrator tells target to activate.
    pub const MSG_ACTIVATE_TARGET: u8 = 8;
    /// Wire type: target acknowledges activation.
    pub const MSG_ACTIVATE_ACK: u8 = 9;
    /// Wire type: a subscription changed at the source after the snapshot.
    pub const MSG_SUBSCRIPTION_CHANGED: u8 = 10;
    /// Wire type byte for [`MigrationMessage::JoinChannel`].
    pub const MSG_JOIN_CHANNEL: u8 = 11;
    /// Wire type byte for [`MigrationMessage::ChannelJoined`].
    pub const MSG_CHANNEL_JOINED: u8 = 12;
    /// Wire type: a snapshot for the target to fetch.
    pub const MSG_SNAPSHOT_BY_REF: u8 = 13;
    /// Wire type: a large snapshot has come further.
    pub const MSG_SNAPSHOT_PROGRESS: u8 = 14;
    /// Wire type: a log for the target to fetch.
    pub const MSG_LOG_BY_REF: u8 = 15;
    /// Wire type: part of a large event for replay.
    pub const MSG_EVENT_PART: u8 = 16;
    /// Wire type: what has become of a handover.
    pub const MSG_HANDOVER_STATUS: u8 = 17;

    /// Bits of the byte that says what the target can do. Older nodes send 1
    /// for `REPLAYS`, and take any value but 0 for it.
    const REPLAYS: u8 = 1;
    const JOINS: u8 = 2;
    const EVENT_PARTS: u8 = 4;
    const REPORTS: u8 = 8;

    /// Whether an encoded message makes the ones sent before it for the same
    /// daemon pointless: it begins an attempt, or it ends one.
    pub fn starts_over(message: &[u8]) -> bool {
        match message.first() {
            Some(&MSG_TAKE_SNAPSHOT | &MSG_FAILED | &MSG_SNAPSHOT_BY_REF) => true,
            // Origin and `seq_through` come before the chunk's index.
            Some(&MSG_SNAPSHOT_READY) => message.get(17..21) == Some(&[0; 4]),
            _ => false,
        }
    }

    /// Whether an encoded message carries what a source hands over at the
    /// cutover: events, or a change of subscription.
    pub(crate) fn hands_over(message: &[u8]) -> bool {
        match message.first() {
            Some(&MSG_SUBSCRIPTION_CHANGED | &MSG_EVENT_PART) => true,
            // The number of events follows the origin. Without any it is a
            // message of the orchestrator.
            Some(&MSG_BUFFERED_EVENTS) => message.get(9..13).is_some_and(|n| n != [0; 4]),
            _ => false,
        }
    }

    /// The daemon an encoded message is about: every message has it right
    /// after its type.
    pub fn daemon_origin(message: &[u8]) -> Option<u64> {
        let origin = message.get(1..9)?;
        origin.try_into().ok().map(u64::from_le_bytes)
    }

    /// The largest encoded migration message one subprotocol event can
    /// carry. Every migration message rides one unfragmented packet.
    pub const MAX_MIGRATION_MESSAGE_BYTES: usize = net_wire::protocol::MAX_EVENT_SIZE;

    /// A `BufferedEvents` message's fixed bytes: type, `daemon_origin`,
    /// the event count and the first event's position.
    pub const BUFFERED_EVENTS_FIXED_BYTES: usize = 1 + 8 + 4 + 8;

    /// One buffered event's encoded bytes besides its payload: the
    /// causal link, the payload length and `received_at`.
    pub const BUFFERED_EVENT_OVERHEAD_BYTES: usize =
        crate::adapter::net::state::causal::CAUSAL_LINK_SIZE + 4 + 8;

    /// The largest event payload a `BufferedEvents` message can carry on
    /// its own (SUBP-04). A larger one goes in `EventPart`s. If the target
    /// does not take those, the source refuses the cutover rather than stop
    /// the daemon with an event it has no way to ship.
    ///
    /// The smaller of what one packet holds and what the decoder accepts
    /// for one buffered payload (`MAX_SNAPSHOT_CHUNK_SIZE`): above the
    /// latter the target refuses the whole message, so an event the packet
    /// could carry was still lost.
    pub const MAX_BUFFERED_EVENT_PAYLOAD: usize = {
        let packet = MAX_MIGRATION_MESSAGE_BYTES
            - BUFFERED_EVENTS_FIXED_BYTES
            - BUFFERED_EVENT_OVERHEAD_BYTES;
        if packet < super::MAX_SNAPSHOT_CHUNK_SIZE {
            packet
        } else {
            super::MAX_SNAPSHOT_CHUNK_SIZE
        }
    };

    /// The messages that carry `entries` to the target, the first of which
    /// has the position `first`. Events go into `BufferedEvents` that each
    /// encode within [`MAX_MIGRATION_MESSAGE_BYTES`].
    ///
    /// BUG_AUDIT_2026_11_14 SUBP-04: cutover used to send every final
    /// buffered event in one message, so two 4 KiB events already
    /// exceeded the packet ceiling and the target could never receive
    /// them, while the source unregistered itself. The target orders
    /// pending entries by position, so the messages may arrive in any
    /// order. An event above [`MAX_BUFFERED_EVENT_PAYLOAD`] is cut into
    /// `EventPart`s. A daemon that logged one for a target that does not take
    /// those stays at its source, and does not come here.
    pub fn handover_messages(
        daemon_origin: u64,
        first: u64,
        entries: Vec<MoveEntry>,
    ) -> Vec<MigrationMessage> {
        let mut out = Vec::new();
        // Events not sent yet: the position of the first, and their bytes.
        let mut events = Vec::new();
        let mut events_from = first;
        let mut bytes = BUFFERED_EVENTS_FIXED_BYTES;
        let mut send = |events: &mut Vec<CausalEvent>, first, then: Vec<MigrationMessage>| {
            if !events.is_empty() {
                out.push(MigrationMessage::BufferedEvents {
                    daemon_origin,
                    events: std::mem::take(events),
                    first: Some(first),
                    source: None,
                });
            }
            out.extend(then);
        };
        for (i, entry) in entries.into_iter().enumerate() {
            let position = first.saturating_add(i as u64);
            match entry {
                MoveEntry::Event(event) if event.payload.len() > MAX_BUFFERED_EVENT_PAYLOAD => {
                    let parts = EventPart::cut(position, &event);
                    let parts = parts.map(|part| MigrationMessage::EventPart {
                        daemon_origin,
                        part,
                    });
                    send(&mut events, events_from, parts.collect());
                }
                MoveEntry::Event(event) => {
                    let cost = BUFFERED_EVENT_OVERHEAD_BYTES + event.payload.len();
                    if bytes + cost > MAX_MIGRATION_MESSAGE_BYTES {
                        send(&mut events, events_from, Vec::new());
                    }
                    if events.is_empty() {
                        events_from = position;
                        bytes = BUFFERED_EVENTS_FIXED_BYTES;
                    }
                    bytes += cost;
                    events.push(event);
                }
                MoveEntry::Subscription(change) => {
                    let change = MigrationMessage::SubscriptionChanged {
                        daemon_origin,
                        position,
                        change,
                    };
                    send(&mut events, events_from, vec![change]);
                }
            }
        }
        send(&mut events, events_from, Vec::new());
        out
    }

    /// Encode a migration message to bytes.
    ///
    /// Returns `MigrationError::StateFailed` when a length-prefixed field
    /// would not fit in its on-wire width. Length prefixes are `u32` for
    /// payloads and counts and `u16` for the failure reason string; silently
    /// truncating to fit would corrupt the stream and confuse the decoder.
    pub fn encode(msg: &MigrationMessage) -> Result<Vec<u8>, MigrationError> {
        // Helper: convert a usize length to u32 with an error on overflow.
        fn len_u32(field: &str, n: usize) -> Result<u32, MigrationError> {
            u32::try_from(n).map_err(|_| {
                MigrationError::StateFailed(format!("{} length {} exceeds u32::MAX", field, n))
            })
        }

        // A flag added to a message is a trailing byte, left out when unset.
        fn put_flags(buf: &mut Vec<u8>, replays: bool, others: [(bool, u8); 3]) {
            // A target that does any of the others also replays.
            if replays {
                let others = others.iter().filter(|(does, _)| *does);
                buf.put_u8(others.fold(REPLAYS, |flags, (_, bit)| flags | bit));
            }
        }

        // A frozen copy has its place after the sequence that comes before it.
        fn put_final(buf: &mut Vec<u8>, through: &Option<u64>, held: &Option<HeldCopy>) {
            if let Some(through) = through {
                buf.put_u64_le(*through);
                if let Some(held) = held {
                    buf.put_u64_le(held.handover);
                    buf.put_u8(u8::from(held.settle));
                }
            }
        }

        let mut buf = Vec::with_capacity(128);

        match msg {
            MigrationMessage::TakeSnapshot {
                daemon_origin,
                target_node,
            } => {
                buf.put_u8(MSG_TAKE_SNAPSHOT);
                buf.put_u64_le(*daemon_origin);
                buf.put_u64_le(*target_node);
            }
            MigrationMessage::SnapshotReady {
                daemon_origin,
                snapshot_bytes,
                seq_through,
                chunk_index,
                total_chunks,
                proof,
            } => {
                let payload_len = len_u32("snapshot_bytes", snapshot_bytes.len())?;
                buf.put_u8(MSG_SNAPSHOT_READY);
                buf.put_u64_le(*daemon_origin);
                buf.put_u64_le(*seq_through);
                buf.put_u32_le(*chunk_index);
                buf.put_u32_le(*total_chunks);
                buf.put_u32_le(payload_len);
                buf.extend_from_slice(snapshot_bytes);
                if let Some(proof) = proof {
                    buf.extend_from_slice(&proof.to_bytes());
                }
            }
            MigrationMessage::SnapshotByRef {
                daemon_origin,
                snapshot,
            } => {
                buf.put_u8(MSG_SNAPSHOT_BY_REF);
                buf.put_u64_le(*daemon_origin);
                buf.extend_from_slice(&snapshot.to_bytes());
            }
            MigrationMessage::LogByRef { daemon_origin, log } => {
                buf.put_u8(MSG_LOG_BY_REF);
                buf.put_u64_le(*daemon_origin);
                buf.extend_from_slice(&log.to_bytes());
            }
            MigrationMessage::SnapshotProgress {
                daemon_origin,
                done,
            } => {
                buf.put_u8(MSG_SNAPSHOT_PROGRESS);
                buf.put_u64_le(*daemon_origin);
                buf.put_u64_le(*done);
            }
            MigrationMessage::RestoreComplete {
                daemon_origin,
                restored_seq,
            } => {
                buf.put_u8(MSG_RESTORE_COMPLETE);
                buf.put_u64_le(*daemon_origin);
                buf.put_u64_le(*restored_seq);
            }
            MigrationMessage::ReplayComplete {
                daemon_origin,
                replayed_seq,
                target_head,
                replays,
                joins,
                event_parts,
                reports,
            } => {
                buf.put_u8(MSG_REPLAY_COMPLETE);
                buf.put_u64_le(*daemon_origin);
                buf.put_u64_le(*replayed_seq);
                buf.extend_from_slice(&target_head.to_bytes());
                let others = [
                    (*joins, JOINS),
                    (*event_parts, EVENT_PARTS),
                    (*reports, REPORTS),
                ];
                put_flags(&mut buf, *replays, others);
            }
            MigrationMessage::CutoverNotify {
                daemon_origin,
                target_node,
                replays,
                joins,
                event_parts,
                reports,
            } => {
                buf.put_u8(MSG_CUTOVER_NOTIFY);
                buf.put_u64_le(*daemon_origin);
                buf.put_u64_le(*target_node);
                let others = [
                    (*joins, JOINS),
                    (*event_parts, EVENT_PARTS),
                    (*reports, REPORTS),
                ];
                put_flags(&mut buf, *replays, others);
            }
            MigrationMessage::CleanupComplete {
                daemon_origin,
                final_through,
                held,
            } => {
                buf.put_u8(MSG_CLEANUP_COMPLETE);
                buf.put_u64_le(*daemon_origin);
                put_final(&mut buf, final_through, held);
            }
            MigrationMessage::MigrationFailed {
                daemon_origin,
                reason,
            } => {
                buf.put_u8(MSG_FAILED);
                buf.put_u64_le(*daemon_origin);
                // Wire layout:
                //   code:  u16 le
                //   then variant-specific payload (0 bytes for
                //   zero-payload variants; `u16 le + bytes` for
                //   string-bearing variants; `u8` for NotReadyTimeout).
                buf.put_u16_le(reason.code());
                match reason {
                    MigrationFailureReason::NotReady
                    | MigrationFailureReason::FactoryNotFound
                    | MigrationFailureReason::ComputeNotSupported
                    | MigrationFailureReason::AlreadyMigrating => {}
                    MigrationFailureReason::StateFailed(msg)
                    | MigrationFailureReason::IdentityTransportFailed(msg)
                    | MigrationFailureReason::OutcomeUnknown(msg) => {
                        let len = u16::try_from(msg.len()).map_err(|_| {
                            MigrationError::StateFailed(format!(
                                "failure reason message length {} exceeds u16::MAX",
                                msg.len()
                            ))
                        })?;
                        buf.put_u16_le(len);
                        buf.extend_from_slice(msg.as_bytes());
                    }
                    MigrationFailureReason::NotReadyTimeout { attempts } => {
                        buf.put_u8(*attempts);
                    }
                }
            }
            MigrationMessage::BufferedEvents {
                daemon_origin,
                events,
                first,
                source,
            } => {
                let event_count = len_u32("events", events.len())?;
                buf.put_u8(MSG_BUFFERED_EVENTS);
                buf.put_u64_le(*daemon_origin);
                buf.put_u32_le(event_count);
                for event in events {
                    let payload_len = len_u32("event payload", event.payload.len())?;
                    let link_bytes = event.link.to_bytes();
                    buf.extend_from_slice(&link_bytes);
                    buf.put_u32_le(payload_len);
                    buf.extend_from_slice(&event.payload);
                    buf.put_u64_le(event.received_at);
                }
                // `source` comes after `first`, so it cannot go without.
                if let Some(first) = first.or(source.map(|_| 0)) {
                    buf.put_u64_le(first);
                }
                if let Some(source) = source {
                    buf.put_u64_le(*source);
                }
            }
            MigrationMessage::EventPart {
                daemon_origin,
                part,
            } => {
                if !part.is_valid() {
                    return Err(MigrationError::StateFailed(format!(
                        "part {} of an event of {} bytes cannot have {}",
                        part.index,
                        part.payload_len,
                        part.bytes.len()
                    )));
                }
                buf.put_u8(MSG_EVENT_PART);
                buf.put_u64_le(*daemon_origin);
                buf.put_u64_le(part.position);
                buf.put_u32_le(part.payload_len);
                buf.put_u32_le(part.index);
                buf.extend_from_slice(&part.link.to_bytes());
                buf.put_u64_le(part.received_at);
                // Its length follows from the two numbers.
                buf.extend_from_slice(&part.bytes);
            }
            MigrationMessage::ActivateTarget {
                daemon_origin,
                final_through,
                held,
            } => {
                buf.put_u8(MSG_ACTIVATE_TARGET);
                buf.put_u64_le(*daemon_origin);
                put_final(&mut buf, final_through, held);
            }
            MigrationMessage::ActivateAck {
                daemon_origin,
                replayed_seq,
            } => {
                buf.put_u8(MSG_ACTIVATE_ACK);
                buf.put_u64_le(*daemon_origin);
                buf.put_u64_le(*replayed_seq);
            }
            MigrationMessage::HandoverStatus {
                daemon_origin,
                handover,
                status,
            } => {
                buf.put_u8(MSG_HANDOVER_STATUS);
                buf.put_u64_le(*daemon_origin);
                buf.put_u64_le(*handover);
                buf.extend_from_slice(&status.to_bytes());
            }
            MigrationMessage::SubscriptionChanged {
                daemon_origin,
                position,
                change,
            } => {
                buf.put_u8(MSG_SUBSCRIPTION_CHANGED);
                buf.put_u64_le(*daemon_origin);
                buf.put_u64_le(*position);
                buf.extend_from_slice(&change.to_bytes());
            }
            MigrationMessage::JoinChannel {
                daemon_origin,
                change,
            } => {
                buf.put_u8(MSG_JOIN_CHANNEL);
                buf.put_u64_le(*daemon_origin);
                buf.extend_from_slice(&change.to_bytes());
            }
            MigrationMessage::ChannelJoined {
                daemon_origin,
                change,
            } => {
                buf.put_u8(MSG_CHANNEL_JOINED);
                buf.put_u64_le(*daemon_origin);
                buf.extend_from_slice(&change.to_bytes());
            }
        }

        Ok(buf)
    }

    /// The frozen copy at the end of a message, if there is one.
    fn get_held(cur: &mut std::io::Cursor<&[u8]>) -> Option<HeldCopy> {
        (cur.remaining() >= 9).then(|| HeldCopy {
            handover: cur.get_u64_le(),
            settle: cur.get_u8() != 0,
        })
    }

    /// Decode a migration message from bytes.
    pub fn decode(data: &[u8]) -> Result<MigrationMessage, MigrationError> {
        if data.is_empty() {
            return Err(MigrationError::StateFailed("empty message".into()));
        }

        let mut cur = std::io::Cursor::new(data);

        let msg_type = cur.get_u8();

        match msg_type {
            MSG_TAKE_SNAPSHOT => {
                if cur.remaining() < 16 {
                    return Err(MigrationError::StateFailed("truncated TakeSnapshot".into()));
                }
                Ok(MigrationMessage::TakeSnapshot {
                    daemon_origin: cur.get_u64_le(),
                    target_node: cur.get_u64_le(),
                })
            }
            MSG_SNAPSHOT_READY => {
                // daemon_origin(8) + seq_through(8) + chunk_index(4) + total_chunks(4) + len(4) = 28
                if cur.remaining() < 28 {
                    return Err(MigrationError::StateFailed(
                        "truncated SnapshotReady".into(),
                    ));
                }
                let daemon_origin = cur.get_u64_le();
                let seq_through = cur.get_u64_le();
                let chunk_index = cur.get_u32_le();
                let total_chunks = cur.get_u32_le();
                let len = cur.get_u32_le() as usize;
                // Reject structurally invalid chunks at the wire boundary so
                // malformed messages never even reach the reassembler. The
                // reassembler enforces the same invariants defensively.
                if total_chunks == 0 {
                    return Err(MigrationError::StateFailed(
                        "SnapshotReady: total_chunks must be >= 1".into(),
                    ));
                }
                if total_chunks > MAX_TOTAL_CHUNKS {
                    return Err(MigrationError::StateFailed(format!(
                        "SnapshotReady: total_chunks {} exceeds MAX_TOTAL_CHUNKS ({})",
                        total_chunks, MAX_TOTAL_CHUNKS
                    )));
                }
                if chunk_index >= total_chunks {
                    return Err(MigrationError::StateFailed(format!(
                        "SnapshotReady: chunk_index {} out of range for total_chunks {}",
                        chunk_index, total_chunks
                    )));
                }
                if len > MAX_SNAPSHOT_CHUNK_SIZE {
                    return Err(MigrationError::StateFailed(format!(
                        "SnapshotReady: chunk len {} exceeds MAX_SNAPSHOT_CHUNK_SIZE ({})",
                        len, MAX_SNAPSHOT_CHUNK_SIZE
                    )));
                }
                if cur.remaining() < len {
                    return Err(MigrationError::StateFailed(
                        "truncated snapshot payload".into(),
                    ));
                }
                let mut snapshot_bytes = vec![0u8; len];
                cur.copy_to_slice(&mut snapshot_bytes);
                let proof = SnapshotProof::from_bytes(cur.chunk());
                Ok(MigrationMessage::SnapshotReady {
                    daemon_origin,
                    snapshot_bytes,
                    seq_through,
                    chunk_index,
                    total_chunks,
                    proof,
                })
            }
            kind @ (MSG_SNAPSHOT_BY_REF | MSG_LOG_BY_REF) => {
                let truncated =
                    || MigrationError::StateFailed("truncated SnapshotByRef or LogByRef".into());
                if cur.remaining() < 8 {
                    return Err(truncated());
                }
                let daemon_origin = cur.get_u64_le();
                let rest = cur.copy_to_bytes(cur.remaining());
                let snapshot = Box::new(SnapshotRef::from_bytes(&rest).ok_or_else(truncated)?);
                Ok(if kind == MSG_LOG_BY_REF {
                    MigrationMessage::LogByRef {
                        daemon_origin,
                        log: snapshot,
                    }
                } else {
                    MigrationMessage::SnapshotByRef {
                        daemon_origin,
                        snapshot,
                    }
                })
            }
            MSG_SNAPSHOT_PROGRESS => {
                if cur.remaining() < 16 {
                    return Err(MigrationError::StateFailed(
                        "truncated SnapshotProgress".into(),
                    ));
                }
                Ok(MigrationMessage::SnapshotProgress {
                    daemon_origin: cur.get_u64_le(),
                    done: cur.get_u64_le(),
                })
            }
            MSG_RESTORE_COMPLETE => {
                if cur.remaining() < 16 {
                    return Err(MigrationError::StateFailed(
                        "truncated RestoreComplete".into(),
                    ));
                }
                Ok(MigrationMessage::RestoreComplete {
                    daemon_origin: cur.get_u64_le(),
                    restored_seq: cur.get_u64_le(),
                })
            }
            MSG_REPLAY_COMPLETE => {
                // 8 (origin) + 8 (seq) + 32 (target_head) = 48
                if cur.remaining() < 48 {
                    return Err(MigrationError::StateFailed(
                        "truncated ReplayComplete".into(),
                    ));
                }
                let daemon_origin = cur.get_u64_le();
                let replayed_seq = cur.get_u64_le();
                let mut head_bytes = [0u8; 32];
                cur.copy_to_slice(&mut head_bytes);
                let target_head = CausalLink::from_bytes(&head_bytes).ok_or_else(|| {
                    MigrationError::StateFailed(
                        "ReplayComplete: malformed target_head bytes".into(),
                    )
                })?;
                let flags = cur.chunk().first().copied().unwrap_or(0);
                Ok(MigrationMessage::ReplayComplete {
                    daemon_origin,
                    replayed_seq,
                    target_head,
                    replays: flags != 0,
                    joins: flags & JOINS != 0,
                    event_parts: flags & EVENT_PARTS != 0,
                    reports: flags & REPORTS != 0,
                })
            }
            MSG_CUTOVER_NOTIFY => {
                if cur.remaining() < 16 {
                    return Err(MigrationError::StateFailed(
                        "truncated CutoverNotify".into(),
                    ));
                }
                let daemon_origin = cur.get_u64_le();
                let target_node = cur.get_u64_le();
                let flags = cur.chunk().first().copied().unwrap_or(0);
                Ok(MigrationMessage::CutoverNotify {
                    daemon_origin,
                    target_node,
                    replays: flags != 0,
                    joins: flags & JOINS != 0,
                    event_parts: flags & EVENT_PARTS != 0,
                    reports: flags & REPORTS != 0,
                })
            }
            MSG_CLEANUP_COMPLETE => {
                if cur.remaining() < 8 {
                    return Err(MigrationError::StateFailed(
                        "truncated CleanupComplete".into(),
                    ));
                }
                let daemon_origin = cur.get_u64_le();
                let final_through = (cur.remaining() >= 8).then(|| cur.get_u64_le());
                let held = get_held(&mut cur);
                Ok(MigrationMessage::CleanupComplete {
                    daemon_origin,
                    final_through,
                    held,
                })
            }
            MSG_FAILED => {
                if cur.remaining() < 8 + 2 {
                    return Err(MigrationError::StateFailed(
                        "truncated MigrationFailed header".into(),
                    ));
                }
                let daemon_origin = cur.get_u64_le();
                let code = cur.get_u16_le();
                let reason = decode_failure_reason(&mut cur, code)?;
                Ok(MigrationMessage::MigrationFailed {
                    daemon_origin,
                    reason,
                })
            }
            MSG_BUFFERED_EVENTS => {
                if cur.remaining() < 12 {
                    return Err(MigrationError::StateFailed(
                        "truncated BufferedEvents".into(),
                    ));
                }
                let daemon_origin = cur.get_u64_le();
                let count = cur.get_u32_le() as usize;
                // Bound `count` against the remaining wire bytes before
                // allocating. Each event on the wire is at least
                // CAUSAL_LINK_SIZE(24) + u32 payload_len(4) + u64
                // received_at(8) = 36 bytes (empty payload). Without this
                // check, a malformed packet could claim `count = u32::MAX`
                // and force the decoder to allocate ~4G Vec slots before
                // the per-event bound checks fire — a cheap DoS against
                // the migration subprotocol.
                use crate::adapter::net::state::causal::CAUSAL_LINK_SIZE;
                const MIN_EVENT_WIRE_SIZE: usize = CAUSAL_LINK_SIZE + 4 + 8;
                // Hard cap as defense-in-depth. Well above any realistic
                // buffered-event batch (the orchestrator sends one
                // per-daemon batch at restore-complete; millions of
                // events per daemon per migration is already pathological).
                const MAX_BUFFERED_EVENTS: usize = 1_000_000;
                let max_possible = cur.remaining() / MIN_EVENT_WIRE_SIZE;
                if count > max_possible || count > MAX_BUFFERED_EVENTS {
                    return Err(MigrationError::StateFailed(format!(
                        "BufferedEvents: count {} exceeds bound (remaining={}, \
                         min_event_size={}, max_possible={}, hard_cap={})",
                        count,
                        cur.remaining(),
                        MIN_EVENT_WIRE_SIZE,
                        max_possible,
                        MAX_BUFFERED_EVENTS,
                    )));
                }
                let mut events = Vec::with_capacity(count);
                for _ in 0..count {
                    if cur.remaining() < CAUSAL_LINK_SIZE + 4 {
                        return Err(MigrationError::StateFailed(
                            "truncated buffered event".into(),
                        ));
                    }
                    let mut link_bytes = [0u8; CAUSAL_LINK_SIZE];
                    cur.copy_to_slice(&mut link_bytes);
                    let link = CausalLink::from_bytes(&link_bytes)
                        .ok_or_else(|| MigrationError::StateFailed("invalid causal link".into()))?;
                    let payload_len = cur.get_u32_le() as usize;
                    // Per-event payload cap. Defence-in-depth against
                    // a peer that ships a buffered-events message
                    // declaring a max-u32 (4 GiB) payload — without
                    // the cap, `Vec::with_capacity(payload_len)` 30
                    // lines below would attempt the allocation. Cap
                    // at MAX_SNAPSHOT_CHUNK_SIZE, the same byte limit
                    // every other per-event wire surface uses; a real
                    // BufferedEvents stream never carries payloads
                    // larger than the snapshot chunk size.
                    if payload_len > MAX_SNAPSHOT_CHUNK_SIZE {
                        return Err(MigrationError::StateFailed(format!(
                            "buffered event payload {} exceeds per-event cap {}",
                            payload_len, MAX_SNAPSHOT_CHUNK_SIZE
                        )));
                    }
                    // Saturate-add so `payload_len + 8` can't wrap on
                    // 32-bit targets and cause the `<` check below to
                    // pass against an attacker-shaped length. The
                    // crate's primary deployment is 64-bit, but the
                    // type is `usize` and a 32-bit cdylib build would
                    // expose the wrap.
                    let need = payload_len.saturating_add(8);
                    if cur.remaining() < need {
                        return Err(MigrationError::StateFailed(
                            "truncated event payload".into(),
                        ));
                    }
                    let mut payload = vec![0u8; payload_len];
                    cur.copy_to_slice(&mut payload);
                    let received_at = cur.get_u64_le();
                    events.push(CausalEvent {
                        link,
                        payload: bytes::Bytes::from(payload),
                        received_at,
                    });
                }
                let mut trailing = || (cur.remaining() >= 8).then(|| cur.get_u64_le());
                Ok(MigrationMessage::BufferedEvents {
                    daemon_origin,
                    events,
                    first: trailing(),
                    source: trailing(),
                })
            }
            MSG_EVENT_PART => {
                let malformed = || MigrationError::StateFailed("malformed EventPart".into());
                let mut link = [0; crate::adapter::net::state::causal::CAUSAL_LINK_SIZE];
                if cur.remaining() < 8 + 8 + 4 + 4 + link.len() + 8 {
                    return Err(malformed());
                }
                let daemon_origin = cur.get_u64_le();
                let position = cur.get_u64_le();
                let payload_len = cur.get_u32_le();
                let index = cur.get_u32_le();
                cur.copy_to_slice(&mut link);
                let link = CausalLink::from_bytes(&link).ok_or_else(malformed)?;
                let received_at = cur.get_u64_le();
                let len = EventPart::len_of(payload_len, index).ok_or_else(malformed)?;
                let bytes = cur.chunk().get(..len).ok_or_else(malformed)?;
                Ok(MigrationMessage::EventPart {
                    daemon_origin,
                    part: EventPart {
                        position,
                        payload_len,
                        index,
                        link,
                        received_at,
                        bytes: bytes::Bytes::copy_from_slice(bytes),
                    },
                })
            }
            MSG_ACTIVATE_TARGET => {
                if cur.remaining() < 8 {
                    return Err(MigrationError::StateFailed(
                        "truncated ActivateTarget".into(),
                    ));
                }
                let daemon_origin = cur.get_u64_le();
                let final_through = (cur.remaining() >= 8).then(|| cur.get_u64_le());
                let held = get_held(&mut cur);
                Ok(MigrationMessage::ActivateTarget {
                    daemon_origin,
                    final_through,
                    held,
                })
            }
            MSG_ACTIVATE_ACK => {
                if cur.remaining() < 16 {
                    return Err(MigrationError::StateFailed("truncated ActivateAck".into()));
                }
                Ok(MigrationMessage::ActivateAck {
                    daemon_origin: cur.get_u64_le(),
                    replayed_seq: cur.get_u64_le(),
                })
            }
            MSG_HANDOVER_STATUS => {
                let malformed = || MigrationError::StateFailed("malformed HandoverStatus".into());
                if cur.remaining() < 16 {
                    return Err(malformed());
                }
                let daemon_origin = cur.get_u64_le();
                let handover = cur.get_u64_le();
                let status = HandoverStatus::from_bytes(cur.chunk()).ok_or_else(malformed)?;
                Ok(MigrationMessage::HandoverStatus {
                    daemon_origin,
                    handover,
                    status,
                })
            }
            MSG_SUBSCRIPTION_CHANGED => {
                let malformed =
                    || MigrationError::StateFailed("malformed SubscriptionChanged".into());
                if cur.remaining() < 16 {
                    return Err(malformed());
                }
                let daemon_origin = cur.get_u64_le();
                let position = cur.get_u64_le();
                let change = SubscriptionChange::from_bytes(cur.chunk()).ok_or_else(malformed)?;
                Ok(MigrationMessage::SubscriptionChanged {
                    daemon_origin,
                    position,
                    change,
                })
            }
            MSG_JOIN_CHANNEL | MSG_CHANNEL_JOINED => {
                let malformed = || MigrationError::StateFailed("malformed channel join".into());
                if cur.remaining() < 8 {
                    return Err(malformed());
                }
                let daemon_origin = cur.get_u64_le();
                let change = SubscriptionChange::from_bytes(cur.chunk()).ok_or_else(malformed)?;
                Ok(if msg_type == MSG_JOIN_CHANNEL {
                    MigrationMessage::JoinChannel {
                        daemon_origin,
                        change,
                    }
                } else {
                    MigrationMessage::ChannelJoined {
                        daemon_origin,
                        change,
                    }
                })
            }
            _ => Err(MigrationError::StateFailed(format!(
                "unknown message type: {}",
                msg_type
            ))),
        }
    }
}

/// Decode a `MigrationFailureReason` from the `MSG_FAILED` variant
/// payload. The 16-bit tag already consumed by the caller selects
/// the variant; unknown tags are rejected so forward-compat is
/// explicit rather than silent-ignore.
fn decode_failure_reason(
    cur: &mut std::io::Cursor<&[u8]>,
    code: u16,
) -> Result<MigrationFailureReason, MigrationError> {
    match code {
        0 => Ok(MigrationFailureReason::NotReady),
        1 => Ok(MigrationFailureReason::FactoryNotFound),
        2 => Ok(MigrationFailureReason::ComputeNotSupported),
        3 => {
            let msg = read_u16_string(cur, "StateFailed message")?;
            Ok(MigrationFailureReason::StateFailed(msg))
        }
        4 => Ok(MigrationFailureReason::AlreadyMigrating),
        5 => {
            let msg = read_u16_string(cur, "IdentityTransportFailed message")?;
            Ok(MigrationFailureReason::IdentityTransportFailed(msg))
        }
        6 => {
            if cur.remaining() < 1 {
                return Err(MigrationError::StateFailed(
                    "truncated NotReadyTimeout attempts field".into(),
                ));
            }
            Ok(MigrationFailureReason::NotReadyTimeout {
                attempts: cur.get_u8(),
            })
        }
        7 => {
            let msg = read_u16_string(cur, "OutcomeUnknown message")?;
            Ok(MigrationFailureReason::OutcomeUnknown(msg))
        }
        other => Err(MigrationError::StateFailed(format!(
            "unknown MigrationFailureReason code {other}",
        ))),
    }
}

fn read_u16_string(cur: &mut std::io::Cursor<&[u8]>, ctx: &str) -> Result<String, MigrationError> {
    if cur.remaining() < 2 {
        return Err(MigrationError::StateFailed(format!(
            "truncated {ctx} length prefix",
        )));
    }
    let len = cur.get_u16_le() as usize;
    if cur.remaining() < len {
        return Err(MigrationError::StateFailed(format!("truncated {ctx} body")));
    }
    let mut bytes = vec![0u8; len];
    cur.copy_to_slice(&mut bytes);
    String::from_utf8(bytes)
        .map_err(|e| MigrationError::StateFailed(format!("{ctx} is not valid UTF-8: {e}")))
}

// ── Snapshot chunking ────────────────────────────────────────────────────────

/// Maximum snapshot chunk size. Sized to fit within `MAX_PAYLOAD_SIZE` after
/// accounting for the SnapshotReady wire header overhead
/// (msg_type + daemon_origin + seq_through + chunk_index + total_chunks + len = 29 bytes)
/// and leaving headroom for the outer transport framing.
pub const MAX_SNAPSHOT_CHUNK_SIZE: usize = 7000;

/// Maximum transferable snapshot size: what a target will buffer of one
/// ([`MAX_PENDING_REASSEMBLY_BYTES`]).
///
/// It was ~28 TB, the chunk counter's limit. A snapshot between the two was
/// sent in full, the target refused its last part with a line in its own log,
/// and the migration then waited for ever.
pub const MAX_SNAPSHOT_SIZE: usize = MAX_PENDING_REASSEMBLY_BYTES;

/// Maximum `total_chunks` the reassembler will accept per reassembly.
///
/// `StateSnapshot` wire format caps payload at ~4 GB (`state_len: u32`), so
/// `ceil(u32::MAX / MAX_SNAPSHOT_CHUNK_SIZE)` ≈ 613,566 chunks is the largest
/// legitimate value. We cap above that with headroom; anything higher is an
/// attacker declaring a fake `total_chunks` to either flood us with
/// BTreeMap insertions or stall the reassembler forever waiting for chunks
/// that will never arrive.
pub const MAX_TOTAL_CHUNKS: u32 = 700_000;

/// Hard upper bound on bytes buffered for a SINGLE in-flight reassembly.
///
/// `MAX_TOTAL_CHUNKS × MAX_SNAPSHOT_CHUNK_SIZE` ≈ 4.3 GiB; combined with the
/// fact that `seq_through == latest` doesn't trigger eviction, an attacker
/// can park up to that much memory per `(daemon_origin, seq_through)` and
/// refresh forever without ever completing the snapshot. This cap is a
/// hard ceiling on the per-entry buffer regardless of the declared
/// `total_chunks`. Real daemon snapshots run in the megabytes, not
/// gigabytes — 64 MiB leaves plenty of headroom while bounding the
/// flood-amplification a malicious peer can produce.
pub const MAX_PENDING_REASSEMBLY_BYTES: usize = 64 * 1024 * 1024;

/// Maximum age of a pending reassembly entry before it is swept.
///
/// Even with the per-entry byte cap, a peer can park up to
/// `MAX_PENDING_REASSEMBLY_BYTES` indefinitely under a single
/// `(daemon_origin, seq_through)` key: the cap refuses *additional*
/// chunks once buffered bytes reach the ceiling, but it doesn't
/// evict what's already there, and the `seq_through > latest`
/// eviction never fires while the peer re-uses the same
/// `seq_through`. Across many distinct `daemon_origin` values that
/// produces unbounded growth. The age sweep closes that hole by
/// removing entries whose last-progress timestamp is older than
/// this duration. Real snapshots complete in seconds; 5 minutes
/// leaves headroom for a slow legitimate peer while bounding the
/// persistence of attacker-shaped state.
pub const MAX_PENDING_REASSEMBLY_AGE: Duration = Duration::from_secs(300);

/// Split a snapshot into chunked `SnapshotReady` messages.
///
/// Small snapshots (<= `MAX_SNAPSHOT_CHUNK_SIZE`) produce a single message
/// with `chunk_index = 0, total_chunks = 1`. Larger snapshots are split
/// into multiple messages that the receiver must reassemble.
///
/// Returns `MigrationError::SnapshotTooLarge` if the snapshot exceeds
/// `MAX_SNAPSHOT_SIZE` (64 MiB).
pub fn chunk_snapshot(
    daemon_origin: u64,
    snapshot_bytes: Vec<u8>,
    seq_through: u64,
) -> Result<Vec<MigrationMessage>, MigrationError> {
    let too_large = MigrationError::SnapshotTooLarge {
        size: snapshot_bytes.len(),
        max: MAX_SNAPSHOT_SIZE,
    };
    if snapshot_bytes.len() > MAX_SNAPSHOT_SIZE {
        return Err(too_large);
    }
    if snapshot_bytes.len() <= MAX_SNAPSHOT_CHUNK_SIZE {
        return Ok(vec![MigrationMessage::SnapshotReady {
            daemon_origin,
            snapshot_bytes,
            seq_through,
            chunk_index: 0,
            total_chunks: 1,
            proof: None,
        }]);
    }

    let total_chunks = snapshot_bytes.len().div_ceil(MAX_SNAPSHOT_CHUNK_SIZE);
    let total_chunks = u32::try_from(total_chunks).map_err(|_| too_large)?;

    Ok(snapshot_bytes
        .chunks(MAX_SNAPSHOT_CHUNK_SIZE)
        .enumerate()
        .map(|(i, chunk)| MigrationMessage::SnapshotReady {
            daemon_origin,
            snapshot_bytes: chunk.to_vec(),
            seq_through,
            chunk_index: i as u32,
            total_chunks,
            proof: None,
        })
        .collect())
}

/// Why a chunk was rejected by [`SnapshotReassembler::feed`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReassemblyError {
    /// `total_chunks == 0` — a well-formed message always declares at least one.
    ZeroTotalChunks,
    /// `chunk_index >= total_chunks` — attacker trying to smuggle out-of-range
    /// indices past the "all chunks received" count check.
    ChunkIndexOutOfRange {
        /// The chunk index declared by the peer.
        chunk_index: u32,
        /// The `total_chunks` declared by the peer.
        total_chunks: u32,
    },
    /// `total_chunks > MAX_TOTAL_CHUNKS` — peer declared more chunks than any
    /// legitimate snapshot could produce.
    TotalChunksTooLarge {
        /// The `total_chunks` declared by the peer.
        total_chunks: u32,
    },
    /// An individual chunk exceeds `MAX_SNAPSHOT_CHUNK_SIZE`.
    ChunkTooLarge {
        /// The chunk length observed.
        len: usize,
    },
    /// A later chunk declared a different `total_chunks` than the first chunk
    /// for the same `(daemon_origin, seq_through)`. Peer is either buggy or
    /// trying to resize an in-flight reassembly to force extra allocations.
    TotalChunksMismatch {
        /// The value declared by the current chunk.
        got: u32,
        /// The value locked in by the first chunk.
        expected: u32,
    },
    /// Peer sent a chunk for an older `seq_through` after we already
    /// accepted a newer one for the same daemon.
    StaleSeqThrough {
        /// The `seq_through` on the incoming chunk.
        got: u64,
        /// The newest `seq_through` we've accepted for this daemon.
        latest: u64,
    },
    /// Buffered bytes for this `(daemon_origin, seq_through)` would
    /// exceed `MAX_PENDING_REASSEMBLY_BYTES`. Refusing the chunk
    /// bounds the memory amplification a peer can drive by sending
    /// only some of the chunks for an outsized declared snapshot.
    TooManyPendingBytes {
        /// Bytes already buffered for this entry.
        buffered: usize,
        /// Length of the chunk being rejected.
        incoming: usize,
        /// Per-entry cap.
        cap: usize,
    },
}

impl std::fmt::Display for ReassemblyError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ZeroTotalChunks => write!(f, "total_chunks == 0"),
            Self::ChunkIndexOutOfRange {
                chunk_index,
                total_chunks,
            } => write!(
                f,
                "chunk_index {} out of range for total_chunks {}",
                chunk_index, total_chunks
            ),
            Self::TotalChunksTooLarge { total_chunks } => write!(
                f,
                "total_chunks {} exceeds MAX_TOTAL_CHUNKS ({})",
                total_chunks, MAX_TOTAL_CHUNKS
            ),
            Self::ChunkTooLarge { len } => write!(
                f,
                "chunk length {} exceeds MAX_SNAPSHOT_CHUNK_SIZE ({})",
                len, MAX_SNAPSHOT_CHUNK_SIZE
            ),
            Self::TotalChunksMismatch { got, expected } => write!(
                f,
                "total_chunks {} does not match first chunk's declared {}",
                got, expected
            ),
            Self::StaleSeqThrough { got, latest } => write!(
                f,
                "seq_through {} is older than latest accepted {} for this daemon",
                got, latest
            ),
            Self::TooManyPendingBytes {
                buffered,
                incoming,
                cap,
            } => write!(
                f,
                "buffered {} + incoming {} would exceed per-entry cap {}",
                buffered, incoming, cap
            ),
        }
    }
}

impl std::error::Error for ReassemblyError {}

/// Reassembles chunked `SnapshotReady` messages into a complete snapshot.
///
/// Keyed by `(daemon_origin, seq_through)` so chunks from different snapshot
/// generations cannot be mixed. At most one in-flight reassembly is kept
/// per daemon — a chunk for a newer `seq_through` evicts any older pending
/// state for that daemon, and chunks for older `seq_through` are rejected.
pub struct SnapshotReassembler {
    /// Pending reassemblies: (daemon_origin, seq_through) → chunks.
    pending: std::collections::HashMap<(u64, u64), ReassemblyState>,
    /// Latest `seq_through` accepted per daemon, for stale-chunk rejection
    /// even after a reassembly completes and is evicted from `pending`.
    latest_seq: std::collections::HashMap<u64, u64>,
    /// Max age applied by the opportunistic sweep at the head of
    /// every `feed`. Defaults to `MAX_PENDING_REASSEMBLY_AGE`. The
    /// public `sweep_stale` accepts its own `max_age` and ignores
    /// this; this field exists so tests can drive the implicit
    /// sweep without waiting wall-clock minutes.
    max_pending_age: Duration,
}

struct ReassemblyState {
    total_chunks: u32,
    chunks: std::collections::BTreeMap<u32, Vec<u8>>,
    /// Sum of `chunks` values' lengths. Maintained explicitly (rather
    /// than recomputed via `chunks.values().map(Vec::len).sum()` per
    /// feed) so the `MAX_PENDING_REASSEMBLY_BYTES` gate is O(1) per
    /// chunk instead of O(chunks).
    bytes_buffered: usize,
    /// Time of the most recent chunk arrival for this entry. Resets
    /// on every accepted chunk so a slow-but-progressing peer never
    /// trips the age sweep; a stalled entry that hasn't received a
    /// chunk in `MAX_PENDING_REASSEMBLY_AGE` is dropped by either
    /// `sweep_stale` or the opportunistic sweep at the head of
    /// `feed`.
    last_progress_at: Instant,
}

impl SnapshotReassembler {
    /// Create a new reassembler with the default
    /// `MAX_PENDING_REASSEMBLY_AGE` opportunistic-sweep age.
    pub fn new() -> Self {
        Self::with_max_pending_age(MAX_PENDING_REASSEMBLY_AGE)
    }

    /// Create a reassembler with a custom opportunistic-sweep age.
    /// Production callers should use `new()`; this exists primarily
    /// for tests that need to exercise the in-`feed` sweep without
    /// waiting wall-clock minutes.
    pub fn with_max_pending_age(max_pending_age: Duration) -> Self {
        Self {
            pending: std::collections::HashMap::new(),
            latest_seq: std::collections::HashMap::new(),
            max_pending_age,
        }
    }

    /// Feed a snapshot chunk.
    ///
    /// Returns `Ok(Some(bytes))` when all chunks for the current
    /// `(daemon_origin, seq_through)` have been received, `Ok(None)` while
    /// still waiting, and `Err(ReassemblyError)` if the chunk is malformed or
    /// part of an attacker-shaped sequence. Rejected chunks never mutate
    /// in-flight state.
    pub fn feed(
        &mut self,
        daemon_origin: u64,
        snapshot_bytes: Vec<u8>,
        seq_through: u64,
        chunk_index: u32,
        total_chunks: u32,
    ) -> Result<Option<Vec<u8>>, ReassemblyError> {
        // ---- Per-chunk validation (no mutation until we've passed these) ----
        // Pre-fix the opportunistic age sweep ran BEFORE these
        // structural checks, so a peer that shipped a torrent of
        // malformed chunks (total_chunks=0, oversize, etc.) forced
        // an O(n) sweep on every reject — amplifying the malformed-
        // chunk DoS. Move the sweep after validation so attacker
        // junk is rejected for O(1) instead.
        if total_chunks == 0 {
            return Err(ReassemblyError::ZeroTotalChunks);
        }
        if total_chunks > MAX_TOTAL_CHUNKS {
            return Err(ReassemblyError::TotalChunksTooLarge { total_chunks });
        }
        if chunk_index >= total_chunks {
            return Err(ReassemblyError::ChunkIndexOutOfRange {
                chunk_index,
                total_chunks,
            });
        }

        // Opportunistic age sweep. Even without an external scheduler
        // driving `sweep_stale`, the pending map self-heals as new
        // traffic arrives, so a hostile peer who parks an entry at
        // the byte cap and goes silent can't keep it alive
        // indefinitely. Cheap: `pending` is bounded to one entry
        // per daemon and the retain is O(n) over a small map.
        self.sweep_stale(self.max_pending_age);
        // Zero-byte chunks are nonsensical: every legitimate
        // SnapshotReady carries at least one byte of state (an empty
        // snapshot would be a 1-byte length-prefixed empty payload,
        // not a 0-byte chunk). Pre-fix a peer could ship
        // MAX_TOTAL_CHUNKS = 700_000 zero-byte chunks per reassembly
        // without ever consuming the documented byte-budget guard,
        // bookkeeping `BTreeMap` entries until `MAX_TOTAL_CHUNKS`
        // alone bounded the abuse. Refuse them at the boundary.
        if snapshot_bytes.is_empty() {
            return Err(ReassemblyError::ChunkTooLarge { len: 0 });
        }
        if snapshot_bytes.len() > MAX_SNAPSHOT_CHUNK_SIZE {
            return Err(ReassemblyError::ChunkTooLarge {
                len: snapshot_bytes.len(),
            });
        }
        if let Some(&latest) = self.latest_seq.get(&daemon_origin) {
            if seq_through < latest {
                return Err(ReassemblyError::StaleSeqThrough {
                    got: seq_through,
                    latest,
                });
            }
        }

        // A newer seq_through for the same daemon evicts older in-flight state.
        // This is what the public docstring always claimed; without it, the
        // `pending` map grew unbounded across seq_through values.
        if self
            .latest_seq
            .get(&daemon_origin)
            .is_none_or(|&latest| seq_through > latest)
        {
            self.pending
                .retain(|&(origin, seq), _| origin != daemon_origin || seq == seq_through);
            self.latest_seq.insert(daemon_origin, seq_through);
        }

        // Single-chunk fast path: no state to keep. Honour the
        // total_chunks-mismatch guard before bypassing — a peer that
        // shipped chunk 0/3 for `(daemon_origin, seq_through)` and
        // followed up with chunk 0/1 for the same key would otherwise
        // have the second message accepted as a complete snapshot,
        // dodging the mismatch error the multi-chunk path below
        // returns. The dedup-by-seq_through eviction above only fires
        // when a *newer* seq_through arrives; same-key collisions
        // still need to be caught here.
        if total_chunks == 1 {
            if let Some(state) = self.pending.get(&(daemon_origin, seq_through)) {
                if state.total_chunks != 1 {
                    return Err(ReassemblyError::TotalChunksMismatch {
                        got: 1,
                        expected: state.total_chunks,
                    });
                }
            }
            self.pending.remove(&(daemon_origin, seq_through));
            return Ok(Some(snapshot_bytes));
        }

        let key = (daemon_origin, seq_through);
        let state = self.pending.entry(key).or_insert_with(|| ReassemblyState {
            total_chunks,
            chunks: std::collections::BTreeMap::new(),
            bytes_buffered: 0,
            last_progress_at: Instant::now(),
        });

        // The first chunk fixes total_chunks; later chunks must agree.
        if state.total_chunks != total_chunks {
            return Err(ReassemblyError::TotalChunksMismatch {
                got: total_chunks,
                expected: state.total_chunks,
            });
        }

        // Per-entry bytes cap. Refuse a chunk that would push the
        // accumulated buffer past `MAX_PENDING_REASSEMBLY_BYTES`.
        // Re-sending the same chunk index doesn't double-count: we
        // subtract the displaced chunk's length below before
        // re-checking. A peer that declares an oversized snapshot
        // and ships only some of the chunks can no longer park
        // ~4 GiB indefinitely — the cap forces the entry to be
        // refused once buffered bytes exceed the ceiling.
        let displaced_len = state.chunks.get(&chunk_index).map(Vec::len).unwrap_or(0);
        let projected = state
            .bytes_buffered
            .saturating_sub(displaced_len)
            .saturating_add(snapshot_bytes.len());
        if projected > MAX_PENDING_REASSEMBLY_BYTES {
            return Err(ReassemblyError::TooManyPendingBytes {
                buffered: state.bytes_buffered,
                incoming: snapshot_bytes.len(),
                cap: MAX_PENDING_REASSEMBLY_BYTES,
            });
        }

        let new_len = snapshot_bytes.len();
        state.chunks.insert(chunk_index, snapshot_bytes);
        state.bytes_buffered = state
            .bytes_buffered
            .saturating_sub(displaced_len)
            .saturating_add(new_len);
        state.last_progress_at = Instant::now();

        // With `chunk_index < total_chunks` enforced above, the BTreeMap's
        // keys are all in 0..total_chunks. Reaching total_chunks entries
        // therefore means we have every distinct index exactly once.
        if state.chunks.len() == state.total_chunks as usize {
            #[expect(
                clippy::unwrap_used,
                reason = "pending.entry(key).or_insert_with above guarantees the key is present"
            )]
            let state = self.pending.remove(&key).unwrap();
            let mut full = Vec::with_capacity(state.chunks.values().map(|c| c.len()).sum());
            for (_idx, chunk) in state.chunks {
                full.extend_from_slice(&chunk);
            }
            Ok(Some(full))
        } else {
            Ok(None)
        }
    }

    /// Cancel reassembly for a daemon (e.g., on migration abort).
    ///
    /// Removes all pending reassemblies for this daemon regardless of
    /// `seq_through`. Does **not** reset `latest_seq`, so a subsequent
    /// replay of old chunks is still rejected.
    pub fn cancel(&mut self, daemon_origin: u64) {
        self.pending
            .retain(|&(origin, _), _| origin != daemon_origin);
    }

    /// Drop pending reassemblies whose last-progress timestamp is
    /// older than `max_age`. Returns the number of entries evicted.
    ///
    /// Called opportunistically at the head of every `feed`, but
    /// also exposed publicly so a topology-aware caller (e.g. the
    /// migration dispatcher's housekeeping tick) can drive it on a
    /// timer when no inbound traffic is arriving — the
    /// `seq_through == latest` path in `feed` cannot self-trigger
    /// the sweep without a fresh chunk to cause it.
    ///
    /// Does **not** reset `latest_seq`: a peer that comes back later
    /// with the same `seq_through` is still rejected via the usual
    /// `StaleSeqThrough` gate, so dropping the in-flight buffer
    /// can't be turned into a snapshot-replacement amplifier.
    pub fn sweep_stale(&mut self, max_age: Duration) -> usize {
        let before = self.pending.len();
        let now = Instant::now();
        self.pending.retain(|_, state| {
            now.checked_duration_since(state.last_progress_at)
                .is_none_or(|age| age < max_age)
        });
        before - self.pending.len()
    }

    /// Number of pending reassemblies.
    pub fn pending_count(&self) -> usize {
        self.pending.len()
    }
}

impl Default for SnapshotReassembler {
    fn default() -> Self {
        Self::new()
    }
}

// ── Orchestrator ─────────────────────────────────────────────────────────────

/// Tracks an in-flight migration with its superposition state.
struct MigrationRecord {
    state: MigrationState,
    superposition: SuperpositionState,
    started_at: Instant,
    /// When the migration last got further.
    progress_at: Instant,
    progress_timeout: Duration,
    /// When the pending message was last sent, once handed over.
    sent_at: Instant,
    /// Whether a cutover was sent more than once.
    repeated: bool,
    /// Whether the source's `CleanupComplete` has been taken in. The phase can
    /// be `Complete` before: a source on this node acknowledges the cutover
    /// first, and only then says where its events end.
    confirmed: bool,
    /// The source's final sequence, once it has reported it.
    final_through: Option<u64>,
    /// The frozen copy that the source has said it keeps.
    held: Option<HeldCopy>,
    /// How far the target has said it has replayed.
    replayed: u64,
    /// What the target can do (see `ReplayComplete`).
    replays: Replays,
    joins: bool,
    /// How far the snapshot that this migration sends reaches, once known.
    snapshot_through: Option<u64>,
    /// Why the target cannot take over. Ends the migration at the next
    /// [`MigrationOrchestrator::check_progress`].
    failed: Option<String>,
    /// Ended by [`MigrationOrchestrator::check_progress`]: no message moves
    /// it on any more, so that the reason reported stays the true one.
    ended: bool,
}

impl MigrationRecord {
    fn new(state: MigrationState, superposition: SuperpositionState) -> Self {
        let now = Instant::now();
        Self {
            snapshot_through: state.snapshot().map(|snapshot| snapshot.through_seq),
            failed: None,
            state,
            superposition,
            started_at: now,
            progress_at: now,
            progress_timeout: DEFAULT_PROGRESS_TIMEOUT,
            sent_at: now,
            repeated: false,
            confirmed: false,
            final_through: None,
            held: None,
            replayed: 0,
            replays: Replays::default(),
            joins: false,
            ended: false,
        }
    }

    /// Whether the source has been told to hand over.
    fn handed_over(&self) -> bool {
        matches!(
            self.state.phase(),
            MigrationPhase::Cutover | MigrationPhase::Complete
        )
    }

    /// Take a message from a participant, unless the migration has ended.
    fn advance(&mut self) -> Result<(), MigrationError> {
        if self.ended {
            return Err(MigrationError::DaemonNotFound(self.state.daemon_origin()));
        }
        self.progress_at = Instant::now();
        Ok(())
    }
}

/// One row of [`MigrationOrchestrator::list_migrations`]. Used
/// by operator-facing surfaces (Deck MIGRATIONS tab via the
/// `MigrationSnapshot` wire form, ICE blast-radius simulator).
/// Pre-`MigrationListItem` this was a `(u64, MigrationPhase, u64)`
/// tuple; the operator-facing columns outgrew the tuple's
/// readability budget, and a named struct documents which
/// field is which without per-caller comments.
#[derive(Clone, Debug)]
pub struct MigrationListItem {
    /// Origin hash of the daemon being migrated.
    pub daemon_origin: u64,
    /// Source node ID.
    pub source_node: u64,
    /// Target node ID.
    pub target_node: u64,
    /// Current phase.
    pub phase: MigrationPhase,
    /// Milliseconds since the migration started.
    pub elapsed_ms: u64,
    /// Milliseconds since the current phase was entered. Distinct
    /// from `elapsed_ms` — a migration ten minutes old that
    /// transitioned to Replay one minute ago reports `60_000` here.
    pub age_in_phase_ms: u64,
    /// Snapshot payload size in bytes; `None` while the source
    /// hasn't produced a snapshot yet.
    pub snapshot_bytes: Option<u64>,
    /// Retry attempts accumulated by orchestrator-driven retries.
    pub retries: u32,
}

/// How long a migration may go without progress before it fails, unless
/// [`MigrationOrchestrator::set_progress_timeout`] says otherwise.
///
/// Each piece of the snapshot that is sent is progress, and so is each part of
/// the source's final events that the target replays.
pub const DEFAULT_PROGRESS_TIMEOUT: Duration = Duration::from_secs(60);

/// How often the message a handed-over migration waits on is repeated.
const REPEAT_INTERVAL: Duration = if cfg!(test) {
    Duration::from_millis(20)
} else {
    Duration::from_secs(2)
};

/// What [`MigrationOrchestrator::check_progress`] found to do.
#[derive(Debug)]
pub enum MigrationCheck {
    /// The migration has ended with `reason`, and its record refuses every
    /// later message. Report it, then
    /// [`MigrationOrchestrator::abort_migration_with_reason`].
    Failed {
        /// Origin hash of the daemon.
        daemon_origin: u64,
        /// Why.
        reason: MigrationFailureReason,
        /// The nodes to tell, so that they undo their part. Empty once the
        /// source has been told to hand over: the target may be live.
        tell: Vec<u64>,
    },
    /// Nothing has come of `message` yet: send it to `dest_node` again.
    Repeat {
        /// The node to send to.
        dest_node: u64,
        /// What to send.
        message: MigrationMessage,
    },
}

/// Coordinates all 6 phases of daemon migration.
///
/// The orchestrator manages the lifecycle of migrations: initiating snapshots,
/// forwarding snapshot data to targets, coordinating replay, executing cutover,
/// and cleaning up the source.
pub struct MigrationOrchestrator {
    /// In-flight migrations: daemon_origin → record.
    migrations: DashMap<u64, Mutex<MigrationRecord>>,
    /// Daemons whose migration is being started here. Taking and writing a
    /// large snapshot can last minutes, and other migrations must not wait for
    /// that as they would for a shard of `migrations`.
    starting: DashMap<u64, ()>,
    /// Local daemon registry (for taking snapshots on local daemons).
    daemon_registry: Arc<DaemonRegistry>,
    /// Local node ID.
    local_node_id: u64,
    /// Source-side migration handler.
    ///
    /// Production wiring (`MigrationDispatcher::new`) sets this so
    /// the local-source path of `start_migration` registers the
    /// migration in the source-side handler — without that
    /// registration, `is_migrating(origin)` returns false and
    /// `DaemonRegistry::deliver` keeps mutating the source daemon's
    /// state past the snapshot's `seq_through`, so events arriving
    /// between snapshot capture and cutover would be silently lost.
    /// Tests that don't exercise the local-source path can leave
    /// this as `None`; the fallback is direct-snapshot behavior
    /// with a `tracing::warn!` flagging the gap.
    source_handler: Option<Arc<MigrationSourceHandler>>,
    /// What this node allows for large daemons.
    large: Arc<super::large_moves::LargeMoves>,
}

impl MigrationOrchestrator {
    /// Create a new orchestrator.
    ///
    /// The source-side handler defaults to `None`. Production
    /// callers should chain [`Self::with_source_handler`] to wire
    /// the orchestrator to the dispatcher's source handler — see
    /// the field doc for why that matters.
    pub fn new(daemon_registry: Arc<DaemonRegistry>, local_node_id: u64) -> Self {
        Self {
            migrations: DashMap::new(),
            starting: DashMap::new(),
            daemon_registry,
            local_node_id,
            source_handler: None,
            large: Arc::default(),
        }
    }

    /// Builder: install the source-side migration handler. Required
    /// for correct local-source migration behavior.
    /// `MigrationDispatcher::new` already calls this; tests that
    /// exercise the local-source code path must call it explicitly.
    pub fn with_source_handler(mut self, source_handler: Arc<MigrationSourceHandler>) -> Self {
        self.source_handler = Some(source_handler);
        self
    }

    /// What this node allows for daemons with more than 64 MiB of state, to
    /// be set before the message handler is given to a node.
    pub fn large_moves(&self) -> &Arc<super::large_moves::LargeMoves> {
        &self.large
    }

    /// Whether `target` accepts the daemon, as far as the daemon can say
    /// without a snapshot.
    pub(crate) fn check_size_hint(
        &self,
        daemon_origin: u64,
        target: u64,
    ) -> Result<(), MigrationError> {
        match self.daemon_registry.snapshot_size_hint(daemon_origin) {
            Some(size) => self.large.check_size(size, target),
            None => Ok(()),
        }
    }

    /// The messages that bring `snapshot`, of a daemon on this node, to
    /// `target_node` by way of `orchestrator_node`.
    pub(crate) fn snapshot_messages(
        &self,
        daemon_origin: u64,
        TakenSnapshot { snapshot, on_disk }: TakenSnapshot,
        target_node: u64,
        orchestrator_node: u64,
    ) -> Result<Vec<MigrationMessage>, MigrationError> {
        let written = on_disk.as_ref().map_or(0, ChunkWriter::len);
        let size = snapshot.encoded_len().saturating_add(written);
        self.large.check_size(size, target_node)?;
        // For the frozen copy: which snapshot the target is not to take again.
        let note = |id| {
            if let Some(source) = &self.source_handler {
                source.note_snapshot(daemon_origin, id);
            }
        };
        if on_disk.is_some() || self.large.is_large(size) {
            let keypair = self.daemon_registry.daemon_keypair(daemon_origin);
            let keypair = keypair.ok_or(MigrationError::DaemonNotFound(daemon_origin))?;
            let route = (self.local_node_id, target_node, orchestrator_node);
            let snapshot = self.large.write_out(&snapshot, on_disk, &keypair, route)?;
            note(Some(SnapshotId::of_large(&snapshot)));
            return Ok(vec![MigrationMessage::SnapshotByRef {
                daemon_origin,
                snapshot: Box::new(snapshot),
            }]);
        }
        let bytes = snapshot.try_to_bytes().map_err(|e| {
            MigrationError::StateFailed(format!("snapshot serialization failed: {e}"))
        })?;
        let mut chunks = chunk_snapshot(daemon_origin, bytes, snapshot.through_seq)?;
        if let Some(keypair) = self.daemon_registry.daemon_keypair(daemon_origin) {
            SnapshotProof::sign(&mut chunks, &keypair, target_node, orchestrator_node)?;
        }
        note(SnapshotId::of_chunks(&chunks));
        Ok(chunks)
    }

    /// Shared handle to the daemon registry this orchestrator was
    /// built against. Exposed so the migration subprotocol
    /// dispatcher can reach the registry without an extra `Arc`
    /// plumbed alongside.
    pub fn daemon_registry(&self) -> &Arc<DaemonRegistry> {
        &self.daemon_registry
    }

    /// Initiate a migration (phase 0: Snapshot).
    ///
    /// If the source is the local node, takes the snapshot immediately and
    /// returns `SnapshotReady`. Otherwise, returns `TakeSnapshot` for the
    /// caller to send to the source node.
    pub fn start_migration(
        &self,
        daemon_origin: u64,
        source_node: u64,
        target_node: u64,
    ) -> Result<Vec<MigrationMessage>, MigrationError> {
        self.start_migration_sealing(daemon_origin, source_node, target_node, Ok)
    }

    /// [`Self::start_migration`], with `seal` applied to a snapshot taken on
    /// this node before it is encoded and signed. If it fails, nothing has
    /// been started. Not called for a remote source, which seals its own.
    ///
    /// Takes the snapshot, and encodes and signs up to 64 MiB of it, on the
    /// calling thread.
    pub fn start_migration_sealing(
        &self,
        daemon_origin: u64,
        source_node: u64,
        target_node: u64,
        seal: impl FnOnce(StateSnapshot) -> Result<StateSnapshot, MigrationError>,
    ) -> Result<Vec<MigrationMessage>, MigrationError> {
        // One start at a time, and none next to a recorded migration. The
        // claim is taken before the look, so of two starts one sees the other.
        if self.starting.insert(daemon_origin, ()).is_some() {
            return Err(MigrationError::AlreadyMigrating(daemon_origin));
        }
        struct Claim<'a>(&'a DashMap<u64, ()>, u64);
        impl Drop for Claim<'_> {
            fn drop(&mut self) {
                self.0.remove(&self.1);
            }
        }
        let _claim = Claim(&self.starting, daemon_origin);
        if self.migrations.contains_key(&daemon_origin) {
            return Err(MigrationError::AlreadyMigrating(daemon_origin));
        }

        let mut state = MigrationState::new(daemon_origin, source_node, target_node);

        // If we are the source, take snapshot locally.
        if source_node == self.local_node_id {
            // The snapshot MUST be routed through the source-side
            // handler so it gets registered for the migration;
            // otherwise `source_handler.is_migrating(origin)`
            // returns false and `DaemonRegistry::deliver` keeps
            // routing post-snapshot events into the live source
            // daemon's state, losing them at cutover. The remote-
            // source path goes through
            // `source_handler.start_snapshot` via the dispatcher
            // (`migration_handler.rs:310-312`); we mirror that
            // here.
            //
            self.check_size_hint(daemon_origin, target_node)?;

            // `orchestrator_node` is `local_node_id` here — for a
            // self-initiated local migration the orchestrator IS this
            // node, so the source handler's reply-routing field
            // points back to us.
            let snapshot = match &self.source_handler {
                Some(handler) => {
                    let local = self.local_node_id;
                    let route = (local, target_node, local);
                    let room = self.large.move_room(daemon_origin, route);
                    handler.start_snapshot_with_room(daemon_origin, target_node, local, room)?
                }
                None => {
                    // Surface the unwired-source-handler path
                    // loudly. Production wiring
                    // (`MigrationDispatcher::new`) always sets the
                    // handler, so this branch is only reached by
                    // tests / direct orchestrator construction.
                    // Gating this with `cfg(not(test))` and Err in
                    // production would break integration tests
                    // that link against the library compiled
                    // WITHOUT `cfg(test)`. Warn-loud is the
                    // actionable signal: operators running under
                    // tracing see the missing-handler condition
                    // without the cfg mismatch silently breaking
                    // integration tests that intentionally
                    // exercise the orchestrator without a
                    // dispatcher.
                    tracing::warn!(
                        daemon_origin = format_args!("{:#x}", daemon_origin),
                        "MigrationOrchestrator::start_migration on local source without \
                         a source_handler installed — events arriving between snapshot \
                         capture and cutover may be silently lost. \
                         Production callers wire the handler via \
                         `MigrationDispatcher::new`. Direct orchestrator construction \
                         should call `MigrationOrchestrator::with_source_handler`."
                    );
                    let snapshot = self
                        .daemon_registry
                        .snapshot(daemon_origin)
                        .map_err(|e| MigrationError::StateFailed(e.to_string()))?
                        .ok_or_else(|| {
                            MigrationError::StateFailed(
                                "daemon is stateless or snapshot failed".into(),
                            )
                        })?;
                    TakenSnapshot {
                        snapshot,
                        on_disk: None,
                    }
                }
            };

            // Pre-fix this returned a single `SnapshotReady`
            // with `chunk_index: 0, total_chunks: 1` regardless
            // of `snapshot_bytes.len()`. Any snapshot larger
            // than `MAX_SNAPSHOT_CHUNK_SIZE` (7 KB) was
            // rejected at the wire encoder
            // (`migration_handler.rs:336`) and the receiver
            // dropped it as `ChunkTooLarge`. Locally-initiated
            // migration of any stateful daemon with a
            // non-trivial state vector (cached models, large
            // bindings, behaviour history) thus could not be
            // sent at all. Route through `chunk_snapshot` so a
            // multi-chunk snapshot returns multiple messages
            // for the caller to dispatch in order.
            //
            // Before the migration is recorded, so that a snapshot that
            // cannot be sent leaves the daemon free to run on and to
            // migrate later.
            let TakenSnapshot { snapshot, on_disk } = snapshot;
            let (snapshot, messages) = seal(snapshot)
                .and_then(|snapshot| {
                    let here = self.local_node_id;
                    let taken = TakenSnapshot {
                        snapshot: snapshot.clone(),
                        on_disk,
                    };
                    let messages =
                        self.snapshot_messages(daemon_origin, taken, target_node, here)?;
                    Ok((snapshot, messages))
                })
                .inspect_err(|_| {
                    if let Some(handler) = &self.source_handler {
                        let _ = handler.abort(daemon_origin);
                    }
                })?;

            state.set_snapshot(snapshot)?;
            if let [MigrationMessage::SnapshotByRef { snapshot, .. }] = &messages[..] {
                state.snapshot_is_on_disk(snapshot.total_len);
            }

            let source_head = state
                .snapshot()
                .map(|s| s.chain_link)
                .unwrap_or_else(|| CausalLink::genesis(daemon_origin, 0));

            let superposition = SuperpositionState::new(daemon_origin, source_head);

            let record = MigrationRecord::new(state, superposition);
            self.migrations.insert(daemon_origin, Mutex::new(record));

            Ok(messages)
        } else {
            let source_head = CausalLink::genesis(daemon_origin, 0);
            let superposition = SuperpositionState::new(daemon_origin, source_head);

            let record = MigrationRecord::new(state, superposition);
            self.migrations.insert(daemon_origin, Mutex::new(record));

            Ok(vec![MigrationMessage::TakeSnapshot {
                daemon_origin,
                target_node,
            }])
        }
    }

    /// Sign the snapshot in `chunks` for `target_node` with the key of the
    /// daemon, which runs on this node, as the orchestrator of its migration.
    /// Signing again replaces the proof: do so when the snapshot has changed.
    pub fn sign_snapshot(
        &self,
        daemon_origin: u64,
        target_node: u64,
        chunks: &mut [MigrationMessage],
    ) -> Result<(), MigrationError> {
        if let Some(keypair) = self.daemon_registry.daemon_keypair(daemon_origin) {
            SnapshotProof::sign(chunks, &keypair, target_node, self.local_node_id)?;
        }
        if let Some(source) = &self.source_handler {
            source.note_snapshot(daemon_origin, SnapshotId::of_chunks(chunks));
        }
        Ok(())
    }

    /// Initiate a migration with automatic target selection.
    ///
    /// Uses the scheduler to find the best migration-capable target node
    /// based on the daemon's capability requirements. The scheduler queries
    /// the `CapabilityIndex` for nodes advertising `subprotocol:0x0500`.
    ///
    /// Returns the target node ID and the first migration message.
    pub fn start_migration_auto(
        &self,
        daemon_origin: u64,
        source_node: u64,
        scheduler: &super::Scheduler,
        daemon_filter: &crate::adapter::net::behavior::capability::CapabilityFilter,
    ) -> Result<(u64, Vec<MigrationMessage>), MigrationError> {
        // Map a scheduler "no candidate" / "index unavailable"
        // outcome to the typed `NoTargetAvailable` variant. Pre-
        // fix this used `TargetUnavailable(0)`, surfacing
        // "target node 0x0 unavailable" to operators — confusing
        // because no specific node id was ever attempted; the
        // auto-placement found nobody to attempt against.
        // Phase G slice 8 — auto-target migration runs through v2
        // placement by default. Ranking flows via
        // `select_migration_target` + LOCKED §7 tie-breaker;
        // observable eligibility matches v1 because v2 wraps
        // `LegacyPlacement::permissive`. The legacy
        // `Scheduler::place_migration` is still available for
        // callers who explicitly want the v1 contract.
        let placement = scheduler
            .place_migration_v2(daemon_filter, source_node)
            .map_err(|_| MigrationError::NoTargetAvailable)?;

        let target_node = placement.node_id;
        let msgs = self.start_migration(daemon_origin, source_node, target_node)?;
        Ok((target_node, msgs))
    }

    /// Handle snapshot taken on source (phase 1→2).
    ///
    /// Validates and stores the snapshot, advances to Transfer phase.
    /// Returns the message to forward to the target node. For chunked
    /// snapshots, only the first chunk (index 0) triggers validation
    /// and phase advancement — subsequent chunks are forwarded as-is.
    pub fn on_snapshot_ready(
        &self,
        daemon_origin: u64,
        snapshot_bytes: Vec<u8>,
        seq_through: u64,
        chunk_index: u32,
        total_chunks: u32,
    ) -> Result<MigrationMessage, MigrationError> {
        let entry = self
            .migrations
            .get(&daemon_origin)
            .ok_or(MigrationError::DaemonNotFound(daemon_origin))?;

        let mut record = entry.lock();
        record.advance()?;

        // Per-chunk envelope validation. Runs on chunk_index == 0
        // for both single-chunk and multi-chunk paths so the
        // orchestrator catches header-level corruption symmetrically.
        // Single-chunk's later `from_bytes` is a strictly stronger
        // check; the helper is a fast pre-decode rejection.
        // Multi-chunk used to defer ALL validation to the target
        // after reassembly — chunk 0 of a multi-chunk send with the
        // wrong magic / version / origin would only be caught after
        // reassembly finished.
        validate_chunk_header(chunk_index, &snapshot_bytes, daemon_origin)?;

        // Only validate and advance phase on the first chunk
        if chunk_index == 0 && total_chunks == 1 {
            // Single-chunk: validate immediately and set snapshot
            let snapshot = StateSnapshot::from_bytes(&snapshot_bytes).ok_or_else(|| {
                MigrationError::StateFailed("failed to parse snapshot bytes".into())
            })?;

            // Cross-check the wire-supplied seq_through against the
            // payload's snapshot.through_seq. Pre-fix a buggy or
            // malicious source could ship a SnapshotReady whose wire
            // seq_through disagreed with the snapshot's through_seq;
            // the disagreement then propagated to the target where
            // restore_snapshot consumed snapshot.through_seq for
            // replayed_through but logs / retry decisions / audit
            // used the wire field, producing a debugging trap.
            if snapshot.through_seq != seq_through {
                return Err(MigrationError::StateFailed(format!(
                    "SnapshotReady: wire seq_through {} disagrees with snapshot.through_seq {}",
                    seq_through, snapshot.through_seq,
                )));
            }

            if record.state.phase() == MigrationPhase::Snapshot {
                record.state.set_snapshot(snapshot)?;
            }
        } else if chunk_index == 0 {
            // Multi-chunk: can't validate until target reassembles all chunks.
            // Advance phase past Snapshot so buffering and subsequent phases work.
            // The target will validate the full snapshot after reassembly.
            if record.state.phase() == MigrationPhase::Snapshot {
                record.state.force_phase(MigrationPhase::Transfer);
            }
        }

        // Update superposition on first chunk
        if chunk_index == 0 {
            record.snapshot_through = Some(seq_through);
            record.superposition.advance(MigrationPhase::Transfer);
        }

        // Forward to target
        Ok(MigrationMessage::SnapshotReady {
            daemon_origin,
            snapshot_bytes,
            seq_through,
            chunk_index,
            total_chunks,
            proof: None,
        })
    }

    /// Handle a snapshot that the target is to fetch (phase 1→2), which
    /// reaches `seq_through`.
    pub(crate) fn on_snapshot_by_ref(
        &self,
        daemon_origin: u64,
        seq_through: u64,
    ) -> Result<(), MigrationError> {
        let entry = self
            .migrations
            .get(&daemon_origin)
            .ok_or(MigrationError::DaemonNotFound(daemon_origin))?;
        let mut record = entry.lock();
        record.advance()?;
        if record.state.phase() == MigrationPhase::Snapshot {
            record.state.force_phase(MigrationPhase::Transfer);
        }
        record.snapshot_through = Some(seq_through);
        record.superposition.advance(MigrationPhase::Transfer);
        Ok(())
    }

    /// Handle restore complete on target (phase 2→3).
    ///
    /// Advances to Replay phase. Returns buffered events message if there
    /// are any, or None if no events were buffered.
    pub fn on_restore_complete(
        &self,
        daemon_origin: u64,
        _restored_seq: u64,
    ) -> Result<Option<MigrationMessage>, MigrationError> {
        let entry = self
            .migrations
            .get(&daemon_origin)
            .ok_or(MigrationError::DaemonNotFound(daemon_origin))?;

        let mut record = entry.lock();
        record.advance()?;

        // Advance: Transfer → Restore → Replay
        if record.state.phase() == MigrationPhase::Transfer {
            record.state.transfer_complete()?;
        }
        if record.state.phase() == MigrationPhase::Restore {
            record.state.restore_complete()?;
        }

        record.superposition.advance(MigrationPhase::Replay);

        // No events ride here: the source's daemon goes on processing until
        // the cutover, and sends what it processed then.
        Ok(None)
    }

    /// Handle replay complete on target (phase 3→4).
    ///
    /// `target_head` is the target's chain head after replay, shipped
    /// over the wire by the target node. The orchestrator stamps it
    /// into `SuperpositionState::target_replayed` so the continuity
    /// proof carries the real cryptographic anchor even when the
    /// orchestrator lives on a third node and has no local daemon
    /// registry entry to read from.
    ///
    /// Returns `CutoverNotify` to send to the source node.
    pub fn on_replay_complete(
        &self,
        daemon_origin: u64,
        replayed_seq: u64,
        target_head: CausalLink,
    ) -> Result<MigrationMessage, MigrationError> {
        let entry = self
            .migrations
            .get(&daemon_origin)
            .ok_or(MigrationError::DaemonNotFound(daemon_origin))?;

        let mut record = entry.lock();
        record.advance()?;
        // The source gives its daemon up on the cutover, and its final events
        // start where the snapshot ends. A target short of that has restored
        // another snapshot (one that runs an older version, from an attempt
        // that ended unheard) and could never go live. This sees it only if
        // the daemon has sent something in between.
        if let Some(through) = record.snapshot_through.filter(|it| replayed_seq < *it) {
            let why = format!(
                "the target restored the daemon as of {replayed_seq}, and the snapshot \
                 reaches {through}; it holds a copy from an earlier attempt"
            );
            record.failed = Some(why.clone());
            return Err(MigrationError::StateFailed(why));
        }
        record.sent_at = Instant::now();
        record.replayed = replayed_seq;

        // Sanity-check the wire-shipped head against the wire-shipped
        // replayed_seq. A mismatch signals either a buggy target or a
        // wire-level tamper; either way the link is no longer
        // trustworthy as the migration's authoritative anchor.
        if target_head.sequence != replayed_seq {
            tracing::warn!(
                daemon_origin = format_args!("{:#x}", daemon_origin),
                head_seq = target_head.sequence,
                replayed_seq,
                "on_replay_complete: target_head.sequence disagrees with replayed_seq; \
                 using target_head as-is but the continuity proof anchor may not match \
                 the post-replay chain head"
            );
        }
        record.superposition.target_replayed(target_head);

        // Advance to Cutover
        if record.state.phase() == MigrationPhase::Replay {
            record.state.replay_complete()?;
        }

        record.superposition.advance(MigrationPhase::Cutover);
        record.superposition.collapse();

        let target_node = record.state.target_node();

        Ok(MigrationMessage::CutoverNotify {
            daemon_origin,
            target_node,
            replays: record.replays.events,
            joins: record.joins,
            event_parts: record.replays.event_parts,
            reports: record.replays.reports,
        })
    }

    /// Note what the target can replay, and whether it can join channels before it
    /// is live, for the cutover that [`Self::on_replay_complete`] sends.
    pub fn set_target_abilities(
        &self,
        daemon_origin: u64,
        replays: impl Into<Replays>,
        joins: bool,
    ) {
        if let Some(entry) = self.migrations.get(&daemon_origin) {
            let mut record = entry.lock();
            record.replays = replays.into();
            record.joins = joins;
        }
    }

    /// Handle cutover acknowledged by source.
    ///
    /// Source has stopped accepting writes. Advances to Complete.
    pub fn on_cutover_acknowledged(&self, daemon_origin: u64) -> Result<(), MigrationError> {
        let entry = self
            .migrations
            .get(&daemon_origin)
            .ok_or(MigrationError::DaemonNotFound(daemon_origin))?;

        let mut record = entry.lock();
        record.advance()?;

        if record.state.phase() == MigrationPhase::Cutover {
            record.state.cutover_complete()?;
        }

        record.superposition.advance(MigrationPhase::Complete);
        record.superposition.resolve();

        Ok(())
    }

    /// Handle cleanup complete from source (phase 5→6).
    ///
    /// The source has stopped accepting writes and freed its local daemon
    /// state. Advances Cutover→Complete on the orchestrator — the source's
    /// local `on_cutover_acknowledged` call is a no-op when the orchestrator
    /// lives on a different node (it operates on the source's local
    /// orchestrator, which has no record), so `CleanupComplete` is the
    /// authoritative signal on the orchestrator side. The record is kept in
    /// place until the target acknowledges activation via `on_activate_ack`,
    /// so the subprotocol handler still has somewhere to look up
    /// `target_node` when it needs to route `ActivateTarget`.
    pub fn on_cleanup_complete(
        &self,
        daemon_origin: u64,
    ) -> Result<MigrationMessage, MigrationError> {
        self.on_cleanup_complete_through(daemon_origin, None, None)
    }

    /// [`Self::on_cleanup_complete`], carrying the source's final frontier
    /// (`CleanupComplete::final_through`) into the `ActivateTarget` it
    /// returns, so the target cannot activate ahead of the source's final
    /// events (BUG_AUDIT_2026_11_14 SUBP-05), and with it the frozen copy that
    /// the source has `held` back.
    pub fn on_cleanup_complete_through(
        &self,
        daemon_origin: u64,
        final_through: Option<u64>,
        held: Option<HeldCopy>,
    ) -> Result<MigrationMessage, MigrationError> {
        let entry = self
            .migrations
            .get(&daemon_origin)
            .ok_or(MigrationError::DaemonNotFound(daemon_origin))?;
        let mut record = entry.lock();
        let final_through = final_through.or(record.final_through);
        if final_through.is_none() && record.repeated {
            // A source from before `HandedOver` answers a repeat without the
            // sequence its first answer carried. Activating on that could
            // leave events behind, with nothing to show for it.
            return Err(MigrationError::StateFailed(
                "the source confirmed a repeated cutover without its final sequence".into(),
            ));
        }
        if record.state.phase() == MigrationPhase::Cutover {
            record.advance()?;
            record.state.cutover_complete()?;
        } else if record.ended {
            return Err(MigrationError::DaemonNotFound(daemon_origin));
        }
        record.final_through = final_through;
        record.held = held.or(record.held);
        record.confirmed = true;
        record.sent_at = Instant::now();
        // Also resolve `SuperpositionState` here, mirroring
        // `on_cutover_acknowledged`. On a remote orchestrator
        // `on_cutover_acknowledged` is a no-op (operates on the
        // source's local orchestrator, which has no record for
        // this daemon), so this path is the ONLY authoritative
        // one. Without the resolve, `SuperpositionState` would be
        // stuck mid-collapse and operator dashboards / readiness
        // probes / SDK handles keyed on superposition state
        // wouldn't observe resolution until `on_activate_ack`
        // removed the record entirely. The advance/resolve is
        // idempotent — safe to run on the local-orchestrator path
        // too if both signals arrive on the same node.
        record.superposition.advance(MigrationPhase::Complete);
        record.superposition.resolve();
        Ok(MigrationMessage::ActivateTarget {
            daemon_origin,
            final_through,
            held: record.held,
        })
    }

    /// The frozen copy that the source of `daemon_origin` has said it keeps. Then
    /// the source tells this node if the target has lost the daemon.
    pub(crate) fn held_copy(&self, daemon_origin: u64) -> Option<HeldCopy> {
        self.migrations.get(&daemon_origin)?.lock().held
    }

    /// Handle activation acknowledgement from target (phase 6 terminus).
    ///
    /// The target has drained remaining events and is now the authoritative
    /// copy. This is the true end of the migration lifecycle; the record is
    /// removed here, not in `on_cleanup_complete`.
    pub fn on_activate_ack(
        &self,
        daemon_origin: u64,
        _replayed_seq: u64,
    ) -> Result<(), MigrationError> {
        self.migrations
            .remove(&daemon_origin)
            .ok_or(MigrationError::DaemonNotFound(daemon_origin))?;
        Ok(())
    }

    /// Set how long `daemon_origin`'s migration may go without progress
    /// before it fails ([`DEFAULT_PROGRESS_TIMEOUT`]).
    pub fn set_progress_timeout(&self, daemon_origin: u64, timeout: Duration) {
        if let Some(entry) = self.migrations.get(&daemon_origin) {
            entry.lock().progress_timeout = timeout;
        }
    }

    /// Note that a piece of `daemon_origin`'s snapshot has been sent, or of a
    /// large one that the target has fetched it. A large one on a slow link
    /// takes longer than the progress timeout.
    pub fn snapshot_piece_sent(&self, daemon_origin: u64) {
        if let Some(entry) = self.migrations.get(&daemon_origin) {
            let mut record = entry.lock();
            if !record.handed_over() {
                let _ = record.advance();
            }
        }
    }

    /// Note that the target has come further with the log it fetches. That puts
    /// off the next repeat too, which would only name the log again.
    pub(crate) fn log_moved_on(&self, daemon_origin: u64) {
        if let Some(entry) = self.migrations.get(&daemon_origin) {
            let mut record = entry.lock();
            if record.handed_over() && record.advance().is_ok() {
                record.sent_at = Instant::now();
            }
        }
    }

    /// Note how far the target has replayed the source's final events. Each
    /// further one is progress, and puts off the next repeat, which has the
    /// source send all of them again.
    pub(crate) fn final_events_replayed(&self, daemon_origin: u64, replayed_seq: u64) {
        if let Some(entry) = self.migrations.get(&daemon_origin) {
            let mut record = entry.lock();
            if record.handed_over() && replayed_seq > record.replayed && record.advance().is_ok() {
                record.replayed = replayed_seq;
                record.sent_at = Instant::now();
            }
        }
    }

    /// Look for migrations that have stopped, to be called now and then.
    ///
    /// Until the source has been told to hand over, a participant that has
    /// `failed` or a timeout ends the migration and the source keeps its
    /// daemon. After that the target may be live and the source may have
    /// stopped, so nothing is undone: the pending message is repeated, which
    /// source and target answer the same way each time, and a timeout ends
    /// the migration as [`MigrationFailureReason::OutcomeUnknown`].
    pub fn check_progress(&self, failed: &dyn Fn(u64) -> bool) -> Vec<MigrationCheck> {
        let mut found = Vec::new();
        for entry in self.migrations.iter() {
            let daemon_origin = *entry.key();
            let mut record = entry.lock();
            if record.ended {
                continue;
            }
            let (source, target) = (record.state.source_node(), record.state.target_node());
            let phase = record.state.phase();
            let timeout = record.progress_timeout;
            let stopped = record.progress_at.elapsed() > timeout;
            let secs = timeout.as_secs_f32();

            if record.handed_over() {
                if stopped {
                    record.ended = true;
                    let or = match record.held {
                        Some(_) => {
                            "or lost with it; its source keeps a frozen copy, which goes on \
                             there if the target answers that it does not have the daemon. If the \
                             target is gone for good, bring that copy back"
                        }
                        None => "or nowhere",
                    };
                    let reason = MigrationFailureReason::OutcomeUnknown(format!(
                        "no answer for {secs} s in phase {phase:?}; source was {source:#x}; \
                         daemon {daemon_origin:#x} may be live on target {target:#x}, {or}"
                    ));
                    found.push(MigrationCheck::Failed {
                        daemon_origin,
                        reason,
                        tell: Vec::new(),
                    });
                    continue;
                }
                if record.sent_at.elapsed() < REPEAT_INTERVAL {
                    continue;
                }
                record.sent_at = Instant::now();
                record.repeated = true;
                // Covers everything that can be missing: the source answers
                // with its final events and its confirmation, and that leads
                // to a new `ActivateTarget`.
                found.push(MigrationCheck::Repeat {
                    dest_node: source,
                    message: MigrationMessage::CutoverNotify {
                        daemon_origin,
                        target_node: target,
                        replays: record.replays.events,
                        joins: record.joins,
                        event_parts: record.replays.event_parts,
                        reports: record.replays.reports,
                    },
                });
                // And if the source is gone by now, this alone can finish it.
                // Not before the source has confirmed: without the end of its
                // events the target would go live at once, and lose them.
                if record.confirmed {
                    found.push(MigrationCheck::Repeat {
                        dest_node: target,
                        message: MigrationMessage::ActivateTarget {
                            daemon_origin,
                            final_through: record.final_through,
                            held: record.held,
                        },
                    });
                }
                continue;
            }

            let gone = [(source, "source"), (target, "target")]
                .into_iter()
                .find(|(node, _)| *node != self.local_node_id && failed(*node));
            let failure = record.failed.take();
            let detail = match gone {
                _ if failure.is_some() => failure.unwrap_or_default(),
                Some((node, role)) => format!("{role} {node:#x} failed in phase {phase:?}"),
                None if stopped => format!("no progress for {secs} s in phase {phase:?}"),
                None => continue,
            };
            record.ended = true;
            found.push(MigrationCheck::Failed {
                daemon_origin,
                reason: MigrationFailureReason::StateFailed(detail),
                tell: vec![source, target],
            });
        }
        found
    }

    /// Abort a migration at any phase.
    ///
    /// Returns the abort message to broadcast to involved nodes.
    /// `reason` is wrapped in [`MigrationFailureReason::StateFailed`]
    /// since a generic abort doesn't fit any of the more specific
    /// variants.
    pub fn abort_migration(
        &self,
        daemon_origin: u64,
        reason: String,
    ) -> Result<MigrationMessage, MigrationError> {
        self.abort_migration_with_reason(daemon_origin, MigrationFailureReason::StateFailed(reason))
    }

    /// Abort a migration with a caller-supplied structured reason.
    ///
    /// Removes the orchestrator's record AND, if wired, also clears
    /// the matching entry on the local `MigrationSourceHandler`.
    /// Pre-fix only the orchestrator entry was removed; the source
    /// handler's `migrations` map retained the entry, so
    /// `is_migrating()` stayed true forever and `buffer_event` kept
    /// stuffing the now-undrained buffered_events vector. Subsequent
    /// retry attempts then tripped `AlreadyMigrating` against a
    /// migration the orchestrator believed was already aborted.
    pub fn abort_migration_with_reason(
        &self,
        daemon_origin: u64,
        reason: MigrationFailureReason,
    ) -> Result<MigrationMessage, MigrationError> {
        self.migrations
            .remove(&daemon_origin)
            .ok_or(MigrationError::DaemonNotFound(daemon_origin))?;

        // Clear the source-side mirror entry. `abort` is a no-op if
        // the daemon was never tracked there (e.g. remote-source
        // migration where this node is only the orchestrator), so
        // calling it unconditionally is safe.
        if let Some(source) = &self.source_handler {
            let _ = source.abort(daemon_origin);
        }

        Ok(MigrationMessage::MigrationFailed {
            daemon_origin,
            reason,
        })
    }

    /// [`Self::abort_migration`], unless the source has been told to hand its
    /// daemon over. Returns `None` then, and the migration goes on: the target
    /// may hold the only copy, and only goes live if this node tells it to.
    pub fn abort_before_handover(
        &self,
        daemon_origin: u64,
        reason: String,
    ) -> Result<Option<MigrationMessage>, MigrationError> {
        let aborted = self
            .migrations
            .remove_if(&daemon_origin, |_, record| !record.lock().handed_over());
        if aborted.is_none() {
            return match self.is_migrating(daemon_origin) {
                true => Ok(None),
                false => Err(MigrationError::DaemonNotFound(daemon_origin)),
            };
        }
        if let Some(source) = &self.source_handler {
            let _ = source.abort(daemon_origin);
        }
        Ok(Some(MigrationMessage::MigrationFailed {
            daemon_origin,
            reason: MigrationFailureReason::StateFailed(reason),
        }))
    }

    /// Check if a daemon is currently being migrated.
    pub fn is_migrating(&self, daemon_origin: u64) -> bool {
        self.migrations.contains_key(&daemon_origin)
    }

    /// Get migration status for a daemon.
    pub fn status(&self, daemon_origin: u64) -> Option<MigrationPhase> {
        self.migrations
            .get(&daemon_origin)
            .map(|entry| entry.lock().state.phase())
    }

    /// Get the source node for an in-flight migration.
    pub fn source_node(&self, daemon_origin: u64) -> Option<u64> {
        self.migrations
            .get(&daemon_origin)
            .map(|entry| entry.lock().state.source_node())
    }

    /// Get the target node for an in-flight migration.
    pub fn target_node(&self, daemon_origin: u64) -> Option<u64> {
        self.migrations
            .get(&daemon_origin)
            .map(|entry| entry.lock().state.target_node())
    }

    /// Get superposition phase for a daemon.
    pub fn superposition_phase(
        &self,
        daemon_origin: u64,
    ) -> Option<crate::adapter::net::continuity::superposition::SuperpositionPhase> {
        self.migrations
            .get(&daemon_origin)
            .map(|entry| entry.lock().superposition.phase())
    }

    /// List all in-flight migrations: (daemon_origin, phase, elapsed_ms).
    pub fn list_migrations(&self) -> Vec<MigrationListItem> {
        self.migrations
            .iter()
            .map(|entry| {
                let record = entry.lock();
                // Saturating cast through the same helper migration.rs
                // already publishes. Pre-fix the raw `as u64` wrapped
                // instead of saturating on a (theoretical) u128 over
                // u64::MAX milliseconds — inconsistent with the
                // canonical state.elapsed_ms() used in migration.rs:283.
                let elapsed =
                    u64::try_from(record.started_at.elapsed().as_millis()).unwrap_or(u64::MAX);
                MigrationListItem {
                    daemon_origin: *entry.key(),
                    source_node: record.state.source_node(),
                    target_node: record.state.target_node(),
                    phase: record.state.phase(),
                    elapsed_ms: elapsed,
                    age_in_phase_ms: record.state.age_in_phase_ms(),
                    snapshot_bytes: record.state.snapshot_size_bytes(),
                    retries: record.state.retry_count(),
                }
            })
            .collect()
    }

    /// Number of active migrations.
    pub fn active_count(&self) -> usize {
        self.migrations.len()
    }
}

impl std::fmt::Debug for MigrationOrchestrator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MigrationOrchestrator")
            .field("active_migrations", &self.migrations.len())
            .field("local_node_id", &format!("{:#x}", self.local_node_id))
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::adapter::net::behavior::capability::CapabilityFilter;
    use crate::adapter::net::compute::{
        DaemonError, DaemonHost, DaemonHostConfig, DaemonRegistry, MeshDaemon,
    };
    use crate::adapter::net::identity::EntityKeypair;
    use bytes::{BufMut, Bytes};

    /// Build a minimal chunk-0-shaped buffer:
    /// `[magic(4)][version(1)][entity_id(32)][... padding ...]`.
    /// Validator only looks at the first 37 bytes; padding to
    /// 64 is for visual clarity.
    fn synth_chunk_header(magic: &[u8; 4], version: u8, entity_bytes: &[u8; 32]) -> Vec<u8> {
        let mut buf = Vec::with_capacity(64);
        buf.extend_from_slice(magic);
        buf.push(version);
        buf.extend_from_slice(entity_bytes);
        buf.extend_from_slice(&[0u8; 27]);
        buf
    }

    #[test]
    fn validate_chunk_header_accepts_well_formed_chunk_0() {
        let kp = EntityKeypair::generate();
        let bytes = synth_chunk_header(
            SNAPSHOT_WIRE_MAGIC,
            SNAPSHOT_VERSION,
            kp.entity_id().as_bytes(),
        );
        let res = validate_chunk_header(0, &bytes, kp.origin_hash());
        assert!(res.is_ok(), "well-formed chunk 0 must validate: {res:?}");
    }

    #[test]
    fn validate_chunk_header_rejects_wrong_magic() {
        let kp = EntityKeypair::generate();
        let bytes = synth_chunk_header(b"XXXX", SNAPSHOT_VERSION, kp.entity_id().as_bytes());
        let err = validate_chunk_header(0, &bytes, kp.origin_hash()).unwrap_err();
        assert!(matches!(err, MigrationError::StateFailed(_)));
    }

    #[test]
    fn validate_chunk_header_rejects_wrong_version() {
        let kp = EntityKeypair::generate();
        let bytes = synth_chunk_header(SNAPSHOT_WIRE_MAGIC, 0xFE, kp.entity_id().as_bytes());
        let err = validate_chunk_header(0, &bytes, kp.origin_hash()).unwrap_err();
        assert!(matches!(err, MigrationError::StateFailed(_)));
    }

    #[test]
    fn validate_chunk_header_rejects_wrong_origin_claim() {
        let kp_a = EntityKeypair::generate();
        let kp_b = EntityKeypair::generate();
        let bytes = synth_chunk_header(
            SNAPSHOT_WIRE_MAGIC,
            SNAPSHOT_VERSION,
            kp_a.entity_id().as_bytes(),
        );
        // Expect kp_b's origin but the chunk carries kp_a's entity.
        let err = validate_chunk_header(0, &bytes, kp_b.origin_hash()).unwrap_err();
        assert!(matches!(err, MigrationError::StateFailed(_)));
    }

    #[test]
    fn validate_chunk_header_rejects_too_short_chunk_0() {
        let bytes = [0u8; 12]; // < 37 envelope-min
        let err = validate_chunk_header(0, &bytes, 0xDEAD_BEEF).unwrap_err();
        assert!(matches!(err, MigrationError::StateFailed(_)));
    }

    #[test]
    fn validate_chunk_header_passes_non_chunk_0_unchecked() {
        // Subsequent chunks carry no envelope — validator no-ops.
        let bytes = [0u8; 8]; // arbitrary short payload
        for idx in [1u32, 2, 47, u32::MAX] {
            let res = validate_chunk_header(idx, &bytes, 0xDEAD_BEEF);
            assert!(res.is_ok(), "chunk_index {idx} must pass through");
        }
    }

    struct CounterDaemon {
        count: u64,
    }

    impl CounterDaemon {
        fn new() -> Self {
            Self { count: 0 }
        }
    }

    impl MeshDaemon for CounterDaemon {
        fn name(&self) -> &str {
            "counter"
        }
        fn requirements(&self) -> CapabilityFilter {
            CapabilityFilter::default()
        }
        fn process(&mut self, _event: &CausalEvent) -> Result<Vec<Bytes>, DaemonError> {
            self.count += 1;
            Ok(vec![Bytes::from(self.count.to_le_bytes().to_vec())])
        }
        fn snapshot(&self) -> Option<Bytes> {
            Some(Bytes::from(self.count.to_le_bytes().to_vec()))
        }
        fn restore(&mut self, state: Bytes) -> Result<(), DaemonError> {
            if state.len() != 8 {
                return Err(DaemonError::RestoreFailed("bad state size".into()));
            }
            self.count = u64::from_le_bytes(state[..8].try_into().unwrap());
            Ok(())
        }
    }

    fn setup_registry() -> (Arc<DaemonRegistry>, u64) {
        let reg = Arc::new(DaemonRegistry::new());
        let kp = EntityKeypair::generate();
        let origin = kp.origin_hash();
        let host = DaemonHost::new(
            Box::new(CounterDaemon::new()),
            kp,
            DaemonHostConfig::default(),
        );
        reg.register(host).unwrap();
        (reg, origin)
    }

    /// CR-32: pin that the unwired-source-handler path emits a
    /// loud `tracing::warn!` referencing `source_handler`. Pre-fix
    /// this path silently fell back to `daemon_registry.snapshot`
    /// — events arriving between snapshot capture and cutover got
    /// lost.
    ///
    /// History: an earlier attempt added a `cfg(not(test))` gate
    /// that returned `Err` in production. That broke integration
    /// tests because they link against the library compiled
    /// WITHOUT `cfg(test)`. Reverted to warn-loud + still-fall-
    /// back. Production callers wire `source_handler` via
    /// `MigrationDispatcher::new`; the warn fires only on direct
    /// orchestrator construction (tests / SDK consumers who skip
    /// the dispatcher).
    ///
    /// Tripwire pins the warn-message shape so a future maintainer
    /// who removes the `tracing::warn!` (or drops the
    /// `source_handler` reference) trips the test.
    #[test]
    fn cr32_unwired_source_handler_must_emit_loud_warn() {
        let src = include_str!("orchestrator.rs");

        // Anchor on a string we BUILD at runtime so this test's
        // own source doesn't contain the verbatim anchor —
        // otherwise `src.find(anchor)` would match the test's own
        // literal and the test would silently pass even after the
        // production warn block was removed.
        //
        // The runtime-assembled anchor only matches the
        // production comment line, which writes the marker as
        // a plain English phrase rather than concatenating
        // fragments.
        let anchor = format!("{}{}{}", "Surface ", "the unwired-", "source-handler");
        let anchor_idx = src.find(&anchor).expect(
            "regression: the production unwired-source-handler marker in \
             start_migration's None arm is gone — either the fix was reverted or \
             the comment was rewritten. If the fix is intentionally being changed, \
             update this test.",
        );

        // Sanity: the anchor must occur exactly ONCE so the
        // production block is the only match. The earlier shape
        // would falsely pass if the anchor existed anywhere else
        // in the file, including in this test's own source.
        let occurrences = src.matches(&anchor).count();
        assert_eq!(
            occurrences, 1,
            "anchor must occur exactly once in orchestrator.rs (production \
             site). Got {occurrences} occurrences — the test source likely contains \
             a verbatim copy of the anchor, defeating the tripwire."
        );

        let block: String = src[anchor_idx..]
            .lines()
            .take(20)
            .collect::<Vec<_>>()
            .join("\n");
        assert!(
            block.contains("tracing::warn!"),
            "regression: unwired-source-handler path must emit \
             tracing::warn!. Block:\n{}",
            block
        );
        assert!(
            block.contains("source_handler"),
            "regression: warn message must reference source_handler"
        );
        assert!(
            block.contains("MigrationDispatcher::new") || block.contains("with_source_handler"),
            "regression: warn message must point operators at how to wire \
             the handler (`MigrationDispatcher::new` or \
             `MigrationOrchestrator::with_source_handler`) so the log line is \
             actionable. Block:\n{}",
            block
        );
    }

    #[test]
    fn test_start_migration_local_source() {
        let (reg, origin) = setup_registry();
        let orch = MigrationOrchestrator::new(reg, 0x1111);

        let msgs = orch.start_migration(origin, 0x1111, 0x2222).unwrap();
        assert!(!msgs.is_empty(), "must emit at least one chunk");
        match &msgs[0] {
            MigrationMessage::SnapshotReady { daemon_origin, .. } => {
                assert_eq!(*daemon_origin, origin);
            }
            other => panic!("expected SnapshotReady, got {:?}", other),
        }

        assert!(orch.is_migrating(origin));
        assert_eq!(orch.status(origin), Some(MigrationPhase::Transfer));
    }

    /// Regression: pre-fix the local-source path called
    /// `daemon_registry.snapshot()` directly and never invoked
    /// `MigrationSourceHandler::start_snapshot`. The source-side
    /// handler had no record of the migration; `is_migrating(origin)`
    /// returned false; callers that consulted the source handler to
    /// gate their buffering / write-rejection paths skipped them.
    /// At cutover, `on_cutover` returned `DaemonNotFound` and the
    /// dispatcher's tolerance fallback swallowed any buffered
    /// events that *might* have been collected. The fix wires the
    /// orchestrator to the source handler via `with_source_handler`
    /// and routes the local-source path through
    /// `source_handler.start_snapshot`. Pin both halves of the
    /// post-fix invariant directly.
    #[test]
    fn local_source_migration_registers_in_source_handler() {
        let (reg, origin) = setup_registry();
        let source_handler = Arc::new(MigrationSourceHandler::new(reg.clone()));
        let orch =
            MigrationOrchestrator::new(reg, 0x1111).with_source_handler(source_handler.clone());

        // Pre-condition: no migration registered anywhere.
        assert!(!source_handler.is_migrating(origin));
        assert!(!orch.is_migrating(origin));

        let _ = orch.start_migration(origin, 0x1111, 0x2222).unwrap();

        // Post-condition: BOTH the orchestrator and the source
        // handler have records of the migration. Pre-fix only the
        // orchestrator had a record; the source handler's
        // `is_migrating(origin)` returned false (the
        // failure mode).
        assert!(
            source_handler.is_migrating(origin),
            "regression: source_handler must have a record \
             of the local-source migration after `start_migration` \
             returns",
        );
        assert!(orch.is_migrating(origin));
    }

    /// Regression: pin that the dispatcher's cutover path now finds
    /// a real `source_handler` record for local-source migrations
    /// and correctly drains buffered events. Pre-fix `on_cutover`
    /// returned `DaemonNotFound` for any local-source migration
    /// (the orchestrator never called `start_snapshot`), and the
    /// dispatcher's tolerance fallback (`migration_handler.rs:537`)
    /// swallowed the error and treated the cutover as having no
    /// buffered events to forward. Post-fix `on_cutover` finds the
    /// record and returns the buffered events for forwarding.
    /// A future refactor that drops the `start_snapshot` wire-up
    /// in the orchestrator's local branch would silently regress
    /// this end-to-end drain — this test pins it directly.
    #[test]
    fn local_source_cutover_drains_buffered_events_through_source_handler() {
        use crate::adapter::net::state::causal::CausalEvent;
        use bytes::Bytes;

        let (reg, origin) = setup_registry();
        let source_handler = Arc::new(MigrationSourceHandler::new(reg.clone()));
        let orch = MigrationOrchestrator::new(reg.clone(), 0x1111)
            .with_source_handler(source_handler.clone());

        let _ = orch.start_migration(origin, 0x1111, 0x2222).unwrap();

        // Buffer two events through the source handler — the
        // dispatcher will drain these on cutover.
        for seq in 1..=2u64 {
            let event = CausalEvent {
                link: CausalLink {
                    origin_hash: origin,
                    horizon_encoded: 0,
                    sequence: seq,
                    parent_hash: 0,
                },
                payload: Bytes::from_static(b"buffered"),
                received_at: 0,
            };
            reg.deliver(origin, &event).unwrap();
        }

        let drained = source_handler
            .on_cutover(origin, true)
            .expect("post-fix on_cutover must find the local-source migration record");
        assert_eq!(
            drained.len(),
            2,
            "cutover must drain the buffered events for forwarding to target — \
             pre-fix this returned `DaemonNotFound` for local-source migrations \
             and the buffered events were silently lost",
        );
    }

    #[test]
    fn test_start_migration_remote_source() {
        let (reg, origin) = setup_registry();
        let orch = MigrationOrchestrator::new(reg, 0x3333);

        let msgs = orch.start_migration(origin, 0x1111, 0x2222).unwrap();
        assert_eq!(
            msgs.len(),
            1,
            "remote-source path emits exactly one TakeSnapshot"
        );
        match &msgs[0] {
            MigrationMessage::TakeSnapshot {
                daemon_origin,
                target_node,
            } => {
                assert_eq!(*daemon_origin, origin);
                assert_eq!(*target_node, 0x2222);
            }
            other => panic!("expected TakeSnapshot, got {:?}", other),
        }

        assert_eq!(orch.status(origin), Some(MigrationPhase::Snapshot));
    }

    #[test]
    fn test_duplicate_migration_rejected() {
        let (reg, origin) = setup_registry();
        let orch = MigrationOrchestrator::new(reg, 0x1111);

        orch.start_migration(origin, 0x1111, 0x2222).unwrap();
        let err = orch.start_migration(origin, 0x1111, 0x3333).unwrap_err();
        assert_eq!(err, MigrationError::AlreadyMigrating(origin));
    }

    /// Regression: `start_migration_auto` returns
    /// `MigrationError::NoTargetAvailable` (not
    /// `TargetUnavailable(0)`) when the scheduler finds no
    /// candidate satisfying the daemon's capability filter.
    /// Pre-fix the auto path constructed
    /// `TargetUnavailable(0)`, surfacing "target node 0x0
    /// unavailable" to operators — confusing because no
    /// specific node id was ever attempted; the auto-placement
    /// found nobody to attempt against.
    #[test]
    fn start_migration_auto_returns_no_target_available_when_scheduler_finds_nothing() {
        use crate::adapter::net::behavior::capability::CapabilitySet;
        use crate::adapter::net::behavior::fold::{CapabilityFold, Fold};

        let (reg, origin) = setup_registry();
        let orch = MigrationOrchestrator::new(reg, 0x1111);

        // Empty fold — no candidate nodes anywhere.
        let fold: Arc<Fold<CapabilityFold>> =
            Arc::new(Fold::with_sweep_interval(std::time::Duration::ZERO));
        let scheduler = super::super::Scheduler::new(fold, 0x1111, CapabilitySet::default());

        // A filter that nothing in the empty index can satisfy.
        let filter = CapabilityFilter::default();

        let err = orch
            .start_migration_auto(origin, 0x1111, &scheduler, &filter)
            .unwrap_err();
        assert_eq!(
            err,
            MigrationError::NoTargetAvailable,
            "auto-placement with no candidates must surface as \
             NoTargetAvailable, not TargetUnavailable(0). The 0 \
             was a fake node id that pre-fix appeared in operator \
             error logs as `target node 0x0 unavailable`."
        );
    }

    #[test]
    fn test_abort_migration() {
        let (reg, origin) = setup_registry();
        let orch = MigrationOrchestrator::new(reg, 0x1111);

        orch.start_migration(origin, 0x1111, 0x2222).unwrap();
        assert!(orch.is_migrating(origin));

        let msg = orch.abort_migration(origin, "test abort".into()).unwrap();
        match msg {
            MigrationMessage::MigrationFailed { reason, .. } => {
                // `abort_migration` wraps its string in `StateFailed`.
                match reason {
                    MigrationFailureReason::StateFailed(msg) => {
                        assert_eq!(msg, "test abort")
                    }
                    other => panic!("expected StateFailed, got {other:?}"),
                }
            }
            _ => panic!("expected MigrationFailed"),
        }

        assert!(!orch.is_migrating(origin));
    }

    /// Regression: pre-fix `abort_migration_with_reason` only
    /// removed the orchestrator's record. The matching
    /// `MigrationSourceHandler` entry stayed put, so
    /// `is_migrating()` on the source remained `true`,
    /// `buffer_event` kept appending to a never-drained vector,
    /// and a retry trip-tested `AlreadyMigrating` against a
    /// migration the orchestrator believed was aborted. The fix
    /// calls `source.abort` from the orchestrator's abort path.
    #[test]
    fn abort_migration_propagates_to_source_handler() {
        use crate::adapter::net::compute::migration_source::MigrationSourceHandler;
        let (reg, origin) = setup_registry();
        let source = Arc::new(MigrationSourceHandler::new(reg.clone()));
        let orch = MigrationOrchestrator::new(reg, 0x1111).with_source_handler(source.clone());

        // Stand up the migration end-to-end via the orchestrator's
        // `start_migration`, which records on BOTH sides (the
        // orchestrator's record AND the source handler's mirror).
        // Pre-fix the orchestrator's `abort_migration_with_reason`
        // only cleared its own record, leaving the source mirror
        // intact.
        orch.start_migration(origin, 0x1111, 0x2222).unwrap();
        assert!(
            orch.is_migrating(origin),
            "orchestrator records the migration"
        );
        assert!(
            source.is_migrating(origin),
            "source handler also records the migration via the orchestrator",
        );

        // Abort. Both sides must clear.
        orch.abort_migration(origin, "test abort".into()).unwrap();
        assert!(
            !orch.is_migrating(origin),
            "orchestrator must clear its record"
        );
        assert!(
            !source.is_migrating(origin),
            "source handler must also clear its mirror entry on abort",
        );

        // The decisive sealed property: a fresh
        // `start_migration` for the same daemon now succeeds.
        // Pre-fix this would `AlreadyMigrating` because the source
        // handler still tracked the daemon.
        orch.start_migration(origin, 0x1111, 0x3333).unwrap();
    }

    /// After deleting `MigrationOrchestrator::buffer_event` (the
    /// dead surface that no production caller ever used),
    /// `on_restore_complete` ships a `MigrationMessage` that
    /// always carries no buffered events. The source-side
    /// `MigrationSourceHandler::on_cutover` is the only path
    /// that drains real buffered events; the orchestrator
    /// surface is dead and removed.
    #[test]
    fn on_restore_complete_ships_no_buffered_events() {
        let (reg, origin) = setup_registry();
        let orch = MigrationOrchestrator::new(reg, 0x3333);

        orch.start_migration(origin, 0x1111, 0x2222).unwrap();
        // Drive Snapshot → Transfer → Restore by force-phase so
        // we don't need a real source-side handshake.
        {
            let entry = orch.migrations.get(&origin).unwrap();
            let mut record = entry.lock();
            record.state.force_phase(MigrationPhase::Restore);
        }

        let result = orch.on_restore_complete(origin, 0).unwrap();
        assert!(
            result.is_none(),
            "on_restore_complete must never emit BufferedEvents — \
             that buffer is exclusively a source-handler surface"
        );
    }

    #[test]
    fn test_wire_roundtrip_take_snapshot() {
        let msg = MigrationMessage::TakeSnapshot {
            daemon_origin: 0xAAAA,
            target_node: 0x2222,
        };
        let encoded = wire::encode(&msg).unwrap();
        let decoded = wire::decode(&encoded).unwrap();
        match decoded {
            MigrationMessage::TakeSnapshot {
                daemon_origin,
                target_node,
            } => {
                assert_eq!(daemon_origin, 0xAAAA);
                assert_eq!(target_node, 0x2222);
            }
            _ => panic!("expected TakeSnapshot"),
        }
    }

    #[test]
    fn test_wire_roundtrip_snapshot_ready() {
        let msg = MigrationMessage::SnapshotReady {
            daemon_origin: 0xBBBB,
            snapshot_bytes: vec![1, 2, 3, 4, 5],
            seq_through: 42,
            chunk_index: 0,
            total_chunks: 1,
            proof: None,
        };
        let encoded = wire::encode(&msg).unwrap();
        let decoded = wire::decode(&encoded).unwrap();
        match decoded {
            MigrationMessage::SnapshotReady {
                daemon_origin,
                snapshot_bytes,
                seq_through,
                chunk_index,
                total_chunks,
                ..
            } => {
                assert_eq!(daemon_origin, 0xBBBB);
                assert_eq!(snapshot_bytes, vec![1, 2, 3, 4, 5]);
                assert_eq!(seq_through, 42);
                assert_eq!(chunk_index, 0);
                assert_eq!(total_chunks, 1);
            }
            _ => panic!("expected SnapshotReady"),
        }
    }

    #[test]
    fn test_chunk_snapshot_small() {
        let chunks = chunk_snapshot(0xAAAA, vec![1, 2, 3], 10).unwrap();
        assert_eq!(chunks.len(), 1);
        match &chunks[0] {
            MigrationMessage::SnapshotReady {
                chunk_index,
                total_chunks,
                snapshot_bytes,
                ..
            } => {
                assert_eq!(*chunk_index, 0);
                assert_eq!(*total_chunks, 1);
                assert_eq!(snapshot_bytes, &[1, 2, 3]);
            }
            _ => panic!("expected SnapshotReady"),
        }
    }

    fn subscription_change(channel: &str) -> SubscriptionChange {
        SubscriptionChange {
            binding: super::super::SubscriptionBinding {
                publisher: 9,
                channel: crate::adapter::net::channel::ChannelName::new(channel).unwrap(),
                token_bytes: Some(vec![1; 200]),
            },
            held: true,
        }
    }

    /// Events and subscription changes keep their positions, whatever message
    /// each ends up in.
    #[test]
    fn handover_messages_keep_every_position() {
        let event = |len: usize| {
            MoveEntry::Event(CausalEvent {
                link: CausalLink::genesis(1, 0),
                payload: bytes::Bytes::from(vec![0; len]),
                received_at: 0,
            })
        };
        let change = || MoveEntry::Subscription(subscription_change("a"));
        let max = wire::MAX_BUFFERED_EVENT_PAYLOAD;
        let entries = vec![
            change(),
            event(10),
            event(10),
            change(),
            change(),
            event(max),
            event(max),
            event(10),
        ];
        let count = entries.len() as u64;
        let mut covered = Vec::new();
        for message in wire::handover_messages(7, 41, entries) {
            let encoded = wire::encode(&message).unwrap();
            assert!(encoded.len() <= wire::MAX_MIGRATION_MESSAGE_BYTES);
            match wire::decode(&encoded).unwrap() {
                MigrationMessage::BufferedEvents { first, events, .. } => {
                    let first = first.unwrap();
                    covered.extend(first..first + events.len() as u64);
                }
                MigrationMessage::SubscriptionChanged {
                    position, change, ..
                } => {
                    assert_eq!(change, subscription_change("a"));
                    covered.push(position);
                }
                other => panic!("{other:?}"),
            }
        }
        assert_eq!(covered, (41..41 + count).collect::<Vec<_>>());
        assert!(wire::handover_messages(7, 41, vec![]).is_empty());
    }

    /// Every message names its daemon in the same place, which is how the node
    /// keeps each daemon's messages in order without decoding them.
    #[test]
    fn every_message_names_its_daemon_after_its_type() {
        let daemon_origin = 0x1122_3344_5566_7788;
        let messages = [
            MigrationMessage::TakeSnapshot {
                daemon_origin,
                target_node: 1,
            },
            MigrationMessage::SnapshotReady {
                daemon_origin,
                snapshot_bytes: vec![1],
                seq_through: 1,
                chunk_index: 0,
                total_chunks: 1,
                proof: None,
            },
            MigrationMessage::RestoreComplete {
                daemon_origin,
                restored_seq: 1,
            },
            MigrationMessage::ReplayComplete {
                daemon_origin,
                replayed_seq: 1,
                target_head: CausalLink::genesis(1, 0),
                replays: true,
                joins: true,
                event_parts: true,
                reports: true,
            },
            MigrationMessage::CutoverNotify {
                daemon_origin,
                target_node: 1,
                replays: true,
                joins: true,
                event_parts: true,
                reports: true,
            },
            MigrationMessage::CleanupComplete {
                daemon_origin,
                final_through: Some(1),
                held: None,
            },
            MigrationMessage::MigrationFailed {
                daemon_origin,
                reason: MigrationFailureReason::NotReady,
            },
            MigrationMessage::BufferedEvents {
                daemon_origin,
                events: vec![],
                first: None,
                source: None,
            },
            MigrationMessage::ActivateTarget {
                daemon_origin,
                final_through: None,
                held: None,
            },
            MigrationMessage::ActivateAck {
                daemon_origin,
                replayed_seq: 1,
            },
            MigrationMessage::SubscriptionChanged {
                daemon_origin,
                position: 1,
                change: subscription_change("a"),
            },
        ];
        let types: Vec<u8> = messages
            .iter()
            .map(|message| {
                let encoded = wire::encode(message).unwrap();
                assert_eq!(wire::daemon_origin(&encoded), Some(daemon_origin));
                encoded[0]
            })
            .collect();
        let all: Vec<u8> = (wire::MSG_TAKE_SNAPSHOT..=wire::MSG_SUBSCRIPTION_CHANGED).collect();
        assert_eq!(types, all, "every type is covered");
        assert_eq!(wire::daemon_origin(&[0; 8]), None);
    }

    /// So is what belongs to a large snapshot.
    #[test]
    fn a_snapshot_to_fetch_is_encoded_and_starts_over() {
        let daemon_origin = 0x1122_3344_5566_7788;
        let bytes: Vec<u8> = (0..SnapshotRef::SIZE).map(|i| i as u8).collect();
        let snapshot = Box::new(SnapshotRef::from_bytes(&bytes).unwrap());
        let by_ref = MigrationMessage::SnapshotByRef {
            daemon_origin,
            snapshot,
        };
        let log = Box::new(SnapshotRef::from_bytes(&bytes).unwrap());
        let log = MigrationMessage::LogByRef { daemon_origin, log };
        let progress = MigrationMessage::SnapshotProgress {
            daemon_origin,
            done: 9,
        };
        for (message, starts_over) in [(by_ref, true), (log, false), (progress, false)] {
            let encoded = wire::encode(&message).unwrap();
            assert!(encoded.len() <= wire::MAX_MIGRATION_MESSAGE_BYTES);
            assert_eq!(wire::daemon_origin(&encoded), Some(daemon_origin));
            assert_eq!(wire::starts_over(&encoded), starts_over);
            let decoded = wire::decode(&encoded).unwrap();
            assert_eq!(format!("{decoded:?}"), format!("{message:?}"));
            assert!(wire::decode(&encoded[..encoded.len() - 1]).is_err());
        }
    }

    #[test]
    fn the_first_chunk_and_the_last_word_start_over() {
        let chunk = |chunk_index| MigrationMessage::SnapshotReady {
            daemon_origin: u64::MAX,
            snapshot_bytes: vec![1],
            seq_through: u64::MAX,
            chunk_index,
            total_chunks: 1 << 20,
            proof: None,
        };
        let starts_over = |message| wire::starts_over(&wire::encode(&message).unwrap());
        assert!(starts_over(chunk(0)));
        assert!([1, 256, 1 << 16]
            .into_iter()
            .all(|i| !starts_over(chunk(i))));
        assert!(starts_over(MigrationMessage::MigrationFailed {
            daemon_origin: 1,
            reason: MigrationFailureReason::NotReady,
        }));
        assert!(!starts_over(MigrationMessage::CutoverNotify {
            daemon_origin: 1,
            target_node: 0,
            replays: true,
            joins: true,
            event_parts: true,
            reports: true,
        }));
        assert!(!wire::starts_over(&[]));
    }

    /// The largest snapshot that is sent is the largest a target accepts.
    #[test]
    fn a_snapshot_no_target_would_accept_is_not_sent() {
        let chunks = chunk_snapshot(1, vec![7; MAX_SNAPSHOT_SIZE], 42).unwrap();
        let mut target = SnapshotReassembler::new();
        let mut whole = None;
        for chunk in chunks {
            let MigrationMessage::SnapshotReady {
                daemon_origin,
                snapshot_bytes,
                seq_through,
                chunk_index,
                total_chunks,
                ..
            } = chunk
            else {
                panic!("expected SnapshotReady");
            };
            whole = target
                .feed(
                    daemon_origin,
                    snapshot_bytes,
                    seq_through,
                    chunk_index,
                    total_chunks,
                )
                .unwrap();
        }
        assert_eq!(whole.map(|bytes| bytes.len()), Some(MAX_SNAPSHOT_SIZE));

        let refused = chunk_snapshot(1, vec![7; MAX_SNAPSHOT_SIZE + 1], 42);
        assert!(
            matches!(refused, Err(MigrationError::SnapshotTooLarge { .. })),
            "{refused:?}"
        );
    }

    #[test]
    fn test_chunk_snapshot_large() {
        // Create a snapshot larger than MAX_SNAPSHOT_CHUNK_SIZE
        let big = vec![0xABu8; MAX_SNAPSHOT_CHUNK_SIZE * 3 + 100];
        let total_len = big.len();
        let chunks = chunk_snapshot(0xBBBB, big, 42).unwrap();

        assert_eq!(chunks.len(), 4); // 3 full + 1 partial

        // Verify chunk metadata
        for (i, chunk) in chunks.iter().enumerate() {
            match chunk {
                MigrationMessage::SnapshotReady {
                    chunk_index,
                    total_chunks,
                    daemon_origin,
                    seq_through,
                    ..
                } => {
                    assert_eq!(*chunk_index, i as u32);
                    assert_eq!(*total_chunks, 4);
                    assert_eq!(*daemon_origin, 0xBBBB);
                    assert_eq!(*seq_through, 42);
                }
                _ => panic!("expected SnapshotReady"),
            }
        }

        // Verify reassembly
        let mut reassembler = SnapshotReassembler::new();
        for chunk in chunks {
            if let MigrationMessage::SnapshotReady {
                daemon_origin,
                snapshot_bytes,
                seq_through,
                chunk_index,
                total_chunks,
                ..
            } = chunk
            {
                let result = reassembler
                    .feed(
                        daemon_origin,
                        snapshot_bytes,
                        seq_through,
                        chunk_index,
                        total_chunks,
                    )
                    .expect("legitimate chunks must not be rejected");
                if chunk_index < total_chunks - 1 {
                    assert!(result.is_none());
                } else {
                    let full = result.expect("last chunk should complete reassembly");
                    assert_eq!(full.len(), total_len);
                    assert!(full.iter().all(|&b| b == 0xAB));
                }
            }
        }
    }

    #[test]
    fn test_reassembler_cancel() {
        let mut reassembler = SnapshotReassembler::new();
        reassembler.feed(0xAAAA, vec![1, 2], 10, 0, 3).unwrap();
        assert_eq!(reassembler.pending_count(), 1);
        reassembler.cancel(0xAAAA);
        assert_eq!(reassembler.pending_count(), 0);
    }

    // ---- Regression tests: SnapshotReassembler DoS / forgery holes ----

    #[test]
    fn test_regression_reassembler_rejects_chunk_index_out_of_range() {
        // Regression: feed() never checked that `chunk_index < total_chunks`,
        // so an attacker could declare total_chunks=3 and feed indices
        // {0, 5, 7}. The BTreeMap happily stored them, `chunks.len() == 3 ==
        // total_chunks` fired "complete", and the reassembler concatenated
        // three non-contiguous chunks as if they were chunks 0,1,2 —
        // silently forging a snapshot from attacker-chosen partial content.
        //
        // Fix: feed() rejects any chunk with `chunk_index >= total_chunks`
        // before touching state.
        let mut reassembler = SnapshotReassembler::new();

        let r0 = reassembler.feed(0xAAAA, vec![1; 10], 1, 0, 3);
        assert!(r0.is_ok(), "in-range chunk must be accepted: {:?}", r0);

        let forged = reassembler.feed(0xAAAA, vec![2; 10], 1, 5, 3);
        assert!(
            matches!(
                forged,
                Err(ReassemblyError::ChunkIndexOutOfRange {
                    chunk_index: 5,
                    total_chunks: 3,
                })
            ),
            "chunk_index=5 with total_chunks=3 must be rejected, got {:?}",
            forged
        );

        // The reassembly must not have "completed" from the forged chunk —
        // still waiting for real chunks 1 and 2.
        assert_eq!(
            reassembler.pending_count(),
            1,
            "state must stay in-flight after rejected chunk"
        );
    }

    #[test]
    fn test_regression_reassembler_rejects_zero_total_chunks() {
        // Regression: total_chunks == 0 created a ReassemblyState that
        // could never complete (len check 0 == 0 never true after the
        // first insert), leaking memory. Fix: reject at the entry point.
        let mut reassembler = SnapshotReassembler::new();
        let result = reassembler.feed(0xAAAA, vec![1; 10], 1, 0, 0);
        assert!(matches!(result, Err(ReassemblyError::ZeroTotalChunks)));
        assert_eq!(reassembler.pending_count(), 0);
    }

    #[test]
    fn test_regression_reassembler_caps_total_chunks() {
        // Regression: an attacker could declare total_chunks = u32::MAX
        // and flood the BTreeMap with up to ~4B insertions before any
        // completion check would fire. Fix: cap total_chunks at
        // MAX_TOTAL_CHUNKS (well above any legitimate snapshot).
        let mut reassembler = SnapshotReassembler::new();
        let result = reassembler.feed(0xAAAA, vec![1; 10], 1, 0, u32::MAX);
        assert!(matches!(
            result,
            Err(ReassemblyError::TotalChunksTooLarge {
                total_chunks: u32::MAX
            })
        ));
        assert_eq!(reassembler.pending_count(), 0);
    }

    #[test]
    fn test_regression_reassembler_rejects_oversized_chunk() {
        // Defense in depth: even if the transport framing lets a larger
        // payload through, the reassembler refuses a single chunk bigger
        // than MAX_SNAPSHOT_CHUNK_SIZE.
        let mut reassembler = SnapshotReassembler::new();
        let oversized = vec![0u8; MAX_SNAPSHOT_CHUNK_SIZE + 1];
        let result = reassembler.feed(0xAAAA, oversized, 1, 0, 3);
        assert!(
            matches!(result, Err(ReassemblyError::ChunkTooLarge { .. })),
            "got {:?}",
            result
        );
    }

    #[test]
    fn test_regression_reassembler_rejects_total_chunks_mismatch() {
        // Regression: an attacker who opened a reassembly with
        // total_chunks=3 could send a later chunk declaring total_chunks=100
        // and the code would just keep inserting. Fix: the first chunk's
        // total_chunks is locked in; later chunks must agree.
        let mut reassembler = SnapshotReassembler::new();
        reassembler.feed(0xAAAA, vec![1; 10], 1, 0, 3).unwrap();
        let result = reassembler.feed(0xAAAA, vec![2; 10], 1, 1, 100);
        assert!(
            matches!(
                result,
                Err(ReassemblyError::TotalChunksMismatch {
                    got: 100,
                    expected: 3,
                })
            ),
            "got {:?}",
            result
        );
        assert_eq!(reassembler.pending_count(), 1);
    }

    /// Zero-byte chunks are rejected at the boundary. Pre-fix
    /// `MAX_TOTAL_CHUNKS = 700_000` zero-byte chunks could be
    /// admitted per reassembly without the byte-budget cap firing —
    /// nonsensical for legitimate snapshots and a cheap way to
    /// inflate BTreeMap bookkeeping.
    #[test]
    fn reassembler_refuses_zero_byte_chunk() {
        let mut reassembler = SnapshotReassembler::new();
        let result = reassembler.feed(0xAAAA, vec![], 1, 0, 3);
        assert!(
            matches!(result, Err(ReassemblyError::ChunkTooLarge { len: 0 })),
            "got {:?}",
            result
        );
        assert_eq!(reassembler.pending_count(), 0);
    }

    /// The total_chunks==1 fast path must not bypass the
    /// total_chunks-mismatch guard. A peer that opened reassembly
    /// with chunk 0/3 for `(daemon, seq)` could otherwise follow up
    /// with chunk 0/1 for the same key and have the second payload
    /// accepted as a complete snapshot — substituting its content
    /// for the in-flight multi-chunk one. The fast path now consults
    /// `pending` first and surfaces TotalChunksMismatch when the
    /// declared total disagrees with the in-flight state.
    #[test]
    fn fast_path_rejects_single_chunk_after_multi_chunk_state() {
        let mut reassembler = SnapshotReassembler::new();
        // Open with chunk 0/3.
        reassembler.feed(0xAAAA, vec![1; 10], 7, 0, 3).unwrap();
        // Attacker follows up declaring total_chunks=1 for same key.
        let result = reassembler.feed(0xAAAA, vec![2; 10], 7, 0, 1);
        assert!(
            matches!(
                result,
                Err(ReassemblyError::TotalChunksMismatch {
                    got: 1,
                    expected: 3,
                })
            ),
            "fast path must refuse substitution; got {:?}",
            result
        );
        // The original in-flight reassembly must still exist; the
        // attempted substitution must not have evicted it.
        assert_eq!(reassembler.pending_count(), 1);
    }

    #[test]
    fn test_regression_reassembler_evicts_older_seq_per_daemon() {
        // Regression: `pending` was keyed by (daemon_origin, seq_through)
        // and a fresh seq_through did NOT evict older pending reassemblies
        // for the same daemon. A peer could open unbounded in-flight
        // entries by incrementing seq_through forever.
        //
        // Fix: at most one in-flight reassembly per daemon. A newer
        // seq_through evicts older ones; older seq_through values are
        // rejected as stale.
        let mut reassembler = SnapshotReassembler::new();

        reassembler.feed(0xAAAA, vec![1; 10], 10, 0, 3).unwrap();
        reassembler.feed(0xAAAA, vec![1; 10], 11, 0, 3).unwrap();
        reassembler.feed(0xAAAA, vec![1; 10], 12, 0, 3).unwrap();

        assert_eq!(
            reassembler.pending_count(),
            1,
            "only the newest seq_through for a daemon should remain in flight"
        );

        // A stale seq_through is rejected — not silently dropped on the floor.
        let stale = reassembler.feed(0xAAAA, vec![1; 10], 5, 0, 3);
        assert!(
            matches!(
                stale,
                Err(ReassemblyError::StaleSeqThrough { got: 5, latest: 12 })
            ),
            "stale seq_through must be rejected, got {:?}",
            stale
        );
        assert_eq!(reassembler.pending_count(), 1);
    }

    /// Regression: a peer-driven reassembly that declares a large
    /// `total_chunks` and ships chunks just up to the per-entry
    /// byte cap is refused, rather than silently parking memory
    /// indefinitely. Pre-fix `MAX_TOTAL_CHUNKS × MAX_SNAPSHOT_CHUNK_SIZE`
    /// could buffer ~4.3 GiB per `(origin, seq)` key forever
    /// because the eviction at `seq_through > latest` doesn't fire
    /// when an attacker re-uses the same `seq_through`.
    #[test]
    fn reassembler_refuses_chunk_that_overflows_pending_byte_cap() {
        let mut reassembler = SnapshotReassembler::new();

        // Pre-fill to just under the cap. Each chunk is the max
        // legal chunk size; we send unique indices so no chunk is
        // displaced.
        let chunk_full = vec![0xCCu8; MAX_SNAPSHOT_CHUNK_SIZE];
        let chunks_to_fill = MAX_PENDING_REASSEMBLY_BYTES / MAX_SNAPSHOT_CHUNK_SIZE;
        // Choose a `total_chunks` that fits the prefill + at least
        // two more — so the entry is still incomplete after prefill
        // and the next chunk lands in the same key.
        let total_chunks = (chunks_to_fill as u32) + 2;
        for i in 0..(chunks_to_fill as u32) {
            reassembler
                .feed(0xAAAA, chunk_full.clone(), 1, i, total_chunks)
                .unwrap();
        }

        // The next chunk would push buffered past the cap. It must
        // be refused with `TooManyPendingBytes`, not silently
        // accepted.
        let next_idx = chunks_to_fill as u32;
        let result = reassembler.feed(0xAAAA, chunk_full.clone(), 1, next_idx, total_chunks);
        assert!(
            matches!(result, Err(ReassemblyError::TooManyPendingBytes { .. })),
            "chunk that would overflow the per-entry cap must be refused, got {:?}",
            result,
        );

        // Re-sending an index that is ALREADY buffered must succeed
        // (the displaced chunk's bytes are subtracted before the cap
        // re-check). Pin this so the cap doesn't break legitimate
        // duplicate-chunk delivery.
        let resend = reassembler.feed(0xAAAA, chunk_full.clone(), 1, 0, total_chunks);
        assert!(
            resend.is_ok(),
            "re-sending an already-buffered chunk index must succeed, got {:?}",
            resend
        );
    }

    /// Regression: an entry parked at the per-entry byte cap could
    /// stay in `pending` forever because the `seq_through > latest`
    /// eviction never fires while a hostile peer re-uses the same
    /// `seq_through`. The age sweep is the second line of defense:
    /// any entry whose last-progress is older than `max_age` is
    /// dropped on the next `sweep_stale` call.
    #[test]
    fn reassembler_sweep_stale_drops_quiet_entries() {
        let mut reassembler = SnapshotReassembler::new();
        reassembler.feed(0xAAAA, vec![1; 10], 1, 0, 3).unwrap();
        assert_eq!(reassembler.pending_count(), 1);

        // Wait until the entry's last_progress_at is older than the
        // sweep age, then sweep.
        std::thread::sleep(Duration::from_millis(20));
        let evicted = reassembler.sweep_stale(Duration::from_millis(10));
        assert_eq!(evicted, 1, "stale entry must be evicted");
        assert_eq!(reassembler.pending_count(), 0);
    }

    /// Pin the slow-but-progressing legitimate peer case: every
    /// chunk that lands resets `last_progress_at`, so the sweep
    /// only kills entries that have actually gone quiet — not ones
    /// that are simply slow to receive every chunk.
    #[test]
    fn reassembler_sweep_keeps_progressing_entries() {
        let mut reassembler = SnapshotReassembler::new();
        reassembler.feed(0xAAAA, vec![1; 10], 1, 0, 3).unwrap();
        std::thread::sleep(Duration::from_millis(20));

        // A second chunk lands — last_progress_at refreshes.
        reassembler.feed(0xAAAA, vec![1; 10], 1, 1, 3).unwrap();

        // Sweep with an age that would have killed the entry from
        // its original creation, but is generous relative to the
        // fresh chunk's timestamp.
        let evicted = reassembler.sweep_stale(Duration::from_millis(15));
        assert_eq!(
            evicted, 0,
            "entry that received a chunk within max_age must survive"
        );
        assert_eq!(reassembler.pending_count(), 1);
    }

    /// Pin the cross-daemon healing path: even if a particular
    /// daemon's hostile entry never sees another chunk, the
    /// opportunistic sweep at the head of every `feed` call drops
    /// it on the next traffic from ANY daemon.
    #[test]
    fn reassembler_opportunistic_sweep_in_feed_drops_quiet_entries() {
        // Use a tiny opportunistic-sweep age so the in-`feed`
        // sweep fires within test timescales.
        let mut reassembler = SnapshotReassembler::with_max_pending_age(Duration::from_millis(10));

        // Hostile daemon parks an entry under (origin=0xBAD, seq=1).
        reassembler.feed(0xBAD, vec![0xFF; 10], 1, 0, 3).unwrap();
        assert_eq!(reassembler.pending_count(), 1);

        // Time passes; hostile peer never sends anything else.
        std::thread::sleep(Duration::from_millis(25));

        // A completely unrelated daemon's chunk arrives. The
        // opportunistic sweep at the head of `feed` must drop the
        // hostile entry as a side effect — not just the
        // explicit-`sweep_stale` driver.
        reassembler.feed(0xC0DE, vec![1; 10], 5, 0, 3).unwrap();

        // Only the new daemon's entry remains; the hostile
        // 0xBAD entry was swept.
        assert_eq!(reassembler.pending_count(), 1);
    }

    /// Sweeping a stale buffer must not amnesia the daemon's
    /// `latest_seq`: a peer that comes back later trying to
    /// re-open the same `seq_through` is still rejected as stale,
    /// so the sweep can't be turned into a snapshot-replacement
    /// amplifier.
    #[test]
    fn reassembler_sweep_stale_preserves_latest_seq() {
        let mut reassembler = SnapshotReassembler::new();
        reassembler.feed(0xAAAA, vec![1; 10], 100, 0, 3).unwrap();

        std::thread::sleep(Duration::from_millis(20));
        let evicted = reassembler.sweep_stale(Duration::from_millis(10));
        assert_eq!(evicted, 1);

        // Old seq_through must still be rejected as stale even
        // though the in-flight buffer was dropped.
        let stale = reassembler.feed(0xAAAA, vec![1; 10], 50, 0, 3);
        assert!(
            matches!(
                stale,
                Err(ReassemblyError::StaleSeqThrough {
                    got: 50,
                    latest: 100,
                })
            ),
            "post-sweep replay of an older seq_through must still be rejected, got {:?}",
            stale,
        );
    }

    /// Pin the at-cap + quiet attack: a peer fills an entry to
    /// just under `MAX_PENDING_REASSEMBLY_BYTES` and goes silent.
    /// Pre-fix the per-entry byte cap blocked further amplification
    /// but the parked bytes stayed forever; the sweep closes that
    /// hole.
    #[test]
    fn reassembler_sweep_releases_buffer_parked_at_byte_cap() {
        let mut reassembler = SnapshotReassembler::new();
        let chunk_full = vec![0xCCu8; MAX_SNAPSHOT_CHUNK_SIZE];
        let chunks_to_fill = MAX_PENDING_REASSEMBLY_BYTES / MAX_SNAPSHOT_CHUNK_SIZE;
        let total_chunks = (chunks_to_fill as u32) + 2;
        for i in 0..(chunks_to_fill as u32) {
            reassembler
                .feed(0xAAAA, chunk_full.clone(), 1, i, total_chunks)
                .unwrap();
        }
        assert_eq!(reassembler.pending_count(), 1);

        // Peer goes silent. Pre-fix the entry would stay parked
        // at ~MAX_PENDING_REASSEMBLY_BYTES indefinitely.
        std::thread::sleep(Duration::from_millis(20));
        let evicted = reassembler.sweep_stale(Duration::from_millis(10));
        assert_eq!(evicted, 1, "parked-at-cap entry must be released by sweep");
        assert_eq!(reassembler.pending_count(), 0);
    }

    #[test]
    fn test_regression_reassembler_distinct_daemons_coexist() {
        // Eviction is per-daemon, not global — parallel migrations of
        // different daemons must be able to share the reassembler.
        let mut reassembler = SnapshotReassembler::new();
        reassembler.feed(0x1111, vec![1; 10], 1, 0, 3).unwrap();
        reassembler.feed(0x2222, vec![2; 10], 7, 0, 3).unwrap();
        reassembler.feed(0x3333, vec![3; 10], 9, 0, 3).unwrap();
        assert_eq!(reassembler.pending_count(), 3);
    }

    #[test]
    fn test_regression_wire_decode_rejects_zero_total_chunks() {
        // Regression: the wire decoder accepted any u32 for total_chunks
        // and chunk_index, including nonsense like total_chunks=0. A
        // defensive validation at the wire boundary stops malformed
        // messages from ever reaching the reassembler.
        use bytes::BufMut;
        let mut buf = Vec::new();
        buf.put_u8(wire::MSG_SNAPSHOT_READY);
        buf.put_u64_le(0xAAAA); // daemon_origin
        buf.put_u64_le(1); // seq_through
        buf.put_u32_le(0); // chunk_index
        buf.put_u32_le(0); // total_chunks — invalid
        buf.put_u32_le(0); // len
        let err = wire::decode(&buf).expect_err("total_chunks=0 must be rejected");
        let err_msg = format!("{}", err);
        assert!(
            err_msg.contains("total_chunks"),
            "error must mention total_chunks, got {:?}",
            err_msg
        );
    }

    #[test]
    fn test_regression_wire_decode_rejects_chunk_index_out_of_range() {
        use bytes::BufMut;
        let mut buf = Vec::new();
        buf.put_u8(wire::MSG_SNAPSHOT_READY);
        buf.put_u64_le(0xAAAA);
        buf.put_u64_le(1);
        buf.put_u32_le(5); // chunk_index
        buf.put_u32_le(3); // total_chunks — index out of range
        buf.put_u32_le(0);
        let err = wire::decode(&buf).expect_err("chunk_index >= total_chunks must be rejected");
        let err_msg = format!("{}", err);
        assert!(
            err_msg.contains("chunk_index"),
            "error must mention chunk_index, got {:?}",
            err_msg
        );
    }

    #[test]
    fn test_regression_wire_decode_rejects_total_chunks_overflow() {
        use bytes::BufMut;
        let mut buf = Vec::new();
        buf.put_u8(wire::MSG_SNAPSHOT_READY);
        buf.put_u64_le(0xAAAA);
        buf.put_u64_le(1);
        buf.put_u32_le(0);
        buf.put_u32_le(u32::MAX); // total_chunks — exceeds MAX_TOTAL_CHUNKS
        buf.put_u32_le(0);
        let err = wire::decode(&buf).expect_err("total_chunks > MAX_TOTAL_CHUNKS must be rejected");
        let err_msg = format!("{}", err);
        assert!(
            err_msg.contains("MAX_TOTAL_CHUNKS"),
            "error must mention MAX_TOTAL_CHUNKS, got {:?}",
            err_msg
        );
    }

    #[test]
    fn test_regression_reassembler_end_to_end_forged_chunk_cannot_complete() {
        // Integration: simulate an attacker who learns total_chunks=4 from a
        // legitimate first chunk and then tries to race ahead with forged
        // content at indices beyond the range. Even if indices {0,5,7} each
        // carry attacker-chosen bytes, the reassembler must never "complete"
        // a snapshot without receiving every real index in 0..total_chunks.
        let mut reassembler = SnapshotReassembler::new();

        // Real chunk 0 — opens the reassembly at total_chunks=4.
        let r0 = reassembler.feed(0xDEAD, vec![0xA0; 10], 1, 0, 4).unwrap();
        assert!(r0.is_none());

        // Forged out-of-range chunks — all rejected, none completes.
        for bad_idx in [4, 5, 7, 999] {
            let r = reassembler.feed(0xDEAD, vec![0xFF; 10], 1, bad_idx, 4);
            assert!(
                matches!(r, Err(ReassemblyError::ChunkIndexOutOfRange { .. })),
                "index {} must be rejected, got {:?}",
                bad_idx,
                r
            );
        }

        // A snapshot-like "complete" signal can only come from filling
        // real indices 1, 2, 3.
        assert!(reassembler
            .feed(0xDEAD, vec![0xA1; 10], 1, 1, 4)
            .unwrap()
            .is_none());
        assert!(reassembler
            .feed(0xDEAD, vec![0xA2; 10], 1, 2, 4)
            .unwrap()
            .is_none());
        let full = reassembler
            .feed(0xDEAD, vec![0xA3; 10], 1, 3, 4)
            .unwrap()
            .expect("all four real chunks received — reassembly must complete");
        // Concatenation order is by chunk_index ascending, so the payload
        // is exactly the legitimate chunks 0,1,2,3 — not a forgery.
        assert_eq!(full.len(), 40);
        assert!(full[..10].iter().all(|&b| b == 0xA0));
        assert!(full[10..20].iter().all(|&b| b == 0xA1));
        assert!(full[20..30].iter().all(|&b| b == 0xA2));
        assert!(full[30..].iter().all(|&b| b == 0xA3));
    }

    #[test]
    fn test_wire_roundtrip_chunked_snapshot() {
        let msg = MigrationMessage::SnapshotReady {
            daemon_origin: 0xCCCC,
            snapshot_bytes: vec![42; 100],
            seq_through: 99,
            chunk_index: 2,
            total_chunks: 5,
            proof: None,
        };
        let encoded = wire::encode(&msg).unwrap();
        let decoded = wire::decode(&encoded).unwrap();
        match decoded {
            MigrationMessage::SnapshotReady {
                chunk_index,
                total_chunks,
                ..
            } => {
                assert_eq!(chunk_index, 2);
                assert_eq!(total_chunks, 5);
            }
            _ => panic!("expected SnapshotReady"),
        }
    }

    #[test]
    fn test_wire_roundtrip_failed() {
        // Round-trip every variant of MigrationFailureReason to
        // pin the wire-layout contract. A future bump that drops
        // or adds a variant without updating the match will trip
        // the exhaustive match below.
        for reason in [
            MigrationFailureReason::NotReady,
            MigrationFailureReason::FactoryNotFound,
            MigrationFailureReason::ComputeNotSupported,
            MigrationFailureReason::StateFailed("something broke".into()),
            MigrationFailureReason::AlreadyMigrating,
            MigrationFailureReason::IdentityTransportFailed("seal failed".into()),
            MigrationFailureReason::NotReadyTimeout { attempts: 5 },
        ] {
            let msg = MigrationMessage::MigrationFailed {
                daemon_origin: 0xCCCC,
                reason: reason.clone(),
            };
            let encoded = wire::encode(&msg).unwrap();
            let decoded = wire::decode(&encoded).unwrap();
            match decoded {
                MigrationMessage::MigrationFailed {
                    daemon_origin,
                    reason: r,
                } => {
                    assert_eq!(daemon_origin, 0xCCCC);
                    assert_eq!(r, reason);
                }
                _ => panic!("expected MigrationFailed"),
            }
        }
    }

    #[test]
    fn test_wire_roundtrip_buffered_events() {
        let events = vec![
            CausalEvent {
                link: CausalLink::genesis(0xAAAA, 0),
                payload: Bytes::from_static(b"event1"),
                received_at: 100,
            },
            CausalEvent {
                link: CausalLink {
                    origin_hash: 0xAAAA,
                    horizon_encoded: 1,
                    sequence: 1,
                    parent_hash: 12345,
                },
                payload: Bytes::from_static(b"event2"),
                received_at: 200,
            },
        ];
        let msg = MigrationMessage::BufferedEvents {
            daemon_origin: 0xAAAA,
            events,
            first: Some(41),
            source: None,
        };
        let encoded = wire::encode(&msg).unwrap();
        // A source that predates `first` sends the rest of it.
        let old = wire::decode(&encoded[..encoded.len() - 8]).unwrap();
        assert!(matches!(
            old,
            MigrationMessage::BufferedEvents { events, first: None, .. } if events.len() == 2
        ));
        let decoded = wire::decode(&encoded).unwrap();
        match decoded {
            MigrationMessage::BufferedEvents {
                daemon_origin,
                events,
                first,
                source,
            } => {
                assert_eq!((first, source), (Some(41), None));
                assert_eq!(daemon_origin, 0xAAAA);
                assert_eq!(events.len(), 2);
                assert_eq!(events[0].payload, Bytes::from_static(b"event1"));
                assert_eq!(events[0].received_at, 100);
                assert_eq!(events[1].link.sequence, 1);
                assert_eq!(events[1].link.parent_hash, 12345);
                assert_eq!(events[1].payload, Bytes::from_static(b"event2"));
                assert_eq!(events[1].received_at, 200);
            }
            _ => panic!("expected BufferedEvents"),
        }
    }

    /// The source is named after `first`, and is left out by those who do not
    /// know it.
    #[test]
    fn the_source_is_named_at_the_end() {
        let named = MigrationMessage::BufferedEvents {
            daemon_origin: 1,
            events: vec![],
            first: None,
            source: Some(7),
        };
        let encoded = wire::encode(&named).unwrap();
        let source = |bytes: &[u8]| match wire::decode(bytes).unwrap() {
            MigrationMessage::BufferedEvents { source, events, .. } if events.is_empty() => source,
            other => panic!("{other:?}"),
        };
        assert_eq!(source(&encoded), Some(7));
        for left_out in [8, 16] {
            assert_eq!(source(&encoded[..encoded.len() - left_out]), None);
        }
    }

    /// The flags are trailing bytes: an older node ignores them, and what it
    /// sends decodes without them.
    #[test]
    fn whether_a_target_replays_is_a_trailing_byte() {
        let replays = |bytes: &[u8]| match wire::decode(bytes).unwrap() {
            MigrationMessage::ReplayComplete { replays, .. }
            | MigrationMessage::CutoverNotify { replays, .. } => replays,
            other => panic!("{other:?}"),
        };
        for flag in [false, true] {
            let messages = [
                MigrationMessage::ReplayComplete {
                    daemon_origin: 1,
                    replayed_seq: 2,
                    target_head: CausalLink::genesis(1, 0),
                    replays: flag,
                    joins: false,
                    event_parts: false,
                    reports: false,
                },
                MigrationMessage::CutoverNotify {
                    daemon_origin: 1,
                    target_node: 2,
                    replays: flag,
                    joins: false,
                    event_parts: false,
                    reports: false,
                },
            ];
            for (message, old_len) in messages.iter().zip([49, 17]) {
                let encoded = wire::encode(message).unwrap();
                assert_eq!(encoded.len(), old_len + usize::from(flag));
                assert_eq!(replays(&encoded), flag);
                assert!(!replays(&encoded[..old_len]));
            }
        }
    }

    /// A large event goes in parts, each of which says where it belongs.
    #[test]
    fn a_part_of_an_event_is_checked_when_it_is_decoded() {
        let event = CausalEvent {
            link: CausalLink::genesis(1, 0),
            payload: (0..15_000).map(|i| i as u8).collect(),
            received_at: 5,
        };
        let messages = wire::handover_messages(1, 8, vec![MoveEntry::Event(event.clone())]);
        assert_eq!(messages.len(), 3);
        let mut payload = Vec::new();
        for (i, message) in messages.iter().enumerate() {
            let encoded = wire::encode(message).unwrap();
            assert!(encoded.len() <= wire::MAX_MIGRATION_MESSAGE_BYTES);
            assert!(wire::hands_over(&encoded) && !wire::starts_over(&encoded));
            assert_eq!(wire::daemon_origin(&encoded), Some(1));
            let MigrationMessage::EventPart { part, .. } = wire::decode(&encoded).unwrap() else {
                panic!("another message");
            };
            assert_eq!((part.position, part.index as usize), (8, i));
            assert_eq!((part.link, part.received_at), (event.link, 5));
            payload.extend_from_slice(&part.bytes);
            for cut in [1, 20, encoded.len() - 1] {
                assert!(wire::decode(&encoded[..cut]).is_err());
            }
            // The payload's length, then the part's index.
            let with = |at: usize, value: u32| {
                let mut changed = encoded.clone();
                changed[at..at + 4].copy_from_slice(&value.to_le_bytes());
                wire::decode(&changed)
            };
            for len in [0, 7000, MAX_LOGGED_EVENT_PAYLOAD as u32 + 1, u32::MAX] {
                assert!(with(17, len).is_err(), "{len}");
            }
            assert!(with(21, 3).is_err() && with(21, u32::MAX).is_err());
        }
        assert_eq!(payload, event.payload);
    }

    /// The frozen copy comes after the last sequence, where an older node does
    /// not look, and a message from one decodes without it.
    #[test]
    fn a_frozen_copy_is_named_at_the_end() {
        let held = |bytes: &[u8]| match wire::decode(bytes).unwrap() {
            MigrationMessage::CleanupComplete {
                final_through,
                held,
                ..
            }
            | MigrationMessage::ActivateTarget {
                final_through,
                held,
                ..
            } => (final_through, held),
            other => panic!("{other:?}"),
        };
        for settle in [false, true] {
            let copy = Some(HeldCopy {
                handover: 0x0102_0304_0506_0708,
                settle,
            });
            let messages = [
                MigrationMessage::CleanupComplete {
                    daemon_origin: 1,
                    final_through: Some(9),
                    held: copy,
                },
                MigrationMessage::ActivateTarget {
                    daemon_origin: 1,
                    final_through: Some(9),
                    held: copy,
                },
            ];
            for message in messages {
                let encoded = wire::encode(&message).unwrap();
                assert_eq!(encoded.len(), 1 + 8 + 8 + 9);
                assert_eq!(held(&encoded), (Some(9), copy));
                assert_eq!(held(&encoded[..17]), (Some(9), None));
                assert_eq!(held(&encoded[..25]), (Some(9), None), "cut short");
            }
        }
    }

    /// A version that knows only `replays` reads any value but 0 as that, and
    /// sends 1.
    #[test]
    fn whether_a_target_joins_is_a_bit_beside_whether_it_replays() {
        let mut message = MigrationMessage::CutoverNotify {
            daemon_origin: 1,
            target_node: 2,
            replays: true,
            joins: true,
            event_parts: true,
            reports: true,
        };
        let mut encoded = wire::encode(&message).unwrap();
        let flags = encoded.pop().unwrap();
        assert!(flags != 0 && flags != 1);
        encoded.push(1);
        if let MigrationMessage::CutoverNotify {
            joins,
            event_parts,
            reports,
            ..
        } = &mut message
        {
            (*joins, *event_parts, *reports) = (false, false, false);
        }
        assert_eq!(
            format!("{:?}", wire::decode(&encoded).unwrap()),
            format!("{message:?}")
        );
    }

    #[test]
    fn test_wire_encode_rejects_oversized_failure_reason() {
        // Regression: `reason.len() as u16` previously truncated silently when
        // the reason exceeded u16::MAX, producing a stream the decoder
        // misparses. Encoding must now return an error.
        let oversized = "x".repeat(u16::MAX as usize + 1);
        let msg = MigrationMessage::MigrationFailed {
            daemon_origin: 0xDEAD,
            reason: MigrationFailureReason::StateFailed(oversized),
        };
        let result = wire::encode(&msg);
        assert!(
            matches!(result, Err(MigrationError::StateFailed(_))),
            "encode of oversized reason must error, got {:?}",
            result
        );
    }

    #[test]
    fn test_wire_rejects_unknown_failure_code() {
        // Manually-crafted `MSG_FAILED` with code 0xFFFF (unknown
        // variant). Decoder must refuse rather than mis-parse.
        let mut buf = Vec::new();
        buf.put_u8(wire::MSG_FAILED);
        buf.put_u64_le(0xBEEF);
        buf.put_u16_le(0xFFFF); // unknown code
        let err = wire::decode(&buf).expect_err("unknown code must reject");
        match err {
            MigrationError::StateFailed(msg) => {
                assert!(msg.contains("unknown MigrationFailureReason code"));
            }
            other => panic!("expected StateFailed, got {other:?}"),
        }
    }

    #[test]
    fn a_migration_is_not_aborted_after_the_handover() {
        let (reg, origin) = setup_registry();
        let orch = MigrationOrchestrator::new(reg, 0x3333);
        let start = || orch.start_migration(origin, 0x1111, 0x2222).unwrap();
        let abort = || orch.abort_before_handover(origin, "cancelled".into());

        start();
        assert!(matches!(
            abort(),
            Ok(Some(MigrationMessage::MigrationFailed { .. }))
        ));
        assert!(!orch.is_migrating(origin));
        assert_eq!(abort().unwrap_err(), MigrationError::DaemonNotFound(origin));

        start();
        let record = |phase| {
            let entry = orch.migrations.get(&origin).unwrap();
            entry.lock().state.force_phase(phase);
        };
        for phase in [MigrationPhase::Cutover, MigrationPhase::Complete] {
            record(phase);
            assert!(matches!(abort(), Ok(None)));
            assert!(orch.is_migrating(origin), "it goes on");
        }
    }

    #[test]
    fn test_list_migrations() {
        let (reg, origin) = setup_registry();
        let orch = MigrationOrchestrator::new(reg, 0x1111);

        assert!(orch.list_migrations().is_empty());

        orch.start_migration(origin, 0x1111, 0x2222).unwrap();

        let list = orch.list_migrations();
        assert_eq!(list.len(), 1);
        assert_eq!(list[0].daemon_origin, origin);
        assert_eq!(list[0].source_node, 0x1111);
        assert_eq!(list[0].target_node, 0x2222);
        assert_eq!(list[0].retries, 0);
    }

    /// A source on this node acknowledges the cutover before it says where its
    /// events end. A heartbeat in between must not have the target go live.
    #[test]
    fn the_target_is_not_activated_before_the_source_says_where_its_events_end() {
        let (origin, source, target) = (0xAAAA, 0x1111, 0x2222);
        let orch = MigrationOrchestrator::new(Arc::new(DaemonRegistry::new()), 0x3333);
        orch.start_migration(origin, source, target).unwrap();
        orch.on_snapshot_by_ref(origin, 0).unwrap();
        orch.on_restore_complete(origin, 0).unwrap();
        orch.on_replay_complete(origin, 0, CausalLink::genesis(origin, 0))
            .unwrap();
        orch.on_cutover_acknowledged(origin).unwrap();
        assert_eq!(orch.status(origin), Some(MigrationPhase::Complete));
        // The ends of the events in the repeated activations.
        let activations = || {
            std::thread::sleep(REPEAT_INTERVAL * 2);
            let checks = orch.check_progress(&|_| false);
            assert!(!checks.is_empty(), "it is time to repeat");
            let ends = checks.into_iter().filter_map(|check| match check {
                MigrationCheck::Repeat {
                    message: MigrationMessage::ActivateTarget { final_through, .. },
                    ..
                } => Some(final_through),
                _ => None,
            });
            ends.collect::<Vec<_>>()
        };
        assert_eq!(activations(), []);

        orch.on_cleanup_complete_through(origin, Some(241), None)
            .unwrap();
        assert_eq!(activations(), [Some(241)]);
    }
}
