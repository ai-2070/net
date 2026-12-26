//! Target-side migration handler.
//!
//! Manages the target node's role in migration: restoring from snapshot,
//! replaying what the source's copy did since, and activating the daemon
//! as the authoritative copy after cutover.

use std::collections::{btree_map, BTreeMap};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use dashmap::DashMap;
use parking_lot::Mutex;

use super::bindings::{MoveEntry, SubscriptionBinding};
use super::daemon::{DaemonError, DaemonHostConfig, MeshDaemon};
use super::daemon_factory::DaemonFactoryRegistry;
use super::handover::HeldCopy;
use super::host::DaemonHost;
use super::large_moves::PROGRESS_INTERVAL;
use super::large_snapshot::SnapshotRef;
use super::migration::{MigrationError, MigrationPhase};
use super::orchestrator::{EventPart, MigrationMessage};
use super::registry::DaemonRegistry;
use super::snapshot_proof::SnapshotProof;
use crate::adapter::net::channel::ChannelName;
use crate::adapter::net::identity::EntityKeypair;
use crate::adapter::net::state::causal::{CausalEvent, CausalLink};
use crate::adapter::net::state::snapshot::StateSnapshot;

/// Per-daemon target-side migration state.
#[allow(dead_code)]
struct TargetMigrationState {
    daemon_origin: u64,
    /// The only node whose events are replayed. Whoever sent the snapshot,
    /// until the orchestrator names the source.
    source_node: u64,
    /// Node that initiated the migration. Replies
    /// (RestoreComplete / ReplayComplete / ActivateAck) are routed here.
    orchestrator_node: u64,
    phase: MigrationPhase,
    /// Sequence number through which events have been replayed.
    replayed_through: u64,
    /// Events pending replay, keyed by sequence for ordered replay.
    pending_events: BTreeMap<u64, MoveEntry>,
    /// Large events of which not all parts have arrived, by position.
    partial_events: BTreeMap<u64, PartialEvent>,
    /// When the orchestrator was last told that parts arrive.
    parts_told_at: Option<Instant>,
    /// Subscriptions that replayed entries changed, until
    /// [`MigrationTargetHandler::take_changed_subscriptions`].
    changed_subscriptions: Vec<(u64, ChannelName)>,
    /// An `ActivateTarget` that arrived before the source's final events:
    /// the frontier it named. Activation runs once `replayed_through` (the
    /// contiguous frontier actually applied) reaches it.
    deferred_activation: Option<u64>,
    /// The frozen copy that the source keeps until the daemon is live here.
    held: Option<HeldCopy>,
    /// The source has named a log for this node to fetch, so it has stopped
    /// its copy.
    log_named: bool,
    /// Running byte total of `pending_events` payload sizes for
    /// the BufferFull cap below, and of what `partial_events` will
    /// have. Tracked alongside the map so the cap check is O(1) —
    /// otherwise a wire-driven OOM would pre-empt by walking the
    /// map on every insert.
    pending_bytes: usize,
    started_at: Instant,
    /// The snapshot it was restored from, once noted.
    snapshot: Option<SnapshotId>,
    #[cfg(test)]
    any_snapshot: bool,
    /// When a message last moved it on.
    touched_at: Instant,
}

/// A large event that arrives in parts.
struct PartialEvent {
    link: CausalLink,
    received_at: u64,
    payload_len: u32,
    parts: BTreeMap<u32, Bytes>,
    /// How many bytes they have together.
    arrived: usize,
}

/// What has become of a part of a large event.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PartOutcome {
    /// It is not needed: it is a repeat, or the daemon is live.
    Ignored,
    /// It is kept until the others arrive. Now and then `tell` has how many
    /// bytes of the event are here, for the orchestrator to hear that the
    /// migration goes on.
    Kept { tell: Option<u64> },
    /// It was the last one, and the daemon has replayed through this position.
    Replayed(u64),
}

/// Maximum bytes worth of out-of-order events the target will
/// hold for a single daemon before refusing further inserts with
/// `MigrationError::BufferFull`. Mirrors the `MAX_PENDING_REASSEMBLY_BYTES`
/// budget the snapshot reassembler uses (64 MiB). A peer that
/// skips `replayed_through + 1` indefinitely would otherwise grow
/// this map without bound — a targeted DoS reachable from any peer
/// that can address migration traffic to this node.
const MAX_PENDING_BUFFER_BYTES: usize = 64 * 1024 * 1024;
/// Companion event-count cap. Mirrors `MAX_BUFFERED_EVENTS` in
/// the orchestrator's wire-decode path (1_000_000).
const MAX_PENDING_EVENTS: usize = 1_000_000;

/// Which snapshot of a daemon one is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SnapshotId {
    /// BLAKE3 of its bytes.
    pub digest: [u8; 32],
    /// When the daemon signed it, if it says.
    pub signed_at_us: Option<u64>,
}

impl SnapshotId {
    /// What a snapshot to be fetched is. The hash of its list stands for all of
    /// it, and not only for the state.
    pub(crate) fn of_large(snapshot: &SnapshotRef) -> Self {
        Self {
            digest: snapshot.list_hash,
            signed_at_us: Some(snapshot.signed_at_us),
        }
    }

    /// What a snapshot in messages is, by its proof.
    pub(crate) fn of_proven(proof: &SnapshotProof) -> Self {
        Self {
            digest: proof.digest,
            signed_at_us: proof.date.as_ref().map(|date| date.signed_at_us),
        }
    }

    /// The same, of the messages. `None` if the daemon has not signed them.
    pub(crate) fn of_chunks(chunks: &[MigrationMessage]) -> Option<Self> {
        chunks.iter().find_map(|chunk| match chunk {
            MigrationMessage::SnapshotReady { proof, .. } => proof.as_ref().map(Self::of_proven),
            _ => None,
        })
    }
}

/// How an arriving snapshot stands to the copy already restored here.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RestoredCopy {
    /// Nothing is being migrated here.
    None,
    /// It was restored from this very snapshot: the answer got lost.
    Same,
    /// The copy was left behind by an attempt that has ended, and is gone.
    Discarded,
    /// The copy is past that snapshot, or its source may have handed over to
    /// it: it stays.
    Newer,
}

impl TargetMigrationState {
    /// Whether the source may have given its own copy up, which would make
    /// this the only one.
    fn may_be_handed_over(&self) -> bool {
        self.phase == MigrationPhase::Cutover
            || self.deferred_activation.is_some()
            || self.log_named
            || !self.pending_events.is_empty()
            || !self.partial_events.is_empty()
    }

    /// Keep a part of a large event. Returns the event once it is whole.
    ///
    /// The whole event is counted from its first part on, so that no more are
    /// begun than there is room for. The memory is only used as they arrive.
    fn insert_part(&mut self, part: EventPart) -> Result<Option<CausalEvent>, MigrationError> {
        let len = part.payload_len as usize;
        let events = self.pending_events.len() + self.partial_events.len();
        let bytes = self.pending_bytes;
        let partial = match self.partial_events.entry(part.position) {
            btree_map::Entry::Occupied(entry) => entry.into_mut(),
            btree_map::Entry::Vacant(entry) => {
                if events >= MAX_PENDING_EVENTS
                    || bytes.saturating_add(len) > MAX_PENDING_BUFFER_BYTES
                {
                    return Err(MigrationError::BufferFull { events, bytes });
                }
                self.pending_bytes += len;
                entry.insert(PartialEvent {
                    link: part.link,
                    received_at: part.received_at,
                    payload_len: part.payload_len,
                    parts: BTreeMap::new(),
                    arrived: 0,
                })
            }
        };
        if (partial.link, partial.received_at, partial.payload_len)
            != (part.link, part.received_at, part.payload_len)
        {
            return Err(MigrationError::StateFailed(format!(
                "the parts of the event at {} are not of the same event",
                part.position
            )));
        }
        // Each has the length that its index calls for, so they are complete
        // when their lengths add up.
        if let btree_map::Entry::Vacant(entry) = partial.parts.entry(part.index) {
            partial.arrived += part.bytes.len();
            entry.insert(part.bytes);
        }
        if partial.arrived < len {
            return Ok(None);
        }
        let Some(whole) = self.partial_events.remove(&part.position) else {
            return Ok(None);
        };
        self.pending_bytes = self.pending_bytes.saturating_sub(len);
        let mut payload = Vec::with_capacity(len);
        for part in whole.parts.into_values() {
            payload.extend_from_slice(&part);
        }
        Ok(Some(CausalEvent {
            link: whole.link,
            payload: payload.into(),
            received_at: whole.received_at,
        }))
    }

    /// Insert a pending event after checking the per-daemon byte
    /// + count caps. Caller surfaces `MigrationError::BufferFull`
    ///   to the wire so the source can back off rather than wedging
    ///   the target's RSS.
    fn try_insert_pending(
        &mut self,
        position: u64,
        event: MoveEntry,
    ) -> Result<(), MigrationError> {
        let event_bytes = event.size();
        if self.pending_events.len() >= MAX_PENDING_EVENTS
            || self.pending_bytes.saturating_add(event_bytes) > MAX_PENDING_BUFFER_BYTES
        {
            return Err(MigrationError::BufferFull {
                events: self.pending_events.len(),
                bytes: self.pending_bytes,
            });
        }
        if let Some(prev) = self.pending_events.insert(position, event) {
            // Same-seq overwrite — net byte delta is (new - old).
            // Subtract the old size; the new size was already
            // pre-checked against the cap above.
            self.pending_bytes = self.pending_bytes.saturating_sub(prev.size());
        }
        self.pending_bytes = self.pending_bytes.saturating_add(event_bytes);
        Ok(())
    }

    /// Remove a pending event by sequence and decrement the byte
    /// counter. Idempotent on a miss. Used by drain_pending.
    fn remove_pending(&mut self, seq: u64) -> Option<MoveEntry> {
        let removed = self.pending_events.remove(&seq)?;
        self.pending_bytes = self.pending_bytes.saturating_sub(removed.size());
        Some(removed)
    }

    /// Re-insert an event into pending without re-checking the cap
    /// — used by drain_pending's restore-tail path, where the
    /// events were already counted before being drained for the
    /// delivery attempt that failed mid-batch.
    fn reinsert_pending(&mut self, position: u64, event: MoveEntry) {
        let bytes = event.size();
        if self.pending_events.insert(position, event).is_none() {
            self.pending_bytes = self.pending_bytes.saturating_add(bytes);
        }
    }
}

/// Target-side state retained after a successful migration completes,
/// so that retried `ActivateTarget` packets (after a lost `ActivateAck`)
/// can be handled idempotently by replaying the original result.
#[derive(Debug, Clone, Copy)]
struct CompletedTargetState {
    orchestrator_node: u64,
    replayed_through: u64,
    completed_at: Instant,
}

/// How long a [`CompletedTargetState`] is kept. A lost `ActivateAck` is
/// retried within seconds; an hour is far past any orchestrator that is
/// still asking.
const COMPLETED_RECORD_TTL: Duration = Duration::from_secs(60 * 60);

/// Scalar inputs for [`MigrationTargetHandler::restore_snapshot`]. Bundled
/// into a struct to keep the call site under the "too many arguments"
/// clippy limit; none of these fields are optional.
#[derive(Debug, Clone, Copy)]
pub struct RestoreContext<'a> {
    /// `origin_hash` of the daemon being migrated. Must match
    /// `snapshot.entity_id.origin_hash()`.
    pub daemon_origin: u64,
    /// The snapshot to restore from.
    pub snapshot: &'a StateSnapshot,
    /// Node the daemon is migrating from.
    pub source_node: u64,
    /// Node that initiated this migration. Reply messages
    /// (RestoreComplete / ReplayComplete / ActivateAck) route here
    /// instead of to the immediate wire hop.
    pub orchestrator_node: u64,
}

/// Handles the target node's role in daemon migration.
///
/// The target handler:
/// 1. Restores a daemon from a snapshot (phase 2)
/// 2. Replays buffered events in strict sequence order (phase 3)
/// 3. Activates as the authoritative copy after cutover (phase 4)
pub struct MigrationTargetHandler {
    /// Target node's daemon registry.
    daemon_registry: Arc<DaemonRegistry>,
    /// Active migrations on this node as target: daemon_origin → state.
    migrations: DashMap<u64, Mutex<TargetMigrationState>>,
    /// Factories for constructing daemon instances during restore.
    ///
    /// Consulted by the subprotocol handler when it has a reassembled
    /// snapshot but needs a fresh daemon instance + keypair + config to
    /// pass to [`MigrationTargetHandler::restore_snapshot`]. Empty when
    /// the handler is created via `new()`.
    factories: Arc<DaemonFactoryRegistry>,
    /// Completed migrations retained for ActivateAck idempotency. A
    /// retried `ActivateTarget` after a lost `ActivateAck` looks up the
    /// stored `(orchestrator_node, replayed_through)` and re-sends the
    /// same ack instead of failing with `DaemonNotFound`. Records older
    /// than [`COMPLETED_RECORD_TTL`] go when the next migration completes.
    completed: DashMap<u64, CompletedTargetState>,
}

impl MigrationTargetHandler {
    /// Create a new target handler with no daemon factories registered.
    ///
    /// Use this on nodes that are source-only, or in unit tests that call
    /// `restore_snapshot` directly with an inline factory closure. For a
    /// node that the subprotocol handler should auto-restore onto, use
    /// [`MigrationTargetHandler::new_with_factories`] instead.
    pub fn new(daemon_registry: Arc<DaemonRegistry>) -> Self {
        Self::new_with_factories(daemon_registry, DaemonFactoryRegistry::empty())
    }

    /// Create a target handler backed by a shared factory registry.
    ///
    /// The subprotocol handler resolves restore inputs through this
    /// registry; if a migration arrives for an origin that hasn't been
    /// registered, the handler fails the migration instead of silently
    /// ignoring it.
    pub fn new_with_factories(
        daemon_registry: Arc<DaemonRegistry>,
        factories: Arc<DaemonFactoryRegistry>,
    ) -> Self {
        Self {
            daemon_registry,
            migrations: DashMap::new(),
            factories,
            completed: DashMap::new(),
        }
    }

    /// Access the factory registry (for the subprotocol handler).
    pub fn factories(&self) -> &Arc<DaemonFactoryRegistry> {
        &self.factories
    }

    /// Fetch the locally-restored daemon's chain head. Used by the
    /// subprotocol handler to stamp `ReplayComplete.target_head`
    /// so the orchestrator's continuity-proof anchor carries the
    /// real cryptographic head even when the orchestrator lives on
    /// a third node and has no local registry entry to consult.
    pub fn host_head_link(&self, daemon_origin: u64) -> Result<CausalLink, MigrationError> {
        self.daemon_registry
            .with_host(daemon_origin, |host| host.head_link())
            .map_err(|e| {
                MigrationError::StateFailed(format!(
                    "host_head_link({:#x}): {:?}",
                    daemon_origin, e
                ))
            })
    }

    /// Phase 2: Restore a daemon from a snapshot.
    ///
    /// Creates a new `DaemonHost` from the snapshot and registers it in the
    /// local daemon registry. The daemon is not yet authoritative — events
    /// will be replayed before cutover.
    ///
    /// The `daemon_factory` closure creates the daemon implementation that
    /// will be restored from the snapshot. The caller must provide the correct
    /// daemon type matching the origin hash. `orchestrator_node` is the
    /// node that initiated this migration; reply messages route here, not
    /// to the immediate wire hop.
    pub fn restore_snapshot<F>(
        &self,
        ctx: RestoreContext<'_>,
        keypair: EntityKeypair,
        daemon_factory: F,
        config: DaemonHostConfig,
    ) -> Result<(), MigrationError>
    where
        F: FnOnce() -> Box<dyn MeshDaemon>,
    {
        let state = ctx.snapshot.state.clone();
        let restore = |daemon: &mut dyn MeshDaemon| daemon.restore(state);
        self.restore_snapshot_with(ctx, keypair, daemon_factory, config, restore)
    }

    /// [`Self::restore_snapshot`], with `restore` to give the daemon its state,
    /// which is not in the snapshot.
    pub(crate) fn restore_snapshot_with<F>(
        &self,
        ctx: RestoreContext<'_>,
        keypair: EntityKeypair,
        daemon_factory: F,
        config: DaemonHostConfig,
        restore: impl FnOnce(&mut dyn MeshDaemon) -> Result<(), DaemonError>,
    ) -> Result<(), MigrationError>
    where
        F: FnOnce() -> Box<dyn MeshDaemon>,
    {
        let RestoreContext {
            daemon_origin,
            snapshot,
            source_node,
            orchestrator_node,
        } = ctx;

        if self.migrations.contains_key(&daemon_origin) {
            return Err(MigrationError::AlreadyMigrating(daemon_origin));
        }

        // Validate snapshot matches the daemon
        if snapshot.entity_id.origin_hash() != daemon_origin {
            return Err(MigrationError::StateFailed(format!(
                "snapshot origin {:#x} does not match daemon {:#x}",
                snapshot.entity_id.origin_hash(),
                daemon_origin,
            )));
        }

        // Create daemon from snapshot
        let daemon = daemon_factory();
        let host = DaemonHost::from_snapshot_with(daemon, keypair, snapshot, config, restore)
            .map_err(|e| MigrationError::StateFailed(e.to_string()))?;

        let replayed_through = snapshot.through_seq;

        // Register in local daemon registry
        self.daemon_registry
            .register(host)
            .map_err(|e| MigrationError::StateFailed(e.to_string()))?;

        // Track migration state
        self.migrations.insert(
            daemon_origin,
            Mutex::new(TargetMigrationState {
                daemon_origin,
                source_node,
                orchestrator_node,
                phase: MigrationPhase::Restore,
                replayed_through,
                deferred_activation: None,
                held: None,
                log_named: false,
                pending_events: BTreeMap::new(),
                partial_events: BTreeMap::new(),
                parts_told_at: None,
                changed_subscriptions: Vec::new(),
                pending_bytes: 0,
                started_at: Instant::now(),
                snapshot: None,
                #[cfg(test)]
                any_snapshot: false,
                touched_at: Instant::now(),
            }),
        );

        Ok(())
    }

    /// Note which snapshot the copy of `daemon_origin` was restored from.
    pub fn note_snapshot(&self, daemon_origin: u64, snapshot: SnapshotId) {
        if let Some(entry) = self.migrations.get(&daemon_origin) {
            entry.lock().snapshot = Some(snapshot);
        }
    }

    /// Make way for a snapshot that reaches `through`, sent by
    /// `orchestrator_node`, if the copy here is from an earlier attempt.
    ///
    /// An attempt can end without this node hearing of it. Its copy lacks what
    /// the daemon has done since, so a later attempt must not go on with it.
    /// The position does not tell them apart: it counts what the daemon has
    /// sent, not what it has taken in.
    pub fn make_way(
        &self,
        daemon_origin: u64,
        snapshot: &SnapshotId,
        through: u64,
        orchestrator_node: u64,
    ) -> RestoredCopy {
        use dashmap::mapref::entry::Entry;
        let Entry::Occupied(entry) = self.migrations.entry(daemon_origin) else {
            return RestoredCopy::None;
        };
        {
            let mut state = entry.get().lock();
            #[cfg(test)]
            if state.any_snapshot {
                return RestoredCopy::Same;
            }
            let restored = state.snapshot;
            if restored.is_some_and(|it| it.digest == snapshot.digest)
                && state.orchestrator_node == orchestrator_node
            {
                state.touched_at = Instant::now();
                return RestoredCopy::Same;
            }
            let signed_before = restored
                .and_then(|it| it.signed_at_us)
                .zip(snapshot.signed_at_us)
                .is_some_and(|(restored, arriving)| arriving <= restored);
            if state.may_be_handed_over() || signed_before || through < state.replayed_through {
                return RestoredCopy::Newer;
            }
        }
        // While the entry is held, as `complete` might make the copy live.
        let _ = self.daemon_registry.unregister(daemon_origin);
        entry.remove();
        RestoredCopy::Discarded
    }

    /// Test-only: act as a version that takes every snapshot for the one its
    /// copy is from.
    #[cfg(test)]
    pub(crate) fn pretend_restored_from_any(&self, daemon_origin: u64) {
        if let Some(entry) = self.migrations.get(&daemon_origin) {
            entry.lock().any_snapshot = true;
        }
    }

    /// Drop the copies that nothing has moved on for `idle`: their migration
    /// has ended without this node hearing of it. One that the source may have
    /// handed over to stays. Returns the daemons concerned.
    pub fn abandon_orphans(&self, idle: Duration) -> Vec<u64> {
        let mut orphans = Vec::new();
        self.migrations.retain(|origin, entry| {
            let state = entry.get_mut();
            let orphan = !state.may_be_handed_over() && state.touched_at.elapsed() >= idle;
            if orphan {
                let _ = self.daemon_registry.unregister(*origin);
                orphans.push(*origin);
            }
            !orphan
        });
        orphans
    }

    /// Recorded orchestrator for an active or recently-completed
    /// target-side migration.
    pub fn orchestrator_node(&self, daemon_origin: u64) -> Option<u64> {
        if let Some(e) = self.migrations.get(&daemon_origin) {
            return Some(e.lock().orchestrator_node);
        }
        self.completed
            .get(&daemon_origin)
            .map(|e| e.orchestrator_node)
    }

    /// The orchestrator of an active migration to this node, not of one that
    /// has completed ([`Self::orchestrator_node`]).
    pub fn active_orchestrator_node(&self, daemon_origin: u64) -> Option<u64> {
        let entry = self.migrations.get(&daemon_origin)?;
        let orchestrator_node = entry.lock().orchestrator_node;
        Some(orchestrator_node)
    }

    /// The source of an active migration to this node.
    pub fn source_node(&self, daemon_origin: u64) -> Option<u64> {
        let entry = self.migrations.get(&daemon_origin)?;
        let source_node = entry.lock().source_node;
        Some(source_node)
    }

    /// The source has named a log that starts after position `base`, signed at
    /// `signed_at_us`. Whether it is to be replayed on this node's copy: not if
    /// that is live already, or if the log is from before the copy's snapshot
    /// or leaves a gap after it.
    pub(crate) fn note_log(&self, daemon_origin: u64, base: u64, signed_at_us: u64) -> bool {
        let Some(entry) = self.migrations.get(&daemon_origin) else {
            return false;
        };
        let mut state = entry.lock();
        let snapshot_at = state.snapshot.and_then(|it| it.signed_at_us);
        let fits = state.phase != MigrationPhase::Cutover
            && base <= state.replayed_through
            && snapshot_at.is_none_or(|at| at <= signed_at_us);
        if fits {
            state.log_named = true;
            state.touched_at = Instant::now();
        }
        fits
    }

    /// The orchestrator has named the source.
    pub fn set_source_node(&self, daemon_origin: u64, source_node: u64) {
        if let Some(entry) = self.migrations.get(&daemon_origin) {
            entry.lock().source_node = source_node;
        }
    }

    /// Phase 3: Replay what happened to the source's copy since the snapshot.
    /// `first` is the position of the first entry; the snapshot ends at its
    /// `through_seq`, and the entries count on from there. Each is replayed
    /// once, in order. Returns the position replayed through.
    ///
    /// The outputs of events are dropped: the source has sent them.
    pub fn replay_from(
        &self,
        daemon_origin: u64,
        first: u64,
        entries: Vec<MoveEntry>,
    ) -> Result<u64, MigrationError> {
        let events = entries.into_iter().enumerate();
        let events = events.map(|(i, entry)| (first.saturating_add(i as u64), entry));
        self.replay(daemon_origin, events)
    }

    /// [`Self::replay_from`] for events placed by their own sequence.
    pub fn replay_events(
        &self,
        daemon_origin: u64,
        events: Vec<CausalEvent>,
    ) -> Result<u64, MigrationError> {
        let events = events.into_iter();
        let events = events.map(|event| (event.link.sequence, MoveEntry::Event(event)));
        self.replay(daemon_origin, events)
    }

    fn replay(
        &self,
        daemon_origin: u64,
        events: impl Iterator<Item = (u64, MoveEntry)>,
    ) -> Result<u64, MigrationError> {
        let entry = self
            .migrations
            .get(&daemon_origin)
            .ok_or(MigrationError::DaemonNotFound(daemon_origin))?;

        let mut state = entry.lock();
        // Phase guard mirrors buffer_event below: a wire-level retry
        // of BufferedEvents (source re-transmits after a dropped ack)
        // arriving after activate() flipped state to Cutover would
        // otherwise rewind phase to Replay and re-open the duplicate-
        // delivery window — a subsequent buffer_event for a fresh
        // event would pass its phase != Cutover guard and deliver
        // alongside the normal path. Return the recorded
        // replayed_through so the source sees the retried payload as
        // already-handled.
        if state.phase == MigrationPhase::Cutover {
            return Ok(state.replayed_through);
        }
        state.phase = MigrationPhase::Replay;
        state.touched_at = Instant::now();

        // Insert into BTreeMap for ordered replay, with per-daemon
        // byte + count caps. A source that ships more than the cap
        // gets BufferFull and must back off; partial inserts that
        // already landed are kept (no rollback) so subsequent
        // contiguous drain still makes progress on the prefix.
        for (position, event) in events {
            state.try_insert_pending(position, event)?;
        }

        // Replay in order
        self.drain_pending(&mut state)?;

        Ok(state.replayed_through)
    }

    /// [`Self::replay_from`] for part of an event that is too large for one
    /// message. The event is replayed in its place once all of it is here.
    pub(crate) fn replay_part(
        &self,
        daemon_origin: u64,
        part: EventPart,
    ) -> Result<PartOutcome, MigrationError> {
        if !part.is_valid() {
            return Err(MigrationError::StateFailed("malformed EventPart".into()));
        }
        let Some(entry) = self.migrations.get(&daemon_origin) else {
            return Ok(PartOutcome::Ignored);
        };
        let mut state = entry.lock();
        let position = part.position;
        if state.phase == MigrationPhase::Cutover
            || position <= state.replayed_through
            || state.pending_events.contains_key(&position)
        {
            return Ok(PartOutcome::Ignored);
        }
        state.phase = MigrationPhase::Replay;
        state.touched_at = Instant::now();
        let before = state.partial_events.get(&position).map(|it| it.arrived);
        let Some(event) = state.insert_part(part)? else {
            let after = state.partial_events.get(&position).map(|it| it.arrived);
            if before == after {
                return Ok(PartOutcome::Ignored);
            }
            let last = state.parts_told_at;
            let now = last.is_none_or(|at| at.elapsed() >= PROGRESS_INTERVAL);
            if now {
                state.parts_told_at = Some(Instant::now());
            }
            let tell = after.filter(|_| now).map(|bytes| bytes as u64);
            return Ok(PartOutcome::Kept { tell });
        };
        state.try_insert_pending(position, MoveEntry::Event(event))?;
        self.drain_pending(&mut state)?;
        Ok(PartOutcome::Replayed(state.replayed_through))
    }

    /// Buffer an event arriving during migration (before cutover).
    ///
    /// Events that arrive out-of-order are buffered in the BTreeMap and
    /// will be replayed in sequence order.
    ///
    /// Phase guard: once `activate()` has flipped the state to
    /// `Cutover`, the normal delivery path is authoritative for this
    /// daemon — a stale migration-path event arriving here would be
    /// inserted into `pending_events` and `drain_pending` would
    /// re-deliver it through the registry, producing duplicate
    /// execution alongside the post-cutover normal-path delivery of
    /// the same sequence. Reject `Cutover` events with `Ok(false)`
    /// (same surface as a not-found origin) so the caller treats the
    /// event as already-handled rather than retrying.
    ///
    /// `MigrationPhase::Complete` is not checked here because
    /// `complete()` removes the entry from `self.migrations` rather
    /// than advancing the phase: a `Complete`-phased entry never
    /// exists in this map, and the `migrations.get` miss above
    /// returns `Ok(false)` first.
    pub fn buffer_event(
        &self,
        daemon_origin: u64,
        event: CausalEvent,
    ) -> Result<bool, MigrationError> {
        let entry = match self.migrations.get(&daemon_origin) {
            Some(entry) => entry,
            None => return Ok(false),
        };

        let mut state = entry.lock();
        if state.phase == MigrationPhase::Cutover {
            return Ok(false);
        }
        state.try_insert_pending(event.link.sequence, MoveEntry::Event(event))?;

        // Try to drain any contiguous events
        self.drain_pending(&mut state)?;

        Ok(true)
    }

    /// Phase 4: Activate — daemon goes live on this node.
    ///
    /// Drains any remaining pending events and marks the daemon as
    /// the authoritative copy. **Idempotent** for a retried
    /// `ActivateTarget` after a lost `ActivateAck`: if no active
    /// migration exists but a completed record does, returns the stored
    /// `replayed_through` so the subprotocol handler can re-emit the
    /// same ack.
    ///
    /// An active migration in `self.migrations` always takes precedence
    /// over a completed record for the same origin: a new migration for
    /// the same daemon (e.g., migrated back to us later) must not be
    /// skipped just because we still remember the previous completion.
    pub fn activate(&self, daemon_origin: u64) -> Result<u64, MigrationError> {
        if let Some(entry) = self.migrations.get(&daemon_origin) {
            let mut state = entry.lock();
            // Drain first; only flip to Cutover on success.
            //
            // Pre-fix the phase was flipped before `drain_pending`. A
            // mid-batch delivery failure left the state in `Cutover`
            // with the undelivered tail restored to `pending_events`
            // — but both `replay_events` and `buffer_event` reject in
            // `Cutover`, so no new wire-arriving events could push the
            // drain along. The only path that re-drained was a
            // retried `ActivateTarget`, which still worked because
            // `activate` itself does not reject in `Cutover`; the
            // hazard was that any *new* source-side event in flight
            // when activate first ran (e.g. a re-sent BufferedEvents
            // batch the source emitted before observing the cutover
            // ack) was dropped on arrival rather than absorbed into
            // pending_events. Holding off the phase flip until drain
            // succeeds keeps the absorb-then-drain window open across
            // a transient delivery failure.
            self.drain_pending(&mut state)?;
            state.phase = MigrationPhase::Cutover;
            return Ok(state.replayed_through);
        }
        if let Some(done) = self.completed.get(&daemon_origin) {
            return Ok(done.replayed_through);
        }
        Err(MigrationError::DaemonNotFound(daemon_origin))
    }

    /// Defer an `ActivateTarget` until events through `through` (the
    /// source's final frontier) have been applied, unless they already
    /// have (SUBP-05). Returns `true` when deferred: a later replay that
    /// reaches `through` makes [`Self::take_ready_activation`] return
    /// `true`. `false` with no active migration: [`Self::activate`] then
    /// answers from the completed record or reports the origin unknown.
    ///
    /// The check and the deferral are one step under the migration's lock,
    /// so a replay landing in between cannot leave a deferral recorded
    /// after its last chance to fire. The frontier is the contiguous one
    /// applied, not the highest received: events past a gap are not yet
    /// part of the daemon's state, so activating on them would lose the
    /// gap and strand what follows it.
    pub fn defer_activation_unless_replayed(&self, daemon_origin: u64, through: u64) -> bool {
        let Some(entry) = self.migrations.get(&daemon_origin) else {
            return false;
        };
        let mut state = entry.lock();
        if state.replayed_through >= through {
            return false;
        }
        state.deferred_activation = Some(through);
        true
    }

    /// Note the frozen copy that the source has said it keeps.
    pub(crate) fn note_held_copy(&self, daemon_origin: u64, held: HeldCopy) {
        if let Some(entry) = self.migrations.get(&daemon_origin) {
            entry.lock().held = Some(held);
        }
    }

    /// That copy, and the source, while the daemon is not complete here.
    pub(crate) fn held_copy(&self, daemon_origin: u64) -> Option<(HeldCopy, u64)> {
        let entry = self.migrations.get(&daemon_origin)?;
        let state = entry.lock();
        state.held.map(|held| (held, state.source_node))
    }

    /// A number that changes when the copy of `daemon_origin` gets further.
    pub(crate) fn progress(&self, daemon_origin: u64) -> u64 {
        let entry = self.migrations.get(&daemon_origin);
        entry.map_or(0, |entry| {
            let state = entry.lock();
            let parts = state.partial_events.values().map(|it| it.arrived as u64);
            let waiting = state.pending_events.len() as u64 + parts.sum::<u64>();
            (state.replayed_through.wrapping_mul(1 << 32)).wrapping_add(waiting)
        })
    }

    /// `true`, once, when a deferred activation's frontier has been
    /// reached: the caller then activates and acknowledges.
    pub fn take_ready_activation(&self, daemon_origin: u64) -> bool {
        let Some(entry) = self.migrations.get(&daemon_origin) else {
            return false;
        };
        let mut state = entry.lock();
        match state.deferred_activation {
            Some(through) if state.replayed_through >= through => {
                state.deferred_activation = None;
                true
            }
            _ => false,
        }
    }

    /// Mark migration as complete and move tracking state into the
    /// `completed` index so that a retried `ActivateTarget` after a lost
    /// `ActivateAck` can be handled idempotently.
    ///
    /// The daemon remains registered in the daemon registry — it's now
    /// the authoritative copy. Also removes the factory entry, since the
    /// target won't need to re-restore from an orchestrator retry once
    /// the migration has successfully completed.
    ///
    /// Atomicity vs `activate()` and `abort()`: the `migrations` write
    /// entry is held across the entire operation. That guard serializes
    /// us against:
    ///
    /// - a retried `activate()`, which calls `migrations.get()` and
    ///   blocks on the shard write lock; once we drop the entry the
    ///   migration is gone but `completed` already has the idempotency
    ///   record, so the retry resolves through the `completed` lookup;
    /// - a concurrent `abort()`, which would otherwise observe an empty
    ///   `migrations` after a remove-first, insert-second ordering and
    ///   `daemon_registry.unregister()` a daemon we just promoted to
    ///   authoritative. Holding the entry forces abort to wait, and
    ///   it then finds nothing and no-ops — which matches the legacy
    ///   semantics where a successful complete makes a racing abort a
    ///   no-op.
    ///
    /// `completed.insert` happens while the entry is held, so a third
    /// thread observing both maps still sees the migration in at least
    /// one of them at every instant — closing the original
    /// `DaemonNotFound` gap on `activate()` retries.
    pub fn complete(&self, daemon_origin: u64) -> Result<(), MigrationError> {
        use dashmap::mapref::entry::Entry;
        self.completed
            .retain(|_, done| done.completed_at.elapsed() < COMPLETED_RECORD_TTL);
        match self.migrations.entry(daemon_origin) {
            Entry::Occupied(occ) => {
                let completion = {
                    let state = occ.get().lock();
                    CompletedTargetState {
                        orchestrator_node: state.orchestrator_node,
                        replayed_through: state.replayed_through,
                        completed_at: Instant::now(),
                    }
                };
                // Insert into `completed` before dropping the entry
                // guard so a concurrent `activate()` cannot observe
                // both maps empty.
                self.completed.insert(daemon_origin, completion);
                // Removes from `migrations` and drops the entry guard.
                occ.remove();
            }
            Entry::Vacant(_) => {
                // Vacant + completed-record-present is the lost-ack
                // retry path. Vacant + no completed record is a stale
                // origin we never knew about.
                if self.completed.contains_key(&daemon_origin) {
                    return Ok(());
                }
                return Err(MigrationError::DaemonNotFound(daemon_origin));
            }
        }
        // The factory is single-shot on a successful migration: keeping it
        // registered would let a stale or replayed SnapshotReady re-trigger
        // restore against what is now the authoritative copy.
        self.factories.remove(daemon_origin);
        Ok(())
    }

    /// The orchestrator of a completed migration, and how far it has replayed.
    pub(crate) fn completed(&self, daemon_origin: u64) -> Option<(u64, u64)> {
        let done = self.completed.get(&daemon_origin)?;
        Some((done.orchestrator_node, done.replayed_through))
    }

    /// Forget a completed migration's retry-idempotency record. Safe to
    /// call at any time; a subsequent retried `ActivateTarget` would
    /// then fail normally with `DaemonNotFound`.
    pub fn forget_completed(&self, daemon_origin: u64) -> bool {
        self.completed.remove(&daemon_origin).is_some()
    }

    /// Abort migration — unregister daemon and clean up.
    ///
    /// Also clears any idempotency record in `completed`. Pre-fix
    /// only the active-migration entry was removed; a daemon that
    /// had been `complete`-d (and thus already had a `completed`
    /// idempotency record) and was THEN aborted would leak the
    /// completed entry indefinitely. The leak was minor (one
    /// 32-bit key + a `CompletedTargetState` per affected
    /// daemon) but unbounded — every aborted post-completion
    /// migration accumulated forever, since the only other
    /// clearance path (`forget_completed`) is keyed off a
    /// successful source-side cleanup that never arrives in the
    /// abort path. Clearing both indices makes `abort`
    /// idempotent in the strong sense: post-abort state
    /// matches pre-`start_restore` state.
    pub fn abort(&self, daemon_origin: u64) -> Result<(), MigrationError> {
        if self.migrations.remove(&daemon_origin).is_some() {
            // Unregister daemon (it's not authoritative, source still has it)
            let _ = self.daemon_registry.unregister(daemon_origin);
        }
        self.completed.remove(&daemon_origin);
        Ok(())
    }

    /// Check if a daemon is being migrated to this node.
    pub fn is_migrating(&self, daemon_origin: u64) -> bool {
        self.migrations.contains_key(&daemon_origin)
    }

    /// Get the current phase of a target-side migration.
    pub fn phase(&self, daemon_origin: u64) -> Option<MigrationPhase> {
        self.migrations
            .get(&daemon_origin)
            .map(|entry| entry.lock().phase)
    }

    /// Get the sequence number replayed through.
    pub fn replayed_through(&self, daemon_origin: u64) -> Option<u64> {
        self.migrations
            .get(&daemon_origin)
            .map(|entry| entry.lock().replayed_through)
    }

    /// Number of active target-side migrations.
    pub fn active_count(&self) -> usize {
        self.migrations.len()
    }

    /// Do one entry again on this node's copy. Returns the subscription it
    /// changed.
    fn redo(
        &self,
        daemon_origin: u64,
        entry: &MoveEntry,
    ) -> Result<Option<(u64, ChannelName)>, DaemonError> {
        match entry {
            MoveEntry::Event(event) => {
                self.daemon_registry.deliver(daemon_origin, event)?;
                Ok(None)
            }
            MoveEntry::Subscription(change) => {
                let SubscriptionBinding {
                    publisher,
                    channel,
                    token_bytes,
                } = change.binding.clone();
                let key = (publisher, channel.clone());
                self.daemon_registry.with_host(daemon_origin, |host| {
                    if change.held {
                        host.record_subscription(publisher, channel, token_bytes);
                    } else {
                        host.forget_subscription(publisher, &channel);
                    }
                })?;
                Ok(Some(key))
            }
        }
    }

    /// The `(publisher, channel)` pairs whose subscription has changed since
    /// the snapshot, once. The daemon's ledger says what each is now; the
    /// publisher has not heard of it yet.
    pub fn take_changed_subscriptions(&self, daemon_origin: u64) -> Vec<(u64, ChannelName)> {
        let entry = self.migrations.get(&daemon_origin);
        entry.map_or_else(Vec::new, |entry| {
            std::mem::take(&mut entry.lock().changed_subscriptions)
        })
    }

    /// Drain pending events in sequence order, delivering to the daemon.
    ///
    /// On a mid-batch delivery failure, advances `replayed_through` past
    /// the events that *did* land and re-inserts the undelivered tail back
    /// into `pending_events` so a subsequent `drain_pending` (triggered
    /// by the next `replay_events` / `buffer_event` / `activate`) resumes
    /// at the failure point.
    ///
    /// Pre-fix, this returned `?` on the first delivery error
    /// without updating `replayed_through` and without restoring the
    /// remaining events. Every event in `to_replay` had already been
    /// removed from `pending_events` upstream, so on retry the
    /// undelivered tail was simply gone — silent, permanent desync
    /// between source and target for any non-empty replay batch where
    /// one delivery errored mid-loop.
    fn drain_pending(&self, state: &mut TargetMigrationState) -> Result<(), MigrationError> {
        // Collect events to replay (contiguous from replayed_through + 1).
        //
        // Pre-fix `state.replayed_through + 1` and `next_seq
        // += 1` would panic in debug or wrap to 0 in release at
        // u64::MAX. Saturating arithmetic clamps at u64::MAX so an
        // (astronomical) overflow surfaces as "no further events
        // accepted" rather than silent re-keying.
        let mut to_replay = Vec::new();
        let mut next_seq = state.replayed_through.saturating_add(1);

        while let Some(event) = state.remove_pending(next_seq) {
            to_replay.push((next_seq, event));
            // saturating_add: same rationale as above.
            next_seq = next_seq.saturating_add(1);
        }

        // Also drain any events with sequence <= replayed_through (duplicates)
        let stale: Vec<u64> = state
            .pending_events
            .keys()
            .take_while(|&&seq| seq <= state.replayed_through)
            .cloned()
            .collect();
        for seq in stale {
            state.remove_pending(seq);
        }

        // Deliver events to daemon via registry. Track how many actually
        // landed; on failure we persist the prefix and restore the tail.
        let mut delivered = 0usize;
        let mut failure: Option<MigrationError> = None;
        for (_, entry) in &to_replay {
            match self.redo(state.daemon_origin, entry) {
                Ok(changed) => {
                    state.changed_subscriptions.extend(changed);
                    delivered += 1;
                }
                Err(e) => {
                    failure = Some(MigrationError::StateFailed(e.to_string()));
                    break;
                }
            }
        }

        if delivered > 0 {
            state.replayed_through = to_replay[delivered - 1].0;
        }

        if let Some(err) = failure {
            // Restore the undelivered tail so the next drain_pending
            // call replays from the failure point. Without this, any
            // event with sequence > the failed one — already removed
            // upstream — would be lost forever, since the source has
            // moved on and won't re-send it.
            for (position, event) in to_replay.into_iter().skip(delivered) {
                state.reinsert_pending(position, event);
            }
            return Err(err);
        }

        Ok(())
    }
}

impl std::fmt::Debug for MigrationTargetHandler {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MigrationTargetHandler")
            .field("active_migrations", &self.migrations.len())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::adapter::net::behavior::capability::CapabilityFilter;
    use crate::adapter::net::compute::{DaemonError, MeshDaemon};
    use crate::adapter::net::identity::EntityKeypair;
    use crate::adapter::net::state::causal::{CausalChainBuilder, CausalLink};
    use crate::adapter::net::state::horizon::ObservedHorizon;

    struct AccumDaemon {
        total: u64,
    }

    impl MeshDaemon for AccumDaemon {
        fn name(&self) -> &str {
            "accum"
        }
        fn requirements(&self) -> CapabilityFilter {
            CapabilityFilter::default()
        }
        fn process(&mut self, _event: &CausalEvent) -> Result<Vec<Bytes>, DaemonError> {
            self.total += 1;
            Ok(vec![])
        }
        fn snapshot(&self) -> Option<Bytes> {
            Some(Bytes::from(self.total.to_le_bytes().to_vec()))
        }
        fn restore(&mut self, state: Bytes) -> Result<(), DaemonError> {
            if state.len() != 8 {
                return Err(DaemonError::RestoreFailed("bad size".into()));
            }
            self.total = u64::from_le_bytes(state[..8].try_into().unwrap());
            Ok(())
        }
    }

    fn make_event(origin: u64, seq: u64) -> CausalEvent {
        CausalEvent {
            link: CausalLink {
                origin_hash: origin,
                horizon_encoded: 0,
                sequence: seq,
                parent_hash: 0,
            },
            payload: Bytes::from_static(b"data"),
            received_at: 0,
        }
    }

    fn make_snapshot(kp: &EntityKeypair, through_seq: u64, value: u64) -> StateSnapshot {
        let mut chain = CausalChainBuilder::new(kp.origin_hash());
        // Advance the chain to the desired sequence so through_seq is correct
        for _ in 0..through_seq {
            chain.append(Bytes::from_static(b"x"), 0).unwrap();
        }
        StateSnapshot::new(
            kp.entity_id().clone(),
            *chain.head(),
            Bytes::from(value.to_le_bytes().to_vec()),
            ObservedHorizon::new(),
        )
    }

    #[test]
    fn test_restore_and_replay() {
        let reg = Arc::new(DaemonRegistry::new());
        let handler = MigrationTargetHandler::new(reg.clone());
        let kp = EntityKeypair::generate();
        let origin = kp.origin_hash();

        let snapshot = make_snapshot(&kp, 10, 42);

        handler
            .restore_snapshot(
                RestoreContext {
                    daemon_origin: origin,
                    snapshot: &snapshot,
                    source_node: 0x1111,
                    orchestrator_node: 0x2222,
                },
                kp.clone(),
                || Box::new(AccumDaemon { total: 0 }),
                DaemonHostConfig::default(),
            )
            .unwrap();

        assert!(handler.is_migrating(origin));
        assert!(reg.contains(origin));

        // Replay events starting after snapshot's through_seq (10)
        let events = vec![
            make_event(0xBBBB, 11),
            make_event(0xBBBB, 12),
            make_event(0xBBBB, 13),
        ];
        let replayed = handler.replay_events(origin, events).unwrap();
        assert_eq!(replayed, 13);
    }

    #[test]
    fn test_restore_wrong_origin_rejected() {
        let reg = Arc::new(DaemonRegistry::new());
        let handler = MigrationTargetHandler::new(reg);
        let kp = EntityKeypair::generate();

        let snapshot = make_snapshot(&kp, 10, 42);

        // Use a different origin hash
        let err = handler
            .restore_snapshot(
                RestoreContext {
                    daemon_origin: 0xDEAD,
                    snapshot: &snapshot,
                    source_node: 0x1111,
                    orchestrator_node: 0x2222,
                },
                kp.clone(),
                || Box::new(AccumDaemon { total: 0 }),
                DaemonHostConfig::default(),
            )
            .unwrap_err();
        assert!(err.to_string().contains("does not match"));
    }

    /// Parts are put together whatever order they come in, a peer cannot
    /// reserve more than the target holds, and parts of different events are
    /// not mixed.
    #[test]
    fn a_large_event_is_put_together_from_its_parts() {
        const PART: usize = super::super::orchestrator::MAX_SNAPSHOT_CHUNK_SIZE;
        let reg = Arc::new(DaemonRegistry::new());
        let handler = MigrationTargetHandler::new(reg.clone());
        let kp = EntityKeypair::generate();
        let origin = kp.origin_hash();
        let context = RestoreContext {
            daemon_origin: origin,
            snapshot: &make_snapshot(&kp, 0, 0),
            source_node: 0x1111,
            orchestrator_node: 0x2222,
        };
        let new = || Box::new(AccumDaemon { total: 0 }) as Box<dyn MeshDaemon>;
        let config = DaemonHostConfig::default();
        handler
            .restore_snapshot(context, kp.clone(), new, config)
            .unwrap();
        let part = |position: u64, payload_len: usize, index: u32| EventPart {
            position,
            payload_len: payload_len as u32,
            index,
            link: make_event(0xA, position).link,
            received_at: 0,
            bytes: Bytes::from(vec![
                index as u8;
                PART.min(payload_len - index as usize * PART)
            ]),
        };
        let len = 2 * PART + 1;
        let send = |part| handler.replay_part(origin, part);
        assert!(matches!(
            send(part(2, len, 2)),
            Ok(PartOutcome::Kept { .. })
        ));
        assert_eq!(send(part(2, len, 2)), Ok(PartOutcome::Ignored), "a repeat");
        assert!(send(part(2, len + 1, 1)).is_err(), "of another event");
        let mut long = part(2, len, 1);
        long.bytes = Bytes::from(vec![0; PART + 1]);
        assert!(send(long).is_err(), "too long");
        send(part(2, len, 0)).unwrap();
        // The one before it is still missing.
        assert_eq!(send(part(2, len, 1)), Ok(PartOutcome::Replayed(0)));
        assert_eq!(send(part(2, len, 1)), Ok(PartOutcome::Ignored));
        let first = MoveEntry::Event(make_event(0xA, 1));
        assert_eq!(handler.replay_from(origin, 1, vec![first]), Ok(2));
        assert_eq!(send(part(2, len, 1)), Ok(PartOutcome::Ignored));
        {
            let state = handler.migrations.get(&origin).unwrap();
            assert_eq!(state.lock().pending_bytes, 0, "nothing is held any more");
        }

        // Events that are begun count in full.
        let most = MAX_PENDING_BUFFER_BYTES;
        assert!(send(part(4, most, 0)).is_ok());
        let full = send(part(5, len, 0)).unwrap_err();
        assert!(matches!(full, MigrationError::BufferFull { .. }), "{full}");
        // The source has stopped its copy, so this one is not an orphan.
        assert!(handler.abandon_orphans(Duration::ZERO).is_empty());
        handler.activate(origin).unwrap();
        assert_eq!(
            send(part(4, most, 1)),
            Ok(PartOutcome::Ignored),
            "it is live"
        );
    }

    /// The migration subprotocol is wire-driven: any peer that can
    /// address migration traffic to this node can ship a stream of
    /// non-contiguous CausalEvents that skip `replayed_through + 1`
    /// indefinitely. Without a cap, `pending_events` would grow
    /// without bound until OOM. Post-fix the per-daemon byte cap
    /// surfaces as a typed `BufferFull` error and `pending_events`
    /// stays bounded.
    #[test]
    fn buffer_event_rejects_oversize_pending_with_buffer_full() {
        use bytes::Bytes;
        let reg = Arc::new(DaemonRegistry::new());
        let handler = MigrationTargetHandler::new(reg.clone());
        let kp = EntityKeypair::generate();
        let origin = kp.origin_hash();
        let snapshot = make_snapshot(&kp, 0, 0);
        handler
            .restore_snapshot(
                RestoreContext {
                    daemon_origin: origin,
                    snapshot: &snapshot,
                    source_node: 0x1111,
                    orchestrator_node: 0x2222,
                },
                kp.clone(),
                || Box::new(AccumDaemon { total: 0 }),
                DaemonHostConfig::default(),
            )
            .unwrap();

        // Each event carries ~1 MiB of payload; 64 events would just
        // hit the 64 MiB cap. Skip seq=1 so nothing drains. Insert 70.
        let payload = Bytes::from(vec![0u8; 1024 * 1024]);
        let mut last_ok = 0u64;
        let mut hit_full = false;
        for seq in 2..=80 {
            let ev = CausalEvent {
                link: CausalLink {
                    origin_hash: 0xBBBB,
                    horizon_encoded: 0,
                    sequence: seq,
                    parent_hash: 0,
                },
                payload: payload.clone(),
                received_at: 0,
            };
            match handler.buffer_event(origin, ev) {
                Ok(_) => last_ok = seq,
                Err(MigrationError::BufferFull { .. }) => {
                    hit_full = true;
                    break;
                }
                Err(other) => panic!("unexpected error: {:?}", other),
            }
        }
        assert!(hit_full, "expected BufferFull before exhausting 70 inserts");
        assert!(
            last_ok < 80,
            "cap should have rejected before all 70 inserts landed",
        );
    }

    #[test]
    fn test_out_of_order_buffering() {
        let reg = Arc::new(DaemonRegistry::new());
        let handler = MigrationTargetHandler::new(reg.clone());
        let kp = EntityKeypair::generate();
        let origin = kp.origin_hash();

        let snapshot = make_snapshot(&kp, 0, 0);

        handler
            .restore_snapshot(
                RestoreContext {
                    daemon_origin: origin,
                    snapshot: &snapshot,
                    source_node: 0x1111,
                    orchestrator_node: 0x2222,
                },
                kp.clone(),
                || Box::new(AccumDaemon { total: 0 }),
                DaemonHostConfig::default(),
            )
            .unwrap();

        // Buffer events out of order
        handler.buffer_event(origin, make_event(0xBBBB, 3)).unwrap();
        handler.buffer_event(origin, make_event(0xBBBB, 1)).unwrap();
        handler.buffer_event(origin, make_event(0xBBBB, 2)).unwrap();

        // After buffering 1, 2, 3 should all be replayed in order
        assert_eq!(handler.replayed_through(origin), Some(3));
    }

    /// `buffer_event` must reject events once `activate()` has
    /// flipped the migration to `Cutover`. Pre-fix the call would
    /// insert the late event into `pending_events` and `drain_pending`
    /// would re-deliver it through the daemon registry — duplicate
    /// execution alongside the post-cutover normal-path delivery of
    /// the same sequence. The fix returns `Ok(false)` (the same
    /// surface as a missing migration entry), telling the caller to
    /// treat the event as already-handled.
    /// `replay_events` had no phase guard, so a wire-level retry of
    /// a `BufferedEvents` packet arriving after `activate()` flipped
    /// the migration to `Cutover` would rewind phase to `Replay` and
    /// re-open the duplicate-delivery window that
    /// `buffer_event_rejects_post_cutover_events` was protecting.
    /// Post-fix the call is a no-op that returns the recorded
    /// `replayed_through` so the source treats the retried payload
    /// as already-handled.
    #[test]
    fn replay_events_no_op_after_cutover() {
        let reg = Arc::new(DaemonRegistry::new());
        let handler = MigrationTargetHandler::new(reg.clone());
        let kp = EntityKeypair::generate();
        let origin = kp.origin_hash();

        let snapshot = make_snapshot(&kp, 5, 5);
        handler
            .restore_snapshot(
                RestoreContext {
                    daemon_origin: origin,
                    snapshot: &snapshot,
                    source_node: 0x1111,
                    orchestrator_node: 0x2222,
                },
                kp.clone(),
                || Box::new(AccumDaemon { total: 0 }),
                DaemonHostConfig::default(),
            )
            .unwrap();

        handler.activate(origin).unwrap();
        let replayed_at_cutover = handler.replayed_through(origin).unwrap();

        // Wire-retried BufferedEvents arrive after cutover. Pre-fix
        // this rewound phase to Replay; post-fix it is a no-op
        // returning the recorded cursor.
        let result = handler
            .replay_events(origin, vec![make_event(0xBBBB, replayed_at_cutover + 1)])
            .unwrap();
        assert_eq!(result, replayed_at_cutover);
        assert_eq!(handler.phase(origin), Some(MigrationPhase::Cutover));
    }

    #[test]
    fn buffer_event_rejects_post_cutover_events() {
        let reg = Arc::new(DaemonRegistry::new());
        let handler = MigrationTargetHandler::new(reg.clone());
        let kp = EntityKeypair::generate();
        let origin = kp.origin_hash();

        let snapshot = make_snapshot(&kp, 5, 5);

        handler
            .restore_snapshot(
                RestoreContext {
                    daemon_origin: origin,
                    snapshot: &snapshot,
                    source_node: 0x1111,
                    orchestrator_node: 0x2222,
                },
                kp.clone(),
                || Box::new(AccumDaemon { total: 0 }),
                DaemonHostConfig::default(),
            )
            .unwrap();

        // Activate flips phase to Cutover; the daemon is now driven
        // by the normal delivery path, not migration buffering.
        handler.activate(origin).unwrap();
        assert_eq!(handler.phase(origin), Some(MigrationPhase::Cutover));
        let replayed_at_cutover = handler.replayed_through(origin).unwrap();

        // A late migration-path event arriving after cutover MUST
        // NOT be buffered — that would double-deliver against the
        // normal-path delivery for the same sequence.
        let accepted = handler
            .buffer_event(origin, make_event(0xBBBB, replayed_at_cutover + 1))
            .unwrap();
        assert!(
            !accepted,
            "buffer_event must reject post-cutover events to avoid duplicate delivery",
        );
        // Replayed cursor must not have advanced — the event was
        // dropped, not consumed.
        assert_eq!(
            handler.replayed_through(origin),
            Some(replayed_at_cutover),
            "replayed_through must not advance from a rejected post-cutover event",
        );
    }

    /// Companion to `buffer_event_rejects_post_cutover_events`: once
    /// `complete()` has run, the migration entry is removed from
    /// `self.migrations` (rather than transitioned to `Complete`),
    /// so the `migrations.get` miss is the rejection path. Pin that
    /// `buffer_event` returns `Ok(false)` and never resurrects the
    /// removed entry. If a future refactor switches `complete()` to
    /// keep the entry around with `MigrationPhase::Complete`, this
    /// test surfaces the regression by failing — the caller then
    /// owes a phase check matching the new shape.
    #[test]
    fn buffer_event_rejects_after_complete() {
        let reg = Arc::new(DaemonRegistry::new());
        let handler = MigrationTargetHandler::new(reg.clone());
        let kp = EntityKeypair::generate();
        let origin = kp.origin_hash();

        let snapshot = make_snapshot(&kp, 5, 5);

        handler
            .restore_snapshot(
                RestoreContext {
                    daemon_origin: origin,
                    snapshot: &snapshot,
                    source_node: 0x1111,
                    orchestrator_node: 0x2222,
                },
                kp.clone(),
                || Box::new(AccumDaemon { total: 0 }),
                DaemonHostConfig::default(),
            )
            .unwrap();

        // Drive the migration to fully completed.
        handler.activate(origin).unwrap();
        handler.complete(origin).unwrap();
        assert!(
            !handler.is_migrating(origin),
            "complete() must remove the migration entry from `migrations`",
        );

        // A post-complete `buffer_event` must not resurrect the
        // entry or re-deliver through the registry.
        let accepted = handler
            .buffer_event(origin, make_event(0xBBBB, 99))
            .unwrap();
        assert!(
            !accepted,
            "buffer_event after complete() must return Ok(false)",
        );
        assert!(
            !handler.is_migrating(origin),
            "buffer_event must not resurrect the migration entry post-complete",
        );
    }

    #[test]
    fn test_activate_and_complete() {
        let reg = Arc::new(DaemonRegistry::new());
        let handler = MigrationTargetHandler::new(reg.clone());
        let kp = EntityKeypair::generate();
        let origin = kp.origin_hash();

        let snapshot = make_snapshot(&kp, 0, 0);

        handler
            .restore_snapshot(
                RestoreContext {
                    daemon_origin: origin,
                    snapshot: &snapshot,
                    source_node: 0x1111,
                    orchestrator_node: 0x2222,
                },
                kp.clone(),
                || Box::new(AccumDaemon { total: 0 }),
                DaemonHostConfig::default(),
            )
            .unwrap();

        handler.activate(origin).unwrap();
        assert_eq!(handler.phase(origin), Some(MigrationPhase::Cutover));

        handler.complete(origin).unwrap();
        assert!(!handler.is_migrating(origin));
        assert!(reg.contains(origin)); // daemon still registered (authoritative)
    }

    #[test]
    fn test_abort() {
        let reg = Arc::new(DaemonRegistry::new());
        let handler = MigrationTargetHandler::new(reg.clone());
        let kp = EntityKeypair::generate();
        let origin = kp.origin_hash();

        let snapshot = make_snapshot(&kp, 0, 0);

        handler
            .restore_snapshot(
                RestoreContext {
                    daemon_origin: origin,
                    snapshot: &snapshot,
                    source_node: 0x1111,
                    orchestrator_node: 0x2222,
                },
                kp.clone(),
                || Box::new(AccumDaemon { total: 0 }),
                DaemonHostConfig::default(),
            )
            .unwrap();

        handler.abort(origin).unwrap();
        assert!(!handler.is_migrating(origin));
        assert!(!reg.contains(origin)); // daemon unregistered on abort
    }

    /// Regression: `abort` must clear the `completed`
    /// idempotency record in addition to removing the active
    /// migration entry. Pre-fix only `migrations.remove` ran;
    /// a daemon that had been completed and was THEN aborted
    /// (e.g. an explicit operator abort after a successful
    /// migration before `forget_completed` clearance arrived)
    /// left the `completed` entry in place forever, since the
    /// only other clearance path keys off a successful source
    /// cleanup that never reaches an aborted migration. Per
    /// the audit (#141) this was a minor unbounded leak — one
    /// `CompletedTargetState` per affected daemon, accumulating
    /// indefinitely.
    /// A daemon that migrated in long ago leaves no record behind; one that
    /// just did is still there for a retried `ActivateTarget`.
    #[test]
    fn completed_records_expire() {
        let reg = Arc::new(DaemonRegistry::new());
        let handler = MigrationTargetHandler::new(reg);
        let migrate_in = || {
            let kp = EntityKeypair::generate();
            let origin = kp.origin_hash();
            let snapshot = make_snapshot(&kp, 0, 0);
            handler
                .restore_snapshot(
                    RestoreContext {
                        daemon_origin: origin,
                        snapshot: &snapshot,
                        source_node: 0x1111,
                        orchestrator_node: 0x2222,
                    },
                    kp.clone(),
                    || Box::new(AccumDaemon { total: 0 }),
                    DaemonHostConfig::default(),
                )
                .unwrap();
            handler.complete(origin).unwrap();
            origin
        };
        let old = migrate_in();
        let recent = migrate_in();
        // `Instant` may not reach an hour back on a host just booted.
        let Some(long_ago) = Instant::now().checked_sub(COMPLETED_RECORD_TTL) else {
            return;
        };
        handler.completed.get_mut(&old).unwrap().completed_at = long_ago;

        let new = migrate_in();
        assert!(!handler.completed.contains_key(&old));
        assert!(handler.activate(recent).is_ok());
        assert!(handler.activate(new).is_ok());
    }

    #[test]
    fn abort_clears_completed_idempotency_record() {
        let reg = Arc::new(DaemonRegistry::new());
        let handler = MigrationTargetHandler::new(reg.clone());
        let kp = EntityKeypair::generate();
        let origin = kp.origin_hash();

        let snapshot = make_snapshot(&kp, 0, 0);

        // Restore + complete → entry lives in `completed`.
        handler
            .restore_snapshot(
                RestoreContext {
                    daemon_origin: origin,
                    snapshot: &snapshot,
                    source_node: 0x1111,
                    orchestrator_node: 0x2222,
                },
                kp.clone(),
                || Box::new(AccumDaemon { total: 0 }),
                DaemonHostConfig::default(),
            )
            .unwrap();
        handler.complete(origin).unwrap();

        // Sanity: the completed record exists before abort.
        assert!(
            handler.completed.contains_key(&origin),
            "precondition: completed record must exist after complete()"
        );

        // Abort must clear it.
        handler.abort(origin).unwrap();
        assert!(
            !handler.completed.contains_key(&origin),
            "regression: abort must clear the completed idempotency \
             record. Pre-fix the entry leaked indefinitely — the only \
             other clearance path (forget_completed) keys off a source \
             cleanup that never arrives for aborted migrations."
        );
    }

    #[test]
    fn test_regression_activate_target_idempotent_after_ack_loss() {
        // Regression: `complete()` used to remove state eagerly and the
        // target ack was sent BEFORE the idempotency record existed. A
        // retried `ActivateTarget` after a lost `ActivateAck` would hit
        // `DaemonNotFound` on `activate()`, wedging the orchestrator.
        //
        // Fix: `complete()` moves state into a `completed` index; a
        // retried `activate()` looks the completion up and returns the
        // same `replayed_through`.
        let reg = Arc::new(DaemonRegistry::new());
        let handler = MigrationTargetHandler::new(reg);
        let kp = EntityKeypair::generate();
        let origin = kp.origin_hash();
        let snapshot = make_snapshot(&kp, 0, 0);

        handler
            .restore_snapshot(
                RestoreContext {
                    daemon_origin: origin,
                    snapshot: &snapshot,
                    source_node: 0x1111,
                    orchestrator_node: 0x2222,
                },
                kp.clone(),
                || Box::new(AccumDaemon { total: 0 }),
                DaemonHostConfig::default(),
            )
            .unwrap();

        let first_seq = handler.activate(origin).unwrap();
        handler.complete(origin).unwrap();

        // Simulate the orchestrator's retry: ActivateTarget arrives again.
        // Must return the same replayed_through, and complete() must be
        // a no-op — not a DaemonNotFound error.
        let retry_seq = handler.activate(origin).unwrap();
        assert_eq!(
            retry_seq, first_seq,
            "retried activate() must return the originally-activated seq"
        );
        handler
            .complete(origin)
            .expect("repeated complete() must no-op, not error");

        // Recorded orchestrator is still queryable via the completed record.
        assert_eq!(handler.orchestrator_node(origin), Some(0x2222));
    }

    #[test]
    fn test_regression_activate_prefers_active_over_completed() {
        // Regression: `activate()` used to consult the `completed` index
        // first and returned stale `replayed_through` from a prior
        // migration. A new active migration for the same daemon_origin
        // (e.g., migrated back later) would skip cutover and report a
        // wrong sequence number.
        //
        // Fix: active migrations always take precedence over completed
        // records for the same origin.
        let reg = Arc::new(DaemonRegistry::new());
        let handler = MigrationTargetHandler::new(reg.clone());
        let kp = EntityKeypair::generate();
        let origin = kp.origin_hash();

        // First migration: through_seq = 10.
        let snap1 = make_snapshot(&kp, 10, 42);
        handler
            .restore_snapshot(
                RestoreContext {
                    daemon_origin: origin,
                    snapshot: &snap1,
                    source_node: 0x1111,
                    orchestrator_node: 0x2222,
                },
                kp.clone(),
                || Box::new(AccumDaemon { total: 0 }),
                DaemonHostConfig::default(),
            )
            .unwrap();
        handler.activate(origin).unwrap();
        handler.complete(origin).unwrap();

        // Simulate the daemon migrating away: unregister from the local
        // DaemonRegistry so the restore of the second migration can
        // re-register it (mirrors what `complete()` would do on the
        // source side in production).
        reg.unregister(origin).unwrap();

        // Second migration for the SAME origin (e.g., migrated away then
        // back), with a later through_seq = 100.
        let snap2 = make_snapshot(&kp, 100, 42);
        handler
            .restore_snapshot(
                RestoreContext {
                    daemon_origin: origin,
                    snapshot: &snap2,
                    source_node: 0x3333,
                    orchestrator_node: 0x4444,
                },
                kp.clone(),
                || Box::new(AccumDaemon { total: 0 }),
                DaemonHostConfig::default(),
            )
            .unwrap();

        let seq = handler.activate(origin).unwrap();
        assert_eq!(
            seq, 100,
            "activate() must reflect the NEW active migration, not the old completed one"
        );
        assert_eq!(
            handler.phase(origin),
            Some(MigrationPhase::Cutover),
            "new active migration must transition to Cutover"
        );
    }

    #[test]
    fn test_regression_complete_prefers_active_over_completed() {
        // Regression: `complete()` returned `Ok(())` early when a
        // completed record already existed, even if an active migration
        // for the same origin was in-flight. That left the new migration
        // stuck in its pre-cutover phase and its state unmoved to the
        // idempotency index.
        //
        // Fix: complete() finalizes the active migration if one exists;
        // only no-ops when NO active migration is present.
        let reg = Arc::new(DaemonRegistry::new());
        let handler = MigrationTargetHandler::new(reg.clone());
        let kp = EntityKeypair::generate();
        let origin = kp.origin_hash();

        let snap1 = make_snapshot(&kp, 10, 42);
        handler
            .restore_snapshot(
                RestoreContext {
                    daemon_origin: origin,
                    snapshot: &snap1,
                    source_node: 0x1111,
                    orchestrator_node: 0x2222,
                },
                kp.clone(),
                || Box::new(AccumDaemon { total: 0 }),
                DaemonHostConfig::default(),
            )
            .unwrap();
        handler.activate(origin).unwrap();
        handler.complete(origin).unwrap();

        // Simulate migrate-away before the second migration arrives.
        reg.unregister(origin).unwrap();

        // Second migration for the same origin.
        let snap2 = make_snapshot(&kp, 100, 42);
        handler
            .restore_snapshot(
                RestoreContext {
                    daemon_origin: origin,
                    snapshot: &snap2,
                    source_node: 0x3333,
                    orchestrator_node: 0x4444,
                },
                kp.clone(),
                || Box::new(AccumDaemon { total: 0 }),
                DaemonHostConfig::default(),
            )
            .unwrap();
        assert!(handler.is_migrating(origin));

        handler.activate(origin).unwrap();
        // complete() must actually finalize the new migration, not
        // short-circuit because a completed record from the prior one
        // exists.
        handler.complete(origin).unwrap();
        assert!(
            !handler.is_migrating(origin),
            "complete() must move the new migration to the completed index"
        );
        assert_eq!(
            handler.orchestrator_node(origin),
            Some(0x4444),
            "completed record must reflect the second (new) orchestrator"
        );
    }

    #[test]
    fn test_regression_complete_activate_no_intermediate_gap() {
        // Regression: `complete()` removed from `migrations` BEFORE
        // inserting into `completed`. A concurrent `activate()` retry
        // landing in the gap would observe neither map and return
        // `DaemonNotFound`, breaking the idempotency contract that
        // `activate()` documents.
        //
        // The race window is sub-microsecond, so the test is structured
        // as continuous mutual stress: a long-lived observer thread
        // spin-loops calling `activate()` while the main thread cycles
        // through many `restore → activate → complete` rounds. Tight
        // atomic-flag handshakes (rather than a `Barrier`) keep the
        // threads aligned closely enough to land observer probes inside
        // the gap. With the bug, this hits `DaemonNotFound` reliably.
        // With the fix, it never does.
        use std::collections::HashSet;
        use std::sync::atomic::{AtomicU64, Ordering};
        use std::thread;

        const TRIALS: u32 = 2_000;
        const STOP: u64 = u64::MAX;

        let reg = Arc::new(DaemonRegistry::new());
        let handler = Arc::new(MigrationTargetHandler::new(reg.clone()));

        // Observer is signaled by writing the current trial's origin
        // into `current_origin`; `STOP` ends the observer. The observer
        // reports any DaemonNotFound it sees via `gap_seen`.
        let current_origin = Arc::new(AtomicU64::new(0));
        let gap_seen = Arc::new(AtomicU64::new(0));

        let h_observer = handler.clone();
        let origin_observer = current_origin.clone();
        let gap_observer = gap_seen.clone();
        let observer = thread::spawn(move || loop {
            let origin = origin_observer.load(Ordering::Acquire);
            if origin == STOP {
                return;
            }
            if origin == 0 {
                std::hint::spin_loop();
                continue;
            }
            match h_observer.activate(origin) {
                Ok(_) => {}
                Err(MigrationError::DaemonNotFound(o)) => {
                    gap_observer.store(o, Ordering::Release);
                    return;
                }
                Err(_) => {}
            }
        });

        // Track origins we've already used so a 32-bit `origin_hash`
        // collision doesn't trip `restore_snapshot` (the daemon
        // registry rejects re-registration of an already-registered
        // origin since we deliberately do NOT unregister between
        // trials). The birthday probability of a collision over
        // 2_000 trials of a 32-bit space is ~5e-4, so without this
        // guard the test would hang on the unwrap a small fraction
        // of the time.
        let mut seen_origins: HashSet<u64> = HashSet::with_capacity(TRIALS as usize);

        for _ in 0..TRIALS {
            if gap_seen.load(Ordering::Acquire) != 0 {
                break;
            }
            let kp = EntityKeypair::generate();
            let origin = kp.origin_hash();
            // Skip the reserved sentinels and any origin already used
            // by a prior trial.
            if origin == 0 || origin == STOP || !seen_origins.insert(origin) {
                continue;
            }
            let snapshot = make_snapshot(&kp, 5, 0);
            handler
                .restore_snapshot(
                    RestoreContext {
                        daemon_origin: origin,
                        snapshot: &snapshot,
                        source_node: 0x1111,
                        orchestrator_node: 0x2222,
                    },
                    kp.clone(),
                    || Box::new(AccumDaemon { total: 0 }),
                    DaemonHostConfig::default(),
                )
                .unwrap();
            handler.activate(origin).unwrap();

            // Hand the origin to the observer, then race complete()
            // against its activate() spin-loop. We deliberately do NOT
            // call `forget_completed` / `unregister` between trials:
            // doing so would let the observer race and read a forgotten
            // origin (test artifact, not a production bug). Each trial
            // uses a fresh origin so accumulation is bounded by TRIALS.
            current_origin.store(origin, Ordering::Release);
            handler.complete(origin).unwrap();
            current_origin.store(0, Ordering::Release);
        }

        current_origin.store(STOP, Ordering::Release);
        observer.join().unwrap();

        let gap = gap_seen.load(Ordering::Acquire);
        assert_eq!(
            gap, 0,
            "concurrent activate() observed a DaemonNotFound gap during complete() \
             for origin {gap:#x} — the migration was unobservable in both \
             `migrations` and `completed`"
        );
    }

    #[test]
    fn test_regression_complete_abort_no_inconsistent_state() {
        // Regression: an earlier version of the `complete()` ordering
        // fix did `completed.insert(...)` followed by
        // `migrations.remove(...)` outside any shared guard. A
        // concurrent `abort()` racing in between would observe
        // `migrations` still occupied (from before the insert step
        // released the shard) and unregister the daemon — leaving
        // `completed` with an idempotency record for an origin that
        // is no longer present in the registry. A subsequent
        // `activate()` retry would then resolve happily through the
        // completed record while routing pointed at a daemon that
        // had been silently torn down.
        //
        // The fix takes a write entry on `migrations` and holds it
        // across both `completed.insert` and the migrations remove.
        // With the entry held, `abort()`'s `migrations.remove()`
        // serializes after us and finds nothing, so it never reaches
        // its `unregister` branch. This test stresses the race and
        // asserts the invariant: `completed.contains(origin)` implies
        // `daemon_registry.contains(origin)`.
        use std::collections::HashSet;
        use std::sync::Barrier;
        use std::thread;

        const TRIALS: u32 = 1_000;

        let reg = Arc::new(DaemonRegistry::new());
        let handler = Arc::new(MigrationTargetHandler::new(reg.clone()));
        let mut seen_origins: HashSet<u64> = HashSet::with_capacity(TRIALS as usize);

        for _ in 0..TRIALS {
            let kp = EntityKeypair::generate();
            let origin = kp.origin_hash();
            if origin == 0 || !seen_origins.insert(origin) {
                continue;
            }
            let snapshot = make_snapshot(&kp, 5, 0);
            handler
                .restore_snapshot(
                    RestoreContext {
                        daemon_origin: origin,
                        snapshot: &snapshot,
                        source_node: 0x1111,
                        orchestrator_node: 0x2222,
                    },
                    kp.clone(),
                    || Box::new(AccumDaemon { total: 0 }),
                    DaemonHostConfig::default(),
                )
                .unwrap();
            handler.activate(origin).unwrap();

            let barrier = Arc::new(Barrier::new(2));

            let h_complete = handler.clone();
            let b_complete = barrier.clone();
            let completer = thread::spawn(move || {
                b_complete.wait();
                let _ = h_complete.complete(origin);
            });

            let h_abort = handler.clone();
            let b_abort = barrier.clone();
            let aborter = thread::spawn(move || {
                b_abort.wait();
                let _ = h_abort.abort(origin);
            });

            completer.join().unwrap();
            aborter.join().unwrap();

            // Invariant: if a completed record exists for this origin,
            // the daemon must still be registered. Bug allowed the
            // opposite — completed.insert wins, abort.unregister wins,
            // resulting in a "completed" record for an unregistered
            // daemon.
            if handler.orchestrator_node(origin).is_some() {
                assert!(
                    reg.contains(origin),
                    "complete() promoted origin {origin:#x} to authoritative \
                     while a concurrent abort() unregistered it — \
                     completed-record-without-registered-daemon is the bug \
                     this test is pinning"
                );
            }
        }
    }

    /// A daemon whose `process()` fails on event N of M during
    /// `replay_events` would, pre-fix, lose every event with seq > N
    /// permanently — `drain_pending` removed all M events from
    /// `pending_events` upstream of the delivery loop, and the `?`
    /// early-return on the failure left the undelivered tail in the
    /// local `to_replay` Vec which then dropped on function exit.
    /// `replayed_through` was also left at its pre-batch value, so a
    /// retry replayed the prefix again (re-incrementing the daemon's
    /// counters) but never reached the failed event again.
    ///
    /// Post-fix: a mid-batch failure advances `replayed_through` past
    /// the events that did land, restores the undelivered tail
    /// (including the failed event itself) into `pending_events`, and
    /// returns the error. A subsequent `replay_events` /
    /// `buffer_event` / `activate` triggers another `drain_pending`
    /// that picks up exactly where the previous one stopped.
    #[test]
    fn drain_pending_restores_undelivered_tail_on_mid_batch_failure() {
        use std::sync::atomic::{AtomicU64, Ordering};

        // Daemon that fails on the Nth `process` call (1-indexed).
        struct FailOnNth {
            count: Arc<AtomicU64>,
            fail_at: u64,
            state: u64,
        }
        impl MeshDaemon for FailOnNth {
            fn name(&self) -> &str {
                "fail-on-nth"
            }
            fn requirements(&self) -> CapabilityFilter {
                CapabilityFilter::default()
            }
            fn process(&mut self, _event: &CausalEvent) -> Result<Vec<Bytes>, DaemonError> {
                let n = self.count.fetch_add(1, Ordering::SeqCst) + 1;
                if n == self.fail_at {
                    return Err(DaemonError::ProcessFailed("simulated".into()));
                }
                self.state += 1;
                Ok(vec![])
            }
            fn snapshot(&self) -> Option<Bytes> {
                Some(Bytes::from(self.state.to_le_bytes().to_vec()))
            }
            fn restore(&mut self, state: Bytes) -> Result<(), DaemonError> {
                if state.len() != 8 {
                    return Err(DaemonError::RestoreFailed("bad size".into()));
                }
                self.state = u64::from_le_bytes(state[..8].try_into().unwrap());
                Ok(())
            }
        }

        let reg = Arc::new(DaemonRegistry::new());
        let handler = MigrationTargetHandler::new(reg.clone());
        let kp = EntityKeypair::generate();
        let origin = kp.origin_hash();
        let snapshot = make_snapshot(&kp, 0, 0);
        let count = Arc::new(AtomicU64::new(0));

        // Fail on the 3rd process() call — events at seq 1, 2 should
        // land; seq 3 fails; seq 4, 5 should be retained for retry.
        let count_for_factory = count.clone();
        handler
            .restore_snapshot(
                RestoreContext {
                    daemon_origin: origin,
                    snapshot: &snapshot,
                    source_node: 0x1111,
                    orchestrator_node: 0x2222,
                },
                kp.clone(),
                move || {
                    Box::new(FailOnNth {
                        count: count_for_factory.clone(),
                        fail_at: 3,
                        state: 0,
                    })
                },
                DaemonHostConfig::default(),
            )
            .unwrap();

        let events = vec![
            make_event(0xBBBB, 1),
            make_event(0xBBBB, 2),
            make_event(0xBBBB, 3),
            make_event(0xBBBB, 4),
            make_event(0xBBBB, 5),
        ];

        // First replay: should fail mid-batch on event 3.
        let err = handler.replay_events(origin, events).unwrap_err();
        assert!(
            err.to_string().contains("simulated"),
            "expected the simulated process() failure, got: {err}"
        );

        // Pre-fix this would be 0 (no advance) and events 4, 5 would
        // be gone. Post-fix: advanced past 1, 2 — the prefix that
        // actually landed.
        assert_eq!(
            handler.replayed_through(origin),
            Some(2),
            "replayed_through must advance past the events that did \
             land before the failure"
        );

        // Confirm 3 process() calls happened (1 OK, 2 OK, 3 fail).
        assert_eq!(count.load(Ordering::SeqCst), 3);

        // Second drain — issue an empty `replay_events` to retrigger
        // drain_pending. Pre-fix this would be a no-op because
        // pending_events was empty; post-fix events 3, 4, 5 are
        // still there and replay resumes from seq 3.
        //
        // Reset the failure counter so the daemon now succeeds on
        // every call. (This simulates the operator clearing whatever
        // transient condition caused the original failure.)
        count.store(100, Ordering::SeqCst); // > fail_at, never matches

        let replayed = handler.replay_events(origin, vec![]).unwrap();
        assert_eq!(
            replayed, 5,
            "second drain must replay seq 3, 4, 5 — pre-fix these were \
             permanently lost when the first batch errored"
        );
        assert_eq!(handler.replayed_through(origin), Some(5));

        // Second drain must NOT redeliver the prefix that already
        // landed on the first drain. The daemon's `process()` call
        // count tracks every entry; with the prefix-skip invariant
        // the total should be:
        //   first drain  : 1, 2 (OK), 3 (fail)        →  3 calls
        //   second drain : 3, 4, 5 (OK)               →  3 calls
        //   total                                     →  6 calls
        // If the prefix were redelivered, we'd see 8 (1, 2 again
        // before 3, 4, 5). The pre-`count.store(100, …)` value of
        // 3 is the count after first drain; the post-second-drain
        // value should advance by exactly 3, not 5.
        //
        // The store-to-100 is needed so the daemon stops failing
        // — the assertion compares `count - 100` (what advanced
        // during the second drain) against the expected 3.
        let total_after_second = count.load(Ordering::SeqCst);
        let second_drain_calls = total_after_second.saturating_sub(100);
        assert_eq!(
            second_drain_calls, 3,
            "second drain processed {second_drain_calls} events; expected 3 \
             (seq 3, 4, 5). Anything more means the already-delivered \
             prefix (seq 1, 2) was redelivered — duplicate-delivery hazard"
        );
    }

    /// Regression: `activate` must not flip `MigrationPhase::Cutover`
    /// until `drain_pending` actually succeeds. Pre-fix, the phase was
    /// flipped before drain ran — a mid-batch delivery failure left
    /// the state in `Cutover` with the undelivered tail restored to
    /// `pending_events`. Both `buffer_event` and `replay_events`
    /// reject in `Cutover`, so any *new* source-side event arriving
    /// in the gap between the failed activate and the eventual retry
    /// was silently dropped on arrival, never absorbed into pending.
    ///
    /// Post-fix: a failed activate leaves the state in `Replay`, so
    /// late-arriving wire events still flow into `pending_events` and
    /// the next activate retry drains them all.
    #[test]
    fn activate_keeps_replay_phase_on_drain_failure() {
        use std::sync::atomic::{AtomicBool, Ordering};

        // Daemon that fails until `ok` is flipped to true. Lets the
        // test arrange "drain fails, then we add more events, then
        // drain succeeds" deterministically.
        struct FailUntilFlipped {
            ok: Arc<AtomicBool>,
            state: u64,
        }
        impl MeshDaemon for FailUntilFlipped {
            fn name(&self) -> &str {
                "fail-until-flipped"
            }
            fn requirements(&self) -> CapabilityFilter {
                CapabilityFilter::default()
            }
            fn process(&mut self, _event: &CausalEvent) -> Result<Vec<Bytes>, DaemonError> {
                if !self.ok.load(Ordering::SeqCst) {
                    return Err(DaemonError::ProcessFailed("blocked".into()));
                }
                self.state += 1;
                Ok(vec![])
            }
            fn snapshot(&self) -> Option<Bytes> {
                Some(Bytes::from(self.state.to_le_bytes().to_vec()))
            }
            fn restore(&mut self, state: Bytes) -> Result<(), DaemonError> {
                self.state = u64::from_le_bytes(state[..8].try_into().unwrap());
                Ok(())
            }
        }

        let reg = Arc::new(DaemonRegistry::new());
        let handler = MigrationTargetHandler::new(reg.clone());
        let kp = EntityKeypair::generate();
        let origin = kp.origin_hash();
        let snapshot = make_snapshot(&kp, 0, 0);
        let ok = Arc::new(AtomicBool::new(false));

        let ok_for_factory = ok.clone();
        handler
            .restore_snapshot(
                RestoreContext {
                    daemon_origin: origin,
                    snapshot: &snapshot,
                    source_node: 0x1111,
                    orchestrator_node: 0x2222,
                },
                kp.clone(),
                move || {
                    Box::new(FailUntilFlipped {
                        ok: ok_for_factory.clone(),
                        state: 0,
                    })
                },
                DaemonHostConfig::default(),
            )
            .unwrap();

        // Seed pending with contiguous seq 1..=3. Daemon is still in
        // fail mode, so every buffer_event triggers drain → fail.
        for seq in 1..=3 {
            let _ = handler.buffer_event(origin, make_event(0xBBBB, seq));
        }
        assert_eq!(handler.replayed_through(origin), Some(0));

        // Activate while daemon still fails — drain fails mid-batch.
        let err = handler.activate(origin).unwrap_err();
        assert!(
            err.to_string().contains("blocked"),
            "expected the simulated process() failure, got: {err}"
        );
        // Pre-fix the phase was flipped to Cutover before drain ran;
        // post-fix it stays in Replay because activate sets Cutover
        // only on a successful drain. We verify the post-fix invariant
        // through behaviour, not by reading state.phase directly:
        // a NEW buffer_event in this window must reach pending_events
        // (Cutover would have returned Ok(false), silently dropping
        // the event before insert).
        //
        // `buffer_event` may surface the same blocked-daemon error
        // because its own drain still runs and still fails; what we
        // care about is whether `try_insert_pending` ran (which the
        // pre-fix Cutover branch skipped). The retry below proves it
        // by drainING through seq 4 on the post-fix path and only
        // through seq 3 on the pre-fix path.
        let late_event_result = handler.buffer_event(origin, make_event(0xBBBB, 4));
        match late_event_result {
            Ok(true) | Err(_) => { /* event was inserted; drain may or may not have failed */ }
            Ok(false) => panic!(
                "post-fix: buffer_event in the activate-failed window must NOT \
                 silently drop the event as Ok(false) — that is the Cutover-set-\
                 too-early bug this test pins"
            ),
        }

        // Flip the daemon to OK and retry activate. The drain now
        // succeeds and Cutover is finally set; replayed_through covers
        // every event including the late seq 4 that arrived after the
        // failed activate.
        ok.store(true, Ordering::SeqCst);
        let replayed = handler.activate(origin).expect("retry activate succeeds");
        assert_eq!(
            replayed, 4,
            "retried activate must drain the full tail (1..=4), \
             including the late seq 4 buffered after the first failure; \
             pre-fix this would be 3, with seq 4 silently lost",
        );
        assert_eq!(handler.replayed_through(origin), Some(4));
    }

    /// SUBP-05 review follow-up: the activation barrier is the contiguous
    /// frontier applied, not the highest sequence received. Events past a
    /// gap are not the daemon's state yet.
    #[test]
    fn a_deferred_activation_waits_for_a_gap_to_fill() {
        let reg = Arc::new(DaemonRegistry::new());
        let handler = MigrationTargetHandler::new(reg.clone());
        let kp = EntityKeypair::generate();
        let origin = kp.origin_hash();
        handler
            .restore_snapshot(
                RestoreContext {
                    daemon_origin: origin,
                    snapshot: &make_snapshot(&kp, 10, 42),
                    source_node: 0x1111,
                    orchestrator_node: 0x2222,
                },
                kp.clone(),
                || Box::new(AccumDaemon { total: 0 }),
                DaemonHostConfig::default(),
            )
            .unwrap();
        // The source's final frontier is 13.
        assert!(handler.defer_activation_unless_replayed(origin, 13));
        // 12 and 13 arrive while 11 is still in flight.
        handler
            .replay_events(origin, vec![make_event(0xBBBB, 12), make_event(0xBBBB, 13)])
            .unwrap();
        assert!(
            !handler.take_ready_activation(origin),
            "activation must not run across a gap"
        );
        handler
            .replay_events(origin, vec![make_event(0xBBBB, 11)])
            .unwrap();
        assert!(handler.take_ready_activation(origin));
        // Already applied: nothing to defer.
        assert!(!handler.defer_activation_unless_replayed(origin, 13));
    }
}
