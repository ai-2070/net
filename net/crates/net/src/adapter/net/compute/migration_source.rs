//! Source-side migration handler.
//!
//! Manages the source node's role in migration: taking a snapshot, executing
//! cutover (stop the daemon, send on what it processed since), and cleaning up
//! the daemon after the target is live.

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use dashmap::DashMap;
use parking_lot::Mutex;

use super::bindings::{MoveEntry, SubscriptionBinding};
use super::handover::{
    BringBack, Freeze, FrozenDaemon, HandoverStatus, Handovers, HeldCopy, Status, Thawed,
};
use super::large_log::FinalLog;
use super::large_moves::MoveRoom;
use super::large_snapshot::ChunkWriter;
use super::migration::{MigrationError, MigrationPhase};
use super::migration_target::SnapshotId;
use super::registry::DaemonRegistry;
use crate::adapter::net::channel::ChannelName;
use crate::adapter::net::state::snapshot::StateSnapshot;

/// What a target can replay, as the cutover says.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Replays {
    /// Events and changes of subscriptions.
    pub events: bool,
    /// Also events that are too large for one message.
    pub event_parts: bool,
    /// It answers questions about the handover ([`HandoverStatus`]), so the
    /// source can keep a frozen copy until the daemon is live there.
    pub reports: bool,
}

/// Whether it replays events, as targets did before they took large ones.
impl From<bool> for Replays {
    fn from(events: bool) -> Self {
        Self {
            events,
            event_parts: false,
            reports: false,
        }
    }
}

/// Per-daemon source-side migration state.
#[allow(dead_code)]
struct SourceMigrationState {
    daemon_origin: u64,
    target_node: u64,
    /// Node that initiated this migration. Replies (SnapshotReady,
    /// CleanupComplete) are routed here, not to the immediate wire hop
    /// — which, under future subprotocol relaying, may not be the
    /// orchestrator.
    orchestrator_node: u64,
    phase: MigrationPhase,
    /// How many events the daemon has processed since the snapshot.
    logged: Arc<AtomicUsize>,
    /// Those events, and the position of the last one, from the cutover on.
    final_events: Vec<MoveEntry>,
    final_log: Option<Arc<FinalLog>>,
    final_through: u64,
    /// The snapshot that it was sent with.
    snapshot: Option<SnapshotId>,
    /// Set when the cutover waits for the target to join channels.
    joining: Option<Joining>,
    started_at: Instant,
}

/// A cutover that waits for the target to join the channels which the daemon
/// has subscribed to since the snapshot.
struct Joining {
    since: Instant,
    /// The `replays` of the cutover.
    replays: Replays,
    /// The channels it was asked to join, by publisher, and whether it is
    /// done with each.
    asked: HashMap<(u64, ChannelName), bool>,
}

/// How long a cutover waits for that. A publisher that does not answer the
/// target must not keep the daemon from moving. The orchestrator repeats the
/// cutover meanwhile, which ends the wait if nothing else does.
const JOIN_WAIT: Duration = if cfg!(test) {
    Duration::from_millis(200)
} else {
    Duration::from_secs(10)
};

/// What a source keeps of a migration it has handed over.
///
/// The orchestrator repeats `CutoverNotify` when nothing comes of it, and the
/// answer must be the same each time: the final events, and the sequence they
/// end at. Without this record a repeat was answered with neither, and the
/// target went live without the events.
struct HandedOver {
    target_node: u64,
    orchestrator_node: u64,
    final_events: Vec<MoveEntry>,
    final_log: Option<Arc<FinalLog>>,
    final_through: u64,
    held: Option<HeldCopy>,
    at: Instant,
}

/// The snapshot that a daemon moves with.
pub(crate) struct TakenSnapshot {
    /// All of it, or if there is something on disk all but the state.
    pub snapshot: StateSnapshot,
    pub on_disk: Option<ChunkWriter>,
}

/// What a source needs to keep a frozen copy.
pub(crate) struct Keep {
    /// Stands for this handover.
    pub handover: u64,
    /// This node.
    pub source_node: u64,
    /// Whether it can ask the target.
    pub reaches_target: bool,
}

/// A frozen daemon goes on here.
pub(crate) struct Resumed {
    /// Whom to tell that the move has failed.
    pub orchestrator_node: Option<u64>,
}

/// What has become of a call to bring a daemon back.
pub(crate) enum Back {
    Resumed(Resumed),
    /// The target is asked for its copy, with this.
    Asked(Option<Status>),
}

/// How long a source can answer a repeated cutover for. Longer than an
/// orchestrator repeats it by default, and short enough that what it holds
/// (up to 64 MiB of events) does not linger.
pub(crate) const HANDED_OVER_TTL: Duration = Duration::from_secs(600);

/// The source's answer to a cutover.
#[derive(Debug, Clone)]
pub struct Handover {
    /// Where the final events go.
    pub target_node: u64,
    /// Whom to tell.
    pub orchestrator_node: u64,
    /// Events the target does not have yet.
    pub final_events: Vec<MoveEntry>,
    /// These, if there were too many for that.
    pub(crate) final_log: Option<Arc<FinalLog>>,
    /// The last sequence this source accepted.
    pub final_through: u64,
    /// The frozen copy it has kept.
    pub held: Option<HeldCopy>,
}

/// Handles the source node's role in daemon migration.
///
/// The source handler:
/// 1. Takes a snapshot of the daemon (phase 0)
/// 2. Has the daemon's host log what it processes from then on (phases 0-3)
/// 3. Stops accepting writes at cutover (phase 4)
/// 4. Unregisters the daemon and cleans up (phase 5)
pub struct MigrationSourceHandler {
    /// Local daemon registry.
    daemon_registry: Arc<DaemonRegistry>,
    /// Active migrations on this node as source: daemon_origin → state.
    migrations: DashMap<u64, Mutex<SourceMigrationState>>,
    /// Single-flight claim set: a daemon present here has a snapshot
    /// in flight. `start_snapshot` CAS-inserts the origin BEFORE
    /// running the user-supplied `MeshDaemon::snapshot()` and
    /// removes it on insertion-into-`migrations` OR on early return.
    /// Pre-fix the contains_key→entry window let two callers each
    /// run a full snapshot for the same origin, double-firing any
    /// non-idempotent side-effect (counter bumps, deferred I/O,
    /// etc.) inside the user's snapshot impl.
    snapshots_in_progress: DashMap<u64, ()>,
    /// Migrations handed over recently: daemon_origin → what was sent.
    handed_over: DashMap<u64, HandedOver>,
    /// The frozen copies of those, and of the daemons that came here.
    handovers: Handovers,
}

impl MigrationSourceHandler {
    /// Create a new source handler.
    pub fn new(daemon_registry: Arc<DaemonRegistry>) -> Self {
        Self {
            daemon_registry,
            migrations: DashMap::new(),
            snapshots_in_progress: DashMap::new(),
            handed_over: DashMap::new(),
            handovers: Handovers::default(),
        }
    }

    pub(crate) fn handovers(&self) -> &Handovers {
        &self.handovers
    }

    /// The daemons that this node keeps frozen: handed over, and not known to be
    /// live on their target. The message handler brings them
    /// back by itself where that is safe.
    pub fn frozen_daemons(&self) -> Vec<FrozenDaemon> {
        self.handovers.list()
    }

    /// Drop all frozen copies, for a node that stops. Returns the daemons.
    pub fn drop_frozen(&self) -> Vec<u64> {
        self.handovers.release_all()
    }

    /// Phase 0: Take snapshot of a local daemon.
    ///
    /// Registers the migration and returns the snapshot for transfer.
    /// `orchestrator_node` is the node that initiated this migration;
    /// SnapshotReady / CleanupComplete replies are routed to it rather
    /// than to whatever hop forwarded the wire packet.
    pub fn start_snapshot(
        &self,
        daemon_origin: u64,
        target_node: u64,
        orchestrator_node: u64,
    ) -> Result<StateSnapshot, MigrationError> {
        let room = MoveRoom::default();
        // Without room there is nothing on disk.
        self.start_snapshot_with_room(daemon_origin, target_node, orchestrator_node, room)
            .map(|taken| taken.snapshot)
    }

    /// [`Self::start_snapshot`], with `room` for more state, and more events
    /// during the move, than are kept in memory.
    pub(crate) fn start_snapshot_with_room(
        &self,
        daemon_origin: u64,
        target_node: u64,
        orchestrator_node: u64,
        room: MoveRoom,
    ) -> Result<TakenSnapshot, MigrationError> {
        // Pre-fix, the Vacant entry write-guard from
        // `migrations.entry(daemon_origin)` was held across
        // `daemon_registry.contains` and `daemon_registry.snapshot`,
        // both of which take an inner `Mutex<DaemonHost>`.
        // Combined with another caller that takes the daemon-host
        // mutex first then touches the same dashmap shard,
        // deadlock risk emerges. The snapshot itself runs
        // user-supplied `MeshDaemon::snapshot()` code, blocking
        // co-hashed migrations on the held shard guard for the
        // duration.
        //
        // Post-fix: do the read-only contains check + the
        // expensive snapshot OUTSIDE any dashmap entry guard,
        // then `entry()` again at the very end to atomically
        // insert. The trade-off is a wasted snapshot if two
        // callers race start_snapshot for the same origin (the
        // second one's `entry()` finds Occupied and discards its
        // snapshot). That's far cheaper than a deadlock — and
        // the duplicate snapshot work is bounded to the racing
        // pair, not all co-hashed origins.
        //
        // Side-effect note: `daemon_registry.snapshot(...)` calls
        // user-supplied `MeshDaemon::snapshot()` code. Two racing
        // `start_snapshot` calls therefore produce two snapshot
        // side-effects (counter bumps, deferred I/O, etc.) where
        // the prior single-flight design produced one. This is
        // fine for any *idempotent* `MeshDaemon::snapshot()` —
        // which is the documented contract — but a non-idempotent
        // implementation must be aware that the second call's
        // result is discarded *after* it ran. If your daemon's
        // snapshot has visible side-effects beyond serializing
        // state, gate them behind your own single-flight (e.g. a
        // `tokio::sync::Mutex`) inside `MeshDaemon::snapshot`
        // rather than relying on this layer to deduplicate.

        if !self.daemon_registry.contains(daemon_origin) {
            if self.handovers.is_frozen(daemon_origin) {
                return Err(MigrationError::StateFailed(
                    "the daemon is frozen here: it was handed over, and is not known to be live \
                     on its target"
                        .into(),
                ));
            }
            return Err(MigrationError::DaemonNotFound(daemon_origin));
        }
        self.handovers.may_move_on(daemon_origin)?;

        if self.migrations.contains_key(&daemon_origin) {
            return Err(MigrationError::AlreadyMigrating(daemon_origin));
        }

        // Single-flight claim. CAS-insert into `snapshots_in_progress`
        // BEFORE running the user-supplied snapshot — DashMap's
        // `Entry::Vacant`/`Occupied` is the atomic fence. If we
        // observe `Occupied`, another caller is mid-snapshot for
        // this origin; surface AlreadyMigrating without firing the
        // user's snapshot a second time.
        match self.snapshots_in_progress.entry(daemon_origin) {
            dashmap::mapref::entry::Entry::Occupied(_) => {
                return Err(MigrationError::AlreadyMigrating(daemon_origin));
            }
            dashmap::mapref::entry::Entry::Vacant(entry) => {
                entry.insert(());
            }
        }
        // Looked at again under the claim: a migration can have been recorded
        // since, and a second snapshot would begin its event log anew.
        let recorded = self.migrations.contains_key(&daemon_origin);
        // RAII drop of the claim regardless of which branch we exit
        // through. Keeping the claim past `migrations.entry` insert
        // is fine — the contains_key check at the top of subsequent
        // callers' `start_snapshot` already returns AlreadyMigrating
        // once `migrations` is populated.
        struct ClaimGuard<'a> {
            map: &'a DashMap<u64, ()>,
            origin: u64,
        }
        impl Drop for ClaimGuard<'_> {
            fn drop(&mut self) {
                self.map.remove(&self.origin);
            }
        }
        let _claim_guard = ClaimGuard {
            map: &self.snapshots_in_progress,
            origin: daemon_origin,
        };

        if recorded {
            return Err(MigrationError::AlreadyMigrating(daemon_origin));
        }

        let (taken, logged) = self
            .daemon_registry
            .begin_move(daemon_origin, room)
            .map_err(|e| MigrationError::StateFailed(e.to_string()))?
            .ok_or_else(|| {
                MigrationError::StateFailed("daemon is stateless or snapshot failed".into())
            })?;

        // Atomic insert. The single-flight claim above guarantees
        // no second snapshot call ran for this origin while we were
        // computing — so the Occupied branch here is unreachable
        // in practice, but kept for defense-in-depth.
        let entry = match self.migrations.entry(daemon_origin) {
            dashmap::mapref::entry::Entry::Occupied(_) => {
                return Err(MigrationError::AlreadyMigrating(daemon_origin));
            }
            dashmap::mapref::entry::Entry::Vacant(entry) => entry,
        };
        // An earlier handover says nothing about this migration: answering
        // its cutover from there would end it with the daemon live here too.
        self.handed_over.remove(&daemon_origin);
        self.handovers.release(daemon_origin, None);
        entry.insert(Mutex::new(SourceMigrationState {
            daemon_origin,
            target_node,
            orchestrator_node,
            phase: MigrationPhase::Snapshot,
            logged,
            final_events: Vec::new(),
            final_log: None,
            final_through: taken.snapshot.through_seq,
            snapshot: None,
            joining: None,
            started_at: Instant::now(),
        }));

        Ok(taken)
    }

    /// Note which snapshot of `daemon_origin` is sent to the target.
    pub(crate) fn note_snapshot(&self, daemon_origin: u64, snapshot: Option<SnapshotId>) {
        if let Some(entry) = self.migrations.get(&daemon_origin) {
            entry.lock().snapshot = snapshot;
        }
    }

    /// Recorded orchestrator for an active source-side migration.
    ///
    /// Returns `None` once the migration has been cleaned up.
    pub fn orchestrator_node(&self, daemon_origin: u64) -> Option<u64> {
        self.migrations
            .get(&daemon_origin)
            .map(|e| e.lock().orchestrator_node)
    }

    /// Check if a daemon is being migrated from this node.
    pub fn is_migrating(&self, daemon_origin: u64) -> bool {
        self.migrations.contains_key(&daemon_origin)
    }

    /// What a cutover with this `replays` has to wait for: the target joining
    /// the channels that the daemon has subscribed to since the snapshot.
    /// Returns the subscriptions to ask it about, which are those it was not
    /// asked about yet, or if `again` all that it is not done with. `None` if
    /// there is nothing to wait for, or no longer.
    pub fn channels_to_join(
        &self,
        daemon_origin: u64,
        replays: Replays,
        again: bool,
    ) -> Option<Vec<SubscriptionBinding>> {
        let entry = self.migrations.get(&daemon_origin)?;
        let mut state = entry.lock();
        if state.phase == MigrationPhase::Cutover {
            return None;
        }
        let joining = state.joining.get_or_insert_with(|| Joining {
            since: Instant::now(),
            replays,
            asked: HashMap::new(),
        });
        if joining.since.elapsed() >= JOIN_WAIT {
            return None;
        }
        let mut ask = Vec::new();
        let mut waiting = false;
        for sub in self
            .daemon_registry
            .subscriptions_since_snapshot(daemon_origin)
        {
            let key = (sub.publisher, sub.channel.clone());
            let done = joining.asked.get(&key).copied();
            waiting |= done != Some(true);
            if done.is_none() || (again && done == Some(false)) {
                joining.asked.insert(key, false);
                ask.push(sub);
            }
        }
        waiting.then_some(ask)
    }

    /// The target is done with a channel. Returns the `replays` of the cutover
    /// that waits for it.
    pub fn channel_joined(
        &self,
        daemon_origin: u64,
        publisher: u64,
        channel: ChannelName,
    ) -> Option<Replays> {
        let entry = self.migrations.get(&daemon_origin)?;
        let mut state = entry.lock();
        let joining = state.joining.as_mut()?;
        joining.asked.insert((publisher, channel), true);
        Some(joining.replays)
    }

    /// Where the daemon goes.
    pub fn target_node(&self, daemon_origin: u64) -> Option<u64> {
        let entry = self.migrations.get(&daemon_origin)?;
        let target_node = entry.lock().target_node;
        Some(target_node)
    }

    /// Phase 4: Cutover — the daemon stops here. Returns the events it has
    /// processed since the snapshot and the changes to its subscriptions, for
    /// the target to replay.
    ///
    /// `replays` says what the target can. Fails if it cannot reach the
    /// daemon's state from here; the migration is then over at this source and
    /// the daemon goes on.
    pub fn on_cutover(
        &self,
        daemon_origin: u64,
        replays: impl Into<Replays>,
    ) -> Result<Vec<MoveEntry>, MigrationError> {
        let entry = self
            .migrations
            .get(&daemon_origin)
            .ok_or(MigrationError::DaemonNotFound(daemon_origin))?;

        let mut state = entry.lock();
        if state.phase != MigrationPhase::Cutover {
            match self
                .daemon_registry
                .hand_over(daemon_origin, replays.into())
            {
                Ok(done) => {
                    state.final_events = done.entries;
                    state.final_log = done.log;
                    state.final_through = done.through;
                }
                Err(why) => {
                    drop(state);
                    drop(entry);
                    let _ = self.abort(daemon_origin);
                    return Err(MigrationError::StateFailed(why));
                }
            }
            state.phase = MigrationPhase::Cutover;
        }

        // They stay here too, for a cutover that has to be repeated.
        Ok(state.final_events.clone())
    }

    /// What this source sent when it handed `daemon_origin` over, if it did
    /// so recently.
    pub fn handed_over(&self, daemon_origin: u64) -> Option<Handover> {
        let done = self.handed_over.get(&daemon_origin)?;
        (done.at.elapsed() < HANDED_OVER_TTL).then(|| Handover {
            target_node: done.target_node,
            orchestrator_node: done.orchestrator_node,
            final_events: done.final_events.clone(),
            final_log: done.final_log.clone(),
            final_through: done.final_through,
            held: done.held,
        })
    }

    /// Free the final events of the migrations handed over at least `age` ago.
    /// To be called now and then: a node may never migrate another daemon.
    pub(crate) fn forget_handovers(&self, age: Duration) {
        self.handed_over.retain(|_, done| done.at.elapsed() < age);
    }

    /// What `daemon_origin` did during its move, if it has been handed over and
    /// that is on disk.
    pub(crate) fn final_log(&self, daemon_origin: u64) -> Option<Arc<FinalLog>> {
        if let Some(entry) = self.migrations.get(&daemon_origin) {
            return entry.lock().final_log.clone();
        }
        self.handed_over.get(&daemon_origin)?.final_log.clone()
    }

    /// The file of the chunk with this hash, if it is of a log that a target
    /// has still to fetch from here. Asking for one keeps the log.
    #[cfg(feature = "dataforts")]
    pub(crate) fn final_log_chunk(&self, hash: &[u8; 32]) -> Option<std::path::PathBuf> {
        let chunk = |log: &Option<Arc<FinalLog>>| {
            let written = &log.as_ref()?.written;
            written.hashes.contains(hash).then(|| written.chunk(hash))
        };
        for entry in self.migrations.iter() {
            if let Some(path) = chunk(&entry.lock().final_log) {
                return Some(path);
            }
        }
        for mut done in self.handed_over.iter_mut() {
            if let Some(path) = chunk(&done.final_log) {
                done.at = Instant::now();
                self.handovers.touch(*done.key());
                return Some(path);
            }
        }
        None
    }

    /// Whether this source has handed `daemon_origin` over, not long ago.
    pub(crate) fn has_handed_over(&self, daemon_origin: u64) -> bool {
        self.handed_over.contains_key(&daemon_origin)
    }

    /// Whether the daemon is live here with no migration under way.
    pub fn runs_here(&self, daemon_origin: u64) -> bool {
        self.daemon_registry.contains(daemon_origin) && !self.is_migrating(daemon_origin)
    }

    /// Give up the migrations whose orchestrator has failed and that have not
    /// been handed over: the daemon goes on here. A cutover that still
    /// arrives is refused (see [`Self::runs_here`]), so it cannot end up live
    /// on both sides. Returns the daemons concerned.
    pub fn abandon_orphans(&self, failed: &dyn Fn(u64) -> bool) -> Vec<u64> {
        let mut orphans = Vec::new();
        self.migrations.retain(|origin, entry| {
            let state = entry.get_mut();
            let orphan = state.phase != MigrationPhase::Cutover && failed(state.orchestrator_node);
            if orphan {
                orphans.push(*origin);
            }
            !orphan
        });
        for origin in &orphans {
            self.daemon_registry.end_move(*origin);
        }
        orphans
    }

    /// The position of the last event the daemon processed here, or `None`
    /// with no migration record. Without any since the snapshot it is the
    /// snapshot's `through_seq`, which the target has reached at restore. Read
    /// after [`Self::on_cutover`] and before [`Self::cleanup`], and carried to
    /// the target as what it must reach before activating (SUBP-05).
    pub fn final_through(&self, daemon_origin: u64) -> Option<u64> {
        self.migrations
            .get(&daemon_origin)
            .map(|e| e.lock().final_through)
    }

    /// Phase 5: Cleanup — unregister daemon from this node.
    ///
    /// Removes the daemon from the local registry and clears migration state.
    /// Requires the migration to be in `Cutover` (the only phase
    /// after which the source's daemon copy is safe to retire); any
    /// pre-cutover call would otherwise unregister a live daemon
    /// while the target is still restoring, stranding new traffic
    /// in `DaemonNotFound` and losing the events it has processed since.
    ///
    /// When no migration record exists for `daemon_origin`, this is
    /// a no-op success. A forged or replayed `CleanupComplete` for an
    /// origin we never migrated must NOT unregister an unrelated local
    /// daemon — the unregister is gated on `migrations` membership and
    /// the `Cutover` phase, which together prove this handler authored
    /// the migration whose target now owns the daemon.
    pub fn cleanup(&self, daemon_origin: u64) -> Result<(), MigrationError> {
        self.cleanup_keeping(daemon_origin, None).map(|_| ())
    }

    /// [`Self::cleanup`], and with `keep` the stopped daemon stays here as a
    /// frozen copy, until the target has it for certain.
    pub(crate) fn cleanup_keeping(
        &self,
        daemon_origin: u64,
        keep: Option<Keep>,
    ) -> Result<Option<HeldCopy>, MigrationError> {
        let Some(entry) = self.migrations.get(&daemon_origin) else {
            return Ok(None);
        };
        let phase = entry.lock().phase;
        if phase != MigrationPhase::Cutover {
            return Err(MigrationError::WrongPhase {
                expected: MigrationPhase::Cutover,
                got: phase,
            });
        }
        drop(entry);

        // Unregister daemon from local registry. Only reached when the
        // migration record exists AND is in Cutover — i.e. the local
        // source authored this migration and the target has accepted
        // the cutover.
        let slot = self.daemon_registry.take(daemon_origin);
        let route = self.migrations.get(&daemon_origin).map(|entry| {
            let state = entry.lock();
            (state.target_node, state.orchestrator_node, state.snapshot)
        });
        let held = match (keep, slot, route) {
            (Some(keep), Some(slot), Some((target_node, orchestrator_node, snapshot))) => {
                let freeze = Freeze {
                    slot,
                    target_node,
                    orchestrator_node,
                    source_node: keep.source_node,
                    snapshot,
                    reaches_target: keep.reaches_target,
                };
                Some(self.handovers.freeze(daemon_origin, keep.handover, freeze))
            }
            _ => None,
        };

        // A repeated cutover is answered from this.
        if let Some(entry) = self.migrations.get(&daemon_origin) {
            let mut state = entry.lock();
            let done = HandedOver {
                target_node: state.target_node,
                orchestrator_node: state.orchestrator_node,
                final_events: std::mem::take(&mut state.final_events),
                final_log: state.final_log.take(),
                final_through: state.final_through,
                held,
                at: Instant::now(),
            };
            self.handed_over.insert(daemon_origin, done);
        }

        // Remove migration state
        self.migrations.remove(&daemon_origin);

        Ok(held)
    }

    /// The target has answered about a frozen copy. Whether the daemon goes on
    /// here because of it.
    pub(crate) fn target_answered(
        &self,
        daemon_origin: u64,
        handover: u64,
        from_node: u64,
        status: &HandoverStatus,
    ) -> Option<Resumed> {
        let thawed = self
            .handovers
            .answered(daemon_origin, handover, from_node, status)?;
        self.resume(daemon_origin, thawed)
    }

    /// Have a frozen daemon go on here because the caller says so, or have the
    /// target give its copy back first.
    pub(crate) fn bring_back(&self, daemon_origin: u64) -> Result<Back, MigrationError> {
        match self.handovers.bring_back(daemon_origin)? {
            BringBack::Asked => Ok(Back::Asked(self.handovers.question(daemon_origin))),
            BringBack::Now(thawed) => self
                .resume(daemon_origin, *thawed)
                .map(Back::Resumed)
                .ok_or_else(|| {
                    MigrationError::StateFailed("another daemon has this identity here".into())
                }),
        }
    }

    fn resume(&self, daemon_origin: u64, thawed: Thawed) -> Option<Resumed> {
        let orchestrator_node = thawed.orchestrator_node;
        let put = self.daemon_registry.put_back(daemon_origin, thawed.slot);
        // From here on a repeated cutover hears that the daemon has stayed.
        self.handed_over.remove(&daemon_origin);
        if let Err(e) = put {
            tracing::warn!(
                origin = format!("{daemon_origin:#x}"),
                error = %e,
                "frozen copy of a daemon dropped: it runs here again",
            );
            return None;
        }
        Some(Resumed { orchestrator_node })
    }

    /// Target side: the last source of `daemon_origin` has taken it back. Stop
    /// it here, and keep it frozen. Returns whether it ran here.
    pub(crate) fn give_up_live_copy(&self, daemon_origin: u64, source_node: u64) -> bool {
        // A move from here goes on from a copy that is not the one any more.
        self.migrations.remove(&daemon_origin);
        let Some(slot) = self.daemon_registry.take(daemon_origin) else {
            return false;
        };
        slot.stop();
        self.handovers
            .freeze_taken_back(daemon_origin, slot, source_node);
        true
    }

    /// What this node has to ask and tell others about handovers now.
    pub(crate) fn sweep_handovers(&self) -> Vec<Status> {
        self.handovers
            .sweep(|origin| self.daemon_registry.contains(origin))
    }

    /// Abort a migration — return to normal operation.
    ///
    /// Clears migration state. The daemon remains registered locally.
    pub fn abort(&self, daemon_origin: u64) -> Result<(), MigrationError> {
        if self.migrations.remove(&daemon_origin).is_some() {
            self.daemon_registry.end_move(daemon_origin);
        }
        Ok(())
    }

    /// Get the current phase of a migration on this source.
    pub fn phase(&self, daemon_origin: u64) -> Option<MigrationPhase> {
        self.migrations
            .get(&daemon_origin)
            .map(|entry| entry.lock().phase)
    }

    /// Number of active source-side migrations.
    pub fn active_count(&self) -> usize {
        self.migrations.len()
    }

    /// How many events `daemon_origin` has processed since the snapshot of
    /// its active migration, if one exists. Used by snapshot-source adapters
    /// to populate `MigrationSnapshot::buffered_events` truthfully
    /// instead of hardcoding `0`.
    pub fn buffered_event_count(&self, daemon_origin: u64) -> Option<usize> {
        self.migrations
            .get(&daemon_origin)
            .map(|e| e.lock().logged.load(Ordering::Relaxed))
    }
}

impl std::fmt::Debug for MigrationSourceHandler {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MigrationSourceHandler")
            .field("active_migrations", &self.migrations.len())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::adapter::net::behavior::capability::CapabilityFilter;
    use crate::adapter::net::compute::{DaemonError, DaemonHost, DaemonHostConfig, MeshDaemon};
    use crate::adapter::net::identity::EntityKeypair;
    use crate::adapter::net::state::causal::{CausalEvent, CausalLink};
    use bytes::Bytes;

    struct StatefulDaemon {
        value: u64,
    }

    impl MeshDaemon for StatefulDaemon {
        fn name(&self) -> &str {
            "stateful"
        }
        fn requirements(&self) -> CapabilityFilter {
            CapabilityFilter::default()
        }
        fn process(&mut self, _event: &CausalEvent) -> Result<Vec<Bytes>, DaemonError> {
            self.value += 1;
            Ok(vec![])
        }
        fn snapshot(&self) -> Option<Bytes> {
            Some(Bytes::from(self.value.to_le_bytes().to_vec()))
        }
        fn restore(&mut self, state: Bytes) -> Result<(), DaemonError> {
            self.value = u64::from_le_bytes(state[..8].try_into().unwrap());
            Ok(())
        }
    }

    fn setup() -> (Arc<DaemonRegistry>, u64) {
        let reg = Arc::new(DaemonRegistry::new());
        let kp = EntityKeypair::generate();
        let origin = kp.origin_hash();
        let host = DaemonHost::new(
            Box::new(StatefulDaemon { value: 42 }),
            kp,
            DaemonHostConfig::default(),
        );
        reg.register(host).unwrap();
        (reg, origin)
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

    #[test]
    fn test_start_snapshot() {
        let (reg, origin) = setup();
        let handler = MigrationSourceHandler::new(reg);

        let snapshot = handler.start_snapshot(origin, 0x2222, 0x1111).unwrap();
        assert_eq!(snapshot.entity_id.origin_hash(), origin);
        assert!(handler.is_migrating(origin));
    }

    #[test]
    fn test_start_snapshot_not_found() {
        let reg = Arc::new(DaemonRegistry::new());
        let handler = MigrationSourceHandler::new(reg);
        assert!(handler.start_snapshot(0xDEAD, 0x2222, 0x1111).is_err());
    }

    #[test]
    fn test_duplicate_snapshot_rejected() {
        let (reg, origin) = setup();
        let handler = MigrationSourceHandler::new(reg);

        handler.start_snapshot(origin, 0x2222, 0x1111).unwrap();
        let err = handler.start_snapshot(origin, 0x3333, 0x1111).unwrap_err();
        assert_eq!(err, MigrationError::AlreadyMigrating(origin));
    }

    #[test]
    fn events_processed_during_a_move_are_handed_over() {
        let (reg, origin) = setup();
        reg.deliver(origin, &make_event(origin, 9)).unwrap();
        let handler = MigrationSourceHandler::new(reg.clone());
        let snapshot = handler.start_snapshot(origin, 0x2222, 0x1111).unwrap();

        // Two senders, each with its own sequence.
        let events = [(0xA, 7), (0xB, 7), (0xA, 8)].map(|(from, seq)| make_event(from, seq));
        for event in &events {
            reg.deliver(origin, event).unwrap();
        }
        assert_eq!(handler.buffered_event_count(origin), Some(3));
        let sent = handler.on_cutover(origin, true).unwrap();
        let links = sent.iter().map(|entry| match entry {
            MoveEntry::Event(event) => event.link,
            other => panic!("{other:?}"),
        });
        assert!(links.eq(events.iter().map(|event| event.link)), "in order");
        assert_eq!(sent.len(), 3, "without the one before the snapshot");
        let through = snapshot.through_seq + 3;
        assert_eq!(handler.final_through(origin), Some(through));

        let late = reg.deliver(origin, &make_event(0xA, 9));
        assert!(matches!(late, Err(DaemonError::NotFound(_))), "{late:?}");
    }

    /// When the target could not reach the daemon's state, the daemon stays.
    #[test]
    fn a_daemon_stays_if_its_events_cannot_be_handed_over() {
        let too_big = super::super::orchestrator::wire::MAX_BUFFERED_EVENT_PAYLOAD + 1;
        type Disturb = Box<dyn Fn(&DaemonRegistry, u64)>;
        let cases: [(&str, bool, Disturb); 3] = [
            (
                "cannot replay",
                false,
                Box::new(|reg, origin| {
                    reg.deliver(origin, &make_event(0xA, 1)).unwrap();
                }),
            ),
            (
                "at most",
                true,
                Box::new(move |reg, origin| {
                    let payload = Bytes::from(vec![0; too_big]);
                    let event = CausalEvent {
                        payload,
                        ..make_event(0xA, 1)
                    };
                    reg.deliver(origin, &event).unwrap();
                }),
            ),
            (
                "state was replaced",
                true,
                Box::new(|reg, origin| {
                    let snapshot = reg.snapshot(origin).unwrap().unwrap();
                    reg.restore_from_snapshot(origin, &snapshot).unwrap();
                }),
            ),
        ];
        for (why, replays, disturb) in cases {
            let (reg, origin) = setup();
            let handler = MigrationSourceHandler::new(reg.clone());
            handler.start_snapshot(origin, 0x2222, 0x1111).unwrap();
            disturb(&reg, origin);
            let refused = handler.on_cutover(origin, replays).unwrap_err();
            assert!(refused.to_string().contains(why), "{refused}");
            assert!(handler.runs_here(origin));
            reg.deliver(origin, &make_event(0xA, 2)).unwrap();
            handler.start_snapshot(origin, 0x2222, 0x1111).unwrap();
            assert!(handler.on_cutover(origin, false).unwrap().is_empty());
        }
    }

    /// A target that takes events in parts gets one of up to 64 MiB.
    #[test]
    fn a_large_event_goes_with_the_daemon_if_the_target_takes_it() {
        use super::super::orchestrator::MAX_LOGGED_EVENT_PAYLOAD;
        let replays = Replays {
            events: true,
            event_parts: true,
            reports: false,
        };
        for len in [7001, MAX_LOGGED_EVENT_PAYLOAD, MAX_LOGGED_EVENT_PAYLOAD + 1] {
            let (reg, origin) = setup();
            let handler = MigrationSourceHandler::new(reg.clone());
            handler.start_snapshot(origin, 0x2222, 0x1111).unwrap();
            let event = CausalEvent {
                payload: Bytes::from(vec![0; len]),
                ..make_event(0xA, 1)
            };
            reg.deliver(origin, &event).unwrap();
            let handed_over = handler.on_cutover(origin, replays);
            if len <= MAX_LOGGED_EVENT_PAYLOAD {
                assert_eq!(handed_over.unwrap().len(), 1);
            } else {
                let refused = handed_over.unwrap_err().to_string();
                assert!(refused.contains("at most 67108864"), "{refused}");
                assert!(handler.runs_here(origin));
            }
        }
    }

    /// A migration given up leaves nothing behind that stops the daemon or
    /// keeps its events.
    #[test]
    fn a_daemon_goes_on_after_an_abort() {
        let (reg, origin) = setup();
        let handler = MigrationSourceHandler::new(reg.clone());
        for cut_over in [false, true] {
            handler.start_snapshot(origin, 0x2222, 0x1111).unwrap();
            if cut_over {
                handler.on_cutover(origin, true).unwrap();
            }
            handler.abort(origin).unwrap();
            reg.deliver(origin, &make_event(0xA, 1)).unwrap();
            assert_eq!(handler.buffered_event_count(origin), None);
        }
        assert_eq!(reg.stats(origin).unwrap().events_processed, 2);
    }

    #[test]
    fn test_cleanup() {
        let (reg, origin) = setup();
        let handler = MigrationSourceHandler::new(reg.clone());

        handler.start_snapshot(origin, 0x2222, 0x1111).unwrap();
        handler.on_cutover(origin, true).unwrap();
        handler.cleanup(origin).unwrap();

        assert!(!handler.is_migrating(origin));
        assert!(!reg.contains(origin)); // daemon unregistered
    }

    #[test]
    fn test_abort() {
        let (reg, origin) = setup();
        let handler = MigrationSourceHandler::new(reg.clone());

        handler.start_snapshot(origin, 0x2222, 0x1111).unwrap();
        handler.abort(origin).unwrap();

        assert!(!handler.is_migrating(origin));
        assert!(reg.contains(origin)); // daemon still registered
    }

    /// `cleanup` invoked before `on_cutover` must NOT unregister
    /// the source's live daemon — the target is still restoring
    /// and inbound traffic would otherwise route to a missing
    /// daemon while source-side buffered events were silently
    /// dropped. The guard returns `WrongPhase { expected: Cutover }`
    /// so misuse surfaces at the boundary.
    #[test]
    fn cleanup_before_cutover_rejects_with_wrong_phase() {
        let (reg, origin) = setup();
        let handler = MigrationSourceHandler::new(reg.clone());

        handler.start_snapshot(origin, 0x2222, 0x1111).unwrap();
        // Snapshot phase — should reject.
        let err = handler.cleanup(origin).unwrap_err();
        match err {
            MigrationError::WrongPhase { expected, got } => {
                assert_eq!(expected, MigrationPhase::Cutover);
                assert_eq!(got, MigrationPhase::Snapshot);
            }
            other => panic!("expected WrongPhase, got {:?}", other),
        }
        // Live daemon still registered, migration record still present.
        assert!(reg.contains(origin));
        assert!(handler.is_migrating(origin));
    }

    /// Regression: `cleanup` for an unknown `daemon_origin` must be
    /// a no-op success and must NOT touch the local daemon registry.
    /// Pre-fix, the unregister ran unconditionally once the early
    /// `if let Some(entry) = ...` block was skipped, so a forged or
    /// replayed `CleanupComplete` for an origin we never migrated
    /// tore down an unrelated live local daemon.
    #[test]
    fn cleanup_for_unknown_origin_does_not_unregister_live_daemon() {
        let (reg, origin) = setup();
        let handler = MigrationSourceHandler::new(reg.clone());

        // No `start_snapshot` for `origin` — the source handler has
        // no migration record. A spurious `cleanup` call for it must
        // leave the local daemon registered.
        handler
            .cleanup(origin)
            .expect("cleanup is idempotent on miss");
        assert!(
            reg.contains(origin),
            "cleanup for an origin with no migration record must not unregister the local daemon",
        );
        assert!(!handler.is_migrating(origin));
    }

    /// The final events of a daemon that has gone are freed once no
    /// orchestrator asks for them, without another migration from here.
    #[test]
    fn a_handover_is_forgotten_in_time() {
        let (reg, origin) = setup();
        let handler = MigrationSourceHandler::new(reg.clone());
        handler.start_snapshot(origin, 0x2222, 0x1111).unwrap();
        reg.deliver(origin, &make_event(0xA, 1)).unwrap();
        handler.on_cutover(origin, true).unwrap();
        handler.cleanup(origin).unwrap();

        handler.forget_handovers(HANDED_OVER_TTL);
        assert_eq!(handler.handed_over(origin).unwrap().final_events.len(), 1);
        handler.forget_handovers(Duration::ZERO);
        assert!(handler.handed_over.is_empty());
    }
}
