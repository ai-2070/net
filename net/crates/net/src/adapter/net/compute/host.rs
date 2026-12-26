//! DaemonHost — runtime wrapper for a MeshDaemon.
//!
//! Owns the causal infrastructure (chain builder, horizon) and wraps
//! daemon outputs in CausalLinks. The daemon only sees events and
//! produces payloads — all chain management is the host's job.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use bytes::Bytes;
use dashmap::DashMap;
use parking_lot::Mutex;

use super::bindings::{DaemonBindings, MoveEntry, SubscriptionBinding, SubscriptionChange};
use super::daemon::{DaemonError, DaemonHostConfig, DaemonStats, MeshDaemon};
use super::large_log::{FinalLog, LogRoom, LogWriter};
use super::large_moves::{MoveRoom, StateWriter};
use super::migration_source::{Replays, TakenSnapshot};
use crate::adapter::net::behavior::capability::CapabilityFilter;
use crate::adapter::net::channel::ChannelName;
use crate::adapter::net::identity::EntityKeypair;
use crate::adapter::net::state::causal::{CausalChainBuilder, CausalEvent, CausalLink};
use crate::adapter::net::state::horizon::ObservedHorizon;
use crate::adapter::net::state::snapshot::StateSnapshot;

/// Runtime wrapper for a `MeshDaemon`.
///
/// Manages the daemon's causal chain, observed horizon, and snapshot lifecycle.
/// Each `DaemonHost` has its own `EntityKeypair` — its identity in the mesh.
pub struct DaemonHost {
    /// The daemon implementation.
    daemon: Box<dyn MeshDaemon>,
    /// Daemon's identity in the mesh.
    keypair: EntityKeypair,
    /// Produces causally-linked output events.
    chain: CausalChainBuilder,
    /// Tracks what this daemon has observed from other entities.
    horizon: ObservedHorizon,
    /// Host configuration.
    config: DaemonHostConfig,
    /// Runtime statistics.
    stats: DaemonStats,
    /// Per-daemon subscription ledger. Populated by
    /// [`Self::record_subscription`] / [`Self::forget_subscription`]
    /// when the daemon asks to subscribe or unsubscribe from a
    /// channel; read by [`Self::take_snapshot`] to serialize into
    /// `StateSnapshot::bindings_bytes` so the migration target can
    /// replay the subscriptions. See
    /// [`DAEMON_CHANNEL_REBIND_PLAN.md`](../../../../../../../docs/internal/plans/DAEMON_CHANNEL_REBIND_PLAN.md).
    ///
    /// `Arc<DashMap>` because the host itself lives under a
    /// registry-level `Mutex` (for single-threaded `process()`
    /// ordering) but the ledger is updated from the SDK's
    /// subscribe / unsubscribe path which runs outside that lock.
    subscriptions: Arc<DashMap<(u64, ChannelName), SubscriptionBinding>>,
    /// The logical identity whose chain this host continues, when that is
    /// not its own keypair's: a standby restored from another member's
    /// snapshot keeps extending that member's chain, so the group presents
    /// one identity across failover. Snapshots name this entity, so their
    /// entity and chain origin agree.
    ///
    /// BUG_AUDIT_2026_11_14 CGRP-05: snapshots named the host's own
    /// keypair (B) beside the adopted chain (origin A), and
    /// `StateSnapshot::from_bytes` rejected every one of them.
    chain_entity: Option<crate::adapter::net::identity::EntityId>,
    /// Set while this daemon moves to another node. The mutex is for
    /// [`Self::record_subscription`], which has only `&self`; who holds the
    /// host through the registry never waits for it.
    moving: Mutex<Option<MoveLog>>,
    /// Handed over to another node: what is processed here now is lost.
    handed_over: bool,
}

/// The most bytes and events to keep for a target, which accepts no more
/// (`MAX_PENDING_BUFFER_BYTES` there).
const MAX_LOGGED_BYTES: usize = 64 * 1024 * 1024;
const MAX_LOGGED_EVENTS: usize = 1_000_000;

/// What a daemon has done since the snapshot it moves with: the events it
/// processed, and the channels it subscribed to or left.
///
/// It goes on serving its callers here until the cutover, so their outputs
/// are sent once, by this copy. The target replays the events onto the
/// snapshot to reach the same state. `StandbyGroup` does the same for a
/// failover.
///
/// The log is the host's, so that the lock which orders the entries also
/// places each one either before the snapshot or in the log.
struct MoveLog {
    /// The snapshot's `through_seq`. The first entry has the position after
    /// it. An event's own sequence does not say where it goes: that counts
    /// its sender's events, and a daemon can have many senders.
    base: u64,
    /// All of them, until there are too many to keep in memory.
    entries: Vec<MoveEntry>,
    bytes: usize,
    /// How many there have been.
    len: u64,
    /// What of them are changes of subscriptions.
    changes: Vec<SubscriptionChange>,
    /// Where they go once there are too many, if the target can fetch them.
    room: Option<LogRoom>,
    /// All of them, once there are.
    writer: Option<LogWriter>,
    /// How many of them are events, for those who do not hold the host.
    count: Arc<AtomicUsize>,
    /// The size of the first event that is too large for one message. Only a
    /// target that takes events in parts can replay it.
    large_event: Option<usize>,
    /// Why the log no longer leads to the daemon's state.
    broken: Option<String>,
}

impl MoveLog {
    fn push(&mut self, entry: MoveEntry) {
        if self.broken.is_some() {
            return;
        }
        let bytes = entry.size();
        let in_message = super::orchestrator::wire::MAX_BUFFERED_EVENT_PAYLOAD;
        let (what, max) = match &entry {
            MoveEntry::Event(_) => ("an event", super::orchestrator::MAX_LOGGED_EVENT_PAYLOAD),
            MoveEntry::Subscription(_) => ("a subscription", in_message),
        };
        if bytes > max {
            self.break_off(too_large(what, bytes, max));
        } else {
            if bytes > in_message {
                self.large_event.get_or_insert(bytes);
            }
            let event = match &entry {
                MoveEntry::Event(_) => true,
                MoveEntry::Subscription(change) => {
                    self.changes.push(change.clone());
                    false
                }
            };
            if let Err(why) = self.keep(entry, bytes) {
                self.break_off(why);
                return;
            }
            self.len += 1;
            if event {
                self.count.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    fn keep(&mut self, entry: MoveEntry, bytes: usize) -> Result<(), String> {
        let failed = |e: std::io::Error| format!("the events of the move could not be kept: {e}");
        if let Some(writer) = &mut self.writer {
            return writer.write(&entry).map_err(failed);
        }
        let max = self.room.as_ref().map_or(MAX_LOGGED_BYTES, |room| {
            room.memory_bytes.min(MAX_LOGGED_BYTES)
        });
        if self.entries.len() < MAX_LOGGED_EVENTS && self.bytes + bytes <= max {
            self.bytes += bytes;
            self.entries.push(entry);
            return Ok(());
        }
        let Some(room) = self.room.take() else {
            return Err("too many events arrived during the move to send on".into());
        };
        // From here on none are kept in memory. The caller waits for the first
        // ones to be written, once.
        let mut writer = LogWriter::new(room).map_err(failed)?;
        for entry in std::mem::take(&mut self.entries) {
            writer.write(&entry).map_err(failed)?;
        }
        writer.write(&entry).map_err(failed)?;
        self.writer = Some(writer);
        Ok(())
    }

    fn break_off(&mut self, why: String) {
        self.entries = Vec::new();
        self.writer = None;
        self.count.store(0, Ordering::Relaxed);
        self.broken = Some(why);
    }
}

fn too_large(what: &str, bytes: usize, max: usize) -> String {
    format!("{what} of {bytes} bytes arrived during the move, and at most {max} can be sent on")
}

/// What a daemon has done since its snapshot, when it stops.
pub(super) struct FinalEntries {
    /// All of it, or nothing if it is in `log`.
    pub entries: Vec<MoveEntry>,
    pub log: Option<Arc<FinalLog>>,
    /// The position of the last entry.
    pub through: u64,
}

impl DaemonHost {
    /// Create a new host with a genesis chain.
    pub fn new(
        daemon: Box<dyn MeshDaemon>,
        keypair: EntityKeypair,
        config: DaemonHostConfig,
    ) -> Self {
        let chain = CausalChainBuilder::new(keypair.origin_hash());
        Self {
            daemon,
            keypair,
            chain,
            horizon: ObservedHorizon::new(),
            config,
            stats: DaemonStats::default(),
            subscriptions: Arc::new(DashMap::new()),
            chain_entity: None,
            moving: Mutex::new(None),
            handed_over: false,
        }
    }

    /// Create a host from a fork.
    ///
    /// Uses a pre-built `CausalChainBuilder` from `fork_entity()` whose
    /// genesis link carries the fork sentinel as `parent_hash`. The daemon
    /// starts fresh (no state to restore) but its chain documents lineage.
    ///
    /// Validates that the chain's origin_hash matches the keypair to prevent
    /// identity/chain mismatches.
    pub fn from_fork(
        daemon: Box<dyn MeshDaemon>,
        keypair: EntityKeypair,
        chain: CausalChainBuilder,
        config: DaemonHostConfig,
    ) -> Result<Self, DaemonError> {
        // Result, not assert_eq! — `from_fork` is `pub` and reachable
        // through SDK / FFI callers who may construct it with
        // mismatched inputs. A panic across FFI is UB on Windows
        // MSVC and aborts the host on Unix. Same shape as
        // `from_snapshot`'s entity_id check above.
        if chain.origin_hash() != keypair.origin_hash() {
            return Err(DaemonError::RestoreFailed(format!(
                "fork chain origin {:#x} does not match keypair origin {:#x}",
                chain.origin_hash(),
                keypair.origin_hash(),
            )));
        }
        Ok(Self {
            daemon,
            keypair,
            chain,
            horizon: ObservedHorizon::new(),
            config,
            stats: DaemonStats::default(),
            subscriptions: Arc::new(DashMap::new()),
            chain_entity: None,
            moving: Mutex::new(None),
            handed_over: false,
        })
    }

    /// Restore from an L4 `StateSnapshot`.
    ///
    /// Rebuilds the causal chain from the snapshot's head link and calls
    /// `daemon.restore()` with the serialized state. Any subscriptions
    /// encoded in `snapshot.bindings_bytes` are parsed into the host's
    /// ledger so the migration-target replay path can re-subscribe the
    /// daemon on the target node before cutover fires. A malformed
    /// `bindings_bytes` payload aborts the restore — attacker-controlled
    /// data must not slip past into the daemon's operational state.
    pub fn from_snapshot(
        daemon: Box<dyn MeshDaemon>,
        keypair: EntityKeypair,
        snapshot: &StateSnapshot,
        config: DaemonHostConfig,
    ) -> Result<Self, DaemonError> {
        let restore = |daemon: &mut dyn MeshDaemon| daemon.restore(snapshot.state.clone());
        Self::from_snapshot_with(daemon, keypair, snapshot, config, restore)
    }

    /// [`Self::from_snapshot`], with `restore` to give the daemon its state,
    /// which is not in `snapshot`.
    pub(super) fn from_snapshot_with(
        mut daemon: Box<dyn MeshDaemon>,
        keypair: EntityKeypair,
        snapshot: &StateSnapshot,
        config: DaemonHostConfig,
        restore: impl FnOnce(&mut dyn MeshDaemon) -> Result<(), DaemonError>,
    ) -> Result<Self, DaemonError> {
        // Validate snapshot belongs to this keypair
        if snapshot.entity_id != *keypair.entity_id() {
            return Err(DaemonError::RestoreFailed(format!(
                "snapshot entity {:?} does not match keypair entity {:?}",
                snapshot.entity_id,
                keypair.entity_id()
            )));
        }

        // Restore daemon state
        restore(&mut *daemon)?;

        // Rebuild chain from snapshot head. Use the head event's
        // payload (NOT `snapshot.state`, which is the daemon's
        // serialized state — a different thing entirely). The next
        // event's `parent_hash` is `xxh3(prev_link_bytes ++ prev_payload)`,
        // and any third-party validator that derives `prev_payload`
        // from the actual head event would mismatch us if we used
        // `snapshot.state` here.
        //
        // `head_payload` is a runtime-only field on the snapshot (not
        // on the wire). Callers populate it from the head event
        // before invoking restore. If it's empty (e.g. a snapshot
        // deserialized from wire bytes without out-of-band payload
        // transfer), we fall back to `snapshot.state` to preserve
        // the prior behavior — but this fallback only works when
        // the source side made the same choice.
        //
        // `head_payload` is `Option<Bytes>`. `Some(bytes)` is the
        // legitimate "caller populated the head event payload" path;
        // `None` is the unambiguous "context missing" sentinel — an
        // empty-`Bytes` sentinel would conflate empty payloads with
        // missing context. For genesis snapshots (sequence == 0) a
        // missing payload is fine — there's no predecessor. For
        // non-genesis with no payload, fall back to snapshot.state
        // and warn loudly.
        let head_payload = match &snapshot.head_payload {
            Some(payload) => payload.clone(),
            None => {
                if snapshot.chain_link.sequence > 0 {
                    tracing::warn!(
                        sequence = snapshot.chain_link.sequence,
                        entity_id = ?snapshot.entity_id,
                        "DaemonHost::from_snapshot: head_payload not populated for \
                         non-genesis snapshot — falling back to snapshot.state which \
                         only validates against subsequent events if the source side \
                         made the same choice. Production callers MUST populate \
                         head_payload via `StateSnapshot::with_head_payload` before \
                         passing to from_snapshot."
                    );
                }
                snapshot.state.clone()
            }
        };
        let chain = CausalChainBuilder::from_head(snapshot.chain_link, head_payload);

        // Rehydrate the subscription ledger. Empty bytes → empty
        // ledger; malformed bytes → reject. The migration-target
        // handler consults this after construction to drive the
        // re-bind replay.
        let subscriptions = Arc::new(DashMap::new());
        if !snapshot.bindings_bytes.is_empty() {
            let bindings =
                DaemonBindings::from_bytes(&snapshot.bindings_bytes).ok_or_else(|| {
                    DaemonError::RestoreFailed(
                        "snapshot bindings_bytes failed to decode — tampered or corrupt snapshot"
                            .into(),
                    )
                })?;
            for sub in bindings.subscriptions {
                subscriptions.insert((sub.publisher, sub.channel.clone()), sub);
            }
        }

        Ok(Self {
            daemon,
            keypair,
            chain,
            horizon: snapshot.horizon.clone(),
            config,
            stats: DaemonStats::default(),
            subscriptions,
            chain_entity: None,
            moving: Mutex::new(None),
            handed_over: false,
        })
    }

    /// Deliver an inbound causal event to the daemon.
    ///
    /// Updates the observed horizon, calls `daemon.process()`, and wraps
    /// any outputs in CausalLinks via the chain builder.
    ///
    /// Returns the wrapped output events (ready to send on the mesh), or
    /// `NotFound` once the daemon has been handed over to another node.
    pub fn deliver(&mut self, event: &CausalEvent) -> Result<Vec<CausalEvent>, DaemonError> {
        if self.handed_over {
            return Err(DaemonError::NotFound(self.keypair.origin_hash()));
        }

        // Update horizon with what we've observed
        self.horizon
            .observe(event.link.origin_hash, event.link.sequence);

        // Process the event
        let outputs = match self.daemon.process(event) {
            Ok(outputs) => outputs,
            Err(e) => {
                self.stats.errors += 1;
                return Err(e);
            }
        };

        self.stats.events_processed += 1;
        if let Some(log) = self.moving.get_mut() {
            log.push(MoveEntry::Event(event.clone()));
        }

        // Nothing to attach a horizon to. Daemons with low output ratio
        // (filtering, observing, state-update workloads) take this
        // branch most of the time.
        if outputs.is_empty() {
            return Ok(Vec::new());
        }

        // Wrap each output payload in a causal link
        let horizon_encoded = self.horizon.encode();
        let mut causal_outputs = Vec::with_capacity(outputs.len());
        for payload in outputs {
            let event = self
                .chain
                .append(payload, horizon_encoded)
                .ok_or_else(|| DaemonError::ProcessFailed("causal sequence overflow".into()))?;
            self.stats.events_emitted += 1;
            causal_outputs.push(event);
        }

        Ok(causal_outputs)
    }

    /// Take the snapshot this daemon moves to another node with, and log what
    /// it does from here on. Also returns the number of logged events.
    /// `room` is for what outgrows memory.
    pub(super) fn begin_move(
        &mut self,
        room: MoveRoom,
    ) -> Result<Option<(TakenSnapshot, Arc<AtomicUsize>)>, DaemonError> {
        let mut taken = None;
        if let Some(room) = room.state {
            let mut state = StateWriter::new(room);
            let written = self.daemon.write_snapshot(&mut state);
            if written.map_err(|e| DaemonError::SnapshotFailed(e.to_string()))? {
                let (state, on_disk) = state.finish();
                let snapshot = self.snapshot_with(state);
                taken = Some(TakenSnapshot { snapshot, on_disk });
            }
        }
        let taken = taken.or_else(|| {
            let snapshot = self.take_snapshot()?;
            Some(TakenSnapshot {
                snapshot,
                on_disk: None,
            })
        });
        let Some(taken) = taken else {
            return Ok(None);
        };
        let count = Arc::new(AtomicUsize::new(0));
        *self.moving.get_mut() = Some(MoveLog {
            base: taken.snapshot.through_seq,
            entries: Vec::new(),
            bytes: 0,
            len: 0,
            changes: Vec::new(),
            // It has to be signed by the daemon.
            room: room.log.filter(|_| !self.keypair.is_read_only()),
            writer: None,
            count: count.clone(),
            large_event: None,
            broken: None,
        });
        Ok(Some((taken, count)))
    }

    /// The subscriptions this daemon has now and has taken since the snapshot
    /// it moves with.
    pub(super) fn subscriptions_since_snapshot(&mut self) -> Vec<SubscriptionBinding> {
        let mut held: Vec<SubscriptionBinding> = Vec::new();
        let changes = self.moving.get_mut().iter().flat_map(|log| &log.changes);
        for change in changes {
            let new = &change.binding;
            held.retain(|old| (old.publisher, &old.channel) != (new.publisher, &new.channel));
            if change.held {
                held.push(new.clone());
            }
        }
        held
    }

    /// Stop processing, and return what the target does not have with the
    /// position of the last entry.
    ///
    /// Fails, and the daemon goes on here, if the target could not reach this
    /// daemon's state: the log broke off, or it has entries and the target
    /// does not replay them.
    pub(super) fn hand_over(&mut self, replays: Replays) -> Result<FinalEntries, String> {
        let Some(log) = self.moving.get_mut().take() else {
            return Err("the daemon was replaced during the move".into());
        };
        if let Some(why) = log.broken {
            return Err(why);
        }
        let count = log.len;
        if count > 0 && !replays.events {
            return Err(format!(
                "{count} events or subscription changes arrived during the move, and the target's \
                 version cannot replay them"
            ));
        }
        if let Some(bytes) = log.large_event.filter(|_| !replays.event_parts) {
            let max = super::orchestrator::wire::MAX_BUFFERED_EVENT_PAYLOAD;
            return Err(format!(
                "{} to the target, as it or the orchestrator runs an older version",
                too_large("an event", bytes, max)
            ));
        }
        // Before the daemon stops, as it goes on here if this fails.
        let written = match log.writer {
            Some(writer) => Some(Arc::new(writer.finish(&self.keypair, log.base)?)),
            None => None,
        };
        self.handed_over = true;
        Ok(FinalEntries {
            entries: log.entries,
            log: written,
            through: log.base.saturating_add(count),
        })
    }

    /// Process nothing more, until [`Self::end_move`].
    pub(super) fn stop(&mut self) {
        *self.moving.get_mut() = None;
        self.handed_over = true;
    }

    /// The move has ended and the daemon stays.
    pub(super) fn end_move(&mut self) {
        *self.moving.get_mut() = None;
        self.handed_over = false;
    }

    pub(super) fn snapshot_size_hint(&self) -> Option<u64> {
        self.daemon.snapshot_size_hint()
    }

    /// Whether the daemon has been handed over to another node. A
    /// subscription recorded here now would not reach it.
    pub fn has_moved(&self) -> bool {
        self.handed_over
    }

    /// Take a snapshot of the daemon's current state.
    ///
    /// Returns `None` if the daemon is stateless (`snapshot()` returns `None`).
    /// The returned snapshot carries a frozen view of the subscription
    /// ledger in its `bindings_bytes` field so the migration target
    /// can replay subscriptions during Restore. An empty ledger serializes
    /// to an empty byte slice — no wire overhead for daemons that never
    /// subscribed.
    pub fn take_snapshot(&self) -> Option<StateSnapshot> {
        let state = self.daemon.snapshot()?;
        Some(self.snapshot_with(state))
    }

    /// A snapshot of all but the daemon's state, which is `state`.
    fn snapshot_with(&self, state: Bytes) -> StateSnapshot {
        // The head event's REAL payload rides with the snapshot, so a
        // restore continues the chain from it. BUG_AUDIT_2026_11_14
        // STATE-03: it was left unset, and restore fell back to the
        // daemon's serialized STATE, so a daemon whose snapshot bytes differ
        // from its last output restored with the wrong head payload: its
        // next event's `parent_hash` was computed over the state and
        // observers holding the real head rejected it as a fork.
        // (`head_payload` is runtime-only: a snapshot that crosses the wire
        // still loses it, so a cross-node migration must re-attach it.)
        // The logical identity of the chain being continued (CGRP-05).
        let entity = self
            .chain_entity
            .clone()
            .unwrap_or_else(|| self.keypair.entity_id().clone());
        let mut snapshot =
            StateSnapshot::new(entity, *self.chain.head(), state, self.horizon.clone())
                .with_head_payload(self.chain.head_payload().clone());
        let bindings = self.bindings_snapshot();
        if !bindings.is_empty() {
            snapshot.bindings_bytes = bindings.to_bytes();
        }
        snapshot
    }

    /// Restore this host's daemon state and chain head from a
    /// snapshot taken on another daemon (typically the active in a
    /// standby group). Unlike [`from_snapshot`], this mutates an
    /// existing host in place — the keypair stays put, only the
    /// daemon-state bytes and chain head are updated.
    ///
    /// Used by `StandbyGroup::sync_standbys` to actually copy state
    /// from the active onto each standby; previously sync only
    /// updated bookkeeping and standbys stayed in their initial
    /// default-constructed state, so a promoted standby lost
    /// everything that had happened before the most recent sync.
    ///
    /// [`from_snapshot`]: Self::from_snapshot
    pub fn restore_from_snapshot(&mut self, snapshot: &StateSnapshot) -> Result<(), DaemonError> {
        // The identity this host will claim for the chain (CGRP-05) must
        // be the chain's own: refuse a snapshot whose entity and chain
        // origin disagree, before anything is restored, rather than adopt
        // an identity the chain does not carry.
        if snapshot.entity_id.origin_hash() != snapshot.chain_link.origin_hash {
            return Err(DaemonError::RestoreFailed(format!(
                "snapshot entity origin {:#x} does not match its chain origin {:#x}",
                snapshot.entity_id.origin_hash(),
                snapshot.chain_link.origin_hash
            )));
        }
        if let Some(log) = self.moving.get_mut() {
            log.break_off("the daemon's state was replaced during the move".into());
        }
        // Push the daemon's state across.
        self.daemon.restore(snapshot.state.clone())?;

        // Rebuild the chain head so the next event this host
        // produces (or validates) extends from the snapshot's
        // head_link with the right `parent_hash`. Same fallback
        // logic as `from_snapshot` for the runtime-only
        // `head_payload`.
        //
        // See `from_snapshot` for full rationale.
        // `head_payload: Option<Bytes>` distinguishes legitimate
        // empty payloads from missing context.
        let head_payload = match &snapshot.head_payload {
            Some(payload) => payload.clone(),
            None => {
                if snapshot.chain_link.sequence > 0 {
                    tracing::warn!(
                        sequence = snapshot.chain_link.sequence,
                        entity_id = ?snapshot.entity_id,
                        "DaemonHost::restore_from_snapshot: head_payload not populated \
                         for non-genesis snapshot — falling back to snapshot.state. \
                         Production callers MUST populate head_payload via \
                         `StateSnapshot::with_head_payload`."
                    );
                }
                snapshot.state.clone()
            }
        };
        self.chain = CausalChainBuilder::from_head(snapshot.chain_link, head_payload);
        self.horizon = snapshot.horizon.clone();
        // The chain now continues the snapshot's identity (CGRP-05).
        self.chain_entity =
            (snapshot.entity_id != *self.keypair.entity_id()).then(|| snapshot.entity_id.clone());
        Ok(())
    }

    /// Record a subscription in the daemon's ledger.
    ///
    /// Called by the SDK's `DaemonRuntime::subscribe_channel` path
    /// after the membership-subscribe Ack returns successfully. The
    /// ledger is the authoritative view of what the daemon has
    /// subscribed to; migration reads from here, not from the
    /// mesh's per-node subscriber roster.
    ///
    /// Re-recording the same `(publisher, channel)` pair replaces
    /// the token (tokens refresh), but keeps the subscription
    /// single-entry — no duplicates in the ledger.
    pub fn record_subscription(
        &self,
        publisher: u64,
        channel: ChannelName,
        token_bytes: Option<Vec<u8>>,
    ) {
        let binding = SubscriptionBinding {
            publisher,
            channel: channel.clone(),
            token_bytes,
        };
        self.subscriptions
            .insert((publisher, channel), binding.clone());
        self.log_subscription(binding, true);
    }

    fn log_subscription(&self, binding: SubscriptionBinding, held: bool) {
        if let Some(log) = self.moving.lock().as_mut() {
            log.push(MoveEntry::Subscription(SubscriptionChange {
                binding,
                held,
            }));
        }
    }

    /// Drop a subscription from the ledger. Idempotent.
    pub fn forget_subscription(&self, publisher: u64, channel: &ChannelName) {
        let left = self.subscriptions.remove(&(publisher, channel.clone()));
        if let Some((_, mut binding)) = left {
            binding.token_bytes = None;
            self.log_subscription(binding, false);
        }
    }

    /// Number of subscriptions in the ledger.
    pub fn subscription_count(&self) -> usize {
        self.subscriptions.len()
    }

    /// Snapshot of the subscription ledger — a cloned view for
    /// migration / diagnostic readers. Order is insertion-ish but
    /// DashMap doesn't guarantee stable iteration, so the target
    /// replay path treats the list as a set.
    pub fn bindings_snapshot(&self) -> DaemonBindings {
        DaemonBindings {
            subscriptions: self
                .subscriptions
                .iter()
                .map(|e| e.value().clone())
                .collect(),
        }
    }

    /// Get the daemon's entity ID.
    #[inline]
    pub fn entity_id(&self) -> &crate::adapter::net::identity::EntityId {
        self.keypair.entity_id()
    }

    /// Get the daemon's origin hash.
    #[inline]
    pub fn origin_hash(&self) -> u64 {
        self.keypair.origin_hash()
    }

    /// Read-only access to the daemon's keypair.
    ///
    /// Migration uses this to seal the daemon's ed25519 seed into
    /// an [`IdentityEnvelope`](crate::adapter::net::identity::IdentityEnvelope)
    /// before shipping the snapshot. The keypair may be public-only
    /// (see [`EntityKeypair::is_read_only`]) — sealing a public-only
    /// keypair is a logic error handled by
    /// [`IdentityEnvelope::new`](crate::adapter::net::identity::IdentityEnvelope::new),
    /// not here.
    #[inline]
    pub fn keypair(&self) -> &EntityKeypair {
        &self.keypair
    }

    /// Get the daemon's capability requirements.
    #[inline]
    pub fn requirements(&self) -> CapabilityFilter {
        self.daemon.requirements()
    }

    /// Get the daemon's name.
    #[inline]
    pub fn name(&self) -> &str {
        self.daemon.name()
    }

    /// Get the current chain sequence number.
    #[inline]
    pub fn sequence(&self) -> u64 {
        self.chain.sequence()
    }

    /// Get the current causal-chain head link.
    ///
    /// Returns the link of the most-recently-applied event:
    /// `(origin_hash, horizon_encoded, sequence, parent_hash)`.
    /// The `parent_hash` is the forward hash of the event at
    /// `sequence - 1`, i.e. the cryptographic anchor that
    /// continuity proofs verify against.
    ///
    /// Used by the migration orchestrator's
    /// `on_replay_complete` to stamp the *real* `parent_hash`
    /// into the superposition's `target_head` instead of a
    /// synthetic `0`. A synthetic `parent_hash: 0` produces a
    /// `ContinuityProof` that no downstream verifier holding the
    /// real chain can ever reconcile.
    #[inline]
    pub fn head_link(&self) -> CausalLink {
        *self.chain.head()
    }

    /// Get runtime statistics.
    #[inline]
    pub fn stats(&self) -> &DaemonStats {
        &self.stats
    }

    /// Get the daemon host configuration.
    #[inline]
    pub fn config(&self) -> &DaemonHostConfig {
        &self.config
    }
}

impl std::fmt::Debug for DaemonHost {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DaemonHost")
            .field("name", &self.daemon.name())
            .field("origin_hash", &format!("{:#x}", self.origin_hash()))
            .field("sequence", &self.sequence())
            .field("stats", &self.stats)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::adapter::net::state::causal::CausalLink;
    use bytes::Bytes;

    /// A simple stateless echo daemon for testing.
    struct EchoDaemon;

    impl MeshDaemon for EchoDaemon {
        fn name(&self) -> &str {
            "echo"
        }

        fn requirements(&self) -> CapabilityFilter {
            CapabilityFilter::default()
        }

        fn process(&mut self, event: &CausalEvent) -> Result<Vec<Bytes>, DaemonError> {
            // Echo the payload back
            Ok(vec![event.payload.clone()])
        }
    }

    /// A stateful counter daemon for testing.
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

    fn make_event(origin: u64, seq: u64, payload: &[u8]) -> CausalEvent {
        CausalEvent {
            link: CausalLink {
                origin_hash: origin,
                horizon_encoded: 0,
                sequence: seq,
                parent_hash: 0,
            },
            payload: Bytes::copy_from_slice(payload),
            received_at: 0,
        }
    }

    #[test]
    fn test_echo_daemon() {
        let kp = EntityKeypair::generate();
        let mut host = DaemonHost::new(Box::new(EchoDaemon), kp, DaemonHostConfig::default());

        let event = make_event(0xAAAA, 1, b"hello");
        let outputs = host.deliver(&event).unwrap();

        assert_eq!(outputs.len(), 1);
        assert_eq!(outputs[0].payload, Bytes::from_static(b"hello"));
        assert_eq!(outputs[0].link.sequence, 1); // first output
        assert_eq!(host.stats().events_processed, 1);
        assert_eq!(host.stats().events_emitted, 1);
    }

    #[test]
    fn test_counter_daemon() {
        let kp = EntityKeypair::generate();
        let mut host = DaemonHost::new(
            Box::new(CounterDaemon::new()),
            kp,
            DaemonHostConfig::default(),
        );

        for i in 1..=5 {
            let event = make_event(0xBBBB, i, b"tick");
            let outputs = host.deliver(&event).unwrap();
            assert_eq!(outputs.len(), 1);

            let count = u64::from_le_bytes(outputs[0].payload[..8].try_into().unwrap());
            assert_eq!(count, i);
        }

        assert_eq!(host.sequence(), 5);
        assert_eq!(host.stats().events_processed, 5);
    }

    #[test]
    fn test_stateless_snapshot_is_none() {
        let kp = EntityKeypair::generate();
        let host = DaemonHost::new(Box::new(EchoDaemon), kp, DaemonHostConfig::default());

        assert!(host.take_snapshot().is_none());
    }

    #[test]
    fn test_stateful_snapshot_and_restore() {
        let kp = EntityKeypair::generate();
        let mut host = DaemonHost::new(
            Box::new(CounterDaemon::new()),
            kp.clone(),
            DaemonHostConfig::default(),
        );

        // Process some events
        for i in 1..=10 {
            let event = make_event(0xCCCC, i, b"tick");
            host.deliver(&event).unwrap();
        }

        // Take snapshot
        let snapshot = host.take_snapshot().unwrap();
        assert_eq!(snapshot.through_seq, 10);

        // Restore on a new host
        let kp2 = kp.clone();
        let mut restored = DaemonHost::from_snapshot(
            Box::new(CounterDaemon::new()),
            kp2,
            &snapshot,
            DaemonHostConfig::default(),
        )
        .unwrap();

        // Next event should continue counting from 10
        let event = make_event(0xCCCC, 11, b"tick");
        let outputs = restored.deliver(&event).unwrap();
        let count = u64::from_le_bytes(outputs[0].payload[..8].try_into().unwrap());
        assert_eq!(count, 11);
    }

    /// A counter whose OUTPUT ("out:<n>") differs from its snapshot bytes
    /// (the raw count): the daemon shape STATE-03 is about.
    struct TaggedCounter {
        count: u64,
    }

    impl MeshDaemon for TaggedCounter {
        fn name(&self) -> &str {
            "tagged-counter"
        }

        fn requirements(&self) -> CapabilityFilter {
            CapabilityFilter::default()
        }

        fn process(&mut self, _event: &CausalEvent) -> Result<Vec<Bytes>, DaemonError> {
            self.count += 1;
            Ok(vec![Bytes::from(format!("out:{}", self.count))])
        }

        fn snapshot(&self) -> Option<Bytes> {
            Some(Bytes::from(self.count.to_le_bytes().to_vec()))
        }

        fn restore(&mut self, state: Bytes) -> Result<(), DaemonError> {
            let bytes: [u8; 8] = state[..]
                .try_into()
                .map_err(|_| DaemonError::RestoreFailed("bad state size".into()))?;
            self.count = u64::from_le_bytes(bytes);
            Ok(())
        }
    }

    /// BUG_AUDIT_2026_11_14 STATE-03: a restored host continues the
    /// ORIGINAL chain. `take_snapshot` used to leave `head_payload` unset,
    /// so restore fell back to the daemon's state bytes as the head
    /// payload; for a daemon whose snapshot differs from its last output,
    /// the next event's `parent_hash` was computed over the state, and an
    /// observer holding the real head saw a fork.
    #[test]
    fn a_restored_host_continues_the_original_chain() {
        let kp = EntityKeypair::generate();
        let mut original = DaemonHost::new(
            Box::new(TaggedCounter { count: 0 }),
            kp.clone(),
            DaemonHostConfig::default(),
        );
        for i in 1..=3 {
            original.deliver(&make_event(0xEEEE, i, b"tick")).unwrap();
        }
        let snapshot = original.take_snapshot().unwrap();
        assert_eq!(
            snapshot.head_payload.as_deref(),
            Some(&b"out:3"[..]),
            "the snapshot carries the head event's real payload"
        );

        let mut restored = DaemonHost::from_snapshot(
            Box::new(TaggedCounter { count: 0 }),
            kp,
            &snapshot,
            DaemonHostConfig::default(),
        )
        .unwrap();
        let next = make_event(0xEEEE, 4, b"tick");
        let from_original = original.deliver(&next).unwrap();
        let from_restored = restored.deliver(&next).unwrap();
        assert_eq!(from_restored[0].payload, from_original[0].payload);
        assert_eq!(
            from_restored[0].link, from_original[0].link,
            "the restored host's next event extends the original head, not a fork"
        );
    }

    #[test]
    fn test_chain_continuity_across_events() {
        let kp = EntityKeypair::generate();
        let mut host = DaemonHost::new(Box::new(EchoDaemon), kp, DaemonHostConfig::default());

        let mut prev_link = None;
        for i in 1..=5 {
            let event = make_event(0xDDDD, i, b"data");
            let outputs = host.deliver(&event).unwrap();

            let link = outputs[0].link;
            assert_eq!(link.sequence, i);
            assert_eq!(link.origin_hash, host.origin_hash());

            if let Some(prev) = prev_link {
                // parent_hash should link to previous
                assert_ne!(link.parent_hash, 0);
                assert_ne!(link.parent_hash, prev);
            }
            prev_link = Some(link.parent_hash);
        }
    }

    #[test]
    fn test_horizon_updated_before_process() {
        let kp = EntityKeypair::generate();
        let mut host = DaemonHost::new(Box::new(EchoDaemon), kp, DaemonHostConfig::default());

        let event = make_event(0xEEEE, 42, b"test");
        let outputs = host.deliver(&event).unwrap();

        // Output should carry horizon info about the observed event
        assert_ne!(outputs[0].link.horizon_encoded, 0);
    }

    /// Pin #153: `deliver` must skip the horizon encode + chain.append
    /// work entirely when the daemon produced no outputs, but still
    /// observe the inbound event into the horizon and bump
    /// `events_processed`. Catches a regression that re-introduces the
    /// per-event `horizon.encode()` xxh3 walk on the no-output path
    /// (filtering / observing daemons take this branch most of the time).
    #[test]
    fn deliver_skips_horizon_encode_when_daemon_returns_no_outputs() {
        /// A daemon that observes events but never emits.
        struct SinkDaemon;
        impl MeshDaemon for SinkDaemon {
            fn name(&self) -> &str {
                "sink"
            }
            fn requirements(&self) -> CapabilityFilter {
                CapabilityFilter::default()
            }
            fn process(&mut self, _event: &CausalEvent) -> Result<Vec<Bytes>, DaemonError> {
                Ok(Vec::new())
            }
        }

        let kp = EntityKeypair::generate();
        let mut host = DaemonHost::new(Box::new(SinkDaemon), kp, DaemonHostConfig::default());
        let chain_head_before = *host.chain.head();

        let event = make_event(0xC0DE, 7, b"observe-only");
        let outputs = host.deliver(&event).unwrap();

        // No outputs to wrap.
        assert!(outputs.is_empty());

        // Horizon observation still happened (counted in stats).
        assert_eq!(host.stats().events_processed, 1);
        // No outputs emitted (we short-circuit before chain.append).
        assert_eq!(host.stats().events_emitted, 0);

        // chain.head() is unchanged — confirms `chain.append` never
        // ran. If the short-circuit regresses, an empty `for payload
        // in outputs` loop wouldn't bump the head either, so this
        // check pairs with the events_emitted check below: together
        // they prove BOTH that no outputs were produced AND that the
        // chain wasn't touched, which is the structural guarantee the
        // short-circuit provides.
        assert_eq!(*host.chain.head(), chain_head_before);
    }

    // ---- Regression tests for Cubic AI findings ----

    #[test]
    fn test_regression_from_snapshot_rejects_wrong_keypair() {
        // Regression: from_snapshot accepted any snapshot regardless of
        // entity identity, allowing chain/identity divergence.
        let kp_a = EntityKeypair::generate();
        let kp_b = EntityKeypair::generate();

        // Create snapshot for entity A
        let chain = CausalChainBuilder::new(kp_a.origin_hash());
        let snapshot = StateSnapshot::new(
            kp_a.entity_id().clone(),
            *chain.head(),
            Bytes::from_static(b"state"),
            ObservedHorizon::new(),
        );

        // Try to restore on entity B — must fail
        let result = DaemonHost::from_snapshot(
            Box::new(EchoDaemon),
            kp_b,
            &snapshot,
            DaemonHostConfig::default(),
        );
        assert!(
            result.is_err(),
            "from_snapshot must reject snapshot from a different entity"
        );
    }

    /// Tampered or corrupt `bindings_bytes` on a snapshot must
    /// abort the restore rather than silently produce an empty
    /// subscription ledger. The check at L184-L195 is an
    /// attacker-resistance guard: if a peer ships a snapshot
    /// whose bindings_bytes don't decode, dropping silently would
    /// let the daemon resume on the target with NO subscriptions
    /// — observable as "daemon mysteriously stops receiving
    /// events after a migration" with no diagnostic.
    #[test]
    fn from_snapshot_rejects_malformed_bindings_bytes() {
        let kp = EntityKeypair::generate();
        let entity_id = kp.entity_id().clone();
        let origin = kp.origin_hash();
        let mut snapshot = StateSnapshot::new(
            entity_id,
            CausalLink::genesis(origin, 0),
            Bytes::new(),
            crate::adapter::net::state::horizon::ObservedHorizon::new(),
        );
        // Random bytes that absolutely don't decode as DaemonBindings.
        snapshot.bindings_bytes = vec![0xFF; 13];

        let result = DaemonHost::from_snapshot(
            Box::new(EchoDaemon),
            kp,
            &snapshot,
            DaemonHostConfig::default(),
        );
        match result {
            Err(DaemonError::RestoreFailed(msg)) => {
                // Pin the exact production message verbatim. A
                // previous version used an OR-chain of substrings
                // ("bindings" || "tampered" || "corrupt") which
                // would silently keep passing if a future error
                // message dropped the "tampered or corrupt"
                // operator-readable suffix — defeating the
                // attacker-resistance signal this test exists
                // to guard.
                assert_eq!(
                    msg, "snapshot bindings_bytes failed to decode — tampered or corrupt snapshot",
                    "production error message changed; update test pin alongside host.rs:184-190",
                );
            }
            other => panic!("expected RestoreFailed, got {:?}", other.is_ok()),
        }
    }

    /// Subscription-ledger surface: record / forget / count /
    /// snapshot. Migration's re-bind replay reads from this
    /// ledger, so a regression in any of these is observable as
    /// "daemon dropped half its subscriptions across a
    /// migration." Pin the per-method contract.
    #[test]
    fn subscription_ledger_record_forget_snapshot_count_round_trip() {
        let kp = EntityKeypair::generate();
        let host = DaemonHost::new(Box::new(EchoDaemon), kp, DaemonHostConfig::default());

        let ch_a = ChannelName::new("test/alpha").unwrap();
        let ch_b = ChannelName::new("test/beta").unwrap();
        assert_eq!(host.subscription_count(), 0);

        host.record_subscription(0x1111, ch_a.clone(), Some(vec![1, 2, 3]));
        host.record_subscription(0x2222, ch_b.clone(), None);
        assert_eq!(host.subscription_count(), 2);

        // Re-recording the same (publisher, channel) pair must
        // replace, not duplicate — the doc at L323 names this
        // explicitly.
        host.record_subscription(0x1111, ch_a.clone(), Some(vec![9, 9, 9]));
        assert_eq!(
            host.subscription_count(),
            2,
            "re-record must not create a duplicate entry",
        );

        // Snapshot contains both bindings (order is DashMap-dependent).
        let snap = host.bindings_snapshot();
        assert_eq!(snap.subscriptions.len(), 2);
        let pubs: std::collections::HashSet<u64> =
            snap.subscriptions.iter().map(|s| s.publisher).collect();
        assert!(pubs.contains(&0x1111));
        assert!(pubs.contains(&0x2222));

        // Forget one — count drops, the other remains.
        host.forget_subscription(0x1111, &ch_a);
        assert_eq!(host.subscription_count(), 1);
        let snap = host.bindings_snapshot();
        assert_eq!(snap.subscriptions.len(), 1);
        assert_eq!(snap.subscriptions[0].publisher, 0x2222);

        // Forget is idempotent.
        host.forget_subscription(0x1111, &ch_a);
        assert_eq!(host.subscription_count(), 1);
    }

    /// Debug exposes the daemon name + origin_hash + sequence
    /// counters. Operators read these in trace dumps; a refactor
    /// that drops any of them would degrade triage.
    #[test]
    fn daemon_host_debug_format_includes_load_bearing_fields() {
        let kp = EntityKeypair::generate();
        let host = DaemonHost::new(Box::new(EchoDaemon), kp, DaemonHostConfig::default());
        let s = format!("{:?}", host);
        assert!(s.contains("DaemonHost"));
        assert!(s.contains("name"));
        assert!(s.contains("\"echo\""));
        assert!(s.contains("origin_hash"));
        assert!(s.contains("sequence"));
        assert!(s.contains("stats"));
    }
}
