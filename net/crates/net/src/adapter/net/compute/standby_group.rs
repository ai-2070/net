//! Standby groups — active-passive stateful daemon replication.
//!
//! A `StandbyGroup` manages one active daemon and N-1 standby copies.
//! The active processes events and produces output. Standbys hold a
//! recent snapshot of the active's state and are ready to promote on
//! failure. Standbys consume memory but zero compute — no duplicate
//! event processing.
//!
//! On active failure:
//! 1. Promote the standby with the most recent snapshot
//! 2. Replay buffered events since that snapshot (same as MIKOSHI replay)
//! 3. New active starts producing output
//! 4. Remaining standbys re-sync from the new active
//!
//! Periodic state sync: the active calls `snapshot()`, bytes transfer
//! to standbys, standbys call `restore()`. The protocol handles the
//! snapshot/restore mechanism. Persistence to disk is an application
//! concern — an external layer can grab `snapshot()` bytes and write
//! them wherever it wants.

use std::collections::{HashSet, VecDeque};
use std::time::Instant;

use crate::adapter::net::behavior::metadata::NodeId;
use crate::adapter::net::behavior::placement::{Artifact, PlacementFilter, TieBreakContext};
use crate::adapter::net::compute::daemon::{DaemonHostConfig, MeshDaemon};
use crate::adapter::net::compute::group_coord::{
    GroupCoordinator, GroupError, GroupHealth, MemberInfo,
};
use crate::adapter::net::compute::host::DaemonHost;
use crate::adapter::net::compute::registry::DaemonRegistry;
use crate::adapter::net::compute::scheduler::Scheduler;
use crate::adapter::net::identity::EntityKeypair;
use crate::adapter::net::state::causal::CausalEvent;

use crate::adapter::net::behavior::loadbalance::Strategy;

// ── Configuration ────────────────────────────────────────────────────────────

/// Configuration for a standby group.
#[derive(Debug, Clone)]
pub struct StandbyGroupConfig {
    /// Total number of members (1 active + N-1 standbys).
    pub member_count: u8,
    /// 32-byte seed for deterministic keypair derivation.
    pub group_seed: [u8; 32],
    /// Daemon host configuration.
    pub host_config: DaemonHostConfig,
}

/// Most entries the replay log keeps (GROUP_FAILOVER_DESIGN.md §2). Past
/// it the oldest entries are dropped, and standbys whose state predates
/// them need a fresh sync before they can be promoted.
pub const MAX_REPLAY_LOG_ENTRIES: usize = 65_536;

/// Most payload bytes the replay log keeps; same rule as
/// [`MAX_REPLAY_LOG_ENTRIES`].
pub const MAX_REPLAY_LOG_BYTES: usize = 64 * 1024 * 1024;

// ── Standby state ────────────────────────────────────────────────────────────

/// Per-member role in the standby group.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemberRole {
    /// Processing events and producing output.
    Active,
    /// Holding a snapshot, ready to promote.
    Standby,
}

/// Per-member extended state.
#[derive(Debug, Clone)]
struct StandbyInfo {
    /// Index in the group.
    index: u8,
    /// Current role.
    role: MemberRole,
    /// Output-chain sequence of the snapshot this member was last
    /// restored from (for the active, its own last snapshot).
    /// Informational only: replay never compares it with anything
    /// (BUG_AUDIT_2026_11_14 CGRP-02).
    synced_through: u64,
    /// The last group input ordinal this member's state includes. A
    /// fresh daemon is at 0, the state before any input. Replay brings a
    /// member from here to the log head.
    applied_through: u64,
    /// Set when this member cannot be promoted until a sync: a replay
    /// onto it failed partway, so its state matches no ordinal (CGRP-04);
    /// or it was placed as a replacement and has not been synced since.
    /// A replacement's fresh daemon is at ordinal 0, but the group's state
    /// at ordinal 0 is empty only if the active also started empty, which
    /// a restored or migrated active did not.
    needs_sync: bool,
    /// When the last snapshot sync completed.
    last_sync: Option<Instant>,
    /// Stored keypair secret for recovery.
    keypair_secret: [u8; 32],
}

// ── StandbyGroup ─────────────────────────────────────────────────────────────

/// Active-passive group: one member processes events, others hold snapshots.
///
/// Events are always routed to the active member. Standbys receive periodic
/// snapshots but do no event processing. On failure, the standby with the
/// most recent snapshot promotes and replays buffered events.
pub struct StandbyGroup {
    /// Group identifier.
    group_id: u32,
    /// Configuration.
    config: StandbyGroupConfig,
    /// Index of the current active member.
    active_index: u8,
    /// Per-member state.
    members: Vec<StandbyInfo>,
    /// Every input the active accepted, with its group ordinal, back to
    /// the oldest ordinal some eligible standby still needs
    /// (GROUP_FAILOVER_DESIGN.md §1–§2). Promotion replays a member from
    /// its `applied_through` and never truncates the log: a second
    /// standby may still need the same history (CGRP-03).
    replay_log: VecDeque<(u64, CausalEvent)>,
    /// Payload bytes held in `replay_log`.
    replay_log_bytes: usize,
    /// The ordinal the next accepted input gets. Starts at 1.
    next_input_seq: u64,
    /// The highest ordinal dropped from `replay_log`. A member with
    /// `applied_through < log_floor` cannot be caught up from the log.
    log_floor: u64,
    /// Shared coordination (member tracking, placement).
    coord: GroupCoordinator,
    /// X-1 epoch — bumped on every `promote` /
    /// `promote_with_placement`. The first active starts at 1; each
    /// subsequent promotion increments. The intended use is
    /// cross-node fencing: routed events should carry the issuing
    /// active's `term`, and a receiver that observes a strictly-
    /// higher `term` than its own demotes to standby. The cross-
    /// node wire integration is a separate change; this counter is
    /// the local scaffolding it builds on, and `term()` exposes it
    /// to operators / future wire layers.
    term: u64,
}

impl StandbyGroup {
    /// Create a standby group with one active and N-1 standbys.
    ///
    /// Member 0 is the initial active. All members get deterministic
    /// keypairs from the group seed.
    pub fn spawn<F>(
        config: StandbyGroupConfig,
        daemon_factory: F,
        scheduler: &Scheduler,
        registry: &DaemonRegistry,
    ) -> Result<Self, GroupError>
    where
        F: Fn() -> Box<dyn MeshDaemon>,
    {
        if config.member_count < 2 {
            return Err(GroupError::InvalidConfig(
                "standby group requires at least 2 members".into(),
            ));
        }

        let group_id = {
            use xxhash_rust::xxh3::xxh3_64;
            xxh3_64(&config.group_seed) as u32
        };

        // Use a dummy LB strategy — routing always goes to the active,
        // not through the LoadBalancer.
        let mut coord = GroupCoordinator::new(Strategy::RoundRobin);
        let mut members = Vec::with_capacity(config.member_count as usize);
        let mut used_nodes: HashSet<u64> = HashSet::new();
        let requirements = daemon_factory().requirements();

        // CGRP-06: a constructor that fails partway unregisters the
        // hosts it registered, and only those.
        let mut rollback = super::group_coord::ConstructionRollback::new(registry);
        for index in 0..config.member_count {
            let keypair = super::replica_group::derive_replica_keypair(&config.group_seed, index);
            let origin_hash = keypair.origin_hash();
            let entity_id_bytes: NodeId = *keypair.entity_id().as_bytes();
            let keypair_secret = *keypair.secret_bytes();

            let placement =
                GroupCoordinator::place_with_spread(scheduler, &requirements, &used_nodes)?;
            let node_id = placement.node_id;
            used_nodes.insert(node_id);

            let daemon = daemon_factory();
            let host = DaemonHost::new(daemon, keypair, config.host_config.clone());
            registry.register(host)?;
            rollback.track(origin_hash);

            coord.add_member(MemberInfo {
                index,
                origin_hash,
                node_id,
                entity_id_bytes,
                healthy: true,
            });

            let role = if index == 0 {
                MemberRole::Active
            } else {
                MemberRole::Standby
            };

            members.push(StandbyInfo {
                index,
                role,
                synced_through: 0,
                applied_through: 0,
                needs_sync: false,
                last_sync: None,
                keypair_secret,
            });
        }

        rollback.commit();
        Ok(Self {
            group_id,
            config,
            active_index: 0,
            members,
            replay_log: VecDeque::new(),
            replay_log_bytes: 0,
            next_input_seq: 1,
            log_floor: 0,
            coord,
            // Spawn-time active is term 1; every subsequent
            // `promote` increments.
            term: 1,
        })
    }

    /// Current epoch counter. Bumped on every successful
    /// `promote` / `promote_with_placement`. Cross-node fencing
    /// (X-1) consumes this to reject events from a stale active
    /// after a partition heal; the wire integration is a
    /// separate change.
    pub fn term(&self) -> u64 {
        self.term
    }

    /// Get the origin_hash of the active member.
    ///
    /// Use this with `DaemonRegistry::deliver()` to send events to the
    /// active daemon. Only the active processes events.
    pub fn active_origin(&self) -> u64 {
        self.coord.members()[self.active_index as usize].origin_hash
    }

    /// Deliver an event to the active member and buffer it for replay.
    ///
    /// The caller should pass the outputs from `DaemonRegistry::deliver()`
    /// back. The event is buffered for standby promotion replay.
    ///
    /// The event gets the next group input ordinal, and the active's
    /// `applied_through` moves to it (CGRP-02).
    pub fn on_event_delivered(&mut self, event: CausalEvent) {
        let ordinal = self.next_input_seq;
        self.next_input_seq = self.next_input_seq.saturating_add(1);
        self.replay_log_bytes = self.replay_log_bytes.saturating_add(event.payload.len());
        self.replay_log.push_back((ordinal, event));
        let active = self.active_index as usize;
        self.members[active].applied_through = ordinal;
        // Bound the log. Standbys whose state predates what is dropped
        // become ineligible until their next sync.
        while self.replay_log.len() > MAX_REPLAY_LOG_ENTRIES
            || self.replay_log_bytes > MAX_REPLAY_LOG_BYTES
        {
            let Some((dropped, event)) = self.replay_log.pop_front() else {
                break;
            };
            self.replay_log_bytes = self.replay_log_bytes.saturating_sub(event.payload.len());
            self.log_floor = dropped;
        }
    }

    /// True when `m` can be promoted: a healthy standby whose state the
    /// log can bring to the head (GROUP_FAILOVER_DESIGN.md §2).
    fn is_promotable(&self, m: &StandbyInfo) -> bool {
        m.role == MemberRole::Standby
            && m.index != self.active_index
            && self.coord.members()[m.index as usize].healthy
            // Also covers "synced at least once since placement": a
            // replacement is placed with `needs_sync` set, as a fresh daemon
            // plus the log reproduces the active only if the active also
            // started empty. Spawn-time members did: they start empty with it.
            && !m.needs_sync
            && m.applied_through >= self.log_floor
    }

    /// Drop log entries every promotable standby already includes
    /// (CGRP-03: never entries some standby still needs).
    fn truncate_replay_log(&mut self) {
        let Some(floor) = self
            .members
            .iter()
            .filter(|m| self.is_promotable(m))
            .map(|m| m.applied_through)
            .min()
        else {
            return;
        };
        while let Some((ordinal, _)) = self.replay_log.front() {
            if *ordinal > floor {
                break;
            }
            if let Some((_, event)) = self.replay_log.pop_front() {
                self.replay_log_bytes = self.replay_log_bytes.saturating_sub(event.payload.len());
            }
        }
        self.log_floor = self.log_floor.max(floor);
    }

    /// Try candidates in order: replay each one's missing ordinals, and
    /// publish the first whose replay fully succeeds (CGRP-04). A failed
    /// candidate is marked `needs_sync` and the next is tried. The old
    /// active is touched only once a candidate is published.
    fn promote_first_replayable(
        &mut self,
        old_active: u8,
        candidates: Vec<u8>,
        registry: &DaemonRegistry,
    ) -> Result<u64, GroupError> {
        let mut last_failure = None;
        for idx in candidates {
            let i = idx as usize;
            let origin = self.coord.members()[i].origin_hash;
            let from = self.members[i].applied_through;
            let mut failed = None;
            for (ordinal, event) in self.replay_log.iter().filter(|(o, _)| *o > from) {
                match registry.deliver(origin, event) {
                    // Outputs were already emitted once, by the old active.
                    Ok(_) => self.members[i].applied_through = *ordinal,
                    Err(e) => {
                        failed = Some((*ordinal, e.to_string()));
                        break;
                    }
                }
            }
            if let Some((ordinal, reason)) = failed {
                tracing::warn!(
                    candidate = idx,
                    ordinal,
                    reason = %reason,
                    "StandbyGroup: replay onto promotion candidate failed; \
                     trying the next one"
                );
                self.members[i].needs_sync = true;
                last_failure = Some(GroupError::ReplayFailed { ordinal, reason });
                continue;
            }

            // Publish.
            self.coord.mark_unhealthy(old_active);
            self.members[old_active as usize].role = MemberRole::Standby;
            self.active_index = idx;
            self.members[i].role = MemberRole::Active;
            // X-1 epoch bump. Every promotion advances the term; a
            // future wire-fencing layer compares an incoming event's
            // term against the receiver's recorded term.
            self.term = self.term.saturating_add(1);
            match registry.snapshot(origin) {
                Ok(Some(snapshot)) => self.members[i].synced_through = snapshot.through_seq,
                Ok(None) => {}
                Err(e) => tracing::warn!(
                    error = %e,
                    "StandbyGroup: snapshot of the promoted active failed; \
                     the next sync retries"
                ),
            }
            return Ok(origin);
        }
        Err(last_failure.unwrap_or(GroupError::NoHealthyMember))
    }

    /// Sync state from the active to all standbys.
    ///
    /// Takes a snapshot of the active daemon and pushes it onto each
    /// standby via `registry.restore_from_snapshot`, so each standby's
    /// state matches the active's at snapshot time. The snapshot and the
    /// group's input boundary are read together, so each standby that
    /// restores records `applied_through = boundary` (CGRP-02); the replay
    /// log is then truncated to what every eligible standby has applied
    /// (CGRP-03), never on promotion.
    ///
    /// Returns the snapshot's `through_seq`.
    ///
    /// Partial failure: a standby whose restore fails keeps its previous
    /// `applied_through` and stays covered by the log, so the next sync
    /// (or a promotion that replays its missing inputs) catches it up.
    /// The bookkeeping of the standbys that did restore is recorded before
    /// the error is returned.
    pub fn sync_standbys(&mut self, registry: &DaemonRegistry) -> Result<u64, GroupError> {
        let active_origin = self.active_origin();

        // Take snapshot from active
        let snapshot = registry
            .snapshot(active_origin)
            .map_err(|e| GroupError::RegistryFailed(e.to_string()))?
            .ok_or_else(|| GroupError::RegistryFailed("active daemon is stateless".into()))?;

        let through_seq = snapshot.through_seq;
        // The snapshot and its input boundary are read under one `&mut
        // self`, so the snapshot covers exactly the inputs through
        // `boundary` (CGRP-02). Callers that deliver to the active
        // outside this group must serialize with it (CGRP-08).
        let boundary = self.next_input_seq.saturating_sub(1);
        let now = Instant::now();

        // Push snapshot state onto every standby and record per-
        // standby success. Iterate in two layers: collect origins
        // first (avoids holding a borrow on `self.members` while
        // calling out to the registry), then track success
        // membership so we can update bookkeeping precisely below.
        let standbys: Vec<(usize, u64)> = self
            .members
            .iter()
            .enumerate()
            .filter(|(_, m)| m.role == MemberRole::Standby)
            .map(|(i, m)| (i, self.coord.members()[m.index as usize].origin_hash))
            .collect();
        let mut succeeded: Vec<usize> = Vec::with_capacity(standbys.len());
        let mut first_err: Option<GroupError> = None;
        for (member_idx, standby_origin) in standbys {
            match registry.restore_from_snapshot(standby_origin, &snapshot) {
                Ok(()) => succeeded.push(member_idx),
                Err(e) => {
                    first_err = Some(GroupError::RegistryFailed(e.to_string()));
                    break;
                }
            }
        }

        // Update bookkeeping for each standby that successfully
        // restored. Standbys that failed (or that we never reached
        // after a mid-loop break) keep their previous tracking.
        for &i in &succeeded {
            let member = &mut self.members[i];
            member.synced_through = through_seq;
            member.applied_through = boundary;
            member.needs_sync = false;
            member.last_sync = Some(now);
        }
        // The active member's `synced_through` advances to the new
        // floor regardless of standby success — the snapshot was
        // taken from the active's own state, so its tracking
        // matches reality even if no standby received it.
        for member in &mut self.members {
            if member.role == MemberRole::Active {
                member.synced_through = through_seq;
            }
        }

        // Drop only what every promotable standby already includes. A
        // standby that failed this sync keeps its older ordinal, and the
        // log keeps what it needs.
        self.truncate_replay_log();

        if let Some(err) = first_err {
            return Err(err);
        }

        Ok(through_seq)
    }

    /// Promote a standby to active after the current active fails.
    ///
    /// Tries the promotable standbys (healthy, synced since placement,
    /// still covered by the replay log), most caught-up first, replaying
    /// each one's missing inputs from the log in order. The first whose
    /// replay succeeds is published; a candidate whose replay fails is
    /// marked unpromotable until re-synced and the next is tried
    /// (CGRP-04). Returns the new active's origin_hash.
    ///
    /// Errors: `GroupError::NoHealthyMember` when no standby is
    /// promotable at all, and `GroupError::ReplayFailed` only when there
    /// were candidates and every attempted replay failed.
    pub fn promote(
        &mut self,
        _daemon_factory: impl Fn() -> Box<dyn MeshDaemon>,
        registry: &DaemonRegistry,
        _scheduler: &Scheduler,
    ) -> Result<u64, GroupError> {
        let old_active = self.active_index;

        // The search for a replacement runs FIRST; only if it
        // succeeds do we mutate the old active's state. If we instead
        // demoted `old_active` first and the search then returned
        // `NoHealthyMember`, the function would exit with `Err` but
        // leave `self.active_index` pointing at the now-unhealthy,
        // now-`Standby`-roled `old_active`. A subsequent
        // `on_node_recovery` for that member only marks it healthy —
        // it doesn't restore the `Active` role — so the group would
        // be silently demoted forever.
        // Candidates: promotable standbys, most caught-up first. A
        // standby the log cannot bring to the head (never synced since
        // the log was truncated past it, or tainted by a failed replay)
        // is never promoted over a partial history.
        let mut candidates: Vec<(u64, u8)> = self
            .members
            .iter()
            .filter(|m| m.index != old_active && self.is_promotable(m))
            .map(|m| (m.applied_through, m.index))
            .collect();
        candidates.sort_by(|a, b| b.0.cmp(&a.0).then(a.1.cmp(&b.1)));
        let ordered: Vec<u8> = candidates.into_iter().map(|(_, idx)| idx).collect();
        self.promote_first_replayable(old_active, ordered, registry)
    }

    /// Handle failure of a node.
    ///
    /// If the active's node failed, triggers promotion.
    /// If a standby's node failed, attempts re-placement.
    pub fn on_node_failure<F>(
        &mut self,
        failed_node_id: u64,
        daemon_factory: F,
        scheduler: &Scheduler,
        registry: &DaemonRegistry,
    ) -> Result<Option<u64>, GroupError>
    where
        F: Fn() -> Box<dyn MeshDaemon>,
    {
        let affected = self.coord.members_on_node(failed_node_id);
        let active_failed = affected.contains(&self.active_index);

        // Mark all affected as unhealthy
        for &index in &affected {
            self.coord.mark_unhealthy(index);
        }

        // If active failed, promote
        let new_active = if active_failed {
            Some(self.promote(&daemon_factory, registry, scheduler)?)
        } else {
            None
        };

        // Re-place failed standbys
        let requirements = daemon_factory().requirements();
        let mut exclude: HashSet<u64> = HashSet::new();
        exclude.insert(failed_node_id);
        // CGRP-09: prefer a spare node over a surviving member's node.
        let survivors = self.coord.surviving_member_nodes(failed_node_id);

        for &index in &affected {
            if index == self.active_index {
                continue; // already promoted or is the new active
            }

            // Place BEFORE touching the registry so a placement
            // failure leaves the slot recoverable. Mirror of
            // replica_group / fork_group fixes.
            let old_origin_hash = self.coord.members()[index as usize].origin_hash;

            let keypair = EntityKeypair::from_bytes(self.members[index as usize].keypair_secret);
            let entity_id_bytes: NodeId = *keypair.entity_id().as_bytes();

            let placement = match GroupCoordinator::place_with_spread_preferring(
                scheduler,
                &requirements,
                &exclude,
                &survivors,
            ) {
                Ok(p) => p,
                Err(e) => {
                    tracing::warn!(
                        index,
                        error = %e,
                        "StandbyGroup::on_node_failure: place_with_spread failed; \
                         slot left registered for later recovery (#7)"
                    );
                    continue;
                }
            };

            // Standby keypairs are stored per-member; the new
            // origin_hash matches the old. Atomic upsert via
            // `replace` — a single map operation that never leaves
            // the slot empty (the older `unregister` → `register`
            // sequence had a small window where the second step
            // could fail and orphan the slot).
            let _ = old_origin_hash;

            let daemon = daemon_factory();
            let host = DaemonHost::new(daemon, keypair, self.config.host_config.clone());
            registry.replace(host);

            self.coord
                .update_member_placement(index, placement.node_id, entity_id_bytes);
            self.members[index as usize].synced_through = 0;
            self.members[index as usize].applied_through = 0;
            // A fresh daemon: promotable only once a sync brings it to the
            // group's state (the failover design's eligibility rule).
            self.members[index as usize].needs_sync = true;
            self.members[index as usize].last_sync = None;
            exclude.insert(placement.node_id);
        }

        Ok(new_active)
    }

    /// Phase G slice 7 — `spawn` with score-based placement. Routes
    /// every member's placement decision through
    /// [`GroupCoordinator::place_member`].
    ///
    /// Member 0 is still the initial active; remaining members are
    /// standbys. Spread invariant preserved (each member on a
    /// distinct node).
    pub fn spawn_with_placement<F>(
        config: StandbyGroupConfig,
        daemon_factory: F,
        scheduler: &Scheduler,
        registry: &DaemonRegistry,
        placement: &dyn PlacementFilter,
        tie_break: &TieBreakContext<'_>,
    ) -> Result<Self, GroupError>
    where
        F: Fn() -> Box<dyn MeshDaemon>,
    {
        if config.member_count < 2 {
            return Err(GroupError::InvalidConfig(
                "standby group requires at least 2 members".into(),
            ));
        }

        let group_id = {
            use xxhash_rust::xxh3::xxh3_64;
            xxh3_64(&config.group_seed) as u32
        };

        let mut coord = GroupCoordinator::new(Strategy::RoundRobin);
        let mut members = Vec::with_capacity(config.member_count as usize);
        let mut used_nodes: HashSet<u64> = HashSet::new();

        // Capture the daemon's capability surface once.
        let prototype = daemon_factory();
        let requirements = prototype.requirements();
        let required = prototype.required_capabilities();
        let optional = prototype.optional_capabilities();
        drop(prototype);

        // CGRP-06: a constructor that fails partway unregisters the
        // hosts it registered, and only those.
        let mut rollback = super::group_coord::ConstructionRollback::new(registry);
        for index in 0..config.member_count {
            let keypair = super::replica_group::derive_replica_keypair(&config.group_seed, index);
            let origin_hash = keypair.origin_hash();
            let entity_id_bytes: NodeId = *keypair.entity_id().as_bytes();
            let keypair_secret = *keypair.secret_bytes();

            let artifact = Artifact::Daemon {
                daemon_id: entity_id_bytes,
                required: &required,
                optional: &optional,
            };

            let decision = GroupCoordinator::place_member(
                scheduler,
                &artifact,
                &requirements,
                &used_nodes,
                placement,
                tie_break,
            )?;
            let node_id = decision.node_id;
            used_nodes.insert(node_id);

            let daemon = daemon_factory();
            let host = DaemonHost::new(daemon, keypair, config.host_config.clone());
            registry.register(host)?;
            rollback.track(origin_hash);

            coord.add_member(MemberInfo {
                index,
                origin_hash,
                node_id,
                entity_id_bytes,
                healthy: true,
            });

            let role = if index == 0 {
                MemberRole::Active
            } else {
                MemberRole::Standby
            };

            members.push(StandbyInfo {
                index,
                role,
                synced_through: 0,
                applied_through: 0,
                needs_sync: false,
                last_sync: None,
                keypair_secret,
            });
        }

        rollback.commit();
        Ok(Self {
            group_id,
            config,
            active_index: 0,
            members,
            replay_log: VecDeque::new(),
            replay_log_bytes: 0,
            next_input_seq: 1,
            log_floor: 0,
            coord,
            term: 1,
        })
    }

    /// Phase G slice 7 — `promote` with score-based standby
    /// selection.
    ///
    /// Preserves v1's recovery-correctness contract: standbys with
    /// the most recent sync (`last_sync.is_some()` AND highest
    /// `synced_through`) are still preferred. The placement filter
    /// (with the LOCKED §7 tie-breaker) breaks ties AMONG
    /// equivalently-fresh standbys — does NOT override data
    /// freshness, because promoting a less-fresh standby would
    /// mean replaying the `buffered_since_sync` window over a
    /// stale base and silently losing pre-buffer state.
    ///
    /// Falls back to all healthy standbys (placement-scored) when
    /// no candidate has ever synced (legitimate during the first
    /// promote-before-sync window — `buffered_since_sync` covers
    /// every event since spawn in that case).
    ///
    /// Returns the new active's origin_hash, same as
    /// [`Self::promote`].
    pub fn promote_with_placement<F>(
        &mut self,
        daemon_factory: F,
        registry: &DaemonRegistry,
        scheduler: &Scheduler,
        placement: &dyn PlacementFilter,
        tie_break: &TieBreakContext<'_>,
    ) -> Result<u64, GroupError>
    where
        F: Fn() -> Box<dyn MeshDaemon>,
    {
        let old_active = self.active_index;

        // Candidates: promotable standbys, grouped by how caught up they
        // are (most first). Within a group the placement filter (with
        // the LOCKED §7 tie-breaker) orders them; it never overrides data
        // freshness. A candidate whose replay fails is skipped for the
        // next (CGRP-04).
        let mut tiers: std::collections::BTreeMap<std::cmp::Reverse<u64>, Vec<u8>> =
            std::collections::BTreeMap::new();
        for m in self
            .members
            .iter()
            .filter(|m| m.index != old_active && self.is_promotable(m))
        {
            tiers
                .entry(std::cmp::Reverse(m.applied_through))
                .or_default()
                .push(m.index);
        }
        if tiers.is_empty() {
            return Err(GroupError::NoHealthyMember);
        }

        let prototype = daemon_factory();
        let required = prototype.required_capabilities();
        let optional = prototype.optional_capabilities();
        drop(prototype);
        let artifact = Artifact::Daemon {
            daemon_id: [0u8; 32],
            required: &required,
            optional: &optional,
        };

        let mut ordered = Vec::new();
        for (_, mut remaining) in tiers {
            while !remaining.is_empty() {
                let nodes: Vec<u64> = remaining
                    .iter()
                    .map(|&idx| self.coord.members()[idx as usize].node_id)
                    .collect();
                let Some(chosen) =
                    scheduler.select_promotion_target(nodes, &artifact, placement, tie_break)
                else {
                    break; // the rest of this tier is vetoed
                };
                let Some(pos) = remaining
                    .iter()
                    .position(|&idx| self.coord.members()[idx as usize].node_id == chosen)
                else {
                    break;
                };
                ordered.push(remaining.remove(pos));
            }
        }
        if ordered.is_empty() {
            return Err(GroupError::NoHealthyMember);
        }
        self.promote_first_replayable(old_active, ordered, registry)
    }

    /// Phase G slice 7 — `on_node_failure` with score-based
    /// placement. Active failure triggers
    /// [`Self::promote_with_placement`]; standby re-placement
    /// routes through [`GroupCoordinator::place_member`].
    pub fn on_node_failure_with_placement<F>(
        &mut self,
        failed_node_id: u64,
        daemon_factory: F,
        scheduler: &Scheduler,
        registry: &DaemonRegistry,
        placement: &dyn PlacementFilter,
        tie_break: &TieBreakContext<'_>,
    ) -> Result<Option<u64>, GroupError>
    where
        F: Fn() -> Box<dyn MeshDaemon>,
    {
        let affected = self.coord.members_on_node(failed_node_id);
        let active_failed = affected.contains(&self.active_index);

        for &index in &affected {
            self.coord.mark_unhealthy(index);
        }

        let new_active = if active_failed {
            Some(self.promote_with_placement(
                &daemon_factory,
                registry,
                scheduler,
                placement,
                tie_break,
            )?)
        } else {
            None
        };

        let prototype = daemon_factory();
        let requirements = prototype.requirements();
        let required = prototype.required_capabilities();
        let optional = prototype.optional_capabilities();
        drop(prototype);

        let mut exclude: HashSet<u64> = HashSet::new();
        exclude.insert(failed_node_id);
        // CGRP-09: prefer a spare node over a surviving member's node.
        let survivors = self.coord.surviving_member_nodes(failed_node_id);

        for &index in &affected {
            if index == self.active_index {
                continue;
            }

            let keypair = EntityKeypair::from_bytes(self.members[index as usize].keypair_secret);
            let entity_id_bytes: NodeId = *keypair.entity_id().as_bytes();

            let artifact = Artifact::Daemon {
                daemon_id: entity_id_bytes,
                required: &required,
                optional: &optional,
            };

            let decision = match GroupCoordinator::place_member_preferring(
                scheduler,
                &artifact,
                &requirements,
                &exclude,
                &survivors,
                placement,
                tie_break,
            ) {
                Ok(p) => p,
                Err(e) => {
                    tracing::warn!(
                        index,
                        error = %e,
                        "StandbyGroup::on_node_failure_with_placement: place_member failed; \
                         slot left registered for later recovery"
                    );
                    continue;
                }
            };

            let daemon = daemon_factory();
            let host = DaemonHost::new(daemon, keypair, self.config.host_config.clone());
            registry.replace(host);

            self.coord
                .update_member_placement(index, decision.node_id, entity_id_bytes);
            self.members[index as usize].synced_through = 0;
            self.members[index as usize].applied_through = 0;
            // A fresh daemon: promotable only once a sync brings it to the
            // group's state (the failover design's eligibility rule).
            self.members[index as usize].needs_sync = true;
            self.members[index as usize].last_sync = None;
            exclude.insert(decision.node_id);
        }

        Ok(new_active)
    }

    /// Handle recovery of a node.
    ///
    /// Only re-marks members healthy if they are still registered in the
    /// `DaemonRegistry`. Prevents routing to origin_hashes that were
    /// unregistered during failure and never replaced.
    pub fn on_node_recovery(&mut self, recovered_node_id: u64, registry: &DaemonRegistry) {
        self.coord.on_node_recovery(recovered_node_id, registry);
    }

    /// Retry placement against the current healthy node pool for
    /// every member slot currently marked unhealthy. Caps at
    /// `MAX_RECOVERIES_PER_TICK` so a pathological "every slot
    /// unhealthy" state makes progress without wedging the caller.
    /// Returns the slot indices that were successfully placed.
    ///
    /// Skips `active_index` even when it is marked unhealthy: a
    /// blank `DaemonHost::new` here would `registry.replace` the
    /// live active and wipe its committed state. An unhealthy
    /// active requires `promote` (which transfers the latest
    /// standby snapshot + replays buffered events), not slot
    /// re-placement.
    fn try_recover_inner<F>(
        &mut self,
        scheduler: &Scheduler,
        registry: &DaemonRegistry,
        daemon_factory: F,
    ) -> Vec<u8>
    where
        F: Fn() -> Box<dyn MeshDaemon>,
    {
        const MAX_RECOVERIES_PER_TICK: usize = 4;
        let active_index = self.active_index;
        let unhealthy: Vec<u8> = self
            .coord
            .members()
            .iter()
            .filter(|m| !m.healthy && m.index != active_index)
            .map(|m| m.index)
            .take(MAX_RECOVERIES_PER_TICK)
            .collect();
        if unhealthy.is_empty() {
            return Vec::new();
        }

        let requirements = daemon_factory().requirements();
        let mut exclude: HashSet<u64> = self
            .coord
            .members()
            .iter()
            .filter(|m| m.healthy)
            .map(|m| m.node_id)
            .collect();
        let mut recovered = Vec::with_capacity(unhealthy.len());

        for index in unhealthy {
            let keypair = EntityKeypair::from_bytes(self.members[index as usize].keypair_secret);
            let entity_id_bytes: NodeId = *keypair.entity_id().as_bytes();

            let placement =
                match GroupCoordinator::place_with_spread(scheduler, &requirements, &exclude) {
                    Ok(p) => p,
                    Err(e) => {
                        tracing::trace!(
                            index,
                            error = %e,
                            "StandbyGroup::try_recover: place_with_spread still failing; \
                             slot remains unhealthy for next tick"
                        );
                        continue;
                    }
                };

            let daemon = daemon_factory();
            let host = DaemonHost::new(daemon, keypair, self.config.host_config.clone());
            registry.replace(host);

            self.coord
                .update_member_placement(index, placement.node_id, entity_id_bytes);
            self.members[index as usize].synced_through = 0;
            self.members[index as usize].applied_through = 0;
            // A fresh daemon: promotable only once a sync brings it to the
            // group's state (the failover design's eligibility rule).
            self.members[index as usize].needs_sync = true;
            self.members[index as usize].last_sync = None;
            exclude.insert(placement.node_id);
            recovered.push(index);
        }

        // X-1 epoch bump on any successful slot re-placement, matching
        // `ForkGroup::try_recover_inner` / `ReplicaGroup::try_recover_inner`.
        // A standby placed on a new node here is a membership change;
        // peers that still believe the slot lives on its old node must
        // observe a higher term so they can refresh routing before the
        // fenced wire-layer rejects their stale-term snapshot syncs.
        // No-op if every placement attempt failed.
        if !recovered.is_empty() {
            self.term = self.term.saturating_add(1);
        }
        recovered
    }

    /// Aggregate health.
    pub fn health(&self) -> GroupHealth {
        self.coord.health()
    }

    /// Whether the active member is healthy.
    pub fn active_healthy(&self) -> bool {
        self.coord.members()[self.active_index as usize].healthy
    }

    /// Get the active member's index.
    pub fn active_index(&self) -> u8 {
        self.active_index
    }

    /// Get the role of a member.
    pub fn member_role(&self, index: u8) -> Option<MemberRole> {
        self.members.get(index as usize).map(|m| m.role)
    }

    /// Get the sync sequence for a member.
    pub fn synced_through(&self, index: u8) -> Option<u64> {
        self.members.get(index as usize).map(|m| m.synced_through)
    }

    /// Number of inputs held in the replay log.
    pub fn buffered_event_count(&self) -> usize {
        self.replay_log.len()
    }

    /// The last group input ordinal a member's state includes.
    pub fn applied_through(&self, index: u8) -> Option<u64> {
        self.members.get(index as usize).map(|m| m.applied_through)
    }

    /// Get the group ID.
    pub fn group_id(&self) -> u32 {
        self.group_id
    }

    /// Get all member info from the coordinator.
    pub fn members(&self) -> &[MemberInfo] {
        self.coord.members()
    }

    /// Total member count.
    pub fn member_count(&self) -> u8 {
        self.coord.member_count()
    }

    /// Number of standbys (total - 1 active).
    pub fn standby_count(&self) -> u8 {
        self.coord.member_count().saturating_sub(1)
    }
}

impl crate::adapter::net::compute::UnhealthySlotRecovery for StandbyGroup {
    fn has_unhealthy_slots(&self) -> bool {
        // Only standby slots are recoverable here; an unhealthy
        // active must go through `promote`, not slot re-placement
        // (see `try_recover_inner`). Returning `true` for an
        // unhealthy-active-only state would make the recovery
        // tick fire repeatedly with nothing to do, since the
        // active slot is skipped inside `try_recover`.
        let active_index = self.active_index;
        self.coord
            .members()
            .iter()
            .any(|m| !m.healthy && m.index != active_index)
    }

    fn try_recover(
        &mut self,
        scheduler: &Scheduler,
        registry: &DaemonRegistry,
        daemon_factory: &dyn Fn() -> Box<dyn MeshDaemon>,
    ) -> Vec<u8> {
        self.try_recover_inner(scheduler, registry, daemon_factory)
    }
}

impl std::fmt::Debug for StandbyGroup {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StandbyGroup")
            .field("group_id", &format!("{:#x}", self.group_id))
            .field("active_index", &self.active_index)
            .field("members", &self.coord.member_count())
            .field("buffered_events", &self.replay_log.len())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::adapter::net::behavior::capability::{
        CapabilityAnnouncement, CapabilityFilter, CapabilitySet,
    };
    use crate::adapter::net::compute::DaemonError;
    use crate::adapter::net::state::causal::CausalLink;
    use bytes::Bytes;
    use std::sync::Arc;

    struct StatefulDaemon {
        value: u64,
    }

    impl StatefulDaemon {
        fn new() -> Self {
            Self { value: 0 }
        }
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
            Ok(vec![Bytes::from(self.value.to_le_bytes().to_vec())])
        }
        fn snapshot(&self) -> Option<Bytes> {
            Some(Bytes::from(self.value.to_le_bytes().to_vec()))
        }
        fn restore(&mut self, state: Bytes) -> Result<(), DaemonError> {
            if state.len() != 8 {
                return Err(DaemonError::RestoreFailed("bad size".into()));
            }
            self.value = u64::from_le_bytes(state[..8].try_into().unwrap());
            Ok(())
        }
    }

    fn make_event(seq: u64) -> CausalEvent {
        CausalEvent {
            link: CausalLink {
                origin_hash: 0xFFFF,
                horizon_encoded: 0,
                sequence: seq,
                parent_hash: 0,
            },
            payload: Bytes::from(format!("event-{}", seq)),
            received_at: seq * 1000,
        }
    }

    fn make_scheduler() -> Scheduler {
        use crate::adapter::net::behavior::fold::{capability_bridge, CapabilityFold, Fold};
        let fold: Arc<Fold<CapabilityFold>> =
            Arc::new(Fold::with_sweep_interval(std::time::Duration::ZERO));
        // Use a local_node_id NOT in the index so placement spreads
        // across indexed nodes instead of always picking local.
        let eid = crate::adapter::net::identity::EntityId::from_bytes([0u8; 32]);
        for node_id in [0x1111u64, 0x2222, 0x3333] {
            capability_bridge::apply_legacy_announcement(
                &fold,
                CapabilityAnnouncement::new(node_id, eid.clone(), 1, CapabilitySet::new()),
                None,
                0,
            )
            .expect("apply legacy announcement in fixture");
        }
        Scheduler::new(fold, 0xFFFF, CapabilitySet::new())
    }

    fn test_config(n: u8) -> StandbyGroupConfig {
        StandbyGroupConfig {
            member_count: n,
            group_seed: [55u8; 32],
            host_config: DaemonHostConfig::default(),
        }
    }

    #[test]
    fn test_spawn_standby_group() {
        let reg = DaemonRegistry::new();
        let sched = make_scheduler();

        let group = StandbyGroup::spawn(
            test_config(3),
            || Box::new(StatefulDaemon::new()),
            &sched,
            &reg,
        )
        .unwrap();

        assert_eq!(group.member_count(), 3);
        assert_eq!(group.standby_count(), 2);
        assert_eq!(group.active_index(), 0);
        assert_eq!(group.member_role(0), Some(MemberRole::Active));
        assert_eq!(group.member_role(1), Some(MemberRole::Standby));
        assert_eq!(group.member_role(2), Some(MemberRole::Standby));
        assert_eq!(group.health(), GroupHealth::Healthy);
        assert_eq!(reg.count(), 3);
    }

    #[test]
    fn test_minimum_two_members() {
        let reg = DaemonRegistry::new();
        let sched = make_scheduler();

        let err = StandbyGroup::spawn(
            test_config(1),
            || Box::new(StatefulDaemon::new()),
            &sched,
            &reg,
        )
        .unwrap_err();
        assert_eq!(
            err,
            GroupError::InvalidConfig("standby group requires at least 2 members".into())
        );
    }

    #[test]
    fn test_active_origin_delivers() {
        let reg = DaemonRegistry::new();
        let sched = make_scheduler();

        let mut group = StandbyGroup::spawn(
            test_config(3),
            || Box::new(StatefulDaemon::new()),
            &sched,
            &reg,
        )
        .unwrap();

        let active = group.active_origin();

        // Deliver events to active
        for seq in 1..=5 {
            let event = make_event(seq);
            let outputs = reg.deliver(active, &event).unwrap();
            assert_eq!(outputs.len(), 1);
            let val = u64::from_le_bytes(outputs[0].payload[..8].try_into().unwrap());
            assert_eq!(val, seq);
            group.on_event_delivered(event);
        }

        assert_eq!(group.buffered_event_count(), 5);
    }

    #[test]
    fn test_sync_standbys() {
        let reg = DaemonRegistry::new();
        let sched = make_scheduler();

        let mut group = StandbyGroup::spawn(
            test_config(3),
            || Box::new(StatefulDaemon::new()),
            &sched,
            &reg,
        )
        .unwrap();

        let active = group.active_origin();

        // Process some events
        for seq in 1..=10 {
            let event = make_event(seq);
            reg.deliver(active, &event).unwrap();
            group.on_event_delivered(event);
        }

        // Sync
        let through = group.sync_standbys(&reg).unwrap();
        assert_eq!(through, 10);
        assert_eq!(group.buffered_event_count(), 0);
        assert_eq!(group.synced_through(1), Some(10));
        assert_eq!(group.synced_through(2), Some(10));
    }

    /// Regression: a freshly-replaced standby has `synced_through = 0`
    /// and `last_sync = None` until the next sync_standbys cycle.
    /// Pre-fix, `promote()`'s `max_by_key(synced_through)` could
    /// pick that fresh standby over a previously-synced sibling
    /// whose `synced_through` was also reset to 0 by some earlier
    /// path — promoting a daemon with zero pre-buffer state and
    /// silently losing every event before the most recent sync.
    /// Fix prefers candidates with `last_sync.is_some()`; falls back
    /// to any healthy candidate only when nobody has ever synced.
    #[test]
    fn promote_prefers_synced_standby_over_freshly_replaced_one() {
        let reg = DaemonRegistry::new();
        let sched = make_scheduler();

        let mut group = StandbyGroup::spawn(
            test_config(3),
            || Box::new(StatefulDaemon::new()),
            &sched,
            &reg,
        )
        .unwrap();

        let active = group.active_origin();

        // Drive some events through, then sync — both standbys
        // now have last_sync = Some(_) and synced_through > 0.
        for seq in 1..=10 {
            let event = make_event(seq);
            reg.deliver(active, &event).unwrap();
            group.on_event_delivered(event);
        }
        group.sync_standbys(&reg).unwrap();

        // Identify the two standbys by index (everything that's
        // not the active).
        let standby_indices: Vec<u8> = (0..3u8).filter(|&i| i != group.active_index).collect();
        assert_eq!(standby_indices.len(), 2);

        // Force one of the standbys back to "freshly replaced"
        // shape by zeroing its tracking. This mirrors what
        // `on_node_failure`'s replacement path does at line 430-431.
        let idx_replaced = standby_indices[0];
        let idx_synced = standby_indices[1];
        group.members[idx_replaced as usize].synced_through = 0;
        group.members[idx_replaced as usize].applied_through = 0;
        group.members[idx_replaced as usize].last_sync = None;

        // Now drive new events and buffer them — the synced
        // standby's `synced_through` is still 10 from above. The
        // replaced standby's is 0.
        for seq in 11..=15 {
            let event = make_event(seq);
            reg.deliver(group.active_origin(), &event).unwrap();
            group.on_event_delivered(event);
        }
        // Skip the next sync to keep the replaced standby at
        // `last_sync = None`.

        // Active fails. Promote must pick the SYNCED standby, not
        // the freshly-replaced one — even if `synced_through`
        // were equal, the synced one has pre-buffer state we'd
        // otherwise lose. With our state, the synced one's
        // `synced_through = 10` exceeds the replaced one's `0`,
        // so `max_by_key` should already favor it; the test pins
        // the `last_sync.is_some()` filter for the case where
        // both have identical synced_through.
        group.coord.mark_unhealthy(group.active_index);
        let new_active = group
            .promote(|| Box::new(StatefulDaemon::new()), &reg, &sched)
            .unwrap();
        assert_eq!(
            group.active_index, idx_synced,
            "promote must pick the synced standby (idx={}), not the freshly-replaced one (idx={})",
            idx_synced, idx_replaced,
        );
        let _ = new_active;
    }

    /// Regression: pre-fix, a partial-failure mid-loop in
    /// `sync_standbys` skipped the entire bookkeeping pass via `?`.
    /// Standbys that DID succeed had their daemon state rewritten
    /// to the new snapshot, but `synced_through` still pointed at
    /// the prior cycle's value AND `buffered_since_sync` was not
    /// cleared. A subsequent `promote()` could pick a (stale-by-
    /// tracking) successfully-restored standby and replay
    /// `buffered_since_sync` on top, double-executing every event
    /// between the previous sync and the just-failed sync's
    /// `through_seq`. The fix records bookkeeping per-standby on
    /// success and only clears the buffer when ALL standbys synced.
    #[test]
    fn sync_standbys_partial_failure_records_per_standby_progress() {
        let reg = DaemonRegistry::new();
        let sched = make_scheduler();

        let mut group = StandbyGroup::spawn(
            test_config(3),
            || Box::new(StatefulDaemon::new()),
            &sched,
            &reg,
        )
        .unwrap();

        // First clean sync — establishes a baseline `synced_through`.
        for seq in 1..=5 {
            let event = make_event(seq);
            reg.deliver(group.active_origin(), &event).unwrap();
            group.on_event_delivered(event);
        }
        group.sync_standbys(&reg).unwrap();
        assert_eq!(group.buffered_event_count(), 0);
        let pre_synced_1 = group.synced_through(1).unwrap();
        let pre_synced_2 = group.synced_through(2).unwrap();
        assert_eq!(pre_synced_1, 5);
        assert_eq!(pre_synced_2, 5);

        // Buffer some new events, then unregister the SECOND standby
        // so its restore_from_snapshot returns NotFound mid-loop.
        for seq in 6..=10 {
            let event = make_event(seq);
            reg.deliver(group.active_origin(), &event).unwrap();
            group.on_event_delivered(event);
        }
        let standby_origins: Vec<u64> = group
            .members
            .iter()
            .filter(|m| m.role == MemberRole::Standby)
            .map(|m| group.coord.members()[m.index as usize].origin_hash)
            .collect();
        assert_eq!(standby_origins.len(), 2);
        // Drop the 2nd standby so restore fails for it.
        reg.unregister(standby_origins[1]).unwrap();

        // Second sync — should fail mid-loop. The first standby's
        // restore succeeded so its bookkeeping must reflect the
        // new snapshot; the second standby's bookkeeping must NOT
        // advance.
        let result = group.sync_standbys(&reg);
        assert!(
            result.is_err(),
            "sync_standbys must surface the standby restore failure",
        );

        // First standby's tracking advanced (state and bookkeeping
        // are coherent). Pre-fix the bookkeeping was skipped, so
        // promote would treat this standby as still synced through
        // the old `pre_synced_1` and replay the buffered range on
        // top of an already-restored state.
        assert_eq!(
            group.synced_through(1),
            Some(10),
            "first standby successfully restored — tracking must reflect the new snapshot",
        );
        // Second standby's tracking did NOT advance — its state is
        // still at the prior sync.
        assert_eq!(
            group.synced_through(2),
            Some(pre_synced_2),
            "failed-standby tracking must NOT advance",
        );
        // Buffer must be RETAINED on partial failure so the next
        // sync cycle has the events the failed standby still owes.
        assert!(
            group.buffered_event_count() > 0,
            "buffered_since_sync must be retained on partial failure",
        );
    }

    /// X-1 epoch scaffolding: every successful `promote` bumps
    /// the `term` counter. A future cross-node fencing layer uses
    /// this to reject events from a stale active after a
    /// partition heal; this test pins the local bump semantic.
    #[test]
    fn promote_bumps_term_counter() {
        let reg = DaemonRegistry::new();
        let sched = make_scheduler();
        let mut group = StandbyGroup::spawn(
            test_config(3),
            || Box::new(StatefulDaemon::new()),
            &sched,
            &reg,
        )
        .unwrap();

        // Spawn-time active is term 1.
        assert_eq!(group.term(), 1);

        // First promote → term 2.
        let _ = group
            .promote(|| Box::new(StatefulDaemon::new()), &reg, &sched)
            .expect("first promote");
        assert_eq!(group.term(), 2);

        // Second promote → term 3. Drives the term advancement
        // documented for partition-heal fencing.
        let _ = group
            .promote(|| Box::new(StatefulDaemon::new()), &reg, &sched)
            .expect("second promote");
        assert_eq!(group.term(), 3);
    }

    /// X-19 regression: a `promote` that picks a succeeded standby
    /// after a partial `sync_standbys` must NOT replay buffered
    /// events that the chosen standby already received via the
    /// snapshot. The pre-fix path replayed the entire buffer
    /// unconditionally, doubling every side-effect inside the
    /// `[old_synced_through, new_synced_through]` range — silent
    /// state corruption on the promoted daemon.
    #[test]
    fn promote_does_not_double_apply_events_within_synced_range() {
        let reg = DaemonRegistry::new();
        let sched = make_scheduler();

        let mut group = StandbyGroup::spawn(
            test_config(3),
            || Box::new(StatefulDaemon::new()),
            &sched,
            &reg,
        )
        .unwrap();

        // Baseline: drive 5 events through the active and sync
        // both standbys cleanly. Each successful event bumps
        // StatefulDaemon::value by 1, so the active's value is 5
        // and both standbys' snapshots restore to value=5.
        for seq in 1..=5 {
            let event = make_event(seq);
            reg.deliver(group.active_origin(), &event).unwrap();
            group.on_event_delivered(event);
        }
        group.sync_standbys(&reg).unwrap();

        // Buffer events 6..=10 on the active, then drop standby 2
        // so its restore fails inside the next sync — exactly the
        // partial-failure shape the audit calls out.
        for seq in 6..=10 {
            let event = make_event(seq);
            reg.deliver(group.active_origin(), &event).unwrap();
            group.on_event_delivered(event);
        }
        let standby_2_origin = group
            .members
            .iter()
            .find(|m| m.role == MemberRole::Standby && m.index == 2)
            .map(|m| group.coord.members()[m.index as usize].origin_hash)
            .expect("standby 2");
        reg.unregister(standby_2_origin).unwrap();

        // Partial sync: standby 1 receives the snapshot (value=10
        // post-restore), standby 2 errors out mid-loop. Buffer is
        // retained so a future cycle can still recover standby 2.
        let _ = group.sync_standbys(&reg);
        assert_eq!(group.synced_through(1), Some(10));
        assert!(group.buffered_event_count() > 0);

        // Promote — must pick standby 1 (highest synced_through).
        let new_active = group
            .promote(|| Box::new(StatefulDaemon::new()), &reg, &sched)
            .expect("promote should pick the succeeded standby");

        // With the fix: every buffered event has sequence ≤ 10
        // (the new active's synced_through), so all are filtered.
        // StatefulDaemon::value stays at 10. Pre-fix the replay
        // unconditionally fired `process` for each of events
        // 6..=10, pushing value to 15.
        let value = reg
            .with_host(new_active, |host| {
                let snap = host.take_snapshot().expect("snapshot");
                u64::from_le_bytes(snap.state[..8].try_into().expect("8 bytes"))
            })
            .expect("with_host");
        assert_eq!(
            value, 10,
            "promote must not double-apply events already in the new active's snapshot"
        );
    }

    /// Regression for BUG_AUDIT_2026_04_30_CORE.md #103: pre-fix
    /// `promote` mutated `active`'s health and role to
    /// `Unhealthy`/`Standby` BEFORE searching for a replacement.
    /// If the search returned `NoHealthyMember`, the function
    /// exited with `Err` but left `self.active_index` pointing
    /// at the now-unhealthy, now-`Standby`-roled `old_active`.
    /// `on_node_recovery` only marks healthy — it doesn't
    /// restore the `Active` role — so the group was silently
    /// demoted forever.
    ///
    /// We pin the fix by:
    ///   1. Building a 3-member group with one active and two standbys.
    ///   2. Marking BOTH standbys unhealthy so promote will fail.
    ///   3. Calling `promote()` and asserting `Err(NoHealthyMember)`.
    ///   4. Asserting the group is still in its pre-promote state:
    ///      `active_origin`, `active_index`, and the active role
    ///      are unchanged. Pre-fix this would have flipped the
    ///      active to `Standby` + `Unhealthy`.
    #[test]
    fn promote_does_not_half_mutate_on_no_healthy_member() {
        let reg = DaemonRegistry::new();
        let sched = make_scheduler();

        let mut group = StandbyGroup::spawn(
            test_config(3),
            || Box::new(StatefulDaemon::new()),
            &sched,
            &reg,
        )
        .unwrap();

        let pre_active_origin = group.active_origin();
        let pre_active_index = group.active_index();

        // Mark every non-active member unhealthy so promote can't
        // find a replacement.
        let total = group.coord.member_count();
        for idx in 0..total {
            if idx != pre_active_index {
                group.coord.mark_unhealthy(idx);
            }
        }

        // Promotion must fail.
        let err = group
            .promote(|| Box::new(StatefulDaemon::new()), &reg, &sched)
            .expect_err("promote must fail when no healthy standby exists");
        assert!(matches!(err, GroupError::NoHealthyMember));

        // Group state must NOT have been mutated. Pre-fix this
        // would have flipped the active to Standby + Unhealthy
        // before discovering there was no replacement.
        assert_eq!(
            group.active_origin(),
            pre_active_origin,
            "active_origin must be unchanged when promote fails"
        );
        assert_eq!(
            group.active_index(),
            pre_active_index,
            "active_index must be unchanged when promote fails"
        );
        assert_eq!(
            group.members[pre_active_index as usize].role,
            MemberRole::Active,
            "old active's role must NOT have been demoted to Standby"
        );
        assert!(
            group.active_healthy(),
            "old active's health must NOT have been flipped to Unhealthy"
        );
    }

    #[test]
    fn test_promote_on_active_failure() {
        let reg = DaemonRegistry::new();
        let sched = make_scheduler();

        let mut group = StandbyGroup::spawn(
            test_config(3),
            || Box::new(StatefulDaemon::new()),
            &sched,
            &reg,
        )
        .unwrap();

        let active = group.active_origin();

        // Process events and sync
        for seq in 1..=5 {
            let event = make_event(seq);
            reg.deliver(active, &event).unwrap();
            group.on_event_delivered(event);
        }
        group.sync_standbys(&reg).unwrap();

        // Process more events after sync (these buffer for replay)
        for seq in 6..=8 {
            let event = make_event(seq);
            reg.deliver(active, &event).unwrap();
            group.on_event_delivered(event);
        }
        assert_eq!(group.buffered_event_count(), 3);

        // Promote (simulating active failure)
        let new_active = group
            .promote(|| Box::new(StatefulDaemon::new()), &reg, &sched)
            .unwrap();

        // New active should be different from old
        assert_ne!(new_active, active);
        assert_eq!(group.active_origin(), new_active);
        assert_ne!(group.active_index(), 0);

        // The new active replayed the three post-sync inputs. The log
        // keeps them: the other standby, synced at ordinal 5, still
        // needs them if it is promoted next (CGRP-03).
        assert_eq!(group.applied_through(group.active_index()), Some(8));
        assert_eq!(group.buffered_event_count(), 3);

        // New active should be healthy
        assert!(group.active_healthy());
    }

    #[test]
    fn test_on_node_failure_active() {
        let reg = DaemonRegistry::new();
        // Place members on different nodes by using separate scheduler
        // queries per member. Since our scheduler always returns the same
        // first match, we test the promote logic directly.
        let sched = make_scheduler();

        let mut group = StandbyGroup::spawn(
            test_config(3),
            || Box::new(StatefulDaemon::new()),
            &sched,
            &reg,
        )
        .unwrap();

        // Process events and sync so standbys have synced_through > 0
        let active = group.active_origin();
        for seq in 1..=3 {
            let event = make_event(seq);
            reg.deliver(active, &event).unwrap();
            group.on_event_delivered(event);
        }
        group.sync_standbys(&reg).unwrap();

        // Directly test promotion (bypasses node-level failure)
        let old_active = group.active_origin();
        let new_active = group
            .promote(|| Box::new(StatefulDaemon::new()), &reg, &sched)
            .unwrap();

        assert_ne!(new_active, old_active);
        assert_eq!(group.active_origin(), new_active);
        assert!(group.active_healthy());
    }

    #[test]
    fn test_on_node_failure_standby_only() {
        let reg = DaemonRegistry::new();
        let sched = make_scheduler();

        let mut group = StandbyGroup::spawn(
            test_config(3),
            || Box::new(StatefulDaemon::new()),
            &sched,
            &reg,
        )
        .unwrap();

        let active_before = group.active_origin();

        // Mark a standby unhealthy (simulating its node failing
        // without affecting the active)
        group.coord.mark_unhealthy(1);

        assert_eq!(
            group.health(),
            GroupHealth::Degraded {
                healthy: 2,
                total: 3
            }
        );

        // Active should NOT have changed
        assert_eq!(group.active_origin(), active_before);
        assert!(group.active_healthy());
    }

    #[test]
    fn test_node_recovery() {
        let reg = DaemonRegistry::new();
        let sched = make_scheduler();

        let mut group = StandbyGroup::spawn(
            test_config(3),
            || Box::new(StatefulDaemon::new()),
            &sched,
            &reg,
        )
        .unwrap();

        let standby_node = group.members()[1].node_id;
        group.coord.mark_unhealthy(1);
        assert_eq!(
            group.health(),
            GroupHealth::Degraded {
                healthy: 2,
                total: 3
            }
        );

        group.on_node_recovery(standby_node, &reg);
        assert_eq!(group.health(), GroupHealth::Healthy);
    }

    #[test]
    fn test_deterministic_identity() {
        let reg1 = DaemonRegistry::new();
        let reg2 = DaemonRegistry::new();
        let sched = make_scheduler();

        let g1 = StandbyGroup::spawn(
            test_config(2),
            || Box::new(StatefulDaemon::new()),
            &sched,
            &reg1,
        )
        .unwrap();
        let g2 = StandbyGroup::spawn(
            test_config(2),
            || Box::new(StatefulDaemon::new()),
            &sched,
            &reg2,
        )
        .unwrap();

        assert_eq!(g1.group_id(), g2.group_id());
        assert_eq!(g1.active_origin(), g2.active_origin());
    }

    /// Regression: `sync_standbys` previously only updated
    /// bookkeeping (`synced_through`, `last_sync`); it never copied
    /// the active's snapshot bytes onto the standby daemons. On
    /// `promote()`, the picked standby was still in its initial
    /// default-constructed state (`StatefulDaemon::value == 0`),
    /// and `promote()` only replays `buffered_since_sync` (just
    /// cleared at the previous sync). Everything before the most
    /// recent sync was silently lost.
    ///
    /// This test:
    ///   1. Spawns a standby group with one stateful active.
    ///   2. Drives the active to `value = 5` (5 events).
    ///   3. Calls `sync_standbys` to push state to standbys.
    ///   4. Drives the active to `value = 8` (3 more events,
    ///      buffered as `buffered_since_sync`).
    ///   5. Promotes a standby.
    ///   6. Asserts the new active's `value == 8` (snapshot of 5 +
    ///      buffered 3).
    ///
    /// Pre-fix: the new active reads value=3 (only the buffered
    /// events; pre-sync value of 5 lost). Post-fix: value=8.
    #[test]
    fn sync_standbys_actually_restores_state_onto_standbys() {
        let reg = DaemonRegistry::new();
        let sched = make_scheduler();
        let mut group = StandbyGroup::spawn(
            test_config(2),
            || Box::new(StatefulDaemon::new()),
            &sched,
            &reg,
        )
        .unwrap();

        let active_origin = group.active_origin();

        // Drive active to value=5.
        for seq in 1..=5 {
            let ev = make_event(seq);
            // Deliver via registry (advances daemon state).
            reg.deliver(active_origin, &ev).unwrap();
            // Buffer for replay-on-promote (per sync contract).
            group.on_event_delivered(ev);
        }
        // Sanity: active is at 5.
        let snap = reg.snapshot(active_origin).unwrap().unwrap();
        let pre_sync_value = u64::from_le_bytes(snap.state[..8].try_into().unwrap());
        assert_eq!(pre_sync_value, 5);

        // Sync state onto the standby. After this, the standby's
        // daemon must hold value=5 too.
        group.sync_standbys(&reg).unwrap();

        // Verify: the standby's snapshot returns value=5 (the bug
        // would leave the standby at its default value=0).
        let standby_origin = group
            .members
            .iter()
            .find(|m| m.role == MemberRole::Standby)
            .map(|m| group.coord.members()[m.index as usize].origin_hash)
            .unwrap();
        let standby_snap = reg.snapshot(standby_origin).unwrap().unwrap();
        let standby_value = u64::from_le_bytes(standby_snap.state[..8].try_into().unwrap());
        assert_eq!(
            standby_value, 5,
            "standby must hold the active's pre-sync state after sync_standbys; \
             pre-fix this would be 0 because sync only updated bookkeeping"
        );

        // Drive active to value=8 (3 buffered events).
        for seq in 6..=8 {
            let ev = make_event(seq);
            reg.deliver(active_origin, &ev).unwrap();
            group.on_event_delivered(ev);
        }

        // Promote the standby. It replays buffered_since_sync (3
        // events) on top of the synced state (value=5), landing at 8.
        let new_active = group
            .promote(|| Box::new(StatefulDaemon::new()), &reg, &sched)
            .unwrap();

        let new_active_snap = reg.snapshot(new_active).unwrap().unwrap();
        let new_active_value = u64::from_le_bytes(new_active_snap.state[..8].try_into().unwrap());
        assert_eq!(
            new_active_value, 8,
            "promoted active must hold sync-state (5) + buffered events (3) = 8; \
             pre-fix this would be 3 because the standby's pre-sync state was 0"
        );
    }

    // ──────────────────────────────────────────────────────────────────
    // Phase G slice 7 — `*_with_placement` v2 wiring tests for
    // StandbyGroup. Mirror slice 5 / 6 coverage plus the
    // promote-specific contract: data freshness still wins over
    // placement score (recovery correctness preserved).
    // ──────────────────────────────────────────────────────────────────

    use crate::adapter::net::behavior::placement::{NodeId as PlacementNodeId, ResourceAxis};

    fn make_scheduler_and_index(node_ids: &[u64]) -> Scheduler {
        use crate::adapter::net::behavior::fold::{capability_bridge, CapabilityFold, Fold};
        let fold: Arc<Fold<CapabilityFold>> =
            Arc::new(Fold::with_sweep_interval(std::time::Duration::ZERO));
        let eid = crate::adapter::net::identity::EntityId::from_bytes([0u8; 32]);
        for &id in node_ids {
            capability_bridge::apply_legacy_announcement(
                &fold,
                CapabilityAnnouncement::new(id, eid.clone(), 1, CapabilitySet::new()),
                None,
                0,
            )
            .expect("apply legacy announcement in fixture");
        }
        // Use a local_node_id NOT in the index so placement spreads
        // across indexed nodes instead of always picking local.
        Scheduler::new(fold, 0xFFFF, CapabilitySet::new())
    }

    /// Permissive placement filter — every candidate scores 1.0.
    struct AllowAll;
    impl PlacementFilter for AllowAll {
        fn placement_score(&self, _: &PlacementNodeId, _: &Artifact<'_>) -> Option<f32> {
            Some(1.0)
        }
    }

    /// `spawn_with_placement` produces N members across distinct
    /// nodes when placement is permissive.
    #[test]
    fn spawn_with_placement_spreads_across_nodes() {
        let reg = DaemonRegistry::new();
        let sched = make_scheduler_and_index(&[0x1111, 0x2222, 0x3333]);
        let tb = TieBreakContext {
            rtt_lookup: None,
            resource_axis: ResourceAxis::Compute,
        };

        let group = StandbyGroup::spawn_with_placement(
            test_config(3),
            || Box::new(StatefulDaemon::new()),
            &sched,
            &reg,
            &AllowAll,
            &tb,
        )
        .expect("spawn_with_placement should succeed with 3 candidate nodes");

        assert_eq!(group.member_count(), 3);
        assert_eq!(group.standby_count(), 2);
        assert_eq!(group.active_index(), 0);
        assert_eq!(group.health(), GroupHealth::Healthy);
        let node_ids: HashSet<u64> = group.coord.members().iter().map(|m| m.node_id).collect();
        assert_eq!(
            node_ids.len(),
            3,
            "spread invariant: all 3 members on distinct nodes"
        );
    }

    /// `spawn_with_placement` rejects vetoed-everywhere filter.
    #[test]
    fn spawn_with_placement_returns_placement_failed_when_all_vetoed() {
        let reg = DaemonRegistry::new();
        let sched = make_scheduler_and_index(&[0x1111, 0x2222]);
        let tb = TieBreakContext {
            rtt_lookup: None,
            resource_axis: ResourceAxis::Compute,
        };

        struct VetoAll;
        impl PlacementFilter for VetoAll {
            fn placement_score(&self, _: &PlacementNodeId, _: &Artifact<'_>) -> Option<f32> {
                None
            }
        }

        let err = StandbyGroup::spawn_with_placement(
            test_config(2),
            || Box::new(StatefulDaemon::new()),
            &sched,
            &reg,
            &VetoAll,
            &tb,
        )
        .expect_err("VetoAll filter should make placement fail");

        assert!(matches!(err, GroupError::PlacementFailed(_)));
    }

    /// `promote_with_placement` STILL prefers the most-synced
    /// standby — placement score does NOT override data freshness.
    /// Pin the recovery-correctness invariant: even with a filter
    /// that pegs the LESS-synced standby's node to 1.0 and the
    /// most-synced standby's node to 0.0, promote_with_placement
    /// MUST pick the most-synced standby.
    #[test]
    fn promote_with_placement_prefers_synced_standby_over_higher_score() {
        let reg = DaemonRegistry::new();
        let sched = make_scheduler_and_index(&[0x1111, 0x2222, 0x3333]);
        let tb = TieBreakContext {
            rtt_lookup: None,
            resource_axis: ResourceAxis::Compute,
        };

        let mut group = StandbyGroup::spawn_with_placement(
            test_config(3),
            || Box::new(StatefulDaemon::new()),
            &sched,
            &reg,
            &AllowAll,
            &tb,
        )
        .unwrap();

        // Some inputs first, so a synced standby is ahead of a fresh one
        // (all members start at ordinal 0).
        let active = group.active_origin();
        for seq in 1..=3 {
            let event = make_event(seq);
            reg.deliver(active, &event).unwrap();
            group.on_event_delivered(event);
        }
        // Sync standbys so synced_through > 0 for all.
        group
            .sync_standbys(&reg)
            .expect("sync standbys before promote");

        // Manually mark only standby index 1 as freshly synced;
        // standby index 2 is reset to "never synced" — so the
        // promote roster is just standby 1.
        group.members[2].last_sync = None;
        group.members[2].synced_through = 0;
        group.members[2].applied_through = 0;

        let standby_1_node = group.coord.members()[1].node_id;
        let standby_2_node = group.coord.members()[2].node_id;

        // Filter prefers standby 2's node (the never-synced one).
        // Even so, promote_with_placement MUST pick standby 1 —
        // the synced one — because data freshness is the primary
        // signal, not placement score.
        struct PreferUnsynced {
            preferred_node: u64,
        }
        impl PlacementFilter for PreferUnsynced {
            fn placement_score(&self, t: &PlacementNodeId, _: &Artifact<'_>) -> Option<f32> {
                Some(if *t == self.preferred_node { 1.0 } else { 0.1 })
            }
        }
        let filter = PreferUnsynced {
            preferred_node: standby_2_node,
        };

        let new_active_origin = group
            .promote_with_placement(
                || Box::new(StatefulDaemon::new()),
                &reg,
                &sched,
                &filter,
                &tb,
            )
            .unwrap();

        // Standby 1 (synced) is now the active.
        assert_eq!(group.active_index(), 1);
        assert_eq!(group.member_role(1), Some(MemberRole::Active));
        let new_active_node = group.coord.members()[1].node_id;
        assert_eq!(
            new_active_node, standby_1_node,
            "synced standby on node {standby_1_node:#x} promoted, NOT unsynced standby on node {standby_2_node:#x}"
        );
        assert_eq!(new_active_origin, group.coord.members()[1].origin_hash);
    }

    /// `promote_with_placement` uses the placement filter to break
    /// ties AMONG equivalently-synced standbys. With two standbys
    /// at the same synced_through, the placement filter picks the
    /// higher-scoring one.
    #[test]
    fn promote_with_placement_breaks_ties_by_score_among_equivalently_synced() {
        let reg = DaemonRegistry::new();
        let sched = make_scheduler_and_index(&[0x1111, 0x2222, 0x3333]);
        let tb = TieBreakContext {
            rtt_lookup: None,
            resource_axis: ResourceAxis::Compute,
        };

        let mut group = StandbyGroup::spawn_with_placement(
            test_config(3),
            || Box::new(StatefulDaemon::new()),
            &sched,
            &reg,
            &AllowAll,
            &tb,
        )
        .unwrap();

        // Sync all standbys → both standbys (idx 1, 2) at the
        // same synced_through.
        group.sync_standbys(&reg).expect("sync standbys");

        let standby_1_node = group.coord.members()[1].node_id;
        let standby_2_node = group.coord.members()[2].node_id;
        assert_ne!(standby_1_node, standby_2_node);

        // Filter prefers standby 2's node — should be picked
        // because the two standbys are equivalently fresh, so
        // placement score is the deciding signal.
        struct PreferNode {
            preferred_node: u64,
        }
        impl PlacementFilter for PreferNode {
            fn placement_score(&self, t: &PlacementNodeId, _: &Artifact<'_>) -> Option<f32> {
                Some(if *t == self.preferred_node { 1.0 } else { 0.1 })
            }
        }
        let filter = PreferNode {
            preferred_node: standby_2_node,
        };

        group
            .promote_with_placement(
                || Box::new(StatefulDaemon::new()),
                &reg,
                &sched,
                &filter,
                &tb,
            )
            .unwrap();

        assert_eq!(group.active_index(), 2);
        let new_active_node = group.coord.members()[2].node_id;
        assert_eq!(
            new_active_node, standby_2_node,
            "when standbys are equivalently fresh, placement filter picks the highest scorer"
        );
    }

    /// `promote_with_placement` returns `NoHealthyMember` when no
    /// healthy standby exists, and DOES NOT mutate the group's
    /// active state — same half-mutation safety as v1 promote.
    #[test]
    fn promote_with_placement_does_not_half_mutate_on_no_healthy_member() {
        let reg = DaemonRegistry::new();
        let sched = make_scheduler_and_index(&[0x1111, 0x2222, 0x3333]);
        let tb = TieBreakContext {
            rtt_lookup: None,
            resource_axis: ResourceAxis::Compute,
        };

        let mut group = StandbyGroup::spawn_with_placement(
            test_config(3),
            || Box::new(StatefulDaemon::new()),
            &sched,
            &reg,
            &AllowAll,
            &tb,
        )
        .unwrap();

        let active_origin_pre = group.active_origin();
        let active_index_pre = group.active_index();

        // Mark every standby unhealthy.
        for idx in 1..group.member_count() {
            group.coord.mark_unhealthy(idx);
        }

        let err = group
            .promote_with_placement(
                || Box::new(StatefulDaemon::new()),
                &reg,
                &sched,
                &AllowAll,
                &tb,
            )
            .expect_err("no healthy standby → NoHealthyMember");
        assert_eq!(err, GroupError::NoHealthyMember);

        assert_eq!(
            group.active_origin(),
            active_origin_pre,
            "active_origin must be unchanged when promote_with_placement fails"
        );
        assert_eq!(
            group.active_index(),
            active_index_pre,
            "active_index must be unchanged when promote_with_placement fails"
        );
        assert_eq!(
            group.member_role(active_index_pre),
            Some(MemberRole::Active)
        );
    }

    /// `on_node_failure_with_placement` triggers
    /// `promote_with_placement` on active failure and re-places
    /// failed standbys via `place_member`.
    #[test]
    fn on_node_failure_with_placement_promotes_active_and_replaces_standby() {
        let reg = DaemonRegistry::new();
        let sched = make_scheduler_and_index(&[0x1111, 0x2222, 0x3333]);
        let tb = TieBreakContext {
            rtt_lookup: None,
            resource_axis: ResourceAxis::Compute,
        };

        let mut group = StandbyGroup::spawn_with_placement(
            test_config(3),
            || Box::new(StatefulDaemon::new()),
            &sched,
            &reg,
            &AllowAll,
            &tb,
        )
        .unwrap();
        let active_node = group.coord.members()[group.active_index() as usize].node_id;

        let new_active = group
            .on_node_failure_with_placement(
                active_node,
                || Box::new(StatefulDaemon::new()),
                &sched,
                &reg,
                &AllowAll,
                &tb,
            )
            .unwrap();

        assert!(
            new_active.is_some(),
            "active failure → promote returns Some"
        );
        assert_ne!(group.active_index(), 0, "active is no longer index 0");
    }

    /// Regression: `try_recover` must skip the active slot even when
    /// `coord.mark_unhealthy(active_index)` is set. Pre-fix the
    /// recovery path constructed a fresh `DaemonHost::new` and
    /// `registry.replace`d the live active, wiping committed state
    /// and resetting `synced_through` / `last_sync`. Active recovery
    /// belongs to `promote`, not slot re-placement; the recovery
    /// trait must also report `has_unhealthy_slots() == false` when
    /// only the active is unhealthy, so the meshos tick doesn't busy-
    /// loop calling `try_recover` with nothing to do.
    #[test]
    fn try_recover_skips_unhealthy_active_and_preserves_state() {
        use crate::adapter::net::compute::UnhealthySlotRecovery;

        let reg = DaemonRegistry::new();
        let sched = make_scheduler();

        let mut group = StandbyGroup::spawn(
            test_config(3),
            || Box::new(StatefulDaemon::new()),
            &sched,
            &reg,
        )
        .unwrap();

        // Advance the active's state so a clobber is detectable.
        let active_origin_before = group.active_origin();
        for seq in 1..=5 {
            let event = make_event(seq);
            reg.deliver(active_origin_before, &event).unwrap();
            group.on_event_delivered(event);
        }
        group.sync_standbys(&reg).unwrap();
        let snapshot_before = reg.snapshot(active_origin_before).unwrap().unwrap();

        // Simulate active node being briefly flagged unhealthy.
        let active_index = group.active_index();
        group.coord.mark_unhealthy(active_index);

        // Recovery probe must NOT advertise work when only the active
        // is unhealthy — promote, not recover, is the right tool.
        assert!(
            !group.has_unhealthy_slots(),
            "has_unhealthy_slots must skip the active slot; only standby slots are recoverable",
        );

        let recovered = group.try_recover(&sched, &reg, &|| Box::new(StatefulDaemon::new()));
        assert!(
            !recovered.contains(&active_index),
            "try_recover must NOT include the active index in the recovered set",
        );

        // Active's daemon-host state is untouched: same origin, same
        // serialized snapshot bytes.
        assert_eq!(
            group.active_origin(),
            active_origin_before,
            "active origin must be unchanged after a try_recover on the active slot",
        );
        let snapshot_after = reg.snapshot(active_origin_before).unwrap().unwrap();
        assert_eq!(
            snapshot_before.state, snapshot_after.state,
            "active's daemon state must be preserved; try_recover must not replace the live active",
        );

        // The standby slots remain healthy too, so no spurious work.
        assert_eq!(
            group.members().iter().filter(|m| m.healthy).count(),
            2,
            "two standbys still healthy",
        );
    }

    /// Regression: every successful standby-slot re-placement in
    /// `try_recover` must bump `term`, matching
    /// `ForkGroup::try_recover_inner` / `ReplicaGroup::try_recover_inner`.
    /// Pre-fix the bump was missing — a sibling that still routed
    /// snapshot syncs to the slot's old node would never observe a
    /// higher term and would keep targeting the wrong node.
    #[test]
    fn try_recover_bumps_term_on_standby_replacement() {
        use crate::adapter::net::compute::UnhealthySlotRecovery;

        let reg = DaemonRegistry::new();
        let sched = make_scheduler();
        let mut group = StandbyGroup::spawn(
            test_config(3),
            || Box::new(StatefulDaemon::new()),
            &sched,
            &reg,
        )
        .unwrap();
        let term_before = group.term();

        // Mark a standby unhealthy so try_recover has work to do.
        let active_index = group.active_index();
        let standby_index: u8 = (0u8..group.member_count())
            .find(|i| *i != active_index)
            .unwrap();
        group.coord.mark_unhealthy(standby_index);

        let recovered = group.try_recover(&sched, &reg, &|| Box::new(StatefulDaemon::new()));
        assert!(
            !recovered.is_empty(),
            "test fixture's scheduler must be able to re-place the standby",
        );
        assert_eq!(
            group.term(),
            term_before.saturating_add(1),
            "term must advance once on successful slot re-placement",
        );

        // Idle try_recover (no unhealthy slots) does NOT bump.
        let term_after_first = group.term();
        let _ = group.try_recover(&sched, &reg, &|| Box::new(StatefulDaemon::new()));
        assert_eq!(
            group.term(),
            term_after_first,
            "no-op try_recover must not advance term",
        );
    }

    /// Companion: when a standby IS unhealthy alongside an unhealthy
    /// active, `try_recover` repairs the standby and leaves the active
    /// alone. `has_unhealthy_slots` returns true on account of the
    /// standby, not the active.
    #[test]
    fn try_recover_repairs_standby_even_when_active_also_unhealthy() {
        use crate::adapter::net::compute::UnhealthySlotRecovery;

        let reg = DaemonRegistry::new();
        let sched = make_scheduler();

        let mut group = StandbyGroup::spawn(
            test_config(3),
            || Box::new(StatefulDaemon::new()),
            &sched,
            &reg,
        )
        .unwrap();
        let active_index = group.active_index();
        let active_origin_before = group.active_origin();

        // Mark the active AND a standby unhealthy.
        group.coord.mark_unhealthy(active_index);
        let standby_index: u8 = (0u8..group.member_count())
            .find(|i| *i != active_index)
            .unwrap();
        group.coord.mark_unhealthy(standby_index);

        assert!(group.has_unhealthy_slots(), "standby slot is recoverable");
        let recovered = group.try_recover(&sched, &reg, &|| Box::new(StatefulDaemon::new()));
        assert!(!recovered.contains(&active_index), "active still skipped",);
        assert_eq!(
            group.active_origin(),
            active_origin_before,
            "active origin preserved",
        );
    }

    /// `spawn` (v1) is unchanged after the v2 surface lands.
    #[test]
    fn spawn_v1_path_unchanged_after_v2_added() {
        let reg = DaemonRegistry::new();
        let sched = make_scheduler();
        let group = StandbyGroup::spawn(
            test_config(3),
            || Box::new(StatefulDaemon::new()),
            &sched,
            &reg,
        )
        .unwrap();
        assert_eq!(group.member_count(), 3);
        assert_eq!(group.active_index(), 0);
        assert_eq!(group.health(), GroupHealth::Healthy);
    }

    // ── BUG_AUDIT_2026_11_14 E1b: CGRP-02/03/04 ────────────────────────

    fn value_of(reg: &DaemonRegistry, origin: u64) -> u64 {
        let snap = reg.snapshot(origin).unwrap().expect("stateful daemon");
        u64::from_le_bytes(snap.state[..8].try_into().unwrap())
    }

    fn event_from(producer: u64, seq: u64) -> CausalEvent {
        let mut e = make_event(seq);
        e.link.origin_hash = producer;
        e
    }

    fn deliver_to_active(group: &mut StandbyGroup, reg: &DaemonRegistry, event: CausalEvent) {
        reg.deliver(group.active_origin(), &event).unwrap();
        group.on_event_delivered(event);
    }

    /// CGRP-02: replay is decided in the group's input-ordinal space, not
    /// by comparing a producer's sequence with the active's output chain.
    /// Before the fix the snapshot's output sequence (10) made a second
    /// producer's input 1 look already applied, and promotion skipped it.
    #[test]
    fn promotion_replays_an_input_whose_producer_sequence_is_below_the_output_watermark() {
        let reg = DaemonRegistry::new();
        let sched = make_scheduler();
        let mut group = StandbyGroup::spawn(
            test_config(2),
            || Box::new(StatefulDaemon::new()),
            &sched,
            &reg,
        )
        .unwrap();
        for seq in 1..=10 {
            deliver_to_active(&mut group, &reg, event_from(0xAAAA, seq));
        }
        group.sync_standbys(&reg).unwrap();
        // A different producer's first input.
        deliver_to_active(&mut group, &reg, event_from(0xBBBB, 1));

        let new_active = group
            .promote(|| Box::new(StatefulDaemon::new()), &reg, &sched)
            .unwrap();
        assert_eq!(
            value_of(&reg, new_active),
            11,
            "every accepted input applied once"
        );
    }

    /// CGRP-03: a first promotion does not discard history a second
    /// standby still needs. Before the fix the first promotion cleared the
    /// shared buffer, and the next promotion lost the input.
    #[test]
    fn consecutive_promotions_lose_no_accepted_input() {
        let reg = DaemonRegistry::new();
        let sched = make_scheduler();
        let mut group = StandbyGroup::spawn(
            test_config(3),
            || Box::new(StatefulDaemon::new()),
            &sched,
            &reg,
        )
        .unwrap();
        for seq in 1..=4 {
            deliver_to_active(&mut group, &reg, make_event(seq));
        }
        group.sync_standbys(&reg).unwrap();
        deliver_to_active(&mut group, &reg, make_event(5));

        let first = group
            .promote(|| Box::new(StatefulDaemon::new()), &reg, &sched)
            .unwrap();
        assert_eq!(value_of(&reg, first), 5);
        // The new active fails before any further sync.
        group.coord.mark_unhealthy(group.active_index());
        let second = group
            .promote(|| Box::new(StatefulDaemon::new()), &reg, &sched)
            .unwrap();
        assert_ne!(second, first);
        assert_eq!(
            value_of(&reg, second),
            5,
            "the second promotion has input 5 too"
        );
    }

    /// A daemon whose next `fail_next` `process` calls fail.
    struct FlakyDaemon {
        value: u64,
        fail_next: Arc<std::sync::atomic::AtomicU32>,
    }
    impl MeshDaemon for FlakyDaemon {
        fn name(&self) -> &str {
            "flaky"
        }
        fn requirements(&self) -> CapabilityFilter {
            CapabilityFilter::default()
        }
        fn process(&mut self, _event: &CausalEvent) -> Result<Vec<Bytes>, DaemonError> {
            use std::sync::atomic::Ordering;
            if self
                .fail_next
                .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                .is_ok()
            {
                return Err(DaemonError::ProcessFailed("injected".into()));
            }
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

    /// CGRP-04 review follow-up: a standby placed as a replacement is not
    /// promotable until a sync. Its fresh daemon plus the log reproduces
    /// the active only if the active also started empty.
    #[test]
    fn a_replaced_standby_is_not_promoted_before_a_sync() {
        let reg = DaemonRegistry::new();
        let sched = make_scheduler();
        let factory = || -> Box<dyn MeshDaemon> { Box::new(StatefulDaemon::new()) };
        let mut group = StandbyGroup::spawn(test_config(2), factory, &sched, &reg).unwrap();
        deliver_to_active(&mut group, &reg, make_event(1));
        let standby = (0..2u8).find(|&i| i != group.active_index()).unwrap();
        let standby_node = group.coord.members()[standby as usize].node_id;
        group
            .on_node_failure(standby_node, factory, &sched, &reg)
            .unwrap();

        group.coord.mark_unhealthy(group.active_index());
        let outcome = group.promote(factory, &reg, &sched);
        assert!(
            matches!(outcome, Err(GroupError::NoHealthyMember)),
            "an unsynced replacement must not be promoted, got {outcome:?}"
        );
    }

    /// CGRP-04: a promotion whose replay fails is not published. Before
    /// the fix the replay error was discarded and `promote` returned the
    /// candidate as the healthy new active, missing the input.
    #[test]
    fn a_failed_replay_is_not_published_and_the_next_candidate_is_tried() {
        let reg = DaemonRegistry::new();
        let sched = make_scheduler();
        let fail_next = Arc::new(std::sync::atomic::AtomicU32::new(0));
        let f = fail_next.clone();
        let factory = move || -> Box<dyn MeshDaemon> {
            Box::new(FlakyDaemon {
                value: 0,
                fail_next: f.clone(),
            })
        };
        let mut group = StandbyGroup::spawn(test_config(3), &factory, &sched, &reg).unwrap();
        deliver_to_active(&mut group, &reg, make_event(1));
        let old_active = group.active_index();

        // The first candidate's replay fails; the second's succeeds.
        fail_next.store(1, std::sync::atomic::Ordering::SeqCst);
        let promoted = group.promote(&factory, &reg, &sched).unwrap();
        assert_eq!(
            value_of(&reg, promoted),
            1,
            "the published active has the input"
        );
        assert_ne!(group.active_index(), old_active);

        // A sync makes the earlier-failed candidate promotable again.
        // Then every replay fails: nothing is published.
        group.sync_standbys(&reg).unwrap();
        deliver_to_active(&mut group, &reg, make_event(2));
        group.coord.mark_unhealthy(group.active_index());
        let before = group.active_index();
        fail_next.store(u32::MAX, std::sync::atomic::Ordering::SeqCst);
        let outcome = group.promote(&factory, &reg, &sched);
        assert!(
            matches!(outcome, Err(GroupError::ReplayFailed { ordinal: 2, .. })),
            "a promotion with no successful replay must fail typed, got {outcome:?}"
        );
        assert_eq!(group.active_index(), before, "nothing was published");
    }

    /// CGRP-05: a promoted standby continues the group's one logical
    /// identity (the original active's chain), and its snapshot says so
    /// consistently. Before the fix the snapshot named the standby's own
    /// entity beside the adopted chain origin, and
    /// `StateSnapshot::from_bytes` rejected it.
    #[test]
    fn a_promoted_standbys_snapshot_names_the_identity_its_chain_continues() {
        let reg = DaemonRegistry::new();
        let sched = make_scheduler();
        let mut group = StandbyGroup::spawn(
            test_config(2),
            || Box::new(StatefulDaemon::new()),
            &sched,
            &reg,
        )
        .unwrap();
        let original = group.active_origin();
        for seq in 1..=3 {
            deliver_to_active(&mut group, &reg, make_event(seq));
        }
        group.sync_standbys(&reg).unwrap();
        let promoted = group
            .promote(|| Box::new(StatefulDaemon::new()), &reg, &sched)
            .unwrap();
        assert_ne!(promoted, original);

        let outputs = reg.deliver(promoted, &make_event(4)).unwrap();
        assert_eq!(
            outputs[0].link.origin_hash, original,
            "one chain across failover"
        );

        let snap = reg.snapshot(promoted).unwrap().expect("stateful");
        assert_eq!(snap.entity_id.origin_hash(), snap.chain_link.origin_hash);
        assert_eq!(snap.entity_id.origin_hash(), original);
        crate::adapter::net::state::snapshot::StateSnapshot::from_bytes(&snap.to_bytes())
            .expect("the promoted member's snapshot round-trips");
    }
}
