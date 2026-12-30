//! Keep-attached redial (`docs/internal/plans/RECONNECTION_LATENCY_PLAN.md`,
//! slice 2).
//!
//! Before this module nothing in core re-established a session: a node
//! whose peer restarted stayed on the dead session until the failure
//! detector, and a restarted node knew none of its former peers. Two halves
//! close that, because a Noise NK handshake can only be started by the side
//! that knows the other's static key:
//!
//! - **The restarting side** redials every peer it had dialed. With
//!   [`MeshNodeConfig::peer_store`](super::MeshNodeConfig::peer_store) set,
//!   every session this node initiates is recorded there (node id, Noise key,
//!   the address it dialed), and a node built on that store redials all of
//!   them in parallel the moment it starts.
//! - **The surviving side** keeps the peers it dialed attached: when such a
//!   peer's session goes quiet, its failure detector suspects it, or a newer
//!   capability era from it arrives through a third party (its process was
//!   replaced), the supervisor probes the session (NHS-02: only its holder
//!   can answer) and redials if nothing answers.
//!
//! The redial itself is an ordinary routed handshake to the recorded address
//! (`connect_via`; for an adjacent peer the relay is the peer itself), so the
//! responder's rotation gate decides it exactly as it decides any other.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use super::{AdapterError, MeshNode, NodeStatus, PROBES_PER_ROUND};

/// First retry after a failed redial. Doubles per failure up to
/// [`REDIAL_BACKOFF_CAP`], with jitter so that many survivors of one
/// restarted hub do not redial it in lockstep.
const REDIAL_BACKOFF_BASE: Duration = Duration::from_millis(100);

/// Longest wait between redial attempts of one peer.
const REDIAL_BACKOFF_CAP: Duration = Duration::from_secs(5);

/// Failures after which [`backoff`] waits for [`REDIAL_BACKOFF_CAP`].
const FAILURES_AT_CAP: u32 = 7;

/// A direct session silent for this many heartbeat intervals is suspect:
/// its peer heartbeats every interval, so three missed in a row is a
/// restart or an outage, well before the failure detector's verdict.
const SILENT_HEARTBEATS: u32 = 3;

/// What this node needs to dial a peer again: its Noise static key (an NK
/// initiator must know it) and the address it last dialed it at, which is
/// the peer itself for an adjacency or the relay of a routed session.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct DialInfo {
    pub(super) pubkey: [u8; 32],
    pub(super) via: SocketAddr,
}

/// Per kept peer: how to dial it and the retry schedule.
#[derive(Debug)]
struct Kept {
    info: DialInfo,
    /// Consecutive failed redials.
    failures: u32,
    /// No redial before this instant.
    not_before: Option<Instant>,
    /// A probe or a redial of this peer is running.
    busy: bool,
}

/// The node's keep-attached state. Shared between the node and its
/// dispatch context: the capability-part path cues a check when a kept
/// peer's era advances.
pub(super) struct Redial {
    /// The most recent [`DialInfo`] of every peer this node initiated a
    /// session to, kept or not.
    dialed: parking_lot::Mutex<HashMap<u64, DialInfo>>,
    /// The peers kept attached.
    kept: parking_lot::Mutex<HashMap<u64, Kept>>,
    /// Kept peers a cue made suspect, with the session it cast doubt on. An
    /// entry counts until that session is replaced or answers a probe: for a
    /// session across a relay it is the only sign of a dead peer, so losing
    /// it to a busy peer, a backoff or a failed redial would leave the dead
    /// session standing.
    cued: parking_lot::Mutex<HashMap<u64, u64>>,
    /// Kept peers whose authenticated traffic arrives from a new address
    /// (slice 6): redialed there at the next pass.
    moved: parking_lot::Mutex<HashMap<u64, SocketAddr>>,
    wake: tokio::sync::Notify,
    /// Where dialed peers persist, if anywhere.
    store: Option<PathBuf>,
    /// Held while the store is written, so that two writers cannot share the
    /// temporary file and a rewrite cannot replace what an append just added.
    writing: parking_lot::Mutex<()>,
}

impl Redial {
    /// Empty state, or the peers recorded in `store` (all kept attached).
    pub(super) fn new(store: Option<PathBuf>) -> Self {
        let mut dialed = HashMap::new();
        let mut kept = HashMap::new();
        if let Some(path) = &store {
            for (node_id, info) in load_store(path) {
                dialed.insert(node_id, info);
                kept.insert(node_id, Kept::new(info));
            }
        }
        Self {
            dialed: parking_lot::Mutex::new(dialed),
            kept: parking_lot::Mutex::new(kept),
            cued: parking_lot::Mutex::new(HashMap::new()),
            moved: parking_lot::Mutex::new(HashMap::new()),
            wake: tokio::sync::Notify::new(),
            store,
            writing: parking_lot::Mutex::new(()),
        }
    }

    /// A session to `node_id` was initiated through `info`. With a peer
    /// store, the peer is also kept attached and recorded there.
    pub(super) fn record_dial(&self, node_id: u64, info: DialInfo) {
        let changed = self.dialed.lock().insert(node_id, info) != Some(info);
        let mut kept = self.kept.lock();
        let mut added = false;
        if let Some(entry) = kept.get_mut(&node_id) {
            entry.info = info;
        } else if self.store.is_some() {
            kept.insert(node_id, Kept::new(info));
            added = true;
        }
        drop(kept);
        if added {
            self.persist_added(node_id, info);
        } else if changed {
            self.persist();
        }
    }

    /// Keep `node_id` attached with the dial info this node recorded for
    /// it. `false` when this node never dialed it.
    pub(super) fn keep(&self, node_id: u64) -> bool {
        let Some(info) = self.dialed.lock().get(&node_id).copied() else {
            return false;
        };
        self.keep_with(node_id, info);
        true
    }

    /// Keep `node_id` attached, dialing it through `info`.
    pub(super) fn keep_with(&self, node_id: u64, info: DialInfo) {
        self.dialed.lock().insert(node_id, info);
        self.kept
            .lock()
            .entry(node_id)
            .and_modify(|kept| kept.info = info)
            .or_insert_with(|| Kept::new(info));
        self.persist();
        self.wake.notify_one();
    }

    /// Stop keeping `node_id` attached. Its session, if any, is untouched.
    pub(super) fn release(&self, node_id: u64) -> bool {
        let removed = self.kept.lock().remove(&node_id).is_some();
        if removed {
            self.dialed.lock().remove(&node_id);
            self.cued.lock().remove(&node_id);
            self.persist();
        }
        removed
    }

    /// The peers kept attached.
    pub(super) fn kept_peers(&self) -> Vec<u64> {
        let mut peers: Vec<u64> = self.kept.lock().keys().copied().collect();
        peers.sort_unstable();
        peers
    }

    /// Something suggests `session_id`, held with `node_id`, may be stale (a
    /// newer capability era from the peer arrived). Checked at once if the
    /// peer is kept, or as soon as a check or backoff already under way ends.
    pub(super) fn cue(&self, node_id: u64, session_id: u64) {
        if self.kept.lock().contains_key(&node_id) {
            self.cued.lock().insert(node_id, session_id);
            self.wake.notify_one();
        }
    }

    /// Check the kept peers now rather than on the next tick if one of them
    /// `is_silent` that was not in `known`, which is brought up to date.
    pub(super) fn wake_for_silent(
        &self,
        known: &mut std::collections::HashSet<u64>,
        is_silent: impl Fn(u64) -> bool,
    ) {
        let silent: std::collections::HashSet<u64> = self
            .kept_peers()
            .into_iter()
            .filter(|id| is_silent(*id))
            .collect();
        if !silent.is_subset(known) {
            self.wake.notify_one();
        }
        *known = silent;
    }

    /// Take `node_id`'s cue if it is about `session_id`.
    fn take_cue(&self, node_id: u64, session_id: u64) -> bool {
        let mut cued = self.cued.lock();
        let about_it = cued.get(&node_id) == Some(&session_id);
        if about_it {
            cued.remove(&node_id);
        }
        about_it
    }

    /// How long until the first backoff of an idle kept peer ends. `None`
    /// when none is backing off.
    fn until_next_retry(&self, now: Instant) -> Option<Duration> {
        self.kept
            .lock()
            .values()
            .filter(|kept| !kept.busy)
            .filter_map(|kept| kept.not_before)
            .map(|at| at.saturating_duration_since(now))
            .min()
    }

    /// A kept peer's authenticated traffic arrives from `addr`, which is not
    /// where this node dials it (its NAT mapping moved, slice 6). Redial it
    /// there at the next pass.
    pub(super) fn cue_moved(&self, node_id: u64, addr: SocketAddr) {
        let moved = self
            .kept
            .lock()
            .get(&node_id)
            .is_some_and(|kept| kept.info.via != addr);
        if moved {
            self.moved.lock().insert(node_id, addr);
            self.wake.notify_one();
        }
    }

    /// Record a peer the store does not have yet by adding its line, so that
    /// connecting to N peers writes N lines and not N²/2. A peer that moved
    /// or was released still rewrites the store, which drops the old line.
    fn persist_added(&self, node_id: u64, info: DialInfo) {
        let Some(path) = &self.store else {
            return;
        };
        let appended = {
            let _writing = self.writing.lock();
            append_store(path, &store_line(node_id, info))
        };
        // No store yet, or one that will not take an append: write it whole.
        if appended.is_err() {
            self.persist();
        }
    }

    fn persist(&self) {
        let Some(path) = &self.store else {
            return;
        };
        let _writing = self.writing.lock();
        let kept = self.kept.lock();
        let mut lines: Vec<String> = kept
            .iter()
            .map(|(node_id, kept)| store_line(*node_id, kept.info))
            .collect();
        drop(kept);
        lines.sort();
        if let Err(e) = write_store(path, &lines) {
            tracing::warn!(path = %path.display(), error = %e, "peer store: write failed");
        }
    }
}

impl Kept {
    fn new(info: DialInfo) -> Self {
        Self {
            info,
            failures: 0,
            not_before: None,
            busy: false,
        }
    }
}

/// The failure count after one more. A peer that refused this node will do so
/// until a certificate or a setting changes, so there is no quick retry.
fn failures_after(failures: u32, refused: bool) -> u32 {
    let failures = failures.saturating_add(1);
    if refused {
        failures.max(FAILURES_AT_CAP)
    } else {
        failures
    }
}

/// The wait after `failures` consecutive failed redials of `node_id`:
/// [`REDIAL_BACKOFF_BASE`] doubling to [`REDIAL_BACKOFF_CAP`], minus up to a
/// quarter of jitter so survivors spread out.
fn backoff(node_id: u64, failures: u32) -> Duration {
    let shift = failures.saturating_sub(1).min(16);
    let full = REDIAL_BACKOFF_BASE
        .saturating_mul(1u32 << shift)
        .min(REDIAL_BACKOFF_CAP);
    let seed = node_id
        ^ u64::from(failures).rotate_left(32)
        ^ u64::from(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.subsec_nanos())
                .unwrap_or(0),
        );
    // splitmix64: plenty to decorrelate peers, no RNG dependency.
    let mut z = seed.wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^= z >> 31;
    let quarter = full / 4;
    let jitter_ns = u64::try_from(quarter.as_nanos()).unwrap_or(u64::MAX);
    let jitter = if jitter_ns == 0 { 0 } else { z % jitter_ns };
    full.saturating_sub(Duration::from_nanos(jitter))
}

/// The peer store format: one `<node id hex> <noise key hex> <address>`
/// line per peer, after a version comment. Lines that do not parse are
/// skipped (and logged), so a damaged entry costs that peer, not the store.
const STORE_HEADER: &str = "# net peer store v1";

fn load_store(path: &Path) -> Vec<(u64, DialInfo)> {
    let text = match std::fs::read_to_string(path) {
        Ok(text) => text,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Vec::new(),
        Err(e) => {
            tracing::warn!(path = %path.display(), error = %e, "peer store: read failed");
            return Vec::new();
        }
    };
    let mut out = Vec::new();
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        match parse_store_line(line) {
            Some(entry) => out.push(entry),
            None => {
                tracing::warn!(path = %path.display(), line, "peer store: skipping a malformed line")
            }
        }
    }
    out
}

fn store_line(node_id: u64, info: DialInfo) -> String {
    format!("{node_id:016x} {} {}", hex::encode(info.pubkey), info.via)
}

/// Add one line to an existing store. It begins with a line break, so that a
/// line cut short by a crash costs its own peer and not this one too; the
/// blank line that usually leaves is skipped on load.
fn append_store(path: &Path, line: &str) -> std::io::Result<()> {
    use std::io::Write;
    let mut store = std::fs::OpenOptions::new().append(true).open(path)?;
    store.write_all(format!("\n{line}\n").as_bytes())
}

fn parse_store_line(line: &str) -> Option<(u64, DialInfo)> {
    let mut fields = line.split_whitespace();
    let node_id = u64::from_str_radix(fields.next()?, 16).ok()?;
    let pubkey: [u8; 32] = hex::decode(fields.next()?).ok()?.try_into().ok()?;
    let via: SocketAddr = fields.next()?.parse().ok()?;
    if fields.next().is_some() {
        return None;
    }
    Some((node_id, DialInfo { pubkey, via }))
}

/// Replace the store atomically: write a sibling temporary file, then
/// rename it over the store.
fn write_store(path: &Path, lines: &[String]) -> std::io::Result<()> {
    let mut text = String::with_capacity(64 * (lines.len() + 1));
    text.push_str(STORE_HEADER);
    text.push('\n');
    for line in lines {
        text.push_str(line);
        text.push('\n');
    }
    let tmp = path.with_extension("tmp");
    std::fs::write(&tmp, text)?;
    std::fs::rename(&tmp, path)
}

/// Announcement pushes this node owes peers that attached to it through a
/// single-hop routed handshake (RECONNECTION_LATENCY_PLAN slice 4).
///
/// The push cannot go with the msg2: it would overtake the initiator's
/// install of its end and be dropped there. It used to wait a fixed settle
/// (`REPLAY_SETTLE`, 250 ms) instead, and until it arrived the initiator had
/// not pinned this node, so this node's first call to it paid for the
/// subscribe round trips. The initiator's first authenticated packet on the
/// new session proves its end is installed, so the push goes then; the
/// settle remains as the fallback for an initiator that sends nothing.
pub(super) struct FirstInboundPush {
    /// Peer node id -> the session the push is owed on.
    pending: dashmap::DashMap<u64, u64>,
    /// `pending.len()`, readable without a shard lock: the receive path
    /// asks on every authenticated packet and almost always hears "none".
    count: std::sync::atomic::AtomicUsize,
}

impl FirstInboundPush {
    pub(super) fn new() -> Self {
        Self {
            pending: dashmap::DashMap::new(),
            count: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    /// A push is owed to `peer` on `session`.
    pub(super) fn register(&self, peer: u64, session: u64) {
        if self.pending.insert(peer, session).is_none() {
            self.count
                .fetch_add(1, std::sync::atomic::Ordering::Release);
        }
    }

    /// Whether `peer` has not been heard on `session` yet, so that it may not
    /// have installed it.
    pub(super) fn owes(&self, peer: u64, session: u64) -> bool {
        self.count.load(std::sync::atomic::Ordering::Acquire) > 0
            && self.pending.get(&peer).is_some_and(|owed| *owed == session)
    }

    /// Claim the push owed to `peer` on `session`, if one is: `true`
    /// exactly once per registration, so the first inbound packet and the
    /// fallback settle never both push.
    pub(super) fn take(&self, peer: u64, session: u64) -> bool {
        if self.count.load(std::sync::atomic::Ordering::Acquire) == 0 {
            return false;
        }
        if self
            .pending
            .remove_if(&peer, |_, owed| *owed == session)
            .is_some()
        {
            self.count
                .fetch_sub(1, std::sync::atomic::Ordering::Release);
            true
        } else {
            false
        }
    }
}

/// The boot incarnations this node has accepted in restart proofs
/// (RECONNECTION_LATENCY_PLAN slice 3), per peer node id, with the entity
/// that signed them. A restart proof lets a handshake replace a live
/// session at once only when its incarnation is strictly newer than the
/// last one accepted for that entity, so a replayed msg1 (same incarnation)
/// or an older process's (lower) cannot.
pub(super) struct RestartGate {
    accepted: parking_lot::Mutex<HashMap<u64, (crate::adapter::net::identity::EntityId, u64)>>,
}

/// Bound on [`RestartGate`]'s map. Past it, entries for node ids with no
/// session are dropped first; an entry is only an optimisation (without
/// one, a restart proof is checked against the peer's pin instead).
const RESTART_GATE_CAPACITY: usize = 4096;

impl RestartGate {
    pub(super) fn new() -> Self {
        Self {
            accepted: parking_lot::Mutex::new(HashMap::new()),
        }
    }

    /// Does a verified restart proof from `entity` at `incarnation` prove a
    /// NEWER process than the one holding `node_id`'s session? With an
    /// accepted incarnation on record, the entity must be the same and the
    /// incarnation strictly higher. With none, the entity must be the one
    /// pinned for the node id (`pinned`): a proof from an entity this node
    /// cannot tie to the session proves nothing about it.
    pub(super) fn is_newer(
        &self,
        node_id: u64,
        entity: &crate::adapter::net::identity::EntityId,
        incarnation: u64,
        pinned: Option<&crate::adapter::net::identity::EntityId>,
    ) -> bool {
        match self.accepted.lock().get(&node_id) {
            Some((accepted_entity, accepted)) => {
                accepted_entity == entity && incarnation > *accepted
            }
            None => pinned == Some(entity),
        }
    }

    /// A session from `entity` at `incarnation` was installed for
    /// `node_id`. Keeps the highest incarnation per node id; `has_session`
    /// decides what to drop when the map is full.
    pub(super) fn record(
        &self,
        node_id: u64,
        entity: crate::adapter::net::identity::EntityId,
        incarnation: u64,
        has_session: impl Fn(u64) -> bool,
    ) {
        let mut accepted = self.accepted.lock();
        let keep = match accepted.get(&node_id) {
            Some((held_entity, held)) => *held_entity != entity || incarnation > *held,
            None => true,
        };
        if keep {
            accepted.insert(node_id, (entity, incarnation));
        }
        if accepted.len() > RESTART_GATE_CAPACITY {
            accepted.retain(|id, _| *id == node_id || has_session(*id));
        }
    }
}

/// The last handshakes that each node id was let in with, by initiator
/// ephemeral. A msg1 can be copied whole by whoever saw it, and signs nothing
/// that ages; this is what makes it good for one session.
#[derive(Default)]
pub(super) struct SpentMsg1 {
    by_node: parking_lot::Mutex<HashMap<u64, std::collections::VecDeque<[u8; 32]>>>,
}

/// Handshakes remembered per node id.
const SPENT_MSG1_PER_NODE: usize = 8;

impl SpentMsg1 {
    pub(super) fn contains(&self, node_id: u64, ephemeral: &[u8; 32]) -> bool {
        let by_node = self.by_node.lock();
        by_node.get(&node_id).is_some_and(|e| e.contains(ephemeral))
    }

    /// `has_session` decides what to drop when the map is full, as in
    /// [`RestartGate::record`].
    pub(super) fn record(
        &self,
        node_id: u64,
        ephemeral: [u8; 32],
        has_session: impl Fn(u64) -> bool,
    ) {
        let mut by_node = self.by_node.lock();
        let spent = by_node.entry(node_id).or_default();
        if spent.len() == SPENT_MSG1_PER_NODE {
            spent.pop_front();
        }
        spent.push_back(ephemeral);
        if by_node.len() > RESTART_GATE_CAPACITY {
            by_node.retain(|id, _| *id == node_id || has_session(*id));
        }
    }
}

/// A boot incarnation for a node that keeps no counter: the time, in
/// microseconds. It is above any counter, which goes up by one a boot.
pub(super) fn boot_incarnation_from_clock() -> u64 {
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);
    now.map_or(0, |t| u64::try_from(t.as_micros()).unwrap_or(u64::MAX))
}

/// This node's boot incarnation for restart proofs, kept in
/// `<peer store>.incarnation` when there is no other source: load,
/// increment, persist durably, and only then use it (the sensing plane's
/// boot protocol, `next_incarnation`). `None` when the counter cannot be
/// read or written — the node then sends no restart proof and its peers
/// fall back to probing, which is slower but never wrong.
pub(super) fn boot_incarnation_from_store(store: &Path) -> Option<u64> {
    use crate::adapter::net::behavior::sensing::{
        next_incarnation, IncarnationPersistence, PersistenceFault,
    };
    struct CounterFile(PathBuf);
    impl IncarnationPersistence for CounterFile {
        fn load(&mut self) -> Result<Option<u64>, PersistenceFault> {
            match std::fs::read_to_string(&self.0) {
                Ok(text) => text.trim().parse().map(Some).map_err(|_| PersistenceFault),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
                Err(_) => Err(PersistenceFault),
            }
        }
        fn store(&mut self, value: u64) -> Result<(), PersistenceFault> {
            use std::io::Write;
            let tmp = self.0.with_extension("incarnation.tmp");
            let mut file = std::fs::File::create(&tmp).map_err(|_| PersistenceFault)?;
            file.write_all(value.to_string().as_bytes())
                .and_then(|()| file.sync_all())
                .map_err(|_| PersistenceFault)?;
            drop(file);
            std::fs::rename(&tmp, &self.0).map_err(|_| PersistenceFault)
        }
    }
    let mut counter = CounterFile(store.with_extension("incarnation"));
    match next_incarnation(&mut counter) {
        Ok(incarnation) => Some(incarnation.get()),
        Err(e) => {
            tracing::warn!(
                store = %store.display(),
                error = %e,
                "boot incarnation unavailable; no restart proofs this run"
            );
            None
        }
    }
}

/// What a pass concludes about one kept peer.
enum Verdict {
    /// The session is live: nothing to do.
    Attached,
    /// No session at all: dial.
    Missing,
    /// A session that may be dead: probe it, and dial if nothing answers.
    /// `cued`: a cue said so, and goes back if the redial fails.
    Suspect {
        session_id: u64,
        probes: bool,
        cued: bool,
    },
}

impl MeshNode {
    /// Run the keep-attached supervisor until shutdown. Started by
    /// [`MeshNode::start`]; holds only a `Weak` between passes, like the
    /// node's other background loops.
    pub(super) fn spawn_redial_supervisor(self: &Arc<Self>) {
        let weak = Arc::downgrade(self);
        let redial = self.redial.clone();
        let shutdown = self.shutdown.clone();
        let shutdown_notify = self.shutdown_notify.clone();
        // A pass every half heartbeat: a missed-heartbeat verdict is never
        // more than half an interval late, and a pass is a map walk.
        let tick = (self.config.heartbeat_interval / 2).max(Duration::from_millis(10));
        tokio::spawn(async move {
            while !shutdown.load(std::sync::atomic::Ordering::Acquire) {
                if let Some(node) = weak.upgrade() {
                    node.redial_pass();
                } else {
                    return;
                }
                // A backoff that ends before the next tick is not rounded up
                // to it.
                let wait = redial
                    .until_next_retry(Instant::now())
                    .map_or(tick, |retry| retry.min(tick));
                tokio::select! {
                    _ = redial.wake.notified() => {}
                    _ = tokio::time::sleep(wait) => {}
                    _ = shutdown_notify.notified() => return,
                }
            }
        });
    }

    /// One pass over the kept peers: start a probe or a redial for each
    /// that needs one and is not already being handled or backing off.
    fn redial_pass(self: &Arc<Self>) {
        let now = Instant::now();
        let mut moved = std::mem::take(&mut *self.redial.moved.lock());
        let due: Vec<(u64, DialInfo)> = {
            let kept = self.redial.kept.lock();
            kept.iter()
                .filter(|(_, k)| !k.busy && k.not_before.is_none_or(|at| now >= at))
                .map(|(id, k)| (*id, k.info))
                .collect()
        };
        for (node_id, info) in due {
            // A peer seen at a new address is dialed there at once: the
            // session is alive one way, but this node's sends are lost.
            if let Some(addr) = moved.remove(&node_id) {
                match self.redial.kept.lock().get_mut(&node_id) {
                    Some(kept) if !kept.busy => kept.busy = true,
                    _ => continue,
                }
                let node = Arc::clone(self);
                let at = DialInfo {
                    pubkey: info.pubkey,
                    via: addr,
                };
                tokio::spawn(async move {
                    node.handle_kept_peer(node_id, at, Verdict::Missing).await;
                });
                continue;
            }
            let verdict = self.attachment(node_id);
            if matches!(verdict, Verdict::Attached) {
                if let Some(kept) = self.redial.kept.lock().get_mut(&node_id) {
                    kept.failures = 0;
                    kept.not_before = None;
                }
                continue;
            }
            match self.redial.kept.lock().get_mut(&node_id) {
                Some(kept) if !kept.busy => kept.busy = true,
                _ => continue,
            }
            let node = Arc::clone(self);
            tokio::spawn(async move {
                node.handle_kept_peer(node_id, info, verdict).await;
            });
        }
    }

    /// Is `node_id`'s session live, missing, or suspect? Takes the peer's cue
    /// if it is about the session held now; one about a session since
    /// replaced has been answered by the replacement.
    fn attachment(&self, node_id: u64) -> Verdict {
        let Some((session, heartbeats)) = self.peers.get(&node_id).map(|p| {
            (
                Arc::clone(&p.session),
                // Heartbeats reach a peer whose frames need no routing
                // header: an adjacency, or a single-hop routed session.
                !p.transport.needs_routing_header(),
            )
        }) else {
            return Verdict::Missing;
        };
        let session_id = session.session_id();
        let probes = session.peer_answers_probe();
        let cued = self.redial.take_cue(node_id, session_id);
        let suspect = cued
            || session.is_silent()
            || (heartbeats
                && (matches!(
                    self.failure_detector.status(node_id),
                    NodeStatus::Suspected | NodeStatus::Failed
                ) || !session.heard_within(
                    self.config
                        .heartbeat_interval
                        .saturating_mul(SILENT_HEARTBEATS),
                )));
        if suspect {
            Verdict::Suspect {
                session_id,
                probes,
                cued,
            }
        } else {
            Verdict::Attached
        }
    }

    async fn handle_kept_peer(self: Arc<Self>, node_id: u64, info: DialInfo, verdict: Verdict) {
        let (dial, cued_session) = match verdict {
            Verdict::Attached => (false, None),
            Verdict::Missing => (true, None),
            Verdict::Suspect {
                session_id,
                probes,
                cued,
            } => (
                !probes || !self.session_answers_probe(node_id, session_id).await,
                cued.then_some(session_id),
            ),
        };
        let (mut ok, mut refused) = (true, false);
        if dial {
            if let Err(e) = self.connect_via(info.via, &info.pubkey, node_id).await {
                tracing::debug!(
                    node_id = format!("{node_id:#x}"),
                    via = %info.via,
                    error = %e,
                    "keep-attached: redial failed"
                );
                ok = false;
                refused = matches!(e, AdapterError::SessionRefused(_));
            }
        }
        let mut kept = self.redial.kept.lock();
        if let Some(entry) = kept.get_mut(&node_id) {
            entry.busy = false;
            if let (false, Some(session_id)) = (ok, cued_session) {
                // Still suspect: nothing answered and nothing replaced it. A
                // cue that arrived meanwhile is at least as recent.
                self.redial.cued.lock().entry(node_id).or_insert(session_id);
            }
            if ok {
                entry.failures = 0;
                entry.not_before = None;
            } else {
                entry.failures = failures_after(entry.failures, refused);
                entry.not_before = Some(Instant::now() + backoff(node_id, entry.failures));
            }
        }
        drop(kept);
        if !ok || self.redial.cued.lock().contains_key(&node_id) {
            // Let the supervisor time its next pass by the backoff just set,
            // or check the session a cue named while this peer was busy.
            self.redial.wake.notify_one();
        }
    }

    /// Probe `node_id`'s session (NHS-02) and report whether its holder
    /// answered within one probe window. Any authenticated inbound on the
    /// session during the round counts as the answer, as in the
    /// handshake's own probe round. A session replaced meanwhile counts as
    /// answered: whatever replaced it is live by construction.
    async fn session_answers_probe(&self, node_id: u64, session_id: u64) -> bool {
        let ctx = self.dispatch_ctx();
        let window = ctx.probe_window;
        let started = Instant::now();
        for round in 0..PROBES_PER_ROUND {
            Self::send_session_probe(
                &ctx,
                node_id,
                session_id,
                crate::adapter::net::handshake_payload::ProbeKind::Probe,
                u64::from(round),
            )
            .await;
            tokio::time::sleep(window / PROBES_PER_ROUND).await;
        }
        self.peers.get(&node_id).is_none_or(|p| {
            p.session.session_id() != session_id || p.session.heard_within(started.elapsed())
        })
    }

    /// Keep `node_id` attached, using the address and key of the session
    /// this node last initiated to it. Returns `false` when this node never
    /// dialed it (an NK initiator needs the peer's Noise key; see
    /// [`Self::keep_attached_via`]).
    ///
    /// A kept peer is redialed whenever its session is missing, goes quiet
    /// for three heartbeat intervals (on a node with sensing, about two
    /// seconds), is suspected by the failure detector,
    /// or a newer capability era from it arrives through a third party (its
    /// process was replaced) and its session no longer answers a probe.
    pub fn keep_attached(&self, node_id: u64) -> bool {
        self.redial.keep(node_id)
    }

    /// Keep `node_id` attached, dialing it at `via` (the peer itself, or a
    /// relay toward it) with its Noise static key `pubkey`.
    pub fn keep_attached_via(&self, node_id: u64, via: SocketAddr, pubkey: [u8; 32]) {
        self.redial.keep_with(node_id, DialInfo { pubkey, via });
    }

    /// Stop keeping `node_id` attached. Its session, if any, stays.
    /// Returns whether it was kept.
    pub fn release_attached(&self, node_id: u64) -> bool {
        self.redial.release(node_id)
    }

    /// The peers this node keeps attached, ascending.
    pub fn attached_peers(&self) -> Vec<u64> {
        self.redial.kept_peers()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn info(port: u16) -> DialInfo {
        DialInfo {
            pubkey: [port as u8; 32],
            via: SocketAddr::from(([127, 0, 0, 1], port)),
        }
    }

    #[test]
    fn the_backoff_doubles_to_the_cap_with_bounded_jitter() {
        for failures in 1..=20u32 {
            let full = REDIAL_BACKOFF_BASE
                .saturating_mul(1u32 << failures.saturating_sub(1).min(16))
                .min(REDIAL_BACKOFF_CAP);
            let wait = backoff(0xABCD, failures);
            assert!(wait <= full, "failure {failures}: {wait:?} > {full:?}");
            assert!(
                wait >= full - full / 4,
                "failure {failures}: {wait:?} too short"
            );
        }
        assert!(backoff(1, 30) <= REDIAL_BACKOFF_CAP);
    }

    #[test]
    fn a_refusal_goes_straight_to_the_longest_wait() {
        assert_eq!(failures_after(0, false), 1);
        assert!(backoff(1, failures_after(0, false)) <= REDIAL_BACKOFF_BASE);
        assert!(backoff(1, failures_after(0, true)) >= REDIAL_BACKOFF_CAP * 3 / 4);
        assert_eq!(failures_after(30, true), 31);
    }

    #[test]
    fn a_store_round_trips_and_keeps_every_recorded_peer() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("peers");
        let redial = Redial::new(Some(path.clone()));
        redial.record_dial(0x1111, info(4001));
        redial.record_dial(0x2222, info(4002));
        // Re-recording with a new address replaces the old one.
        redial.record_dial(0x1111, info(4003));
        assert_eq!(redial.kept_peers(), vec![0x1111, 0x2222]);

        let reloaded = Redial::new(Some(path));
        assert_eq!(reloaded.kept_peers(), vec![0x1111, 0x2222]);
        assert_eq!(reloaded.dialed.lock().get(&0x1111), Some(&info(4003)));
        assert_eq!(reloaded.dialed.lock().get(&0x2222), Some(&info(4002)));
    }

    /// A new peer adds a line and leaves the others as they are; a moved or
    /// released one rewrites the store. Whatever the mix, and after a line cut
    /// short, a reload sees the last of it.
    #[test]
    fn a_new_peer_is_appended_and_every_other_change_rewrites() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("peers");
        let redial = Redial::new(Some(path.clone()));
        let read = || std::fs::read_to_string(&path).expect("store");
        redial.record_dial(1, info(4001));
        assert!(
            read().starts_with(STORE_HEADER),
            "the first writes it whole"
        );
        for node in 2..=50u64 {
            let before = read();
            redial.record_dial(node, info(4000 + node as u16));
            let after = read();
            assert!(after.starts_with(&before) && after.len() > before.len());
        }
        let reload = || Redial::new(Some(path.clone()));
        assert_eq!(reload().kept_peers(), (1..=50).collect::<Vec<_>>());

        redial.record_dial(7, info(5007));
        assert!(redial.release(8));
        assert_eq!(read().lines().count(), 1 + 49, "rewritten, one line each");
        assert_eq!(reload().dialed.lock().get(&7), Some(&info(5007)));
        assert!(!reload().kept_peers().contains(&8));

        // A crash in the middle of a line, then another peer.
        std::fs::write(&path, format!("{}{:016x} 00ff", read(), 99)).expect("tear");
        redial.record_dial(51, info(4051));
        let peers = reload().kept_peers();
        assert!(peers.contains(&51) && !peers.contains(&99));
        assert_eq!(peers.len(), 50);
    }

    #[test]
    fn concurrent_dials_are_all_recorded() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("peers");
        let redial = Redial::new(Some(path.clone()));
        std::thread::scope(|scope| {
            for t in 0..4u64 {
                let redial = &redial;
                scope.spawn(move || {
                    for i in 0..25u64 {
                        redial.record_dial(t * 100 + i, info(4000));
                        // And rewrites among the appends.
                        redial.record_dial(t * 100, info(4001 + i as u16));
                    }
                });
            }
        });
        assert_eq!(Redial::new(Some(path)).kept_peers().len(), 100);
    }

    #[test]
    fn without_a_store_only_explicitly_kept_peers_are_kept() {
        let redial = Redial::new(None);
        redial.record_dial(0x1111, info(4001));
        assert!(
            redial.kept_peers().is_empty(),
            "dialing alone keeps nothing"
        );
        assert!(redial.keep(0x1111));
        assert!(!redial.keep(0x3333), "a peer never dialed has no Noise key");
        assert_eq!(redial.kept_peers(), vec![0x1111]);
        assert!(redial.release(0x1111));
        assert!(redial.kept_peers().is_empty());
    }

    #[test]
    fn a_damaged_store_line_costs_that_peer_only() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("peers");
        let good = format!(
            "{:016x} {} 127.0.0.1:4001",
            0x1111u64,
            hex::encode([1u8; 32])
        );
        std::fs::write(
            &path,
            format!("{STORE_HEADER}\n{good}\nnot a line\n2222 zz 1.2.3.4:5\n"),
        )
        .expect("write");
        let redial = Redial::new(Some(path));
        assert_eq!(redial.kept_peers(), vec![0x1111]);
    }

    fn entity(byte: u8) -> crate::adapter::net::identity::EntityId {
        crate::adapter::net::identity::EntityKeypair::from_bytes([byte; 32])
            .entity_id()
            .clone()
    }

    /// Slice 3: only a strictly newer incarnation of the SAME entity counts,
    /// so a replayed msg1 (same incarnation) or an older process (lower)
    /// cannot displace a live session.
    #[test]
    fn the_restart_gate_wants_a_strictly_newer_incarnation_of_the_same_entity() {
        let gate = RestartGate::new();
        let (b, other) = (entity(1), entity(2));
        let node = b.node_id();
        gate.record(node, b.clone(), 5, |_| true);
        assert!(gate.is_newer(node, &b, 6, None));
        assert!(
            !gate.is_newer(node, &b, 5, None),
            "same incarnation: a replay"
        );
        assert!(!gate.is_newer(node, &b, 4, None), "an older process");
        assert!(
            !gate.is_newer(node, &other, 9, Some(&other)),
            "another entity"
        );
        // Recording an older one never lowers the floor.
        gate.record(node, b.clone(), 3, |_| true);
        assert!(!gate.is_newer(node, &b, 5, None));
    }

    /// With nothing accepted yet, the proof must come from the entity pinned
    /// for the node id: a proof the node cannot tie to the session proves
    /// nothing about it.
    #[test]
    fn without_a_record_the_restart_gate_wants_the_pinned_entity() {
        let gate = RestartGate::new();
        let (b, other) = (entity(1), entity(2));
        let node = b.node_id();
        assert!(gate.is_newer(node, &b, 1, Some(&b)));
        assert!(!gate.is_newer(node, &b, 1, None), "no pin, no record");
        assert!(
            !gate.is_newer(node, &b, 1, Some(&other)),
            "pin names another entity"
        );
    }

    #[test]
    fn the_boot_incarnation_rises_by_one_per_boot() {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = dir.path().join("peers");
        let first = boot_incarnation_from_store(&store).expect("first boot");
        let second = boot_incarnation_from_store(&store).expect("second boot");
        assert_eq!(first, 1);
        assert_eq!(second, 2);
    }

    /// Slice 4: the owed push is claimed exactly once, and only for the
    /// session it was owed on.
    #[test]
    fn a_first_inbound_push_is_claimed_once_for_its_session() {
        let owed = FirstInboundPush::new();
        assert!(!owed.take(1, 10), "nothing owed");
        owed.register(1, 10);
        assert!(!owed.take(1, 11), "another session of the peer");
        assert!(!owed.take(2, 10), "another peer");
        assert!(owed.take(1, 10));
        assert!(
            !owed.take(1, 10),
            "claimed once: the fallback finds nothing"
        );
        owed.register(1, 12);
        owed.register(1, 13);
        assert!(!owed.take(1, 12), "a newer session replaces the debt");
        assert!(owed.take(1, 13));
    }

    /// Slice 6: a kept peer seen at a new address is queued for a redial
    /// there; its own dial address, or an unkept peer, is not.
    #[test]
    fn a_moved_cue_queues_only_kept_peers_at_a_new_address() {
        let redial = Redial::new(None);
        redial.keep_with(0x1111, info(4001));
        redial.cue_moved(0x1111, info(4001).via);
        assert!(
            redial.moved.lock().is_empty(),
            "the address it dials is not a move"
        );
        redial.cue_moved(0x2222, info(4002).via);
        assert!(
            redial.moved.lock().is_empty(),
            "an unkept peer is not followed"
        );
        redial.cue_moved(0x1111, info(4009).via);
        assert_eq!(redial.moved.lock().get(&0x1111), Some(&info(4009).via));
    }

    #[test]
    fn a_cue_marks_only_kept_peers() {
        let redial = Redial::new(None);
        redial.keep_with(0x1111, info(4001));
        redial.cue(0x1111, 7);
        redial.cue(0x2222, 8);
        let cued = redial.cued.lock().clone();
        assert!(cued.contains_key(&0x1111));
        assert!(!cued.contains_key(&0x2222));
        assert!(redial.release(0x1111));
        assert!(
            redial.cued.lock().is_empty(),
            "a released peer's cue goes with it"
        );
    }

    /// A cue is about one session: it never makes the session that replaced
    /// that one suspect, and the check that acts on it takes it once.
    #[test]
    fn a_cue_is_taken_once_and_only_for_its_session() {
        let redial = Redial::new(None);
        redial.keep_with(0x1111, info(4001));
        redial.cue(0x1111, 7);
        assert!(!redial.take_cue(0x1111, 8), "another session of the peer");
        assert!(redial.take_cue(0x1111, 7));
        assert!(!redial.take_cue(0x1111, 7), "taken");
    }

    /// The supervisor sleeps until the earliest backoff ends, counting only
    /// peers it could act on then.
    #[test]
    fn the_next_retry_is_the_earliest_backoff_of_an_idle_peer() {
        let redial = Redial::new(None);
        let now = Instant::now();
        for (node, port) in [(1u64, 4001), (2, 4002), (3, 4003)] {
            redial.keep_with(node, info(port));
        }
        assert_eq!(redial.until_next_retry(now), None, "nobody backs off");
        let set = |node: u64, ms: u64, busy: bool| {
            let mut kept = redial.kept.lock();
            let entry = kept.get_mut(&node).expect("kept");
            entry.not_before = Some(now + Duration::from_millis(ms));
            entry.busy = busy;
        };
        set(1, 400, false);
        set(2, 100, false);
        set(3, 5, true);
        assert_eq!(
            redial.until_next_retry(now),
            Some(Duration::from_millis(100))
        );
        assert_eq!(
            redial.until_next_retry(now + Duration::from_secs(1)),
            Some(Duration::ZERO),
            "a backoff already over is due now"
        );
    }
}
