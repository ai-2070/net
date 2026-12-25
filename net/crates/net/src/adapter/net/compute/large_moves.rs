//! What a node allows for daemons whose snapshot is larger than
//! [`MAX_SNAPSHOT_SIZE`] (`docs/internal/plans/LARGE_DAEMON_MIGRATION_PLAN.md`).

use std::collections::HashMap;
use std::io::Write;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use dashmap::DashMap;
use parking_lot::{Mutex, RwLock};
use tokio::sync::Notify;

use super::large_snapshot::{chunk_path, hex, ChunkCipher, ChunkWriter, SnapshotRef};
use super::migration::MigrationError;
use super::orchestrator::{wire, MigrationMessage, MAX_SNAPSHOT_SIZE};
use super::snapshot_proof::now_us;
use crate::adapter::net::identity::EntityKeypair;
use crate::adapter::net::state::snapshot::StateSnapshot;

/// The most that [`MigrationLimits::max_snapshot_bytes`] may be: what a
/// `StateSnapshot` can hold.
pub const MAX_LARGE_SNAPSHOT_SIZE: u64 = 4 << 30;

/// The start of the tag by which a node announces the largest snapshot it
/// accepts, in bytes. A node without it accepts [`MAX_SNAPSHOT_SIZE`].
pub(crate) const MAX_SNAPSHOT_TAG_PREFIX: &str = "net.compute.max_snapshot@";

/// Announced by a node that knows [`MigrationMessage::SnapshotByRef`] and
/// [`MigrationMessage::SnapshotProgress`], whatever it accepts itself.
pub(crate) const SNAPSHOT_REF_TAG: &str = "net.compute.snapshot_by_ref@1";

const SMALL: u64 = MAX_SNAPSHOT_SIZE as u64;

/// How often a node says how far a large snapshot has come.
pub(crate) const PROGRESS_INTERVAL: Duration = Duration::from_secs(1);

/// How large a daemon this node lets move, and what it spends on that.
///
/// The defaults are what every version accepts. A larger limit is for the
/// operator of the target to set, and needs the `dataforts` feature and
/// [`Self::chunk_dir`] on the source and on the target.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct MigrationLimits {
    /// The largest encoded snapshot this node accepts: 64 MiB, the default, to
    /// 4 GiB.
    pub max_snapshot_bytes: u64,
    /// The most that the large snapshots on their way to this node may add up
    /// to. `None`, the default, is as much as one of them.
    pub max_inflight_bytes: Option<u64>,
    /// Where the encrypted chunks of large snapshots are kept while a daemon
    /// moves. A directory for this alone: what is in it is deleted.
    pub chunk_dir: Option<PathBuf>,
}

impl Default for MigrationLimits {
    fn default() -> Self {
        Self {
            max_snapshot_bytes: SMALL,
            max_inflight_bytes: None,
            chunk_dir: None,
        }
    }
}

impl MigrationLimits {
    /// The defaults.
    pub fn new() -> Self {
        Self::default()
    }

    /// Set [`Self::max_snapshot_bytes`].
    pub fn with_max_snapshot_bytes(mut self, bytes: u64) -> Self {
        self.max_snapshot_bytes = bytes;
        self
    }

    /// Set [`Self::max_inflight_bytes`].
    pub fn with_max_inflight_bytes(mut self, bytes: u64) -> Self {
        self.max_inflight_bytes = Some(bytes);
        self
    }

    /// Set [`Self::chunk_dir`].
    pub fn with_chunk_dir(mut self, dir: impl Into<PathBuf>) -> Self {
        self.chunk_dir = Some(dir.into());
        self
    }

    /// Whether these can be used, and if not why.
    pub fn check(&self) -> Result<(), String> {
        let max = self.max_snapshot_bytes;
        if !(SMALL..=MAX_LARGE_SNAPSHOT_SIZE).contains(&max) {
            return Err(format!(
                "max_snapshot_bytes is {max}, and has to be from {SMALL} to \
                 {MAX_LARGE_SNAPSHOT_SIZE}"
            ));
        }
        if max > SMALL && !cfg!(feature = "dataforts") {
            return Err("snapshots over 64 MiB need the `dataforts` feature".into());
        }
        if max > SMALL && self.chunk_dir.is_none() {
            return Err("snapshots over 64 MiB need a chunk_dir".into());
        }
        if self
            .max_inflight_bytes
            .is_some_and(|inflight| inflight < max)
        {
            return Err("max_inflight_bytes is less than max_snapshot_bytes".into());
        }
        Ok(())
    }
}

/// What large moves need of the node they run on.
pub(crate) trait MigrationNode: Send + Sync {
    /// The largest snapshot that `peer` has announced to accept.
    fn announced_snapshot_limit(&self, peer: u64) -> Option<u64>;

    /// Whether `peer` has announced [`SNAPSHOT_REF_TAG`].
    fn knows_snapshot_refs(&self, peer: u64) -> bool;

    /// The X25519 key of `peer`, if there is a session with it and the
    /// handshake has shown its key.
    fn static_key_of(&self, peer: u64) -> Option<[u8; 32]>;

    /// Whether there is a session with `peer`.
    fn has_session(&self, peer: u64) -> bool;

    /// The cipher of `snapshot`'s chunks, if its key was sealed to this node.
    fn open_key(&self, snapshot: &SnapshotRef) -> Option<ChunkCipher>;

    /// Fetch what `order` names, and then have the handler continue with
    /// `MigrationSubprotocolHandler::on_snapshot_fetched`.
    fn fetch(&self, order: FetchOrder);

    /// Send an encoded message.
    fn send(&self, dest_node: u64, message: Vec<u8>);
}

/// A snapshot for the node to fetch.
#[derive(Clone)]
pub(crate) struct FetchOrder {
    pub daemon_origin: u64,
    /// Whom to tell how far it has come.
    pub orchestrator_node: u64,
    pub snapshot: Arc<SnapshotRef>,
    pub cipher: Arc<ChunkCipher>,
    /// Where to put the chunks.
    pub dir: PathBuf,
    /// Notified when nobody wants it any more.
    pub stop: Arc<Notify>,
}

/// Whether [`LargeMoves::expect`] took a snapshot.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Expected {
    /// It is to be fetched.
    New,
    /// It is being fetched already.
    Already,
}

/// A large snapshot that this node serves to a target.
struct Outgoing {
    dir: PathBuf,
    hashes: Vec<[u8; 32]>,
}

/// This node's part in moving large daemons, shared by the orchestrator and
/// the message handler.
#[derive(Default)]
pub struct LargeMoves {
    limits: RwLock<MigrationLimits>,
    node: RwLock<Option<Arc<dyn MigrationNode>>>,
    /// By daemon.
    outgoing: Mutex<HashMap<u64, Outgoing>>,
    /// Where the chunks of all that is outgoing are, by hash.
    served: DashMap<[u8; 32], PathBuf>,
    /// What is being fetched, by daemon.
    incoming: Mutex<HashMap<u64, FetchOrder>>,
    /// Test-only: from how much on a snapshot counts as large, if not 0.
    #[cfg(test)]
    pub(crate) large_from: std::sync::atomic::AtomicU64,
}

impl LargeMoves {
    /// Use `limits`, if they pass [`MigrationLimits::check`]. Before the
    /// handler is given to a node, which announces them.
    pub fn set_limits(&self, limits: MigrationLimits) -> Result<(), String> {
        limits.check()?;
        *self.limits.write() = limits;
        Ok(())
    }

    /// The limits in use.
    pub fn limits(&self) -> MigrationLimits {
        self.limits.read().clone()
    }

    /// Use `node`. Large moves do nothing without one.
    pub(crate) fn attach(&self, node: Arc<dyn MigrationNode>) {
        let last = self.node.write().replace(node);
        if last.is_none() {
            self.clear_leftovers();
        }
    }

    /// The tag to announce, if this node accepts more than others assume.
    pub(crate) fn tag(&self) -> Option<String> {
        let max = self.limits.read().max_snapshot_bytes;
        (max > SMALL).then(|| format!("{MAX_SNAPSHOT_TAG_PREFIX}{max}"))
    }

    /// The largest snapshot that this node can send to `target`.
    fn largest_to(&self, target: u64) -> u64 {
        if self.limits.read().chunk_dir.is_none() || !cfg!(feature = "dataforts") {
            return SMALL;
        }
        self.accepted_by(target)
    }

    /// The largest snapshot that `target` says it accepts.
    fn accepted_by(&self, target: u64) -> u64 {
        let node = self.node.read().clone();
        node.and_then(|node| node.announced_snapshot_limit(target))
            .map_or(SMALL, |max| max.clamp(SMALL, MAX_LARGE_SNAPSHOT_SIZE))
    }

    /// Whether a snapshot of `size` bytes has to be fetched by the target.
    pub(crate) fn is_large(&self, size: u64) -> bool {
        #[cfg(test)]
        {
            let from = self.large_from.load(std::sync::atomic::Ordering::Relaxed);
            if from != 0 {
                return size > from;
            }
        }
        size > SMALL
    }

    /// Refuse a snapshot of `size` bytes that this node cannot send to
    /// `target`.
    pub(crate) fn check_size(&self, size: u64, target: u64) -> Result<(), MigrationError> {
        Self::check_max(size, || self.largest_to(target))
    }

    /// Refuse a snapshot of `size` bytes that `target` would not take, whoever
    /// sends it.
    pub(crate) fn check_accepted(&self, size: u64, target: u64) -> Result<(), MigrationError> {
        Self::check_max(size, || self.accepted_by(target))
    }

    fn check_max(size: u64, max: impl FnOnce() -> u64) -> Result<(), MigrationError> {
        if size <= SMALL {
            return Ok(());
        }
        let max = max();
        if size <= max {
            return Ok(());
        }
        let bytes = |n: u64| usize::try_from(n).unwrap_or(usize::MAX);
        Err(MigrationError::SnapshotTooLarge {
            size: bytes(size),
            max: bytes(max),
        })
    }
}

impl LargeMoves {
    /// Below the configured directory, so that nothing else in it is touched.
    fn dir(&self, kind: &str) -> Option<PathBuf> {
        let dir = self.limits.read().chunk_dir.clone()?;
        Some(dir.join(kind))
    }

    fn node(&self) -> Result<Arc<dyn MigrationNode>, MigrationError> {
        let node = self.node.read().clone();
        node.ok_or_else(|| MigrationError::StateFailed("no node to move the daemon with".into()))
    }

    /// Source side: write `snapshot`, which is too large to be sent in
    /// messages, for the target to fetch. Blocks while it does.
    ///
    /// `route` is this node, the target and the orchestrator.
    pub(crate) fn write_out(
        &self,
        snapshot: &StateSnapshot,
        keypair: &EntityKeypair,
        (source, target, orchestrator): (u64, u64, u64),
    ) -> Result<SnapshotRef, MigrationError> {
        let refused = |why: &str| {
            MigrationError::StateFailed(format!("a snapshot over 64 MiB cannot be sent: {why}"))
        };
        let node = self.node()?;
        if keypair.is_read_only() {
            return Err(refused("the daemon runs without its private key"));
        }
        if orchestrator != source && !node.knows_snapshot_refs(orchestrator) {
            return Err(refused("the orchestrator runs a version that cannot"));
        }
        if !node.has_session(target) {
            return Err(refused(
                "the source has no session with the target, which fetches it from there",
            ));
        }
        let target_key = node.static_key_of(target).ok_or_else(|| {
            refused(
                "the source does not know the key of the target, which connected to it. Connect \
                 from the source to the target",
            )
        })?;
        let dir = self
            .dir("out")
            .ok_or_else(|| refused("the source has no chunk_dir"))?;

        let origin = keypair.origin_hash();
        let last = std::cell::Cell::new(Instant::now());
        // An orchestrator on this node has no record to keep alive yet.
        let progress = |done| {
            if orchestrator != source && last.get().elapsed() >= PROGRESS_INTERVAL {
                last.set(Instant::now());
                let message = MigrationMessage::SnapshotProgress {
                    daemon_origin: origin,
                    done,
                };
                if let Ok(message) = wire::encode(&message) {
                    node.send(orchestrator, message);
                }
            }
        };
        let failed = |e: std::io::Error| {
            MigrationError::StateFailed(format!("the snapshot could not be written: {e}"))
        };
        let mut name = [0; 16];
        getrandom::fill(&mut name)
            .map_err(|e| MigrationError::StateFailed(format!("no random name: {e}")))?;
        // Removed unless it is served in the end.
        let mut dir = RemoveDir(Some(dir.join(hex(&name))));
        let parts = snapshot
            .encoded_parts()
            .map_err(|e| MigrationError::StateFailed(e.to_string()))?;
        let mut writer = ChunkWriter::new(dir.path(), &progress).map_err(failed)?;
        for part in &parts {
            writer.write_all(part).map_err(failed)?;
        }
        let written = writer.finish().map_err(failed)?;
        let signed = SnapshotRef::sign(
            &written,
            keypair,
            snapshot.through_seq,
            source,
            (target, target_key),
            orchestrator,
            now_us(),
        )?;

        for hash in &written.hashes {
            self.served.insert(*hash, chunk_path(&written.dir, hash));
        }
        let outgoing = Outgoing {
            dir: written.dir.clone(),
            hashes: written.hashes.clone(),
        };
        dir.0 = None;
        let last = self.outgoing.lock().insert(origin, outgoing);
        if let Some(last) = last {
            self.discard(last);
        }
        Ok(signed)
    }

    fn discard(&self, outgoing: Outgoing) {
        for hash in &outgoing.hashes {
            self.served.remove(hash);
        }
        drop(RemoveDir(Some(outgoing.dir)));
    }

    /// Stop serving the snapshots of the daemons that are not `moving` from
    /// here any more. To be called now and then.
    pub(crate) fn sweep_outgoing(&self, moving: impl Fn(u64) -> bool) {
        let over: Vec<Outgoing> = {
            let mut outgoing = self.outgoing.lock();
            let over: Vec<u64> = outgoing.keys().copied().filter(|o| !moving(*o)).collect();
            over.iter().filter_map(|o| outgoing.remove(o)).collect()
        };
        for outgoing in over {
            self.discard(outgoing);
        }
    }

    /// The file of the chunk with this hash, if it is one this node serves for
    /// a move.
    pub(crate) fn served_chunk(&self, hash: &[u8; 32]) -> Option<PathBuf> {
        self.served.get(hash).map(|path| path.clone())
    }

    /// Target side: make room for `snapshot`, whose signature has been checked,
    /// and have the node fetch it. Nothing is reserved if this fails.
    pub(crate) fn expect(
        &self,
        daemon_origin: u64,
        orchestrator_node: u64,
        snapshot: SnapshotRef,
    ) -> Result<Expected, String> {
        let limits = self.limits();
        let total = snapshot.total_len;
        if !self.is_large(total) {
            return Err("a snapshot of up to 64 MiB is sent in parts".into());
        }
        if total > limits.max_snapshot_bytes {
            return Err(format!(
                "the snapshot has {total} bytes, and this node accepts {}",
                limits.max_snapshot_bytes
            ));
        }
        let node = self.node().map_err(|e| e.to_string())?;
        if !node.has_session(snapshot.source_node) {
            return Err(
                "this node has no session with the source, where the snapshot is to be fetched"
                    .into(),
            );
        }
        let dir = self.dir("in").ok_or("this node has no chunk_dir")?;
        let cipher = node
            .open_key(&snapshot)
            .ok_or("the key of the snapshot was not sealed to this node")?;
        let order = FetchOrder {
            daemon_origin,
            orchestrator_node,
            cipher: Arc::new(cipher),
            dir: dir.join(hex(&snapshot.list_hash)),
            snapshot: Arc::new(snapshot),
            stop: Arc::default(),
        };
        {
            let mut incoming = self.incoming.lock();
            let current = incoming.get(&daemon_origin);
            if current.is_some_and(|current| {
                (&current.snapshot, current.orchestrator_node)
                    == (&order.snapshot, orchestrator_node)
            }) {
                return Ok(Expected::Already);
            }
            // Without what the new one replaces.
            let others = incoming
                .iter()
                .filter(|(origin, _)| **origin != daemon_origin)
                .map(|(_, order)| order.snapshot.total_len)
                .sum::<u64>();
            let max = limits
                .max_inflight_bytes
                .unwrap_or(limits.max_snapshot_bytes);
            if others.saturating_add(total) > max {
                return Err(format!(
                    "{others} bytes of other snapshots are on their way to this node, and it \
                     takes {max} at a time"
                ));
            }
            if let Some(last) = incoming.insert(daemon_origin, order.clone()) {
                last.stop.notify_one();
                if last.dir != order.dir {
                    drop(RemoveDir(Some(last.dir)));
                }
            }
        }
        node.fetch(order);
        Ok(Expected::New)
    }

    /// The fetch of `daemon_origin`'s snapshot with this list, unless it is
    /// not wanted any more.
    pub(crate) fn expected(&self, daemon_origin: u64, list_hash: &[u8; 32]) -> Option<FetchOrder> {
        let incoming = self.incoming.lock();
        let order = incoming.get(&daemon_origin)?;
        (order.snapshot.list_hash == *list_hash).then(|| order.clone())
    }

    /// End the fetch of `daemon_origin`'s snapshot and delete what has
    /// arrived. With `by`, only if that node is its orchestrator.
    pub(crate) fn forget_incoming(&self, daemon_origin: u64, by: Option<u64>) {
        let order = {
            let mut incoming = self.incoming.lock();
            let order = incoming.get(&daemon_origin);
            if by.is_some() && order.map(|order| order.orchestrator_node) != by {
                return;
            }
            incoming.remove(&daemon_origin)
        };
        if let Some(order) = order {
            order.stop.notify_one();
            drop(RemoveDir(Some(order.dir)));
        }
    }

    /// Delete what an earlier run of this node has left: the key of what it
    /// was sending is gone with it.
    pub(crate) fn clear_leftovers(&self) {
        for kind in ["out", "in"] {
            drop(RemoveDir(self.dir(kind)));
        }
    }
}

/// Removes a directory of chunks when it is dropped.
struct RemoveDir(Option<PathBuf>);

impl RemoveDir {
    fn path(&self) -> PathBuf {
        self.0.clone().unwrap_or_default()
    }
}

impl Drop for RemoveDir {
    fn drop(&mut self) {
        if let Some(dir) = &self.0 {
            match std::fs::remove_dir_all(dir) {
                Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
                    tracing::warn!(dir = %dir.display(), error = %e, "chunks not deleted");
                }
                _ => {}
            }
        }
    }
}

/// The limit in one of a peer's tags, if it is that one.
pub(crate) fn limit_in_tag(tag: &str) -> Option<u64> {
    tag.strip_prefix(MAX_SNAPSHOT_TAG_PREFIX)?.parse().ok()
}

impl std::fmt::Debug for LargeMoves {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LargeMoves")
            .field("limits", &*self.limits.read())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn limits_have_to_be_usable() {
        let limits = MigrationLimits::new;
        assert_eq!(limits().check(), Ok(()));
        assert!(limits().with_max_snapshot_bytes(SMALL - 1).check().is_err());
        let large = limits().with_max_snapshot_bytes(SMALL + 1);
        assert!(large.check().is_err(), "without a directory");
        let large = large.with_chunk_dir("moves");
        assert_eq!(large.check().is_ok(), cfg!(feature = "dataforts"));
        let more = MAX_LARGE_SNAPSHOT_SIZE + 1;
        assert!(large.clone().with_max_snapshot_bytes(more).check().is_err());
        assert!(large.with_max_inflight_bytes(SMALL).check().is_err());
    }

    /// A node with the defaults says nothing, so that others assume of it
    /// what they do of every older version.
    #[test]
    fn only_a_larger_limit_is_announced() {
        let moves = LargeMoves::default();
        assert_eq!(moves.tag(), None);
        if cfg!(feature = "dataforts") {
            let limits = MigrationLimits::new()
                .with_max_snapshot_bytes(1 << 30)
                .with_chunk_dir("moves");
            moves.set_limits(limits).unwrap();
            assert_eq!(limit_in_tag(&moves.tag().unwrap()), Some(1 << 30));
        }
        assert_eq!(limit_in_tag("net.compute.migration_stream@1"), None);
        assert_eq!(limit_in_tag("net.compute.max_snapshot@many"), None);
    }

    #[cfg(feature = "dataforts")]
    #[test]
    fn what_can_be_sent_depends_on_both_nodes() {
        struct Peers;
        impl MigrationNode for Peers {
            fn announced_snapshot_limit(&self, peer: u64) -> Option<u64> {
                match peer {
                    1 => Some(200 << 20),
                    2 => Some(u64::MAX),
                    3 => Some(1),
                    _ => None,
                }
            }
            fn knows_snapshot_refs(&self, _: u64) -> bool {
                false
            }
            fn static_key_of(&self, _: u64) -> Option<[u8; 32]> {
                None
            }
            fn has_session(&self, _: u64) -> bool {
                false
            }
            fn open_key(&self, _: &SnapshotRef) -> Option<ChunkCipher> {
                None
            }
            fn fetch(&self, _: FetchOrder) {}
            fn send(&self, _: u64, _: Vec<u8>) {}
        }
        let moves = LargeMoves::default();
        moves.attach(Arc::new(Peers));
        let max = |target| moves.largest_to(target);
        assert_eq!(max(1), SMALL, "this node has no directory");
        moves
            .set_limits(MigrationLimits::new().with_chunk_dir("moves"))
            .unwrap();
        assert_eq!(max(1), 200 << 20);
        assert_eq!(max(2), MAX_LARGE_SNAPSHOT_SIZE);
        assert_eq!((max(3), max(4)), (SMALL, SMALL), "never less than before");
        assert_eq!(moves.check_size(200 << 20, 1), Ok(()));
        assert_eq!(
            moves.check_size((200 << 20) + 1, 1),
            Err(MigrationError::SnapshotTooLarge {
                size: (200 << 20) + 1,
                max: 200 << 20,
            })
        );
    }
}
