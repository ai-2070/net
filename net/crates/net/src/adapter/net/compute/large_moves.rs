//! What a node allows for daemons whose snapshot is larger than
//! [`MAX_SNAPSHOT_SIZE`] (`docs/internal/plans/LARGE_DAEMON_MIGRATION_PLAN.md`).

use std::collections::HashMap;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use dashmap::DashMap;
use parking_lot::{Mutex, RwLock};
use tokio::sync::Notify;

use super::large_log::LogRoom;
#[cfg(feature = "dataforts")]
use super::large_snapshot::chunk_path;
use super::large_snapshot::{
    hex, remove_chunks, ChunkCipher, ChunkWriter, Progress, RefKind, SnapshotRef, WrittenSnapshot,
};
use super::migration::MigrationError;
use super::orchestrator::{wire, MigrationMessage, MAX_SNAPSHOT_SIZE};
use crate::adapter::net::identity::EntityKeypair;
use crate::adapter::net::state::snapshot::StateSnapshot;

/// The most that [`MigrationLimits::max_snapshot_bytes`] may be: what a
/// `StateSnapshot` can hold.
pub const MAX_LARGE_SNAPSHOT_SIZE: u64 = 4 << 30;

/// The start of the tag by which a node announces the largest snapshot it
/// accepts, in bytes. A node without it accepts [`MAX_SNAPSHOT_SIZE`].
pub(crate) const MAX_SNAPSHOT_TAG_PREFIX: &str = "net.compute.max_snapshot@";

/// The same for the log of what a daemon does during its move
/// ([`MigrationMessage::LogByRef`]). A node without it takes no log that has to
/// be fetched.
pub(crate) const MAX_LOG_TAG_PREFIX: &str = "net.compute.max_log@";

/// Announced by a node that knows [`MigrationMessage::SnapshotByRef`] and
/// [`MigrationMessage::SnapshotProgress`], whatever it accepts itself.
pub(crate) const SNAPSHOT_REF_TAG: &str = "net.compute.snapshot_by_ref@1";

const SMALL: u64 = MAX_SNAPSHOT_SIZE as u64;

/// How long the chunks of a move that has failed are kept for another attempt.
pub(crate) const KEEP_FOR_RETRY: Duration = Duration::from_secs(600);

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
    /// The most that the log of what a daemon does during its move may take, for
    /// each daemon that moves to or from this node: 64 MiB, the default, to
    /// 4 GiB. The smaller of the source's and the target's counts. What does
    /// not fit in 64 MiB of memory goes to [`Self::chunk_dir`], and is not part
    /// of [`Self::max_inflight_bytes`]. The daemon stands still while the target
    /// fetches and replays it.
    pub max_log_bytes: u64,
    /// Where the encrypted chunks of large snapshots are kept while a daemon
    /// moves. A directory for one node and for this alone: what is in it is
    /// deleted.
    ///
    /// The node also keeps there which snapshots it has restored in the last
    /// minutes, of daemons of any size, so that it does not take one again after
    /// a restart. Without a directory a restart forgets that.
    pub chunk_dir: Option<PathBuf>,
}

impl Default for MigrationLimits {
    fn default() -> Self {
        Self {
            max_snapshot_bytes: SMALL,
            max_inflight_bytes: None,
            max_log_bytes: SMALL,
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

    /// Set [`Self::max_log_bytes`].
    pub fn with_max_log_bytes(mut self, bytes: u64) -> Self {
        self.max_log_bytes = bytes;
        self
    }

    /// Set [`Self::chunk_dir`].
    pub fn with_chunk_dir(mut self, dir: impl Into<PathBuf>) -> Self {
        self.chunk_dir = Some(dir.into());
        self
    }

    fn max_inflight(&self) -> u64 {
        self.max_inflight_bytes.unwrap_or(self.max_snapshot_bytes)
    }

    /// Whether these can be used, and if not why.
    pub fn check(&self) -> Result<(), String> {
        let max = self.max_snapshot_bytes;
        for (name, max) in [
            ("max_snapshot_bytes", max),
            ("max_log_bytes", self.max_log_bytes),
        ] {
            if !(SMALL..=MAX_LARGE_SNAPSHOT_SIZE).contains(&max) {
                return Err(format!(
                    "{name} is {max}, and has to be from {SMALL} to {MAX_LARGE_SNAPSHOT_SIZE}"
                ));
            }
            if max > SMALL && !cfg!(feature = "dataforts") {
                return Err(format!("{name} over 64 MiB needs the `dataforts` feature"));
            }
            if max > SMALL && self.chunk_dir.is_none() {
                return Err(format!("{name} over 64 MiB needs a chunk_dir"));
            }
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

    /// The largest log that `peer` has announced to fetch.
    fn announced_log_limit(&self, peer: u64) -> Option<u64>;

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
    pub kind: RefKind,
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

impl FetchOrder {
    /// Whether the chunk with this hash is here, from an earlier attempt.
    #[cfg(feature = "dataforts")]
    pub(crate) fn read(&self, hash: &[u8; 32]) -> Option<Vec<u8>> {
        let chunk = std::fs::read(chunk_path(&self.dir, hash)).ok()?;
        // Not one whose writing was cut short.
        (blake3::hash(&chunk).as_bytes() == hash).then_some(chunk)
    }

    /// Keep a chunk that has arrived and hashes to `hash`.
    #[cfg(feature = "dataforts")]
    pub(crate) fn store(&self, hash: &[u8; 32], chunk: &[u8]) -> std::io::Result<()> {
        std::fs::create_dir_all(&self.dir)?;
        std::fs::write(chunk_path(&self.dir, hash), chunk)
    }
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
    written: Arc<WrittenSnapshot>,
    target: u64,
    /// What [`content_of`] says of it.
    content: [u8; 32],
    /// Since when the move is over and has failed.
    failed_at: Option<Instant>,
}

/// What has become of a move from this node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Move {
    /// It goes on.
    Moving,
    /// The daemon is gone.
    Done,
    /// The daemon has stayed.
    Failed,
}

/// Room for the state of a daemon that writes it as a stream.
pub(crate) struct StateRoom {
    /// Does not exist yet.
    dir: PathBuf,
    /// From how many bytes on the state goes there.
    memory_bytes: usize,
    /// The most that the target accepts.
    max_bytes: u64,
    progress: Progress,
}

/// Where the source of a move can put what does not fit in memory.
#[derive(Default)]
pub(crate) struct MoveRoom {
    pub state: Option<StateRoom>,
    pub log: Option<LogRoom>,
}

/// Takes a daemon's state as it is written: in memory, or once it is too large
/// for that on disk.
pub(crate) struct StateWriter {
    room: Option<StateRoom>,
    max_bytes: u64,
    memory: Vec<u8>,
    chunks: Option<ChunkWriter>,
}

impl StateWriter {
    pub(crate) fn new(room: StateRoom) -> Self {
        Self {
            max_bytes: room.max_bytes,
            room: Some(room),
            memory: Vec::new(),
            chunks: None,
        }
    }

    /// The state, and if it is on disk where.
    pub(crate) fn finish(self) -> (bytes::Bytes, Option<ChunkWriter>) {
        (self.memory.into(), self.chunks)
    }
}

impl Write for StateWriter {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        let written = self
            .chunks
            .as_ref()
            .map_or(self.memory.len() as u64, ChunkWriter::len);
        if written.saturating_add(data.len() as u64) > self.max_bytes {
            return Err(std::io::Error::other(format!(
                "the state has more than the {} bytes that can be sent to the target",
                self.max_bytes
            )));
        }
        if let Some(chunks) = &mut self.chunks {
            return chunks.write(data);
        }
        let room = self
            .room
            .take_if(|room| self.memory.len() + data.len() > room.memory_bytes);
        let Some(room) = room else {
            self.memory.extend_from_slice(data);
            return Ok(data.len());
        };
        let mut chunks = ChunkWriter::new(room.dir, room.progress)?;
        chunks.write_all(&std::mem::take(&mut self.memory))?;
        self.chunks.insert(chunks).write(data)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Two snapshots of a daemon with the same content are as good as each other:
/// they differ in when they were taken, and in the random part of the envelope.
/// `state` is the BLAKE3 of the state.
fn content_of(snapshot: &StateSnapshot, state: &[u8; 32]) -> [u8; 32] {
    let mut content = blake3::Hasher::new();
    content.update(snapshot.entity_id.as_bytes());
    content.update(&snapshot.chain_link.to_bytes());
    content.update(&[u8::from(snapshot.identity_envelope.is_some())]);
    content.update(&(snapshot.bindings_bytes.len() as u64).to_le_bytes());
    content.update(&snapshot.bindings_bytes);
    content.update(state);
    *content.finalize().as_bytes()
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
    /// What is being fetched, by daemon. A log stays here until its daemon has
    /// moved, for its source to name it again.
    incoming: Mutex<HashMap<(u64, RefKind), FetchOrder>>,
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

    /// The tags to announce, if this node accepts more than others assume.
    pub(crate) fn tags(&self) -> Vec<String> {
        let limits = self.limits.read();
        [
            (MAX_SNAPSHOT_TAG_PREFIX, limits.max_snapshot_bytes),
            (MAX_LOG_TAG_PREFIX, limits.max_log_bytes),
        ]
        .into_iter()
        .filter(|(_, max)| *max > SMALL)
        .map(|(prefix, max)| format!("{prefix}{max}"))
        .collect()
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

    /// Source side: room for a log that outgrows memory, if the target can
    /// fetch one from here.
    fn log_room(&self, source: u64, target: u64, orchestrator: u64) -> Option<LogRoom> {
        let max = self.limits.read().max_log_bytes;
        let node = self.node.read().clone()?;
        let max_bytes = max.min(node.announced_log_limit(target)?);
        let dir = self.dir("out")?;
        // While the target fetches it, the orchestrator hears of that.
        let knows = orchestrator == source || node.knows_snapshot_refs(orchestrator);
        if max_bytes <= SMALL || !knows || !node.has_session(target) {
            return None;
        }
        Some(LogRoom {
            dir: dir.join(random_name().ok()?),
            memory_bytes: if self.is_large(SMALL) {
                1
            } else {
                SMALL as usize
            },
            max_bytes,
            source_node: source,
            target_node: target,
            target_key: node.static_key_of(target)?,
            orchestrator_node: orchestrator,
        })
    }

    /// Whether this node has a session with `peer`. Without a node, whoever
    /// carries the messages decides whom they reach.
    pub(crate) fn reaches(&self, peer: u64) -> bool {
        let node = self.node.read().clone();
        node.is_none_or(|node| node.has_session(peer))
    }

    /// Tell `orchestrator` that a snapshot or a log has come to `done` bytes.
    pub(crate) fn tell(&self, orchestrator: u64, daemon_origin: u64, done: u64) {
        let node = self.node.read().clone();
        if let Some(node) = node {
            tell(&*node, orchestrator, daemon_origin, done);
        }
    }

    /// Source side: room for the state of a daemon that writes it as a stream,
    /// if a large one can be sent to the target.
    fn state_room(
        &self,
        daemon_origin: u64,
        (source, target, orchestrator): (u64, u64, u64),
    ) -> Option<StateRoom> {
        let (node, _) = self.route((source, target, orchestrator)).ok()?;
        let max_bytes = self.largest_to(target);
        if !self.is_large(max_bytes) {
            return None;
        }
        Some(StateRoom {
            dir: self.dir("out")?.join(random_name().ok()?),
            memory_bytes: if self.is_large(SMALL) {
                1
            } else {
                SMALL as usize
            },
            max_bytes,
            progress: progress_to(node, daemon_origin, (source, orchestrator)),
        })
    }

    /// Source side: what a move from here can use besides memory. `route` is
    /// this node, the target and the orchestrator.
    pub(crate) fn move_room(&self, daemon_origin: u64, route: (u64, u64, u64)) -> MoveRoom {
        let (source, target, orchestrator) = route;
        MoveRoom {
            state: self.state_room(daemon_origin, route),
            log: self.log_room(source, target, orchestrator),
        }
    }

    /// The node and the target's key, if a large snapshot can go this way.
    fn route(
        &self,
        (source, target, orchestrator): (u64, u64, u64),
    ) -> Result<(Arc<dyn MigrationNode>, [u8; 32]), MigrationError> {
        let refused = |why: &str| {
            MigrationError::StateFailed(format!("a snapshot over 64 MiB cannot be sent: {why}"))
        };
        let node = self.node()?;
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
        Ok((node, target_key))
    }

    /// Source side: write `snapshot`, which is too large to be sent in
    /// messages, for the target to fetch. Blocks while it does. Its state is in
    /// `state` if that is on disk already.
    ///
    /// `route` is this node, the target and the orchestrator.
    pub(crate) fn write_out(
        &self,
        snapshot: &StateSnapshot,
        state: Option<ChunkWriter>,
        keypair: &EntityKeypair,
        (source, target, orchestrator): (u64, u64, u64),
    ) -> Result<SnapshotRef, MigrationError> {
        let refused = |why: &str| {
            MigrationError::StateFailed(format!("a snapshot over 64 MiB cannot be sent: {why}"))
        };
        let (node, target_key) = self.route((source, target, orchestrator))?;
        if keypair.is_read_only() {
            return Err(refused("the daemon runs without its private key"));
        }
        let dir = self
            .dir("out")
            .ok_or_else(|| refused("the source has no chunk_dir"))?;

        let origin = keypair.origin_hash();
        let sign = |written: &WrittenSnapshot| {
            SnapshotRef::sign(
                RefKind::Snapshot,
                written,
                keypair,
                snapshot.through_seq,
                source,
                (target, target_key),
                orchestrator,
            )
        };
        let failed = |e: std::io::Error| {
            MigrationError::StateFailed(format!("the snapshot could not be written: {e}"))
        };
        let mut head = snapshot.clone();
        head.state = bytes::Bytes::new();
        let encoded = head
            .try_to_bytes()
            .map_err(|e| MigrationError::StateFailed(e.to_string()))?;

        // If the last attempt failed and nothing has changed since, the target
        // may have some of its chunks. They are encrypted with a key that only
        // that target gets, and are not encrypted again.
        let again = |digest: &[u8; 32]| {
            let content = content_of(&head, digest);
            let mut outgoing = self.outgoing.lock();
            let last = outgoing.get_mut(&origin);
            let last = last.filter(|last| (last.target, last.content) == (target, content))?;
            last.failed_at = None;
            Some(Arc::clone(&last.written))
        };
        let written = match state {
            Some(state) => state.finish(&encoded).map_err(failed)?,
            None => {
                let digest = *blake3::hash(&snapshot.state).as_bytes();
                if let Some(written) = again(&digest) {
                    return sign(&written);
                }
                let dir = dir.join(random_name().map_err(failed)?);
                let progress = progress_to(node, origin, (source, orchestrator));
                let mut state = ChunkWriter::new(dir, progress).map_err(failed)?;
                state.write_all(&snapshot.state).map_err(failed)?;
                state.finish(&encoded).map_err(failed)?
            }
        };
        // What a daemon has written as a stream is only now known to be the
        // same.
        if let Some(written) = again(&written.digest) {
            return sign(&written);
        }
        let content = content_of(&head, &written.digest);
        let signed = sign(&written)?;

        for hash in &written.hashes {
            self.served.insert(*hash, written.chunk(hash));
        }
        let outgoing = Outgoing {
            written: Arc::new(written),
            target,
            content,
            failed_at: None,
        };
        let last = self.outgoing.lock().insert(origin, outgoing);
        if let Some(last) = last {
            self.discard(last);
        }
        Ok(signed)
    }

    fn discard(&self, outgoing: Outgoing) {
        for hash in &outgoing.written.hashes {
            self.served.remove(hash);
        }
    }

    /// Stop serving the snapshots of the daemons that have moved, and of those
    /// whose move failed `keep` ago. `state` tells what has become of a move.
    /// To be called now and then.
    pub(crate) fn sweep_outgoing(&self, state: impl Fn(u64) -> Move, keep: Duration) {
        let over: Vec<Outgoing> = {
            let mut outgoing = self.outgoing.lock();
            let over: Vec<u64> = outgoing
                .iter_mut()
                .filter_map(|(origin, outgoing)| {
                    let over = match state(*origin) {
                        Move::Moving => false,
                        Move::Done => true,
                        Move::Failed => {
                            let since = outgoing.failed_at.get_or_insert_with(Instant::now);
                            since.elapsed() >= keep
                        }
                    };
                    over.then_some(*origin)
                })
                .collect();
            over.iter().filter_map(|o| outgoing.remove(o)).collect()
        };
        for outgoing in over {
            self.discard(outgoing);
        }
    }

    /// The file of the chunk with this hash, if it is one this node serves for
    /// a move.
    #[cfg(feature = "dataforts")]
    pub(crate) fn served_chunk(&self, hash: &[u8; 32]) -> Option<PathBuf> {
        self.served.get(hash).map(|path| path.clone())
    }

    /// Target side: make room for `snapshot`, whose signature has been checked,
    /// and have the node fetch it. Nothing is reserved if this fails.
    ///
    /// A log is only held to its own limit. Its daemon has stopped at the
    /// source, so this must not depend on what else comes to this node.
    pub(crate) fn expect(
        &self,
        kind: RefKind,
        daemon_origin: u64,
        orchestrator_node: u64,
        snapshot: SnapshotRef,
    ) -> Result<Expected, String> {
        let limits = self.limits();
        let total = snapshot.encoded_len();
        let max = match kind {
            RefKind::Snapshot if !self.is_large(total) => {
                return Err("a snapshot of up to 64 MiB is sent in parts".into());
            }
            RefKind::Snapshot => limits.max_snapshot_bytes,
            RefKind::Log => limits.max_log_bytes,
        };
        if total > max {
            return Err(format!(
                "the {kind:?} has {total} bytes, and this node accepts {max}"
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
            kind,
            daemon_origin,
            orchestrator_node,
            cipher: Arc::new(cipher),
            dir: dir.join(incoming_name(daemon_origin, &snapshot.list_hash)),
            snapshot: Arc::new(snapshot),
            stop: Arc::default(),
        };
        {
            let mut incoming = self.incoming.lock();
            let current = incoming.get(&(daemon_origin, kind));
            if current.is_some_and(|current| {
                (&current.snapshot, current.orchestrator_node)
                    == (&order.snapshot, orchestrator_node)
            }) {
                return Ok(Expected::Already);
            }
            // Without what the new one replaces.
            let others = incoming
                .iter()
                .filter(|((origin, kind), _)| {
                    *origin != daemon_origin && *kind == RefKind::Snapshot
                })
                .map(|(_, order)| order.snapshot.encoded_len())
                .sum::<u64>();
            let max = limits.max_inflight();
            if kind == RefKind::Snapshot && others.saturating_add(total) > max {
                return Err(format!(
                    "{others} bytes of other snapshots are on their way to this node, and it \
                     takes {max} at a time"
                ));
            }
            if let Some(last) = incoming.insert((daemon_origin, kind), order.clone()) {
                last.stop.notify_one();
            }
        }
        if kind == RefKind::Snapshot {
            self.make_room(&order, limits.max_inflight());
        }
        node.fetch(order);
        Ok(Expected::New)
    }

    /// The fetch of this very `snapshot`, unless it is not wanted any more.
    pub(crate) fn expected(
        &self,
        daemon_origin: u64,
        snapshot: &Arc<SnapshotRef>,
    ) -> Option<FetchOrder> {
        let incoming = self.incoming.lock();
        let orders = [RefKind::Snapshot, RefKind::Log].map(|kind| (daemon_origin, kind));
        let mut orders = orders.iter().filter_map(|key| incoming.get(key));
        orders
            .find(|order| Arc::ptr_eq(&order.snapshot, snapshot))
            .cloned()
    }

    /// End the fetch of `daemon_origin`'s snapshot and log. What has arrived is
    /// kept for a while. With `by`, only if that node is its orchestrator.
    pub(crate) fn forget_incoming(&self, daemon_origin: u64, by: Option<u64>) {
        self.incoming.lock().retain(|(origin, _), order| {
            let over =
                *origin == daemon_origin && by.is_none_or(|by| order.orchestrator_node == by);
            if over {
                order.stop.notify_one();
            }
            !over
        });
    }

    /// A log has been fetched, and `replayed` or not. If not, the source may
    /// name it again.
    pub(crate) fn log_done(&self, order: &FetchOrder, replayed: bool) {
        if replayed {
            remove_chunks(&order.dir);
            return;
        }
        let mut incoming = self.incoming.lock();
        let key = (order.daemon_origin, order.kind);
        let current = incoming.get(&key);
        if current.is_some_and(|it| Arc::ptr_eq(&it.snapshot, &order.snapshot)) {
            incoming.remove(&key);
        }
    }

    /// The directories of what has come to this node, with the daemon.
    fn arrived(&self) -> Vec<(u64, PathBuf)> {
        let entries = self.dir("in").and_then(|dir| std::fs::read_dir(dir).ok());
        let entries = entries.into_iter().flatten().flatten();
        entries
            .map(|entry| {
                let name = entry.file_name();
                let origin = name.to_str().and_then(|name| name.get(..16));
                let origin = origin.and_then(|origin| u64::from_str_radix(origin, 16).ok());
                (origin.unwrap_or(0), entry.path())
            })
            .collect()
    }

    /// Whether `dir` is where a fetch puts its chunks now.
    fn is_fetching_to(&self, dir: &Path) -> bool {
        self.incoming.lock().values().any(|order| order.dir == dir)
    }

    /// Delete what is left of other attempts, so that it takes no more than
    /// `max` together with `order` and the other fetches: all there is of the
    /// same daemon, and the rest if that is not enough.
    fn make_room(&self, order: &FetchOrder, max: u64) {
        let mut left = Vec::new();
        for (origin, dir) in self.arrived() {
            if self.is_fetching_to(&dir) {
                continue;
            }
            if origin == order.daemon_origin {
                remove_chunks(&dir);
            } else {
                left.push(dir);
            }
        }
        let on_disk = |dir: &PathBuf| -> u64 {
            let files = std::fs::read_dir(dir).into_iter().flatten().flatten();
            files.filter_map(|f| Some(f.metadata().ok()?.len())).sum()
        };
        let incoming = self.incoming.lock();
        let snapshots = incoming.values().filter(|o| o.kind == RefKind::Snapshot);
        let reserved: u64 = snapshots.map(|o| o.snapshot.encoded_len()).sum();
        drop(incoming);
        if left.iter().map(on_disk).sum::<u64>() + reserved > max {
            for dir in left {
                remove_chunks(&dir);
            }
        }
    }

    /// Delete what has come to this node for a daemon that is `Done` moving,
    /// or that has not come further for `keep` and is not `Moving`. To be
    /// called now and then.
    pub(crate) fn sweep_incoming(&self, state: impl Fn(u64) -> Move, keep: Duration) {
        self.incoming.lock().retain(|(origin, kind), order| {
            let over = *kind == RefKind::Log && state(*origin) != Move::Moving;
            if over {
                order.stop.notify_one();
            }
            !over
        });
        for (origin, dir) in self.arrived() {
            if self.is_fetching_to(&dir) {
                continue;
            }
            let modified = std::fs::metadata(&dir).and_then(|dir| dir.modified());
            let age = modified.ok().and_then(|at| at.elapsed().ok());
            let over = match state(origin) {
                Move::Moving => false,
                Move::Done => true,
                Move::Failed => age.is_none_or(|age| age >= keep),
            };
            if over {
                remove_chunks(&dir);
            }
        }
    }

    /// Delete what an earlier run of this node was sending, whose key is gone,
    /// and what it was given too long ago to go on with.
    pub(crate) fn clear_leftovers(&self) {
        if let Some(out) = self.dir("out") {
            remove_chunks(&out);
        }
        self.sweep_incoming(|_| Move::Failed, KEEP_FOR_RETRY);
    }
}

/// The directory of a daemon's snapshot with this list.
fn incoming_name(daemon_origin: u64, list_hash: &[u8; 32]) -> String {
    format!("{daemon_origin:016x}-{}", hex(list_hash))
}

/// Tells the orchestrator now and then how far a snapshot has been written. One
/// on this node has no record to keep alive yet.
fn progress_to(
    node: Arc<dyn MigrationNode>,
    daemon_origin: u64,
    (source, orchestrator): (u64, u64),
) -> Progress {
    let last = Mutex::new(Instant::now());
    Box::new(move |done| {
        let mut last = last.lock();
        if orchestrator != source && last.elapsed() >= PROGRESS_INTERVAL {
            *last = Instant::now();
            tell(&*node, orchestrator, daemon_origin, done);
        }
    })
}

/// Tell `orchestrator` that a snapshot or a log has come to `done` bytes.
fn tell(node: &dyn MigrationNode, orchestrator: u64, daemon_origin: u64, done: u64) {
    let message = MigrationMessage::SnapshotProgress {
        daemon_origin,
        done,
    };
    if let Ok(message) = wire::encode(&message) {
        node.send(orchestrator, message);
    }
}

/// For a directory that nothing else uses.
fn random_name() -> std::io::Result<String> {
    let mut name = [0; 16];
    getrandom::fill(&mut name)
        .map_err(|e| std::io::Error::other(format!("no random name: {e}")))?;
    Ok(hex(&name))
}

/// The limit in one of a peer's tags, if it is the one with this prefix.
pub(crate) fn limit_in_tag(tag: &str, prefix: &str) -> Option<u64> {
    tag.strip_prefix(prefix)?.parse().ok()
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

    /// What a daemon writes stays in memory up to a point, goes to disk from
    /// there on, and is refused once there is too much for the target.
    #[test]
    fn a_stream_goes_to_disk_once_it_is_large() {
        let dir = tempfile::tempdir().unwrap();
        let writer = |name: &str| {
            StateWriter::new(StateRoom {
                dir: dir.path().join(name),
                memory_bytes: 10,
                max_bytes: 20,
                progress: Box::new(|_| {}),
            })
        };
        let mut small = writer("small");
        small.write_all(b"0123456789").unwrap();
        let (state, on_disk) = small.finish();
        assert_eq!(state, &b"0123456789"[..]);
        assert!(on_disk.is_none() && !dir.path().join("small").exists());

        let mut large = writer("large");
        for _ in 0..4 {
            large.write_all(b"01234").unwrap();
        }
        assert!(large.write_all(b"0").is_err());
        let (state, on_disk) = large.finish();
        assert!(state.is_empty());
        let written = on_disk.unwrap().finish(b"head").unwrap();
        assert_eq!((written.total_len, written.head_len), (20, 4));
        let whole = blake3::hash(b"01234012340123401234");
        assert_eq!(written.digest, *whole.as_bytes());
        drop(written);
        assert!(!dir.path().join("large").exists());
    }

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
        assert!(moves.tags().is_empty());
        if cfg!(feature = "dataforts") {
            let limits = MigrationLimits::new()
                .with_max_snapshot_bytes(1 << 30)
                .with_chunk_dir("moves");
            moves.set_limits(limits).unwrap();
            assert_eq!(
                limit_in_tag(&moves.tags()[0], MAX_SNAPSHOT_TAG_PREFIX),
                Some(1 << 30)
            );
        }
        assert_eq!(
            limit_in_tag("net.compute.migration_stream@1", MAX_SNAPSHOT_TAG_PREFIX),
            None
        );
        assert_eq!(
            limit_in_tag("net.compute.max_snapshot@many", MAX_SNAPSHOT_TAG_PREFIX),
            None
        );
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
            fn announced_log_limit(&self, _: u64) -> Option<u64> {
                None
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
