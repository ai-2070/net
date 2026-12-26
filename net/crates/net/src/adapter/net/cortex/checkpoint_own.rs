//! Checkpoints a persistent typed store takes of its own log, and the
//! trimming they allow (PERF_AUDIT_2026_12_23 issue 114).
//!
//! Without them a store replayed its whole history on every open, held all of
//! it in memory, and refused every write once it reached 3 GiB. Now, each time
//! enough of the log has been folded, its state is written next to the log
//! with its position in it, and the log below that position is dropped.
//!
//! The order is what makes it safe: the log is synced before a checkpoint
//! names a position in it (else a crash could give that position to a later
//! event, which an open would then skip), and it is trimmed only once the
//! checkpoint is known to be durable.

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;

use parking_lot::Mutex;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;

use super::super::channel::ChannelName;
use super::super::redex::{
    CutState, CutStateRef, LogReader, PreparedState, Redex, RedexError, RedexFile, RedexFileConfig,
    RedexFold, TypedStore,
};
use super::adapter::CortexAdapter;
use super::checkpoint::{self, Checkpoint};
use super::config::CortexAdapterConfig;
use super::watermark::WatermarkingFold;
use super::CortexAdapterError;

/// How much of the log is folded between two checkpoints, or the size of the
/// state when that is more, so that writing states never outweighs the log.
const CHECKPOINT_EVERY_BYTES: u64 = 64 * 1024 * 1024;
/// After a checkpoint that could not be taken.
const RETRY_AFTER: Duration = Duration::from_secs(10);

/// The state of a typed store: entries by id, which events create, change
/// and delete.
pub(super) trait StoredState:
    Default + Serialize + DeserializeOwned + Send + Sync + 'static
{
    /// Names this type of state to a replica. Never reused.
    const KIND: u8;

    /// How many entries it has.
    fn rows(&self) -> usize;
    /// Take the place of `old`: the same view for its watchers, in which any
    /// entry may have changed.
    #[cfg_attr(not(feature = "redex-disk"), allow(dead_code))]
    fn take_over(&mut self, old: &mut Self);
    /// The id an event deletes, if it is a deletion.
    fn deleted_id(dispatch: u8, tail: &[u8]) -> Option<u64>;
    /// Drop the entries `deleted` names, then put those of `newer` in place
    /// of this state's.
    fn overlay(&mut self, newer: Self, deleted: &BTreeSet<u64>);
}

/// The state blob of a snapshot: the shape both typed adapters use.
#[derive(Serialize, Deserialize)]
struct Wrapped {
    app_seq: u64,
    inner: Vec<u8>,
}

/// The version of [`Transferred`] and of the states in it. Raise it when the
/// encoding of either changes: a replica refuses what it does not know.
const TRANSFER_FORMAT: u8 = 1;

/// A store's state on its way to a replica: what a checkpoint keeps, with what
/// the replica needs to check it.
#[derive(Serialize, Deserialize)]
struct Transferred {
    format: u8,
    kind: u8,
    rows: u64,
    /// See [`LogFacts`], as `deleted`.
    next_app_seq: u64,
    inner: Vec<u8>,
    deleted: Vec<u64>,
}

/// What a log said that its state does not. Kept because the events that said
/// it are trimmed. Written by the fold, under the state's write lock.
#[derive(Default)]
pub(super) struct LogFacts {
    /// Above the `seq_or_ts` of every event, whatever its origin. A store
    /// opened under another origin than the checkpoint's continues from here.
    next_app_seq: AtomicU64,
    /// Every id the log deleted. A snapshot restored over a trimmed log must
    /// not bring those back.
    deleted: Mutex<BTreeSet<u64>>,
    /// Folded since the last checkpoint.
    bytes: AtomicU64,
    checkpoint_at: AtomicU64,
    due: Notify,
}

impl LogFacts {
    fn new(next_app_seq: u64, deleted: BTreeSet<u64>, state_bytes: usize) -> Arc<Self> {
        Arc::new(Self {
            next_app_seq: AtomicU64::new(next_app_seq),
            deleted: Mutex::new(deleted),
            checkpoint_at: AtomicU64::new(CHECKPOINT_EVERY_BYTES.max(state_bytes as u64)),
            ..Self::default()
        })
    }

    pub(super) fn folded(&self, bytes: u64) {
        let folded = self.bytes.fetch_add(bytes, Ordering::AcqRel) + bytes;
        if folded >= self.checkpoint_at.load(Ordering::Acquire) {
            self.due.notify_one();
        }
    }

    pub(super) fn assigned(&self, next_app_seq: u64) {
        self.next_app_seq.fetch_max(next_app_seq, Ordering::AcqRel);
    }

    fn deleted_ids(&self) -> Vec<u64> {
        self.deleted.lock().iter().copied().collect()
    }

    pub(super) fn deleted(&self, id: u64) {
        self.deleted.lock().insert(id);
    }

    /// The state was replaced by one with these, which took `state_bytes`.
    #[cfg_attr(not(feature = "redex-disk"), allow(dead_code))]
    fn replace(&self, next_app_seq: u64, deleted: BTreeSet<u64>, state_bytes: u64) {
        self.assigned(next_app_seq);
        *self.deleted.lock() = deleted;
        self.bytes.store(0, Ordering::Release);
        self.checkpoint_at
            .store(CHECKPOINT_EVERY_BYTES.max(state_bytes), Ordering::Release);
    }
}

/// Takes a store's checkpoints for as long as it lives, and exchanges its state
/// with other nodes ([`TypedStore`]).
pub(super) struct Checkpointer<S> {
    adapter: CortexAdapter<S>,
    redex_file: RedexFile,
    /// `None` for a store that is not persistent, and takes none.
    path: Option<std::path::PathBuf>,
    origin: u64,
    app_seq: Arc<AtomicU64>,
    facts: Arc<LogFacts>,
    /// Held while one is taken, so that [`Self::stop`] waits for it.
    running: Mutex<()>,
    stopped: AtomicBool,
}

impl<S> Drop for Checkpointer<S> {
    fn drop(&mut self) {
        // The task finds its store gone, and ends.
        self.facts.due.notify_one();
    }
}

impl<S: StoredState> Checkpointer<S> {
    fn spawn(self: &Arc<Self>) {
        let store: Weak<Self> = Arc::downgrade(self);
        let facts = self.facts.clone();
        tokio::spawn(async move {
            loop {
                facts.due.notified().await;
                let Some(store) = store.upgrade() else {
                    return;
                };
                if store.stopped.load(Ordering::Acquire) {
                    return;
                }
                let taken = tokio::task::spawn_blocking(move || store.take()).await;
                match taken {
                    Ok(Ok(true)) => continue,
                    Ok(Ok(false)) => {}
                    Ok(Err(error)) => {
                        tracing::warn!(%error, "CortEX checkpoint failed; the log keeps growing");
                    }
                    // The runtime is shutting down, or it panicked.
                    Err(_) => return,
                }
                tokio::time::sleep(RETRY_AFTER).await;
                facts.due.notify_one();
            }
        });
    }

    /// Take no more checkpoints, once one under way has ended.
    pub(super) fn stop(&self) {
        self.stopped.store(true, Ordering::Release);
        self.facts.due.notify_one();
        drop(self.running.lock());
    }

    /// Write the state with its position, and trim the log below it. `false`
    /// when there is nothing to take one of, or not now.
    pub(super) fn take(&self) -> Result<bool, CortexAdapterError> {
        let _running = self.running.lock();
        let Some(path) = &self.path else {
            return Ok(false);
        };
        if self.stopped.load(Ordering::Acquire) {
            return Ok(false);
        }
        // Never waits: `stop` may be waiting for this, on a thread that the
        // store now being opened needs.
        let lock = self.redex_file.checkpoint_lock();
        let Ok(_exclusive) = lock.try_lock() else {
            return Ok(false);
        };
        // An older one, that came with the log, would later replace this one.
        #[cfg(feature = "redex-disk")]
        self.redex_file.settle_state()?;
        let facts = |_: &S| {
            let deleted = self.facts.deleted_ids();
            let bytes = self.facts.bytes.load(Ordering::Acquire);
            (deleted, bytes)
        };
        let Some((inner, last_seq, (deleted, bytes))) = self.adapter.checkpoint_state(facts)?
        else {
            tracing::warn!(
                "no CortEX checkpoint: an event in the log could not be decoded, \
                 and is kept for a version that can"
            );
            return Ok(false);
        };
        // Another store on this log has gone past this one and trimmed it.
        // This state is no longer one the log can bring up to date.
        if !self.redex_file.holds_from(last_seq + 1) {
            return Ok(false);
        }
        #[cfg(feature = "redex-disk")]
        self.redex_file.sync()?;

        let app_seq = self.app_seq.load(Ordering::Acquire);
        let state = encode(&Wrapped { app_seq, inner })?;
        let state_bytes = state.len() as u64;
        let next_app_seq = self.facts.next_app_seq.load(Ordering::Acquire);
        checkpoint::write(
            path,
            &Checkpoint::own(
                self.origin,
                state,
                Some(last_seq),
                next_app_seq.max(app_seq),
                deleted,
            ),
        )?;
        self.facts.bytes.fetch_sub(bytes, Ordering::AcqRel);
        self.facts
            .checkpoint_at
            .store(CHECKPOINT_EVERY_BYTES.max(state_bytes), Ordering::Release);
        // A replica whose store needs what its leader has dropped can only take
        // over the leader's state, if it may and the leader has it. So as not to
        // need that more often, retention alone trims a replicated log.
        if self.redex_file.config().replication.is_none() {
            self.redex_file.trim_folded_below(last_seq + 1)?;
        }
        Ok(true)
    }
}

fn redex_error(error: CortexAdapterError) -> RedexError {
    match error {
        CortexAdapterError::Redex(error) => error,
        other => RedexError::Channel(other.to_string()),
    }
}

impl<S: StoredState> TypedStore for Checkpointer<S> {
    fn kind(&self) -> u8 {
        S::KIND
    }

    fn is_closed(&self) -> bool {
        self.adapter.is_closed()
    }

    fn is_running(&self) -> bool {
        self.adapter.is_running()
    }

    fn reads_with(&self, reader: &Arc<dyn LogReader>) -> bool {
        self.adapter.reads_with(reader)
    }

    fn next_app_seq(&self) -> u64 {
        let assigned = self.facts.next_app_seq.load(Ordering::Acquire);
        assigned.max(self.app_seq.load(Ordering::Acquire))
    }

    fn cut(&self) -> Result<CutState, RedexError> {
        let cut = self
            .adapter
            .checkpoint_state(|state| {
                let next_app_seq = self.facts.next_app_seq.load(Ordering::Acquire);
                (state.rows(), next_app_seq, self.facts.deleted_ids())
            })
            .map_err(redex_error)?;
        let Some((inner, through, (rows, next_app_seq, deleted))) = cut else {
            return Err(RedexError::Channel(
                "the store has folded nothing, or skipped an event it could not decode".into(),
            ));
        };
        let transferred = Transferred {
            format: TRANSFER_FORMAT,
            kind: S::KIND,
            rows: rows as u64,
            next_app_seq,
            inner,
            deleted,
        };
        let bytes = encode(&transferred).map_err(redex_error)?;
        Ok(CutState { through, bytes })
    }

    fn checkpoint(&self) -> Result<Option<(u64, Vec<u8>)>, RedexError> {
        let cut = self
            .adapter
            .checkpoint_state(|_| self.facts.deleted_ids())
            .map_err(redex_error)?;
        let Some((inner, through, deleted)) = cut else {
            if self.adapter.folded_through_seq().is_none() {
                return Ok(None);
            }
            return Err(RedexError::Channel(
                "the store here skipped an event it could not decode".into(),
            ));
        };
        let app_seq = self.next_app_seq();
        let state = encode(&Wrapped { app_seq, inner }).map_err(redex_error)?;
        let checkpoint = Checkpoint::own(self.origin, state, Some(through), app_seq, deleted);
        let bytes = checkpoint.encode().map_err(redex_error)?;
        Ok(Some((through + 1, bytes)))
    }

    fn prepare(
        &self,
        cut: &CutStateRef<'_>,
        next_app_seq: u64,
    ) -> Result<Box<dyn PreparedState + '_>, RedexError> {
        let unusable = |why: &str| RedexError::Decode(format!("a leader's store state: {why}"));
        let undecodable = |e: postcard::Error| unusable(&e.to_string());
        let (sent, rest): (Transferred, _) =
            postcard::take_from_bytes(cut.bytes).map_err(undecodable)?;
        if sent.format != TRANSFER_FORMAT {
            return Err(unusable("its format is another version's"));
        }
        if sent.kind != S::KIND {
            return Err(unusable("it is another kind of store's"));
        }
        let (state, inner_rest): (S, _) =
            postcard::take_from_bytes(&sent.inner).map_err(undecodable)?;
        if !rest.is_empty() || !inner_rest.is_empty() || state.rows() as u64 != sent.rows {
            return Err(unusable("it does not have the entries it claims"));
        }
        // Above what this store has given out, too: some of that may have
        // been in the log that is set aside.
        let app_seq = sent.next_app_seq.max(next_app_seq);
        let inner = sent.inner;
        let wrapped = encode(&Wrapped { app_seq, inner }).map_err(redex_error)?;
        let state_bytes = wrapped.len() as u64;
        let (through, origin) = (Some(cut.through), self.origin);
        let deleted = sent.deleted.iter().copied().collect();
        let checkpoint = Checkpoint::own(origin, wrapped, through, app_seq, sent.deleted)
            .encode()
            .map_err(redex_error)?;
        Ok(Box::new(Prepared {
            store: self,
            through: cut.through,
            state,
            app_seq,
            deleted,
            state_bytes,
            checkpoint,
        }))
    }
}

/// A leader's state, decoded for `store`.
#[cfg_attr(not(feature = "redex-disk"), allow(dead_code))]
struct Prepared<'a, S> {
    store: &'a Checkpointer<S>,
    through: u64,
    state: S,
    app_seq: u64,
    deleted: BTreeSet<u64>,
    state_bytes: u64,
    checkpoint: Vec<u8>,
}

impl<S: StoredState> PreparedState for Prepared<'_, S> {
    fn take_checkpoint(&mut self) -> Vec<u8> {
        std::mem::take(&mut self.checkpoint)
    }

    fn swap_in(
        self: Box<Self>,
        commit: &mut dyn FnMut() -> Result<(), RedexError>,
    ) -> Result<(), RedexError> {
        let Prepared {
            store,
            through,
            state: mut new,
            app_seq,
            deleted,
            state_bytes,
            ..
        } = *self;
        store.adapter.replace_state(through, |state| {
            commit()?;
            new.take_over(state);
            *state = new;
            store.app_seq.fetch_max(app_seq, Ordering::AcqRel);
            store.facts.replace(app_seq, deleted, state_bytes);
            Ok(())
        })
    }
}

/// An opened store.
pub(super) struct Opened<S> {
    pub adapter: CortexAdapter<S>,
    pub app_seq: Arc<AtomicU64>,
    /// To be kept as long as the store: replication reaches it through this.
    pub checkpoints: Arc<Checkpointer<S>>,
}

/// Open a typed store and wait until it has caught up with its log, from its
/// own checkpoint if it has one.
///
/// `restored` is a snapshot of another store, or of this one earlier. Its
/// position means nothing in this log, so all of this log is folded onto it;
/// for the part that has been trimmed, the checkpoint's entries and deletions
/// stand in.
pub(super) async fn open_store<S, F>(
    redex: &Redex,
    name: &ChannelName,
    config: RedexFileConfig,
    origin: u64,
    fold: F,
    restored: Option<&[u8]>,
) -> Result<Opened<S>, CortexAdapterError>
where
    S: StoredState,
    F: RedexFold<S> + Send + 'static,
{
    // Decoded before anything is published (CTX-04): a valid envelope around
    // corrupt state must leave the checkpoint alone.
    let restored = restored
        .map(|bytes| decode::<S>(bytes).map(|(app_seq, state)| (bytes, app_seq, state)))
        .transpose()?;

    let file = redex.open_file(name, config.clone())?;
    // Held until this store follows the log: nobody trims what it has yet to
    // read, and nobody replaces the checkpoint it reads.
    let lock = file.checkpoint_lock();
    let _exclusive = lock.lock().await;
    let path = checkpoint::path(redex, name, &config)?;
    let existing = checkpoint::load(redex, name, &config, origin)?;

    let mut state_bytes = 0;
    let (app_seq, state, resume, facts) = match (restored, existing) {
        (None, None) => (0, S::default(), None, (0, BTreeSet::new())),
        (None, Some(own)) => {
            state_bytes = own.state.len();
            let (app_seq, state) = decode::<S>(&own.state)?;
            let (next_app_seq, deleted) = own.facts();
            let app_seq = if own.origin() == origin {
                app_seq
            } else {
                next_app_seq
            };
            (app_seq, state, own.last_seq, (next_app_seq, deleted))
        }
        (Some((_, app_seq, mut state)), Some(own)) if own.is_own() => {
            let (_, newer) = decode::<S>(&own.state)?;
            let (next_app_seq, deleted) = own.facts();
            state.overlay(newer, &deleted);
            let app_seq = app_seq.max(next_app_seq);
            let inner = encode(&state)?;
            let bytes = encode(&Wrapped { app_seq, inner })?;
            state_bytes = bytes.len();
            let merged = Checkpoint::own(
                origin,
                bytes,
                own.last_seq,
                app_seq,
                deleted.iter().copied().collect(),
            );
            if let Some(path) = &path {
                checkpoint::write(path, &merged)?;
            }
            (app_seq, state, own.last_seq, (app_seq, deleted))
        }
        (Some((bytes, app_seq, state)), _) => {
            checkpoint::store(redex, name, &config, origin, bytes, None)?;
            (app_seq, state, None, (app_seq, BTreeSet::new()))
        }
    };

    let facts = LogFacts::new(facts.0.max(app_seq), facts.1, state_bytes);
    let app_seq = Arc::new(AtomicU64::new(app_seq));
    let fold = WatermarkingFold::new(fold, app_seq.clone(), origin)
        .with_facts(facts.clone(), S::deleted_id);
    let adapter = CortexAdapter::open_from_state(
        redex,
        name,
        config,
        CortexAdapterConfig::default(),
        fold,
        state,
        resume,
    )?;

    // Every event already in the log is folded before the caller can write:
    // the fold is what moves `app_seq` past the numbers already given out.
    if let Some(wanted) = file.next_seq().checked_sub(1) {
        adapter
            .wait_for_seq(wanted)
            .await
            .map_err(|folded_through| CortexAdapterError::FoldStoppedBeforeSeq {
                wanted,
                folded_through,
            })?;
    }

    let checkpoints = Arc::new(Checkpointer {
        adapter: adapter.clone(),
        redex_file: file.clone(),
        path,
        origin,
        app_seq: app_seq.clone(),
        facts,
        running: Mutex::new(()),
        stopped: AtomicBool::new(false),
    });
    if checkpoints.path.is_some() {
        checkpoints.spawn();
    }
    let store: Arc<dyn TypedStore> = checkpoints.clone();
    file.register_store(Arc::downgrade(&store));
    Ok(Opened {
        adapter,
        app_seq,
        checkpoints,
    })
}

fn encode<T: Serialize>(value: &T) -> Result<Vec<u8>, CortexAdapterError> {
    postcard::to_allocvec(value)
        .map_err(|e| RedexError::Encode(format!("CortEX checkpoint: {e}")).into())
}

fn decode<S: StoredState>(bytes: &[u8]) -> Result<(u64, S), CortexAdapterError> {
    let wrapped: Wrapped = postcard::from_bytes(bytes)
        .map_err(|e| RedexError::Decode(format!("snapshot unwrap: {e}")))?;
    let state = CortexAdapter::decode_snapshot_state(&wrapped.inner)?;
    Ok((wrapped.app_seq, state))
}

#[cfg(all(test, feature = "redex-disk"))]
mod tests {
    use super::super::memories::MemoriesAdapter;
    use super::super::tasks::TasksAdapter;
    use super::*;

    const A: u64 = 0xA;
    const B: u64 = 0xB;

    fn config() -> RedexFileConfig {
        RedexFileConfig::new().with_persistent(true)
    }

    fn redex(dir: &tempfile::TempDir) -> Redex {
        Redex::new().with_persistent_dir(dir.path())
    }

    async fn tasks(redex: &Redex, origin: u64) -> TasksAdapter {
        let opened = TasksAdapter::open_with_config(redex, origin, config()).await;
        opened.unwrap()
    }

    fn log(redex: &Redex) -> RedexFile {
        let name = ChannelName::new("cortex/tasks").unwrap();
        redex.open_file(&name, config()).unwrap()
    }

    fn close(redex: &Redex) {
        for file in redex.open_files() {
            file.close().unwrap();
        }
    }

    async fn synced(store: &TasksAdapter, seq: Result<u64, CortexAdapterError>) {
        store.wait_for_seq(seq.unwrap()).await.unwrap();
    }

    fn title(store: &TasksAdapter, id: u64) -> Option<String> {
        store.state().read().get(id).map(|task| task.title.clone())
    }

    /// The log below a checkpoint is gone, an open has everything all the
    /// same, and folds only what came after it.
    #[tokio::test]
    async fn a_reopened_store_resumes_from_its_checkpoint() {
        let dir = tempfile::tempdir().unwrap();
        let first = redex(&dir);
        let store = tasks(&first, A).await;
        for i in 0..10 {
            store.create(i, format!("task {i}"), i).unwrap();
        }
        synced(&store, store.delete(3)).await;
        assert!(store.checkpoint_now().unwrap());
        assert!(log(&first).is_empty());
        synced(&store, store.rename(5, "renamed", 20)).await;
        store.close().unwrap();
        close(&first);

        let second = redex(&dir);
        let store = tasks(&second, A).await;
        assert_eq!(log(&second).len(), 1);
        assert_eq!(store.count(), 9);
        assert_eq!(title(&store, 3), None);
        assert_eq!(title(&store, 5).as_deref(), Some("renamed"));
        assert_eq!(store.create(11, "next", 30).unwrap(), 12);
        store.close().unwrap();
        close(&second);
    }

    #[tokio::test]
    async fn a_memories_store_resumes_from_its_checkpoint_too() {
        let dir = tempfile::tempdir().unwrap();
        let first = redex(&dir);
        let open = |redex: Redex| async move {
            let store = MemoriesAdapter::open_with_config(&redex, A, config()).await;
            (store.unwrap(), redex)
        };
        let (store, first) = open(first).await;
        let earlier = store.store(1, "deleted", vec![], "x", 1).unwrap();
        store.wait_for_seq(earlier).await.unwrap();
        let (snapshot, at) = store.snapshot().unwrap();
        store.delete(1).unwrap();
        store.store(2, "kept", vec![], "x", 2).unwrap();
        let seq = store.pin(2, 3).unwrap();
        store.wait_for_seq(seq).await.unwrap();
        assert!(store.checkpoint_now().unwrap());
        store.close().unwrap();
        close(&first);

        let (store, second) = open(redex(&dir)).await;
        assert_eq!(store.count(), 1);
        assert!(store.state().read().get(2).unwrap().pinned);
        store.close().unwrap();
        close(&second);

        let third = redex(&dir);
        let store =
            MemoriesAdapter::open_from_snapshot_with_config(&third, A, config(), &snapshot, at)
                .await
                .unwrap();
        assert!(!store.state().read().contains(1));
        assert!(store.state().read().contains(2));
        store.close().unwrap();
        close(&third);
    }

    /// Restoring a snapshot folds this log onto it. What was trimmed from the
    /// log still counts: its deletions above all.
    #[tokio::test]
    async fn a_snapshot_restored_over_a_trimmed_log_yields_to_the_log() {
        let dir = tempfile::tempdir().unwrap();
        let first = redex(&dir);
        let store = tasks(&first, A).await;
        store.create(1, "deleted later", 1).unwrap();
        synced(&store, store.create(2, "renamed later", 1)).await;
        let (snapshot, at) = store.snapshot().unwrap();
        store.delete(1).unwrap();
        synced(&store, store.rename(2, "renamed", 2)).await;
        assert!(store.checkpoint_now().unwrap());
        synced(&store, store.create(3, "after", 3)).await;
        store.close().unwrap();
        close(&first);

        // The second round opens what the restore left behind.
        for restore in [true, false] {
            let redex = redex(&dir);
            let store = if restore {
                TasksAdapter::open_from_snapshot_with_config(&redex, A, config(), &snapshot, at)
                    .await
                    .unwrap()
            } else {
                tasks(&redex, A).await
            };
            assert_eq!(title(&store, 1), None);
            assert_eq!(title(&store, 2).as_deref(), Some("renamed"));
            assert_eq!(title(&store, 3).as_deref(), Some("after"));
            store.close().unwrap();
            close(&redex);
        }
    }

    /// One log can serve several origins. A store opened under another one
    /// than the checkpoint's reads it, and gives out no number twice.
    #[tokio::test]
    async fn a_checkpoint_serves_every_origin_of_its_log() {
        let dir = tempfile::tempdir().unwrap();
        let first = redex(&dir);
        let (a, b) = (tasks(&first, A).await, tasks(&first, B).await);
        a.create(1, "from a", 1).unwrap();
        for i in 0..5 {
            b.create(10 + i, "from b", 1).unwrap();
        }
        let last = log(&first).next_seq() - 1;
        a.wait_for_seq(last).await.unwrap();
        b.wait_for_seq(last).await.unwrap();
        assert!(a.checkpoint_now().unwrap());
        a.close().unwrap();
        b.close().unwrap();
        close(&first);

        let second = redex(&dir);
        let b = tasks(&second, B).await;
        assert_eq!(b.count(), 6);
        let seq = b.create(20, "next", 2).unwrap();
        b.wait_for_seq(seq).await.unwrap();
        let event = &log(&second).read_range(seq, seq + 1)[0];
        let meta = super::super::meta::EventMeta::from_bytes(&event.payload).unwrap();
        assert!(
            meta.seq_or_ts >= 5,
            "{} was given out before",
            meta.seq_or_ts
        );
        b.close().unwrap();
        close(&second);
    }

    /// What a fold on the log has yet to read stays.
    #[tokio::test]
    async fn a_trim_leaves_what_another_fold_still_needs() {
        struct Behind(AtomicBool);
        impl super::super::super::redex::LogReader for Behind {
            fn reads_from(&self) -> Option<u64> {
                (!self.0.load(Ordering::Acquire)).then_some(2)
            }
        }
        let dir = tempfile::tempdir().unwrap();
        let redex = redex(&dir);
        let store = tasks(&redex, A).await;
        for i in 0..5 {
            synced(&store, store.create(i, "task", i)).await;
        }
        let behind = Arc::new(Behind(AtomicBool::new(false)));
        let reader: Arc<dyn super::super::super::redex::LogReader> = behind.clone();
        log(&redex).register_reader(Arc::downgrade(&reader));
        assert!(store.checkpoint_now().unwrap());
        assert_eq!(log(&redex).lowest_retained_seq(), Some(2));
        behind.0.store(true, Ordering::Release);
        assert!(store.checkpoint_now().unwrap());
        assert_eq!(log(&redex).lowest_retained_seq(), None);
        store.close().unwrap();
        assert!(!store.checkpoint_now().unwrap(), "closed");
        close(&redex);
    }

    /// A checkpoint names a position only in a log that is on disk.
    #[tokio::test]
    async fn a_failed_sync_leaves_the_log_and_the_checkpoint_alone() {
        let dir = tempfile::tempdir().unwrap();
        let redex = redex(&dir);
        let store = tasks(&redex, A).await;
        synced(&store, store.create(1, "task", 1)).await;
        log(&redex).fail_next_syncs_for_test(1);
        assert!(store.checkpoint_now().is_err());
        assert_eq!(log(&redex).len(), 1);
        let name = ChannelName::new("cortex/tasks").unwrap();
        assert!(checkpoint::load(&redex, &name, &config(), A)
            .unwrap()
            .is_none());
        store.close().unwrap();
        close(&redex);
    }
}
