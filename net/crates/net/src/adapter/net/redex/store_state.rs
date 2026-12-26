//! The state of a typed store, on its way from a leader to a replica that has
//! fallen behind the leader's retention.
//!
//! The replica's log can be moved past the events that are gone. The state that
//! a tasks or memories store folded from it cannot: it takes the leader's state
//! after some event, with the leader's log from the event after that. This
//! module cuts the one ([`RedexFile::cut_state`]) and installs the other
//! ([`RedexFile::install_state`]). `replication_state_transfer` moves it. See
//! `docs/internal/plans/TYPED_STORE_SNAPSHOT_TRANSFER_PLAN.md`.

// Only a store on disk takes a state over.
#![cfg_attr(not(all(feature = "cortex", feature = "redex-disk")), allow(dead_code))]

use std::sync::Arc;

use blake2::{digest::consts::U32, digest::FixedOutput, digest::KeyInit, digest::Mac, Blake2sMac};
use bytes::Bytes;

use super::error::RedexError;
use super::file::{LogReader, RedexFile};
use super::replication::ChannelId;

/// The largest state that is transferred. Both sides hold all of it in memory
/// next to the store.
pub(crate) const MAX_STATE_BYTES: u64 = 512 * 1024 * 1024;

/// Domain-separation label of [`StateSnapshot::digest`].
const DIGEST_LABEL: &[u8] = b"redex-store-state-v1";

/// A store's state, encoded for a replica, after the event `through`.
pub(crate) struct CutState {
    pub(crate) through: u64,
    pub(crate) bytes: Vec<u8>,
}

/// What replication needs of a typed store (`cortex::checkpoint_own`). The
/// encodings are the store's own.
pub(crate) trait TypedStore: Send + Sync {
    /// Which store this is. States of one kind fit only stores of that kind.
    fn kind(&self) -> u8;
    /// Whether its owner closed it.
    fn is_closed(&self) -> bool;
    /// Whether it still follows the log.
    fn is_running(&self) -> bool;
    /// Whether `reader` is this store's fold.
    fn reads_with(&self, reader: &Arc<dyn LogReader>) -> bool;
    /// The state now. An error if it does not reflect every event so far.
    fn cut(&self) -> Result<CutState, RedexError>;
    /// A checkpoint of the state now, and the first event it lacks. `None` if
    /// nothing was folded since the store was opened without one.
    fn checkpoint(&self) -> Result<Option<(u64, Vec<u8>)>, RedexError>;
    /// Above every number this store has given to a write.
    fn next_app_seq(&self) -> u64;
    /// Decode and check a state that [`Self::cut`] made elsewhere. The store
    /// will give out numbers from `next_app_seq` on at least.
    fn prepare(
        &self,
        state: &CutStateRef<'_>,
        next_app_seq: u64,
    ) -> Result<Box<dyn PreparedState + '_>, RedexError>;
}

/// [`CutState`], borrowed.
pub(crate) struct CutStateRef<'a> {
    pub(crate) through: u64,
    pub(crate) bytes: &'a [u8],
}

/// A state that is ready to replace a store's.
pub(crate) trait PreparedState {
    /// The checkpoint that an open of the store is to find. Given out once.
    fn take_checkpoint(&mut self) -> Vec<u8>;
    /// Lock the store's state, run `commit`, and replace the state if that
    /// succeeds. Nobody sees the store in between. An error changes nothing.
    fn swap_in(
        self: Box<Self>,
        commit: &mut dyn FnMut() -> Result<(), RedexError>,
    ) -> Result<(), RedexError>;
}

/// A state as it travels, with what it is a state of.
#[derive(Clone, Debug)]
pub(crate) struct StateSnapshot {
    pub(crate) kind: u8,
    /// The last event in it.
    pub(crate) through_seq: u64,
    /// The leader's chain digest of everything up to that one.
    pub(crate) chain_digest: u64,
    /// Of all of this ([`state_digest`]). Also names the snapshot.
    pub(crate) digest: [u8; 32],
    pub(crate) bytes: Bytes,
}

/// The digest of a [`StateSnapshot`] of `channel`.
#[expect(
    clippy::expect_used,
    reason = "Blake2sMac::new_from_slice rejects only keys longer than 32 bytes; DIGEST_LABEL is a short compile-time-constant label"
)]
pub(super) fn state_digest(
    channel: ChannelId,
    kind: u8,
    through_seq: u64,
    chain_digest: u64,
    bytes: &[u8],
) -> [u8; 32] {
    let mut mac = <Blake2sMac<U32> as KeyInit>::new_from_slice(DIGEST_LABEL)
        .expect("BLAKE2s accepts variable-length keys");
    Mac::update(&mut mac, channel.as_bytes());
    Mac::update(&mut mac, &[kind]);
    Mac::update(&mut mac, &through_seq.to_le_bytes());
    Mac::update(&mut mac, &chain_digest.to_le_bytes());
    Mac::update(&mut mac, bytes);
    mac.finalize_fixed().into()
}

fn refuse<T>(why: impl Into<String>) -> Result<T, RedexError> {
    Err(RedexError::Channel(why.into()))
}

impl RedexFile {
    /// Leader-side: the state of a store of `kind` that is open on this file,
    /// after an event that this file has every later one of.
    pub(super) fn cut_state(&self, kind: u8) -> Result<StateSnapshot, RedexError> {
        let stores = self.open_stores();
        let store = stores.iter().find(|s| s.kind() == kind && s.is_running());
        let Some(store) = store else {
            return refuse("no such store is open on the leader, or it has stopped");
        };
        // Retention may trim what the state needs next while it is written.
        for _ in 0..3 {
            let CutState { through, bytes } = store.cut()?;
            let Some(next) = through.checked_add(1).filter(|&n| self.holds_from(n)) else {
                continue;
            };
            if bytes.len() as u64 > MAX_STATE_BYTES {
                return refuse(format!(
                    "the store's state takes {} bytes; at most {MAX_STATE_BYTES} are transferred",
                    bytes.len()
                ));
            }
            // As for a checkpoint: after a crash, a position it names must not
            // go to another event.
            #[cfg(feature = "redex-disk")]
            self.sync()?;
            let Some(chain_digest) = self.chain_digest_before(next) else {
                if self.holds_from(next) {
                    return refuse("the leader cannot vouch for what its log held before");
                }
                continue;
            };
            let channel = ChannelId::from_name(self.name());
            return Ok(StateSnapshot {
                kind,
                through_seq: through,
                chain_digest,
                digest: state_digest(channel, kind, through, chain_digest, &bytes),
                bytes: bytes.into(),
            });
        }
        refuse("the leader's log does not hold the event after the store's state")
    }

    /// Replica-side: the kind of store whose state would have to be replaced
    /// for this log to go on elsewhere. An error if that is not possible: there
    /// is none, or something here could not follow.
    #[cfg(feature = "redex-disk")]
    pub(super) fn replaceable_store(&self) -> Result<u8, RedexError> {
        let stores = self.open_stores();
        let Some(kind) = stores.first().map(|store| store.kind()) else {
            return refuse("no typed store is open on it");
        };
        if stores.iter().any(|store| store.kind() != kind) {
            return refuse("stores of different kinds are open on it");
        }
        if stores.iter().any(|store| !store.is_running()) {
            return refuse("a store on it has stopped");
        }
        let covered = |reader| stores.iter().any(|store| store.reads_with(reader));
        if !self.open_readers().iter().all(covered) {
            return refuse("something else than a typed store folds it");
        }
        Ok(kind)
    }

    /// Replica-side: replace the state of every store open on this file, and
    /// the log up to there, by `snapshot`. The log must end at `from`. `allowed`
    /// is asked last, once nothing can change any more. Returns the events that
    /// were set aside, with the old state.
    ///
    /// It is all done, on disk first, or nothing is.
    #[cfg(feature = "redex-disk")]
    pub(super) fn install_state(
        &self,
        snapshot: &StateSnapshot,
        from: u64,
        allowed: &dyn Fn() -> bool,
    ) -> Result<std::ops::Range<u64>, RedexError> {
        let channel = ChannelId::from_name(self.name());
        let digest = state_digest(
            channel,
            snapshot.kind,
            snapshot.through_seq,
            snapshot.chain_digest,
            &snapshot.bytes,
        );
        if digest != snapshot.digest {
            return refuse("the state is damaged: its digest does not match");
        }
        let Some(start) = snapshot.through_seq.checked_add(1) else {
            return refuse("the state has no next event");
        };

        // No store is opened, and no checkpoint taken, until this is done.
        let lock = self.checkpoint_lock();
        let Ok(_exclusive) = lock.try_lock() else {
            return refuse("a store is being opened, or takes a checkpoint");
        };
        if self.replaceable_store()? != snapshot.kind {
            return refuse("the state is that of another kind of store");
        }
        let stores = self.open_stores();
        let next_app_seq = stores.iter().map(|s| s.next_app_seq()).max().unwrap_or(0);
        // They fold the same log, so one state stands for all.
        let mut old_state = None;
        for store in &stores {
            old_state = old_state.max(store.checkpoint()?);
        }
        let state = CutStateRef {
            through: snapshot.through_seq,
            bytes: &snapshot.bytes,
        };
        let mut prepared = Vec::with_capacity(stores.len());
        for store in &stores {
            prepared.push(store.prepare(&state, next_app_seq)?);
        }
        let Some(checkpoint) = prepared.first_mut().map(|p| p.take_checkpoint()) else {
            return refuse("no typed store is open on it");
        };

        let mut held = from..from;
        swap_all(prepared, &mut || {
            held = self.replace_with_state(
                from,
                old_state
                    .as_ref()
                    .map(|(needs, state)| (*needs, &state[..])),
                super::chain::ChainAnchor {
                    seq: start,
                    digest: snapshot.chain_digest,
                },
                &checkpoint,
                allowed,
            )?;
            Ok(())
        })?;
        Ok(held)
    }
}

/// Swap all of `states` in, with `commit` run while every store is locked.
#[cfg(feature = "redex-disk")]
fn swap_all(
    mut states: Vec<Box<dyn PreparedState + '_>>,
    commit: &mut dyn FnMut() -> Result<(), RedexError>,
) -> Result<(), RedexError> {
    match states.pop() {
        None => commit(),
        Some(state) => {
            let mut rest = Some(states);
            state.swap_in(&mut || swap_all(rest.take().unwrap_or_default(), commit))
        }
    }
}

#[cfg(all(test, feature = "cortex", feature = "redex-disk"))]
pub(super) mod tests {
    use std::collections::BTreeMap;
    use std::path::Path;

    use futures::{FutureExt, StreamExt};

    use super::super::disk::PublishStep;
    use super::super::{Redex, RedexFileConfig};
    use super::*;
    use crate::adapter::net::channel::ChannelName;
    use crate::adapter::net::cortex::memories::MemoriesAdapter;
    use crate::adapter::net::cortex::tasks::{Task, TasksAdapter};
    use crate::adapter::net::cortex::{ChangeEvent, CortexAdapterError};

    const LEADER: u64 = 0xA;
    const REPLICA: u64 = 0xB;
    const TASKS: u8 = 1;

    fn redex(dir: &Path) -> Redex {
        Redex::new().with_persistent_dir(dir)
    }

    fn config() -> RedexFileConfig {
        RedexFileConfig::new().with_persistent(true)
    }

    fn log_of(redex: &Redex, channel: &str) -> RedexFile {
        let name = ChannelName::new(channel).unwrap();
        redex.open_file(&name, config()).unwrap()
    }

    fn log(redex: &Redex) -> RedexFile {
        log_of(redex, "cortex/tasks")
    }

    async fn try_open(redex: &Redex, origin: u64) -> Result<TasksAdapter, CortexAdapterError> {
        TasksAdapter::open_with_config(redex, origin, config()).await
    }

    async fn open(redex: &Redex, origin: u64) -> TasksAdapter {
        try_open(redex, origin).await.unwrap()
    }

    pub(in super::super) fn rows(store: &TasksAdapter) -> BTreeMap<u64, Task> {
        let state = store.state();
        let state = state.read();
        state.all().map(|task| (task.id, task.clone())).collect()
    }

    fn yes() -> bool {
        true
    }

    /// Directories and files, one level deep.
    fn entries(dir: &Path) -> Vec<String> {
        let entries = std::fs::read_dir(dir).unwrap();
        let mut names: Vec<_> = entries
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect();
        names.sort();
        names
    }

    pub(in super::super) fn copy(from: &Path, to: &Path) {
        std::fs::create_dir_all(to).unwrap();
        for entry in std::fs::read_dir(from).unwrap() {
            let entry = entry.unwrap();
            let to = to.join(entry.file_name());
            if entry.file_type().unwrap().is_dir() {
                copy(&entry.path(), &to);
            } else {
                std::fs::copy(entry.path(), to).unwrap();
            }
        }
    }

    /// A leader that wrote 20 events and kept the last five, and a replica that
    /// got only the first three of them.
    struct Pair {
        dir: tempfile::TempDir,
        leader: Redex,
        leading: TasksAdapter,
        replica: Redex,
        following: TasksAdapter,
    }

    async fn pair() -> Pair {
        let dir = tempfile::tempdir().unwrap();
        let leader = redex(&dir.path().join("leader"));
        let leading = open(&leader, LEADER).await;
        for id in 0..17 {
            leading.create(id, format!("task {id}"), id).unwrap();
        }
        leading.delete(1).unwrap();
        leading.complete(2, 30).unwrap();
        let last = leading.rename(5, "renamed", 31).unwrap();
        leading.wait_for_seq(last).await.unwrap();

        let replica = redex(&dir.path().join("replica"));
        let following = open(&replica, REPLICA).await;
        for event in log(&leader).read_range(0, 3) {
            log(&replica).append(&event.payload).unwrap();
        }
        following.wait_for_seq(2).await.unwrap();
        log(&leader).trim_folded_below(15).unwrap();
        assert_eq!(log(&leader).lowest_retained_seq(), Some(15));
        Pair {
            dir,
            leader,
            leading,
            replica,
            following,
        }
    }

    impl Pair {
        fn channel(&self) -> std::path::PathBuf {
            self.dir.path().join("replica").join("cortex").join("tasks")
        }

        fn cut(&self) -> StateSnapshot {
            log(&self.leader).cut_state(TASKS).unwrap()
        }

        fn install(&self) -> Result<std::ops::Range<u64>, RedexError> {
            log(&self.replica).install_state(&self.cut(), 3, &yes)
        }

        /// Write on the leader, and replicate it.
        async fn go_on(&self, id: u64) {
            let seq = self.leading.create(id, "later", 40).unwrap();
            self.leading.wait_for_seq(seq).await.unwrap();
            let event = log(&self.leader).read_one(seq).unwrap();
            assert_eq!(log(&self.replica).append(&event.payload).unwrap(), seq);
            self.following.wait_for_seq(seq).await.unwrap();
        }
    }

    fn closed(redex: &Redex, store: TasksAdapter) {
        store.close().unwrap();
        for file in redex.open_files() {
            redex.close_file(file.name()).unwrap();
        }
    }

    /// The replica's store ends equal to the leader's and goes on from there,
    /// in the handles it had and after a restart. Its watchers are told. Nothing
    /// that it held is lost.
    #[tokio::test]
    async fn a_leaders_state_takes_the_place_of_a_replicas() {
        let mut pair = pair().await;
        let before = rows(&pair.following);
        let mut changes = Box::pin(pair.following.as_cortex().changes_with_lag());
        let mut shown = Box::pin(pair.following.watch().stream());
        assert_eq!(shown.next().await.unwrap().len(), 3);

        assert_eq!(pair.install().unwrap(), 0..3);
        assert_eq!(rows(&pair.following), rows(&pair.leading));
        assert_eq!(rows(&pair.following).len(), 16);
        assert_eq!(changes.next().await, Some(ChangeEvent::Lagged(17)));
        assert_eq!(changes.next().await, Some(ChangeEvent::Seq(19)));
        assert_eq!(shown.next().await.unwrap().len(), 16);
        let file = log(&pair.replica);
        assert_eq!(file.len_and_next_seq(), (0, 20));
        assert!(!file.awaits_first_event(), "it accounts for all below 20");
        assert_eq!(
            file.chain_digest_before(20),
            log(&pair.leader).chain_digest_before(20)
        );
        pair.following.wait_for_seq(19).await.unwrap();
        pair.go_on(100).await;
        assert_eq!(rows(&pair.following), rows(&pair.leading));
        assert_eq!(changes.next().await, Some(ChangeEvent::Seq(20)));

        let names = entries(&pair.channel());
        assert_eq!(
            names,
            ["behind@0-3", "cortex.snapshot", "manifest", "v0000000002"]
        );
        assert_eq!(
            entries(&pair.channel().join("v0000000002")),
            ["chain", "dat", "idx", "seq", "ts"]
        );
        drop((changes, shown, file));
        closed(&pair.replica, pair.following);
        pair.replica = redex(&pair.dir.path().join("replica"));
        pair.following = open(&pair.replica, REPLICA).await;
        assert_eq!(rows(&pair.following), rows(&pair.leading));
        pair.go_on(101).await;
        assert_eq!(rows(&pair.following), rows(&pair.leading));
        // A number above all that went into the leader's state.
        let own = pair.following.create(200, "own", 50).unwrap();
        pair.following.wait_for_seq(own).await.unwrap();
        let own = log(&pair.replica).read_one(own).unwrap();
        let number = u64::from_le_bytes(own.payload[12..20].try_into().unwrap());
        assert!(number >= 20, "{number} was given out before");

        // What was set aside opens as the store that was given up.
        let aside = pair.dir.path().join("aside");
        let channel = aside.join("cortex").join("tasks");
        copy(
            &pair.channel().join("behind@0-3"),
            &channel.join("v0000000001"),
        );
        std::fs::rename(
            channel.join("v0000000001").join("cortex.snapshot"),
            channel.join("cortex.snapshot"),
        )
        .unwrap();
        let aside = redex(&aside);
        assert_eq!(rows(&open(&aside, REPLICA).await), before);
        assert_eq!(log(&aside).len(), 3);
    }

    /// The same for memories, in a store that is new and holds nothing: there
    /// is nothing to set aside.
    #[tokio::test]
    async fn a_new_memories_store_takes_its_leaders_state_over() {
        let dir = tempfile::tempdir().unwrap();
        let memories = |redex: Redex, origin| async move {
            let store = MemoriesAdapter::open_with_config(&redex, origin, config()).await;
            (store.unwrap(), redex)
        };
        let (leading, leader) = memories(redex(&dir.path().join("leader")), LEADER).await;
        for id in 0..5 {
            let tags = vec![format!("tag {id}")];
            leading.store(id, "content", tags, "test", id).unwrap();
        }
        leading.delete(0).unwrap();
        let last = leading.pin(3, 9).unwrap();
        leading.wait_for_seq(last).await.unwrap();
        let channel = "cortex/memories";
        log_of(&leader, channel).trim_folded_below(7).unwrap();
        let (following, replica) = memories(redex(&dir.path().join("replica")), REPLICA).await;

        let state = log_of(&leader, channel).cut_state(2).unwrap();
        assert!(log_of(&leader, channel).cut_state(TASKS).is_err());
        let installed = log_of(&replica, channel).install_state(&state, 0, &yes);
        assert_eq!(installed.unwrap(), 0..0);
        let all = |store: &MemoriesAdapter| -> BTreeMap<_, _> {
            let state = store.state();
            let state = state.read();
            state.all().map(|m| (m.id, m.clone())).collect()
        };
        assert_eq!(all(&following).len(), 4);
        assert_eq!(all(&following), all(&leading));
        let names = entries(&dir.path().join("replica").join(channel));
        assert_eq!(names, ["cortex.snapshot", "manifest", "v0000000002"]);
        following.close().unwrap();
        replica
            .close_file(&ChannelName::new(channel).unwrap())
            .unwrap();
        drop(replica);
        let (following, _replica) = memories(redex(&dir.path().join("replica")), REPLICA).await;
        assert_eq!(all(&following), all(&leading));
    }

    /// Whatever step a crash comes at, the next open finds the old state with
    /// the old log, or the new with the new. So does the process, if it was an
    /// error and no crash.
    #[tokio::test]
    async fn an_install_that_stops_half_way_is_done_or_not_done() {
        for (step, done) in [
            (PublishStep::Written, false),
            (PublishStep::Opened, false),
            (PublishStep::Flipped, true),
            (PublishStep::StateMoved, true),
            (PublishStep::StateSettled, true),
        ] {
            // With a checkpoint of the old state on disk, and without.
            for checkpoint in [false, true] {
                let case = format!("{step:?}, {checkpoint}");
                let pair = pair().await;
                if checkpoint {
                    assert!(pair.following.checkpoint_now().unwrap());
                }
                let before = rows(&pair.following);
                let file = log(&pair.replica);
                file.disk().unwrap().arm_publish_failure(step);
                assert_eq!(pair.install().is_ok(), done, "{case}");
                let expected = if done { rows(&pair.leading) } else { before };
                // This log is not replicated, so a checkpoint trims it.
                let kept = if checkpoint { 0 } else { 3 };
                let position = if done { (0, 20) } else { (kept, 3) };
                assert_eq!(rows(&pair.following), expected, "{case}");
                assert_eq!(file.len_and_next_seq(), position, "{case}");

                let image = pair.dir.path().join("image");
                copy(&pair.dir.path().join("replica"), &image);
                let crashed = redex(&image);
                let store = open(&crashed, REPLICA).await;
                assert_eq!(rows(&store), expected, "{case}");
                let file = log(&crashed);
                assert_eq!(file.len_and_next_seq(), position, "{case}");
                let channel = image.join("cortex").join("tasks");
                let names = entries(&channel);
                let live = entries(&file.disk().unwrap().live_dir());
                assert!(!live.contains(&"state".into()), "{case}");
                if done {
                    assert_eq!(names[0], format!("behind@{}-3", 3 - kept), "{case}");
                    let aside = entries(&channel.join(&names[0]));
                    assert!(aside.contains(&"cortex.snapshot".into()), "{case}");
                } else {
                    assert!(!live.contains(&"set-aside".into()), "{case}");
                    assert!(!live.contains(&"cortex.snapshot".into()), "{case}");
                    assert_eq!(names.contains(&"cortex.snapshot".into()), checkpoint);
                    // It can be done again.
                    file.install_state(&pair.cut(), 3, &yes).unwrap();
                    assert_eq!(rows(&store), rows(&pair.leading), "{case}");
                }
                assert!(!names.iter().any(|n| n.contains("incoming")), "{case}");

                // The process that got an error, or none, goes on as well.
                if !done {
                    pair.install().unwrap();
                }
                pair.go_on(100).await;
                assert_eq!(rows(&pair.following), rows(&pair.leading), "{case}");
                assert!(pair.following.checkpoint_now().unwrap(), "{case}");
                closed(&pair.replica, pair.following);
                let again = redex(&pair.dir.path().join("replica"));
                let again = open(&again, REPLICA).await;
                assert_eq!(rows(&again), rows(&pair.leading), "{case}");
            }
        }
    }

    /// The checkpoint cannot be put in place. The store goes on, no older one
    /// is read in its stead, and no newer one is replaced by it later.
    #[tokio::test]
    async fn a_state_that_does_not_settle_is_settled_first_later() {
        let pair = pair().await;
        assert!(pair.following.checkpoint_now().unwrap());
        // A directory where the checkpoint is staged.
        let staged = pair.channel().join("cortex.snapshot.incoming");
        std::fs::create_dir(&staged).unwrap();
        pair.install().unwrap();
        let live = log(&pair.replica).disk().unwrap().live_dir();
        let state = live.join("state");
        assert!(state.exists());
        pair.go_on(100).await;
        assert!(pair.following.checkpoint_now().is_err());
        assert!(try_open(&pair.replica, REPLICA).await.is_err());
        let log = log(&pair.replica);
        assert!(
            log.trim_folded_below(21).is_err(),
            "it is in that generation"
        );
        assert_eq!(log.len_and_next_seq(), (1, 21));

        std::fs::remove_dir(&staged).unwrap();
        assert!(pair.following.checkpoint_now().unwrap());
        assert!(!state.exists());
        assert_eq!(
            rows(&open(&pair.replica, REPLICA).await),
            rows(&pair.leading)
        );
        drop(log);
        closed(&pair.replica, pair.following);
        let again = redex(&pair.dir.path().join("replica"));
        assert_eq!(rows(&open(&again, REPLICA).await), rows(&pair.leading));
    }

    /// The state that a crash left in the generation is damaged: the open says
    /// so, and touches neither it nor what it replaced.
    #[tokio::test]
    async fn a_damaged_state_on_disk_fails_the_open() {
        let pair = pair().await;
        let disk = log(&pair.replica).disk().unwrap().clone();
        disk.arm_publish_failure(PublishStep::Flipped);
        pair.install().unwrap();
        let image = pair.dir.path().join("image");
        copy(&pair.dir.path().join("replica"), &image);
        let channel = image.join("cortex").join("tasks");
        let path = channel.join("v0000000002").join("state");
        let good = std::fs::read(&path).unwrap();
        for damage in [0, good.len() / 2, good.len() - 1] {
            let mut bytes = good.clone();
            bytes[damage] ^= 1;
            std::fs::write(&path, bytes).unwrap();
            assert!(try_open(&redex(&image), REPLICA).await.is_err());
        }
        for len in [0, 7, good.len() - 1] {
            std::fs::write(&path, &good[..len]).unwrap();
            assert!(try_open(&redex(&image), REPLICA).await.is_err());
        }
        assert!(channel.join("v0000000001").join("set-aside").exists());
        std::fs::write(&path, good).unwrap();
        let store = open(&redex(&image), REPLICA).await;
        assert_eq!(rows(&store), rows(&pair.leading));
    }

    /// States that are not what they say, and a replica that cannot take one.
    #[tokio::test]
    async fn an_install_is_refused_on_any_doubt() {
        let pair = pair().await;
        let before = rows(&pair.following);
        let file = log(&pair.replica);
        let good = pair.cut();
        let channel = ChannelId::from_name(file.name());
        let sealed = |change: &dyn Fn(&mut StateSnapshot)| {
            let mut state = good.clone();
            change(&mut state);
            state.digest = state_digest(
                channel,
                state.kind,
                state.through_seq,
                state.chain_digest,
                &state.bytes,
            );
            state
        };
        let with_byte = |at: usize, byte: u8| {
            sealed(&move |state| {
                let mut bytes = state.bytes.to_vec();
                bytes[at] = byte;
                state.bytes = bytes.into();
            })
        };
        let mut damaged = good.clone();
        damaged.through_seq += 1;
        let mut flipped = good.clone();
        let mut bytes = good.bytes.to_vec();
        *bytes.last_mut().unwrap() ^= 1;
        flipped.bytes = bytes.into();
        let len = good.bytes.len();
        for (state, why) in [
            (damaged, "digest"),
            (flipped, "digest"),
            (with_byte(0, 9), "format"),
            (with_byte(1, 2), "another kind"),
            (with_byte(2, 15), "entries"),
            (sealed(&|s| s.kind = 2), "another kind"),
            (sealed(&|s| s.bytes = s.bytes.slice(..len - 1)), "state"),
            (sealed(&|s| s.bytes = s.bytes.slice(..len / 2)), "state"),
            (sealed(&|s| s.bytes = Bytes::new()), "state"),
            (
                sealed(&|s| s.bytes = [&s.bytes[..], &[0]].concat().into()),
                "entries",
            ),
            (sealed(&|s| s.through_seq = 2), "moved on"),
            (sealed(&|s| s.through_seq = u64::MAX), "next event"),
        ] {
            let error = file.install_state(&state, 3, &yes).unwrap_err().to_string();
            assert!(error.contains(why), "{why}: {error}");
        }
        assert!(file.install_state(&good, 2, &yes).is_err(), "another tail");
        assert!(file.install_state(&good, 3, &|| false).is_err());

        struct Other;
        impl LogReader for Other {
            fn reads_from(&self) -> Option<u64> {
                Some(3)
            }
        }
        let other: Arc<dyn LogReader> = Arc::new(Other);
        file.register_reader(Arc::downgrade(&other));
        assert!(file.install_state(&good, 3, &yes).is_err(), "another fold");
        drop(other);

        {
            let state = pair.following.state();
            let _read = state.read();
            assert!(file.install_state(&good, 3, &yes).is_err(), "being read");
        }
        assert_eq!(rows(&pair.following), before);
        assert_eq!(file.len_and_next_seq(), (3, 3));
        assert_eq!(entries(&pair.channel()), ["manifest", "v0000000001"]);
        file.install_state(&good, 3, &yes).unwrap();
    }

    /// Without its store there is nobody to take the state, or to give it.
    #[tokio::test]
    async fn no_state_without_an_open_store() {
        let pair = pair().await;
        let state = pair.cut();
        let (leader, file) = (log(&pair.leader), log(&pair.replica));
        pair.leading.close().unwrap();
        assert!(leader.cut_state(TASKS).is_err());
        pair.following.close().unwrap();
        assert!(file.replaceable_store().is_err());
        assert!(file.install_state(&state, 3, &yes).is_err());
        assert_eq!(file.len_and_next_seq(), (3, 3));
    }

    /// Two stores on one log get the state together.
    #[tokio::test]
    async fn every_store_on_the_log_gets_the_state() {
        let pair = pair().await;
        let other = open(&pair.replica, 0xC).await;
        {
            let state = other.state();
            let _read = state.read();
            assert!(pair.install().is_err(), "one of them is being read");
        }
        assert_eq!(rows(&pair.following).len(), 3);
        pair.install().unwrap();
        for store in [&pair.following, &other] {
            assert_eq!(rows(store), rows(&pair.leading));
        }
        pair.go_on(100).await;
        other.wait_for_seq(20).await.unwrap();
        assert_eq!(rows(&other), rows(&pair.leading));
    }

    /// A log with a checkpoint is not moved without it: the store could not be
    /// opened again.
    #[tokio::test]
    async fn a_checkpoint_keeps_its_log_from_moving() {
        let pair = pair().await;
        assert!(pair.following.checkpoint_now().unwrap());
        let before = rows(&pair.following);
        closed(&pair.replica, pair.following);
        let replica = redex(&pair.dir.path().join("replica"));
        assert!(log(&replica).reset_to(15).is_err());
        assert_eq!(log(&replica).len_and_next_seq(), (0, 3));
        assert!(log(&replica).skip_to(15).is_err());
        let store = open(&replica, REPLICA).await;
        assert_eq!(rows(&store), before);
        log(&replica)
            .install_state(&log(&pair.leader).cut_state(TASKS).unwrap(), 3, &yes)
            .unwrap();
        assert_eq!(rows(&store), rows(&pair.leading));
    }

    /// The fold is behind its log when the state is replaced. No event of the
    /// old log gets into the new state, and none of the new one is missed.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_fold_that_is_busy_takes_no_old_event_along() {
        let mut lagged = 0;
        for round in 0..20 {
            let pair = pair().await;
            let file = log(&pair.replica);
            // Old events that would show, and more than a tail buffers.
            for title in 0..3_000 {
                pair.leading.rename(0, format!("{title}"), 1).unwrap();
            }
            let last = pair.leading.delete(0).unwrap();
            pair.leading.wait_for_seq(last).await.unwrap();
            let state = pair.cut();
            let mut old = log(&pair.leader).read_range(20, 21);
            let old = old.remove(0).payload;
            let count = 1 + round * 150;
            for _ in 0..count {
                file.append(&old).unwrap();
            }
            lagged += u64::from(
                pair.following
                    .wait_for_seq(count + 2)
                    .now_or_never()
                    .is_none(),
            );
            let install = move || file.install_state(&state, count + 3, &yes);
            let installed = tokio::task::spawn_blocking(install).await.unwrap();
            assert_eq!(installed.unwrap(), 0..count + 3, "round {round}");
            assert_eq!(rows(&pair.following), rows(&pair.leading), "round {round}");
            for id in 0..5 {
                pair.go_on(100 + id).await;
            }
            assert_eq!(rows(&pair.following), rows(&pair.leading), "round {round}");
            assert!(pair.following.is_running());
        }
        assert!(lagged > 0, "the fold was never behind");
    }
}
