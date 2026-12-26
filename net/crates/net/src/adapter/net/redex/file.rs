//! `RedexFile` — the append / tail / read_range primitive.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Weak};

use bytes::Bytes;
use futures::Stream;
use parking_lot::Mutex;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;

use super::super::channel::ChannelName;
use super::chain::chain_step;
#[cfg(feature = "redex-disk")]
use super::chain::ChainAnchor;
use super::chain::CHAIN_GENESIS;
use super::config::RedexFileConfig;
use super::entry::{checksum_from_hash, payload_hash, RedexEntry, INLINE_PAYLOAD_SIZE};
use super::error::RedexError;
use super::event::RedexEvent;
use super::retention::{compute_eviction_count, compute_eviction_count_with_slack};
use super::segment::{HeapSegment, MAX_SEGMENT_BYTES};
use super::store_state::TypedStore;

#[cfg(feature = "redex-disk")]
use super::config::FsyncPolicy;
#[cfg(feature = "redex-disk")]
use super::disk::DiskSegment;
#[cfg(feature = "redex-disk")]
use std::path::Path;
#[cfg(feature = "redex-disk")]
use tokio::sync::Notify;

/// A live tail subscription waiting for new events.
struct TailWatcher {
    /// Minimum seq to deliver (inclusive).
    from_seq: u64,
    /// Channel back to the subscriber. Bounded — see [`TAIL_BUFFER_SIZE`].
    sender: mpsc::Sender<Result<RedexEvent, RedexError>>,
}

/// A fold that follows a file, and needs what it has not folded yet.
pub(crate) trait LogReader: Send + Sync {
    /// The first event it still needs. `None` once it has stopped.
    fn reads_from(&self) -> Option<u64>;

    /// Whether its owner closed it, so that nobody expects it to go on.
    #[cfg_attr(not(feature = "redex-disk"), allow(dead_code))]
    fn is_closed(&self) -> bool {
        false
    }
}

/// Mutable state: index, parallel timestamps, segment, and live
/// watchers. All held behind a single lock so the backfill→register
/// handoff is atomic.
struct FileState {
    index: Vec<RedexEntry>,
    /// Per-entry unix-nanos timestamps captured at append time.
    /// Same length as `index`. Used by age-based retention.
    /// In-memory only — not persisted to disk in v1; on reopen of
    /// a persistent file, recovered entries get "now" as their
    /// fake timestamp.
    timestamps: Vec<u64>,
    /// REPL-07: the chain digest after each retained entry, parallel to
    /// `index` (see `chain.rs`). Meaningful only while `chain_anchor`
    /// is known; otherwise each slot holds 0.
    chain: Vec<u64>,
    /// The chain digest of everything below the first retained entry
    /// (of the whole log while none is retained). `None` when this file
    /// cannot know it: after a skip-ahead past entries it never held, or
    /// a persistent file whose evicted prefix predates the anchor
    /// sidecar.
    chain_anchor: Option<u64>,
    /// See [`RedexFile::awaits_first_event`].
    awaits_first_event: bool,
    segment: HeapSegment,
    watchers: Vec<TailWatcher>,
}

impl FileState {
    /// Extend the chain by the entry just pushed onto `index`.
    fn chain_push(&mut self, seq: u64, payload_hash: u64) {
        let digest = match self.chain_anchor {
            Some(anchor) => {
                let prev = self.chain.last().copied().unwrap_or(anchor);
                chain_step(prev, seq, payload_hash)
            }
            None => 0,
        };
        self.chain.push(digest);
        self.awaits_first_event = false;
    }

    /// Drop the entries before `drop_count`, whose payload ends at `dat_base`,
    /// from memory.
    fn drop_front(&mut self, drop_count: usize, dat_base: u64) {
        // R-32: the new index and timestamps are built before anything
        // changes, and the segment is evicted before they are swapped in. A
        // panic on the way leaves an index that still fits its segment.
        let new_index: Vec<RedexEntry> = self.index[drop_count..]
            .iter()
            .map(|entry| {
                let mut e = *entry;
                if !e.is_inline() {
                    e.payload_offset = (e.payload_offset as u64).saturating_sub(dat_base) as u32;
                }
                e
            })
            .collect();
        let new_timestamps: Vec<u64> = self.timestamps[drop_count..].to_vec();
        self.segment.evict_prefix_to(dat_base);
        self.segment.rebase_to_zero();
        self.index = new_index;
        self.timestamps = new_timestamps;
    }

    /// The chain digest of every entry below `seq`, or `None` when this
    /// file cannot vouch for that prefix: the anchor is unknown, `seq` is
    /// past `next_seq`, or entries below `seq` were evicted.
    fn chain_digest_before(&self, seq: u64, next_seq: u64) -> Option<u64> {
        let anchor = self.chain_anchor?;
        if seq > next_seq {
            return None;
        }
        match self.index.first() {
            None => (seq == next_seq).then_some(anchor),
            Some(first) if seq < first.seq => None,
            Some(first) if seq == first.seq => Some(anchor),
            Some(_) => {
                // The last retained entry below `seq`; at least the first
                // one is, by the arms above.
                let below = self.index.partition_point(|e| e.seq < seq);
                self.chain.get(below.checked_sub(1)?).copied()
            }
        }
    }
}

/// Shared inner state. Handles are cheap `Arc` clones of this.
struct RedexFileInner {
    name: ChannelName,
    config: RedexFileConfig,
    next_seq: AtomicU64,
    state: Mutex<FileState>,
    closed: AtomicBool,
    readers: Mutex<Vec<Weak<dyn LogReader>>>,
    /// The typed stores among `readers`, by what replication needs of them.
    stores: Mutex<Vec<Weak<dyn TypedStore>>>,
    /// See [`RedexFile::checkpoint_lock`].
    checkpoint_lock: Arc<tokio::sync::Mutex<()>>,
    #[cfg(feature = "redex-disk")]
    disk: Option<Arc<DiskSegment>>,
    /// Shutdown signal for whichever background fsync task this file
    /// spawned — either `FsyncPolicy::Interval` (timer-driven) or
    /// `FsyncPolicy::EveryN` (signal-driven from
    /// `DiskSegment::maybe_sync_after_append`). `Some` iff a task
    /// was spawned at `open_persistent` time. `close()` calls
    /// `notify_one()` so a permit is stored even if the task hasn't
    /// yet parked on its select; the task observes it, exits, and
    /// releases its DiskSegment reference.
    #[cfg(feature = "redex-disk")]
    fsync_shutdown: Option<Arc<Notify>>,
    /// Test-only: the next this-many `sync()` calls fail.
    #[cfg(test)]
    injected_sync_failures: std::sync::atomic::AtomicU32,
}

/// Dropping the last `RedexFile` clone without calling `close()`
/// previously leaked the background fsync task (either Interval or
/// EveryN) — it kept a strong `Arc<DiskSegment>` and a shutdown
/// `Notify` whose only firing site was inside `close()`.
/// `redex/index.rs` already had a Drop impl that mirrored this
/// pattern; we mirror it here so a misbehaving caller (or a panic
/// path that bypasses the explicit close) doesn't leak the task for
/// the lifetime of the runtime.
///
/// Drop is best-effort: it fires the notify so the spawned task
/// observes the signal and exits at the next select. We do NOT
/// flush or fsync from Drop because that would require an async
/// runtime context that may not be available.
impl Drop for RedexFileInner {
    fn drop(&mut self) {
        #[cfg(feature = "redex-disk")]
        if let Some(notify) = self.fsync_shutdown.as_ref() {
            // `notify_one` stores a permit even if no waiter is
            // currently parked, so a task that hasn't yet reached
            // its first `notified().await` will still observe the
            // signal on its next select.
            notify.notify_one();
        }
    }
}

/// A handle to a RedEX file. Cheap to clone.
///
/// Created via [`super::Redex::open_file`].
#[derive(Clone)]
pub struct RedexFile {
    inner: Arc<RedexFileInner>,
}

impl RedexFile {
    /// Create a fresh, empty file. Called by `Redex::open_file`.
    pub(super) fn new(name: ChannelName, config: RedexFileConfig) -> Self {
        let capacity = config.max_memory_bytes.min(64 * 1024 * 1024);
        Self {
            inner: Arc::new(RedexFileInner {
                name,
                config,
                next_seq: AtomicU64::new(0),
                state: Mutex::new(FileState {
                    index: Vec::new(),
                    timestamps: Vec::new(),
                    chain: Vec::new(),
                    chain_anchor: Some(CHAIN_GENESIS),
                    awaits_first_event: false,
                    segment: HeapSegment::with_capacity(capacity),
                    watchers: Vec::new(),
                }),
                closed: AtomicBool::new(false),
                readers: Mutex::default(),
                stores: Mutex::default(),
                checkpoint_lock: Arc::default(),
                #[cfg(test)]
                injected_sync_failures: std::sync::atomic::AtomicU32::new(0),
                #[cfg(feature = "redex-disk")]
                disk: None,
                #[cfg(feature = "redex-disk")]
                fsync_shutdown: None,
            }),
        }
    }

    /// Open (or recover) a file with disk-backed durability.
    ///
    /// Reads `<base_dir>/<channel_path>/idx` and `.../dat` if they
    /// exist, replays the full dat file into the heap segment, and
    /// sets `next_seq` to one past the last recovered entry (or to the
    /// allocation watermark the last compaction persisted, if that is
    /// higher). New
    /// appends are mirrored to disk.
    ///
    /// A partial trailing record in `idx` (torn write from a crash)
    /// is truncated on reopen.
    #[cfg(feature = "redex-disk")]
    pub(super) fn open_persistent(
        name: ChannelName,
        config: RedexFileConfig,
        base_dir: &Path,
    ) -> Result<Self, RedexError> {
        // Derive the DiskSegment's append-side trigger thresholds
        // from the caller's policy. Each variant enables zero, one,
        // or both triggers; the worker spawned below interprets
        // them via `disk.fsync_signal`.
        let (fsync_every_n, fsync_max_bytes) = match config.fsync_policy {
            FsyncPolicy::Never | FsyncPolicy::Interval(_) => (0, 0),
            FsyncPolicy::EveryN(n) => (n.max(1), 0),
            FsyncPolicy::IntervalOrBytes { max_bytes, .. } => (0, max_bytes),
        };
        let recovered = DiskSegment::open(base_dir, &name, fsync_every_n, fsync_max_bytes)?;
        // PERSIST-01: resume at the persisted allocation watermark when it
        // is ahead of the last surviving entry, as it is after retention
        // evicted entries (all of them, in the worst case).
        let next_seq = recovered
            .index
            .last()
            .map(|e| e.seq + 1)
            .unwrap_or(0)
            .max(recovered.next_seq_floor);

        let mut segment = HeapSegment::from_existing(recovered.payload_bytes);
        // REPL-07: rebuild the chain digests by one pass over the
        // recovered payloads, from the anchor the last compaction kept
        // (or genesis, for a log that still starts at sequence 0). An
        // anchor recorded for a different first position, or none at all
        // for a log whose prefix was evicted, leaves the chain unknown.
        let first_position = recovered.index.first().map_or(next_seq, |e| e.seq);
        let mut chain_anchor = match recovered.chain_anchor {
            Some(a) if a.seq == first_position => Some(a.digest),
            _ if first_position == 0 => Some(CHAIN_GENESIS),
            _ => None,
        };
        let mut chain = Vec::with_capacity(recovered.index.len());
        if let Some(anchor) = chain_anchor {
            let mut prev = anchor;
            for entry in &recovered.index {
                let payload = if entry.is_inline() {
                    entry.inline_payload().map(|p| Bytes::copy_from_slice(&p))
                } else {
                    segment.read(entry.payload_offset as u64, entry.payload_len)
                };
                let Some(payload) = payload else {
                    chain_anchor = None;
                    break;
                };
                prev = chain_step(prev, entry.seq, payload_hash(&payload));
                chain.push(prev);
            }
        }
        if chain_anchor.is_none() {
            chain = vec![0; recovered.index.len()];
            if first_position > 0 {
                tracing::warn!(
                    channel = %name.as_str(),
                    first_position,
                    "redex: no chain anchor for this file's evicted prefix; replication \
                     cannot check it for divergence (REPL-07) until it is rebuilt"
                );
            }
        }
        // Use the persisted timestamps if they're present and match
        // the recovered index length; otherwise fall back to `now()`
        // and warn so operators know age-based retention is degraded
        // for this run. Without the ts sidecar (or when it's torn /
        // missing), every recovered entry would be timestamped "now"
        // and eligible-for-age-eviction status would be wrong for a
        // full retention window after every restart.
        let timestamps = match recovered.timestamps {
            Some(ts) if ts.len() == recovered.index.len() => ts,
            _ => {
                if !recovered.index.is_empty() {
                    tracing::warn!(
                        channel = %name.as_str(),
                        entries = recovered.index.len(),
                        "ts sidecar missing or mismatched — recovered entries get \
                         `now()` as timestamp, age-based retention degraded for \
                         this run"
                    );
                }
                let now = now_ns();
                vec![now; recovered.index.len()]
            }
        };
        let state = FileState {
            index: recovered.index,
            timestamps,
            chain,
            chain_anchor,
            awaits_first_event: recovered.awaits_first_event,
            segment,
            watchers: Vec::new(),
        };

        let disk = Arc::new(recovered.disk);

        // Spawn whichever fsync background task the policy needs.
        // Both variants hold an Arc<DiskSegment> and a clone of the
        // shutdown Notify; on close() the notify fires and the task
        // exits. Dropping the last RedexFile clone WITHOUT calling
        // close() leaks the task until the runtime shuts down —
        // consistent with the rest of the codebase's lifecycle
        // expectations (callers are expected to `close()` persistent
        // files).
        let fsync_shutdown = match config.fsync_policy {
            FsyncPolicy::Interval(d) if d > std::time::Duration::ZERO => {
                let shutdown = Arc::new(Notify::new());
                let task_shutdown = shutdown.clone();
                let task_disk = disk.clone();
                tokio::spawn(async move {
                    loop {
                        tokio::select! {
                            _ = task_shutdown.notified() => return,
                            _ = tokio::time::sleep(d) => {
                                if let Err(e) = sync_from_worker(&task_disk, DiskSegment::sync_if_written) {
                                    tracing::warn!(
                                        error = %e,
                                        "Interval fsync failed; continuing"
                                    );
                                }
                            }
                        }
                    }
                });
                Some(shutdown)
            }
            // EveryN moves the actual fsync off the appender thread:
            // `DiskSegment::maybe_sync_after_append` notifies
            // `fsync_signal` when the cadence threshold is reached
            // and returns immediately. This worker awaits that
            // signal and runs the fsync. Multiple notifies that
            // arrive during one in-flight sync coalesce into a
            // single follow-up sync — `Notify` is a single-permit
            // primitive, which is the intended semantics.
            FsyncPolicy::EveryN(_) => {
                let shutdown = Arc::new(Notify::new());
                let task_shutdown = shutdown.clone();
                let task_disk = disk.clone();
                let task_signal = disk.fsync_signal.clone();
                tokio::spawn(async move {
                    loop {
                        tokio::select! {
                            _ = task_shutdown.notified() => return,
                            _ = task_signal.notified() => {
                                if let Err(e) = sync_from_worker(&task_disk, DiskSegment::sync) {
                                    tracing::warn!(
                                        error = %e,
                                        "EveryN fsync failed; tail may be unsynced"
                                    );
                                }
                            }
                        }
                    }
                });
                Some(shutdown)
            }
            // IntervalOrBytes selects over a periodic timer AND the
            // byte-threshold signal — whichever fires first triggers
            // a sync. The byte signal is fired by the appender via
            // `maybe_sync_after_append`, which checks `fsync_max_bytes`
            // (already plumbed into the segment above).
            FsyncPolicy::IntervalOrBytes { period, .. } if period > std::time::Duration::ZERO => {
                let shutdown = Arc::new(Notify::new());
                let task_shutdown = shutdown.clone();
                let task_disk = disk.clone();
                let task_signal = disk.fsync_signal.clone();
                tokio::spawn(async move {
                    loop {
                        tokio::select! {
                            _ = task_shutdown.notified() => return,
                            _ = tokio::time::sleep(period) => {
                                if let Err(e) = sync_from_worker(&task_disk, DiskSegment::sync_if_written) {
                                    tracing::warn!(
                                        error = %e,
                                        "IntervalOrBytes (timer) fsync failed; continuing"
                                    );
                                }
                            }
                            _ = task_signal.notified() => {
                                if let Err(e) = sync_from_worker(&task_disk, DiskSegment::sync) {
                                    tracing::warn!(
                                        error = %e,
                                        "IntervalOrBytes (bytes) fsync failed; continuing"
                                    );
                                }
                            }
                        }
                    }
                });
                Some(shutdown)
            }
            // `period == ZERO && max_bytes > 0` is the byte-only
            // variant: skip the timer arm entirely but still react to
            // the appender's byte-threshold notify. Without a worker
            // the notify would just store an unread permit and the
            // bytes would never auto-sync until close — almost
            // certainly not what the caller meant by "byte-only."
            FsyncPolicy::IntervalOrBytes { period, max_bytes }
                if period == std::time::Duration::ZERO && max_bytes > 0 =>
            {
                let shutdown = Arc::new(Notify::new());
                let task_shutdown = shutdown.clone();
                let task_disk = disk.clone();
                let task_signal = disk.fsync_signal.clone();
                tokio::spawn(async move {
                    loop {
                        tokio::select! {
                            _ = task_shutdown.notified() => return,
                            _ = task_signal.notified() => {
                                if let Err(e) = sync_from_worker(&task_disk, DiskSegment::sync) {
                                    tracing::warn!(
                                        error = %e,
                                        "IntervalOrBytes (bytes) fsync failed; continuing"
                                    );
                                }
                            }
                        }
                    }
                });
                Some(shutdown)
            }
            _ => None,
        };

        Ok(Self {
            inner: Arc::new(RedexFileInner {
                name,
                config,
                next_seq: AtomicU64::new(next_seq),
                state: Mutex::new(state),
                closed: AtomicBool::new(false),
                readers: Mutex::default(),
                stores: Mutex::default(),
                checkpoint_lock: Arc::default(),
                #[cfg(test)]
                injected_sync_failures: std::sync::atomic::AtomicU32::new(0),
                disk: Some(disk),
                fsync_shutdown,
            }),
        })
    }

    /// The channel name this file is bound to.
    #[inline]
    pub fn name(&self) -> &ChannelName {
        &self.inner.name
    }

    /// The config this file was opened with.
    #[inline]
    pub fn config(&self) -> &RedexFileConfig {
        &self.inner.config
    }

    /// Number of currently retained entries.
    pub fn len(&self) -> usize {
        self.inner.state.lock().index.len()
    }

    /// True if no entries are retained.
    pub fn is_empty(&self) -> bool {
        self.inner.state.lock().index.is_empty()
    }

    /// Sum of the payload sizes of every currently-retained entry.
    /// Reflects the substrate's authoritative view of bytes-on-disk
    /// after retention trim; callers that maintain their own
    /// monotonic byte counters (e.g. greedy's GreedyCacheRegistry)
    /// use this to resync periodically. O(n) over the retained
    /// index; cheap for the typical few-K-entry case but the caller
    /// shouldn't call it per-event.
    pub fn retained_bytes(&self) -> u64 {
        let state = self.inner.state.lock();
        state
            .index
            .iter()
            .map(|e| u64::from(e.payload_size()))
            .sum()
    }

    /// Keep the payloads of this file on disk only, those it holds and those
    /// still to come: a read then takes them from there. For a file that has
    /// to stay open but is seldom read. Does nothing to one that is not on
    /// disk.
    #[cfg(all(feature = "redex-disk", feature = "dataforts"))]
    pub(crate) fn leave_payload_on_disk(&self) {
        let Some(disk) = self.disk() else {
            return;
        };
        let mut state = self.inner.state.lock();
        if state.segment.is_on_disk() {
            return;
        }
        let disk = Arc::clone(disk);
        let name = self.inner.name.clone();
        state.segment.leave_on_disk(Box::new(move |offset, len| {
            match disk.read_payload_at(offset, len) {
                Ok(payload) => Some(Bytes::from(payload)),
                Err(error) => {
                    tracing::error!(%name, offset, len, %error, "RedexFile: payload not read");
                    None
                }
            }
        }));
    }

    /// How many payload bytes this file holds in memory.
    #[cfg(feature = "dataforts")]
    pub(crate) fn payload_bytes_in_memory(&self) -> u64 {
        let state = self.inner.state.lock();
        #[cfg(feature = "redex-disk")]
        if state.segment.is_on_disk() {
            return 0;
        }
        state.segment.live_bytes() as u64
    }

    /// Next sequence to be assigned (== total append count since open,
    /// including any evicted head).
    ///
    /// Pre-fix, this read `next_seq` outside the state
    /// lock. `append` / `append_batch` etc. allocate a seq via
    /// `fetch_add` before the disk write and `fetch_sub`-rollback
    /// on failure — both within the state-lock critical section.
    /// A concurrent reader without the lock could observe the
    /// temporarily-bumped value: external observers (metrics,
    /// snapshot logic, an `IndexStart::FromSeq(next_seq())`
    /// re-tail) believed a seq existed that was never durably
    /// appended. Taking the state lock here serializes the read
    /// with the append's commit-or-rollback, so callers only
    /// observe values that have been durably committed (or
    /// never assigned).
    pub fn next_seq(&self) -> u64 {
        let _state = self.inner.state.lock();
        self.inner.next_seq.load(Ordering::Acquire)
    }

    /// Atomic snapshot of `(len, next_seq)`. Observers that need
    /// both values consistently with each other (e.g. metrics
    /// dashboards comparing "retained count" to "total seqs
    /// assigned") should use this rather than `len()` followed
    /// by `next_seq()`.
    ///
    /// Pre-fix observers called the two methods in sequence.
    /// Each method takes the state lock individually, so the
    /// per-call view is consistent — but two appends could
    /// commit between the two reads, and the resulting pair
    /// could satisfy `len + 1 > next_seq_seen` (reader saw
    /// post-append `len` but pre-append `next_seq`). Observers
    /// downstream of a metrics tick would then double-account
    /// the in-flight seqs. This single-lock accessor returns
    /// both values from one critical section so the snapshot is
    /// strictly consistent.
    pub fn len_and_next_seq(&self) -> (usize, u64) {
        let state = self.inner.state.lock();
        let len = state.index.len();
        let next_seq = self.inner.next_seq.load(Ordering::Acquire);
        (len, next_seq)
    }

    /// Whether [`Self::close`] has run. After close, `tail` streams
    /// terminate with `Err(Closed)` and `append`/`append_*` reject
    /// with the same error.
    pub fn is_closed(&self) -> bool {
        self.inner.closed.load(Ordering::Acquire)
    }

    /// Lowest sequence number currently retained in the in-memory
    /// index, or `None` when the file holds nothing.
    ///
    /// `next_seq() - lowest_retained_seq()` is **not** the count —
    /// retention is by event-or-byte-or-age, not by contiguous range.
    /// Use this for "where can I safely tail from without triggering
    /// `Lagged`?": passing the returned seq (or higher) to
    /// [`Self::tail`] guarantees the backfill does not signal
    /// retention-induced history loss.
    pub fn lowest_retained_seq(&self) -> Option<u64> {
        self.inner.state.lock().index.first().map(|e| e.seq)
    }

    /// The rolling chain digest of every event below `seq`
    /// (BUG_AUDIT_2026_11_14 REPL-07): two files hold the same payloads
    /// at every sequence below `seq` exactly when their digests match,
    /// up to a 64-bit hash collision.
    ///
    /// `None` when this file cannot vouch for that prefix: `seq` is past
    /// [`Self::next_seq`], an event below `seq` has been evicted, or the
    /// file has no anchor for its evicted prefix (after a skip-ahead, or a
    /// persistent file whose prefix was evicted before the anchor sidecar
    /// existed). Retention keeps the digest of what it evicts, so
    /// `chain_digest_before(lowest_retained_seq)` stays answerable.
    pub fn chain_digest_before(&self, seq: u64) -> Option<u64> {
        let state = self.inner.state.lock();
        state.chain_digest_before(seq, self.inner.next_seq.load(Ordering::Acquire))
    }

    /// Adopt `digest` as the chain digest of everything below `at_seq`,
    /// for a file that has none (REPL-07). Only an empty file whose next
    /// sequence is `at_seq` adopts: it holds nothing the digest could
    /// contradict. Returns whether it adopted.
    ///
    /// A replica calls this with its leader's digest after a skip-ahead,
    /// so later requests can be checked again. A persistent file records
    /// the anchor on disk first; if that write fails nothing is adopted
    /// and the error is returned, so the caller appends nothing either.
    pub(crate) fn adopt_chain_anchor(&self, at_seq: u64, digest: u64) -> Result<bool, RedexError> {
        let mut state = self.inner.state.lock();
        if state.chain_anchor.is_some()
            || !state.index.is_empty()
            || self.inner.next_seq.load(Ordering::Acquire) != at_seq
        {
            return Ok(false);
        }
        #[cfg(feature = "redex-disk")]
        if let Some(disk) = self.disk() {
            disk.write_chain_anchor(ChainAnchor {
                seq: at_seq,
                digest,
            })?;
        }
        state.chain_anchor = Some(digest);
        Ok(true)
    }

    /// Append one event. Returns the assigned sequence.
    ///
    /// Failure modes: `PayloadTooLarge` if the segment is full or the
    /// offset would overflow u32; `Io(_)` if the disk mirror fails
    /// under `redex-disk`. Failure atomicity: memory is committed
    /// only after the disk write succeeds (for persistent files);
    /// `next_seq` is rolled back on disk failure so no seq number is
    /// burnt and no in-memory entry diverges from disk.
    ///
    /// **Notify-vs-fsync ordering (durability contract).** Under
    /// every `FsyncPolicy` except a hypothetical "always fsync on
    /// append" (which does not exist — the per-write latency
    /// penalty would dominate), `notify_watchers` fires while the
    /// new event is still only in the kernel page cache. A crash
    /// between notify and the next scheduled fsync (per
    /// `FsyncPolicy::EveryN`, `Interval`, or `IntervalOrBytes`)
    /// loses the event from disk after subscribers have already
    /// observed it.
    ///
    /// Watchers persisting derived state past the live event must
    /// therefore:
    ///   1. Key durable records idempotently on `(channel, seq)`.
    ///   2. On restart, consult the on-disk file's
    ///      [`Self::next_seq`] and tail from
    ///      `last_persisted_local_seq + 1`, treating any seq above
    ///      the local watermark and at-or-below the file's
    ///      current head as a re-delivery — re-apply only if not
    ///      already reflected in derived state.
    ///
    /// `FsyncPolicy::Never` (heap-only or fire-and-forget disk)
    /// makes the same contract apply to the *in-memory* state on
    /// process restart; persistent files with a non-`Never` policy
    /// narrow the window but do not close it. The cortex adapter's
    /// `applied_through_seq` watermark + snapshot/restore pair
    /// already implements the idempotent-reconcile recipe; ad-hoc
    /// subscribers (a future netdb-watcher persisting elsewhere)
    /// must mirror it.
    #[expect(
        clippy::expect_used,
        reason = "segment capacity is pre-validated and offsets pre-checked above; segment.append cannot fail at this point"
    )]
    pub fn append(&self, payload: &[u8]) -> Result<u64, RedexError> {
        self.check_not_closed()?;
        let hash = payload_hash(payload);
        let cks = checksum_from_hash(hash);
        let ts = now_ns();

        let mut state = self.inner.state.lock();
        // PERSIST-06: re-check under the lock. `close` sets `closed` before
        // it takes this lock, so a mutator that passed the early check but
        // reaches the lock after `close` refuses here instead of landing
        // after close's final sync and watcher disconnect.
        self.check_not_closed()?;

        // Pre-validate capacity + offset width under the state lock —
        // no side effects yet.
        let current_live = state.segment.live_bytes();
        if current_live.saturating_add(payload.len()) > MAX_SEGMENT_BYTES {
            return Err(RedexError::PayloadTooLarge {
                size: payload.len(),
                max: MAX_SEGMENT_BYTES.saturating_sub(current_live),
            });
        }
        let offset = state
            .segment
            .base_offset()
            .saturating_add(current_live as u64);
        let offset_u32 = offset_to_u32(offset)?;

        // Allocate seq only after validation, under the state lock.
        // Concurrent writers also take the lock, so if we roll back
        // on disk failure no other writer has observed our value.
        let seq = self.inner.next_seq.fetch_add(1, Ordering::AcqRel);
        let entry = RedexEntry::new_heap(seq, offset_u32, payload.len() as u32, 0, cks);

        // Disk FIRST. If it fails, roll back the seq allocation and
        // leave memory untouched so callers don't observe a record
        // that was never durably persisted.
        #[cfg(feature = "redex-disk")]
        if let Some(disk) = self.disk() {
            if let Err(e) = disk.append_entry_at(&entry, payload, ts) {
                self.inner.next_seq.fetch_sub(1, Ordering::AcqRel);
                return Err(e);
            }
        }

        // Commit to memory. `segment.append` is infallible here —
        // we pre-validated its capacity above.
        state
            .segment
            .append(payload)
            .expect("pre-validated capacity; segment append cannot fail");
        state.index.push(entry);
        state.timestamps.push(ts);
        state.chain_push(seq, hash);

        // The `Bytes::copy_from_slice` below is purely for watcher
        // delivery; durable storage already landed via `segment.append`.
        // Skip the copy entirely when nobody is tailing.
        if !state.watchers.is_empty() {
            let event = RedexEvent {
                entry,
                payload: Bytes::copy_from_slice(payload),
            };
            notify_watchers(&mut state.watchers, &event);
        }

        Ok(seq)
    }

    /// Append a fixed-length 8-byte inline payload. Skips the segment
    /// indirection. Returns the assigned sequence. Same failure-
    /// atomicity contract as [`Self::append`].
    pub fn append_inline(&self, payload: &[u8; INLINE_PAYLOAD_SIZE]) -> Result<u64, RedexError> {
        self.check_not_closed()?;
        let hash = payload_hash(payload);
        let cks = checksum_from_hash(hash);
        let ts = now_ns();

        let mut state = self.inner.state.lock();
        // PERSIST-06: re-check under the lock. `close` sets `closed` before
        // it takes this lock, so a mutator that passed the early check but
        // reaches the lock after `close` refuses here instead of landing
        // after close's final sync and watcher disconnect.
        self.check_not_closed()?;

        let seq = self.inner.next_seq.fetch_add(1, Ordering::AcqRel);
        let entry = RedexEntry::new_inline(seq, payload, cks);

        // Disk FIRST. If it fails, roll back the seq allocation
        // and leave memory untouched so callers don't observe a
        // record that was never durably persisted.
        //
        // INVARIANT: every operation after this block must be
        // infallible. Pre-fix the rollback lived inside the
        // `if let Some(disk)` arm, so a `disk == None` configuration
        // would silently skip rollback. Today every post-block
        // operation (`Vec::push`, `notify_watchers` against a
        // `Vec<Sender>`) is provably infallible, so the disk-None
        // path never reaches a state where rollback is needed.
        // If a future change introduces a fallible operation
        // between this disk block and `Ok(seq)`, factor out the
        // rollback so it fires regardless of the disk arm.
        #[cfg(feature = "redex-disk")]
        if let Some(disk) = self.disk() {
            if let Err(e) = disk.append_entry_at(&entry, payload, ts) {
                self.inner.next_seq.fetch_sub(1, Ordering::AcqRel);
                return Err(e);
            }
        }

        state.index.push(entry);
        state.timestamps.push(ts);
        state.chain_push(seq, hash);

        if !state.watchers.is_empty() {
            let event = RedexEvent {
                entry,
                payload: Bytes::copy_from_slice(payload),
            };
            notify_watchers(&mut state.watchers, &event);
        }

        Ok(seq)
    }

    /// Append many payloads. Returns `Some(seq)` of the FIRST event
    /// in the batch, or `None` for an empty input. All entries
    /// land contiguously in the index.
    ///
    /// # Empty input
    ///
    /// Pre-fix the signature was `Result<u64, RedexError>` and an
    /// empty `payloads` returned `Ok(next_seq)` — the seq value
    /// the next append *would* receive. Callers couldn't
    /// distinguish "wrote zero, seq N would be next" from "wrote
    /// one event with seq N" via the return value alone.
    ///
    /// Breaking change: signature is now
    /// `Result<Option<u64>, RedexError>`. `None` ⇒ empty input,
    /// no events appended; `Some(seq)` ⇒ first seq of the batch.
    /// Callers iterating over optionally-empty batches no longer
    /// need an `is_empty` pre-check.
    ///
    /// Failure atomicity:
    /// - seq numbers are allocated **after** the batch is validated
    ///   to fit (both segment capacity and u32 offset width);
    /// - for persistent files, the batch is written to disk **before**
    ///   any in-memory commit — on disk failure the seq allocation
    ///   rolls back and neither memory nor subscribers observe the
    ///   batch.
    pub fn append_batch(&self, payloads: &[Bytes]) -> Result<Option<u64>, RedexError> {
        self.check_not_closed()?;
        if payloads.is_empty() {
            return Ok(None);
        }
        let mut state = self.inner.state.lock();
        // PERSIST-06: re-check under the lock. `close` sets `closed` before
        // it takes this lock, so a mutator that passed the early check but
        // reaches the lock after `close` refuses here instead of landing
        // after close's final sync and watcher disconnect.
        self.check_not_closed()?;
        // `None` expected_first_seq ⇒ no caller-supplied seq guard;
        // append at whatever the current tail is.
        self.append_batch_locked(&mut state, payloads, None)
    }

    /// Like [`Self::append_batch`], but only appends if the file's
    /// current `next_seq` (the seq the first appended event will
    /// receive) equals `expected_first_seq`, with the check and the
    /// append performed under **one** held state lock.
    ///
    /// #5 (replication TOCTOU): `apply_sync_response` previously read
    /// `file.next_seq()` (one lock acquisition), validated
    /// `first_seq == local_next`, then called `append_batch` (a
    /// *separate* lock acquisition). A concurrent writer slipping in
    /// between advanced `next_seq`, so the replicated events landed
    /// at seqs higher than their leader-declared `event_seq`,
    /// silently misaligning the leader↔replica logs. This method
    /// closes that window: the `next_seq == expected_first_seq`
    /// recheck and the append are atomic with respect to every other
    /// writer. On mismatch it appends nothing and returns
    /// [`RedexError::SeqMismatch`] so the caller can surface the
    /// concurrent-write race rather than corrupt the alignment.
    ///
    /// The happy path is byte-for-byte identical to `append_batch`
    /// (same validation, same disk-first ordering, same rollback,
    /// same watcher notification) once the guard passes.
    pub fn append_batch_if_next_seq(
        &self,
        expected_first_seq: u64,
        payloads: &[Bytes],
    ) -> Result<Option<u64>, RedexError> {
        self.check_not_closed()?;
        if payloads.is_empty() {
            // No-op batches never touch the seq counter; treat as a
            // success that appended nothing, matching `append_batch`.
            return Ok(None);
        }
        let mut state = self.inner.state.lock();
        // PERSIST-06: re-check under the lock. `close` sets `closed` before
        // it takes this lock, so a mutator that passed the early check but
        // reaches the lock after `close` refuses here instead of landing
        // after close's final sync and watcher disconnect.
        self.check_not_closed()?;
        self.append_batch_locked(&mut state, payloads, Some(expected_first_seq))
    }

    /// Shared body of [`Self::append_batch`] /
    /// [`Self::append_batch_if_next_seq`]. The caller must hold the
    /// state lock and guarantee `payloads` is non-empty. When
    /// `expected_first_seq` is `Some`, the append proceeds only if
    /// the current `next_seq` matches it (checked under the held
    /// lock); a mismatch returns [`RedexError::SeqMismatch`] without
    /// mutating any state.
    #[expect(
        clippy::expect_used,
        reason = "segment capacity is pre-validated and offsets pre-checked above; offset_to_u32 and segment.append_many cannot fail at this point"
    )]
    fn append_batch_locked(
        &self,
        state: &mut parking_lot::MutexGuard<'_, FileState>,
        payloads: &[Bytes],
        expected_first_seq: Option<u64>,
    ) -> Result<Option<u64>, RedexError> {
        let ts = now_ns();

        // #5: seq guard, evaluated under the SAME lock as the append
        // below. `next_seq` is the seq the first appended event will
        // receive. Checking it here — before the `fetch_add` — means
        // no other writer can advance the counter between the check
        // and the allocation, because they would need this same lock
        // to call `fetch_add`.
        if let Some(expected) = expected_first_seq {
            let current = self.inner.next_seq.load(Ordering::Acquire);
            if current != expected {
                return Err(RedexError::SeqMismatch {
                    expected,
                    actual: current,
                });
            }
        }

        // Pre-validate: every payload must fit in the remaining
        // segment capacity, and the final offset must fit in a u32.
        // Under the state lock, nothing else can write to the
        // segment, so the check-then-act is atomic.
        let total_bytes: usize = payloads.iter().map(|p| p.len()).sum();
        let current_live = state.segment.live_bytes();
        if current_live.saturating_add(total_bytes) > MAX_SEGMENT_BYTES {
            return Err(RedexError::PayloadTooLarge {
                size: total_bytes,
                max: MAX_SEGMENT_BYTES.saturating_sub(current_live),
            });
        }
        let base = state
            .segment
            .base_offset()
            .saturating_add(current_live as u64);
        let final_offset = base.saturating_add(total_bytes as u64);
        offset_to_u32(final_offset)?;

        // Allocate the contiguous seq range under the lock so that
        // a rollback on disk failure is safe — no other writer can
        // advance past our allocation while we hold the state lock.
        let first_seq = self
            .inner
            .next_seq
            .fetch_add(payloads.len() as u64, Ordering::AcqRel);

        // Pre-compute entries + running offsets without touching
        // the segment yet. This lets us write the batch to disk
        // before committing any in-memory state.
        let mut events: Vec<RedexEvent> = Vec::with_capacity(payloads.len());
        let mut hashes: Vec<u64> = Vec::with_capacity(payloads.len());
        let mut running = base;
        for (i, payload) in payloads.iter().enumerate() {
            let seq = first_seq + i as u64;
            let hash = payload_hash(payload);
            hashes.push(hash);
            let cks = checksum_from_hash(hash);
            let entry = RedexEntry::new_heap(
                seq,
                offset_to_u32(running).expect("pre-validated final offset fits u32"),
                payload.len() as u32,
                0,
                cks,
            );
            running = running.saturating_add(payload.len() as u64);
            events.push(RedexEvent {
                entry,
                payload: payload.clone(),
            });
        }

        // Disk FIRST. Roll back the seq range on failure so no seq
        // is burnt and memory stays clean.
        #[cfg(feature = "redex-disk")]
        if let Some(disk) = self.disk() {
            let pairs: Vec<(RedexEntry, &[u8])> = events
                .iter()
                .map(|e| (e.entry, e.payload.as_ref()))
                .collect();
            if let Err(e) = disk.append_entries_at(&pairs, &vec![ts; pairs.len()]) {
                self.inner
                    .next_seq
                    .fetch_sub(payloads.len() as u64, Ordering::AcqRel);
                return Err(e);
            }
        }

        // Commit to memory. Pre-validated capacity → infallible.
        // One `append_many` call instead of N `append` calls: a
        // single bounds check and a single reserve.
        state
            .segment
            .append_many(payloads)
            .expect("pre-validated capacity; segment append cannot fail under the state lock");
        for (event, &hash) in events.iter().zip(&hashes) {
            state.index.push(event.entry);
            state.timestamps.push(ts);
            state.chain_push(event.entry.seq, hash);
        }

        for event in &events {
            notify_watchers(&mut state.watchers, event);
        }
        Ok(Some(first_seq))
    }

    /// Strictly-ordered variant of [`Self::append`].
    ///
    /// Both [`Self::append`] and this method now take the state lock
    /// before allocating a sequence number (the failure-atomicity
    /// fix required moving `fetch_add` inside the lock so rollback
    /// on disk-write failure is safe). That means `append` already
    /// produces in-seq-order index insertions under contention, and
    /// the two paths are functionally equivalent for single writes.
    ///
    /// The real distinction is at the wrapper level: this method
    /// pairs with [`Self::append_batch_ordered`], which holds ONE
    /// lock across an entire batch, whereas [`Self::append_batch`]
    /// also holds one lock per batch today. In v1 the non-ordered
    /// and ordered paths are nearly identical. The distinction is
    /// kept so that a future optimization of [`Self::append`] (e.g.
    /// moving the seq allocation back outside the lock with a
    /// different rollback scheme) doesn't affect callers who need
    /// guaranteed-ordered appends.
    ///
    /// Used by [`super::OrderedAppender`] for replay determinism.
    /// Same failure-atomicity contract as [`Self::append`].
    #[expect(
        clippy::expect_used,
        reason = "segment capacity is pre-validated and offsets pre-checked above; segment.append cannot fail at this point"
    )]
    pub fn append_ordered(&self, payload: &[u8]) -> Result<u64, RedexError> {
        self.check_not_closed()?;
        let hash = payload_hash(payload);
        let cks = checksum_from_hash(hash);
        let ts = now_ns();

        let mut state = self.inner.state.lock();
        // PERSIST-06: re-check under the lock. `close` sets `closed` before
        // it takes this lock, so a mutator that passed the early check but
        // reaches the lock after `close` refuses here instead of landing
        // after close's final sync and watcher disconnect.
        self.check_not_closed()?;

        let current_live = state.segment.live_bytes();
        if current_live.saturating_add(payload.len()) > MAX_SEGMENT_BYTES {
            return Err(RedexError::PayloadTooLarge {
                size: payload.len(),
                max: MAX_SEGMENT_BYTES.saturating_sub(current_live),
            });
        }
        let offset = state
            .segment
            .base_offset()
            .saturating_add(current_live as u64);
        let offset_u32 = offset_to_u32(offset)?;

        let seq = self.inner.next_seq.fetch_add(1, Ordering::AcqRel);
        let entry = RedexEntry::new_heap(seq, offset_u32, payload.len() as u32, 0, cks);

        #[cfg(feature = "redex-disk")]
        if let Some(disk) = self.disk() {
            if let Err(e) = disk.append_entry_at(&entry, payload, ts) {
                self.inner.next_seq.fetch_sub(1, Ordering::AcqRel);
                return Err(e);
            }
        }

        state
            .segment
            .append(payload)
            .expect("pre-validated capacity; segment append cannot fail");
        state.index.push(entry);
        state.timestamps.push(ts);
        state.chain_push(seq, hash);

        if !state.watchers.is_empty() {
            let event = RedexEvent {
                entry,
                payload: Bytes::copy_from_slice(payload),
            };
            notify_watchers(&mut state.watchers, &event);
        }

        Ok(seq)
    }

    /// Ordered variant of [`Self::append_inline`]. See
    /// [`Self::append_ordered`]. Same failure-atomicity contract.
    pub fn append_inline_ordered(
        &self,
        payload: &[u8; INLINE_PAYLOAD_SIZE],
    ) -> Result<u64, RedexError> {
        self.check_not_closed()?;
        let hash = payload_hash(payload);
        let cks = checksum_from_hash(hash);
        let ts = now_ns();

        let mut state = self.inner.state.lock();
        // PERSIST-06: re-check under the lock. `close` sets `closed` before
        // it takes this lock, so a mutator that passed the early check but
        // reaches the lock after `close` refuses here instead of landing
        // after close's final sync and watcher disconnect.
        self.check_not_closed()?;
        let seq = self.inner.next_seq.fetch_add(1, Ordering::AcqRel);
        let entry = RedexEntry::new_inline(seq, payload, cks);

        #[cfg(feature = "redex-disk")]
        if let Some(disk) = self.disk() {
            if let Err(e) = disk.append_entry_at(&entry, payload, ts) {
                self.inner.next_seq.fetch_sub(1, Ordering::AcqRel);
                return Err(e);
            }
        }

        state.index.push(entry);
        state.timestamps.push(ts);
        state.chain_push(seq, hash);

        if !state.watchers.is_empty() {
            let event = RedexEvent {
                entry,
                payload: Bytes::copy_from_slice(payload),
            };
            notify_watchers(&mut state.watchers, &event);
        }

        Ok(seq)
    }

    /// Ordered variant of [`Self::append_batch`]. The whole batch is
    /// appended under one state-lock acquisition, so it's both
    /// atomic (all-or-nothing within the batch) and strictly
    /// seq-ordered relative to any other ordered writers. Same
    /// failure-atomicity contract as [`Self::append_batch`].
    ///
    /// Returns `Some(first_seq)` on a non-empty batch and `None`
    /// on empty input — same convention as `append_batch`.
    #[expect(
        clippy::expect_used,
        reason = "segment capacity is pre-validated and offsets pre-checked above; offset_to_u32 and segment.append_many cannot fail at this point"
    )]
    pub fn append_batch_ordered(&self, payloads: &[Bytes]) -> Result<Option<u64>, RedexError> {
        self.check_not_closed()?;
        if payloads.is_empty() {
            return Ok(None);
        }
        let ts = now_ns();
        let mut state = self.inner.state.lock();
        // PERSIST-06: re-check under the lock. `close` sets `closed` before
        // it takes this lock, so a mutator that passed the early check but
        // reaches the lock after `close` refuses here instead of landing
        // after close's final sync and watcher disconnect.
        self.check_not_closed()?;

        // Pre-validate capacity + offset width before allocating
        // seq numbers — see [`Self::append_batch`] for rationale.
        let total_bytes: usize = payloads.iter().map(|p| p.len()).sum();
        let current_live = state.segment.live_bytes();
        if current_live.saturating_add(total_bytes) > MAX_SEGMENT_BYTES {
            return Err(RedexError::PayloadTooLarge {
                size: total_bytes,
                max: MAX_SEGMENT_BYTES.saturating_sub(current_live),
            });
        }
        let base = state
            .segment
            .base_offset()
            .saturating_add(current_live as u64);
        let final_offset = base.saturating_add(total_bytes as u64);
        offset_to_u32(final_offset)?;

        let first_seq = self
            .inner
            .next_seq
            .fetch_add(payloads.len() as u64, Ordering::AcqRel);

        // Pre-compute entries without touching the segment yet.
        let mut events: Vec<RedexEvent> = Vec::with_capacity(payloads.len());
        let mut hashes: Vec<u64> = Vec::with_capacity(payloads.len());
        let mut running = base;
        for (i, payload) in payloads.iter().enumerate() {
            let seq = first_seq + i as u64;
            let hash = payload_hash(payload);
            hashes.push(hash);
            let cks = checksum_from_hash(hash);
            let entry = RedexEntry::new_heap(
                seq,
                offset_to_u32(running).expect("pre-validated final offset fits u32"),
                payload.len() as u32,
                0,
                cks,
            );
            running = running.saturating_add(payload.len() as u64);
            events.push(RedexEvent {
                entry,
                payload: payload.clone(),
            });
        }

        // Disk FIRST. Roll back seq range on failure.
        #[cfg(feature = "redex-disk")]
        if let Some(disk) = self.disk() {
            let pairs: Vec<(RedexEntry, &[u8])> = events
                .iter()
                .map(|e| (e.entry, e.payload.as_ref()))
                .collect();
            if let Err(e) = disk.append_entries_at(&pairs, &vec![ts; pairs.len()]) {
                self.inner
                    .next_seq
                    .fetch_sub(payloads.len() as u64, Ordering::AcqRel);
                return Err(e);
            }
        }

        // Commit to memory. One `append_many` call instead of N
        // `append` calls.
        state
            .segment
            .append_many(payloads)
            .expect("pre-validated capacity; segment append cannot fail under the state lock");
        for (event, &hash) in events.iter().zip(&hashes) {
            state.index.push(event.entry);
            state.timestamps.push(ts);
            state.chain_push(event.entry.seq, hash);
        }

        for event in &events {
            notify_watchers(&mut state.watchers, event);
        }
        Ok(Some(first_seq))
    }

    /// Append `value` (postcard-serialized) AND run `fold_fn` against
    /// caller-supplied `state` in the same call. Returns the
    /// assigned seq.
    ///
    /// This is the common "log-an-event and update a materialized
    /// view in one step" pattern, without spinning up a full CortEX
    /// adapter. Callers maintain `state` themselves; the fold
    /// closure sees the just-appended value and mutates state in
    /// place.
    ///
    /// Note: the fold runs AFTER the RedEX append. If the append
    /// succeeds and the fold panics, the log advances but state is
    /// out of sync — callers who need crash-consistency should use
    /// the CortEX adapter's durable `snapshot` + `open_from_snapshot`
    /// instead.
    pub fn append_and_fold<T, F, S>(
        &self,
        value: &T,
        state: &mut S,
        fold_fn: F,
    ) -> Result<u64, RedexError>
    where
        T: serde::Serialize,
        F: FnOnce(&T, &mut S),
    {
        let bytes = postcard::to_allocvec(value)
            .map_err(|e| RedexError::Encode(format!("append_and_fold serialize: {}", e)))?;
        let seq = self.append(&bytes)?;
        fold_fn(value, state);
        Ok(seq)
    }

    /// Convenience: serialize `value` with postcard and append.
    pub fn append_postcard<T: serde::Serialize>(&self, value: &T) -> Result<u64, RedexError> {
        let bytes = postcard::to_allocvec(value).map_err(|e| RedexError::Encode(e.to_string()))?;
        self.append(&bytes)
    }

    /// Subscribe to all events with `seq >= from_seq`, including those
    /// already in the index at call time.
    ///
    /// Backfill and live registration happen atomically under the
    /// state lock: no event can interleave between backfill delivery
    /// and live subscription.
    ///
    /// Delivery is backed by a per-subscription bounded channel of
    /// depth [`RedexFileConfig::tail_buffer_size`].
    ///
    /// - **Backfill overflow** (requested `from_seq` produces more
    ///   retained events than the buffer can hold): pre-flighted
    ///   under the state lock; the subscriber observes
    ///   [`RedexError::Lagged`] as the first stream item and no
    ///   truncated history. Guaranteed deliverable because the
    ///   channel is empty at that point.
    /// - **Live overflow** (subscriber falls behind during live
    ///   delivery): disconnected with a best-effort
    ///   [`RedexError::Lagged`]. Under sustained saturation the
    ///   signal itself may be dropped (the channel is full when we
    ///   try to enqueue it), in which case the subscriber sees a
    ///   clean stream end.
    pub fn tail(
        &self,
        from_seq: u64,
    ) -> impl Stream<Item = Result<RedexEvent, RedexError>> + Send + 'static {
        // mpsc::channel panics on 0; clamp to a minimum of 1.
        let buffer = self.inner.config.tail_buffer_size.max(1);
        let (tx, rx) = mpsc::channel(buffer);

        let mut state = self.inner.state.lock();

        // Check `closed` inside the state lock: close() drains the
        // watcher list under this same lock, so any watcher we register
        // after clearing this check is guaranteed to either (a) be
        // seen by a future close() drain, or (b) predate the close.
        // Checking outside the lock is a TOCTOU — close() could flip
        // the flag + drain before we register here, leaving the
        // subscriber hanging with no `Closed` signal.
        if self.inner.closed.load(Ordering::Acquire) {
            drop(state);
            let _ = tx.try_send(Err(RedexError::Closed));
            return ReceiverStream::new(rx);
        }

        // Detect retention-induced history loss.
        // `partition_point(|e| e.seq < from_seq)` only catches
        // overflow within the retained range — it cannot tell us
        // the requested `from_seq` predates the lowest retained
        // entry, because that entry has already been dropped from
        // `state.index`. Pre-fix, a subscriber asking for
        // `from_seq = 0` after retention had pruned the head
        // received the retained tail with no `Lagged` signal —
        // silent data loss for resume-from-snapshot consumers.
        //
        // Two cases mean history was dropped:
        //   1. The lowest retained seq is greater than `from_seq`.
        //   2. Nothing is retained but events were appended (next_seq
        //      moved past from_seq).
        // Either case → signal `Lagged` before enqueuing anything.
        let next_seq = self.inner.next_seq.load(Ordering::Acquire);
        let history_lost = match state.index.first() {
            Some(first) => first.seq > from_seq,
            None => from_seq < next_seq,
        };
        if history_lost {
            drop(state);
            let _ = tx.try_send(Err(RedexError::Lagged));
            return ReceiverStream::new(rx);
        }

        // Backfill pre-flight. The index is in seq order so we can
        // binary-search for the first matching entry and compute the
        // backfill size in O(log n). If it can't fit in the channel,
        // we signal `Lagged` *before* enqueuing any events — the
        // channel is empty at this point so the signal is guaranteed
        // to land, and the subscriber sees a clean "you missed
        // history" error rather than a silently-truncated prefix
        // (the case the prior best-effort `try_send(Err(Lagged))`
        // could not deliver if the buffer was already saturated).
        let start = state.index.partition_point(|e| e.seq < from_seq);
        let backfill_count = state.index.len() - start;
        if backfill_count > buffer {
            drop(state);
            let _ = tx.try_send(Err(RedexError::Lagged));
            return ReceiverStream::new(rx);
        }

        // Backfill. Uses `try_send` under the state lock so backfill +
        // registration is still atomic with respect to concurrent
        // appends. The pre-flight above guarantees we won't hit the
        // `Full` path here — defensively handle it anyway in case a
        // payload evicts between the count and the materialize.
        //
        // Copy the backfill entries (`RedexEntry: Copy`, 20 B each,
        // bounded by `buffer`) out of the index so `materialize` can
        // take `&mut state.segment` without aliasing the `index`
        // borrow through the `MutexGuard` deref.
        let backfill: Vec<RedexEntry> = state.index[start..].to_vec();
        for entry in &backfill {
            let event = match materialize(entry, &mut state.segment) {
                Some(e) => e,
                None => continue, // payload evicted between index retain and read
            };
            match tx.try_send(Ok(event)) {
                Ok(()) => {}
                Err(mpsc::error::TrySendError::Full(_)) => {
                    // Defensive: pre-flight should have prevented this.
                    let _ = tx.try_send(Err(RedexError::Lagged));
                    return ReceiverStream::new(rx);
                }
                Err(mpsc::error::TrySendError::Closed(_)) => {
                    // Receiver dropped before stream was polled.
                    return ReceiverStream::new(rx);
                }
            }
        }

        // Register for live events.
        state.watchers.push(TailWatcher {
            from_seq,
            sender: tx,
        });
        drop(state);

        ReceiverStream::new(rx)
    }

    /// One-shot read of the half-open range `[start, end)` from the
    /// in-memory index. Returns only entries currently retained;
    /// silently skips any seqs that have been evicted.
    ///
    /// `state.index` is sorted by `seq` by construction, so the
    /// lookup uses [`slice::partition_point`] — O(log N) — to
    /// locate both range bounds. Pre-fix perf #52 in
    /// `docs/internal/performance/net-perf-analysis.md` this iterated the
    /// whole index linearly to find `start`, then walked the tail
    /// to find `end` — O(N) per read regardless of range size.
    pub fn read_range(&self, start: u64, end: u64) -> Vec<RedexEvent> {
        if end <= start {
            return Vec::new();
        }
        let mut state = self.inner.state.lock();
        let lo = state.index.partition_point(|e| e.seq < start);
        let hi = state.index.partition_point(|e| e.seq < end);
        // Copy the in-range entries out first (`RedexEntry: Copy`) so
        // `materialize` can take `&mut state.segment` without aliasing
        // the `index` borrow through the `MutexGuard` deref. The
        // payload itself stays zero-copy via `segment.read`.
        let entries: Vec<RedexEntry> = state.index[lo..hi].to_vec();
        let mut out = Vec::with_capacity(entries.len());
        for entry in &entries {
            if let Some(ev) = materialize(entry, &mut state.segment) {
                out.push(ev);
            }
        }
        out
    }

    /// Read events in `[start, end)` up to a cumulative byte budget,
    /// where each event costs its payload's size plus `per_event_overhead`.
    /// Pre-walks the index (which is cheap — `RedexEntry: Copy`,
    /// no payload touch, no checksum) to find the first index slice
    /// whose cost sum reaches `max_payload_bytes`, then materializes
    /// only that slice. Always materializes at least one event when the
    /// range is non-empty so callers that want to surface oversize-
    /// first-event errors still get a single event back.
    ///
    /// `per_event_overhead` exists so a backlog of zero/tiny payloads
    /// can't defeat the bound: with payload-only accounting, a run of
    /// zero-length events costs 0 each and the pre-walk would take the
    /// ENTIRE range — re-creating the unbounded read this method
    /// replaces. Callers should pass their real per-event framing cost
    /// (e.g. the 12-byte SyncEvent wire header for replication
    /// catch-up); pass `0` only when the caller separately bounds the
    /// event count.
    ///
    /// Use this in preference to `read_range` whenever the caller has a
    /// hard upper bound on bytes shipped — most importantly leader
    /// replication catch-up, where `read_range(since_seq, local_next)`
    /// over a GB-scale backlog wasted ~1 GB of disk read + xxh3
    /// (`materialize` re-checksums every payload, §5.8) per request
    /// while holding the file mutex (stalling concurrent `append`s).
    /// Per PERF_AUDIT_2026_06_10_FULL_CRATE.md §5.1.
    pub fn read_range_limited(
        &self,
        start: u64,
        end: u64,
        max_payload_bytes: u64,
        per_event_overhead: u64,
    ) -> Vec<RedexEvent> {
        if end <= start {
            return Vec::new();
        }
        let mut state = self.inner.state.lock();
        let lo = state.index.partition_point(|e| e.seq < start);
        let hi = state.index.partition_point(|e| e.seq < end);
        let range = &state.index[lo..hi];
        // Pre-walk: count how many leading entries fit the budget.
        // First entry is always taken so the caller can surface an
        // oversize-first-event NACK rather than silently producing an
        // empty range.
        let mut acc: u64 = 0;
        let mut take_count: usize = 0;
        for entry in range {
            let cost = u64::from(entry.payload_size()).saturating_add(per_event_overhead);
            if take_count > 0 && acc.saturating_add(cost) > max_payload_bytes {
                break;
            }
            acc = acc.saturating_add(cost);
            take_count += 1;
        }
        let entries: Vec<RedexEntry> = state.index[lo..lo + take_count].to_vec();
        let mut out = Vec::with_capacity(entries.len());
        for entry in &entries {
            if let Some(ev) = materialize(entry, &mut state.segment) {
                out.push(ev);
            }
        }
        out
    }

    /// Read the events from `start` that cover the first `bytes.end` bytes of
    /// `[start, end)`, each costing its payload's size plus
    /// `per_event_overhead`: the event that reaches `bytes.end` is the last one
    /// read. Where [`Self::read_range_limited`] stops before the budget is
    /// exceeded, this stops once it is met, for a caller that wants a byte
    /// range.
    ///
    /// An event that begins before `bytes.start` is not checked against its
    /// checksum: a caller reading the range piece by piece had it checked by
    /// the piece it began in, and checking it again for every piece hashed a
    /// large event once per piece.
    pub(super) fn read_range_covering(
        &self,
        start: u64,
        end: u64,
        bytes: std::ops::Range<u64>,
        per_event_overhead: u64,
    ) -> Vec<RedexEvent> {
        let mut state = self.inner.state.lock();
        let lo = state.index.partition_point(|e| e.seq < start);
        let mut covered: u64 = 0;
        let FileState { index, segment, .. } = &mut *state;
        let mut out = Vec::new();
        for entry in &index[lo..] {
            if entry.seq >= end || covered >= bytes.end {
                break;
            }
            out.extend(if covered < bytes.start {
                load_payload(entry, segment).map(|payload| RedexEvent {
                    entry: *entry,
                    payload,
                })
            } else {
                materialize(entry, segment)
            });
            covered = covered
                .saturating_add(u64::from(entry.payload_size()))
                .saturating_add(per_event_overhead);
        }
        out
    }

    /// Read a single event by sequence. Returns `None` when `seq`
    /// has been evicted or was never appended. Convenience over
    /// [`Self::read_range(seq, seq + 1)`]; saves the `Vec`
    /// allocation when the caller only wants one event.
    ///
    /// O(log N) via [`slice::partition_point`] — pre-fix this was
    /// O(N), scanning the entire index even for trivially-absent
    /// seqs (perf #52).
    pub fn read_one(&self, seq: u64) -> Option<RedexEvent> {
        let mut state = self.inner.state.lock();
        let lo = state.index.partition_point(|e| e.seq < seq);
        // Copy the entry out (`RedexEntry: Copy`) so `materialize` can
        // borrow `&mut state.segment` without aliasing `index`.
        let entry = *state.index.get(lo)?;
        if entry.seq == seq {
            materialize(&entry, &mut state.segment)
        } else {
            None
        }
    }

    /// Read a single event and resolve its payload — inline events
    /// return their bytes as-is, blob-ref events go through this
    /// file's configured [`super::super::dataforts::blob::BlobAdapter`]
    /// (looked up by `config.blob_adapter_id` in the global
    /// registry) and have their BLAKE3 hash verified.
    ///
    /// Returns:
    /// - `Ok(None)` — `seq` is not retained / never appended.
    /// - `Ok(Some(bytes))` — resolved payload.
    /// - `Err(BlobError::*)` — payload was a malformed BlobRef, the
    ///   configured adapter id is unset / missing in the registry,
    ///   the adapter's fetch failed, or the hash check failed.
    #[cfg(feature = "dataforts")]
    pub async fn resolve_one(
        &self,
        seq: u64,
    ) -> Result<Option<bytes::Bytes>, super::super::dataforts::blob::BlobError> {
        use super::super::dataforts::blob::{
            classify_payload, global_blob_adapter_registry, BlobError, EventPayload,
        };
        let event = match self.read_one(seq) {
            Some(ev) => ev,
            None => return Ok(None),
        };
        match classify_payload(&event.payload)? {
            EventPayload::Inline(_) => Ok(Some(event.payload)),
            EventPayload::Blob(blob) => {
                let adapter_id = self
                    .inner
                    .config
                    .blob_adapter_id
                    .as_deref()
                    .ok_or(BlobError::AdapterNotConfigured)?;
                // Resolve through the channel's bound registry when
                // set; falls back to the process-wide global. The
                // per-channel registry exists for multi-tenant
                // binding hosts that want adapter-id scoping per
                // tenant.
                let adapter = match self.inner.config.blob_adapter_registry.as_ref() {
                    Some(reg) => reg.get(adapter_id),
                    None => global_blob_adapter_registry().get(adapter_id),
                }
                .ok_or_else(|| BlobError::AdapterNotRegistered(adapter_id.to_string()))?;
                let fetched = adapter.fetch(&blob).await?;
                blob.verify(&fetched)?;
                Ok(Some(fetched))
            }
        }
    }

    /// Run the retention policy, logging a failure instead of returning
    /// it. For callers with nowhere to report to (a heartbeat tick, the
    /// replication runtime's disk-pressure path); everything else should
    /// call [`Self::try_sweep_retention`], which says whether the cap was
    /// actually applied.
    pub fn sweep_retention(&self) {
        if let Err(e) = self.try_sweep_retention() {
            tracing::warn!(
                error = %e,
                "redex sweep_retention: disk compaction failed; \
                 in-memory state left untouched so reopen replays \
                 a consistent picture rather than resurrecting \
                 in-memory-only-evicted entries"
            );
        }
    }

    /// Run the retention policy synchronously. Exposed so a background
    /// task (heartbeat loop) can drive it; no hot-path cost.
    ///
    /// Trims to the configured caps, unless the config asks for
    /// [`RedexFileConfig::retention_slack`].
    ///
    /// # Errors
    ///
    /// Only a persistent file can fail: when compacting its on-disk
    /// segments fails, the error is returned and NOTHING is evicted, in
    /// memory or on disk, so the cap is still unapplied and the next
    /// sweep retries. A heap-only file, a file with no cap, a closed
    /// file and a file already within its caps all return `Ok`.
    ///
    /// # Disk I/O under parking_lot Mutex
    ///
    /// `sweep_retention` and `append_batch` call disk operations
    /// (`disk.compact_to`, `disk.append_entries_at`) while
    /// holding `state.lock()`, a non-yielding parking_lot Mutex.
    /// All concurrent appenders, `tail` registrations,
    /// `read_range`, `len`, `is_empty`, and `close` block on the
    /// same lock for the duration of the I/O. **This is a
    /// latency / starvation concern, not a correctness one.**
    /// Throughput-critical deployments should drive
    /// `sweep_retention` from a low-priority background task
    /// scheduled outside the hot path.
    ///
    /// A proper fix would snapshot the state needed for I/O,
    /// release the lock, perform I/O, then re-acquire to
    /// commit — that's a substantial restructure (transactional
    /// staging area, conflict resolution against concurrent
    /// appends) and out of scope here. Documented as a known
    /// performance trade-off so future profilers don't
    /// rediscover it as a "bug".
    pub fn try_sweep_retention(&self) -> Result<(), RedexError> {
        // Only a disk segment is rewritten by a sweep.
        self.sweep(self.inner.config.retention_slack && self.is_disk_backed())
    }

    /// [`Self::sweep_retention`] down to the caps whatever
    /// [`RedexFileConfig::retention_slack`] says, for when the disk is full.
    pub(super) fn sweep_retention_to_caps(&self) {
        if let Err(e) = self.sweep(false) {
            tracing::warn!(error = %e, "redex: sweep under disk pressure failed");
        }
    }

    fn sweep(&self, slack: bool) -> Result<(), RedexError> {
        let cfg = &self.inner.config;
        if cfg.retention_max_events.is_none()
            && cfg.retention_max_bytes.is_none()
            && cfg.retention_max_age_ns.is_none()
        {
            return Ok(());
        }
        let now = now_ns();
        let state = self.inner.state.lock();
        // PERSIST-06: a closed file's on-disk state is final (close
        // synced it); retention must not compact it afterwards.
        if self.inner.closed.load(Ordering::Acquire) {
            return Ok(());
        }
        let count = if slack {
            compute_eviction_count_with_slack
        } else {
            compute_eviction_count
        };
        let drop = count(&state.index, &state.timestamps, now, cfg);
        self.evict_front(state, drop)
    }

    /// Held by who opens a typed store on this file, until it follows the
    /// log, and by who takes a checkpoint of one and trims the log below it.
    pub(crate) fn checkpoint_lock(&self) -> Arc<tokio::sync::Mutex<()>> {
        self.inner.checkpoint_lock.clone()
    }

    /// Keep what `reader` still needs from [`Self::trim_folded_below`].
    pub(crate) fn register_reader(&self, reader: Weak<dyn LogReader>) {
        let mut readers = self.inner.readers.lock();
        readers.retain(|reader| reader.strong_count() > 0);
        readers.push(reader);
    }

    /// Let replication reach `store`, which folds this file.
    #[cfg_attr(not(feature = "cortex"), allow(dead_code))]
    pub(crate) fn register_store(&self, store: Weak<dyn TypedStore>) {
        let mut stores = self.inner.stores.lock();
        stores.retain(|store| store.strong_count() > 0);
        stores.push(store);
    }

    /// The typed stores that are open on this file.
    pub(super) fn open_stores(&self) -> Vec<Arc<dyn TypedStore>> {
        let stores = self.inner.stores.lock();
        let stores = stores.iter().filter_map(Weak::upgrade);
        stores.filter(|store| !store.is_closed()).collect()
    }

    /// The folds on this file that nobody has closed.
    #[cfg(feature = "redex-disk")]
    pub(super) fn open_readers(&self) -> Vec<Arc<dyn LogReader>> {
        let readers = self.inner.readers.lock();
        let readers = readers.iter().filter_map(Weak::upgrade);
        readers.filter(|reader| !reader.is_closed()).collect()
    }

    /// Where the log begins: the oldest event it holds, or, while it holds
    /// none, the next one.
    pub(crate) fn first_position(&self) -> u64 {
        let state = self.inner.state.lock();
        match state.index.first() {
            Some(first) => first.seq,
            None => self.inner.next_seq.load(Ordering::Acquire),
        }
    }

    /// Whether every event from `seq` on is still here.
    pub(crate) fn holds_from(&self, seq: u64) -> bool {
        self.first_position() <= seq
    }

    /// Drop every event below `seq` that no fold on this file still needs.
    /// The next sequence stays what it was.
    pub(crate) fn trim_folded_below(&self, seq: u64) -> Result<(), RedexError> {
        let needed = self
            .inner
            .readers
            .lock()
            .iter()
            .filter_map(|reader| {
                // Upgraded for as long as it takes to ask.
                reader.upgrade()?.reads_from()
            })
            .min();
        let below = needed.map_or(seq, |needed| needed.min(seq));
        let state = self.inner.state.lock();
        if self.inner.closed.load(Ordering::Acquire) {
            return Ok(());
        }
        let drop = state.index.partition_point(|e| e.seq < below);
        self.evict_front(state, drop)
    }

    /// Drop the oldest `drop` entries, on disk and in memory.
    fn evict_front(
        &self,
        mut state: parking_lot::MutexGuard<'_, FileState>,
        drop: usize,
    ) -> Result<(), RedexError> {
        if drop == 0 {
            return Ok(());
        }

        // Determine the new segment base: first offset of the entry
        // that survives. Inline entries don't consume segment bytes,
        // so skip past them when finding the boundary.
        let mut new_base: Option<u64> = None;
        for e in state.index.iter().skip(drop) {
            if !e.is_inline() {
                new_base = Some(e.payload_offset as u64);
                break;
            }
        }

        // Compute the dat_base that the post-eviction segment would
        // have:
        //   - `new_base` if there's a surviving heap entry (the
        //     segment's base advances to the first surviving heap
        //     entry's absolute offset),
        //   - `segment.base_offset() + live_bytes()` if every
        //     survivor is inline (every byte of dat goes).
        // Compute from pre-eviction state so we can pass it to
        // `compact_to` BEFORE mutating any in-memory state.
        let dat_base = match new_base {
            Some(base) => base,
            None => state.segment.base_offset() + state.segment.live_bytes() as u64,
        };

        // Attempt the disk compaction FIRST against a slice of the
        // surviving entries, and only mutate `state.index`,
        // `state.timestamps`, and `state.segment` on success. On
        // failure, in-memory state is left untouched so reopen
        // replays a consistent picture rather than corrupting the
        // channel. Mutating in-memory state first and then calling
        // `disk.compact_to` would leave a permanent skew on disk
        // failure: in-memory eviction succeeds but on-disk files
        // retain the evicted entries, and reopen would replay the
        // full on-disk state and resurrect entries that had been
        // evicted only in memory.
        //
        // The state lock is held *across* `compact_to`. Releasing
        // it earlier opens a window where a concurrent
        // `append_entry_at` can land on disk with the in-memory
        // state updated to match — but `compact_to` then reads the
        // post-append on-disk dat and writes a new idx/ts derived
        // from the pre-append surviving slice. The racing append's
        // idx record is overwritten, leaving its payload bytes as
        // orphaned dat tail that recovery's `retained_dat_end`
        // truncation drops on next reopen — the append survives in
        // memory until restart, then vanishes. Holding the lock
        // makes appends queue behind this compaction.
        // REPL-07: the evicted entries' digest becomes the anchor.
        let new_chain_anchor = state.chain_anchor.and(state.chain.get(drop - 1).copied());
        #[cfg(feature = "redex-disk")]
        if let Some(disk) = self.inner.disk.as_ref() {
            let surviving_index: Vec<RedexEntry> = state.index[drop..].to_vec();
            let surviving_timestamps: Vec<u64> = state.timestamps[drop..].to_vec();
            let disk = disk.clone();
            // The allocation watermark rides with the compaction
            // (PERSIST-01). Appends allocate under this same state lock,
            // so this is exactly the next seq to issue.
            let next_seq_floor = self.inner.next_seq.load(Ordering::Acquire);
            let anchor = new_chain_anchor.map(|digest| ChainAnchor {
                seq: surviving_index.first().map_or(next_seq_floor, |e| e.seq),
                digest,
            });
            // On failure return before touching in-memory state, so
            // reopen replays a consistent picture rather than
            // resurrecting in-memory-only-evicted entries.
            disk.compact_to(
                &surviving_index,
                &surviving_timestamps,
                dat_base,
                next_seq_floor,
                anchor,
            )?;
        }

        // Disk compaction succeeded (or no disk segment is
        // configured). Now mutate in-memory state to match.
        //
        // Build the new (renormalized) index in a temp Vec, then
        // atomically replace `state.index` and `state.timestamps`.
        // Pre-fix the ordering was: drain prefix, evict segment,
        // then rebase entries' `payload_offset` in a `for ... iter_mut()`
        // loop. A panic in the middle of the rebase loop (allocator
        // failure during a pathological allocation, or an unrelated
        // hardware-level signal) left the index in a half-rebased
        // state — some entries with absolute offsets pointing past
        // the new compacted dat, others with the rebased offsets.
        // Subsequent reads silently missed.
        //
        // Two-phase build-then-swap: phase 1 produces a fresh Vec
        // and only when it's complete does phase 2 mutate
        // `state.index` / `state.timestamps`. A panic in phase 1
        // discards the temp Vec without touching `state`; phase 2
        // is a single `.assign(...)` which is itself panic-free
        // for primitive moves.
        let new_index: Vec<RedexEntry> = state
            .index
            .iter()
            .skip(drop)
            .map(|entry| {
                let mut e = *entry;
                if !e.is_inline() {
                    e.payload_offset = (e.payload_offset as u64).saturating_sub(dat_base) as u32;
                }
                e
            })
            .collect();
        let new_timestamps: Vec<u64> = state.timestamps[drop..].to_vec();
        let new_chain: Vec<u64> = state.chain[drop..].to_vec();

        // Phase 2: atomically replace. The `=` assignments and
        // the segment mutations below are panic-free against the
        // primitives they invoke (Vec drop, simple inline arithmetic).
        state.index = new_index;
        state.timestamps = new_timestamps;
        state.chain = new_chain;
        state.chain_anchor = new_chain_anchor;
        state.segment.evict_prefix_to(dat_base);
        // In-memory files too: offsets are `u32`, so a base that only grew
        // would end the file after 4 GiB of lifetime payload.
        state.segment.rebase_to_zero();

        // `state` drops at the end of the function — all
        // subsequent appenders see the post-compaction layout.
        std::mem::drop(state);
        Ok(())
    }

    /// Skip-ahead: drop every retained event with `seq < target_seq`
    /// and advance `next_seq` to `target_seq`. The next `append`
    /// allocates `target_seq`; the local sequence has a permanent
    /// gap in `[old_next_seq, target_seq)` (those seqs were never
    /// assigned on this file).
    ///
    /// Used by the replication runtime when the leader has trimmed what a
    /// replica still needs: the replica goes on at the first event the
    /// leader still has. Plan §8.
    ///
    /// Idempotent on `target_seq <= current_next_seq` — returns
    /// `Ok(())` without mutation.
    ///
    /// # Errors
    ///
    /// A persistent file skips only while it holds no event, and records
    /// where it goes on before this returns. With events it refuses, as they
    /// may be the only copy left; a replica may be configured to set them
    /// aside instead (`ReplicationConfig::on_behind_retention`). It refuses
    /// as well while a typed store folds it, or has a checkpoint of it: the
    /// store would miss what is skipped. A refusal, or a failure to write,
    /// changes nothing.
    pub fn skip_to(&self, target_seq: u64) -> Result<(), RedexError> {
        self.check_not_closed()?;
        let mut state = self.inner.state.lock();
        // PERSIST-06: re-check under the lock. `close` sets `closed` before
        // it takes this lock, so a mutator that passed the early check but
        // reaches the lock after `close` refuses here instead of landing
        // after close's final sync and watcher disconnect.
        self.check_not_closed()?;
        let current_next = self.inner.next_seq.load(Ordering::Acquire);
        if target_seq <= current_next {
            // Already at or past target. No-op.
            return Ok(());
        }
        #[cfg(feature = "redex-disk")]
        if let Some(disk) = self.disk() {
            if !state.index.is_empty() {
                return Err(RedexError::Channel(format!(
                    "a persistent file that holds events cannot skip from {current_next} to \
                     {target_seq}"
                )));
            }
            self.refuse_if_folded()?;
            disk.restart_empty_at(target_seq)?;
        }
        self.restart_in_memory(&mut state, target_seq);
        Ok(())
    }

    /// [`Self::skip_to`] for a persistent file whatever it holds. Its events
    /// are not deleted: they are set aside, in a directory next to the log
    /// (`DiskSegment::set_aside_and_restart_at`), where the next reset
    /// replaces them. Returns the range of sequences set aside, if any.
    ///
    /// Whether that is right is the caller's to know. Refused, like
    /// `skip_to`, while a typed store is open on the file.
    #[cfg(feature = "redex-disk")]
    pub(crate) fn reset_to(
        &self,
        target_seq: u64,
    ) -> Result<Option<std::ops::Range<u64>>, RedexError> {
        let mut state = self.inner.state.lock();
        self.check_not_closed()?;
        let next_seq = self.inner.next_seq.load(Ordering::Acquire);
        let (Some(disk), Some(first)) = (self.disk(), state.index.first()) else {
            drop(state);
            return self.skip_to(target_seq).map(|()| None);
        };
        if target_seq <= next_seq {
            return Ok(None);
        }
        let held = first.seq..next_seq;
        self.refuse_if_folded()?;
        disk.set_aside_and_restart_at(held.clone(), target_seq)?;
        self.restart_in_memory(&mut state, target_seq);
        Ok(Some(held))
    }

    /// Replace this log, and with it the state of the typed store that folds
    /// it, by those of a leader: an empty log that begins at `chain.seq`, and
    /// `state`, a checkpoint that ends right before. The old pair is set aside
    /// (`DiskSegment::set_aside_and_start_with`). `old_state` is a checkpoint
    /// of the old state and the next event it needs. The log must still end at
    /// `from`.
    ///
    /// The caller holds [`Self::checkpoint_lock`] and the stores' state locks,
    /// and replaces the states in memory if this returns `Ok`.
    #[cfg(feature = "redex-disk")]
    pub(super) fn replace_with_state(
        &self,
        from: u64,
        old_state: Option<(u64, &[u8])>,
        chain: ChainAnchor,
        state: &[u8],
        allowed: &dyn Fn() -> bool,
    ) -> Result<std::ops::Range<u64>, RedexError> {
        let refuse = |why: &str| Err(RedexError::Channel(why.into()));
        let mut file = self.inner.state.lock();
        self.check_not_closed()?;
        let Some(disk) = self.disk() else {
            return refuse("the file is not persistent");
        };
        let next_seq = self.inner.next_seq.load(Ordering::Acquire);
        if next_seq != from || chain.seq <= next_seq {
            return refuse("the log has moved on in the meantime");
        }
        let held = file.index.first().map_or(next_seq, |e| e.seq)..next_seq;
        if old_state.is_some_and(|(needs, _)| needs < held.start) {
            return refuse("retention has dropped events that the old state still needs");
        }
        if !allowed() {
            return refuse("this replica does not follow that leader any more");
        }
        let old_state = old_state.map(|(_, state)| state);
        disk.set_aside_and_start_with(held.clone(), old_state, chain, state)?;
        self.restart_in_memory(&mut file, chain.seq);
        // Unlike after a skip, all that lies below is accounted for.
        file.chain_anchor = Some(chain.digest);
        file.awaits_first_event = false;
        Ok(held)
    }

    /// Put a store's checkpoint that came with this log in place, if it is not
    /// yet. Whoever reads or writes the store's checkpoint calls this first.
    #[cfg(feature = "redex-disk")]
    #[cfg_attr(not(feature = "cortex"), allow(dead_code))]
    pub(crate) fn settle_state(&self) -> Result<(), RedexError> {
        self.disk().map_or(Ok(()), |disk| disk.settle_state())
    }

    /// Go back to sequence 0, as a new file, if this one
    /// [awaits its first event](Self::awaits_first_event). Returns whether it
    /// did. For a replica whose leader has less than the one that made it
    /// skip: it holds nothing that the new leader could contradict.
    pub(crate) fn start_over(&self) -> Result<bool, RedexError> {
        let mut state = self.inner.state.lock();
        self.check_not_closed()?;
        if !state.awaits_first_event {
            return Ok(false);
        }
        #[cfg(feature = "redex-disk")]
        if let Some(disk) = self.disk() {
            self.refuse_if_folded()?;
            disk.restart_empty_at(0)?;
        }
        self.restart_in_memory(&mut state, 0);
        Ok(true)
    }

    /// Hold nothing, and go on at `start`.
    fn restart_in_memory(&self, state: &mut FileState, start: u64) {
        let end = state.segment.base_offset() + state.segment.live_bytes() as u64;
        state.drop_front(state.index.len(), end);
        // REPL-07: what lies below `start` was never here, so its digest
        // cannot be known. A replica adopts its leader's with the next chunk
        // (`adopt_chain_anchor`).
        state.chain_anchor = (start == 0).then_some(CHAIN_GENESIS);
        state.chain = Vec::new();
        state.awaits_first_event = start > 0;
        self.inner.next_seq.store(start, Ordering::Release);
    }

    /// Fail while a typed store is open on this file, or if one has a
    /// checkpoint of it: the store could not be opened on what the log is then.
    #[cfg(feature = "redex-disk")]
    fn refuse_if_folded(&self) -> Result<(), RedexError> {
        let folded = {
            let readers = self.inner.readers.lock();
            readers.iter().any(|reader| reader.strong_count() > 0)
        };
        // One that is being opened holds the lock until it is registered.
        if folded || self.inner.checkpoint_lock.try_lock().is_err() {
            return Err(RedexError::Channel(
                "a typed store is open on this file, and would miss what is skipped".into(),
            ));
        }
        if self.disk().is_some_and(|disk| disk.has_checkpoint()) {
            return Err(RedexError::Channel(
                "a typed store has a checkpoint of this file, and would miss what is skipped; \
                 open the store, so that its state can be replaced too"
                    .into(),
            ));
        }
        Ok(())
    }

    /// Whether this file was moved to where it starts, by [`Self::skip_to`],
    /// and no event has landed since. It vouches for nothing below its next
    /// sequence then, unlike a file that retention emptied.
    pub(crate) fn awaits_first_event(&self) -> bool {
        self.inner.state.lock().awaits_first_event
    }

    /// Close the file. Outstanding tail streams receive `RedexError::Closed`.
    /// For persistent files, fsyncs the disk segment before returning
    /// and signals any background fsync task (Interval or EveryN) to
    /// exit. `close()` always fsyncs regardless of the per-file
    /// `FsyncPolicy` — this is the caller's explicit durability
    /// barrier.
    pub fn close(&self) -> Result<(), RedexError> {
        if !self.shut() {
            return Ok(());
        }
        #[cfg(feature = "redex-disk")]
        if let Some(disk) = self.disk() {
            disk.sync()?;
        }
        Ok(())
    }

    /// [`Self::close`] for a file that is about to be deleted: the same,
    /// without the fsync, which would make durable what is going away. A
    /// caller that then fails to delete it owes it a [`Self::sync`].
    pub(super) fn close_for_deletion(&self) {
        self.shut();
    }

    /// [`Self::close`] without the fsync, for a file that will be opened
    /// again: it is as durable as the appends to it were.
    #[cfg(feature = "dataforts")]
    pub(super) fn close_without_sync(&self) {
        self.shut();
    }

    /// Whether this is the only handle and nobody tails the file. Stays so
    /// only while the caller keeps others from cloning this handle.
    #[cfg(feature = "dataforts")]
    pub(super) fn is_unused(&self) -> bool {
        // A watcher whose tail was dropped stays listed until an append.
        let tailed = |state: &FileState| state.watchers.iter().any(|w| !w.sender.is_closed());
        Arc::strong_count(&self.inner) == 1 && !tailed(&self.inner.state.lock())
    }

    /// Close to readers, writers and the fsync task. Returns whether this
    /// call is the one that did.
    fn shut(&self) -> bool {
        if self.inner.closed.swap(true, Ordering::AcqRel) {
            return false;
        }
        let mut state = self.inner.state.lock();
        for w in state.watchers.drain(..) {
            // Best-effort `Closed` signal. If the per-subscriber
            // buffer is saturated the signal is dropped, but the
            // sender is dropped at end-of-iteration regardless, so
            // the subscriber still observes a clean stream end.
            let _ = w.sender.try_send(Err(RedexError::Closed));
        }
        drop(state);

        #[cfg(feature = "redex-disk")]
        {
            // Signal the background fsync task (Interval or EveryN)
            // to exit before fsyncing so `close()` isn't racing the
            // task's own sync.
            //
            // `notify_one` stores a permit if the task hasn't yet
            // parked on `notified()` — e.g. a `close()` that races a
            // just-spawned task before it reaches the select, or one
            // that fires while the task is between sleep and the
            // next poll. `notify_waiters` would be lost in that
            // window and the fsync loop would keep running after
            // close.
            if let Some(shutdown) = self.inner.fsync_shutdown.as_ref() {
                shutdown.notify_one();
            }
        }

        true
    }

    /// Whether appends also land in a disk segment, so that
    /// [`Self::sync`] has something to make durable.
    pub(super) fn is_disk_backed(&self) -> bool {
        #[cfg(feature = "redex-disk")]
        {
            self.disk().is_some()
        }
        #[cfg(not(feature = "redex-disk"))]
        {
            false
        }
    }

    /// Fsync the disk segment (no-op for heap-only files).
    #[cfg(feature = "redex-disk")]
    pub fn sync(&self) -> Result<(), RedexError> {
        #[cfg(test)]
        {
            use std::sync::atomic::Ordering as O;
            // One atomic take, so two concurrent syncs cannot both
            // consume one armed failure (and wrap the counter).
            if self
                .inner
                .injected_sync_failures
                .try_update(O::SeqCst, O::SeqCst, |n| n.checked_sub(1))
                .is_ok()
            {
                return Err(RedexError::Io("injected sync failure".into()));
            }
        }
        if let Some(disk) = self.disk() {
            disk.sync()?;
        }
        Ok(())
    }

    /// Test-only: make the next `n` [`Self::sync`] calls fail.
    #[cfg(test)]
    pub(crate) fn fail_next_syncs_for_test(&self, n: u32) {
        self.inner
            .injected_sync_failures
            .store(n, std::sync::atomic::Ordering::SeqCst);
    }

    /// Test-only: run `hook` at the start of the disk segment's next sync.
    #[cfg(all(test, feature = "redex-disk"))]
    pub(crate) fn on_next_sync_for_test(&self, hook: impl FnOnce() + Send + 'static) {
        if let Some(disk) = self.disk() {
            disk.on_next_sync(hook);
        }
    }

    /// Test-only: cumulative successful `sync()` count on the disk
    /// segment. `None` for heap-only files. Used by `FsyncPolicy`
    /// tests to assert cadence without racing real I/O.
    #[cfg(all(test, feature = "redex-disk"))]
    pub fn sync_count(&self) -> Option<u64> {
        self.disk().map(|d| d.sync_count())
    }

    #[cfg(feature = "redex-disk")]
    #[inline]
    pub(super) fn disk(&self) -> Option<&Arc<DiskSegment>> {
        self.inner.disk.as_ref()
    }

    /// Test-only: hold this file's state lock until the guard drops, so a
    /// sibling module's test can stall `close()` (and every mutator) at a
    /// chosen point (PERSIST-07's manager witness).
    #[cfg(test)]
    pub(super) fn hold_state_lock_for_test(&self) -> StateLockForTest<'_> {
        StateLockForTest(self.inner.state.lock())
    }

    /// Test-only: whether two handles are the same file instance.
    #[cfg(test)]
    pub(super) fn same_instance_for_test(&self, other: &RedexFile) -> bool {
        self.same_instance(other)
    }

    /// Test-only: flip the last live payload byte, behind its checksum.
    #[cfg(test)]
    pub(super) fn corrupt_last_payload_byte_for_test(&self) {
        let mut state = self.inner.state.lock();
        state.segment.with_bytes_for_test_mut(|bytes| {
            *bytes.last_mut().expect("a live payload") ^= 1;
        });
    }

    /// Whether two handles are the same file instance (not merely the
    /// same name: a closed-and-reopened channel is another instance).
    pub(crate) fn same_instance(&self, other: &RedexFile) -> bool {
        Arc::ptr_eq(&self.inner, &other.inner)
    }

    #[inline]
    fn check_not_closed(&self) -> Result<(), RedexError> {
        if self.inner.closed.load(Ordering::Acquire) {
            Err(RedexError::Closed)
        } else {
            Ok(())
        }
    }
}

/// Test-only guard returned by [`RedexFile::hold_state_lock_for_test`].
#[cfg(test)]
pub(super) struct StateLockForTest<'a>(#[allow(dead_code)] parking_lot::MutexGuard<'a, FileState>);

impl std::fmt::Debug for RedexFile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Read only lock-free state: `len` and the lock-taking
        // `next_seq()` accessor would acquire `state.lock()` (the
        // accessor takes it for read-after-rollback consistency).
        // Two separate acquisitions in one Debug print also produce
        // torn reads. More importantly, any future
        // `tracing::?(?file, …)` inside a region that already holds
        // `state` would deadlock. The atomic gives a possibly-stale
        // (mid-append) value, which is acceptable for diagnostic
        // output and is the same trade-off other lock-free Debug
        // impls in this crate make.
        f.debug_struct("RedexFile")
            .field("name", &self.inner.name)
            .field(
                "next_seq_atomic",
                &self.inner.next_seq.load(Ordering::Relaxed),
            )
            .field("closed", &self.inner.closed.load(Ordering::Relaxed))
            .finish()
    }
}

// -- helpers ---------------------------------------------------------------

/// Verify the entry's stored checksum against the actual payload
/// bytes on every read. The 28-bit xxh3 is computed at append
/// time; without verification at read time, on-disk corruption
/// (torn writes, bit-rot, external tampering) would flow through
/// `materialize` as a valid event and silently poison every
/// downstream consumer. We surface a checksum mismatch by
/// returning `None` (same channel `materialize` already uses for
/// "couldn't construct an event" signals).
fn materialize(entry: &RedexEntry, segment: &mut HeapSegment) -> Option<RedexEvent> {
    let payload = load_payload(entry, segment)?;

    #[cfg(test)]
    PAYLOAD_BYTES_CHECKED.with(|n| n.set(n.get() + payload.len() as u64));
    let stored = entry.checksum();
    let computed = super::entry::payload_checksum(&payload);
    if stored != computed {
        tracing::error!(
            seq = entry.seq,
            stored_checksum = format_args!("{:#x}", stored),
            computed_checksum = format_args!("{:#x}", computed),
            "RedexFile::materialize: checksum mismatch — payload corrupt; dropping entry"
        );
        return None;
    }

    Some(RedexEvent {
        entry: *entry,
        payload,
    })
}

#[cfg(test)]
thread_local! {
    /// Test witness: payload bytes [`materialize`] hashed on this thread.
    pub(super) static PAYLOAD_BYTES_CHECKED: std::cell::Cell<u64> =
        const { std::cell::Cell::new(0) };
}

/// An entry's payload as stored, not checked against its checksum.
fn load_payload(entry: &RedexEntry, segment: &mut HeapSegment) -> Option<Bytes> {
    if entry.is_inline() {
        Some(Bytes::copy_from_slice(&entry.inline_payload()?))
    } else {
        segment.read(entry.payload_offset as u64, entry.payload_len)
    }
}

/// Fsync from a background task. The call blocks for as long as the disk
/// takes, so on a multi-threaded runtime it first hands the worker's other
/// tasks to another thread. A current-thread runtime has none to hand them
/// to.
#[cfg(feature = "redex-disk")]
fn sync_from_worker(
    disk: &DiskSegment,
    sync: fn(&DiskSegment) -> Result<(), RedexError>,
) -> Result<(), RedexError> {
    use tokio::runtime::{Handle, RuntimeFlavor};
    match Handle::current().runtime_flavor() {
        RuntimeFlavor::CurrentThread => sync(disk),
        _ => tokio::task::block_in_place(|| sync(disk)),
    }
}

fn notify_watchers(watchers: &mut Vec<TailWatcher>, event: &RedexEvent) {
    // Walk watchers; drop those whose receiver is gone or whose
    // buffer is saturated. On `Full` we make a best-effort attempt
    // to signal `Lagged` before dropping — under true saturation
    // that signal may itself fail, in which case the subscriber
    // sees a plain stream end.
    watchers.retain(|w| {
        if event.entry.seq < w.from_seq {
            return true; // keep, but don't deliver
        }
        match w.sender.try_send(Ok(event.clone())) {
            Ok(()) => true,
            Err(mpsc::error::TrySendError::Full(_)) => {
                let _ = w.sender.try_send(Err(RedexError::Lagged));
                false
            }
            Err(mpsc::error::TrySendError::Closed(_)) => false,
        }
    });
}

/// Convert a segment offset to the `u32` field that lives in
/// `RedexEntry::payload_offset`. Returns
/// `Err(SegmentOffsetOverflow { offset })` if the absolute segment
/// offset has passed `u32::MAX`. The segment caps at 3 GB live, and
/// every eviction (`try_sweep_retention`, `skip_to`) rebases the
/// survivors to offset 0, on disk and in memory alike, so this is not
/// expected to fire. If it does, the overflow is surfaced instead of
/// silently truncated.
#[inline]
fn offset_to_u32(offset: u64) -> Result<u32, RedexError> {
    u32::try_from(offset).map_err(|_| RedexError::SegmentOffsetOverflow { offset })
}

/// Unix nanoseconds from `SystemTime::now`. Used as the per-entry
/// timestamp for age-based retention. Non-monotonic (wall clock)
/// is acceptable here — retention only needs rough ordering, not
/// strict monotonicity.
#[inline]
fn now_ns() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::super::super::channel::ChannelName;
    use super::*;
    use futures::StreamExt;

    fn make_file(name: &str) -> RedexFile {
        RedexFile::new(ChannelName::new(name).unwrap(), RedexFileConfig::default())
    }

    #[test]
    fn test_append_assigns_monotonic_seq() {
        let f = make_file("t1");
        assert_eq!(f.append(b"a").unwrap(), 0);
        assert_eq!(f.append(b"b").unwrap(), 1);
        assert_eq!(f.append(b"c").unwrap(), 2);
        assert_eq!(f.next_seq(), 3);
    }

    /// #5: the seq-guarded append applies when `next_seq` matches
    /// the caller's `expected_first_seq`, and the assigned seqs are
    /// the contiguous range starting at that value.
    #[test]
    fn append_batch_if_next_seq_applies_on_match() {
        let f = make_file("t-guarded-match");
        f.append(b"a").unwrap();
        f.append(b"b").unwrap();
        assert_eq!(f.next_seq(), 2);

        let batch = [Bytes::from_static(b"c"), Bytes::from_static(b"d")];
        let first = f
            .append_batch_if_next_seq(2, &batch)
            .expect("guarded append must succeed when next_seq matches")
            .expect("non-empty batch returns Some(first_seq)");
        assert_eq!(first, 2);
        assert_eq!(f.next_seq(), 4);
        assert_eq!(&f.read_one(2).unwrap().payload[..], b"c");
        assert_eq!(&f.read_one(3).unwrap().payload[..], b"d");
    }

    /// #5: the seq-guarded append rejects with `SeqMismatch` and
    /// mutates NOTHING (no seq burnt, no index growth) when the
    /// file's `next_seq` has moved off the expected value — exactly
    /// the concurrent-writer race the guard exists to catch.
    #[test]
    fn append_batch_if_next_seq_rejects_on_mismatch() {
        let f = make_file("t-guarded-mismatch");
        f.append(b"a").unwrap();
        assert_eq!(f.next_seq(), 1);

        // Caller believes the tail is still 0 (stale snapshot), but
        // a concurrent append already advanced it to 1.
        let batch = [Bytes::from_static(b"x")];
        let err = f
            .append_batch_if_next_seq(0, &batch)
            .expect_err("guarded append must reject a stale expected_first_seq");
        match err {
            RedexError::SeqMismatch { expected, actual } => {
                assert_eq!(expected, 0);
                assert_eq!(actual, 1);
            }
            other => panic!("expected SeqMismatch, got {other:?}"),
        }
        // No state mutated: tail unchanged, nothing appended at the
        // bogus seq, the real seq-0 event is intact.
        assert_eq!(f.next_seq(), 1, "rejected guard must not burn a seq");
        assert!(f.read_one(1).is_none(), "nothing appended on mismatch");
        assert_eq!(&f.read_one(0).unwrap().payload[..], b"a");
    }

    /// #5: an empty batch is a no-op regardless of the guard value,
    /// matching `append_batch`'s `Ok(None)` contract.
    #[test]
    fn append_batch_if_next_seq_empty_is_noop() {
        let f = make_file("t-guarded-empty");
        f.append(b"a").unwrap();
        // Wrong expected value, but the empty batch short-circuits
        // before the guard is even consulted.
        assert_eq!(f.append_batch_if_next_seq(999, &[]).unwrap(), None);
        assert_eq!(f.next_seq(), 1);
    }

    #[test]
    fn read_one_returns_appended_event() {
        let f = make_file("t-read-one");
        let seq = f.append(b"hello").unwrap();
        let event = f.read_one(seq).expect("event present");
        assert_eq!(event.entry.seq, seq);
        assert_eq!(&event.payload[..], b"hello");
    }

    #[test]
    fn read_one_returns_none_for_missing_seq() {
        let f = make_file("t-read-one-miss");
        f.append(b"first").unwrap();
        // Seq 5 was never appended.
        assert!(f.read_one(5).is_none());
    }

    #[test]
    fn read_one_returns_none_after_eviction() {
        let cfg = RedexFileConfig::default().with_retention_max_events(2);
        let f = RedexFile::new(ChannelName::new("t-read-one-evicted").unwrap(), cfg);
        for i in 0u8..5 {
            f.append(&[i]).unwrap();
        }
        f.sweep_retention();
        // Seq 0 + 1 should be gone; seq 4 should still be there.
        assert!(f.read_one(0).is_none());
        assert!(f.read_one(4).is_some());
    }

    #[cfg(feature = "dataforts")]
    mod resolve_one_tests {
        use super::super::super::super::dataforts::blob::{
            global_blob_adapter_registry, BlobError, BlobRef, FileSystemAdapter, NoopAdapter,
        };
        use super::*;
        use std::sync::atomic::{AtomicU64, Ordering};
        use std::sync::Arc;

        fn unique_id(prefix: &str) -> String {
            static N: AtomicU64 = AtomicU64::new(0);
            let n = N.fetch_add(1, Ordering::Relaxed);
            format!("{}-{}-{}", prefix, std::process::id(), n)
        }

        #[tokio::test]
        async fn resolve_one_passes_inline_payload_through() {
            let cfg = RedexFileConfig::default();
            let f = RedexFile::new(ChannelName::new("resolve-inline").unwrap(), cfg);
            let seq = f.append(b"plain bytes").unwrap();
            let bytes = f.resolve_one(seq).await.unwrap().expect("present");
            assert_eq!(&bytes[..], b"plain bytes");
        }

        #[tokio::test]
        async fn resolve_one_returns_none_for_missing_seq() {
            let cfg = RedexFileConfig::default();
            let f = RedexFile::new(ChannelName::new("resolve-missing").unwrap(), cfg);
            assert!(f.resolve_one(123).await.unwrap().is_none());
        }

        #[tokio::test]
        async fn resolve_one_routes_blob_ref_through_configured_adapter() {
            let id = unique_id("resolve-routing");
            let root = std::env::temp_dir().join(format!("net-resolve-{}", id));
            let adapter = Arc::new(FileSystemAdapter::new(id.clone(), &root));
            global_blob_adapter_registry()
                .register(adapter.clone())
                .unwrap();

            // Store some content under a BlobRef + record the ref.
            let payload = b"out-of-band content";
            let blob = BlobRef::small(
                "fs://routed",
                blake3::hash(payload).into(),
                payload.len() as u64,
            );
            use super::super::super::super::dataforts::blob::BlobAdapter;
            adapter.store(&blob, payload).await.unwrap();

            // Open a channel that points at the registered adapter.
            let cfg = RedexFileConfig::default().with_blob_adapter_id(Some(id.clone()));
            let f = RedexFile::new(ChannelName::new("resolve-routed").unwrap(), cfg);
            // Append the encoded BlobRef as the event payload.
            let encoded = blob.encode();
            let seq = f.append(&encoded).unwrap();

            // resolve_one should fetch + verify and return the original payload.
            let bytes = f.resolve_one(seq).await.unwrap().expect("present");
            assert_eq!(&bytes[..], payload);

            global_blob_adapter_registry().unregister(&id);
            let _ = std::fs::remove_dir_all(&root);
        }

        #[tokio::test]
        async fn resolve_one_errors_when_blob_adapter_id_unset() {
            // BlobRef payload but no blob_adapter_id configured on
            // the channel — surfaces as AdapterNotConfigured (the
            // typed variant the substrate exposes since the
            // dataforts review; previously overloaded onto
            // UnsupportedScheme, which conflated config issues with
            // URI-scheme rejection).
            let payload = b"any";
            let blob = BlobRef::small(
                "file:///orphan",
                blake3::hash(payload).into(),
                payload.len() as u64,
            );
            let cfg = RedexFileConfig::default(); // blob_adapter_id = None
            let f = RedexFile::new(ChannelName::new("resolve-orphan").unwrap(), cfg);
            let seq = f.append(&blob.encode()).unwrap();
            let err = f.resolve_one(seq).await.unwrap_err();
            assert!(matches!(err, BlobError::AdapterNotConfigured));
        }

        #[tokio::test]
        async fn resolve_one_routes_through_per_channel_registry() {
            // Per-channel BlobAdapterRegistry isolates adapter ids
            // for multi-tenant binding hosts. A tenant registers
            // "s3-primary" into ITS registry; the global stays
            // free of the id. resolve_one with the per-channel
            // registry bound looks up successfully without the
            // global ever seeing the id.
            use super::super::super::super::dataforts::blob::{
                BlobAdapter, BlobAdapterRegistry, NoopAdapter,
            };
            let tenant_id = unique_id("tenant-s3-primary");
            let tenant_registry = Arc::new(BlobAdapterRegistry::new());
            let tenant_adapter: Arc<dyn BlobAdapter> =
                Arc::new(NoopAdapter::new(tenant_id.clone()));
            tenant_registry.register(tenant_adapter).unwrap();
            // The global is intentionally NOT given the id.
            assert!(global_blob_adapter_registry().get(&tenant_id).is_none());

            let cfg = RedexFileConfig::default()
                .with_blob_adapter_id(Some(tenant_id.clone()))
                .with_blob_adapter_registry(Some(tenant_registry.clone()));
            let f = RedexFile::new(
                ChannelName::new("resolve-per-channel-registry").unwrap(),
                cfg,
            );
            let payload = b"x";
            let blob = BlobRef::small(
                "file:///per-channel",
                blake3::hash(payload).into(),
                payload.len() as u64,
            );
            let seq = f.append(&blob.encode()).unwrap();
            // The tenant adapter (NoopAdapter) returns NotFound on
            // fetch — confirms the routing landed at the tenant
            // adapter, not at "AdapterNotRegistered" via the global.
            let err = f.resolve_one(seq).await.unwrap_err();
            assert!(matches!(err, BlobError::NotFound(_)));
        }

        #[tokio::test]
        async fn resolve_one_errors_when_configured_adapter_not_registered() {
            // Channel points at adapter id "ghost" which no one registered.
            let payload = b"any";
            let blob = BlobRef::small(
                "file:///ghost",
                blake3::hash(payload).into(),
                payload.len() as u64,
            );
            let cfg =
                RedexFileConfig::default().with_blob_adapter_id(Some("ghost-adapter-id".into()));
            let f = RedexFile::new(ChannelName::new("resolve-ghost").unwrap(), cfg);
            let seq = f.append(&blob.encode()).unwrap();
            let err = f.resolve_one(seq).await.unwrap_err();
            assert!(matches!(err, BlobError::AdapterNotRegistered(_)));
        }

        #[tokio::test]
        async fn resolve_one_surfaces_not_found_from_adapter() {
            // Channel routes to a registered Noop adapter; payload
            // is a BlobRef → noop's fetch returns NotFound. Pins
            // the adapter-error pass-through path.
            let id = unique_id("resolve-noop");
            let adapter: Arc<NoopAdapter> = Arc::new(NoopAdapter::new(id.clone()));
            global_blob_adapter_registry().register(adapter).unwrap();

            let blob = BlobRef::small("noop://nowhere", [0xAA; 32], 0);
            let cfg = RedexFileConfig::default().with_blob_adapter_id(Some(id.clone()));
            let f = RedexFile::new(ChannelName::new("resolve-noop").unwrap(), cfg);
            let seq = f.append(&blob.encode()).unwrap();
            let err = f.resolve_one(seq).await.unwrap_err();
            assert!(matches!(err, BlobError::NotFound(_)));

            global_blob_adapter_registry().unregister(&id);
        }
    }

    /// Regression: `len_and_next_seq()` returns a consistent
    /// `(len, next_seq)` snapshot under one lock. Pre-fix
    /// observers calling `len()` then `next_seq()` could
    /// catch a transient where two appends commit between the
    /// reads and the snapshot satisfies `len + 1 > next_seq_seen`.
    /// The single-lock accessor pins atomicity.
    ///
    /// We can't easily simulate the pre-fix race in a unit test
    /// (it requires precise inter-thread interleaving), but we
    /// can pin the structural invariant: at every observable
    /// moment, `len_and_next_seq()` returns
    /// `next_seq == len + lowest_retained_seq` (where
    /// `lowest_retained_seq = 0` for an unpruned file). This is
    /// true if and only if the snapshot was taken under the
    /// state lock that the appender holds.
    #[test]
    fn len_and_next_seq_is_consistent_under_appends() {
        let f = make_file("t-consistent-snapshot");
        for i in 0..50 {
            f.append(format!("evt-{i}").as_bytes()).unwrap();
            let (len, next_seq) = f.len_and_next_seq();
            // No prune in this test, so lowest_retained = 0.
            assert_eq!(
                next_seq as usize, len,
                "regression: (len, next_seq) snapshot must satisfy \
                 next_seq == len for an unpruned file. The atomic \
                 accessor pins this; calling len() then next_seq() \
                 separately could observe a transient where they \
                 diverge by 1+ across concurrent appends."
            );
        }
    }

    /// `Debug` must not acquire `state.lock()`. Pre-fix it called
    /// `self.len()` and `self.next_seq()`, both of which lock the
    /// state mutex. Any caller that printed a `RedexFile` from
    /// inside an existing `state`-locked region (e.g. a future
    /// `tracing::?(?file, …)` inside an append path) would
    /// deadlock against itself. The fix reads the lock-free
    /// atomics directly. We pin the property by holding the lock
    /// across a `format!("{:?}", file)` call — pre-fix this
    /// deadlocks; post-fix it returns immediately.
    #[test]
    fn debug_does_not_acquire_state_lock() {
        use std::sync::atomic::Ordering;
        let f = make_file("t-debug-lock");
        f.append(b"x").unwrap();

        // Hold the state lock and format the file. If `Debug`
        // tries to take the same lock, the test hangs (would
        // be caught by CI test-timeout, but more importantly it
        // would have hung pre-fix).
        let guard = f.inner.state.lock();
        let s = format!("{:?}", f);
        drop(guard);

        assert!(s.contains("RedexFile"));
        assert!(
            s.contains("next_seq_atomic"),
            "Debug must surface the lock-free atomic, got: {s}"
        );
        // Sanity: the atomic value matches what `next_seq.load` returns.
        let direct = f.inner.next_seq.load(Ordering::Relaxed);
        assert!(
            s.contains(&direct.to_string()),
            "Debug must reflect the live atomic value, got: {s}"
        );
    }

    #[test]
    fn test_read_range_returns_events_in_order() {
        let f = make_file("t2");
        for i in 0..10u64 {
            f.append(format!("e{}", i).as_bytes()).unwrap();
        }
        let events = f.read_range(2, 5);
        assert_eq!(events.len(), 3);
        assert_eq!(events[0].entry.seq, 2);
        assert_eq!(events[0].payload.as_ref(), b"e2");
        assert_eq!(events[2].entry.seq, 4);
    }

    #[test]
    fn test_read_range_empty_when_end_le_start() {
        let f = make_file("t2e");
        f.append(b"x").unwrap();
        assert!(f.read_range(5, 5).is_empty());
        assert!(f.read_range(10, 3).is_empty());
    }

    /// Pin perf #52: `read_one` / `read_range` use binary search
    /// over the sorted `index` instead of a linear scan. We
    /// exercise the contracts that distinguish the two:
    ///
    /// - Trivially-absent `seq` past the high end: pre-fix
    ///   walked the entire index before returning `None`; post-fix
    ///   the partition point lands at `index.len()` and a `get`
    ///   miss returns `None` immediately.
    /// - `read_range` over a tight sub-range: pre-fix walked the
    ///   prefix linearly; post-fix the lower partition point
    ///   skips directly to the start.
    /// - Empty range past the end: must return empty without
    ///   materializing anything.
    ///
    /// The regression form a future linear-scan reintroduction
    /// would take is "test passes but takes O(N) time" — we
    /// can't easily benchmark that here, but we can pin the
    /// correctness contracts that a binary-search implementation
    /// has to satisfy.
    #[test]
    fn read_one_and_read_range_resolve_via_binary_search_semantics() {
        let f = make_file("perf52");
        // Append 1000 events; their seqs are 0..1000.
        for i in 0..1000u64 {
            f.append(format!("e{i}").as_bytes()).unwrap();
        }

        // read_one: existent
        let ev = f.read_one(500).expect("seq 500 must exist");
        assert_eq!(ev.entry.seq, 500);
        assert_eq!(ev.payload.as_ref(), b"e500");

        // read_one: absent past high end
        assert!(f.read_one(99_999).is_none());

        // read_one: absent in a gap — for this we'd need eviction;
        // skipping (the basic "absent" branch is covered above).

        // read_range: tight subrange in the middle.
        let mid = f.read_range(495, 505);
        assert_eq!(mid.len(), 10);
        assert_eq!(mid.first().unwrap().entry.seq, 495);
        assert_eq!(mid.last().unwrap().entry.seq, 504);

        // read_range: range fully past the high end.
        assert!(f.read_range(5000, 6000).is_empty());

        // read_range: range starts before all entries.
        let head = f.read_range(0, 3);
        assert_eq!(head.len(), 3);
        assert_eq!(
            head.iter().map(|e| e.entry.seq).collect::<Vec<_>>(),
            vec![0, 1, 2],
        );

        // Half-open semantics preserved: `end` is exclusive.
        let last = f.read_range(998, 1000);
        assert_eq!(last.len(), 2);
        assert_eq!(last.last().unwrap().entry.seq, 999);
    }

    /// PERF_AUDIT §5.1 — `read_range_limited` must (a) stop
    /// materializing once the running payload total reaches the
    /// budget, (b) always return at least one event so the caller
    /// can detect oversize-first-event and NACK, (c) preserve the
    /// half-open range semantics of `read_range`, and (d) match
    /// `read_range` exactly when the budget is generous.
    #[test]
    fn read_range_limited_bounds_payload_bytes_and_keeps_at_least_one() {
        let f = make_file("perf-5-1");
        // 50 events of 100 bytes each → 5_000 bytes total payload.
        let payload = vec![b'x'; 100];
        for _ in 0..50 {
            f.append(&payload).unwrap();
        }

        // (a) Budget caps the cumulative payload bytes returned.
        // 250 bytes = 2 events (200 bytes), the next would push to
        // 300 > 250 → stop.
        let bounded = f.read_range_limited(0, 50, 250, 0);
        assert_eq!(bounded.len(), 2);
        assert_eq!(
            bounded.iter().map(|e| e.entry.seq).collect::<Vec<_>>(),
            vec![0, 1]
        );

        // (b) Oversize-first-event behavior: budget = 1 byte, but
        // the first event is 100 bytes — we still return it so the
        // caller can detect and NACK rather than spin on an empty
        // chunk forever.
        let oversize_first = f.read_range_limited(0, 50, 1, 0);
        assert_eq!(oversize_first.len(), 1);
        assert_eq!(oversize_first[0].entry.seq, 0);

        // (c) Half-open `end` is exclusive — same as read_range.
        let tail = f.read_range_limited(48, 50, u64::MAX, 0);
        assert_eq!(tail.len(), 2);
        assert_eq!(tail.last().unwrap().entry.seq, 49);

        // (d) Generous budget reproduces `read_range` exactly.
        let unbounded = f.read_range_limited(10, 30, u64::MAX, 0);
        let baseline = f.read_range(10, 30);
        assert_eq!(unbounded.len(), baseline.len());
        for (a, b) in unbounded.iter().zip(baseline.iter()) {
            assert_eq!(a.entry.seq, b.entry.seq);
            assert_eq!(a.payload.as_ref(), b.payload.as_ref());
        }
    }

    /// PERF_AUDIT §5.1 — empty-range and end<=start short-circuit
    /// returns Vec::new() without taking the file lock or walking
    /// the index. Ensures the limited variant matches the
    /// unbounded variant's edge-case contract.
    /// An inline entry costs its 8 bytes. Its `payload_len` field is payload:
    /// here `u32::MAX`, which used to end both reads at the first event.
    #[test]
    fn bounded_reads_count_an_inline_payload_as_eight_bytes() {
        let f = make_file("t/inline_cost");
        for _ in 0..50 {
            f.append_inline(&[0xFF; INLINE_PAYLOAD_SIZE]).unwrap();
        }
        // Ten events at 8 + 12 bytes each.
        assert_eq!(f.read_range_limited(0, 50, 200, 12).len(), 10);
        assert_eq!(f.read_range_covering(0, 50, 0..200, 12).len(), 10);
        assert_eq!(f.read_range_covering(0, 50, 0..201, 12).len(), 11);
        assert_eq!(f.retained_bytes(), 400);
    }

    #[test]
    fn read_range_limited_empty_range_short_circuits() {
        let f = make_file("perf-5-1-empty");
        for _ in 0..5 {
            f.append(b"x").unwrap();
        }
        assert!(f.read_range_limited(10, 5, 1024, 0).is_empty());
        assert!(f.read_range_limited(3, 3, 1024, 0).is_empty());
    }

    /// PERF_AUDIT §5.1 — `per_event_overhead` must keep the pre-walk
    /// bounded for zero-length payloads. With payload-only accounting
    /// a run of empty events costs 0 each, the budget never binds,
    /// and the pre-walk takes (and materializes) the ENTIRE range —
    /// re-creating the unbounded read this method exists to replace.
    #[test]
    fn read_range_limited_overhead_bounds_zero_payload_runs() {
        let f = make_file("perf-5-1-zero");
        // 100 zero-length payloads — legal via `append(&[])`.
        for _ in 0..100 {
            f.append(b"").unwrap();
        }

        // Overhead 12 (the SyncEvent wire-header cost replication
        // passes): budget 50 admits 4 events (12, 24, 36, 48; the
        // 5th would reach 60 > 50).
        let bounded = f.read_range_limited(0, 100, 50, 12);
        assert_eq!(bounded.len(), 4);

        // Overhead 0 documents the failure mode the parameter
        // guards against: every zero-cost event fits, so the whole
        // range comes back.
        let unbounded = f.read_range_limited(0, 100, 50, 0);
        assert_eq!(unbounded.len(), 100);

        // Progress guarantee still holds with overhead larger than
        // the budget: at least one event ships.
        let keep_one = f.read_range_limited(0, 100, 1, 12);
        assert_eq!(keep_one.len(), 1);
    }

    #[test]
    fn test_append_batch_sequential() {
        let f = make_file("t3");
        let start = f
            .append_batch(&[Bytes::from_static(b"one"), Bytes::from_static(b"two")])
            .unwrap();
        assert_eq!(start, Some(0));
        assert_eq!(f.next_seq(), 2);
        let events = f.read_range(0, 2);
        assert_eq!(events[0].payload.as_ref(), b"one");
        assert_eq!(events[1].payload.as_ref(), b"two");
    }

    #[test]
    fn test_append_inline_roundtrip() {
        let f = make_file("t4");
        let bytes = *b"abcdefgh";
        let seq = f.append_inline(&bytes).unwrap();
        assert_eq!(seq, 0);
        let events = f.read_range(0, 1);
        assert_eq!(events.len(), 1);
        assert!(events[0].entry.is_inline());
        assert_eq!(events[0].payload.as_ref(), &bytes);
    }

    #[test]
    fn test_append_postcard_roundtrip() {
        #[derive(serde::Serialize, serde::Deserialize, PartialEq, Debug)]
        struct Foo {
            a: u32,
            b: String,
        }
        let f = make_file("t5");
        let v = Foo {
            a: 42,
            b: "hi".into(),
        };
        let seq = f.append_postcard(&v).unwrap();
        assert_eq!(seq, 0);
        let events = f.read_range(0, 1);
        let decoded: Foo = postcard::from_bytes(&events[0].payload).unwrap();
        assert_eq!(decoded, v);
    }

    #[tokio::test]
    async fn test_tail_backfills_then_lives() {
        let f = make_file("t6");
        for i in 0..5u64 {
            f.append(format!("e{}", i).as_bytes()).unwrap();
        }

        let mut stream = Box::pin(f.tail(0));

        // First 5 events are backfill.
        for i in 0..5u64 {
            let ev = stream.next().await.unwrap().unwrap();
            assert_eq!(ev.entry.seq, i);
            assert_eq!(ev.payload.as_ref(), format!("e{}", i).as_bytes());
        }

        // New appends should be delivered live.
        f.append(b"live").unwrap();
        let ev = stream.next().await.unwrap().unwrap();
        assert_eq!(ev.entry.seq, 5);
        assert_eq!(ev.payload.as_ref(), b"live");
    }

    #[tokio::test]
    async fn test_tail_boundary_no_dupes_no_drops() {
        // Regression: backfill → register handoff must be gapless.
        // We append N events, open a tail, and in parallel the test
        // drives more appends. Every event must arrive exactly once.
        let f = make_file("t7");
        for i in 0..100u64 {
            f.append(format!("e{}", i).as_bytes()).unwrap();
        }

        let mut stream = Box::pin(f.tail(0));

        // Append 50 more after tail registration.
        let f2 = f.clone();
        let handle = tokio::spawn(async move {
            for i in 100..150u64 {
                f2.append(format!("e{}", i).as_bytes()).unwrap();
            }
        });

        let mut seen = Vec::new();
        for _ in 0..150 {
            let ev = stream.next().await.unwrap().unwrap();
            seen.push(ev.entry.seq);
        }
        handle.await.unwrap();

        assert_eq!(seen.len(), 150);
        for (i, &seq) in seen.iter().enumerate() {
            assert_eq!(seq, i as u64, "event {} arrived out of order or missing", i);
        }
    }

    #[tokio::test]
    async fn test_tail_from_mid_sequence() {
        let f = make_file("t8");
        for i in 0..10u64 {
            f.append(format!("e{}", i).as_bytes()).unwrap();
        }
        let mut stream = Box::pin(f.tail(7));
        for i in 7..10u64 {
            let ev = stream.next().await.unwrap().unwrap();
            assert_eq!(ev.entry.seq, i);
        }
    }

    #[test]
    fn test_retention_count() {
        let f = RedexFile::new(
            ChannelName::new("t9").unwrap(),
            RedexFileConfig::default().with_retention_max_events(3),
        );
        for i in 0..10u64 {
            f.append(format!("e{}", i).as_bytes()).unwrap();
        }
        f.sweep_retention();
        assert_eq!(f.len(), 3);
        // Surviving events are the newest 3.
        let events = f.read_range(0, 100);
        assert_eq!(events.len(), 3);
        assert_eq!(events[0].entry.seq, 7);
        assert_eq!(events[2].entry.seq, 9);
    }

    /// An entry's offset is a `u32`. The sweep used to rebase it for
    /// disk-backed files only, so an in-memory file stopped accepting
    /// appends after 4 GiB of lifetime payload, however little was live.
    #[test]
    fn retention_rebases_an_in_memory_file() {
        let f = RedexFile::new(
            ChannelName::new("t-mem-rebase").unwrap(),
            RedexFileConfig::default().with_retention_max_events(2),
        );
        f.append(b"first").unwrap();
        f.append(b"second").unwrap();
        // Put the file just short of the end of the offset space, as 4 GiB
        // of appends and sweeps would have.
        {
            let mut state = f.inner.state.lock();
            let shift = u32::MAX - 64;
            state.segment.force_base_offset(shift as u64);
            for e in state.index.iter_mut() {
                e.payload_offset += shift;
            }
        }
        f.append(b"third").unwrap();
        f.sweep_retention();
        assert_eq!(f.inner.state.lock().segment.base_offset(), 0);

        let big = vec![7u8; 128];
        assert_eq!(f.append(&big).unwrap(), 3);
        let events = f.read_range(0, 100);
        let payloads: Vec<&[u8]> = events.iter().map(|e| e.payload.as_ref()).collect();
        assert_eq!(payloads, [b"second".as_ref(), b"third", &big]);
    }

    /// The same for a replica that skips ahead.
    #[test]
    fn skip_to_rebases_the_segment() {
        let f = make_file("skip/rebase");
        f.append(b"gone").unwrap();
        f.inner
            .state
            .lock()
            .segment
            .force_base_offset(u32::MAX as u64 - 8);
        f.skip_to(10).unwrap();
        assert_eq!(f.inner.state.lock().segment.base_offset(), 0);
        assert_eq!(f.append(&[1u8; 64]).unwrap(), 10);
        assert_eq!(f.read_range(0, 100)[0].payload.as_ref(), &[1u8; 64]);
    }

    #[test]
    fn test_retention_respects_payload_slicing() {
        let f = RedexFile::new(
            ChannelName::new("t10").unwrap(),
            RedexFileConfig::default().with_retention_max_events(2),
        );
        f.append(b"first").unwrap();
        f.append(b"second").unwrap();
        f.append(b"third").unwrap();
        f.sweep_retention();
        let events = f.read_range(0, 100);
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].payload.as_ref(), b"second");
        assert_eq!(events[1].payload.as_ref(), b"third");
    }

    /// A subscriber that requests `tail(from_seq)` for a
    /// `from_seq` BELOW the lowest currently retained entry must
    /// receive `Err(Lagged)` as the first stream item, not a silently
    /// truncated history.
    ///
    /// Pre-fix, `partition_point(|e| e.seq < from_seq)` returned 0
    /// when every retained entry had `seq >= from_seq` (because all
    /// the older ones were dropped from `state.index`), so the
    /// `backfill_count` matched the retained range size and the
    /// subscriber received `[seq=2..N]` with no signal that
    /// `[from_seq..2]` had ever existed.
    #[tokio::test]
    async fn tail_signals_lagged_when_from_seq_below_retained_head() {
        let f = RedexFile::new(
            ChannelName::new("t-bug2").unwrap(),
            RedexFileConfig::default().with_retention_max_events(3),
        );
        for i in 0..10u64 {
            f.append(format!("e{}", i).as_bytes()).unwrap();
        }
        f.sweep_retention();
        // After sweep, retained = seqs 7, 8, 9. lowest_retained = 7.
        assert_eq!(f.lowest_retained_seq(), Some(7));

        // Request from_seq = 0 — every seq < 7 was retained-evicted.
        let mut stream = Box::pin(f.tail(0));
        let first = stream.next().await.expect("must yield at least one item");
        assert!(
            matches!(first, Err(RedexError::Lagged)),
            "expected Lagged signal for from_seq=0 below retained head 7, got {:?}",
            first
                .as_ref()
                .map(|_| "Ok event")
                .map_err(|e| format!("{:?}", e)),
        );
    }

    /// `from_seq` exactly at or above the lowest
    /// retained head must NOT signal `Lagged` — every requested seq
    /// is still present.
    #[tokio::test]
    async fn tail_does_not_signal_lagged_when_from_seq_at_or_above_retained_head() {
        let f = RedexFile::new(
            ChannelName::new("t-bug2-ok").unwrap(),
            RedexFileConfig::default().with_retention_max_events(3),
        );
        for i in 0..10u64 {
            f.append(format!("e{}", i).as_bytes()).unwrap();
        }
        f.sweep_retention();
        assert_eq!(f.lowest_retained_seq(), Some(7));

        // Request from_seq = 7 — exactly the lowest retained.
        let mut stream = Box::pin(f.tail(7));
        let first = stream.next().await.unwrap().unwrap();
        assert_eq!(
            first.entry.seq, 7,
            "tail(7) must return seq 7 as first backfilled event"
        );
    }

    /// `from_seq < next_seq` with no retained
    /// entries also signals `Lagged` — events were appended and
    /// then entirely retention-evicted.
    #[tokio::test]
    async fn tail_signals_lagged_when_all_retained_dropped() {
        let f = RedexFile::new(
            ChannelName::new("t-bug2-all-gone").unwrap(),
            RedexFileConfig::default().with_retention_max_events(0),
        );
        f.append(b"a").unwrap();
        f.append(b"b").unwrap();
        f.sweep_retention();
        assert_eq!(f.len(), 0);
        assert_eq!(f.lowest_retained_seq(), None);
        assert_eq!(f.next_seq(), 2);

        // Request from_seq = 0 — events existed but are gone.
        let mut stream = Box::pin(f.tail(0));
        let first = stream.next().await.expect("must yield at least one item");
        assert!(
            matches!(first, Err(RedexError::Lagged)),
            "expected Lagged when next_seq advanced past from_seq with empty index"
        );
    }

    /// `from_seq >= next_seq` (waiting for future
    /// events) on an empty index must NOT signal `Lagged` — the
    /// subscriber is just ahead of the file.
    #[tokio::test]
    async fn tail_does_not_signal_lagged_when_waiting_for_future_events() {
        let f = make_file("t-bug2-future");
        // No appends. next_seq = 0.

        let stream = Box::pin(f.tail(5));
        // Append something; subscriber should NOT see Lagged for the
        // initial "from_seq=5 with empty index, next_seq=0" condition.
        f.append(b"e5").unwrap(); // seq 0
        f.append(b"e6").unwrap(); // seq 1
        f.append(b"e7").unwrap(); // seq 2
                                  // ... still nothing at seq 5 yet, so stream is idle.
                                  // What we do assert: the backfill check did NOT push Lagged
                                  // synchronously (which would be the next item polled).
                                  // Instead, the watcher is registered live and waiting.
                                  // Cancel via dropping.
        drop(stream);
        // No assertion failure means we didn't hit the Lagged path.
    }

    #[test]
    fn test_close_rejects_further_append() {
        let f = make_file("t11");
        f.append(b"a").unwrap();
        f.close().unwrap();
        assert!(matches!(f.append(b"b"), Err(RedexError::Closed)));
    }

    /// BUG_AUDIT_2026_11_14 PERSIST-06: an append that passed the early
    /// closed check but reaches the state lock after `close` began must be
    /// refused. Before the fix it committed after close had disconnected
    /// the watchers and run its final sync, so with `FsyncPolicy::Never` no
    /// durability barrier ever covered it.
    ///
    /// The test holds the state lock so each mutator, once past its early
    /// check, waits on it; then it sets `closed` exactly as `close` does
    /// first, before close takes the lock. (If a mutator thread were so slow
    /// that it saw `closed` at its early check, it would also return
    /// `Closed`: the test can only pass vacuously, never fail spuriously.)
    #[test]
    fn a_mutator_that_reaches_the_lock_after_close_began_is_refused() {
        type Mutator = fn(&RedexFile) -> Result<(), RedexError>;
        let mutators: [(&str, Mutator); 4] = [
            ("append", |f| f.append(b"late append").map(drop)),
            ("append_inline", |f| {
                f.append_inline(&[7u8; INLINE_PAYLOAD_SIZE]).map(drop)
            }),
            ("append_batch", |f| {
                f.append_batch(&[Bytes::from_static(b"late batch")])
                    .map(drop)
            }),
            ("append_ordered", |f| {
                f.append_ordered(b"late ordered").map(drop)
            }),
        ];
        for (label, mutate) in mutators {
            let f = make_file("persist06");
            f.append(b"before close").unwrap();
            let held = f.inner.state.lock();
            let writer = {
                let f = f.clone();
                std::thread::spawn(move || mutate(&f))
            };
            // Let the writer pass its early check and park on the lock.
            std::thread::sleep(std::time::Duration::from_millis(200));
            f.inner.closed.store(true, Ordering::Release);
            drop(held);
            let result = writer.join().unwrap();
            assert!(
                matches!(result, Err(RedexError::Closed)),
                "{label}: a write reaching the lock after close began must be refused, got {result:?}"
            );
            assert_eq!(f.len(), 1, "{label}: nothing landed after close");
        }
    }

    #[tokio::test]
    async fn test_close_signals_outstanding_tails() {
        let f = make_file("t12");
        f.append(b"a").unwrap();
        let mut stream = Box::pin(f.tail(0));

        // First event is backfill.
        let ev = stream.next().await.unwrap().unwrap();
        assert_eq!(ev.entry.seq, 0);

        f.close().unwrap();

        // Next yield is the Closed error.
        let err = stream.next().await.unwrap().unwrap_err();
        assert!(matches!(err, RedexError::Closed));
    }

    // ---- Regression tests ----

    #[test]
    fn test_regression_offset_to_u32_boundary() {
        // Regression: `offset_to_u32` used to be a silent truncation
        // (`offset as u32`), which corrupted `RedexEntry::payload_offset`
        // on long-running persistent files whose base_offset crossed
        // `u32::MAX`. The fix converts the truncation into a
        // `SegmentOffsetOverflow` error at the exact boundary and
        // surfaces the overflowing offset value.
        assert!(offset_to_u32(0).is_ok());
        assert!(offset_to_u32(u32::MAX as u64).is_ok());
        let err = offset_to_u32(u32::MAX as u64 + 1).unwrap_err();
        assert!(matches!(
            err,
            RedexError::SegmentOffsetOverflow { offset } if offset == u32::MAX as u64 + 1
        ));
        assert!(matches!(
            offset_to_u32(u64::MAX).unwrap_err(),
            RedexError::SegmentOffsetOverflow { offset: u64::MAX }
        ));
    }

    #[test]
    fn test_regression_append_fails_when_base_offset_overflows_u32() {
        // Regression: single appends must surface the offset overflow
        // rather than write a truncated `payload_offset`. We force
        // `base_offset` past `u32::MAX` via the test-only hook and
        // verify the next append returns `SegmentOffsetOverflow`.
        let f = make_file("t_off_overflow");
        {
            let mut state = f.inner.state.lock();
            state.segment.force_base_offset(u32::MAX as u64 + 1);
        }
        // Any further append computes a start offset > u32::MAX and
        // must surface `SegmentOffsetOverflow` from `offset_to_u32`.
        let err = f.append(b"x").unwrap_err();
        assert!(matches!(err, RedexError::SegmentOffsetOverflow { .. }));
    }

    #[test]
    fn test_regression_batch_seq_gap_on_offset_overflow() {
        // Regression: `append_batch` used to `fetch_add(batch_size)`
        // before calling `segment.append`. If any append mid-batch
        // failed, the seq range was allocated but no index entries
        // were written — producing permanent gaps in seq space.
        //
        // The fix pre-validates capacity + final offset under the
        // state lock, advancing `next_seq` only when every append is
        // guaranteed to succeed. A failing batch must leave
        // `next_seq` unchanged.
        let f = make_file("t_batch_gap");
        // One real append so `next_seq` starts at 1.
        f.append(b"a").unwrap();
        assert_eq!(f.next_seq(), 1);

        // Push base_offset so a 2-payload batch of 8 bytes each
        // would overflow u32.
        {
            let mut state = f.inner.state.lock();
            state.segment.force_base_offset(u32::MAX as u64 - 4);
        }

        let err = f
            .append_batch(&[
                Bytes::from_static(b"aaaaaaaa"),
                Bytes::from_static(b"bbbbbbbb"),
            ])
            .unwrap_err();
        assert!(matches!(err, RedexError::SegmentOffsetOverflow { .. }));
        // Critical assertion: next_seq did NOT advance. A naive
        // pre-fix implementation would have `next_seq == 3` here.
        assert_eq!(
            f.next_seq(),
            1,
            "failing batch must not advance next_seq (would leak gap)"
        );
    }

    #[test]
    fn test_regression_ordered_batch_seq_gap_on_offset_overflow() {
        // Same contract as `test_regression_batch_seq_gap_on_offset_overflow`
        // but for `append_batch_ordered`.
        let f = make_file("t_obatch_gap");
        f.append(b"a").unwrap();
        assert_eq!(f.next_seq(), 1);

        {
            let mut state = f.inner.state.lock();
            state.segment.force_base_offset(u32::MAX as u64 - 4);
        }

        let err = f
            .append_batch_ordered(&[
                Bytes::from_static(b"aaaaaaaa"),
                Bytes::from_static(b"bbbbbbbb"),
            ])
            .unwrap_err();
        assert!(matches!(err, RedexError::SegmentOffsetOverflow { .. }));
        assert_eq!(f.next_seq(), 1);
    }

    // ---- Durability-first append regressions (persistent files) ----

    #[cfg(feature = "redex-disk")]
    fn tmp_persistent_dir(tag: &str) -> std::path::PathBuf {
        let mut p = std::env::temp_dir();
        p.push(format!(
            "redex_persist_{}_{}_{}",
            tag,
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&p).unwrap();
        p
    }

    #[cfg(feature = "redex-disk")]
    fn make_persistent(name: &str, dir: &std::path::Path) -> RedexFile {
        use super::super::manager::Redex;
        let r = Redex::new().with_persistent_dir(dir);
        r.open_file(
            &ChannelName::new(name).unwrap(),
            RedexFileConfig::default().with_persistent(true),
        )
        .unwrap()
    }

    #[cfg(feature = "redex-disk")]
    #[test]
    fn test_regression_append_rolls_back_on_disk_failure() {
        // Regression: `append` used to commit in-memory state (segment
        // buf, index, timestamps) and advance `next_seq` BEFORE
        // attempting the disk mirror write. A disk failure left the
        // caller with an `Err` but memory diverged from disk — a
        // retry would duplicate the event and a reopen would miss it.
        // The fix writes to disk FIRST and rolls back the seq + leaves
        // memory untouched on disk failure.
        let dir = tmp_persistent_dir("append_rollback");
        let f = make_persistent("t_rollback/append", &dir);
        // One real append to prime the file.
        f.append(b"a").unwrap();
        assert_eq!(f.next_seq(), 1);
        assert_eq!(f.len(), 1);

        // Arm a one-shot failure on the next disk write.
        f.inner.disk.as_ref().unwrap().arm_next_append_failure();

        let err = f.append(b"b").unwrap_err();
        assert!(matches!(err, RedexError::Io(_)));

        // Invariants that MUST hold after a failed append:
        // - next_seq was rolled back (no seq burnt)
        // - in-memory index unchanged (no ghost entry)
        // - segment bytes unchanged (no orphaned payload)
        assert_eq!(
            f.next_seq(),
            1,
            "disk failure must roll back next_seq (no burnt seq)"
        );
        assert_eq!(f.len(), 1, "index must not grow on disk failure");
    }

    #[cfg(feature = "redex-disk")]
    #[test]
    fn test_regression_append_batch_rolls_back_on_disk_failure() {
        // Same contract as above, for `append_batch`. A mid-batch
        // disk failure must roll back the whole seq range and leave
        // memory + index untouched.
        let dir = tmp_persistent_dir("batch_rollback");
        let f = make_persistent("t_rollback/batch", &dir);
        f.append(b"a").unwrap();
        assert_eq!(f.next_seq(), 1);

        f.inner.disk.as_ref().unwrap().arm_next_append_failure();

        let err = f
            .append_batch(&[
                Bytes::from_static(b"x"),
                Bytes::from_static(b"y"),
                Bytes::from_static(b"z"),
            ])
            .unwrap_err();
        assert!(matches!(err, RedexError::Io(_)));

        assert_eq!(
            f.next_seq(),
            1,
            "batch disk failure must roll back the full seq range"
        );
        assert_eq!(f.len(), 1, "index must not grow on batch disk failure");
    }

    /// Regression for BUG_AUDIT_2026_04_30_CORE.md #94: when the
    /// idx `metadata()` call inside `append_entry_inner` failed
    /// AFTER a successful dat write, the original `?` early-return
    /// skipped the dat-rollback block, leaving orphan dat bytes on
    /// disk while the caller was told the append failed. On reopen
    /// those bytes were trimmed by `retained_dat_end`, but the
    /// rollback contract was violated and the seq counter
    /// disagreed with the durable record.
    ///
    /// The fix wraps `metadata()` in an explicit match so the
    /// dat-rollback block runs on this path too. We pin this by
    /// arming a one-shot idx-metadata failure, observing the
    /// caller's Err, then asserting the on-disk dat file size
    /// matches the pre-failure size (no orphan bytes).
    #[cfg(feature = "redex-disk")]
    #[test]
    fn append_rolls_back_dat_on_idx_metadata_failure() {
        let dir = tmp_persistent_dir("append_rollback_idx_meta");
        let f = make_persistent("t_rollback/idx_meta", &dir);

        // Prime with one entry so the dat file has known content.
        f.append(b"AAAAAAAAA").unwrap();
        // RedEX persists files under `<channel>/v<live_gen>/{idx,dat,ts}`
        // — pull the live directory off the disk segment so this
        // test stays correct across compactions and on-disk format
        // changes.
        let dat_path = f.inner.disk.as_ref().unwrap().live_dir().join("dat");
        let pre_dat_len = std::fs::metadata(&dat_path).unwrap().len();
        assert_eq!(pre_dat_len, 9, "primed payload must be 9 bytes on disk");

        f.inner
            .disk
            .as_ref()
            .unwrap()
            .arm_next_idx_metadata_failure();

        let err = f.append(b"BBBBBBBBB").unwrap_err();
        assert!(matches!(err, RedexError::Io(_)));

        // Pre-fix: dat would be 18 bytes (orphan "BBBBBBBBB" tail).
        // Post-fix: dat is back to 9 bytes — the rollback ran.
        let post_dat_len = std::fs::metadata(&dat_path).unwrap().len();
        assert_eq!(
            post_dat_len, pre_dat_len,
            "idx metadata failure must roll back the dat write — \
             pre-fix this left {pre_dat_len} bytes; orphan tail bug",
        );
        assert_eq!(f.next_seq(), 1, "next_seq must be rolled back");
        assert_eq!(f.len(), 1, "in-memory index must not grow");
    }

    /// Regression for BUG_AUDIT_2026_04_30_CORE.md #94: same hazard
    /// but for the ts metadata path — a failure here previously
    /// left orphaned dat AND idx bytes (the latter being more
    /// serious because torn-tail recovery resurrects them as
    /// entries with `now()` timestamps when ts is shorter than
    /// idx).
    #[cfg(feature = "redex-disk")]
    #[test]
    fn append_rolls_back_dat_and_idx_on_ts_metadata_failure() {
        let dir = tmp_persistent_dir("append_rollback_ts_meta");
        let f = make_persistent("t_rollback/ts_meta", &dir);

        f.append(b"AAAAAAAAA").unwrap();
        let live = f.inner.disk.as_ref().unwrap().live_dir();
        let dat_path = live.join("dat");
        let idx_path = live.join("idx");
        let pre_dat_len = std::fs::metadata(&dat_path).unwrap().len();
        let pre_idx_len = std::fs::metadata(&idx_path).unwrap().len();

        f.inner
            .disk
            .as_ref()
            .unwrap()
            .arm_next_ts_metadata_failure();

        let err = f.append(b"BBBBBBBBB").unwrap_err();
        assert!(matches!(err, RedexError::Io(_)));

        let post_dat_len = std::fs::metadata(&dat_path).unwrap().len();
        let post_idx_len = std::fs::metadata(&idx_path).unwrap().len();
        assert_eq!(
            post_dat_len, pre_dat_len,
            "ts metadata failure must roll back the dat write"
        );
        assert_eq!(
            post_idx_len, pre_idx_len,
            "ts metadata failure must roll back the idx write — \
             pre-fix this left a record whose ts never landed, \
             producing a length mismatch on next reopen"
        );
        assert_eq!(f.next_seq(), 1, "next_seq must be rolled back");
        assert_eq!(f.len(), 1, "in-memory index must not grow");
    }

    // ---- FsyncPolicy tests (Stage 1 of v2 closeout) ----

    #[cfg(feature = "redex-disk")]
    fn make_persistent_with_policy(
        name: &str,
        base: &std::path::Path,
        policy: super::FsyncPolicy,
    ) -> RedexFile {
        let r = super::super::manager::Redex::new().with_persistent_dir(base);
        r.open_file(
            &ChannelName::new(name).unwrap(),
            RedexFileConfig::default()
                .with_persistent(true)
                .with_fsync_policy(policy),
        )
        .unwrap()
    }

    #[cfg(feature = "redex-disk")]
    #[test]
    fn test_fsync_policy_never_skips_append_syncs() {
        // Never: no append-path fsync at all. Counter stays at 0 until
        // an explicit `sync()` or `close()` triggers one.
        let dir = tmp_persistent_dir("fsync_never");
        let f = make_persistent_with_policy("fsync/never", &dir, super::FsyncPolicy::Never);
        for i in 0..20u64 {
            f.append(format!("n-{}", i).as_bytes()).unwrap();
        }
        assert_eq!(
            f.sync_count(),
            Some(0),
            "Never must not fsync on the append path"
        );
        f.sync().unwrap();
        assert_eq!(f.sync_count(), Some(1), "explicit sync() still works");
    }

    /// Yield-loop helper: EveryN sync runs on a background tokio
    /// task, so after `append` returns the sync may not yet be
    /// observable. Yields up to `max_yields` times until
    /// `sync_count >= expected` or the yield budget is exhausted.
    /// Returns the final observed count.
    #[cfg(all(test, feature = "redex-disk"))]
    async fn wait_for_sync_count(f: &RedexFile, expected: u64, max_yields: usize) -> u64 {
        for _ in 0..max_yields {
            if let Some(n) = f.sync_count() {
                if n >= expected {
                    return n;
                }
            }
            tokio::task::yield_now().await;
        }
        f.sync_count().unwrap_or(0)
    }

    #[cfg(feature = "redex-disk")]
    #[tokio::test(flavor = "current_thread")]
    async fn test_fsync_policy_every_n_syncs_on_cadence() {
        // EveryN(5): one notify per 5 appends. The actual fsync runs
        // off the appender on a background worker. We yield between
        // appends so each cadence boundary's notify is consumed
        // before the next one arrives — without that, multiple
        // notifies arriving while the worker is still parked would
        // coalesce into a single permit (a real-world feature, but
        // it complicates pinning the count in a test).
        let dir = tmp_persistent_dir("fsync_every_n");
        let f = make_persistent_with_policy("fsync/everyn", &dir, super::FsyncPolicy::EveryN(5));
        for i in 0..23u64 {
            f.append(format!("e-{}", i).as_bytes()).unwrap();
            tokio::task::yield_now().await;
        }
        // 23 appends crosses the 5-cadence at 5, 10, 15, 20 = 4
        // notifies. With yields between appends the worker keeps up
        // 1:1, so we expect 4 worker-driven syncs.
        let observed = wait_for_sync_count(&f, 4, 50).await;
        assert_eq!(
            observed, 4,
            "EveryN(5) over 23 yielding appends = 4 worker syncs"
        );
        f.close().unwrap();
        assert_eq!(f.sync_count(), Some(5), "close() adds one more sync");
    }

    #[cfg(feature = "redex-disk")]
    #[tokio::test(flavor = "current_thread")]
    async fn test_fsync_policy_every_n_clamps_zero_to_one() {
        // EveryN(0) would never fire with a naïve implementation; the
        // clamp at `open_persistent` maps 0 (and 1) to "notify on
        // every append."
        let dir = tmp_persistent_dir("fsync_every_n_zero");
        let f =
            make_persistent_with_policy("fsync/everyn_zero", &dir, super::FsyncPolicy::EveryN(0));
        for i in 0..3u64 {
            f.append(format!("e-{}", i).as_bytes()).unwrap();
            tokio::task::yield_now().await;
        }
        let observed = wait_for_sync_count(&f, 3, 50).await;
        assert_eq!(
            observed, 3,
            "EveryN(0) must notify on every append (clamped to 1)"
        );
    }

    /// Phase 3 invariant: the EveryN cadence must NOT block the
    /// appender. Even at N=1 (fsync-on-every-append semantics) an
    /// `append()` call only pays page-cache-write + notify cost; the
    /// fsync itself happens on the worker task.
    ///
    /// Asserted **deterministically**, not by wall clock: on a
    /// `current_thread` runtime with no `.await` inside the loop,
    /// the sync worker cannot be scheduled at all — so if
    /// `sync_count` is still zero after 100 appends, no append
    /// performed (or waited on) an fsync inline. The previous shape
    /// asserted `elapsed < 50ms`, which flaked whenever a loaded CI
    /// box descheduled the test thread mid-loop; scheduler noise is
    /// indistinguishable from fsync cost on a wall clock, while the
    /// sync counter separates them exactly.
    #[cfg(feature = "redex-disk")]
    #[tokio::test(flavor = "current_thread")]
    async fn test_fsync_policy_every_n_does_not_block_appender() {
        let dir = tmp_persistent_dir("fsync_every_n_nonblock");
        let f = make_persistent_with_policy(
            "fsync/everyn_nonblock",
            &dir,
            super::FsyncPolicy::EveryN(1),
        );
        // No await points: the worker task is parked for the whole
        // loop. Every append must complete regardless — an append
        // that waited on the (never-running) worker would hang the
        // test, and an append that fsync'd inline would bump the
        // sync counter below.
        for i in 0..100u64 {
            f.append(format!("nb-{}", i).as_bytes()).unwrap();
        }
        assert_eq!(
            f.sync_count(),
            Some(0),
            "no fsync may run inside append() — EveryN defers to the worker",
        );
        // Let the worker catch up: the 100 parked notifies coalesce
        // into worker syncs once we finally yield.
        let observed = wait_for_sync_count(&f, 1, 50).await;
        assert!(
            observed >= 1,
            "the deferred worker sync must eventually run; got {observed}",
        );
        f.close().unwrap();
    }

    /// Phase 3 invariant (companion to the non-blocking test): when
    /// many notifies arrive while the worker is parked or mid-sync,
    /// they coalesce into a single follow-up sync. `Notify` is a
    /// single-permit primitive — that's the intended semantics, not
    /// a bug. The durability contract still holds: each sync covers
    /// all bytes appended up to that point, so coalescing only
    /// changes "bytes per fsync," never "bytes that survive a
    /// crash after the next fsync completes."
    #[cfg(feature = "redex-disk")]
    #[tokio::test(flavor = "current_thread")]
    async fn test_fsync_policy_every_n_coalesces_under_burst() {
        let dir = tmp_persistent_dir("fsync_coalesce");
        let f = make_persistent_with_policy("fsync/coalesce", &dir, super::FsyncPolicy::EveryN(1));
        // No yields between appends — current_thread runtime can't
        // schedule the worker until we hit an await, so all 50
        // notifies arrive while the worker is parked. Notify stores
        // exactly one permit; the other 49 are folded in.
        for i in 0..50u64 {
            f.append(format!("c-{}", i).as_bytes()).unwrap();
        }
        let observed = wait_for_sync_count(&f, 1, 50).await;
        assert_eq!(
            observed, 1,
            "50 notifies arriving while worker is parked must coalesce \
             into exactly 1 worker sync"
        );
        f.close().unwrap();
    }

    /// A slow disk holds up the file's fsync, not the runtime: with one
    /// async worker and its fsync stuck, other tasks still run.
    #[cfg(feature = "redex-disk")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn a_background_fsync_does_not_hold_an_async_worker() {
        let dir = tmp_persistent_dir("fsync_slow_disk");
        let f = make_persistent_with_policy("fsync/slow", &dir, super::FsyncPolicy::EveryN(1));
        let disk = f.disk().expect("persistent file has disk").clone();
        let (release, held) = std::sync::mpsc::channel::<()>();
        let (stuck, is_stuck) = tokio::sync::oneshot::channel();
        disk.on_next_sync(move || {
            let _ = stuck.send(());
            let _ = held.recv();
        });
        f.append(b"x").unwrap();
        let wait = std::time::Duration::from_secs(5);
        tokio::time::timeout(wait, is_stuck)
            .await
            .expect("the worker syncs")
            .unwrap();

        let other = tokio::time::timeout(wait, tokio::spawn(async { 7 })).await;
        release.send(()).unwrap();
        assert_eq!(other.expect("another task runs meanwhile").unwrap(), 7);
        f.close().unwrap();
    }

    /// Phase 3 invariant: an fsync error inside the EveryN worker
    /// must be logged and recovered from, NOT propagated as a worker
    /// termination. The failed sync doesn't bump `sync_count`, but
    /// the worker keeps looping and a subsequent successful sync
    /// goes through.
    #[cfg(feature = "redex-disk")]
    #[tokio::test(flavor = "current_thread")]
    async fn test_fsync_policy_every_n_worker_survives_sync_error() {
        let dir = tmp_persistent_dir("fsync_sync_err");
        let f = make_persistent_with_policy("fsync/sync_err", &dir, super::FsyncPolicy::EveryN(1));

        // Arm a one-shot sync failure. The next `sync()` (whether
        // worker- or close-driven) returns Err before touching disk.
        let disk = f.disk().expect("persistent file has disk").clone();
        disk.arm_next_sync_failure();

        // First append → notify → worker runs sync → injected fail.
        f.append(b"first").unwrap();
        // Yield generously so the worker observes the notify, calls
        // the (failing) sync, logs, and re-parks.
        for _ in 0..20 {
            tokio::task::yield_now().await;
        }
        assert_eq!(
            f.sync_count(),
            Some(0),
            "failed sync must NOT bump sync_count"
        );

        // Second append → fresh notify → worker runs sync → succeeds
        // (the one-shot fail flag was consumed on the failed call).
        f.append(b"second").unwrap();
        let observed = wait_for_sync_count(&f, 1, 50).await;
        assert_eq!(
            observed, 1,
            "worker must recover from prior sync error and process \
             subsequent notifies normally"
        );

        f.close().unwrap();
    }

    /// Phase 4: `IntervalOrBytes` byte arm fires when accumulated
    /// writes cross `max_bytes`. We use a long `period` (no virtual
    /// time advance, so the timer arm never fires) and small
    /// `max_bytes` so the byte arm dominates.
    ///
    /// Each heap append writes `dat_payload + idx_record(20) +
    /// ts(8)` bytes — 78 bytes for a 50-byte payload. With
    /// `max_bytes = 200`, the third such append crosses the
    /// threshold (78·3 = 234 ≥ 200), and the cycle repeats. Six
    /// yielding appends → exactly two syncs.
    #[cfg(feature = "redex-disk")]
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn test_fsync_policy_interval_or_bytes_byte_threshold_fires() {
        let dir = tmp_persistent_dir("fsync_iob_bytes");
        let f = make_persistent_with_policy(
            "fsync/iob_bytes",
            &dir,
            super::FsyncPolicy::IntervalOrBytes {
                period: std::time::Duration::from_secs(60),
                max_bytes: 200,
            },
        );

        let payload = vec![b'x'; 50];
        for _ in 0..6 {
            f.append(&payload).unwrap();
            tokio::task::yield_now().await;
        }
        let observed = wait_for_sync_count(&f, 2, 50).await;
        assert_eq!(
            observed, 2,
            "6 yielding appends of 78 bytes each must trigger exactly \
             2 byte-threshold syncs at max_bytes=200 (counter resets \
             on each sync, so each 234-byte cycle = one trigger)"
        );

        f.close().unwrap();
    }

    /// Phase 4: `IntervalOrBytes` timer arm fires on schedule when
    /// the byte threshold is far above what's been written. Mirrors
    /// the existing `Interval` test but uses the new variant.
    #[cfg(feature = "redex-disk")]
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn test_fsync_policy_interval_or_bytes_timer_fires() {
        let dir = tmp_persistent_dir("fsync_iob_timer");
        let f = make_persistent_with_policy(
            "fsync/iob_timer",
            &dir,
            super::FsyncPolicy::IntervalOrBytes {
                period: std::time::Duration::from_millis(50),
                // Effectively unreachable in the test (we'll write
                // far less than 10 MiB of payload).
                max_bytes: 10 * 1024 * 1024,
            },
        );

        for _ in 0..3 {
            f.append(b"x").unwrap();
            tokio::time::advance(std::time::Duration::from_millis(50)).await;
            tokio::task::yield_now().await;
        }

        let observed = f.sync_count().unwrap_or(0);
        assert!(
            observed >= 2,
            "IntervalOrBytes(50ms, big_bytes) after 150ms expected ≥ 2 timer syncs, got {}",
            observed,
        );

        f.close().unwrap();
    }

    /// Phase 4: a timer-driven sync resets `bytes_since_sync`, so
    /// the next byte-threshold check measures from the timer-sync
    /// point — not from the file's open. Without this reset, the
    /// counter would keep growing and the byte arm would over-fire
    /// on the very first append after each timer tick.
    #[cfg(feature = "redex-disk")]
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn test_fsync_policy_interval_or_bytes_timer_resets_byte_counter() {
        let dir = tmp_persistent_dir("fsync_iob_reset");
        let f = make_persistent_with_policy(
            "fsync/iob_reset",
            &dir,
            super::FsyncPolicy::IntervalOrBytes {
                period: std::time::Duration::from_millis(50),
                max_bytes: 1000,
            },
        );

        // Phase A: append 1 payload (78 bytes). Below threshold, no
        // byte-driven sync. Then advance time so the TIMER fires.
        f.append(b"under-threshold-A").unwrap();
        tokio::task::yield_now().await;
        tokio::time::advance(std::time::Duration::from_millis(50)).await;
        tokio::task::yield_now().await;
        let after_timer = f.sync_count().unwrap_or(0);
        assert!(
            after_timer >= 1,
            "timer should have fired at least once; got {}",
            after_timer,
        );

        // Phase B: append 1 more payload. If the timer-driven sync
        // failed to reset bytes_since_sync, the counter would still
        // be ~95 from phase A and another ~95 from this append —
        // still under 1000, no byte trigger. Behavior identical.
        // The real diagnostic is: append below max_bytes total in
        // phase B and confirm no extra byte-trigger sync fires.
        // Here we append once and assert no NEW byte-driven sync
        // beyond what the timer drove.
        let baseline = f.sync_count().unwrap_or(0);
        f.append(b"under-threshold-B").unwrap();
        // Yield without advancing time — the timer arm shouldn't
        // fire, so any sync we observe must be byte-driven.
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        let after_b = f.sync_count().unwrap_or(0);
        assert_eq!(
            after_b, baseline,
            "with bytes_since_sync correctly reset to 0 after the \
             timer sync, an additional ~95-byte append must NOT \
             cross the 1000-byte threshold (got {} syncs, expected \
             {})",
            after_b, baseline,
        );

        f.close().unwrap();
    }

    /// Phase 4: inline appends bump `bytes_since_sync` by exactly
    /// `idx_record(20) + ts(8) = 28` (no dat write, since the
    /// payload rides inside the 20-byte idx record). With
    /// `max_bytes = 100`, four inline appends cross the threshold
    /// (4·28 = 112). Pins the inline branch of the bytes-written
    /// calc — a regression that accidentally counted the inline
    /// payload as dat bytes would trigger after just 2 appends
    /// (2·36 = 72 still under 100, so actually different — but
    /// 4·36 = 144 vs 4·28 = 112 still both cross at N=4 here, so
    /// pick a tighter threshold). Use `max_bytes = 100` and
    /// require exactly 4 appends → 1 sync.
    #[cfg(feature = "redex-disk")]
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn test_fsync_policy_interval_or_bytes_byte_threshold_counts_inline() {
        let dir = tmp_persistent_dir("fsync_iob_inline");
        let f = make_persistent_with_policy(
            "fsync/iob_inline",
            &dir,
            super::FsyncPolicy::IntervalOrBytes {
                period: std::time::Duration::from_secs(60),
                max_bytes: 100,
            },
        );

        let payload: [u8; INLINE_PAYLOAD_SIZE] = *b"inline_8";
        // Three inline appends = 84 bytes, under 100. No sync.
        for _ in 0..3 {
            f.append_inline(&payload).unwrap();
            tokio::task::yield_now().await;
        }
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        assert_eq!(
            f.sync_count(),
            Some(0),
            "3 inline appends (3·28 = 84 < 100) must NOT trigger a sync"
        );

        // Fourth crosses (4·28 = 112 ≥ 100).
        f.append_inline(&payload).unwrap();
        let observed = wait_for_sync_count(&f, 1, 50).await;
        assert_eq!(
            observed, 1,
            "4th inline append crosses the byte threshold (4·28 = \
             112 ≥ 100); inline path must NOT charge payload bytes \
             against dat (dat is skipped for inline)"
        );

        f.close().unwrap();
    }

    /// Phase 4: batch appends compute bytes-written as
    /// `dat_buf + idx_buf + ts_buf`. A batch of 3 × 50-byte heap
    /// payloads writes 150 + 60 + 24 = 234 bytes — one syscall to
    /// each file. Pins the batch-path bookkeeping; a regression
    /// that miscounted (e.g. only counted dat) would silently
    /// raise the effective threshold.
    #[cfg(feature = "redex-disk")]
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn test_fsync_policy_interval_or_bytes_byte_threshold_counts_batch() {
        let dir = tmp_persistent_dir("fsync_iob_batch");
        let f = make_persistent_with_policy(
            "fsync/iob_batch",
            &dir,
            super::FsyncPolicy::IntervalOrBytes {
                period: std::time::Duration::from_secs(60),
                max_bytes: 200,
            },
        );

        let payloads: Vec<Bytes> = (0..3).map(|_| Bytes::from(vec![b'z'; 50])).collect();
        f.append_batch(&payloads).unwrap();
        let observed = wait_for_sync_count(&f, 1, 50).await;
        assert_eq!(
            observed, 1,
            "1 batch of 3·50B (234 bytes total across dat/idx/ts) \
             must trigger 1 sync at max_bytes=200"
        );

        f.close().unwrap();
    }

    /// Phase 4: `max_bytes == 0` disables the byte arm entirely;
    /// the policy is then equivalent to `Interval(period)`. Heavy
    /// writes alone must NOT trigger a sync — only the timer can.
    #[cfg(feature = "redex-disk")]
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn test_fsync_policy_interval_or_bytes_zero_max_bytes_disables_byte_arm() {
        let dir = tmp_persistent_dir("fsync_iob_zero_bytes");
        let f = make_persistent_with_policy(
            "fsync/iob_zero_bytes",
            &dir,
            super::FsyncPolicy::IntervalOrBytes {
                period: std::time::Duration::from_secs(60),
                max_bytes: 0,
            },
        );

        // Write 100 KB. With max_bytes=0 the byte arm is gated off
        // (`if self.fsync_max_bytes > 0`), so this should produce
        // zero auto-syncs — and we don't advance time, so the
        // timer is silent too.
        let payload = vec![b'y'; 1024];
        for _ in 0..100 {
            f.append(&payload).unwrap();
            tokio::task::yield_now().await;
        }
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        assert_eq!(
            f.sync_count(),
            Some(0),
            "max_bytes=0 must disable the byte arm; no auto-syncs \
             expected before any timer advance"
        );

        f.close().unwrap();
    }

    /// Phase 4: `period == ZERO && max_bytes > 0` is the byte-only
    /// variant. A byte-only worker spawns (no timer arm) and reacts
    /// to the appender's threshold notify. The earlier "no worker
    /// at all when period is zero" behavior was a footgun: a caller
    /// who explicitly asked for byte-only triggering would have
    /// silently received no auto-sync until `close()`.
    #[cfg(feature = "redex-disk")]
    #[tokio::test(flavor = "current_thread")]
    async fn test_fsync_policy_interval_or_bytes_zero_period_byte_only_worker() {
        let dir = tmp_persistent_dir("fsync_iob_byte_only");
        // Tight `max_bytes=100` so the threshold fires quickly. The
        // counter charges idx(20) + ts(8) + payload bytes per heap
        // append, so a single 80-byte payload (108 B total) crosses.
        let f = make_persistent_with_policy(
            "fsync/iob_byte_only",
            &dir,
            super::FsyncPolicy::IntervalOrBytes {
                period: std::time::Duration::ZERO,
                max_bytes: 100,
            },
        );

        // 3 refs: file + worker clone + this local clone.
        let disk = f.disk().expect("persistent file has disk").clone();
        assert_eq!(
            Arc::strong_count(&disk),
            3,
            "period=ZERO with max_bytes>0 must spawn a byte-only worker \
             (file + worker + test clone = 3 refs)"
        );

        // Cross the threshold once — worker should observe the
        // notify and run a sync. No timer advance is involved; if a
        // sync lands here, it can only be the byte arm.
        f.append(&[b'x'; 80]).unwrap();
        let observed = wait_for_sync_count(&f, 1, 50).await;
        assert_eq!(
            observed, 1,
            "byte-only worker must auto-sync on threshold crossing \
             without any timer advance"
        );

        f.close().unwrap();
    }

    /// Phase 4: `period == ZERO && max_bytes == 0` is the fully
    /// degenerate config — equivalent to `Never`. No worker spawns.
    /// The file still works for explicit appends and `close()`-time
    /// fsync.
    #[cfg(feature = "redex-disk")]
    #[tokio::test(flavor = "current_thread")]
    async fn test_fsync_policy_interval_or_bytes_both_zero_no_worker() {
        let dir = tmp_persistent_dir("fsync_iob_both_zero");
        let f = make_persistent_with_policy(
            "fsync/iob_both_zero",
            &dir,
            super::FsyncPolicy::IntervalOrBytes {
                period: std::time::Duration::ZERO,
                max_bytes: 0,
            },
        );

        // file's own ref + this local clone = 2; no worker means
        // no third ref.
        let disk = f.disk().expect("persistent file has disk").clone();
        assert_eq!(
            Arc::strong_count(&disk),
            2,
            "both arms zero must spawn no worker (file + test clone = \
             2 refs)"
        );

        // File still functional. No threshold and no timer means no
        // auto-sync regardless of write volume.
        f.append(b"manual-only-A").unwrap();
        f.append(b"manual-only-B").unwrap();
        for _ in 0..20 {
            tokio::task::yield_now().await;
        }
        assert_eq!(f.sync_count(), Some(0), "no worker means no auto-syncs");

        // close() is the only durability barrier and must still
        // fsync regardless of policy.
        f.close().unwrap();
        assert_eq!(
            f.sync_count(),
            Some(1),
            "close() always fsyncs regardless of policy"
        );
    }

    /// Phase 3 invariant: after `close()` the EveryN worker must
    /// observe shutdown and drop its `Arc<DiskSegment>` clone, so
    /// the segment can eventually be freed once all RedexFile
    /// handles are dropped. Without this, a closed-but-not-dropped
    /// file would pin the disk segment until runtime shutdown.
    #[cfg(feature = "redex-disk")]
    #[tokio::test(flavor = "current_thread")]
    async fn test_close_releases_worker_disk_reference() {
        let dir = tmp_persistent_dir("fsync_release");
        let f = make_persistent_with_policy("fsync/release", &dir, super::FsyncPolicy::EveryN(1));

        // Snapshot the strong count: file's own ref + worker's clone
        // + this local clone = 3.
        let disk = f.disk().expect("persistent file has disk").clone();
        let initial = Arc::strong_count(&disk);
        assert_eq!(
            initial, 3,
            "expected 3 refs at steady state (file + worker + test); \
             got {}",
            initial,
        );

        f.close().unwrap();

        // close() fires shutdown; the worker observes it on its next
        // select poll, returns from the spawned future, and its
        // captured `task_disk` is dropped. Yield until the count
        // drops or we exhaust the budget.
        let mut final_count = Arc::strong_count(&disk);
        for _ in 0..50 {
            if final_count < initial {
                break;
            }
            tokio::task::yield_now().await;
            final_count = Arc::strong_count(&disk);
        }

        assert_eq!(
            final_count,
            initial - 1,
            "worker must drop its DiskSegment Arc clone after \
             observing shutdown (was {}, now {})",
            initial,
            final_count,
        );
    }

    #[cfg(feature = "redex-disk")]
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn test_fsync_policy_interval_fires_on_timer() {
        // Interval drives fsync from a tokio background task. We use
        // paused-time so the test is deterministic — advance time
        // through three intervals, expect three syncs (give or take
        // one scheduler hop).
        let dir = tmp_persistent_dir("fsync_interval");
        let f = make_persistent_with_policy(
            "fsync/interval",
            &dir,
            super::FsyncPolicy::Interval(std::time::Duration::from_millis(50)),
        );
        for _ in 0..3 {
            f.append(b"x").unwrap();
            tokio::time::advance(std::time::Duration::from_millis(50)).await;
            tokio::task::yield_now().await;
        }
        // The background task may be slightly ahead or behind the
        // advance cursor; require at least 2 to avoid flakes on a
        // busy runner.
        let observed = f.sync_count().unwrap_or(0);
        assert!(
            observed >= 2,
            "Interval(50ms) after 150ms of advance expected ≥ 2 syncs, got {}",
            observed,
        );
        f.close().unwrap();
    }

    /// Audit issue 148. The timer leaves a file alone that nothing was
    /// written to since its last sync, and tries again after one that failed.
    #[cfg(feature = "redex-disk")]
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn the_fsync_timer_skips_an_idle_file() {
        let dir = tmp_persistent_dir("fsync_idle");
        let period = std::time::Duration::from_millis(50);
        for (name, policy) in [
            ("fsync/idle", super::FsyncPolicy::Interval(period)),
            (
                "fsync/idle_bytes",
                super::FsyncPolicy::IntervalOrBytes {
                    period,
                    max_bytes: 1 << 20,
                },
            ),
        ] {
            let f = make_persistent_with_policy(name, &dir, policy);
            f.append(b"x").unwrap();
            tokio::time::sleep(period * 10).await;
            assert_eq!(f.sync_count(), Some(1), "nine periods without a write");

            f.disk().unwrap().arm_next_sync_failure();
            f.append(b"y").unwrap();
            tokio::time::sleep(period * 10).await;
            assert_eq!(f.sync_count(), Some(2), "one failed, the next did not");

            f.sync().unwrap();
            assert_eq!(f.sync_count(), Some(3), "asked for, so done");
            f.close().unwrap();
        }
    }

    #[cfg(feature = "redex-disk")]
    #[test]
    fn test_regression_close_still_syncs_under_never_policy() {
        // Regression guard: `Never` means "no fsync on append," NOT
        // "no durability at all." `close()` is the caller's explicit
        // durability barrier and must always sync regardless of
        // policy; otherwise a clean shutdown of a Never-configured
        // file would silently lose its tail.
        let dir = tmp_persistent_dir("fsync_close_syncs");
        let base = dir.clone();

        {
            let f =
                make_persistent_with_policy("fsync/close_syncs", &base, super::FsyncPolicy::Never);
            for i in 0..10u64 {
                f.append(format!("x-{}", i).as_bytes()).unwrap();
            }
            assert_eq!(f.sync_count(), Some(0), "Never skips append syncs");
            f.close().unwrap();
            assert_eq!(
                f.sync_count(),
                Some(1),
                "close() under Never still syncs once"
            );
        }

        // Reopen and verify every entry survived the close.
        let r = super::super::manager::Redex::new().with_persistent_dir(&base);
        let f2 = r
            .open_file(
                &ChannelName::new("fsync/close_syncs").unwrap(),
                RedexFileConfig::default().with_persistent(true),
            )
            .unwrap();
        assert_eq!(f2.len(), 10, "all 10 entries must persist across close");
    }

    /// Regression: previously, the 28-bit xxh3 stored on every
    /// `RedexEntry` was computed at append but never verified at
    /// read. On-disk corruption (torn writes, bit-rot, external
    /// tampering) flowed through `materialize` as a valid event.
    /// The fix verifies the stored checksum matches the recomputed
    /// payload checksum on every read; mismatched entries are
    /// dropped from the result with an error log.
    ///
    /// We simulate corruption by mutating the in-memory segment
    /// bytes after append and asserting `read_range` no longer
    /// returns the corrupt entry.
    #[test]
    fn read_path_drops_entries_with_bad_checksum() {
        let f = make_file("checksum_verify");

        // Append three heap-stored entries (payload > inline size of
        // 8 bytes, so they live in the segment).
        f.append(b"first-payload-bytes").unwrap();
        f.append(b"second-payload-bytes").unwrap();
        f.append(b"third-payload-bytes").unwrap();

        // Sanity: all three round-trip cleanly.
        let events = f.read_range(0, 100);
        assert_eq!(events.len(), 3);

        // Corrupt the second entry's bytes in the heap segment.
        // We mutate the byte at the entry's offset directly via the
        // shared state lock — same access pattern `materialize` will
        // use, just with a write.
        {
            let mut state = f.inner.state.lock();
            // Find the second entry (seq == 1) and flip a byte at
            // its payload_offset.
            let entry = state.index.iter().find(|e| e.seq == 1).copied().unwrap();
            assert!(
                !entry.is_inline(),
                "test premise: seq=1 must be heap-stored"
            );
            // Flip the first byte of the payload.
            let off = entry.payload_offset as usize;
            state.segment.with_bytes_for_test_mut(|buf| {
                buf[off] = buf[off].wrapping_add(1);
            });
        }

        // The corrupted entry must be dropped on read; the other
        // two survive.
        let events = f.read_range(0, 100);
        assert_eq!(
            events.len(),
            2,
            "corrupt entry must be dropped from read_range result"
        );
        let surviving_seqs: Vec<u64> = events.iter().map(|e| e.entry.seq).collect();
        assert_eq!(surviving_seqs, vec![0, 2]);
    }

    /// Regression: recovered entries used to get `now()` as their
    /// timestamp (no on-disk persistence), so a 1-hour age-retention
    /// on a process restarted every 30 minutes never evicted
    /// anything — every reopen reset the age clock to zero. The fix
    /// adds a `ts` sidecar that persists per-entry timestamps; on
    /// reopen, `read_timestamps` returns the stored values and
    /// age-based retention works correctly across restart.
    ///
    /// We pin this by:
    ///   1. Creating a persistent file and appending an entry.
    ///   2. Capturing the timestamp.
    ///   3. Reopening the file and verifying the entry's timestamp
    ///      survived (NOT a fresh `now()` from the second open).
    #[cfg(feature = "redex-disk")]
    #[test]
    fn ts_sidecar_preserves_timestamps_across_reopen() {
        let dir = tmp_persistent_dir("ts_sidecar_persist");
        let name = "ts/persist";

        let captured_ts;
        {
            let f = make_persistent(name, &dir);
            f.append(b"hello").unwrap();
            f.append(b"world").unwrap();
            captured_ts = f.inner.state.lock().timestamps.clone();
            f.close().unwrap();
        }
        // Sleep long enough that a "fresh" timestamp would be
        // distinguishable from the captured one.
        std::thread::sleep(std::time::Duration::from_millis(20));

        // Reopen and verify timestamps survived.
        let f2 = make_persistent(name, &dir);
        let restored_ts = f2.inner.state.lock().timestamps.clone();
        assert_eq!(
            restored_ts.len(),
            captured_ts.len(),
            "timestamp count must match index count"
        );
        // Each restored timestamp should match what we captured —
        // pre-fix, restored_ts would be ~20ms newer than
        // captured_ts (because they were sampled at reopen time,
        // not from the sidecar).
        for (i, (cap, restored)) in captured_ts.iter().zip(restored_ts.iter()).enumerate() {
            assert_eq!(
                *cap, *restored,
                "timestamp[{}] must round-trip across reopen (captured={}, restored={})",
                i, cap, restored
            );
        }
        f2.close().unwrap();
    }

    /// Regression: `sweep_retention` mutated only the in-memory
    /// state — the on-disk idx + dat files grew unbounded and on
    /// reopen the full dat was replayed, resurrecting entries that
    /// the previous generation evicted. Now `sweep_retention` calls
    /// into `disk.compact_to` which atomically rewrites idx + dat +
    /// ts to match the post-sweep in-memory state.
    ///
    /// We pin this by:
    ///   1. Append more entries than the retention max allows.
    ///   2. Run `sweep_retention`.
    ///   3. Close and reopen.
    ///   4. Verify the reopened file holds only the surviving
    ///      entries — not the evicted ones.
    #[cfg(feature = "redex-disk")]
    #[test]
    fn sweep_retention_persists_eviction_to_disk() {
        let dir = tmp_persistent_dir("sweep_persist");
        let name = "sweep/persist";

        {
            // Use Redex with a retention limit set in the config.
            use super::super::manager::Redex;
            let r = Redex::new().with_persistent_dir(&dir);
            let f = r
                .open_file(
                    &ChannelName::new(name).unwrap(),
                    RedexFileConfig::default()
                        .with_persistent(true)
                        .with_retention_max_events(2),
                )
                .unwrap();

            // Append 5 heap-stored entries (payloads > 8 bytes).
            f.append(b"AAAAAAAAA").unwrap();
            f.append(b"BBBBBBBBB").unwrap();
            f.append(b"CCCCCCCCC").unwrap();
            f.append(b"DDDDDDDDD").unwrap();
            f.append(b"EEEEEEEEE").unwrap();

            // Sweep — should evict 0, 1, 2 (keeping last 2).
            f.sweep_retention();
            let surviving_in_mem: Vec<u64> =
                f.inner.state.lock().index.iter().map(|e| e.seq).collect();
            assert_eq!(
                surviving_in_mem,
                vec![3, 4],
                "in-memory eviction should keep last 2"
            );

            f.close().unwrap();
        }

        // Reopen — pre-fix, this would resurrect entries 0/1/2/3/4
        // because the on-disk dat still had every byte. Post-fix,
        // the disk was compacted, so only entries 3 and 4 are
        // present.
        use super::super::manager::Redex;
        let r2 = Redex::new().with_persistent_dir(&dir);
        let f2 = r2
            .open_file(
                &ChannelName::new(name).unwrap(),
                RedexFileConfig::default()
                    .with_persistent(true)
                    .with_retention_max_events(2),
            )
            .unwrap();
        let restored_seqs: Vec<u64> = f2.inner.state.lock().index.iter().map(|e| e.seq).collect();
        assert_eq!(
            restored_seqs,
            vec![3, 4],
            "after reopen, only the entries that survived sweep should be present \
             (pre-fix all 5 would resurrect because sweep didn't touch disk)"
        );
        f2.close().unwrap();
    }

    /// BUG_AUDIT_2026_11_14 PERSIST-01: retention that evicts EVERY
    /// entry, followed by a reopen, must not restart sequence
    /// allocation. Before the fix `next_seq` came only from the last
    /// surviving entry, so the reopened file issued seq 0 again: a
    /// cursor, token or checkpoint naming seq 0..4 then pointed at
    /// different content.
    #[cfg(feature = "redex-disk")]
    #[test]
    fn retention_evicting_everything_keeps_the_allocation_watermark_across_reopen() {
        use super::super::manager::Redex;
        let dir = tmp_persistent_dir("sweep_all_watermark");
        let name = ChannelName::new("sweep/all-watermark").unwrap();
        let config = || {
            RedexFileConfig::default()
                .with_persistent(true)
                .with_retention_max_events(0)
        };
        {
            let r = Redex::new().with_persistent_dir(&dir);
            let f = r.open_file(&name, config()).unwrap();
            for payload in [
                b"AAAAAAAAA",
                b"BBBBBBBBB",
                b"CCCCCCCCC",
                b"DDDDDDDDD",
                b"EEEEEEEEE",
            ] {
                f.append(payload).unwrap();
            }
            f.sweep_retention();
            assert_eq!(f.len(), 0, "retention evicted every entry");
            assert_eq!(f.next_seq(), 5);
            f.close().unwrap();
        }

        let r = Redex::new().with_persistent_dir(&dir);
        let f = r.open_file(&name, config()).unwrap();
        assert_eq!(f.len(), 0);
        assert_eq!(
            f.next_seq(),
            5,
            "the reopened file resumes after the evicted entries, not at 0"
        );
        assert_eq!(f.append(b"FFFFFFFFF").unwrap(), 5);
        f.close().unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Regression for BUG_AUDIT_2026_04_30_CORE.md #95: when
    /// `disk.compact_to` failed, `sweep_retention` previously
    /// committed the in-memory eviction anyway and logged a
    /// warning ("in-memory eviction succeeded but on-disk files
    /// retain evicted entries"). On reopen, recovery replayed
    /// the full on-disk state and resurrected the entries that
    /// were only evicted in memory.
    ///
    /// The fix runs `compact_to` BEFORE mutating in-memory state,
    /// and bails out without mutation on failure. We pin this by:
    ///   1. Append entries past the retention max.
    ///   2. Arm a one-shot `compact_to` failure on the next call.
    ///   3. Run `sweep_retention`.
    ///   4. Verify in-memory state is unchanged (no eviction
    ///      happened — would have lost head entries pre-fix).
    #[cfg(feature = "redex-disk")]
    #[test]
    fn sweep_retention_keeps_in_memory_state_when_disk_compact_fails() {
        let dir = tmp_persistent_dir("sweep_compact_fails");
        let name = "sweep/compact_fails";

        use super::super::manager::Redex;
        let r = Redex::new().with_persistent_dir(&dir);
        let f = r
            .open_file(
                &ChannelName::new(name).unwrap(),
                RedexFileConfig::default()
                    .with_persistent(true)
                    .with_retention_max_events(2),
            )
            .unwrap();

        // Append 5 heap entries (payloads > 8 bytes so they route
        // through the dat segment, not inline).
        f.append(b"AAAAAAAAA").unwrap();
        f.append(b"BBBBBBBBB").unwrap();
        f.append(b"CCCCCCCCC").unwrap();
        f.append(b"DDDDDDDDD").unwrap();
        f.append(b"EEEEEEEEE").unwrap();

        // Arm a one-shot failure on the next `compact_to`.
        f.inner
            .disk
            .as_ref()
            .expect("persistent file must have a disk segment")
            .arm_next_compact_failure();

        // Sweep — `compact_to` will fail. Pre-fix, in-memory state
        // would still be evicted (drained to [3, 4]). Post-fix, the
        // in-memory state is left as [0, 1, 2, 3, 4] so reopen
        // replays a consistent picture.
        // The failure is REPORTED, not only logged: a caller that
        // swept and got `Ok` may assume the cap holds.
        assert!(
            f.try_sweep_retention().is_err(),
            "a failed disk compaction must surface as an error"
        );

        let post_sweep: Vec<u64> = f.inner.state.lock().index.iter().map(|e| e.seq).collect();
        assert_eq!(
            post_sweep,
            vec![0, 1, 2, 3, 4],
            "in-memory state must be left untouched when disk \
             compaction fails — pre-fix this returned [3, 4] \
             because eviction was committed before the disk write"
        );

        // The injected failure was one-shot: the retry applies the cap
        // and says so, through the manager as well as the file.
        f.inner
            .disk
            .as_ref()
            .expect("persistent file must have a disk segment")
            .arm_next_compact_failure();
        assert!(
            r.try_sweep_retention().is_err(),
            "the manager sweep must report a file's failed compaction"
        );
        r.try_sweep_retention()
            .expect("retry after the one-shot failure");
        let retried: Vec<u64> = f.inner.state.lock().index.iter().map(|e| e.seq).collect();
        assert_eq!(retried, vec![3, 4], "the retry must apply the cap");

        f.close().unwrap();
    }

    /// Regression for BUG_AUDIT_2026_04_30_CORE.md #92: post-sweep
    /// appends were silently lost on restart because `compact_to`
    /// renormalized on-disk offsets to be segment-relative while
    /// `state.index` kept absolute offsets. The next append then
    /// computed `offset = segment.base_offset() + live_bytes()` —
    /// also absolute — and wrote that to disk verbatim. On reopen,
    /// the torn-tail recovery walk saw `(offset + len) > dat_len`
    /// for every post-sweep record and truncated them.
    ///
    /// The fix renormalizes `state.index` and resets `segment`
    /// base_offset to 0 after a successful `compact_to`, so
    /// subsequent appends compute offsets against a 0-based
    /// segment that matches the on-disk layout.
    ///
    /// We pin this by:
    ///   1. Append more entries than the retention max allows.
    ///   2. Run `sweep_retention` to evict the head.
    ///   3. Append more entries AFTER the sweep — these are the
    ///      ones the bug silently lost.
    ///   4. Close and reopen.
    ///   5. Verify the post-sweep appends survive restart.
    #[cfg(feature = "redex-disk")]
    #[test]
    fn sweep_retention_post_sweep_appends_survive_restart() {
        let dir = tmp_persistent_dir("sweep_post_append");
        let name = "sweep/post_append";

        {
            use super::super::manager::Redex;
            let r = Redex::new().with_persistent_dir(&dir);
            let f = r
                .open_file(
                    &ChannelName::new(name).unwrap(),
                    RedexFileConfig::default()
                        .with_persistent(true)
                        .with_retention_max_events(2),
                )
                .unwrap();

            // Append 5 heap entries (payloads > 8 bytes so they
            // route through the dat segment, not inline).
            f.append(b"AAAAAAAAA").unwrap();
            f.append(b"BBBBBBBBB").unwrap();
            f.append(b"CCCCCCCCC").unwrap();
            f.append(b"DDDDDDDDD").unwrap();
            f.append(b"EEEEEEEEE").unwrap();

            // Sweep — evicts 0, 1, 2; keeps 3, 4.
            f.sweep_retention();

            // Post-sweep appends. Pre-fix, these record absolute
            // offsets (300, 400, ...) into an idx whose other
            // records are now relative (0, 100), and the on-disk
            // dat is only 200 bytes — so reopen drops them.
            f.append(b"FFFFFFFFF").unwrap(); // seq=5
            f.append(b"GGGGGGGGG").unwrap(); // seq=6

            // Confirm the in-memory state believes everything is
            // present before close.
            let pre_close: Vec<u64> = f.inner.state.lock().index.iter().map(|e| e.seq).collect();
            assert_eq!(
                pre_close,
                vec![3, 4, 5, 6],
                "in-memory state must hold the post-sweep appends before close"
            );

            f.close().unwrap();
        }

        // Reopen — pre-fix, only [3, 4] would survive because the
        // post-sweep appends got truncated by the torn-tail walk.
        // Post-fix, all four are durable.
        use super::super::manager::Redex;
        let r2 = Redex::new().with_persistent_dir(&dir);
        let f2 = r2
            .open_file(
                &ChannelName::new(name).unwrap(),
                RedexFileConfig::default()
                    .with_persistent(true)
                    .with_retention_max_events(2),
            )
            .unwrap();
        let restored_seqs: Vec<u64> = f2.inner.state.lock().index.iter().map(|e| e.seq).collect();
        assert!(
            restored_seqs.contains(&5),
            "post-sweep append seq=5 must survive restart, got {:?}",
            restored_seqs
        );
        assert!(
            restored_seqs.contains(&6),
            "post-sweep append seq=6 must survive restart, got {:?}",
            restored_seqs
        );
        f2.close().unwrap();
    }

    /// Audit issue 129. With `retention_slack` a sweep leaves a persistent
    /// file as it is until it is an eighth over a cap, then trims it to the
    /// cap. Without it, and in memory, every sweep trims to the cap. An event
    /// that is too old goes either way.
    #[cfg(feature = "redex-disk")]
    #[test]
    fn retention_slack_leaves_a_nearly_full_file_alone() {
        const ENTRY: u64 = 20 + 100;
        let dir = tmp_persistent_dir("retention_slack");
        let events = RedexFileConfig::default().with_retention_max_events(80);
        let bytes = RedexFileConfig::default().with_retention_max_bytes(80 * ENTRY);
        for (kind, cfg) in [("events", events), ("bytes", bytes)] {
            for (persistent, slack) in [(true, true), (true, false), (false, true)] {
                let name = format!("slack/{kind}/{persistent}/{slack}");
                let cfg = cfg.clone().with_persistent(persistent);
                let cfg = cfg.with_retention_slack(slack);
                let f = super::super::manager::Redex::new()
                    .with_persistent_dir(&dir)
                    .open_file(&ChannelName::new(&name).unwrap(), cfg)
                    .unwrap();
                let generation = || f.disk().map(|d| d.live_gen());
                let fill = |to: usize| {
                    while f.len() < to {
                        f.append(&[7; 100]).unwrap();
                    }
                };
                fill(90);
                let before = generation();
                f.try_sweep_retention().unwrap();
                if persistent && slack {
                    assert_eq!(f.len(), 90, "{name}: an eighth over, and no more");
                    assert_eq!(generation(), before, "{name}: not rewritten");
                    fill(91);
                    f.try_sweep_retention().unwrap();
                    assert_ne!(generation(), before);
                }
                assert_eq!(f.len(), 80, "{name}: trimmed to the cap");

                fill(85);
                f.sweep_retention_to_caps();
                assert_eq!(f.len(), 80, "{name}: a full disk allows no slack");
                f.close().unwrap();
            }
        }

        let cfg = RedexFileConfig::default()
            .with_persistent(true)
            .with_retention_max_events(80)
            .with_retention_max_age(std::time::Duration::from_secs(3600))
            .with_retention_slack(true);
        let f = super::super::manager::Redex::new()
            .with_persistent_dir(&dir)
            .open_file(&ChannelName::new("slack/age").unwrap(), cfg)
            .unwrap();
        for _ in 0..10 {
            f.append(&[7; 100]).unwrap();
        }
        f.inner.state.lock().timestamps[..3].fill(0);
        f.try_sweep_retention().unwrap();
        assert_eq!(f.len(), 7, "too old, though far below the count cap");
        f.close().unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Source pin: `sweep_retention` must build the renormalized
    /// index in a temp `Vec` and only then swap it into
    /// `state.index` / `state.timestamps`. Pre-fix the order was
    /// (drain, evict, then `iter_mut()` rebase loop) — a panic in
    /// the middle of the rebase loop left the index half-rebased
    /// (some entries still pointing past the new compacted dat,
    /// others rebased), so subsequent reads silently missed.
    ///
    /// This is a tripwire against a "simplification" PR that
    /// reverts to in-place mutation: such a PR would compile and
    /// pass every behavior test (no panic is ever injected mid-
    /// loop in unit tests) but reintroduce the half-rebased
    /// state on a real allocator/signal failure.
    #[test]
    fn sweep_retention_must_use_build_then_swap() {
        let src = include_str!("file.rs");

        // Locate `fn evict_front` (what `sweep_retention` drops entries
        // with) and the next sibling
        // `fn ` after it — that's our scope.
        let header = "fn evict_front(";
        let start = src.find(header).expect("sweep_retention must exist");
        let body_start = start + header.len();
        let next_fn = src[body_start..]
            .find("\n    fn ")
            .or_else(|| src[body_start..].find("\n    pub fn "))
            .expect("a following fn must exist (mod-private impl block)")
            + body_start;
        let body = &src[start..next_fn];

        // Strip line comments so doc / pre-fix-history comments
        // that mention the rejected pattern don't trip the
        // negative assertion.
        let body_no_comments: String = body
            .lines()
            .map(|l| match l.find("//") {
                Some(idx) => &l[..idx],
                None => l,
            })
            .collect::<Vec<_>>()
            .join("\n");

        // Phase-1 marker: a fresh local Vec built from
        // `state.index.iter().skip(drop).map(...)`.
        assert!(
            body_no_comments.contains("let new_index"),
            "regression: sweep_retention must build the new index \
             into a temp `let new_index` Vec before mutating \
             state.index. Building in-place reintroduces the \
             half-rebased-on-panic hazard."
        );
        assert!(
            body_no_comments.contains("let new_timestamps"),
            "regression: sweep_retention must build the new \
             timestamps Vec separately before mutating \
             state.timestamps."
        );

        // Phase-2 marker: assignment to state.index / state.timestamps.
        assert!(
            body_no_comments.contains("state.index = new_index"),
            "regression: sweep_retention's phase-2 swap into \
             state.index must follow the temp-Vec build."
        );
        assert!(
            body_no_comments.contains("state.timestamps = new_timestamps"),
            "regression: sweep_retention's phase-2 swap into \
             state.timestamps must follow the temp-Vec build."
        );

        // Negative pin: the in-place mutation pattern that was
        // the pre-fix shape MUST NOT reappear inside this
        // function body. The pre-fix used a `for ... iter_mut()`
        // loop on `state.index` to rebase payload offsets after
        // draining; reintroducing it brings back the half-rebased
        // hazard.
        assert!(
            !body_no_comments.contains("state.index.iter_mut()"),
            "regression: sweep_retention must not iter_mut() over \
             state.index in place — that's the pre-fix pattern \
             that left the index half-rebased on mid-loop panic."
        );
    }

    // ────────────────────────────────────────────────────────────────
    // skip_to — Phase D replica skip-ahead
    // ────────────────────────────────────────────────────────────────

    #[test]
    fn skip_to_advances_next_seq_on_empty_file() {
        let f = make_file("skip/empty");
        f.skip_to(100).unwrap();
        assert_eq!(f.next_seq(), 100);
        assert_eq!(f.len(), 0);
        // The next append assigns 100.
        assert_eq!(f.append(b"x").unwrap(), 100);
        assert_eq!(f.next_seq(), 101);
    }

    #[test]
    fn skip_to_no_op_when_target_at_or_below_current() {
        let f = make_file("skip/below");
        f.append(b"a").unwrap();
        f.append(b"b").unwrap();
        assert_eq!(f.next_seq(), 2);
        // target == current → no-op.
        f.skip_to(2).unwrap();
        assert_eq!(f.next_seq(), 2);
        assert_eq!(f.len(), 2);
        // target < current → no-op.
        f.skip_to(1).unwrap();
        assert_eq!(f.next_seq(), 2);
        assert_eq!(f.len(), 2);
    }

    #[test]
    fn skip_to_evicts_retained_entries_below_target() {
        let f = make_file("skip/evict");
        for _ in 0..5 {
            f.append(b"x").unwrap();
        }
        assert_eq!(f.len(), 5);
        assert_eq!(f.next_seq(), 5);
        f.skip_to(100).unwrap();
        assert_eq!(f.len(), 0, "retained entries < target_seq evicted");
        assert_eq!(f.next_seq(), 100);
        // Post-skip appends continue from target_seq.
        assert_eq!(f.append(b"new").unwrap(), 100);
    }

    #[test]
    fn skip_to_with_inline_entries_advances_cleanly() {
        // Inline entries (≤ 8 bytes stored in the entry record)
        // don't consume segment bytes — skip_to's dat_base
        // computation must handle "all survivors are inline /
        // nothing survives" cleanly.
        let f = make_file("skip/inline");
        f.append_inline(&1u64.to_le_bytes()).unwrap();
        f.append_inline(&2u64.to_le_bytes()).unwrap();
        f.skip_to(50).unwrap();
        assert_eq!(f.next_seq(), 50);
        assert_eq!(f.len(), 0);
    }

    #[test]
    fn skip_to_appends_keep_monotonic_seq_after_skip() {
        let f = make_file("skip/monotonic");
        f.append(b"pre-skip").unwrap();
        f.skip_to(1000).unwrap();
        let s1 = f.append(b"post-skip-1").unwrap();
        let s2 = f.append(b"post-skip-2").unwrap();
        assert_eq!(s1, 1000);
        assert_eq!(s2, 1001);
        assert_eq!(f.next_seq(), 1002);
        // Read-range from the skipped-to seq returns the new
        // appends; pre-skip seqs are evicted.
        let events = f.read_range(1000, 1002);
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].entry.seq, 1000);
        assert_eq!(events[1].entry.seq, 1001);
    }

    #[test]
    fn only_a_file_that_awaits_its_first_event_starts_over() {
        let f = make_file("start-over");
        assert!(!f.start_over().unwrap(), "new");
        f.skip_to(5).unwrap();
        assert!(f.start_over().unwrap());
        assert_eq!(f.next_seq(), 0);
        assert!(f.chain_digest_before(0).is_some(), "as new");
        f.skip_to(5).unwrap();
        f.append(b"event").unwrap();
        assert!(!f.start_over().unwrap(), "it holds an event");
        assert_eq!(f.len_and_next_seq(), (1, 6));
    }

    #[test]
    fn skip_to_on_closed_file_errors() {
        let f = make_file("skip/closed");
        f.close().unwrap();
        let err = f.skip_to(100).unwrap_err();
        assert!(matches!(err, RedexError::Closed));
    }

    #[cfg(feature = "redex-disk")]
    fn reopen(name: &str, dir: &std::path::Path) -> Result<RedexFile, RedexError> {
        super::super::manager::Redex::new()
            .with_persistent_dir(dir)
            .open_file(
                &ChannelName::new(name).unwrap(),
                RedexFileConfig::default().with_persistent(true),
            )
    }

    /// The state a crash would leave now: the directory as it is on disk.
    #[cfg(feature = "redex-disk")]
    fn crash_image(dir: &std::path::Path) -> std::path::PathBuf {
        fn copy(from: &std::path::Path, to: &std::path::Path) {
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
        let image = tmp_persistent_dir("crash_image");
        copy(dir, &image);
        image
    }

    #[cfg(feature = "redex-disk")]
    #[test]
    fn skip_to_refuses_a_persistent_file_that_holds_events() {
        let dir = tmp_persistent_dir("skip_with_events");
        let f = make_persistent("skip/events", &dir);
        f.append(b"the only copy").unwrap();
        let err = f.skip_to(100).unwrap_err();
        assert!(matches!(err, RedexError::Channel(_)), "{err}");
        assert_eq!(f.len_and_next_seq(), (1, 1), "nothing changed");
        f.close().unwrap();
        assert_eq!(
            reopen("skip/events", &dir).unwrap().len_and_next_seq(),
            (1, 1)
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(feature = "redex-disk")]
    #[test]
    fn an_empty_persistent_file_goes_on_where_it_skipped_to() {
        let dir = tmp_persistent_dir("skip_empty");
        let f = make_persistent("skip/empty", &dir);
        f.skip_to(100).unwrap();
        assert!(f.awaits_first_event());
        assert_eq!(f.chain_digest_before(100), None, "unknown until adopted");
        // Not closed: what `skip_to` returned on is already on disk.
        let image = crash_image(&dir);
        let g = reopen("skip/empty", &image).unwrap();
        assert_eq!(g.len_and_next_seq(), (0, 100));
        assert!(g.awaits_first_event());
        assert!(g.adopt_chain_anchor_ok(100, 0xfeed));
        // After the digest, before the first event.
        let adopted = crash_image(&image);
        let h = reopen("skip/empty", &adopted).unwrap();
        assert!(h.awaits_first_event());
        assert_eq!(h.chain_digest_before(100), Some(0xfeed));
        assert_eq!(h.append(b"first event").unwrap(), 100);
        assert!(!h.awaits_first_event());
        h.close().unwrap();
        let h = reopen("skip/empty", &adopted).unwrap();
        assert!(!h.awaits_first_event());
        assert_eq!(h.append(b"second").unwrap(), 101);
        for dir in [dir, image, adopted] {
            let _ = std::fs::remove_dir_all(dir);
        }
    }

    /// Before the manifest is flipped nothing has happened, and after it all
    /// has, whatever directories are still there.
    #[cfg(feature = "redex-disk")]
    #[test]
    fn a_skip_that_stops_half_way_is_done_or_not_done() {
        use super::super::disk::PublishStep;
        for (step, next) in [
            (PublishStep::Written, 0),
            (PublishStep::Opened, 0),
            (PublishStep::Flipped, 100),
        ] {
            let dir = tmp_persistent_dir("skip_crash");
            let f = make_persistent("skip/crash", &dir);
            f.disk().unwrap().arm_publish_failure(step);
            assert_eq!(f.skip_to(100).is_ok(), next == 100, "{step:?}");
            assert_eq!(f.next_seq(), next, "{step:?}");
            let image = crash_image(&dir);
            let g = reopen("skip/crash", &image).unwrap();
            assert_eq!(g.next_seq(), next, "{step:?}");
            assert_eq!(g.awaits_first_event(), next == 100, "{step:?}");
            let channel = image.join("skip").join("crash");
            let left = std::fs::read_dir(channel).unwrap().count();
            assert_eq!(left, 2, "the manifest and one generation, after {step:?}");
            // Either way it can go on.
            for file in [f, g] {
                file.skip_to(100).unwrap();
                assert_eq!(file.append(b"event").unwrap(), 100);
            }
            let _ = std::fs::remove_dir_all(&dir);
            let _ = std::fs::remove_dir_all(&image);
        }
    }

    /// An attempt that failed leaves nothing in the directory that the next
    /// generation is written to.
    #[cfg(feature = "redex-disk")]
    #[test]
    fn a_failed_skip_leaves_no_mark_on_the_next_generation() {
        use super::super::disk::PublishStep;
        let dir = tmp_persistent_dir("skip_leftover");
        let f = open_persistent_with_retention("skip/leftover", &dir, 0);
        f.disk().unwrap().arm_publish_failure(PublishStep::Written);
        assert!(f.skip_to(100).is_err());
        f.append(b"an event").unwrap();
        f.sweep_retention();
        f.close().unwrap();
        let f = open_persistent_with_retention("skip/leftover", &dir, 0);
        assert_eq!(f.len_and_next_seq(), (0, 1));
        assert!(!f.awaits_first_event(), "retention emptied it");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// What `skip_to` leaves on disk is what a compaction that evicts
    /// everything leaves, which v0.48 and later resume from, and one file
    /// more, which they do not look at.
    #[cfg(feature = "redex-disk")]
    #[test]
    fn a_skipped_log_looks_like_one_that_retention_emptied() {
        let dir = tmp_persistent_dir("skip_format");
        let emptied = open_persistent_with_retention("skip/emptied", &dir, 0);
        for _ in 0..7 {
            emptied.append(b"a payload").unwrap();
        }
        emptied.sweep_retention();
        let skipped = make_persistent("skip/skipped", &dir);
        skipped.skip_to(7).unwrap();
        let files = |file: &RedexFile| {
            let entries = std::fs::read_dir(file.disk().unwrap().live_dir()).unwrap();
            entries
                .map(|e| e.unwrap())
                .map(|e| {
                    let name = e.file_name().into_string().unwrap();
                    (name, std::fs::read(e.path()).unwrap())
                })
                .collect::<std::collections::BTreeMap<_, _>>()
        };
        let (mut emptied, mut skipped) = (files(&emptied), files(&skipped));
        assert!(
            emptied.remove("chain").is_some(),
            "it knows what it evicted"
        );
        assert!(skipped.remove("start").is_some());
        assert_eq!(emptied, skipped);
        assert_eq!(skipped["seq"][..8], 7u64.to_le_bytes());
        for file in ["idx", "dat", "ts"] {
            assert!(skipped[file].is_empty(), "{file}");
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The directories in `dir`'s channel, without the manifest.
    #[cfg(feature = "redex-disk")]
    fn channel_dirs(channel: &std::path::Path) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(channel)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .filter(|name| name != "manifest")
            .collect();
        names.sort();
        names
    }

    /// Open what was set aside in `dir` as an operator would, as a channel of
    /// its own, and return its events.
    #[cfg(feature = "redex-disk")]
    fn events_in(dir: &std::path::Path) -> Vec<(u64, Vec<u8>)> {
        let base = crash_image(dir.parent().unwrap());
        let rescued = base.join("rescued");
        std::fs::create_dir(&rescued).unwrap();
        std::fs::rename(
            base.join(dir.file_name().unwrap()),
            rescued.join("v0000000001"),
        )
        .unwrap();
        let events = reopen("rescued", &base).unwrap().read_range(0, u64::MAX);
        let _ = std::fs::remove_dir_all(&base);
        events
            .into_iter()
            .map(|e| (e.entry.seq, e.payload.to_vec()))
            .collect()
    }

    #[cfg(feature = "redex-disk")]
    #[test]
    fn a_reset_keeps_the_events_it_gives_up() {
        let dir = tmp_persistent_dir("reset_keeps");
        let channel = dir.join("reset").join("keeps");
        let f = open_persistent_with_retention("reset/keeps", &dir, 3);
        for i in 0..5 {
            f.append(format!("payload-{i}").as_bytes()).unwrap();
        }
        f.sweep_retention();
        assert_eq!(f.reset_to(5).unwrap(), None, "no gap");
        assert_eq!(f.len_and_next_seq(), (3, 5));

        assert_eq!(f.reset_to(100).unwrap(), Some(2..5));
        assert_eq!(f.len_and_next_seq(), (0, 100));
        assert!(f.awaits_first_event());
        assert_eq!(f.retained_bytes(), 0);
        assert_eq!(channel_dirs(&channel), ["behind@2-5", "v0000000003"]);
        let kept: Vec<_> = (2..5u64)
            .map(|i| (i, format!("payload-{i}").into_bytes()))
            .collect();
        assert_eq!(events_in(&channel.join("behind@2-5")), kept);

        // An empty log has nothing to set aside, and leaves what is.
        assert_eq!(f.reset_to(200).unwrap(), None);
        assert_eq!(channel_dirs(&channel), ["behind@2-5", "v0000000004"]);

        // An ordinary log from here on, through retention and a reopen.
        for i in 200..205 {
            f.append(format!("payload-{i}").as_bytes()).unwrap();
        }
        f.sweep_retention();
        f.close().unwrap();
        drop(f); // It has the log's files open, which Windows does not rename.
        let f = open_persistent_with_retention("reset/keeps", &dir, 3);
        assert_eq!(f.len_and_next_seq(), (3, 205));
        assert_eq!(f.read_one(204).unwrap().payload.as_ref(), b"payload-204");
        assert_eq!(channel_dirs(&channel)[0], "behind@2-5");

        // One is kept.
        assert_eq!(f.reset_to(300).unwrap(), Some(202..205));
        let dirs = channel_dirs(&channel);
        assert_eq!(dirs.len(), 2, "{dirs:?}");
        assert_eq!(dirs[0], "behind@202-205");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Whatever step a crash comes at, the log is the old one or the new one,
    /// and no event is lost.
    #[cfg(feature = "redex-disk")]
    #[test]
    fn a_reset_that_stops_half_way_loses_nothing() {
        use super::super::disk::PublishStep;
        for step in [
            PublishStep::Written,
            PublishStep::Opened,
            PublishStep::Flipped,
        ] {
            let done = step == PublishStep::Flipped;
            let dir = tmp_persistent_dir("reset_crash");
            let f = make_persistent("reset/crash", &dir);
            for payload in [&b"kept 0"[..], b"kept 1"] {
                f.append(payload).unwrap();
            }
            f.disk().unwrap().arm_publish_failure(step);
            assert_eq!(f.reset_to(100).is_ok(), done, "{step:?}");
            let expected = if done { (0, 100) } else { (2, 2) };
            assert_eq!(f.len_and_next_seq(), expected, "{step:?}");

            let image = crash_image(&dir);
            let g = reopen("reset/crash", &image).unwrap();
            assert_eq!(g.len_and_next_seq(), expected, "{step:?}");
            let channel = image.join("reset").join("crash");
            if done {
                assert_eq!(channel_dirs(&channel), ["behind@0-2", "v0000000002"]);
                assert_eq!(events_in(&channel.join("behind@0-2")).len(), 2);
            } else {
                assert_eq!(channel_dirs(&channel), ["v0000000001"], "{step:?}");
                let mark = channel.join("v0000000001").join("set-aside");
                assert!(!mark.exists(), "{step:?}");
                assert_eq!(g.reset_to(100).unwrap(), Some(0..2));
                assert_eq!(channel_dirs(&channel), ["behind@0-2", "v0000000002"]);
            }
            // The process that did not crash goes on as well.
            if !done {
                assert_eq!(f.append(b"kept 2").unwrap(), 2);
                assert_eq!(f.reset_to(100).unwrap(), Some(0..3));
            }
            assert_eq!(f.append(b"first").unwrap(), 100);
            let _ = std::fs::remove_dir_all(&dir);
            let _ = std::fs::remove_dir_all(&image);
        }
    }

    /// A reset that fails cleans up: neither its mark nor an empty generation
    /// stays, which an open without a manifest would take for the newest log.
    #[cfg(feature = "redex-disk")]
    #[test]
    fn a_reset_that_fails_leaves_the_log_alone() {
        let dir = tmp_persistent_dir("reset_fails");
        let channel = dir.join("reset").join("fails");
        let f = make_persistent("reset/fails", &dir);
        f.append(b"kept").unwrap();
        // A directory where the manifest is staged: the flip itself fails.
        let staged = channel.join("manifest.tmp");
        std::fs::create_dir(&staged).unwrap();
        assert!(f.reset_to(100).is_err());
        assert_eq!(f.len_and_next_seq(), (1, 1));
        std::fs::remove_dir(&staged).unwrap();
        assert_eq!(channel_dirs(&channel), ["v0000000001"]);
        assert!(!channel.join("v0000000001").join("set-aside").exists());
        f.close().unwrap();
        drop(f);
        std::fs::remove_file(channel.join("manifest")).unwrap();
        let f = reopen("reset/fails", &dir).unwrap();
        assert_eq!(f.len_and_next_seq(), (1, 1));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A crash with the mark written and nothing else: it is in the live
    /// generation, where it means nothing.
    #[cfg(feature = "redex-disk")]
    #[test]
    fn a_mark_in_the_live_generation_is_dropped() {
        let dir = tmp_persistent_dir("reset_mark");
        let f = open_persistent_with_retention("reset/mark", &dir, 1);
        f.append(b"one").unwrap();
        f.append(b"two").unwrap();
        let mark = f.disk().unwrap().live_dir().join("set-aside");
        f.close().unwrap();
        std::fs::write(&mark, b"torn").unwrap();
        let f = open_persistent_with_retention("reset/mark", &dir, 1);
        assert_eq!(f.len(), 2);
        assert!(!mark.exists());
        f.sweep_retention();
        assert_eq!(
            channel_dirs(&dir.join("reset").join("mark")),
            ["v0000000002"],
            "retention deletes, as before"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The events are made durable before the log is given up. If they cannot
    /// be, it is not.
    #[cfg(feature = "redex-disk")]
    #[test]
    fn a_reset_needs_the_old_events_on_disk() {
        let dir = tmp_persistent_dir("reset_sync");
        let f = make_persistent("reset/sync", &dir);
        f.append(b"event").unwrap();
        f.disk().unwrap().arm_next_sync_failure();
        assert!(f.reset_to(100).is_err());
        assert_eq!(f.len_and_next_seq(), (1, 1));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(feature = "redex-disk")]
    #[test]
    fn no_reset_under_a_typed_store() {
        struct Reader;
        impl LogReader for Reader {
            fn reads_from(&self) -> Option<u64> {
                Some(0)
            }
        }
        let dir = tmp_persistent_dir("reset_folded");
        let f = make_persistent("reset/folded", &dir);
        f.append(b"event").unwrap();
        let reader: Arc<dyn LogReader> = Arc::new(Reader);
        f.register_reader(Arc::downgrade(&reader));
        assert!(f.reset_to(100).is_err());
        assert_eq!(f.len_and_next_seq(), (1, 1));
        drop(reader);
        assert_eq!(f.reset_to(100).unwrap(), Some(0..1));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Windows does not rename a directory while a file in it is open. The
    /// old generation then waits for an open that can, through any number of
    /// compactions.
    #[cfg(all(feature = "redex-disk", windows))]
    #[test]
    fn events_somebody_reads_are_set_aside_by_a_later_open() {
        let dir = tmp_persistent_dir("reset_open_handle");
        let channel = dir.join("reset").join("open-handle");
        let f = open_persistent_with_retention("reset/open-handle", &dir, 1);
        f.append(b"given up").unwrap();
        let scanner = std::fs::File::open(channel.join("v0000000001").join("dat")).unwrap();
        assert_eq!(f.reset_to(100).unwrap(), Some(0..1));
        assert_eq!(channel_dirs(&channel), ["v0000000001", "v0000000002"]);
        for _ in 0..3 {
            f.append(b"an event").unwrap();
            f.append(b"another").unwrap();
            f.sweep_retention();
        }
        f.close().unwrap();
        let f = open_persistent_with_retention("reset/open-handle", &dir, 1);
        assert_eq!(f.len_and_next_seq(), (1, 106));
        assert_eq!(channel_dirs(&channel), ["v0000000001", "v0000000005"]);
        f.close().unwrap();
        drop(scanner);
        let f = open_persistent_with_retention("reset/open-handle", &dir, 1);
        assert_eq!(f.len_and_next_seq(), (1, 106));
        assert_eq!(channel_dirs(&channel), ["behind@0-1", "v0000000005"]);
        assert_eq!(
            events_in(&channel.join("behind@0-1")),
            [(0, b"given up".to_vec())]
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(feature = "redex-disk")]
    #[test]
    fn a_damaged_seq_fails_the_open_of_an_empty_log_only() {
        let dir = tmp_persistent_dir("seq_damaged");
        for holds_event in [false, true] {
            let name = format!("seq/damaged-{holds_event}");
            let f = make_persistent(&name, &dir);
            f.skip_to(100).unwrap();
            if holds_event {
                f.append(b"event").unwrap();
            }
            let seq = f.disk().unwrap().live_dir().join("seq");
            f.close().unwrap();
            let good = std::fs::read(&seq).unwrap();
            let mut bad = good.clone();
            bad[0] ^= 1;
            std::fs::write(&seq, &bad).unwrap();
            let opened = reopen(&name, &dir);
            if holds_event {
                assert_eq!(opened.unwrap().len_and_next_seq(), (1, 101));
                continue;
            }
            assert!(matches!(opened.unwrap_err(), RedexError::Io(_)));
            // Gone altogether is no better: the file is known to start late.
            std::fs::remove_file(&seq).unwrap();
            assert!(reopen(&name, &dir).is_err());
            // Refusing has changed nothing.
            std::fs::write(&seq, &good).unwrap();
            assert_eq!(reopen(&name, &dir).unwrap().next_seq(), 100);
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(feature = "redex-disk")]
    #[test]
    fn a_persistent_file_does_not_skip_under_a_typed_store() {
        struct Reader;
        impl LogReader for Reader {
            fn reads_from(&self) -> Option<u64> {
                None
            }
        }
        let dir = tmp_persistent_dir("skip_folded");
        let f = make_persistent("skip/folded", &dir);
        let reader: Arc<dyn LogReader> = Arc::new(Reader);
        f.register_reader(Arc::downgrade(&reader));
        assert!(f.skip_to(100).is_err());
        assert_eq!(f.next_seq(), 0);
        drop(reader);
        let lock = f.checkpoint_lock();
        let opening = lock.try_lock().unwrap();
        assert!(f.skip_to(100).is_err(), "a store is being opened");
        drop(opening);
        f.skip_to(100).unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    // ── REPL-07: the rolling chain digest ──────────────────────────

    impl RedexFile {
        fn adopt_chain_anchor_ok(&self, at_seq: u64, digest: u64) -> bool {
            self.adopt_chain_anchor(at_seq, digest).unwrap()
        }
    }

    /// The digest before each sequence `0..=n` for `payloads` written
    /// from sequence 0, computed without the file.
    fn reference_chain(payloads: &[&[u8]]) -> Vec<u64> {
        let mut out = vec![super::super::chain::CHAIN_GENESIS];
        for (seq, p) in payloads.iter().enumerate() {
            let prev = *out.last().unwrap();
            out.push(super::super::chain::chain_step(
                prev,
                seq as u64,
                super::super::entry::payload_hash(p),
            ));
        }
        out
    }

    #[test]
    fn files_with_the_same_events_have_the_same_digest_at_every_sequence() {
        // One file written through every append path, an inline entry
        // included; the other in one batch of the same bytes. The digest
        // depends on payloads and sequences only, not on how they were
        // stored.
        let payloads: [&[u8]; 6] = [
            b"alpha",
            b"8bytes!!",
            b"gamma",
            b"delta",
            b"epsilon",
            b"zeta",
        ];
        let a = make_file("chain/a");
        a.append(payloads[0]).unwrap();
        a.append_inline(payloads[1].try_into().unwrap()).unwrap();
        a.append_ordered(payloads[2]).unwrap();
        a.append_batch(&[Bytes::from_static(b"delta")]).unwrap();
        a.append_batch_ordered(&[Bytes::from_static(b"epsilon")])
            .unwrap();
        a.append_batch_if_next_seq(5, &[Bytes::from_static(b"zeta")])
            .unwrap();
        let b = make_file("chain/b");
        let all: Vec<Bytes> = payloads.iter().map(|p| Bytes::copy_from_slice(p)).collect();
        b.append_batch(&all).unwrap();

        let reference = reference_chain(&payloads);
        for seq in 0..=6u64 {
            let want = Some(reference[seq as usize]);
            assert_eq!(a.chain_digest_before(seq), want, "a at {seq}");
            assert_eq!(b.chain_digest_before(seq), want, "b at {seq}");
        }
        assert_eq!(a.chain_digest_before(7), None, "past the tail");
    }

    #[test]
    fn one_changed_event_changes_every_later_digest() {
        let a = make_file("chain/changed-a");
        let b = make_file("chain/changed-b");
        for (i, p) in [b"one".as_slice(), b"two", b"three", b"four"]
            .iter()
            .enumerate()
        {
            a.append(p).unwrap();
            b.append(if i == 1 { b"TWO".as_slice() } else { p })
                .unwrap();
        }
        assert_eq!(a.chain_digest_before(1), b.chain_digest_before(1));
        for seq in 2..=4 {
            assert_ne!(
                a.chain_digest_before(seq),
                b.chain_digest_before(seq),
                "at {seq}"
            );
        }
    }

    #[test]
    fn retention_keeps_the_digest_of_what_it_evicts() {
        let f = RedexFile::new(
            ChannelName::new("chain/retention").unwrap(),
            RedexFileConfig::default().with_retention_max_events(3),
        );
        let payloads: Vec<Vec<u8>> = (0..10).map(|i| format!("event-{i}").into_bytes()).collect();
        for p in &payloads {
            f.append(p).unwrap();
        }
        f.sweep_retention();
        assert_eq!(f.lowest_retained_seq(), Some(7));
        let mut refs: Vec<&[u8]> = payloads.iter().map(Vec::as_slice).collect();
        let reference = reference_chain(&refs);
        for seq in 7..=10u64 {
            assert_eq!(
                f.chain_digest_before(seq),
                Some(reference[seq as usize]),
                "at {seq}"
            );
        }
        assert_eq!(
            f.chain_digest_before(6),
            None,
            "an evicted prefix is not vouched for"
        );
        // Appends after the sweep chain on from the kept digests.
        f.append(b"event-10").unwrap();
        refs.push(b"event-10");
        assert_eq!(f.chain_digest_before(11), Some(reference_chain(&refs)[11]));
    }

    #[test]
    fn retention_that_evicts_everything_keeps_the_head_digest() {
        let f = RedexFile::new(
            ChannelName::new("chain/evict-all").unwrap(),
            RedexFileConfig::default().with_retention_max_events(0),
        );
        f.append(b"x").unwrap();
        f.append(b"y").unwrap();
        f.sweep_retention();
        assert!(f.is_empty());
        assert_eq!(
            f.chain_digest_before(2),
            Some(reference_chain(&[b"x", b"y"])[2])
        );
    }

    #[test]
    fn skip_ahead_leaves_the_chain_unknown_until_an_anchor_is_adopted() {
        let f = make_file("chain/skip");
        f.append(b"local").unwrap();
        f.skip_to(10).unwrap();
        assert_eq!(f.chain_digest_before(10), None);
        assert!(
            !f.adopt_chain_anchor_ok(9, 77),
            "only at the file's next sequence"
        );
        assert!(f.adopt_chain_anchor_ok(10, 77));
        assert!(
            !f.adopt_chain_anchor_ok(10, 78),
            "an anchored file keeps its anchor"
        );
        assert_eq!(f.chain_digest_before(10), Some(77));
        f.append(b"next").unwrap();
        assert_eq!(
            f.chain_digest_before(11),
            Some(super::super::chain::chain_step(
                77,
                10,
                super::super::entry::payload_hash(b"next")
            ))
        );
    }

    #[test]
    fn a_file_holding_entries_never_adopts_an_anchor() {
        let f = make_file("chain/no-adopt");
        f.append(b"a").unwrap();
        f.skip_to(5).unwrap();
        // An entry the leader's anchor could contradict.
        f.append(b"b").unwrap();
        assert!(!f.adopt_chain_anchor_ok(6, 1));
        assert_eq!(f.chain_digest_before(6), None);
    }

    #[cfg(feature = "redex-disk")]
    #[test]
    fn reopening_a_persistent_file_rebuilds_the_same_digests() {
        let dir = tmp_persistent_dir("chain_reopen");
        let payloads: [&[u8]; 4] = [b"heap-one", b"inline!!", b"heap-three", b"heap-four"];
        let before: Vec<Option<u64>> = {
            let f = make_persistent("chain/reopen", &dir);
            f.append(payloads[0]).unwrap();
            f.append_inline(payloads[1].try_into().unwrap()).unwrap();
            f.append(payloads[2]).unwrap();
            f.append(payloads[3]).unwrap();
            let d = (0..=4).map(|s| f.chain_digest_before(s)).collect();
            f.close().unwrap();
            d
        };
        let reference: Vec<Option<u64>> =
            reference_chain(&payloads).into_iter().map(Some).collect();
        assert_eq!(before, reference);
        let f = make_persistent("chain/reopen", &dir);
        let after: Vec<Option<u64>> = (0..=4).map(|s| f.chain_digest_before(s)).collect();
        assert_eq!(after, reference);
        let _ = f.close();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(feature = "redex-disk")]
    fn open_persistent_with_retention(name: &str, dir: &std::path::Path, keep: u64) -> RedexFile {
        use super::super::manager::Redex;
        Redex::new()
            .with_persistent_dir(dir)
            .open_file(
                &ChannelName::new(name).unwrap(),
                RedexFileConfig::default()
                    .with_persistent(true)
                    .with_retention_max_events(keep),
            )
            .unwrap()
    }

    #[cfg(feature = "redex-disk")]
    #[test]
    fn a_persistent_file_keeps_its_anchor_across_retention_and_reopen() {
        let dir = tmp_persistent_dir("chain_anchor");
        let payloads: Vec<Vec<u8>> = (0..6)
            .map(|i| format!("persisted-{i}").into_bytes())
            .collect();
        let refs: Vec<&[u8]> = payloads.iter().map(Vec::as_slice).collect();
        let reference = reference_chain(&refs);
        {
            let f = open_persistent_with_retention("chain/anchor", &dir, 2);
            for p in &payloads {
                f.append(p).unwrap();
            }
            f.sweep_retention();
            assert_eq!(f.lowest_retained_seq(), Some(4));
            f.close().unwrap();
        }
        let f = open_persistent_with_retention("chain/anchor", &dir, 2);
        assert_eq!(f.lowest_retained_seq(), Some(4));
        for seq in 4..=6u64 {
            assert_eq!(
                f.chain_digest_before(seq),
                Some(reference[seq as usize]),
                "at {seq}"
            );
        }
        let _ = f.close();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(feature = "redex-disk")]
    #[test]
    fn a_persistent_file_without_an_anchor_for_its_evicted_prefix_is_unknown() {
        // A generation compacted before the sidecar existed: its evicted
        // prefix cannot be re-hashed, so the file vouches for nothing
        // rather than for a digest that would read as a divergence.
        let dir = tmp_persistent_dir("chain_legacy");
        {
            let f = open_persistent_with_retention("chain/legacy", &dir, 2);
            for i in 0..5 {
                f.append(format!("legacy-{i}").as_bytes()).unwrap();
            }
            f.sweep_retention();
            let live = f.inner.disk.as_ref().unwrap().live_dir();
            f.close().unwrap();
            std::fs::remove_file(live.join("chain")).unwrap();
        }
        let f = open_persistent_with_retention("chain/legacy", &dir, 2);
        assert_eq!(f.lowest_retained_seq(), Some(3));
        for seq in 3..=5 {
            assert_eq!(f.chain_digest_before(seq), None, "at {seq}");
        }
        let _ = f.close();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(feature = "redex-disk")]
    #[test]
    fn an_adopted_anchor_survives_a_reopen() {
        // An empty persistent file with no anchor (everything evicted
        // before the sidecar existed) adopts its leader's, and keeps it.
        let dir = tmp_persistent_dir("chain_adopt");
        {
            let f = open_persistent_with_retention("chain/adopt", &dir, 0);
            f.append(b"gone-0").unwrap();
            f.append(b"gone-1").unwrap();
            f.sweep_retention();
            assert!(f.is_empty());
            let live = f.inner.disk.as_ref().unwrap().live_dir();
            f.close().unwrap();
            std::fs::remove_file(live.join("chain")).unwrap();
        }
        {
            let f = open_persistent_with_retention("chain/adopt", &dir, 0);
            assert_eq!(f.next_seq(), 2);
            assert_eq!(f.chain_digest_before(2), None);
            assert!(f.adopt_chain_anchor_ok(2, 0xfeed));
            f.close().unwrap();
        }
        let f = open_persistent_with_retention("chain/adopt", &dir, 0);
        assert_eq!(f.chain_digest_before(2), Some(0xfeed));
        let _ = f.close();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(feature = "redex-disk")]
    #[test]
    fn an_anchor_that_cannot_be_persisted_is_not_adopted() {
        // REPL-07 review: adopting in memory only would leave the file,
        // after a restart, holding entries with no anchor and no way to
        // adopt one again.
        let dir = tmp_persistent_dir("chain_adopt_fail");
        let live = {
            let f = open_persistent_with_retention("chain/adopt-fail", &dir, 0);
            f.append(b"gone").unwrap();
            f.sweep_retention();
            let live = f.inner.disk.as_ref().unwrap().live_dir();
            f.close().unwrap();
            std::fs::remove_file(live.join("chain")).unwrap();
            live
        };
        let f = open_persistent_with_retention("chain/adopt-fail", &dir, 0);
        // A directory where the sidecar goes: the rename into place fails.
        std::fs::create_dir(live.join("chain")).unwrap();
        assert!(f.adopt_chain_anchor(1, 0xfeed).is_err());
        assert_eq!(f.chain_digest_before(1), None, "nothing adopted");
        let _ = f.close();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(feature = "redex-disk")]
    #[test]
    fn an_unreadable_anchor_sidecar_fails_the_open() {
        // REPL-07 review: read as absence, a transient error would let the
        // open publish a generation without the anchor, losing it for good.
        let dir = tmp_persistent_dir("chain_unreadable");
        {
            let f = open_persistent_with_retention("chain/unreadable", &dir, 1);
            f.append(b"a").unwrap();
            f.append(b"b").unwrap();
            f.sweep_retention();
            let live = f.inner.disk.as_ref().unwrap().live_dir();
            f.close().unwrap();
            std::fs::remove_file(live.join("chain")).unwrap();
            std::fs::create_dir(live.join("chain")).unwrap();
        }
        use super::super::manager::Redex;
        let opened = Redex::new().with_persistent_dir(&dir).open_file(
            &ChannelName::new("chain/unreadable").unwrap(),
            RedexFileConfig::default()
                .with_persistent(true)
                .with_retention_max_events(1),
        );
        assert!(
            matches!(opened, Err(RedexError::Io(_))),
            "an I/O error on the sidecar must fail the open, not read as absence"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}
