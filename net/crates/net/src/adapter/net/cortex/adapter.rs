//! `CortexAdapter<State>` — one RedEX file, one fold, one materialized
//! state.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use futures::{Stream, StreamExt};
use parking_lot::{Mutex, RwLock};
use tokio::sync::{broadcast, Notify, Semaphore};
use tokio_stream::wrappers::BroadcastStream;

use serde::de::DeserializeOwned;
use serde::Serialize;

use super::super::channel::ChannelName;
use super::super::redex::{
    LogReader, Redex, RedexError, RedexEvent, RedexFile, RedexFileConfig, RedexFold, WriteToken,
};
use super::config::{CortexAdapterConfig, FoldErrorPolicy, StartPosition};
use super::envelope::IntoRedexPayload;
use super::error::CortexAdapterError;
use super::meta::EVENT_META_SIZE;

/// How many events the fold task takes from a backlog before it lets other
/// tasks run.
const CATCHUP_YIELD_EVENTS: usize = 64;

/// Process-wide cap on in-flight RYW waits across every
/// `CortexAdapter` in the process. `CortexAdapterConfig::ryw_inflight_cap`
/// bounds per-adapter; this caps the total. Operators running
/// thousands of adapters need the process-wide bound so the
/// cumulative permit count doesn't dwarf the memory budget.
///
/// Default: no global cap. Operators install one at startup via
/// [`set_global_ryw_inflight_cap`]; the install is one-shot
/// (`OnceLock`), so subsequent calls return `false` and leave the
/// previous cap in place.
static GLOBAL_RYW_CAP: OnceLock<Arc<Semaphore>> = OnceLock::new();

/// Install a process-wide cap on concurrent `wait_for_token`
/// permits across every `CortexAdapter` instance. Call once at
/// process startup before any RYW traffic. `cap` is clamped to a
/// minimum of 1.
///
/// Returns `true` if the cap was installed by this call, `false`
/// if a prior call already installed one.
pub fn set_global_ryw_inflight_cap(cap: usize) -> bool {
    GLOBAL_RYW_CAP
        .set(Arc::new(Semaphore::new(cap.max(1))))
        .is_ok()
}

/// Lookup the installed global cap; `None` when no cap has been
/// set (default).
fn current_global_ryw_semaphore() -> Option<Arc<Semaphore>> {
    GLOBAL_RYW_CAP.get().cloned()
}

/// One-file CortEX adapter: projects envelopes into RedEX payloads,
/// tails the same file, drives a [`RedexFold`] implementation, and
/// exposes the materialized state as a read handle.
///
/// Created via [`Self::open`].
pub struct CortexAdapter<State> {
    inner: Arc<AdapterInner<State>>,
    /// Shared by every handle, never by the fold task: dropping the last
    /// handle closes the adapter (CTX-03). The fold task holds `inner`
    /// while it awaits the file's tail, so without this the materializer
    /// outlived every owner, kept the file, the state and the change
    /// sender alive, and went on folding; watch streams never ended.
    _owner: Arc<ExternalOwner<State>>,
}

impl<State: Send + Sync> LogReader for AdapterInner<State> {
    fn reads_from(&self) -> Option<u64> {
        if self.closed.load(Ordering::Acquire) || !self.running.load(Ordering::Acquire) {
            return None;
        }
        Some(self.next_to_fold())
    }

    fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }
}

impl<State> AdapterInner<State> {
    /// The sequence of the next event to fold: the one after the last.
    fn next_to_fold(&self) -> u64 {
        match self.folded_through_seq.load(Ordering::Acquire) {
            u64::MAX => self.start_seq,
            folded => folded.saturating_add(1),
        }
    }
}

/// See [`CortexAdapter::_owner`].
struct ExternalOwner<State> {
    inner: std::sync::Weak<AdapterInner<State>>,
}

impl<State> Drop for ExternalOwner<State> {
    fn drop(&mut self) {
        if let Some(inner) = self.inner.upgrade() {
            if !inner.closed.swap(true, Ordering::AcqRel) {
                inner.shutdown.notify_one();
            }
        }
    }
}

/// Capacity of the post-fold change-notification broadcast channel.
/// A slow subscriber that falls more than this many events behind
/// gets a `Lagged` signal and should re-read state fresh.
const CHANGES_BROADCAST_CAP: usize = 64;

/// How long a state may stay locked by its readers before a replacement of it
/// is put off.
#[cfg(feature = "cortex")]
#[cfg_attr(not(feature = "redex-disk"), allow(dead_code))]
const REPLACE_PATIENCE: Duration = Duration::from_secs(1);

/// What the change channel carries.
#[derive(Debug, Clone, Copy)]
enum Change {
    /// This event was folded, or skipped.
    Folded(u64),
    /// The state was replaced by one that ends with `through`
    /// ([`CortexAdapter::replace_state`]). It covers `missed` events that were
    /// not folded here.
    #[cfg_attr(not(all(feature = "cortex", feature = "redex-disk")), allow(dead_code))]
    Replaced { through: u64, missed: u64 },
}

/// Item type yielded by [`CortexAdapter::changes_with_lag`].
///
/// The plain `changes()` stream uses `filter_map(|r| r.ok())`
/// which silently drops `BroadcastStream::Lagged(n)` errors —
/// downstream telemetry consumers have no way to surface "you
/// missed N changes." This enum exposes both shapes; subscribers
/// who need only the latest sequence can stay on
/// [`CortexAdapter::changes`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChangeEvent {
    /// A successful fold apply produced this RedEX sequence.
    Seq(u64),
    /// The subscriber fell `n` events behind the broadcast channel
    /// and `n` change notifications were dropped. By the time the
    /// subscriber sees this, `state()` already reflects past those
    /// events — the lag value is purely observability.
    ///
    /// Also said when the state of a store was replaced by that of its
    /// leader, because the leader's retention had dropped events this replica
    /// still needed: `n` events were not folded here one by one. A `Seq`
    /// follows, with the last event the state reflects.
    Lagged(u64),
}

struct AdapterInner<State> {
    file: RedexFile,
    /// Canonical hash of the channel this adapter folds
    /// ([`ChannelName::hash`]). Stamped on every token it issues and
    /// required of every token it waits on: sequence numbers are per
    /// channel, so a token from another channel names nothing here.
    channel_hash: u64,
    state: Arc<RwLock<State>>,
    /// Highest RedEX seq applied to state, as a signed i64 so we can
    /// sentinel "nothing folded yet" with `start_seq - 1` (can be
    /// negative when `start_seq == 0`).
    /// Highest RedEX seq the fold task has *processed* — applied
    /// successfully OR skipped via `recoverable_decode` under
    /// `Stop` policy. The skip-and-continue path advances this
    /// watermark so live consumers waiting via `wait_for_seq`
    /// don't deadlock on a single permanently-bad event (the
    /// DoS-resistance contract documented on
    /// `RedexError::is_recoverable_decode`).
    ///
    /// **Use `applied_through_seq` instead** if you need
    /// "state actually reflects this seq" semantics — that
    /// watermark only advances on `Ok(())` folds, and is what
    /// `snapshot` persists so restore tails from a position
    /// consistent with the in-memory state.
    ///
    /// `u64::MAX` is the "nothing folded yet" sentinel; safe
    /// because the `open_from_snapshot` overflow guard rejects
    /// `last_seq == u64::MAX`, so no real event can ever occupy
    /// that slot.
    folded_through_seq: AtomicU64,
    /// Highest RedEX seq K such that **every** seq in
    /// `start_seq..=K` was applied to state via a successful
    /// `RedexFold::apply`. A *strict-prefix* watermark — any
    /// skip (`recoverable_decode` under `Stop`, or any error
    /// under `LogAndContinue`) breaks the prefix at the skipped
    /// seq, and `applied_through_seq` cannot advance past it
    /// even when later seqs apply successfully. Distinct from
    /// `folded_through_seq`, which is the highest *processed*
    /// seq and advances over skips so live consumers don't
    /// deadlock.
    ///
    /// Snapshot persists this value, so restore tails from
    /// `applied_through_seq + 1` with the guarantee that **every
    /// prior seq is reflected in state**. Without strict-prefix
    /// semantics, a skip at seq M followed by successful applies
    /// at M+1, M+2 would advance `applied` to M+2 (highest
    /// individual apply); snapshot persists M+2; restore tails
    /// from M+3; seq M is never re-attempted on restore — its
    /// mutations are permanently lost from durable state, even
    /// though the log still carries the event. That's the
    /// "violates log is the source of truth" failure audited as
    /// #6+#7.
    ///
    /// Same `u64::MAX` "nothing applied yet" sentinel as
    /// `folded_through_seq`. `start_seq == 0` is the only
    /// configuration that initializes to sentinel; an
    /// `open_from_snapshot` with `last_seq = Some(K)` initializes
    /// to `K` (the snapshot's contract is that `start_seq..=K`
    /// is already in the rehydrated state).
    applied_through_seq: AtomicU64,
    /// First RedEX seq this adapter began folding from. Any seq
    /// strictly below this is conceptually behind us — `wait_for_seq`
    /// short-circuits without blocking on the watermark, even when
    /// `start_seq == 0` puts the watermark at the `u64::MAX`
    /// sentinel. Stored on inner so the wait predicate doesn't
    /// need to reach back into the open-time `start_seq` local.
    start_seq: u64,
    fold_errors: AtomicU64,
    running: AtomicBool,
    closed: AtomicBool,
    /// Woken as `folded_through_seq` reaches what each waits for.
    folded_waiters: SeqWaiters,
    /// Likewise for `applied_through_seq`.
    applied_waiters: SeqWaiters,
    /// Fires once `running` is false for good.
    stopped: Notify,
    shutdown: Notify,
    /// Broadcast of RedEX seqs after each successful (or LogAndContinue-skipped)
    /// fold apply. Subscribers: see [`CortexAdapter::changes`].
    changes_tx: broadcast::Sender<Change>,
    /// Per-adapter cap on concurrent `wait_for_token` callers. `None`
    /// when `CortexAdapterConfig::ryw_inflight_cap == 0` (unbounded).
    /// Otherwise sized to `ryw_inflight_cap` permits; each pending
    /// wait holds one permit for its duration. Exceeding the cap
    /// returns `WaitForTokenError::QueueFull` immediately.
    ryw_inflight: Option<Arc<Semaphore>>,
    /// Per-adapter RYW counters. See [`RywMetricsSnapshot`].
    ryw_metrics: RywMetricsAtomic,
}

/// Tasks waiting for a watermark, each for its own sequence. An event wakes
/// the ones it satisfies and no others, however many wait.
#[derive(Default)]
struct SeqWaiters {
    next: AtomicU64,
    waiting: Mutex<BTreeMap<(u64, u64), Arc<Notify>>>,
}

/// One entry of a [`SeqWaiters`], removed when it is dropped.
struct SeqWaiter<'a> {
    waiters: &'a SeqWaiters,
    place: (u64, u64),
    wake: Arc<Notify>,
}

impl SeqWaiters {
    /// Wait for `seq`. Check the watermark after this and before awaiting
    /// [`SeqWaiter::woken`], so an advance in between is not missed.
    fn register(&self, seq: u64) -> SeqWaiter<'_> {
        let place = (seq, self.next.fetch_add(1, Ordering::Relaxed));
        let wake = Arc::new(Notify::new());
        self.waiting.lock().insert(place, Arc::clone(&wake));
        SeqWaiter {
            waiters: self,
            place,
            wake,
        }
    }

    /// The watermark is at `seq`: wake everyone waiting for it or less.
    fn wake_through(&self, seq: u64) {
        let mut waiting = self.waiting.lock();
        while let Some(first) = waiting.first_entry() {
            if first.key().0 > seq {
                break;
            }
            first.remove().notify_one();
        }
    }
}

impl SeqWaiter<'_> {
    async fn woken(&self) {
        self.wake.notified().await;
    }
}

impl Drop for SeqWaiter<'_> {
    fn drop(&mut self) {
        self.waiters.waiting.lock().remove(&self.place);
    }
}

/// Atomic counters backing [`CortexAdapter::ryw_metrics`]. One
/// instance lives on each adapter (each adapter is per-channel
/// already, so channel-labeling falls out of the adapter identity).
#[derive(Debug, Default)]
struct RywMetricsAtomic {
    waits_total: AtomicU64,
    timeouts_total: AtomicU64,
    queue_full_total: AtomicU64,
    wrong_origin_total: AtomicU64,
    wrong_channel_total: AtomicU64,
    wait_duration_nanos_sum: AtomicU64,
}

/// Snapshot of the RYW counters on a [`CortexAdapter`].
///
/// All counters are monotonic; computing a rate is the caller's job
/// (divide deltas between two snapshots by the sampling interval).
/// `wait_duration_nanos_sum / waits_total` approximates the mean
/// wait time without a full histogram.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RywMetricsSnapshot {
    /// Cumulative `wait_for_token` calls that took a permit (i.e.
    /// were not rejected up-front with `QueueFull` / `WrongOrigin`).
    pub waits_total: u64,
    /// Cumulative waits that returned `Timeout`.
    pub timeouts_total: u64,
    /// Cumulative waits rejected with `QueueFull`.
    pub queue_full_total: u64,
    /// Cumulative waits rejected with `WrongOrigin` at the bound-
    /// adapter layer. The generic `CortexAdapter::wait_for_token`
    /// never increments this; only `TasksAdapter::wait_for_token`
    /// and `MemoriesAdapter::wait_for_token` do, when their guard
    /// fires.
    pub wrong_origin_total: u64,
    /// Cumulative waits and polls rejected with `WrongChannel`: the
    /// token was issued for a different channel than this adapter folds.
    pub wrong_channel_total: u64,
    /// Sum of nanoseconds spent inside `wait_for_token` past the
    /// permit acquisition. Divide by `waits_total` for the mean.
    pub wait_duration_nanos_sum: u64,
}

impl<State> CortexAdapter<State> {
    /// Read-only access to the materialized state. The returned `Arc`
    /// is cheap to clone; all readers and the fold task share the
    /// same `RwLock`.
    pub fn state(&self) -> Arc<RwLock<State>> {
        self.inner.state.clone()
    }

    /// Highest RedEX sequence the fold task has *processed* —
    /// applied successfully OR skipped via `recoverable_decode`
    /// under `Stop` policy.
    ///
    /// Use [`Self::applied_through_seq`] if you need "state
    /// actually reflects this seq" semantics; the difference
    /// matters under `Stop`+recoverable-decode where the
    /// skip-and-continue path advances *this* watermark (so
    /// `wait_for_seq` doesn't deadlock on a bad event) but
    /// leaves `applied_through_seq` behind.
    ///
    /// `None` if no event has been folded yet since open.
    pub fn folded_through_seq(&self) -> Option<u64> {
        let v = self.inner.folded_through_seq.load(Ordering::Acquire);
        if v == u64::MAX {
            None
        } else {
            Some(v)
        }
    }

    /// Highest RedEX sequence K such that *every* seq in
    /// `start_seq..=K` was successfully applied to state via
    /// `Ok(()) RedexFold::apply`. A *strict-prefix* watermark:
    /// any skip (`recoverable_decode` under `Stop`, or any error
    /// under `LogAndContinue`) at seq M permanently caps this
    /// watermark at M-1, even if subsequent seqs apply
    /// successfully.
    ///
    /// `snapshot` persists this value, so a restore tails from
    /// `applied_through_seq + 1` and re-attempts every seq from
    /// the first skip onwards — preserving "log is the source
    /// of truth" even across the skip-and-continue path.
    ///
    /// Distinct from [`Self::folded_through_seq`], which is the
    /// highest *processed* seq and advances over skips so live
    /// consumers don't deadlock.
    ///
    /// `None` if no event has been applied yet since open
    /// (start_seq=0 with no successful applies, or start_seq=0
    /// with the very first event having been skipped).
    pub fn applied_through_seq(&self) -> Option<u64> {
        let v = self.inner.applied_through_seq.load(Ordering::Acquire);
        if v == u64::MAX {
            None
        } else {
            Some(v)
        }
    }

    /// Cumulative count of fold errors (only ever increases under
    /// [`FoldErrorPolicy::LogAndContinue`]; under `Stop` it is 0 or
    /// 1, with the task exiting after the first error).
    pub fn fold_errors(&self) -> u64 {
        self.inner.fold_errors.load(Ordering::Acquire)
    }

    /// True if the fold task is currently running (has not observed
    /// shutdown, an error under `Stop`, or a tail-end signal).
    pub fn is_running(&self) -> bool {
        self.inner.running.load(Ordering::Acquire)
    }

    /// Block until the fold task has *processed* every event up
    /// through `seq` (applied successfully OR skipped via
    /// `recoverable_decode` under `Stop` policy), or until the
    /// fold task stops (e.g. close, non-recoverable fold error
    /// under `Stop`).
    ///
    /// Returns `Ok(())` when the folded watermark reaches `seq`,
    /// or `Err(folded)` where `folded` is the highest seq processed
    /// before the fold task stopped (`None` if it stopped without
    /// processing anything). Pre-fix this returned `()` for both
    /// outcomes, so a caller waiting on a seq the fold task never
    /// reached (close, Stop-policy halt, retention-evicted tail
    /// lag) silently observed stale state. Mirrors
    /// [`Self::wait_for_applied_seq`]'s shape.
    ///
    /// Use pattern:
    /// ```ignore
    /// let seq = adapter.ingest(envelope)?;
    /// adapter.wait_for_seq(seq).await?;
    /// let state = adapter.state().read();
    /// // state reflects the ingest, UNLESS the event at `seq`
    /// // was skipped via recoverable_decode under `Stop`.
    /// ```
    ///
    /// **Subtle point.** This method waits on
    /// [`Self::folded_through_seq`], which advances over
    /// events the fold task processed but skipped via
    /// `RedexError::is_recoverable_decode`. The skip-and-
    /// continue path is the documented DoS-resistance contract
    /// (a single corrupt event must not wedge the task forever).
    /// If you need to confirm `state` actually reflects the
    /// ingest at `seq`, follow up with
    /// `adapter.applied_through_seq() >= Some(seq)`.
    pub async fn wait_for_seq(&self, seq: u64) -> Result<(), Option<u64>> {
        // Any seq strictly below `start_seq` is conceptually behind
        // us — those events were applied before we opened the
        // adapter (or are explicitly past the LiveOnly cutoff).
        // Short-circuit returning immediately so a caller that
        // passes a stale seq cannot hang. This also covers the
        // `start_seq == 0 && seq == 0` blocked-forever-on-empty-
        // file case for adapters opened with `FromBeginning` on a
        // freshly-created log: `seq < start_seq` is false, but the
        // sentinel check below correctly waits for the first event.
        if seq < self.inner.start_seq {
            return Ok(());
        }
        loop {
            let waiter = self.inner.folded_waiters.register(seq);

            let watermark = self.inner.folded_through_seq.load(Ordering::Acquire);
            // `u64::MAX` is the "nothing folded yet" sentinel — any
            // other value is a real applied seq, so `watermark >= seq`
            // after the sentinel check returns exactly when seq has
            // been applied.
            if watermark != u64::MAX && watermark >= seq {
                return Ok(());
            }
            if !self.inner.running.load(Ordering::Acquire) {
                return Err(self.folded_through_seq());
            }
            waiter.woken().await;
        }
    }

    /// RYW-strength wait. Resolves when the **applied** watermark
    /// (events that actually ran through the fold body, not
    /// recoverable-skipped) catches up to `seq`, OR when the fold
    /// task stops before reaching `seq`.
    ///
    /// Returns `Ok(())` on a real apply-through, `Err(applied)`
    /// where `applied` is the last successfully-applied seq on
    /// stop. Differs from [`Self::wait_for_seq`] which resolves
    /// on the folded watermark (including skipped events). RYW
    /// requires applied, not folded — otherwise a producer whose
    /// write hit a recoverable-decode skip would observe
    /// `Ok(())` and then read state that doesn't reflect the
    /// write.
    pub async fn wait_for_applied_seq(&self, seq: u64) -> Result<(), Option<u64>> {
        if seq < self.inner.start_seq {
            return Ok(());
        }
        loop {
            let waiter = self.inner.applied_waiters.register(seq);

            let watermark = self.inner.applied_through_seq.load(Ordering::Acquire);
            if watermark != u64::MAX && watermark >= seq {
                return Ok(());
            }
            if !self.inner.running.load(Ordering::Acquire) {
                // Stopped without ever reaching seq. Surface the
                // last-applied watermark so the caller can build
                // a typed error.
                let applied = self.applied_through_seq();
                return Err(applied);
            }
            waiter.woken().await;
        }
    }

    /// A future that resolves once the fold task has stopped: after
    /// [`Self::close`], or after a fold error halted it under
    /// `FoldErrorPolicy::Stop`. Already stopped resolves at once.
    ///
    /// For watchers built on [`Self::changes`]: that stream stays open
    /// for as long as any adapter handle is alive, so it alone cannot
    /// tell a watcher the fold has stopped.
    pub(crate) fn stopped(&self) -> impl std::future::Future<Output = ()> + Send + 'static
    where
        State: Send + Sync + 'static,
    {
        let inner = Arc::clone(&self.inner);
        async move {
            loop {
                let notified = inner.stopped.notified();
                tokio::pin!(notified);
                // Register before checking, so a stop between the check
                // and the await is not missed.
                notified.as_mut().enable();
                if !inner.running.load(Ordering::Acquire) {
                    return;
                }
                notified.await;
            }
        }
    }

    /// Close the adapter. Stops the fold task (after it finishes any
    /// in-progress apply), leaves the RedEX file open so other
    /// adapters / callers can continue using it, and leaves the
    /// state handle readable. Idempotent.
    pub fn close(&self) -> Result<(), CortexAdapterError> {
        if self.inner.closed.swap(true, Ordering::AcqRel) {
            return Ok(());
        }
        // `notify_one()` stores a permit if the fold task hasn't yet
        // reached its `shutdown.notified()` poll, so a close that
        // races the spawn → first-select window is still observed.
        // `notify_waiters()` would drop the signal in that window.
        self.inner.shutdown.notify_one();
        Ok(())
    }

    /// Stream of RedEX sequences, one per successful (or
    /// `LogAndContinue`-skipped) fold application. Used by reactive
    /// queries: on each emission, the caller re-reads
    /// [`Self::state`] to compute its current view.
    ///
    /// Lag semantics: if a subscriber falls more than 64 events
    /// behind (the internal broadcast channel capacity), the channel
    /// drops intermediate events. This implementation filters lag
    /// errors out silently — by the time the subscriber catches up,
    /// `state()` reflects the latest applied events regardless of
    /// how many signals were missed. Subscribers that need to
    /// observe lag (e.g. for telemetry or reactive-backpressure)
    /// should use [`Self::changes_with_lag`] instead.
    ///
    /// The sequences may jump: a tasks or memories store on a replica that
    /// fell behind its leader's retention takes over the leader's state, and
    /// this yields the last event in it.
    ///
    /// The stream ends when all adapter handles have been dropped
    /// and the fold task has exited.
    pub fn changes(&self) -> impl Stream<Item = u64> + Send + 'static {
        BroadcastStream::new(self.inner.changes_tx.subscribe()).filter_map(|r| async move {
            match r.ok()? {
                Change::Folded(seq) => Some(seq),
                Change::Replaced { through, .. } => Some(through),
            }
        })
    }

    /// Stream of changes that surfaces broadcast-channel lag as a
    /// `Lagged(n)` event interleaved with the sequence emissions.
    ///
    /// The yielded items are [`ChangeEvent`]s — `Seq(u64)` for a
    /// successful fold-apply notification, and `Lagged(n)` when the
    /// subscriber fell `n` events behind the broadcast channel
    /// (capacity 64). Pre-fix [`Self::changes`] silently dropped
    /// `Lagged` errors via `filter_map(|r| r.ok())`; downstream
    /// telemetry consumers had no way to surface "you missed N
    /// changes." This method is the lossless counterpart — by the
    /// time a subscriber sees `Lagged(n)`, `state()` already
    /// reflects past those n events, so the subscriber can react
    /// (re-read state, log lag, apply backpressure) without
    /// missing data.
    pub fn changes_with_lag(&self) -> impl Stream<Item = ChangeEvent> + Send + 'static {
        use futures::StreamExt;
        BroadcastStream::new(self.inner.changes_tx.subscribe()).flat_map(|r| {
            let events = match r {
                Ok(Change::Folded(seq)) => [Some(ChangeEvent::Seq(seq)), None],
                Ok(Change::Replaced { through, missed }) => [
                    Some(ChangeEvent::Lagged(missed)),
                    Some(ChangeEvent::Seq(through)),
                ],
                Err(tokio_stream::wrappers::errors::BroadcastStreamRecvError::Lagged(n)) => {
                    [Some(ChangeEvent::Lagged(n)), None]
                }
            };
            futures::stream::iter(events.into_iter().flatten())
        })
    }

    /// Append an envelope. Projects to `(EventMeta, tail)`, builds the
    /// concatenated payload, calls [`RedexFile::append`], and returns
    /// the assigned RedEX sequence.
    pub fn ingest<E: IntoRedexPayload>(&self, envelope: E) -> Result<u64, CortexAdapterError> {
        if self.inner.closed.load(Ordering::Acquire) {
            return Err(CortexAdapterError::Closed);
        }
        let (meta, tail) = envelope.into_redex_payload();
        let mut buf = Vec::with_capacity(EVENT_META_SIZE + tail.len());
        buf.extend_from_slice(&meta.to_bytes());
        buf.extend_from_slice(&tail);
        Ok(self.inner.file.append(&buf)?)
    }

    /// Append a pre-built combined `meta ++ tail` buffer directly,
    /// bypassing the `IntoRedexPayload` projection + per-call Vec
    /// allocation that [`Self::ingest`] does.
    ///
    /// Per PERF_AUDIT §5.7 — the typed-ingest hot path
    /// ([`super::tasks::TasksAdapter::ingest_typed`]) used to call
    /// `postcard::to_allocvec` (alloc #1) then `ingest(env)` (alloc
    /// #2 + a full-payload memcpy from postcard's Vec into the
    /// combine buffer). With this entry point the typed path can
    /// serialize directly into a single buffer with the
    /// [`EVENT_META_SIZE`] header slot reserved, patch the
    /// checksum in place, and append — one allocation, one
    /// memcpy, no intermediate `Bytes` wrap.
    ///
    /// The caller is responsible for the wire-format invariants
    /// `ingest` would have enforced (24-byte header at offset 0
    /// with a valid checksum). Mis-formed buffers surface at the
    /// fold's decode step.
    pub(crate) fn ingest_prebuilt(&self, buf: &[u8]) -> Result<u64, CortexAdapterError> {
        if self.inner.closed.load(Ordering::Acquire) {
            return Err(CortexAdapterError::Closed);
        }
        Ok(self.inner.file.append(buf)?)
    }

    /// Append an envelope and return a [`WriteToken`] addressing
    /// the resulting write. The token is the typed handle the
    /// read-your-writes API consumes via
    /// [`Self::wait_for_token`]; equivalent to calling [`Self::ingest`]
    /// and pairing the returned seq with the envelope's
    /// `meta.origin_hash`, but does both in one shot so the binding
    /// surface can round-trip a single value.
    pub fn ingest_with_token<E: IntoRedexPayload>(
        &self,
        envelope: E,
    ) -> Result<WriteToken, CortexAdapterError> {
        if self.inner.closed.load(Ordering::Acquire) {
            return Err(CortexAdapterError::Closed);
        }
        let (meta, tail) = envelope.into_redex_payload();
        let origin_hash = meta.origin_hash;
        let mut buf = Vec::with_capacity(EVENT_META_SIZE + tail.len());
        buf.extend_from_slice(&meta.to_bytes());
        buf.extend_from_slice(&tail);
        let seq = self.inner.file.append(&buf)?;
        Ok(WriteToken::new(origin_hash, self.inner.channel_hash, seq))
    }

    /// Canonical hash of the channel this adapter folds — the
    /// `channel_hash` every token it issues carries.
    pub fn channel_hash(&self) -> u64 {
        self.inner.channel_hash
    }

    /// Refuse a token issued for another channel, bumping
    /// `wrong_channel_total`. Every wait and poll runs this before
    /// looking at `token.seq`, which means nothing outside its channel.
    pub(super) fn check_token_channel(&self, token: &WriteToken) -> Result<(), WaitForTokenError> {
        if token.channel_hash == self.inner.channel_hash {
            return Ok(());
        }
        self.inner
            .ryw_metrics
            .wrong_channel_total
            .fetch_add(1, Ordering::Relaxed);
        Err(WaitForTokenError::WrongChannel {
            token_channel: token.channel_hash,
            adapter_channel: self.inner.channel_hash,
        })
    }

    /// Block until the fold task has processed every event up
    /// through `token.seq`, or `deadline` elapses. Returns
    /// `Err(WaitForTokenError::Timeout)` on deadline; `Ok(())`
    /// once the watermark catches up (or the fold task stops —
    /// see [`Self::wait_for_seq`] for the same caveat).
    ///
    /// A token for another channel is refused with
    /// [`WaitForTokenError::WrongChannel`] before anything else: its seq
    /// counts another file's events, so waiting on it here could succeed
    /// without the write ever being applied.
    ///
    /// The token's `origin_hash` is informational at this layer
    /// — the generic [`CortexAdapter`] folds every event in its
    /// RedEX file regardless of origin. Origin-bound adapters
    /// (e.g. [`super::tasks::TasksAdapter`],
    /// [`super::memories::MemoriesAdapter`]) layer their own
    /// origin assertion on top.
    pub async fn wait_for_token(
        &self,
        token: WriteToken,
        deadline: Duration,
    ) -> Result<(), WaitForTokenError> {
        self.check_token_channel(&token)?;
        // Try-acquire FIRST so backpressure surfaces before the timer
        // arms — under saturation a `QueueFull` is the correct
        // diagnostic, not a `Timeout` masking it.
        //
        // Two-tier acquire: global cap (process-wide; bounds
        // cumulative permit count across every adapter) then
        // per-adapter cap. Both must succeed; if either is
        // saturated we bump the metric and return QueueFull. The
        // global permit is dropped at function return; tests that
        // exercise saturation rely on this being held for the
        // duration of the wait.
        let _global_permit = match current_global_ryw_semaphore() {
            Some(sem) => Some(sem.try_acquire_owned().map_err(|_| {
                self.inner
                    .ryw_metrics
                    .queue_full_total
                    .fetch_add(1, Ordering::Relaxed);
                WaitForTokenError::QueueFull
            })?),
            None => None,
        };
        let _permit = match &self.inner.ryw_inflight {
            Some(sem) => Some(sem.clone().try_acquire_owned().map_err(|_| {
                self.inner
                    .ryw_metrics
                    .queue_full_total
                    .fetch_add(1, Ordering::Relaxed);
                WaitForTokenError::QueueFull
            })?),
            None => None,
        };
        self.inner
            .ryw_metrics
            .waits_total
            .fetch_add(1, Ordering::Relaxed);
        let started = tokio::time::Instant::now();
        // RYW waits on the *applied* watermark, not the folded
        // watermark — events skipped via recoverable_decode under
        // FoldErrorPolicy::Stop advance folded but not applied,
        // and a producer whose write hit such a skip must NOT
        // observe Ok(()) (that would let them read state that
        // doesn't reflect their write).
        let outcome =
            match tokio::time::timeout(deadline, self.wait_for_applied_seq(token.seq)).await {
                Ok(Ok(())) => Ok(()),
                Ok(Err(applied_through_seq)) => Err(WaitForTokenError::FoldStopped {
                    applied_through_seq,
                }),
                Err(_) => {
                    self.inner
                        .ryw_metrics
                        .timeouts_total
                        .fetch_add(1, Ordering::Relaxed);
                    Err(WaitForTokenError::Timeout)
                }
            };
        let nanos = u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX);
        self.inner
            .ryw_metrics
            .wait_duration_nanos_sum
            .fetch_add(nanos, Ordering::Relaxed);
        outcome
    }

    /// Snapshot the RYW counters for this adapter. Cheap; reads
    /// four atomics under `Relaxed`.
    pub fn ryw_metrics(&self) -> RywMetricsSnapshot {
        let m = &self.inner.ryw_metrics;
        RywMetricsSnapshot {
            waits_total: m.waits_total.load(Ordering::Relaxed),
            timeouts_total: m.timeouts_total.load(Ordering::Relaxed),
            queue_full_total: m.queue_full_total.load(Ordering::Relaxed),
            wrong_origin_total: m.wrong_origin_total.load(Ordering::Relaxed),
            wrong_channel_total: m.wrong_channel_total.load(Ordering::Relaxed),
            wait_duration_nanos_sum: m.wait_duration_nanos_sum.load(Ordering::Relaxed),
        }
    }

    /// Bump the `wrong_origin_total` RYW counter. Called by the
    /// origin-bound adapter wrappers when their guard fires; not
    /// part of the generic adapter's own happy path.
    pub(super) fn note_wrong_origin(&self) {
        self.inner
            .ryw_metrics
            .wrong_origin_total
            .fetch_add(1, Ordering::Relaxed);
    }
}

/// Errors surfaced by [`CortexAdapter::wait_for_token`] and the
/// origin-bound adapters that wrap it.
#[derive(Debug, PartialEq, Eq)]
pub enum WaitForTokenError {
    /// Deadline elapsed before the fold watermark advanced to
    /// the token's seq. The write may still land later; the
    /// caller can retry with a fresh deadline or accept the
    /// stale read.
    Timeout,
    /// Token belongs to a different origin than this adapter
    /// folds. Origin-bound adapters surface this to catch the
    /// caller-side aliasing where a token from chain A is waited
    /// on against an adapter bound to chain B — the wait would
    /// otherwise hang on a seq that can never land here.
    WrongOrigin {
        /// origin the token was issued for.
        token_origin: u64,
        /// origin this adapter is bound to.
        adapter_origin: u64,
    },
    /// Token was issued for a different channel than this adapter
    /// folds. Sequence numbers are per channel, so the token's seq says
    /// nothing about this adapter's state: without this check a wait
    /// could succeed once this channel's fold merely passed the number.
    WrongChannel {
        /// channel hash the token was issued for.
        token_channel: u64,
        /// channel hash this adapter folds.
        adapter_channel: u64,
    },
    /// Per-channel in-flight cap is saturated — back-pressure for
    /// callers who can shed load instead of stacking unbounded
    /// pending waits. See
    /// [`super::config::CortexAdapterConfig::with_ryw_inflight_cap`].
    QueueFull,
    /// Fold task stopped before the token's seq was reached.
    /// Under `FoldErrorPolicy::Stop` an unrecoverable fold error
    /// halts the task, and any pending RYW wait observing
    /// `running == false` surfaces this variant rather than a
    /// silent `Ok(())` — otherwise a producer cannot distinguish
    /// "your write is visible" from "the adapter is dead and
    /// never will reach your write."
    FoldStopped {
        /// Last seq the fold task fully applied before stopping.
        /// `None` if the task stopped before applying any event.
        applied_through_seq: Option<u64>,
    },
}

impl std::fmt::Display for WaitForTokenError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Timeout => f.write_str("read-your-writes wait timed out"),
            Self::WrongOrigin {
                token_origin,
                adapter_origin,
            } => write!(
                f,
                "token origin {:016x} != adapter origin {:016x}",
                token_origin, adapter_origin
            ),
            Self::WrongChannel {
                token_channel,
                adapter_channel,
            } => write!(
                f,
                "token channel {:016x} != adapter channel {:016x}",
                token_channel, adapter_channel
            ),
            Self::QueueFull => f.write_str("read-your-writes wait-queue saturated; retry later"),
            Self::FoldStopped {
                applied_through_seq,
            } => match applied_through_seq {
                Some(seq) => write!(
                    f,
                    "fold task stopped before reaching token seq (applied through {})",
                    seq
                ),
                None => f.write_str("fold task stopped before applying any event"),
            },
        }
    }
}

impl std::error::Error for WaitForTokenError {}

impl<State: Send + Sync + 'static> CortexAdapter<State> {
    /// Open an adapter against a RedEX file.
    ///
    /// Opens (or reuses) `<redex>/<name>` via
    /// [`Redex::open_file`](super::super::redex::Redex::open_file),
    /// spawns a background task that tails the file and drives
    /// `fold`, and returns the handle.
    pub fn open<F>(
        redex: &Redex,
        name: &ChannelName,
        redex_config: RedexFileConfig,
        adapter_config: CortexAdapterConfig,
        fold: F,
        initial_state: State,
    ) -> Result<Self, CortexAdapterError>
    where
        F: RedexFold<State> + Send + 'static,
    {
        // Positions that skip a non-empty event prefix require
        // externally-rehydrated state — the watermark would
        // otherwise advance past events the adapter never saw,
        // making `wait_for_seq(k)` return immediately for skipped
        // k while `state` has never observed those events.
        // Callers using these positions must use
        // `open_from_snapshot` (which carries the matching
        // `last_seq` + serialized state) and routes through
        // `open_unchecked` below.
        match adapter_config.start {
            StartPosition::FromBeginning => {}
            StartPosition::LiveOnly => {
                return Err(CortexAdapterError::InvalidStartPosition("LiveOnly"));
            }
            StartPosition::FromSeq(n) if n > 0 => {
                return Err(CortexAdapterError::InvalidStartPosition("FromSeq(n>0)"));
            }
            StartPosition::FromSeq(_) => {} // FromSeq(0) is equivalent to FromBeginning
        }
        Self::open_unchecked(
            redex,
            name,
            redex_config,
            adapter_config,
            fold,
            initial_state,
        )
    }

    /// Internal open path that bypasses the start-position
    /// guard. Used by `open_from_snapshot`, where the externally-
    /// rehydrated state is the legitimate reason to skip the
    /// event prefix.
    fn open_unchecked<F>(
        redex: &Redex,
        name: &ChannelName,
        redex_config: RedexFileConfig,
        adapter_config: CortexAdapterConfig,
        mut fold: F,
        initial_state: State,
    ) -> Result<Self, CortexAdapterError>
    where
        F: RedexFold<State> + Send + 'static,
    {
        let file = redex.open_file(name, redex_config)?;

        let start_seq = match adapter_config.start {
            StartPosition::FromBeginning => 0,
            StartPosition::LiveOnly => file.next_seq(),
            StartPosition::FromSeq(n) => n,
        };
        // A state that ends before the log begins: the events between them
        // are gone, and folding the rest onto it would hide that.
        let log_starts_at = file.first_position();
        if start_seq > 0 && log_starts_at > start_seq {
            return Err(CortexAdapterError::StateBehindLog {
                state_ends_at: start_seq - 1,
                log_starts_at,
            });
        }

        let state = Arc::new(RwLock::new(initial_state));
        // Initial watermark encodes "applied through start_seq-1", so
        // `wait_for_seq(start_seq-1)` returns immediately after open
        // (those seqs are conceptually behind us) while
        // `wait_for_seq(start_seq)` blocks until the first event
        // actually folds. `start_seq == 0` encodes the "nothing
        // folded yet" state with the `u64::MAX` sentinel.
        let initial_watermark: u64 = if start_seq == 0 {
            u64::MAX
        } else {
            start_seq - 1
        };
        let (changes_tx, _) = broadcast::channel(CHANGES_BROADCAST_CAP);
        let ryw_inflight = if adapter_config.ryw_inflight_cap == 0 {
            None
        } else {
            Some(Arc::new(Semaphore::new(adapter_config.ryw_inflight_cap)))
        };
        let inner = Arc::new(AdapterInner {
            file: file.clone(),
            channel_hash: name.hash(),
            state: state.clone(),
            folded_through_seq: AtomicU64::new(initial_watermark),
            // Mirror folded's initial watermark: the snapshot/restore
            // contract treats the sentinel as "nothing applied yet"
            // and the (start_seq - 1) seed as "applied through the
            // pre-snapshot prefix" — same semantics, applied to the
            // strict watermark.
            applied_through_seq: AtomicU64::new(initial_watermark),
            start_seq,
            fold_errors: AtomicU64::new(0),
            running: AtomicBool::new(true),
            closed: AtomicBool::new(false),
            folded_waiters: SeqWaiters::default(),
            applied_waiters: SeqWaiters::default(),
            stopped: Notify::new(),
            shutdown: Notify::new(),
            changes_tx,
            ryw_inflight,
            ryw_metrics: RywMetricsAtomic::default(),
        });

        let reader: Arc<dyn LogReader> = inner.clone();
        file.register_reader(Arc::downgrade(&reader));
        drop(reader);

        let policy = adapter_config.on_fold_error;
        let inner_task = inner.clone();

        tokio::spawn(async move {
            // Registration and consumption share a task. Pre-fix
            // `file.tail(start_seq)` ran on the caller's task and the
            // `tokio::spawn` then queued; concurrent appends in that
            // window could saturate the bounded tail channel before
            // this task polled even once, evicting the watcher with
            // `Lagged` and killing the fold loop on its first item.
            // Doing both inside the spawn pins them adjacent in
            // scheduler order.
            let mut stream = Box::pin(inner_task.file.tail(start_seq));
            'outer: loop {
                tokio::select! {
                    biased;
                    _ = inner_task.shutdown.notified() => {
                        break 'outer;
                    }
                    next = stream.next() => {
                        // BUG_AUDIT_2026_11_14 PERSIST-05: the tail stream
                        // also ENDS when the file evicts a watcher whose
                        // buffer is full: its `Lagged` signal cannot fit in
                        // that same full buffer, so the sender is dropped
                        // with the signal lost. Ending the fold there
                        // stopped materialization for good while the source
                        // was still open and the missed events were still
                        // readable. An end on an open file is lag, and it
                        // recovers through the same catch-up.
                        let next = match next {
                            None if !inner_task.file.is_closed() => {
                                Some(Err(RedexError::Lagged))
                            }
                            other => other,
                        };
                        // An event that does not follow the last one: what is
                        // between them was never here (a replica that skipped
                        // to what its leader still has), or is gone or
                        // damaged. The catch-up looks again, and halts if the
                        // events are really missing: a state without them
                        // would be wrong from here on, and so would every
                        // checkpoint of it.
                        let next = match next {
                            Some(Ok(event)) if event.entry.seq != inner_task.next_to_fold() => {
                                Some(Err(RedexError::Lagged))
                            }
                            other => other,
                        };
                        match next {
                            None => break 'outer,
                            Some(Err(RedexError::Lagged)) => {
                                // Subscriber fell behind the bounded
                                // tail buffer. Pre-fix this broke the
                                // fold loop permanently and a watcher
                                // sitting on `wait_for_seq` would
                                // silently observe stale state past
                                // the lag point.
                                //
                                // Recover by catching up the gap via
                                // direct reads from the in-memory
                                // index, then resubscribing live.
                                // A naive `file.tail(folded+1)`
                                // resubscribe would deadlock when the
                                // gap exceeds `tail_buffer_size`:
                                // backfill pre-flight would signal
                                // `Lagged` again and we'd loop on the
                                // same signal indefinitely.
                                let resume_head = 'catchup: loop {
                                    // Under the state's lock, so that the
                                    // position and the log belong together:
                                    // `replace_state` moves both.
                                    let (resume, head, events) = {
                                        let _state = inner_task.state.read();
                                        let resume = inner_task.next_to_fold();
                                        let head = inner_task.file.next_seq();
                                        if resume >= head {
                                            break 'catchup Some(head);
                                        }
                                        let file = &inner_task.file;
                                        (resume, head, file.read_range(resume, head))
                                    };
                                    // The catch-up must cover the gap from
                                    // its start with no holes: the first
                                    // event is `resume` and each one follows
                                    // its predecessor. Retention (or a
                                    // replica's `skip_to`) can have removed
                                    // any prefix of the range, and
                                    // `read_range` simply omits what is
                                    // gone. BUG_AUDIT_2026_11_14 PERSIST-04:
                                    // only an EMPTY result used to halt, so a
                                    // surviving suffix was folded as if it
                                    // were the whole history and
                                    // `folded_through_seq` advanced past the
                                    // missing prefix. The fold cannot
                                    // recover what is no longer retained;
                                    // halt rather than silently skip ahead.
                                    let mut expected = resume;
                                    let mut missing_from = events.is_empty().then_some(resume);
                                    for event in &events {
                                        if event.entry.seq != expected {
                                            missing_from = Some(expected);
                                            break;
                                        }
                                        expected = event.entry.seq.saturating_add(1);
                                    }
                                    if let Some(gap_start) = missing_from {
                                        tracing::error!(
                                            gap_start,
                                            gap_end = head,
                                            first_retained = events.first().map(|e| e.entry.seq),
                                            "cortex fold task stopped: events \
                                             it still needs are no longer in \
                                             the log"
                                        );
                                        break 'catchup None;
                                    }
                                    let mut halted = false;
                                    for (i, event) in events.into_iter().enumerate() {
                                        // A backlog can be the whole log,
                                        // and no await below is ever
                                        // pending: let the worker's other
                                        // tasks in. It is still READ at
                                        // once, so a retention sweep cannot
                                        // take the rest of it meanwhile.
                                        if i > 0 && i % CATCHUP_YIELD_EVENTS == 0 {
                                            tokio::task::yield_now().await;
                                        }
                                        if handle_event(
                                            &inner_task,
                                            &mut fold,
                                            &event,
                                            policy,
                                        ) {
                                            halted = true;
                                            break;
                                        }
                                    }
                                    if halted {
                                        break 'catchup None;
                                    }
                                };
                                match resume_head {
                                    Some(head) => {
                                        stream = Box::pin(
                                            inner_task.file.tail(head),
                                        );
                                        tracing::warn!(
                                            "cortex fold task recovered \
                                             from tail lag"
                                        );
                                    }
                                    None => break 'outer,
                                }
                            }
                            Some(Err(_)) => {
                                // Closed / Io / other terminal error.
                                break 'outer;
                            }
                            Some(Ok(event)) => {
                                if handle_event(
                                    &inner_task,
                                    &mut fold,
                                    &event,
                                    policy,
                                ) {
                                    break 'outer;
                                }
                            }
                        }
                    }
                }
            }
            inner_task.running.store(false, Ordering::Release);
            inner_task.folded_waiters.wake_through(u64::MAX);
            inner_task.applied_waiters.wake_through(u64::MAX);
            inner_task.stopped.notify_waiters();
        });

        let _owner = Arc::new(ExternalOwner {
            inner: Arc::downgrade(&inner),
        });
        Ok(Self { inner, _owner })
    }
}

impl<State> CortexAdapter<State>
where
    State: Serialize + Send + Sync + 'static,
{
    /// Capture a point-in-time snapshot of the materialized state.
    ///
    /// Returns `(state_bytes, last_seq)` where `state_bytes` is the
    /// postcard-serialized state and `last_seq` is the highest RedEX
    /// sequence successfully *applied* to it as a strict prefix
    /// (i.e. [`Self::applied_through_seq`]). Persist both together —
    /// they form a consistent pair, guaranteed by the adapter
    /// holding the state write lock while advancing the watermark.
    ///
    /// Restore via [`Self::open_from_snapshot`] on a State that
    /// also implements `DeserializeOwned`. Restore tails from
    /// `last_seq + 1`, so any events that were processed but
    /// *skipped* via `recoverable_decode` between snapshots are
    /// re-attempted on restore — preserving "log is the source of
    /// truth" even across the skip-and-continue path. (Pre-fix,
    /// `snapshot` read `folded_through_seq`, which advances over
    /// skipped events; restore tailed from past them and the gap
    /// became permanent in durable state.)
    ///
    /// **Re-apply double-counting.** `state_bytes` reflects
    /// in-memory state at snapshot time, which includes the
    /// effects of every successful fold *including* applies past
    /// any prior skip. Restore tails from the strict-prefix
    /// `last_seq + 1`, so seqs past the skip are re-fed to the
    /// fold function — fold functions that are not idempotent
    /// against re-application will produce divergent state on
    /// restore. The mitigations: (1) make the fold idempotent
    /// (the standard event-sourcing recommendation); (2)
    /// snapshot only when `applied_through_seq() ==
    /// folded_through_seq()` (no gap → no re-apply); or (3)
    /// accept best-effort restore semantics for adapters that
    /// have ever observed a recoverable_decode skip. The
    /// trade-off vs. the pre-fix behavior is asymmetric:
    /// pre-fix, the skipped seq was permanently lost; post-fix,
    /// the skipped seq is re-attempted, at the cost of
    /// double-applying intervening successful seqs for
    /// non-idempotent folds.
    ///
    /// `last_seq` is `None` if no event has been applied yet
    /// since open (the snapshot is still meaningful — it
    /// represents the initial State — but callers typically wait
    /// until [`Self::wait_for_seq`] has returned and
    /// [`Self::applied_through_seq`] has advanced before
    /// snapshotting).
    pub fn snapshot(&self) -> Result<(Vec<u8>, Option<u64>), CortexAdapterError> {
        let state = self.inner.state.read();
        let bytes = postcard::to_allocvec(&*state).map_err(|e| {
            CortexAdapterError::Redex(RedexError::Encode(format!("snapshot serialize: {}", e)))
        })?;
        let watermark = self.inner.applied_through_seq.load(Ordering::Acquire);
        let last_seq = if watermark == u64::MAX {
            None
        } else {
            Some(watermark)
        };
        Ok((bytes, last_seq))
    }
}

impl<State> CortexAdapter<State>
where
    State: DeserializeOwned + Send + Sync + 'static,
{
    /// Open an adapter from a previously-captured snapshot, skipping
    /// the `[0, last_seq]` replay.
    ///
    /// `state_bytes` is the blob returned from [`Self::snapshot`].
    /// `last_seq` is its companion sequence. The tail starts at
    /// `last_seq + 1`; the initial state is deserialized from the
    /// blob; the fold task is spawned as usual.
    ///
    /// If `last_seq` is `None` (no events had been folded at
    /// snapshot time), the tail starts at seq 0 — equivalent to
    /// `StartPosition::FromBeginning` with the deserialized initial
    /// state.
    ///
    /// Fails with [`CortexAdapterError::StateBehindLog`] when the log begins
    /// after `last_seq + 1`: the events between them are gone.
    pub fn open_from_snapshot<F>(
        redex: &Redex,
        name: &ChannelName,
        redex_config: RedexFileConfig,
        adapter_config: CortexAdapterConfig,
        fold: F,
        state_bytes: &[u8],
        last_seq: Option<u64>,
    ) -> Result<Self, CortexAdapterError>
    where
        F: RedexFold<State> + Send + 'static,
    {
        let initial_state = Self::decode_snapshot_state(state_bytes)?;
        Self::open_from_state(
            redex,
            name,
            redex_config,
            adapter_config,
            fold,
            initial_state,
            last_seq,
        )
    }

    /// Decode a snapshot's embedded state: the check a restore runs
    /// before it publishes anything durable (CTX-04).
    pub(crate) fn decode_snapshot_state(state_bytes: &[u8]) -> Result<State, CortexAdapterError> {
        postcard::from_bytes(state_bytes).map_err(|e| {
            CortexAdapterError::Redex(RedexError::Encode(format!("deserialize snapshot: {}", e)))
        })
    }

    /// [`Self::snapshot`] for a checkpoint that the log is trimmed below,
    /// with what `with` reads while the fold stands still. `None` when nothing
    /// was folded, or an event was skipped: its log entry is all there is of
    /// it.
    #[cfg(feature = "cortex")]
    #[allow(clippy::type_complexity)]
    pub(crate) fn checkpoint_state<R>(
        &self,
        with: impl FnOnce(&State) -> R,
    ) -> Result<Option<(Vec<u8>, u64, R)>, CortexAdapterError>
    where
        State: Serialize,
    {
        let state = self.inner.state.read();
        let applied = self.inner.applied_through_seq.load(Ordering::Acquire);
        if applied == u64::MAX || Some(applied) != self.folded_through_seq() {
            return Ok(None);
        }
        let bytes = postcard::to_allocvec(&*state).map_err(|e| {
            CortexAdapterError::Redex(RedexError::Encode(format!("snapshot serialize: {}", e)))
        })?;
        Ok(Some((bytes, applied, with(&state))))
    }

    /// Replace the state by one that ends with the event `through`, and go on
    /// from there. For a store whose log has moved: `replace` gets the old
    /// state, moves the log, and puts the new state in place. It runs under the
    /// state's lock, so that readers see the old state or the new one, and the
    /// fold applies no event of the old log to the new state. If it fails, it
    /// must have changed nothing.
    #[cfg(feature = "cortex")]
    #[cfg_attr(not(feature = "redex-disk"), allow(dead_code))]
    pub(crate) fn replace_state(
        &self,
        through: u64,
        replace: impl FnOnce(&mut State) -> Result<(), RedexError>,
    ) -> Result<(), RedexError> {
        let inner = &self.inner;
        let missed = {
            // A reader may hold it for as long as it likes, or want this thread
            // for something else first.
            let Some(mut state) = inner.state.try_write_for(REPLACE_PATIENCE) else {
                return Err(RedexError::Channel("the store is being read".into()));
            };
            let stopped = !inner.running.load(Ordering::Acquire);
            if stopped || inner.closed.load(Ordering::Acquire) {
                return Err(RedexError::Channel("the store has stopped".into()));
            }
            let next = inner.next_to_fold();
            replace(&mut state)?;
            inner.applied_through_seq.store(through, Ordering::Release);
            inner.folded_through_seq.store(through, Ordering::Release);
            through.saturating_add(1).saturating_sub(next)
        };
        wake_seq_waiters(inner);
        let _ = inner.changes_tx.send(Change::Replaced { through, missed });
        Ok(())
    }

    /// Whether [`Self::close`] was called, or every handle is gone.
    #[cfg(feature = "cortex")]
    pub(crate) fn is_closed(&self) -> bool {
        self.inner.closed.load(Ordering::Acquire)
    }

    /// Whether `reader` is this adapter's fold.
    #[cfg(feature = "cortex")]
    #[cfg_attr(not(feature = "redex-disk"), allow(dead_code))]
    pub(crate) fn reads_with(&self, reader: &Arc<dyn LogReader>) -> bool {
        std::ptr::addr_eq(Arc::as_ptr(reader), Arc::as_ptr(&self.inner))
    }

    /// [`Self::open_from_snapshot`] with the state already decoded.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn open_from_state<F>(
        redex: &Redex,
        name: &ChannelName,
        redex_config: RedexFileConfig,
        adapter_config: CortexAdapterConfig,
        fold: F,
        initial_state: State,
        last_seq: Option<u64>,
    ) -> Result<Self, CortexAdapterError>
    where
        F: RedexFold<State> + Send + 'static,
    {
        let start = match last_seq {
            Some(n) => {
                let next = n.checked_add(1).ok_or_else(|| {
                    CortexAdapterError::Redex(RedexError::Encode(
                        "snapshot last_seq at u64::MAX; cannot resume".to_string(),
                    ))
                })?;
                StartPosition::FromSeq(next)
            }
            None => StartPosition::FromBeginning,
        };
        let config = CortexAdapterConfig {
            start,
            on_fold_error: adapter_config.on_fold_error,
            ryw_inflight_cap: adapter_config.ryw_inflight_cap,
        };
        // Route through `open_unchecked` so the externally-
        // rehydrated state can skip its event prefix.
        Self::open_unchecked(redex, name, redex_config, config, fold, initial_state)
    }
}

impl<State> Clone for CortexAdapter<State> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            _owner: self._owner.clone(),
        }
    }
}

impl<State> std::fmt::Debug for CortexAdapter<State> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CortexAdapter")
            .field("folded_through_seq", &self.folded_through_seq())
            .field("applied_through_seq", &self.applied_through_seq())
            .field("fold_errors", &self.fold_errors())
            .field("running", &self.is_running())
            .field("closed", &self.inner.closed.load(Ordering::Acquire))
            .finish()
    }
}

/// Wake the tasks waiting for a sequence the watermarks have reached.
fn wake_seq_waiters<State>(inner: &AdapterInner<State>) {
    // `u64::MAX` is the "nothing yet" sentinel, not a watermark.
    let folded = inner.folded_through_seq.load(Ordering::Acquire);
    if folded != u64::MAX {
        inner.folded_waiters.wake_through(folded);
    }
    let applied = inner.applied_through_seq.load(Ordering::Acquire);
    if applied != u64::MAX {
        inner.applied_waiters.wake_through(applied);
    }
}

/// Apply one event. Returns `true` if the task should exit
/// (Stop policy + error).
fn handle_event<State, F>(
    inner: &Arc<AdapterInner<State>>,
    fold: &mut F,
    event: &RedexEvent,
    policy: FoldErrorPolicy,
) -> bool
where
    F: RedexFold<State>,
{
    let seq = event.entry.seq;
    // Guard the `u64::MAX` sentinel. `applied_through_seq` /
    // `folded_through_seq` use `u64::MAX` to encode "nothing
    // folded yet"; a real applied seq of `u64::MAX` (only
    // reachable after the file's `next_seq` wraps a full 2^64
    // append range, but `wrapping_add(1)` in the strict-prefix
    // advance below can hit `u64::MAX` from `prev == u64::MAX -
    // 1`) would silently fold into the sentinel and `snapshot`
    // would persist `None`, making restore re-replay the entire
    // chain. `watermark.rs::Watermark` guards the analogous
    // `seq_or_ts` case the same way; the redex-seq path needs
    // the same gate. Halt rather than overflow the sentinel.
    if seq == u64::MAX {
        tracing::error!(
            "cortex fold halting: redex seq reached u64::MAX (sentinel \
             collision); this means the file has assigned every possible \
             seq value, an effectively impossible-without-bug condition"
        );
        return true;
    }
    // Hold the write lock across both the fold and the watermark
    // update so that a `snapshot()` holding `state.read()` observes
    // a consistent `(state, folded_through_seq)` pair — otherwise
    // the state could reflect seq N while the watermark still reads
    // N-1, causing restore to double-apply event N.
    let result = {
        let mut state = inner.state.write();
        // The state was replaced since the event was read, by one that has it
        // already (`replace_state`).
        if seq != inner.next_to_fold() {
            return false;
        }
        let r = fold.apply(event, &mut state);
        // Under `Stop` policy, a per-event recoverable decode
        // failure (postcard error, EventMeta shape mismatch —
        // anything `RedexError::is_recoverable_decode` flags) is
        // treated as skip-and-continue rather than halting. Halting
        // on every such failure would let a single bad event (disk
        // corruption past the 32-bit checksum, or a
        // deliberately-crafted matching-collision tail) wedge the
        // fold task permanently — a DoS vector against multi-tenant
        // cortex instances via one bad event. Stream-level errors
        // (`Io`, `Closed`, `Lagged`) and authorization /
        // configuration errors still halt under `Stop` as
        // documented.
        //
        // Two watermarks; both written under the state write lock
        // so a concurrent `snapshot` reading either one observes a
        // value consistent with the state it sees:
        //   - `applied_through_seq` is a STRICT-PREFIX watermark:
        //     it advances by exactly one only when this seq is
        //     the immediate successor of the current value (or
        //     equals `start_seq` from the sentinel state). Any
        //     skip — `recoverable_decode` under `Stop`, OR any
        //     error under `LogAndContinue` — breaks the prefix
        //     at the skipped seq; further successful applies
        //     cannot heal it. `snapshot` persists this watermark
        //     so restore tails from a position guaranteed to
        //     have every prior seq reflected in state.
        //   - `folded_through_seq` is the HIGHEST PROCESSED
        //     watermark: advances on `Ok(())` AND on every skip
        //     path. Live consumers waiting via `wait_for_seq` use
        //     this watermark so a single bad event doesn't
        //     deadlock them — the DoS-resistance contract.
        // Why two watermarks, not one strict-prefix that lives
        // consumers also wait on: collapsing them re-introduces
        // the deadlock — a consumer waiting for the skipped seq
        // would block forever even though the fold task has
        // moved on.
        // Order: `applied` is stored first so any reader that
        // observes the `folded` Release also synchronizes-with
        // the `applied` Release that preceded it — `applied <=
        // folded` is therefore an invariant at every observable
        // point.
        let applied = matches!(&r, Ok(()));
        let recoverable_decode = matches!(&r, Err(e) if e.is_recoverable_decode());
        let advance = applied
            || matches!((&r, policy), (Err(_), FoldErrorPolicy::LogAndContinue))
            || recoverable_decode;
        if applied {
            // Strict-prefix advance: bump by exactly one if this
            // seq is the immediate successor of the current
            // applied watermark (or this is the very first event
            // and matches `start_seq`). Otherwise the prefix is
            // broken by a prior skip; leave the watermark alone
            // and let restore re-attempt from the gap.
            let prev = inner.applied_through_seq.load(Ordering::Acquire);
            let advance_applied = if prev == u64::MAX {
                seq == inner.start_seq
            } else {
                seq == prev.wrapping_add(1)
            };
            if advance_applied {
                inner.applied_through_seq.store(seq, Ordering::Release);
            }
        }
        if advance {
            inner.folded_through_seq.store(seq, Ordering::Release);
        }
        r
    };

    match result {
        Ok(()) => {
            wake_seq_waiters(inner);
            let _ = inner.changes_tx.send(Change::Folded(seq));
            false
        }
        Err(err) => {
            inner.fold_errors.fetch_add(1, Ordering::AcqRel);
            tracing::warn!(seq = seq, error = %err, "cortex fold error");
            // Per-event decode errors always skip-and-continue;
            // only stream-level / configuration errors halt under
            // `Stop`.
            let recoverable_decode = err.is_recoverable_decode();
            match policy {
                FoldErrorPolicy::Stop if !recoverable_decode => {
                    // The fold task wakes everything that waits once
                    // `running` is false. Do NOT broadcast `seq` on
                    // `changes_tx`: this branch did not advance
                    // `folded_through_seq` (the `advance` gate
                    // above is false for `Stop + non-recoverable`),
                    // and `changes_tx` is documented as carrying
                    // *successful fold-apply* notifications. A
                    // `ChangeEvent::Seq(seq)` for an unapplied
                    // sequence would mislead consumers into
                    // thinking the watermark advanced past the
                    // failure — the very mis-routing the broadcast
                    // contract was designed to avoid.
                    //
                    // The trade-off: subscribers using
                    // `changes_with_lag()` won't see a terminal
                    // event in the stream on halt; they need to
                    // poll `is_running()` separately (or rely on
                    // the broadcast channel ending when all adapter
                    // handles are dropped). That's the documented
                    // failure mode for non-recoverable halts —
                    // surfacing a phantom seq was not.
                    true
                }
                FoldErrorPolicy::Stop | FoldErrorPolicy::LogAndContinue => {
                    // Watermark was already advanced inside the lock
                    // above; just notify waiters.
                    wake_seq_waiters(inner);
                    let _ = inner.changes_tx.send(Change::Folded(seq));
                    false
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::super::channel::ChannelName;
    use super::super::super::redex::{RedexError, RedexFold};
    use super::super::envelope::EventEnvelope;
    use super::super::meta::EventMeta;
    use super::*;
    use bytes::Bytes;

    fn cn(s: &str) -> ChannelName {
        ChannelName::new(s).unwrap()
    }

    struct CountFold;
    impl RedexFold<u64> for CountFold {
        fn apply(&mut self, _ev: &RedexEvent, state: &mut u64) -> Result<(), RedexError> {
            *state += 1;
            Ok(())
        }
    }

    /// An event wakes the tasks whose sequence it reaches and leaves the rest
    /// asleep. Failure-mode audit issue 162.
    #[test]
    fn a_watermark_wakes_only_the_waiters_it_satisfies() {
        use futures::FutureExt;
        let waiters = super::SeqWaiters::default();
        let (three, five, five_too) = (
            waiters.register(3),
            waiters.register(5),
            waiters.register(5),
        );
        waiters.wake_through(2);
        assert_eq!(waiters.waiting.lock().len(), 3, "nobody is due");
        waiters.wake_through(4);
        assert!(three.woken().now_or_never().is_some());
        assert!(five.woken().now_or_never().is_none());
        drop(five_too);
        waiters.wake_through(5);
        assert!(five.woken().now_or_never().is_some());
        assert!(waiters.waiting.lock().is_empty());
    }

    /// Pin: `wait_for_seq(seq)` short-circuits without blocking
    /// when `seq < start_seq` — those events were applied before
    /// the adapter opened (e.g. they're folded into the snapshot
    /// the caller passed to `open_from_snapshot`). Pre-fix the
    /// function used only the `watermark >= seq` check; until at
    /// least one event landed under the new adapter, the
    /// `u64::MAX` "nothing folded yet" sentinel kept the
    /// comparison false and a caller waiting for a stale seq
    /// would block forever.
    #[tokio::test]
    async fn wait_for_seq_short_circuits_below_start_seq() {
        let redex = Redex::new();
        // Pre-populate the file with 5 events via a temporary
        // FromBeginning adapter, then snapshot.
        let bytes;
        let last_seq;
        {
            let pre = CortexAdapter::<u64>::open(
                &redex,
                &cn("cortex/short-circuit"),
                RedexFileConfig::default(),
                CortexAdapterConfig::default(),
                CountFold,
                0u64,
            )
            .unwrap();
            for i in 0..5u64 {
                let meta = EventMeta::new(1, 0, 1, i, 0);
                let env = EventEnvelope::new(meta, Bytes::from_static(b""));
                let seq = pre.ingest(env).unwrap();
                pre.wait_for_seq(seq).await.unwrap();
            }
            let (b, ls) = pre.snapshot().unwrap();
            bytes = b;
            last_seq = ls;
            pre.close().unwrap();
        }

        // Restore from snapshot: `start_seq` is `last_seq + 1 =
        // 5` (the snapshot already absorbed seqs 0..=4). Any
        // wait_for_seq below 5 is conceptually behind us.
        let adapter = CortexAdapter::<u64>::open_from_snapshot(
            &redex,
            &cn("cortex/short-circuit"),
            RedexFileConfig::default(),
            CortexAdapterConfig::default(),
            CountFold,
            &bytes,
            last_seq,
        )
        .unwrap();

        // wait_for_seq(0..5) must all return immediately.
        // Wrap each in a tight timeout — pre-fix behavior was
        // an indefinite block.
        for seq in 0..5u64 {
            tokio::time::timeout(std::time::Duration::from_secs(2), adapter.wait_for_seq(seq))
                .await
                .unwrap_or_else(|_| {
                    panic!(
                        "wait_for_seq({}) blocked past start_seq=5 — \
                     short-circuit regressed",
                        seq
                    )
                })
                .expect("wait_for_seq must Ok-return when seq < start_seq");
        }
    }

    #[tokio::test]
    async fn test_open_ingest_wait_query() {
        let redex = Redex::new();
        let adapter = CortexAdapter::<u64>::open(
            &redex,
            &cn("cortex/counts"),
            RedexFileConfig::default(),
            CortexAdapterConfig::default(),
            CountFold,
            0u64,
        )
        .unwrap();

        for i in 0..10u64 {
            let meta = EventMeta::new(1, 0, 1, i, 0);
            let env = EventEnvelope::new(meta, Bytes::from_static(b""));
            let seq = adapter.ingest(env).unwrap();
            adapter.wait_for_seq(seq).await.unwrap();
        }

        assert_eq!(*adapter.state().read(), 10);
        assert_eq!(adapter.fold_errors(), 0);
        assert!(adapter.is_running());
    }

    #[tokio::test]
    async fn ingest_with_token_carries_envelope_origin_and_assigned_seq() {
        let redex = Redex::new();
        let adapter = CortexAdapter::<u64>::open(
            &redex,
            &cn("cortex/ryw-token"),
            RedexFileConfig::default(),
            CortexAdapterConfig::default(),
            CountFold,
            0u64,
        )
        .unwrap();

        let origin: u64 = 0xCAFE_F00D_DEAD_BEEF;
        let meta = EventMeta::new(1, 0, origin, 0, 0);
        let env = EventEnvelope::new(meta, Bytes::from_static(b""));
        let token = adapter.ingest_with_token(env).unwrap();

        assert_eq!(token.origin_hash, origin);
        assert_eq!(token.channel_hash, cn("cortex/ryw-token").hash());
        assert_eq!(token.channel_hash, adapter.channel_hash());
        assert_eq!(token.seq, 0);

        adapter
            .wait_for_token(token, Duration::from_secs(2))
            .await
            .unwrap();
        assert_eq!(*adapter.state().read(), 1);
    }

    /// Sequence numbers are per channel: a token from channel A must not be
    /// satisfied by channel B's fold passing the same number. B has applied
    /// seq 0..=2, so a seq-0 token from A would have passed before the
    /// channel became part of the token.
    #[tokio::test]
    async fn wait_for_token_refuses_a_token_for_another_channel() {
        let redex = Redex::new();
        let open = |name: &str| {
            CortexAdapter::<u64>::open(
                &redex,
                &cn(name),
                RedexFileConfig::default(),
                CortexAdapterConfig::default(),
                CountFold,
                0u64,
            )
            .unwrap()
        };
        let a = open("cortex/channel-a");
        let b = open("cortex/channel-b");
        assert_ne!(a.channel_hash(), b.channel_hash());

        let env = || EventEnvelope::new(EventMeta::new(1, 0, 7, 0, 0), Bytes::from_static(b""));
        let a_token = a.ingest_with_token(env()).unwrap();
        let mut last = None;
        for _ in 0..3 {
            last = Some(b.ingest_with_token(env()).unwrap());
        }
        let b_token = last.unwrap();
        b.wait_for_token(b_token, Duration::from_secs(2))
            .await
            .unwrap();
        assert!(a_token.seq <= b_token.seq, "B is past A's seq");

        assert_eq!(
            b.wait_for_token(a_token, Duration::from_secs(2)).await,
            Err(WaitForTokenError::WrongChannel {
                token_channel: a.channel_hash(),
                adapter_channel: b.channel_hash(),
            })
        );
        let m = b.ryw_metrics();
        assert_eq!(m.wrong_channel_total, 1);
        // Refused before taking a permit: not counted as a wait.
        assert_eq!(m.waits_total, 1, "only B's own wait above");

        a.wait_for_token(a_token, Duration::from_secs(2))
            .await
            .unwrap();
        assert_eq!(a.ryw_metrics().wrong_channel_total, 0);
    }

    #[tokio::test]
    async fn wait_for_token_returns_queue_full_above_cap() {
        let redex = Redex::new();
        let cfg = CortexAdapterConfig::default().with_ryw_inflight_cap(2);
        let adapter = Arc::new(
            CortexAdapter::<u64>::open(
                &redex,
                &cn("cortex/ryw-queue"),
                RedexFileConfig::default(),
                cfg,
                CountFold,
                0u64,
            )
            .unwrap(),
        );

        // Pin two waiters on a seq that never lands — they hold the
        // permits until their deadline elapses.
        let token = WriteToken::new(0xABCD_EF01, adapter.channel_hash(), 999);
        let a = adapter.clone();
        let h1 = tokio::spawn(async move { a.wait_for_token(token, Duration::from_secs(5)).await });
        let a = adapter.clone();
        let h2 = tokio::spawn(async move { a.wait_for_token(token, Duration::from_secs(5)).await });

        // Give both tasks a moment to claim their permits.
        tokio::time::sleep(Duration::from_millis(50)).await;

        // A third waiter on the same adapter should be rejected
        // immediately with QueueFull — no wait, no timeout.
        let started = tokio::time::Instant::now();
        let err = adapter
            .wait_for_token(token, Duration::from_secs(5))
            .await
            .unwrap_err();
        assert_eq!(err, WaitForTokenError::QueueFull);
        assert!(
            started.elapsed() < Duration::from_millis(100),
            "QueueFull must return immediately, not wait for deadline"
        );

        // Drop the holders so their tasks finish on their own
        // schedule.
        let _ = (h1, h2);
    }

    #[tokio::test]
    async fn ryw_metrics_track_waits_timeouts_and_queue_full() {
        let redex = Redex::new();
        let cfg = CortexAdapterConfig::default().with_ryw_inflight_cap(1);
        let adapter = Arc::new(
            CortexAdapter::<u64>::open(
                &redex,
                &cn("cortex/ryw-metrics"),
                RedexFileConfig::default(),
                cfg,
                CountFold,
                0u64,
            )
            .unwrap(),
        );

        // No waits yet → all zeros.
        let s0 = adapter.ryw_metrics();
        assert_eq!(s0, RywMetricsSnapshot::default());

        // Pin a long waiter to hold the only permit, then attempt a
        // second wait — it must hit QueueFull and bump that counter.
        let token = WriteToken::new(0xABCD_EF01, adapter.channel_hash(), 999);
        let a = adapter.clone();
        let holder = tokio::spawn(async move {
            let _ = a.wait_for_token(token, Duration::from_secs(2)).await;
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        let err = adapter
            .wait_for_token(token, Duration::from_secs(1))
            .await
            .unwrap_err();
        assert_eq!(err, WaitForTokenError::QueueFull);

        // Wait for the holder to time out, then check the counters.
        holder.await.unwrap();
        let s1 = adapter.ryw_metrics();
        assert_eq!(s1.waits_total, 1, "holder takes one permit + one wait slot");
        assert_eq!(s1.timeouts_total, 1, "holder's deadline elapsed");
        assert_eq!(s1.queue_full_total, 1, "saturating attempt was rejected");
        assert_eq!(s1.wrong_origin_total, 0);
        assert!(
            s1.wait_duration_nanos_sum >= 1_000_000_000,
            "holder waited at least its 2s deadline, observed {}ns",
            s1.wait_duration_nanos_sum
        );
    }

    #[tokio::test]
    async fn wait_for_token_with_zero_cap_skips_queue_check() {
        let redex = Redex::new();
        let cfg = CortexAdapterConfig::default().with_ryw_inflight_cap(0);
        let adapter = CortexAdapter::<u64>::open(
            &redex,
            &cn("cortex/ryw-uncapped"),
            RedexFileConfig::default(),
            cfg,
            CountFold,
            0u64,
        )
        .unwrap();

        // With cap=0 the semaphore is None; the path goes straight
        // to the deadline.
        let token = WriteToken::new(0xABCD_EF01, adapter.channel_hash(), 999);
        let err = adapter
            .wait_for_token(token, Duration::from_millis(20))
            .await
            .unwrap_err();
        assert_eq!(err, WaitForTokenError::Timeout);
    }

    #[tokio::test]
    async fn wait_for_token_times_out_when_seq_never_lands() {
        let redex = Redex::new();
        let adapter = CortexAdapter::<u64>::open(
            &redex,
            &cn("cortex/ryw-timeout"),
            RedexFileConfig::default(),
            CortexAdapterConfig::default(),
            CountFold,
            0u64,
        )
        .unwrap();

        let unreachable = WriteToken::new(0xDEAD_BEEF, adapter.channel_hash(), 999);
        let err = adapter
            .wait_for_token(unreachable, Duration::from_millis(50))
            .await
            .unwrap_err();
        assert_eq!(err, WaitForTokenError::Timeout);
    }

    #[tokio::test]
    async fn test_close_stops_fold_task() {
        let redex = Redex::new();
        let adapter = CortexAdapter::<u64>::open(
            &redex,
            &cn("cortex/close"),
            RedexFileConfig::default(),
            CortexAdapterConfig::default(),
            CountFold,
            0u64,
        )
        .unwrap();

        adapter.close().unwrap();
        // Close is idempotent.
        adapter.close().unwrap();

        // Ingest after close returns Closed.
        let meta = EventMeta::new(0, 0, 0, 0, 0);
        let env = EventEnvelope::new(meta, Bytes::from_static(b""));
        let err = adapter.ingest(env).unwrap_err();
        assert!(matches!(err, CortexAdapterError::Closed));

        // State handle still readable.
        assert_eq!(*adapter.state().read(), 0);
    }

    struct FailAtSeq(u64);
    impl RedexFold<u64> for FailAtSeq {
        fn apply(&mut self, ev: &RedexEvent, state: &mut u64) -> Result<(), RedexError> {
            if ev.entry.seq == self.0 {
                Err(RedexError::Encode(format!(
                    "deliberate failure at seq {}",
                    ev.entry.seq
                )))
            } else {
                *state += 1;
                Ok(())
            }
        }
    }

    /// Returns `RedexError::Decode` (recoverable) at the
    /// configured seqs; counts the attempt so tests can assert
    /// re-attempt after restore. Apply on any other seq bumps
    /// state.
    struct FailDecodeAtSeqs {
        skip: std::collections::HashSet<u64>,
        attempts: Arc<AtomicU64>,
    }
    impl RedexFold<u64> for FailDecodeAtSeqs {
        fn apply(&mut self, ev: &RedexEvent, state: &mut u64) -> Result<(), RedexError> {
            self.attempts.fetch_add(1, Ordering::AcqRel);
            if self.skip.contains(&ev.entry.seq) {
                Err(RedexError::Decode(format!(
                    "deliberate decode skip at seq {}",
                    ev.entry.seq
                )))
            } else {
                *state += 1;
                Ok(())
            }
        }
    }

    #[tokio::test]
    async fn test_stop_policy_halts_on_first_error() {
        let redex = Redex::new();
        let adapter = CortexAdapter::<u64>::open(
            &redex,
            &cn("cortex/stop"),
            RedexFileConfig::default(),
            CortexAdapterConfig::default(), // Stop is default
            FailAtSeq(3),
            0u64,
        )
        .unwrap();

        for i in 0..10u64 {
            let meta = EventMeta::new(0, 0, 0, i, 0);
            let env = EventEnvelope::new(meta, Bytes::from_static(b""));
            adapter.ingest(env).unwrap();
        }

        // Wait until fold task stops. wait_for_seq surfaces the
        // halt as Err(Some(folded_through)) — pre-fix it returned
        // silently and the caller had no way to distinguish a
        // halt from a successful fold-through.
        let folded = adapter
            .wait_for_seq(10)
            .await
            .expect_err("Stop policy must surface the halt to wait_for_seq");
        // Seqs 0..=2 folded; seq 3 errored; the watermark caps at
        // 2 under Stop+non-recoverable so `folded_through` reflects
        // the successful prefix.
        assert_eq!(folded, Some(2));
        assert!(!adapter.is_running());
        assert_eq!(adapter.fold_errors(), 1);
        // Seqs 0..=2 folded; seq 3 errored; seqs 4..=9 never folded.
        assert_eq!(*adapter.state().read(), 3);
    }

    /// `changes_tx` is the broadcast channel `changes_with_lag`
    /// surfaces as `ChangeEvent::Seq(u64)` — documented as
    /// "successful fold-apply notification". On the
    /// Stop+non-recoverable halt path, the watermark
    /// (`folded_through_seq`) is NOT advanced, so emitting the
    /// failing seq on `changes_tx` would mis-represent an
    /// unapplied event as if it were folded. Subscribers reading
    /// the broadcast and trusting the contract would advance
    /// their own state machines past the failure.
    ///
    /// Pin: after a Stop-policy halt, the broadcast must contain
    /// the prefix that *did* apply (seqs 0..=2), and must NOT
    /// contain the failing seq (3) or any later seq.
    #[tokio::test]
    async fn stop_policy_does_not_broadcast_failing_seq() {
        use futures::StreamExt;

        let redex = Redex::new();
        let adapter = CortexAdapter::<u64>::open(
            &redex,
            &cn("cortex/stop-no-phantom-seq"),
            RedexFileConfig::default(),
            CortexAdapterConfig::default(), // Stop is default
            FailAtSeq(3),
            0u64,
        )
        .unwrap();

        // Subscribe BEFORE ingesting so we capture every seq.
        let mut changes = adapter.changes_with_lag();

        for i in 0..10u64 {
            let meta = EventMeta::new(0, 0, 0, i, 0);
            let env = EventEnvelope::new(meta, Bytes::from_static(b""));
            adapter.ingest(env).unwrap();
        }

        // Wait for halt. wait_for_seq now surfaces the halt as
        // `Err(Some(folded))` rather than silently returning.
        let _ = adapter
            .wait_for_seq(10)
            .await
            .expect_err("Stop policy halt");
        assert!(!adapter.is_running(), "Stop policy must halt the task");
        assert_eq!(adapter.fold_errors(), 1);

        // Drain the broadcast with a short bound so a regression
        // that re-emits the phantom seq doesn't hang the test.
        let mut received: Vec<u64> = Vec::new();
        loop {
            match tokio::time::timeout(std::time::Duration::from_millis(50), changes.next()).await {
                Ok(Some(ChangeEvent::Seq(s))) => received.push(s),
                Ok(Some(ChangeEvent::Lagged(_))) => continue,
                Ok(None) | Err(_) => break,
            }
        }

        // Successful prefix (0, 1, 2) must be visible. The failing
        // seq (3) and any later seq must NOT.
        assert_eq!(
            received,
            vec![0, 1, 2],
            "broadcast must carry only successfully-folded seqs; \
             pre-fix this would include 3 (the failing seq) as a \
             phantom Seq(3) event, mis-routing subscribers' state"
        );
    }

    // ========================================================================
    // applied_through_seq vs folded_through_seq
    // ========================================================================

    /// Under `Stop` policy, a per-event recoverable decode error
    /// advances `folded_through_seq` (so live consumers don't
    /// deadlock on a permanently-bad event) but must NOT advance
    /// `applied_through_seq` (state at the skipped seq was never
    /// written). When the two were the same atomic,
    /// `wait_for_seq(seq)` returned claiming "state reflects seq"
    /// for events whose mutation never landed.
    #[tokio::test]
    async fn recoverable_decode_skip_advances_folded_but_not_applied() {
        let redex = Redex::new();
        let attempts = Arc::new(AtomicU64::new(0));
        let fold = FailDecodeAtSeqs {
            skip: [3u64].into_iter().collect(),
            attempts: attempts.clone(),
        };
        let adapter = CortexAdapter::<u64>::open(
            &redex,
            &cn("cortex/audit-6-skip"),
            RedexFileConfig::default(),
            CortexAdapterConfig::default(), // Stop is default
            fold,
            0u64,
        )
        .unwrap();

        for i in 0..6u64 {
            let meta = EventMeta::new(0, 0, 0, i, 0);
            let env = EventEnvelope::new(meta, Bytes::from_static(b""));
            adapter.ingest(env).unwrap();
        }
        adapter.wait_for_seq(5).await.unwrap();

        // Live consumer didn't deadlock — folded reached the tail.
        assert_eq!(
            adapter.folded_through_seq(),
            Some(5),
            "folded must advance over the recoverable_decode skip",
        );
        // STRICT-PREFIX: applied caps at 2 (the last consecutive
        // successful seq before the gap at seq 3). Subsequent
        // successful applies at 4 and 5 do NOT heal the prefix.
        assert_eq!(
            adapter.applied_through_seq(),
            Some(2),
            "strict-prefix watermark caps at the last consecutive Ok before the skip",
        );
        // State count = 5 (seqs 0,1,2,4,5 applied; 3 skipped).
        // The fold function still mutated state for the seqs it
        // saw — only the WATERMARK is strict-prefix.
        assert_eq!(*adapter.state().read(), 5);
        assert_eq!(adapter.fold_errors(), 1);
        // Task still running — recoverable decode does not halt
        // under Stop.
        assert!(adapter.is_running());
        // Six attempts (one per event). The `attempts` counter
        // pins that the fold function was invoked for the
        // skipped seq (skip is detected inside the fold, not
        // upstream).
        assert_eq!(attempts.load(Ordering::Acquire), 6);
    }

    /// When the FIRST event is skipped via
    /// recoverable_decode, `applied_through_seq`
    /// stays at the "nothing applied yet" sentinel until a
    /// subsequent successful fold. This is the strict shape: an
    /// adapter freshly opened that has only seen skipped events
    /// reports `None` from `applied_through_seq`, even though
    /// `folded_through_seq` reports the highest skipped seq.
    #[tokio::test]
    async fn applied_stays_at_sentinel_when_only_skipped_events_processed() {
        let redex = Redex::new();
        let attempts = Arc::new(AtomicU64::new(0));
        let fold = FailDecodeAtSeqs {
            skip: [0u64, 1, 2].into_iter().collect(),
            attempts: attempts.clone(),
        };
        let adapter = CortexAdapter::<u64>::open(
            &redex,
            &cn("cortex/audit-6-only-skips"),
            RedexFileConfig::default(),
            CortexAdapterConfig::default(),
            fold,
            0u64,
        )
        .unwrap();

        for i in 0..3u64 {
            let meta = EventMeta::new(0, 0, 0, i, 0);
            let env = EventEnvelope::new(meta, Bytes::from_static(b""));
            adapter.ingest(env).unwrap();
        }
        adapter.wait_for_seq(2).await.unwrap();

        assert_eq!(adapter.folded_through_seq(), Some(2));
        assert_eq!(
            adapter.applied_through_seq(),
            None,
            "no successful apply ⇒ applied_through_seq stays at sentinel",
        );
        assert_eq!(*adapter.state().read(), 0);
    }

    /// `snapshot()` must use `applied_through_seq`, not
    /// `folded_through_seq`. When the two were the same atomic,
    /// snapshot persisted the highest folded seq — including
    /// skipped events — so a restore tailed from past the skip
    /// and the skipped seq became permanently lost from durable
    /// state, even though the in-memory state at snapshot time
    /// never reflected it.
    #[tokio::test]
    async fn snapshot_last_seq_reflects_applied_not_folded_after_skip() {
        let redex = Redex::new();
        let attempts = Arc::new(AtomicU64::new(0));
        let fold = FailDecodeAtSeqs {
            skip: [5u64].into_iter().collect(),
            attempts: attempts.clone(),
        };
        let adapter = CortexAdapter::<u64>::open(
            &redex,
            &cn("cortex/audit-7-snapshot"),
            RedexFileConfig::default(),
            CortexAdapterConfig::default(),
            fold,
            0u64,
        )
        .unwrap();

        // 8 events; seq 5 will be skipped via recoverable_decode.
        for i in 0..8u64 {
            let meta = EventMeta::new(0, 0, 0, i, 0);
            let env = EventEnvelope::new(meta, Bytes::from_static(b""));
            adapter.ingest(env).unwrap();
        }
        adapter.wait_for_seq(7).await.unwrap();

        let folded = adapter.folded_through_seq();
        let applied = adapter.applied_through_seq();
        assert_eq!(folded, Some(7), "folded includes the skipped seq's slot");
        assert_eq!(
            applied,
            Some(4),
            "strict-prefix applied caps at the last consecutive Ok (seq 4) before the gap at seq 5",
        );

        let (_bytes, last_seq) = adapter.snapshot().unwrap();
        // snapshot reflects applied (strict-prefix), not folded.
        // Pre-fix snapshot returned Some(7) — restore would tail
        // from seq 8 and seq 5 would be permanently lost from
        // durable state.
        assert_eq!(last_seq, applied);
        assert_eq!(last_seq, Some(4));
    }

    /// Strict shape: when the LAST processed event is skipped,
    /// snapshot's `last_seq` must stay at the highest *applied*
    /// seq — not advance to the skipped one. Without the split,
    /// snapshot returned the skipped seq; restore tailed from
    /// past it; skipped event was lost.
    #[tokio::test]
    async fn snapshot_last_seq_does_not_advance_to_a_skipped_tail() {
        let redex = Redex::new();
        let attempts = Arc::new(AtomicU64::new(0));
        let fold = FailDecodeAtSeqs {
            // Skip the LAST event so applied < folded at snapshot time.
            skip: [4u64].into_iter().collect(),
            attempts: attempts.clone(),
        };
        let adapter = CortexAdapter::<u64>::open(
            &redex,
            &cn("cortex/audit-7-tail-skip"),
            RedexFileConfig::default(),
            CortexAdapterConfig::default(),
            fold,
            0u64,
        )
        .unwrap();

        for i in 0..5u64 {
            let meta = EventMeta::new(0, 0, 0, i, 0);
            let env = EventEnvelope::new(meta, Bytes::from_static(b""));
            adapter.ingest(env).unwrap();
        }
        adapter.wait_for_seq(4).await.unwrap();

        assert_eq!(adapter.folded_through_seq(), Some(4));
        assert_eq!(
            adapter.applied_through_seq(),
            Some(3),
            "tail apply was skipped ⇒ applied stays at the prior successful seq",
        );

        let (_bytes, last_seq) = adapter.snapshot().unwrap();
        assert_eq!(
            last_seq,
            Some(3),
            "pre-fix this would be Some(4) and a restore would tail from 5, \
             dropping seq 4 permanently from durable state",
        );
    }

    /// End-to-end: an adapter whose fold previously skipped seq
    /// N via recoverable_decode is snapshotted, closed, and
    /// reopened via `open_from_snapshot` with a fold that NOW
    /// handles seq N successfully (e.g. a software upgrade fixed
    /// the decoder). On restore, seq N must be re-fed to the
    /// fold function — without the strict-prefix watermark,
    /// snapshot's `last_seq` would be the highest folded
    /// (advanced over skips), restore would tail from past the
    /// skipped seq, and the previously-skipped event would be
    /// permanently lost.
    ///
    /// Asserts the strict-prefix `last_seq` and that the skipped
    /// seq is re-fed on restore. State-count after restore is
    /// fold-dependent (see `snapshot` doc on the re-apply
    /// double-counting trade-off) and is not pinned here.
    #[tokio::test]
    async fn restore_after_skip_re_attempts_skipped_event() {
        let redex = Redex::new();
        let pre_attempts = Arc::new(AtomicU64::new(0));
        let pre_fold = FailDecodeAtSeqs {
            skip: [2u64].into_iter().collect(),
            attempts: pre_attempts.clone(),
        };
        let adapter = CortexAdapter::<u64>::open(
            &redex,
            &cn("cortex/audit-6-7-restore-reattempt"),
            RedexFileConfig::default(),
            CortexAdapterConfig::default(),
            pre_fold,
            0u64,
        )
        .unwrap();

        for i in 0..5u64 {
            let meta = EventMeta::new(0, 0, 0, i, 0);
            let env = EventEnvelope::new(meta, Bytes::from_static(b""));
            adapter.ingest(env).unwrap();
        }
        adapter.wait_for_seq(4).await.unwrap();

        // Pre-snapshot state: STRICT-PREFIX applied caps at 1
        // (seq 2 was skipped; the prefix breaks there). Folded
        // reached 4. The fold function still wrote state for
        // every Ok (0,1,3,4) so state count is 4.
        assert_eq!(adapter.applied_through_seq(), Some(1));
        assert_eq!(adapter.folded_through_seq(), Some(4));
        assert_eq!(*adapter.state().read(), 4);
        let (bytes, last_seq) = adapter.snapshot().unwrap();
        // snapshot must reflect applied (strict-prefix), so
        // restore tails from seq 2 and re-attempts the skipped
        // event plus everything after.
        assert_eq!(last_seq, Some(1));
        adapter.close().unwrap();

        // Reopen with a fold that handles seq 2 successfully
        // this time (no entries in `skip`). The previously-
        // skipped event must be re-fed, AND so must seqs 3 and
        // 4 (because their prior application is not part of the
        // snapshot's strict-prefix watermark — only seqs 0..=1
        // are guaranteed reflected in the rehydrated state).
        let post_attempts = Arc::new(AtomicU64::new(0));
        let post_fold = FailDecodeAtSeqs {
            skip: std::collections::HashSet::new(),
            attempts: post_attempts.clone(),
        };
        let restored = CortexAdapter::<u64>::open_from_snapshot(
            &redex,
            &cn("cortex/audit-6-7-restore-reattempt"),
            RedexFileConfig::default(),
            CortexAdapterConfig::default(),
            post_fold,
            &bytes,
            last_seq,
        )
        .unwrap();

        restored.wait_for_seq(4).await.unwrap();

        // Pre-fix this assertion would FAIL: snapshot would have
        // returned Some(4) (folded), restore would tail from
        // seq 5, the post_fold would never see seq 2, and the
        // skipped event would be permanently lost.
        let post_invocations = post_attempts.load(Ordering::Acquire);
        assert_eq!(
            post_invocations, 3,
            "post-restore fold must be re-fed seqs 2, 3, 4 (everything past the \
             snapshot's strict-prefix watermark)",
        );
        // After restore, the strict-prefix watermark heals all
        // the way to seq 4 because every event from start_seq=2
        // onwards applied successfully on the second pass.
        assert_eq!(restored.applied_through_seq(), Some(4));
        // State count is fold-dependent on idempotency. CountFold
        // is *not* idempotent (each apply increments), so seqs
        // 3 and 4 are double-counted: pre-restore in-memory
        // state was 4 (seqs 0,1,3,4 applied), snapshot bytes
        // serialized that 4, restore deserializes 4 + applies
        // seqs 2,3,4 = 7. The audit-fix's *correctness* claim is
        // not "state matches what a re-fold from scratch would
        // produce" — that requires either an idempotent fold or
        // snapshotting only when there's no gap (see `snapshot`
        // doc). The claim is "the skipped seq is re-fed instead
        // of being permanently lost from durable state" — pinned
        // by `post_invocations == 3` above.
        assert_eq!(
            *restored.state().read(),
            7,
            "non-idempotent CountFold double-counts seqs past the gap; this is the \
             documented re-apply trade-off, not a bug",
        );
    }

    /// Pin: `wait_for_seq(seq)` returns promptly even when seq
    /// was skipped via recoverable_decode. The DoS-resistance
    /// contract (one bad event must not deadlock live consumers)
    /// is preserved by the `applied`/`folded` split — `wait_for_seq`
    /// still waits on `folded`, which advances over skips.
    #[tokio::test]
    async fn wait_for_seq_returns_after_recoverable_decode_skip() {
        let redex = Redex::new();
        let attempts = Arc::new(AtomicU64::new(0));
        let fold = FailDecodeAtSeqs {
            skip: [0u64].into_iter().collect(),
            attempts: attempts.clone(),
        };
        let adapter = CortexAdapter::<u64>::open(
            &redex,
            &cn("cortex/audit-6-no-deadlock"),
            RedexFileConfig::default(),
            CortexAdapterConfig::default(),
            fold,
            0u64,
        )
        .unwrap();

        let meta = EventMeta::new(0, 0, 0, 0, 0);
        let env = EventEnvelope::new(meta, Bytes::from_static(b""));
        let seq = adapter.ingest(env).unwrap();

        // wait_for_seq must NOT block on the skipped seq.
        // Tight timeout — pre-fix shape never had this hazard;
        // the post-fix split must preserve it. (If `wait_for_seq`
        // ever silently switches to `applied_through_seq`, this
        // regresses with an indefinite hang.)
        tokio::time::timeout(std::time::Duration::from_secs(2), adapter.wait_for_seq(seq))
            .await
            .expect("wait_for_seq must return promptly even for a recoverable-decode-skipped seq")
            .expect("recoverable-decode skip still advances the folded watermark");

        // Confirm what was actually observable at return:
        // folded reached seq, applied did not.
        assert_eq!(adapter.folded_through_seq(), Some(0));
        assert_eq!(adapter.applied_through_seq(), None);
    }

    // ========================================================================
    // open must reject FromSeq(n>0) / LiveOnly
    // ========================================================================

    /// `open` rejects `StartPosition::FromSeq(n)` for n > 0
    /// because the watermark would advance past events the adapter
    /// never folded, leaving `wait_for_seq` lying about applied
    /// state. Callers that intentionally skip a prefix must use
    /// `open_from_snapshot`.
    #[test]
    fn open_rejects_from_seq_n_greater_than_zero() {
        let redex = Redex::new();
        let cfg = CortexAdapterConfig::new().with_start(StartPosition::FromSeq(5));
        let result = CortexAdapter::<u64>::open(
            &redex,
            &cn("cortex/from-seq-guard"),
            RedexFileConfig::default(),
            cfg,
            CountFold,
            0u64,
        );
        assert!(
            matches!(result, Err(CortexAdapterError::InvalidStartPosition(_))),
            "open must reject FromSeq(n>0), got {:?}",
            result.map(|_| "Ok"),
        );
    }

    /// `open` rejects `StartPosition::LiveOnly` for the same
    /// reason — the start_seq is `file.next_seq()`, so any prior
    /// events go un-folded but the watermark advances past them.
    #[test]
    fn open_rejects_live_only_start_position() {
        let redex = Redex::new();
        let cfg = CortexAdapterConfig::new().with_start(StartPosition::LiveOnly);
        let result = CortexAdapter::<u64>::open(
            &redex,
            &cn("cortex/live-only-guard"),
            RedexFileConfig::default(),
            cfg,
            CountFold,
            0u64,
        );
        assert!(
            matches!(result, Err(CortexAdapterError::InvalidStartPosition(_))),
            "open must reject LiveOnly, got {:?}",
            result.map(|_| "Ok"),
        );
    }

    // ========================================================================
    // Stop policy must skip-and-continue on per-event Decode errors
    // ========================================================================

    struct FailDecodeAtSeq(u64);
    impl RedexFold<u64> for FailDecodeAtSeq {
        fn apply(&mut self, ev: &RedexEvent, state: &mut u64) -> Result<(), RedexError> {
            if ev.entry.seq == self.0 {
                // Decode-class error: simulates a corrupt postcard
                // tail / EventMeta shape mismatch / checksum miss
                // — exactly what the cortex fold paths surface as
                // RedexError::Decode.
                Err(RedexError::Decode(format!(
                    "deliberate decode failure at seq {}",
                    ev.entry.seq
                )))
            } else {
                *state += 1;
                Ok(())
            }
        }
    }

    /// Under `Stop` policy, a `RedexError::Decode` MUST NOT halt
    /// the fold task — it's a per-event recoverable failure
    /// (corrupt event payload past the 32-bit checksum, or an
    /// attacker-crafted matching collision). Pre-fix this hung
    /// the task on the first bad event, DoSing the cortex via one
    /// payload. Post-fix: the bad event is logged + skipped, the
    /// watermark advances, and subsequent events still fold.
    #[tokio::test]
    async fn stop_policy_skips_recoverable_decode_error() {
        let redex = Redex::new();
        let adapter = CortexAdapter::<u64>::open(
            &redex,
            &cn("cortex/decode-skip"),
            RedexFileConfig::default(),
            CortexAdapterConfig::default(), // Stop is default
            FailDecodeAtSeq(3),
            0u64,
        )
        .unwrap();

        for i in 0..10u64 {
            let meta = EventMeta::new(0, 0, 0, i, 0);
            let env = EventEnvelope::new(meta, Bytes::from_static(b""));
            let seq = adapter.ingest(env).unwrap();
            adapter.wait_for_seq(seq).await.unwrap();
        }

        // Fold task is still running — the decode error didn't
        // halt it. fold_errors counts the one bad event.
        assert!(
            adapter.is_running(),
            "Stop policy must NOT halt on RedexError::Decode"
        );
        assert_eq!(adapter.fold_errors(), 1);
        // Seqs 0,1,2,4,5,6,7,8,9 folded; seq 3 skipped.
        assert_eq!(*adapter.state().read(), 9);
    }

    /// `Encode` errors (storage / user-fold-level) STILL halt
    /// under `Stop` — pins the conservative boundary so the
    /// recoverable-decode carve-out is strictly limited to per-event
    /// decode failures. The pre-existing `test_stop_policy_halts_on_first_error`
    /// already exercises this with `RedexError::Encode`, but we
    /// pin the contract explicitly here so a future expansion of
    /// `is_recoverable_decode` (e.g. accidentally including
    /// `Encode`) is caught.
    #[test]
    fn redex_error_recoverable_decode_classification_is_decode_only() {
        assert!(RedexError::Decode("x".into()).is_recoverable_decode());
        assert!(!RedexError::Encode("x".into()).is_recoverable_decode());
        assert!(!RedexError::Closed.is_recoverable_decode());
        assert!(!RedexError::Io("x".into()).is_recoverable_decode());
        assert!(!RedexError::Lagged.is_recoverable_decode());
        assert!(!RedexError::Unauthorized.is_recoverable_decode());
    }

    /// `FromSeq(0)` is equivalent to `FromBeginning` (no events
    /// skipped) and must still be accepted — pins the boundary so
    /// the start-position guard doesn't accidentally lock out the
    /// degenerate-but-valid `FromSeq(0)` form.
    #[tokio::test]
    async fn open_accepts_from_seq_zero() {
        let redex = Redex::new();
        let cfg = CortexAdapterConfig::new().with_start(StartPosition::FromSeq(0));
        CortexAdapter::<u64>::open(
            &redex,
            &cn("cortex/from-seq-zero"),
            RedexFileConfig::default(),
            cfg,
            CountFold,
            0u64,
        )
        .expect("FromSeq(0) is equivalent to FromBeginning and must be accepted");
    }

    // ========================================================================
    // changes_with_lag must surface BroadcastStream::Lagged
    // ========================================================================

    /// `changes_with_lag` yields a `ChangeEvent::Lagged(n)` when a
    /// subscriber falls behind the broadcast channel capacity. Pre-
    /// fix `changes()` silently dropped these events via
    /// `filter_map(|r| r.ok())`; downstream telemetry consumers had
    /// no way to detect or count missed change notifications.
    ///
    /// Setup: subscribe, then ingest more than CHANGES_BROADCAST_CAP
    /// (64) events without polling the stream. The broadcast channel
    /// drops the oldest, and the next stream poll surfaces a
    /// `Lagged(n)` for the dropped count.
    #[tokio::test]
    async fn changes_with_lag_yields_lagged_when_subscriber_falls_behind() {
        let redex = Redex::new();
        let adapter = CortexAdapter::<u64>::open(
            &redex,
            &cn("cortex/lag"),
            RedexFileConfig::default(),
            CortexAdapterConfig::default(),
            CountFold,
            0u64,
        )
        .unwrap();

        let stream = adapter.changes_with_lag();
        tokio::pin!(stream);

        // Ingest CHANGES_BROADCAST_CAP + 16 events without polling
        // the stream. The broadcast channel will drop the oldest 16
        // (or thereabouts — the exact count depends on broadcast
        // semantics; we just need at least one Lagged emission).
        let total = (CHANGES_BROADCAST_CAP + 16) as u64;
        for i in 0..total {
            let meta = EventMeta::new(0, 0, 0, i, 0);
            let env = EventEnvelope::new(meta, Bytes::from_static(b""));
            let seq = adapter.ingest(env).unwrap();
            adapter.wait_for_seq(seq).await.unwrap();
        }

        // First poll should see a Lagged event (the broadcast channel
        // has overflowed). Drain the stream up to a reasonable cap and
        // assert at least one Lagged event was observed.
        let mut saw_lagged = false;
        let mut saw_seq = false;
        for _ in 0..(total as usize + 4) {
            match tokio::time::timeout(std::time::Duration::from_millis(50), stream.next()).await {
                Ok(Some(ChangeEvent::Lagged(n))) => {
                    saw_lagged = true;
                    assert!(n > 0, "Lagged count must be positive");
                }
                Ok(Some(ChangeEvent::Seq(_))) => {
                    saw_seq = true;
                }
                Ok(None) | Err(_) => break,
            }
        }
        assert!(
            saw_lagged,
            "subscriber that fell behind {} events must observe Lagged",
            CHANGES_BROADCAST_CAP + 16,
        );
        assert!(
            saw_seq,
            "the stream should still emit Seq events after the lag",
        );
    }

    /// Pin: when the tail stream surfaces `RedexError::Lagged` the
    /// fold task catches the gap up via direct in-memory reads and
    /// resubscribes live, rather than silently exiting. Pre-fix
    /// the match arm broke out of the fold loop the first time the
    /// subscriber fell behind `tail_buffer_size`; state then never
    /// advanced past the lag point and `wait_for_seq` returned
    /// immediately on the `running == false` branch with no
    /// indication anything went wrong.
    ///
    /// Triggers `Lagged` deterministically via the backfill
    /// pre-flight: 50 events in the index with `tail_buffer_size =
    /// 4` exceeds the buffer, so `RedexFile::tail` signals
    /// `Lagged` as the very first stream item.
    #[tokio::test]
    async fn fold_task_recovers_from_tail_lagged() {
        let redex = Redex::new();
        let cfg = RedexFileConfig::default().with_tail_buffer_size(4);

        // Stage the gap in the file's in-memory index without
        // going through an adapter (no watchers → no lag pressure
        // during stage). `CountFold` ignores payload, so empty
        // bytes are fine.
        let file = redex
            .open_file(&cn("cortex/tail-lag-recovery"), cfg)
            .unwrap();
        for _ in 0..50u64 {
            file.append(b"").unwrap();
        }

        // Open a FromBeginning adapter on the same file. The
        // tail()'s backfill pre-flight sees 50 retained events vs.
        // buffer=4 and signals Lagged first thing. Post-fix the
        // recovery loop reads the gap from the index and tails
        // live; pre-fix the fold task exits and state stays at 0.
        let adapter = CortexAdapter::<u64>::open(
            &redex,
            &cn("cortex/tail-lag-recovery"),
            RedexFileConfig::default(), // ignored on reopen
            CortexAdapterConfig::default(),
            CountFold,
            0u64,
        )
        .unwrap();

        tokio::time::timeout(std::time::Duration::from_secs(5), adapter.wait_for_seq(49))
            .await
            .expect("wait_for_seq(49) timed out — tail-Lagged recovery regressed")
            .expect("fold task must remain alive through Lagged recovery");

        assert_eq!(*adapter.state().read(), 50);
        assert!(
            adapter.is_running(),
            "fold task must stay alive after recovering from tail lag",
        );
        assert_eq!(adapter.fold_errors(), 0);
    }

    /// Opening on a long log does not keep the worker until the log is
    /// folded.
    #[tokio::test(flavor = "current_thread")]
    async fn catch_up_lets_other_tasks_run() {
        const EVENTS: u64 = 50 * CATCHUP_YIELD_EVENTS as u64;
        let redex = Redex::new();
        let name = cn("cortex/catch-up-yields");
        let file = redex
            .open_file(&name, RedexFileConfig::default().with_tail_buffer_size(4))
            .unwrap();
        for _ in 0..EVENTS {
            file.append(b"").unwrap();
        }
        let adapter = CortexAdapter::<u64>::open(
            &redex,
            &name,
            RedexFileConfig::default(), // ignored on reopen
            CortexAdapterConfig::default(),
            CountFold,
            0u64,
        )
        .unwrap();

        // On this one thread, every look at a half-folded state is a turn
        // the fold task gave up.
        let mut partial = 0;
        while *adapter.state().read() < EVENTS {
            if *adapter.state().read() > 0 {
                partial += 1;
            }
            tokio::task::yield_now().await;
        }
        assert!(partial >= 40, "only {partial} turns in {EVENTS} events");
    }

    /// BUG_AUDIT_2026_11_14 PERSIST-04: a from-beginning materializer on a
    /// file whose retention has evicted a PREFIX of the history must not
    /// fold the surviving suffix as if it were the whole history. Before
    /// the fix the lag catch-up halted only on an EMPTY range, so it folded
    /// seqs 3..4, advanced `folded_through_seq` to 4, and `wait_for_seq(4)`
    /// succeeded on a state missing seqs 0..2.
    #[tokio::test]
    async fn catch_up_refuses_a_range_whose_prefix_was_evicted() {
        let redex = Redex::new();
        let name = cn("cortex/catch-up-evicted-prefix");
        let file = redex
            .open_file(
                &name,
                RedexFileConfig::default()
                    .with_tail_buffer_size(4)
                    .with_retention_max_events(2),
            )
            .unwrap();
        for _ in 0..5u64 {
            file.append(b"").unwrap();
        }
        file.sweep_retention();
        assert_eq!(file.lowest_retained_seq(), Some(3), "seqs 0..2 are gone");

        let adapter = CortexAdapter::<u64>::open(
            &redex,
            &name,
            RedexFileConfig::default(),
            CortexAdapterConfig::default(),
            CountFold,
            0u64,
        )
        .unwrap();
        let waited =
            tokio::time::timeout(std::time::Duration::from_secs(5), adapter.wait_for_seq(4))
                .await
                .expect("the halted fold must release waiters, not hang them");
        assert!(
            waited.is_err(),
            "wait_for_seq(4) must not succeed on a state missing seqs 0..2"
        );
        assert!(
            !adapter.is_running(),
            "the fold halts on unrecoverable history loss"
        );
        assert_eq!(
            *adapter.state().read(),
            0,
            "nothing of the suffix was folded"
        );
    }

    /// BUG_AUDIT_2026_11_14 PERSIST-05: when a producer overflows the live
    /// tail buffer while the fold task is not running, the file drops the
    /// watcher, and its `Lagged` signal is lost because it cannot fit in the
    /// same full buffer. The fold task then sees the buffered events and a
    /// plain end of stream. Before the fix it treated that end as
    /// terminal, and materialization stopped for good on an open file whose
    /// missed events were still readable.
    ///
    /// A current-thread runtime makes the overflow deterministic: the fold
    /// task cannot run while the test appends synchronously.
    #[tokio::test(flavor = "current_thread")]
    async fn fold_task_recovers_when_overflow_ends_the_tail_stream() {
        let redex = Redex::new();
        let name = cn("cortex/overflow-eof");
        let file = redex
            .open_file(&name, RedexFileConfig::default().with_tail_buffer_size(4))
            .unwrap();
        let adapter = CortexAdapter::<u64>::open(
            &redex,
            &name,
            RedexFileConfig::default(),
            CortexAdapterConfig::default(),
            CountFold,
            0u64,
        )
        .unwrap();
        // Let the fold task register its live tail and park on it.
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
        // 20 appends with no yield: the first 4 fill the buffer, the 5th
        // evicts the watcher (its Lagged signal does not fit), the rest
        // are readable only from the file.
        for _ in 0..20u64 {
            file.append(b"").unwrap();
        }
        tokio::time::timeout(std::time::Duration::from_secs(5), adapter.wait_for_seq(19))
            .await
            .expect("wait_for_seq(19) timed out: the fold stopped at the overflow")
            .expect("the fold task must recover from an overflow-ended stream");
        assert_eq!(*adapter.state().read(), 20);
        assert!(adapter.is_running());
    }

    /// A replica that skips ahead leaves a hole in its log. The events after
    /// it arrive on the live tail like any other, and used to be folded as if
    /// nothing were missing.
    #[tokio::test]
    async fn a_live_fold_stops_at_a_hole_and_keeps_its_state() {
        let redex = Redex::new();
        let name = cn("cortex/live-hole");
        let file = redex.open_file(&name, RedexFileConfig::default()).unwrap();
        let adapter = CortexAdapter::<u64>::open(
            &redex,
            &name,
            RedexFileConfig::default(),
            CortexAdapterConfig::default(),
            CountFold,
            0u64,
        )
        .unwrap();
        for _ in 0..3 {
            file.append(b"").unwrap();
        }
        adapter.wait_for_seq(2).await.unwrap();

        file.skip_to(10).unwrap();
        assert_eq!(file.append(b"").unwrap(), 10);
        let waited =
            tokio::time::timeout(std::time::Duration::from_secs(5), adapter.wait_for_seq(10))
                .await
                .expect("the stopped fold must release waiters");
        assert_eq!(waited, Err(Some(2)));
        assert!(!adapter.is_running());
        assert_eq!(*adapter.state().read(), 3, "event 10 was not folded");
        assert_eq!(adapter.snapshot().unwrap().1, Some(2));
    }

    /// The fold holds an event, about to apply it, when the state is replaced
    /// by one that covers it. It is dropped, and the fold goes on after the new
    /// state. A state that is not replaced after all stays, and is folded on.
    #[tokio::test]
    async fn an_event_of_the_old_log_does_not_get_into_a_new_state() {
        let redex = Redex::new();
        let name = cn("cortex/replaced");
        let config = RedexFileConfig::default();
        let file = redex.open_file(&name, config.clone()).unwrap();
        let start = CortexAdapterConfig::default();
        let adapter = CortexAdapter::open(&redex, &name, config, start, CountFold, 0u64).unwrap();
        for _ in 0..3 {
            file.append(b"").unwrap();
        }
        adapter.wait_for_seq(2).await.unwrap();
        let held = file.read_one(2).unwrap();

        let failed = adapter.replace_state(9, |_| Err(RedexError::Closed));
        assert!(failed.is_err());
        assert_eq!(adapter.folded_through_seq(), Some(2));
        adapter
            .replace_state(9, |state| {
                file.skip_to(10)?;
                *state = 100;
                Ok(())
            })
            .unwrap();
        let policy = FoldErrorPolicy::Stop;
        assert!(!handle_event(&adapter.inner, &mut CountFold, &held, policy));
        assert_eq!(*adapter.state().read(), 100);
        assert_eq!(adapter.applied_through_seq(), Some(9));

        assert_eq!(file.append(b"").unwrap(), 10);
        adapter.wait_for_seq(10).await.unwrap();
        assert_eq!(*adapter.state().read(), 101);
        assert_eq!(adapter.snapshot().unwrap().1, Some(10));
    }

    /// The same hole after a restart: the state ends before the log begins.
    #[tokio::test]
    async fn an_open_refuses_a_state_that_ends_before_the_log_begins() {
        let redex = Redex::new();
        let name = cn("cortex/state-behind-log");
        let file = redex.open_file(&name, RedexFileConfig::default()).unwrap();
        let open = |last_seq| {
            CortexAdapter::<u64>::open_from_snapshot(
                &redex,
                &name,
                RedexFileConfig::default(),
                CortexAdapterConfig::default(),
                CountFold,
                &postcard::to_allocvec(&3u64).unwrap(),
                Some(last_seq),
            )
        };
        file.skip_to(10).unwrap();
        // The log holds nothing yet, and then one event: the same hole.
        for _ in 0..2 {
            let refused = open(2).unwrap_err();
            assert!(
                matches!(
                    refused,
                    CortexAdapterError::StateBehindLog {
                        state_ends_at: 2,
                        log_starts_at: 10
                    }
                ),
                "{refused}"
            );
            let message = refused.to_string();
            assert!(message.contains("seq 2,") && message.contains("seq 10:"));
            file.append(b"").unwrap();
        }
        let adapter = open(9).expect("a state that ends right before the log");
        adapter.wait_for_seq(11).await.unwrap();
        assert_eq!(*adapter.state().read(), 5);
    }

    /// CTX-03: the fold task holds the adapter's state while it awaits
    /// the file's tail, so dropping the last handle without `close` left
    /// the materializer running for good, holding the file, the state and
    /// the change sender, and a watch stream never ended. Dropping the last
    /// handle closes the adapter; dropping one of two does not.
    #[tokio::test]
    async fn dropping_the_last_handle_stops_the_materializer() {
        let redex = Redex::new();
        let adapter = CortexAdapter::<u64>::open(
            &redex,
            &cn("cortex/last-handle"),
            RedexFileConfig::default(),
            CortexAdapterConfig::default(),
            CountFold,
            0u64,
        )
        .unwrap();
        let stream = adapter.changes();
        tokio::pin!(stream);

        let second = adapter.clone();
        drop(adapter);
        assert!(second.is_running(), "another handle still owns it");
        let seq = second
            .ingest(EventEnvelope::new(
                EventMeta::new(1, 0, 1, 0, 0),
                Bytes::from_static(b""),
            ))
            .unwrap();
        second.wait_for_seq(seq).await.unwrap();
        assert_eq!(stream.next().await, Some(seq));

        drop(second);
        let ended = tokio::time::timeout(std::time::Duration::from_secs(5), stream.next())
            .await
            .expect("the watch stream ends once the last handle is gone");
        assert_eq!(ended, None);
    }

    /// `changes()` continues to silently drop lag (the documented
    /// best-effort behavior) — pins the contract so a future
    /// refactor doesn't accidentally surface `Lagged` through the
    /// simple stream and break consumers that don't want it.
    #[tokio::test]
    async fn changes_filters_out_lag_silently() {
        let redex = Redex::new();
        let adapter = CortexAdapter::<u64>::open(
            &redex,
            &cn("cortex/lag-silent"),
            RedexFileConfig::default(),
            CortexAdapterConfig::default(),
            CountFold,
            0u64,
        )
        .unwrap();

        let stream = adapter.changes();
        tokio::pin!(stream);

        // Same overflow setup.
        let total = (CHANGES_BROADCAST_CAP + 16) as u64;
        for i in 0..total {
            let meta = EventMeta::new(0, 0, 0, i, 0);
            let env = EventEnvelope::new(meta, Bytes::from_static(b""));
            let seq = adapter.ingest(env).unwrap();
            adapter.wait_for_seq(seq).await.unwrap();
        }

        // Drain everything we can from the stream. Item type is `u64`
        // (not Result), so we can't observe Lagged in any form. Just
        // verify the stream still produces some seqs without errors.
        let mut got_seq = false;
        for _ in 0..(total as usize + 4) {
            match tokio::time::timeout(std::time::Duration::from_millis(50), stream.next()).await {
                Ok(Some(_seq)) => {
                    got_seq = true;
                }
                Ok(None) | Err(_) => break,
            }
        }
        assert!(got_seq, "changes() must still emit seqs after lag");
    }

    #[tokio::test]
    async fn test_log_and_continue_skips_errors() {
        let redex = Redex::new();
        let cfg =
            CortexAdapterConfig::new().with_fold_error_policy(FoldErrorPolicy::LogAndContinue);
        let adapter = CortexAdapter::<u64>::open(
            &redex,
            &cn("cortex/lc"),
            RedexFileConfig::default(),
            cfg,
            FailAtSeq(3),
            0u64,
        )
        .unwrap();

        for i in 0..10u64 {
            let meta = EventMeta::new(0, 0, 0, i, 0);
            let env = EventEnvelope::new(meta, Bytes::from_static(b""));
            let seq = adapter.ingest(env).unwrap();
            adapter.wait_for_seq(seq).await.unwrap();
        }

        assert!(adapter.is_running());
        assert_eq!(adapter.fold_errors(), 1);
        // All seqs except 3 were folded → state == 9.
        assert_eq!(*adapter.state().read(), 9);
    }
}
