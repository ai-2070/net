// SPDX-License-Identifier: MIT OR Apache-2.0
//! Wake a sender waiting out a full stream window when the window moves.
//!
//! A send refused as backpressure used to be retried on a timer alone
//! (5 ms, doubling), although the grant that reopens the window usually
//! lands within microseconds. The timer set the throughput: 8 KB events on
//! a default 64 KiB window moved at about 10 MB/s over loopback
//! (`docs/internal/misc/PERF_AUDIT_2026_12_17_STREAMS_AND_NRPC.md` §1).
//!
//! The signal is a *hint to retry*, never a promise that the retry will be
//! admitted, and never the only way out of a wait: a full scheduler queue
//! is backpressure too and no grant follows it. Every waiter therefore
//! keeps its timed backoff, and the signal only ends a wait early.
//!
//! `net-mesh-wire` owns the window but is tokio-free, so this lives in the
//! core, beside the ingress arms that apply grants and acks.

use std::sync::atomic::{fence, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use dashmap::mapref::entry::Entry;
use dashmap::DashMap;
use tokio::sync::watch;

/// `(session_id, stream_id)`: a window belongs to one session incarnation.
type Key = (u64, u64);

/// The streams some sender is currently waiting on.
#[derive(Default)]
pub(super) struct TxProgress {
    /// Live waiters across all streams. Lets [`Self::advanced`] — called
    /// on the ingress task for every grant — return after one load when
    /// nobody waits, which is the common case.
    waiting: AtomicUsize,
    streams: DashMap<Key, watch::Sender<()>>,
}

impl TxProgress {
    /// Start watching one stream. A signal sent after this returns is
    /// never missed, even one sent before [`TxProgressWaiter::wait`]: so
    /// watch first, then retry the send, then wait.
    pub(super) fn watch(self: &Arc<Self>, session_id: u64, stream_id: u64) -> TxProgressWaiter {
        let key = (session_id, stream_id);
        self.waiting.fetch_add(1, Ordering::SeqCst);
        let rx = self
            .streams
            .entry(key)
            .or_insert_with(|| watch::Sender::new(()))
            .subscribe();
        // Pairs with the fence in `advanced`: either that call sees this
        // waiter, or the retry that follows this call sees the window that
        // call had already moved.
        fence(Ordering::SeqCst);
        TxProgressWaiter {
            progress: Arc::clone(self),
            key,
            rx: Some(rx),
        }
    }

    /// A grant or acknowledgement was applied to this stream. Call it
    /// AFTER applying it.
    #[inline]
    pub(super) fn advanced(&self, session_id: u64, stream_id: u64) {
        fence(Ordering::SeqCst);
        if self.waiting.load(Ordering::SeqCst) == 0 {
            return;
        }
        if let Some(tx) = self.streams.get(&(session_id, stream_id)) {
            tx.send_replace(());
        }
    }

    #[cfg(test)]
    pub(super) fn watched_streams(&self) -> usize {
        self.streams.len()
    }
}

/// One sender's registration; dropping it (a cancelled send included) ends
/// the watch.
pub(super) struct TxProgressWaiter {
    progress: Arc<TxProgress>,
    key: Key,
    /// `None` only inside `Drop`.
    rx: Option<watch::Receiver<()>>,
}

impl TxProgressWaiter {
    /// Wait until the stream's window moves or `limit` passes. `true` when
    /// it moved.
    pub(super) async fn wait(&mut self, limit: Duration) -> bool {
        self.wait_until(tokio::time::Instant::now() + limit).await
    }

    /// [`Self::wait`] with an absolute limit, so a caller can spend one
    /// backoff step across several wakeups.
    pub(super) async fn wait_until(&mut self, limit: tokio::time::Instant) -> bool {
        let Some(rx) = self.rx.as_mut() else {
            return false;
        };
        // The sender stays in the map while any receiver exists, so
        // `changed` cannot report it closed.
        tokio::time::timeout_at(limit, rx.changed()).await.is_ok()
    }
}

impl Drop for TxProgressWaiter {
    fn drop(&mut self) {
        // The receiver goes first, so the last waiter out sees a count of
        // zero. Checked under the entry's lock, which `watch` also takes: a
        // new waiter either subscribed before this (and the entry stays) or
        // inserts a fresh one after it.
        drop(self.rx.take());
        if let Entry::Occupied(entry) = self.progress.streams.entry(self.key) {
            if entry.get().receiver_count() == 0 {
                entry.remove();
            }
        }
        self.progress.waiting.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Paces the retries of one refused send: a doubling backoff that a window
/// movement cuts short. Costs nothing until the first refusal.
pub(super) struct RetryPacer {
    backoff: Duration,
    cap: Duration,
    waiter: Option<TxProgressWaiter>,
    refused: bool,
}

impl RetryPacer {
    pub(super) fn new(initial: Duration, cap: Duration) -> Self {
        Self {
            backoff: initial,
            cap,
            waiter: None,
            refused: false,
        }
    }

    /// Wait before the next retry, never longer than `limit`.
    ///
    /// The first call starts the watch with `watch` and returns at once:
    /// the refusal it answers predates the watch, so the window may already
    /// have moved unseen and the send has to be tried again before waiting
    /// is safe. `watch` gives `None` when there is no live session to
    /// watch; the timer alone then paces the retries.
    ///
    /// Only a wait that ran out doubles the backoff.
    pub(super) async fn pause(
        &mut self,
        watch: impl FnOnce() -> Option<TxProgressWaiter>,
        limit: Duration,
    ) {
        if !self.refused {
            self.refused = true;
            self.waiter = watch();
            if self.waiter.is_some() {
                return;
            }
        }
        let nap = self.backoff.min(limit);
        let moved = match self.waiter.as_mut() {
            Some(waiter) => waiter.wait(nap).await,
            None => {
                tokio::time::sleep(nap).await;
                false
            }
        };
        if !moved {
            self.backoff = (self.backoff * 2).min(self.cap);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const LONG: Duration = Duration::from_secs(60);

    /// The order every caller relies on: watch, retry, wait. A grant
    /// landing between the refused retry and the wait must still end the
    /// wait, or the sender sleeps out a window that is already open.
    #[tokio::test(start_paused = true)]
    async fn a_signal_before_the_wait_is_not_lost() {
        let progress = Arc::new(TxProgress::default());
        let mut waiter = progress.watch(1, 2);
        progress.advanced(1, 2);
        let start = tokio::time::Instant::now();
        assert!(waiter.wait(LONG).await);
        assert_eq!(start.elapsed(), Duration::ZERO);
    }

    /// One signal ends one wait: a consumed signal must not turn the next
    /// wait into a spin.
    #[tokio::test(start_paused = true)]
    async fn a_signal_is_consumed_by_the_wait_it_ends() {
        let progress = Arc::new(TxProgress::default());
        let mut waiter = progress.watch(1, 2);
        progress.advanced(1, 2);
        assert!(waiter.wait(LONG).await);
        assert!(!waiter.wait(Duration::from_millis(5)).await);
    }

    #[tokio::test(start_paused = true)]
    async fn only_the_named_stream_of_the_named_session_wakes() {
        let progress = Arc::new(TxProgress::default());
        let mut waiter = progress.watch(1, 2);
        progress.advanced(1, 3);
        progress.advanced(9, 2);
        assert!(!waiter.wait(Duration::from_millis(5)).await);
    }

    #[tokio::test(start_paused = true)]
    async fn every_waiter_on_a_stream_wakes() {
        let progress = Arc::new(TxProgress::default());
        let mut a = progress.watch(1, 2);
        let mut b = progress.watch(1, 2);
        progress.advanced(1, 2);
        assert!(a.wait(LONG).await);
        assert!(b.wait(LONG).await);
    }

    /// Nothing is left behind, and one waiter leaving does not end the
    /// others' watch.
    #[tokio::test(start_paused = true)]
    async fn a_dropped_waiter_releases_only_itself() {
        let progress = Arc::new(TxProgress::default());
        let a = progress.watch(1, 2);
        let mut b = progress.watch(1, 2);
        drop(a);
        assert_eq!(progress.watched_streams(), 1);
        progress.advanced(1, 2);
        assert!(b.wait(LONG).await);
        drop(b);
        assert_eq!(progress.watched_streams(), 0);
        assert_eq!(progress.waiting.load(Ordering::SeqCst), 0);
    }

    /// The pacer's first pause must not wait (the refusal it follows
    /// predates the watch), later ones back off, and a movement ends one
    /// early without lengthening the next.
    #[tokio::test(start_paused = true)]
    async fn the_pacer_retries_at_once_then_backs_off_until_progress() {
        let progress = Arc::new(TxProgress::default());
        let ms = Duration::from_millis;
        let mut pacer = RetryPacer::new(ms(5), ms(200));
        let t = tokio::time::Instant::now();
        pacer.pause(|| Some(progress.watch(1, 2)), LONG).await;
        assert_eq!(t.elapsed(), ms(0));
        pacer.pause(|| unreachable!("watched once"), LONG).await;
        assert_eq!(t.elapsed(), ms(5));
        progress.advanced(1, 2);
        pacer.pause(|| unreachable!("watched once"), LONG).await;
        assert_eq!(t.elapsed(), ms(5), "progress ends the wait");
        pacer.pause(|| unreachable!("watched once"), LONG).await;
        assert_eq!(t.elapsed(), ms(15), "and does not double the backoff");
    }

    /// With no session to watch, the timer still paces every retry,
    /// including the first.
    #[tokio::test(start_paused = true)]
    async fn an_unwatched_pacer_is_the_plain_backoff() {
        let ms = Duration::from_millis;
        let mut pacer = RetryPacer::new(ms(1), ms(2));
        let t = tokio::time::Instant::now();
        for _ in 0..4 {
            pacer.pause(|| None, LONG).await;
        }
        assert_eq!(t.elapsed(), ms(1 + 2 + 2 + 2));
        pacer.pause(|| None, ms(1)).await;
        assert_eq!(t.elapsed(), ms(8), "never past the limit");
    }
}
