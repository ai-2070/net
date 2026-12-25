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
//! A signal wakes one of a stream's waiters, the one that waited longest, and
//! that one wakes the next when it is done. What a grant frees is mostly room
//! for one packet or a few, and waking all had each of them try for it. One
//! that is refused again keeps the signal to itself, and is the last in line
//! for the next.
//!
//! `net-mesh-wire` owns the window but is tokio-free, so this lives in the
//! core, beside the ingress arms that apply grants and acks.

use std::sync::atomic::{fence, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use dashmap::mapref::entry::Entry;
use dashmap::DashMap;
use tokio::sync::Notify;

/// `(session_id, stream_id)`: a window belongs to one session incarnation.
type Key = (u64, u64);

/// One stream that senders wait on, and how many of them there are.
#[derive(Default)]
struct Watched {
    moved: Arc<Notify>,
    waiters: usize,
}

/// The streams some sender is currently waiting on.
#[derive(Default)]
pub(super) struct TxProgress {
    /// Live waiters across all streams. Lets [`Self::advanced`] — called
    /// on the ingress task for every grant — return after one load when
    /// nobody waits, which is the common case.
    waiting: AtomicUsize,
    streams: DashMap<Key, Watched>,
}

impl TxProgress {
    /// Start watching one stream. A signal sent after this returns is
    /// never missed, even one sent before [`TxProgressWaiter::wait`]: so
    /// watch first, then retry the send, then wait.
    pub(super) fn watch(self: &Arc<Self>, session_id: u64, stream_id: u64) -> TxProgressWaiter {
        let key = (session_id, stream_id);
        self.waiting.fetch_add(1, Ordering::SeqCst);
        let moved = {
            let mut watched = self.streams.entry(key).or_default();
            watched.waiters += 1;
            Arc::clone(&watched.moved)
        };
        // Pairs with the fence in `advanced`: either that call sees this
        // waiter, or the retry that follows this call sees the window that
        // call had already moved.
        fence(Ordering::SeqCst);
        TxProgressWaiter {
            progress: Arc::clone(self),
            key,
            moved,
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
        if let Some(watched) = self.streams.get(&(session_id, stream_id)) {
            // Kept for the next to wait if none is waiting right now.
            watched.moved.notify_one();
        }
    }

    #[cfg(test)]
    pub(super) fn watched_streams(&self) -> usize {
        self.streams.len()
    }
}

/// One sender's registration; dropping it (a cancelled send included) ends
/// the watch, and wakes the next.
pub(super) struct TxProgressWaiter {
    progress: Arc<TxProgress>,
    key: Key,
    moved: Arc<Notify>,
}

impl TxProgressWaiter {
    /// Wait until the stream's window has moved and it is this one's turn,
    /// or `limit` passes. `true` for the former.
    pub(super) async fn wait(&mut self, limit: Duration) -> bool {
        self.wait_until(tokio::time::Instant::now() + limit).await
    }

    /// [`Self::wait`] with an absolute limit, so a caller can spend one
    /// backoff step across several wakeups.
    pub(super) async fn wait_until(&mut self, limit: tokio::time::Instant) -> bool {
        // One that is dropped after the signal reached it hands it on.
        tokio::time::timeout_at(limit, self.moved.notified())
            .await
            .is_ok()
    }
}

impl Drop for TxProgressWaiter {
    fn drop(&mut self) {
        // Counted under the entry's lock, which `watch` also takes: a new
        // waiter either joined before this (and the entry stays) or inserts a
        // fresh one after it.
        if let Entry::Occupied(mut entry) = self.progress.streams.entry(self.key) {
            entry.get_mut().waiters -= 1;
            if entry.get().waiters == 0 {
                entry.remove();
            } else {
                // Its send went through, or it gave up: either way what is
                // left of the window is the next one's to try.
                entry.get().moved.notify_one();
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
    async fn waiters_on_a_stream_wake_in_turn() {
        let progress = Arc::new(TxProgress::default());
        let mut a = progress.watch(1, 2);
        let mut b = progress.watch(1, 2);
        progress.advanced(1, 2);
        assert!(a.wait(LONG).await);
        let short = Duration::from_millis(5);
        assert!(!b.wait(short).await, "a has not tried yet");
        drop(a);
        assert!(b.wait(LONG).await);
    }

    /// Each window update has the refused senders try once between them, not
    /// once each, and one that opens the window for all is passed along.
    #[tokio::test(start_paused = true)]
    async fn a_window_update_does_not_wake_every_waiter() {
        const SENDERS: usize = 64;
        let progress = Arc::new(TxProgress::default());
        let room = Arc::new(AtomicUsize::new(0));
        let tries = Arc::new(AtomicUsize::new(0));
        let senders: Vec<_> = (0..SENDERS)
            .map(|_| {
                let mut waiter = progress.watch(1, 2);
                let (room, tries) = (Arc::clone(&room), Arc::clone(&tries));
                tokio::spawn(async move {
                    loop {
                        assert!(waiter.wait(LONG).await, "forgotten");
                        tries.fetch_add(1, Ordering::SeqCst);
                        let took = room
                            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1));
                        if took.is_ok() {
                            return;
                        }
                    }
                })
            })
            .collect();
        for _ in 0..SENDERS / 2 {
            tokio::time::sleep(Duration::from_millis(1)).await;
            room.fetch_add(1, Ordering::SeqCst);
            progress.advanced(1, 2);
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
        let tried = tries.load(Ordering::SeqCst);
        assert!(
            tried <= SENDERS,
            "{tried} tries for {} packets",
            SENDERS / 2
        );
        room.fetch_add(SENDERS / 2, Ordering::SeqCst);
        progress.advanced(1, 2);
        for sender in senders {
            sender.await.unwrap();
        }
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
