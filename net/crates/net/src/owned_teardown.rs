//! A teardown that runs as its own task and keeps its terminal result.
//!
//! BUG_AUDIT_2026_11_14 D1 (for BUS-01/02). When a caller's future runs a
//! teardown inline, cancelling that future (a dropped `select!` arm, an
//! application timeout) stops the teardown wherever it is. Handles it had
//! taken are detached, and no later caller can finish the work.
//!
//! [`OwnedTeardown`] spawns the work once, as a task that owns everything
//! the work needs, and stores the result where every caller can read it.
//! Callers only wait for that result. A wait can be cancelled without
//! touching the teardown, and every caller, first or late, sees the same
//! outcome.

use std::future::Future;
use std::sync::Arc;

use tokio::sync::watch;
use tokio::task::JoinError;

/// One teardown, started at most once, whose result every caller shares.
pub(crate) struct OwnedTeardown<T> {
    /// `None` until the teardown task publishes its result. The task holds
    /// a clone of this `Arc`, so the result lands even after the owner of
    /// this struct is gone.
    result: Arc<watch::Sender<Option<T>>>,
    started: parking_lot::Mutex<bool>,
}

impl<T: Clone + Send + Sync + 'static> OwnedTeardown<T> {
    /// A teardown that has not started.
    pub(crate) fn new() -> Self {
        Self {
            result: Arc::new(watch::Sender::new(None)),
            started: parking_lot::Mutex::new(false),
        }
    }

    /// Run `prepare` and spawn the future it returns as the teardown task,
    /// unless a teardown has already started. Returns `true` if this call
    /// started it.
    ///
    /// `prepare` runs synchronously under the start lock, so concurrent
    /// callers cannot both take the resources the teardown needs. If the
    /// task fails to finish (it panicked, or was aborted), `on_join_error`
    /// turns that into the result, so a waiter is never left waiting for a
    /// value that cannot arrive.
    ///
    /// Must be called from inside a Tokio runtime.
    pub(crate) fn start_with<P, F>(
        &self,
        prepare: P,
        on_join_error: impl FnOnce(JoinError) -> T + Send + 'static,
    ) -> bool
    where
        P: FnOnce() -> F,
        F: Future<Output = T> + Send + 'static,
    {
        let mut started = self.started.lock();
        if *started {
            return false;
        }
        // Marked started only once `prepare` has returned: if it
        // panics, the panic unwinds out of this call with the teardown
        // still unstarted, so a later call can start it, rather than
        // leaving every waiter waiting on a supervisor that was never
        // spawned.
        let work = prepare();
        *started = true;
        let work = tokio::spawn(work);
        let result = Arc::clone(&self.result);
        // The supervisor owns the work's handle, so the teardown is never
        // detached from whoever publishes its result.
        tokio::spawn(async move {
            let outcome = match work.await {
                Ok(outcome) => outcome,
                Err(error) => on_join_error(error),
            };
            result.send_replace(Some(outcome));
        });
        true
    }

    /// True once a teardown has been started.
    pub(crate) fn is_started(&self) -> bool {
        *self.started.lock()
    }

    /// The terminal result, if the teardown has finished.
    #[cfg(test)]
    pub(crate) fn result(&self) -> Option<T> {
        self.result.borrow().clone()
    }

    /// True once the teardown has finished, whatever its outcome.
    pub(crate) fn is_finished(&self) -> bool {
        self.result.borrow().is_some()
    }

    /// Wait for the terminal result. Cancel-safe: dropping this future
    /// leaves the teardown running, and a later wait still sees its result.
    ///
    /// Waits forever if no teardown is ever started.
    pub(crate) async fn wait(&self) -> T {
        let mut rx = self.result.subscribe();
        loop {
            if let Some(outcome) = rx.borrow_and_update().clone() {
                return outcome;
            }
            if rx.changed().await.is_err() {
                // The sender lives in `self`, so it cannot close while
                // `self` is borrowed here.
                std::future::pending::<()>().await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::time::Duration;

    /// D1's proof: cancel the first waiter mid-teardown, and the teardown
    /// still finishes; a second waiter gets the same terminal result.
    #[tokio::test(start_paused = true)]
    async fn a_cancelled_waiter_neither_stops_the_teardown_nor_changes_its_result() {
        let teardown = Arc::new(OwnedTeardown::<Result<u32, String>>::new());
        let steps = Arc::new(AtomicU32::new(0));
        let s = Arc::clone(&steps);
        assert!(teardown.start_with(
            move || async move {
                for _ in 0..3 {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    s.fetch_add(1, Ordering::SeqCst);
                }
                Err("adapter refused".to_string())
            },
            |e| Err(e.to_string()),
        ));

        // The first waiter gives up after one step, as an application
        // timeout would.
        let first = tokio::time::timeout(Duration::from_millis(1500), teardown.wait()).await;
        assert!(first.is_err(), "the first waiter's own timeout fires");
        assert_eq!(steps.load(Ordering::SeqCst), 1);
        assert!(!teardown.is_finished());

        // A second waiter sees the teardown through, and gets its error.
        assert_eq!(teardown.wait().await, Err("adapter refused".to_string()));
        assert_eq!(steps.load(Ordering::SeqCst), 3);
        assert_eq!(teardown.result(), Some(Err("adapter refused".to_string())));
        assert_eq!(teardown.wait().await, Err("adapter refused".to_string()));
    }

    #[tokio::test(start_paused = true)]
    async fn the_teardown_finishes_with_no_waiter_at_all() {
        let teardown = OwnedTeardown::<u32>::new();
        assert!(teardown.start_with(
            || async {
                tokio::time::sleep(Duration::from_secs(5)).await;
                7
            },
            |_| 0,
        ));
        tokio::time::sleep(Duration::from_secs(6)).await;
        assert_eq!(teardown.result(), Some(7));
    }

    #[tokio::test]
    async fn only_the_first_start_runs() {
        let teardown = OwnedTeardown::<u32>::new();
        let prepared = Arc::new(AtomicU32::new(0));
        let p = Arc::clone(&prepared);
        assert!(teardown.start_with(
            move || {
                p.fetch_add(1, Ordering::SeqCst);
                async { 1 }
            },
            |_| 0,
        ));
        let p = Arc::clone(&prepared);
        assert!(!teardown.start_with(
            move || {
                p.fetch_add(1, Ordering::SeqCst);
                async { 2 }
            },
            |_| 0,
        ));
        assert_eq!(teardown.wait().await, 1);
        assert_eq!(
            prepared.load(Ordering::SeqCst),
            1,
            "the second prepare never ran"
        );
    }

    /// A `prepare` that panics leaves the teardown unstarted, so a
    /// later start can still run it; before, `started` was already set
    /// and every waiter hung.
    #[tokio::test]
    async fn a_panicking_prepare_leaves_the_teardown_startable() {
        let teardown = Arc::new(OwnedTeardown::<u32>::new());
        let t = Arc::clone(&teardown);
        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            t.start_with(
                || -> std::future::Ready<u32> { panic!("prepare bug") },
                |_| 0,
            )
        }));
        assert!(panicked.is_err());
        assert!(!teardown.is_started());
        assert!(teardown.start_with(|| async { 5 }, |_| 0));
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(1), teardown.wait()).await,
            Ok(5)
        );
    }

    #[tokio::test]
    async fn a_panicking_teardown_still_publishes_a_result() {
        let teardown = OwnedTeardown::<Result<(), String>>::new();
        teardown.start_with(
            || async {
                if true {
                    panic!("teardown bug");
                }
                Ok(())
            },
            |e| Err(format!("teardown task failed: {e}")),
        );
        let outcome = teardown.wait().await;
        assert!(outcome.is_err_and(|e| e.contains("teardown task failed")));
    }
}
