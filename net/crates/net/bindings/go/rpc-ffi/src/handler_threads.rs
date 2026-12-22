//! The threads Go handler callbacks run on ([`crate::spawn_handler_thread`]):
//! plain OS threads with no tokio runtime context, reused from call to call.
//!
//! A job never waits behind a running one. A handler may call back into this
//! node and block on another handler, so a pool that queued jobs for busy
//! threads could deadlock with every thread waiting for a queued job. A job
//! gets an idle thread, else a new one, else (at the limit) it is refused.

use std::any::Any;
use std::collections::VecDeque;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::time::Duration;

use parking_lot::{Condvar, Mutex};

/// Handlers running at once, at most. Each blocks its own thread, streaming
/// ones for as long as their stream lives, so the limit is far above what a
/// service should reach: it is there to refuse a flood of calls before the
/// OS runs out of threads for the whole process.
const MAX_HANDLER_THREADS: usize = 4_096;

/// How long a thread waits for another handler before it ends.
const IDLE_FOR: Duration = Duration::from_secs(10);

type Job = Box<dyn FnOnce() + Send>;

pub(crate) static HANDLER_THREADS: HandlerThreads =
    HandlerThreads::new(MAX_HANDLER_THREADS, IDLE_FOR);

pub(crate) struct HandlerThreads {
    max: usize,
    idle_for: Duration,
    state: Mutex<State>,
    ready: Condvar,
}

struct State {
    /// Jobs handed to idle threads that have not woken yet: never more than
    /// `idle`, so each has a thread coming for it.
    handed: VecDeque<Job>,
    idle: usize,
    /// Every thread, idle or not.
    live: usize,
}

impl HandlerThreads {
    const fn new(max: usize, idle_for: Duration) -> Self {
        Self {
            max,
            idle_for,
            state: Mutex::new(State {
                handed: VecDeque::new(),
                idle: 0,
                live: 0,
            }),
            ready: Condvar::new(),
        }
    }

    /// Run `job` on a thread of its own. `false` if it will not run (at the
    /// limit, or the OS refused a thread): it was dropped.
    pub(crate) fn run(&'static self, job: Job) -> bool {
        {
            let mut state = self.state.lock();
            if state.idle > state.handed.len() {
                state.handed.push_back(job);
                self.ready.notify_one();
                return true;
            }
            if state.live >= self.max {
                return false;
            }
            state.live += 1;
        }
        let spawned = std::thread::Builder::new()
            .name("net-go-handler".into())
            .spawn(move || self.work(job));
        if spawned.is_err() {
            self.state.lock().live -= 1;
        }
        spawned.is_ok()
    }

    fn work(&self, mut job: Job) {
        loop {
            // A panic ends this job alone. Its result channel drops, which
            // reports the failure to the call.
            let ended: Result<(), Box<dyn Any + Send>> = catch_unwind(AssertUnwindSafe(job));
            drop(ended);
            match self.next_job() {
                Some(next) => job = next,
                None => return,
            }
        }
    }

    /// The next job for this thread, or `None` once it has been idle too long
    /// (the thread is then no longer counted).
    fn next_job(&self) -> Option<Job> {
        let mut state = self.state.lock();
        state.idle += 1;
        loop {
            if let Some(job) = state.handed.pop_front() {
                state.idle -= 1;
                return Some(job);
            }
            let timed_out = self.ready.wait_for(&mut state, self.idle_for).timed_out();
            if timed_out && state.handed.is_empty() {
                state.idle -= 1;
                state.live -= 1;
                return None;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;
    use std::thread::ThreadId;
    use std::time::Instant;

    const WAIT: Duration = Duration::from_secs(10);

    fn pool(max: usize, idle_for: Duration) -> &'static HandlerThreads {
        Box::leak(Box::new(HandlerThreads::new(max, idle_for)))
    }

    /// Wait until `pool` has this many `(live, free)` threads.
    fn settle(pool: &HandlerThreads, want: (usize, usize)) {
        let started = Instant::now();
        loop {
            let state = pool.state.lock();
            let now = (state.live, state.idle - state.handed.len());
            drop(state);
            if now == want {
                return;
            }
            assert!(started.elapsed() < WAIT, "{now:?}, wanted {want:?}");
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    fn thread_of(pool: &'static HandlerThreads) -> ThreadId {
        let (tx, rx) = mpsc::channel();
        assert!(pool.run(Box::new(move || {
            tx.send(std::thread::current().id()).unwrap();
        })));
        rx.recv_timeout(WAIT).unwrap()
    }

    #[test]
    fn calls_one_after_another_share_a_thread_until_it_idles_out() {
        let pool = pool(8, Duration::from_millis(300));
        let first = thread_of(pool);
        for _ in 0..20 {
            settle(pool, (1, 1));
            assert_eq!(thread_of(pool), first);
        }
        settle(pool, (0, 0));
        assert_ne!(thread_of(pool), first, "a new thread after that");
    }

    /// Handlers that wait for a later one: each still gets a thread, and one
    /// past the limit is refused at once instead of waiting forever.
    #[test]
    fn a_job_never_waits_behind_running_ones() {
        let pool = pool(4, WAIT);
        let mut release = Vec::new();
        for _ in 0..3 {
            let (tx, rx) = mpsc::channel::<()>();
            release.push(tx);
            assert!(pool.run(Box::new(move || {
                let _ = rx.recv();
            })));
        }
        thread_of(pool);
        settle(pool, (4, 1));
        let (tx, rx) = mpsc::channel::<()>();
        release.push(tx);
        assert!(pool.run(Box::new(move || {
            let _ = rx.recv();
        })));
        assert!(!pool.run(Box::new(|| {})), "past the limit");
        drop(release);
        settle(pool, (4, 4));
        thread_of(pool);
    }

    #[test]
    fn a_panicking_handler_does_not_take_its_thread_along() {
        let pool = pool(1, WAIT);
        let first = thread_of(pool);
        settle(pool, (1, 1));
        assert!(pool.run(Box::new(|| panic!("handler panic (expected by this test)"))));
        settle(pool, (1, 1));
        assert_eq!(thread_of(pool), first);
    }

    /// Many short jobs from several callers: every one runs.
    #[test]
    fn no_job_is_lost_under_contention() {
        let pool = pool(64, Duration::from_millis(1));
        let (tx, rx) = mpsc::channel();
        let callers: Vec<_> = (0..4)
            .map(|_| {
                let tx = tx.clone();
                std::thread::spawn(move || {
                    let mut accepted = 0;
                    for _ in 0..2_000 {
                        let tx = tx.clone();
                        accepted += usize::from(pool.run(Box::new(move || {
                            tx.send(()).unwrap();
                        })));
                    }
                    accepted
                })
            })
            .collect();
        let accepted: usize = callers.into_iter().map(|c| c.join().unwrap()).sum();
        drop(tx);
        assert!(accepted > 0);
        for ran in 0..accepted {
            rx.recv_timeout(WAIT)
                .unwrap_or_else(|_| panic!("{ran} of {accepted} ran"));
        }
        settle(pool, (0, 0));
    }
}
