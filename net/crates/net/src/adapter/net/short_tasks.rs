//! The tasks a node starts and does not wait for: replaying announcements to
//! a new peer, repeating a pingwave, asking whether a session is still used.
//!
//! They hold the node's socket, some of them for seconds. The node owns them
//! so that its shutdown can end them: a successor on the same port could not
//! start before the last one had finished.

use std::future::Future;

use parking_lot::Mutex;
use tokio::task::JoinSet;

pub(super) struct ShortTasks {
    /// `None` once the node shut down.
    running: Mutex<Option<JoinSet<()>>>,
}

impl Default for ShortTasks {
    fn default() -> Self {
        Self {
            running: Mutex::new(Some(JoinSet::new())),
        }
    }
}

impl ShortTasks {
    /// Run `task` until it ends or the node shuts down. After that it is
    /// dropped without having run.
    pub(super) fn spawn(&self, task: impl Future<Output = ()> + Send + 'static) {
        if let Some(running) = self.running.lock().as_mut() {
            while running.try_join_next().is_some() {}
            running.spawn(task);
        }
    }

    /// Take no more tasks, and end those that run. They have let go of all
    /// they held when this returns.
    pub(super) async fn end(&self) {
        let running = self.running.lock().take();
        if let Some(mut running) = running {
            running.shutdown().await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::time::Duration;

    #[tokio::test]
    async fn the_end_waits_until_a_sleeping_task_let_go() {
        let (tasks, held) = (ShortTasks::default(), Arc::new(()));
        let holds = held.clone();
        tasks.spawn(async move {
            tokio::time::sleep(Duration::from_secs(3600)).await;
            drop(holds);
        });
        tokio::task::yield_now().await;
        assert_eq!(Arc::strong_count(&held), 2);
        tasks.end().await;
        assert_eq!(Arc::strong_count(&held), 1);
    }

    #[tokio::test]
    async fn no_task_starts_after_the_end() {
        let (tasks, held) = (ShortTasks::default(), Arc::new(()));
        tasks.end().await;
        let holds = held.clone();
        tasks.spawn(async move { drop(holds) });
        assert_eq!(Arc::strong_count(&held), 1);
    }

    #[tokio::test]
    async fn tasks_that_ended_are_not_kept() {
        let tasks = ShortTasks::default();
        for _ in 0..100 {
            tasks.spawn(async {});
            tokio::task::yield_now().await;
        }
        let kept = tasks.running.lock().as_ref().map(JoinSet::len);
        assert!(kept.is_some_and(|kept| kept <= 2), "{kept:?}");
    }
}
