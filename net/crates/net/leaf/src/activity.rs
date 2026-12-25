//! Waiting for something to happen, without a timer.
//!
//! Whoever waits for a call's next item checks a queue that a packet fills.
//! Checking it on a timer costs up to one period per item, and a hidden
//! tab's timers fire once a second. Messages are not held back there.

use std::cell::{Cell, RefCell};
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

/// Something that others wait to see change.
#[derive(Default)]
pub(crate) struct Activity {
    changes: Cell<u64>,
    waiting: RefCell<Vec<Waker>>,
}

impl Activity {
    /// Wake everybody who waits, to look for themselves.
    pub(crate) fn notify(&self) {
        self.changes.set(self.changes.get().wrapping_add(1));
        let waiting = core::mem::take(&mut *self.waiting.borrow_mut());
        for waker in waiting {
            waker.wake();
        }
    }

    /// Resolves at the first [`Self::notify`] after this call. Look first,
    /// then call this with no `await` in between, and nothing is missed.
    pub(crate) fn changed(self: &Rc<Self>) -> Changed {
        Changed {
            seen: self.changes.get(),
            activity: Rc::clone(self),
        }
    }
}

/// See [`Activity::changed`].
pub(crate) struct Changed {
    activity: Rc<Activity>,
    seen: u64,
}

impl Future for Changed {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.activity.changes.get() != self.seen {
            return Poll::Ready(());
        }
        self.activity.waiting.borrow_mut().push(cx.waker().clone());
        Poll::Pending
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::task::Wake;

    #[derive(Default)]
    struct Wakes(AtomicUsize);

    impl Wake for Wakes {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    #[test]
    fn a_change_wakes_whoever_waits_and_is_not_missed_before_the_first_poll() {
        let wakes = Arc::new(Wakes::default());
        let waker = Waker::from(Arc::clone(&wakes));
        let mut cx = Context::from_waker(&waker);
        let activity = Rc::new(Activity::default());

        let mut waiting = activity.changed();
        assert!(Pin::new(&mut waiting).poll(&mut cx).is_pending());
        let mut unpolled = activity.changed();
        activity.notify();
        assert_eq!(wakes.0.load(Ordering::Relaxed), 1);
        assert!(Pin::new(&mut waiting).poll(&mut cx).is_ready());
        assert!(Pin::new(&mut unpolled).poll(&mut cx).is_ready());
        assert!(Pin::new(&mut activity.changed()).poll(&mut cx).is_pending());
    }
}
