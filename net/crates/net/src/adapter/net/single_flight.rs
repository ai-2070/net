// SPDX-License-Identifier: MIT OR Apache-2.0
//! Let one caller do a piece of work while the others asking for the same
//! thing wait for its outcome — but not for ever: work that stalls is tried
//! again by a waiter, so one lost packet does not hold up everyone.

use std::hash::Hash;
use std::sync::Arc;
use std::time::Duration;

use dashmap::mapref::entry::Entry;
use dashmap::DashMap;
use tokio::sync::watch;
use tokio::time::Instant;

struct State<T> {
    /// Callers doing the work right now.
    leaders: usize,
    /// When the waiters stop relying on those and one more joins them.
    relief_at: Instant,
    /// How long the next leader gets. Doubles with each one, so work that is
    /// merely slow is not buried in copies of itself.
    patience: Duration,
    /// The first outcome, which ends the flight.
    outcome: Option<T>,
}

type Flight<T> = Arc<watch::Sender<State<T>>>;

/// Concurrent work keyed by what it is for. An entry exists only while
/// somebody leads or waits on it.
pub(super) struct SingleFlight<K: Eq + Hash + Clone, T> {
    patience: Duration,
    flights: DashMap<K, Flight<T>>,
}

/// What [`SingleFlight::join`] asks of the caller.
pub(super) enum Turn<'a, K: Eq + Hash + Clone, T> {
    /// Do the work, then [`Leader::finish`]. Dropping the leader instead (a
    /// cancelled call) hands the work to one of the waiters.
    Lead(Leader<'a, K, T>),
    /// The work that was under way when this caller arrived ended like this.
    Joined(T),
}

impl<K: Eq + Hash + Clone, T: Clone> SingleFlight<K, T> {
    /// `patience` is how long waiters rely on the first leader alone.
    pub(super) fn new(patience: Duration) -> Self {
        Self {
            patience,
            flights: DashMap::new(),
        }
    }

    /// Lead the work for `key`, or wait for whoever already does.
    pub(super) async fn join(&self, key: K) -> Turn<'_, K, T> {
        let flight = Arc::clone(&self.flights.entry(key.clone()).or_insert_with(|| {
            Arc::new(watch::Sender::new(State {
                leaders: 0,
                relief_at: Instant::now(),
                patience: self.patience,
                outcome: None,
            }))
        }));
        let mut changes = flight.subscribe();
        let seat = Seat {
            owner: self,
            key,
            flight: Some(flight),
        };
        loop {
            // Decided under the channel's lock, so of several waiters whose
            // patience runs out together one leads and the rest see its turn.
            let (mut lead, mut joined, mut relief_at) = (false, None, Instant::now());
            seat.state().send_if_modified(|state| {
                if let Some(outcome) = &state.outcome {
                    joined = Some(outcome.clone());
                } else if state.leaders == 0 || Instant::now() >= state.relief_at {
                    lead = true;
                    state.leaders += 1;
                    state.relief_at = Instant::now() + state.patience;
                    state.patience *= 2;
                }
                relief_at = state.relief_at;
                // Waiters must learn the new time to wait until.
                lead
            });
            if let Some(outcome) = joined {
                return Turn::Joined(outcome);
            }
            if lead {
                return Turn::Lead(Leader { seat });
            }
            let _ = tokio::time::timeout_at(relief_at, changes.changed()).await;
        }
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.flights.len()
    }
}

/// One caller's hold on a flight; the last one out removes the entry.
struct Seat<'a, K: Eq + Hash + Clone, T> {
    owner: &'a SingleFlight<K, T>,
    key: K,
    /// `None` only inside `Drop`.
    flight: Option<Flight<T>>,
}

impl<K: Eq + Hash + Clone, T> Seat<'_, K, T> {
    #[expect(
        clippy::expect_used,
        reason = "`flight` is taken only by `Drop`, after which no method can run"
    )]
    fn state(&self) -> &Flight<T> {
        self.flight.as_ref().expect("held until the seat drops")
    }
}

impl<K: Eq + Hash + Clone, T> Drop for Seat<'_, K, T> {
    fn drop(&mut self) {
        // Decided under the entry's lock, which `join` takes to hand out a
        // reference: a count of one means only the map holds the flight.
        // The entry may be a later flight, which its own callers hold.
        if let Entry::Occupied(entry) = self.owner.flights.entry(self.key.clone()) {
            drop(self.flight.take());
            if Arc::strong_count(entry.get()) == 1 {
                entry.remove();
            }
        }
    }
}

/// A caller doing the work.
pub(super) struct Leader<'a, K: Eq + Hash + Clone, T> {
    seat: Seat<'a, K, T>,
}

impl<K: Eq + Hash + Clone, T> Leader<'_, K, T> {
    /// End the flight: every waiter gets `outcome`, unless another leader
    /// already ended it. Callers arriving after this start a new flight: an
    /// outcome answers only the calls that waited for it.
    pub(super) fn finish(self, outcome: T) {
        let flight = self.seat.state();
        self.seat
            .owner
            .flights
            .remove_if(&self.seat.key, |_, held| Arc::ptr_eq(held, flight));
        flight.send_modify(|state| {
            state.outcome.get_or_insert(outcome);
        });
    }
}

impl<K: Eq + Hash + Clone, T> Drop for Leader<'_, K, T> {
    fn drop(&mut self) {
        // Wakes the waiters: with no leader left, one of them takes over.
        self.seat.state().send_modify(|state| state.leaders -= 1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::Semaphore;

    const PATIENCE: Duration = Duration::from_millis(100);

    struct Rig {
        flights: SingleFlight<u8, usize>,
        led: AtomicUsize,
        /// One permit lets one leader finish.
        release: Semaphore,
    }

    impl Rig {
        fn new(permits: usize) -> Arc<Self> {
            Arc::new(Self {
                flights: SingleFlight::new(PATIENCE),
                led: AtomicUsize::new(0),
                release: Semaphore::new(permits),
            })
        }

        /// Join; a leader waits to be released, then answers with how many
        /// led before it.
        fn caller(self: &Arc<Self>) -> tokio::task::JoinHandle<usize> {
            let rig = Arc::clone(self);
            tokio::spawn(async move {
                match rig.flights.join(1).await {
                    Turn::Joined(outcome) => outcome,
                    Turn::Lead(leader) => {
                        let n = rig.led.fetch_add(1, Ordering::SeqCst);
                        rig.release.acquire().await.unwrap().forget();
                        leader.finish(n);
                        n
                    }
                }
            })
        }

        fn led(&self) -> usize {
            self.led.load(Ordering::SeqCst)
        }
    }

    async fn settle() {
        for _ in 0..50 {
            tokio::task::yield_now().await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn one_caller_works_and_the_waiters_share_its_outcome() {
        let rig = Rig::new(0);
        let calls: Vec<_> = (0..8).map(|_| rig.caller()).collect();
        settle().await;
        rig.release.add_permits(1);
        for call in calls {
            assert_eq!(call.await.unwrap(), 0);
        }
        assert_eq!(rig.led(), 1);
        assert_eq!(rig.flights.len(), 0, "nothing left behind");
    }

    /// A cancelled leader must not strand or fail the waiters, nor make them
    /// wait out its patience.
    #[tokio::test(start_paused = true)]
    async fn a_dropped_leader_hands_over_at_once() {
        let rig = Rig::new(0);
        let first = rig.caller();
        settle().await;
        let waiting: Vec<_> = (0..4).map(|_| rig.caller()).collect();
        settle().await;
        let t = Instant::now();
        first.abort();
        rig.release.add_permits(1);
        for call in waiting {
            assert_eq!(call.await.unwrap(), 1, "the second leader's outcome");
        }
        assert_eq!(t.elapsed(), Duration::ZERO);
        assert_eq!(rig.flights.len(), 0);
    }

    /// Work that stalls is tried again by one waiter at a time, each given
    /// twice as long as the last: eight waiters must not become eight
    /// copies of the work.
    #[tokio::test(start_paused = true)]
    async fn a_stalled_leader_is_relieved_by_one_waiter_at_a_time() {
        let rig = Rig::new(0);
        let calls: Vec<_> = (0..8).map(|_| rig.caller()).collect();
        let ms = Duration::from_millis;
        for (at, leaders) in [(99, 1), (2, 2), (198, 2), (2, 3), (398, 3), (2, 4)] {
            tokio::time::sleep(ms(at)).await;
            settle().await;
            assert_eq!(rig.led(), leaders);
        }
        // Any one of them answers for all the waiters.
        rig.release.add_permits(4);
        for call in calls {
            assert!(call.await.unwrap() < 4);
        }
        assert_eq!(rig.led(), 4);
        assert_eq!(rig.flights.len(), 0);
    }

    /// A leader that comes back late cannot disturb the flight that
    /// replaced its own.
    #[tokio::test(start_paused = true)]
    async fn a_late_leader_does_not_end_a_later_flight() {
        let flights = SingleFlight::<u8, usize>::new(PATIENCE);
        let Turn::Lead(late) = flights.join(1).await else {
            panic!("the first caller leads")
        };
        let Turn::Lead(relief) = flights.join(1).await else {
            panic!("relieved once patience runs out")
        };
        relief.finish(7);
        let Turn::Lead(next) = flights.join(1).await else {
            panic!("an outcome is not replayed to later callers")
        };
        late.finish(8);
        assert_eq!(flights.len(), 1, "the later flight stands");
        next.finish(9);
        assert_eq!(flights.len(), 0);
    }

    #[tokio::test]
    async fn an_abandoned_flight_leaves_no_entry() {
        let flights = SingleFlight::<u8, usize>::new(PATIENCE);
        let leader = flights.join(1).await;
        assert_eq!(flights.len(), 1);
        drop(leader);
        assert_eq!(flights.len(), 0);
    }
}
