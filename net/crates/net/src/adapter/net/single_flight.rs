// SPDX-License-Identifier: MIT OR Apache-2.0
//! Let one caller do a piece of work while the others asking for the same
//! thing wait for its outcome.

use std::hash::Hash;
use std::sync::Arc;

use dashmap::mapref::entry::Entry;
use dashmap::DashMap;
use tokio::sync::{Mutex, OwnedMutexGuard};

/// The outcome, once the leader has one. Held locked while it works.
type Flight<T> = Arc<Mutex<Option<T>>>;

/// Concurrent work keyed by what it is for. An entry exists only while
/// somebody leads or waits on it.
pub(super) struct SingleFlight<K: Eq + Hash + Clone, T> {
    flights: DashMap<K, Flight<T>>,
}

impl<K: Eq + Hash + Clone, T> Default for SingleFlight<K, T> {
    fn default() -> Self {
        Self {
            flights: DashMap::new(),
        }
    }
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
    /// Lead the work for `key`, or wait for whoever already does.
    pub(super) async fn join(&self, key: K) -> Turn<'_, K, T> {
        let flight = self.flights.entry(key.clone()).or_default().clone();
        let seat = Seat {
            owner: self,
            key,
            flight: Some(Arc::clone(&flight)),
        };
        let outcome = flight.lock_owned().await;
        match outcome.as_ref() {
            Some(outcome) => Turn::Joined(outcome.clone()),
            None => Turn::Lead(Leader {
                outcome,
                _seat: seat,
            }),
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
    /// Retire this flight, so a caller arriving from now on starts its own.
    fn retire(&self) {
        self.owner.flights.remove_if(&self.key, |_, flight| {
            self.flight.as_ref().is_some_and(|f| Arc::ptr_eq(f, flight))
        });
    }
}

impl<K: Eq + Hash + Clone, T> Drop for Seat<'_, K, T> {
    fn drop(&mut self) {
        // Decided under the entry's lock, which `join` takes to hand out a
        // reference: a count of one means only the map holds the flight.
        if let Entry::Occupied(entry) = self.owner.flights.entry(self.key.clone()) {
            drop(self.flight.take());
            if Arc::strong_count(entry.get()) == 1 {
                entry.remove();
            }
        }
    }
}

/// The caller doing the work.
pub(super) struct Leader<'a, K: Eq + Hash + Clone, T> {
    // Dropped before the seat, so a leader that goes away has released its
    // own reference to the flight when the seat counts them.
    outcome: OwnedMutexGuard<Option<T>>,
    _seat: Seat<'a, K, T>,
}

impl<K: Eq + Hash + Clone, T> Leader<'_, K, T> {
    /// Give `outcome` to every waiter. Callers arriving after this do not
    /// see it: an outcome answers only the calls that waited for it.
    pub(super) fn finish(mut self, outcome: T) {
        self._seat.retire();
        *self.outcome = Some(outcome);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    type Flights = Arc<SingleFlight<u8, usize>>;

    /// Join `key`; a leader waits for `release`, then answers with how many
    /// led before it.
    fn caller(
        flights: &Flights,
        led: &Arc<AtomicUsize>,
        release: &Arc<tokio::sync::Semaphore>,
    ) -> tokio::task::JoinHandle<usize> {
        let (flights, led, release) = (flights.clone(), led.clone(), release.clone());
        tokio::spawn(async move {
            match flights.join(1).await {
                Turn::Joined(outcome) => outcome,
                Turn::Lead(leader) => {
                    let n = led.fetch_add(1, Ordering::SeqCst);
                    release.acquire().await.unwrap().forget();
                    leader.finish(n);
                    n
                }
            }
        })
    }

    async fn settle() {
        for _ in 0..50 {
            tokio::task::yield_now().await;
        }
    }

    #[tokio::test]
    async fn one_caller_works_and_the_waiters_share_its_outcome() {
        let (flights, led) = (Flights::default(), Arc::default());
        let release = Arc::new(tokio::sync::Semaphore::new(0));
        let calls: Vec<_> = (0..8).map(|_| caller(&flights, &led, &release)).collect();
        settle().await;
        release.add_permits(1);
        for call in calls {
            assert_eq!(call.await.unwrap(), 0);
        }
        assert_eq!(led.load(Ordering::SeqCst), 1);
        assert_eq!(flights.len(), 0, "nothing left behind");
    }

    /// A cancelled leader must not strand or fail the waiters.
    #[tokio::test]
    async fn a_dropped_leader_hands_over() {
        let (flights, led) = (Flights::default(), Arc::default());
        let release = Arc::new(tokio::sync::Semaphore::new(0));
        let first = caller(&flights, &led, &release);
        settle().await;
        let waiting: Vec<_> = (0..4).map(|_| caller(&flights, &led, &release)).collect();
        settle().await;
        first.abort();
        release.add_permits(1);
        for call in waiting {
            assert_eq!(call.await.unwrap(), 1, "the second leader's outcome");
        }
        assert_eq!(flights.len(), 0);
    }

    #[tokio::test]
    async fn an_outcome_is_not_replayed_to_later_callers() {
        let (flights, led) = (Flights::default(), Arc::default());
        let release = Arc::new(tokio::sync::Semaphore::new(2));
        assert_eq!(caller(&flights, &led, &release).await.unwrap(), 0);
        assert_eq!(caller(&flights, &led, &release).await.unwrap(), 1);
    }

    #[tokio::test]
    async fn an_abandoned_flight_leaves_no_entry() {
        let flights = SingleFlight::<u8, usize>::default();
        let leader = flights.join(1).await;
        assert_eq!(flights.len(), 1);
        drop(leader);
        assert_eq!(flights.len(), 0);
    }
}
