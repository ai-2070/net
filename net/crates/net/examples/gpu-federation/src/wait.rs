// SPDX-License-Identifier: MIT OR Apache-2.0
//! How long a new request would wait at a real inference server.
//!
//! The server runs a fixed number of requests at once, first come first served,
//! and says nothing about how long an answer will be. The estimate is the
//! requests ahead, times what a request took lately, over the slots.
//!
//! Playing the queue forward with sampled answer lengths was tried and is no
//! more accurate: nearly all the error is in lengths that nobody knows yet.
//! The client's `max_tokens` is no help either. Answers end long before it, so
//! it overstates the wait several times over.
//!
//! No clock and no I/O here: the caller passes the time in.

use std::collections::VecDeque;
use std::time::{Duration, Instant};

/// Finished requests remembered. Few, so a change of traffic shows soon.
const HISTORY: usize = 64;
/// What a request is taken to need before any has finished.
const UNKNOWN: Duration = Duration::from_secs(5);

#[derive(Debug)]
struct Open {
    id: u64,
    /// When it got a slot. `None`: still queued.
    started: Option<Instant>,
}

/// The requests a server holds, and what the last ones took.
#[derive(Debug)]
pub struct Waits {
    slots: usize,
    queue: usize,
    next_id: u64,
    /// In order of arrival, so the first `slots` of them run.
    open: VecDeque<Open>,
    /// How long the last requests held their slot.
    took: VecDeque<Duration>,
    /// Requests on the server that did not come through here.
    others: usize,
}

impl Waits {
    /// `slots`: requests the server runs at once. `queue`: how many more may
    /// wait before new ones are refused.
    pub fn new(slots: usize, queue: usize) -> Self {
        Self {
            slots: slots.max(1),
            queue,
            next_id: 0,
            open: VecDeque::new(),
            took: VecDeque::new(),
            others: 0,
        }
    }

    /// Requests sent from here that are not over.
    pub fn open(&self) -> usize {
        self.open.len()
    }

    /// The server reports `total` requests, running and waiting. Those not
    /// ours came from elsewhere and take up slots too. `ours`: [`Self::open`]
    /// when the server was asked, since some may have ended meanwhile. Returns
    /// whether that changed anything.
    pub fn observe_total(&mut self, total: usize, ours: usize, now: Instant) -> bool {
        let others = total.saturating_sub(self.open.len().max(ours));
        let changed = others != self.others;
        self.others = others;
        self.start_next(now);
        changed
    }

    fn held(&self) -> usize {
        self.open.len() + self.others
    }

    fn start_next(&mut self, now: Instant) {
        let slots = self.slots.saturating_sub(self.others);
        for request in self.open.iter_mut().take(slots) {
            request.started.get_or_insert(now);
        }
    }

    /// A request is about to be sent to the server. `None` when it is full.
    pub fn admit(&mut self, now: Instant) -> Option<u64> {
        if self.held() >= self.slots + self.queue {
            return None;
        }
        self.next_id += 1;
        self.open.push_back(Open {
            id: self.next_id,
            started: None,
        });
        self.start_next(now);
        Some(self.next_id)
    }

    /// Request `id` is over. Only a `complete` answer says how long answers
    /// take; one that was cut off does not.
    pub fn finish(&mut self, id: u64, complete: bool, now: Instant) {
        let Some(at) = self.open.iter().position(|r| r.id == id) else {
            return;
        };
        let started = self.open.remove(at).and_then(|r| r.started);
        if let (true, Some(started)) = (complete, started) {
            if self.took.len() == HISTORY {
                self.took.pop_front();
            }
            self.took.push_back(now.saturating_duration_since(started));
        }
        self.start_next(now);
    }

    /// How long a request sent now would wait for a slot. `None` when it would
    /// be refused.
    pub fn estimate(&self) -> Option<Duration> {
        let held = self.held();
        if held >= self.slots + self.queue {
            return None;
        }
        let ahead = (held + 1).saturating_sub(self.slots);
        let mean = match self.took.len() {
            0 => UNKNOWN,
            n => self.took.iter().sum::<Duration>() / n as u32,
        };
        Some(mean.mul_f64(ahead as f64 / self.slots as f64))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Repeatable random numbers.
    struct Rng(u64);

    impl Rng {
        fn unit(&mut self) -> f64 {
            self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut z = self.0;
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            ((z ^ (z >> 31)) >> 11) as f64 / (1u64 << 53) as f64
        }

        fn exponential(&mut self, mean: f64) -> f64 {
            -mean * (1.0 - self.unit()).ln()
        }

        /// Seconds an answer takes: most are short, a few very long.
        fn answer(&mut self) -> f64 {
            let normal = (-2.0 * (1.0 - self.unit()).ln()).sqrt()
                * (std::f64::consts::TAU * self.unit()).cos();
            0.2 + (3.0 * (0.8 * normal).exp()).clamp(0.1, 20.0)
        }
    }

    /// Feed a server `load` times what it can do. Returns the mean error of
    /// the estimates in seconds, over requests that waited or were told they
    /// would, and the share for which "within 2 s" was right.
    fn accuracy(slots: usize, load: f64) -> (f64, f64) {
        let origin = Instant::now();
        let at = |t: f64| origin + Duration::from_secs_f64(t);
        let mut rng = Rng(1);
        let mut waits = Waits::new(slots, 4 * slots);
        let mut free = vec![0.0f64; slots];
        let mut ends: Vec<(f64, u64)> = Vec::new();
        let (mut t, mut off, mut waited, mut right, mut asked) = (0.0, 0.0, 0, 0, 0);
        for n in 0..5000 {
            t += rng.exponential(4.3 / slots as f64 / load);
            ends.sort_by(|a, b| a.0.total_cmp(&b.0));
            let due = ends.partition_point(|e| e.0 <= t);
            for (when, id) in ends.drain(..due) {
                waits.finish(id, true, at(when));
            }
            let Some(told) = waits.estimate().map(|wait| wait.as_secs_f64()) else {
                assert!(waits.admit(at(t)).is_none(), "refused, as estimated");
                continue;
            };
            let id = waits.admit(at(t)).expect("has room, as estimated");
            let slot = free.iter_mut().min_by(|a, b| a.total_cmp(b)).unwrap();
            let wait = (*slot - t).max(0.0);
            *slot = t + wait + rng.answer();
            ends.push((*slot, id));
            if n < 200 {
                continue;
            }
            asked += 1;
            right += usize::from((wait <= 2.0) == (told <= 2.0));
            if wait > 0.0 || told > 0.0 {
                waited += 1;
                off += (told - wait).abs();
            }
        }
        (off / f64::from(waited), right as f64 / f64::from(asked))
    }

    #[test]
    fn estimates_are_right_about_whether_a_request_starts_soon() {
        for (slots, load) in [
            (2, 0.7),
            (2, 0.95),
            (4, 0.7),
            (4, 0.95),
            (16, 0.7),
            (16, 0.95),
        ] {
            let (off, right) = accuracy(slots, load);
            println!(
                "{slots} slots at {load}: off by {off:.2} s, right {:.0}%",
                right * 100.0
            );
            assert!(right > 0.80, "{slots} slots at {load}: right {right:.2}");
            // An answer takes 4.3 s, and one of `slots` ends that much sooner.
            assert!(off < 3.2 / (slots as f64).sqrt() + 0.8, "off by {off:.2} s");
        }
    }

    #[test]
    fn a_free_slot_means_no_wait_and_a_full_queue_a_refusal() {
        let now = Instant::now();
        let mut waits = Waits::new(2, 1);
        for _ in 0..2 {
            assert_eq!(waits.estimate(), Some(Duration::ZERO));
            waits.admit(now).unwrap();
        }
        assert_eq!(waits.estimate(), Some(UNKNOWN / 2));
        waits.admit(now).unwrap();
        assert_eq!(waits.estimate(), None);
        assert_eq!(waits.admit(now), None);
    }

    #[test]
    fn it_learns_from_complete_answers_and_not_from_time_in_the_queue() {
        let start = Instant::now();
        let at = |s: u64| start + Duration::from_secs(s);
        let mut waits = Waits::new(1, 4);
        let first = waits.admit(at(0)).unwrap();
        let second = waits.admit(at(0)).unwrap();
        let third = waits.admit(at(0)).unwrap();
        waits.finish(first, true, at(10));
        // 10 s in the slot, after 10 s in the queue.
        waits.finish(second, true, at(20));
        // Cut off at once: says nothing about how long an answer takes.
        waits.finish(third, false, at(20));
        waits.admit(at(20)).unwrap();
        assert_eq!(waits.estimate(), Some(Duration::from_secs(10)));
    }

    #[test]
    fn requests_from_elsewhere_take_up_slots() {
        let now = Instant::now();
        let mut waits = Waits::new(2, 2);
        waits.admit(now).unwrap();
        assert!(waits.observe_total(3, 1, now));
        assert_eq!(waits.estimate(), Some(UNKNOWN));
        assert!(waits.observe_total(1, 1, now));
        assert_eq!(waits.estimate(), Some(Duration::ZERO));
    }
}
