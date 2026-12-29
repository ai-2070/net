//! How large a datagram the path to a peer takes in one piece.
//!
//! A larger one is cut up by IP, and one lost piece loses all of it. So a
//! session starts at [`LEAST`], which every path takes, and asks its way up:
//! it sends a probe of the next size that must not be cut up, and an answer
//! proves the size. A proven size is asked for again now and then, as a path
//! can change under a session. This is packetization-layer discovery (RFC 8899)
//! and needs no word from the routers.
//!
//! It only decides. The caller sends what [`PathSize::due`] and
//! [`PathSize::answered`] return, and has the clock.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

/// What every path takes: with its IPv6 and UDP headers, 1,280 bytes.
pub const LEAST: usize = 1_232;

/// What to ask for on the way up: behind a tunnel, Ethernet with IPv6 and with
/// IPv4. After these comes the most that the caller sends, for loopback and for
/// networks with frames of 9,000 bytes.
const STEPS: [usize; 3] = [1_392, 1_452, 1_472];

/// An unanswered probe is repeated after this.
const ASK_AGAIN: Duration = Duration::from_millis(500);
/// The size is too large if this many probes got no answer, ...
const TRIES: u32 = 3;
/// ... and this many of the small ones that went with them did. One would not
/// do: it can be the first to arrive after an outage that took all the others.
const SMALL_ANSWERS: u32 = 2;
/// How often to ask while the peer answers nothing at all.
const ASK_SILENT_PEER: Duration = Duration::from_secs(5);
/// How long an answer proves the size for.
const PROVEN_FOR: Duration = Duration::from_secs(15);
/// The same if packets are lost, which can mean that the path has changed.
const DOUBTED_AFTER: Duration = Duration::from_secs(1);
/// When to try a size again that was too large.
const RAISE_AGAIN: Duration = Duration::from_secs(600);

/// A probe to send.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Ask {
    /// Comes back with the answer.
    pub nonce: u64,
    /// The size of the datagram, all headers but those of UDP and IP included.
    pub size: usize,
    /// Send a small probe too, with the nonce [`Self::small_nonce`]. Its answer
    /// shows that the peer is there, and that it is the size that is not.
    pub also_small: bool,
}

impl Ask {
    /// The nonce of the small probe that goes with this one.
    pub fn small_nonce(&self) -> u64 {
        !self.nonce
    }
}

#[derive(Debug)]
struct Asked {
    nonce: u64,
    size: usize,
    tries: u32,
    /// How many small probes were answered.
    small_answers: u32,
    last_at: Instant,
    /// This host itself cannot send it.
    refused: bool,
}

#[derive(Debug, Default)]
struct Search {
    most: usize,
    next_nonce: u64,
    asked: Option<Asked>,
    /// When to ask for the size in use again.
    confirm_at: Option<Instant>,
    proven_at: Option<Instant>,
    /// When to ask for the next larger one.
    raise_at: Option<Instant>,
}

/// The size for one session, and the search for it.
#[derive(Debug, Default)]
pub struct PathSize {
    /// Zero until [`Self::begin`].
    size: AtomicUsize,
    search: parking_lot::Mutex<Search>,
}

impl PathSize {
    /// The largest datagram to send, once the search has begun.
    #[inline]
    pub fn get(&self) -> Option<usize> {
        let size = self.size.load(Ordering::Relaxed);
        (size != 0).then_some(size)
    }

    /// Begin the search at `start`, for up to `most`; nothing if it has. Nonces
    /// count up from `nonce`.
    pub fn begin(&self, start: usize, most: usize, nonce: u64, now: Instant) {
        if self.get().is_some() {
            return;
        }
        let mut search = self.search.lock();
        let start = start.clamp(LEAST, most.max(LEAST));
        search.most = most;
        search.next_nonce = nonce;
        search.confirm_at = (start > LEAST).then_some(now);
        search.raise_at = next_above(start, most).map(|_| now);
        self.size.store(start, Ordering::Relaxed);
    }

    /// The probe to send now, if one is due.
    pub fn due(&self, now: Instant) -> Option<Ask> {
        let mut search = self.search.lock();
        if let Some(asked) = &mut search.asked {
            let wait = if asked.tries <= TRIES || asked.small_answers > 0 {
                ASK_AGAIN
            } else {
                ASK_SILENT_PEER
            };
            if !asked.refused {
                if now.saturating_duration_since(asked.last_at) < wait {
                    return None;
                }
                if asked.tries < TRIES || asked.small_answers < SMALL_ANSWERS {
                    asked.tries = asked.tries.saturating_add(1);
                    asked.last_at = now;
                    return Some(Ask {
                        nonce: asked.nonce,
                        size: asked.size,
                        also_small: true,
                    });
                }
            }
            let too_large = asked.size;
            search.asked = None;
            if self.get().is_some_and(|size| too_large <= size) {
                self.size.store(LEAST, Ordering::Relaxed);
                search.confirm_at = None;
                search.raise_at = Some(now);
            } else {
                search.raise_at = Some(now + RAISE_AGAIN);
            }
        }
        self.next(&mut search, now)
    }

    /// Take an answer, to a small probe too. Returns the next probe, if one is
    /// to follow at once.
    pub fn answered(&self, nonce: u64, now: Instant) -> Option<Ask> {
        let mut search = self.search.lock();
        if let Some(asked) = (search.asked.as_mut()).filter(|asked| !asked.nonce == nonce) {
            asked.small_answers += 1;
            return None;
        }
        let asked = search.asked.take_if(|asked| asked.nonce == nonce)?;
        if self.get().is_some_and(|size| asked.size > size) {
            self.size.store(asked.size, Ordering::Relaxed);
            search.raise_at = next_above(asked.size, search.most).map(|_| now);
        }
        search.proven_at = Some(now);
        search.confirm_at = Some(now + PROVEN_FOR);
        self.next(&mut search, now)
    }

    /// This host cannot send the probe `nonce` in one piece.
    pub fn refused(&self, nonce: u64) {
        let mut search = self.search.lock();
        if let Some(asked) = search.asked.as_mut().filter(|asked| asked.nonce == nonce) {
            asked.refused = true;
        }
    }

    /// The probe `nonce` did not leave this host, for a reason that has nothing to
    /// do with its size. It is no try, and is repeated like any other.
    pub fn not_sent(&self, nonce: u64) {
        let mut search = self.search.lock();
        if let Some(asked) = search.asked.as_mut().filter(|asked| asked.nonce == nonce) {
            asked.tries = asked.tries.saturating_sub(1);
        }
    }

    /// Packets were lost: ask for the size in use again soon.
    pub fn doubt(&self, now: Instant) {
        let mut search = self.search.lock();
        if let (Some(at), Some(proven)) = (search.confirm_at, search.proven_at) {
            search.confirm_at = Some(at.min(proven + DOUBTED_AFTER).max(now));
        }
    }

    fn next(&self, search: &mut Search, now: Instant) -> Option<Ask> {
        let is_due = |at: &mut Instant| *at <= now;
        let size = if search.confirm_at.take_if(is_due).is_some() {
            self.get()?
        } else {
            search.raise_at.take_if(is_due)?;
            next_above(self.get()?, search.most)?
        };
        let nonce = search.next_nonce;
        search.next_nonce = nonce.wrapping_add(1);
        search.asked = Some(Asked {
            nonce,
            size,
            tries: 1,
            small_answers: 0,
            last_at: now,
            refused: false,
        });
        Some(Ask {
            nonce,
            size,
            also_small: false,
        })
    }
}

/// The size to ask for after `size`, if `most` leaves any.
fn next_above(size: usize, most: usize) -> Option<usize> {
    let mut steps = STEPS.into_iter().chain([most]).map(|step| step.min(most));
    steps.find(|step| *step > size)
}

#[cfg(test)]
mod tests {
    use super::*;

    const MOST: usize = 8_210;

    /// A session over a path that takes `takes` bytes, with a clock that moves
    /// as the caller's does.
    struct Path {
        size: PathSize,
        now: Instant,
        takes: usize,
        /// Whether small packets arrive.
        alive: bool,
        asked: Vec<usize>,
    }

    impl Path {
        fn new(start: usize, takes: usize) -> Self {
            let (size, now) = (PathSize::default(), Instant::now());
            size.begin(start, MOST, 7, now);
            Self {
                size,
                now,
                takes,
                alive: true,
                asked: Vec::new(),
            }
        }

        fn run(&mut self, time: Duration) {
            let end = self.now + time;
            while self.now < end {
                let mut next = self.size.due(self.now);
                while let Some(ask) = next.take() {
                    self.asked.push(ask.size);
                    if self.alive && ask.also_small {
                        assert_eq!(self.size.answered(ask.small_nonce(), self.now), None);
                    }
                    if self.alive && ask.size <= self.takes {
                        next = self.size.answered(ask.nonce, self.now);
                    }
                }
                self.now += Duration::from_millis(25);
            }
        }

        fn get(&self) -> usize {
            self.size.get().unwrap()
        }
    }

    #[test]
    fn it_finds_what_the_path_takes() {
        for (takes, found) in [
            (1_280, LEAST),
            (1_400, 1_392),
            (1_452, 1_452),
            (1_472, 1_472),
            (8_972, MOST),
        ] {
            let mut path = Path::new(LEAST, takes);
            assert_eq!(path.get(), LEAST, "before anything is proven");
            path.run(Duration::from_secs(2));
            assert_eq!(path.get(), found, "of {takes}");
        }
    }

    #[test]
    fn it_never_asks_for_more_than_the_most() {
        let size = PathSize::default();
        let now = Instant::now();
        size.begin(LEAST, 1_400, 0, now);
        let mut ask = size.due(now);
        let mut sizes = Vec::new();
        while let Some(Ask { nonce, size: s, .. }) = ask {
            sizes.push(s);
            ask = size.answered(nonce, now);
        }
        assert_eq!(sizes, [1_392, 1_400]);
        assert_eq!(size.get(), Some(1_400));

        let least = PathSize::default();
        least.begin(LEAST, LEAST, 0, now);
        assert_eq!(least.due(now), None);
    }

    #[test]
    fn it_falls_when_the_path_does_and_rises_again() {
        let mut path = Path::new(MOST, MOST);
        path.run(Duration::from_secs(1));
        path.takes = 1_472;
        path.run(PROVEN_FOR + Duration::from_secs(4));
        assert_eq!(path.get(), 1_472);
        path.takes = MOST;
        path.run(RAISE_AGAIN + Duration::from_secs(4));
        assert_eq!(path.get(), MOST);
    }

    #[test]
    fn loss_makes_it_ask_sooner_but_not_always() {
        let mut path = Path::new(MOST, MOST);
        path.run(Duration::from_secs(2));
        path.takes = 1_472;
        path.size.doubt(path.now);
        path.run(Duration::from_secs(4));
        assert_eq!(path.get(), 1_472);

        path.asked.clear();
        for _ in 0..200 {
            path.size.doubt(path.now);
            path.run(Duration::from_millis(25));
        }
        assert!(path.asked.len() <= 6, "{} probes in 5 s", path.asked.len());
    }

    #[test]
    fn a_silent_peer_proves_nothing() {
        let mut path = Path::new(MOST, MOST);
        path.run(Duration::from_secs(1));
        path.alive = false;
        path.asked.clear();
        path.run(Duration::from_secs(120));
        assert_eq!(path.get(), MOST, "silence is not a smaller path");
        assert!(path.asked.len() < 30, "{} probes", path.asked.len());
        path.alive = true;
        path.takes = 1_472;
        path.run(Duration::from_secs(12));
        assert_eq!(path.get(), 1_472);
    }

    #[test]
    fn an_outage_is_not_a_smaller_path() {
        // It takes the first probes, and ends before, between or after others.
        for lasts in (0..40).map(|n| Duration::from_millis(n * 100)) {
            for start in [LEAST, MOST] {
                let mut path = Path::new(start, MOST);
                path.alive = false;
                path.run(lasts);
                path.alive = true;
                let mut least = path.get();
                for _ in 0..100 {
                    path.run(Duration::from_millis(100));
                    least = least.min(path.get());
                }
                assert_eq!((least, path.get()), (start, MOST), "after {lasts:?}");
            }
        }
    }

    #[test]
    fn a_probe_that_did_not_leave_is_no_try() {
        let (size, start) = (PathSize::default(), Instant::now());
        size.begin(MOST, MOST, 0, start);
        for n in 0..20 {
            let ask = size.due(start + n * ASK_AGAIN).expect("asked again");
            size.not_sent(ask.nonce);
            // The small one did leave.
            size.answered(ask.small_nonce(), start);
            assert_eq!((ask.size, size.get()), (MOST, Some(MOST)));
        }
        let ask = size.due(start + 20 * ASK_AGAIN).unwrap();
        size.answered(ask.nonce, start);
        assert_eq!(size.get(), Some(MOST));
    }

    #[test]
    fn one_small_answer_is_not_enough() {
        let (size, start) = (PathSize::default(), Instant::now());
        size.begin(MOST, MOST, 0, start);
        let ask = size.due(start).unwrap();
        for n in 1..10 {
            if n == 5 {
                size.answered(ask.small_nonce(), start);
            }
            let repeated = size.due(start + n * ASK_SILENT_PEER).unwrap();
            assert_eq!((repeated.nonce, size.get()), (ask.nonce, Some(MOST)));
        }
        size.answered(ask.small_nonce(), start);
        size.due(start + 10 * ASK_SILENT_PEER);
        assert_eq!(size.get(), Some(LEAST));
    }

    #[test]
    fn a_late_answer_counts_and_a_wrong_one_does_not() {
        let size = PathSize::default();
        let now = Instant::now();
        size.begin(LEAST, MOST, 50, now);
        let ask = size.due(now).unwrap();
        let later = now + ASK_AGAIN;
        assert_eq!(size.due(later).unwrap().nonce, ask.nonce);
        assert_eq!(size.answered(ask.nonce + 1, later), None);
        assert_eq!(size.get(), Some(LEAST));
        assert_eq!(size.answered(ask.nonce, later).unwrap().size, 1_452);
        assert_eq!(size.answered(ask.nonce, later), None, "taken once");
        assert_eq!(size.get(), Some(1_392));
    }

    #[test]
    fn what_this_host_cannot_send_needs_no_more_tries() {
        let size = PathSize::default();
        let now = Instant::now();
        size.begin(MOST, MOST, 0, now);
        let ask = size.due(now).unwrap();
        assert_eq!(ask.size, MOST);
        size.refused(ask.nonce);
        let next = size.due(now).unwrap();
        assert_eq!((size.get(), next.size), (Some(LEAST), 1_392));
    }
}
