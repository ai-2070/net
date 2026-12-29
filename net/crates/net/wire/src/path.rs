//! What the reliable streams of one session share about their path: the
//! retransmit timeout it needs and the congestion window.
//!
//! The streams run over one path, so what one of them finds out holds for
//! all. Each used to have a congestion window of its own, and eight streams
//! on a narrow link put eight windows on it, lost most of what they sent and
//! sent it again at once, until some ran out of retries
//! (`docs/internal/plans/STREAM_WINDOW_AND_CONGESTION_PLAN.md`).
//!
//! The window is Reno's while the round trip shows a queue on the path. While
//! it shows none, a loss is more likely a bad link than an overloaded one, so
//! the window gives up less for it and recovers faster. Otherwise one window
//! for eight streams would lose as much to each lost packet as eight windows
//! lost to eight of them.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use parking_lot::Mutex;

use crate::clock::{Clock, Instant, SystemClock};
use crate::protocol::MAX_PACKET_SIZE;

/// One full packet, the unit the window moves in.
const PACKET: u64 = MAX_PACKET_SIZE as u64;

/// What a session may have in flight before it knows anything.
pub const INITIAL_WINDOW_BYTES: u64 = 32 * PACKET;

/// What it may always have in flight, however much is lost.
pub const LEAST_WINDOW_BYTES: u64 = 2 * PACKET;

/// Beyond this the window does not grow: no session can use it.
const MOST_WINDOW_BYTES: u64 = 1 << 30;

/// The least a retransmit timeout waits while everything below Net is
/// reliable ([`Path::set_reliable_carrier`]).
///
/// Such a carrier does not lose a packet, it delays it, for as long as it
/// takes to repair a loss of its own. Whatever is behind that is late as
/// well, and sending it again only puts duplicates behind the blockage. Only
/// the two ends can still lose something. The receiver reports most of that
/// at once, so the timeout is for the last packets of a burst. With
/// `ReliableStream::DEFAULT_MAX_RETRIES` a stream gives up after 24 s.
const RELIABLE_CARRIER_TIMEOUT: Duration = Duration::from_secs(3);

/// The shortest round trip counts for this long, and for up to as long again.
/// A path can get longer, by a new route or a relay, and measured against what
/// it was, it would look as if a queue were on it for good.
///
/// A queue that never empties counts as the path in the end as well. Then the
/// window grows faster until the queue is longer again, and any round trip
/// that finds it shorter counts at once.
const LEAST_ROUND_TRIP_KEPT: Duration = Duration::from_secs(10);

/// Round trips that a round must see before they count while it lasts.
const ROUND_SAMPLES: u32 = 4;

/// How hard a loss says the path is overloaded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Loss {
    /// A packet is missing, or its acknowledgement is late: half the window.
    /// If the path has no queue, as much as was lost, but at least an eighth.
    Packet,
    /// It is missing after a timeout already sent it again, so next to
    /// nothing gets through: the least window.
    Again,
}

/// See the [module](self).
#[derive(Debug)]
pub struct Path {
    state: Mutex<State>,
    /// See [`Path::set_reliable_carrier`].
    reliable_carrier: AtomicBool,
}

#[derive(Debug)]
struct State {
    /// The retransmit timeout learned so far, and whether it comes from a
    /// round trip and not from a bound on one.
    rto: Option<Duration>,
    measured: bool,
    /// The congestion window, in wire bytes. It doubles per round trip below
    /// `threshold`. Above, it grows by a packet per round trip, or by a
    /// sixteenth if that is more and the path has no queue.
    window: u64,
    threshold: u64,
    /// Sent or about to be, and not acknowledged.
    in_flight: u64,
    /// The part of `in_flight` that was lost and is not sent again yet.
    lost: u64,
    /// See [`Path::sends`].
    sends: u64,
    /// Streams with anything in flight.
    streams: u64,
    /// The last time the window was cut. A packet sent before then was lost
    /// to what that cut already answered.
    cut_at: Option<Instant>,
    /// The window before that cut, and what was lost of it so far.
    cut_from: u64,
    cut_lost: u64,
    /// Until then, streams with their share in flight leave room to others.
    yield_until: Option<Instant>,
    /// The shortest round trip since `least_since`, and in the period of
    /// [`LEAST_ROUND_TRIP_KEPT`] before that.
    least_round_trip: Option<Duration>,
    least_before: Option<Duration>,
    least_since: Option<Instant>,
    /// The newest round trip.
    round_trip: Duration,
    /// The current round, which lasts until something sent in it is
    /// acknowledged, and the shortest of its round trips.
    round_began: Option<Instant>,
    round_least: Duration,
    round_samples: u32,
    /// Whether every round trip of the last round was longer than the path
    /// needs: then packets wait in a queue.
    queued: bool,
}

impl Default for Path {
    fn default() -> Self {
        Self {
            state: Mutex::new(State {
                rto: None,
                measured: false,
                window: INITIAL_WINDOW_BYTES,
                threshold: u64::MAX,
                in_flight: 0,
                lost: 0,
                sends: 0,
                streams: 0,
                cut_at: None,
                cut_from: 0,
                cut_lost: 0,
                yield_until: None,
                least_round_trip: None,
                least_before: None,
                least_since: None,
                round_trip: Duration::ZERO,
                round_began: None,
                round_least: Duration::MAX,
                round_samples: 0,
                queued: false,
            }),
            reliable_carrier: AtomicBool::new(false),
        }
    }
}

impl Path {
    /// The congestion window, in wire bytes.
    pub fn window(&self) -> u64 {
        self.state.lock().window
    }

    /// Wire bytes sent, or about to be, and not acknowledged.
    pub fn in_flight(&self) -> u64 {
        self.state.lock().in_flight
    }

    /// Say whether what carries this session's packets repairs its own
    /// losses all the way to the peer.
    pub fn set_reliable_carrier(&self, reliable: bool) {
        self.reliable_carrier.store(reliable, Ordering::Relaxed);
    }

    /// The least that any retransmit timeout waits on this path.
    pub(crate) fn least_timeout(&self) -> Duration {
        match self.reliable_carrier.load(Ordering::Relaxed) {
            true => RELIABLE_CARRIER_TIMEOUT,
            false => Duration::ZERO,
        }
    }

    /// The shortest round trip seen of late, if any was.
    pub(crate) fn least_round_trip(&self) -> Option<Duration> {
        let state = self.state.lock();
        state
            .least_round_trip
            .into_iter()
            .chain(state.least_before)
            .min()
    }

    #[cfg(test)]
    pub(crate) fn set_least_round_trip(&self, round_trip: Duration) {
        let mut state = self.state.lock();
        state.least_round_trip = Some(round_trip);
        state.least_before = None;
        state.least_since = Some(SystemClock::now());
    }

    /// The newest round trip, if there was one.
    pub(crate) fn round_trip(&self) -> Option<Duration> {
        let round_trip = self.state.lock().round_trip;
        (!round_trip.is_zero()).then_some(round_trip)
    }

    /// How many times something was put in flight.
    pub(crate) fn sends(&self) -> u64 {
        self.state.lock().sends
    }

    pub(crate) fn rto(&self) -> Option<Duration> {
        self.state.lock().rto
    }

    /// Whether the timeout comes from a round trip.
    pub(crate) fn is_measured(&self) -> bool {
        self.state.lock().measured
    }

    /// Take the timeout that a round trip gave.
    pub(crate) fn measure(&self, rto: Duration) {
        let mut state = self.state.lock();
        state.rto = Some(rto);
        state.measured = true;
    }

    /// Take the timeout that a bound gave, unless a longer one or a round
    /// trip is known.
    pub(crate) fn raise(&self, rto: Duration) {
        let mut state = self.state.lock();
        if !state.measured {
            state.rto = Some(state.rto.map_or(rto, |known| known.max(rto)));
        }
    }
}

impl State {
    /// What each stream may have in flight if all are to have the same.
    fn share(&self) -> u64 {
        self.window / self.streams.max(1)
    }

    /// Whether what is really under way leaves room for a lost packet.
    fn may_resend(&self) -> bool {
        self.in_flight.saturating_sub(self.lost) < self.window
    }

    /// Whether a stream with `own` bytes in flight may send another packet.
    fn has_room(&mut self, own: u64) -> bool {
        // Every stream may always have one packet in flight, so none starves
        // and none waits for another's acknowledgements.
        if own == 0 {
            return true;
        }
        let share = self.share();
        if self.in_flight >= self.window {
            // What the larger streams get acknowledged in the next round trip
            // is for this one: they would take it first, being many.
            if own < share {
                self.yield_until = Some(SystemClock::now() + self.round_trip);
            }
            return false;
        }
        if own < share {
            return true;
        }
        let yields = self
            .yield_until
            .is_some_and(|until| SystemClock::now() < until);
        if !yields {
            self.yield_until = None;
        }
        // Alone, a stream's share is the window.
        !yields || self.streams <= 1
    }

    /// Find out whether a queue is building up. That also ends slow start, as
    /// doubling once more would lose packets: HyStart++ (RFC 9406) without its
    /// conservative phase.
    ///
    /// With little in flight (`used` is false) there is no queue of this
    /// session's making, and a long round trip says something else: the peer may
    /// hold the acknowledgement of a small message back for 2 ms, many times
    /// what a short path takes. Such round trips can end a queue, not begin one.
    fn watch_round_trip(&mut self, round_trip: Duration, sent_at: Instant, used: bool) {
        let now = SystemClock::now();
        self.round_trip = round_trip;
        let least = self.least_with(round_trip, now);
        // On a short path 4 ms are many round trips. A socket on Linux holds
        // some 40 full packets, and overflows long before.
        let queue = (least / 8)
            .max((least * 2).min(Duration::from_millis(4)))
            .min(Duration::from_millis(16));
        if !used {
            self.queued &= round_trip > least + queue;
            (self.round_began, self.round_samples) = (None, 0);
            return;
        }
        if self.round_began.is_none_or(|began| sent_at >= began) {
            if self.round_samples > 0 {
                self.queued = self.round_least > least + queue;
            }
            self.round_began = Some(now);
            self.round_least = round_trip;
            self.round_samples = 1;
        } else {
            self.round_least = self.round_least.min(round_trip);
            self.round_samples += 1;
            if self.round_samples >= ROUND_SAMPLES {
                self.queued = self.round_least > least + queue;
            }
        }
        if self.queued {
            self.threshold = self.threshold.min(self.window);
        }
    }

    /// The shortest round trip of late, `round_trip` included.
    fn least_with(&mut self, round_trip: Duration, now: Instant) -> Duration {
        let age = self.least_since.map(|since| now.duration_since(since));
        if age.is_none_or(|age| age >= LEAST_ROUND_TRIP_KEPT) {
            let recent = age.is_some_and(|age| age < 2 * LEAST_ROUND_TRIP_KEPT);
            self.least_before = self.least_round_trip.take().filter(|_| recent);
            self.least_since = Some(now);
        }
        let least = self
            .least_round_trip
            .map_or(round_trip, |least| least.min(round_trip));
        self.least_round_trip = Some(least);
        self.least_before.map_or(least, |before| before.min(least))
    }

    fn grow(&mut self, bytes: u64) {
        self.window += if self.window < self.threshold {
            // One acknowledgement can cover many packets, and nothing spreads
            // out what it lets go.
            bytes.min(self.window)
        } else {
            let step = if self.queued {
                PACKET
            } else {
                PACKET.max(self.window / 16)
            };
            (step * bytes / self.window).max(1)
        };
        self.window = self.window.min(MOST_WINDOW_BYTES);
    }
}

/// One stream's part of its [`Path`]'s window. Whatever it still has in
/// flight is given back when it is dropped.
#[derive(Debug, Default)]
pub(crate) struct PathShare {
    path: Arc<Path>,
    in_flight: u64,
    lost: u64,
}

impl PathShare {
    pub(crate) fn new(path: Arc<Path>) -> Self {
        Self {
            path,
            in_flight: 0,
            lost: 0,
        }
    }

    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    pub(crate) fn has_lost(&self) -> bool {
        self.lost > 0
    }

    /// Put `bytes` in flight if the window has room.
    pub(crate) fn try_send(&mut self, bytes: u64) -> bool {
        let path = Arc::clone(&self.path);
        let mut state = path.state.lock();
        if !state.has_room(self.in_flight) {
            return false;
        }
        self.change(&mut state, 0, bytes);
        true
    }

    /// `put` bytes are in flight in place of `taken`, without asking.
    pub(crate) fn replace(&mut self, taken: u64, put: u64) {
        let path = Arc::clone(&self.path);
        self.change(&mut path.state.lock(), taken, put);
    }

    fn change(&mut self, state: &mut State, taken: u64, put: u64) {
        let before = self.in_flight;
        state.sends += u64::from(put > 0);
        self.in_flight = (before + put).saturating_sub(taken);
        state.in_flight = (state.in_flight + self.in_flight).saturating_sub(before);
        match (before > 0, self.in_flight > 0) {
            (false, true) => state.streams += 1,
            (true, false) => state.streams = state.streams.saturating_sub(1),
            _ => {}
        }
    }

    /// `bytes` of what is in flight are lost. They wait for
    /// [`Self::try_resend`].
    pub(crate) fn lose(&mut self, bytes: u64) {
        self.lost += bytes;
        self.path.state.lock().lost += bytes;
    }

    /// The bytes in flight and those of them that are lost.
    #[cfg(test)]
    pub(crate) fn counted(&self) -> (u64, u64) {
        (self.in_flight, self.lost)
    }

    /// Whether the window has room for a lost packet.
    pub(crate) fn may_resend(&self) -> bool {
        self.path.state.lock().may_resend()
    }

    /// Send `bytes` of the lost again, if the window has room beside what is
    /// really under way, or `now_or_never`.
    pub(crate) fn try_resend(&mut self, bytes: u64, now_or_never: bool) -> bool {
        let path = Arc::clone(&self.path);
        let mut state = path.state.lock();
        if !now_or_never && !state.may_resend() {
            return false;
        }
        self.found(&mut state.lost, bytes);
        true
    }

    /// `bytes` of the lost are not waiting any more.
    fn found(&mut self, all: &mut u64, bytes: u64) {
        let bytes = bytes.min(self.lost);
        self.lost -= bytes;
        *all = all.saturating_sub(bytes);
    }

    /// `bytes` arrived, `lost` of them taken for lost. `newest` is when the
    /// newest of them was sent, `round_trip` what that took if it can be told.
    pub(crate) fn acknowledged(
        &mut self,
        bytes: u64,
        lost: u64,
        newest: Instant,
        round_trip: Option<Duration>,
    ) {
        let path = Arc::clone(&self.path);
        let mut state = path.state.lock();
        // A window that is not used says nothing about the path, and neither
        // does what was sent before the last cut.
        let used = state.in_flight >= state.window / 2;
        if let Some(round_trip) = round_trip {
            state.watch_round_trip(round_trip, newest, used);
        }
        if used && state.cut_at.is_none_or(|cut| newest >= cut) {
            state.grow(bytes);
        }
        self.found(&mut state.lost, lost);
        self.change(&mut state, bytes, 0);
    }

    /// Give up on `bytes`, `lost` of them waiting to be sent again.
    pub(crate) fn forget(&mut self, bytes: u64, lost: u64) {
        let path = Arc::clone(&self.path);
        let mut state = path.state.lock();
        self.found(&mut state.lost, lost);
        self.change(&mut state, bytes, 0);
    }

    /// Cut the window for `bytes` found lost `now`, the newest sent at
    /// `sent_at`. Once per round trip: what was sent before the last cut only
    /// shows how deep that one should have been.
    pub(crate) fn cut(&self, loss: Loss, bytes: u64, sent_at: Instant, now: Instant) {
        let mut state = self.path.state.lock();
        let same = state.cut_at.is_some_and(|cut| sent_at < cut);
        if same {
            state.cut_lost += bytes;
        } else {
            (state.cut_at, state.cut_from, state.cut_lost) = (Some(now), state.window, bytes);
        }
        let from = state.cut_from;
        let taken = if same || (loss == Loss::Packet && !state.queued) {
            state.cut_lost.max(from / 8).min(from / 2)
        } else {
            from / 2
        };
        let kept = (from - taken).max(LEAST_WINDOW_BYTES);
        state.window = match loss {
            Loss::Again if !same => LEAST_WINDOW_BYTES,
            _ => state.window.min(kept),
        };
        state.threshold = if same {
            state.threshold.min(kept)
        } else {
            kept
        };
    }
}

impl Drop for PathShare {
    fn drop(&mut self) {
        if self.in_flight > 0 {
            self.forget(self.in_flight, self.lost);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn shares<const N: usize>() -> (Arc<Path>, [PathShare; N]) {
        let path = Arc::new(Path::default());
        let shares = std::array::from_fn(|_| PathShare::new(Arc::clone(&path)));
        (path, shares)
    }

    fn fill(share: &mut PathShare) -> u64 {
        let mut sent = 0;
        while share.try_send(PACKET) {
            sent += 1;
        }
        sent
    }

    /// One window for all, and one packet for each even when it is full.
    #[test]
    fn streams_share_the_window_and_none_starves() {
        let (path, [mut a, mut b, mut c]) = shares();
        assert_eq!(fill(&mut a), 32);
        assert_eq!((fill(&mut b), fill(&mut c)), (1, 1));
        assert_eq!(path.in_flight(), 34 * PACKET);
        a.acknowledged(3 * PACKET, 0, SystemClock::now(), None);
        assert!(b.try_send(PACKET), "room that one made is for all");
        drop(a);
        assert_eq!(path.in_flight(), 3 * PACKET, "a closed stream leaves");
        drop((b, c));
        assert_eq!(path.in_flight(), 0);
        assert_eq!(path.state.lock().streams, 0);
    }

    /// A stream that has little in flight gets what a larger one makes free,
    /// up to its share.
    #[test]
    fn a_large_stream_makes_room_for_a_small_one() {
        let (path, [mut large, mut small]) = shares();
        path.state.lock().round_trip = Duration::from_secs(60);
        fill(&mut large);
        assert_eq!(fill(&mut small), 1);
        let old = SystemClock::now() - Duration::from_secs(1);
        large.cut(Loss::Packet, PACKET, old, SystemClock::now());
        path.state.lock().window = INITIAL_WINDOW_BYTES;
        large.acknowledged(8 * PACKET, 0, old, None);
        assert!(!large.try_send(PACKET), "it has more than its share");
        assert_eq!(fill(&mut small), 7);
        large.acknowledged(16 * PACKET, 0, old, None);
        assert!(large.try_send(PACKET), "now it has less");
        // The small one wants no more, and after a round trip that counts.
        path.state.lock().yield_until = Some(SystemClock::now());
        assert_eq!(fill(&mut large), 15);
    }

    #[test]
    fn the_window_is_cut_once_per_round_trip() {
        let (path, [a, b]) = shares();
        let sent = SystemClock::now();
        let at = |ms| sent + Duration::from_millis(ms);
        a.cut(Loss::Packet, PACKET, sent, at(1));
        assert_eq!(path.window(), INITIAL_WINDOW_BYTES / 8 * 7, "a bad link");
        b.cut(Loss::Packet, 9 * PACKET, sent, at(1));
        assert_eq!(path.window(), 22 * PACKET, "ten of 32 were lost");
        b.cut(Loss::Packet, 9 * PACKET, sent, at(1));
        assert_eq!(path.window(), 16 * PACKET, "but no more than half");
        {
            let mut state = path.state.lock();
            state.window = INITIAL_WINDOW_BYTES;
            state.queued = true;
        }
        a.cut(Loss::Packet, PACKET, at(2), at(50));
        b.cut(Loss::Packet, PACKET, at(49), at(51));
        assert_eq!(path.window(), INITIAL_WINDOW_BYTES / 2, "one overload");
        b.cut(Loss::Packet, PACKET, at(50), at(100));
        assert_eq!(path.window(), INITIAL_WINDOW_BYTES / 4, "and another");
        b.cut(Loss::Again, PACKET, at(101), at(150));
        assert_eq!(path.window(), LEAST_WINDOW_BYTES);
    }

    #[test]
    fn only_a_window_in_use_grows() {
        let (path, [mut a]) = shares();
        a.replace(0, 4 * PACKET);
        a.acknowledged(4 * PACKET, 0, SystemClock::now(), None);
        assert_eq!(path.window(), INITIAL_WINDOW_BYTES);
        fill(&mut a);
        a.acknowledged(8 * PACKET, 0, SystemClock::now(), None);
        assert_eq!(path.window(), INITIAL_WINDOW_BYTES + 8 * PACKET);
        // Above the threshold, a whole window makes one packet.
        for (queued, window, grown) in [
            (true, 64 * PACKET, PACKET),
            (false, 64 * PACKET, 4 * PACKET),
            (false, 8 * PACKET, PACKET),
        ] {
            let mut state = path.state.lock();
            (state.threshold, state.window, state.queued) = (0, window, queued);
            drop(state);
            a.replace(0, window);
            a.acknowledged(window, 0, SystemClock::now(), None);
            assert_eq!(path.window(), window + grown);
        }
    }

    /// Lost packets wait for room beside what is really under way, and keep
    /// new ones back meanwhile.
    #[test]
    fn lost_packets_go_first() {
        let (path, [mut a, mut b]) = shares();
        a.replace(0, 32 * PACKET);
        b.replace(0, PACKET);
        a.lose(20 * PACKET);
        let now = SystemClock::now();
        path.state.lock().queued = true;
        a.cut(Loss::Packet, 20 * PACKET, now, now);
        let mut resent = 0;
        while a.try_resend(PACKET, false) {
            resent += 1;
        }
        assert_eq!(resent, 3, "16 of room, 13 under way");
        assert!(!b.try_send(PACKET));
        assert!(a.try_resend(PACKET, true));
        assert_eq!(path.in_flight(), 33 * PACKET);
        a.acknowledged(32 * PACKET, 16 * PACKET, SystemClock::now(), None);
        assert!(!a.has_lost());
        assert!(b.try_send(PACKET));
    }

    /// A path that got longer is not taken for one with a queue for good.
    #[test]
    fn the_shortest_round_trip_is_forgotten_in_time() {
        let (path, _) = shares::<0>();
        let mut state = path.state.lock();
        let start = SystemClock::now();
        let mut least = |round_trip, at_secs| {
            let at = start + Duration::from_secs(at_secs);
            let least = state.least_with(Duration::from_millis(round_trip), at);
            least.as_millis()
        };
        assert_eq!(least(50, 0), 50);
        assert_eq!(least(100, 9), 50);
        assert_eq!(least(100, 11), 50, "still of late");
        assert_eq!(least(120, 19), 50);
        assert_eq!(least(120, 21), 100, "the longer path is the path");
        assert_eq!(least(80, 22), 80, "a shorter one counts at once");
        assert_eq!(least(200, 60), 200, "nothing of late to compare with");
    }

    /// With the old least gone, the window grows as on a path without a queue.
    #[test]
    fn a_longer_path_stops_looking_queued() {
        let (path, _) = shares::<0>();
        let mut state = path.state.lock();
        let ms = Duration::from_millis;
        let long_ago = SystemClock::now() - ms(60_000);
        let round = |state: &mut State| {
            state.round_began = None;
            state.round_samples = 0;
            for _ in 0..ROUND_SAMPLES {
                state.watch_round_trip(ms(100), long_ago, true);
            }
            state.queued
        };
        state.watch_round_trip(ms(50), long_ago, true);
        assert!(round(&mut state));
        for _ in 0..2 {
            state.least_since = state.least_since.map(|since| since - LEAST_ROUND_TRIP_KEPT);
            round(&mut state);
        }
        assert!(!round(&mut state));
    }

    /// What is a queue depends on how long the path is.
    #[test]
    fn a_short_path_shows_a_short_queue() {
        let us = Duration::from_micros;
        let long_ago = SystemClock::now() - us(60_000_000);
        for (path_takes, with_queue, queued) in [
            (200, 500, false),
            (200, 700, true),
            (3_000, 6_500, false),
            (3_000, 7_500, true),
        ] {
            let (path, _) = shares::<0>();
            let mut state = path.state.lock();
            state.watch_round_trip(us(path_takes), long_ago, true);
            state.round_began = None;
            state.round_samples = 0;
            for _ in 0..ROUND_SAMPLES {
                state.watch_round_trip(us(with_queue), long_ago, true);
            }
            assert_eq!(state.queued, queued, "{path_takes} µs, then {with_queue}");
        }
    }

    /// The peer holds the acknowledgements of small messages back. RED when
    /// every long round trip was a queue: the next large transfer began with
    /// slow start already over.
    #[test]
    fn small_messages_are_no_queue() {
        let us = Duration::from_micros;
        let long_ago = SystemClock::now() - us(60_000_000);
        let (path, _) = shares::<0>();
        let mut state = path.state.lock();
        let look = |state: &mut State, round_trip, used| {
            if used {
                (state.round_began, state.round_samples) = (None, 0);
            }
            for _ in 0..=ROUND_SAMPLES {
                state.watch_round_trip(us(round_trip), long_ago, used);
            }
            (state.queued, state.threshold < u64::MAX)
        };
        assert_eq!(look(&mut state, 200, false), (false, false));
        assert_eq!(look(&mut state, 2_200, false), (false, false));
        assert_eq!(
            look(&mut state, 300, true),
            (false, false),
            "what small messages took says nothing about the large ones"
        );
        assert_eq!(look(&mut state, 2_200, true), (true, true), "a queue");
        assert_eq!(look(&mut state, 2_200, false).0, true, "it may be there");
        assert_eq!(look(&mut state, 200, false).0, false, "it is gone");
    }

    #[test]
    fn slow_start_ends_when_a_queue_builds_up() {
        let (path, _) = shares::<0>();
        let mut state = path.state.lock();
        let ms = Duration::from_millis;
        let long_ago = SystemClock::now() - ms(60_000);
        let round = |state: &mut State, round_trips: [u64; 5]| {
            state.round_began = None;
            state.round_samples = 0;
            for round_trip in round_trips {
                state.watch_round_trip(ms(round_trip), long_ago, true);
            }
            state.threshold
        };
        assert_eq!(round(&mut state, [50, 70, 90, 110, 130]), u64::MAX);
        assert_eq!(
            round(&mut state, [56, 90, 90, 55, 90]),
            u64::MAX,
            "one that was not held up shows there is no queue"
        );
        assert_eq!(round(&mut state, [57, 70, 80, 90, 99]), state.window);
    }
}
