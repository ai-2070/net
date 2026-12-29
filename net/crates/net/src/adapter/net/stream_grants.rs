//! Grants waiting to be sent: a [`StreamWindow`] says what a stream's receiver
//! has consumed, and it is the only positive acknowledgement there is.
//!
//! One that acknowledges a small message may wait a moment. Where that message
//! was a request its response follows, and the two go in one datagram
//! ([`PendingGrants::take_for_a_ride`]). Sent on its own at once, each
//! acknowledgement cost as many sends and receives as the message it was for:
//! four datagrams for a call instead of two.
//!
//! [`StreamWindow`]: super::subprotocol::stream_window::StreamWindow

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use super::protocol::{EventFrame, HEADER_SIZE, MAX_PACKET_SIZE, TAG_SIZE};
use super::subprotocol::stream_window::{NamedSeq, STREAM_WINDOW_SIZE};
use super::{NetSession, PeerAddr};

/// The longest an acknowledgement waits for a datagram to share. Far below
/// the least retransmit timeout, so no sender takes it for a loss.
pub(super) const LONGEST_ACK_WAIT: Duration = Duration::from_millis(2);

/// So many packets of a stream wait for one acknowledgement, and less than one
/// full packet's bytes: a sender whose window is down to two packets always
/// hears of the first, and bulk data is acknowledged as it comes.
const MOST_WAITING_PACKETS: u32 = 8;
const MOST_WAITING_BYTES: u64 = MAX_PACKET_SIZE as u64;

/// A shared datagram is no longer than this, so that sharing never makes IP
/// split one that would have gone whole.
const LONGEST_SHARED_DATAGRAM: usize = 1_200;

/// How long a grant may wait, and for what.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct AckWait {
    until: Instant,
    packets: u32,
    bytes: u64,
    most_bytes: u64,
}

impl AckWait {
    /// For a packet of `bytes` on a stream with a window of `window_bytes`
    /// (`0`: none). `None` if its acknowledgement is to go out at once.
    pub(super) fn for_packet(now: Instant, bytes: u64, window_bytes: u32) -> Option<Self> {
        let most_bytes = match u64::from(window_bytes) / 4 {
            0 if window_bytes == 0 => MOST_WAITING_BYTES,
            quarter => quarter.min(MOST_WAITING_BYTES),
        };
        (bytes < most_bytes).then_some(Self {
            until: now + LONGEST_ACK_WAIT,
            packets: 1,
            bytes,
            most_bytes,
        })
    }

    /// One wait for both, as long as the first had left.
    fn and(self, later: Self) -> Option<Self> {
        let both = Self {
            until: self.until.min(later.until),
            packets: self.packets + later.packets,
            bytes: self.bytes + later.bytes,
            most_bytes: self.most_bytes.min(later.most_bytes),
        };
        (both.packets < MOST_WAITING_PACKETS && both.bytes < both.most_bytes).then_some(both)
    }
}

/// One entry of [`PendingGrants`].
///
/// Carries what the drainer needs to build and dispatch the grant packet: the
/// AEAD session (for cipher + packet pool + next_control_tx_seq) and the
/// peer's wire address. The receive path already has both resolved, so the
/// drainer doesn't need to redo the peer lookup.
#[derive(Clone)]
pub(super) struct PendingStreamGrant {
    pub(super) session: Arc<NetSession>,
    pub(super) peer_addr: PeerAddr,
    pub(super) total_consumed: u64,
    /// The cumulative ack when it was queued. The drainer reads a fresher one
    /// from the stream; this is for a stream closed in between, as a receiver
    /// does on the last packet it was waiting for. Without it the sender
    /// never heard that its last packets had arrived, and sent them again
    /// until it gave up.
    pub(super) ack_seq: u64,
    /// `None`: it goes out at once.
    pub(super) wait: Option<AckWait>,
}

/// Grants by `(session_id, stream_id)`, at most one per stream.
pub(super) type GrantsByStream = BTreeMap<(u64, u64), PendingStreamGrant>;

/// Queue `grant`, in place of one already waiting for the same stream: the
/// consumed total is authoritative, so the latest counts. The ack does not go
/// back. A late duplicate that arrives after the stream was closed opens it
/// anew, with nothing received, and must not take back what was.
pub(super) fn queue_stream_grant(
    pending: &mut GrantsByStream,
    stream_id: u64,
    mut grant: PendingStreamGrant,
) {
    use std::collections::btree_map::Entry;
    match pending.entry((grant.session.session_id(), stream_id)) {
        Entry::Vacant(entry) => {
            entry.insert(grant);
        }
        Entry::Occupied(mut entry) => {
            grant.ack_seq = NamedSeq::replace(entry.get().ack_seq, grant.ack_seq);
            grant.wait = (entry.get().wait.zip(grant.wait)).and_then(|(a, b)| a.and(b));
            entry.insert(grant);
        }
    }
}

/// See the [module](self).
#[derive(Default)]
pub(super) struct PendingGrants {
    waiting: GrantsByStream,
    /// When the drainer looks next without being told to.
    looks_at: Option<Instant>,
}

impl PendingGrants {
    /// Whether the drainer has to be woken for it.
    #[must_use]
    pub(super) fn queue(&mut self, stream_id: u64, grant: PendingStreamGrant) -> bool {
        let key = (grant.session.session_id(), stream_id);
        queue_stream_grant(&mut self.waiting, stream_id, grant);
        let wait = self.waiting.get(&key).and_then(|grant| grant.wait);
        let due = wait.map_or_else(Instant::now, |wait| wait.until);
        let wake = self.looks_at.is_none_or(|at| due < at);
        if wake {
            self.looks_at = Some(due);
        }
        wake
    }

    /// What has waited long enough, and when the next will have.
    pub(super) fn take_due(&mut self) -> (GrantsByStream, Option<Instant>) {
        let now = Instant::now();
        let due = |grant: &PendingStreamGrant| grant.wait.is_none_or(|wait| wait.until <= now);
        let taken = if self.waiting.values().all(due) {
            std::mem::take(&mut self.waiting)
        } else {
            let (taken, waiting) =
                (std::mem::take(&mut self.waiting).into_iter()).partition(|(_, grant)| due(grant));
            self.waiting = waiting;
            taken
        };
        let waits = self.waiting.values().filter_map(|grant| grant.wait);
        self.looks_at = waits.map(|wait| wait.until).min();
        (taken, self.looks_at)
    }

    /// Those of the session that may share a datagram with a packet of
    /// `packet_bytes`, as many as fit.
    pub(super) fn take_for_a_ride(
        &mut self,
        session_id: u64,
        packet_bytes: usize,
    ) -> GrantsByStream {
        let room = LONGEST_SHARED_DATAGRAM.saturating_sub(packet_bytes + HEADER_SIZE + TAG_SIZE);
        let most = room / (EventFrame::LEN_SIZE + STREAM_WINDOW_SIZE);
        let of_session = (session_id, 0)..=(session_id, u64::MAX);
        let riding: Vec<_> = (self.waiting.range(of_session))
            .filter(|(_, grant)| grant.wait.is_some())
            .map(|(key, _)| *key)
            .take(most)
            .collect();
        (riding.into_iter())
            .filter_map(|key| self.waiting.remove_entry(&key))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::adapter::net::crypto::{NoiseHandshake, StaticKeypair};

    fn session() -> Arc<NetSession> {
        let responder = StaticKeypair::generate();
        let psk = [7u8; 32];
        let mut one = NoiseHandshake::initiator(&psk, &responder.public).unwrap();
        let mut two = NoiseHandshake::responder(&psk, &responder).unwrap();
        two.read_message(&one.write_message(b"").unwrap()).unwrap();
        one.read_message(&two.write_message(b"").unwrap()).unwrap();
        let addr = PeerAddr::Udp("127.0.0.1:7100".parse().unwrap());
        let keys = two.into_session_keys().unwrap();
        Arc::new(NetSession::new(keys, addr, 4, false))
    }

    fn grant(session: &Arc<NetSession>, wait: Option<AckWait>) -> PendingStreamGrant {
        PendingStreamGrant {
            session: session.clone(),
            peer_addr: session.peer_addr(),
            total_consumed: 1,
            ack_seq: 1,
            wait,
        }
    }

    fn small(now: Instant) -> Option<AckWait> {
        AckWait::for_packet(now, 200, 0)
    }

    /// A full packet's acknowledgement never waits, and small ones wait
    /// together only until they come to that much, or to so many.
    #[test]
    fn bulk_is_acknowledged_at_once() {
        let now = Instant::now();
        let most = MOST_WAITING_BYTES;
        assert!(AckWait::for_packet(now, most - 1, 0).is_some());
        assert_eq!(AckWait::for_packet(now, most, 0), None);
        // A small window needs its credit back sooner.
        assert_eq!(AckWait::for_packet(now, 200, 800), None);
        assert!(AckWait::for_packet(now, 199, 800).is_some());

        let half = AckWait::for_packet(now, most / 2, 0).unwrap();
        assert_eq!(half.and(half), None);
        let mut wait = small(now);
        let packets = std::iter::from_fn(|| {
            wait = wait?.and(small(now + LONGEST_ACK_WAIT)?);
            wait
        });
        let waits: Vec<_> = packets.collect();
        assert_eq!(waits.len() as u32, MOST_WAITING_PACKETS - 2);
        assert!(waits.iter().all(|w| w.until == now + LONGEST_ACK_WAIT));
    }

    /// The drainer is woken for what is due before it would look anyway, and
    /// for nothing else.
    #[test]
    fn a_waiting_grant_wakes_the_drainer_once() {
        let s = session();
        let mut pending = PendingGrants::default();
        let now = Instant::now();
        let later = now + Duration::from_secs(60);
        assert!(pending.queue(1, grant(&s, small(later))));
        assert!(!pending.queue(2, grant(&s, small(later))));
        let (due, next) = pending.take_due();
        assert!(due.is_empty());
        assert_eq!(next, Some(later + LONGEST_ACK_WAIT));

        // One that cannot wait goes out alone, and so does what was waiting
        // for the same stream.
        assert!(pending.queue(1, grant(&s, None)));
        let (due, next) = pending.take_due();
        assert_eq!(due.keys().map(|key| key.1).collect::<Vec<_>>(), [1]);
        assert_eq!(next, Some(later + LONGEST_ACK_WAIT));

        let past = now.checked_sub(Duration::from_secs(1)).unwrap();
        let mut pending = PendingGrants::default();
        assert!(pending.queue(3, grant(&s, small(past))));
        assert_eq!(pending.take_due().0.len(), 1);
        let (due, next) = pending.take_due();
        assert!(due.is_empty() && next.is_none());
    }

    /// Only what waits rides, only with its own session, and only as much as
    /// fits: a packet that fills the datagram goes alone.
    #[test]
    fn what_waits_for_a_session_rides_with_it() {
        let (s, other) = (session(), session());
        let mut pending = PendingGrants::default();
        let wait = small(Instant::now() + Duration::from_secs(60));
        for stream in 0..100 {
            let _ = pending.queue(stream, grant(&s, wait));
        }
        let _ = pending.queue(100, grant(&s, None));
        let _ = pending.queue(1, grant(&other, wait));
        assert!(pending.take_for_a_ride(s.session_id(), 1_100).is_empty());
        let mut ridden = 0;
        loop {
            let some = pending.take_for_a_ride(s.session_id(), 300);
            assert!(some.keys().all(|key| key.0 == s.session_id()));
            if some.is_empty() {
                break;
            }
            let event = EventFrame::LEN_SIZE + STREAM_WINDOW_SIZE;
            let bytes = 300 + HEADER_SIZE + TAG_SIZE + some.len() * event;
            assert!(bytes <= LONGEST_SHARED_DATAGRAM, "{bytes}");
            ridden += some.len();
        }
        assert_eq!(ridden, 100);
        assert_eq!(pending.waiting.len(), 2);
    }
}
