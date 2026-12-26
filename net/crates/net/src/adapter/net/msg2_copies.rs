//! The responder's half of handshake resends
//! (`docs/internal/plans/RECONNECTION_LATENCY_PLAN.md`, slice 8).
//!
//! An initiator that hears nothing resends its routed msg1, byte for byte.
//! When it was the msg2 that got lost, the responder has already installed
//! the session that msg1 asked for, and the rotation gate rightly drops the
//! copy as a replay. Answering the copy with the SAME msg2 repairs the loss:
//! the initiator still holds the Noise state that msg2 belongs to.
//!
//! Nothing about the session is decided here. A copy creates no session,
//! derives no keys and reaches no gate; it only makes this node say again what
//! it already said, to the address it already said it to. So a captured msg1
//! replayed by someone else buys a bounded number of small datagrams to the
//! genuine initiator, and nothing at the replayer's own address.

//!
//! When to stop is up to the initiator, whose settings this node cannot know.
//! So a msg2 is held until one of these says that nobody needs it:
//!
//! - **The session carried a packet from the peer.** The peer has the keys, so
//!   it has the msg2.
//! - **The session is gone or replaced.**
//! - **The peer went silent**: no copy of its msg1 for [`patience`]. Each copy
//!   starts that wait anew, so a peer that dials for longer than this node
//!   would is still answered.
//!
//! What a stranger who saw a msg1 can get out of this is small. It has to send
//! one datagram for each it causes, and no more than one per [`RESEND_GAP`]
//! goes out. It cannot add a msg2 to the store or keep one from making room
//! for a newer one.

use std::collections::HashMap;
use std::time::Duration;

use bytes::Bytes;
use tokio::time::Instant;

use super::{PeerAddr, MSG1_RESEND_FIRST};

/// Least time between two sends of one msg2. An initiator waits at least
/// [`MSG1_RESEND_FIRST`] between copies of its msg1. Half of that lets two
/// copies through that the network moved closer together.
const RESEND_GAP: Duration = Duration::from_millis(MSG1_RESEND_FIRST.as_millis() as u64 / 2);

/// Most msg2 held at once (about 600 bytes each). Past it the oldest makes
/// room. Losing that one costs its initiator the next attempt.
const MAX_COPIES: usize = 1024;

/// How long a msg2 is held without another copy of its msg1.
///
/// The longer of two waits this node knows. One is what a dial of its own
/// takes: a peer with the same settings has given up by then, even if none of
/// its copies got through. The other is `session_timeout`, the silence after
/// which this node takes any peer for gone.
pub(super) fn patience(retries: usize, timeout: Duration, session_timeout: Duration) -> Duration {
    let attempts = u32::try_from(retries).unwrap_or(u32::MAX).max(1);
    // `handshake_initiator` waits 100 ms more after each failed attempt.
    let pauses = u64::from(attempts) * u64::from(attempts - 1) / 2;
    let dial = timeout
        .saturating_mul(attempts)
        .saturating_add(Duration::from_millis(pauses.saturating_mul(100)));
    dial.max(session_timeout)
}

struct Copy {
    sent: Resend,
    /// Nobody needs it any more: the peer has it.
    done: bool,
    kept_at: Instant,
    last_sent: Instant,
    last_asked: Instant,
}

/// A msg2 to say again, and the session it must still belong to.
pub(super) struct Resend {
    pub(super) peer_node_id: u64,
    pub(super) session_id: u64,
    /// The whole datagram, and where it went.
    pub(super) datagram: Bytes,
    pub(super) next_hop: PeerAddr,
    /// Where a copy of the msg1 must come from. `None` for a routed msg1,
    /// whose copies may take another path through the mesh.
    pub(super) asked_from: Option<PeerAddr>,
}

/// What this node knows of the session a msg2 belongs to.
pub(super) enum SessionState {
    /// Not installed, or replaced.
    Gone,
    /// Installed, and nothing has come from the peer on it.
    Unconfirmed,
    /// The peer has used it.
    Confirmed,
}

/// The answer to a msg1 that may be a copy.
#[derive(Debug, PartialEq)]
pub(super) enum Answer {
    /// No msg2 is held for it.
    NotHeld,
    /// It is a copy, and there is nothing to say now.
    Nothing,
    /// Say this again, to this address.
    Again(Bytes, PeerAddr),
}

/// The msg2 this node sent lately, by the ephemeral key of the msg1 each one
/// answered. That key is fresh per handshake, so it names exactly one.
pub(super) struct Msg2Copies {
    copies: parking_lot::Mutex<HashMap<[u8; 32], Copy>>,
    patience: Duration,
}

impl Msg2Copies {
    /// See [`patience`].
    pub(super) fn new(patience: Duration) -> Self {
        Self {
            copies: Default::default(),
            patience,
        }
    }

    /// Keep the msg2 that answered the msg1 with `ephemeral`.
    pub(super) fn keep(&self, ephemeral: [u8; 32], sent: Resend, now: Instant) {
        let mut copies = self.copies.lock();
        copies.retain(|_, c| !c.done && now.duration_since(c.last_asked) < self.patience);
        if copies.len() >= MAX_COPIES {
            // By when it was kept, which no stranger's copy can change.
            let oldest = copies
                .iter()
                .min_by_key(|(_, c)| c.kept_at)
                .map(|(e, _)| *e);
            if let Some(oldest) = oldest {
                copies.remove(&oldest);
            }
        }
        copies.insert(
            ephemeral,
            Copy {
                sent,
                done: false,
                kept_at: now,
                last_sent: now,
                last_asked: now,
            },
        );
    }

    /// What to answer a msg1 with `ephemeral` that came from `from`.
    /// `session` looks up a node id and a session id.
    pub(super) fn asked_again(
        &self,
        ephemeral: &[u8; 32],
        from: PeerAddr,
        now: Instant,
        session: impl FnOnce(u64, u64) -> SessionState,
    ) -> Answer {
        let mut copies = self.copies.lock();
        let Some(copy) = copies.get_mut(ephemeral) else {
            return Answer::NotHeld;
        };
        if now.duration_since(copy.last_asked) >= self.patience {
            return Answer::NotHeld;
        }
        match session(copy.sent.peer_node_id, copy.sent.session_id) {
            SessionState::Gone => return Answer::NotHeld,
            SessionState::Confirmed => {
                copy.done = true;
                return Answer::Nothing;
            }
            SessionState::Unconfirmed => {}
        }
        if copy.sent.asked_from.is_some_and(|asked| asked != from) {
            return Answer::Nothing;
        }
        copy.last_asked = now;
        if now.duration_since(copy.last_sent) < RESEND_GAP {
            return Answer::Nothing;
        }
        copy.last_sent = now;
        Answer::Again(copy.sent.datagram.clone(), copy.sent.next_hop)
    }

    /// How long from `now` a held msg2 may still be asked for, if nobody asks
    /// before that. `None` when none may.
    pub(super) fn open_for(&self, now: Instant) -> Option<Duration> {
        let copies = self.copies.lock();
        copies
            .values()
            .filter(|c| !c.done)
            .map(|c| {
                self.patience
                    .saturating_sub(now.duration_since(c.last_asked))
            })
            .filter(|left| !left.is_zero())
            .max()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const PATIENCE: Duration = Duration::from_secs(3);

    fn at(port: u16) -> PeerAddr {
        PeerAddr::Udp(([127, 0, 0, 1], port).into())
    }

    fn sent(session_id: u64) -> Resend {
        Resend {
            peer_node_id: 0x1111,
            session_id,
            datagram: Bytes::from_static(b"msg2"),
            next_hop: at(4001),
            asked_from: Some(at(4001)),
        }
    }

    fn again() -> Answer {
        Answer::Again(Bytes::from_static(b"msg2"), at(4001))
    }

    fn ephemeral(i: usize) -> [u8; 32] {
        let mut e = [0u8; 32];
        e[..8].copy_from_slice(&(i as u64).to_le_bytes());
        e
    }

    fn unconfirmed(_: u64, _: u64) -> SessionState {
        SessionState::Unconfirmed
    }

    impl Msg2Copies {
        fn ask(&self, i: usize, now: Instant) -> Answer {
            self.asked_again(&ephemeral(i), at(4001), now, unconfirmed)
        }
    }

    /// However long the initiator goes on, and however often it asks: it is
    /// answered as long as it is not silent for the whole patience.
    #[test]
    fn a_msg2_is_said_again_for_as_long_as_the_peer_asks() {
        let copies = Msg2Copies::new(PATIENCE);
        let mut now = Instant::now();
        copies.keep(ephemeral(1), sent(7), now);
        assert_eq!(copies.ask(2, now), Answer::NotHeld, "another msg1");
        for _ in 0..100 {
            now += Duration::from_secs(1);
            assert_eq!(copies.ask(1, now), again());
        }
        assert_eq!(copies.open_for(now), Some(PATIENCE));
        now += PATIENCE;
        assert_eq!(copies.open_for(now), None);
        assert_eq!(copies.ask(1, now), Answer::NotHeld, "it went silent");
    }

    /// Copies that come faster than an initiator sends them get no more out.
    #[test]
    fn a_flood_of_copies_gets_one_msg2_per_gap() {
        let copies = Msg2Copies::new(PATIENCE);
        let start = Instant::now();
        copies.keep(ephemeral(1), sent(7), start);
        let flood = (1..=1000).map(|ms| copies.ask(1, start + Duration::from_millis(ms)));
        let answers: Vec<_> = flood.collect();
        assert!(!answers.contains(&Answer::NotHeld), "all are copies");
        let said = answers.iter().filter(|a| **a == again()).count();
        assert_eq!(said, 1000 / RESEND_GAP.as_millis() as usize);
    }

    /// Only for the session it made, only until the peer has used that, and
    /// only when asked from where the first msg1 came.
    #[test]
    fn a_msg2_is_said_again_only_while_the_peer_may_lack_it() {
        let copies = Msg2Copies::new(PATIENCE);
        let start = Instant::now();
        copies.keep(ephemeral(1), sent(7), start);
        let now = start + Duration::from_secs(1);

        let elsewhere = copies.asked_again(&ephemeral(1), at(4002), now, unconfirmed);
        assert_eq!(elsewhere, Answer::Nothing);
        assert_eq!(
            copies.open_for(now),
            Some(PATIENCE - Duration::from_secs(1)),
            "nor does that keep it longer"
        );
        let gone = |peer, session| {
            assert_eq!((peer, session), (0x1111, 7));
            SessionState::Gone
        };
        let replaced = copies.asked_again(&ephemeral(1), at(4001), now, gone);
        assert_eq!(replaced, Answer::NotHeld);
        assert_eq!(copies.ask(1, now), again());

        let later = now + Duration::from_secs(1);
        let used = copies.asked_again(&ephemeral(1), at(4001), later, |_, _| {
            SessionState::Confirmed
        });
        assert_eq!(used, Answer::Nothing);
        assert_eq!(copies.open_for(later), None);

        let routed = Resend {
            asked_from: None,
            ..sent(8)
        };
        copies.keep(ephemeral(2), routed, start);
        let other_path = copies.asked_again(&ephemeral(2), at(4002), now, unconfirmed);
        assert_eq!(other_path, again(), "to where the first one went");
    }

    /// Copies of the oldest msg1 do not keep its msg2 from making room.
    #[test]
    fn the_oldest_msg2_makes_room_for_a_new_one() {
        let copies = Msg2Copies::new(PATIENCE);
        let start = Instant::now();
        let kept_at = |i: usize| start + Duration::from_micros(i as u64);
        for i in 0..MAX_COPIES {
            copies.keep(ephemeral(i), sent(i as u64), kept_at(i));
        }
        let now = start + Duration::from_secs(1);
        assert_eq!(copies.ask(0, now), again());
        copies.keep(ephemeral(MAX_COPIES), sent(1), now);
        assert_eq!(copies.copies.lock().len(), MAX_COPIES);
        assert_eq!(copies.ask(0, now), Answer::NotHeld);
        assert_eq!(copies.ask(1, now), again());

        let later = now + PATIENCE;
        copies.keep(ephemeral(0), sent(1), later);
        assert_eq!(copies.copies.lock().len(), 1, "the silent ones are gone");
    }

    #[test]
    fn patience_follows_this_nodes_own_settings() {
        let s = Duration::from_secs;
        assert_eq!(patience(3, s(5), s(1)), Duration::from_millis(15_300));
        assert_eq!(patience(3, s(5), s(30)), s(30));
        assert_eq!(patience(0, s(5), s(1)), s(5), "one attempt at least");
        assert_eq!(patience(usize::MAX, Duration::MAX, s(1)), Duration::MAX);
    }
}
