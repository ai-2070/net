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

use std::collections::HashMap;
use std::time::{Duration, Instant};

use bytes::Bytes;

use super::PeerAddr;

/// How long a sent msg2 can be said again: one default initiator attempt
/// (5 s), with room for a slow path.
const COPY_LIFETIME: Duration = Duration::from_secs(10);

/// Most times one msg2 is said again. An initiator resends its msg1 six times
/// in a 5 s attempt.
const MAX_RESENDS: u8 = 8;

/// Most msg2 held at once (about 600 bytes each). Past it a new one is not
/// kept, and losing it costs the initiator its next attempt, as it did before
/// copies were kept.
const MAX_COPIES: usize = 1024;

struct Copy {
    peer_node_id: u64,
    session_id: u64,
    /// The whole routed datagram, and where it went.
    datagram: Bytes,
    next_hop: PeerAddr,
    sent_at: Instant,
    resends: u8,
}

/// A msg2 to say again, and the session it must still belong to.
pub(super) struct Resend {
    pub(super) peer_node_id: u64,
    pub(super) session_id: u64,
    pub(super) datagram: Bytes,
    pub(super) next_hop: PeerAddr,
}

/// The msg2 this node sent lately, by the ephemeral key of the msg1 each one
/// answered. That key is fresh per handshake, so it names exactly one.
#[derive(Default)]
pub(super) struct Msg2Copies {
    copies: parking_lot::Mutex<HashMap<[u8; 32], Copy>>,
}

impl Msg2Copies {
    /// Keep the msg2 that answered the msg1 with `ephemeral`.
    pub(super) fn keep(&self, ephemeral: [u8; 32], sent: Resend, now: Instant) {
        let mut copies = self.copies.lock();
        copies.retain(|_, c| now.duration_since(c.sent_at) < COPY_LIFETIME);
        if copies.len() >= MAX_COPIES {
            return;
        }
        copies.insert(
            ephemeral,
            Copy {
                peer_node_id: sent.peer_node_id,
                session_id: sent.session_id,
                datagram: sent.datagram,
                next_hop: sent.next_hop,
                sent_at: now,
                resends: 0,
            },
        );
    }

    /// The msg2 to say again for another copy of the msg1 with `ephemeral`,
    /// counted as said. `None` when none is held, or it is too old, or it has
    /// been said often enough. The caller checks that the session it belongs
    /// to is still the installed one.
    pub(super) fn take_resend(&self, ephemeral: &[u8; 32], now: Instant) -> Option<Resend> {
        let mut copies = self.copies.lock();
        let copy = copies.get_mut(ephemeral)?;
        if copy.resends >= MAX_RESENDS || now.duration_since(copy.sent_at) >= COPY_LIFETIME {
            return None;
        }
        copy.resends += 1;
        Some(Resend {
            peer_node_id: copy.peer_node_id,
            session_id: copy.session_id,
            datagram: copy.datagram.clone(),
            next_hop: copy.next_hop,
        })
    }

    /// Until when a msg2 held at `now` may still be asked for again. `None`
    /// when none may.
    pub(super) fn open_until(&self, now: Instant) -> Option<Instant> {
        let copies = self.copies.lock();
        copies
            .values()
            .filter(|c| c.resends < MAX_RESENDS)
            .map(|c| c.sent_at + COPY_LIFETIME)
            .filter(|until| *until > now)
            .max()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sent(session_id: u64) -> Resend {
        Resend {
            peer_node_id: 0x1111,
            session_id,
            datagram: Bytes::from_static(b"msg2"),
            next_hop: PeerAddr::Udp("127.0.0.1:4001".parse().unwrap()),
        }
    }

    fn ephemeral(i: usize) -> [u8; 32] {
        let mut e = [0u8; 32];
        e[..8].copy_from_slice(&(i as u64).to_le_bytes());
        e
    }

    #[test]
    fn a_msg2_is_said_again_only_for_its_own_msg1_and_only_so_often() {
        let copies = Msg2Copies::default();
        let now = Instant::now();
        copies.keep(ephemeral(1), sent(7), now);
        assert!(copies.take_resend(&ephemeral(2), now).is_none());
        for _ in 0..MAX_RESENDS {
            let again = copies.take_resend(&ephemeral(1), now).expect("said again");
            assert_eq!(&again.datagram[..], b"msg2");
            assert_eq!(again.session_id, 7);
        }
        assert!(copies.take_resend(&ephemeral(1), now).is_none(), "bounded");
        assert_eq!(copies.open_until(now), None, "nothing left to say");

        copies.keep(ephemeral(3), sent(8), now);
        assert_eq!(copies.open_until(now), Some(now + COPY_LIFETIME));
        assert_eq!(copies.open_until(now + COPY_LIFETIME), None);
    }

    #[test]
    fn a_msg2_is_forgotten_after_its_lifetime_and_the_map_is_bounded() {
        let copies = Msg2Copies::default();
        let now = Instant::now();
        for i in 0..MAX_COPIES + 1 {
            copies.keep(ephemeral(i), sent(i as u64), now);
        }
        assert_eq!(copies.copies.lock().len(), MAX_COPIES);
        assert!(copies.take_resend(&ephemeral(MAX_COPIES), now).is_none());

        let later = now + COPY_LIFETIME;
        assert!(
            copies.take_resend(&ephemeral(0), later).is_none(),
            "too old"
        );
        copies.keep(ephemeral(MAX_COPIES), sent(1), later);
        assert_eq!(copies.copies.lock().len(), 1, "the old ones made room");
        assert!(copies.take_resend(&ephemeral(MAX_COPIES), later).is_some());
    }
}
