//! The gang-quorum subprotocol (`0x1200`): the live carrier of the
//! `→ Active` votes (BUG_AUDIT_2026_11_14 GANG-10;
//! `GANG_CLAIM_GUARD_PLAN.md`, slice G7).
//!
//! A proposer sends `Propose` to each replica of an island's set; the
//! replica votes with [`replica_vote`](super::active::replica_vote)
//! against its own fence and its own view of the reservation fold, and
//! answers `Answer` with the same correlation id. A renewal is the same
//! `Propose` again. `Withdraw` tells a replica the proposer dropped a
//! ballot (a failed commit, or a release). Every frame rides the mesh's
//! authenticated session. A replica answers `Refuse` to a proposal whose
//! proposer is not the session peer, and sends no `Answer` at all while
//! it abstains after a restart or does not serve votes; the proposer
//! counts a missing answer as no vote.
//!
//! Encoding: one version byte, then the postcard encoding of
//! [`QuorumMsg`]. A frame with another version, or that does not
//! decode, is dropped.

use serde::{Deserialize, Serialize};

use crate::adapter::net::behavior::fold::{ReservationAnnouncement, SignedAnnouncement};

use super::quorum::{Ballot, Vote};

/// Subprotocol id of the gang-quorum votes.
pub const SUBPROTOCOL_GANG_QUORUM: u16 = 0x1200;

/// Wire version of [`QuorumMsg`].
pub const QUORUM_WIRE_VERSION: u8 = 1;

/// One gang-quorum frame.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum QuorumMsg {
    /// Proposer → replica: vote on this ballot (a commit or a renewal).
    Propose {
        /// Echoed in the answer.
        corr: u64,
        /// What is proposed.
        ballot: Ballot,
        /// The proposer's identity (an Ed25519 public key), which
        /// `authority` verifies under and which must be the session peer.
        proposer: [u8; 32],
        /// The proposer's signed `Reserved` for the island.
        authority: SignedAnnouncement<ReservationAnnouncement>,
    },
    /// Proposer → replica: drop this ballot if you hold it.
    Withdraw {
        /// The withdrawn ballot.
        ballot: Ballot,
    },
    /// Replica → proposer: the vote on the `Propose` with this `corr`.
    Answer {
        /// The `Propose`'s correlation id.
        corr: u64,
        /// The vote.
        vote: Vote,
    },
}

impl QuorumMsg {
    /// Encode as one frame body.
    pub fn encode(&self) -> Vec<u8> {
        let mut out = vec![QUORUM_WIRE_VERSION];
        // A plain enum of fixed-shape fields and a signed announcement
        // that already round-trips through postcard on the fold wire:
        // encoding into a Vec cannot fail.
        if let Ok(body) = postcard::to_allocvec(self) {
            out.extend_from_slice(&body);
        }
        out
    }

    /// Decode one frame body; `None` for another version, a body that
    /// does not decode, or a body with bytes left over after the message
    /// (a frame means exactly one message).
    pub fn decode(bytes: &[u8]) -> Option<Self> {
        let (&version, body) = bytes.split_first()?;
        if version != QUORUM_WIRE_VERSION {
            return None;
        }
        match postcard::take_from_bytes(body) {
            Ok((msg, [])) => Some(msg),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::adapter::net::behavior::gang::claim::reserve_announcement;
    use crate::adapter::net::identity::EntityKeypair;

    #[test]
    fn quorum_messages_round_trip() {
        let kp = EntityKeypair::generate();
        let node = kp.entity_id().node_id();
        let ballot = Ballot {
            island: 0xA0,
            epoch: 7,
            holder: node,
            acquisition: 7,
        };
        let authority = reserve_announcement(&kp, node, 3, 0xA0, u64::MAX / 2).unwrap();
        for msg in [
            QuorumMsg::Propose {
                corr: 9,
                ballot,
                proposer: *kp.entity_id().as_bytes(),
                authority,
            },
            QuorumMsg::Withdraw { ballot },
            QuorumMsg::Answer {
                corr: 9,
                vote: Vote::Refuse { highest: 12 },
            },
            QuorumMsg::Answer {
                corr: 10,
                vote: Vote::Ack,
            },
        ] {
            let frame = msg.encode();
            let decoded = QuorumMsg::decode(&frame).expect("decodes");
            assert_eq!(decoded.encode(), frame, "{msg:?}");
        }
    }

    #[test]
    fn another_version_or_garbage_is_dropped() {
        let mut frame = QuorumMsg::Withdraw {
            ballot: Ballot {
                island: 1,
                epoch: 2,
                holder: 3,
                acquisition: 2,
            },
        }
        .encode();
        frame[0] = QUORUM_WIRE_VERSION + 1;
        assert!(QuorumMsg::decode(&frame).is_none());
        assert!(QuorumMsg::decode(&[]).is_none());
        assert!(QuorumMsg::decode(&[QUORUM_WIRE_VERSION, 0xFF, 0xFF]).is_none());
    }

    /// A frame is exactly one message. Before the fix `postcard::from_bytes`
    /// ignored anything after the message, so a frame with bytes appended
    /// decoded as if they were not there.
    #[test]
    fn a_frame_with_trailing_bytes_is_dropped() {
        let mut frame = QuorumMsg::Answer {
            corr: 9,
            vote: Vote::Ack,
        }
        .encode();
        assert!(QuorumMsg::decode(&frame).is_some());
        frame.push(0);
        assert!(QuorumMsg::decode(&frame).is_none());
    }
}
