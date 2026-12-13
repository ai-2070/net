//! What a handshake message carries inside its Noise payload (NHS-02).
//!
//! A routed msg1 has always carried the initiator's full node id
//! (8 bytes, little-endian), and every other handshake message nothing.
//! NHS-02 appends a flags byte to each, and to a routed msg1 an optional
//! proof of incumbency:
//!
//! ```text
//! routed msg1 = node_id (u64 LE) ‖ flags (u8) ‖ [ session_id (u64 LE) ‖ tag (32) ]
//! msg2, direct msg1 = flags (u8)
//! ```
//!
//! Every receiver before NHS-02 reads only what it knew (the node id) or
//! nothing, so the trailer is invisible to an old peer. A message without
//! a flags byte comes from an old peer. Bytes past what this version
//! reads are ignored, for later fields.
//!
//! See `docs/internal/plans/NHS02_ROUTED_REPLACEMENT_DESIGN.md`.

use super::crypto::ROTATION_TAG_SIZE;

/// This node answers incumbency probes (`0x0A03`).
pub(super) const FLAG_ANSWERS_PROBE: u8 = 0x01;
/// A routed msg1 only: a proof of incumbency follows the flags.
pub(super) const FLAG_PROOF: u8 = 0x02;

/// The flags this node sends: it answers incumbency probes.
pub(super) const LOCAL_FLAGS: u8 = FLAG_ANSWERS_PROBE;

/// The incumbency-probe subprotocol (NHS-02). Its messages ride an
/// existing session, so only that session's holders can produce or read
/// them: a [`ProbeKind::Probe`] from a node deciding whether an unproven
/// handshake may replace the session, and the holder's
/// [`ProbeKind::Ack`].
pub(crate) const SUBPROTOCOL_SESSION_PROBE: u16 = 0x0A03;

/// Encoded size of a probe message: kind (1) and nonce (8).
pub(super) const PROBE_MESSAGE_SIZE: usize = 9;

/// The two incumbency-probe messages.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ProbeKind {
    /// "Do you still hold this session?"
    Probe = 0,
    /// "Yes." Any authenticated packet on the session answers too; this
    /// one exists so an idle holder has something to send.
    Ack = 1,
}

/// Encode a probe message.
pub(super) fn encode_probe(kind: ProbeKind, nonce: u64) -> [u8; PROBE_MESSAGE_SIZE] {
    let mut out = [0u8; PROBE_MESSAGE_SIZE];
    out[0] = kind as u8;
    out[1..].copy_from_slice(&nonce.to_le_bytes());
    out
}

/// Decode a probe message; `None` for an unknown kind or a short one.
/// Bytes past the nonce are ignored, for later fields.
pub(super) fn decode_probe(payload: &[u8]) -> Option<(ProbeKind, u64)> {
    let (&kind, rest) = payload.split_first()?;
    let kind = match kind {
        0 => ProbeKind::Probe,
        1 => ProbeKind::Ack,
        _ => return None,
    };
    let (nonce, _) = rest.split_first_chunk::<8>()?;
    Some((kind, u64::from_le_bytes(*nonce)))
}

/// Encoded size of an [`IncumbencyProof`].
pub(super) const PROOF_SIZE: usize = 8 + ROTATION_TAG_SIZE;

/// A proof that the initiator holds the session it asks to replace:
/// the incumbent's id and a tag under its rotation key
/// (`NetSession::rotation_tag`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct IncumbencyProof {
    pub(super) session_id: u64,
    pub(super) tag: [u8; ROTATION_TAG_SIZE],
}

/// A decoded routed msg1 payload.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct RoutedMsg1 {
    /// The initiator's claimed node id.
    pub(super) node_id: u64,
    /// `None`: an old peer, which sent no flags byte.
    pub(super) flags: Option<u8>,
    pub(super) proof: Option<IncumbencyProof>,
}

impl RoutedMsg1 {
    /// Does the initiator answer incumbency probes?
    pub(super) fn answers_probe(&self) -> bool {
        answers_probe(self.flags)
    }
}

/// Does a peer that sent `flags` answer incumbency probes? An old peer
/// (`None`) does not.
pub(super) fn answers_probe(flags: Option<u8>) -> bool {
    flags.is_some_and(|f| f & FLAG_ANSWERS_PROBE != 0)
}

/// Why a routed msg1 payload was refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Msg1PayloadError {
    /// Shorter than the 8-byte node id.
    TooShort(usize),
    /// [`FLAG_PROOF`] was set but the proof is cut short. Malformed, not
    /// "no proof": a sender this new never sends it.
    TruncatedProof(usize),
}

impl std::fmt::Display for Msg1PayloadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::TooShort(n) => write!(f, "{n} bytes; need 8 bytes of src node_id"),
            Self::TruncatedProof(n) => {
                write!(f, "{n} bytes; the proof flag needs {}", 9 + PROOF_SIZE)
            }
        }
    }
}

/// Encode a routed msg1 payload: the node id, [`LOCAL_FLAGS`], and the
/// proof when there is one.
pub(super) fn encode_routed_msg1(node_id: u64, proof: Option<&IncumbencyProof>) -> Vec<u8> {
    let mut out = Vec::with_capacity(9 + PROOF_SIZE);
    out.extend_from_slice(&node_id.to_le_bytes());
    match proof {
        Some(p) => {
            out.push(LOCAL_FLAGS | FLAG_PROOF);
            out.extend_from_slice(&p.session_id.to_le_bytes());
            out.extend_from_slice(&p.tag);
        }
        None => out.push(LOCAL_FLAGS),
    }
    out
}

/// Decode a routed msg1 payload.
pub(super) fn decode_routed_msg1(payload: &[u8]) -> Result<RoutedMsg1, Msg1PayloadError> {
    let Some((id, rest)) = payload.split_first_chunk::<8>() else {
        return Err(Msg1PayloadError::TooShort(payload.len()));
    };
    let node_id = u64::from_le_bytes(*id);
    let Some((&flags, rest)) = rest.split_first() else {
        return Ok(RoutedMsg1 {
            node_id,
            flags: None,
            proof: None,
        });
    };
    let proof = if flags & FLAG_PROOF != 0 {
        let Some((sid, rest)) = rest.split_first_chunk::<8>() else {
            return Err(Msg1PayloadError::TruncatedProof(payload.len()));
        };
        let Some((tag, _)) = rest.split_first_chunk::<ROTATION_TAG_SIZE>() else {
            return Err(Msg1PayloadError::TruncatedProof(payload.len()));
        };
        Some(IncumbencyProof {
            session_id: u64::from_le_bytes(*sid),
            tag: *tag,
        })
    } else {
        None
    };
    Ok(RoutedMsg1 {
        node_id,
        flags: Some(flags),
        proof,
    })
}

/// The payload of a msg2 or a direct msg1: [`LOCAL_FLAGS`].
pub(super) fn encode_flags() -> [u8; 1] {
    [LOCAL_FLAGS]
}

/// The flags a msg2 or direct msg1 carried; `None` from an old peer.
pub(super) fn decode_flags(payload: &[u8]) -> Option<u8> {
    payload.first().copied()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn proof() -> IncumbencyProof {
        IncumbencyProof {
            session_id: 0x1122_3344_5566_7788,
            tag: [0xAB; ROTATION_TAG_SIZE],
        }
    }

    #[test]
    fn a_routed_msg1_round_trips_with_and_without_a_proof() {
        let with = decode_routed_msg1(&encode_routed_msg1(0xA11CE, Some(&proof()))).unwrap();
        assert_eq!(with.node_id, 0xA11CE);
        assert_eq!(with.flags, Some(LOCAL_FLAGS | FLAG_PROOF));
        assert_eq!(with.proof, Some(proof()));
        let without = decode_routed_msg1(&encode_routed_msg1(0xA11CE, None)).unwrap();
        assert_eq!(without.flags, Some(LOCAL_FLAGS));
        assert_eq!(without.proof, None);
    }

    /// An old initiator's msg1 is the bare node id: no flags, no proof,
    /// and it does not answer probes.
    #[test]
    fn an_old_initiators_msg1_has_no_flags() {
        let old = decode_routed_msg1(&0xB0Bu64.to_le_bytes()).unwrap();
        assert_eq!(
            old,
            RoutedMsg1 {
                node_id: 0xB0B,
                flags: None,
                proof: None
            }
        );
        assert!(!old.answers_probe());
    }

    #[test]
    fn a_short_or_truncated_msg1_is_refused() {
        assert_eq!(
            decode_routed_msg1(&[1, 2, 3]),
            Err(Msg1PayloadError::TooShort(3))
        );
        let full = encode_routed_msg1(1, Some(&proof()));
        // From 9: the flags byte alone, proof flag set, proof absent.
        for cut in 9..full.len() {
            assert_eq!(
                decode_routed_msg1(&full[..cut]),
                Err(Msg1PayloadError::TruncatedProof(cut)),
                "{cut}-byte payload"
            );
        }
    }

    /// Later versions may append fields; this one ignores them.
    #[test]
    fn trailing_bytes_are_ignored() {
        let mut p = encode_routed_msg1(1, Some(&proof()));
        p.extend_from_slice(&[9, 9, 9]);
        assert_eq!(decode_routed_msg1(&p).unwrap().proof, Some(proof()));
        let mut q = encode_routed_msg1(1, None);
        q.push(9);
        assert_eq!(decode_routed_msg1(&q).unwrap().proof, None);
    }

    #[test]
    fn a_probe_message_round_trips_and_rejects_garbage() {
        for kind in [ProbeKind::Probe, ProbeKind::Ack] {
            assert_eq!(
                decode_probe(&encode_probe(kind, 0xDEAD)),
                Some((kind, 0xDEAD))
            );
        }
        assert_eq!(decode_probe(&[]), None);
        assert_eq!(decode_probe(&[0, 1, 2]), None);
        let mut unknown = encode_probe(ProbeKind::Probe, 1);
        unknown[0] = 7;
        assert_eq!(decode_probe(&unknown), None);
        let mut longer = encode_probe(ProbeKind::Ack, 5).to_vec();
        longer.push(9);
        assert_eq!(decode_probe(&longer), Some((ProbeKind::Ack, 5)));
    }

    /// This node answers probes, and says so in every handshake.
    #[test]
    fn this_node_advertises_that_it_answers_probes() {
        assert!(answers_probe(Some(LOCAL_FLAGS)));
        assert!(answers_probe(decode_flags(&encode_flags())));
        assert!(decode_routed_msg1(&encode_routed_msg1(1, None))
            .unwrap()
            .answers_probe());
    }

    #[test]
    fn the_probe_flag_is_read_from_any_message() {
        assert!(!answers_probe(None));
        assert!(!answers_probe(Some(0)));
        assert!(answers_probe(Some(FLAG_ANSWERS_PROBE)));
        assert!(answers_probe(Some(FLAG_ANSWERS_PROBE | 0x80)));
        assert_eq!(decode_flags(&[]), None);
        assert_eq!(decode_flags(&encode_flags()), Some(LOCAL_FLAGS));
    }
}
