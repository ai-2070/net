//! What a handshake message carries inside its Noise payload (NHS-02).
//!
//! A routed msg1 has always carried the initiator's full node id
//! (8 bytes, little-endian), and every other handshake message nothing.
//! NHS-02 appends a flags byte to each, and to a routed msg1 an optional
//! proof of incumbency:
//!
//! ```text
//! routed msg1 = node_id (u64 LE) ‖ flags (u8) ‖ [ session_id (u64 LE) ‖ tag (32) ]
//!                                            ‖ [ entity (32) ‖ incarnation (u64 LE) ‖ signature (64)
//!                                                ‖ [ signed_at (u64 LE) ] ]
//! msg2, direct msg1 = flags (u8)
//! ```
//!
//! The second optional block is a **restart proof**
//! (`docs/internal/plans/RECONNECTION_LATENCY_PLAN.md`, slice 3): the
//! initiator's entity signs its persisted, monotonic boot incarnation for
//! this responder. A responder holding a session from an older incarnation
//! of the same entity lets the handshake replace it at once, instead of
//! probing the old session or waiting out its silence. A receiver that
//! predates it ignores the flag bit and the trailing bytes. On an open mesh,
//! where it is what lets a node in, it is also dated: whoever saw the msg1 could
//! send it again to a responder that restarted and remembers none.
//!
//! Every receiver before NHS-02 reads only what it knew (the node id) or
//! nothing, so the trailer is invisible to an old peer. A message without
//! a flags byte comes from an old peer. Bytes past what this version
//! reads are ignored, for later fields.
//!
//! Any of them can end with the sender's **membership proof** (220 bytes):
//! its certificate and a signature. A responder that does not accept it
//! answers with a msg2 that says so and installs nothing. See
//! `session_membership.rs`.
//!
//! See `docs/internal/plans/NHS02_ROUTED_REPLACEMENT_DESIGN.md`.

use super::behavior::org::OrgMembershipCert;
use super::crypto::ROTATION_TAG_SIZE;

/// This node answers incumbency probes (`0x0A03`).
pub(super) const FLAG_ANSWERS_PROBE: u8 = 0x01;
/// A routed msg1 only: a proof of incumbency follows the flags.
pub(super) const FLAG_PROOF: u8 = 0x02;
/// A routed msg1 only: a [`RestartProof`] follows the flags and any
/// incumbency proof.
pub(super) const FLAG_RESTART: u8 = 0x04;
/// A routed msg2 only: the responder's [`Msg2Identity`] follows the flags
/// (RECONNECTION_LATENCY_PLAN slice 4).
pub(super) const FLAG_IDENTITY: u8 = 0x08;

/// Any message: the sender's [`MembershipProof`] follows the fields above.
pub(super) const FLAG_MEMBERSHIP: u8 = 0x10;
/// A msg2 only: there is no session, and the [`Refusal`] follows the flags.
pub(super) const FLAG_REFUSED: u8 = 0x20;

/// A routed msg1 with [`FLAG_RESTART`] only: the restart proof is dated.
pub(super) const FLAG_DATED: u8 = 0x40;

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

/// The messages about the session they are sent on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ProbeKind {
    /// "Do you still hold this session?"
    Probe = 0,
    /// "Yes." Any authenticated packet on the session answers too; this
    /// one exists so an idle holder has something to send.
    Ack = 1,
    /// "I ended this session", because its membership no longer holds or
    /// because the sender shuts down. Sent once, so that the holder need not
    /// wait for its timeout to find out.
    Ended = 2,
}

/// Encode a probe message.
pub(super) fn encode_probe(kind: ProbeKind, nonce: u64) -> [u8; PROBE_MESSAGE_SIZE] {
    let mut out = [0u8; PROBE_MESSAGE_SIZE];
    out[0] = kind as u8;
    out[1..].copy_from_slice(&nonce.to_le_bytes());
    out
}

/// Decode a probe message; `None` for an unknown kind or a short one.
/// Bytes past the nonce are ignored: a probe that asks how large a datagram the
/// path takes is as long as that.
pub(super) fn decode_probe(payload: &[u8]) -> Option<(ProbeKind, u64)> {
    let (&kind, rest) = payload.split_first()?;
    let kind = match kind {
        0 => ProbeKind::Probe,
        1 => ProbeKind::Ack,
        2 => ProbeKind::Ended,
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

/// Encoded size of a [`RestartProof`].
pub(super) const RESTART_PROOF_SIZE: usize = 32 + 8 + 64;

/// Domain separation for the restart-proof signature.
const RESTART_PROOF_DOMAIN: &[u8] = b"net-mesh/restart-proof/v1";

/// The initiator's entity, signing its boot incarnation for one responder
/// (RECONNECTION_LATENCY_PLAN slice 3). The signature covers
/// [`restart_proof_message`]; the entity must derive the msg1's node id.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct RestartProof {
    /// The initiator's entity id (its ed25519 public key).
    pub(super) entity: [u8; 32],
    /// The initiator's persisted, monotonic boot counter.
    pub(super) incarnation: u64,
    /// When it was signed (Unix seconds), on an open mesh.
    pub(super) signed_at: Option<u64>,
    pub(super) signature: [u8; 64],
}

impl RestartProof {
    /// How far the clocks of two nodes on an open mesh may differ, and for how
    /// long a responder that restarted takes a copy.
    pub(super) const VALID_FOR: u64 = 300;

    /// Whether it is dated, and `now` is close to that.
    pub(super) fn is_recent(&self, now: u64) -> bool {
        (self.signed_at).is_some_and(|at| at.abs_diff(now) <= Self::VALID_FOR)
    }
}

/// What a [`RestartProof`] signs: the domain, the responder's Noise static
/// public key (so a proof given to one responder is worth nothing to any
/// other), the initiator's node id, its incarnation, and the date if there is
/// one. Replay toward the
/// same responder is refused by requiring a strictly newer incarnation than
/// the one it last accepted.
pub(super) fn restart_proof_message(
    responder_static: &[u8; 32],
    node_id: u64,
    incarnation: u64,
    signed_at: Option<u64>,
) -> Vec<u8> {
    let mut out = Vec::with_capacity(RESTART_PROOF_DOMAIN.len() + 32 + 24);
    out.extend_from_slice(RESTART_PROOF_DOMAIN);
    out.extend_from_slice(responder_static);
    out.extend_from_slice(&node_id.to_le_bytes());
    out.extend_from_slice(&incarnation.to_le_bytes());
    if let Some(at) = signed_at {
        out.extend_from_slice(&at.to_le_bytes());
    }
    out
}

/// A decoded routed msg1 payload.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct RoutedMsg1 {
    /// The initiator's claimed node id.
    pub(super) node_id: u64,
    /// `None`: an old peer, which sent no flags byte.
    pub(super) flags: Option<u8>,
    pub(super) proof: Option<IncumbencyProof>,
    /// Not yet verified: the caller checks the signature and the entity.
    pub(super) restart: Option<RestartProof>,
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
    /// [`FLAG_RESTART`] was set but the restart proof is cut short.
    TruncatedRestart(usize),
}

impl std::fmt::Display for Msg1PayloadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::TooShort(n) => write!(f, "{n} bytes; need 8 bytes of src node_id"),
            Self::TruncatedProof(n) => {
                write!(f, "{n} bytes; the proof flag needs {}", 9 + PROOF_SIZE)
            }
            Self::TruncatedRestart(n) => {
                write!(
                    f,
                    "{n} bytes; the restart flag needs {RESTART_PROOF_SIZE} more"
                )
            }
        }
    }
}

/// A routed msg1 payload without a restart proof. Production sends through
/// [`encode_routed_msg1_with`]; the witnesses that predate the restart
/// proof keep this shape.
#[cfg(test)]
pub(super) fn encode_routed_msg1(node_id: u64, proof: Option<&IncumbencyProof>) -> Vec<u8> {
    encode_routed_msg1_with(node_id, proof, None)
}

/// Encode a routed msg1 payload: the node id, [`LOCAL_FLAGS`] with
/// [`FLAG_PROOF`] and [`FLAG_RESTART`] as applicable, the incumbency proof
/// when there is one, then the [`RestartProof`] when there is one.
pub(super) fn encode_routed_msg1_with(
    node_id: u64,
    proof: Option<&IncumbencyProof>,
    restart: Option<&RestartProof>,
) -> Vec<u8> {
    let mut out = Vec::with_capacity(9 + PROOF_SIZE + RESTART_PROOF_SIZE);
    out.extend_from_slice(&node_id.to_le_bytes());
    let mut flags = LOCAL_FLAGS;
    if proof.is_some() {
        flags |= FLAG_PROOF;
    }
    if let Some(r) = restart {
        flags |= FLAG_RESTART;
        if r.signed_at.is_some() {
            flags |= FLAG_DATED;
        }
    }
    out.push(flags);
    if let Some(p) = proof {
        out.extend_from_slice(&p.session_id.to_le_bytes());
        out.extend_from_slice(&p.tag);
    }
    if let Some(r) = restart {
        out.extend_from_slice(&r.entity);
        out.extend_from_slice(&r.incarnation.to_le_bytes());
        out.extend_from_slice(&r.signature);
        if let Some(at) = r.signed_at {
            out.extend_from_slice(&at.to_le_bytes());
        }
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
            restart: None,
        });
    };
    let (proof, rest) = if flags & FLAG_PROOF != 0 {
        let Some((sid, rest)) = rest.split_first_chunk::<8>() else {
            return Err(Msg1PayloadError::TruncatedProof(payload.len()));
        };
        let Some((tag, rest)) = rest.split_first_chunk::<ROTATION_TAG_SIZE>() else {
            return Err(Msg1PayloadError::TruncatedProof(payload.len()));
        };
        let proof = IncumbencyProof {
            session_id: u64::from_le_bytes(*sid),
            tag: *tag,
        };
        (Some(proof), rest)
    } else {
        (None, rest)
    };
    let restart = if flags & FLAG_RESTART != 0 {
        let truncated = || Msg1PayloadError::TruncatedRestart(payload.len());
        let (entity, rest) = rest.split_first_chunk::<32>().ok_or_else(truncated)?;
        let (incarnation, rest) = rest.split_first_chunk::<8>().ok_or_else(truncated)?;
        let (signature, rest) = rest.split_first_chunk::<64>().ok_or_else(truncated)?;
        let signed_at = match flags & FLAG_DATED {
            0 => None,
            _ => Some(*rest.first_chunk::<8>().ok_or_else(truncated)?),
        };
        Some(RestartProof {
            entity: *entity,
            incarnation: u64::from_le_bytes(*incarnation),
            signed_at: signed_at.map(u64::from_le_bytes),
            signature: *signature,
        })
    } else {
        None
    };
    Ok(RoutedMsg1 {
        node_id,
        flags: Some(flags),
        proof,
        restart,
    })
}

/// The payload of a msg2 or a direct msg1: [`LOCAL_FLAGS`].
pub(super) fn encode_flags() -> [u8; 1] {
    [LOCAL_FLAGS]
}

/// Encoded size of a [`Msg2Identity`].
pub(super) const MSG2_IDENTITY_SIZE: usize = 32 + 64;

/// Domain separation for the msg2 identity signature.
const MSG2_IDENTITY_DOMAIN: &[u8] = b"net-mesh/msg2-identity/v1";

/// The responder's entity, signed over the initiator's ephemeral key
/// (RECONNECTION_LATENCY_PLAN slice 4). The ephemeral is unique to this
/// handshake and the session keys derive from it, so the signature binds
/// the responder's entity to this one session: the initiator pins it when
/// the session is born instead of after an announcement or an identity
/// proof exchange, and its first call needs no corrective round trips.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Msg2Identity {
    pub(super) entity: [u8; 32],
    pub(super) signature: [u8; 64],
}

/// What a [`Msg2Identity`] signs: the domain, the initiator's ephemeral
/// public key, and the responder's node id.
pub(super) fn msg2_identity_message(
    initiator_ephemeral: &[u8; 32],
    responder_node_id: u64,
) -> Vec<u8> {
    let mut out = Vec::with_capacity(MSG2_IDENTITY_DOMAIN.len() + 40);
    out.extend_from_slice(MSG2_IDENTITY_DOMAIN);
    out.extend_from_slice(initiator_ephemeral);
    out.extend_from_slice(&responder_node_id.to_le_bytes());
    out
}

/// A routed msg2 payload: [`LOCAL_FLAGS`], with [`FLAG_IDENTITY`] and the
/// identity when there is one. An initiator that predates it reads only the
/// flags byte.
pub(super) fn encode_msg2(identity: Option<&Msg2Identity>) -> Vec<u8> {
    let mut out = Vec::with_capacity(1 + MSG2_IDENTITY_SIZE);
    match identity {
        Some(id) => {
            out.push(LOCAL_FLAGS | FLAG_IDENTITY);
            out.extend_from_slice(&id.entity);
            out.extend_from_slice(&id.signature);
        }
        None => out.push(LOCAL_FLAGS),
    }
    out
}

/// The flags and, when present and whole, the identity a routed msg2
/// carried. Not yet verified: the caller checks the signature against its
/// own ephemeral and the entity against the node id it dialed. A cut-short
/// identity reads as none — the session stands, only the early pin is lost.
pub(super) fn decode_msg2(payload: &[u8]) -> (Option<u8>, Option<Msg2Identity>) {
    let flags = decode_flags(payload);
    let identity = flags.filter(|f| f & FLAG_IDENTITY != 0).and_then(|_| {
        let rest = payload.get(1..)?;
        let (entity, rest) = rest.split_first_chunk::<32>()?;
        let (signature, _) = rest.split_first_chunk::<64>()?;
        Some(Msg2Identity {
            entity: *entity,
            signature: *signature,
        })
    });
    (flags, identity)
}

/// The sender's membership certificate, with its member's signature over
/// [`msg1_membership_message`] or [`msg2_membership_message`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct MembershipProof {
    pub(super) cert: OrgMembershipCert,
    pub(super) signature: [u8; 64],
}

const MSG1_MEMBERSHIP_DOMAIN: &[u8] = b"net-mesh/msg1-membership/v1";
const MSG2_MEMBERSHIP_DOMAIN: &[u8] = b"net-mesh/msg2-membership/v1";

/// What the initiator signs. Only the holder of the responder's static key
/// can read it, and it is worth nothing to any other node. A copy of the
/// whole msg1 gives no session to whoever sends it, who lacks the ephemeral
/// key.
pub(super) fn msg1_membership_message(responder_static: &[u8; 32], node_id: u64) -> Vec<u8> {
    [
        MSG1_MEMBERSHIP_DOMAIN,
        responder_static,
        &node_id.to_le_bytes(),
    ]
    .concat()
}

/// What the responder signs: the initiator's ephemeral key binds it to this
/// handshake.
pub(super) fn msg2_membership_message(initiator_ephemeral: &[u8; 32], node_id: u64) -> Vec<u8> {
    [
        MSG2_MEMBERSHIP_DOMAIN,
        initiator_ephemeral,
        &node_id.to_le_bytes(),
    ]
    .concat()
}

/// Which message a payload belongs to, which decides where its flags are.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Carrier {
    RoutedMsg1,
    /// A direct msg1, or any msg2.
    Other,
}

impl Carrier {
    fn flags_at(self) -> usize {
        match self {
            Self::RoutedMsg1 => 8,
            Self::Other => 0,
        }
    }
}

/// `payload` with `proof`, if any, as its last field.
pub(super) fn with_membership(
    mut payload: Vec<u8>,
    carrier: Carrier,
    proof: Option<&MembershipProof>,
) -> Vec<u8> {
    if let (Some(proof), Some(flags)) = (proof, payload.get_mut(carrier.flags_at())) {
        *flags |= FLAG_MEMBERSHIP;
        payload.extend_from_slice(&proof.cert.to_bytes());
        payload.extend_from_slice(&proof.signature);
    }
    payload
}

/// The membership proof in `payload`, not verified. One that is cut short or
/// malformed reads as none.
pub(super) fn decode_membership(payload: &[u8], carrier: Carrier) -> Option<MembershipProof> {
    let at = carrier.flags_at();
    let flags = *payload.get(at)?;
    if flags & FLAG_MEMBERSHIP == 0 {
        return None;
    }
    let size = |flag: u8, size: usize| if flags & flag != 0 { size } else { 0 };
    let before = match carrier {
        Carrier::RoutedMsg1 => {
            size(FLAG_PROOF, PROOF_SIZE)
                + size(FLAG_RESTART, RESTART_PROOF_SIZE)
                + size(FLAG_DATED, 8)
        }
        Carrier::Other => size(FLAG_IDENTITY, MSG2_IDENTITY_SIZE),
    };
    let rest = payload.get(at + 1 + before..)?;
    let (cert, rest) = rest.split_at_checked(OrgMembershipCert::WIRE_SIZE)?;
    Some(MembershipProof {
        cert: OrgMembershipCert::from_bytes(cert).ok()?,
        signature: *rest.first_chunk()?,
    })
}

/// Why one side of a handshake does not accept the other.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Refusal {
    /// It showed no membership certificate.
    NoProof = 1,
    /// Its organization is neither this node's nor a partner.
    OtherOrganization = 2,
    /// The certificate names someone else, or it cannot sign as the member.
    NotTheMember = 3,
    /// The certificate has expired, was revoked or is not signed.
    NotCurrent = 4,
    /// The mesh is open, and the initiator did not sign for its node id.
    UnprovenNode = 5,
    /// The mesh is open, and this node has no room for one more session, or
    /// for one more from that address.
    Full = 6,
    /// The mesh is open, and the initiator signed for its node id at another
    /// time than it is here.
    OtherTime = 7,
}

impl std::fmt::Display for Refusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::NoProof => "no organization membership was shown",
            Self::OtherOrganization => "a member of an organization that is not accepted here",
            Self::NotTheMember => "the membership certificate belongs to another node",
            Self::NotCurrent => "the membership has expired or was revoked",
            Self::UnprovenNode => "the node did not prove which node it is",
            Self::OtherTime => "the clocks of the two nodes differ by more than five minutes",
            Self::Full => crate::error::NO_ROOM,
        })
    }
}

/// The payload of a msg2 that refuses the initiator.
pub(super) fn encode_refusal(refusal: Refusal) -> Vec<u8> {
    vec![LOCAL_FLAGS | FLAG_REFUSED, refusal as u8]
}

/// Whether a msg2 refuses this node, and why. A reason this version does not
/// know reads as [`Refusal::NoProof`].
pub(super) fn decode_refusal(payload: &[u8]) -> Option<Refusal> {
    if payload.first()? & FLAG_REFUSED == 0 {
        return None;
    }
    Some(match payload.get(1) {
        Some(2) => Refusal::OtherOrganization,
        Some(3) => Refusal::NotTheMember,
        Some(4) => Refusal::NotCurrent,
        Some(5) => Refusal::UnprovenNode,
        Some(6) => Refusal::Full,
        Some(7) => Refusal::OtherTime,
        _ => Refusal::NoProof,
    })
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

    fn membership() -> MembershipProof {
        use super::super::behavior::org::{OrgKeypair, OrgMembershipCert};
        use super::super::identity::EntityKeypair;
        let member = EntityKeypair::generate();
        let entity = member.entity_id().clone();
        let cert = OrgMembershipCert::try_issue(&OrgKeypair::generate(), entity, 1, 60);
        MembershipProof {
            cert: cert.expect("cert"),
            signature: member.sign(b"message").to_bytes(),
        }
    }

    #[test]
    fn a_membership_follows_the_other_fields() {
        let shown = membership();
        let same = |decoded: Option<MembershipProof>| {
            let decoded = decoded.expect("a membership");
            assert_eq!(decoded.cert.to_bytes(), shown.cert.to_bytes());
            assert_eq!(decoded.signature, shown.signature);
        };
        for proof in [None, Some(&proof())] {
            let bare = encode_routed_msg1(0xA11CE, proof);
            assert!(decode_membership(&bare, Carrier::RoutedMsg1).is_none());
            let payload = with_membership(bare, Carrier::RoutedMsg1, Some(&shown));
            same(decode_membership(&payload, Carrier::RoutedMsg1));
            let msg1 = decode_routed_msg1(&payload).expect("msg1");
            assert_eq!((msg1.node_id, msg1.proof.as_ref()), (0xA11CE, proof));
            for cut in 1..=shown.cert.to_bytes().len() + 64 {
                let short = &payload[..payload.len() - cut];
                assert!(decode_membership(short, Carrier::RoutedMsg1).is_none());
            }
        }
        let payload = with_membership(vec![LOCAL_FLAGS], Carrier::Other, Some(&shown));
        same(decode_membership(&payload, Carrier::Other));
        assert_eq!(decode_refusal(&payload), None);
    }

    /// The one refusal that another way to the node may get past.
    #[test]
    fn a_refusal_for_room_is_told_apart() {
        let refused = |r: Refusal| {
            crate::error::AdapterError::SessionRefused(format!("node 0x1 refused: {r}"))
        };
        assert!(refused(Refusal::Full).is_refused_for_room());
        assert!(!refused(Refusal::UnprovenNode).is_refused_for_room());
    }

    #[test]
    fn a_refusal_round_trips() {
        for refusal in [
            Refusal::NoProof,
            Refusal::OtherOrganization,
            Refusal::NotTheMember,
            Refusal::NotCurrent,
            Refusal::UnprovenNode,
            Refusal::Full,
            Refusal::OtherTime,
        ] {
            assert_eq!(decode_refusal(&encode_refusal(refusal)), Some(refusal));
        }
        assert_eq!(decode_refusal(&[]), None);
        assert_eq!(decode_refusal(&[LOCAL_FLAGS]), None);
        let later = [LOCAL_FLAGS | FLAG_REFUSED, 99];
        assert_eq!(decode_refusal(&later), Some(Refusal::NoProof));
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
                proof: None,
                restart: None,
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

    fn restart() -> RestartProof {
        RestartProof {
            entity: [0x5A; 32],
            incarnation: 7,
            signed_at: None,
            signature: [0xC3; 64],
        }
    }

    /// Dated or not, a membership is still found behind it.
    #[test]
    fn a_restart_proof_carries_its_date_and_is_good_for_minutes() {
        let dated = RestartProof {
            signed_at: Some(10_000),
            ..restart()
        };
        let shown = membership();
        for restart in [restart(), dated] {
            let bare = encode_routed_msg1_with(1, Some(&proof()), Some(&restart));
            let payload = with_membership(bare, Carrier::RoutedMsg1, Some(&shown));
            let read = decode_routed_msg1(&payload).unwrap();
            assert_eq!(read.restart, Some(restart));
            let membership = decode_membership(&payload, Carrier::RoutedMsg1);
            assert_eq!(membership.unwrap().signature, shown.signature);
        }
        let cut = encode_routed_msg1_with(1, None, Some(&dated));
        assert!(decode_routed_msg1(&cut[..cut.len() - 1]).is_err());
        assert!(dated.is_recent(9_700) && dated.is_recent(10_300));
        assert!(!dated.is_recent(9_699) && !dated.is_recent(10_301));
        assert!(!restart().is_recent(0));
    }

    /// RECONNECTION_LATENCY_PLAN slice 3: the restart proof rides after any
    /// incumbency proof, with or without one.
    #[test]
    fn a_routed_msg1_round_trips_with_a_restart_proof() {
        for incumbency in [None, Some(proof())] {
            let msg = decode_routed_msg1(&encode_routed_msg1_with(
                0xA11CE,
                incumbency.as_ref(),
                Some(&restart()),
            ))
            .unwrap();
            assert_eq!(msg.proof, incumbency);
            assert_eq!(msg.restart, Some(restart()));
            assert!(msg.flags.is_some_and(|f| f & FLAG_RESTART != 0));
            assert!(msg.answers_probe());
        }
        assert_eq!(
            decode_routed_msg1(&encode_routed_msg1(1, None))
                .unwrap()
                .restart,
            None
        );
    }

    #[test]
    fn a_truncated_restart_proof_is_refused() {
        let full = encode_routed_msg1_with(1, Some(&proof()), Some(&restart()));
        let start = 9 + PROOF_SIZE;
        for cut in start..full.len() {
            assert_eq!(
                decode_routed_msg1(&full[..cut]),
                Err(Msg1PayloadError::TruncatedRestart(cut)),
                "{cut}-byte payload"
            );
        }
    }

    /// A receiver from before the restart proof reads what it knew and
    /// ignores the rest: the incumbency proof still decodes at its offset.
    /// (Simulated by decoding with the restart bit masked off, which is
    /// exactly the old decoder's view of the flags.)
    #[test]
    fn a_receiver_without_restart_proofs_still_reads_the_incumbency_proof() {
        let mut bytes = encode_routed_msg1_with(1, Some(&proof()), Some(&restart()));
        bytes[8] &= !FLAG_RESTART;
        let msg = decode_routed_msg1(&bytes).unwrap();
        assert_eq!(msg.proof, Some(proof()));
        assert_eq!(msg.restart, None);
    }

    #[test]
    fn the_restart_message_binds_the_responder_node_and_incarnation() {
        let base = restart_proof_message(&[1; 32], 2, 3, None);
        assert_ne!(base, restart_proof_message(&[9; 32], 2, 3, None));
        assert_ne!(base, restart_proof_message(&[1; 32], 9, 3, None));
        assert_ne!(base, restart_proof_message(&[1; 32], 2, 9, None));
        assert!(base.starts_with(RESTART_PROOF_DOMAIN));
    }

    /// Slice 4: a msg2 carries the responder's identity after its flags; an
    /// old initiator still reads the flags; a cut-short identity reads as
    /// none rather than failing the handshake.
    #[test]
    fn a_msg2_round_trips_its_identity_and_stays_readable_by_old_initiators() {
        let id = Msg2Identity {
            entity: [0x11; 32],
            signature: [0x22; 64],
        };
        let bytes = encode_msg2(Some(&id));
        let (flags, identity) = decode_msg2(&bytes);
        assert!(answers_probe(flags));
        assert_eq!(identity, Some(id));
        assert_eq!(decode_flags(&bytes), Some(LOCAL_FLAGS | FLAG_IDENTITY));
        assert_eq!(decode_msg2(&encode_msg2(None)), (Some(LOCAL_FLAGS), None));
        for cut in 1..bytes.len() {
            assert_eq!(decode_msg2(&bytes[..cut]).1, None, "{cut}-byte msg2");
        }
        assert_eq!(decode_msg2(&[]), (None, None));
    }

    #[test]
    fn the_msg2_identity_binds_the_ephemeral_and_the_node() {
        let base = msg2_identity_message(&[1; 32], 2);
        assert_ne!(base, msg2_identity_message(&[3; 32], 2));
        assert_ne!(base, msg2_identity_message(&[1; 32], 3));
        assert!(base.starts_with(MSG2_IDENTITY_DOMAIN));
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
