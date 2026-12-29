//! Slice 11 of `docs/internal/plans/CAPABILITY_ANNOUNCEMENT_FRAGMENTATION_DESIGN.md`:
//! the pure pieces of org-scoped capability announcements carried as signed
//! entry parts.
//!
//! The owner audience's capability set travels as parts of the stream
//! [`SCOPE_ORG_OWNER`], each part the sealed plaintext of one version-2
//! [`ScopedCapabilityAnnouncement`](super::org_scoped_ann::ScopedCapabilityAnnouncement)
//! (a *parts envelope*) on `0x0C04`. This
//! module holds what is checkable without the mesh:
//!
//! - [`check_org_part`]: the binding of a decrypted part to the envelope that
//!   carried it — scope exactly [`SCOPE_ORG_OWNER`], `entity_id` the
//!   envelope's provider, the part's own signature. A public part sealed into
//!   an envelope, or another member's part re-wrapped by a provider, is
//!   refused here.
//! - The **repair-answer frame** (`0x0C04` relay-frame version 2): a parts
//!   envelope resent in answer to a sealed `Want`, unicast and never
//!   forwarded.
//! - [`SealedOrgRepair`]: a `Want` or `NotHeld` for the owner stream, sealed
//!   under the owner audience key together with the asker's membership
//!   certificate, and signed by the asker (`0x0C06` message type `0x03`). A
//!   non-member can open none of it, and so learns neither what is asked nor
//!   that the asker is a member. Cleartext repair never names a scope but 0.

use net_wire::cap_part::{Part, SCOPE_ORG_OWNER};

use super::org::{OrgId, OrgMembershipCert};
use super::org_revocation::OrgRevocationState;
use super::org_scoped_ann::{
    open_descriptor, seal_descriptor, ScopedAnnouncementError, SCOPED_ANN_NONCE_SIZE,
};
use crate::adapter::net::identity::{EntityId, EntityKeypair};

/// `0x0C04` relay-frame version of a repair answer: `0x02 ‖ envelope`. Not
/// forwarded and not deduplicated by the relay gate; a pre-slice-11 node
/// refuses the version and drops it.
pub const REPAIR_ANSWER_FRAME_VERSION: u8 = 2;

/// `0x0C06` message type of a [`SealedOrgRepair`] (beside `Want` `0x01` and
/// `NotHeld` `0x02`). A pre-slice-11 node cannot decode it and drops it.
pub const SEALED_ORG_REPAIR_TAG: u8 = 0x03;

/// The [`SealedOrgRepair`] format version.
pub const SEALED_ORG_REPAIR_VERSION: u8 = 0x01;

/// Signing and associated-data domain of a [`SealedOrgRepair`].
pub const ORG_REPAIR_DOMAIN: &[u8] = b"net.cap.org-repair.v1";

/// How far a sealed repair's `issued_at` may be from the receiver's clock,
/// unless the receiver's authority allows for clocks further apart
/// (`verification_skew_secs`, at most 300 s). Bounds how long a captured request can be replayed, by the asker's own
/// session peer only (the request must come from the asker itself).
pub const ORG_REPAIR_MAX_SKEW_SECS: u64 = 60;

/// Fixed bytes of a sealed repair before its ciphertext:
/// `tag ‖ version ‖ asker ‖ issued_at ‖ nonce ‖ ct_len`.
const SEALED_PREFIX_LEN: usize = 1 + 1 + 32 + 8 + SCOPED_ANN_NONCE_SIZE + 2;

/// A sealed repair's signature length.
const SIGNATURE_LEN: usize = 64;

/// A repair-answer frame around one parts envelope.
pub fn encode_repair_answer_frame(envelope: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(1 + envelope.len());
    out.push(REPAIR_ANSWER_FRAME_VERSION);
    out.extend_from_slice(envelope);
    out
}

/// The envelope inside a repair-answer frame, or `None` if `bytes` is not one
/// (another frame version, or nothing after the version byte).
pub fn decode_repair_answer_frame(bytes: &[u8]) -> Option<&[u8]> {
    match bytes.split_first() {
        Some((&REPAIR_ANSWER_FRAME_VERSION, envelope)) if !envelope.is_empty() => Some(envelope),
        _ => None,
    }
}

/// Why a decrypted part is not taken from its envelope.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OrgPartRefusal {
    /// The plaintext is not a capability part.
    Undecodable,
    /// The part's (signed) scope is not [`SCOPE_ORG_OWNER`].
    WrongScope,
    /// The part is signed by someone other than the envelope's provider.
    WrongProvider,
    /// The part's own signature does not verify.
    BadSignature,
}

/// Decode the plaintext of a parts envelope from `provider` and check that it
/// is a part of `provider`'s owner stream: scope [`SCOPE_ORG_OWNER`], signed
/// under `provider`'s key. The envelope's own checks (outer signature, the
/// owner ingest authority, the AEAD) have run before this.
pub fn check_org_part<'a>(
    provider: &EntityId,
    plaintext: &'a [u8],
) -> Result<Part<'a>, OrgPartRefusal> {
    let part = Part::decode(plaintext).map_err(|_| OrgPartRefusal::Undecodable)?;
    if part.header.scope != SCOPE_ORG_OWNER {
        return Err(OrgPartRefusal::WrongScope);
    }
    if part.header.entity_id != provider.0 {
        return Err(OrgPartRefusal::WrongProvider);
    }
    provider
        .verify_bytes(&part.signing_message(), &part.signature())
        .map_err(|_| OrgPartRefusal::BadSignature)?;
    Ok(part)
}

/// Why a sealed repair is refused. None of these is answered, so a refusal
/// looks to the asker exactly like a peer that holds nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OrgRepairRefusal {
    /// Not a well-formed sealed repair.
    Malformed,
    /// The asker is not the session peer that delivered it: a sealed request
    /// is never relayed.
    NotSessionPeer,
    /// `issued_at` is further from now than [`ORG_REPAIR_MAX_SKEW_SECS`] and
    /// the authority's own tolerance.
    Stale,
    /// The asker's signature does not verify.
    BadSignature,
    /// It does not open under this node's owner audience key: the asker is
    /// not in this audience (or it was tampered with).
    NotAudience,
    /// The sealed certificate does not name the asker in this node's org.
    CertMismatch,
    /// The sealed certificate is not valid now (signature or window).
    CertInvalid,
    /// The sealed certificate is below its revocation floor.
    CertRevoked,
}

/// A parsed, not yet verified, sealed repair (see the module docs).
#[derive(Debug, Clone)]
pub struct SealedOrgRepair<'a> {
    asker: EntityId,
    issued_at: u64,
    nonce: [u8; SCOPED_ANN_NONCE_SIZE],
    ciphertext: &'a [u8],
    signed: &'a [u8],
    signature: [u8; SIGNATURE_LEN],
}

/// What an opened sealed repair says.
#[derive(Debug, Clone)]
pub struct OpenedOrgRepair {
    /// The asker, a current member of this node's org.
    pub asker: EntityId,
    /// The asker's membership certificate.
    pub cert: OrgMembershipCert,
    /// The repair message: a `Want` or `NotHeld` in the `0x0C06` codec.
    pub message: Vec<u8>,
}

fn repair_aad(asker: &EntityId, issued_at: u64) -> Vec<u8> {
    let mut aad = Vec::with_capacity(ORG_REPAIR_DOMAIN.len() + 32 + 8);
    aad.extend_from_slice(ORG_REPAIR_DOMAIN);
    aad.extend_from_slice(asker.as_bytes());
    aad.extend_from_slice(&issued_at.to_le_bytes());
    aad
}

/// Seal `message` (a `Want` or `NotHeld` in the `0x0C06` codec) for the owner
/// audience whose key is `discovery_key`, carrying `cert` (the asker's own
/// membership certificate) inside, signed by `asker` at `issued_at`.
pub fn seal_org_repair(
    asker: &EntityKeypair,
    cert: &OrgMembershipCert,
    discovery_key: &[u8; 32],
    issued_at: u64,
    message: &[u8],
) -> Result<Vec<u8>, ScopedAnnouncementError> {
    let asker_id = asker.entity_id().clone();
    let mut plaintext = cert.to_bytes();
    plaintext.extend_from_slice(message);
    let (nonce, ciphertext) =
        seal_descriptor(discovery_key, &repair_aad(&asker_id, issued_at), &plaintext)?;
    let ct_len =
        u16::try_from(ciphertext.len()).map_err(|_| ScopedAnnouncementError::InvalidFormat)?;
    let mut out = Vec::with_capacity(SEALED_PREFIX_LEN + ciphertext.len() + SIGNATURE_LEN);
    out.push(SEALED_ORG_REPAIR_TAG);
    out.push(SEALED_ORG_REPAIR_VERSION);
    out.extend_from_slice(asker_id.as_bytes());
    out.extend_from_slice(&issued_at.to_le_bytes());
    out.extend_from_slice(&nonce);
    out.extend_from_slice(&ct_len.to_le_bytes());
    out.extend_from_slice(&ciphertext);
    let mut signing = Vec::with_capacity(ORG_REPAIR_DOMAIN.len() + out.len());
    signing.extend_from_slice(ORG_REPAIR_DOMAIN);
    signing.extend_from_slice(&out);
    let signature = asker
        .try_sign(&signing)
        .map_err(|_| ScopedAnnouncementError::SigningUnavailable)?;
    out.extend_from_slice(&signature.to_bytes());
    Ok(out)
}

/// Whether `bytes` is a sealed repair (by its message type), so the `0x0C06`
/// handler routes it here instead of to the cleartext codec.
pub fn is_sealed_org_repair(bytes: &[u8]) -> bool {
    bytes.first() == Some(&SEALED_ORG_REPAIR_TAG)
}

impl<'a> SealedOrgRepair<'a> {
    /// Structural decode, no cryptography.
    #[expect(
        clippy::unwrap_used,
        reason = "every fixed-offset slice is length-checked before the infallible array conversion"
    )]
    pub fn parse(bytes: &'a [u8]) -> Result<Self, OrgRepairRefusal> {
        if bytes.len() < SEALED_PREFIX_LEN + SIGNATURE_LEN
            || bytes[0] != SEALED_ORG_REPAIR_TAG
            || bytes[1] != SEALED_ORG_REPAIR_VERSION
        {
            return Err(OrgRepairRefusal::Malformed);
        }
        let asker = EntityId::from_bytes(bytes[2..34].try_into().unwrap());
        let issued_at = u64::from_le_bytes(bytes[34..42].try_into().unwrap());
        let nonce: [u8; SCOPED_ANN_NONCE_SIZE] =
            bytes[42..42 + SCOPED_ANN_NONCE_SIZE].try_into().unwrap();
        let len_at = 42 + SCOPED_ANN_NONCE_SIZE;
        let ct_len = usize::from(u16::from_le_bytes(
            bytes[len_at..len_at + 2].try_into().unwrap(),
        ));
        if SEALED_PREFIX_LEN + ct_len + SIGNATURE_LEN != bytes.len() {
            return Err(OrgRepairRefusal::Malformed);
        }
        let ct_end = SEALED_PREFIX_LEN + ct_len;
        let mut signature = [0u8; SIGNATURE_LEN];
        signature.copy_from_slice(&bytes[ct_end..]);
        Ok(Self {
            asker,
            issued_at,
            nonce,
            ciphertext: &bytes[SEALED_PREFIX_LEN..ct_end],
            signed: &bytes[..ct_end],
            signature,
        })
    }

    /// The claimed asker (unverified until [`Self::open`]).
    pub fn asker(&self) -> &EntityId {
        &self.asker
    }

    /// The cheap checks, before any cryptography: the asker must be the
    /// session peer that delivered it, and `issued_at` must be fresh.
    /// `skew_secs` is the tolerance of this node's authority: a member whose
    /// announcements and calls it takes must be able to ask it for a part.
    pub fn check_binding(
        &self,
        from_node: u64,
        now_secs: u64,
        skew_secs: u64,
    ) -> Result<(), OrgRepairRefusal> {
        if from_node == 0 || self.asker.node_id() != from_node {
            return Err(OrgRepairRefusal::NotSessionPeer);
        }
        if self.issued_at.abs_diff(now_secs) > skew_secs.max(ORG_REPAIR_MAX_SKEW_SECS) {
            return Err(OrgRepairRefusal::Stale);
        }
        Ok(())
    }

    /// Verify and open: the asker's signature, the AEAD under this node's
    /// owner `discovery_key`, then the sealed certificate — it must name the
    /// asker as a member of `local_org`, be valid at `now_secs` (with
    /// `skew_secs`), and sit at or above its floor in `floors`.
    pub fn open(
        &self,
        discovery_key: &[u8; 32],
        local_org: &OrgId,
        floors: &OrgRevocationState,
        now_secs: u64,
        skew_secs: u64,
    ) -> Result<OpenedOrgRepair, OrgRepairRefusal> {
        let mut signing = Vec::with_capacity(ORG_REPAIR_DOMAIN.len() + self.signed.len());
        signing.extend_from_slice(ORG_REPAIR_DOMAIN);
        signing.extend_from_slice(self.signed);
        self.asker
            .verify_bytes(&signing, &self.signature)
            .map_err(|_| OrgRepairRefusal::BadSignature)?;
        let plaintext = open_descriptor(
            discovery_key,
            &self.nonce,
            &repair_aad(&self.asker, self.issued_at),
            self.ciphertext,
        )
        .map_err(|_| OrgRepairRefusal::NotAudience)?;
        if plaintext.len() < OrgMembershipCert::WIRE_SIZE {
            return Err(OrgRepairRefusal::Malformed);
        }
        let (cert_bytes, message) = plaintext.split_at(OrgMembershipCert::WIRE_SIZE);
        let cert =
            OrgMembershipCert::from_bytes(cert_bytes).map_err(|_| OrgRepairRefusal::Malformed)?;
        if cert.member != self.asker || &cert.org_id != local_org {
            return Err(OrgRepairRefusal::CertMismatch);
        }
        cert.is_valid_at_with_skew(now_secs, skew_secs)
            .map_err(|_| OrgRepairRefusal::CertInvalid)?;
        if cert.generation < floors.floor_for(local_org, &self.asker) {
            return Err(OrgRepairRefusal::CertRevoked);
        }
        Ok(OpenedOrgRepair {
            asker: self.asker.clone(),
            cert,
            message: message.to_vec(),
        })
    }
}

#[cfg(test)]
#[path = "org_scoped_parts_tests.rs"]
mod tests;
