// SPDX-License-Identifier: MIT OR Apache-2.0
//! Who may have a session with a node that belongs to an organization.
//!
//! The mesh key (PSK) is shared by everyone on a mesh and cannot be taken
//! back from one of them. So a node that belongs to an organization asks for
//! more: each side of a handshake shows a membership certificate, with a
//! signature by the member it names, and the other side checks it before
//! there is a session. A member that was expelled is refused here, under this
//! identity and under any other it makes up, and an open session ends when
//! its certificate is revoked or expires.
//!
//! A node without an organization has nothing to check and takes part as
//! before. `docs/ORGANIZATIONS.md` has the rules for operators.

use std::sync::Arc;

use arc_swap::{ArcSwap, ArcSwapOption};
use dashmap::DashMap;

use super::behavior::org::{current_timestamp, OrgId, OrgMembershipCert};
use super::behavior::org_authority::NodeAuthority;
use super::behavior::org_revocation::OrgRevocationStore;
use super::handshake_payload::{MembershipProof, Refusal};
use super::identity::EntityKeypair;

/// Whose sessions a node accepts, and whom it connects to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SessionMembership {
    /// Current members of this node's organization, and of `partners`. A node
    /// without an organization accepts anyone who has the mesh key.
    Members {
        /// Other organizations whose members may connect. An organization
        /// costs nothing to create, so an unlisted one is refused.
        partners: Vec<OrgId>,
    },
    /// Anyone who has the mesh key. A member that is expelled
    /// can still connect; only its protected calls are refused.
    Anyone,
}

impl Default for SessionMembership {
    fn default() -> Self {
        Self::Members {
            partners: Vec::new(),
        }
    }
}

/// A session that was accepted on a certificate.
struct Admitted {
    session_id: u64,
    cert: OrgMembershipCert,
}

/// The check, shared by the node and its receive loop.
pub(super) struct MembershipGate {
    policy: ArcSwap<SessionMembership>,
    authority: Arc<ArcSwapOption<NodeAuthority>>,
    revocation: Arc<ArcSwapOption<OrgRevocationStore>>,
    identity: Arc<EntityKeypair>,
    /// Shown by a node that no organization has adopted.
    credential: ArcSwapOption<OrgMembershipCert>,
    /// By node id.
    admitted: DashMap<u64, Admitted>,
}

impl MembershipGate {
    pub(super) fn new(
        policy: SessionMembership,
        authority: Arc<ArcSwapOption<NodeAuthority>>,
        revocation: Arc<ArcSwapOption<OrgRevocationStore>>,
        identity: Arc<EntityKeypair>,
    ) -> Self {
        Self {
            policy: ArcSwap::from_pointee(policy),
            authority,
            revocation,
            identity,
            credential: ArcSwapOption::empty(),
            admitted: DashMap::new(),
        }
    }

    pub(super) fn policy(&self) -> Arc<SessionMembership> {
        self.policy.load_full()
    }

    pub(super) fn set_policy(&self, policy: SessionMembership) {
        self.policy.store(Arc::new(policy));
    }

    pub(super) fn set_credential(&self, cert: OrgMembershipCert) {
        self.credential.store(Some(Arc::new(cert)));
    }

    /// This node's certificate with a signature over `message`, if it is a
    /// member.
    pub(super) fn proof(&self, message: &[u8]) -> Option<MembershipProof> {
        let cert = match self.authority.load_full() {
            Some(authority) => authority.config.owner_cert.clone(),
            None => OrgMembershipCert::clone(&*self.credential.load_full()?),
        };
        let signature = self.identity.try_sign(message).ok()?.to_bytes();
        Some(MembershipProof { cert, signature })
    }

    /// Whether node `peer` may have a session. `None`: this node does not ask.
    pub(super) fn check(
        &self,
        peer: u64,
        proof: Option<&MembershipProof>,
        message: &[u8],
    ) -> Result<Option<OrgMembershipCert>, Refusal> {
        let SessionMembership::Members { partners } = &**self.policy.load() else {
            return Ok(None);
        };
        let Some(authority) = self.authority.load_full() else {
            return Ok(None);
        };
        let MembershipProof { cert, signature } = proof.ok_or(Refusal::NoProof)?;
        if cert.org_id != authority.owner_org() && !partners.contains(&cert.org_id) {
            return Err(Refusal::OtherOrganization);
        }
        if cert.member.node_id() != peer || cert.member.verify_bytes(message, signature).is_err() {
            return Err(Refusal::NotTheMember);
        }
        self.stands(cert)?;
        Ok(Some(cert.clone()))
    }

    /// Whether `cert` is signed, in its time, and not revoked.
    fn stands(&self, cert: &OrgMembershipCert) -> Result<(), Refusal> {
        let skew = self
            .authority
            .load_full()
            .map_or(0, |authority| authority.config.verification_skew_secs);
        cert.is_valid_with_skew(skew)
            .map_err(|_| Refusal::NotCurrent)?;
        match self.is_revoked(cert) {
            true => Err(Refusal::NotCurrent),
            false => Ok(()),
        }
    }

    fn is_revoked(&self, cert: &OrgMembershipCert) -> bool {
        self.revocation
            .load_full()
            .is_some_and(|store| cert.generation < store.floor_for(&cert.org_id, &cert.member))
    }

    /// Remember what an installed session was accepted on. `false`: it has
    /// been revoked since the check, and the session must end. A revocation
    /// after this finds the session in [`Self::ended`].
    #[must_use]
    pub(super) fn admit(
        &self,
        peer: u64,
        session_id: u64,
        cert: Option<OrgMembershipCert>,
    ) -> bool {
        let Some(cert) = cert else {
            self.admitted.remove(&peer);
            return true;
        };
        let admitted = Admitted {
            session_id,
            cert: cert.clone(),
        };
        self.admitted.insert(peer, admitted);
        !self.is_revoked(&cert)
    }

    /// The sessions, by node id, whose certificate no longer holds.
    pub(super) fn ended(&self) -> Vec<(u64, u64)> {
        if matches!(**self.policy.load(), SessionMembership::Anyone) {
            return Vec::new();
        }
        let now = current_timestamp();
        let skew = self
            .authority
            .load_full()
            .map_or(0, |authority| authority.config.verification_skew_secs);
        self.admitted
            .iter()
            .filter(|entry| {
                let cert = &entry.value().cert;
                now >= cert.not_after.saturating_add(skew) || self.is_revoked(cert)
            })
            .map(|entry| (*entry.key(), entry.value().session_id))
            .collect()
    }

    pub(super) fn forget(&self, peer: u64, session_id: u64) {
        self.admitted
            .remove_if(&peer, |_, admitted| admitted.session_id == session_id);
    }

    /// The certificate that `peer`'s session `session_id` was accepted on.
    pub(super) fn certificate(&self, peer: u64, session_id: u64) -> Option<OrgMembershipCert> {
        let admitted = self.admitted.get(&peer)?;
        (admitted.session_id == session_id).then(|| admitted.cert.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::super::behavior::org::OrgKeypair;
    use super::*;

    fn gate(org: &OrgKeypair) -> (MembershipGate, tempfile::TempDir) {
        let dir = tempfile::tempdir().expect("dir");
        let identity = EntityKeypair::generate();
        let entity = identity.entity_id().clone();
        let cert = OrgMembershipCert::try_issue(org, entity.clone(), 1, 60).expect("cert");
        let path = dir.path().join("authority");
        let authority = NodeAuthority::adopt(&path, cert, &entity, 0, None).expect("adopt");
        let gate = MembershipGate::new(
            SessionMembership::default(),
            Arc::new(ArcSwapOption::from_pointee(authority)),
            Arc::default(),
            Arc::new(identity),
        );
        (gate, dir)
    }

    /// A certificate is public, so showing one is not enough.
    #[test]
    fn a_certificate_counts_only_from_the_member_it_names() {
        let org = OrgKeypair::generate();
        let (gate, _dir) = gate(&org);
        let (member, thief) = (EntityKeypair::generate(), EntityKeypair::generate());
        let entity = member.entity_id().clone();
        let cert = OrgMembershipCert::try_issue(&org, entity, 1, 60).expect("cert");
        let shown = |by: &EntityKeypair, message: &[u8]| MembershipProof {
            cert: cert.clone(),
            signature: by.sign(message).to_bytes(),
        };
        let check = |peer: &EntityKeypair, proof: &MembershipProof| {
            gate.check(peer.entity_id().node_id(), Some(proof), b"this handshake")
                .map(|cert| cert.is_some())
        };
        assert_eq!(check(&member, &shown(&member, b"this handshake")), Ok(true));
        let refused = Err(Refusal::NotTheMember);
        assert_eq!(check(&thief, &shown(&thief, b"this handshake")), refused);
        assert_eq!(check(&member, &shown(&thief, b"this handshake")), refused);
        // Overheard elsewhere.
        assert_eq!(check(&member, &shown(&member, b"another one")), refused);
        assert_eq!(check(&thief, &shown(&member, b"this handshake")), refused);
    }

    #[test]
    fn a_certificate_signed_by_someone_else_is_refused() {
        let org = OrgKeypair::generate();
        let (gate, _dir) = gate(&org);
        let member = EntityKeypair::generate();
        let entity = member.entity_id().clone();
        let forger = OrgKeypair::generate();
        let mut cert = OrgMembershipCert::try_issue(&forger, entity, 1, 60).expect("cert");
        cert.org_id = org.org_id();
        let signature = member.sign(b"m").to_bytes();
        let proof = MembershipProof { cert, signature };
        let checked = gate.check(member.entity_id().node_id(), Some(&proof), b"m");
        assert_eq!(checked.err(), Some(Refusal::NotCurrent));
    }
}
