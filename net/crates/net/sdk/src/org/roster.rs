// SPDX-License-Identifier: MIT OR Apache-2.0
//! The roster of a serverless forward: which identities it may host.
//!
//! A forward holds the keys of every deployment it hosts, so a copy of its state
//! is a copy of all of them. The organization root therefore signs the list, keeps
//! its own copy, and gets with every list the bundle that ends everybody on it
//! ([`ForwardRoster::issue`] returns both, so that neither is made without the
//! other). Applying the bundle needs no root key, which is offline when a forward
//! has to be killed.
//!
//! `docs/internal/plans/SERVERLESS_CONTRACT_V1.md` §7 has the format.

use std::collections::{BTreeMap, BTreeSet};

use net::adapter::net::identity::{EntityId, EntityKeypair};
use serde::{Deserialize, Serialize};

use super::types::{OrgId, OrgKeypair, OrgMembershipCert, OrgRevocationBundle};

const DOMAIN: &[u8] = b"net-org-forward-roster-v1";
const VERSION: u32 = 1;
/// The most identities on a roster.
pub const MAX_FORWARD_IDENTITIES: usize = 256;
/// How long a hosted identity's certificate may be valid, unless the organization
/// sets another limit: 30 days.
pub const DEFAULT_MAX_FORWARD_CERT_SECS: u64 = 30 * 24 * 60 * 60;

/// What a hosted identity is for.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ForwardRole {
    /// One deployment.
    Deployment,
    /// Everybody who calls with a bearer token. It never serves.
    Shared,
}

/// One identity that a forward may host.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ForwardIdentity {
    /// The deployment's label.
    pub label: String,
    /// The identity, 64 hex digits.
    #[serde(with = "hex_entity")]
    pub entity: EntityId,
    /// The generation that its certificate has.
    pub generation: u32,
    /// What it is for.
    pub role: ForwardRole,
}

/// Why a roster was not issued or is not accepted.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ForwardRosterError {
    /// An entity or a label is on it twice, or there are two shared identities.
    Duplicate(String),
    /// Too many identities.
    TooMany,
    /// A label that is not 1 to 63 of `a-z 0-9 -`.
    Label(String),
    /// A generation that no floor can be above.
    Generation(String),
    /// No certificate could be short enough.
    Lifetime,
    /// Another format version.
    Version(u32),
    /// The organization did not sign this.
    Signature,
    /// The revocation bundle could not be made.
    Bundle(String),
}

impl std::fmt::Display for ForwardRosterError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Duplicate(what) => write!(f, "{what} is on the roster twice"),
            Self::TooMany => write!(f, "more than {MAX_FORWARD_IDENTITIES} identities"),
            Self::Label(label) => write!(f, "'{label}' is not a label (1 to 63 of a-z 0-9 -)"),
            Self::Generation(label) => write!(f, "the generation of '{label}' cannot be revoked"),
            Self::Lifetime => write!(f, "a certificate has to be allowed a second at least"),
            Self::Version(version) => write!(f, "unsupported roster version {version}"),
            Self::Signature => write!(f, "the organization did not sign this roster"),
            Self::Bundle(why) => write!(f, "kill bundle: {why}"),
        }
    }
}

impl std::error::Error for ForwardRosterError {}

/// Why a certificate may not be hosted under a roster.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ForwardCertRefusal {
    /// The identity is not on the roster.
    NotListed,
    /// The certificate is from another organization.
    Organization,
    /// The certificate has another generation than the roster says.
    Generation {
        /// On the roster.
        listed: u32,
        /// On the certificate.
        certificate: u32,
    },
    /// The certificate is valid for longer than the organization allows.
    TooLong {
        /// Allowed, in seconds.
        allowed: u64,
        /// The certificate's, in seconds.
        certificate: u64,
    },
}

impl std::fmt::Display for ForwardCertRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotListed => write!(f, "not on the roster"),
            Self::Organization => write!(f, "the certificate is from another organization"),
            Self::Generation {
                listed,
                certificate,
            } => write!(
                f,
                "the certificate has generation {certificate}, the roster says {listed}"
            ),
            Self::TooLong {
                allowed,
                certificate,
            } => write!(
                f,
                "the certificate is valid for {certificate} s, the roster allows {allowed} s"
            ),
        }
    }
}

/// The identities that one forward may host, signed by the organization root.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ForwardRoster {
    version: u32,
    organization: OrgId,
    #[serde(with = "hex_bytes")]
    forward: [u8; 32],
    serial: u64,
    max_certificate_seconds: u64,
    identities: Vec<ForwardIdentity>,
    #[serde(with = "hex_bytes")]
    signature: [u8; 64],
}

impl ForwardRoster {
    /// Sign a roster for the forward with the delivery key `forward`, together with
    /// the bundle that revokes everybody on it. A forward takes a `serial` only if it
    /// has not seen a higher one.
    ///
    /// `previous` is the bundle of the last roster. The new one revokes everybody that
    /// it does, too: who is not on the roster any more is still in every older copy of
    /// the forward's state.
    pub fn issue(
        org: &OrgKeypair,
        forward: [u8; 32],
        serial: u64,
        max_certificate_seconds: u64,
        mut identities: Vec<ForwardIdentity>,
        previous: Option<&OrgRevocationBundle>,
    ) -> Result<(Self, OrgRevocationBundle), ForwardRosterError> {
        if max_certificate_seconds == 0 {
            return Err(ForwardRosterError::Lifetime);
        }
        identities.sort_by(|a, b| a.entity.as_bytes().cmp(b.entity.as_bytes()));
        let mut roster = Self {
            version: VERSION,
            organization: org.org_id(),
            forward,
            serial,
            max_certificate_seconds,
            identities,
            signature: [0; 64],
        };
        roster.check_entries()?;
        let mut floors = BTreeMap::new();
        if let Some(previous) = previous {
            previous
                .verify()
                .map_err(|e| ForwardRosterError::Bundle(format!("the previous one: {e}")))?;
            if previous.org_id != org.org_id() {
                let why = "the previous one is from another organization";
                return Err(ForwardRosterError::Bundle(why.into()));
            }
            floors.extend(previous.floors().iter().cloned());
        }
        for identity in &roster.identities {
            let floor = identity
                .generation
                .checked_add(1)
                .ok_or_else(|| ForwardRosterError::Generation(identity.label.clone()))?;
            let highest = floors.entry(identity.entity.clone()).or_insert(floor);
            *highest = floor.max(*highest);
        }
        let kill = OrgRevocationBundle::try_issue(org, &floors)
            .map_err(|e| ForwardRosterError::Bundle(e.to_string()))?;
        // The root key is an Ed25519 key like an entity's.
        let signer = EntityKeypair::from_bytes(*org.secret_bytes());
        roster.signature = signer.sign(&roster.transcript()).to_bytes();
        Ok((roster, kill))
    }

    fn check_entries(&self) -> Result<(), ForwardRosterError> {
        if self.version != VERSION {
            return Err(ForwardRosterError::Version(self.version));
        }
        if self.identities.len() > MAX_FORWARD_IDENTITIES {
            return Err(ForwardRosterError::TooMany);
        }
        let (mut labels, mut shared) = (BTreeSet::new(), false);
        for pair in self.identities.windows(2) {
            if pair[0].entity.as_bytes() >= pair[1].entity.as_bytes() {
                let entity = super::error::hex32(pair[1].entity.as_bytes());
                return Err(ForwardRosterError::Duplicate(entity));
            }
        }
        for identity in &self.identities {
            if !is_label(&identity.label) {
                return Err(ForwardRosterError::Label(identity.label.clone()));
            }
            let second =
                identity.role == ForwardRole::Shared && std::mem::replace(&mut shared, true);
            if second || !labels.insert(&identity.label) {
                return Err(ForwardRosterError::Duplicate(identity.label.clone()));
            }
        }
        Ok(())
    }

    fn transcript(&self) -> Vec<u8> {
        let mut out = DOMAIN.to_vec();
        let mut field = |bytes: &[u8]| super::floors::push_lp(&mut out, bytes);
        field(self.organization.as_bytes());
        field(&self.forward);
        field(&self.serial.to_le_bytes());
        field(&self.max_certificate_seconds.to_le_bytes());
        field(&(self.identities.len() as u64).to_le_bytes());
        for identity in &self.identities {
            field(identity.entity.as_bytes());
            field(&u64::from(identity.generation).to_le_bytes());
            field(&[match identity.role {
                ForwardRole::Deployment => 0,
                ForwardRole::Shared => 1,
            }]);
            field(identity.label.as_bytes());
        }
        out
    }

    /// Check its form and that the organization it names signed it. The caller checks
    /// that it is the right organization and the right forward.
    pub fn verify(&self) -> Result<(), ForwardRosterError> {
        self.check_entries()?;
        EntityId::from_bytes(*self.organization.as_bytes())
            .verify_bytes(&self.transcript(), &self.signature)
            .map_err(|_| ForwardRosterError::Signature)
    }

    /// The organization that signed.
    pub fn organization(&self) -> OrgId {
        self.organization
    }

    /// The forward it is for.
    pub fn forward(&self) -> &[u8; 32] {
        &self.forward
    }

    /// Which roster of that forward this is.
    pub fn serial(&self) -> u64 {
        self.serial
    }

    /// The longest that a certificate may be valid, in seconds.
    pub fn max_certificate_seconds(&self) -> u64 {
        self.max_certificate_seconds
    }

    /// Everybody on it.
    pub fn identities(&self) -> &[ForwardIdentity] {
        &self.identities
    }

    /// Who on it is not revoked by `bundle`: nobody, if that is its kill bundle or a
    /// later one.
    pub fn not_ended_by(&self, bundle: &OrgRevocationBundle) -> Vec<&ForwardIdentity> {
        let ended = |identity: &ForwardIdentity| {
            bundle.org_id == self.organization
                && bundle
                    .floors()
                    .iter()
                    .any(|(who, floor)| *who == identity.entity && *floor > identity.generation)
        };
        self.identities.iter().filter(|i| !ended(i)).collect()
    }

    /// Whether the holder of `certificate` may be hosted. Whether the certificate is
    /// good otherwise is for the node to say that installs it.
    pub fn check_certificate(
        &self,
        certificate: &OrgMembershipCert,
    ) -> Result<&ForwardIdentity, ForwardCertRefusal> {
        let identity = self
            .identities
            .iter()
            .find(|i| i.entity == certificate.member)
            .ok_or(ForwardCertRefusal::NotListed)?;
        if certificate.org_id != self.organization {
            return Err(ForwardCertRefusal::Organization);
        }
        if certificate.generation != identity.generation {
            return Err(ForwardCertRefusal::Generation {
                listed: identity.generation,
                certificate: certificate.generation,
            });
        }
        let lifetime = certificate.not_after.saturating_sub(certificate.not_before);
        if lifetime > self.max_certificate_seconds {
            return Err(ForwardCertRefusal::TooLong {
                allowed: self.max_certificate_seconds,
                certificate: lifetime,
            });
        }
        Ok(identity)
    }
}

fn is_label(text: &str) -> bool {
    let plain = |b: u8| b.is_ascii_lowercase() || b.is_ascii_digit();
    let bytes = text.as_bytes();
    bytes.len() <= 63
        && bytes.first().copied().is_some_and(plain)
        && bytes.last().copied().is_some_and(plain)
        && bytes.iter().all(|b| plain(*b) || *b == b'-')
}

/// Lower-case hex digits. This crate has no dependency for them.
mod hex_bytes {
    use serde::{de::Error, Deserialize, Deserializer, Serializer};

    pub fn serialize<const N: usize, S: Serializer>(v: &[u8; N], s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&v.iter().map(|b| format!("{b:02x}")).collect::<String>())
    }

    pub fn deserialize<'de, const N: usize, D: Deserializer<'de>>(
        d: D,
    ) -> Result<[u8; N], D::Error> {
        let digit = |b: u8| match b {
            b'0'..=b'9' => Some(b - b'0'),
            b'a'..=b'f' => Some(b - b'a' + 10),
            _ => None,
        };
        let text = String::deserialize(d)?;
        let bytes: Option<Vec<u8>> = text
            .as_bytes()
            .chunks(2)
            .map(|pair| Some(digit(*pair.first()?)? << 4 | digit(*pair.get(1)?)?))
            .collect();
        bytes
            .and_then(|b| b.try_into().ok())
            .ok_or_else(|| D::Error::custom(format!("expected {} lower-case hex digits", 2 * N)))
    }
}

mod hex_entity {
    use super::{hex_bytes, EntityId};
    use serde::{Deserializer, Serializer};

    pub fn serialize<S: Serializer>(v: &EntityId, s: S) -> Result<S::Ok, S::Error> {
        hex_bytes::serialize(v.as_bytes(), s)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<EntityId, D::Error> {
        hex_bytes::deserialize(d).map(EntityId::from_bytes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn identity(seed: u8, label: &str, role: ForwardRole) -> ForwardIdentity {
        ForwardIdentity {
            label: label.into(),
            entity: EntityKeypair::from_bytes([seed; 32]).entity_id().clone(),
            generation: u32::from(seed),
            role,
        }
    }

    fn org() -> OrgKeypair {
        OrgKeypair::from_bytes([9; 32])
    }

    fn issue(
        identities: Vec<ForwardIdentity>,
    ) -> Result<(ForwardRoster, OrgRevocationBundle), ForwardRosterError> {
        ForwardRoster::issue(&org(), [7; 32], 3, 1000, identities, None)
    }

    #[test]
    fn a_later_bundle_ends_those_who_were_taken_off_the_roster() {
        use ForwardRole::Deployment;
        let (old, kept) = (
            identity(1, "old", Deployment),
            identity(2, "kept", Deployment),
        );
        let (first, kill) = issue(vec![old.clone(), kept.clone()]).unwrap();
        let next = |previous| {
            let list = vec![kept.clone(), identity(3, "new", Deployment)];
            ForwardRoster::issue(&org(), [7; 32], 4, 1000, list, previous)
        };
        let (_, forgets) = next(None).unwrap();
        assert_eq!(first.not_ended_by(&forgets), [&old]);
        let (second, later) = next(Some(&kill)).unwrap();
        assert!(first.not_ended_by(&later).is_empty() && second.not_ended_by(&later).is_empty());
        assert_eq!(second.not_ended_by(&kill).len(), 1);

        // One that was revoked further than its certificate says stays so.
        let far = BTreeMap::from([(kept.entity.clone(), 9)]);
        let far = OrgRevocationBundle::try_issue(&org(), &far).unwrap();
        let (_, later) = next(Some(&far)).unwrap();
        let floor = later.floors().iter().find(|(who, _)| *who == kept.entity);
        assert_eq!(floor.unwrap().1, 9);

        let other = OrgKeypair::from_bytes([8; 32]);
        let foreign = OrgRevocationBundle::try_issue(&other, &BTreeMap::new()).unwrap();
        assert!(matches!(
            next(Some(&foreign)),
            Err(ForwardRosterError::Bundle(_))
        ));
        assert_eq!(second.not_ended_by(&foreign).len(), 2);
        let none = ForwardRoster::issue(&org(), [7; 32], 3, 0, vec![], None);
        assert_eq!(none.unwrap_err(), ForwardRosterError::Lifetime);
    }

    #[test]
    fn a_roster_comes_with_the_bundle_that_ends_everybody_on_it() {
        let listed = vec![
            identity(1, "orders", ForwardRole::Deployment),
            identity(2, "shared", ForwardRole::Shared),
        ];
        let (roster, kill) = issue(listed.clone()).unwrap();
        roster.verify().unwrap();
        kill.verify().unwrap();
        assert_eq!(kill.floors().len(), listed.len());
        for who in &listed {
            let floor = kill.floors().iter().find(|(e, _)| *e == who.entity);
            assert_eq!(floor.unwrap().1, who.generation + 1);
        }
        let text = serde_json::to_string(&roster).unwrap();
        let read: ForwardRoster = serde_json::from_str(&text).unwrap();
        assert_eq!(read, roster);
        read.verify().unwrap();
    }

    #[test]
    fn every_part_is_signed() {
        let (good, _) = issue(vec![identity(1, "orders", ForwardRole::Deployment)]).unwrap();
        let edits: [&dyn Fn(&mut ForwardRoster); 8] = [
            &|r| r.forward[0] ^= 1,
            &|r| r.serial += 1,
            &|r| r.max_certificate_seconds += 1,
            &|r| r.identities.clear(),
            &|r| r.identities[0].generation += 1,
            &|r| r.identities[0].role = ForwardRole::Shared,
            &|r| r.identities[0].label = "billing".into(),
            &|r| r.organization = OrgKeypair::from_bytes([8; 32]).org_id(),
        ];
        for (i, edit) in edits.iter().enumerate() {
            let mut roster = good.clone();
            edit(&mut roster);
            assert_eq!(roster.verify(), Err(ForwardRosterError::Signature), "{i}");
        }
    }

    #[test]
    fn nobody_is_on_it_twice_and_one_identity_is_shared() {
        use ForwardRole::*;
        let twice = [
            vec![identity(1, "a", Deployment), identity(1, "b", Deployment)],
            vec![identity(1, "a", Deployment), identity(2, "a", Deployment)],
            vec![identity(1, "a", Shared), identity(2, "b", Shared)],
        ];
        for list in twice {
            assert!(matches!(issue(list), Err(ForwardRosterError::Duplicate(_))));
        }
        let bad = issue(vec![identity(1, "../x", Deployment)]);
        assert!(matches!(bad, Err(ForwardRosterError::Label(_))));
        let mut last = identity(1, "a", Deployment);
        last.generation = u32::MAX;
        assert!(matches!(
            issue(vec![last]),
            Err(ForwardRosterError::Generation(_))
        ));
    }

    #[test]
    fn a_certificate_has_to_be_the_listed_one_and_short() {
        let who = identity(1, "orders", ForwardRole::Deployment);
        let (roster, _) = issue(vec![who.clone()]).unwrap();
        let cert = |org: &OrgKeypair, seed: u8, generation, secs| {
            let entity = identity(seed, "x", ForwardRole::Deployment).entity;
            OrgMembershipCert::try_issue(org, entity, generation, secs).unwrap()
        };
        assert_eq!(
            roster.check_certificate(&cert(&org(), 1, 1, 1000)),
            Ok(&who)
        );
        use ForwardCertRefusal::*;
        let refused = |cert| roster.check_certificate(&cert).unwrap_err();
        assert_eq!(refused(cert(&org(), 2, 1, 1000)), NotListed);
        assert_eq!(
            refused(cert(&OrgKeypair::generate(), 1, 1, 1000)),
            Organization
        );
        assert!(matches!(
            refused(cert(&org(), 1, 2, 1000)),
            Generation { .. }
        ));
        assert!(matches!(refused(cert(&org(), 1, 1, 1001)), TooLong { .. }));
    }
}
