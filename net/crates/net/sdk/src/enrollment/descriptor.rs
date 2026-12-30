// SPDX-License-Identifier: MIT OR Apache-2.0
//! Signed descriptor of an **open mesh**: everything a node needs to join it.
//!
//! An open mesh admits anyone, so its join material is public. A
//! [`MeshDescriptor`] carries the mesh PSK in the clear, the hubs to attach to
//! and the organization that certifies them, under one signature by the mesh
//! root key. The PSK names the network and authenticates nobody. Never put the
//! PSK of a private mesh in a descriptor.
//!
//! A descriptor is only worth its root. [`MeshDescriptor::open`] checks it
//! against a root key the joiner already has, and refuses an expired one.
//! [`MeshDescriptor::inspect`] checks integrity only and is for display.
//! [`MeshDescriptor::check_succeeds`] keeps a refreshed descriptor from rolling
//! a joiner back to an earlier one.

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use net::adapter::net::behavior::org::OrgId;
use net::adapter::net::traversal::blind_relay::registration_id;

use super::invite::{
    check_trust_domain_name, put_opt_endpoint, take_opt_endpoint, EnrollmentEndpoint, InviteError,
    RelayLocator,
};
use super::{fingerprint, Reader};
use crate::bootstrap_credential::{Psk, TrustDomainId};
use crate::identity::{EntityId, Identity};

/// Prefix of the text form: `netmesh-open_<base64url descriptor>`. Distinct
/// from the bearer `netmesh-join_` token, because this one is not a secret.
pub const DESCRIPTOR_PREFIX: &str = "netmesh-open_";
/// Maximum canonical descriptor size in bytes (before base64).
pub const MAX_DESCRIPTOR_BYTES: usize = 8 * 1024;
/// Maximum number of hubs in one descriptor.
pub const MAX_HUBS: usize = 8;

const MAGIC: [u8; 4] = *b"NMD1";
const SIGNATURE_DOMAIN: &[u8] = b"net-mesh open mesh descriptor v1";

/// Why a descriptor was refused.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum DescriptorError {
    /// Structural decode failure.
    #[error("malformed mesh descriptor: {0}")]
    Malformed(&'static str),
    /// Encoded form exceeds [`MAX_DESCRIPTOR_BYTES`].
    #[error("mesh descriptor is too large")]
    TooLarge,
    /// The mesh name is empty, too long or has disallowed characters.
    #[error("invalid mesh name")]
    Name,
    /// The hub list is empty, too long, repeats a hub, or one has no address.
    #[error("invalid hub list: {0}")]
    Hubs(&'static str),
    /// The signature does not verify against the embedded root.
    #[error("mesh descriptor signature is invalid")]
    BadSignature,
    /// Signed by a root other than the pinned one.
    #[error("mesh descriptor is signed by {presented}, not by the pinned root {pinned}")]
    WrongRoot {
        /// Fingerprint of the root that signed it.
        presented: String,
        /// Fingerprint of the root the joiner trusts.
        pinned: String,
    },
    /// The descriptor is past its not-after time.
    #[error("mesh descriptor expired at unix {not_after}")]
    Expired {
        /// Unix seconds.
        not_after: u64,
    },
    /// Older than the descriptor already held.
    #[error("mesh descriptor serial {presented} is older than {held}, which is already held")]
    Rollback {
        /// Serial of the refused descriptor.
        presented: u64,
        /// Serial already held.
        held: u64,
    },
    /// Two different descriptors carry one serial.
    #[error("mesh descriptor serial {0} was already used for different contents")]
    SerialReused(u64),
}

impl From<InviteError> for DescriptorError {
    fn from(e: InviteError) -> Self {
        match e {
            InviteError::Malformed(what) | InviteError::Endpoint(what) => Self::Malformed(what),
            InviteError::TrustDomainName => Self::Name,
            _ => Self::Malformed("invalid field"),
        }
    }
}

/// One hub to attach to. At least one of `endpoint` and `relay` is set; the
/// direct endpoint is tried first. The session authenticates `noise_pubkey` on
/// either path, so neither the name nor the relay is trusted.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HubContact {
    /// The hub's identity.
    pub entity: EntityId,
    /// The hub's mesh Noise static public key.
    pub noise_pubkey: [u8; 32],
    /// Direct UDP `host:port`; a DNS name is resolved when attaching.
    pub endpoint: Option<EnrollmentEndpoint>,
    /// Blind relay the hub is registered with.
    pub relay: Option<EnrollmentEndpoint>,
}

impl HubContact {
    /// The hub's routing node id.
    pub fn node_id(&self) -> u64 {
        self.entity.node_id()
    }

    /// The hub's locator on its relay, if it has one.
    pub fn relay_locator(&self) -> Option<RelayLocator> {
        self.relay.as_ref().map(|endpoint| RelayLocator {
            endpoint: endpoint.clone(),
            registration: registration_id(&self.entity),
        })
    }
}

/// What [`MeshDescriptor::sign`] signs.
#[derive(Clone, Debug)]
pub struct DescriptorSpec {
    /// Mesh name (`[A-Za-z0-9._-]`, at most 64), e.g. `public`.
    pub name: String,
    /// The mesh PSK. **It becomes public.**
    pub psk: Psk,
    /// Hubs in order of preference.
    pub hubs: Vec<HubContact>,
    /// Organization that certifies the hubs. A node that belongs to an
    /// organization lists it as a partner, or it refuses them.
    pub hub_org: Option<OrgId>,
    /// Increases with every descriptor of this mesh.
    pub serial: u64,
    /// Unix seconds after which a joiner refuses it.
    pub not_after: u64,
}

/// A descriptor whose signature verified against the root it names.
#[derive(Clone, PartialEq, Eq)]
pub struct MeshDescriptor {
    root: EntityId,
    name: String,
    psk: Psk,
    hubs: Vec<HubContact>,
    hub_org: Option<OrgId>,
    serial: u64,
    not_after: u64,
    /// Canonical signed bytes, signature included.
    bytes: Vec<u8>,
}

impl core::fmt::Debug for MeshDescriptor {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("MeshDescriptor")
            .field("root", &fingerprint(&self.root))
            .field("name", &self.name)
            .field("trust_domain", &self.trust_domain())
            .field("hubs", &self.hubs)
            .field("serial", &self.serial)
            .field("not_after", &self.not_after)
            .finish()
    }
}

impl MeshDescriptor {
    /// Sign a descriptor with the mesh root key.
    pub fn sign(root: &Identity, spec: DescriptorSpec) -> Result<Self, DescriptorError> {
        check_trust_domain_name(&spec.name)?;
        check_hubs(&spec.hubs)?;
        let mut body = Vec::new();
        body.extend_from_slice(&MAGIC);
        body.extend_from_slice(root.entity_id().as_bytes());
        super::push_lp(&mut body, spec.name.as_bytes());
        body.extend_from_slice(spec.psk.expose_bytes());
        // Bounded by MAX_HUBS.
        body.push(spec.hubs.len() as u8);
        for hub in &spec.hubs {
            body.extend_from_slice(hub.entity.as_bytes());
            body.extend_from_slice(&hub.noise_pubkey);
            put_opt_endpoint(&mut body, hub.endpoint.as_ref());
            put_opt_endpoint(&mut body, hub.relay.as_ref());
        }
        match &spec.hub_org {
            Some(org) => {
                body.push(1);
                body.extend_from_slice(&org.0);
            }
            None => body.push(0),
        }
        body.extend_from_slice(&spec.serial.to_le_bytes());
        body.extend_from_slice(&spec.not_after.to_le_bytes());
        let signature = root.sign(&signing_message(&body));
        body.extend_from_slice(&signature);
        if body.len() > MAX_DESCRIPTOR_BYTES {
            return Err(DescriptorError::TooLarge);
        }
        Ok(Self {
            root: root.entity_id().clone(),
            name: spec.name,
            psk: spec.psk,
            hubs: spec.hubs,
            hub_org: spec.hub_org,
            serial: spec.serial,
            not_after: spec.not_after,
            bytes: body,
        })
    }

    /// Parse the text form for a joiner that trusts `root`: refuses a
    /// descriptor by any other root, and one that expired before `now`.
    pub fn open(text: &str, root: &EntityId, now: u64) -> Result<Self, DescriptorError> {
        let descriptor = Self::inspect(text)?;
        descriptor.check(root, now)?;
        Ok(descriptor)
    }

    /// The checks of [`Self::open`] on a descriptor that is already parsed.
    pub fn check(&self, root: &EntityId, now: u64) -> Result<(), DescriptorError> {
        if self.root != *root {
            return Err(DescriptorError::WrongRoot {
                presented: fingerprint(&self.root),
                pinned: fingerprint(root),
            });
        }
        if now >= self.not_after {
            return Err(DescriptorError::Expired {
                not_after: self.not_after,
            });
        }
        Ok(())
    }

    /// Parse the text form and check it against the root it names itself.
    /// That proves integrity and nothing about who made it: use
    /// [`Self::open`] to join.
    pub fn inspect(text: &str) -> Result<Self, DescriptorError> {
        let body = text
            .trim()
            .strip_prefix(DESCRIPTOR_PREFIX)
            .ok_or(DescriptorError::Malformed("missing netmesh-open_ prefix"))?;
        // base64 expands 3 bytes to 4 characters; refuse before decoding.
        if body.len() > MAX_DESCRIPTOR_BYTES.div_ceil(3) * 4 {
            return Err(DescriptorError::TooLarge);
        }
        let bytes = URL_SAFE_NO_PAD
            .decode(body)
            .map_err(|_| DescriptorError::Malformed("invalid base64"))?;
        Self::from_bytes(&bytes)
    }

    pub(super) fn from_bytes(bytes: &[u8]) -> Result<Self, DescriptorError> {
        const TRUNCATED: DescriptorError = DescriptorError::Malformed("truncated");
        let body_len = bytes.len().checked_sub(64).ok_or(TRUNCATED)?;
        let (body, sig) = bytes.split_at(body_len);
        let mut r = Reader::new(body);
        if r.take_arr::<4>() != Some(MAGIC) {
            return Err(DescriptorError::Malformed("bad magic or version"));
        }
        let root = EntityId::from_bytes(r.take_arr().ok_or(TRUNCATED)?);
        let mut signature = [0u8; 64];
        signature.copy_from_slice(sig);
        root.verify_bytes(&signing_message(body), &signature)
            .map_err(|_| DescriptorError::BadSignature)?;
        let name = r
            .take_lp_string()
            .ok_or(DescriptorError::Malformed("bad mesh name"))?;
        check_trust_domain_name(&name)?;
        let psk = Psk::new(r.take_arr().ok_or(TRUNCATED)?);
        let count = r.take_arr::<1>().ok_or(TRUNCATED)?[0] as usize;
        if count > MAX_HUBS {
            return Err(DescriptorError::Hubs("too many"));
        }
        let mut hubs = Vec::with_capacity(count);
        for _ in 0..count {
            hubs.push(HubContact {
                entity: EntityId::from_bytes(r.take_arr().ok_or(TRUNCATED)?),
                noise_pubkey: r.take_arr().ok_or(TRUNCATED)?,
                endpoint: take_opt_endpoint(&mut r)?,
                relay: take_opt_endpoint(&mut r)?,
            });
        }
        check_hubs(&hubs)?;
        let hub_org = match r.take_arr::<1>().ok_or(TRUNCATED)?[0] {
            0 => None,
            1 => Some(OrgId(r.take_arr().ok_or(TRUNCATED)?)),
            _ => return Err(DescriptorError::Malformed("bad hub organization flag")),
        };
        let serial = r.take_u64().ok_or(TRUNCATED)?;
        let not_after = r.take_u64().ok_or(TRUNCATED)?;
        if !r.done() {
            return Err(DescriptorError::Malformed("trailing bytes"));
        }
        Ok(Self {
            root,
            name,
            psk,
            hubs,
            hub_org,
            serial,
            not_after,
            bytes: bytes.to_vec(),
        })
    }

    /// Whether this descriptor may replace `held`: same root, same mesh name
    /// and a serial that is not lower. The same serial has to be the same
    /// descriptor. The PSK may change; that moves the mesh to a new key.
    pub fn check_succeeds(&self, held: &Self) -> Result<(), DescriptorError> {
        if self.root != held.root {
            return Err(DescriptorError::WrongRoot {
                presented: fingerprint(&self.root),
                pinned: fingerprint(&held.root),
            });
        }
        if self.name != held.name {
            return Err(DescriptorError::Name);
        }
        if self.serial < held.serial {
            return Err(DescriptorError::Rollback {
                presented: self.serial,
                held: held.serial,
            });
        }
        if self.serial == held.serial && self.bytes != held.bytes {
            return Err(DescriptorError::SerialReused(self.serial));
        }
        Ok(())
    }

    /// The text form, `netmesh-open_<base64url>`. Public: safe to print,
    /// commit and serve.
    pub fn encode(&self) -> String {
        let mut s = String::from(DESCRIPTOR_PREFIX);
        s.push_str(&URL_SAFE_NO_PAD.encode(&self.bytes));
        s
    }

    /// Canonical signed bytes, for [`Self::from_bytes`].
    pub(super) fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }

    /// The root that signed it.
    pub fn root(&self) -> &EntityId {
        &self.root
    }

    /// The mesh name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The mesh PSK, which is public.
    pub fn psk(&self) -> &Psk {
        &self.psk
    }

    /// The id of the trust domain the PSK defines.
    pub fn trust_domain(&self) -> TrustDomainId {
        self.psk.trust_domain()
    }

    /// Hubs in order of preference; never empty.
    pub fn hubs(&self) -> &[HubContact] {
        &self.hubs
    }

    /// The organization that certifies the hubs.
    pub fn hub_org(&self) -> Option<OrgId> {
        self.hub_org
    }

    /// Increases with every descriptor of this mesh.
    pub fn serial(&self) -> u64 {
        self.serial
    }

    /// Unix seconds after which a joiner refuses it.
    pub fn not_after(&self) -> u64 {
        self.not_after
    }
}

fn check_hubs(hubs: &[HubContact]) -> Result<(), DescriptorError> {
    if hubs.is_empty() {
        return Err(DescriptorError::Hubs("empty"));
    }
    if hubs.len() > MAX_HUBS {
        return Err(DescriptorError::Hubs("too many"));
    }
    for (i, hub) in hubs.iter().enumerate() {
        if hub.endpoint.is_none() && hub.relay.is_none() {
            return Err(DescriptorError::Hubs("a hub has no address and no relay"));
        }
        if hubs[..i].iter().any(|h| h.entity == hub.entity) {
            return Err(DescriptorError::Hubs("a hub is listed twice"));
        }
    }
    Ok(())
}

fn signing_message(body: &[u8]) -> Vec<u8> {
    let mut m = Vec::with_capacity(SIGNATURE_DOMAIN.len() + body.len());
    m.extend_from_slice(SIGNATURE_DOMAIN);
    m.extend_from_slice(body);
    m
}
