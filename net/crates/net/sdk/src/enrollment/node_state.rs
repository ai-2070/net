// SPDX-License-Identifier: MIT OR Apache-2.0
//! The state directory of a node on this machine, as `net-mesh` keeps it.
//!
//! [`NodeSecrets`] holds what makes a node the same one after a restart. The
//! CLI and [`super::local`] read and write the same files, so a node made by
//! one is the node the other opens. The state of one node has one owner:
//! [`acquire`] takes its exclusive lock.

use std::path::{Path, PathBuf};

use net::adapter::net::behavior::enrollment_storage::{EnrollmentStorage, StorageError};

use crate::identity::Identity;

/// Where [`NodeSecrets`] are kept, under a node's state directory.
pub const NODE_SUBDIR: &str = "node";
/// A node's adopted organization authority, under its state directory.
pub const AUTHORITY_SUBDIR: &str = "authority";

const MAGIC: [u8; 4] = *b"NMUP";
const VERSION: u16 = 3;
const CHECKSUM_CONTEXT: &str = "net-mesh up node secrets v1";

/// Node state failures. None carries secret bytes.
#[derive(Debug, thiserror::Error)]
pub enum NodeStateError {
    /// Protected storage failed; `Busy` when another process owns the node.
    #[error(transparent)]
    Storage(#[from] StorageError),
    /// Persisted state failed integrity or validation, and is left as it is.
    #[error("node state is corrupt or from an unsupported version; refusing to replace it")]
    Corrupt,
    /// The state directory could not be made or looked at.
    #[error("{0}")]
    Io(#[from] std::io::Error),
    /// The operating system gave no random bytes.
    #[error("operating-system CSPRNG unavailable")]
    Random,
    /// The profile cannot name a directory.
    #[error("profile name is not usable as a directory name; name a state directory")]
    Profile,
    /// This platform has no place for a user's data.
    #[error("no platform data directory is available; name a state directory")]
    NoDataDir,
}

/// The state directory of `profile`'s own node.
pub fn state_dir(profile: &str) -> Result<PathBuf, NodeStateError> {
    let allowed = |b: u8| b.is_ascii_alphanumeric() || b"._-".contains(&b);
    if profile.is_empty() || profile.starts_with('.') || !profile.bytes().all(allowed) {
        return Err(NodeStateError::Profile);
    }
    let data = dirs::data_local_dir().ok_or(NodeStateError::NoDataDir)?;
    Ok(data.join("net-mesh").join("nodes").join(profile))
}

/// The durable record that a node left its organization, beside `authority` (its
/// [`AUTHORITY_SUBDIR`]). The authority files stay for an authorized rejoin.
pub fn org_left_marker(authority: &Path) -> PathBuf {
    authority.with_extension("left")
}

fn random<const N: usize>() -> Result<[u8; N], NodeStateError> {
    let mut bytes = [0u8; N];
    getrandom::fill(&mut bytes).map_err(|_| NodeStateError::Random)?;
    Ok(bytes)
}

/// Overwrite `bytes` in a way the compiler may not leave out.
fn scrub(bytes: &mut [u8]) {
    for byte in bytes.iter_mut() {
        // SAFETY: `byte` is a valid, aligned, uniquely borrowed `u8`.
        unsafe { std::ptr::write_volatile(byte, 0) };
    }
    std::sync::atomic::compiler_fence(std::sync::atomic::Ordering::SeqCst);
}

/// Encoded secrets, scrubbed on drop.
pub struct EncodedSecrets(Vec<u8>);

impl EncodedSecrets {
    /// The snapshot to store.
    pub fn as_slice(&self) -> &[u8] {
        &self.0
    }
}

impl Drop for EncodedSecrets {
    fn drop(&mut self) {
        scrub(&mut self.0);
    }
}

/// What a node keeps between runs. Scrubbed on drop.
pub struct NodeSecrets {
    /// Seed of the node identity.
    pub seed: [u8; 32],
    /// Key of the private mesh the node is on, if it has one of its own.
    pub psk: Option<[u8; 32]>,
    /// Enrollment issuer seed made for the node, distinct from its identity.
    pub issuer: Option<[u8; 32]>,
    /// Enrollment port chosen on the first start, and kept.
    pub enroll_port: Option<u16>,
    /// The node's Noise static private key. Invites and bundles pin its public
    /// half, so a fresh one per start would strand every node enrolled here.
    /// `None` only in state from before it was kept.
    pub noise: Option<[u8; 32]>,
}

impl core::fmt::Debug for NodeSecrets {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.write_str("NodeSecrets(..)")
    }
}

impl Drop for NodeSecrets {
    fn drop(&mut self) {
        scrub(&mut self.seed);
        for secret in [&mut self.psk, &mut self.issuer, &mut self.noise] {
            if let Some(secret) = secret.as_mut() {
                scrub(secret);
            }
        }
    }
}

// v3: MAGIC | u16 3 | seed[32] | u8 has_psk [32] | u8 has_issuer [32] |
//     u16 enroll_port (0 = none) | u8 has_noise [32] | blake3 checksum[32].
// v2 (still read): v3 without the Noise key.
// v1 (still read): MAGIC | u16 1 | seed[32] | u8 has_psk [32] | checksum[32].
impl NodeSecrets {
    /// The snapshot to store.
    pub fn encode(&self) -> EncodedSecrets {
        let mut out = Vec::with_capacity(4 + 2 + 32 + 33 + 33 + 2 + 33 + 32);
        out.extend_from_slice(&MAGIC);
        out.extend_from_slice(&VERSION.to_le_bytes());
        out.extend_from_slice(&self.seed);
        push_key(&mut out, &self.psk);
        push_key(&mut out, &self.issuer);
        out.extend_from_slice(&self.enroll_port.unwrap_or(0).to_le_bytes());
        push_key(&mut out, &self.noise);
        let sum = blake3::derive_key(CHECKSUM_CONTEXT, &out);
        out.extend_from_slice(&sum);
        EncodedSecrets(out)
    }

    /// Read a snapshot. An altered one is refused, not repaired.
    pub fn decode(bytes: &[u8]) -> Result<Self, NodeStateError> {
        Self::read(bytes).ok_or(NodeStateError::Corrupt)
    }

    fn read(bytes: &[u8]) -> Option<Self> {
        let (body, sum) = bytes.split_at(bytes.len().checked_sub(32)?);
        if blake3::derive_key(CHECKSUM_CONTEXT, body) != sum {
            return None;
        }
        let mut r = super::Reader::new(body);
        if r.take_arr::<4>()? != MAGIC {
            return None;
        }
        let version = r.take_u16()?;
        let mut secrets = Self {
            seed: r.take_arr()?,
            psk: None,
            issuer: None,
            enroll_port: None,
            noise: None,
        };
        secrets.psk = take_key(&mut r)?;
        match version {
            1 => {}
            2 | 3 => {
                secrets.issuer = take_key(&mut r)?;
                secrets.enroll_port = Some(r.take_u16()?).filter(|port| *port != 0);
                if version == 3 {
                    secrets.noise = take_key(&mut r)?;
                }
            }
            _ => return None,
        }
        r.done().then_some(secrets)
    }
}

fn push_key(out: &mut Vec<u8>, key: &Option<[u8; 32]>) {
    out.push(key.is_some().into());
    out.extend_from_slice(key.as_ref().map_or(&[], |k| &k[..]));
}

fn take_key(r: &mut super::Reader<'_>) -> Option<Option<[u8; 32]>> {
    match r.take_arr::<1>()?[0] {
        0 => Some(None),
        1 => r.take_arr().map(Some),
        _ => None,
    }
}

/// Open or initialize the node store in `dir`, taking its exclusive lock.
/// `generate_psk` commits a new mesh key with the first snapshot.
pub fn acquire(
    dir: &Path,
    generate_psk: bool,
) -> Result<(EnrollmentStorage, NodeSecrets), NodeStateError> {
    match std::fs::symlink_metadata(dir) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            let secrets = NodeSecrets {
                seed: random()?,
                psk: generate_psk.then(random).transpose()?,
                issuer: None,
                enroll_port: None,
                noise: Some(random()?),
            };
            let storage = EnrollmentStorage::create(dir, secrets.encode().as_slice())?;
            Ok((storage, secrets))
        }
        Err(e) => Err(e.into()),
        Ok(_) => {
            let storage = EnrollmentStorage::open(dir)?;
            let bytes = EncodedSecrets(storage.read()?);
            let secrets = NodeSecrets::decode(bytes.as_slice())?;
            Ok((storage, secrets))
        }
    }
}

/// The identity of the node of `state` and whether it has a mesh key of its
/// own, creating the identity on first use.
pub(super) fn identity(state: &Path) -> Result<(Identity, bool), NodeStateError> {
    std::fs::create_dir_all(state)?;
    let (_storage, secrets) = acquire(&state.join(NODE_SUBDIR), false)?;
    Ok((Identity::from_seed(secrets.seed), secrets.psk.is_some()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn node_state_v3_round_trips_and_v1_v2_state_still_reads() {
        let v3 = NodeSecrets {
            seed: [1; 32],
            psk: Some([2; 32]),
            issuer: Some([3; 32]),
            enroll_port: Some(7443),
            noise: Some([6; 32]),
        };
        let back = NodeSecrets::decode(v3.encode().as_slice()).unwrap();
        assert_eq!(
            (
                back.seed,
                back.psk,
                back.issuer,
                back.enroll_port,
                back.noise
            ),
            (
                [1; 32],
                Some([2; 32]),
                Some([3; 32]),
                Some(7443),
                Some([6; 32])
            )
        );

        // A v2 snapshot (before the Noise key was kept) still reads, keyless.
        let mut v2 = MAGIC.to_vec();
        v2.extend_from_slice(&2u16.to_le_bytes());
        v2.extend_from_slice(&[7; 32]);
        v2.push(0);
        v2.push(1);
        v2.extend_from_slice(&[8; 32]);
        v2.extend_from_slice(&9000u16.to_le_bytes());
        let sum = blake3::derive_key(CHECKSUM_CONTEXT, &v2);
        v2.extend_from_slice(&sum);
        let old = NodeSecrets::decode(&v2).unwrap();
        assert_eq!(
            (old.seed, old.psk, old.issuer, old.enroll_port, old.noise),
            ([7; 32], None, Some([8; 32]), Some(9000), None)
        );

        // A v1 snapshot (before enrollment fields existed) is still accepted.
        let mut v1 = MAGIC.to_vec();
        v1.extend_from_slice(&1u16.to_le_bytes());
        v1.extend_from_slice(&[4; 32]);
        v1.push(1);
        v1.extend_from_slice(&[5; 32]);
        let sum = blake3::derive_key(CHECKSUM_CONTEXT, &v1);
        v1.extend_from_slice(&sum);
        let old = NodeSecrets::decode(&v1).unwrap();
        assert_eq!(
            (old.seed, old.psk, old.issuer, old.enroll_port),
            ([4; 32], Some([5; 32]), None, None)
        );

        // Any altered byte is refused rather than repaired.
        let mut bad = v3.encode().as_slice().to_vec();
        bad[40] ^= 1;
        assert!(NodeSecrets::decode(&bad).is_err());
    }
}
