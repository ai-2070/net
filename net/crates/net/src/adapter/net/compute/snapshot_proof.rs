//! Who may hand a daemon to this node.
//!
//! A migration's target knows neither its source nor its orchestrator before
//! the first chunk of the snapshot arrives. It used to believe whoever sent
//! that chunk. The source now signs the snapshot with the daemon's own key,
//! and names the orchestrator and the target in what it signs. So only a node
//! that holds the daemon can produce a snapshot of it, and only the
//! orchestrator it chose can deliver that, to the one target.
//!
//! It also says when. Without that, whoever orchestrated an earlier migration
//! to a target could deliver that snapshot again whenever the target expected
//! the daemon once more. The date has a signature of its own, after the one
//! that version 0.50 reads, which does not look further.

use std::time::Duration;

use super::migration::MigrationError;
use super::orchestrator::MigrationMessage;
use crate::adapter::net::identity::{EntityId, EntityKeypair};

/// Keeps this signature from being taken for any other the key has made.
const DOMAIN: &[u8] = b"net-migration-snapshot-v1";

/// The same for the signature that covers the date.
const DATED_DOMAIN: &[u8] = b"net-migration-snapshot-v2";

/// How far the date of a snapshot may be from the target's clock, either way:
/// the time until its first chunk arrives, and the difference of the clocks.
pub const MAX_SNAPSHOT_AGE: Duration = Duration::from_secs(600);

/// When a snapshot was signed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotDate {
    /// Microseconds since the Unix epoch, by the source's clock.
    pub signed_at_us: u64,
    /// By the daemon's key, over all that `SnapshotProof::signature` covers
    /// and the date.
    pub signature: [u8; 64],
}

/// What a [`SnapshotProof`] proves of the snapshot it came with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProofCheck {
    /// Nothing: the daemon did not sign this, or not for this.
    Invalid,
    /// The daemon signed it, at a time unknown: version 0.50 did, or somebody
    /// took the date off.
    Undated,
    /// The daemon signed it then, in microseconds since the Unix epoch.
    SignedAt(u64),
}

/// A daemon's signature over a snapshot of it. Every chunk carries it, since
/// they may arrive in any order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotProof {
    /// The daemon. Its origin hash is the one in the message.
    pub entity_id: EntityId,
    /// BLAKE3 of the whole snapshot, which may be 64 MiB.
    pub digest: [u8; 32],
    /// By the daemon's key, over what `SnapshotProof::transcript` returns.
    pub signature: [u8; 64],
    /// When. `None` from a source that runs version 0.50.
    pub date: Option<SnapshotDate>,
}

impl SnapshotProof {
    /// Its size on the wire without a date.
    pub const UNDATED_SIZE: usize = 32 + 32 + 64;
    /// Its size on the wire.
    pub const SIZE: usize = Self::UNDATED_SIZE + 8 + 64;

    /// What is signed. The target is in it so that it cannot hand the snapshot
    /// on to another, and the orchestrator so that nobody else can deliver it.
    fn transcript(
        entity_id: &EntityId,
        digest: &[u8; 32],
        seq_through: u64,
        total_chunks: u32,
        target_node: u64,
        orchestrator_node: u64,
        signed_at_us: Option<u64>,
    ) -> Vec<u8> {
        let mut out = match signed_at_us {
            None => DOMAIN.to_vec(),
            Some(_) => DATED_DOMAIN.to_vec(),
        };
        out.extend_from_slice(entity_id.as_bytes());
        out.extend_from_slice(digest);
        out.extend_from_slice(&seq_through.to_le_bytes());
        out.extend_from_slice(&total_chunks.to_le_bytes());
        out.extend_from_slice(&target_node.to_le_bytes());
        out.extend_from_slice(&orchestrator_node.to_le_bytes());
        if let Some(at) = signed_at_us {
            out.extend_from_slice(&at.to_le_bytes());
        }
        out
    }

    /// Sign the snapshot that `chunks` are all of, in order.
    ///
    /// Does nothing for a daemon that runs without its private key: only a
    /// target that has named its orchestrator takes such a one.
    pub fn sign(
        chunks: &mut [MigrationMessage],
        keypair: &EntityKeypair,
        target_node: u64,
        orchestrator_node: u64,
    ) -> Result<(), MigrationError> {
        Self::sign_at(chunks, keypair, target_node, orchestrator_node, now_us())
    }

    /// [`Self::sign`] with a given date.
    pub(crate) fn sign_at(
        chunks: &mut [MigrationMessage],
        keypair: &EntityKeypair,
        target_node: u64,
        orchestrator_node: u64,
        signed_at_us: u64,
    ) -> Result<(), MigrationError> {
        if keypair.is_read_only() {
            return Ok(());
        }
        let mut hasher = blake3::Hasher::new();
        let mut covered = None;
        for chunk in chunks.iter() {
            if let MigrationMessage::SnapshotReady {
                snapshot_bytes,
                seq_through,
                total_chunks,
                ..
            } = chunk
            {
                hasher.update(snapshot_bytes);
                covered = Some((*seq_through, *total_chunks));
            }
        }
        let Some((seq_through, total_chunks)) = covered else {
            return Ok(());
        };
        let digest = *hasher.finalize().as_bytes();
        let entity_id = keypair.entity_id().clone();
        let sign = |date| {
            let transcript = Self::transcript(
                &entity_id,
                &digest,
                seq_through,
                total_chunks,
                target_node,
                orchestrator_node,
                date,
            );
            keypair
                .try_sign(&transcript)
                .map(|signature| signature.to_bytes())
                .map_err(|e| MigrationError::StateFailed(format!("snapshot not signed: {e}")))
        };
        let signature = sign(None)?;
        let date = Some(SnapshotDate {
            signed_at_us,
            signature: sign(Some(signed_at_us))?,
        });
        let signed = Self {
            entity_id,
            digest,
            signature,
            date,
        };
        for chunk in chunks {
            if let MigrationMessage::SnapshotReady { proof, .. } = chunk {
                *proof = Some(signed.clone());
            }
        }
        Ok(())
    }

    /// Whether the daemon `daemon_origin` signed a snapshot of this shape for
    /// `target_node`, to be delivered by `orchestrator_node`, and when. Whether
    /// it is the snapshot that arrives, [`Self::covers`] tells in the end.
    pub fn check(
        &self,
        daemon_origin: u64,
        seq_through: u64,
        total_chunks: u32,
        target_node: u64,
        orchestrator_node: u64,
    ) -> ProofCheck {
        let (signed_at_us, signature) = match &self.date {
            Some(date) => (Some(date.signed_at_us), &date.signature),
            None => (None, &self.signature),
        };
        let transcript = Self::transcript(
            &self.entity_id,
            &self.digest,
            seq_through,
            total_chunks,
            target_node,
            orchestrator_node,
            signed_at_us,
        );
        let signed = self.entity_id.origin_hash() == daemon_origin
            && self.entity_id.verify_bytes(&transcript, signature).is_ok();
        match signed_at_us {
            _ if !signed => ProofCheck::Invalid,
            Some(at) => ProofCheck::SignedAt(at),
            None => ProofCheck::Undated,
        }
    }

    /// Whether `snapshot` is what was signed.
    pub fn covers(&self, snapshot: &[u8]) -> bool {
        *blake3::hash(snapshot).as_bytes() == self.digest
    }

    /// Encode to [`Self::SIZE`] bytes, or [`Self::UNDATED_SIZE`] without a
    /// date.
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(Self::SIZE);
        out.extend_from_slice(self.entity_id.as_bytes());
        out.extend_from_slice(&self.digest);
        out.extend_from_slice(&self.signature);
        if let Some(date) = &self.date {
            out.extend_from_slice(&date.signed_at_us.to_le_bytes());
            out.extend_from_slice(&date.signature);
        }
        out
    }

    /// Decode what [`Self::to_bytes`] wrote. `None` if there is no whole proof.
    pub fn from_bytes(bytes: &[u8]) -> Option<Self> {
        let (entity_id, rest) = bytes.split_first_chunk()?;
        let (digest, rest) = rest.split_first_chunk()?;
        let (signature, rest) = rest.split_first_chunk()?;
        let date = rest.split_first_chunk().and_then(|(at, rest)| {
            Some(SnapshotDate {
                signed_at_us: u64::from_le_bytes(*at),
                signature: *rest.first_chunk()?,
            })
        });
        Some(Self {
            entity_id: EntityId::from_bytes(*entity_id),
            digest: *digest,
            signature: *signature,
            date,
        })
    }
}

/// The time, in microseconds since the Unix epoch.
pub(crate) fn now_us() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_micros() as u64)
}

#[cfg(test)]
mod tests {
    use super::super::orchestrator::{chunk_snapshot, wire};
    use super::*;

    const TARGET: u64 = 2;
    const ORCHESTRATOR: u64 = 3;

    fn proof_of(chunk: &MigrationMessage) -> Option<SnapshotProof> {
        match chunk {
            MigrationMessage::SnapshotReady { proof, .. } => proof.clone(),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn a_proof_holds_for_what_was_signed_and_nothing_else() {
        let keypair = EntityKeypair::generate();
        let origin = keypair.origin_hash();
        let snapshot = vec![7; 20_000];
        let mut chunks = chunk_snapshot(origin, snapshot.clone(), 5).unwrap();
        assert_eq!(chunks.len(), 3);
        SnapshotProof::sign_at(&mut chunks, &keypair, TARGET, ORCHESTRATOR, 77).unwrap();
        let proof = proof_of(&chunks[0]).unwrap();
        for chunk in &chunks {
            let encoded = wire::encode(chunk).unwrap();
            assert!(encoded.len() <= wire::MAX_MIGRATION_MESSAGE_BYTES);
            let decoded = wire::decode(&encoded).unwrap();
            assert_eq!(proof_of(&decoded).as_ref(), Some(&proof), "on every chunk");
            // What older nodes send.
            let unsigned = encoded.len() - SnapshotProof::SIZE;
            let old = wire::decode(&encoded[..unsigned]).unwrap();
            assert_eq!(proof_of(&old), None);
            let undated = &encoded[..unsigned + SnapshotProof::UNDATED_SIZE];
            let old = proof_of(&wire::decode(undated).unwrap()).unwrap();
            assert_eq!(old.date, None);
            let check = old.check(origin, 5, 3, TARGET, ORCHESTRATOR);
            assert_eq!(check, ProofCheck::Undated, "version 0.50 takes it");
        }

        assert!(proof.covers(&snapshot) && !proof.covers(&snapshot[1..]));
        let check = proof.check(origin, 5, 3, TARGET, ORCHESTRATOR);
        assert_eq!(check, ProofCheck::SignedAt(77));
        let mut later = proof.clone();
        later.date.as_mut().unwrap().signed_at_us += 1;
        let not_signed = |proof: &SnapshotProof, origin, seq, chunks, target, orchestrator| {
            let check = proof.check(origin, seq, chunks, target, orchestrator);
            assert_eq!(check, ProofCheck::Invalid);
        };
        not_signed(&later, origin, 5, 3, TARGET, ORCHESTRATOR);
        not_signed(&proof, origin + 1, 5, 3, TARGET, ORCHESTRATOR);
        not_signed(&proof, origin, 6, 3, TARGET, ORCHESTRATOR);
        not_signed(&proof, origin, 5, 4, TARGET, ORCHESTRATOR);
        not_signed(&proof, origin, 5, 3, 9, ORCHESTRATOR);
        not_signed(&proof, origin, 5, 3, TARGET, 9);
        // Another key's signature under this daemon's name, and the reverse.
        let mut other = chunks.clone();
        SnapshotProof::sign(&mut other, &EntityKeypair::generate(), TARGET, ORCHESTRATOR).unwrap();
        let other = proof_of(&other[0]).unwrap();
        not_signed(&other, origin, 5, 3, TARGET, ORCHESTRATOR);
        let renamed = SnapshotProof {
            entity_id: proof.entity_id.clone(),
            ..other
        };
        not_signed(&renamed, origin, 5, 3, TARGET, ORCHESTRATOR);
    }

    #[test]
    fn a_daemon_without_its_private_key_is_not_signed_for() {
        let keypair = EntityKeypair::generate();
        let public = EntityKeypair::public_only(keypair.entity_id().clone());
        let mut chunks = chunk_snapshot(keypair.origin_hash(), vec![1], 0).unwrap();
        SnapshotProof::sign(&mut chunks, &public, TARGET, ORCHESTRATOR).unwrap();
        assert_eq!(proof_of(&chunks[0]), None);
    }
}
