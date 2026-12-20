//! Who may hand a daemon to this node.
//!
//! A migration's target knows neither its source nor its orchestrator before
//! the first chunk of the snapshot arrives. It used to believe whoever sent
//! that chunk. The source now signs the snapshot with the daemon's own key,
//! and names the orchestrator and the target in what it signs. So only a node
//! that holds the daemon can produce a snapshot of it, and only the
//! orchestrator it chose can deliver that, to the one target.

use super::migration::MigrationError;
use super::orchestrator::MigrationMessage;
use crate::adapter::net::identity::{EntityId, EntityKeypair};

/// Keeps this signature from being taken for any other the key has made.
const DOMAIN: &[u8] = b"net-migration-snapshot-v1";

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
}

impl SnapshotProof {
    /// Its size on the wire.
    pub const SIZE: usize = 32 + 32 + 64;

    /// What is signed. The target is in it so that it cannot hand the snapshot
    /// on to another, and the orchestrator so that nobody else can deliver it.
    fn transcript(
        entity_id: &EntityId,
        digest: &[u8; 32],
        seq_through: u64,
        total_chunks: u32,
        target_node: u64,
        orchestrator_node: u64,
    ) -> Vec<u8> {
        let mut out = DOMAIN.to_vec();
        out.extend_from_slice(entity_id.as_bytes());
        out.extend_from_slice(digest);
        out.extend_from_slice(&seq_through.to_le_bytes());
        out.extend_from_slice(&total_chunks.to_le_bytes());
        out.extend_from_slice(&target_node.to_le_bytes());
        out.extend_from_slice(&orchestrator_node.to_le_bytes());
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
        let transcript = Self::transcript(
            &entity_id,
            &digest,
            seq_through,
            total_chunks,
            target_node,
            orchestrator_node,
        );
        let signature = keypair
            .try_sign(&transcript)
            .map_err(|e| MigrationError::StateFailed(format!("snapshot not signed: {e}")))?
            .to_bytes();
        let signed = Self {
            entity_id,
            digest,
            signature,
        };
        for chunk in chunks {
            if let MigrationMessage::SnapshotReady { proof, .. } = chunk {
                *proof = Some(signed.clone());
            }
        }
        Ok(())
    }

    /// Whether the daemon `daemon_origin` signed a snapshot of this shape for
    /// `target_node`, to be delivered by `orchestrator_node`. Whether it is
    /// the snapshot that arrives, [`Self::covers`] tells in the end.
    pub fn is_valid(
        &self,
        daemon_origin: u64,
        seq_through: u64,
        total_chunks: u32,
        target_node: u64,
        orchestrator_node: u64,
    ) -> bool {
        let transcript = Self::transcript(
            &self.entity_id,
            &self.digest,
            seq_through,
            total_chunks,
            target_node,
            orchestrator_node,
        );
        self.entity_id.origin_hash() == daemon_origin
            && self
                .entity_id
                .verify_bytes(&transcript, &self.signature)
                .is_ok()
    }

    /// Whether `snapshot` is what was signed.
    pub fn covers(&self, snapshot: &[u8]) -> bool {
        *blake3::hash(snapshot).as_bytes() == self.digest
    }

    /// Encode to [`Self::SIZE`] bytes.
    pub fn to_bytes(&self) -> [u8; Self::SIZE] {
        let mut out = [0; Self::SIZE];
        out[..32].copy_from_slice(self.entity_id.as_bytes());
        out[32..64].copy_from_slice(&self.digest);
        out[64..].copy_from_slice(&self.signature);
        out
    }

    /// Decode what [`Self::to_bytes`] wrote.
    pub fn from_bytes(bytes: &[u8; Self::SIZE]) -> Self {
        let (mut entity_id, mut digest, mut signature) = ([0; 32], [0; 32], [0; 64]);
        entity_id.copy_from_slice(&bytes[..32]);
        digest.copy_from_slice(&bytes[32..64]);
        signature.copy_from_slice(&bytes[64..]);
        Self {
            entity_id: EntityId::from_bytes(entity_id),
            digest,
            signature,
        }
    }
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
        SnapshotProof::sign(&mut chunks, &keypair, TARGET, ORCHESTRATOR).unwrap();
        let proof = proof_of(&chunks[0]).unwrap();
        for chunk in &chunks {
            let encoded = wire::encode(chunk).unwrap();
            assert!(encoded.len() <= wire::MAX_MIGRATION_MESSAGE_BYTES);
            let decoded = wire::decode(&encoded).unwrap();
            assert_eq!(proof_of(&decoded).as_ref(), Some(&proof), "on every chunk");
            // What an older node reads of it, and sends.
            let old = wire::decode(&encoded[..encoded.len() - SnapshotProof::SIZE]).unwrap();
            assert_eq!(proof_of(&old), None);
        }

        assert!(proof.covers(&snapshot) && !proof.covers(&snapshot[1..]));
        assert!(proof.is_valid(origin, 5, 3, TARGET, ORCHESTRATOR));
        assert!(!proof.is_valid(origin + 1, 5, 3, TARGET, ORCHESTRATOR));
        assert!(!proof.is_valid(origin, 6, 3, TARGET, ORCHESTRATOR));
        assert!(!proof.is_valid(origin, 5, 4, TARGET, ORCHESTRATOR));
        assert!(!proof.is_valid(origin, 5, 3, 9, ORCHESTRATOR));
        assert!(!proof.is_valid(origin, 5, 3, TARGET, 9));
        // Another key's signature under this daemon's name, and the reverse.
        let mut other = chunks.clone();
        SnapshotProof::sign(&mut other, &EntityKeypair::generate(), TARGET, ORCHESTRATOR).unwrap();
        let other = proof_of(&other[0]).unwrap();
        assert!(!other.is_valid(origin, 5, 3, TARGET, ORCHESTRATOR));
        let renamed = SnapshotProof {
            entity_id: proof.entity_id.clone(),
            ..other
        };
        assert!(!renamed.is_valid(origin, 5, 3, TARGET, ORCHESTRATOR));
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
