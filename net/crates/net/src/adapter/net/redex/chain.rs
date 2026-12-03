//! The rolling chain digest over a RedEX log (BUG_AUDIT_2026_11_14
//! REPL-07).
//!
//! `H(e) = xxh3_64(H(prev) ‖ seq ‖ xxh3_64(payload))`, every integer
//! little-endian, with `H(prev)` for the first entry ever appended
//! being [`CHAIN_GENESIS`]. Two logs that hold the same payloads at the
//! same sequences have the same digest after every entry, whichever
//! node wrote them and whether a payload is stored inline or in the
//! heap segment. A single differing entry changes the digest of every
//! entry after it, so comparing the digests before one sequence
//! compares the two whole prefixes, which is the check replication
//! needs to find divergent logs (`replication_catchup.rs`).
//!
//! A file keeps one digest per retained entry plus the *anchor*: the
//! digest of everything below its first retained entry. Retention
//! moves the anchor forward; a persistent file stores it in a per-
//! generation sidecar ([`encode_anchor`]), since the evicted entries
//! it summarises can no longer be re-hashed. A file whose anchor is
//! unknown (a skip-ahead past entries it never held, or a persistent
//! file whose prefix was evicted before the sidecar existed) answers
//! every digest lookup with `None`, and replication then skips the
//! check rather than report a false divergence.

use xxhash_rust::xxh3::xxh3_64;

/// The digest before the first entry a log ever held (sequence 0).
pub(super) const CHAIN_GENESIS: u64 = 0;

/// One step of the chain: the digest after an entry at `seq` whose
/// payload hashes to `payload_hash`, given the digest before it.
#[inline]
pub(super) fn chain_step(prev: u64, seq: u64, payload_hash: u64) -> u64 {
    let mut buf = [0u8; 24];
    buf[0..8].copy_from_slice(&prev.to_le_bytes());
    buf[8..16].copy_from_slice(&seq.to_le_bytes());
    buf[16..24].copy_from_slice(&payload_hash.to_le_bytes());
    xxh3_64(&buf)
}

/// The chain digest of everything below `seq`, as a persistent file's
/// generation records it.
#[cfg(feature = "redex-disk")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct ChainAnchor {
    /// The first sequence the anchor precedes: the generation's first
    /// retained entry, or its allocation watermark when none survive.
    pub seq: u64,
    /// The digest of every entry below `seq`.
    pub digest: u64,
}

/// Encoded size of the anchor sidecar: `seq`, `digest`, and an xxh3 of
/// those 16 bytes, all u64 LE.
#[cfg(feature = "redex-disk")]
pub(super) const ANCHOR_SIDECAR_SIZE: usize = 24;

/// Encode a generation's anchor sidecar. The trailing checksum makes a
/// torn or garbage file read as absent rather than as a wrong anchor.
#[cfg(feature = "redex-disk")]
pub(super) fn encode_anchor(anchor: ChainAnchor) -> [u8; ANCHOR_SIDECAR_SIZE] {
    let mut buf = [0u8; ANCHOR_SIDECAR_SIZE];
    buf[0..8].copy_from_slice(&anchor.seq.to_le_bytes());
    buf[8..16].copy_from_slice(&anchor.digest.to_le_bytes());
    let checksum = xxh3_64(&buf[0..16]);
    buf[16..24].copy_from_slice(&checksum.to_le_bytes());
    buf
}

/// Decode an anchor sidecar, or `None` when it does not validate.
#[cfg(feature = "redex-disk")]
pub(super) fn decode_anchor(bytes: &[u8]) -> Option<ChainAnchor> {
    if bytes.len() != ANCHOR_SIDECAR_SIZE {
        return None;
    }
    let word =
        |i: usize| -> Option<u64> { Some(u64::from_le_bytes(bytes[i..i + 8].try_into().ok()?)) };
    if word(16)? != xxh3_64(&bytes[0..16]) {
        return None;
    }
    Some(ChainAnchor {
        seq: word(0)?,
        digest: word(8)?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_step_depends_on_every_input() {
        let base = chain_step(1, 2, 3);
        assert_ne!(base, chain_step(9, 2, 3));
        assert_ne!(base, chain_step(1, 9, 3));
        assert_ne!(base, chain_step(1, 2, 9));
        assert_eq!(base, chain_step(1, 2, 3));
    }

    #[cfg(feature = "redex-disk")]
    #[test]
    fn the_anchor_sidecar_round_trips_and_rejects_damage() {
        let anchor = ChainAnchor {
            seq: 42,
            digest: 0xdead_beef_0bad_f00d,
        };
        let bytes = encode_anchor(anchor);
        assert_eq!(decode_anchor(&bytes), Some(anchor));
        let mut torn = bytes;
        torn[9] ^= 1;
        assert_eq!(decode_anchor(&torn), None);
        assert_eq!(decode_anchor(&bytes[..20]), None);
    }
}
