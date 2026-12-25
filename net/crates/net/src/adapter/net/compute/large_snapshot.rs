//! A snapshot too large for migration messages: cut into encrypted chunks that
//! the target fetches, and the signed message that names them.
//!
//! Blob transfer serves whoever has a session and knows a hash, so what it
//! serves of a daemon must be of no use to anybody but the target. Each
//! snapshot has a random key of its own, sealed to the target as the identity
//! envelope seals the daemon's seed. The chunks are encrypted with that key,
//! and so is the list of their hashes, which is fetched like a chunk.
//!
//! The chunks have the daemon's state and nothing else, so that a daemon can
//! write and read it as a stream. The rest of the snapshot is with the list: it
//! is needed before the state, and known only after it.

use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};

use chacha20poly1305::{
    aead::{Aead, KeyInit, Payload},
    XChaCha20Poly1305,
};

use super::migration::MigrationError;
use super::snapshot_proof::{now_us, ProofCheck};
use crate::adapter::net::identity::{volatile_zero, EntityId, EntityKeypair, SecretSeal};

/// The most that a snapshot may have besides the state: subscriptions, above
/// all.
const MAX_HEAD_BYTES: usize = 4 * 1024 * 1024;

/// How much of a snapshot is in one chunk; the last has the rest.
pub(crate) const CHUNK_BYTES: usize = 4 * 1024 * 1024;

#[cfg_attr(not(feature = "dataforts"), allow(dead_code))]
const TAG_BYTES: usize = 16;

/// One entry of the list: a chunk's hash and its length, both encrypted.
#[cfg_attr(not(feature = "dataforts"), allow(dead_code))]
const ENTRY_BYTES: usize = 32 + 4;

/// Keeps this signature from being taken for any other the key has made, that
/// of a snapshot in messages included.
const DOMAIN: &[u8] = b"net-migration-snapshot-ref-v1";

/// The same for a log ([`super::large_log`]).
const LOG_DOMAIN: &[u8] = b"net-migration-log-ref-v1";

/// What a chunk is encrypted for.
const CHUNK_DOMAIN: &[u8] = b"net-migration-chunk-v1";

/// How a snapshot's key is sealed to the target.
const KEY_SEAL: SecretSeal = SecretSeal {
    key_domain: b"net-migration-snapshot-key",
    nonce_domain: b"net-migration-snapshot-nonce",
};

/// The place of the list in the numbering of the chunks. No snapshot has that
/// many.
const LIST_INDEX: u64 = u64::MAX;

/// Encrypts and decrypts the chunks of one snapshot.
pub(crate) struct ChunkCipher(XChaCha20Poly1305);

impl ChunkCipher {
    fn new(key: &[u8; 32]) -> Self {
        Self(XChaCha20Poly1305::new(key.into()))
    }

    /// The nonce is the chunk's index. That is unique under this key: a key is
    /// made at random for one snapshot, by the one [`ChunkWriter`] that ever
    /// encrypts with it, and that numbers its chunks upwards and writes one
    /// list. Chunks that are used again for a retry are the same bytes, not
    /// encrypted anew.
    fn nonce(index: u64) -> [u8; 24] {
        let mut nonce = [0; 24];
        nonce[16..].copy_from_slice(&index.to_le_bytes());
        nonce
    }

    /// The index is bound twice, by the nonce and here, so that no chunk
    /// passes for another.
    fn aad(index: u64) -> Vec<u8> {
        [CHUNK_DOMAIN, &index.to_le_bytes()].concat()
    }

    fn seal(&self, index: u64, plain: &[u8]) -> io::Result<Vec<u8>> {
        let payload = Payload {
            msg: plain,
            aad: &Self::aad(index),
        };
        self.0
            .encrypt((&Self::nonce(index)).into(), payload)
            .map_err(|_| io::Error::other("a snapshot chunk could not be encrypted"))
    }

    fn open(&self, index: u64, sealed: &[u8]) -> io::Result<Vec<u8>> {
        let payload = Payload {
            msg: sealed,
            aad: &Self::aad(index),
        };
        self.0
            .decrypt((&Self::nonce(index)).into(), payload)
            .map_err(|_| io::Error::other("a snapshot chunk is not what its source encrypted"))
    }
}

/// What a [`SnapshotRef`] names.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum RefKind {
    /// A daemon's snapshot.
    Snapshot,
    /// What a daemon has done since.
    Log,
}

/// What a source has written of a snapshot or a log. The files are deleted when
/// this is dropped.
pub(crate) struct WrittenSnapshot {
    /// Where the files are, each named by the hash of what is in it.
    dir: PathBuf,
    /// The hashes, the list's among them.
    pub hashes: Vec<[u8; 32]>,
    /// How much there is in the chunks.
    pub total_len: u64,
    /// BLAKE3 of that.
    pub digest: [u8; 32],
    /// How much there is besides, with the list.
    pub head_len: u32,
    /// BLAKE3 of the encrypted list.
    pub list_hash: [u8; 32],
    key: [u8; 32],
}

impl WrittenSnapshot {
    #[cfg(test)]
    pub(crate) fn dir(&self) -> &Path {
        &self.dir
    }

    /// The file of the chunk that hashes to `hash`.
    pub(crate) fn chunk(&self, hash: &[u8; 32]) -> PathBuf {
        chunk_path(&self.dir, hash)
    }
}

impl std::fmt::Debug for WrittenSnapshot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WrittenSnapshot")
            .field("dir", &self.dir)
            .field("total_len", &self.total_len)
            .finish()
    }
}

#[cfg(test)]
impl WrittenSnapshot {
    /// One that nobody wrote, said to be `total_len` long.
    pub(crate) fn claimed(total_len: u64) -> Self {
        Self {
            dir: PathBuf::new(),
            hashes: Vec::new(),
            total_len,
            digest: [1; 32],
            head_len: 0,
            list_hash: [2; 32],
            key: [3; 32],
        }
    }
}

impl Drop for WrittenSnapshot {
    fn drop(&mut self) {
        volatile_zero(&mut self.key);
        remove_chunks(&self.dir);
    }
}

/// Delete a directory of chunks, if there is one.
pub(crate) fn remove_chunks(dir: &Path) {
    if dir.as_os_str().is_empty() {
        return;
    }
    match std::fs::remove_dir_all(dir) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => {
            tracing::warn!(dir = %dir.display(), error = %e, "chunks not deleted");
        }
        _ => {}
    }
}

/// Called with the length of what has been written so far.
pub(crate) type Progress = Box<dyn Fn(u64) + Send + Sync>;

/// Cuts what is written to it into encrypted chunks, one file each. The files
/// are deleted if this is dropped.
pub(crate) struct ChunkWriter {
    written: WrittenSnapshot,
    cipher: ChunkCipher,
    digest: blake3::Hasher,
    list: Vec<u8>,
    buffer: Vec<u8>,
    next: u64,
    /// Called after each chunk.
    progress: Progress,
}

impl ChunkWriter {
    /// Write to `dir`, which does not exist yet.
    pub(crate) fn new(dir: PathBuf, progress: Progress) -> io::Result<Self> {
        std::fs::create_dir_all(&dir)?;
        let mut key = [0; 32];
        getrandom::fill(&mut key).map_err(|e| io::Error::other(format!("no random key: {e}")))?;
        Ok(Self {
            cipher: ChunkCipher::new(&key),
            written: WrittenSnapshot {
                dir,
                hashes: Vec::new(),
                total_len: 0,
                digest: [0; 32],
                head_len: 0,
                list_hash: [0; 32],
                key,
            },
            digest: blake3::Hasher::new(),
            list: Vec::new(),
            buffer: Vec::new(),
            next: 0,
            progress,
        })
    }

    /// How much has been written to this.
    pub(crate) fn len(&self) -> u64 {
        self.written.total_len + self.buffer.len() as u64
    }

    fn store(&mut self, sealed: &[u8]) -> io::Result<[u8; 32]> {
        let hash = *blake3::hash(sealed).as_bytes();
        std::fs::write(chunk_path(&self.written.dir, &hash), sealed)?;
        self.written.hashes.push(hash);
        Ok(hash)
    }

    fn write_chunk(&mut self) -> io::Result<()> {
        let sealed = self.cipher.seal(self.next, &self.buffer)?;
        let hash = self.store(&sealed)?;
        self.list.extend_from_slice(&hash);
        self.list
            .extend_from_slice(&(sealed.len() as u32).to_le_bytes());
        self.next += 1;
        self.digest.update(&self.buffer);
        self.written.total_len += self.buffer.len() as u64;
        self.buffer.clear();
        (self.progress)(self.written.total_len);
        Ok(())
    }

    /// Write the rest, and the list with `head`.
    pub(crate) fn finish(mut self, head: &[u8]) -> io::Result<WrittenSnapshot> {
        if head.len() > MAX_HEAD_BYTES {
            return Err(io::Error::other(format!(
                "{} bytes besides the state are too many",
                head.len()
            )));
        }
        if !self.buffer.is_empty() {
            self.write_chunk()?;
        }
        self.written.head_len = head.len() as u32;
        let list = self
            .cipher
            .seal(LIST_INDEX, &[&self.list[..], head].concat())?;
        self.written.list_hash = self.store(&list)?;
        self.written.digest = *self.digest.finalize().as_bytes();
        Ok(self.written)
    }
}

impl Write for ChunkWriter {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        let room = CHUNK_BYTES - self.buffer.len();
        let taken = room.min(data.len());
        self.buffer.extend_from_slice(&data[..taken]);
        if self.buffer.len() == CHUNK_BYTES {
            self.write_chunk()?;
        }
        Ok(taken)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// The file of the chunk that hashes to `hash`.
pub(crate) fn chunk_path(dir: &Path, hash: &[u8; 32]) -> PathBuf {
    dir.join(hex(hash))
}

pub(crate) fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        let _ = write!(out, "{byte:02x}");
    }
    out
}

/// The message that names a large snapshot. All of it is signed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotRef {
    /// The daemon. Its origin hash is the one in the message.
    pub entity_id: EntityId,
    /// Sequence number the snapshot covers through. For a log, the position
    /// before its first entry.
    pub seq_through: u64,
    /// The node that has the daemon and serves the chunks.
    pub source_node: u64,
    /// How long the daemon's state is, or the log.
    pub total_len: u64,
    /// BLAKE3 of it.
    pub digest: [u8; 32],
    /// How long the rest of the encoded snapshot is. None for a log.
    pub head_len: u32,
    /// BLAKE3 of the encrypted list of the chunks and that rest. It names the
    /// snapshot: no other has the same.
    pub list_hash: [u8; 32],
    /// The key of the chunks, sealed to the target.
    pub sealed_key: [u8; 80],
    /// When it was signed, in microseconds since the Unix epoch, by the
    /// source's clock.
    pub signed_at_us: u64,
    /// By the daemon's key, over all of the above, the target and the
    /// orchestrator.
    pub signature: [u8; 64],
}

impl SnapshotRef {
    /// Its size on the wire.
    pub const SIZE: usize = 32 + 8 + 8 + 8 + 32 + 4 + 32 + 80 + 8 + 64;

    /// Every field has a fixed length, so there is one way to read it.
    fn transcript(&self, kind: RefKind, target_node: u64, orchestrator_node: u64) -> Vec<u8> {
        let mut out = match kind {
            RefKind::Snapshot => DOMAIN.to_vec(),
            RefKind::Log => LOG_DOMAIN.to_vec(),
        };
        let signed = Self::SIZE - self.signature.len();
        out.extend_from_slice(&self.to_bytes()[..signed]);
        out.extend_from_slice(&target_node.to_le_bytes());
        out.extend_from_slice(&orchestrator_node.to_le_bytes());
        out
    }

    /// What the sealed key belongs to.
    fn key_aad(entity_id: &EntityId, digest: &[u8; 32], total_len: u64) -> Vec<u8> {
        [&entity_id.as_bytes()[..], digest, &total_len.to_le_bytes()].concat()
    }

    /// Name `written` for `target_node`, whose key is `target_static_pub`, to
    /// be delivered by `orchestrator_node`.
    pub(crate) fn sign(
        kind: RefKind,
        written: &WrittenSnapshot,
        keypair: &EntityKeypair,
        seq_through: u64,
        source_node: u64,
        (target_node, target_static_pub): (u64, [u8; 32]),
        orchestrator_node: u64,
    ) -> Result<Self, MigrationError> {
        let by = (keypair, now_us());
        let to = (target_node, target_static_pub);
        Self::sign_at(
            kind,
            written,
            by,
            seq_through,
            source_node,
            to,
            orchestrator_node,
        )
    }

    /// [`Self::sign`] with a given date.
    pub(crate) fn sign_at(
        kind: RefKind,
        written: &WrittenSnapshot,
        (keypair, signed_at_us): (&EntityKeypair, u64),
        seq_through: u64,
        source_node: u64,
        (target_node, target_static_pub): (u64, [u8; 32]),
        orchestrator_node: u64,
    ) -> Result<Self, MigrationError> {
        let entity_id = keypair.entity_id().clone();
        let aad = Self::key_aad(&entity_id, &written.digest, written.total_len);
        let mut signed = Self {
            entity_id,
            seq_through,
            source_node,
            total_len: written.total_len,
            digest: written.digest,
            head_len: written.head_len,
            list_hash: written.list_hash,
            sealed_key: KEY_SEAL.seal(&target_static_pub, &written.key, &aad),
            signed_at_us,
            signature: [0; 64],
        };
        let transcript = signed.transcript(kind, target_node, orchestrator_node);
        let signature = keypair
            .try_sign(&transcript)
            .map_err(|e| MigrationError::StateFailed(format!("snapshot not signed: {e}")))?;
        signed.signature = signature.to_bytes();
        Ok(signed)
    }

    /// Whether the daemon `daemon_origin` signed this for `target_node`, to be
    /// delivered by `orchestrator_node`.
    pub(crate) fn check(
        &self,
        kind: RefKind,
        daemon_origin: u64,
        target_node: u64,
        orchestrator_node: u64,
    ) -> ProofCheck {
        let transcript = self.transcript(kind, target_node, orchestrator_node);
        let signed = self.entity_id.origin_hash() == daemon_origin
            && self
                .entity_id
                .verify_bytes(&transcript, &self.signature)
                .is_ok();
        if signed {
            ProofCheck::SignedAt(self.signed_at_us)
        } else {
            ProofCheck::Invalid
        }
    }

    /// The cipher of the chunks, if the key was sealed to `private`.
    pub(crate) fn open_key(&self, private: &x25519_dalek::StaticSecret) -> Option<ChunkCipher> {
        let aad = Self::key_aad(&self.entity_id, &self.digest, self.total_len);
        let mut key = KEY_SEAL.open(private, &self.sealed_key, &aad)?;
        let cipher = ChunkCipher::new(&key);
        volatile_zero(&mut key);
        Some(cipher)
    }

    /// How many chunks it has.
    #[cfg_attr(not(feature = "dataforts"), allow(dead_code))]
    fn chunks(&self) -> u64 {
        self.total_len.div_ceil(CHUNK_BYTES as u64)
    }

    /// How long the encrypted list has to be.
    #[cfg_attr(not(feature = "dataforts"), allow(dead_code))]
    pub(crate) fn list_len(&self) -> u64 {
        self.chunks() * ENTRY_BYTES as u64 + u64::from(self.head_len) + TAG_BYTES as u64
    }

    /// How long the encoded snapshot is.
    pub(crate) fn encoded_len(&self) -> u64 {
        self.total_len.saturating_add(u64::from(self.head_len))
    }

    /// What is in `list`, as fetched. Fails unless the chunks add up to the
    /// length that was signed.
    #[cfg_attr(not(feature = "dataforts"), allow(dead_code))]
    pub(crate) fn read_list(&self, cipher: &ChunkCipher, list: &[u8]) -> io::Result<ChunkList> {
        let list = cipher.open(LIST_INDEX, list)?;
        let wrong = || io::Error::other("the list of chunks does not add up to the snapshot");
        let entries = usize::try_from(self.chunks())
            .ok()
            .and_then(|chunks| chunks.checked_mul(ENTRY_BYTES))
            .filter(|entries| list.len().checked_sub(*entries) == Some(self.head_len as usize))
            .ok_or_else(wrong)?;
        let (entries, head) = list.split_at(entries);
        let mut left = self.total_len;
        let mut chunks = Vec::with_capacity(entries.len() / ENTRY_BYTES);
        for entry in entries.as_chunks::<ENTRY_BYTES>().0 {
            let (hash, len) = entry.split_first_chunk().ok_or_else(wrong)?;
            let len = u32::from_le_bytes(len.try_into().map_err(|_| wrong())?);
            let plain = left.min(CHUNK_BYTES as u64);
            if u64::from(len) != plain + TAG_BYTES as u64 {
                return Err(wrong());
            }
            left -= plain;
            chunks.push((*hash, len));
        }
        Ok(ChunkList {
            chunks,
            head: head.to_vec(),
        })
    }

    /// Encode to [`Self::SIZE`] bytes.
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(Self::SIZE);
        out.extend_from_slice(self.entity_id.as_bytes());
        out.extend_from_slice(&self.seq_through.to_le_bytes());
        out.extend_from_slice(&self.source_node.to_le_bytes());
        out.extend_from_slice(&self.total_len.to_le_bytes());
        out.extend_from_slice(&self.digest);
        out.extend_from_slice(&self.head_len.to_le_bytes());
        out.extend_from_slice(&self.list_hash);
        out.extend_from_slice(&self.sealed_key);
        out.extend_from_slice(&self.signed_at_us.to_le_bytes());
        out.extend_from_slice(&self.signature);
        out
    }

    /// Decode what [`Self::to_bytes`] wrote.
    pub fn from_bytes(bytes: &[u8]) -> Option<Self> {
        let (entity_id, rest) = bytes.split_first_chunk()?;
        let (seq_through, rest) = rest.split_first_chunk()?;
        let (source_node, rest) = rest.split_first_chunk()?;
        let (total_len, rest) = rest.split_first_chunk()?;
        let (digest, rest) = rest.split_first_chunk()?;
        let (head_len, rest) = rest.split_first_chunk()?;
        let (list_hash, rest) = rest.split_first_chunk()?;
        let (sealed_key, rest) = rest.split_first_chunk()?;
        let (signed_at_us, rest) = rest.split_first_chunk()?;
        let signature = rest.first_chunk()?;
        Some(Self {
            entity_id: EntityId::from_bytes(*entity_id),
            seq_through: u64::from_le_bytes(*seq_through),
            source_node: u64::from_le_bytes(*source_node),
            total_len: u64::from_le_bytes(*total_len),
            digest: *digest,
            head_len: u32::from_le_bytes(*head_len),
            list_hash: *list_hash,
            sealed_key: *sealed_key,
            signed_at_us: u64::from_le_bytes(*signed_at_us),
            signature: *signature,
        })
    }
}

/// The list of the chunks, and what comes with it.
#[derive(Debug)]
pub(crate) struct ChunkList {
    /// The hash and the length of each, both encrypted.
    pub chunks: Vec<([u8; 32], u32)>,
    /// The encoded snapshot, with an empty state. Nothing for a log.
    pub head: Vec<u8>,
}

/// Reads what is in the chunks, all of which have arrived. Each is checked
/// before any of it is given out.
pub(crate) struct ChunkReader<'a> {
    dir: &'a Path,
    cipher: &'a ChunkCipher,
    chunks: &'a [([u8; 32], u32)],
    next: usize,
    /// The chunk being read, and how much of it has been.
    current: Vec<u8>,
    at: usize,
    digest: blake3::Hasher,
}

impl<'a> ChunkReader<'a> {
    pub(crate) fn new(
        dir: &'a Path,
        cipher: &'a ChunkCipher,
        chunks: &'a [([u8; 32], u32)],
    ) -> Self {
        Self {
            dir,
            cipher,
            chunks,
            next: 0,
            current: Vec::new(),
            at: 0,
            digest: blake3::Hasher::new(),
        }
    }

    /// Read what is left. Fails unless all of it together is what `digest` was
    /// made of.
    pub(crate) fn finish(mut self, digest: &[u8; 32]) -> io::Result<()> {
        io::copy(&mut self, &mut io::sink())?;
        if self.digest.finalize().as_bytes() == digest {
            Ok(())
        } else {
            Err(io::Error::other("this is not what the daemon signed"))
        }
    }
}

impl Read for ChunkReader<'_> {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        if self.at == self.current.len() {
            let Some((hash, _)) = self.chunks.get(self.next) else {
                return Ok(0);
            };
            let sealed = std::fs::read(chunk_path(self.dir, hash))?;
            self.current = self.cipher.open(self.next as u64, &sealed)?;
            self.digest.update(&self.current);
            self.at = 0;
            self.next += 1;
        }
        let read = out.len().min(self.current.len() - self.at);
        out[..read].copy_from_slice(&self.current[self.at..self.at + read]);
        self.at += read;
        Ok(read)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TARGET: u64 = 2;
    const ORCHESTRATOR: u64 = 3;
    const HEAD: &[u8] = b"all but the state";

    struct Sent {
        _dir: tempfile::TempDir,
        written: WrittenSnapshot,
        signed: SnapshotRef,
        private: x25519_dalek::StaticSecret,
        snapshot: Vec<u8>,
    }

    fn secret() -> (x25519_dalek::StaticSecret, [u8; 32]) {
        let mut seed = [0; 32];
        getrandom::fill(&mut seed).unwrap();
        let private = x25519_dalek::StaticSecret::from(seed);
        let public = *x25519_dalek::PublicKey::from(&private).as_bytes();
        (private, public)
    }

    /// Two full chunks and a bit.
    fn send() -> Sent {
        let dir = tempfile::tempdir().unwrap();
        let snapshot: Vec<u8> = (0..2 * CHUNK_BYTES + 10).map(|i| (i / 7) as u8).collect();
        let progress = std::sync::Arc::new(parking_lot::Mutex::new(Vec::new()));
        let noted = progress.clone();
        let note = Box::new(move |len| noted.lock().push(len));
        let mut writer = ChunkWriter::new(dir.path().join("out"), note).unwrap();
        writer.write_all(&snapshot).unwrap();
        let written = writer.finish(HEAD).unwrap();
        let lens = [CHUNK_BYTES, 2 * CHUNK_BYTES, snapshot.len()].map(|len| len as u64);
        assert_eq!(*progress.lock(), lens);
        let (private, public) = secret();
        let signed = SnapshotRef::sign_at(
            RefKind::Snapshot,
            &written,
            (&EntityKeypair::generate(), 77),
            5,
            1,
            (TARGET, public),
            ORCHESTRATOR,
        )
        .unwrap();
        Sent {
            _dir: dir,
            written,
            signed,
            private,
            snapshot,
        }
    }

    impl Sent {
        fn file(&self, hash: &[u8; 32]) -> Vec<u8> {
            std::fs::read(chunk_path(&self.written.dir, hash)).unwrap()
        }

        fn read(&self) -> io::Result<Vec<u8>> {
            let cipher = self.signed.open_key(&self.private).unwrap();
            let list = self.file(&self.signed.list_hash);
            let list = self.signed.read_list(&cipher, &list)?;
            assert_eq!(list.head, HEAD);
            let reader = || ChunkReader::new(&self.written.dir, &cipher, &list.chunks);
            let (mut whole, mut read) = (reader(), Vec::new());
            whole.read_to_end(&mut read)?;
            whole.finish(&self.signed.digest)?;
            // Whether or not somebody has read it.
            reader().finish(&self.signed.digest)?;
            assert!(reader().finish(&[0; 32]).is_err());
            Ok(read)
        }
    }

    #[test]
    fn a_snapshot_is_read_as_it_was_written() {
        let sent = send();
        assert_eq!(sent.signed.total_len, sent.snapshot.len() as u64);
        assert_eq!(sent.signed.digest, *blake3::hash(&sent.snapshot).as_bytes());
        assert_eq!(sent.written.hashes.len(), 4, "three chunks and the list");
        let list = sent.file(&sent.signed.list_hash);
        assert_eq!(sent.signed.list_len(), list.len() as u64);
        assert!(sent.read().unwrap() == sent.snapshot);
        // What the source serves shows nothing of it.
        for hash in &sent.written.hashes {
            let sealed = sent.file(hash);
            assert_eq!(*blake3::hash(&sealed).as_bytes(), *hash);
            assert!(!sealed.windows(16).any(|part| part == &sent.snapshot[..16]));
        }
    }

    #[test]
    fn a_chunk_passes_for_no_other() {
        let sent = send();
        let [first, second] =
            [0, 1].map(|i| chunk_path(&sent.written.dir, &sent.written.hashes[i]));
        let was = std::fs::read(&first).unwrap();
        std::fs::copy(&second, &first).unwrap();
        assert!(sent.read().is_err(), "another chunk of the same snapshot");
        let mut changed = was.clone();
        changed[9] ^= 1;
        std::fs::write(&first, changed).unwrap();
        assert!(sent.read().is_err(), "a changed chunk");
        std::fs::write(&first, was).unwrap();
        assert!(sent.read().is_ok());
    }

    #[test]
    fn a_list_has_to_add_up() {
        let sent = send();
        let cipher = sent.signed.open_key(&sent.private).unwrap();
        let sealed = sent.file(&sent.signed.list_hash);
        let list = cipher.open(LIST_INDEX, &sealed).unwrap();
        let read = |list: &[u8], total_len| {
            let signed = SnapshotRef {
                total_len,
                ..sent.signed.clone()
            };
            let sealed = cipher.seal(LIST_INDEX, list).unwrap();
            signed.read_list(&cipher, &sealed)
        };
        let len = sent.signed.total_len;
        assert_eq!(read(&list, len).unwrap().chunks.len(), 3);
        assert!(read(&list, len + 1).is_err(), "a byte more");
        assert!(read(&list, len + CHUNK_BYTES as u64).is_err());
        assert!(read(&list[ENTRY_BYTES..], len).is_err(), "an entry less");
        assert!(read(&list[1..], len).is_err());
        assert!(
            read(&list[..list.len() - 1], len).is_err(),
            "a shorter head"
        );
        assert!(sent.signed.read_list(&cipher, &sealed[1..]).is_err());
        // A chunk of the snapshot is no list.
        let chunk = sent.file(&sent.written.hashes[2]);
        assert!(sent.signed.read_list(&cipher, &chunk).is_err());
    }

    #[test]
    fn the_signature_covers_everything() {
        let sent = send();
        let signed = &sent.signed;
        let origin = signed.entity_id.origin_hash();
        let at = ProofCheck::SignedAt(77);
        let check = |signed: &SnapshotRef, origin, target, orchestrator| {
            signed.check(RefKind::Snapshot, origin, target, orchestrator)
        };
        assert_eq!(check(signed, origin, TARGET, ORCHESTRATOR), at);
        // It does not pass for that of a log.
        let as_log = signed.check(RefKind::Log, origin, TARGET, ORCHESTRATOR);
        assert_eq!(as_log, ProofCheck::Invalid);
        for (origin, target, orchestrator) in [
            (origin + 1, TARGET, ORCHESTRATOR),
            (origin, 9, ORCHESTRATOR),
            (origin, TARGET, 9),
            (origin, ORCHESTRATOR, TARGET),
        ] {
            let changed = check(signed, origin, target, orchestrator);
            assert_eq!(changed, ProofCheck::Invalid);
        }
        let bytes = signed.to_bytes();
        assert_eq!(bytes.len(), SnapshotRef::SIZE);
        assert_eq!(SnapshotRef::from_bytes(&bytes).as_ref(), Some(signed));
        assert_eq!(SnapshotRef::from_bytes(&bytes[1..]), None);
        // Past the entity id, which is what the origin is checked against.
        for i in 32..bytes.len() {
            let mut changed = bytes.clone();
            changed[i] ^= 1;
            let changed = SnapshotRef::from_bytes(&changed).unwrap();
            let checked = check(&changed, origin, TARGET, ORCHESTRATOR);
            assert_eq!(checked, ProofCheck::Invalid, "byte {i}");
        }
    }

    #[test]
    fn only_the_target_can_open_the_key() {
        let sent = send();
        assert!(sent.signed.open_key(&secret().0).is_none());
        let other = SnapshotRef {
            total_len: sent.signed.total_len + 1,
            ..sent.signed.clone()
        };
        assert!(
            other.open_key(&sent.private).is_none(),
            "of another snapshot"
        );
    }
}
