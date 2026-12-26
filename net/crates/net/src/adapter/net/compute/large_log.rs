//! What a daemon does during a move, once it is more than fits in memory:
//! written like a large snapshot, in encrypted chunks that the target fetches.

use std::io::{self, Read, Write};
use std::path::PathBuf;

use bytes::Bytes;

use super::bindings::{MoveEntry, SubscriptionChange};
use super::large_snapshot::{ChunkWriter, RefKind, SnapshotRef, WrittenSnapshot};
use super::orchestrator::MAX_LOGGED_EVENT_PAYLOAD;
use crate::adapter::net::identity::EntityKeypair;
use crate::adapter::net::state::causal::{CausalEvent, CausalLink, CAUSAL_LINK_SIZE};

/// Where a log goes that outgrows memory, and for whom.
#[derive(Debug, Clone)]
pub(crate) struct LogRoom {
    /// Does not exist yet.
    pub dir: PathBuf,
    /// From how many bytes on the log is written there.
    pub memory_bytes: usize,
    /// The most it may have in all.
    pub max_bytes: u64,
    pub source_node: u64,
    pub target_node: u64,
    /// The target's X25519 key.
    pub target_key: [u8; 32],
    pub orchestrator_node: u64,
}

/// A log on disk, ready for the target.
#[derive(Debug)]
pub(crate) struct FinalLog {
    #[cfg_attr(not(feature = "dataforts"), allow(dead_code))]
    pub written: WrittenSnapshot,
    /// Names it for the target. `seq_through` is the position before its first
    /// entry.
    pub signed: SnapshotRef,
}

/// A log that is being written.
pub(crate) struct LogWriter {
    room: LogRoom,
    chunks: ChunkWriter,
}

const EVENT: u8 = 0;
const SUBSCRIPTION: u8 = 1;

/// What an event has besides its payload: its kind, link and `received_at`.
const EVENT_OVERHEAD_BYTES: usize = 1 + CAUSAL_LINK_SIZE + 8;

impl LogWriter {
    pub(crate) fn new(room: LogRoom) -> io::Result<Self> {
        let chunks = ChunkWriter::new(room.dir.clone(), Box::new(|_| {}))?;
        Ok(Self { room, chunks })
    }

    /// Fails for good if the log would be longer than there is room for.
    pub(crate) fn write(&mut self, entry: &MoveEntry) -> io::Result<()> {
        let mut record = Vec::new();
        match entry {
            MoveEntry::Event(event) => {
                record.push(EVENT);
                record.extend_from_slice(&event.link.to_bytes());
                record.extend_from_slice(&event.received_at.to_le_bytes());
                record.extend_from_slice(&event.payload);
            }
            MoveEntry::Subscription(change) => {
                record.push(SUBSCRIPTION);
                record.extend_from_slice(&change.to_bytes());
            }
        }
        let len = self.chunks.len() + 4 + record.len() as u64;
        if len > self.room.max_bytes {
            return Err(io::Error::other(format!(
                "more than {} bytes of events arrived during the move",
                self.room.max_bytes
            )));
        }
        self.chunks
            .write_all(&(record.len() as u32).to_le_bytes())?;
        self.chunks.write_all(&record)
    }

    /// End the log, whose first entry comes after position `base`.
    pub(crate) fn finish(self, keypair: &EntityKeypair, base: u64) -> Result<FinalLog, String> {
        let written = self.chunks.finish(&[]).map_err(|e| e.to_string())?;
        let signed = SnapshotRef::sign(
            RefKind::Log,
            &written,
            keypair,
            base,
            self.room.source_node,
            (self.room.target_node, self.room.target_key),
            self.room.orchestrator_node,
        )
        .map_err(|e| e.to_string())?;
        Ok(FinalLog { written, signed })
    }
}

/// The next entry of a log, or `None` at its end.
pub(crate) fn read_entry(log: &mut impl Read) -> io::Result<Option<MoveEntry>> {
    let broken = || io::Error::other("the log of the move is broken");
    let mut len = [0; 4];
    if log.read(&mut len[..1])? == 0 {
        return Ok(None);
    }
    log.read_exact(&mut len[1..])?;
    let len = u32::from_le_bytes(len) as usize;
    // No larger entry is logged.
    if len > MAX_LOGGED_EVENT_PAYLOAD + EVENT_OVERHEAD_BYTES {
        return Err(broken());
    }
    // Not reserved in advance, as the log may be cut short.
    let mut record = Vec::new();
    if log.take(len as u64).read_to_end(&mut record)? != len {
        return Err(broken());
    }
    let (kind, record) = record.split_first().ok_or_else(broken)?;
    let entry = match *kind {
        EVENT => {
            let (link, rest) = record
                .split_first_chunk::<CAUSAL_LINK_SIZE>()
                .ok_or_else(broken)?;
            let (received_at, payload) = rest.split_first_chunk().ok_or_else(broken)?;
            MoveEntry::Event(CausalEvent {
                link: CausalLink::from_bytes(link).ok_or_else(broken)?,
                payload: Bytes::copy_from_slice(payload),
                received_at: u64::from_le_bytes(*received_at),
            })
        }
        SUBSCRIPTION => {
            MoveEntry::Subscription(SubscriptionChange::from_bytes(record).ok_or_else(broken)?)
        }
        _ => return Err(broken()),
    };
    Ok(Some(entry))
}

#[cfg(test)]
mod tests {
    use super::super::bindings::SubscriptionBinding;
    use super::super::large_snapshot::ChunkReader;
    use super::super::snapshot_proof::ProofCheck;
    use super::*;
    use crate::adapter::net::channel::ChannelName;

    fn event(seq: u64, len: usize) -> MoveEntry {
        MoveEntry::Event(CausalEvent {
            link: CausalLink {
                origin_hash: 7,
                horizon_encoded: 1,
                sequence: seq,
                parent_hash: 2,
            },
            payload: Bytes::from(vec![seq as u8; len]),
            received_at: 9,
        })
    }

    #[test]
    fn a_log_is_read_as_it_was_written() {
        let dir = tempfile::tempdir().unwrap();
        let private = x25519_dalek::StaticSecret::from([3; 32]);
        let keypair = EntityKeypair::generate();
        let room = LogRoom {
            dir: dir.path().join("log"),
            memory_bytes: 0,
            max_bytes: 5 << 20,
            source_node: 1,
            target_node: 2,
            target_key: *x25519_dalek::PublicKey::from(&private).as_bytes(),
            orchestrator_node: 3,
        };
        let change = MoveEntry::Subscription(SubscriptionChange {
            binding: SubscriptionBinding {
                publisher: 5,
                channel: ChannelName::new("a/b").unwrap(),
                token_bytes: Some(vec![1, 2]),
            },
            held: true,
        });
        // More than one chunk, with entries across the border.
        let mut entries: Vec<_> = (0..700).map(|i| event(i, 7000)).collect();
        entries.push(change);
        entries.push(event(700, 0));
        entries.push(event(701, 300_000));
        let mut writer = LogWriter::new(room).unwrap();
        for entry in &entries {
            writer.write(entry).unwrap();
        }
        let full = (0..).find(|i| writer.write(&event(*i, 7000)).is_err());
        assert!(full.unwrap() < 100, "the room is limited");
        let log = writer.finish(&keypair, 41).unwrap();
        let origin = keypair.origin_hash();
        let check = |kind| log.signed.check(kind, origin, 2, 3);
        assert!(matches!(check(RefKind::Log), ProofCheck::SignedAt(_)));
        assert_eq!(check(RefKind::Snapshot), ProofCheck::Invalid);

        let cipher = log.signed.open_key(&private).unwrap();
        let list = std::fs::read(log.written.chunk(&log.signed.list_hash)).unwrap();
        let chunks = log.signed.read_list(&cipher, &list).unwrap().chunks;
        let mut reader = ChunkReader::new(log.written.dir(), &cipher, &chunks);
        for entry in &entries {
            let read = read_entry(&mut reader).unwrap().unwrap();
            assert_eq!(format!("{read:?}"), format!("{entry:?}"));
        }
        while read_entry(&mut reader).unwrap().is_some() {}
        reader.finish(&log.signed.digest).unwrap();

        assert!(read_entry(&mut &[1, 0][..]).is_err(), "cut short");
        assert!(
            read_entry(&mut &[1, 0, 0, 0, 9][..]).is_err(),
            "no such kind"
        );
        assert!(read_entry(&mut &[255; 8][..]).is_err(), "too long");
        // The files go with the log.
        drop(log);
        assert!(!dir.path().join("log").exists());
    }
}
