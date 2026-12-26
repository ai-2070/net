//! Which snapshots a node has restored, so that it takes none twice.
//!
//! A snapshot can be delivered again for as long as its date is accepted
//! ([`MAX_SNAPSHOT_AGE`]). By then the daemon may have gone live here and moved
//! on, or have stayed at its source, and restoring it once more would give a
//! second, older copy. A node that restarts is as much at risk as one that does
//! not, so with a directory ([`MigrationLimits::chunk_dir`]) the record is
//! written there before a restore is answered. Without one it is in memory.
//!
//! [`MigrationLimits::chunk_dir`]: super::large_moves::MigrationLimits::chunk_dir

use std::collections::HashSet;
use std::io::{self, Read};
use std::path::{Path, PathBuf};

use parking_lot::Mutex;

use super::migration_target::SnapshotId;
use super::snapshot_proof::{now_us, MAX_SNAPSHOT_AGE};
use crate::adapter::net::behavior::org_revocation::{write_atomic_phased, WritePhase};

/// The file, in the directory for large moves.
const FILE: &str = "restored";

/// It starts with this, which also says what follows: [`State::unsure_until`],
/// the records, and the BLAKE3 of all before it. Numbers are little-endian.
const MAGIC: &[u8; 8] = b"netrest1";

/// A record: the daemon, the date and the digest.
const RECORD_BYTES: usize = 8 + 8 + 32;

/// The most snapshots to remember. A record goes once its snapshot is too old
/// to be taken, so this is only reached by a node that restores this many
/// within minutes. It then takes no more until some have gone: forgetting one
/// early would let it be taken again.
const MAX_RECORDS: usize = 10_000;

/// More than a file with [`MAX_RECORDS`] has.
const MAX_FILE_BYTES: u64 = 1 << 20;

const MAX_AGE_US: u64 = MAX_SNAPSHOT_AGE.as_micros() as u64;

/// The daemon, the date and the digest of a snapshot.
type Record = (u64, u64, [u8; 32]);

#[derive(Default)]
struct State {
    /// Where the records are kept, once they have been read from there.
    file: Option<PathBuf>,
    records: HashSet<Record>,
    /// The records of an earlier run could not be read. Any snapshot signed
    /// before this, in microseconds since the Unix epoch, may be among them.
    unsure_until: u64,
}

/// The snapshots that this node has restored.
#[derive(Default)]
pub(crate) struct RestoredSnapshots {
    state: Mutex<State>,
}

/// What a snapshot is remembered by. One without a date is not: it is taken
/// only from an orchestrator that this node has named.
fn record(daemon_origin: u64, id: &SnapshotId) -> Option<Record> {
    Some((daemon_origin, id.signed_at_us?, id.digest))
}

impl RestoredSnapshots {
    /// Fails if this snapshot has been restored here, or may have been. `dir` is
    /// the directory for large moves.
    pub(crate) fn check(
        &self,
        dir: Option<&Path>,
        daemon_origin: u64,
        id: &SnapshotId,
    ) -> Result<(), &'static str> {
        let Some(record) = record(daemon_origin, id) else {
            return Ok(());
        };
        let mut state = self.state.lock();
        state.use_dir(dir);
        state.expire();
        if state.records.contains(&record) {
            return Err("this snapshot has been restored here before");
        }
        if record.1 < state.unsure_until {
            return Err(
                "this node cannot read which snapshots it has restored, and this one may \
                 be among them. It takes a new one in some minutes",
            );
        }
        if state.records.len() >= MAX_RECORDS {
            return Err("this node has restored too many daemons in the last minutes");
        }
        Ok(())
    }

    /// Take this snapshot from now on for one that has been restored here, so
    /// that it never is. With a `dir` that is on disk when this returns. If it
    /// fails, the snapshot may still be taken.
    pub(crate) fn refuse(
        &self,
        dir: Option<&Path>,
        daemon_origin: u64,
        id: &SnapshotId,
    ) -> Result<(), String> {
        let Some(record) = record(daemon_origin, id) else {
            return Err("the snapshot has no date".into());
        };
        {
            let mut state = self.state.lock();
            state.use_dir(dir);
            state.expire();
            let too_old = record.1 < now_us().saturating_sub(MAX_AGE_US);
            if too_old || state.records.contains(&record) {
                return Ok(());
            }
            if state.records.len() >= MAX_RECORDS {
                return Err("this node has restored too many daemons in the last minutes".into());
            }
        }
        self.note(dir, daemon_origin, id)
    }

    /// Remember a snapshot. With a `dir` it is on disk when this returns, and
    /// if that fails it must not be used.
    pub(crate) fn note(
        &self,
        dir: Option<&Path>,
        daemon_origin: u64,
        id: &SnapshotId,
    ) -> Result<(), String> {
        let Some(record) = record(daemon_origin, id) else {
            return Ok(());
        };
        let mut state = self.state.lock();
        state.use_dir(dir);
        state.expire();
        if !state.records.insert(record) {
            return Ok(());
        }
        state.write().inspect_err(|_| {
            state.records.remove(&record);
        })
    }
}

impl State {
    /// Read what an earlier run has left in `dir`, if that is not done yet.
    fn use_dir(&mut self, dir: Option<&Path>) {
        let file = dir.map(|dir| dir.join(FILE));
        if self.file == file {
            return;
        }
        if let Some(file) = &file {
            match read(file) {
                Ok((unsure_until, records)) => {
                    self.unsure_until = self.unsure_until.max(unsure_until);
                    self.records.extend(records);
                }
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e) => {
                    tracing::warn!(
                        file = %file.display(),
                        error = %e,
                        "cannot read which daemons were restored here; no daemon can move to \
                         this node for ten minutes",
                    );
                    // Dates may be that far ahead of this node's clock.
                    self.unsure_until = now_us().saturating_add(MAX_AGE_US);
                }
            }
            remove_unfinished(file);
        }
        self.file = file;
    }

    /// Forget what is too old to be taken again.
    fn expire(&mut self) {
        let oldest = now_us().saturating_sub(MAX_AGE_US);
        self.records
            .retain(|(_, signed_at, _)| *signed_at >= oldest);
    }

    fn write(&self) -> Result<(), String> {
        let Some(file) = &self.file else {
            return Ok(());
        };
        let mut out = MAGIC.to_vec();
        out.extend_from_slice(&self.unsure_until.to_le_bytes());
        for (daemon_origin, signed_at, digest) in &self.records {
            out.extend_from_slice(&daemon_origin.to_le_bytes());
            out.extend_from_slice(&signed_at.to_le_bytes());
            out.extend_from_slice(digest);
        }
        let sum = blake3::hash(&out);
        out.extend_from_slice(sum.as_bytes());
        // Synced, then renamed: a crash leaves the last file or this one.
        write_atomic_phased(file, &out).map_err(|e| match e {
            WritePhase::PreRename(why) | WritePhase::PostRename(why) => why,
        })
    }
}

fn read(file: &Path) -> io::Result<(u64, Vec<Record>)> {
    let mut bytes = Vec::new();
    let file = std::fs::File::open(file)?;
    file.take(MAX_FILE_BYTES + 1).read_to_end(&mut bytes)?;
    decode(&bytes).ok_or_else(|| io::Error::other("the file is damaged"))
}

fn decode(bytes: &[u8]) -> Option<(u64, Vec<Record>)> {
    let (body, sum) = bytes.split_last_chunk::<32>()?;
    if bytes.len() as u64 > MAX_FILE_BYTES || blake3::hash(body).as_bytes() != sum {
        return None;
    }
    let rest = body.strip_prefix(MAGIC)?;
    let (unsure_until, rest) = rest.split_first_chunk()?;
    let (records, cut_off) = rest.as_chunks::<RECORD_BYTES>();
    if !cut_off.is_empty() {
        return None;
    }
    let number = |bytes: &[u8]| bytes.try_into().ok().map(u64::from_le_bytes);
    let records = records.iter().map(|record| {
        let digest = record[16..].try_into().ok()?;
        Some((number(&record[..8])?, number(&record[8..16])?, digest))
    });
    Some((
        u64::from_le_bytes(*unsure_until),
        records.collect::<Option<_>>()?,
    ))
}

/// Delete what a crash has left of a write.
fn remove_unfinished(file: &Path) {
    let entries = file.parent().and_then(|dir| std::fs::read_dir(dir).ok());
    let unfinished = format!("{FILE}.tmp.");
    for entry in entries.into_iter().flatten().flatten() {
        let name = entry.file_name();
        if name.to_str().is_some_and(|it| it.starts_with(&unfinished)) {
            let _ = std::fs::remove_file(entry.path());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id(digest: u8, signed_at_us: u64) -> SnapshotId {
        SnapshotId {
            digest: [digest; 32],
            signed_at_us: Some(signed_at_us),
        }
    }

    #[test]
    fn what_was_restored_is_known_after_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        // It is made when it is needed.
        let dir = dir.path().join("moves");
        let unfinished = dir.join("restored.tmp.1.2.3");
        let dir = Some(dir.as_path());
        let now = now_us();
        let first = RestoredSnapshots::default();
        first.note(dir, 1, &id(1, now)).unwrap();
        first.note(dir, 1, &id(2, now)).unwrap();
        first.note(dir, 2, &id(3, now - 2 * MAX_AGE_US)).unwrap();
        // One write was cut short.
        std::fs::write(&unfinished, b"net").unwrap();

        let second = RestoredSnapshots::default();
        for digest in [1, 2] {
            let known = second.check(dir, 1, &id(digest, now)).unwrap_err();
            assert!(known.contains("restored here before"), "{known}");
        }
        assert_eq!(second.check(dir, 2, &id(1, now)), Ok(()), "another daemon");
        assert_eq!(
            second.check(dir, 1, &id(1, now + 1)),
            Ok(()),
            "another date"
        );
        assert_eq!(second.state.lock().records.len(), 2, "the old one is gone");
        assert!(!unfinished.exists());
        // Without a directory there is nothing to go by.
        let memory = RestoredSnapshots::default();
        memory.note(None, 1, &id(1, now)).unwrap();
        assert!(memory.check(None, 1, &id(1, now)).is_err());
        assert_eq!(
            RestoredSnapshots::default().check(None, 1, &id(1, now)),
            Ok(())
        );
    }

    /// A file that cannot be read is not taken for an empty one, now or after
    /// the next restart.
    #[test]
    fn a_damaged_record_lets_nothing_in_that_it_may_have_named() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join(FILE);
        let dir = Some(dir.path());
        let now = now_us();
        let first = RestoredSnapshots::default();
        first.note(dir, 1, &id(1, now)).unwrap();
        let good = std::fs::read(&file).unwrap();
        assert!(decode(&good).is_some());
        let mut changed = good.clone();
        changed[20] ^= 1;
        let huge = vec![0; MAX_FILE_BYTES as usize + 1];
        for damaged in [&[][..], &good[..good.len() - 1], &changed, &huge] {
            std::fs::write(&file, damaged).unwrap();
            let next = RestoredSnapshots::default();
            assert!(next.check(dir, 1, &id(1, now)).is_err());
            assert!(next.check(dir, 9, &id(9, now)).is_err(), "it may be");
        }
        let later = now_us() + 2 * MAX_AGE_US;
        let next = RestoredSnapshots::default();
        assert_eq!(next.check(dir, 9, &id(9, later)), Ok(()));
        next.note(dir, 9, &id(9, later)).unwrap();
        let after = RestoredSnapshots::default();
        assert!(after.check(dir, 1, &id(1, now)).is_err());
    }

    #[test]
    fn the_record_is_bounded_and_must_be_written() {
        let dir = tempfile::tempdir().unwrap();
        let now = now_us();
        let full = RestoredSnapshots::default();
        let many = (0..MAX_RECORDS as u64).map(|origin| (origin, now, [0; 32]));
        full.state.lock().records.extend(many);
        assert!(full.check(None, 1, &id(1, now)).is_err());
        full.note(Some(dir.path()), 1, &id(1, now)).unwrap();
        let (_, records) = read(&dir.path().join(FILE)).unwrap();
        assert_eq!(records.len(), MAX_RECORDS + 1);

        // A file where the directory should be.
        let blocked = dir.path().join(FILE);
        let none = RestoredSnapshots::default();
        assert!(none.note(Some(&blocked), 1, &id(1, now)).is_err());
        assert!(none.state.lock().records.is_empty());
    }
}
