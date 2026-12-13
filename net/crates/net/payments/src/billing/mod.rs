//! The SDK billing surface (Workstream 5): stream + export.
//!
//! **A billing event is a signed technical record linking invocation,
//! quote, settlement verification, and amount — input to accounting
//! systems, never an accounting artifact itself.** (Verbatim by doctrine;
//! this sentence also lives on [`crate::core::billing_event`].) Never an
//! invoice, receipt, or tax artifact — partners and customers turn the
//! stream into those under their own policy and posture. Net ships zero
//! dashboards and zero reports.
//!
//! The surface is two things and deliberately nothing more:
//!
//! - **Subscribe/watch**: an in-process stream of billing events as the
//!   engine emits them ([`BillingLog::subscribe`]).
//! - **JSONL export**: the log *is* canonical JSONL — one canonical-bytes
//!   envelope per line, signatures intact — and
//!   [`BillingLog::export_jsonl`] copies verified lines to a destination.
//!   Consumers verify signatures and hold protocol facts, not a
//!   notification rendering.
//!
//! Appends are cross-process safe (the locked-store sidecar lock) and the
//! log is append-only: billing events are immutable; adjustments arrive
//! as *new* events referencing old ones, never rewrites.

use std::path::{Path, PathBuf};

use tokio::io::AsyncWriteExt as _;
use tokio::sync::broadcast;

use crate::core::billing_event::BillingEvent;
use crate::core::canonical::canonical_bytes;
use crate::policy::store::LockGuard;

/// Errors from the billing log.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum BillingError {
    #[error("billing log I/O error at {path}: {reason}")]
    Io { path: String, reason: String },
    #[error("billing log at {path} holds an invalid record (line {line}): {reason}")]
    BadRecord {
        path: String,
        line: usize,
        reason: String,
    },
}

impl BillingError {
    fn io(path: &Path, e: impl std::fmt::Display) -> Self {
        Self::Io {
            path: path.display().to_string(),
            reason: e.to_string(),
        }
    }
}

/// The append-only billing event log + in-process stream.
pub struct BillingLog {
    path: PathBuf,
    tx: broadcast::Sender<BillingEvent>,
    /// The appending handle, opened securely on first append and then
    /// kept.
    ///
    /// **Held, not reopened.** Reopening by name on every append means
    /// re-deciding "is this file safe to write to?" every time, and every
    /// one of those decisions is a fresh race with anyone who can write
    /// the parent directory: win it once and the records land in a file
    /// they control. Opening once and keeping the handle removes the
    /// question — a handle names the object, and no rename or replacement
    /// of the *name* can redirect it.
    ///
    /// It also means the permission work ([`crate::policy::file_mode`]:
    /// descriptor at creation, migration of a permissive predecessor,
    /// symlink and regular-file checks) is paid once per process instead
    /// of once per charge.
    ///
    /// The trade is that a log deleted or rotated out from under a
    /// running process keeps receiving appends on the old inode. That is
    /// the right way round for an append-only record: the alternative is
    /// silently following whatever now holds the name.
    file: tokio::sync::Mutex<Option<tokio::fs::File>>,
}

impl BillingLog {
    /// Open (or start) a log at `path`. The file appears on first append.
    pub fn new(path: impl Into<PathBuf>) -> Self {
        // Capacity bounds slow-subscriber memory; a lagging subscriber
        // gets `RecvError::Lagged` and recovers by re-reading the log —
        // the file is the truth, the stream is a projection of it.
        let (tx, _) = broadcast::channel(1024);
        Self {
            path: path.into(),
            tx,
            file: tokio::sync::Mutex::new(None),
        }
    }

    /// Where the JSONL log lives.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Watch billing events as they are emitted (in-process). Missed
    /// deliveries are recoverable by re-reading the log; never treat the
    /// stream as the record.
    pub fn subscribe(&self) -> broadcast::Receiver<BillingEvent> {
        self.tx.subscribe()
    }

    /// Append one signed billing event: one canonical-bytes line, written
    /// under the cross-process lock, fsync'd, then published to
    /// subscribers.
    pub async fn append(&self, event: &BillingEvent) -> Result<(), BillingError> {
        let mut line = canonical_bytes(event).map_err(|e| BillingError::BadRecord {
            path: self.path.display().to_string(),
            line: 0,
            reason: e.to_string(),
        })?;
        line.push(b'\n');

        let _guard = LockGuard::acquire(&self.path)
            .await
            .map_err(|e| BillingError::io(&self.path, e))?;
        if let Some(parent) = self.path.parent() {
            if !parent.as_os_str().is_empty() {
                tokio::fs::create_dir_all(parent)
                    .await
                    .map_err(|e| BillingError::io(&self.path, e))?;
            }
        }
        // Open the log with its permissions already in place, rather than
        // opening it and tightening afterwards. On Windows a reader that
        // opens the file before a later DACL change keeps the access it
        // was granted for the life of its handle, so there must be no
        // window in which the log exists unrestricted — not even an empty
        // one, because the handle outlives the emptiness. Existing but
        // permissive is the same problem: "it exists" is not "it is
        // protected", and a log written by an older build or pre-created
        // by an operator carries whatever it was made with — which is why
        // `file_mode` migrates that case onto a fresh file rather than
        // chmod'ing one whose readers already have handles.
        //
        // Done once. `self.file` then holds the handle for the life of
        // this log; see its doc for why reopening by name on every append
        // is the wrong shape.
        //
        // Off the reactor: this is several blocking syscalls, and on
        // Windows a token read and an SDDL conversion besides. A custom
        // path on a network or FUSE filesystem makes them slow, and every
        // charge passes through here.
        let mut handle = self.file.lock().await;
        // `Option::insert` hands back the `&mut` it just stored, so the
        // opened handle reaches the writes below without a second lookup
        // that would have to assert it is there.
        let file = match handle.as_mut() {
            Some(file) => file,
            None => {
                let path = self.path.clone();
                let opened = tokio::task::spawn_blocking(move || {
                    crate::policy::file_mode::open_append_owner_only(&path)
                })
                .await
                .map_err(|e| BillingError::io(&self.path, e))?
                .map_err(|e| BillingError::io(&self.path, e))?;
                handle.insert(tokio::fs::File::from_std(opened))
            }
        };
        // A previous append may have stopped partway (disk full, a crash
        // mid-write), leaving an unterminated record at the end. Appending
        // after it would join the two into one malformed line that every
        // read rejects for good (PAY-06). Repaired here, under the lock.
        let repair = {
            let probe = file
                .try_clone()
                .await
                .map_err(|e| BillingError::io(&self.path, e))?
                .into_std()
                .await;
            tokio::task::spawn_blocking(move || repair_torn_tail(&probe))
                .await
                .map_err(|e| BillingError::io(&self.path, e))?
                .map_err(|e| BillingError::io(&self.path, e))?
        };
        if repair == TailRepair::Terminate {
            line.insert(0, b'\n');
        }
        file.write_all(&line)
            .await
            .map_err(|e| BillingError::io(&self.path, e))?;
        file.sync_all()
            .await
            .map_err(|e| BillingError::io(&self.path, e))?;
        drop(handle);

        // Publish after the durable write; a send error only means no
        // subscribers right now, which is fine — the log is the record.
        let _ = self.tx.send(event.clone());
        Ok(())
    }

    /// Read the whole log, verifying every record's tag, id derivation,
    /// and signature. A bad line is a loud error, never skipped.
    pub async fn read_all(&self) -> Result<Vec<BillingEvent>, BillingError> {
        let raw = match tokio::fs::read(&self.path).await {
            Ok(raw) => raw,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) => return Err(BillingError::io(&self.path, e)),
        };
        let mut events = Vec::new();
        for (i, line) in raw.split(|b| *b == b'\n').enumerate() {
            if line.is_empty() {
                continue;
            }
            let event =
                BillingEvent::from_json_bytes(line).map_err(|e| BillingError::BadRecord {
                    path: self.path.display().to_string(),
                    line: i + 1,
                    reason: e.to_string(),
                })?;
            events.push(event);
        }
        // One charge per billing_event_id. A billing event that reaches the
        // log more than once — a re-publish after a lost append, or a crash
        // between the durable append and the engine's published-mark —
        // would otherwise double-count. The id is content-derived from the
        // idempotency scope, so first-occurrence-wins is exact.
        let mut seen = std::collections::HashSet::new();
        events.retain(|e| seen.insert(e.billing_event_id.clone()));
        Ok(events)
    }

    /// Export the verified log as JSONL to `dest`; returns the record
    /// count. The export re-emits canonical bytes, so a downstream
    /// consumer can verify each line independently of this process.
    pub async fn export_jsonl(&self, dest: &Path) -> Result<usize, BillingError> {
        let events = self.read_all().await?;
        let mut out = Vec::new();
        for event in &events {
            let bytes = canonical_bytes(event).map_err(|e| BillingError::BadRecord {
                path: self.path.display().to_string(),
                line: 0,
                reason: e.to_string(),
            })?;
            out.extend_from_slice(&bytes);
            out.push(b'\n');
        }
        tokio::fs::write(dest, out)
            .await
            .map_err(|e| BillingError::io(dest, e))?;
        Ok(events.len())
    }
}

/// What [`repair_torn_tail`] did to the end of the log.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TailRepair {
    /// The log is empty or ends with a newline: nothing to repair.
    Clean,
    /// The last record is whole but lost its newline: the append writes
    /// one before its own record.
    Terminate,
    /// The last record was incomplete and has been cut off.
    Truncated,
}

/// Repair an unterminated last record, through a second handle onto the
/// log's own open file (never its name).
///
/// Every record is written as one canonical line with its newline in the
/// same write, so unterminated trailing bytes are an append that stopped
/// partway. If they parse as a whole signed event, only the newline was
/// lost, and the record stays. Anything else is provably incomplete: a
/// prefix of a canonical JSON object is not a JSON object. Those bytes are
/// cut off. Only the unterminated tail is ever touched: a complete line
/// that fails to verify is corruption, and stays a loud error on read.
fn repair_torn_tail(file: &std::fs::File) -> std::io::Result<TailRepair> {
    use std::io::{Read as _, Seek as _, SeekFrom};

    let mut rw = crate::policy::file_mode::reopen_for_repair(file)?;
    let len = rw.metadata()?.len();
    if len == 0 {
        return Ok(TailRepair::Clean);
    }
    let mut last = [0u8; 1];
    rw.seek(SeekFrom::Start(len - 1))?;
    rw.read_exact(&mut last)?;
    if last[0] == b'\n' {
        return Ok(TailRepair::Clean);
    }

    // Find where the unterminated record starts: just past the last
    // newline, scanning back a chunk at a time.
    const CHUNK: u64 = 4096;
    let mut start = 0u64;
    let mut end = len;
    'scan: while end > 0 {
        let from = end.saturating_sub(CHUNK);
        let mut buf = vec![0u8; (end - from) as usize];
        rw.seek(SeekFrom::Start(from))?;
        rw.read_exact(&mut buf)?;
        if let Some(i) = buf.iter().rposition(|b| *b == b'\n') {
            start = from + i as u64 + 1;
            break 'scan;
        }
        end = from;
    }

    let mut tail = vec![0u8; (len - start) as usize];
    rw.seek(SeekFrom::Start(start))?;
    rw.read_exact(&mut tail)?;
    if BillingEvent::from_json_bytes(&tail).is_ok() {
        return Ok(TailRepair::Terminate);
    }
    rw.set_len(start)?;
    rw.sync_all()?;
    Ok(TailRepair::Truncated)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::canonical::{ExtraFields, SignedEnvelope as _};
    use crate::core::idempotency::IdempotencyScope;
    use crate::core::units::AtomicAmount;
    use crate::core::versioning::TAG_BILLING_EVENT;
    use net::adapter::net::identity::EntityKeypair;

    fn signed_event(kp: &EntityKeypair, quote_id: &str) -> BillingEvent {
        let payer = EntityKeypair::from_bytes([9u8; 32]).entity_id().clone();
        let scope = IdempotencyScope {
            caller: payer.clone(),
            provider: kp.entity_id().clone(),
            capability: "prov/tool".into(),
            quote_id: quote_id.to_string(),
        };
        let idem = scope.key();
        let mut ev = BillingEvent {
            object: TAG_BILLING_EVENT.to_string(),
            billing_event_id: BillingEvent::derive_id(&idem),
            idempotency_key: idem,
            capability: "prov/tool".into(),
            invocation_id: None,
            quote_id: quote_id.to_string(),
            transaction: Some("0xabc".into()),
            verification_ref: None,
            payer,
            payee: kp.entity_id().clone(),
            network: "mock:net".into(),
            asset: "musd".into(),
            amount: AtomicAmount::from_u128(2_500),
            occurred_at_ns: 42,
            signature: None,
            extra: ExtraFields::new(),
        };
        ev.sign_with(kp).unwrap();
        ev
    }

    /// M4 safety net: a billing event appended twice (a re-publish after a
    /// lost append) is one charge to every reader.
    #[tokio::test]
    async fn read_all_dedups_a_duplicated_append_by_event_id() {
        let dir = tempfile::tempdir().unwrap();
        let log = BillingLog::new(dir.path().join("b.jsonl"));
        let kp = EntityKeypair::generate();
        let ev = signed_event(&kp, "q1");

        log.append(&ev).await.unwrap();
        log.append(&ev).await.unwrap();

        let events = log.read_all().await.unwrap();
        assert_eq!(events.len(), 1, "one charge per billing_event_id");
        assert_eq!(events[0].billing_event_id, ev.billing_event_id);
    }

    /// Write raw bytes to the end of the log, as an append that stopped
    /// partway would have left them.
    fn tear(path: &Path, bytes: &[u8]) {
        use std::io::Write as _;
        let mut f = std::fs::OpenOptions::new().append(true).open(path).unwrap();
        f.write_all(bytes).unwrap();
    }

    /// PAY-06: an append that stopped partway left an unterminated prefix,
    /// and the retry appended its whole record straight after it. The
    /// joined line failed every later read, permanently. The retry must cut
    /// the torn prefix off first.
    #[tokio::test]
    async fn a_retry_after_a_torn_append_leaves_a_readable_log() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("b.jsonl");
        let log = BillingLog::new(path.clone());
        let kp = EntityKeypair::generate();
        let first = signed_event(&kp, "q1");
        let second = signed_event(&kp, "q2");
        log.append(&first).await.unwrap();

        let whole = canonical_bytes(&second).unwrap();
        tear(&path, &whole[..whole.len() / 2]);

        log.append(&second).await.unwrap();
        let ids: Vec<_> = log
            .read_all()
            .await
            .expect("the retry must leave a readable log")
            .into_iter()
            .map(|e| e.billing_event_id)
            .collect();
        assert_eq!(ids, vec![first.billing_event_id, second.billing_event_id]);
    }

    /// The other half: a record written whole whose newline was lost is a
    /// record, and is kept, terminated, rather than cut off.
    #[tokio::test]
    async fn a_whole_record_missing_only_its_newline_is_kept() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("b.jsonl");
        let log = BillingLog::new(path.clone());
        let kp = EntityKeypair::generate();
        let (first, second, third) = (
            signed_event(&kp, "q1"),
            signed_event(&kp, "q2"),
            signed_event(&kp, "q3"),
        );
        log.append(&first).await.unwrap();
        tear(&path, &canonical_bytes(&second).unwrap());

        log.append(&third).await.unwrap();
        let ids: Vec<_> = log
            .read_all()
            .await
            .unwrap()
            .into_iter()
            .map(|e| e.billing_event_id)
            .collect();
        assert_eq!(
            ids,
            vec![
                first.billing_event_id,
                second.billing_event_id,
                third.billing_event_id
            ]
        );
    }

    /// The append writes through the handle `file_mode` secured, so a
    /// symlink standing where the log should be is refused rather than
    /// followed.
    ///
    /// A writer to a shared parent directory is the threat: replace the
    /// log name with a link and every later signed usage record lands in
    /// a file that writer can read.
    #[cfg(unix)]
    #[tokio::test]
    async fn appending_through_a_symlinked_log_path_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let elsewhere = dir.path().join("attacker-readable.jsonl");
        std::fs::write(&elsewhere, b"").unwrap();
        let log_path = dir.path().join("billing.jsonl");
        std::os::unix::fs::symlink(&elsewhere, &log_path).unwrap();

        let log = BillingLog::new(&log_path);
        let kp = EntityKeypair::generate();
        let err = log
            .append(&signed_event(&kp, "q1"))
            .await
            .expect_err("a symlinked log path must not be appended through");
        assert!(
            matches!(err, BillingError::Io { .. }),
            "expected an I/O refusal, got {err:?}"
        );
        assert!(
            std::fs::read(&elsewhere).unwrap().is_empty(),
            "nothing may be written to the link's target"
        );
    }

    /// Two appends land as two lines: the second open extends the log
    /// rather than truncating it.
    #[tokio::test]
    async fn a_second_append_extends_the_log() {
        let dir = tempfile::tempdir().unwrap();
        let log = BillingLog::new(dir.path().join("b.jsonl"));
        let kp = EntityKeypair::generate();

        log.append(&signed_event(&kp, "q1")).await.unwrap();
        log.append(&signed_event(&kp, "q2")).await.unwrap();

        assert_eq!(log.read_all().await.unwrap().len(), 2);
    }

    /// A log that already exists is **reopened** and appended through —
    /// the second-process-start case, on every platform.
    ///
    /// Nothing else covers this. The test above reuses one `BillingLog`,
    /// so it only ever exercises the *create* path, and everything in
    /// `file_mode` that reopens is either `#[cfg(unix)]` or never
    /// fsyncs. The reopen goes down a different branch entirely
    /// (`open_existing_no_follow` + `restrict_handle`), and on Windows
    /// that branch asks for a hand-picked access mask —
    /// `FILE_APPEND_DATA | READ_CONTROL | WRITE_DAC | SYNCHRONIZE`, with
    /// no `FILE_READ_DATA` — which both the write and the `sync_all`
    /// after it have to be satisfied by. A mask that is one right short
    /// fails here and nowhere else.
    #[tokio::test]
    async fn a_log_left_by_an_earlier_process_is_reopened_and_appended_through() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("billing.jsonl");
        let kp = EntityKeypair::generate();

        // First process: creates the log.
        let first = BillingLog::new(&path);
        first.append(&signed_event(&kp, "q1")).await.unwrap();
        drop(first);

        // Second process: the name already exists, so this reopens.
        // Twice, because the first append is what opens the handle and
        // the second is what proves the held handle stays writable.
        let second = BillingLog::new(&path);
        second
            .append(&signed_event(&kp, "q2"))
            .await
            .expect("appending through a reopened log must work");
        second
            .append(&signed_event(&kp, "q3"))
            .await
            .expect("the held handle must stay writable");

        let events = second.read_all().await.unwrap();
        assert_eq!(events.len(), 3, "the earlier record is extended, not lost");
        assert_eq!(
            events
                .iter()
                .map(|e| e.quote_id.as_str())
                .collect::<Vec<_>>(),
            ["q1", "q2", "q3"],
            "in order, and the reopen appended rather than truncated"
        );
    }
}
