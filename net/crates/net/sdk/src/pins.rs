//! The persistent pin store — local, machine-shared capability consent.
//!
//! Graduated here from the MCP bridge adapter alongside [`crate::consent`]
//! (`MCP_BRIDGE_SDK_PLAN.md` P0): a pin is *local client consent* for a
//! capability — for this user profile on this machine — not remote
//! authorization (the provider's own scope enforcement always wins on top).
//! Two rules govern the design:
//!
//! - **The model must not approve its own future access.** A model-facing
//!   request surface (e.g. the MCP shim's `net_request_pin`) only ever writes
//!   a *pending* record; moving `pending → approved` happens exclusively
//!   through the operator CLI (`net mcp pin approve`), outside the model
//!   loop. This store has no "approve" path reachable from a request.
//! - **State is shared across consumers on the machine.** The machine-shared
//!   store is a per-user JSON file every shim and the pin CLI read/write.
//!   Writes are atomic (temp + rename) so a concurrent reader never sees a
//!   half-written file, and every read-modify-write goes through
//!   [`PinStore::mutate`] under a cross-process advisory lock, so a stale
//!   snapshot can never clobber a concurrent change and resurrect a removed
//!   consent decision. A raw [`PinStore::save`] is a compare-and-swap under
//!   the same lock: it refuses ([`PinStoreError::Stale`]) once the file has
//!   changed since its snapshot was read. The file is owner-only (0600 on
//!   Unix).
//!
//! **The lock protocol is the contract** (bridge-SDK doctrine #1): this is the
//! only implementation, ever — adapters and language bindings consume it from
//! here and never open the store file directly.
//!
//! The store keys on a capability's [`CapabilityId`] display form
//! (`provider/capability`), so a pin is bound to a specific provider — never a
//! bare capability name that could silently repoint.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use fs2::FileExt;
use serde::{Deserialize, Serialize};

use crate::consent::CapabilityId;

/// The per-user default pin-store path: `<local data dir>/net-mesh/mcp-pins.json`,
/// falling back to `<home>/net-mesh/mcp-pins.json` when no data-local directory
/// resolves.
///
/// This is the single machine-shared store every consumer converges on — the
/// `net mcp` CLI, a running `net mcp serve` shim, and any SDK client (e.g. a
/// Hermes plugin) — so an approval made through one path is honored by all.
/// Resolving it in one place (bridge-SDK doctrine #1) is what keeps them from
/// silently drifting onto different files. Returns `None` only when neither a
/// data-local nor a home directory can be determined; the caller then requires
/// an explicit path.
pub fn default_pin_store_path() -> Option<PathBuf> {
    dirs::data_local_dir()
        .or_else(dirs::home_dir)
        .map(|d| d.join("net-mesh").join("mcp-pins.json"))
}

/// Whether a pin has been approved by the operator, or is still awaiting it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PinState {
    /// Requested (by the model, via a request surface such as the MCP shim's
    /// `net_request_pin`) but not yet approved. Grants nothing.
    Pending,
    /// Approved out-of-band by the operator. Satisfies the consent gate.
    Approved,
}

impl PinState {
    /// The stable wire/string form (`"pending"` / `"approved"`) — the same
    /// spelling `#[serde(rename_all = "snake_case")]` persists. The one source
    /// of the pin-state vocabulary: language bindings marshal this rather than
    /// re-tabulating the strings (bridge-SDK doctrine #1).
    pub fn as_str(self) -> &'static str {
        match self {
            PinState::Pending => "pending",
            PinState::Approved => "approved",
        }
    }
}

/// A failure loading or saving the pin store.
///
/// Non-exhaustive: a variant may be added (as `Stale` was) without breaking
/// a caller, so match with a wildcard arm.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum PinStoreError {
    /// An I/O error reading or writing the store file.
    #[error("pin store I/O error at {path}: {reason}")]
    Io {
        /// The file path involved.
        path: String,
        /// The stringified underlying I/O error.
        reason: String,
    },
    /// The store file exists but does not parse as a pin store.
    #[error("pin store at {path} is corrupt: {reason}")]
    Corrupt {
        /// The file path involved.
        path: String,
        /// Why it failed to parse.
        reason: String,
    },
    /// The new snapshot was renamed into place — it is **visible** to every
    /// reader — but the durability barrier that commits the rename to disk
    /// failed, so a crash or power loss may still revert to the previous
    /// store (on POSIX, the parent directory's fsync failed). The change is
    /// **not acknowledged**: a caller must not report it as committed, and
    /// retrying the same mutation is safe (pin operations are idempotent).
    #[error("pin store at {path} was updated but not durably committed: {reason}")]
    NotDurable {
        /// The file path involved.
        path: String,
        /// The stringified durability-barrier failure.
        reason: String,
    },
    /// [`PinStore::save`] refused to publish: the store file changed after
    /// this snapshot was loaded (or last saved), so publishing it would
    /// silently undo that change — e.g. resurrect an approval another
    /// process just removed. Nothing was written. Reload and reapply, or
    /// use [`PinStore::mutate`], which does both under the store lock.
    #[error("pin store at {path} changed since this snapshot was loaded; reload it or use mutate")]
    Stale {
        /// The file path involved.
        path: String,
    },
}

/// Holds the cross-process advisory lock on the pin store's `.lock` sidecar
/// for the lifetime of a [`PinStore::mutate`] transaction. Dropping it closes
/// the file descriptor, which releases the OS lock.
struct LockGuard {
    _file: std::fs::File,
}

impl LockGuard {
    async fn acquire(store_path: &Path) -> Result<Self, PinStoreError> {
        // Append ".lock" to the raw OS path bytes rather than the lossy
        // `display()` form, so the sidecar sits next to the store even for a
        // non-UTF-8 path. `display` below is only for error messages.
        let mut lock_os = store_path.as_os_str().to_os_string();
        lock_os.push(".lock");
        let lock_path = PathBuf::from(lock_os);
        let display = lock_path.display().to_string();
        // Open (creating) the lock file on a blocking thread — a bounded op
        // that never waits on the lock itself. A lock file: created if absent,
        // never written to or truncated — only its advisory lock matters.
        // `truncate(false)` is explicit so we never clobber a sibling process's
        // lock file content.
        let open_path = lock_path.clone();
        let open_display = display.clone();
        let file = tokio::task::spawn_blocking(move || -> std::io::Result<std::fs::File> {
            if let Some(parent) = open_path.parent() {
                if !parent.as_os_str().is_empty() {
                    std::fs::create_dir_all(parent)?;
                }
            }
            std::fs::OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(false)
                .open(&open_path)
        })
        .await
        .map_err(|e| PinStoreError::Io {
            path: open_display.clone(),
            reason: format!("pin-store lock task panicked: {e}"),
        })?
        .map_err(|e| PinStoreError::Io {
            path: open_display,
            reason: e.to_string(),
        })?;

        // Acquire the cross-process exclusive lock by polling `try_lock_exclusive`
        // with async backoff, NOT by blocking a thread on `lock_exclusive`. A
        // blocking acquire parks a `spawn_blocking` pool thread for the whole
        // wait; with enough contending mutators that starves the very pool the
        // lock holder's own `tokio::fs` load/save needs, so the holder can never
        // run its I/O to release the lock — a deadlock. An async sleep parks no
        // thread, so waiters never compete with the holder's I/O. The `File`
        // keeps the lock until it (and thus its fd) is dropped — safe to hold
        // across the transaction's awaits. The store's advisory lock is still
        // what serializes writers.
        let contended = fs2::lock_contended_error().kind();
        let mut backoff = std::time::Duration::from_millis(1);
        const MAX_BACKOFF: std::time::Duration = std::time::Duration::from_millis(50);
        loop {
            match file.try_lock_exclusive() {
                Ok(()) => return Ok(Self { _file: file }),
                Err(e) if e.kind() == contended => {
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(MAX_BACKOFF);
                }
                Err(e) => {
                    return Err(PinStoreError::Io {
                        path: display,
                        reason: e.to_string(),
                    });
                }
            }
        }
    }
}

/// Run a store commit on the blocking pool.
///
/// A commit that has STARTED runs to completion even if the returned future
/// is dropped (Tokio never aborts started blocking work), which is what lets
/// [`PinStore::mutate`] hand it the lock guard (CONSENT-01). A commit that
/// is still QUEUED when the future is dropped does not run at all: it is
/// abandoned, publishes nothing, and its captured lock guard is released
/// when the task is reached. Detaching it instead published a mutation whose
/// caller had already been cancelled — with no one left to learn whether
/// it landed.
async fn spawn_commit(
    path: &Path,
    commit: impl FnOnce() -> Result<(), PinStoreError> + Send + 'static,
) -> Result<(), PinStoreError> {
    use std::sync::atomic::{AtomicU8, Ordering};
    const QUEUED: u8 = 0;
    const RUNNING: u8 = 1;
    const ABANDONED: u8 = 2;

    /// Marks a still-queued commit abandoned when the awaiting future goes.
    struct AbandonIfQueued(std::sync::Arc<AtomicU8>);
    impl Drop for AbandonIfQueued {
        fn drop(&mut self) {
            let _ = self
                .0
                .compare_exchange(QUEUED, ABANDONED, Ordering::AcqRel, Ordering::Acquire);
        }
    }

    let state = std::sync::Arc::new(AtomicU8::new(QUEUED));
    let task_state = std::sync::Arc::clone(&state);
    let _abandon = AbandonIfQueued(state);
    tokio::task::spawn_blocking(move || {
        if task_state
            .compare_exchange(QUEUED, RUNNING, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            // Abandoned while queued: publish nothing (`commit`, and any
            // lock guard it captured, drop here).
            return Ok(());
        }
        commit()
    })
    .await
    .map_err(|e| PinStoreError::Io {
        path: path.display().to_string(),
        reason: format!("pin-store commit task panicked: {e}"),
    })?
}

/// Test-only seams inside a commit: a pause between the fsynced staging write
/// and the rename that publishes it (the window CONSENT-01 is about), and an
/// injected durability-barrier failure (CONSENT-02).
#[cfg(test)]
mod commit_hooks {
    use std::collections::HashMap;
    use std::path::{Path, PathBuf};
    use std::sync::mpsc;
    use std::time::Duration;

    pub(super) struct Pause {
        /// Signalled when a commit to the path reaches the pause point.
        pub(super) entered: mpsc::Sender<()>,
        /// The commit resumes when this receives (or after a bounded wait,
        /// so a failing test cannot wedge a blocking thread forever).
        pub(super) release: mpsc::Receiver<()>,
    }

    static PAUSES: parking_lot::Mutex<Option<HashMap<PathBuf, Pause>>> =
        parking_lot::Mutex::new(None);

    /// Pause the next commit to `path` (one-shot).
    pub(super) fn install(path: &Path, pause: Pause) {
        PAUSES
            .lock()
            .get_or_insert_with(HashMap::new)
            .insert(path.to_path_buf(), pause);
    }

    static BARRIER_FAILURES: parking_lot::Mutex<Vec<PathBuf>> = parking_lot::Mutex::new(Vec::new());

    /// Make the next durability barrier for `path` fail (one-shot).
    pub(super) fn fail_next_barrier(path: &Path) {
        BARRIER_FAILURES.lock().push(path.to_path_buf());
    }

    pub(super) fn take_barrier_failure(path: &Path) -> bool {
        let mut failures = BARRIER_FAILURES.lock();
        match failures.iter().position(|p| p == path) {
            Some(i) => {
                failures.swap_remove(i);
                true
            }
            None => false,
        }
    }

    pub(super) fn before_publish(path: &Path) {
        let pause = PAUSES.lock().as_mut().and_then(|m| m.remove(path));
        if let Some(p) = pause {
            let _ = p.entered.send(());
            let _ = p.release.recv_timeout(Duration::from_secs(30));
        }
    }
}

/// The persisted, machine-shared set of pins.
#[derive(Debug, Clone)]
pub struct PinStore {
    path: PathBuf,
    /// Keyed by `CapabilityId` display form for stable, provider-bound records.
    pins: BTreeMap<String, PinState>,
    /// The exact file bytes this snapshot was loaded from (or last saved
    /// as); `None` when the file did not exist. [`save`](Self::save)
    /// publishes only while the file still holds exactly these bytes.
    baseline: Option<Vec<u8>>,
}

// On-disk shape. A struct wrapper (not a bare map) leaves room for a future
// schema version / metadata without a breaking format change.
#[derive(Serialize, Deserialize, Default)]
struct PinFile {
    #[serde(default)]
    pins: Vec<StoredPin>,
}

#[derive(Serialize, Deserialize)]
struct StoredPin {
    cap_id: String,
    state: PinState,
}

impl PinStore {
    /// Load the store at `path`. A missing file is an **empty** store (the
    /// common first-run case), not an error; a present-but-unparseable file is
    /// [`PinStoreError::Corrupt`] so a typo never silently drops pins.
    pub async fn load(path: impl Into<PathBuf>) -> Result<Self, PinStoreError> {
        let path = path.into();
        match tokio::fs::read(&path).await {
            Ok(bytes) => {
                let file: PinFile =
                    serde_json::from_slice(&bytes).map_err(|e| PinStoreError::Corrupt {
                        path: path.display().to_string(),
                        reason: e.to_string(),
                    })?;
                let pins = file.pins.into_iter().map(|p| (p.cap_id, p.state)).collect();
                Ok(Self {
                    path,
                    pins,
                    baseline: Some(bytes),
                })
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Self {
                path,
                pins: BTreeMap::new(),
                baseline: None,
            }),
            Err(e) => Err(PinStoreError::Io {
                path: path.display().to_string(),
                reason: e.to_string(),
            }),
        }
    }

    /// Persist the store atomically: write a sibling temp file, then rename it
    /// over the target (an atomic replace on both Unix and Windows), so a
    /// concurrent reader sees either the old or the new file, never a partial.
    ///
    /// This publishes the whole snapshot; it does not merge. It is therefore a
    /// **compare-and-swap**: under the store's cross-process lock it re-reads
    /// the file and publishes only if the file still holds exactly the bytes
    /// this snapshot was loaded from (or last saved as). If anything changed
    /// it — another process's [`mutate`](Self::mutate), the pin CLI — the save
    /// is refused with [`PinStoreError::Stale`] and nothing is written, so a
    /// stale snapshot can never undo a newer decision (resurrect a removed
    /// approval). Prefer [`mutate`](Self::mutate) for read-modify-write: it
    /// cannot go stale.
    ///
    /// After a successful save (or a [`NotDurable`](PinStoreError::NotDurable)
    /// one, whose snapshot is already visible) this handle's baseline is the
    /// snapshot just published, so saving the same handle again works. A save
    /// whose future is dropped mid-commit still completes under the lock, but
    /// the handle keeps its old baseline and its next save is refused as
    /// stale — reload it.
    pub async fn save(&mut self) -> Result<(), PinStoreError> {
        let published = self.encode()?;
        let guard = LockGuard::acquire(&self.path).await?;
        let store = self.clone();
        let result = spawn_commit(&self.path, move || {
            let _guard = guard;
            store.check_unchanged_blocking()?;
            store.save_blocking()
        })
        .await;
        if matches!(result, Ok(()) | Err(PinStoreError::NotDurable { .. })) {
            self.baseline = Some(published);
        }
        result
    }

    /// Refuse with [`PinStoreError::Stale`] unless the store file still holds
    /// exactly this snapshot's `baseline` bytes. Run with
    /// the store lock held, so the answer stays true until the publish.
    fn check_unchanged_blocking(&self) -> Result<(), PinStoreError> {
        let current = match std::fs::read(&self.path) {
            Ok(bytes) => Some(bytes),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
            Err(e) => {
                return Err(PinStoreError::Io {
                    path: self.path.display().to_string(),
                    reason: e.to_string(),
                })
            }
        };
        if current == self.baseline {
            Ok(())
        } else {
            Err(PinStoreError::Stale {
                path: self.path.display().to_string(),
            })
        }
    }

    /// The on-disk encoding of this snapshot (deterministic: the pins are a
    /// `BTreeMap`, so equal snapshots encode to equal bytes).
    fn encode(&self) -> Result<Vec<u8>, PinStoreError> {
        let file = PinFile {
            pins: self
                .pins
                .iter()
                .map(|(cap_id, state)| StoredPin {
                    cap_id: cap_id.clone(),
                    state: *state,
                })
                .collect(),
        };
        serde_json::to_vec_pretty(&file).map_err(|e| PinStoreError::Io {
            path: self.path.display().to_string(),
            reason: format!("serialize pin store: {e}"),
        })
    }

    /// The synchronous body of [`save`](Self::save): staging write, fsync,
    /// rename. Run on the blocking pool — and, under [`mutate`](Self::mutate),
    /// inside the one task that also owns the store lock.
    fn save_blocking(&self) -> Result<(), PinStoreError> {
        use std::io::Write as _;
        let io_err = |e: std::io::Error| PinStoreError::Io {
            path: self.path.display().to_string(),
            reason: e.to_string(),
        };

        if let Some(parent) = self.path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent).map_err(io_err)?;
            }
        }

        let bytes = self.encode()?;

        // An exclusively-created, per-save-unique staging file named after the
        // **full** store filename (`<file>.tmp.<pid>.<seq>`), owner-only (0600)
        // from the start — the store records security-sensitive consent
        // decisions, so it must never be even briefly world-/group-readable.
        // Never `with_extension`: that replaced the extension, so
        // `profile.json` and `profile.pins` staged through one shared
        // `profile.tmp.<pid>` and could publish each other's bytes, while their
        // full-filename `.lock` sidecars never serialized them (PSTORE-03).
        // `create_new` means a stale or concurrent temp is skipped, never
        // truncated. See `crate::store_file`.
        let (tmp, mut f) = crate::store_file::create_staging(&self.path).map_err(io_err)?;
        // Write, fsync, then atomically rename. `sync_all` before the rename so
        // a crash right after the rename can never surface an empty/truncated
        // store — the bytes are durable before they become the live file.
        let written = f
            .write_all(&bytes)
            .and_then(|()| f.flush())
            .and_then(|()| f.sync_all());
        drop(f);

        #[cfg(test)]
        commit_hooks::before_publish(&self.path);

        let result = written.and_then(|()| std::fs::rename(&tmp, &self.path));
        // On any failure, remove the temp so a failed save never leaks a
        // `.tmp.<pid>.<seq>` sibling in the store directory.
        if result.is_err() {
            let _ = std::fs::remove_file(&tmp);
        }
        result.map_err(io_err)?;

        // Published. `rename` only updates the directory entry in memory: on
        // POSIX, without an fsync of the parent directory a power loss can
        // bring back the previous store — e.g. resurrect an approval the
        // operator was just told was rejected (CONSENT-02). The barrier is
        // part of the commit, so its failure fails the save with
        // `NotDurable` rather than being acknowledged as success.
        #[cfg(test)]
        if commit_hooks::take_barrier_failure(&self.path) {
            return Err(PinStoreError::NotDurable {
                path: self.path.display().to_string(),
                reason: "injected durability-barrier failure (test seam)".to_string(),
            });
        }
        crate::store_file::durability_barrier(&self.path).map_err(|e| PinStoreError::NotDurable {
            path: self.path.display().to_string(),
            reason: e.to_string(),
        })
    }

    /// Atomically apply a mutation under a **cross-process exclusive lock**, so
    /// a concurrent pin CLI invocation or another shim can't interleave its
    /// own load→save and clobber this one — in particular, a stale snapshot
    /// must never resurrect a just-removed approval. The lock is held for the
    /// whole load → apply → save; read-only [`load`](Self::load) needs no lock
    /// (the atomic rename prevents torn reads). Returns the closure's result.
    ///
    /// The lock is taken on a sidecar `.lock` file, not the store itself, since
    /// the atomic-rename save replaces the store file and would drop a lock
    /// held on it.
    ///
    /// **Cancellation-safe.** Dropping the returned future before the commit
    /// starts publishes nothing. Once the commit has started it always runs to
    /// completion *with the lock still held*: the staging write, fsync and
    /// rename run as one blocking task that owns the lock guard, so the lock
    /// is released only after that filesystem work finishes, never when the
    /// waiter goes away. (Releasing it on cancellation let a later rejection
    /// in another process commit first, after which the orphaned rename
    /// landed and reinstated the older, still-approved snapshot — CONSENT-01.)
    pub async fn mutate<R, F>(path: impl Into<PathBuf>, f: F) -> Result<R, PinStoreError>
    where
        F: FnOnce(&mut PinStore) -> R,
    {
        let path = path.into();
        let guard = LockGuard::acquire(&path).await?;
        let mut store = PinStore::load(&path).await?;
        let result = f(&mut store);
        // The guard moves INTO the commit task and drops only when that task
        // returns — whether or not anyone is still awaiting it.
        spawn_commit(&path, move || {
            let _guard = guard;
            store.save_blocking()
        })
        .await?;
        Ok(result)
    }

    /// The store's file path.
    pub fn path(&self) -> &std::path::Path {
        &self.path
    }

    /// Record a pin **request** (model-callable). Adds a `Pending` record if
    /// the capability has no record yet; if one already exists (pending or
    /// approved) it is left unchanged — a request never upgrades a pin. Returns
    /// the resulting state.
    pub fn request(&mut self, id: &CapabilityId) -> PinState {
        *self.pins.entry(id.display()).or_insert(PinState::Pending)
    }

    /// **Approve** a pin (operator-only). Creates the record if absent (an
    /// operator may pre-approve). Returns `true` if this changed the state.
    pub fn approve(&mut self, id: &CapabilityId) -> bool {
        let prev = self.pins.insert(id.display(), PinState::Approved);
        prev != Some(PinState::Approved)
    }

    /// **Reject / remove** a pin entirely (operator-only). Returns `true` if a
    /// record was removed.
    pub fn remove(&mut self, id: &CapabilityId) -> bool {
        self.pins.remove(&id.display()).is_some()
    }

    /// Is `id` approved?
    pub fn is_approved(&self, id: &CapabilityId) -> bool {
        self.pins.get(&id.display()) == Some(&PinState::Approved)
    }

    /// The state of `id`, if it has a record.
    pub fn state(&self, id: &CapabilityId) -> Option<PinState> {
        self.pins.get(&id.display()).copied()
    }

    /// Every approved capability (parseable ids only).
    pub fn approved(&self) -> Vec<CapabilityId> {
        self.ids_in(PinState::Approved)
    }

    /// Every pending capability (parseable ids only).
    pub fn pending(&self) -> Vec<CapabilityId> {
        self.ids_in(PinState::Pending)
    }

    /// All records as `(id, state)` (parseable ids only), for `pin list`.
    pub fn list(&self) -> Vec<(CapabilityId, PinState)> {
        self.pins
            .iter()
            .filter_map(|(raw, state)| CapabilityId::parse(raw).ok().map(|id| (id, *state)))
            .collect()
    }

    fn ids_in(&self, want: PinState) -> Vec<CapabilityId> {
        self.pins
            .iter()
            .filter(|(_, s)| **s == want)
            .filter_map(|(raw, _)| CapabilityId::parse(raw).ok())
            .collect()
    }
}

// ---------------------------------------------------------------------------
// Change subscription (feature `pin-watch`)
// ---------------------------------------------------------------------------

/// The approved-set delta between two snapshots of the store — what a
/// subscriber acts on: promote the `added`, retire the `removed`.
#[cfg(feature = "pin-watch")]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PinChange {
    /// Capabilities newly `approved` since the last event.
    pub added: Vec<CapabilityId>,
    /// Capabilities no longer `approved` (rejected / removed).
    pub removed: Vec<CapabilityId>,
}

/// Signal from the notify callback to [`PinWatcher::next`]: either a file event
/// that may be a store change, or a backend error/shutdown that ends the
/// subscription (so `next()` returns `None` rather than blocking forever if the
/// backend stops delivering).
#[cfg(feature = "pin-watch")]
enum WatchSignal {
    Dirty,
    Backend,
}

/// What one watcher event means for the subscription.
///
/// - The watched directory itself removed or renamed away ends it
///   (PSTORE-02). Linux reports that as a SUCCESSFUL event naming the
///   directory, then drops the watch; filtered by the store's filename, it
///   was discarded, nothing watched the replacement directory, and `next()`
///   waited forever instead of returning `None`.
/// - A read-only access is not a change (PSTORE-01). Linux reports every
///   open of the store, including the watcher's own reload, so treating it
///   as dirty fed each reload back into the next, without end. A close after
///   writing still counts.
/// - Any other event that names the store file (or carries no path, which
///   some backends emit for directory-level changes) may be a change.
#[cfg(feature = "pin-watch")]
fn classify_event(
    event: &notify::Event,
    dir: &std::path::Path,
    want: Option<&std::ffi::OsStr>,
) -> Option<WatchSignal> {
    use notify::event::{AccessKind, AccessMode, EventKind, ModifyKind};
    let names_dir = event.paths.iter().any(|p| p == dir);
    match event.kind {
        EventKind::Remove(_) | EventKind::Modify(ModifyKind::Name(_)) if names_dir => {
            return Some(WatchSignal::Backend);
        }
        EventKind::Access(AccessKind::Close(AccessMode::Write)) => {}
        EventKind::Access(_) => return None,
        _ => {}
    }
    let touches = event.paths.is_empty() || event.paths.iter().any(|p| p.file_name() == want);
    touches.then_some(WatchSignal::Dirty)
}

/// A live subscription to approved-pin changes in the machine-shared store.
///
/// Backed by an OS file watcher over the store's directory (**not** polling),
/// so a change made by ANY process — `net mcp pin approve`, a running shim,
/// another SDK client — arrives as a push event. Each [`PinWatcher::next`]
/// resolves to the approved-set delta; file changes that don't alter the
/// approved set (e.g. a new *pending* request) are absorbed silently.
#[cfg(feature = "pin-watch")]
pub struct PinWatcher {
    path: PathBuf,
    // The watcher is kept alive here; dropping it stops the subscription.
    _watcher: notify::RecommendedWatcher,
    dirty_rx: tokio::sync::mpsc::UnboundedReceiver<WatchSignal>,
    approved: std::collections::HashSet<CapabilityId>,
}

#[cfg(feature = "pin-watch")]
impl PinWatcher {
    /// Debounce window: coalesce the burst of events a single atomic save
    /// (temp write + rename) generates into one reload.
    const DEBOUNCE: std::time::Duration = std::time::Duration::from_millis(120);

    /// Await the next approved-set change, or `None` once the watcher backend
    /// stops (e.g. the watched directory is removed) or this handle is dropped.
    pub async fn next(&mut self) -> Option<PinChange> {
        loop {
            // Wait for a file event; a backend error/shutdown ends the stream.
            match self.dirty_rx.recv().await? {
                WatchSignal::Backend => return None,
                WatchSignal::Dirty => {}
            }
            // Coalesce the save burst, ending the stream if the backend died
            // mid-burst.
            if self.drain_burst() {
                return None;
            }
            tokio::time::sleep(Self::DEBOUNCE).await;
            if self.drain_burst() {
                return None;
            }

            // Reload and diff the approved set. A transient read / corrupt error
            // is not a verdict — wait for the next event rather than emit
            // spurious removals.
            let store = match PinStore::load(self.path.clone()).await {
                Ok(s) => s,
                Err(_) => continue,
            };
            let now: std::collections::HashSet<CapabilityId> =
                store.approved().into_iter().collect();
            let change = diff_approved(&self.approved, &now);
            self.approved = now;
            if !change.added.is_empty() || !change.removed.is_empty() {
                return Some(change);
            }
        }
    }

    /// Drain buffered signals (coalescing the save burst). Returns `true` if a
    /// backend error/shutdown signal was among them — the caller then ends the
    /// stream (`next()` returns `None`).
    fn drain_burst(&mut self) -> bool {
        let mut backend_gone = false;
        while let Ok(sig) = self.dirty_rx.try_recv() {
            if matches!(sig, WatchSignal::Backend) {
                backend_gone = true;
            }
        }
        backend_gone
    }
}

/// Diff two approved-sets into a [`PinChange`] with `added` / `removed` in a
/// **stable order** (by `CapabilityId::display()`). `HashSet::difference` yields
/// arbitrary order, so without this the payload — and any downstream handling or
/// test asserting on it — could flap across runs.
#[cfg(feature = "pin-watch")]
fn diff_approved(
    old: &std::collections::HashSet<CapabilityId>,
    now: &std::collections::HashSet<CapabilityId>,
) -> PinChange {
    let mut added: Vec<CapabilityId> = now.difference(old).cloned().collect();
    let mut removed: Vec<CapabilityId> = old.difference(now).cloned().collect();
    added.sort_by_key(|a| a.display());
    removed.sort_by_key(|a| a.display());
    PinChange { added, removed }
}

#[cfg(feature = "pin-watch")]
impl PinStore {
    /// Snapshot the currently-approved capabilities AND begin watching for
    /// changes, atomically — so a subscriber promotes the snapshot and then
    /// consumes only subsequent [`PinChange`] deltas, with no gap or double
    /// registration. The snapshot is a fresh read of the same file
    /// `net mcp pin` writes.
    pub async fn snapshot_and_watch(
        path: impl Into<PathBuf>,
    ) -> Result<(Vec<CapabilityId>, PinWatcher), PinStoreError> {
        use notify::Watcher;

        let path = path.into();
        // Watch the store's DIRECTORY: the atomic temp+rename replaces the file
        // inode, so watching the file itself would miss the rename. Ensure the
        // directory exists first — the store's own save creates it lazily, but
        // the watcher needs it up front.
        let dir = match path.parent() {
            Some(p) if !p.as_os_str().is_empty() => p.to_path_buf(),
            _ => PathBuf::from("."),
        };
        tokio::fs::create_dir_all(&dir)
            .await
            .map_err(|e| PinStoreError::Io {
                path: dir.display().to_string(),
                reason: e.to_string(),
            })?;
        let want = path.file_name().map(|n| n.to_os_string());

        let (tx, dirty_rx) = tokio::sync::mpsc::unbounded_channel();
        let watched_dir = dir.clone();
        let mut watcher = notify::recommended_watcher(move |res: notify::Result<notify::Event>| {
            match res {
                Ok(event) => {
                    if let Some(signal) = classify_event(&event, &watched_dir, want.as_deref()) {
                        let _ = tx.send(signal);
                    }
                }
                // A backend error can mean the watch has stopped delivering events
                // — signal termination so `next()` returns None instead of
                // blocking forever on `recv()`.
                Err(_) => {
                    let _ = tx.send(WatchSignal::Backend);
                }
            }
        })
        .map_err(|e| PinStoreError::Io {
            path: dir.display().to_string(),
            reason: format!("pin watcher init: {e}"),
        })?;
        watcher
            .watch(&dir, notify::RecursiveMode::NonRecursive)
            .map_err(|e| PinStoreError::Io {
                path: dir.display().to_string(),
                reason: format!("pin watch: {e}"),
            })?;

        let store = PinStore::load(path.clone()).await?;
        let approved = store.approved();
        let baseline: std::collections::HashSet<CapabilityId> = approved.iter().cloned().collect();
        Ok((
            approved,
            PinWatcher {
                path,
                _watcher: watcher,
                dirty_rx,
                approved: baseline,
            },
        ))
    }

    /// Begin watching for approved-set changes, discarding the initial
    /// snapshot. Convenience over [`snapshot_and_watch`](Self::snapshot_and_watch) when the caller has
    /// already read the current set.
    pub async fn watch(path: impl Into<PathBuf>) -> Result<PinWatcher, PinStoreError> {
        Ok(Self::snapshot_and_watch(path).await?.1)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cap(s: &str) -> CapabilityId {
        CapabilityId::parse(s).unwrap()
    }

    fn store_path() -> (tempfile::TempDir, PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("nested").join("pins.json");
        (dir, path)
    }

    #[cfg(feature = "pin-watch")]
    #[test]
    fn diff_approved_orders_added_and_removed_by_display() {
        use std::collections::HashSet;
        // Disjoint sets: `added` = all of `now`, `removed` = all of `old`, each
        // inserted out of order so a stable payload can only come from sorting.
        let old: HashSet<CapabilityId> = [cap("p/b"), cap("p/y"), cap("p/m")].into_iter().collect();
        let now: HashSet<CapabilityId> = [cap("p/c"), cap("p/a"), cap("p/z")].into_iter().collect();
        let change = diff_approved(&old, &now);
        assert_eq!(
            change.added.iter().map(|c| c.display()).collect::<Vec<_>>(),
            vec!["p/a", "p/c", "p/z"],
        );
        assert_eq!(
            change
                .removed
                .iter()
                .map(|c| c.display())
                .collect::<Vec<_>>(),
            vec!["p/b", "p/m", "p/y"],
        );
    }

    /// PSTORE-01 / PSTORE-02, as Linux's inotify backend reports them (so the
    /// verdicts hold on every workstation, not just a Linux one).
    #[cfg(feature = "pin-watch")]
    #[test]
    fn watcher_events_are_classified_by_what_they_mean() {
        use notify::event::{
            AccessKind, AccessMode, CreateKind, DataChange, EventKind, ModifyKind, RemoveKind,
        };
        let dir = std::path::Path::new("/store");
        let file = dir.join("pins.json");
        let want = Some(std::ffi::OsStr::new("pins.json"));
        let on = |kind: EventKind, path: &std::path::Path| {
            classify_event(
                &notify::Event::new(kind).add_path(path.to_path_buf()),
                dir,
                want,
            )
        };
        // PSTORE-01: opening (or reading) the store is not a change; the
        // watcher's own reload must not re-trigger it.
        assert!(on(EventKind::Access(AccessKind::Open(AccessMode::Any)), &file).is_none());
        assert!(on(EventKind::Access(AccessKind::Read), &file).is_none());
        assert!(on(
            EventKind::Access(AccessKind::Close(AccessMode::Read)),
            &file
        )
        .is_none());
        // Mutations still are.
        for kind in [
            EventKind::Modify(ModifyKind::Data(DataChange::Any)),
            EventKind::Create(CreateKind::File),
            EventKind::Access(AccessKind::Close(AccessMode::Write)),
        ] {
            assert!(
                matches!(on(kind, &file), Some(WatchSignal::Dirty)),
                "{kind:?}"
            );
        }
        // PSTORE-02: the watched directory removed or renamed away ends the
        // subscription.
        assert!(matches!(
            on(EventKind::Remove(RemoveKind::Folder), dir),
            Some(WatchSignal::Backend)
        ));
        assert!(matches!(
            on(
                EventKind::Modify(ModifyKind::Name(notify::event::RenameMode::Any)),
                dir
            ),
            Some(WatchSignal::Backend)
        ));
        // Another file in the directory is neither.
        assert!(on(
            EventKind::Modify(ModifyKind::Data(DataChange::Any)),
            &dir.join("other.json")
        )
        .is_none());
    }

    #[cfg(feature = "pin-watch")]
    #[tokio::test]
    async fn watch_emits_approved_set_deltas() {
        use std::time::Duration;
        let (_dir, path) = store_path();
        // Seed one approved pin before subscribing.
        PinStore::mutate(path.clone(), |s| s.approve(&cap("a/x")))
            .await
            .unwrap();

        let (snapshot, mut watcher) = PinStore::snapshot_and_watch(path.clone()).await.unwrap();
        assert_eq!(snapshot, vec![cap("a/x")]);

        // A cross-handle approval (as `net mcp pin approve` would) surfaces as an
        // `added` delta, not a poll.
        PinStore::mutate(path.clone(), |s| s.approve(&cap("a/y")))
            .await
            .unwrap();
        let change = tokio::time::timeout(Duration::from_secs(5), watcher.next())
            .await
            .expect("watcher fired within 5s")
            .expect("watcher still live");
        assert_eq!(change.added, vec![cap("a/y")]);
        assert!(change.removed.is_empty(), "{change:?}");

        // Removing one surfaces as a `removed` delta.
        PinStore::mutate(path.clone(), |s| s.remove(&cap("a/x")))
            .await
            .unwrap();
        let change = tokio::time::timeout(Duration::from_secs(5), watcher.next())
            .await
            .expect("watcher fired within 5s")
            .expect("watcher still live");
        assert_eq!(change.removed, vec![cap("a/x")]);
        assert!(change.added.is_empty(), "{change:?}");
    }

    #[test]
    fn default_path_is_the_shared_net_mesh_file() {
        // On any dev/CI host a data-local or home dir resolves, so the default
        // is present and ends with the one canonical machine-shared location
        // the CLI, shim, and SDK clients all converge on.
        let path = default_pin_store_path().expect("a data-local or home dir must resolve");
        assert!(
            path.ends_with(std::path::Path::new("net-mesh").join("mcp-pins.json")),
            "unexpected default pin-store path: {}",
            path.display()
        );
    }

    #[tokio::test]
    async fn missing_file_loads_empty() {
        let (_dir, path) = store_path();
        let store = PinStore::load(&path).await.unwrap();
        assert!(store.approved().is_empty());
        assert!(store.pending().is_empty());
    }

    #[tokio::test]
    async fn request_creates_pending_and_does_not_grant() {
        let (_dir, path) = store_path();
        let mut store = PinStore::load(&path).await.unwrap();
        let id = cap("b/echo");
        assert_eq!(store.request(&id), PinState::Pending);
        assert!(!store.is_approved(&id), "a request must not grant consent");
        assert_eq!(store.pending(), vec![id.clone()]);
        // A second request does not upgrade it.
        assert_eq!(store.request(&id), PinState::Pending);
    }

    #[tokio::test]
    async fn request_never_upgrades_an_approved_pin() {
        let (_dir, path) = store_path();
        let mut store = PinStore::load(&path).await.unwrap();
        let id = cap("b/echo");
        assert!(store.approve(&id));
        // The model requesting again must not disturb an approved pin.
        assert_eq!(store.request(&id), PinState::Approved);
        assert!(store.is_approved(&id));
    }

    #[tokio::test]
    async fn approve_then_persist_is_visible_to_a_fresh_load() {
        let (_dir, path) = store_path();
        {
            let mut store = PinStore::load(&path).await.unwrap();
            store.request(&cap("b/echo"));
            assert!(store.approve(&cap("b/secret")));
            store.save().await.unwrap();
        }
        // A separate load (another shim / the pin CLI) sees the same state.
        let reloaded = PinStore::load(&path).await.unwrap();
        assert!(reloaded.is_approved(&cap("b/secret")));
        assert!(!reloaded.is_approved(&cap("b/echo")));
        assert_eq!(reloaded.pending(), vec![cap("b/echo")]);
        assert_eq!(reloaded.approved(), vec![cap("b/secret")]);
    }

    #[tokio::test]
    async fn remove_deletes_the_record() {
        let (_dir, path) = store_path();
        let mut store = PinStore::load(&path).await.unwrap();
        let id = cap("b/echo");
        store.approve(&id);
        assert!(store.remove(&id));
        assert!(!store.is_approved(&id));
        assert!(!store.remove(&id), "removing again is a no-op");
    }

    #[tokio::test]
    async fn approve_reports_whether_it_changed_state() {
        let (_dir, path) = store_path();
        let mut store = PinStore::load(&path).await.unwrap();
        let id = cap("b/echo");
        assert!(store.approve(&id), "pending/absent → approved is a change");
        assert!(!store.approve(&id), "already approved → no change");
    }

    #[tokio::test]
    async fn corrupt_file_is_an_error_not_a_silent_reset() {
        let (_dir, path) = store_path();
        tokio::fs::create_dir_all(path.parent().unwrap())
            .await
            .unwrap();
        tokio::fs::write(&path, b"{ not valid json").await.unwrap();
        let err = PinStore::load(&path).await.unwrap_err();
        assert!(matches!(err, PinStoreError::Corrupt { .. }));
    }

    #[tokio::test]
    async fn list_round_trips_states() {
        let (_dir, path) = store_path();
        let mut store = PinStore::load(&path).await.unwrap();
        store.approve(&cap("b/a"));
        store.request(&cap("b/z"));
        store.save().await.unwrap();
        let reloaded = PinStore::load(&path).await.unwrap();
        let mut listed = reloaded.list();
        listed.sort_by_key(|x| x.0.display());
        assert_eq!(
            listed,
            vec![
                (cap("b/a"), PinState::Approved),
                (cap("b/z"), PinState::Pending),
            ],
        );
    }

    /// A commit whose caller was cancelled while the commit was still
    /// QUEUED on the blocking pool publishes nothing; one that had started
    /// would run to completion (CONSENT-01).
    ///
    /// Red: the detached task ran the queued commit anyway.
    #[test]
    fn a_commit_abandoned_while_queued_publishes_nothing() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .max_blocking_threads(1)
            .enable_all()
            .build()
            .expect("runtime");
        rt.block_on(async {
            let (_dir, path) = store_path();
            let ran = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
            // Occupy the only blocking thread, so the commit below queues.
            let (release, held) = std::sync::mpsc::channel::<()>();
            let blocker = tokio::task::spawn_blocking(move || {
                let _ = held.recv();
            });
            {
                let ran = ran.clone();
                let commit = spawn_commit(&path, move || {
                    ran.store(true, std::sync::atomic::Ordering::SeqCst);
                    Ok(())
                });
                tokio::pin!(commit);
                // Poll once: the commit is now queued behind the blocker.
                assert!(
                    tokio::time::timeout(std::time::Duration::from_millis(50), &mut commit)
                        .await
                        .is_err(),
                    "the commit cannot run while the pool is occupied"
                );
                // The caller goes away here.
            }
            release.send(()).expect("release");
            blocker.await.expect("blocker");
            // Drain the pool: the abandoned task has been reached.
            tokio::task::spawn_blocking(|| ()).await.expect("drain");
            assert!(
                !ran.load(std::sync::atomic::Ordering::SeqCst),
                "an abandoned queued commit must not run"
            );
        });
    }

    /// The audit's seam: a raw `save` of a snapshot loaded before another
    /// process removed an approval must not republish that approval. The
    /// save is refused as stale and the removal stands.
    ///
    /// Red-witness: the previous `save` published the old snapshot
    /// unconditionally, so `b/x` came back approved.
    #[tokio::test]
    async fn a_stale_snapshot_save_cannot_resurrect_a_removed_approval() {
        let (_dir, path) = store_path();
        let x = cap("b/x");
        let y = cap("b/y");
        PinStore::mutate(&path, |s| s.approve(&x)).await.unwrap();

        let mut stale = PinStore::load(&path).await.unwrap();
        assert!(stale.is_approved(&x));
        // Another process removes the approval.
        PinStore::mutate(&path, |s| s.remove(&x)).await.unwrap();
        // The stale holder adds an unrelated pin and saves its whole snapshot.
        stale.request(&y);
        let err = stale.save().await.unwrap_err();
        assert!(
            matches!(err, PinStoreError::Stale { .. }),
            "expected Stale, got {err:?}"
        );

        let now = PinStore::load(&path).await.unwrap();
        assert!(!now.is_approved(&x), "the removed approval was resurrected");
        assert_eq!(now.state(&y), None, "a refused save wrote nothing");
    }

    /// A snapshot loaded while the store did not exist goes stale once
    /// anyone creates it.
    #[tokio::test]
    async fn a_save_from_an_absent_store_is_stale_once_the_store_exists() {
        let (_dir, path) = store_path();
        let mut early = PinStore::load(&path).await.unwrap();
        PinStore::mutate(&path, |s| s.approve(&cap("b/x")))
            .await
            .unwrap();
        early.approve(&cap("b/y"));
        assert!(matches!(
            early.save().await,
            Err(PinStoreError::Stale { .. })
        ));
        let now = PinStore::load(&path).await.unwrap();
        assert_eq!(now.approved(), vec![cap("b/x")]);
    }

    /// The compare-and-swap does not get in the way of a sole writer: a
    /// handle saves repeatedly (its baseline follows its own publishes),
    /// and a store left unchanged by others saves fine.
    #[tokio::test]
    async fn an_unchanged_store_saves_and_the_handle_can_save_again() {
        let (_dir, path) = store_path();
        let mut store = PinStore::load(&path).await.unwrap();
        store.approve(&cap("b/a"));
        store.save().await.unwrap();
        store.approve(&cap("b/b"));
        store
            .save()
            .await
            .expect("the handle's own publish is its baseline");

        // A reader-only load does not disturb anyone's baseline.
        let _reader = PinStore::load(&path).await.unwrap();
        store.remove(&cap("b/a"));
        store.save().await.unwrap();
        assert_eq!(
            PinStore::load(&path).await.unwrap().approved(),
            vec![cap("b/b")]
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn saved_store_is_owner_only() {
        use std::os::unix::fs::PermissionsExt;
        let (_dir, path) = store_path();
        let mut store = PinStore::load(&path).await.unwrap();
        store.approve(&cap("b/echo"));
        store.save().await.unwrap();
        let mode = tokio::fs::metadata(&path)
            .await
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(
            mode & 0o777,
            0o600,
            "the pin store records consent decisions and must be owner-only",
        );
        // A successful save must leave no umask-perms temp sibling behind.
        assert_no_staging_left(&path);
    }

    /// No `<file>.tmp.*` staging sibling survives in the store's directory.
    fn assert_no_staging_left(path: &Path) {
        let leftovers: Vec<_> = std::fs::read_dir(path.parent().unwrap())
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .filter(|n| n.contains(".tmp."))
            .collect();
        assert!(
            leftovers.is_empty(),
            "leftover staging files: {leftovers:?}"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn stores_sharing_a_stem_never_publish_each_others_bytes() {
        // PSTORE-03: `profile.json` and `profile.pins` are independent stores
        // with independent `.lock` sidecars, so their saves run concurrently.
        // With `with_extension("tmp.<pid>")` both staged through one
        // `profile.tmp.<pid>`: one save truncated the other's temp and renamed
        // the wrong snapshot over its own target (or failed when the shared
        // temp had already been renamed away). Each store must only ever hold
        // its own pins.
        let dir = tempfile::tempdir().unwrap();
        let a = dir.path().join("profile.json");
        let b = dir.path().join("profile.pins");
        for i in 0..40 {
            let (ra, rb) = tokio::join!(
                tokio::spawn(PinStore::mutate(a.clone(), move |s| {
                    s.approve(&cap(&format!("a/cap{i}")))
                })),
                tokio::spawn(PinStore::mutate(b.clone(), move |s| {
                    s.approve(&cap(&format!("b/cap{i}")))
                })),
            );
            ra.unwrap().unwrap();
            rb.unwrap().unwrap();
        }
        for (path, own, other) in [(&a, "a/", "b/"), (&b, "b/", "a/")] {
            let store = PinStore::load(path).await.unwrap();
            let approved: Vec<String> = store.approved().iter().map(|c| c.display()).collect();
            assert_eq!(approved.len(), 40, "{}: {approved:?}", path.display());
            assert!(
                approved
                    .iter()
                    .all(|c| c.starts_with(own) && !c.starts_with(other)),
                "{} holds another store's pins: {approved:?}",
                path.display(),
            );
        }
        assert_no_staging_left(&a);
    }

    #[tokio::test]
    async fn mutate_applies_and_persists() {
        let (_dir, path) = store_path();
        let state = PinStore::mutate(path.clone(), |s| s.request(&cap("b/echo")))
            .await
            .unwrap();
        assert_eq!(
            state,
            PinState::Pending,
            "mutate returns the closure result"
        );
        assert_eq!(
            PinStore::load(&path).await.unwrap().state(&cap("b/echo")),
            Some(PinState::Pending),
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_cancelled_mutation_holds_the_lock_until_its_commit_lands() {
        // CONSENT-01. X is approved. Mutation A (an unrelated request for Y)
        // loads that snapshot and starts its commit; its waiter is then
        // cancelled. A rejection of X (mutation B) must not be able to commit
        // until A's already-started publication has finished — otherwise B
        // lands first and A's orphaned rename then reinstates the older
        // snapshot with X approved again.
        use std::sync::mpsc;
        use std::time::Duration;
        let (_dir, path) = store_path();
        PinStore::mutate(path.clone(), |s| s.approve(&cap("b/x")))
            .await
            .unwrap();

        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        commit_hooks::install(
            &path,
            commit_hooks::Pause {
                entered: entered_tx,
                release: release_rx,
            },
        );
        let a = tokio::spawn(PinStore::mutate(path.clone(), |s| s.request(&cap("b/y"))));
        tokio::task::spawn_blocking(move || entered_rx.recv_timeout(Duration::from_secs(10)))
            .await
            .unwrap()
            .expect("A's commit reached its publication step");
        a.abort();
        assert!(a.await.unwrap_err().is_cancelled(), "A's waiter is gone");

        let b = tokio::spawn(PinStore::mutate(path.clone(), |s| s.remove(&cap("b/x"))));
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(
            !b.is_finished(),
            "the rejection committed while a cancelled commit still owned the store",
        );

        release_tx.send(()).unwrap();
        assert!(b.await.unwrap().unwrap(), "the rejection removed X");
        let store = PinStore::load(&path).await.unwrap();
        assert!(
            !store.is_approved(&cap("b/x")),
            "a stale snapshot reinstated a rejected approval",
        );
        assert_eq!(
            store.state(&cap("b/y")),
            Some(PinState::Pending),
            "A's started commit still completed",
        );
    }

    #[tokio::test]
    async fn a_rejection_is_not_acknowledged_without_its_durability_barrier() {
        // CONSENT-02: a rejection published by rename but whose directory
        // entry never reached disk can be undone by a power loss, restoring
        // the approval. The barrier is part of the commit: when it fails the
        // mutation reports `NotDurable`, never success.
        let (_dir, path) = store_path();
        PinStore::mutate(path.clone(), |s| s.approve(&cap("b/x")))
            .await
            .unwrap();

        commit_hooks::fail_next_barrier(&path);
        let err = PinStore::mutate(path.clone(), |s| s.remove(&cap("b/x")))
            .await
            .unwrap_err();
        assert!(
            matches!(err, PinStoreError::NotDurable { .. }),
            "a failed barrier must not acknowledge the rejection: {err:?}",
        );
        // The rename itself already happened (visible, just unconfirmed), and
        // a retry is idempotent and succeeds once the barrier does.
        assert!(!PinStore::load(&path)
            .await
            .unwrap()
            .is_approved(&cap("b/x")));
        assert!(!PinStore::mutate(path.clone(), |s| s.remove(&cap("b/x")))
            .await
            .unwrap());
        assert_no_staging_left(&path);
    }

    #[test]
    fn the_durability_barrier_succeeds_on_a_published_store() {
        // The real barrier (parent-directory fsync on POSIX; reopen + flush
        // elsewhere) on a freshly published store.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("pins.json");
        std::fs::write(&path, b"{}").unwrap();
        crate::store_file::durability_barrier(&path).unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn concurrent_mutations_do_not_lose_updates() {
        // Two concurrent locked transactions each approve a different
        // capability. The lock serializes load→save, so neither clobbers the
        // other and both survive — without it, the two loads race on the same
        // snapshot and one approval is lost to last-writer-wins.
        let (_dir, path) = store_path();
        let (r1, r2) = tokio::join!(
            PinStore::mutate(path.clone(), |s| s.approve(&cap("b/a"))),
            PinStore::mutate(path.clone(), |s| s.approve(&cap("b/b"))),
        );
        assert!(r1.unwrap());
        assert!(r2.unwrap());
        let store = PinStore::load(&path).await.unwrap();
        assert!(store.is_approved(&cap("b/a")), "first approval survived");
        assert!(store.is_approved(&cap("b/b")), "second approval survived");
    }

    #[test]
    fn contended_mutations_make_progress_under_a_tiny_blocking_pool() {
        // Regression for the lock-acquire pool-exhaustion deadlock. When the
        // lock was taken via a *blocking* `lock_exclusive` on the shared
        // blocking pool, contending mutators could occupy every blocking
        // thread waiting on the lock, starving the current holder's own
        // load/save I/O (also on the blocking pool) so it could never run and
        // release — a deadlock. Polling `try_lock_exclusive` with async
        // backoff parks no thread while waiting, so even a 2-thread blocking
        // pool drains many concurrent mutations. The timeout turns a
        // regression (hang) into a failure instead of stalling the suite.
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .max_blocking_threads(2)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let (_dir, path) = store_path();
            let n = 24usize;
            let tasks: Vec<_> = (0..n)
                .map(|i| {
                    let path = path.clone();
                    tokio::spawn(async move {
                        PinStore::mutate(path, move |s| s.approve(&cap(&format!("b/cap{i}")))).await
                    })
                })
                .collect();
            let drained = tokio::time::timeout(std::time::Duration::from_secs(20), async {
                for t in tasks {
                    t.await.unwrap().unwrap();
                }
            })
            .await;
            assert!(
                drained.is_ok(),
                "contended mutations deadlocked under a small blocking pool",
            );
            let store = PinStore::load(&path).await.unwrap();
            assert_eq!(store.approved().len(), n, "every approval survived");
        });
    }
}
