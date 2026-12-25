//! Directory transfer over router streams (FairScheduler transport plan, T-5).
//!
//! A thin wrapper over the per-chunk [`blob transfer`] primitive that
//! moves a whole directory tree from one peer to another. The sender
//! [`store_dir`]s a tree — every file becomes one or more
//! content-addressed blobs, and a single **directory manifest** blob
//! records the tree shape (relative paths, modes, symlinks, and each
//! file's [`BlobRef`]). The receiver [`fetch_dir`]s from a **known
//! source**: it pulls the manifest, then every leaf, over the reliable
//! scheduled stream transport — and reconstructs the tree on disk.
//!
//! [`blob transfer`]: crate::adapter::net::dataforts::blob::transfer
//!
//! # Why a known source (no per-chunk discovery)
//!
//! The receiver already knows which peer it is pulling the directory
//! from, and that peer holds the whole tree, so every chunk is fetched
//! with [`crate::adapter::net::MeshNode::transfer_fetch_chunk`] against
//! that one `source`.
//! There is deliberately **no** `causal:<hash>` per-chunk advertisement
//! in this path: capability announcements are a single datagram and the
//! per-chunk tag caps at ~15-20 chunks/node, so advertisement-driven
//! discovery never scaled to a directory anyway. Discovery (finding a
//! holder for a blob whose source you *don't* know) is a separate,
//! lower-priority concern for ad-hoc single-blob fetch.
//!
//! # Wire shape
//!
//! [`DirManifest`] is postcard-encoded and itself stored as a blob (so
//! a large tree's manifest chunks like any other blob). [`fetch_dir`]
//! receives the manifest's [`BlobRef`] out-of-band (the caller knows
//! what it asked for) and bootstraps from there.

use std::collections::BTreeSet;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use super::blob::fetch::{
    fetch_blob, fetch_chunk_with_retry, BlobSource, MAX_BLOB_CHUNKS_IN_FLIGHT,
};
use super::blob::{
    chunk_payload, BlobAdapter, BlobError, BlobRef, ChunkRef, ChunkedPayload, Encoding,
    MeshBlobAdapter, BLOB_CHUNK_SIZE_BYTES, BLOB_REF_MAX_SIZE,
};
use crate::adapter::net::MeshNode;

/// Manifest schema version. Bumps independently of the blob-ref wire
/// version so the directory layout can evolve without re-cutting the
/// blob format.
pub const DIR_MANIFEST_VERSION: u8 = 1;

/// Default fan-out for concurrent leaf fetches in [`fetch_dir`]. Each
/// permit is one file's chunk-pull chain in flight; the stream
/// transport + FairScheduler handle byte-level fairness underneath, so
/// this only bounds how many files race for the window at once.
pub const DEFAULT_FETCH_CONCURRENCY: usize = 16;

/// How many files of at most [`SMALL_FILE_BYTES`] are fetched at once besides,
/// when the caller names no concurrency. Such a file takes one round trip, so
/// on a long link their number is what limits a tree of them. Together they
/// hold at most 2 MiB of the byte budget.
const SMALL_FETCH_CONCURRENCY: usize = 64;

/// A file whose bytes fit in what a stream may send before it hears back.
const SMALL_FILE_BYTES: u64 = 32 * 1024;

/// File size above which a single read/write is offloaded to the
/// blocking pool (T-3). Below it the I/O is sub-millisecond, so doing it
/// inline avoids `spawn_blocking` dispatch overhead — which at
/// node_modules scale (tens of thousands of small files) otherwise
/// dominates and tanks throughput. Large files (where the blocking I/O
/// could actually stall an executor thread) are offloaded. The recursive
/// directory walk and the mkdir / symlink passes are always offloaded
/// (one `spawn_blocking` each — they're tight syscall loops regardless
/// of file size).
const BLOCKING_FS_THRESHOLD: u64 = 256 * 1024;

/// Aggregate in-flight byte budget across concurrent leaf and chunk
/// fetches in [`fetch_dir`]: every chunk being fetched reserves its size
/// (≤ one 4 MiB chunk) until it is written. This bounds receiver MEMORY
/// (chunks fetched but not yet written), and with it how many chunk
/// streams run at once.
///
/// Bytes actually on the wire are far smaller: each chunk stream is held
/// to `TRANSFER_STREAM_WINDOW_BYTES` (~256 KB) in flight, so 32 MiB of
/// reservations is at most ~8 streams × 256 KB ≈ 2 MB unacknowledged —
/// well inside the default socket buffers. (This used to be 8 MiB, sized
/// when each stream's window covered a whole chunk, so N chunks really
/// were N × 4 MiB on the wire. With the window shrunk, 8 MiB only ever
/// allowed two chunks at once: a single 190 MiB file ran at 7.7 MiB/s
/// with chunks fetched in parallel, 31 MiB/s at 32 MiB, and no faster at
/// 64 MiB — APP_INTEGRATION_BLOCKERS_PLAN.md Phase 2.)
pub const DEFAULT_INFLIGHT_BUDGET_BYTES: usize = 32 * 1024 * 1024;

/// Byte budget for [`store_dir`]. Deliberately NOT
/// [`DEFAULT_INFLIGHT_BUDGET_BYTES`]: nothing here waits for the network. A
/// file reserves its size, or one chunk if it is larger, which is what is
/// in memory of it at any time. At 8 MiB two files past the chunk size are
/// read at once.
const STORE_INFLIGHT_BUDGET_BYTES: usize = 8 * 1024 * 1024;

/// How many of ONE file's chunks may be in flight at once in
/// [`fetch_dir`]. Chunks of a large file used to be fetched strictly one
/// after another, so a single big file ran at one chunk stream's pace
/// (~4 MB/s on loopback) while many small files ran 16 wide. The
/// aggregate byte budget still bounds the total, so this only lets a big
/// file use the parallelism a directory of small files already gets.
pub const MAX_CHUNKS_IN_FLIGHT_PER_FILE: usize = MAX_BLOB_CHUNKS_IN_FLIGHT;

/// The largest directory manifest [`fetch_dir`] materializes (BLOB-11).
/// The manifest is fetched whole into memory before it is decoded, so a
/// reference advertising more is refused before anything is requested.
/// 64 MiB holds a manifest of several hundred thousand entries.
pub const MAX_DIR_MANIFEST_BYTES: u64 = 64 * 1024 * 1024;

/// Tuning for [`fetch_dir_with`]. `Default` is what [`fetch_dir`] uses.
#[derive(Debug, Clone, Copy)]
pub struct FetchDirOptions {
    /// Files fetched concurrently. `0`, the default, means
    /// [`DEFAULT_FETCH_CONCURRENCY`] and 64 more of at most 32 KiB.
    pub concurrency: usize,
    /// Aggregate bytes in flight across all files and chunks. `0` means
    /// [`DEFAULT_INFLIGHT_BUDGET_BYTES`]. Raise it together with the
    /// node's socket receive buffer, never past it (see the default's
    /// doc for why).
    pub inflight_bytes: usize,
}

impl Default for FetchDirOptions {
    fn default() -> Self {
        Self {
            concurrency: 0,
            inflight_bytes: DEFAULT_INFLIGHT_BUDGET_BYTES,
        }
    }
}

/// Byte-semaphore permits one fetch reserves while in flight: a whole
/// small file, or one chunk of a large one, clamped to
/// `[1, budget]` so a file larger than the whole budget can still
/// run (alone). Shared by `store_dir` and `fetch_dir` so both
/// sides reserve identically.
///
/// The min-chain runs in the u64 domain BEFORE the `u32` cast —
/// `store_dir` previously cast `meta.len() as u32` first, which
/// wraps for files > 4 GiB (4 GiB + 1 B → 1 permit) and
/// under-reserves the budget while the entire file is buffered in
/// memory. The result fits `u32` by construction (≤ `budget`).
fn in_flight_byte_permits(len: u64, budget: u32) -> u32 {
    len.min(BLOB_CHUNK_SIZE_BYTES).min(budget as u64).max(1) as u32
}

// ── Errors ──────────────────────────────────────────────────────────

/// Failure surface for directory store / fetch.
#[derive(Debug)]
pub enum DirError {
    /// Filesystem I/O failed (walk, read, mkdir, write, symlink).
    Io(std::io::Error),
    /// A blob store / fetch / decode failed.
    Blob(BlobError),
    /// A manifest entry's path escaped the destination root (absolute,
    /// `..`, or a drive/root prefix). Never reconstructed — a malicious
    /// or buggy sender must not write outside `dest`.
    ///
    /// Also returned by [`store_dir`] for a file name or symlink target
    /// that is not valid Unicode: the manifest stores names as strings,
    /// so such a name cannot be represented faithfully and is refused
    /// rather than rewritten (the payload is its lossy rendering).
    UnsafePath(String),
    /// The manifest blob failed to decode.
    Manifest(String),
}

impl std::fmt::Display for DirError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io(e) => write!(f, "dir transfer io: {e}"),
            Self::Blob(e) => write!(f, "dir transfer blob: {e}"),
            Self::UnsafePath(p) => write!(f, "dir transfer: unsafe manifest path {p:?}"),
            Self::Manifest(m) => write!(f, "dir transfer: bad manifest: {m}"),
        }
    }
}

impl std::error::Error for DirError {}

impl From<std::io::Error> for DirError {
    fn from(e: std::io::Error) -> Self {
        Self::Io(e)
    }
}

impl From<BlobError> for DirError {
    fn from(e: BlobError) -> Self {
        Self::Blob(e)
    }
}

// ── Manifest ────────────────────────────────────────────────────────

/// One entry in a [`DirManifest`]. Paths are relative to the tree root
/// and always use `/` separators (canonicalised on store, re-split on
/// fetch) so a tree stored on one OS reconstructs on another.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DirEntry {
    /// Relative path from the tree root, `/`-separated.
    pub path: String,
    /// What lives at `path`.
    pub kind: EntryKind,
}

/// The three node kinds a directory tree carries. Devices, sockets,
/// FIFOs, etc. are skipped on store (not represented).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum EntryKind {
    /// A regular file. `mode` is the Unix permission bits (0 on
    /// non-Unix stores); `blob` is the encoded [`BlobRef`] for the
    /// file's content.
    File {
        /// Unix permission bits, or 0 when stored on a non-Unix host.
        mode: u32,
        /// Encoded [`BlobRef`] (`BlobRef::encode`) for the content.
        blob: Vec<u8>,
    },
    /// A directory. Recorded explicitly so empty directories survive
    /// the round trip (file parents are created implicitly too).
    Dir {
        /// Unix permission bits, or 0 when stored on a non-Unix host.
        ///
        /// Recorded but **not applied** on fetch (BLOB-12): [`fetch_dir`]
        /// creates the tree's root private (`0o700` on Unix) and every
        /// subdirectory with the process umask default, whatever mode
        /// was stored. A private or read-only subdirectory therefore
        /// comes back with the umask default; restore stricter modes
        /// yourself if the tree depends on them.
        mode: u32,
    },
    /// A symbolic link. `target` is stored verbatim (may be relative or
    /// absolute); reconstructed as a symlink, never followed on store.
    Symlink {
        /// Link target, exactly as read from the source tree.
        target: String,
    },
}

/// The directory manifest — the single structure that ties a tree's
/// blobs together. Postcard-encoded, then stored as a blob; its
/// [`BlobRef`] is what [`fetch_dir`] bootstraps from.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DirManifest {
    /// Schema version ([`DIR_MANIFEST_VERSION`]).
    pub version: u8,
    /// Entries in deterministic (sorted-by-path) order, so two stores
    /// of the same tree produce the same manifest bytes.
    pub entries: Vec<DirEntry>,
}

impl DirManifest {
    /// Decode a manifest blob and refuse a schema version this build
    /// does not support.
    ///
    /// Every reader goes through here. The FFI inspection path
    /// (`net_dir_manifest_read`) used to postcard-decode on its own and
    /// skip the version check, so two bytes `{0, 0}` inspected as a
    /// valid, empty, version-0 manifest that [`fetch_dir`] then refused
    /// (GBLOB-02).
    pub fn decode(bytes: &[u8]) -> Result<Self, DirError> {
        let manifest: DirManifest =
            postcard::from_bytes(bytes).map_err(|e| DirError::Manifest(format!("decode: {e}")))?;
        if manifest.version != DIR_MANIFEST_VERSION {
            return Err(DirError::Manifest(format!(
                "unsupported manifest version {}",
                manifest.version
            )));
        }
        Ok(manifest)
    }

    /// Count of file entries.
    pub fn file_count(&self) -> usize {
        self.entries
            .iter()
            .filter(|e| matches!(e.kind, EntryKind::File { .. }))
            .count()
    }
}

/// Outcome of a [`fetch_dir`] — what was reconstructed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DirStats {
    /// Files written.
    pub files: usize,
    /// Directories created (including implicit parents).
    pub dirs: usize,
    /// Symlinks created (0 on platforms where symlink creation failed
    /// and was tolerated — see [`fetch_dir`]).
    pub symlinks: usize,
    /// Total file bytes written.
    pub bytes: u64,
}

// ── Store ───────────────────────────────────────────────────────────

/// Read a file and make the [`BlobRef`] its content is stored under, which
/// names the content by its hash and lists the hash of each chunk. A file of
/// one chunk is hashed once, since both are the same hash; a larger one twice.
fn read_and_hash(path: &Path) -> Result<(BlobRef, bytes::Bytes), DirError> {
    let bytes = bytes::Bytes::from(std::fs::read(path)?);
    let chunked = chunk_payload(&bytes)?;
    let hash = match &chunked {
        ChunkedPayload::Inline { hash, .. } => *hash,
        ChunkedPayload::Chunked { .. } => blake3::hash(&bytes).into(),
    };
    let uri = format!("mesh://{}", hex(&hash));
    let blob_ref = chunked.into_blob_ref(uri, Encoding::Replicated)?;
    Ok((blob_ref, bytes))
}

/// Run blocking file work on the blocking pool.
async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> std::io::Result<T> + Send + 'static,
) -> Result<T, DirError> {
    let done = tokio::task::spawn_blocking(work).await;
    Ok(done.map_err(std::io::Error::other)??)
}

/// [`read_and_hash`] for a file over one chunk, `len` bytes long when it was
/// listed: it is read, hashed and stored in `adapter`, if there is one, a
/// chunk at a time. The reference is the same.
async fn store_large_file(
    adapter: Option<&MeshBlobAdapter>,
    path: PathBuf,
    len: u64,
) -> Result<BlobRef, DirError> {
    use std::io::Read as _;

    let check_size = |size: u64| {
        if size > BLOB_REF_MAX_SIZE {
            return Err(BlobError::Decode(format!(
                "file size {size} exceeds cap {BLOB_REF_MAX_SIZE}"
            )));
        }
        Ok(())
    };
    check_size(len)?;
    let mut file = blocking(move || std::fs::File::open(path)).await?;
    let mut whole = blake3::Hasher::new();
    let mut chunks: Vec<ChunkRef> = Vec::new();
    let mut size = 0u64;
    loop {
        let read = blocking(move || {
            let mut bytes = Vec::with_capacity(BLOB_CHUNK_SIZE_BYTES as usize);
            (&mut file)
                .take(BLOB_CHUNK_SIZE_BYTES)
                .read_to_end(&mut bytes)?;
            whole.update(&bytes);
            let hash: [u8; 32] = blake3::hash(&bytes).into();
            Ok((file, whole, hash, bytes::Bytes::from(bytes)))
        });
        let (hash, bytes);
        (file, whole, hash, bytes) = read.await?;
        if bytes.is_empty() && !chunks.is_empty() {
            break;
        }
        size += bytes.len() as u64;
        check_size(size)?;
        if let Some(adapter) = adapter {
            adapter.store_chunk_prehashed_shared(&hash, &bytes).await?;
        }
        chunks.push(ChunkRef {
            hash,
            size: bytes.len() as u32,
        });
        if (bytes.len() as u64) < BLOB_CHUNK_SIZE_BYTES {
            break;
        }
    }
    if let Some(adapter) = adapter {
        adapter.metrics().record_store(size);
    }
    let hash: [u8; 32] = whole.finalize().into();
    let uri = format!("mesh://{}", hex(&hash));
    // The file may have shrunk since it was listed.
    if chunks.len() == 1 {
        return Ok(BlobRef::small(uri, hash, size));
    }
    Ok(BlobRef::manifest(uri, Encoding::Replicated, chunks)?)
}

/// The [`BlobRef`] that [`store_dir`] would return for `root`, without
/// storing anything.
pub async fn hash_dir(root: &Path) -> Result<BlobRef, DirError> {
    store_tree(None, root).await
}

/// Walk `root` and store every file as content-addressed blob(s) in
/// `adapter`, returning the [`BlobRef`] of the directory manifest. The
/// manifest itself is stored as a blob, so the returned `BlobRef` is
/// all a receiver needs (plus the source node id) to pull the tree.
///
/// Symlinks are recorded by target (not followed). Empty directories
/// are recorded. Entries are sorted by path for a deterministic
/// manifest. Non-regular, non-dir, non-symlink nodes are skipped.
///
/// A file is read a chunk at a time, however large it is.
pub async fn store_dir(adapter: &MeshBlobAdapter, root: &Path) -> Result<BlobRef, DirError> {
    store_tree(Some(adapter), root).await
}

/// [`store_dir`], or [`hash_dir`] without an `adapter`.
async fn store_tree(adapter: Option<&MeshBlobAdapter>, root: &Path) -> Result<BlobRef, DirError> {
    // Directory traversal (`read_dir` + `symlink_metadata`, recursive) is
    // blocking FS — run it on the blocking pool so it doesn't stall an
    // async executor thread at node_modules scale (T-3). Deterministic
    // order: collect, then sort by relative path.
    let root_buf = root.to_path_buf();
    let mut raw = tokio::task::spawn_blocking(
        move || -> Result<Vec<(String, std::fs::Metadata, PathBuf)>, DirError> {
            let mut raw = Vec::new();
            walk(&root_buf, &root_buf, &mut raw)?;
            Ok(raw)
        },
    )
    .await
    .map_err(|e| DirError::Io(std::io::Error::other(e)))??;
    raw.sort_by(|a, b| a.0.cmp(&b.0));
    // BLOB-09 defense in depth: with names converted faithfully (or
    // refused) two walked entries can never render to the same path,
    // but a manifest that did carry one would make two fetch workers
    // write the same pathname. Never emit one.
    if let Some(dup) = raw.windows(2).find(|w| w[0].0 == w[1].0) {
        return Err(DirError::Manifest(format!(
            "duplicate entry path {:?}",
            dup[0].0
        )));
    }

    // PERF_AUDIT §6.9 — parallelize file processing with the same
    // shape `fetch_dir` uses (bounded `Semaphore` over file count +
    // a `byte_sem` budget). Pre-fix the loop fully serialized:
    // one file at a time read → hash → chunk → store. With
    // `buffer_unordered`-style spawned work, disk reads and
    // adapter stores overlap and the manifest finalizes when the
    // last file lands, not after the sum of per-file latencies.
    //
    // Dirs and symlinks are still inline — they're sub-µs syscalls
    // and not worth a tokio spawn dispatch.
    use futures::stream::StreamExt;
    let store_concurrency = DEFAULT_FETCH_CONCURRENCY;
    let store_budget = u32::try_from(STORE_INFLIGHT_BUDGET_BYTES).unwrap_or(u32::MAX);
    let sem = std::sync::Arc::new(tokio::sync::Semaphore::new(store_concurrency));
    let byte_sem = std::sync::Arc::new(tokio::sync::Semaphore::new(store_budget as usize));

    // Build a per-entry task stream. We preserve manifest order
    // by emitting entries in the same `raw` order: dirs/symlinks
    // resolve to `Ready` futures so they slot into the stream
    // alongside file futures and don't need a separate pass.
    // First-error abort flag: once any entry fails, later entries
    // short-circuit before doing I/O. The drain loop below still
    // awaits every STARTED future (see drain comment), but this
    // flag keeps a failure in a 100k-file tree from paying the
    // read + hash + store cost for every remaining entry.
    let abort = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let file_futures = raw.into_iter().map(|(rel, meta, abs)| {
        let sem = sem.clone();
        let byte_sem = byte_sem.clone();
        let abort = abort.clone();
        let mode = mode_of(&meta);
        async move {
            if abort.load(std::sync::atomic::Ordering::Relaxed) {
                // A sibling entry already failed; the overall
                // store_dir returns its error, so this entry's
                // output is discarded either way.
                return Ok::<Option<DirEntry>, DirError>(None);
            }
            let file_type = meta.file_type();
            if file_type.is_symlink() {
                let target = std::fs::read_link(&abs)?;
                // BLOB-09: the manifest carries a `String`; a target
                // that is not valid Unicode cannot be stored faithfully
                // (a lossy rendering would reconstruct the WRONG link),
                // so it is refused rather than rewritten.
                let target = utf8_name(target.as_os_str())?;
                return Ok::<Option<DirEntry>, DirError>(Some(DirEntry {
                    path: rel,
                    kind: EntryKind::Symlink { target },
                }));
            }
            if file_type.is_dir() {
                return Ok(Some(DirEntry {
                    path: rel,
                    kind: EntryKind::Dir { mode },
                }));
            }
            if file_type.is_file() {
                // Bound concurrency before the disk read so a
                // wide directory doesn't trigger N parallel
                // `spawn_blocking`s saturating the blocking pool.
                let _permit = sem.acquire().await.map_err(|_| {
                    DirError::Blob(BlobError::Backend("dir store: semaphore closed".into()))
                })?;
                // Per-file in-flight byte reservation — same
                // helper as fetch_dir so both sides reserve
                // identically: big files self-limit while small
                // files stay bounded only by the count cap.
                let in_flight = in_flight_byte_permits(meta.len(), store_budget);
                let _bytes_permit = byte_sem.acquire_many(in_flight).await.map_err(|_| {
                    DirError::Blob(BlobError::Backend(
                        "dir store: byte semaphore closed".into(),
                    ))
                })?;
                let blob_ref = if meta.len() > BLOB_CHUNK_SIZE_BYTES {
                    store_large_file(adapter, abs, meta.len()).await?
                } else {
                    let (blob_ref, bytes) = if meta.len() > BLOCKING_FS_THRESHOLD {
                        tokio::task::spawn_blocking(move || read_and_hash(&abs))
                            .await
                            .map_err(|e| DirError::Io(std::io::Error::other(e)))??
                    } else {
                        read_and_hash(&abs)?
                    };
                    if let Some(adapter) = adapter {
                        adapter.store_prehashed(&blob_ref, &bytes).await?;
                    }
                    blob_ref
                };
                return Ok(Some(DirEntry {
                    path: rel,
                    kind: EntryKind::File {
                        mode,
                        blob: blob_ref.encode(),
                    },
                }));
            }
            // Device / socket / fifo — skip.
            Ok(None)
        }
    });

    // `buffer_unordered` lets futures resolve as soon as they're
    // ready (vs `buffered` which waits for in-order completion);
    // we re-sort at the end to keep the manifest deterministic.
    //
    // Drain the stream fully — don't short-circuit on the first
    // error. Same rationale as the manifest store loop in
    // mesh.rs: `store_chunk` registers a per-hash entry in
    // `in_flight_stores` on entry and removes it after the store
    // completes (success or error); dropping a buffered future
    // mid-flight skips that cleanup and leaks the entry. Awaiting
    // every started future lets in-flight stores run their own
    // cleanup paths; the `abort` flag set on first error keeps
    // not-yet-started entries from doing any new work. First
    // error wins so the caller observes the same failure shape
    // as the pre-§6.9 sequential loop.
    let mut results: Vec<DirEntry> = Vec::new();
    let mut first_err: Option<DirError> = None;
    let mut stream = futures::stream::iter(file_futures).buffer_unordered(store_concurrency);
    while let Some(res) = stream.next().await {
        match res {
            Ok(Some(entry)) => results.push(entry),
            Ok(None) => {}
            Err(e) => {
                abort.store(true, std::sync::atomic::Ordering::Relaxed);
                if first_err.is_none() {
                    first_err = Some(e);
                }
            }
        }
    }
    if let Some(e) = first_err {
        return Err(e);
    }
    // Restore the deterministic-by-path order that the pre-fix
    // sequential loop produced (raw was already sorted before
    // dispatch; `buffer_unordered` returns in completion order).
    results.sort_by(|a, b| a.path.cmp(&b.path));
    let entries = results;

    let manifest = DirManifest {
        version: DIR_MANIFEST_VERSION,
        entries,
    };
    let manifest_bytes =
        postcard::to_allocvec(&manifest).map_err(|e| DirError::Manifest(format!("encode: {e}")))?;
    let chunked = chunk_payload(&manifest_bytes)?;
    let mhash: [u8; 32] = blake3::hash(&manifest_bytes).into();
    let manifest_ref =
        chunked.into_blob_ref(format!("mesh://{}", hex(&mhash)), Encoding::Replicated)?;
    if let Some(adapter) = adapter {
        adapter.store(&manifest_ref, &manifest_bytes).await?;
    }
    Ok(manifest_ref)
}

/// Recursively collect `(relative-path, metadata, absolute-path)` for
/// every entry under `dir`. Uses `symlink_metadata` so symlinks are
/// reported as links (not followed).
fn walk(
    root: &Path,
    dir: &Path,
    out: &mut Vec<(String, std::fs::Metadata, PathBuf)>,
) -> Result<(), DirError> {
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let abs = entry.path();
        let meta = std::fs::symlink_metadata(&abs)?;
        let rel = rel_path(root, &abs)?;
        let is_dir_descend = meta.file_type().is_dir() && !meta.file_type().is_symlink();
        out.push((rel, meta, abs.clone()));
        if is_dir_descend {
            walk(root, &abs, out)?;
        }
    }
    Ok(())
}

/// Render an absolute path relative to `root` as a `/`-separated
/// string. Falls back to the raw path if `strip_prefix` fails
/// (shouldn't happen for a path produced by walking `root`).
///
/// BLOB-09: every component must be valid Unicode. The manifest stores
/// names as `String`s, and the lossy rendering this used to take maps
/// every invalid sequence to U+FFFD — so distinct non-UTF-8 names (Unix
/// byte names, unpaired UTF-16 surrogates on Windows) collapsed to one
/// manifest path and one file's content silently replaced the other's.
/// Such a name is refused with [`DirError::UnsafePath`] instead.
fn rel_path(root: &Path, abs: &Path) -> Result<String, DirError> {
    let rel = abs.strip_prefix(root).unwrap_or(abs);
    let mut parts: Vec<String> = Vec::new();
    for comp in rel.components() {
        if let Component::Normal(c) = comp {
            parts.push(utf8_name(c)?);
        }
    }
    Ok(parts.join("/"))
}

/// A filesystem name (path component or symlink target) as an exact
/// `String`, or [`DirError::UnsafePath`] carrying its lossy rendering
/// (for the operator) when it is not valid Unicode and so cannot be
/// represented faithfully in a [`DirManifest`].
fn utf8_name(name: &std::ffi::OsStr) -> Result<String, DirError> {
    name.to_str()
        .map(str::to_owned)
        .ok_or_else(|| DirError::UnsafePath(name.to_string_lossy().into_owned()))
}

/// Reject a manifest that names the same path twice (BLOB-09).
///
/// Duplicate entries would be reconstructed by independent fetch
/// workers that each create-and-truncate the same pathname, so the
/// result depends on scheduling and a file's content (or a whole
/// entry) is silently lost. Paths are compared by their component
/// sequence, so `a//b` and `a/b` are the same entry. Comparison is
/// exact (case-sensitive): distinct-case names are legitimate on a
/// case-sensitive filesystem.
fn check_unique_entry_paths(entries: &[DirEntry]) -> Result<(), DirError> {
    let mut seen: std::collections::HashSet<Vec<&std::ffi::OsStr>> =
        std::collections::HashSet::with_capacity(entries.len());
    for entry in entries {
        let key: Vec<&std::ffi::OsStr> = Path::new(&entry.path)
            .components()
            .map(|c| c.as_os_str())
            .collect();
        if !seen.insert(key) {
            return Err(DirError::Manifest(format!(
                "duplicate entry path {:?}",
                entry.path
            )));
        }
    }
    Ok(())
}

#[cfg(unix)]
fn mode_of(meta: &std::fs::Metadata) -> u32 {
    use std::os::unix::fs::PermissionsExt;
    meta.permissions().mode()
}

#[cfg(not(unix))]
fn mode_of(_meta: &std::fs::Metadata) -> u32 {
    0
}

// ── Fetch ───────────────────────────────────────────────────────────

/// Pull the directory whose manifest is `manifest_ref` from `source`
/// and reconstruct it under `dest`, **atomically**. Every blob (the
/// manifest, then each file) is fetched over the reliable scheduled
/// stream transport via [`MeshNode::transfer_fetch_chunk`] against the
/// single known `source`. File fetches run with bounded concurrency
/// (`concurrency`, or what [`FetchDirOptions::concurrency`] says when 0).
///
/// # Atomicity
///
/// The tree is reconstructed in a sibling temp directory
/// (`<parent>/.<basename>.fetch_<rand>` — same filesystem as `dest`, so
/// the final rename is atomic), then swapped into place. `dest` therefore
/// ends up as the **complete** new tree, or is left **exactly as it was**:
///
/// - On any failure mid-fetch (a chunk fails, the peer drops, a manifest
///   path is unsafe), the temp tree is removed and `dest` is untouched.
/// - On success, the temp tree is renamed onto `dest`. If `dest` already
///   existed, its old contents are moved aside and removed after the new
///   tree is in place — so a replace also drops files from a previous
///   version that aren't in the new manifest (no stale-file accumulation).
///
/// # Permissions (Unix)
///
/// The temp tree is created `0o700`, so an in-progress reconstruction is
/// never readable by another local user — the destination's parent is
/// frequently traversable, and the temp tree lives there. Regular files
/// are created carrying the manifest's sanitized mode rather than the
/// umask default, so a file destined to be private is never briefly
/// world-readable; for a multi-chunk file, whose handle stays open across
/// every chunk fetch, that window used to last the whole transfer
/// (LINUX-04).
///
/// **Behaviour change:** the `0o700` travels with the inode through the
/// final rename, so **`dest` ends up owner-only** where it previously
/// inherited the umask (typically `0o755`). A directory pulled from a
/// remote peer defaults to private; widen it explicitly if another
/// local user needs to read it. The setuid, setgid and sticky bits are
/// stripped from every remote file mode regardless (SEC-04): the mode
/// comes from the manifest publisher, so honouring `04755` here would
/// let a hostile manifest plant a setuid binary owned by whoever ran
/// the fetch.
///
/// This is *replacement*-atomicity, **not** *observer*-atomicity: a
/// process reading files inside `dest` during the swap may see the old
/// tree one moment and a missing path the next — the rename invalidates
/// open handles, and the two-rename replace has a brief window where
/// `dest` is absent. Callers needing observer-atomicity coordinate at a
/// higher layer.
///
/// **Platform note:** atomicity relies on POSIX `rename` semantics. On
/// Windows `rename` differs around an existing destination; the swap
/// moves the old tree aside first so it works there too, but the
/// substrate is POSIX-first and Windows support is best-effort.
///
/// Directories are created before files (no mkdir races), then files are
/// fetched concurrently, then symlinks last. Manifest paths are validated
/// to stay within the destination.
///
/// **Directory modes do not round-trip** (BLOB-12): a stored directory's
/// mode is carried in the manifest but not applied: the root is private
/// (above) and subdirectories take the process umask default rather than
/// their source permissions.
/// File modes are applied (with the SEC-04 masking above).
pub async fn fetch_dir(
    node: &Arc<MeshNode>,
    source: u64,
    manifest_ref: &BlobRef,
    dest: &Path,
    concurrency: usize,
) -> Result<DirStats, DirError> {
    let options = FetchDirOptions {
        concurrency,
        ..FetchDirOptions::default()
    };
    fetch_dir_with(node, source, manifest_ref, dest, options).await
}

/// [`fetch_dir`] with explicit [`FetchDirOptions`].
pub async fn fetch_dir_with(
    node: &Arc<MeshNode>,
    source: u64,
    manifest_ref: &BlobRef,
    dest: &Path,
    options: FetchDirOptions,
) -> Result<DirStats, DirError> {
    // BLOB-11: bounded before anything is fetched or allocated.
    check_dir_manifest_ref(manifest_ref)?;
    let manifest_bytes = fetch_blob(node, BlobSource::Holder(source), manifest_ref).await?;
    let manifest = DirManifest::decode(&manifest_bytes)?;
    check_unique_entry_paths(&manifest.entries)?;

    let dest = dest.to_path_buf();
    // Reconstruct into a sibling temp dir, then install it atomically.
    let work = alloc_temp_dir(&dest).await?;
    let mut unfinished = UnfinishedTree(Some(work.clone()));
    let stats = match reconstruct_tree(node, source, &manifest, &work, options).await {
        Ok(stats) => stats,
        Err(e) => {
            // Best-effort cleanup so no `.<base>.fetch_*` orphan lingers;
            // the unique, `.`-prefixed name keeps an orphan (if removal
            // also fails) from colliding with a future run and visible to
            // operators. `dest` was never touched.
            unfinished.0 = None;
            let _ = tokio::task::spawn_blocking(move || remove_tree(&work)).await;
            return Err(e);
        }
    };
    unfinished.0 = None;
    install_tree(work, dest).await?;
    Ok(stats)
}

/// The temp tree of a fetch still under way. A caller that drops the fetch
/// (a timeout, an abort) leaves no other owner to remove it.
struct UnfinishedTree(Option<PathBuf>);

impl Drop for UnfinishedTree {
    fn drop(&mut self) {
        let Some(work) = self.0.take() else { return };
        match tokio::runtime::Handle::try_current() {
            Ok(runtime) => {
                runtime.spawn_blocking(move || remove_tree(&work));
            }
            Err(_) => remove_tree(&work),
        }
    }
}

/// Remove a fetch's temp tree, best effort. More than one attempt, because a
/// file write already on the blocking pool cannot be called off and may land
/// in the tree while it is being removed.
fn remove_tree(work: &Path) {
    for _ in 0..5 {
        match std::fs::remove_dir_all(work) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
                std::thread::sleep(std::time::Duration::from_millis(50));
            }
            _ => return,
        }
    }
}

/// Reconstruct the manifest's tree under `root` (a temp dir). Pass 1
/// creates directories, pass 2 fetches + writes files concurrently, pass
/// 3 creates symlinks. The concurrency / byte-budget / blocking-pool
/// logic is unchanged from the in-place version — only the write root
/// differs; the caller renames `root` onto the user's `dest` on success.
async fn reconstruct_tree(
    node: &Arc<MeshNode>,
    source: u64,
    manifest: &DirManifest,
    root: &Path,
    options: FetchDirOptions,
) -> Result<DirStats, DirError> {
    let root = root.to_path_buf();
    let mut stats = DirStats::default();

    // Pass 1: create every directory (explicit Dir entries + each
    // file/symlink parent), sequentially, so concurrent file writes
    // never race on mkdir.
    let mut want_dirs: BTreeSet<PathBuf> = BTreeSet::new();
    for entry in &manifest.entries {
        let safe = safe_join(&root, &entry.path)?;
        match &entry.kind {
            EntryKind::Dir { .. } => {
                want_dirs.insert(safe);
            }
            EntryKind::File { .. } | EntryKind::Symlink { .. } => {
                if let Some(parent) = safe.parent() {
                    want_dirs.insert(parent.to_path_buf());
                }
            }
        }
    }
    // Create dirs (incl. the temp root) on the blocking pool (T-3).
    let root_for_dirs = root.clone();
    stats.dirs = tokio::task::spawn_blocking(move || -> Result<usize, DirError> {
        std::fs::create_dir_all(&root_for_dirs)?;
        let mut n = 0;
        for dir in &want_dirs {
            if !dir.exists() {
                std::fs::create_dir_all(dir)?;
                n += 1;
            }
        }
        Ok(n)
    })
    .await
    .map_err(|e| DirError::Io(std::io::Error::other(e)))??;

    // Pass 2: fetch + write files with bounded concurrency.
    let concurrency = if options.concurrency == 0 {
        DEFAULT_FETCH_CONCURRENCY
    } else {
        options.concurrency
    };
    let sem = Arc::new(tokio::sync::Semaphore::new(concurrency));
    let small_sem = match options.concurrency {
        0 => Arc::new(tokio::sync::Semaphore::new(SMALL_FETCH_CONCURRENCY)),
        _ => Arc::clone(&sem),
    };
    // Aggregate in-flight byte budget (permits = bytes). A small file
    // reserves its size; a large file reserves per chunk while each is in
    // flight (`fetch_blob_to_file`), so many small files run wide and a
    // big file's chunks share the same bound. Capped at u32 (the budget
    // fits) and clamped to [1, budget] so even a fetch larger than the
    // budget can run (alone).
    let inflight = if options.inflight_bytes == 0 {
        DEFAULT_INFLIGHT_BUDGET_BYTES
    } else {
        options.inflight_bytes
    };
    let budget = u32::try_from(inflight).unwrap_or(u32::MAX);
    let byte_sem = Arc::new(tokio::sync::Semaphore::new(budget as usize));
    // A set, not plain handles: dropping it, as an error or a cancelled
    // caller does, stops the files still being fetched.
    let mut tasks = tokio::task::JoinSet::new();
    for entry in &manifest.entries {
        let EntryKind::File { mode, blob } = &entry.kind else {
            continue;
        };
        let safe = safe_join(&root, &entry.path)?;
        let blob_ref = BlobRef::decode(blob)
            .map_err(DirError::Blob)?
            .ok_or_else(|| DirError::Manifest(format!("entry {} has no blob ref", entry.path)))?;
        // A small file's reservation (≤ one chunk, bounded by the budget);
        // a large file reserves per chunk instead.
        let in_flight = in_flight_byte_permits(blob_ref.size(), budget);
        let node = node.clone();
        let sem = match blob_ref.size() {
            0..=SMALL_FILE_BYTES => small_sem.clone(),
            _ => sem.clone(),
        };
        let byte_sem = byte_sem.clone();
        let mode = *mode;
        tasks.spawn(async move {
            // The semaphores live for the whole reconstruction and are
            // never closed, so `acquire` can't actually fail here — map
            // the impossible error to a typed failure rather than panic.
            let _permit = sem.acquire().await.map_err(|_| {
                DirError::Blob(BlobError::Backend("dir fetch: semaphore closed".into()))
            })?;
            // A multi-chunk (Manifest) leaf fetches several chunks at once
            // and streams them to disk in order; each chunk reserves its
            // own bytes from the shared budget while it is in flight (and
            // until written), so peak memory stays bounded by the budget,
            // not the file size. A single-chunk (Small) leaf is ≤ one chunk
            // anyway: it reserves once and takes the buffered write path.
            match &blob_ref {
                BlobRef::Manifest { chunks, .. } => {
                    fetch_blob_to_file(&node, source, chunks, &safe, mode, &byte_sem, budget).await
                }
                _ => {
                    let _bytes_permit = byte_sem.acquire_many(in_flight).await.map_err(|_| {
                        DirError::Blob(BlobError::Backend(
                            "dir fetch: byte semaphore closed".into(),
                        ))
                    })?;
                    let bytes = match &blob_ref {
                        // What it reserved is all it may bring.
                        BlobRef::Small { hash, size, .. } => {
                            fetch_chunk_with_retry(&node, source, *hash, Some(*size)).await?
                        }
                        _ => fetch_blob(&node, BlobSource::Holder(source), &blob_ref).await?,
                    };
                    let len = bytes.len() as u64;
                    // Offload only large writes (T-3); small files write inline.
                    if len > BLOCKING_FS_THRESHOLD {
                        tokio::task::spawn_blocking(move || write_file(&safe, &bytes, mode))
                            .await
                            .map_err(|e| DirError::Io(std::io::Error::other(e)))??;
                    } else {
                        write_file(&safe, &bytes, mode)?;
                    }
                    Ok::<u64, DirError>(len)
                }
            }
        });
    }
    while let Some(done) = tasks.join_next().await {
        let failed = match done {
            Ok(Ok(n)) => {
                stats.files += 1;
                stats.bytes += n;
                continue;
            }
            Ok(Err(e)) => e,
            Err(join) => DirError::Blob(BlobError::Backend(format!(
                "dir fetch task panicked: {join}"
            ))),
        };
        // Stopped before the caller removes the tree they write to.
        tasks.shutdown().await;
        return Err(failed);
    }

    // Pass 3: symlinks last (targets may be files just written).
    // Resolve safe paths (CPU) here, then create the links on the
    // blocking pool (T-3). A platform that can't create a symlink (e.g.
    // Windows without privilege) is tolerated — the files still landed.
    // Collect the normalized paths of every declared symlink first. The
    // tree is reconstructed into a private, initially-empty temp dir, so
    // these are the only symlinks that can ever exist in it — which is
    // what lets the lexical `check_link_target` below reason about
    // symlink *composition* (one link resolving through another).
    let mut symlink_paths: BTreeSet<Vec<String>> = BTreeSet::new();
    for entry in &manifest.entries {
        if let EntryKind::Symlink { .. } = &entry.kind {
            if let Some(c) = normal_components(&entry.path) {
                symlink_paths.insert(c);
            }
        }
    }
    let mut links: Vec<(String, PathBuf)> = Vec::new();
    for entry in &manifest.entries {
        if let EntryKind::Symlink { target } = &entry.kind {
            let safe = safe_join(&root, &entry.path)?;
            // The link path is confined by `safe_join`, but the target is
            // attacker-controlled too — a hostile sender could plant
            // `link -> /etc/passwd`, `link -> ../../../../etc`, or a *pair*
            // of links that compose to escape (`a -> .`, `b -> a/../..`).
            // Reject any link the OS could resolve outside the tree.
            check_link_target(&entry.path, target, &symlink_paths)?;
            links.push((target.clone(), safe));
        }
    }
    // BLOB-09: a link whose path is already taken aliases another entry
    // on this filesystem (case or Unicode form; exact duplicates were
    // refused up front). That is a refused manifest, not a tolerated
    // platform limitation — silently dropping it loses an entry.
    stats.symlinks = tokio::task::spawn_blocking(move || -> Result<usize, DirError> {
        let mut n = 0;
        for (target, safe) in links {
            match make_symlink(&target, &safe) {
                Ok(()) => n += 1,
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                    return Err(aliased_entry_error(&safe, e));
                }
                Err(_) => {}
            }
        }
        Ok(n)
    })
    .await
    .map_err(|e| DirError::Io(std::io::Error::other(e)))??;

    Ok(stats)
}

/// A process-unique `u64` for temp / backup path suffixes. The monotonic
/// counter guarantees two concurrent allocations in this process never
/// collide; the time + pid mix guards against cross-process / cross-run
/// reuse of the same parent directory. The caller's create-with-
/// `AlreadyExists`-retry is the final backstop. Dependency-free on purpose
/// — `rand` is only a dev-dependency here.
fn unique_suffix() -> u64 {
    use std::sync::atomic::{AtomicU64, Ordering};
    static SEQ: AtomicU64 = AtomicU64::new(0);
    let seq = SEQ.fetch_add(1, Ordering::Relaxed);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    seq ^ nanos.rotate_left(17) ^ (std::process::id() as u64).rotate_left(43)
}

/// Allocate a fresh sibling temp directory for `dest`
/// (`<parent>/.<basename>.fetch_<suffix>`), creating `dest`'s parent first
/// so the eventual rename has a target. Sibling placement keeps the temp
/// on the same filesystem as `dest` — a cross-filesystem temp would make
/// `rename` silently fall back to copy-and-delete, breaking atomicity.
/// Retries on the (astronomically unlikely) random-suffix collision.
async fn alloc_temp_dir(dest: &Path) -> Result<PathBuf, DirError> {
    let parent = match dest.parent() {
        Some(p) if !p.as_os_str().is_empty() => p.to_path_buf(),
        // Bare relative name ("foo") or no parent → use the cwd.
        _ => PathBuf::from("."),
    };
    let base = dest
        .file_name()
        .ok_or_else(|| DirError::UnsafePath(dest.to_string_lossy().into_owned()))?
        .to_string_lossy()
        .into_owned();
    tokio::task::spawn_blocking(move || -> Result<PathBuf, DirError> {
        std::fs::create_dir_all(&parent)?;
        for _ in 0..8 {
            let work = parent.join(format!(".{base}.fetch_{:016x}", unique_suffix()));
            // LINUX-04: private from the creation syscall, not chmodded
            // private a moment later. See `create_dir_private`.
            match create_dir_private(&work) {
                Ok(()) => return Ok(work),
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(e) => return Err(DirError::Io(e)),
            }
        }
        Err(DirError::Io(std::io::Error::new(
            std::io::ErrorKind::AlreadyExists,
            "fetch_dir: could not allocate a unique temp directory",
        )))
    })
    .await
    .map_err(|e| DirError::Io(std::io::Error::other(e)))?
}

/// Atomically install the completed temp tree `work` at `dest`.
///
/// If `dest` is absent, a single `rename` moves the tree in. If `dest`
/// exists, a two-rename swap (move the old tree to a `.replaced_<rand>`
/// sibling, move the new tree in, then drop the old) replaces it: a crash
/// between renames leaves either the old or the new tree at `dest`, never
/// neither. The swap window where `dest` is briefly absent is the
/// documented limit on observer-atomicity (see [`fetch_dir`]). On the
/// rare failure of the second rename the old tree is restored. All FS ops
/// run on the blocking pool (T-3).
async fn install_tree(work: PathBuf, dest: PathBuf) -> Result<(), DirError> {
    tokio::task::spawn_blocking(move || -> Result<(), DirError> {
        if !dest.exists() {
            return std::fs::rename(&work, &dest).map_err(|e| {
                let _ = std::fs::remove_dir_all(&work);
                DirError::Io(e)
            });
        }
        let parent = match dest.parent() {
            Some(p) if !p.as_os_str().is_empty() => p.to_path_buf(),
            _ => PathBuf::from("."),
        };
        let base = dest
            .file_name()
            .ok_or_else(|| DirError::UnsafePath(dest.to_string_lossy().into_owned()))?
            .to_string_lossy()
            .into_owned();
        // Pick an unused backup path for the old tree.
        let mut backup = None;
        for _ in 0..8 {
            let cand = parent.join(format!(".{base}.replaced_{:016x}", unique_suffix()));
            if !cand.exists() {
                backup = Some(cand);
                break;
            }
        }
        let backup = backup.ok_or_else(|| {
            DirError::Io(std::io::Error::new(
                std::io::ErrorKind::AlreadyExists,
                "fetch_dir: could not allocate a backup path",
            ))
        })?;
        // Move the old tree aside, then the new tree in. If the second
        // rename fails, restore the old tree and surface the error.
        std::fs::rename(&dest, &backup).map_err(DirError::Io)?;
        if let Err(e) = std::fs::rename(&work, &dest) {
            let _ = std::fs::rename(&backup, &dest);
            let _ = std::fs::remove_dir_all(&work);
            return Err(DirError::Io(e));
        }
        // New tree is in place; drop the old one (best effort).
        let _ = std::fs::remove_dir_all(&backup);
        Ok(())
    })
    .await
    .map_err(|e| DirError::Io(std::io::Error::other(e)))?
}

/// Refuse a directory-manifest reference that could make the fetch
/// materialize more than [`MAX_DIR_MANIFEST_BYTES`] (BLOB-11). Bounded by
/// whichever is larger of the reference's cached total and the sum of its
/// chunk sizes, so a hand-built reference whose cached total understates
/// its chunk list is refused too (a decoded one has the two equal).
/// Every path that fetches a manifest to decode it calls this first.
pub fn check_dir_manifest_ref(manifest_ref: &BlobRef) -> Result<(), DirError> {
    let advertised = match manifest_ref {
        BlobRef::Manifest { chunks, .. } => manifest_ref
            .size()
            .max(chunks.iter().map(|c| u64::from(c.size)).sum()),
        _ => manifest_ref.size(),
    };
    if advertised > MAX_DIR_MANIFEST_BYTES {
        return Err(DirError::Manifest(format!(
            "the directory manifest advertises {advertised} bytes; at most \
             {MAX_DIR_MANIFEST_BYTES} are fetched"
        )));
    }
    Ok(())
}

/// Stream a multi-chunk leaf to `path`, with up to
/// [`MAX_CHUNKS_IN_FLIGHT_PER_FILE`] of its chunks in flight at once.
/// Returns the bytes written. Mirrors [`write_file`]'s mode application.
///
/// Chunks are fetched concurrently but written strictly in manifest
/// order (`buffered`), so the file is written front to back with no
/// seeking. Each chunk reserves its size from the directory's shared
/// `byte_sem` before its fetch and holds it until written, so bytes in
/// flight or waiting in memory never exceed the budget. Deadlock-free:
/// the semaphore is FIFO, and `buffered` polls (so enqueues) chunks in
/// order, so the head chunk always gets its bytes ahead of this file's
/// later chunks, and no permit is held while waiting for another.
///
/// The substrate's tokio build has no `fs` feature (file I/O is sync
/// `std::fs` offloaded to the blocking pool — see [`write_file`]), so each
/// chunk write runs on `spawn_blocking` with the open handle threaded
/// through, keeping the async worker free during the actual write.
async fn fetch_blob_to_file(
    node: &Arc<MeshNode>,
    source: u64,
    chunks: &[ChunkRef],
    path: &Path,
    mode: u32,
    byte_sem: &Arc<tokio::sync::Semaphore>,
    budget: u32,
) -> Result<u64, DirError> {
    use futures::stream::{self, StreamExt, TryStreamExt};

    let create_path = path.to_path_buf();
    // LINUX-04: request the final mode up front. This handle stays open
    // across every chunk fetch, so `File::create`'s umask-derived 0644
    // exposed a file destined for 0600 for the whole transfer — the
    // longest-lived instance of that window, and the one a throttled
    // transfer widens at will.
    let mut file =
        tokio::task::spawn_blocking(move || create_file_with_final_mode(&create_path, mode))
            .await
            .map_err(|e| DirError::Io(std::io::Error::other(e)))??;

    let mut fetched = stream::iter(chunks.iter().copied())
        .map(|chunk| {
            let node = Arc::clone(node);
            let byte_sem = Arc::clone(byte_sem);
            async move {
                let permits = in_flight_byte_permits(u64::from(chunk.size), budget);
                let permit = byte_sem.acquire_many_owned(permits).await.map_err(|_| {
                    DirError::Blob(BlobError::Backend(
                        "dir fetch: byte semaphore closed".into(),
                    ))
                })?;
                let declared = Some(u64::from(chunk.size));
                let bytes = fetch_chunk_with_retry(&node, source, chunk.hash, declared).await?;
                Ok::<_, DirError>((bytes, permit))
            }
        })
        .buffered(MAX_CHUNKS_IN_FLIGHT_PER_FILE);

    let mut written: u64 = 0;
    while let Some((bytes, permit)) = fetched.try_next().await? {
        written += bytes.len() as u64;
        // Offload the blocking write, moving the handle in and back out so
        // the next chunk writes to the same file. The chunk's bytes stay
        // reserved until written.
        file = tokio::task::spawn_blocking(move || -> std::io::Result<std::fs::File> {
            use std::io::Write as _;
            let mut f = file;
            f.write_all(&bytes)?;
            Ok(f)
        })
        .await
        .map_err(|e| DirError::Io(std::io::Error::other(e)))??;
        drop(permit);
    }
    // Flush + close on the blocking pool, then apply the mode.
    tokio::task::spawn_blocking(move || -> std::io::Result<()> {
        use std::io::Write as _;
        file.flush()
    })
    .await
    .map_err(|e| DirError::Io(std::io::Error::other(e)))??;
    apply_mode(path, mode)?;
    Ok(written)
}

// ── Path safety + FS apply ──────────────────────────────────────────

/// Join a manifest-supplied relative path onto `dest`, rejecting any
/// path that would escape `dest` (absolute, drive-prefixed, or
/// containing a `..` / root component). The manifest is attacker-
/// controlled across a transfer, so this is the security boundary that
/// keeps a hostile sender from writing outside the destination.
fn safe_join(dest: &Path, rel: &str) -> Result<PathBuf, DirError> {
    if rel.is_empty() {
        return Err(DirError::UnsafePath(rel.to_owned()));
    }
    let mut out = dest.to_path_buf();
    for comp in Path::new(rel).components() {
        match comp {
            Component::Normal(c) => out.push(c),
            // Anything that isn't a plain name — `..`, `/`, `C:\`,
            // `\\?\`, a bare `.` is harmless but we reject the lot for
            // a tight, auditable rule.
            _ => return Err(DirError::UnsafePath(rel.to_owned())),
        }
    }
    Ok(out)
}

/// Fold one path component to a canonical key for declared-symlink
/// matching, tracking how the destination filesystem compares names.
///
/// Default macOS (APFS/HFS+) and Windows volumes compare filenames
/// **case-insensitively**, and APFS/HFS+ additionally compare
/// **normalization-insensitively** — the precomposed `é` (U+00E9) and
/// the decomposed `e`+◌́ (U+0065 U+0301) name the same entry. The
/// composition check matches a target's components against the declared
/// symlink set; if that match used raw bytes, a hostile manifest could
/// declare symlink `é` (one form) and route a target through the other
/// form (or a case variant) to slip past the check while the OS still
/// resolves them as the same link.
///
/// Fold to a single key — lowercase, then NFC-normalize — so equivalent
/// names collapse together. This over-rejects names that are genuinely
/// distinct on a case-/normalization-sensitive FS (Linux ext4), an
/// acceptable safety bias for an attacker-controlled manifest. It's a
/// close approximation of the OS folding (true caseless matching also
/// folds e.g. `ß`→`ss`), erring toward rejection.
fn fold_component(c: &str) -> String {
    use unicode_normalization::UnicodeNormalization;
    c.to_lowercase().nfc().collect()
}

/// Normalize a manifest relative path to its sequence of plain-name
/// components (case-folded via [`fold_component`]), dropping `.`
/// segments and rejecting anything else (`..`, root, drive prefix).
/// Returns `None` for a path that isn't a pure in-tree descent — used
/// both to key the declared-symlink set and to walk a link's own
/// location.
fn normal_components(rel: &str) -> Option<Vec<String>> {
    let mut out = Vec::new();
    for comp in Path::new(rel).components() {
        match comp {
            Component::Normal(c) => out.push(fold_component(&c.to_string_lossy())),
            Component::CurDir => {}
            _ => return None,
        }
    }
    Some(out)
}

/// Reject a symlink the OS could resolve outside the reconstruction
/// root, *accounting for other symlinks in the same manifest*.
///
/// The link itself lives at `root/link_rel` (already confined by
/// [`safe_join`]); its target is resolved by the OS relative to the
/// link's parent directory. Since the manifest is attacker-controlled,
/// a target like `/etc/passwd` or `../../../../etc` must not yield a
/// link pointing outside the fetched tree.
///
/// This is a purely lexical check — no filesystem access — so it is
/// immune to TOCTOU and copes with dangling targets. It is *complete*
/// against symlink composition because the tree is reconstructed into a
/// private, initially-empty temp dir: `symlinks` holds every path that
/// can be a symlink in it, so the check can refuse any link the OS would
/// resolve *through* another symlink (where the simple depth model no
/// longer holds). Concretely it rejects:
///
///  1. absolute / drive-prefixed targets;
///  2. targets whose `..` chain pops above root;
///  3. links whose own parent path, or whose target's intermediate
///     components, traverse a declared symlink — e.g. `a -> .` plus
///     `b -> a/sub/../../etc`, where following `a` (→ root) then `..`
///     escapes even though every component looks in-tree lexically.
///
/// A symlink as the link's *final* target component is fine (the OS
/// lands on it but doesn't traverse it); that destination is validated
/// in its own right when its entry is processed.
///
/// Matching against `symlinks` is case- and normalization-insensitive
/// (see [`fold_component`]) so a casing or Unicode-normalization variant
/// can't bypass the check on a case-/normalization-insensitive
/// filesystem (notably default APFS).
fn check_link_target(
    link_rel: &str,
    target: &str,
    symlinks: &BTreeSet<Vec<String>>,
) -> Result<(), DirError> {
    let t = Path::new(target);
    if t.is_absolute() {
        return Err(DirError::UnsafePath(target.to_owned()));
    }
    // Resolution starts in the link's parent directory. Build it as a
    // root-relative component stack we can push/pop as `..`/names apply.
    let mut stack =
        normal_components(link_rel).ok_or_else(|| DirError::UnsafePath(link_rel.to_owned()))?;
    // Drop the link's own filename → its parent directory.
    stack.pop();
    // Every ancestor of the link must be a real directory, not a
    // symlink, or the link isn't actually created where its path says.
    for i in 1..=stack.len() {
        if symlinks.contains(&stack[..i].to_vec()) {
            return Err(DirError::UnsafePath(link_rel.to_owned()));
        }
    }

    let comps: Vec<Component> = t.components().collect();
    for (idx, comp) in comps.iter().enumerate() {
        match comp {
            Component::CurDir => {}
            Component::ParentDir => {
                // `..` pops one level; underflow means the resolved path
                // escaped above root.
                if stack.pop().is_none() {
                    return Err(DirError::UnsafePath(target.to_owned()));
                }
            }
            Component::Normal(c) => {
                // Case-folded to match `symlinks` (built via
                // `normal_components`), so a casing variant can't dodge
                // the traversal check on a case-insensitive FS.
                stack.push(fold_component(&c.to_string_lossy()));
                // A symlink in any *non-final* position is followed by the
                // OS to an unknown location, so the lexical depth model no
                // longer holds — reject (can't prove confinement).
                let is_final = idx + 1 == comps.len();
                if !is_final && symlinks.contains(&stack) {
                    return Err(DirError::UnsafePath(target.to_owned()));
                }
            }
            // RootDir / Prefix (Windows `C:\`, `\\?\`) — absolute-ish;
            // `is_absolute` catches most, this is the defensive backstop.
            _ => return Err(DirError::UnsafePath(target.to_owned())),
        }
    }
    Ok(())
}

fn write_file(path: &Path, bytes: &[u8], mode: u32) -> Result<(), DirError> {
    use std::io::Write as _;
    let mut f = create_file_with_final_mode(path, mode)?;
    f.write_all(bytes)?;
    drop(f);
    // Still needed: `OpenOptionsExt::mode` is masked by the process
    // umask, so a file whose final mode is wider than umask allows
    // (0o664 under umask 0o022) comes out narrower. The chmod widens it
    // to its intended mode *after* the content is written. Narrower ->
    // wider is safe; the reverse is the exposure this closes.
    apply_mode(path, mode)?;
    Ok(())
}

/// Create a file for a reconstructed manifest entry, requesting its
/// **final** sanitized mode at creation time rather than letting the
/// umask pick a wider one and narrowing later.
///
/// LINUX-04. `std::fs::write` creates at `0o666 & !umask` — 0644 on a
/// typical host — and the intended mode was only applied afterwards. A
/// file destined for `0o600` was therefore world-readable for the whole
/// of its transfer. For a multi-chunk file the handle stays open across
/// every chunk fetch, so the window is as long as the transfer: a
/// throttled or large file widens it arbitrarily.
///
/// Since umask can only clear bits, requesting the final mode here means
/// the file is never *broader* than it is meant to end up, at any point
/// in its life.
///
/// BLOB-09 (case-insensitive filesystems): the file is created
/// **exclusively** (`create_new`). Reconstruction writes into a fresh,
/// private, empty temp tree and creates each manifest entry exactly
/// once, so a file already present at the path can only be another
/// entry whose name aliases this one on the destination filesystem —
/// `A` and `a` on a case-insensitive volume (Windows, macOS), or two
/// Unicode forms on a normalization-insensitive one. Truncating it, as
/// this used to, silently dropped that entry's content; the fetch now
/// fails with [`DirError::Manifest`] instead. Exact-name duplicates are
/// rejected earlier by `check_unique_entry_paths`, and a case-sensitive
/// filesystem never trips this, so legitimate `README`/`readme` trees
/// still fetch there.
fn create_file_with_final_mode(path: &Path, mode: u32) -> Result<std::fs::File, DirError> {
    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        let sanitized = sanitize_remote_file_mode(mode);
        // `0` means the manifest recorded no mode (a non-Unix
        // publisher). Leave the default alone rather than inventing an
        // intent the manifest never expressed — there is nothing to
        // protect, and forcing owner-only here would silently change
        // what a plain fetch produces.
        if sanitized != 0 {
            opts.mode(sanitized);
        }
    }
    #[cfg(not(unix))]
    ignore_mode_on_this_platform(mode);
    opts.open(path).map_err(|e| aliased_entry_error(path, e))
}

/// Map an `AlreadyExists` from creating a reconstructed entry to the
/// BLOB-09 collision error (see [`create_file_with_final_mode`]); any
/// other I/O error passes through unchanged.
fn aliased_entry_error(path: &Path, e: std::io::Error) -> DirError {
    if e.kind() == std::io::ErrorKind::AlreadyExists {
        DirError::Manifest(format!(
            "entry {:?} collides with another entry on this filesystem (names that differ only in case or Unicode form)",
            path.file_name().unwrap_or(path.as_os_str())
        ))
    } else {
        DirError::Io(e)
    }
}

/// Create a directory that no other local user can traverse.
///
/// LINUX-04. The `fetch_dir` temp tree is a *sibling* of the
/// destination, so it lives in whatever directory the caller chose —
/// frequently one another local user can traverse. Created with plain
/// `create_dir` it inherited the umask, typically `0o755`, which made
/// the entire in-progress reconstruction readable to anyone on the box
/// for the duration of the fetch.
///
/// `0o700` on the temp root is the cheap, complete fix: everything
/// under it is unreachable regardless of the modes the individual
/// files and subdirectories carry.
fn create_dir_private(path: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        std::fs::DirBuilder::new().mode(0o700).create(path)
    }
    #[cfg(not(unix))]
    {
        std::fs::create_dir(path)
    }
}

/// Consume `mode` on platforms where it has no meaning, so the
/// parameter stays part of the signature (and the intent stays legible)
/// without tripping `unused_variables` on Windows.
#[cfg(not(unix))]
#[inline]
fn ignore_mode_on_this_platform(_mode: u32) {}

/// Unix mode bits above `0o777`: setuid (`0o4000`), setgid (`0o2000`)
/// and the sticky bit (`0o1000`).
const SPECIAL_MODE_BITS: u32 = 0o7000;

/// Reduce a manifest-supplied file mode to the bits a remote peer is
/// allowed to choose.
///
/// A directory manifest is attacker-controlled input: `DirEntry::File.mode`
/// is whatever the publisher wrote, and it used to reach
/// `Permissions::from_mode` unchanged. A manifest asking for `0o4755`
/// therefore produced a setuid executable owned by whoever ran the
/// fetch. Fetch as root — a system-level `net` service pulling a
/// directory, say — and the result is a root-owned setuid binary
/// sitting in a directory another local user can execute: a local
/// privilege-escalation primitive handed over by a *download*.
///
/// Umask is no defence here, because the mode is applied by an
/// explicit `chmod` after the file exists.
///
/// So: keep the ordinary permission bits, drop setuid/setgid/sticky
/// unconditionally. Nothing about "fetch a directory from a peer"
/// implies "and grant it elevated execution rights"; a workflow that
/// genuinely needs special bits restored needs to say so explicitly
/// through a path that isn't ordinary remote fetch.
///
/// `0` is preserved as `0` — it is the manifest's "no mode recorded"
/// (a non-Unix publisher), and callers skip the `chmod` entirely.
/// A mode of *only* special bits, `0o4000`, sanitizes to `0` and so
/// leaves the file at the creating process's umask default, which is
/// the safe reading of a nonsensical request.
fn sanitize_remote_file_mode(mode: u32) -> u32 {
    // Written as "keep the permission-ish bits, then remove the
    // privileged ones" rather than the equivalent `& 0o777`, so the
    // rule this enforces is legible at the point it is enforced.
    (mode & 0o7777) & !SPECIAL_MODE_BITS
}

/// Apply a manifest-supplied mode to a reconstructed file.
///
/// The single choke point for remote modes: both the buffered
/// ([`write_file`]) and streamed ([`fetch_blob_to_file`]) write paths
/// land here, so sanitizing inside it — rather than at each caller —
/// means a future third write path cannot forget.
///
/// Deliberately not split into two `#[cfg]` functions. The sanitizing
/// step is platform-independent and stays on every build, so the rule
/// is compiled and unit-tested on Windows CI too; only the `chmod`
/// itself is Unix-gated.
fn apply_mode(path: &Path, mode: u32) -> Result<(), DirError> {
    let mode = sanitize_remote_file_mode(mode);
    if mode == 0 {
        // No mode recorded, or a mode consisting only of bits we just
        // dropped. Leave the file at the creating process's default.
        return Ok(());
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode))?;
    }
    #[cfg(not(unix))]
    {
        // Windows has no mode to apply; NTFS ACLs are inherited from
        // the destination directory.
        let _ = path;
    }
    Ok(())
}

#[cfg(unix)]
fn make_symlink(target: &str, link: &Path) -> std::io::Result<()> {
    std::os::unix::fs::symlink(target, link)
}

#[cfg(windows)]
fn make_symlink(target: &str, link: &Path) -> std::io::Result<()> {
    // Best-effort: assume a file target. Directory symlinks need a
    // different call; the tolerated-failure path in `fetch_dir`
    // absorbs the mismatch.
    std::os::windows::fs::symlink_file(target, link)
}

#[cfg(not(any(unix, windows)))]
fn make_symlink(_target: &str, _link: &Path) -> std::io::Result<()> {
    Err(std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        "symlinks unsupported on this platform",
    ))
}

/// Lowercase-hex render of a 32-byte hash for cosmetic `mesh://` URIs.
fn hex(hash: &[u8; 32]) -> String {
    let mut s = String::with_capacity(64);
    for b in hash {
        use std::fmt::Write as _;
        let _ = write!(s, "{b:02x}");
    }
    s
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Small files are fetched far more at a time than others, since only
    /// the round trip limits them, unless the caller says how many.
    #[tokio::test]
    async fn small_files_are_fetched_more_at_a_time() {
        use crate::adapter::net::{EntityKeypair, MeshNodeConfig};
        let node = async || {
            let config = MeshNodeConfig::new("127.0.0.1:0".parse().unwrap(), [0x42; 32]);
            let node = MeshNode::new(EntityKeypair::generate(), config);
            Arc::new(node.await.unwrap())
        };
        let (holder, fetcher) = (node().await, node().await);
        let (id, addr, key) = (holder.node_id(), holder.local_addr(), *holder.public_key());
        let (accepted, connected) = tokio::join!(
            holder.accept(fetcher.node_id()),
            fetcher.connect(addr, &key, id)
        );
        accepted.unwrap();
        connected.unwrap();
        let redex = Arc::new(crate::adapter::net::redex::Redex::new());
        let engine = fetcher.serve_blob_transfer(Arc::new(MeshBlobAdapter::new("f", redex)));
        // The holder never answers, so every request stays open.
        fetcher.block_peer(addr);

        let entries = (0..200u8).map(|n| {
            let size = if n < 100 { SMALL_FILE_BYTES } else { 100_000 };
            let blob = BlobRef::small("mesh://x", [n; 32], size).encode();
            DirEntry {
                path: format!("{n}"),
                kind: EntryKind::File { mode: 0, blob },
            }
        });
        let manifest = DirManifest {
            version: DIR_MANIFEST_VERSION,
            entries: entries.collect(),
        };
        let both = SMALL_FETCH_CONCURRENCY + DEFAULT_FETCH_CONCURRENCY;
        for (concurrency, expected) in [(0, both), (3, 3)] {
            let dir = tempfile::tempdir().unwrap();
            let options = FetchDirOptions {
                concurrency,
                ..FetchDirOptions::default()
            };
            let fetch = reconstruct_tree(&fetcher, id, &manifest, dir.path(), options);
            tokio::pin!(fetch);
            let mut most = 0;
            for _ in 0..50 {
                let _ =
                    tokio::time::timeout(std::time::Duration::from_millis(20), &mut fetch).await;
                most = most.max(engine.list_pending().len());
            }
            assert_eq!(most, expected);
        }
    }

    /// A file over one chunk is stored under the reference its bytes have
    /// when chunked in one piece, and hashing a directory gives the reference
    /// that storing it does.
    #[tokio::test]
    async fn large_files_are_stored_under_the_same_reference() {
        let dir = tempfile::tempdir().unwrap();
        let chunk = BLOB_CHUNK_SIZE_BYTES as usize;
        let redex = Arc::new(crate::adapter::net::redex::Redex::new());
        let adapter = MeshBlobAdapter::new("dir", redex);
        for (name, len) in [("whole", 2 * chunk), ("part", 2 * chunk + 9)] {
            let bytes: Vec<u8> = (0..len).map(|i| (i % 253) as u8).collect();
            let path = dir.path().join(name);
            std::fs::write(&path, &bytes).unwrap();
            let expected = read_and_hash(&path).unwrap().0;
            let stored = store_large_file(Some(&adapter), path.clone(), len as u64);
            assert_eq!(stored.await.unwrap(), expected);
            assert_eq!(adapter.fetch(&expected).await.unwrap(), bytes);
        }
        std::fs::write(dir.path().join("small"), b"small").unwrap();

        // One that is no longer over one chunk when it is read.
        let shrunk = store_large_file(None, dir.path().join("small"), 9 << 20);
        let small = read_and_hash(&dir.path().join("small")).unwrap().0;
        assert_eq!(shrunk.await.unwrap(), small);

        let hashed = hash_dir(dir.path()).await.unwrap();
        assert_eq!(hashed, store_dir(&adapter, dir.path()).await.unwrap());
    }

    /// BLOB-11: a directory manifest larger than the bound is refused
    /// before any fetch.
    #[tokio::test]
    async fn an_advertised_manifest_size_is_not_trusted_before_verification() {
        let chunk = ChunkRef {
            hash: [0xB1; 32],
            size: BLOB_CHUNK_SIZE_BYTES as u32,
        };
        let count = (MAX_DIR_MANIFEST_BYTES / BLOB_CHUNK_SIZE_BYTES) as usize + 1;
        let huge = BlobRef::manifest("mesh://huge", Encoding::Replicated, vec![chunk; count])
            .expect("a well-formed reference");
        assert!(huge.size() > MAX_DIR_MANIFEST_BYTES);
        let node = Arc::new(
            MeshNode::new(
                crate::adapter::net::identity::EntityKeypair::generate(),
                crate::adapter::net::MeshNodeConfig::new(
                    "127.0.0.1:0".parse().unwrap(),
                    [0x11; 32],
                ),
            )
            .await
            .unwrap(),
        );
        let dest = std::env::temp_dir().join(format!("blob11-{}", std::process::id()));
        let err = fetch_dir_with(&node, 0xB11, &huge, &dest, FetchDirOptions::default())
            .await
            .expect_err("refused");
        assert!(
            matches!(err, DirError::Manifest(ref m) if m.contains("advertises")),
            "{err}"
        );
        assert!(!dest.exists());

        // A hand-built reference whose cached total understates its chunk
        // list is bounded by the chunks (review).
        let understated = BlobRef::Manifest {
            version: super::super::blob::BLOB_REF_VERSION_V2_MANIFEST,
            uri: "mesh://understated".into(),
            encoding: Encoding::Replicated,
            chunks: vec![chunk; count],
            total_size: 1,
        };
        assert!(matches!(
            check_dir_manifest_ref(&understated),
            Err(DirError::Manifest(_))
        ));
    }

    /// SEC-04 / LINUX-01. `DirEntry::File.mode` is whatever the
    /// manifest publisher wrote, and it used to reach
    /// `Permissions::from_mode` verbatim.
    ///
    /// Platform-independent by design: the masking is a pure
    /// function precisely so the rule is pinned on every CI host,
    /// not only the ones that can chmod. The companion test below
    /// proves the rule is actually wired into the write path.
    #[test]
    fn remote_file_modes_never_carry_setuid_setgid_or_sticky() {
        // The exploit shapes named in the finding.
        assert_eq!(sanitize_remote_file_mode(0o4755), 0o755, "setuid stripped");
        assert_eq!(sanitize_remote_file_mode(0o2755), 0o755, "setgid stripped");
        assert_eq!(sanitize_remote_file_mode(0o1777), 0o777, "sticky stripped");
        assert_eq!(sanitize_remote_file_mode(0o6755), 0o755, "setuid+setgid");
        assert_eq!(sanitize_remote_file_mode(0o7777), 0o777, "all three");

        // Ordinary modes survive untouched — a fix that also broke
        // executables or private files would be traded for a
        // different bug.
        for ordinary in [0o755, 0o644, 0o600, 0o777, 0o400, 0o111] {
            assert_eq!(
                sanitize_remote_file_mode(ordinary),
                ordinary,
                "{ordinary:o} is an ordinary mode and must be preserved"
            );
        }

        // `0` means "no mode recorded" (non-Unix publisher) and must
        // stay 0 so callers skip the chmod rather than applying an
        // empty permission set.
        assert_eq!(sanitize_remote_file_mode(0), 0);

        // Special bits alone degrade to "no mode", not to a chmod of
        // the special bits with no permissions.
        assert_eq!(sanitize_remote_file_mode(0o4000), 0);

        // Nothing above the low 12 bits leaks through either — e.g. a
        // publisher that sent a full `st_mode` with S_IFREG (0o100000)
        // set rather than just the permission bits.
        assert_eq!(sanitize_remote_file_mode(0o100_644), 0o644);
        assert_eq!(sanitize_remote_file_mode(u32::MAX) & !0o777, 0);

        // The property, stated once: no output ever has a special bit.
        for mode in 0u32..0o10_000 {
            assert_eq!(
                sanitize_remote_file_mode(mode) & SPECIAL_MODE_BITS,
                0,
                "mode {mode:o} sanitized to something still privileged"
            );
        }
    }

    /// The rule above is only worth anything if the write path uses
    /// it. Writes a file with a manifest mode of `0o4755` and reads
    /// the resulting mode back off the filesystem.
    ///
    /// Unix-only: there is no `st_mode` to assert on elsewhere, and
    /// `apply_mode` is a no-op on those platforms.
    #[cfg(unix)]
    #[test]
    fn write_file_does_not_create_a_setuid_file_from_a_hostile_manifest() {
        use std::os::unix::fs::PermissionsExt;

        let dir =
            std::env::temp_dir().join(format!("net-sec04-{}-{}", std::process::id(), line!()));
        std::fs::create_dir_all(&dir).expect("temp dir");
        let path = dir.join("payload");

        write_file(&path, b"#!/bin/sh\nid\n", 0o4755).expect("write");

        let mode = std::fs::metadata(&path).expect("stat").permissions().mode();
        assert_eq!(
            mode & SPECIAL_MODE_BITS,
            0,
            "extracted file kept privileged bits: {:o} — a root-owned fetch \
             would have produced a setuid binary",
            mode
        );
        assert_eq!(
            mode & 0o777,
            0o755,
            "the ordinary permission bits should survive; got {:o}",
            mode
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// LINUX-04. The temp tree must be private in the creation
    /// syscall, not chmodded private a moment later.
    ///
    /// It is a *sibling* of the destination, so it lives in whatever
    /// directory the caller chose — often one another local user can
    /// traverse. Created with plain `create_dir` it inherited the
    /// umask (typically `0o755`), exposing the whole in-progress
    /// reconstruction for the length of the fetch.
    #[cfg(unix)]
    #[tokio::test]
    async fn fetch_temp_tree_is_private_from_the_creation_syscall() {
        use std::os::unix::fs::PermissionsExt;

        let base = std::env::temp_dir().join(format!("net-linux04-{}", std::process::id()));
        std::fs::create_dir_all(&base).expect("base");
        let dest = base.join("payload");

        let work = alloc_temp_dir(&dest).await.expect("alloc temp dir");
        let mode = std::fs::metadata(&work).expect("stat").permissions().mode();
        assert_eq!(
            mode & 0o077,
            0,
            "the in-progress fetch tree is group/other accessible: {:o}",
            mode
        );

        let _ = std::fs::remove_dir_all(&base);
    }

    /// A file destined to be private must never exist in a broader
    /// mode, including *while it is still being written* — the
    /// multi-chunk path holds the handle open across every chunk
    /// fetch, so a throttled transfer widens that window at will.
    #[cfg(unix)]
    #[test]
    fn a_private_file_is_never_world_readable_mid_write() {
        use std::io::Write as _;
        use std::os::unix::fs::PermissionsExt;

        let dir = std::env::temp_dir().join(format!("net-linux04-f-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("temp dir");
        let path = dir.join("secret");

        let mut f = create_file_with_final_mode(&path, 0o600).expect("create");

        // Stat BEFORE writing or closing: this is the state another
        // local user would find mid-transfer.
        let mode = std::fs::metadata(&path).expect("stat").permissions().mode();
        assert_eq!(
            mode & 0o077,
            0,
            "a 0600-destined file was group/other accessible while still open: {:o}",
            mode
        );

        f.write_all(b"payload").expect("write");
        drop(f);

        // And a manifest mode wider than the umask still gets there in
        // the end — umask can only clear bits at creation, so the
        // trailing chmod has to widen it back.
        let wide = dir.join("public");
        write_file(&wide, b"x", 0o644).expect("write_file");
        let mode = std::fs::metadata(&wide).expect("stat").permissions().mode();
        assert_eq!(
            mode & 0o777,
            0o644,
            "a 0644 manifest mode did not survive the umask-narrowed creation: {:o}",
            mode
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Platform-independent: the two creation helpers must actually
    /// produce a usable directory and a writable file everywhere, not
    /// just on the platform whose modes they set.
    #[test]
    fn creation_helpers_work_on_every_platform() {
        let dir =
            std::env::temp_dir().join(format!("net-linux04-x-{}-{}", std::process::id(), line!()));
        let _ = std::fs::remove_dir_all(&dir);
        create_dir_private(&dir).expect("create_dir_private");
        assert!(dir.is_dir());

        let path = dir.join("f");
        {
            use std::io::Write as _;
            let mut f = create_file_with_final_mode(&path, 0o600).expect("create file");
            f.write_all(b"hello").expect("write");
        }
        assert_eq!(std::fs::read(&path).expect("read"), b"hello");

        // BLOB-09: creation is exclusive. Each entry is created once in
        // a fresh temp tree, so an existing file can only be an aliasing
        // entry — refused, and the first file is left intact.
        assert!(matches!(
            create_file_with_final_mode(&path, 0o600),
            Err(DirError::Manifest(_))
        ));
        assert_eq!(std::fs::read(&path).expect("read"), b"hello");

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Review-bot P2 regression — the byte-permit clamp must run
    /// in the u64 domain BEFORE the u32 cast. `store_dir`
    /// previously did `(len as u32).min(...)`, so a > 4 GiB file
    /// wrapped (4 GiB + 1 B → 1 permit) and held the whole file in
    /// memory against a 1-byte budget reservation.
    #[test]
    fn in_flight_byte_permits_clamps_before_casting() {
        let budget = u32::try_from(DEFAULT_INFLIGHT_BUDGET_BYTES).unwrap();
        let chunk = u32::try_from(BLOB_CHUNK_SIZE_BYTES).unwrap();

        // Empty file still needs one permit to make progress.
        assert_eq!(in_flight_byte_permits(0, budget), 1);
        // Small file reserves exactly its size.
        assert_eq!(in_flight_byte_permits(1024, budget), 1024);
        // At and past the chunk size: capped to one chunk's worth.
        assert_eq!(in_flight_byte_permits(BLOB_CHUNK_SIZE_BYTES, budget), chunk);
        assert_eq!(
            in_flight_byte_permits(BLOB_CHUNK_SIZE_BYTES + 1, budget),
            chunk
        );
        // The wrap case: 4 GiB + 1 byte. `as u32` first would give
        // 1; the u64-domain clamp gives the chunk cap.
        assert_eq!(
            in_flight_byte_permits(u64::from(u32::MAX) + 2, budget),
            chunk
        );
        assert_eq!(in_flight_byte_permits(u64::MAX, budget), chunk);
        // A budget smaller than the chunk size wins the clamp, so
        // a giant file can still run alone.
        assert_eq!(in_flight_byte_permits(u64::MAX, 64), 64);
    }

    /// AIB-2 (CODE_REVIEW_2026_10_28): `store_dir` reads every file
    /// whole but reserves one chunk per file, so its budget decides how
    /// many large files are resident at once. Raising the FETCH budget
    /// must not raise that — two large files at a time, as before.
    #[test]
    fn store_budget_holds_at_most_two_large_files() {
        let store_budget = u32::try_from(STORE_INFLIGHT_BUDGET_BYTES).unwrap();
        let per_large_file = in_flight_byte_permits(u64::MAX, store_budget);
        assert_eq!(store_budget / per_large_file, 2);
        const {
            assert!(
                STORE_INFLIGHT_BUDGET_BYTES < DEFAULT_INFLIGHT_BUDGET_BYTES,
                "store_dir must keep its own, smaller budget"
            )
        };
    }

    #[test]
    fn safe_join_accepts_plain_relative_paths() {
        let dest = Path::new("/tmp/dest");
        let p = safe_join(dest, "a/b/c.txt").unwrap();
        assert!(p.ends_with("a/b/c.txt") || p.ends_with("a\\b\\c.txt"));
    }

    #[test]
    fn safe_join_rejects_escapes() {
        let dest = Path::new("/tmp/dest");
        assert!(safe_join(dest, "../escape").is_err());
        assert!(safe_join(dest, "a/../../escape").is_err());
        assert!(safe_join(dest, "/abs/path").is_err());
        assert!(safe_join(dest, "").is_err());
    }

    fn no_symlinks() -> BTreeSet<Vec<String>> {
        BTreeSet::new()
    }

    #[test]
    fn check_link_target_accepts_in_tree_targets() {
        let s = no_symlinks();
        // Relative target staying inside the tree, from a nested link.
        assert!(check_link_target("sub/link", "file.txt", &s).is_ok());
        assert!(check_link_target("sub/link", "../other/file.txt", &s).is_ok());
        // `..` that pops back to root but no further is fine.
        assert!(check_link_target("a/b/link", "../../c", &s).is_ok());
        // Self-referential `.` components are harmless.
        assert!(check_link_target("link", "./peer", &s).is_ok());
    }

    #[test]
    fn check_link_target_rejects_escapes() {
        let s = no_symlinks();
        // Absolute target — the classic `link -> /etc/passwd`.
        assert!(check_link_target("link", "/etc/passwd", &s).is_err());
        // Relative target escaping above root from a top-level link.
        assert!(check_link_target("link", "../etc", &s).is_err());
        // Deep `..` chain that escapes even from a nested link.
        assert!(check_link_target("a/b/link", "../../../../etc", &s).is_err());
        // Escapes midway then comes back — still rejected (the
        // intermediate step left the tree).
        assert!(check_link_target("link", "../../a/b", &s).is_err());
    }

    #[test]
    fn check_link_target_rejects_composed_symlink_escape() {
        // The composition attack the lexical-only check missed: `a -> .`
        // is in-tree (resolves to root), but a *second* link that
        // traverses `a` and then walks `..` escapes, because following
        // `a` lands at root yet the lexical model counted `a` as a
        // descent. With `a` in the declared-symlink set, the second link
        // is rejected.
        let mut s = BTreeSet::new();
        s.insert(vec!["a".to_string()]);

        // `a -> .` itself is fine — it stays at root.
        assert!(check_link_target("a", ".", &s).is_ok());
        // `b -> a/sub/../../etc` is lexically depth-neutral but resolves
        // through `a` (a symlink) → reject.
        assert!(check_link_target("b", "a/sub/../../etc", &s).is_err());
        // Pointing *at* the symlink as the final component is allowed
        // (the OS lands on `a`, doesn't traverse it; `a` is validated
        // separately).
        assert!(check_link_target("b", "a", &s).is_ok());
    }

    #[test]
    fn check_link_target_rejects_composed_escape_with_different_case() {
        // On a case-insensitive FS (Windows, default macOS) `A` and `a`
        // are the same entry, so a casing variant must not dodge the
        // traversal check. The set is keyed via `normal_components`,
        // which case-folds, and the target walk folds too.
        let mut s = BTreeSet::new();
        s.insert(normal_components("a").unwrap()); // declared symlink `a`

        // Target routes through `A` (== `a`) then escapes → reject.
        assert!(check_link_target("b", "A/sub/../../etc", &s).is_err());
        // A symlink declared in upper case is matched by a lower-case
        // traversal too (folding is symmetric).
        let mut s2 = BTreeSet::new();
        s2.insert(normal_components("Dir").unwrap());
        assert!(check_link_target("b", "dir/sub/../../../etc", &s2).is_err());
        // A link sitting under a case-variant of a symlinked parent is
        // likewise rejected.
        assert!(check_link_target("A/inner", "x", &s).is_err());
    }

    #[test]
    fn check_link_target_rejects_composed_escape_with_different_unicode_form() {
        // On a normalization-insensitive FS (default APFS) the
        // precomposed and decomposed forms of an accented name are the
        // same entry, so a normalization variant must not dodge the
        // traversal check. Declare the symlink in NFC form, route the
        // target through the NFD form.
        const NFC: &str = "caf\u{00E9}"; // "café" precomposed
        const NFD: &str = "cafe\u{0301}"; // "café" decomposed
                                          // Sanity: the two forms are byte-distinct (raw-bytes matching
                                          // would miss the bypass) but fold to the same key.
        assert_ne!(NFC, NFD);
        assert_eq!(fold_component(NFC), fold_component(NFD));

        let mut s = BTreeSet::new();
        s.insert(normal_components(NFC).unwrap()); // symlink declared NFC

        // Target routes through the NFD form (== NFC on APFS) → reject.
        assert!(check_link_target("b", &format!("{NFD}/sub/../../etc"), &s).is_err());
        // Mixed case + normalization variant also folds and is rejected.
        let upper_nfd = format!("CAFE{}", "\u{0301}");
        assert!(check_link_target("b", &format!("{upper_nfd}/x/../../../etc"), &s).is_err());
    }

    #[test]
    fn check_link_target_rejects_link_under_a_symlinked_parent() {
        // Write-side composition: if `d` is a symlink, a link declared at
        // `d/inner` would be created *through* `d` (an unknown location).
        // Reject it regardless of its target.
        let mut s = BTreeSet::new();
        s.insert(vec!["d".to_string()]);
        assert!(check_link_target("d/inner", "file.txt", &s).is_err());
    }

    #[test]
    fn manifest_round_trips_through_postcard() {
        let manifest = DirManifest {
            version: DIR_MANIFEST_VERSION,
            entries: vec![
                DirEntry {
                    path: "dir".into(),
                    kind: EntryKind::Dir { mode: 0o755 },
                },
                DirEntry {
                    path: "dir/file.txt".into(),
                    kind: EntryKind::File {
                        mode: 0o644,
                        blob: BlobRef::small("mesh://x", [7u8; 32], 3).encode(),
                    },
                },
                DirEntry {
                    path: "link".into(),
                    kind: EntryKind::Symlink {
                        target: "dir/file.txt".into(),
                    },
                },
            ],
        };
        let bytes = postcard::to_allocvec(&manifest).unwrap();
        let decoded: DirManifest = postcard::from_bytes(&bytes).unwrap();
        assert_eq!(decoded, manifest);
        assert_eq!(decoded.file_count(), 1);
        check_unique_entry_paths(&manifest.entries).expect("distinct paths are accepted");
    }

    #[test]
    fn decode_refuses_an_unsupported_manifest_version() {
        // GBLOB-02: `{0, 0}` is a structurally valid postcard manifest
        // (version 0, no entries). It must not decode as a manifest.
        let err = DirManifest::decode(&[0, 0]).expect_err("version 0 is not supported");
        assert!(
            matches!(&err, DirError::Manifest(m) if m.contains("unsupported manifest version 0")),
            "{err:?}"
        );
        let future = DirManifest {
            version: DIR_MANIFEST_VERSION + 1,
            entries: vec![],
        };
        let bytes = postcard::to_allocvec(&future).unwrap();
        assert!(DirManifest::decode(&bytes).is_err());

        let current = DirManifest {
            version: DIR_MANIFEST_VERSION,
            entries: vec![],
        };
        let bytes = postcard::to_allocvec(&current).unwrap();
        assert_eq!(DirManifest::decode(&bytes).unwrap(), current);
        assert!(matches!(
            DirManifest::decode(b"not a manifest"),
            Err(DirError::Manifest(_))
        ));
    }

    fn file_entry(path: &str) -> DirEntry {
        DirEntry {
            path: path.into(),
            kind: EntryKind::File {
                mode: 0o644,
                blob: BlobRef::small("mesh://x", [7u8; 32], 3).encode(),
            },
        }
    }

    /// BLOB-09: a manifest naming one path twice would have two fetch
    /// workers create-and-truncate the same file. Rejected, whatever
    /// the entry kinds and however the separators are spelled.
    #[test]
    fn manifest_with_duplicate_paths_is_rejected() {
        let dup_files = vec![file_entry("dir/f"), file_entry("dir/f")];
        assert!(matches!(
            check_unique_entry_paths(&dup_files),
            Err(DirError::Manifest(_))
        ));

        let dup_spelling = vec![file_entry("dir/f"), file_entry("dir//f")];
        assert!(matches!(
            check_unique_entry_paths(&dup_spelling),
            Err(DirError::Manifest(_))
        ));

        let dup_kinds = vec![
            file_entry("x"),
            DirEntry {
                path: "x".into(),
                kind: EntryKind::Symlink {
                    target: "elsewhere".into(),
                },
            },
        ];
        assert!(matches!(
            check_unique_entry_paths(&dup_kinds),
            Err(DirError::Manifest(_))
        ));

        // Distinct-case names are legitimate on a case-sensitive FS.
        let distinct = vec![
            file_entry("README"),
            file_entry("readme"),
            file_entry("dir/f"),
        ];
        check_unique_entry_paths(&distinct).expect("distinct paths are accepted");
    }

    fn store_test_adapter() -> MeshBlobAdapter {
        MeshBlobAdapter::new(
            "dir-test",
            Arc::new(crate::adapter::net::redex::Redex::new()),
        )
    }

    fn store_test_root(tag: &str) -> PathBuf {
        let root = std::env::temp_dir().join(format!(
            "net-blob09-{tag}-{}-{}",
            std::process::id(),
            unique_suffix()
        ));
        std::fs::create_dir_all(&root).expect("temp root");
        root
    }

    /// BLOB-09: two distinct non-UTF-8 Unix names used to render to
    /// the same lossy `a\u{FFFD}` manifest path, so one file's content
    /// silently replaced the other's. `store_dir` now refuses the tree.
    ///
    /// Unix-only: only Unix filesystems carry arbitrary byte names. A
    /// filesystem that refuses non-UTF-8 names itself (macOS APFS) has
    /// nothing to collide, so the test returns early there.
    #[cfg(unix)]
    #[tokio::test]
    async fn store_dir_rejects_non_utf8_names_instead_of_colliding_them() {
        use std::ffi::OsStr;
        use std::os::unix::ffi::OsStrExt;

        let root = store_test_root("name");
        let a = root.join(OsStr::from_bytes(b"a\xff"));
        let b = root.join(OsStr::from_bytes(b"a\xfe"));
        if std::fs::write(&a, b"first").is_err() || std::fs::write(&b, b"second").is_err() {
            let _ = std::fs::remove_dir_all(&root);
            return;
        }
        let err = store_dir(&store_test_adapter(), &root)
            .await
            .expect_err("a non-UTF-8 name must not be stored lossily");
        assert!(matches!(err, DirError::UnsafePath(_)), "got {err:?}");
        let _ = std::fs::remove_dir_all(&root);
    }

    /// BLOB-09: a non-UTF-8 symlink target used to be rewritten to its
    /// lossy rendering, reconstructing a link to the WRONG target.
    #[cfg(unix)]
    #[tokio::test]
    async fn store_dir_rejects_non_utf8_symlink_targets() {
        use std::ffi::OsStr;
        use std::os::unix::ffi::OsStrExt;

        let root = store_test_root("target");
        let link = root.join("link");
        if std::os::unix::fs::symlink(OsStr::from_bytes(b"t\xff"), &link).is_err() {
            let _ = std::fs::remove_dir_all(&root);
            return;
        }
        let err = store_dir(&store_test_adapter(), &root)
            .await
            .expect_err("a non-UTF-8 symlink target must not be stored lossily");
        assert!(matches!(err, DirError::UnsafePath(_)), "got {err:?}");
        let _ = std::fs::remove_dir_all(&root);
    }

    /// BLOB-09, Windows shape: NTFS names are UTF-16 and may hold an
    /// unpaired surrogate, which also has no exact `String` form (two
    /// such names used to collapse to one lossy path).
    #[cfg(windows)]
    #[tokio::test]
    async fn store_dir_rejects_names_with_unpaired_surrogates() {
        use std::os::windows::ffi::OsStringExt;

        let root = store_test_root("surrogate");
        let name = std::ffi::OsString::from_wide(&[u16::from(b'a'), 0xD800]);
        if std::fs::write(root.join(&name), b"first").is_err() {
            let _ = std::fs::remove_dir_all(&root);
            return;
        }
        let err = store_dir(&store_test_adapter(), &root)
            .await
            .expect_err("an unpaired-surrogate name must not be stored lossily");
        assert!(matches!(err, DirError::UnsafePath(_)), "got {err:?}");
        let _ = std::fs::remove_dir_all(&root);
    }

    /// The UTF-8 gate does not touch ordinary trees.
    #[tokio::test]
    async fn store_dir_accepts_unicode_names() {
        let root = store_test_root("ok");
        std::fs::write(root.join("caf\u{e9}.txt"), b"ok").expect("write");
        store_dir(&store_test_adapter(), &root)
            .await
            .expect("valid Unicode names store");
        let _ = std::fs::remove_dir_all(&root);
    }

    /// Files on both sides of the chunk boundary are stored under the hashes
    /// of their content, and come back whole: what `store_dir` no longer
    /// hashes again is still right.
    #[tokio::test]
    async fn stored_files_are_addressed_by_their_content() {
        let root = store_test_root("hashes");
        let chunk = BLOB_CHUNK_SIZE_BYTES as usize;
        let sizes = [0, 100, chunk, chunk + 1, 2 * chunk, 2 * chunk + 77];
        let content = |i: usize| -> Vec<u8> {
            (0..sizes[i])
                .map(|b| (b * 31 + b / 997 + i) as u8)
                .collect()
        };
        for i in 0..sizes.len() {
            std::fs::write(root.join(format!("f{i}")), content(i)).unwrap();
        }
        let adapter = store_test_adapter();
        let manifest = store_dir(&adapter, &root).await.unwrap();
        let manifest = adapter.fetch(&manifest).await.unwrap();
        let manifest: DirManifest = postcard::from_bytes(&manifest).unwrap();
        assert_eq!(manifest.entries.len(), sizes.len());
        for (i, entry) in manifest.entries.iter().enumerate() {
            let EntryKind::File { blob, .. } = &entry.kind else {
                panic!("not a file: {}", entry.path);
            };
            let blob = BlobRef::decode(blob).unwrap().unwrap();
            let bytes = content(i);
            let uri = format!("mesh://{}", blake3::hash(&bytes).to_hex());
            let expected = chunk_payload(&bytes).unwrap();
            let expected = expected.into_blob_ref(uri, Encoding::Replicated).unwrap();
            assert_eq!(blob, expected, "{} bytes", bytes.len());
            // Reads verify every chunk against its hash.
            assert!(adapter.fetch(&blob).await.unwrap() == bytes);
        }
        let _ = std::fs::remove_dir_all(&root);
    }
}
