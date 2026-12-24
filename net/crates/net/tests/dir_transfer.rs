//! Federation phase 2 — directory transfer over router streams.
//!
//! A stores a directory tree (`store_dir`) into its blob adapter and
//! serves blob transfer; B pulls the whole tree from A by manifest ref
//! (`fetch_dir`) over the reliable scheduled stream transport — the
//! FairScheduler transport, NOT RedEX replication and NOT nRPC. Every
//! file is reconstructed on disk byte-for-byte, nested dirs and an
//! empty dir included, with no per-chunk discovery (B pulls from the
//! single known source A).
//!
//! Run: `cargo test --features dataforts --test dir_transfer`

#![cfg(feature = "dataforts")]

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use net::adapter::net::dataforts::blob::{
    chunk_payload, BlobAdapter, BlobRef, Encoding, MeshBlobAdapter,
};
use net::adapter::net::dataforts::dir::{
    fetch_dir, fetch_dir_with, store_dir, DirEntry, DirError, DirManifest, EntryKind,
    FetchDirOptions, DIR_MANIFEST_VERSION,
};
use net::adapter::net::redex::Redex;
use net::adapter::net::{EntityKeypair, MeshNode, MeshNodeConfig, SocketBufferConfig};
use net::adapter::Adapter;

const PSK: [u8; 32] = [0x42u8; 32];
// 16 MiB of socket buffer for headroom. Each transfer stream holds at most
// `TRANSFER_STREAM_WINDOW_BYTES` (~256 KB) unacknowledged, so aggregate
// in-flight scales with the number of concurrent chunk streams. Small-file
// workloads never approach this.
const SOCKET_BUF: usize = 16 * 1024 * 1024;

fn test_config() -> MeshNodeConfig {
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let mut cfg = MeshNodeConfig::new(addr, PSK)
        .with_heartbeat_interval(Duration::from_millis(200))
        .with_session_timeout(Duration::from_secs(15))
        .with_handshake(3, Duration::from_secs(2));
    cfg.socket_buffers = SocketBufferConfig {
        send_buffer_size: SOCKET_BUF,
        recv_buffer_size: SOCKET_BUF,
    };
    cfg
}

async fn build_node() -> Arc<MeshNode> {
    let cfg = test_config();
    let keypair = EntityKeypair::generate();
    Arc::new(MeshNode::new(keypair, cfg).await.expect("MeshNode::new"))
}

async fn handshake(a: &Arc<MeshNode>, b: &Arc<MeshNode>) {
    let a_id = a.node_id();
    let b_id = b.node_id();
    let b_pub = *b.public_key();
    let b_addr = b.local_addr();
    let b_clone = b.clone();
    let accept = tokio::spawn(async move { b_clone.accept(a_id).await });
    a.connect(b_addr, &b_pub, b_id).await.expect("connect");
    accept.await.expect("accept task").expect("accept");
    a.start();
    b.start();
}

/// Best-effort scratch dir under the OS temp root, removed on drop.
struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let mut base = std::env::temp_dir();
        base.push(format!(
            "net-dir-xfer-{tag}-{}-{}-{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed),
            nanos
        ));
        std::fs::create_dir_all(&base).expect("create temp dir");
        Self(base)
    }
    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Read every regular file under `root` into a `relative-path -> bytes`
/// map (using `/` separators) so two trees can be compared regardless
/// of walk order.
fn read_tree(root: &Path) -> BTreeMap<String, Vec<u8>> {
    let mut out = BTreeMap::new();
    fn walk(root: &Path, dir: &Path, out: &mut BTreeMap<String, Vec<u8>>) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let entry = entry.unwrap();
            let abs = entry.path();
            let meta = std::fs::symlink_metadata(&abs).unwrap();
            if meta.is_dir() {
                walk(root, &abs, out);
            } else if meta.is_file() {
                let rel = abs
                    .strip_prefix(root)
                    .unwrap()
                    .to_string_lossy()
                    .replace('\\', "/");
                out.insert(rel, std::fs::read(&abs).unwrap());
            }
        }
    }
    walk(root, root, &mut out);
    out
}

fn write(root: &Path, rel: &str, bytes: &[u8]) {
    let p = root.join(rel);
    std::fs::create_dir_all(p.parent().unwrap()).unwrap();
    std::fs::write(p, bytes).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn directory_transfer_reconstructs_tree() {
    let node_a = build_node().await;
    let node_b = build_node().await;
    // B (requester) connects to A (holder).
    handshake(&node_b, &node_a).await;
    let a_id = node_a.node_id();

    let redex_a = Arc::new(Redex::new());
    let adapter_a = Arc::new(MeshBlobAdapter::new("a", redex_a));
    let redex_b = Arc::new(Redex::new());
    let adapter_b = Arc::new(MeshBlobAdapter::new("b", redex_b));
    node_a.serve_blob_transfer(adapter_a.clone());
    node_b.serve_blob_transfer(adapter_b);

    // Build a source tree: nested dirs, a tiny file, a mid file (multi-
    // frame, exercises the data plane), a zero-byte file, and an empty
    // directory.
    let src = TempDir::new("src");
    write(src.path(), "readme.txt", b"hello directory transfer");
    write(
        src.path(),
        "a/one.bin",
        &(0..5000u32).map(|i| i as u8).collect::<Vec<_>>(),
    );
    write(
        src.path(),
        "a/b/two.bin",
        &(0..50_000u32).map(|i| (i % 251) as u8).collect::<Vec<_>>(),
    );
    write(src.path(), "a/b/empty.dat", b"");
    std::fs::create_dir_all(src.path().join("c/empty_dir")).unwrap();

    // A stores the tree.
    let manifest_ref = store_dir(&adapter_a, src.path()).await.expect("store_dir");

    // B pulls it from A.
    let dest = TempDir::new("dest");
    let stats = fetch_dir(&node_b, a_id, &manifest_ref, dest.path(), 0)
        .await
        .expect("fetch_dir");

    // Files reconstructed byte-for-byte.
    let want = read_tree(src.path());
    let got = read_tree(dest.path());
    assert_eq!(
        got, want,
        "reconstructed tree must match source byte-for-byte"
    );
    assert_eq!(stats.files, want.len(), "stats.files matches file count");

    // The empty directory survived.
    assert!(
        dest.path().join("c/empty_dir").is_dir(),
        "empty directory must be recreated"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn directory_transfer_many_small_files() {
    // The node_modules-shaped case: many small files, one known source,
    // no per-chunk advertisement. This is what the advertisement-ceiling
    // path (~15-20 chunks/node) could not deliver.
    let node_a = build_node().await;
    let node_b = build_node().await;
    handshake(&node_b, &node_a).await;
    let a_id = node_a.node_id();

    let redex_a = Arc::new(Redex::new());
    let adapter_a = Arc::new(MeshBlobAdapter::new("a", redex_a));
    let redex_b = Arc::new(Redex::new());
    let adapter_b = Arc::new(MeshBlobAdapter::new("b", redex_b));
    node_a.serve_blob_transfer(adapter_a.clone());
    node_b.serve_blob_transfer(adapter_b);

    let src = TempDir::new("manysrc");
    let n = 200usize; // well past the ~15-20 advertisement ceiling
    for i in 0..n {
        let body = format!("file {i} contents — {}", "x".repeat(i % 64));
        write(
            src.path(),
            &format!("pkg{}/mod{}.js", i % 12, i),
            body.as_bytes(),
        );
    }

    let manifest_ref = store_dir(&adapter_a, src.path()).await.expect("store_dir");
    let dest = TempDir::new("manydest");
    let stats = fetch_dir(&node_b, a_id, &manifest_ref, dest.path(), 0)
        .await
        .expect("fetch_dir");

    assert_eq!(stats.files, n, "all {n} files transferred");
    assert_eq!(read_tree(dest.path()), read_tree(src.path()), "trees match");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn directory_transfer_many_large_files() {
    // Several 4 MiB files in one tree, pulled at the default fan-out.
    // Without the in-flight byte budget, the default concurrency (16)
    // would put ~16 × 4 MiB on the wire at once, overflow the recv
    // buffer, and time out (see tests/transfer_concurrency.rs). The
    // budget self-limits large files to a couple concurrent so the tree
    // transfers cleanly.
    let node_a = build_node().await;
    let node_b = build_node().await;
    handshake(&node_b, &node_a).await;
    let a_id = node_a.node_id();

    let redex_a = Arc::new(Redex::new());
    let adapter_a = Arc::new(MeshBlobAdapter::new("a", redex_a));
    let redex_b = Arc::new(Redex::new());
    let adapter_b = Arc::new(MeshBlobAdapter::new("b", redex_b));
    node_a.serve_blob_transfer(adapter_a.clone());
    node_b.serve_blob_transfer(adapter_b);

    let src = TempDir::new("biglots-src");
    let n = 6usize;
    for i in 0..n {
        let body: Vec<u8> = (0..4 * 1024 * 1024usize)
            .map(|j| ((j + i) % 251) as u8)
            .collect();
        write(src.path(), &format!("artifact{i}.bin"), &body);
    }

    let manifest_ref = store_dir(&adapter_a, src.path()).await.expect("store_dir");
    let dest = TempDir::new("biglots-dest");
    // Pass the default fan-out (16) — the byte budget, not this count, is
    // what keeps concurrent large files from overflowing the buffer.
    let stats = fetch_dir(&node_b, a_id, &manifest_ref, dest.path(), 16)
        .await
        .expect("fetch_dir (many large files)");

    assert_eq!(stats.files, n, "all {n} large files transferred");
    assert_eq!(read_tree(dest.path()), read_tree(src.path()), "trees match");
}

/// Generate a `node_modules`-shaped tree under `root`: many packages,
/// each with a few small metadata/source files at depth 2-4, some
/// packages carrying a larger bundled file, and (on unix) a `.bin`
/// symlink. Deterministic content. Returns `(file_count, total_bytes)`.
fn gen_node_modules(root: &Path, packages: usize) -> (usize, u64) {
    let mut files = 0usize;
    let mut bytes = 0u64;
    let mut emit = |rel: String, len: usize, seed: u8| {
        let body: Vec<u8> = (0..len)
            .map(|i| ((i + seed as usize) % 251) as u8)
            .collect();
        write(root, &rel, &body);
        files += 1;
        bytes += len as u64;
    };
    for p in 0..packages {
        let pkg = format!("node_modules/pkg{p:04}");
        // package.json + entry + readme — the small-file bulk.
        emit(format!("{pkg}/package.json"), 200 + (p % 400), 1);
        emit(format!("{pkg}/index.js"), 800 + (p * 7 % 4000), 2);
        emit(format!("{pkg}/README.md"), 500 + (p % 1500), 3);
        // a lib/ dir with several modules (depth 3)
        for f in 0..(3 + p % 5) {
            emit(
                format!("{pkg}/lib/mod{f}.js"),
                300 + (p * f % 6000),
                (f + 4) as u8,
            );
        }
        // every 7th package has a bigger bundled artifact + deeper nest
        if p % 7 == 0 {
            emit(
                format!("{pkg}/dist/bundle.min.js"),
                40_000 + (p % 20_000),
                9,
            );
            emit(
                format!("{pkg}/node_modules/dep{p}/index.js"),
                600 + (p % 2000),
                11,
            );
        }
    }
    // A symlink (best-effort; only exercised where the OS + privilege
    // allow — fetch_dir tolerates failure and read_tree skips links).
    #[cfg(unix)]
    {
        let link = root.join("node_modules/.bin/cli");
        let _ = std::fs::create_dir_all(link.parent().unwrap());
        let _ = std::os::unix::fs::symlink("../pkg0000/index.js", &link);
    }
    (files, bytes)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "scale benchmark — run with --ignored --nocapture"]
async fn bench_nodemodules_scale() {
    // Phase 2 of FAIRSCHEDULER_TRANSPORT_PLAN: a node_modules-shaped
    // tree transferred between paired nodes. NOTE: the plan's absolute
    // target (200 MB / 30k files < 30 s) is a LINUX-localhost figure; on
    // a Windows host the per-datagram loopback latency caps throughput
    // (see transfer_fairness bench), so we report the actual numbers and
    // the structural correctness rather than asserting the wall-clock.
    const PACKAGES: usize = 1500; // ~13k files — toward node_modules scale
    const CONCURRENCY: usize = 16;
    // No per-chunk memory cap: the store now defaults chunk files to a
    // 0 initial reservation and the grow-only segment sizes to content
    // (the on-demand-sizing fix). So ~13k chunks cost ≈ Σ(content), not
    // 13k × 64 MiB. This is the regime that OOM'd before the fix.

    let node_a = build_node().await;
    let node_b = build_node().await;
    handshake(&node_b, &node_a).await;
    let a_id = node_a.node_id();

    let redex_a = Arc::new(Redex::new());
    let adapter_a = Arc::new(MeshBlobAdapter::new("a", redex_a));
    let redex_b = Arc::new(Redex::new());
    let adapter_b = Arc::new(MeshBlobAdapter::new("b", redex_b));
    node_a.serve_blob_transfer(adapter_a.clone());
    node_b.serve_blob_transfer(adapter_b);

    let src = TempDir::new("nm-src");
    let (file_count, total_bytes) = gen_node_modules(src.path(), PACKAGES);
    let mib = total_bytes as f64 / (1024.0 * 1024.0);

    let store_start = Instant::now();
    let manifest_ref = store_dir(&adapter_a, src.path()).await.expect("store_dir");
    let store_elapsed = store_start.elapsed();

    let dest = TempDir::new("nm-dest");
    let xfer_start = Instant::now();
    let stats = fetch_dir(&node_b, a_id, &manifest_ref, dest.path(), CONCURRENCY)
        .await
        .expect("fetch_dir");
    let xfer_elapsed = xfer_start.elapsed();

    println!("── node_modules-scale transfer ──");
    println!("  tree:     {file_count} files, {mib:.1} MiB (deep-nested, mixed sizes)");
    println!("  store:    {store_elapsed:?}");
    println!(
        "  transfer: {xfer_elapsed:?} = {:.1} MiB/s, {:.0} files/s",
        mib / xfer_elapsed.as_secs_f64(),
        stats.files as f64 / xfer_elapsed.as_secs_f64()
    );
    println!(
        "  stats:    {} files, {} dirs, {} bytes",
        stats.files, stats.dirs, stats.bytes
    );

    // Correctness is the hard pass criterion regardless of platform speed.
    assert_eq!(stats.files, file_count, "every file transferred");
    assert_eq!(stats.bytes, total_bytes, "byte total matches");
    assert_eq!(
        read_tree(dest.path()),
        read_tree(src.path()),
        "reconstructed node_modules matches source byte-for-byte",
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "scale benchmark — run with --ignored --nocapture"]
async fn bench_throughput_invariance() {
    // The architectural claim (plan Phase 2): for EQUAL byte volume,
    // throughput at high file count should be within 80% of throughput
    // at low file count — i.e. the fair scheduler amortizes per-stream
    // overhead so volume, not file count, sets the rate. Measure both
    // extremes and report the ratio. Honest finding either way.
    const VOLUME: usize = 8 * 1024 * 1024; // 8 MiB each arm
    const CONCURRENCY: usize = 8;

    // `cap` is the per-chunk RedEX segment reservation — it must cover
    // the arm's largest chunk (the file, or the directory manifest)
    // while keeping `chunk_count × cap` bounded (see the scale bench).
    async fn run_arm(label: &str, files: usize, file_len: usize, cap: usize) -> f64 {
        let node_a = build_node().await;
        let node_b = build_node().await;
        handshake(&node_b, &node_a).await;
        let a_id = node_a.node_id();
        let adapter_a = Arc::new(
            MeshBlobAdapter::new("a", Arc::new(Redex::new())).with_chunk_file_max_memory_bytes(cap),
        );
        let adapter_b = Arc::new(MeshBlobAdapter::new("b", Arc::new(Redex::new())));
        node_a.serve_blob_transfer(adapter_a.clone());
        node_b.serve_blob_transfer(adapter_b);

        let src = TempDir::new("inv-src");
        for f in 0..files {
            let body: Vec<u8> = (0..file_len).map(|i| ((i + f) % 251) as u8).collect();
            write(src.path(), &format!("d{}/f{f}.bin", f % 32), &body);
        }
        let manifest_ref = store_dir(&adapter_a, src.path()).await.expect("store_dir");
        let dest = TempDir::new("inv-dest");
        let start = Instant::now();
        let stats = fetch_dir(&node_b, a_id, &manifest_ref, dest.path(), CONCURRENCY)
            .await
            .expect("fetch_dir");
        let elapsed = start.elapsed();
        let mib = stats.bytes as f64 / (1024.0 * 1024.0);
        let rate = mib / elapsed.as_secs_f64();
        println!("  {label}: {files} files × {file_len} B = {mib:.1} MiB in {elapsed:?} = {rate:.2} MiB/s");
        rate
    }

    println!(
        "── throughput invariance (equal {} MiB volume) ──",
        VOLUME / (1024 * 1024)
    );
    // Low file count: few 4 MiB files (cap covers one 4 MiB chunk).
    let low = run_arm(
        "few-large ",
        VOLUME / (4 * 1024 * 1024),
        4 * 1024 * 1024,
        5 * 1024 * 1024,
    )
    .await;
    // High file count: many 8 KiB files (cap covers the ~80 KiB manifest).
    let high = run_arm("many-small", VOLUME / (8 * 1024), 8 * 1024, 256 * 1024).await;
    let ratio = high / low;
    println!("  invariance ratio (many-small / few-large): {ratio:.2}  (plan target ≥ 0.80)");
    if ratio >= 0.80 {
        println!("  ✓ throughput scales with volume, not file count");
    } else {
        println!(
            "  ✗ per-file overhead is significant: many-small is {:.0}% of few-large throughput",
            ratio * 100.0
        );
    }
    // Report-only — this bench documents the property; it does not gate CI.
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn directory_transfer_large_multichunk_file() {
    // A file larger than the 4 MiB chunk threshold becomes a
    // BlobRef::Manifest (multiple content-addressed chunks). This
    // exercises the dir wrapper's transfer_fetch_blob Manifest branch —
    // fetch each chunk by hash via the transfer transport and
    // concatenate in manifest order — which the small-file tests never
    // hit (they're all single-chunk Small blobs).
    use net::adapter::net::dataforts::blob::BLOB_CHUNK_SIZE_BYTES;

    let node_a = build_node().await;
    let node_b = build_node().await;
    handshake(&node_b, &node_a).await;
    let a_id = node_a.node_id();

    let redex_a = Arc::new(Redex::new());
    let adapter_a = Arc::new(MeshBlobAdapter::new("a", redex_a));
    let redex_b = Arc::new(Redex::new());
    let adapter_b = Arc::new(MeshBlobAdapter::new("b", redex_b));
    node_a.serve_blob_transfer(adapter_a.clone());
    node_b.serve_blob_transfer(adapter_b);

    // ~9 MiB ⇒ 3 chunks (4 MiB + 4 MiB + ~1 MiB). A small sibling file
    // checks the mixed Manifest+Small case in one tree.
    let big_len = 9 * 1024 * 1024usize;
    assert!(
        big_len as u64 > BLOB_CHUNK_SIZE_BYTES,
        "must exceed one chunk"
    );
    let big: Vec<u8> = (0..big_len).map(|i| (i % 251) as u8).collect();

    let src = TempDir::new("bigsrc");
    write(src.path(), "small.txt", b"a small sibling");
    write(src.path(), "data/big.bin", &big);

    let manifest_ref = store_dir(&adapter_a, src.path()).await.expect("store_dir");
    let dest = TempDir::new("bigdest");
    let stats = fetch_dir(&node_b, a_id, &manifest_ref, dest.path(), 0)
        .await
        .expect("fetch_dir");

    assert_eq!(stats.files, 2, "both files transferred");
    assert_eq!(stats.bytes, (big_len + 15) as u64, "byte total");
    let got = read_tree(dest.path());
    assert_eq!(got.get("data/big.bin").map(|v| v.len()), Some(big_len));
    assert_eq!(
        read_tree(dest.path()),
        read_tree(src.path()),
        "multi-chunk file + sibling reconstruct byte-for-byte"
    );
}

// ── Atomic reconstruction (FETCH_DIR_ATOMIC_PLAN) ───────────────────

/// Lowercase-hex of a 32-byte hash.
fn hex32(h: &[u8; 32]) -> String {
    use std::fmt::Write as _;
    let mut s = String::with_capacity(64);
    for b in h {
        let _ = write!(s, "{b:02x}");
    }
    s
}

/// Store a hand-crafted manifest as a blob on `adapter` and return its
/// ref — lets a test drive `fetch_dir` with a manifest that `store_dir`
/// would never emit (e.g. one whose entry path escapes the destination,
/// to deterministically fail reconstruction after the temp dir exists).
async fn store_manifest(adapter: &MeshBlobAdapter, manifest: &DirManifest) -> BlobRef {
    let bytes = postcard::to_allocvec(manifest).unwrap();
    let hash: [u8; 32] = blake3::hash(&bytes).into();
    let chunked = chunk_payload(&bytes).unwrap();
    let blob_ref = chunked
        .into_blob_ref(format!("mesh://{}", hex32(&hash)), Encoding::Replicated)
        .unwrap();
    adapter.store(&blob_ref, &bytes).await.unwrap();
    blob_ref
}

/// Names under `parent` that look like `fetch_dir` temp/backup orphans
/// for destination `base` (`.<base>.fetch_*` / `.<base>.replaced_*`).
fn temp_orphans(parent: &Path, base: &str) -> Vec<String> {
    let fetch_pfx = format!(".{base}.fetch_");
    let repl_pfx = format!(".{base}.replaced_");
    let mut out = Vec::new();
    if let Ok(rd) = std::fs::read_dir(parent) {
        for e in rd.flatten() {
            let name = e.file_name().to_string_lossy().into_owned();
            if name.starts_with(&fetch_pfx) || name.starts_with(&repl_pfx) {
                out.push(name);
            }
        }
    }
    out
}

/// Successful replacement installs the new tree AND drops files from a
/// previous version that aren't in the new manifest (no stale-file
/// accumulation), leaving no temp/backup orphans.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fetch_dir_replaces_and_removes_stale_files() {
    let node_a = build_node().await;
    let node_b = build_node().await;
    handshake(&node_b, &node_a).await;
    let a_id = node_a.node_id();

    let adapter_a = Arc::new(MeshBlobAdapter::new("a", Arc::new(Redex::new())));
    node_a.serve_blob_transfer(adapter_a.clone());
    node_b.serve_blob_transfer(Arc::new(MeshBlobAdapter::new("b", Arc::new(Redex::new()))));

    // v1 = {a.txt: "A1", b.txt: "B1"}.
    let src1 = TempDir::new("src1");
    write(src1.path(), "a.txt", b"A1");
    write(src1.path(), "b.txt", b"B1");
    let m1 = store_dir(&adapter_a, src1.path()).await.expect("store v1");

    // v2 = {a.txt: "A2"} only.
    let src2 = TempDir::new("src2");
    write(src2.path(), "a.txt", b"A2");
    let m2 = store_dir(&adapter_a, src2.path()).await.expect("store v2");

    let parent = TempDir::new("parent");
    let dest = parent.path().join("dest");

    fetch_dir(&node_b, a_id, &m1, &dest, 0)
        .await
        .expect("fetch v1");
    assert_eq!(
        read_tree(&dest).keys().cloned().collect::<Vec<_>>(),
        vec!["a.txt".to_string(), "b.txt".to_string()],
        "v1 has both files"
    );

    fetch_dir(&node_b, a_id, &m2, &dest, 0)
        .await
        .expect("fetch v2");
    let got = read_tree(&dest);
    assert_eq!(
        got.keys().cloned().collect::<Vec<_>>(),
        vec!["a.txt".to_string()],
        "stale b.txt removed by the atomic replace"
    );
    assert_eq!(
        got.get("a.txt").map(Vec::as_slice),
        Some(&b"A2"[..]),
        "new content"
    );
    assert!(
        temp_orphans(parent.path(), "dest").is_empty(),
        "no temp/backup orphans after a successful replace"
    );
}

/// A failure mid-reconstruction (here: an unsafe manifest path, which
/// fails after the temp dir is created) leaves an existing `dest`
/// byte-for-byte untouched and removes the temp tree.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fetch_dir_failure_preserves_existing_dest() {
    let node_a = build_node().await;
    let node_b = build_node().await;
    handshake(&node_b, &node_a).await;
    let a_id = node_a.node_id();

    let adapter_a = Arc::new(MeshBlobAdapter::new("a", Arc::new(Redex::new())));
    node_a.serve_blob_transfer(adapter_a.clone());
    node_b.serve_blob_transfer(Arc::new(MeshBlobAdapter::new("b", Arc::new(Redex::new()))));

    // Seed `dest` with a known good tree.
    let src = TempDir::new("src");
    write(src.path(), "keep.txt", b"original");
    let m_good = store_dir(&adapter_a, src.path()).await.expect("store good");
    let parent = TempDir::new("parent");
    let dest = parent.path().join("dest");
    fetch_dir(&node_b, a_id, &m_good, &dest, 0)
        .await
        .expect("seed dest");
    let before = read_tree(&dest);

    // A manifest whose entry escapes the destination root → reconstruction
    // fails (UnsafePath) after the temp dir is created.
    let bad = DirManifest {
        version: DIR_MANIFEST_VERSION,
        entries: vec![DirEntry {
            path: "../escape.txt".into(),
            kind: EntryKind::File {
                mode: 0o644,
                blob: BlobRef::small("mesh://x", [0xAB; 32], 4).encode(),
            },
        }],
    };
    let m_bad = store_manifest(&adapter_a, &bad).await;

    let err = fetch_dir(&node_b, a_id, &m_bad, &dest, 0).await;
    assert!(err.is_err(), "unsafe manifest path must fail the fetch");

    assert_eq!(read_tree(&dest), before, "dest unchanged after the failure");
    assert!(
        temp_orphans(parent.path(), "dest").is_empty(),
        "temp tree cleaned up on failure"
    );
}

/// A directory fetch that its caller drops stops: no chunk stays requested
/// and the temp tree is removed. The files used to be fetched to the end.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dropped_fetch_stops_and_removes_its_temp_tree() {
    let node_a = build_node().await;
    let node_b = build_node().await;
    handshake(&node_b, &node_a).await;
    let a_id = node_a.node_id();
    let adapter_a = Arc::new(MeshBlobAdapter::new("a", Arc::new(Redex::new())));
    node_a.serve_blob_transfer(adapter_a.clone());
    let engine_b =
        node_b.serve_blob_transfer(Arc::new(MeshBlobAdapter::new("b", Arc::new(Redex::new()))));

    let src = TempDir::new("src");
    for i in 0..400 {
        write(src.path(), &format!("f{i}.bin"), &vec![i as u8; 20_000 + i]);
    }
    let manifest = store_dir(&adapter_a, src.path()).await.expect("store");
    let parent = TempDir::new("parent");
    let dest = parent.path().join("dest");

    let fetch = {
        let (node_b, dest) = (node_b.clone(), dest.clone());
        tokio::spawn(async move { fetch_dir(&node_b, a_id, &manifest, &dest, 2).await })
    };
    while temp_orphans(parent.path(), "dest").is_empty() {
        assert!(!fetch.is_finished(), "precondition: caught under way");
        tokio::task::yield_now().await;
    }
    // From here on nothing is answered, so the files under way stay so.
    node_a.block_peer(node_b.local_addr());
    let deadline = Instant::now() + Duration::from_secs(5);
    while engine_b.list_pending().is_empty() {
        assert!(Instant::now() < deadline, "precondition: files requested");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    fetch.abort();
    assert!(fetch.await.unwrap_err().is_cancelled());

    // Well inside the 15 s a chunk waits for a silent holder.
    let deadline = Instant::now() + Duration::from_secs(5);
    while !(engine_b.list_pending().is_empty() && temp_orphans(parent.path(), "dest").is_empty()) {
        assert!(
            Instant::now() < deadline,
            "still going: {} requested, temp trees {:?}",
            engine_b.list_pending().len(),
            temp_orphans(parent.path(), "dest"),
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(!dest.exists());
}

/// A failure when `dest` did not exist must not leave `dest` (nor any
/// temp orphan) behind.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fetch_dir_failure_does_not_create_dest() {
    let node_a = build_node().await;
    let node_b = build_node().await;
    handshake(&node_b, &node_a).await;
    let a_id = node_a.node_id();

    let adapter_a = Arc::new(MeshBlobAdapter::new("a", Arc::new(Redex::new())));
    node_a.serve_blob_transfer(adapter_a.clone());
    node_b.serve_blob_transfer(Arc::new(MeshBlobAdapter::new("b", Arc::new(Redex::new()))));

    let bad = DirManifest {
        version: DIR_MANIFEST_VERSION,
        entries: vec![DirEntry {
            path: "../escape.txt".into(),
            kind: EntryKind::File {
                mode: 0o644,
                blob: BlobRef::small("mesh://x", [0xCD; 32], 4).encode(),
            },
        }],
    };
    let m_bad = store_manifest(&adapter_a, &bad).await;

    let parent = TempDir::new("parent");
    let dest = parent.path().join("never");
    assert!(fetch_dir(&node_b, a_id, &m_bad, &dest, 0).await.is_err());
    assert!(!dest.exists(), "dest must not exist after a failed fetch");
    assert!(
        temp_orphans(parent.path(), "never").is_empty(),
        "no temp orphan after a failed fetch into a fresh dest"
    );
}

/// BLOB-09: a manifest naming one path twice (two File entries with
/// different content) used to be reconstructed by two fetch workers
/// that each truncated the same pathname — the fetch "succeeded" with
/// one file's content silently lost. It is now rejected before any
/// reconstruction, leaving no dest and no temp orphan.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fetch_dir_rejects_a_manifest_with_duplicate_paths() {
    let node_a = build_node().await;
    let node_b = build_node().await;
    handshake(&node_b, &node_a).await;
    let a_id = node_a.node_id();

    let adapter_a = Arc::new(MeshBlobAdapter::new("a", Arc::new(Redex::new())));
    node_a.serve_blob_transfer(adapter_a.clone());
    node_b.serve_blob_transfer(Arc::new(MeshBlobAdapter::new("b", Arc::new(Redex::new()))));

    // Two real, fetchable file blobs so the pre-fix fetch would succeed.
    let mut entries = Vec::new();
    for content in [&b"first content"[..], &b"second, longer content"[..]] {
        let hash: [u8; 32] = blake3::hash(content).into();
        let blob = chunk_payload(content)
            .unwrap()
            .into_blob_ref(format!("mesh://{}", hex32(&hash)), Encoding::Replicated)
            .unwrap();
        adapter_a.store(&blob, content).await.unwrap();
        entries.push(DirEntry {
            path: "same.txt".into(),
            kind: EntryKind::File {
                mode: 0o644,
                blob: blob.encode(),
            },
        });
    }
    let dup = DirManifest {
        version: DIR_MANIFEST_VERSION,
        entries,
    };
    let m_dup = store_manifest(&adapter_a, &dup).await;

    let parent = TempDir::new("parent");
    let dest = parent.path().join("dup");
    let err = fetch_dir(&node_b, a_id, &m_dup, &dest, 0)
        .await
        .expect_err("a duplicate-path manifest must fail the fetch");
    assert!(
        matches!(err, DirError::Manifest(_)),
        "expected a typed manifest error, got {err:?}"
    );
    assert!(!dest.exists(), "dest must not exist after the rejection");
    assert!(
        temp_orphans(parent.path(), "dup").is_empty(),
        "no temp orphan after the rejection"
    );
}

/// Whether `dir`'s filesystem treats names that differ only in case as
/// one name (Windows / macOS defaults), probed rather than assumed.
fn case_insensitive(dir: &std::path::Path) -> bool {
    let probe = dir.join("CaseProbe");
    std::fs::write(&probe, b"x").unwrap();
    let folded = dir.join("caseprobe").exists();
    std::fs::remove_file(&probe).unwrap();
    folded
}

/// BLOB-09 residual: `Readme.txt` and `README.txt` are distinct exact
/// paths, so the duplicate-path check passes them — but on a
/// case-insensitive filesystem they are one file, and the second fetch
/// worker used to truncate the first's content away while the fetch
/// "succeeded". Creation is now exclusive: on such a filesystem the
/// fetch fails with a typed manifest error (no dest, no temp orphan);
/// on a case-sensitive one the same tree is legitimate and both files
/// land with their own content.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fetch_dir_refuses_names_that_alias_on_the_destination_filesystem() {
    let node_a = build_node().await;
    let node_b = build_node().await;
    handshake(&node_b, &node_a).await;
    let a_id = node_a.node_id();

    let adapter_a = Arc::new(MeshBlobAdapter::new("a", Arc::new(Redex::new())));
    node_a.serve_blob_transfer(adapter_a.clone());
    node_b.serve_blob_transfer(Arc::new(MeshBlobAdapter::new("b", Arc::new(Redex::new()))));

    let files: [(&str, &[u8]); 2] = [
        ("Readme.txt", b"first content"),
        ("README.txt", b"second, longer content"),
    ];
    let mut entries = Vec::new();
    for (path, content) in files {
        let hash: [u8; 32] = blake3::hash(content).into();
        let blob = chunk_payload(content)
            .unwrap()
            .into_blob_ref(format!("mesh://{}", hex32(&hash)), Encoding::Replicated)
            .unwrap();
        adapter_a.store(&blob, content).await.unwrap();
        entries.push(DirEntry {
            path: path.into(),
            kind: EntryKind::File {
                mode: 0o644,
                blob: blob.encode(),
            },
        });
    }
    let manifest = DirManifest {
        version: DIR_MANIFEST_VERSION,
        entries,
    };
    let m = store_manifest(&adapter_a, &manifest).await;

    let parent = TempDir::new("parent");
    let dest = parent.path().join("cased");
    let result = fetch_dir(&node_b, a_id, &m, &dest, 0).await;
    if case_insensitive(parent.path()) {
        let err = result.expect_err("aliasing names must fail the fetch, not drop a file");
        assert!(
            matches!(err, DirError::Manifest(_)),
            "expected a typed manifest error, got {err:?}"
        );
        assert!(!dest.exists(), "dest must not exist after the rejection");
        assert!(
            temp_orphans(parent.path(), "cased").is_empty(),
            "no temp orphan after the rejection"
        );
    } else {
        result.expect("distinct-case names are a legitimate tree here");
        for (path, content) in files {
            assert_eq!(std::fs::read(dest.join(path)).unwrap(), content);
        }
    }
}

/// Two concurrent fetches into sibling destinations don't collide on
/// their temp paths and each reconstructs its own tree.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_fetch_into_adjacent_dests() {
    let node_a = build_node().await;
    let node_b = build_node().await;
    handshake(&node_b, &node_a).await;
    let a_id = node_a.node_id();

    let adapter_a = Arc::new(MeshBlobAdapter::new("a", Arc::new(Redex::new())));
    node_a.serve_blob_transfer(adapter_a.clone());
    node_b.serve_blob_transfer(Arc::new(MeshBlobAdapter::new("b", Arc::new(Redex::new()))));

    let src1 = TempDir::new("src1");
    write(src1.path(), "x.txt", b"tree-one");
    let m1 = store_dir(&adapter_a, src1.path()).await.expect("store 1");
    let src2 = TempDir::new("src2");
    write(src2.path(), "y.txt", b"tree-two");
    let m2 = store_dir(&adapter_a, src2.path()).await.expect("store 2");

    let parent = TempDir::new("parent");
    let dest_a = parent.path().join("a");
    let dest_b = parent.path().join("b");

    let (r1, r2) = tokio::join!(
        fetch_dir(&node_b, a_id, &m1, &dest_a, 0),
        fetch_dir(&node_b, a_id, &m2, &dest_b, 0),
    );
    r1.expect("fetch a");
    r2.expect("fetch b");

    assert_eq!(read_tree(&dest_a), read_tree(src1.path()), "dest_a == src1");
    assert_eq!(read_tree(&dest_b), read_tree(src2.path()), "dest_b == src2");
    assert!(temp_orphans(parent.path(), "a").is_empty());
    assert!(temp_orphans(parent.path(), "b").is_empty());
}

// ── store_dir parallelization (PERF_AUDIT §6.9) ─────────────────────

/// PERF_AUDIT §6.9 — `store_dir` processes files with bounded
/// parallelism (`buffer_unordered`), so entries complete out of
/// path order; the manifest must still come out deterministically
/// path-ordered. The first-by-path file is large (slow read +
/// store through the spawn_blocking branch) while the rest are
/// tiny and finish first — under completion-ordering the big file
/// would land last.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn store_dir_manifest_is_path_ordered_despite_parallel_completion() {
    let adapter = Arc::new(MeshBlobAdapter::new("order", Arc::new(Redex::new())));
    let src = TempDir::new("ordersrc");
    // 600 KiB — above the 256 KiB blocking-FS threshold.
    let big = vec![0xAB; 600 * 1024];
    write(src.path(), "aaa_big.bin", &big);
    for i in 0..40 {
        write(
            src.path(),
            &format!("zz/f{i:02}.txt"),
            format!("tiny {i}").as_bytes(),
        );
    }

    let manifest_ref = store_dir(&adapter, src.path()).await.expect("store_dir");
    let manifest_bytes = adapter.fetch(&manifest_ref).await.expect("manifest fetch");
    let manifest: DirManifest = postcard::from_bytes(&manifest_bytes).expect("manifest decode");
    assert_eq!(manifest.version, DIR_MANIFEST_VERSION);

    let paths: Vec<&str> = manifest.entries.iter().map(|e| e.path.as_str()).collect();
    let mut sorted = paths.clone();
    sorted.sort_unstable();
    assert_eq!(
        paths, sorted,
        "manifest entries must be path-ordered, not completion-ordered"
    );
    assert_eq!(
        paths.first().copied(),
        Some("aaa_big.bin"),
        "slow big file must still sort first by path"
    );
    // 1 big file + the `zz` dir entry + 40 tiny files.
    assert_eq!(manifest.entries.len(), 42);
}

/// PERF_AUDIT §6.9 — a single file failing its store must fail the
/// whole `store_dir` (no partial-manifest publish), and the
/// failure must leave the adapter fully usable: clearing the
/// fault and re-running succeeds. The fault is injected by
/// pre-poisoning the chunk slot for one file's content hash with
/// different-LENGTH bytes — the content-addressed store of the
/// honest file then surfaces `HashMismatch` from inside the
/// parallel store loop.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn store_dir_surfaces_file_store_error_and_recovers_after_fix() {
    let redex = Arc::new(Redex::new());
    let adapter = Arc::new(MeshBlobAdapter::new("err", redex.clone()));
    let src = TempDir::new("errsrc");
    let poisoned_body = b"poison-target file body".to_vec();
    write(src.path(), "m/poisoned.bin", &poisoned_body);
    for i in 0..10 {
        write(
            src.path(),
            &format!("ok/f{i}.txt"),
            format!("fine {i}").as_bytes(),
        );
    }

    // Pre-poison the chunk slot for poisoned.bin's content hash
    // with shorter bytes. store_dir's store of the honest file
    // fails the content-addressed length check and must propagate.
    let hash: [u8; 32] = blake3::hash(&poisoned_body).into();
    let channel = MeshBlobAdapter::chunk_channel_for_hash(&hash);
    let file = redex
        .open_file(&channel, net::adapter::net::redex::RedexFileConfig::new())
        .expect("open poison channel");
    file.append(b"short poison").expect("append poison");

    let err = store_dir(&adapter, src.path()).await;
    assert!(
        err.is_err(),
        "poisoned chunk slot must fail store_dir; got {err:?}"
    );

    // Clear the fault and re-run: store_dir must succeed and emit
    // a complete manifest (1 poisoned + 10 ok files + 2 dirs).
    adapter.delete_chunk(&hash).await.expect("clear poison");
    let manifest_ref = store_dir(&adapter, src.path())
        .await
        .expect("store_dir after clearing the poisoned slot");
    let manifest_bytes = adapter.fetch(&manifest_ref).await.expect("manifest fetch");
    let manifest: DirManifest = postcard::from_bytes(&manifest_bytes).expect("manifest decode");
    let file_count = manifest
        .entries
        .iter()
        .filter(|e| matches!(e.kind, EntryKind::File { .. }))
        .count();
    assert_eq!(file_count, 11, "all files present after recovery");
}

/// Serving a transfer must not pin the holder node past the transfer.
///
/// `serve_chunk` used to hold its `Arc<MeshNode>` across the graceful
/// stream close, which waits (up to `TRANSFER_TIMEOUT`) for the receiver's
/// acks. When the receiver goes away right after its fetch (a fetcher that
/// shuts down, the common case), those acks never come and the drain waits
/// for the session to die instead: ~7 s, measured. The Node binding's `shutdown`
/// needs sole ownership of the node and refused with "outstanding
/// references" for that whole window (found through `@net-mesh/sdk`,
/// NODE_SDK_GAPS_PLAN.md S4). The close now holds the node weakly, so the
/// holder's strong count is back to its pre-transfer baseline promptly.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn serving_a_transfer_releases_the_holder_node_promptly() {
    let holder = build_node().await;
    let fetcher = build_node().await;
    handshake(&fetcher, &holder).await;
    let holder_id = holder.node_id();

    let adapter_h = Arc::new(MeshBlobAdapter::new("h", Arc::new(Redex::new())));
    holder.serve_blob_transfer(adapter_h.clone());
    fetcher.serve_blob_transfer(Arc::new(MeshBlobAdapter::new("f", Arc::new(Redex::new()))));

    let src = TempDir::new("release-src");
    write(
        src.path(),
        "f.bin",
        &(0..20_000u32).map(|i| i as u8).collect::<Vec<_>>(),
    );
    let manifest_ref = store_dir(&adapter_h, src.path()).await.expect("store_dir");

    // Settle, then take the baseline: the node's own long-lived holders.
    tokio::time::sleep(Duration::from_millis(200)).await;
    let baseline = Arc::strong_count(&holder);

    let dest = TempDir::new("release-dest");
    fetch_dir(&fetcher, holder_id, &manifest_ref, dest.path(), 0)
        .await
        .expect("fetch_dir");
    // The receiver leaves at once, so the holder's drain can't complete on
    // acks: this is the case that pinned the node.
    fetcher.shutdown().await.expect("fetcher shutdown");

    // Well under the ~7 s the drain used to pin the node for.
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        let now = Arc::strong_count(&holder);
        if now <= baseline {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "holder still has {now} strong refs (baseline {baseline}) 2 s after the transfer: \
             a serve task is pinning the node"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// One large file, pulled whole by `fetch_dir` — the shape of a project
/// folder with a big asset in it
/// (`docs/internal/plans/APP_INTEGRATION_BLOCKERS_PLAN.md` Phase 2,
/// FAIRSCHEDULER_TRANSPORT_PLAN Phase 4). Uses the node's DEFAULT socket
/// buffers, as the bindings do, not this file's raised test buffers.
///
/// `NET_BENCH_FILE_MB` (default 190) sets the size; `NET_BENCH_PASSES`
/// (default 1) repeats it; `NET_BENCH_INFLIGHT_MB` sets the in-flight
/// budget. Prints MiB/s; report-only.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "large-file benchmark — run with --ignored --nocapture"]
async fn bench_single_large_file() {
    let mb: usize = std::env::var("NET_BENCH_FILE_MB")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(190);
    let passes: usize = std::env::var("NET_BENCH_PASSES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(1);
    // `NET_BENCH_INFLIGHT_MB` overrides the aggregate in-flight budget
    // (0 / unset = the default).
    let inflight_mb: usize = std::env::var("NET_BENCH_INFLIGHT_MB")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    let options = FetchDirOptions {
        inflight_bytes: inflight_mb * 1024 * 1024,
        ..FetchDirOptions::default()
    };

    let default_buffers = || {
        let mut cfg = test_config();
        cfg.socket_buffers = SocketBufferConfig::default();
        cfg
    };
    let node_a = Arc::new(
        MeshNode::new(EntityKeypair::generate(), default_buffers())
            .await
            .unwrap(),
    );
    let node_b = Arc::new(
        MeshNode::new(EntityKeypair::generate(), default_buffers())
            .await
            .unwrap(),
    );
    handshake(&node_b, &node_a).await;
    let a_id = node_a.node_id();
    let adapter_a = Arc::new(MeshBlobAdapter::new("a", Arc::new(Redex::new())));
    let adapter_b = Arc::new(MeshBlobAdapter::new("b", Arc::new(Redex::new())));
    node_a.serve_blob_transfer(adapter_a.clone());
    node_b.serve_blob_transfer(adapter_b);

    // Every MiB distinct, so nothing dedupes inside the file.
    let src = TempDir::new("big-src");
    {
        use std::io::Write as _;
        let mut f = std::fs::File::create(src.path().join("big.bin")).unwrap();
        let mut block = vec![0u8; 1024 * 1024];
        for i in 0..mb {
            for (j, b) in block.iter_mut().enumerate() {
                *b = (j as u32)
                    .wrapping_mul(2_654_435_761)
                    .wrapping_add(i as u32) as u8;
            }
            block[..8].copy_from_slice(&(i as u64).to_le_bytes());
            f.write_all(&block).unwrap();
        }
    }
    let manifest_ref = store_dir(&adapter_a, src.path()).await.expect("store_dir");

    for pass in 0..passes {
        let dest = TempDir::new("big-dest");
        let start = Instant::now();
        let result = fetch_dir_with(&node_b, a_id, &manifest_ref, dest.path(), options).await;
        let elapsed = start.elapsed();
        match result {
            Ok(stats) => {
                let mib = stats.bytes as f64 / (1024.0 * 1024.0);
                println!(
                    "  pass {pass}: {mb} MiB file in {elapsed:.2?} = {:.1} MiB/s",
                    mib / elapsed.as_secs_f64()
                );
                assert_eq!(stats.bytes, (mb * 1024 * 1024) as u64);
            }
            Err(e) => println!("  pass {pass}: {mb} MiB file FAILED after {elapsed:.2?}: {e}"),
        }
    }
}

/// A file of several chunks arrives byte-for-byte through the parallel
/// chunk path (several chunks in flight, written in manifest order),
/// within the default in-flight budget. Each MiB differs, so no chunk
/// dedupes and order mistakes can't hide
/// (`docs/internal/plans/APP_INTEGRATION_BLOCKERS_PLAN.md` Phase 2).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn directory_transfer_fetches_a_large_file_s_chunks_in_parallel() {
    let node_a = build_node().await;
    let node_b = build_node().await;
    handshake(&node_b, &node_a).await;
    let a_id = node_a.node_id();
    let adapter_a = Arc::new(MeshBlobAdapter::new("a", Arc::new(Redex::new())));
    let adapter_b = Arc::new(MeshBlobAdapter::new("b", Arc::new(Redex::new())));
    node_a.serve_blob_transfer(adapter_a.clone());
    node_b.serve_blob_transfer(adapter_b);

    // 24 MiB = 6 chunks; every MiB tagged with its index.
    let mut big = vec![0u8; 24 * 1024 * 1024];
    for (mib, block) in big.chunks_mut(1024 * 1024).enumerate() {
        for (j, b) in block.iter_mut().enumerate() {
            *b = (j as u32)
                .wrapping_mul(2_654_435_761)
                .wrapping_add(mib as u32) as u8;
        }
        block[..8].copy_from_slice(&(mib as u64).to_le_bytes());
    }
    let src = TempDir::new("par-src");
    write(src.path(), "big.bin", &big);
    write(src.path(), "note.txt", b"beside the big one");

    let manifest_ref = store_dir(&adapter_a, src.path()).await.expect("store_dir");
    let dest = TempDir::new("par-dest");
    let stats = fetch_dir(&node_b, a_id, &manifest_ref, dest.path(), 0)
        .await
        .expect("fetch_dir");
    assert_eq!(stats.files, 2);
    assert_eq!(
        read_tree(dest.path()),
        read_tree(src.path()),
        "chunks fetched in parallel must be written in manifest order"
    );
}

/// A chunk fetch from a holder that never answers fails on SILENCE
/// (`TRANSFER_CHUNK_IDLE_TIMEOUT`, 15 s), not after the old fixed 30 s —
/// and a slow but moving fetch is never cut off by it (the 190 MiB
/// benchmark runs well past 15 s at the old rate and completes).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_chunk_fetch_from_a_silent_holder_fails_on_the_idle_limit() {
    use net::adapter::net::TRANSFER_CHUNK_IDLE_TIMEOUT;

    let node_a = build_node().await;
    let node_b = build_node().await;
    handshake(&node_b, &node_a).await;
    // A does not hear the request.
    node_a.block_peer(node_b.local_addr());
    let adapter_b = Arc::new(MeshBlobAdapter::new("b", Arc::new(Redex::new())));
    node_b.serve_blob_transfer(adapter_b);

    let start = Instant::now();
    let err = node_b
        .transfer_fetch_chunk(node_a.node_id(), [0x5a; 32])
        .await
        .expect_err("a silent holder must not produce bytes");
    let elapsed = start.elapsed();
    assert!(
        elapsed >= TRANSFER_CHUNK_IDLE_TIMEOUT && elapsed < Duration::from_secs(25),
        "should fail at the idle limit, took {elapsed:?}: {err}"
    );
    assert!(err.to_string().contains("no data for"), "{err}");
}

/// A holder that gives up mid-chunk tells the requester
/// (`MeshNode::abandon_stream_send` → `StreamReset`), so the pending fetch
/// fails at once — for a retry — instead of waiting out the 15 s idle
/// limit on bytes that will never come.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_holder_that_gives_up_resets_the_requester_s_fetch_at_once() {
    use net::adapter::net::{Reliability, StreamConfig, TRANSFER_CHUNK_IDLE_TIMEOUT};

    let node_a = build_node().await;
    let node_b = build_node().await;
    handshake(&node_b, &node_a).await;
    let (a_id, b_id) = (node_a.node_id(), node_b.node_id());
    // A does not hear the request, so it goes unanswered until A gives up.
    node_a.block_peer(node_b.local_addr());
    let engine_b =
        node_b.serve_blob_transfer(Arc::new(MeshBlobAdapter::new("b", Arc::new(Redex::new()))));

    let fetch = {
        let node_b = node_b.clone();
        tokio::spawn(async move {
            let start = Instant::now();
            let result = node_b.transfer_fetch_chunk(a_id, [0x6b; 32]).await;
            (result, start.elapsed())
        })
    };
    // The transfer's stream id, once B has registered it.
    let stream_id = loop {
        if let Some(status) = engine_b.list_pending().first() {
            break status.stream_id;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    };

    // Time for the request to be sent and lost: B does not repeat it.
    tokio::time::sleep(Duration::from_millis(300)).await;
    node_a.unblock_peer(&node_b.local_addr());

    // A opens its send half of that stream and gives up on it.
    node_a
        .open_stream(
            b_id,
            stream_id,
            StreamConfig::new().with_reliability(Reliability::Reliable),
        )
        .expect("open A's half of the transfer stream");
    assert!(node_a.abandon_stream_send(b_id, stream_id));

    let (result, elapsed) = fetch.await.unwrap();
    let err = result.expect_err("an abandoned transfer must not produce bytes");
    assert!(err.to_string().contains("gave up sending"), "{err}");
    assert!(
        elapsed < TRANSFER_CHUNK_IDLE_TIMEOUT / 3,
        "the reset should fail the fetch well before the idle limit, took {elapsed:?}"
    );
    assert!(!node_a.abandon_stream_send(b_id, 0xdead), "no such stream");
}
