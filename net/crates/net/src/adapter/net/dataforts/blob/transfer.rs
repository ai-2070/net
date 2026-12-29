//! Blob transfer over router streams (FairScheduler transport plan, T-1).
//!
//! On-demand cross-peer blob fetch that moves bytes over the router's
//! reliable, scheduled streams — NOT RedEX replication (a replication
//! primitive) and NOT nRPC (a request/reply primitive). See
//! `docs/internal/plans/FAIRSCHEDULER_TRANSPORT_PLAN.md`.
//!
//! T-1 (this slice): the subprotocol ID and the stream-allocation
//! convention. The control packet that initiates a transfer and the
//! bulk data both ride [`SUBPROTOCOL_BLOB_TRANSFER`]; transfer streams
//! draw their IDs from a reserved region of the shared `u64` stream-id
//! space so they never alias channel-publisher, subprotocol, or control
//! streams. (T-2 discovery→stream bridge, T-3 serving handler, T-4
//! receive reassembly land on top.)
//!
//! # Stream-id convention
//!
//! The substrate's stream-id space is shared (the session keys stream
//! state and the [`FairScheduler`](crate::adapter::net::router::FairScheduler)
//! keys queues by raw `stream_id`), with soft conventions per subsystem:
//!
//! - **Channel-publisher streams** always SET bit 48
//!   (`MeshNode::publish_stream_id` = `0x0001_0000_0000_0000 | hash`).
//! - **Subprotocol streams** use the small subprotocol-id value
//!   (`< 0x1100`).
//! - **Control stream** is `u64::MAX` (bit 48 set).
//!
//! Transfer streams therefore use **bit 61 set AND bit 48 clear**:
//! distinct from channel/control streams (which always set bit 48) and
//! from subprotocol streams (which never set bit 61). The low 48 bits
//! carry a per-transfer nonce, so bit 48 stays clear by construction.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};

use bytes::Bytes;
use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, SemaphorePermit};

use super::error::BlobError;
use super::mesh::MeshBlobAdapter;
use crate::adapter::net::{MeshNode, Reliability, Stream, StreamConfig};

/// Subprotocol ID for blob transfer. Next free family after the
/// existing `0x04xx..0x10xx` allocations (fold is `0x1000`). Both the
/// transfer control packet and its bulk data carry this ID so inbound
/// dispatch routes them to the transfer handler (T-3).
pub const SUBPROTOCOL_BLOB_TRANSFER: u16 = 0x1100;

/// Marker bit (61) on a transfer stream ID. Combined with bit 48 clear
/// (channel-publisher / control streams always set bit 48), this keeps
/// transfer stream IDs disjoint from every other subsystem's streams.
const TRANSFER_STREAM_FLAG: u64 = 1 << 61;

/// Bit 48 — the channel-publisher discriminator. Transfer stream IDs
/// keep it CLEAR (their nonce occupies only bits 0..47), which is what
/// makes them disjoint from channel/control streams.
const CHANNEL_STREAM_BIT: u64 = 1 << 48;

/// Mask for the per-transfer nonce (bits 0..47). Keeping the nonce
/// below bit 48 guarantees [`CHANNEL_STREAM_BIT`] stays clear.
const TRANSFER_NONCE_MASK: u64 = (1 << 48) - 1;

/// Construct a transfer stream ID from a per-transfer `nonce`. Only the
/// low 48 bits of `nonce` are used.
pub fn transfer_stream_id(nonce: u64) -> u64 {
    TRANSFER_STREAM_FLAG | (nonce & TRANSFER_NONCE_MASK)
}

/// True iff `stream_id` is a blob-transfer stream (bit 61 set, bit 48
/// clear). Channel/control streams (bit 48 set) and subprotocol streams
/// (bit 61 clear) both return `false`.
pub fn is_transfer_stream_id(stream_id: u64) -> bool {
    stream_id & TRANSFER_STREAM_FLAG != 0 && stream_id & CHANNEL_STREAM_BIT == 0
}

/// Process-wide nonce source for transfer streams. A monotonic counter
/// is enough: collisions only at 2^48 concurrent-lifetime transfers,
/// far beyond any real workload, and a wrapped nonce only risks
/// aliasing a *still-open* transfer stream (closed ones are cleaned up).
static TRANSFER_STREAM_NONCE: AtomicU64 = AtomicU64::new(0);

/// A per-process random start for [`TRANSFER_STREAM_NONCE`], so two
/// processes that both allocate through [`next_transfer_stream_id`] (the
/// public allocator the SDK and bindings expose) do not walk the same
/// ids (BLOB-01 review follow-up). The in-crate fetch path additionally
/// splits each peer pair's id space exactly
/// ([`transfer_stream_id_between`]).
fn transfer_nonce_base() -> u64 {
    static BASE: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
    *BASE.get_or_init(|| {
        let mut seed = [0u8; 8];
        match getrandom::fill(&mut seed) {
            Ok(()) => u64::from_le_bytes(seed),
            Err(_) => std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos() as u64)
                .unwrap_or(1),
        }
    })
}

fn next_transfer_nonce() -> u64 {
    transfer_nonce_base().wrapping_add(TRANSFER_STREAM_NONCE.fetch_add(1, Ordering::Relaxed))
}

/// Allocate a fresh transfer stream ID (unique within this process for
/// the next 2^48 allocations).
///
/// Not guaranteed unique across a peer pair. Each process starts its
/// counter at a random base, so two peers picking the same id is
/// improbable but possible, and a colliding pair of transfers stalls
/// until timeout (BLOB-01). Prefer [`next_transfer_stream_id_to`] when
/// the peer is known: it splits each pair's id space exactly, and it is
/// what this crate's own fetch path uses. This helper stays for callers
/// that allocate before they know the peer.
pub fn next_transfer_stream_id() -> u64 {
    let nonce = next_transfer_nonce();
    transfer_stream_id(nonce)
}

/// Nonce bit 47: which side of a peer pair allocated a transfer id.
const TRANSFER_INITIATOR_BIT: u64 = 1 << 47;

/// The transfer stream id `nonce` names when `local` fetches from
/// `peer`: the two nodes of a pair allocate from disjoint halves of the
/// id space, chosen by which node id is larger.
///
/// BUG_AUDIT_2026_11_14 BLOB-01. Every process's counter starts at one,
/// so two peers fetching their first chunk from each other at the same
/// moment chose the same stream id. A stream id is one bidirectional
/// conversation per peer pair: each side's request took sequence 0 of
/// its outbound half, so each side's response data started at sequence
/// 1, and each requester waited for a sequence 0 that never came until
/// it timed out, with both peers healthy.
pub fn transfer_stream_id_between(nonce: u64, local: u64, peer: u64) -> u64 {
    let side = if local > peer {
        TRANSFER_INITIATOR_BIT
    } else {
        0
    };
    transfer_stream_id((nonce & (TRANSFER_INITIATOR_BIT - 1)) | side)
}

/// Allocate a fresh transfer stream id for `local` fetching from `peer`:
/// unique in this process, and never one `peer` allocates toward
/// `local` (see [`transfer_stream_id_between`]).
pub fn next_transfer_stream_id_to(local: u64, peer: u64) -> u64 {
    transfer_stream_id_between(next_transfer_nonce(), local, peer)
}

/// Per-data-event byte cap. Kept under `MAX_PAYLOAD_SIZE` (8108) minus
/// the event-frame length prefix so each raw data event rides one
/// packet without overflowing the payload, and each `send_on_stream`
/// of a single event sends exactly one packet (no partial-batch on
/// backpressure). A peer whose datagrams are to be smaller is sent smaller
/// events; the receiver appends whatever comes. It orders them by the sequences
/// of their packets, so an event of a transfer is never cut into pieces.
const DATA_FRAME_BYTES: usize = 8000;

/// Upper bound the receiver accepts for a chunk's `total_len`, so a
/// misbehaving holder can't claim a huge length and OOM the buffer.
/// Generous above the 4 MiB single-chunk max.
pub(crate) const TRANSFER_MAX_CHUNK_BYTES: u64 = 16 * 1024 * 1024;

/// How long a requester waits for a transfer to complete before giving
/// up (and letting the caller retry another holder).
const TRANSFER_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// Retry budget for an individual stream send under backpressure.
pub(crate) const SEND_RETRIES: usize = 64;

/// Cap on how far ahead of the next-expected sequence the receiver will
/// buffer out-of-order transfer packets. The sender can't have more than
/// its window in flight, at most 1 MiB or about 850 of the smallest frames,
/// so legitimate reordering never spans more than that; 1024 leaves
/// margin while bounding the reorder buffer (a far-future seq is dropped
/// and the sender retransmits it once the gap closes). Also bounds memory
/// against a misbehaving holder spraying sparse high sequences.
const MAX_REORDER_AHEAD: u64 = 1024;

/// Chunks a node serves at once, to all peers and to one. A chunk's bytes are
/// held until they are sent, so the first bounds that memory: 2 GiB of full
/// chunks. The rest wait their turn. A directory fetch asks for fewer than
/// the second at a time.
const MAX_SERVING: usize = 512;
const MAX_SERVING_PER_PEER: usize = 128;

/// Requests of one peer that are served or waiting. Further ones are dropped:
/// a peer gives up on a silent request long before that many are through.
const MAX_REQUESTS_PER_PEER: usize = 4096;

/// Chunks read from the store at once to be served, so that serving leaves
/// most of the blocking pool to others.
const MAX_SERVING_READS: usize = 16;

// ── Wire frames ────────────────────────────────────────────────────

/// Control frame, carried on a `SUBPROTOCOL_BLOB_TRANSFER` packet with
/// the transfer stream ID. Sent requester → holder to initiate.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum TransferControl {
    /// "Send me the chunk addressed by `hash` on this stream."
    Request {
        /// 32-byte BLAKE3 content address.
        hash: [u8; 32],
    },
}

/// First data-plane event on the transfer stream, holder → requester.
/// Subsequent events on the stream are raw chunk bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum TransferHeader {
    /// The holder has the chunk; `total_len` bytes follow as raw events.
    Found {
        /// Total chunk length the following raw events sum to.
        total_len: u64,
    },
    /// The holder doesn't have the chunk; no bytes follow.
    NotFound,
}

// ── Engine ─────────────────────────────────────────────────────────

type DoneTx = tokio::sync::oneshot::Sender<Result<Bytes, BlobError>>;

/// What a pending fetch fails with when the holder gave up sending
/// ([`BlobTransferEngine::on_reset`]). Matched by [`is_holder_gave_up`]
/// only; keep the two together.
const HOLDER_GAVE_UP: &str = "transfer: holder reset the stream (it gave up sending)";

/// Whether a fetch failed because the holder gave up mid-chunk (its
/// reliable layer exhausted retransmits, or it abandoned the stream under
/// backpressure). That is the one transient fetch failure: the holder has
/// the chunk and was sending it, so asking again can succeed. A
/// `NotFound`, an idle timeout or a hash mismatch will not change on a
/// retry.
pub(crate) fn is_holder_gave_up(e: &BlobError) -> bool {
    matches!(e, BlobError::Backend(msg) if msg == HOLDER_GAVE_UP)
}

/// The start of a [`length_mismatch`] message. Matched by
/// [`is_length_mismatch`] only; keep the two together.
const LENGTH_MISMATCH: &str = "transfer: wrong length: ";

/// The holder's chunk is not as long as the reference to it says.
fn length_mismatch(hash: &[u8; 32], actual: u64, declared: u64) -> BlobError {
    BlobError::Backend(format!(
        "{LENGTH_MISMATCH}chunk {} fetched size {actual} != declared {declared}",
        super::hex32(hash)
    ))
}

/// Whether a fetch failed because of [`length_mismatch`].
pub(crate) fn is_length_mismatch(e: &BlobError) -> bool {
    matches!(e, BlobError::Backend(msg) if msg.starts_with(LENGTH_MISMATCH))
}

/// Outcome of folding one reassembly event. Hoisted to module scope so
/// both `on_data` (drives the loop) and `process_event` (folds one
/// event) share it without re-acquiring the DashMap guard across a
/// `finish` (which removes the entry).
enum ReassembleStep {
    /// More events expected.
    Continue,
    /// Terminal failure (NotFound, over-length, bad header, cap).
    Fail(BlobError),
    /// All declared bytes received — verify + deliver.
    Complete,
}

/// Requester-side in-flight transfer state, keyed by transfer stream id.
struct PendingInbound {
    /// The peer we're fetching from — needed to close the receive-side
    /// stream once the transfer settles (otherwise streams leak: one
    /// per fetched chunk, reclaimed only at the 300 s idle timeout,
    /// which exhausts memory at directory scale).
    holder: u64,
    expected_hash: [u8; 32],
    /// The length the reference to this chunk declares, if it declares one.
    /// A holder with another length is refused before it sends the bytes.
    declared_len: Option<u64>,
    /// `None` until the `TransferHeader` lands; then the declared length.
    total_len: Option<u64>,
    buf: Vec<u8>,
    /// Next reliable sequence to process. The divert delivers packets in
    /// ARRIVAL order (the substrate's `on_receive` accepts out-of-order
    /// sequences for SACK), so the engine reorders by sequence: header is
    /// seq 0, data frames are seq 1..N in send order.
    next_seq: u64,
    /// Out-of-order packets buffered until their sequence becomes
    /// contiguous, keyed by sequence. Bounded by [`MAX_REORDER_AHEAD`].
    reorder: BTreeMap<u64, Vec<Bytes>>,
    /// Taken and fired once on completion (success / NotFound / error).
    done: Option<DoneTx>,
    /// When this transfer last made progress: registration, then every
    /// packet that arrives for it. The requester times a fetch out on
    /// silence (`idle_for`), not on total duration, so a slow but moving
    /// chunk is never cut off and a dead one fails promptly.
    last_progress: std::time::Instant,
}

impl PendingInbound {
    /// Point-in-time snapshot of this transfer for operator introspection.
    fn status(&self, stream_id: u64) -> TransferStatus {
        TransferStatus {
            stream_id,
            holder: self.holder,
            expected_hash: self.expected_hash,
            bytes_received: self.buf.len() as u64,
            total_bytes: self.total_len,
        }
    }
}

/// A point-in-time snapshot of one **requester-side** in-flight transfer,
/// for operator introspection (the `blob.transfers` RPC behind
/// `net transfer ls` / `status`). Serving-side tasks are not tracked, so
/// this reflects what the node is currently *fetching*, not what it serves.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct TransferStatus {
    /// Transfer stream id — the transfer's identity / cancel handle.
    pub stream_id: u64,
    /// Peer node id the bytes are being fetched from.
    pub holder: u64,
    /// BLAKE3 content address being fetched.
    pub expected_hash: [u8; 32],
    /// Bytes reassembled so far.
    pub bytes_received: u64,
    /// Declared total once the transfer header arrived; `None` before then.
    pub total_bytes: Option<u64>,
}

/// Drives blob transfer over router streams (FairScheduler transport).
/// Installed on a node via
/// [`crate::adapter::net::MeshNode::serve_blob_transfer`]. Holds a
/// `Weak<MeshNode>` (to open reply streams without an adapter↔mesh
/// cycle) and the local [`MeshBlobAdapter`] (for content lookup), plus
/// the requester-side pending map.
pub struct BlobTransferEngine {
    mesh: Weak<MeshNode>,
    /// `None` on a node that only serves the chunks of daemons that move.
    adapter: Option<Arc<MeshBlobAdapter>>,
    /// Shared with the engine this one replaced, if any (see
    /// [`Self::replacing`]).
    pending: Arc<DashMap<u64, PendingInbound>>,
    /// Shared likewise.
    serving: Arc<Serving>,
}

/// Admission to serving chunks: how many at once, by node and by peer.
struct Serving {
    slots: Semaphore,
    reads: Semaphore,
    peers: parking_lot::Mutex<HashMap<u64, PeerRequests>>,
}

struct PeerRequests {
    slots: Arc<Semaphore>,
    /// Requests served or waiting.
    count: usize,
}

impl Serving {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            slots: Semaphore::new(MAX_SERVING),
            reads: Semaphore::new(MAX_SERVING_READS),
            peers: parking_lot::Mutex::new(HashMap::new()),
        })
    }

    /// Count a request of `peer`, or `None` if it has too many already.
    fn request(self: &Arc<Self>, peer: u64) -> Option<ServeRequest> {
        let mut peers = self.peers.lock();
        let requests = peers.entry(peer).or_insert_with(|| PeerRequests {
            slots: Arc::new(Semaphore::new(MAX_SERVING_PER_PEER)),
            count: 0,
        });
        if requests.count >= MAX_REQUESTS_PER_PEER {
            return None;
        }
        requests.count += 1;
        Some(ServeRequest {
            peer_slots: Arc::clone(&requests.slots),
            serving: Arc::clone(self),
            peer,
        })
    }
}

/// One counted request, until it is dropped.
struct ServeRequest {
    serving: Arc<Serving>,
    peer_slots: Arc<Semaphore>,
    peer: u64,
}

impl ServeRequest {
    /// Wait for this request's turn. The peer's own limit comes first, so a
    /// request waiting on it holds nothing other peers need. `None` only if
    /// a semaphore were closed, which none is.
    async fn turn(&self) -> Option<(OwnedSemaphorePermit, SemaphorePermit<'_>)> {
        let peer = Arc::clone(&self.peer_slots).acquire_owned().await.ok()?;
        let node = self.serving.slots.acquire().await.ok()?;
        Some((peer, node))
    }
}

impl Drop for ServeRequest {
    fn drop(&mut self) {
        let mut peers = self.serving.peers.lock();
        if let Some(requests) = peers.get_mut(&self.peer) {
            requests.count -= 1;
            if requests.count == 0 {
                peers.remove(&self.peer);
            }
        }
    }
}

impl BlobTransferEngine {
    /// Construct an engine over the local node + adapter.
    pub fn new(mesh: &Arc<MeshNode>, adapter: Arc<MeshBlobAdapter>) -> Self {
        Self {
            mesh: Arc::downgrade(mesh),
            adapter: Some(adapter),
            pending: Arc::new(DashMap::new()),
            serving: Serving::new(),
        }
    }

    /// An engine for a node that has no blobs. It can fetch, and serves the
    /// chunks of daemons that move ([`MeshNode::moving_chunk`]).
    pub(crate) fn without_blobs(mesh: Weak<MeshNode>) -> Self {
        Self {
            mesh,
            adapter: None,
            pending: Arc::new(DashMap::new()),
            serving: Serving::new(),
        }
    }

    /// An engine that replaces `previous` on the node and takes over its
    /// requester-side pending transfers.
    ///
    /// Reinstalling the engine (which the C header allows) used to start an
    /// empty pending map. A fetch in flight still waited on the OLD engine,
    /// while its reply was routed to the new one, which ignored the stream
    /// it did not know: a healthy response never settled the fetch, which
    /// timed out (bug audit 2026-11-14 FABI-01). Sharing the map keeps every
    /// outstanding fetch answerable, and keeps an introspection RPC built
    /// over the old engine (list / status / cancel) looking at live state.
    pub fn replacing(
        mesh: &Arc<MeshNode>,
        adapter: Arc<MeshBlobAdapter>,
        previous: &BlobTransferEngine,
    ) -> Self {
        Self {
            mesh: Arc::downgrade(mesh),
            adapter: Some(adapter),
            pending: Arc::clone(&previous.pending),
            serving: Arc::clone(&previous.serving),
        }
    }

    /// Register a requester-side pending transfer before the Request is
    /// sent, so the reply (header/data on `stream_id`) can be matched.
    /// `holder` is the serving peer, recorded so the receive-side stream
    /// can be closed when the transfer settles.
    pub fn register_pending(
        &self,
        stream_id: u64,
        holder: u64,
        expected_hash: [u8; 32],
        done: DoneTx,
    ) {
        self.pending.insert(
            stream_id,
            PendingInbound {
                holder,
                expected_hash,
                declared_len: None,
                total_len: None,
                buf: Vec::new(),
                next_seq: 0,
                reorder: BTreeMap::new(),
                done: Some(done),
                last_progress: std::time::Instant::now(),
            },
        );
    }

    /// Refuse the pending transfer on `stream_id` if the chunk is not `len`
    /// bytes long.
    pub(crate) fn expect_len(&self, stream_id: u64, len: u64) {
        if let Some(mut pending) = self.pending.get_mut(&stream_id) {
            pending.declared_len = Some(len);
        }
    }

    /// How long the pending transfer on `stream_id` has gone without a
    /// packet. `None` once it has settled (or was never registered).
    pub fn idle_for(&self, stream_id: u64) -> Option<std::time::Duration> {
        self.pending
            .get(&stream_id)
            .map(|p| p.last_progress.elapsed())
    }

    /// Drop a pending transfer (timeout / give-up). Idempotent. Closes the
    /// receive-side stream too (mirroring the settle path) so a cancelled
    /// transfer doesn't linger as a live stream until the 300 s idle
    /// timeout — the same leak the completion path avoids.
    pub fn cancel_pending(&self, stream_id: u64) {
        self.remove_and_close(stream_id);
    }

    /// Remove a pending transfer and tear down its receive-side stream,
    /// reporting whether one was present. Shared by [`Self::cancel_pending`]
    /// and [`Self::cancel_pending_reporting`]; the held `holder` is what
    /// lets us close the stream without re-deriving the peer.
    fn remove_and_close(&self, stream_id: u64) -> bool {
        match self.pending.remove(&stream_id) {
            Some((_, pending)) => {
                self.close_receive_stream(pending.holder, stream_id);
                true
            }
            None => false,
        }
    }

    /// Snapshot every requester-side in-flight transfer (operator
    /// introspection — `net transfer ls`). Receiver-side only.
    pub fn list_pending(&self) -> Vec<TransferStatus> {
        self.pending
            .iter()
            .map(|e| e.value().status(*e.key()))
            .collect()
    }

    /// Snapshot one in-flight transfer by stream id, or `None` if it isn't
    /// pending (already settled, cancelled, or never existed).
    pub fn get_pending(&self, stream_id: u64) -> Option<TransferStatus> {
        self.pending
            .get(&stream_id)
            .map(|e| e.value().status(stream_id))
    }

    /// Like [`Self::cancel_pending`] but reports whether a transfer was
    /// actually removed — for the operator cancel surface, which
    /// distinguishes "cancelled" from "no such transfer". Closes the
    /// receive-side stream and drops the entry's `done` sender, failing the
    /// awaiting fetch.
    pub fn cancel_pending_reporting(&self, stream_id: u64) -> bool {
        self.remove_and_close(stream_id)
    }

    /// The holder gave up sending on this transfer stream — its reliable
    /// layer exhausted retransmits (STREAM_RETRANSMIT H-3), or it stopped
    /// mid-chunk on purpose (`MeshNode::abandon_stream_send`). Fail the
    /// pending read now with a distinct error so the caller can retry or
    /// fail over at once instead of waiting out the idle limit. No-op if
    /// the transfer already settled.
    ///
    /// `from` is the peer that sent the reset: only the holder the
    /// transfer was requested from can end it (BLOB-01 review follow-up),
    /// as for [`Self::on_data`].
    pub fn on_reset(&self, from: u64, stream_id: u64) {
        if self
            .pending
            .get(&stream_id)
            .is_none_or(|p| p.holder != from)
        {
            return;
        }
        self.finish(stream_id, Err(BlobError::Backend(HOLDER_GAVE_UP.into())));
    }

    /// Serving side: a `TransferControl::Request` arrived on `stream_id`
    /// from `requester`. Spawn a task that reads the chunk locally and
    /// streams it back on the same (transfer) stream.
    ///
    /// # Authorization model: possession-of-hash is the capability
    ///
    /// A transfer is **content-addressed** — the request names a 32-byte
    /// BLAKE3 hash, not a channel. A blob can belong to many channels (or
    /// none), so channel-scoped read-auth doesn't map onto a bare hash.
    /// The deliberate model (chosen over channel-auth / capability
    /// tokens) is **possession-of-hash**: a peer that presents a valid
    /// content hash may fetch the bytes that hash to it. The 256-bit
    /// BLAKE3 digest is an unguessable bearer capability — you cannot
    /// enumerate or forge it, so knowing it is itself the grant.
    ///
    /// Two substrate guarantees backstop this, both already enforced:
    /// 1. **Authenticated session.** This handler only runs for a packet
    ///    that AEAD-decrypted under an established session with a
    ///    resolved `requester` (the dispatch branch rejects `from_node
    ///    == 0`), so an unauthenticated/forged peer never reaches here.
    /// 2. **Established peer for the reply.** `serve_chunk` streams the
    ///    bytes via `MeshNode::open_stream(requester, …)`, which requires
    ///    `requester` to be a connected peer — bytes never flow to an
    ///    unknown origin.
    ///
    /// **Caveat (by design):** the hash is a *bearer* token — anyone who
    /// learns it can fetch the content from any holder. Callers that need
    /// stronger confinement must treat content hashes for sensitive blobs
    /// as secrets (don't log/publish them to parties who shouldn't read
    /// the content), or layer channel/capability auth above this transport.
    pub fn on_request(&self, requester: u64, stream_id: u64, payload: &[u8]) {
        let control = match postcard::from_bytes(payload) {
            Ok(c) => c,
            Err(e) => {
                tracing::debug!(error = %e, requester, "blob transfer: bad control frame");
                return;
            }
        };
        let TransferControl::Request { hash } = control;
        let Some(request) = self.serving.request(requester) else {
            tracing::debug!(requester, "blob transfer: too many requests from one peer");
            return;
        };
        let mesh = self.mesh.clone();
        let adapter = self.adapter.clone();
        tokio::spawn(async move {
            serve_chunk(mesh, adapter, request, stream_id, hash).await;
        });
    }

    /// Requester side: a transfer packet at reliable sequence `seq` was
    /// diverted here. **Events arrive in transmission order only when the
    /// wire didn't reorder** — the substrate's `on_receive` accepts
    /// out-of-order sequences (for SACK), and the divert hands them over
    /// in arrival order, so this method reorders by `seq` itself: it
    /// buffers out-of-order packets and processes events strictly in
    /// sequence (header = seq 0, data = seq 1..N). Duplicates (seq already
    /// processed or buffered) and far-future seqs are dropped; the sender
    /// retransmits a dropped far-future packet once the gap closes.
    ///
    /// `from` is the authenticated peer the packet came from. Only the
    /// holder the transfer was requested from feeds it (BLOB-01): a
    /// stream id names a conversation within one peer pair, so data on
    /// the same id from any other peer is not this transfer's.
    pub fn on_data(&self, from: u64, stream_id: u64, seq: u64, events: Vec<Bytes>) {
        let outcome = {
            let mut entry = match self.pending.get_mut(&stream_id) {
                Some(e) => e,
                None => return, // already completed / cancelled
            };
            if entry.holder != from {
                return;
            }
            // Any packet for a live transfer is progress — duplicates and
            // out-of-order ones included: the holder is still sending.
            entry.last_progress = std::time::Instant::now();
            // Dedup + bound: ignore already-consumed sequences, duplicate
            // buffered ones, and anything beyond the reorder horizon.
            if seq < entry.next_seq
                || entry.reorder.contains_key(&seq)
                || seq >= entry.next_seq.saturating_add(MAX_REORDER_AHEAD)
            {
                return;
            }
            entry.reorder.insert(seq, events);

            // Release every now-contiguous packet in sequence order,
            // processing its events until one is terminal.
            let mut outcome = ReassembleStep::Continue;
            loop {
                let ns = entry.next_seq;
                let Some(ready) = entry.reorder.remove(&ns) else {
                    break;
                };
                entry.next_seq += 1;
                for event in &ready {
                    outcome = Self::process_event(&mut entry, event);
                    if !matches!(outcome, ReassembleStep::Continue) {
                        break;
                    }
                }
                if !matches!(outcome, ReassembleStep::Continue) {
                    break;
                }
            }
            outcome
        };
        match outcome {
            ReassembleStep::Continue => {}
            ReassembleStep::Fail(err) => self.finish(stream_id, Err(err)),
            ReassembleStep::Complete => self.finish_verified(stream_id),
        }
    }

    /// Fold one in-sequence event into the pending reassembly: the first
    /// event (seq 0) is the [`TransferHeader`]; the rest are raw chunk
    /// bytes appended in order.
    fn process_event(entry: &mut PendingInbound, event: &Bytes) -> ReassembleStep {
        if entry.total_len.is_none() {
            match postcard::from_bytes::<TransferHeader>(event) {
                Ok(TransferHeader::NotFound) => {
                    ReassembleStep::Fail(BlobError::NotFound("transfer: holder NotFound".into()))
                }
                Ok(TransferHeader::Found { total_len }) if total_len > TRANSFER_MAX_CHUNK_BYTES => {
                    ReassembleStep::Fail(BlobError::Backend(format!(
                        "transfer: total_len {total_len} exceeds cap"
                    )))
                }
                Ok(TransferHeader::Found { total_len })
                    if entry.declared_len.is_some_and(|len| len != total_len) =>
                {
                    ReassembleStep::Fail(length_mismatch(
                        &entry.expected_hash,
                        total_len,
                        entry.declared_len.unwrap_or(0),
                    ))
                }
                Ok(TransferHeader::Found { total_len }) => {
                    entry.total_len = Some(total_len);
                    entry
                        .buf
                        .reserve(total_len.min(TRANSFER_MAX_CHUNK_BYTES) as usize);
                    if total_len == 0 {
                        ReassembleStep::Complete
                    } else {
                        ReassembleStep::Continue
                    }
                }
                Err(e) => {
                    ReassembleStep::Fail(BlobError::Backend(format!("transfer: bad header: {e}")))
                }
            }
        } else {
            let total = entry.total_len.unwrap_or(0);
            if (entry.buf.len() as u64).saturating_add(event.len() as u64) > total {
                ReassembleStep::Fail(BlobError::Backend(
                    "transfer: holder sent more than total_len".into(),
                ))
            } else {
                entry.buf.extend_from_slice(event);
                if entry.buf.len() as u64 >= total {
                    ReassembleStep::Complete
                } else {
                    ReassembleStep::Continue
                }
            }
        }
    }

    /// Remove the pending entry and fire its oneshot with `result`.
    fn finish(&self, stream_id: u64, result: Result<Bytes, BlobError>) {
        if let Some((_, mut pending)) = self.pending.remove(&stream_id) {
            if let Some(tx) = pending.done.take() {
                let _ = tx.send(result);
            }
            self.close_receive_stream(pending.holder, stream_id);
        }
    }

    /// Remove the pending entry, verify the assembled bytes against the
    /// expected hash, and fire its oneshot.
    ///
    /// This is called on the node's one ingress task, where hashing a 16 MiB
    /// chunk held up every peer's packets for about 3 ms. A chunk over the
    /// offload threshold is hashed on the blocking pool; the requester waits on the oneshot
    /// either way, and reads a settled transfer as "reply on its way".
    fn finish_verified(&self, stream_id: u64) {
        let Some((_, mut pending)) = self.pending.remove(&stream_id) else {
            return;
        };
        let bytes = std::mem::take(&mut pending.buf);
        let expected = pending.expected_hash;
        let done = pending.done.take();
        self.close_receive_stream(pending.holder, stream_id);
        let large = bytes.len() >= super::mesh::BLAKE3_OFFLOAD_THRESHOLD_BYTES;
        let verify = move || {
            let actual: [u8; 32] = blake3::hash(&bytes).into();
            let result = if actual == expected {
                Ok(Bytes::from(bytes))
            } else {
                Err(BlobError::HashMismatch { expected, actual })
            };
            if let Some(tx) = done {
                let _ = tx.send(result);
            }
        };
        match tokio::runtime::Handle::try_current() {
            Ok(runtime) if large => {
                runtime.spawn_blocking(verify);
            }
            _ => verify(),
        }
    }

    /// Tear down the receive-side stream once a transfer settles. The
    /// data is fully received (or the transfer failed), so no more
    /// packets are expected; reclaiming the stream keeps a high-file-
    /// count directory pull from accumulating one live stream per chunk
    /// until the 300 s idle timeout (which exhausts memory at scale). A
    /// late retransmit after close is harmless — it re-creates an empty
    /// stream that finds no pending entry and idles out.
    fn close_receive_stream(&self, holder: u64, stream_id: u64) {
        if let Some(mesh) = self.mesh.upgrade() {
            // Receive side: this engine never opened the stream, so it
            // holds no handle and closes by id (R12).
            mesh.close_stream(holder, stream_id);
        }
    }
}

/// Answer a request on a node that serves no blobs. Dropped, it cost the
/// requester its whole wait: discovery asks each connected peer in turn and
/// goes on at once only when told `NotFound`.
pub(crate) fn refuse_request(mesh: Arc<MeshNode>, requester: u64, stream_id: u64, payload: &[u8]) {
    if postcard::from_bytes::<TransferControl>(payload).is_err() {
        return;
    }
    tokio::spawn(async move {
        let cfg = StreamConfig::new()
            .with_reliability(Reliability::Reliable)
            .with_scheduled(true)
            .with_fairness_weight(1);
        let Ok(stream) = mesh.open_stream(requester, stream_id, cfg) else {
            return;
        };
        let _ = send_one(&mesh, &stream, postcard_event(&TransferHeader::NotFound)).await;
        let node = Arc::downgrade(&mesh);
        drop(mesh);
        let _ = MeshNode::close_stream_graceful_handle_weak(&node, &stream, TRANSFER_TIMEOUT).await;
    });
}

/// Serving-side: read `hash` locally and stream it to `requester` on
/// `stream_id` over a reliable, scheduled stream (FairScheduler).
///
/// The node is held weakly while the request waits, as it is while the
/// stream drains (below).
async fn serve_chunk(
    mesh: Weak<MeshNode>,
    adapter: Option<Arc<MeshBlobAdapter>>,
    request: ServeRequest,
    stream_id: u64,
    hash: [u8; 32],
) {
    let requester = request.peer;
    let Some(turn) = request.turn().await else {
        return;
    };
    let Some(mesh) = mesh.upgrade() else {
        return;
    };
    let cfg = StreamConfig::new()
        .with_reliability(Reliability::Reliable)
        .with_scheduled(true)
        .with_fairness_weight(1);
    // `open_stream` requires `requester` to be a connected peer (an
    // established, authenticated session), so this is also the
    // authorization gate for the possession-of-hash model (see
    // `BlobTransferEngine::on_request`): bytes only ever flow to a peer
    // we have a live session with, and only for the exact hash it asked.
    let stream = match mesh.open_stream(requester, stream_id, cfg) {
        Ok(s) => s,
        Err(e) => {
            tracing::debug!(error = %e, requester, "blob transfer: open reply stream failed");
            return;
        }
    };

    // `fetch_chunk` here is the local content-addressed read (this
    // branch has no peer-fetch fallback on the adapter), so a serving
    // node always answers from its own store — no recursion risk.
    let local = {
        let _read = request.serving.reads.acquire().await;
        match (mesh.moving_chunk(&hash), adapter) {
            // Encrypted for the node that it moves to.
            (Some(path), _) => {
                let read = tokio::task::spawn_blocking(move || std::fs::read(path)).await;
                match read {
                    Ok(Ok(bytes)) => Ok(Bytes::from(bytes)),
                    Ok(Err(e)) => Err(BlobError::Backend(e.to_string())),
                    Err(e) => Err(BlobError::Backend(e.to_string())),
                }
            }
            (None, Some(adapter)) => adapter.fetch_chunk(&hash).await,
            (None, None) => Err(BlobError::NotFound("transfer: no blobs here".into())),
        }
    };
    match local {
        Ok(bytes) => {
            let header = TransferHeader::Found {
                total_len: bytes.len() as u64,
            };
            if send_one(&mesh, &stream, postcard_event(&header))
                .await
                .is_ok()
            {
                // One reliable event per ~8 KiB frame.
                // The window starts far below a 4 MiB chunk, so the
                // per-event credit does run dry and a send waits in
                // `send_with_retry` until the receiver's grant lands.
                // The window doubles then, up to 1 MiB.
                // Per-event (not batched) keeps each `send_with_retry`
                // independently safe: a one-packet call can't partially
                // commit and then resend a duplicate under a fresh
                // sequence on retry.
                // PERF_AUDIT §6.6 — `bytes` is already a refcounted
                // `Bytes`; slice into it instead of copying each
                // 8 KiB frame. A 16 MiB chunk served to a peer
                // previously paid ~2048 allocations + a full 16 MiB
                // memcpy here; with slicing it pays N refcount
                // bumps and zero memcpy. `Bytes::slice` returns a
                // sub-view that keeps the original buffer alive,
                // which is exactly what we want — the source
                // `bytes` stays in scope for the whole loop.
                let total = bytes.len();
                let mut offset = 0;
                while offset < total {
                    // The path can change while the chunk is on its way.
                    let frame = DATA_FRAME_BYTES.min(mesh.event_that_fits(requester));
                    let end = (offset + frame).min(total);
                    if send_one(&mesh, &stream, bytes.slice(offset..end))
                        .await
                        .is_err()
                    {
                        // Giving up mid-chunk: tell the requester, so it
                        // retries now instead of waiting out its idle
                        // limit on bytes that will never come.
                        mesh.abandon_stream_send(requester, stream_id);
                        break;
                    }
                    offset = end;
                }
            } else {
                mesh.abandon_stream_send(requester, stream_id);
            }
        }
        Err(_) => {
            // Absent locally or local read error → NotFound (never serve
            // suspect bytes). The requester fails over to another holder.
            let _ = send_one(&mesh, &stream, postcard_event(&TransferHeader::NotFound)).await;
        }
    }

    // The chunk is sent and its bytes let go of: the next one's turn.
    drop(turn);
    drop(request);

    // Close gracefully (H-7): wait until the receiver has acked every
    // sent byte (so NACK-driven resends can still fill gaps) before
    // tearing down the retransmit window — closing eagerly strands a lost
    // tail packet on a lossy link. Bounded by `TRANSFER_TIMEOUT` so a
    // vanished receiver can't pin the stream; reclaiming it also stops
    // directory-scale fan-out from leaking one live stream per chunk.
    // A `SessionSuperseded` refusal here needs no handling: the
    // session that owned this stream is gone, which reclaimed the
    // stream with it, and the successor's streams are not ours to
    // close.
    //
    // Hold the node only WEAKLY across that wait. The drain can take up to
    // `TRANSFER_TIMEOUT`; holding the `Arc` pinned the serving node for the
    // whole of it (~7 s after a typical transfer), and the Node binding's
    // `shutdown`, which needs sole ownership, refused with "outstanding
    // references" until it ended.
    let node = Arc::downgrade(&mesh);
    drop(mesh);
    let _ = MeshNode::close_stream_graceful_handle_weak(&node, &stream, TRANSFER_TIMEOUT).await;
}

fn postcard_event<T: Serialize>(value: &T) -> Bytes {
    Bytes::from(postcard::to_allocvec(value).unwrap_or_default())
}

async fn send_one(mesh: &Arc<MeshNode>, stream: &Stream, event: Bytes) -> Result<(), ()> {
    mesh.send_with_retry(stream, std::slice::from_ref(&event), SEND_RETRIES)
        .await
        .map_err(|e| {
            tracing::debug!(error = %e, "blob transfer: stream send failed");
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn transfer_ids_are_disjoint_from_channel_and_control_streams() {
        // Channel-publisher streams always set bit 48.
        let channel_like = CHANNEL_STREAM_BIT | 0xDEAD_BEEF_CAFE;
        assert!(!is_transfer_stream_id(channel_like));
        // Control stream is u64::MAX (bit 48 set).
        assert!(!is_transfer_stream_id(u64::MAX));
        // Subprotocol streams are small (bit 61 clear).
        assert!(!is_transfer_stream_id(SUBPROTOCOL_BLOB_TRANSFER as u64));
        assert!(!is_transfer_stream_id(0x1000));
    }

    #[test]
    fn transfer_ids_round_trip_and_self_identify() {
        for nonce in [1u64, 42, 0xFFFF, (1 << 48) - 1] {
            let id = transfer_stream_id(nonce);
            assert!(is_transfer_stream_id(id), "id {id:#x} must self-identify");
            // bit 48 clear by construction.
            assert_eq!(id & CHANNEL_STREAM_BIT, 0);
            // bit 61 set.
            assert_ne!(id & TRANSFER_STREAM_FLAG, 0);
        }
    }

    /// One peer's requests wait for each other and not for its limit's worth
    /// of anyone else's, and nothing is remembered about a peer once it has
    /// no requests.
    #[tokio::test]
    async fn serving_is_limited_per_peer() {
        use futures::FutureExt;
        let serving = Serving::new();
        let of = |peer| serving.request(peer).unwrap();
        let first: Vec<_> = (0..MAX_SERVING_PER_PEER).map(|_| of(1)).collect();
        let mut turns = Vec::new();
        for request in &first {
            turns.push(request.turn().await.unwrap());
        }
        // So many acquisitions use up the task's cooperative budget, after
        // which tokio reports even a free permit as pending.
        tokio::task::yield_now().await;
        let waiting = of(1);
        assert!(waiting.turn().now_or_never().is_none());
        let other = of(2);
        assert!(other.turn().now_or_never().is_some());
        turns.pop();
        assert!(waiting.turn().now_or_never().is_some());

        let more: Vec<_> = std::iter::from_fn(|| serving.request(1)).collect();
        assert_eq!(first.len() + 1 + more.len(), MAX_REQUESTS_PER_PEER);

        drop(turns);
        drop((first, waiting, other, more));
        assert!(serving.peers.lock().is_empty());
        assert_eq!(serving.slots.available_permits(), MAX_SERVING);
    }

    #[test]
    fn allocator_yields_distinct_transfer_ids() {
        let a = next_transfer_stream_id();
        let b = next_transfer_stream_id();
        assert_ne!(a, b);
        assert!(is_transfer_stream_id(a) && is_transfer_stream_id(b));
    }

    /// The introspection accessors behind `blob.transfers` (list / get /
    /// cancel-reporting) must reflect `register_pending` and report removal.
    #[tokio::test]
    async fn engine_accessors_report_and_cancel_pending() {
        use crate::adapter::net::identity::EntityKeypair;
        use crate::adapter::net::redex::Redex;
        use crate::adapter::net::MeshNodeConfig;

        let addr = "127.0.0.1:0".parse().expect("addr");
        let node = Arc::new(
            MeshNode::new(
                EntityKeypair::generate(),
                MeshNodeConfig::new(addr, [0x17u8; 32]),
            )
            .await
            .expect("node"),
        );
        let adapter = Arc::new(MeshBlobAdapter::new("t", Arc::new(Redex::new())));
        let engine = BlobTransferEngine::new(&node, adapter);

        assert!(engine.list_pending().is_empty());

        let sid = transfer_stream_id(99);
        let (tx, _rx) = tokio::sync::oneshot::channel();
        engine.register_pending(sid, 7, [0xABu8; 32], tx);

        let listed = engine.list_pending();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].stream_id, sid);
        assert_eq!(listed[0].holder, 7);
        assert_eq!(listed[0].expected_hash, [0xABu8; 32]);
        assert_eq!(listed[0].bytes_received, 0);
        assert_eq!(listed[0].total_bytes, None);

        let got = engine.get_pending(sid).expect("pending present");
        assert_eq!(got.holder, 7);
        assert!(engine.get_pending(transfer_stream_id(1234)).is_none());

        // Cancel reports existence once, then is idempotently false.
        assert!(engine.cancel_pending_reporting(sid));
        assert!(!engine.cancel_pending_reporting(sid));
        assert!(engine.list_pending().is_empty());
    }

    /// AIB-6 (CODE_REVIEW_2026_10_28): the directory fetch retries a
    /// chunk only when the holder gave up mid-send. The error `on_reset`
    /// fails a pending fetch with must be the one `is_holder_gave_up`
    /// recognises, and the non-transient failures must not be.
    #[tokio::test]
    async fn only_a_holder_reset_counts_as_gave_up() {
        use crate::adapter::net::identity::EntityKeypair;
        use crate::adapter::net::redex::Redex;
        use crate::adapter::net::MeshNodeConfig;

        let addr = "127.0.0.1:0".parse().expect("addr");
        let node = Arc::new(
            MeshNode::new(
                EntityKeypair::generate(),
                MeshNodeConfig::new(addr, [0x18u8; 32]),
            )
            .await
            .expect("node"),
        );
        let adapter = Arc::new(MeshBlobAdapter::new("t", Arc::new(Redex::new())));
        let engine = BlobTransferEngine::new(&node, adapter);

        let sid = transfer_stream_id(7);
        let (tx, rx) = tokio::sync::oneshot::channel();
        engine.register_pending(sid, 7, [0xCDu8; 32], tx);
        engine.on_reset(7, sid);
        let err = rx
            .await
            .expect("settled")
            .expect_err("a reset fails the fetch");
        assert!(is_holder_gave_up(&err), "reset error not recognised: {err}");

        assert!(!is_holder_gave_up(&BlobError::NotFound(
            "transfer: holder NotFound".into()
        )));
        assert!(!is_holder_gave_up(&BlobError::NotFound(
            "blob transfer: no data for 15s fetching mesh://00".into()
        )));
        assert!(!is_holder_gave_up(&BlobError::HashMismatch {
            expected: [0; 32],
            actual: [1; 32],
        }));
        assert!(!is_holder_gave_up(&BlobError::Backend(
            "blob transfer: send request failed: x".into()
        )));
    }

    // BUG_AUDIT_2026_11_14 BLOB-01: two peers fetching from each other
    // allocate from disjoint halves of the id space, whatever their
    // counters say.
    #[test]
    fn peers_fetching_from_each_other_never_share_a_stream_id() {
        let (a, b) = (0x1111u64, 0x2222u64);
        let from_a: std::collections::HashSet<u64> = (1..2048)
            .map(|n| transfer_stream_id_between(n, a, b))
            .collect();
        for n in 1..2048 {
            let id = transfer_stream_id_between(n, b, a);
            assert!(is_transfer_stream_id(id));
            assert!(
                !from_a.contains(&id),
                "{id:#x} is allocated by both sides of the pair"
            );
        }
        // Same counter value, the two directions differ.
        assert_ne!(
            transfer_stream_id_between(1, a, b),
            transfer_stream_id_between(1, b, a)
        );
    }

    /// A large chunk is verified off the caller's thread (the ingress task),
    /// and verified all the same.
    #[test]
    fn a_large_chunk_is_verified_off_the_ingress_task() {
        // One blocking thread, so that the test can hold the hash back.
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .expect("runtime");
        runtime.block_on(large_chunk_is_verified_off_the_caller());
    }

    async fn large_chunk_is_verified_off_the_caller() {
        use crate::adapter::net::identity::EntityKeypair;
        use crate::adapter::net::redex::Redex;
        use crate::adapter::net::MeshNodeConfig;

        let addr = "127.0.0.1:0".parse().expect("addr");
        let config = MeshNodeConfig::new(addr, [0x19u8; 32]);
        let node = MeshNode::new(EntityKeypair::generate(), config);
        let node = Arc::new(node.await.expect("node"));
        let adapter = Arc::new(MeshBlobAdapter::new("t", Arc::new(Redex::new())));
        let engine = BlobTransferEngine::new(&node, adapter);

        let chunk = vec![7u8; 8 << 20];
        let hash: [u8; 32] = blake3::hash(&chunk).into();
        let header = postcard::to_allocvec(&TransferHeader::Found {
            total_len: chunk.len() as u64,
        })
        .expect("header");
        for (n, expected) in [(1, hash), (2, [0u8; 32])] {
            let sid = transfer_stream_id(n);
            let (tx, mut rx) = tokio::sync::oneshot::channel();
            // Keeps the blocking thread busy until dropped.
            let (hold, held) = std::sync::mpsc::channel::<()>();
            tokio::task::spawn_blocking(move || held.recv());
            engine.register_pending(sid, 7, expected, tx);
            engine.on_data(7, sid, 0, vec![Bytes::from(header.clone())]);
            engine.on_data(7, sid, 1, vec![Bytes::from(chunk.clone())]);
            assert!(
                matches!(
                    rx.try_recv(),
                    Err(tokio::sync::oneshot::error::TryRecvError::Empty)
                ),
                "the last packet must not wait for the hash"
            );
            drop(hold);
            assert!(engine.idle_for(sid).is_none(), "settled, not idle");
            match rx.await.expect("a verdict") {
                Ok(bytes) => assert_eq!((expected, bytes.len()), (hash, chunk.len())),
                Err(BlobError::HashMismatch { actual, .. }) => {
                    assert_eq!((expected, actual), ([0u8; 32], hash));
                }
                Err(e) => panic!("unexpected {e}"),
            }
        }
    }

    // BLOB-01: only the holder a transfer was requested from feeds it.
    #[tokio::test]
    async fn transfer_data_from_another_peer_is_ignored() {
        use crate::adapter::net::identity::EntityKeypair;
        use crate::adapter::net::redex::Redex;
        use crate::adapter::net::MeshNodeConfig;

        let addr = "127.0.0.1:0".parse().expect("addr");
        let node = Arc::new(
            MeshNode::new(
                EntityKeypair::generate(),
                MeshNodeConfig::new(addr, [0x19u8; 32]),
            )
            .await
            .expect("node"),
        );
        let adapter = Arc::new(MeshBlobAdapter::new("t", Arc::new(Redex::new())));
        let engine = BlobTransferEngine::new(&node, adapter);
        let sid = transfer_stream_id(77);
        let (tx, mut rx) = tokio::sync::oneshot::channel();
        engine.register_pending(sid, 7, [0xABu8; 32], tx);
        let header = postcard_event(&TransferHeader::NotFound);

        engine.on_data(8, sid, 0, vec![header.clone()]);
        assert!(
            engine.get_pending(sid).is_some() && rx.try_recv().is_err(),
            "a peer that is not the holder must not settle the transfer"
        );

        // A reset from another peer does not end it either.
        engine.on_reset(8, sid);
        assert!(
            engine.get_pending(sid).is_some() && rx.try_recv().is_err(),
            "a peer that is not the holder must not reset the transfer"
        );

        engine.on_data(7, sid, 0, vec![header]);
        assert!(engine.get_pending(sid).is_none());
        assert!(matches!(rx.try_recv(), Ok(Err(BlobError::NotFound(_)))));
    }
}
