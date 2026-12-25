//! Real-wire MeshDB transport — bridges
//! [`MeshDbTransport`] into
//! the mesh's `SUBPROTOCOL_MESHDB` subprotocol dispatch.
//!
//! # Surface
//!
//! - [`MeshDbInboundRouter`] — sync, non-blocking trait the
//!   mesh dispatch loop calls when a `SUBPROTOCOL_MESHDB` frame
//!   arrives. One concrete implementation
//!   ([`MeshDbWireDispatcher`]) handles both ends of the
//!   bidirectional protocol: inbound requests get routed to a
//!   local server, inbound responses get routed to the matching
//!   in-flight caller.
//! - [`MeshDbServer`] — owns a local [`MeshQueryExecutor`] and
//!   produces a stream of responses for every inbound request.
//!   Plug into [`MeshDbWireDispatcher::set_server`] to handle
//!   server-side traffic; omit it for caller-only nodes.
//! - [`MeshDbWireTransport`] — the
//!   [`MeshDbTransport`]
//!   implementation that the
//!   [`FederatedMeshQueryExecutor`](super::federated::FederatedMeshQueryExecutor)
//!   speaks. Encodes outbound `MeshDbRequest`s as
//!   `MeshDbFrame::Request`, ships via `MeshNode::send_subprotocol`,
//!   and returns a `ResponseStream` fed by the dispatcher when
//!   matching `MeshDbFrame::Response`s arrive.
//!
//! # Wire model
//!
//! Both directions ride the same `SUBPROTOCOL_MESHDB` slot. Every
//! frame is a postcard-encoded [`MeshDbFrame`] tagging request vs
//! response. The dispatcher's `try_route(from_node, bytes)` is the
//! single hot-path entry; it decodes once and forks:
//!
//! - [`MeshDbFrame::Request`] → forward to the local
//!   [`MeshDbServer`] (if installed). The server spawns a tokio
//!   task per call that drives the executor and sends a stream of
//!   `MeshDbFrame::Response`s back to `from_node` via
//!   [`MeshDbWireSender`].
//! - [`MeshDbFrame::Response`] → look up the matching in-flight
//!   call by `call_id` in the caller-side table and push the
//!   response on its mpsc; the [`ResponseStream`] returned to the
//!   federated executor drains that mpsc.
//!
//! The dispatcher has no view of the underlying mesh adapter — it
//! takes a [`MeshDbWireSender`] trait object for the outbound
//! send. Production: `&MeshNode`; tests: an in-memory sender that
//! short-circuits to another dispatcher.
//!
//! # Lifecycle
//!
//! The MeshDB-wire dispatcher's `try_route` is sync + non-blocking
//! by the same rule as the replication-inbound router: it runs
//! under the mesh dispatch loop's synchronous critical section,
//! so the actual heavy lifting (executor drive, response stream
//! pump) happens in spawned tokio tasks the dispatcher schedules.
//! Cancellation flows in three layers: (1) caller-side ctx /
//! handle cancel flips the federated executor's per-call handle;
//! (2) the wire emits `MeshDbRequest::Cancel { call_id }` to the
//! server; (3) the server's per-call task notices the cancel and
//! short-circuits its row stream.

use std::collections::{HashMap, HashSet};
use std::pin::Pin;
use std::sync::{Arc, Weak};

use async_trait::async_trait;
use dashmap::DashMap;
use futures::stream::Stream;
use futures::StreamExt;
use parking_lot::RwLock;
use tokio::sync::mpsc;
use tokio::sync::Notify;
use tokio_stream::wrappers::ReceiverStream;

use super::error::MeshError;
use super::executor::MeshQueryExecutor;
use super::federated::{MeshDbTransport, ResponseStream, TransportError};
use super::protocol::{MeshDbFrame, MeshDbFrameError, MeshDbRequest, MeshDbResponse, ResultBatch};

/// Maximum number of `MeshDbResponse`s buffered per in-flight
/// caller before the dispatcher's `try_route` reports the inbox
/// full and the response is dropped. Mirrors the
/// `ReplicationInboundRouter` philosophy: bounded backpressure,
/// drop + log under saturation rather than block the dispatch
/// loop.
pub const MESHDB_RESPONSE_INBOX_CAPACITY: usize = 64;

/// Announced by a node that takes MeshDB frames on a reliable stream and
/// paces results by [`MeshDbRequest::Grant`]. Towards a peer without it,
/// frames go as datagrams, as before: a lost one ends the call, and a
/// caller that reads slowly can be sent more than it holds.
pub const MESHDB_STREAM_TAG: &str = "net.meshdb.stream@1";

/// How many result batches a server sends to a caller that grants
/// credit before it waits for more: what the caller's inbox holds, less
/// one for the `End` behind the final batch.
pub const MESHDB_RESULT_CREDIT: u32 = MESHDB_RESPONSE_INBOX_CAPACITY as u32 - 1;

/// How long a server waits for a caller to read a batch before it ends
/// the call.
const MESHDB_CREDIT_WAIT: std::time::Duration = std::time::Duration::from_secs(60);

/// Bound for the per-call mpsc that buffers outbound response
/// frames on the server side. Pre-encoded byte vectors;
/// over-capacity bumps a drop counter rather than blocking the
/// executor.
pub const MESHDB_SERVER_OUTBOX_CAPACITY: usize = 64;

/// How many `ResultRow`s a server batches into a single
/// [`MeshDbResponse::Batch`] before flushing. Small enough to
/// keep memory bounded on slow links; large enough to amortise
/// the per-frame postcard encode + send cost. 64 is a starting
/// guess — tunable when profiling shows it matters.
pub const MESHDB_SERVER_BATCH_ROWS: usize = 64;

/// The largest encoded MeshDB frame one subprotocol event can carry.
///
/// BUG_AUDIT_2026_11_14 MDB-02: every frame rides one unfragmented
/// packet ([`MeshNodeMeshDbSender`] → `send_subprotocol_to_node`), so a
/// batch is bounded by encoded bytes as well as by
/// [`MESHDB_SERVER_BATCH_ROWS`]. Before, 64 rows of 128-byte payloads
/// already overflowed the packet, the receive boundary refused the
/// batch, and a later small final batch could complete the query
/// "successfully" without those rows.
pub const MESHDB_MAX_FRAME_BYTES: usize = net_wire::protocol::MAX_EVENT_SIZE;

/// Upper bound on a `Response::Batch` frame's bytes outside its rows:
/// the wire-version byte, the two enum tags, the `call_id` and
/// row-count varints (at most 10 bytes each) and the `final` flag. Rows are postcard-encoded back to
/// back, so a batch's encoded size is at most this plus the sum of its
/// rows' encoded sizes.
const BATCH_FRAME_OVERHEAD: usize = 32;

/// A row's postcard-encoded size, measured without allocating.
fn encoded_row_len(row: &super::query::ResultRow) -> usize {
    // Measuring cannot fail for a type `encode` accepts; treat a
    // failure as "too large" so the row is refused, never sent.
    postcard::serialize_with_flavor(row, postcard::ser_flavors::Size::default())
        .unwrap_or(usize::MAX)
}

/// Cap on the server's `pending_cancels` set — `(peer, call_id)`
/// pairs that arrived as `Cancel` before the matching `Execute`.
/// The set exists to cover UDP-reorder windows; a single peer
/// shouldn't have hundreds of cancels outstanding, and a hostile
/// peer that floods cancels can't grow this past the cap. When
/// full the new entry is dropped (degraded: the late `Execute`
/// runs normally rather than being short-circuited).
pub const MESHDB_SERVER_PENDING_CANCELS_CAP: usize = 256;

/// Maximum size (in bytes) of an inbound `SUBPROTOCOL_MESHDB`
/// payload the dispatcher will attempt to decode. A mutually-
/// authenticated peer that crafts an oversize frame is rejected
/// at the wire boundary rather than allowed to allocate a huge
/// postcard buffer / push large `MeshDbResponse::Batch` vectors
/// onto a caller's mpsc.
///
/// 1 MiB matches the substrate's other per-frame defenses (the
/// REDEX replication inbound path uses a similar bound) and is
/// comfortably above the typical batch shape — 64 rows
/// (`MESHDB_SERVER_BATCH_ROWS`) of postcard-encoded `ResultRow`s
/// even at multi-KiB payloads each.
pub const MESHDB_MAX_INBOUND_FRAME_BYTES: usize = 1024 * 1024;

/// Sync, non-blocking router the mesh's inbound dispatch loop
/// calls when a `SUBPROTOCOL_MESHDB` payload arrives. Mirrors the
/// `ReplicationInboundRouter` shape — must not call into async
/// code, must not hold locks across awaits.
///
/// Returns `Err(bytes)` when the dispatcher couldn't route the
/// payload (decode error, in-flight call unknown, server inbox
/// full). The mesh dispatch loop drops + logs the err return;
/// callers' missing responses surface as a timeout (or via the
/// caller-side ctx cancellation).
pub trait MeshDbInboundRouter: Send + Sync {
    /// Decode `bytes` as a [`MeshDbFrame`] and route to either
    /// the local server or the matching in-flight caller. The
    /// caller (typically the mesh's inbound dispatch loop) drops
    /// and logs on `Err`.
    fn try_route(&self, from_node: u64, bytes: &[u8]) -> Result<(), MeshDbRouteError>;
}

/// Why `MeshDbInboundRouter::try_route` declined to handle an
/// inbound payload. The caller (mesh dispatch loop) routes all
/// variants the same way today — drop + log — but the typed
/// surface lets tests assert on the specific failure mode.
#[derive(Debug)]
pub enum MeshDbRouteError {
    /// The `from_node` sent bytes that don't decode as a
    /// `MeshDbFrame`: the peer runs another wire version
    /// ([`MeshDbFrameError::WireVersion`]), or the frame is
    /// malformed or a stray from a different subprotocol.
    Decode(MeshDbFrameError),
    /// Frame exceeded [`MESHDB_MAX_INBOUND_FRAME_BYTES`]. Rejected
    /// before any decode work. Carries the observed length so
    /// dashboards can flag misbehaving peers.
    FrameTooLarge(usize),
    /// Inbound request, but this dispatcher has no
    /// [`MeshDbServer`] installed. Caller-only nodes return
    /// this; legitimate.
    NoServer,
    /// Inbound response, but no in-flight caller has the
    /// matching `call_id` registered. Late response after the
    /// stream already terminated, or a stray frame from a
    /// peer running a stale generation.
    UnknownCallId(u64),
    /// Inbound response carrying a `call_id` that *is* in-flight,
    /// but `from_node` doesn't match the peer the call was
    /// dispatched to. A mutually-authenticated mesh member sent a
    /// response addressed at someone else's call — either a bug
    /// or a hijack attempt. Carries the in-flight call's expected
    /// peer + the actual sender for diagnostics.
    WrongPeer {
        /// The call_id the response carried.
        call_id: u64,
        /// The peer the caller dispatched the request to.
        expected: u64,
        /// The peer the response actually arrived from.
        actual: u64,
    },
    /// Inbound response, but the matching caller's inbox is
    /// full. Bounded backpressure — drop + log; the caller will
    /// either timeout or see the missing batch as a partial
    /// result.
    InboxFull(u64),
}

impl std::fmt::Display for MeshDbRouteError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Decode(e) => write!(f, "meshdb frame decode failed: {e}"),
            Self::FrameTooLarge(n) => write!(
                f,
                "meshdb inbound frame too large: {n} > {MESHDB_MAX_INBOUND_FRAME_BYTES} bytes"
            ),
            Self::NoServer => write!(f, "no MeshDbServer installed on this node"),
            Self::UnknownCallId(id) => write!(f, "no in-flight caller for call_id={id:#x}"),
            Self::WrongPeer {
                call_id,
                expected,
                actual,
            } => write!(
                f,
                "meshdb response for call_id={call_id:#x} arrived from node {actual:#x}; expected {expected:#x}"
            ),
            Self::InboxFull(id) => write!(f, "caller mpsc full for call_id={id:#x}"),
        }
    }
}

impl std::error::Error for MeshDbRouteError {}

/// Wire-side `send` abstraction the dispatcher and server use to
/// emit a single `MeshDbFrame` to a remote node. Decouples the
/// dispatcher from `MeshNode` so the tests can swap in a direct
/// in-memory short-circuit, and the production binding can
/// implement this against `MeshNode::send_subprotocol`.
#[async_trait]
pub trait MeshDbWireSender: Send + Sync {
    /// Encode `frame` and ship to `target_node` via whatever
    /// underlying transport. Errors map to `TransportError` —
    /// `NoRoute` if the target isn't a known peer, `Other` for
    /// everything else.
    async fn send_frame(&self, target_node: u64, frame: MeshDbFrame) -> Result<(), TransportError>;

    /// Ship bytes that are already an encoded frame. Used to answer a
    /// peer on another wire version in that version's encoding, which
    /// [`Self::send_frame`] cannot produce. The default refuses, so
    /// such a peer then gets no answer (and times out instead).
    async fn send_encoded(&self, target_node: u64, bytes: Vec<u8>) -> Result<(), TransportError> {
        let _ = (target_node, bytes);
        Err(TransportError::Other(
            "this sender cannot ship pre-encoded frames".to_string(),
        ))
    }

    /// Whether `peer` takes MeshDB frames on a reliable stream and grants
    /// credit for results ([`MESHDB_STREAM_TAG`]). Default: no.
    fn takes_streams(&self, _peer: u64) -> bool {
        false
    }
}

/// State kept per in-flight outbound call. The dispatcher pushes
/// inbound `MeshDbResponse`s onto `tx`; the corresponding
/// `ResponseStream` returned from
/// [`MeshDbWireTransport::send`] drains `rx` until a terminal
/// frame arrives (`End` / `Error` / `Batch { final: true }`) or
/// the caller drops it.
///
/// `target_node` is the peer the request was dispatched to.
/// Responses that arrive from any other peer are rejected with
/// `WrongPeer` rather than silently injected — `call_id`s are
/// allocated from a process-global counter and predictable, so
/// without this gate any mutually-authenticated mesh member
/// could hijack another caller's stream by guessing the id.
struct InflightCaller {
    tx: mpsc::Sender<MeshDbResponse>,
    target_node: u64,
    /// Set when a response was dropped because `tx` was full
    /// (BUG_AUDIT_2026_11_14 MDB-03). Shared with the call's
    /// `ResponseStreamGuard`, which ends the stream in an error rather
    /// than letting a later final batch complete it without the dropped
    /// rows. A flag, not a frame: the inbox that overflowed has no room
    /// for one.
    overflowed: Arc<std::sync::atomic::AtomicBool>,
}

/// Concrete [`MeshDbInboundRouter`] implementation paired with a
/// [`MeshDbWireTransport`] that produces the response streams.
/// Construct one via [`MeshDbWireDispatcher::new`] and install
/// the result on `MeshNode` via
/// `MeshNode::set_meshdb_inbound_router`. The companion
/// [`MeshDbWireDispatcher::transport`] returns a value suitable
/// for `FederatedMeshQueryExecutor::new(transport)`.
pub struct MeshDbWireDispatcher {
    sender: Arc<dyn MeshDbWireSender>,
    /// Caller-side: per-call_id mpsc senders for incoming responses.
    inflight: Arc<DashMap<u64, InflightCaller>>,
    /// Optional server side. Cleared by default — pure caller-only
    /// dispatchers don't pay for the server's allocator pool.
    server: Arc<RwLock<Option<Arc<MeshDbServer>>>>,
}

impl MeshDbWireDispatcher {
    /// Construct a caller-only dispatcher. Install a server via
    /// [`Self::set_server`] before remote callers can query this
    /// node.
    pub fn new(sender: Arc<dyn MeshDbWireSender>) -> Self {
        Self {
            sender,
            // Per meshdb perf #198 — caller-side inflight is now
            // `DashMap` so concurrent `send`s / response routes /
            // stream drops don't serialize on a single `RwLock`.
            // Different `call_id`s hit different DashMap shards.
            inflight: Arc::new(DashMap::new()),
            server: Arc::new(RwLock::new(None)),
        }
    }

    /// Install (or replace) the server-side handler. Once set,
    /// every inbound `MeshDbFrame::Request` is routed to this
    /// server's `handle_request`; outbound responses ride
    /// `sender.send_frame`.
    pub fn set_server(&self, server: Option<Arc<MeshDbServer>>) {
        *self.server.write() = server;
    }

    /// Build the [`MeshDbTransport`] that the federated executor
    /// speaks. Clones the dispatcher's outbound sender + inflight
    /// table; the transport's `send` registers a caller and the
    /// dispatcher's `try_route` resolves matching responses.
    pub fn transport(&self) -> Arc<MeshDbWireTransport> {
        Arc::new(MeshDbWireTransport {
            sender: self.sender.clone(),
            inflight: self.inflight.clone(),
        })
    }
}

impl MeshDbInboundRouter for MeshDbWireDispatcher {
    fn try_route(&self, from_node: u64, bytes: &[u8]) -> Result<(), MeshDbRouteError> {
        if bytes.len() > MESHDB_MAX_INBOUND_FRAME_BYTES {
            return Err(MeshDbRouteError::FrameTooLarge(bytes.len()));
        }
        let frame = match MeshDbFrame::decode(bytes) {
            Ok(frame) => frame,
            Err(e) => {
                // A version-1 frame (no version byte: its first byte is
                // the frame tag, 0 or 1) is answered, not only dropped,
                // so the call on the other side ends with an error
                // instead of waiting forever (MDB-09 review).
                if let MeshDbFrameError::WireVersion { got: 0 | 1, .. } = e {
                    self.answer_version_one(from_node, bytes);
                }
                return Err(MeshDbRouteError::Decode(e));
            }
        };
        match frame {
            MeshDbFrame::Request(req) => {
                let server = self.server.read().clone();
                match server {
                    Some(srv) => {
                        // Spawn the per-call task off the dispatch
                        // critical section. The server's
                        // `dispatch_request` owns the rest of the
                        // call's lifecycle (executor drive + outbound
                        // response stream + cancellation).
                        srv.dispatch_request(from_node, req, self.sender.clone());
                        Ok(())
                    }
                    None => Err(MeshDbRouteError::NoServer),
                }
            }
            MeshDbFrame::Response(resp) => {
                let call_id = response_call_id(&resp);
                // Per perf #198 — `DashMap::get` returns a shard-scoped
                // `Ref` rather than acquiring the whole-map read lock
                // the legacy `RwLock<HashMap>` did. Concurrent routes
                // for different `call_id`s hit different shards.
                let entry = self
                    .inflight
                    .get(&call_id)
                    .ok_or(MeshDbRouteError::UnknownCallId(call_id))?;
                // Gate by sender: only the peer the request was
                // dispatched to may inject responses into this
                // call's stream. Mutually-authenticated mesh
                // members are still bounded by their own node_id.
                if entry.target_node != from_node {
                    return Err(MeshDbRouteError::WrongPeer {
                        call_id,
                        expected: entry.target_node,
                        actual: from_node,
                    });
                }
                let sent = entry.tx.try_send(resp);
                if let Err(mpsc::error::TrySendError::Full(_)) = &sent {
                    // A dropped batch is a failed call, never a shorter
                    // result: latch it, and unregister the caller so no
                    // later frame (a final batch included) is admitted.
                    // Removing the entry drops `tx`, so the stream drains
                    // what is queued and then reports the overflow.
                    entry
                        .overflowed
                        .store(true, std::sync::atomic::Ordering::SeqCst);
                    drop(entry);
                    self.inflight.remove(&call_id);
                }
                sent.map_err(|e| match e {
                    mpsc::error::TrySendError::Full(_) => MeshDbRouteError::InboxFull(call_id),
                    // Closed inbox = caller stream dropped =
                    // pretend we never saw the call_id so the
                    // dispatch logs the standard "no caller"
                    // path. Functionally equivalent.
                    mpsc::error::TrySendError::Closed(_) => {
                        MeshDbRouteError::UnknownCallId(call_id)
                    }
                })?;
                Ok(())
            }
        }
    }
}

impl MeshDbWireDispatcher {
    /// End the call a version-1 frame belongs to with an error. A
    /// version-1 request gets a version-1 `Error` reply (when this
    /// node serves); a version-1 response fails the in-flight call it
    /// names, if it came from the peer that call went to.
    fn answer_version_one(&self, from_node: u64, bytes: &[u8]) {
        use super::protocol::LegacyFrame;

        match LegacyFrame::peek(bytes) {
            Some(LegacyFrame::Request { call_id }) => {
                if self.server.read().is_none() {
                    return;
                }
                let Ok(reply) = LegacyFrame::encode_error(
                    call_id,
                    // node 0: a version-1 caller also names the peer it
                    // called in place of node 0.
                    MeshError::ExecutorError {
                        node: 0,
                        detail: LegacyFrame::mismatch_detail(),
                    },
                ) else {
                    return;
                };
                let sender = self.sender.clone();
                tokio::spawn(async move {
                    let _ = sender.send_encoded(from_node, reply).await;
                });
            }
            Some(LegacyFrame::Response { call_id }) => {
                let Some(entry) = self.inflight.get(&call_id) else {
                    return;
                };
                if entry.target_node != from_node {
                    return;
                }
                let error = MeshDbResponse::Error {
                    call_id,
                    error: MeshError::ExecutorError {
                        node: from_node,
                        detail: LegacyFrame::mismatch_detail(),
                    },
                };
                if let Err(mpsc::error::TrySendError::Full(_)) = entry.tx.try_send(error) {
                    // As for any dropped frame (MDB-03): the call fails.
                    entry
                        .overflowed
                        .store(true, std::sync::atomic::Ordering::SeqCst);
                    drop(entry);
                    self.inflight.remove(&call_id);
                }
            }
            Some(LegacyFrame::Cancel) | None => {}
        }
    }
}

fn response_call_id(r: &MeshDbResponse) -> u64 {
    match r {
        MeshDbResponse::Batch { call_id, .. } => *call_id,
        MeshDbResponse::End { call_id } => *call_id,
        MeshDbResponse::Error { call_id, .. } => *call_id,
    }
}

/// The [`MeshDbTransport`] face presented to the federated
/// executor. Each `send` registers a caller in the paired
/// dispatcher, emits the request to `target_node`, and returns a
/// `ResponseStream` that drains inbound responses until a
/// terminal frame arrives.
///
/// On `Drop` of the returned stream the caller is unregistered
/// from the dispatcher's table.
pub struct MeshDbWireTransport {
    sender: Arc<dyn MeshDbWireSender>,
    inflight: Arc<DashMap<u64, InflightCaller>>,
}

#[async_trait]
impl MeshDbTransport for MeshDbWireTransport {
    async fn send(
        &self,
        node: u64,
        request: MeshDbRequest,
    ) -> Result<ResponseStream, TransportError> {
        let call_id = request_call_id(&request);
        let (tx, rx) = mpsc::channel(MESHDB_RESPONSE_INBOX_CAPACITY);
        let overflowed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        // Register BEFORE sending — otherwise a fast responder
        // could ship msg back before our caller-table entry is
        // visible and the response would be dropped as
        // UnknownCallId.
        // Per perf #198 — `DashMap` is sharded, so concurrent
        // `send`s with distinct `call_id`s no longer serialize on the
        // whole-map write lock the legacy `RwLock<HashMap>` did.
        //
        // `call_id`s come from the process-global
        // `FEDERATED_CALL_ID_COUNTER`, so a collision means either
        // (a) someone hand-rolled a request bypassing the counter,
        // or (b) the same call_id reached `send` twice (e.g. a
        // retry that recycled the id). Both are bugs in the layer
        // above us. Rather than overwrite — which silently drops the
        // prior caller's `tx`, closing its `ResponseStream` and
        // surfacing a synthetic empty/failed result with no signal —
        // refuse the duplicate. The `entry` API makes the
        // occupied-check and the insert atomic within the shard, so
        // two concurrent `send`s with the same id can't both believe
        // they won. The first caller keeps its live registration; the
        // duplicate is rejected here and never reaches the wire.
        use dashmap::mapref::entry::Entry;
        match self.inflight.entry(call_id) {
            Entry::Occupied(_) => {
                return Err(TransportError::Other(format!(
                    "duplicate inflight call_id={call_id:#x}; \
                     refusing to overwrite the prior caller's response channel",
                )));
            }
            Entry::Vacant(slot) => {
                slot.insert(InflightCaller {
                    tx,
                    target_node: node,
                    overflowed: overflowed.clone(),
                });
            }
        }
        let send_result = self
            .sender
            .send_frame(node, MeshDbFrame::Request(request))
            .await;
        if let Err(e) = send_result {
            self.inflight.remove(&call_id);
            return Err(e);
        }
        // Wrap the receiver in a stream that translates
        // `MeshDbResponse` → `Result<ResultRow, MeshError>` and
        // un-registers the caller on terminal frame or drop.
        let inflight = self.inflight.clone();
        let granter = self.sender.takes_streams(node).then(|| Granter {
            sender: self.sender.clone(),
            read: 0,
        });
        let stream = ResponseStreamGuard {
            inner: ReceiverStream::new(rx),
            call_id,
            node,
            inflight,
            overflowed,
            terminated: false,
            granter,
        };
        Ok(Box::pin(stream))
    }
}

fn request_call_id(r: &MeshDbRequest) -> u64 {
    match r {
        MeshDbRequest::Execute { call_id, .. } => *call_id,
        MeshDbRequest::Resume { call_id, .. } => *call_id,
        MeshDbRequest::Cancel { call_id } | MeshDbRequest::Grant { call_id, .. } => *call_id,
    }
}

/// Stream wrapper that yields `MeshDbResponse`s as the federated
/// executor expects them. Tracks whether a terminal frame has
/// been delivered so subsequent inbound responses are silently
/// dropped (late-arriving frames after `End` / `Error` /
/// `Batch::last`). On `Drop`, removes the in-flight entry from
/// the dispatcher's table.
struct ResponseStreamGuard {
    inner: ReceiverStream<MeshDbResponse>,
    call_id: u64,
    /// The peer the request went to, named in an overflow error.
    node: u64,
    inflight: Arc<DashMap<u64, InflightCaller>>,
    /// See `InflightCaller::overflowed`.
    overflowed: Arc<std::sync::atomic::AtomicBool>,
    terminated: bool,
    /// Grants the server credit for what was read, if it takes it.
    granter: Option<Granter>,
}

/// The batches a caller has read and not granted yet
/// ([`MeshDbRequest::Grant`]).
struct Granter {
    sender: Arc<dyn MeshDbWireSender>,
    read: u32,
}

impl Granter {
    /// One batch was read. Grants half the credit at a time, so the
    /// server has the other half to go on with meanwhile.
    fn read_one(&mut self, node: u64, call_id: u64) {
        self.read += 1;
        if self.read < MESHDB_RESULT_CREDIT / 2 {
            return;
        }
        let batches = std::mem::take(&mut self.read);
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let sender = self.sender.clone();
        runtime.spawn(async move {
            let grant = MeshDbFrame::Request(MeshDbRequest::Grant { call_id, batches });
            if let Err(e) = sender.send_frame(node, grant).await {
                tracing::debug!(error = %e, call_id, "meshdb: a grant was not sent");
            }
        });
    }
}

impl Drop for ResponseStreamGuard {
    fn drop(&mut self) {
        // Per perf #198 — DashMap::remove is sharded; per-stream
        // drop no longer takes the whole-map write lock.
        self.inflight.remove(&self.call_id);
    }
}

impl Stream for ResponseStreamGuard {
    type Item = MeshDbResponse;

    fn poll_next(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        use std::task::Poll;
        if self.terminated {
            return Poll::Ready(None);
        }
        match self.inner.poll_next_unpin(cx) {
            Poll::Ready(Some(mut resp)) => {
                // The server does not know its own node id, so its
                // executor errors name node 0; this stream knows which
                // peer it called, and names it instead.
                if let MeshDbResponse::Error {
                    error: MeshError::ExecutorError { node, .. },
                    ..
                } = &mut resp
                {
                    if *node == 0 {
                        *node = self.node;
                    }
                }
                if let MeshDbResponse::Batch { batch, .. } = &resp {
                    let (node, call_id) = (self.node, self.call_id);
                    if let (false, Some(granter)) = (batch.r#final, self.granter.as_mut()) {
                        granter.read_one(node, call_id);
                    }
                }
                if matches!(
                    &resp,
                    MeshDbResponse::End { .. }
                        | MeshDbResponse::Error { .. }
                        | MeshDbResponse::Batch {
                            batch: ResultBatch { r#final: true, .. },
                            ..
                        }
                ) {
                    self.terminated = true;
                }
                Poll::Ready(Some(resp))
            }
            Poll::Ready(None) => {
                // The router unregistered the call after dropping a
                // response (MDB-03): what was queued has been delivered,
                // and the call ends failed, not short.
                if self.overflowed.load(std::sync::atomic::Ordering::SeqCst) {
                    self.terminated = true;
                    let (call_id, node) = (self.call_id, self.node);
                    return Poll::Ready(Some(MeshDbResponse::Error {
                        call_id,
                        error: MeshError::ExecutorError {
                            node,
                            detail: format!(
                                "response inbox overflowed (capacity \
                                 {MESHDB_RESPONSE_INBOX_CAPACITY}); a batch was \
                                 dropped, so the result is incomplete"
                            ),
                        },
                    }));
                }
                Poll::Ready(None)
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

/// Decides whether an authenticated peer may read a given chain.
///
/// AUTH-02. `MESHDB_PLAN.md` specifies chain reads as gated by
/// chain-level `subscribe_caps` and an `AuthGuard` evaluated against
/// the requesting session — but the server API discarded the caller
/// before the executor ran, so no embedder could implement that even
/// if they wanted to. The authenticated peer was sitting right there
/// in `dispatch_request`, keyed into the in-flight map, and simply
/// never travelled any further.
///
/// `peer` is the AEAD-authenticated `from_node` the frame decrypted
/// under, not anything the request body claims.
///
/// That authenticates the **deliverer**, not an end-to-end origin. A
/// deployment that relays MeshDB frames through an intermediary makes
/// the relay the authenticated peer, so an authorizer keyed on it
/// grants the relay's access to everything the relay forwards. See
/// [`RpcContext::session_peer`](crate::adapter::net::cortex::RpcContext::session_peer).
pub trait ChainAuthorizer: Send + Sync {
    /// `true` if `peer` may read `chain_origin`.
    ///
    /// Called once per distinct chain in the plan, **before** the
    /// query runs or a task is allocated — a policy that ran per-row
    /// would already have spent the resources the denial is meant to
    /// withhold.
    fn may_read(&self, peer: u64, chain_origin: u64) -> bool;
}

/// Who may read which chains through a [`MeshDbServer`].
///
/// There is no `Default`. Installing a MeshDB server exposes every
/// chain its reader can resolve to every admitted mesh peer, so the
/// embedder has to say which of these they mean; a default would let
/// that decision be made by not making it.
#[derive(Clone)]
pub enum MeshDbAccessPolicy {
    /// Any authenticated peer may read any chain the reader resolves.
    ///
    /// Correct when every chain served here is public to the mesh, or
    /// when the reader itself is already scoped to public data. It is
    /// not a placeholder for "we have not decided yet".
    AllPeersMayReadEveryChain,
    /// Consult an embedder-supplied authorizer per chain.
    PerChain(Arc<dyn ChainAuthorizer>),
}

impl MeshDbAccessPolicy {
    /// Build a [`PerChain`](Self::PerChain) policy from any
    /// [`ChainAuthorizer`].
    pub fn per_chain<A: ChainAuthorizer + 'static>(authorizer: A) -> Self {
        Self::PerChain(Arc::new(authorizer))
    }

    /// Whether `peer` may read `chain_origin`.
    pub fn permits(&self, peer: u64, chain_origin: u64) -> bool {
        match self {
            Self::AllPeersMayReadEveryChain => true,
            Self::PerChain(a) => a.may_read(peer, chain_origin),
        }
    }
}

impl std::fmt::Debug for MeshDbAccessPolicy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::AllPeersMayReadEveryChain => f.write_str("AllPeersMayReadEveryChain"),
            Self::PerChain(_) => f.write_str("PerChain(<authorizer>)"),
        }
    }
}

/// Server-side handler. Owns a `MeshQueryExecutor` (typically a
/// `LocalMeshQueryExecutor` backed by RedEX) and produces a
/// stream of [`MeshDbResponse`]s for every inbound
/// [`MeshDbRequest::Execute`]. `Resume` and `Cancel` are
/// supported at the protocol level; `Resume` returns a typed
/// `MeshError::PlannerError` until a consumer drives the
/// continuation surface.
pub struct MeshDbServer {
    executor: Arc<dyn MeshQueryExecutor>,
    /// Per-chain read authority. See [`MeshDbAccessPolicy`].
    policy: MeshDbAccessPolicy,
    /// In-flight server-side calls, keyed by (peer, call_id). A
    /// `Cancel { call_id }` from a peer flips the matching
    /// handle's cancel flag.
    inflight: Arc<RwLock<HashMap<(u64, u64), ServerCallHandle>>>,
    /// `(peer, call_id)` pairs whose `Cancel` arrived before the
    /// matching `Execute` — covers the (rare) UDP-reorder window
    /// where the wire delivers a follow-up cancel ahead of the
    /// initial request. On `Execute` we check + drain the entry;
    /// if present, the call short-circuits to `QueryCancelled`
    /// without driving the executor. Capped at
    /// `MESHDB_SERVER_PENDING_CANCELS_CAP`.
    pending_cancels: Arc<RwLock<HashSet<(u64, u64)>>>,
}

struct ServerCallHandle {
    /// Notified when the peer sends a `Cancel { call_id }`. The
    /// per-call task observes this between row sends and exits
    /// early via the standard `QueryCancelled` path.
    cancel: Arc<Notify>,
    /// Batches the caller has room for, if it grants credit
    /// ([`MeshDbRequest::Grant`]).
    credit: Option<Arc<tokio::sync::Semaphore>>,
}

impl MeshDbServer {
    /// Construct a server that drives `executor` for inbound
    /// `Execute` requests, under `policy`.
    ///
    /// `policy` is a required argument. Installing this server makes
    /// every chain the executor's reader can resolve reachable by
    /// every admitted mesh peer, so the embedder states which chains
    /// that is meant to be — see [`MeshDbAccessPolicy`].
    pub fn new(executor: Arc<dyn MeshQueryExecutor>, policy: MeshDbAccessPolicy) -> Arc<Self> {
        Arc::new(Self {
            executor,
            policy,
            inflight: Arc::new(RwLock::new(HashMap::new())),
            pending_cancels: Arc::new(RwLock::new(HashSet::new())),
        })
    }

    /// Number of in-flight server-side calls. Useful for tests
    /// and operator dashboards.
    pub fn inflight_calls(&self) -> usize {
        self.inflight.read().len()
    }

    /// Number of `(peer, call_id)` cancels that arrived without a
    /// matching `Execute` and are still parked. Test surface.
    pub fn pending_cancels(&self) -> usize {
        self.pending_cancels.read().len()
    }

    /// Spawn the per-call task that drives the executor and ships
    /// responses back to `peer` via `sender`. The dispatcher
    /// calls this on every inbound `MeshDbFrame::Request`; the
    /// task owns the call's lifecycle from here.
    fn dispatch_request(
        self: &Arc<Self>,
        peer: u64,
        request: MeshDbRequest,
        sender: Arc<dyn MeshDbWireSender>,
    ) {
        match request {
            MeshDbRequest::Execute {
                call_id,
                plan,
                options,
            } => {
                // Cover the UDP-reorder window: if a `Cancel` for
                // this (peer, call_id) was parked before the
                // `Execute` landed, drain it and short-circuit
                // straight to `QueryCancelled` rather than driving
                // the executor and racing the cancel into the
                // tokio::select! arm in `run_server_call`.
                let cancelled_early = self.pending_cancels.write().remove(&(peer, call_id));
                if cancelled_early {
                    let sender_clone = sender.clone();
                    tokio::spawn(async move {
                        let _ = sender_clone
                            .send_frame(
                                peer,
                                MeshDbFrame::Response(MeshDbResponse::Error {
                                    call_id,
                                    error: MeshError::QueryCancelled,
                                }),
                            )
                            .await;
                    });
                    return;
                }
                // AUTH-02. Authorize every chain the plan reads
                // before the query runs or a task is allocated.
                //
                // `peer` is the AEAD-authenticated sender; the plan is
                // whatever the caller sent, so the chains it touches
                // have to be read off the tree rather than taken from
                // the envelope. Denying after execution would already
                // have done the read and spent the resources.
                //
                // The refusal names no chain: telling an unauthorized
                // caller *which* origin was refused turns the denial
                // into a chain-existence oracle.
                let denied = plan
                    .chain_origins()
                    .into_iter()
                    .find(|origin| !self.policy.permits(peer, *origin));
                if let Some(origin) = denied {
                    tracing::warn!(
                        peer = format!("{peer:#x}"),
                        chain = format!("{origin:#x}"),
                        "meshdb: refused a query against a chain this peer may not read",
                    );
                    let sender_clone = sender.clone();
                    tokio::spawn(async move {
                        let _ = sender_clone
                            .send_frame(
                                peer,
                                MeshDbFrame::Response(MeshDbResponse::Error {
                                    call_id,
                                    error: MeshError::Unauthorized,
                                }),
                            )
                            .await;
                    });
                    return;
                }

                // The plan came off the wire, not out of our planner:
                // refuse the shapes only the planner rules out (a
                // payload-field group_by, a zero window) before the
                // executor sees them (MDB-10 review).
                if let Err(error) = plan.check_executable() {
                    let sender_clone = sender.clone();
                    tokio::spawn(async move {
                        let _ = sender_clone
                            .send_frame(
                                peer,
                                MeshDbFrame::Response(MeshDbResponse::Error { call_id, error }),
                            )
                            .await;
                    });
                    return;
                }

                let cancel = Arc::new(Notify::new());
                let credit = sender
                    .takes_streams(peer)
                    .then(|| Arc::new(tokio::sync::Semaphore::new(MESHDB_RESULT_CREDIT as usize)));
                self.inflight.write().insert(
                    (peer, call_id),
                    ServerCallHandle {
                        cancel: cancel.clone(),
                        credit: credit.clone(),
                    },
                );
                let executor = self.executor.clone();
                let inflight = self.inflight.clone();
                let call = ServerCall {
                    peer,
                    call_id,
                    sender,
                    cancel,
                    credit,
                };
                tokio::spawn(async move {
                    run_server_call(call, plan, options, executor, inflight).await;
                });
            }
            MeshDbRequest::Cancel { call_id } => {
                // Flip the cancel flag for the matching call (if
                // any). The per-call task observes and exits at
                // the next row boundary, sending a final
                // `Error { QueryCancelled }`. If no matching call
                // is in-flight, park the cancel — Execute may
                // still be in the receive queue (UDP reorder).
                let guard = self.inflight.read();
                if let Some(handle) = guard.get(&(peer, call_id)) {
                    handle.cancel.notify_one();
                } else {
                    drop(guard);
                    let mut pending = self.pending_cancels.write();
                    if pending.len() < MESHDB_SERVER_PENDING_CANCELS_CAP {
                        pending.insert((peer, call_id));
                    }
                    // Cap reached: drop. The late `Execute` runs
                    // normally; degraded but bounded.
                }
            }
            MeshDbRequest::Grant { call_id, batches } => {
                // Never more than the inbox holds: a caller cannot buy
                // itself a larger window than its own.
                let guard = self.inflight.read();
                if let Some(credit) = guard
                    .get(&(peer, call_id))
                    .and_then(|handle| handle.credit.as_ref())
                {
                    let room = MESHDB_RESULT_CREDIT as usize - credit.available_permits();
                    credit.add_permits((batches as usize).min(room));
                }
            }
            MeshDbRequest::Resume { call_id, .. } => {
                // Continuation tokens aren't surfaced from the
                // executor today. `PlannerError` is the right
                // signal — the request was rejected at the
                // planner/dispatch boundary, not faulted mid-
                // execution; `ExecutorError{node:0}` would falsely
                // implicate node 0 on operator dashboards.
                let sender_clone = sender.clone();
                tokio::spawn(async move {
                    let _ = sender_clone
                        .send_frame(
                            peer,
                            MeshDbFrame::Response(MeshDbResponse::Error {
                                call_id,
                                error: MeshError::PlannerError {
                                    detail:
                                        "MeshDbRequest::Resume is not yet supported by the server"
                                            .to_string(),
                                },
                            }),
                        )
                        .await;
                });
            }
        }
    }
}

/// What one server-side call needs to answer its caller.
struct ServerCall {
    peer: u64,
    call_id: u64,
    sender: Arc<dyn MeshDbWireSender>,
    /// See `ServerCallHandle`.
    cancel: Arc<Notify>,
    credit: Option<Arc<tokio::sync::Semaphore>>,
}

impl ServerCall {
    async fn send(&self, response: MeshDbResponse) -> Result<(), TransportError> {
        self.sender
            .send_frame(self.peer, MeshDbFrame::Response(response))
            .await
    }

    /// End the call with `error`, best effort.
    async fn fail(&self, error: MeshError) {
        let call_id = self.call_id;
        let _ = self.send(MeshDbResponse::Error { call_id, error }).await;
    }

    /// Send one batch, once the caller has room for it. `false` when the
    /// call is over: cancelled, or the batch could not be sent, or the
    /// caller read nothing for [`MESHDB_CREDIT_WAIT`]. Every one of those
    /// has sent the caller its terminal already, if it could.
    async fn send_batch(&self, batch: ResultBatch) -> bool {
        if let Some(credit) = &self.credit {
            let waited = tokio::select! {
                biased;
                _ = self.cancel.notified() => Err(MeshError::QueryCancelled),
                permit = tokio::time::timeout(MESHDB_CREDIT_WAIT, credit.acquire()) => match permit {
                    Ok(Ok(permit)) => {
                        permit.forget();
                        Ok(())
                    }
                    _ => Err(MeshError::ExecutorError {
                        node: 0,
                        detail: format!(
                            "the caller read no result batch for {}s",
                            MESHDB_CREDIT_WAIT.as_secs()
                        ),
                    }),
                },
            };
            if let Err(error) = waited {
                self.fail(error).await;
                return false;
            }
        }
        let call_id = self.call_id;
        // MDB-02: a data frame that cannot be sent ends the call with an
        // `Error` terminal (best effort) instead of returning silently and
        // leaving the caller waiting for a terminal that never comes.
        if let Err(e) = self.send(MeshDbResponse::Batch { call_id, batch }).await {
            self.fail(MeshError::ExecutorError {
                // node 0: the caller names the responding peer.
                node: 0,
                detail: format!("result batch could not be sent: {e}"),
            })
            .await;
            return false;
        }
        true
    }
}

/// Drive one server-side query call to completion. Drains the
/// executor's row stream into `MESHDB_SERVER_BATCH_ROWS`-sized
/// batches and ships them as `MeshDbResponse::Batch` frames;
/// terminates with `End` on clean drain, `Error` on executor
/// failure or `Cancel` notification.
async fn run_server_call(
    call: ServerCall,
    plan: super::planner::ExecutionPlan,
    options: super::executor::ExecuteOptions,
    executor: Arc<dyn MeshQueryExecutor>,
    inflight: Arc<RwLock<HashMap<(u64, u64), ServerCallHandle>>>,
) {
    // Always unregister on exit — Drop guard avoids leaking the
    // entry on any panic / early return.
    struct InflightGuard {
        peer: u64,
        call_id: u64,
        inflight: Arc<RwLock<HashMap<(u64, u64), ServerCallHandle>>>,
    }
    impl Drop for InflightGuard {
        fn drop(&mut self) {
            self.inflight.write().remove(&(self.peer, self.call_id));
        }
    }
    let _guard = InflightGuard {
        peer: call.peer,
        call_id: call.call_id,
        inflight,
    };

    // The caller's options, as received: a `bypass_cache` read
    // neither hits nor fills this server's cache (MDB-09). See
    // `ExecuteOptions` for why no field needs clamping.
    let running = tokio::select! {
        biased;
        // The scan may be waiting for its turn, or take a while.
        _ = call.cancel.notified() => Err(MeshError::QueryCancelled),
        running = executor.execute_with(plan, options) => running,
    };
    let running = match running {
        Ok(r) => r,
        Err(err) => {
            call.fail(err).await;
            return;
        }
    };
    let handle = running.handle.clone();
    let mut stream = running.rows;
    let mut batch: Vec<super::query::ResultRow> = Vec::with_capacity(MESHDB_SERVER_BATCH_ROWS);
    let mut batch_bytes = BATCH_FRAME_OVERHEAD;

    // Race the cancel notify against the next row.
    loop {
        tokio::select! {
            biased;
            _ = call.cancel.notified() => {
                handle.cancel();
                call.fail(MeshError::QueryCancelled).await;
                return;
            }
            item = stream.next() => {
                match item {
                    Some(Ok(row)) => {
                        let row_bytes = encoded_row_len(&row);
                        // A row no frame can carry is refused, typed,
                        // rather than sent into a packet the receiver
                        // must drop.
                        if row_bytes > MESHDB_MAX_FRAME_BYTES - BATCH_FRAME_OVERHEAD {
                            handle.cancel();
                            call.fail(MeshError::ExecutorError {
                                node: 0,
                                detail: format!(
                                    "result row of {row_bytes} encoded bytes \
                                     exceeds the {MESHDB_MAX_FRAME_BYTES}-byte \
                                     response frame limit"
                                ),
                            })
                            .await;
                            return;
                        }
                        // Flush first if this row would push the frame
                        // past the transport's event limit.
                        if !batch.is_empty() && batch_bytes + row_bytes > MESHDB_MAX_FRAME_BYTES {
                            let chunk = std::mem::take(&mut batch);
                            batch_bytes = BATCH_FRAME_OVERHEAD;
                            if !call.send_batch(ResultBatch::chunk(chunk)).await {
                                handle.cancel();
                                return;
                            }
                        }
                        batch.push(row);
                        batch_bytes += row_bytes;
                        if batch.len() >= MESHDB_SERVER_BATCH_ROWS {
                            let chunk = std::mem::take(&mut batch);
                            batch_bytes = BATCH_FRAME_OVERHEAD;
                            if !call.send_batch(ResultBatch::chunk(chunk)).await {
                                handle.cancel();
                                return;
                            }
                        }
                    }
                    Some(Err(err)) => {
                        call.fail(err).await;
                        return;
                    }
                    None => break,
                }
            }
        }
    }

    // Emit the residual rows as the terminal `final = true` batch.
    // We send it UNCONDITIONALLY — even when `batch` is empty (the row
    // count was an exact multiple of `MESHDB_SERVER_BATCH_ROWS`, or
    // there were no rows at all) — so the terminal marker ALWAYS rides
    // a data frame. Previously an empty residual skipped this batch and
    // relied solely on the separate `End` below; if that `End` was lost
    // in transport, the receiver could not distinguish a fully-delivered
    // result from a truncated one. With a `final = true` batch always
    // present at the end of a complete stream, a missing terminal frame
    // unambiguously means truncation (`translate_responses` surfaces it
    // as a protocol error rather than masking the lost rows).
    if !call.send_batch(ResultBatch::last(batch)).await {
        return;
    }
    // Redundant terminal kept for wire-uniformity with consumers that
    // key on `End`; the receiver returns on the `final = true` batch
    // above, so a lost `End` no longer changes the outcome.
    let call_id = call.call_id;
    let _ = call.send(MeshDbResponse::End { call_id }).await;
}

// =============================================================================
// MeshNode integration
// =============================================================================

/// [`MeshDbWireSender`] backed by a live `MeshNode`. Resolves
/// `target_node → SocketAddr` via the mesh's peer table and ships
/// the encoded frame as a single `SUBPROTOCOL_MESHDB` event via
/// `MeshNode::send_subprotocol`.
///
/// Holds the mesh as `Weak` to avoid a reference cycle —
/// `MeshNode` owns the dispatcher (via the inbound-router slot)
/// which owns the dispatcher's sender; making the back-link strong
/// would leak both forever.
pub struct MeshNodeMeshDbSender {
    mesh: Weak<crate::adapter::net::MeshNode>,
    /// The reliable stream to each peer that takes one
    /// ([`MESHDB_STREAM_TAG`]). Frames of every call to the peer share
    /// it; those of one call are sent one after another, so they stay
    /// in order.
    lanes: DashMap<u64, crate::adapter::net::stream_handle::Stream>,
    /// Whether a peer takes one, and since when that is known.
    takes: DashMap<u64, (bool, std::time::Instant)>,
}

/// How long [`MeshNodeMeshDbSender`] trusts what a peer's announcement
/// said: an announcement can come after the first query.
const TAKES_STREAMS_TTL: std::time::Duration = std::time::Duration::from_secs(5);

/// How long a frame may wait for room on a lane before its call fails.
const LANE_SEND_WAIT: std::time::Duration = std::time::Duration::from_secs(60);

impl MeshNodeMeshDbSender {
    /// Construct from a strong reference; the sender holds Weak.
    pub fn new(mesh: &Arc<crate::adapter::net::MeshNode>) -> Self {
        Self {
            mesh: Arc::downgrade(mesh),
            lanes: DashMap::new(),
            takes: DashMap::new(),
        }
    }

    /// Send `bytes` on the reliable stream to `peer`, opening it if there
    /// is none, and again once if it ended (the session was replaced, or
    /// it was closed for being idle).
    async fn send_on_lane(
        &self,
        mesh: &Arc<crate::adapter::net::MeshNode>,
        peer: u64,
        bytes: Vec<u8>,
    ) -> Result<(), TransportError> {
        use crate::adapter::net::stream::StreamError;
        let events = [bytes::Bytes::from(bytes)];
        let give_up = tokio::time::Instant::now() + LANE_SEND_WAIT;
        let mut reopened = false;
        loop {
            let lane = match self.lanes.get(&peer).map(|lane| lane.clone()) {
                Some(lane) => lane,
                None => {
                    let lane = open_lane(mesh, peer)?;
                    self.lanes.insert(peer, lane.clone());
                    lane
                }
            };
            match mesh.send_with_retry(&lane, &events, 8).await {
                Ok(()) => return Ok(()),
                Err(StreamError::Backpressure) if tokio::time::Instant::now() < give_up => {}
                Err(e) if reopened || matches!(e, StreamError::Backpressure) => {
                    return Err(TransportError::Other(format!("meshdb stream: {e}")));
                }
                Err(_) => {
                    self.lanes
                        .remove_if(&peer, |_, open| open.stream_id() == lane.stream_id());
                    reopened = true;
                }
            }
        }
    }
}

/// Open a reliable stream for MeshDB frames to `peer`, with an id nothing
/// in the session has used: the id of one whose peer stopped answering
/// stays refused.
fn open_lane(
    mesh: &Arc<crate::adapter::net::MeshNode>,
    peer: u64,
) -> Result<crate::adapter::net::stream_handle::Stream, TransportError> {
    use crate::adapter::net::{Reliability, StreamConfig};
    let mut nonce = [0; 8];
    getrandom::fill(&mut nonce)
        .map_err(|e| TransportError::Other(format!("no random bytes: {e}")))?;
    let nonce = u64::from_le_bytes(nonce) >> 16;
    let protocol = super::protocol::SUBPROTOCOL_MESHDB;
    let mut config = StreamConfig::new().with_reliability(Reliability::Reliable);
    config.subprotocol_id = protocol;
    mesh.open_stream(peer, u64::from(protocol) << 48 | nonce, config)
        .map_err(|e| TransportError::Other(format!("meshdb stream: {e}")))
}

#[async_trait]
impl MeshDbWireSender for MeshNodeMeshDbSender {
    async fn send_frame(&self, target_node: u64, frame: MeshDbFrame) -> Result<(), TransportError> {
        let bytes = frame
            .encode()
            .map_err(|e| TransportError::Other(format!("frame encode: {e}")))?;
        self.send_encoded(target_node, bytes).await
    }

    fn takes_streams(&self, peer: u64) -> bool {
        if let Some(known) = self.takes.get(&peer) {
            if known.1.elapsed() < TAKES_STREAMS_TTL {
                return known.0;
            }
        }
        let Some(mesh) = self.mesh.upgrade() else {
            return false;
        };
        let takes = mesh
            .peer_capability_tags(peer)
            .iter()
            .any(|tag| tag == MESHDB_STREAM_TAG);
        self.takes.insert(peer, (takes, std::time::Instant::now()));
        takes
    }

    async fn send_encoded(&self, target_node: u64, bytes: Vec<u8>) -> Result<(), TransportError> {
        let mesh = self
            .mesh
            .upgrade()
            .ok_or_else(|| TransportError::Other("mesh node dropped".into()))?;
        if mesh.peer_addr(target_node).is_none() {
            return Err(TransportError::NoRoute(target_node));
        }
        if self.takes_streams(target_node) {
            return self.send_on_lane(&mesh, target_node, bytes).await;
        }
        // Node-keyed. The target is already a node id; resolving it to
        // an address and back would reach only peers this node holds a
        // DIRECT session with, silently excluding every relayed one.
        mesh.send_subprotocol_to_node(target_node, super::protocol::SUBPROTOCOL_MESHDB, &bytes)
            .await
            .map_err(|e| TransportError::Other(e.to_string()))
    }
}

/// Install MeshDB wire-protocol handling on `mesh` and return the
/// pair of (dispatcher, transport). The transport is what the
/// federated executor speaks; the dispatcher is what the mesh's
/// inbound dispatch loop calls.
///
/// Caller-only nodes leave `server` as `None`. Nodes that
/// answer remote queries pass `Some(MeshDbServer::new(executor, MeshDbAccessPolicy::AllPeersMayReadEveryChain))`.
///
/// # Re-install semantics (not transparently idempotent)
///
/// Calling twice replaces the inbound-router slot on `mesh` with
/// a *new* dispatcher and inflight table. **In-flight callers
/// holding a transport returned by an earlier call keep writing
/// into the old inflight table**, which the new dispatcher's
/// `try_route` no longer consults — those callers' responses
/// will arrive as `UnknownCallId` and be dropped. Server-side
/// the same problem applies: a per-call task spawned by the old
/// dispatcher's server keeps shipping responses via the old
/// `MeshNodeMeshDbSender`, but the matching inflight entries on
/// the calling peer's side have already been migrated.
///
/// Safe usage: install once at node startup. If you must
/// re-install (operator surface swap, server hot-replace), drain
/// every in-flight call against the prior dispatcher first.
/// `set_server` on the original dispatcher is the right primitive
/// for swapping just the server side without migrating the
/// inflight table.
pub fn enable_meshdb_on_mesh(
    mesh: &Arc<crate::adapter::net::MeshNode>,
    server: Option<Arc<MeshDbServer>>,
) -> (Arc<MeshDbWireDispatcher>, Arc<MeshDbWireTransport>) {
    let sender = Arc::new(MeshNodeMeshDbSender::new(mesh));
    let dispatcher = Arc::new(MeshDbWireDispatcher::new(sender));
    dispatcher.set_server(server);
    let transport = dispatcher.transport();
    mesh.set_meshdb_inbound_router(Some(dispatcher.clone() as Arc<dyn MeshDbInboundRouter>));
    (dispatcher, transport)
}

#[cfg(test)]
mod tests {
    #![allow(
        clippy::disallowed_methods,
        reason = "test code legitimately uses std::sync::{Mutex,RwLock} for SUT setup; tests have no real poison concern"
    )]
    use super::*;
    use crate::adapter::net::behavior::meshdb::executor::{
        ChainReader, ExecuteOptions, LocalMeshQueryExecutor, MeshQueryExecutor,
    };
    use crate::adapter::net::behavior::meshdb::planner::{
        CostEstimate, ExecutionPlan, OperatorNode, OperatorPlan,
    };
    use crate::adapter::net::behavior::meshdb::query::SeqNum;
    use std::collections::BTreeMap;

    /// In-memory two-party sender that short-circuits the wire:
    /// `send_frame(target, frame)` delivers to the dispatcher
    /// keyed at `target` in the registry. Both sides install the
    /// SAME `InMemoryWire` and the dispatchers it routes to.
    #[derive(Default)]
    struct InMemoryWire {
        dispatchers: parking_lot::Mutex<HashMap<u64, Arc<MeshDbWireDispatcher>>>,
        /// Local-side node_id when we receive — used as
        /// `from_node` for `try_route`.
        from_node_of: parking_lot::Mutex<HashMap<u64, u64>>,
    }

    impl InMemoryWire {
        fn register(&self, local_node: u64, dispatcher: Arc<MeshDbWireDispatcher>) {
            self.dispatchers.lock().insert(local_node, dispatcher);
        }
        fn set_local(&self, target_node: u64, local_node: u64) {
            // When we deliver to `target_node`, the receiving
            // dispatcher's `try_route` needs `from_node` =
            // `local_node` (i.e. our id from the target's
            // perspective).
            self.from_node_of.lock().insert(target_node, local_node);
        }
    }

    struct SenderTo {
        wire: Arc<InMemoryWire>,
        /// The local node_id this sender speaks AS.
        local_node: u64,
    }

    #[async_trait]
    impl MeshDbWireSender for SenderTo {
        async fn send_frame(
            &self,
            target_node: u64,
            frame: MeshDbFrame,
        ) -> Result<(), TransportError> {
            let bytes = frame
                .encode()
                .map_err(|e| TransportError::Other(e.to_string()))?;
            let dispatcher = self
                .wire
                .dispatchers
                .lock()
                .get(&target_node)
                .cloned()
                .ok_or(TransportError::NoRoute(target_node))?;
            self.wire.set_local(target_node, self.local_node);
            dispatcher
                .try_route(self.local_node, &bytes)
                .map_err(|e| TransportError::Other(e.to_string()))?;
            Ok(())
        }
    }

    /// A [`SenderTo`] to a peer that takes streams and grants credit, which
    /// counts the result batches it sends.
    struct StreamSenderTo {
        inner: SenderTo,
        batches: std::sync::atomic::AtomicUsize,
    }

    #[async_trait]
    impl MeshDbWireSender for StreamSenderTo {
        async fn send_frame(
            &self,
            target_node: u64,
            frame: MeshDbFrame,
        ) -> Result<(), TransportError> {
            if matches!(frame, MeshDbFrame::Response(MeshDbResponse::Batch { .. })) {
                self.batches
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
            self.inner.send_frame(target_node, frame).await
        }

        fn takes_streams(&self, _peer: u64) -> bool {
            true
        }
    }

    /// Issue 73: a caller that grants credit is sent no more than its inbox
    /// holds, however slowly it reads, and gets every row once it does.
    /// Without credit the server sent the whole result at once, and the
    /// call failed past 64 batches unless the caller kept up.
    #[tokio::test]
    async fn a_slow_reader_gets_a_large_result_whole() {
        const ROWS: u64 = 10_000;
        let wire = Arc::new(InMemoryWire::default());
        let (node_a, node_b) = (0xA, 0xB);
        let sender = |local_node| {
            Arc::new(StreamSenderTo {
                inner: SenderTo {
                    wire: wire.clone(),
                    local_node,
                },
                batches: Default::default(),
            })
        };
        let dispatcher_a = Arc::new(MeshDbWireDispatcher::new(sender(node_a)));
        wire.register(node_a, dispatcher_a.clone());
        let reader_b = Arc::new(InMemoryChainReader::default());
        for seq in 0..ROWS {
            reader_b.append(0xCAFE, SeqNum(seq), seq.to_le_bytes().to_vec());
        }
        let executor_b: Arc<dyn MeshQueryExecutor> =
            Arc::new(LocalMeshQueryExecutor::new(reader_b));
        let server_b = MeshDbServer::new(executor_b, MeshDbAccessPolicy::AllPeersMayReadEveryChain);
        let sender_b = sender(node_b);
        let dispatcher_b = Arc::new(MeshDbWireDispatcher::new(sender_b.clone()));
        dispatcher_b.set_server(Some(server_b.clone()));
        wire.register(node_b, dispatcher_b);

        let fed_a =
            crate::adapter::net::behavior::meshdb::federated::FederatedMeshQueryExecutor::new(
                dispatcher_a.transport(),
            );
        let plan = atomic_plan(OperatorPlan::BetweenRead {
            origin: 0xCAFE,
            start: SeqNum(0),
            end: SeqNum(ROWS),
        });
        let running = fed_a.execute(plan).await.expect("execute");
        let sent = || sender_b.batches.load(std::sync::atomic::Ordering::SeqCst);
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        assert_eq!(sent(), MESHDB_RESULT_CREDIT as usize, "the server waits");

        use futures::StreamExt;
        let mut stream = running.rows;
        let mut seen = 0;
        while let Some(item) = stream.next().await {
            assert_eq!(item.expect("row").seq, SeqNum(seen));
            seen += 1;
        }
        assert_eq!(seen, ROWS);
        assert_eq!(server_b.inflight_calls(), 0);
    }

    /// Issue 73, over real nodes: a large result reaches a caller that reads
    /// slowly, on a link that loses one packet in 50. Each lost datagram used
    /// to take its batch's rows with it, and a result over 64 batches failed
    /// unless the caller kept up.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_large_result_crosses_a_lossy_link_to_a_slow_reader() {
        use crate::adapter::net::behavior::capability::CapabilitySet;
        use crate::adapter::net::{
            EntityKeypair, MeshNode, MeshNodeConfig, StreamDeliverHook, StreamDeliverVerdict,
        };
        use std::sync::atomic::{AtomicU64, Ordering};
        const ROWS: u64 = 20_000;
        let node = || async {
            let config = MeshNodeConfig::new("127.0.0.1:0".parse().unwrap(), [0x42; 32])
                .with_heartbeat_interval(std::time::Duration::from_millis(100))
                .with_session_timeout(std::time::Duration::from_secs(10));
            Arc::new(
                MeshNode::new(EntityKeypair::generate(), config)
                    .await
                    .unwrap(),
            )
        };
        let (a, b) = (node().await, node().await);
        let (accepted, connected) = tokio::join!(
            b.accept(a.node_id()),
            a.connect(b.local_addr(), b.public_key(), b.node_id())
        );
        accepted.unwrap();
        connected.unwrap();
        a.start();
        b.start();

        let reader = Arc::new(InMemoryChainReader::default());
        for seq in 0..ROWS {
            reader.append(0xCAFE, SeqNum(seq), seq.to_le_bytes().to_vec());
        }
        let executor: Arc<dyn MeshQueryExecutor> = Arc::new(LocalMeshQueryExecutor::new(reader));
        let server = MeshDbServer::new(executor, MeshDbAccessPolicy::AllPeersMayReadEveryChain);
        let (_b, _) = enable_meshdb_on_mesh(&b, Some(server.clone()));
        let (_a, transport) = enable_meshdb_on_mesh(&a, None);
        for n in [&a, &b] {
            n.announce_capabilities(CapabilitySet::new()).await.unwrap();
        }
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
        let tagged = |of: &MeshNode, peer: u64| {
            of.peer_capability_tags(peer)
                .iter()
                .any(|tag| tag == MESHDB_STREAM_TAG)
        };
        while !(tagged(&a, b.node_id()) && tagged(&b, a.node_id())) {
            assert!(tokio::time::Instant::now() < deadline, "no announcement");
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        let lost = Arc::new(AtomicU64::new(0));
        let (counter, sent) = (lost.clone(), AtomicU64::new(0));
        let hook: StreamDeliverHook = Arc::new(move |stream, _, _| {
            let meshdb = stream >> 48 == u64::from(super::super::protocol::SUBPROTOCOL_MESHDB);
            let lose = meshdb && sent.fetch_add(1, Ordering::Relaxed) % 50 == 49;
            counter.fetch_add(u64::from(lose), Ordering::Relaxed);
            let verdict = if lose {
                StreamDeliverVerdict::Lose
            } else {
                StreamDeliverVerdict::Deliver
            };
            Box::pin(async move { verdict })
        });
        b.set_stream_deliver_hook_for_test(Some(hook));

        let fed = crate::adapter::net::behavior::meshdb::federated::FederatedMeshQueryExecutor::new(
            transport,
        );
        let mut plan = atomic_plan(OperatorPlan::BetweenRead {
            origin: 0xCAFE,
            start: SeqNum(0),
            end: SeqNum(ROWS),
        });
        plan.root.target_nodes = vec![b.node_id()];
        let running = fed.execute(plan).await.expect("execute");
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        use futures::StreamExt;
        let mut stream = running.rows;
        let mut seen = 0;
        let read = async {
            while let Some(item) = stream.next().await {
                assert_eq!(item.expect("row").seq, SeqNum(seen));
                seen += 1;
            }
        };
        tokio::time::timeout(std::time::Duration::from_secs(30), read)
            .await
            .expect("the result keeps coming");
        assert_eq!(seen, ROWS);
        assert!(lost.load(Ordering::Relaxed) > 0, "nothing was lost");
    }

    /// Test-only ChainReader backed by a BTreeMap.
    #[derive(Default)]
    struct InMemoryChainReader {
        chains: std::sync::Mutex<BTreeMap<u64, BTreeMap<SeqNum, Vec<u8>>>>,
    }

    impl InMemoryChainReader {
        fn append(&self, origin: u64, seq: SeqNum, payload: Vec<u8>) {
            self.chains
                .lock()
                .unwrap()
                .entry(origin)
                .or_default()
                .insert(seq, payload);
        }
    }

    impl ChainReader for InMemoryChainReader {
        fn read_one(&self, origin: u64, seq: SeqNum) -> Option<Vec<u8>> {
            self.chains.lock().unwrap().get(&origin)?.get(&seq).cloned()
        }
        fn for_each_in_range(
            &self,
            origin: u64,
            start: SeqNum,
            end: SeqNum,
            visit: &mut dyn FnMut(SeqNum, &[u8]) -> std::ops::ControlFlow<()>,
        ) {
            let chains = self.chains.lock().unwrap();
            let Some(chain) = chains.get(&origin) else {
                return;
            };
            for (seq, payload) in chain.range(start..end) {
                if visit(*seq, payload).is_break() {
                    return;
                }
            }
        }
        fn latest_seq(&self, origin: u64) -> Option<SeqNum> {
            self.chains
                .lock()
                .unwrap()
                .get(&origin)?
                .keys()
                .next_back()
                .copied()
        }
    }

    fn atomic_plan(op: OperatorPlan) -> ExecutionPlan {
        ExecutionPlan {
            root: OperatorNode {
                operator: op,
                target_nodes: vec![0xB],
                cost: CostEstimate::default(),
            },
            total_cost: CostEstimate::default(),
        }
    }

    /// Sender that accepts every frame without routing it
    /// anywhere — lets `MeshDbWireTransport::send` register an
    /// inflight entry and return a live stream without needing a
    /// peer dispatcher. Used to exercise the duplicate-call_id
    /// guard in isolation.
    struct OkSender;

    #[async_trait]
    impl MeshDbWireSender for OkSender {
        async fn send_frame(
            &self,
            _target_node: u64,
            _frame: MeshDbFrame,
        ) -> Result<(), TransportError> {
            Ok(())
        }
    }

    // Regression for finding #26: a duplicate in-flight `call_id`
    // must be refused (error) rather than silently overwriting the
    // prior caller's response sender. Pre-fix this was a
    // `debug_assert!` only, so release builds dropped the first
    // caller's `tx`, hanging / failing it with no signal.
    #[tokio::test]
    async fn duplicate_call_id_is_refused_not_overwritten() {
        let transport = MeshDbWireTransport {
            sender: Arc::new(OkSender),
            inflight: Arc::new(DashMap::new()),
        };

        let plan = atomic_plan(OperatorPlan::LatestRead { origin: 0xAA });
        let req1 = MeshDbRequest::Execute {
            call_id: 0x1234,
            plan: plan.clone(),
            options: ExecuteOptions::default(),
        };
        let req2 = MeshDbRequest::Execute {
            call_id: 0x1234, // same id — the collision under test
            plan,
            options: ExecuteOptions::default(),
        };

        // First send registers the caller and returns a stream.
        // Keep it alive (don't drop) so its inflight entry stays
        // registered while the second send races it.
        let _stream1 = transport
            .send(0xB, req1)
            .await
            .expect("first send registers cleanly");
        assert_eq!(transport.inflight.len(), 1);

        // Second send with the same call_id must be refused.
        // (Match rather than `expect_err`: the Ok variant is a boxed
        // response stream that does not implement `Debug`.)
        let err = match transport.send(0xB, req2).await {
            Ok(_) => panic!("duplicate call_id must be refused"),
            Err(e) => e,
        };
        match err {
            TransportError::Other(detail) => {
                assert!(
                    detail.contains("duplicate inflight call_id"),
                    "got: {detail}"
                );
            }
            other => panic!("expected TransportError::Other, got {other:?}"),
        }

        // The first caller's registration is untouched — exactly
        // one entry, still the original.
        assert_eq!(
            transport.inflight.len(),
            1,
            "the prior caller must remain registered"
        );
    }

    #[tokio::test]
    async fn wire_dispatcher_round_trips_a_latest_query_across_two_nodes() {
        // Two-node setup: node_a is the caller; node_b runs the
        // server. The in-memory wire short-circuits encoded
        // frames between their dispatchers. We assert the
        // returned row matches what the server's executor stored.

        let wire = Arc::new(InMemoryWire::default());
        let node_a: u64 = 0xA;
        let node_b: u64 = 0xB;

        // Caller side.
        let sender_a = Arc::new(SenderTo {
            wire: wire.clone(),
            local_node: node_a,
        });
        let dispatcher_a = Arc::new(MeshDbWireDispatcher::new(sender_a));
        wire.register(node_a, dispatcher_a.clone());

        // Server side — runs `LocalMeshQueryExecutor` over an
        // in-memory ChainReader.
        let reader_b = Arc::new(InMemoryChainReader::default());
        reader_b.append(0xCAFE, SeqNum(7), b"hello-wire".to_vec());
        let executor_b: Arc<dyn MeshQueryExecutor> =
            Arc::new(LocalMeshQueryExecutor::new(reader_b));
        let server_b = MeshDbServer::new(executor_b, MeshDbAccessPolicy::AllPeersMayReadEveryChain);
        let sender_b = Arc::new(SenderTo {
            wire: wire.clone(),
            local_node: node_b,
        });
        let dispatcher_b = Arc::new(MeshDbWireDispatcher::new(sender_b));
        dispatcher_b.set_server(Some(server_b.clone()));
        wire.register(node_b, dispatcher_b);

        // Build a federated executor on A whose transport is
        // dispatcher_a's; query the server on B for `Latest(0xCAFE)`.
        let transport_a = dispatcher_a.transport();
        let fed_a =
            crate::adapter::net::behavior::meshdb::federated::FederatedMeshQueryExecutor::new(
                transport_a,
            );
        let plan = atomic_plan(OperatorPlan::LatestRead { origin: 0xCAFE });
        let running = fed_a
            .execute(plan)
            .await
            .expect("federated execute over the wire");
        use futures::StreamExt;
        let mut rows = Vec::new();
        let mut stream = running.rows;
        while let Some(item) = stream.next().await {
            rows.push(item.expect("row"));
        }
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].origin, 0xCAFE);
        assert_eq!(rows[0].seq, SeqNum(7));
        assert_eq!(rows[0].payload, b"hello-wire");

        // Server-side bookkeeping cleared after the call drained.
        assert_eq!(server_b.inflight_calls(), 0);
    }

    /// BUG_AUDIT_2026_11_14 MDB-09, through the encoded wire: the
    /// caller's `bypass_cache` reaches the server, which neither
    /// serves the query from its cache nor writes the result back.
    /// Before, the server ran every request with default options.
    #[tokio::test]
    async fn server_runs_the_request_with_the_callers_options() {
        use crate::adapter::net::behavior::meshdb::cache::{
            CachePolicy, LruResultCache, ResultCache,
        };
        use crate::adapter::net::behavior::meshdb::federated::FederatedMeshQueryExecutor;
        use futures::StreamExt;

        let wire = Arc::new(InMemoryWire::default());
        let dispatcher_a = Arc::new(MeshDbWireDispatcher::new(Arc::new(SenderTo {
            wire: wire.clone(),
            local_node: 0xA,
        })));
        wire.register(0xA, dispatcher_a.clone());

        let reader_b = Arc::new(InMemoryChainReader::default());
        reader_b.append(0xCAFE, SeqNum(1), b"v1".to_vec());
        let cache_b = Arc::new(LruResultCache::default());
        let executor_b: Arc<dyn MeshQueryExecutor> = Arc::new(LocalMeshQueryExecutor::with_cache(
            reader_b.clone(),
            cache_b.clone(),
            Arc::new(|| 0),
        ));
        let dispatcher_b = Arc::new(MeshDbWireDispatcher::new(Arc::new(SenderTo {
            wire: wire.clone(),
            local_node: 0xB,
        })));
        dispatcher_b.set_server(Some(MeshDbServer::new(
            executor_b,
            MeshDbAccessPolicy::AllPeersMayReadEveryChain,
        )));
        wire.register(0xB, dispatcher_b);

        let fed_a = FederatedMeshQueryExecutor::new(dispatcher_a.transport());
        let latest = |bypass_cache| {
            let fed_a = &fed_a;
            async move {
                let options = ExecuteOptions {
                    bypass_cache,
                    cache_policy: CachePolicy::Permanent,
                };
                let running = fed_a
                    .execute_with(
                        atomic_plan(OperatorPlan::LatestRead { origin: 0xCAFE }),
                        options,
                    )
                    .await
                    .expect("federated execute over the wire");
                let mut seqs = Vec::new();
                let mut stream = running.rows;
                while let Some(item) = stream.next().await {
                    seqs.push(item.expect("row").seq);
                }
                seqs
            }
        };

        assert_eq!(latest(true).await, vec![SeqNum(1)]);
        assert_eq!(cache_b.len(), 0, "a bypass read filled the server cache");

        assert_eq!(latest(false).await, vec![SeqNum(1)]);
        assert_eq!(cache_b.len(), 1);
        reader_b.append(0xCAFE, SeqNum(2), b"v2".to_vec());

        assert_eq!(
            latest(true).await,
            vec![SeqNum(2)],
            "a bypass read was served from the server cache"
        );
        assert_eq!(
            latest(false).await,
            vec![SeqNum(1)],
            "a bypass read wrote back to the server cache"
        );
    }

    /// MDB-10 review: a server refuses a plan only the planner rules
    /// out (here a count grouped by a payload field) with an error
    /// frame, before its executor runs it. The executor used to hit
    /// `unreachable!` on it, killing the per-call task (and, under
    /// `panic = "abort"`, the node), and the caller never got an answer.
    #[tokio::test]
    async fn server_refuses_a_plan_the_planner_would_never_make() {
        use futures::StreamExt;

        let wire = Arc::new(InMemoryWire::default());
        let dispatcher_a = Arc::new(MeshDbWireDispatcher::new(Arc::new(SenderTo {
            wire: wire.clone(),
            local_node: 0xA,
        })));
        wire.register(0xA, dispatcher_a.clone());
        let reader_b = Arc::new(InMemoryChainReader::default());
        reader_b.append(0xCAFE, SeqNum(1), br#"{"v":1}"#.to_vec());
        let dispatcher_b = Arc::new(MeshDbWireDispatcher::new(Arc::new(SenderTo {
            wire: wire.clone(),
            local_node: 0xB,
        })));
        dispatcher_b.set_server(Some(MeshDbServer::new(
            Arc::new(LocalMeshQueryExecutor::new(reader_b)),
            MeshDbAccessPolicy::AllPeersMayReadEveryChain,
        )));
        wire.register(0xB, dispatcher_b);

        let plan = atomic_plan(OperatorPlan::AggregateCount {
            input: Box::new(OperatorNode {
                operator: OperatorPlan::BetweenRead {
                    origin: 0xCAFE,
                    start: SeqNum(0),
                    end: SeqNum(10),
                },
                target_nodes: vec![],
                cost: CostEstimate::default(),
            }),
            group_by: Some(
                crate::adapter::net::behavior::meshdb::planner::JoinKeyMode::Field("v".to_string()),
            ),
        });
        let mut stream = dispatcher_a
            .transport()
            .send(
                0xB,
                MeshDbRequest::Execute {
                    call_id: 0x77,
                    plan,
                    options: ExecuteOptions::default(),
                },
            )
            .await
            .unwrap_or_else(|_| panic!("send"));
        let first = tokio::time::timeout(std::time::Duration::from_secs(5), stream.next())
            .await
            .expect("the server never answered");
        match first {
            Some(MeshDbResponse::Error {
                call_id: 0x77,
                error: MeshError::PlannerError { detail },
            }) => assert!(detail.contains("group_by"), "got {detail}"),
            other => panic!("expected a PlannerError frame, got {other:?}"),
        }
    }

    /// Records every frame it is asked to send, as encoded bytes.
    #[derive(Default)]
    struct RawCapture {
        sent: parking_lot::Mutex<Vec<(u64, Vec<u8>)>>,
    }

    #[async_trait]
    impl MeshDbWireSender for RawCapture {
        async fn send_frame(
            &self,
            target_node: u64,
            frame: MeshDbFrame,
        ) -> Result<(), TransportError> {
            let bytes = frame
                .encode()
                .map_err(|e| TransportError::Other(e.to_string()))?;
            self.send_encoded(target_node, bytes).await
        }
        async fn send_encoded(
            &self,
            target_node: u64,
            bytes: Vec<u8>,
        ) -> Result<(), TransportError> {
            self.sent.lock().push((target_node, bytes));
            Ok(())
        }
    }

    /// MDB-09 review: a version-1 caller's request to this (version-2)
    /// server used to be dropped without an answer, and the caller
    /// waited forever. It now gets a version-1 `Error` frame, keyed to
    /// its call id, that a version-1 decoder reads.
    #[tokio::test]
    async fn a_version_one_request_gets_a_version_one_error_reply() {
        let capture = Arc::new(RawCapture::default());
        let dispatcher = Arc::new(MeshDbWireDispatcher::new(capture.clone()));
        dispatcher.set_server(Some(MeshDbServer::new(
            Arc::new(LocalMeshQueryExecutor::new(Arc::new(
                InMemoryChainReader::default(),
            ))),
            MeshDbAccessPolicy::AllPeersMayReadEveryChain,
        )));

        // Version 1 had no version byte and no options: frame tag
        // (Request = 0), request tag (Execute = 0), call id, plan.
        let plan = atomic_plan(OperatorPlan::LatestRead { origin: 0xCAFE });
        let v1_execute = postcard::to_allocvec(&(0u32, 0u32, 0x51u64, plan)).expect("encode");
        let err = dispatcher
            .try_route(0xA, &v1_execute)
            .expect_err("v1 frame");
        assert!(matches!(
            err,
            MeshDbRouteError::Decode(MeshDbFrameError::WireVersion { got: 0, .. })
        ));

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        while capture.sent.lock().is_empty() && std::time::Instant::now() < deadline {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        let sent = std::mem::take(&mut *capture.sent.lock());
        assert_eq!(sent.len(), 1, "no reply reached the version-1 caller");
        let (to, bytes) = &sent[0];
        assert_eq!(*to, 0xA);
        // A version-1 decoder: bare postcard, no version byte.
        match postcard::from_bytes::<MeshDbFrame>(bytes).expect("a version-1 frame") {
            MeshDbFrame::Response(MeshDbResponse::Error {
                call_id: 0x51,
                error: MeshError::ExecutorError { detail, .. },
            }) => assert!(detail.contains("version 1"), "got {detail}"),
            other => panic!("expected a version-1 Error frame, got {other:?}"),
        }
    }

    /// MDB-09 review: a version-1 response to an in-flight call fails
    /// that call at once instead of being dropped (which left it
    /// waiting), but only when it comes from the peer the call went to.
    #[tokio::test]
    async fn a_version_one_response_fails_the_call_it_names() {
        use futures::StreamExt;

        let dispatcher = Arc::new(MeshDbWireDispatcher::new(Arc::new(OkSender)));
        let mut stream = dispatcher
            .transport()
            .send(
                0xB,
                MeshDbRequest::Execute {
                    call_id: 0x61,
                    plan: atomic_plan(OperatorPlan::LatestRead { origin: 0xAA }),
                    options: ExecuteOptions::default(),
                },
            )
            .await
            .unwrap_or_else(|_| panic!("send registers"));

        // Frame tag (Response = 1), response tag (End = 1), call id.
        let v1_end = postcard::to_allocvec(&(1u32, 1u32, 0x61u64)).expect("encode");
        // From another peer: ignored, the call stays open.
        let _ = dispatcher.try_route(0xC, &v1_end);
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(100), stream.next())
                .await
                .is_err(),
            "a version-1 frame from another peer ended the call"
        );
        // From the called peer: the call fails, typed.
        let _ = dispatcher.try_route(0xB, &v1_end);
        match tokio::time::timeout(std::time::Duration::from_secs(2), stream.next())
            .await
            .expect("the call kept waiting")
        {
            Some(MeshDbResponse::Error {
                call_id: 0x61,
                error: MeshError::ExecutorError { node: 0xB, detail },
            }) => assert!(detail.contains("version 1"), "got {detail}"),
            other => panic!("expected an Error for the call, got {other:?}"),
        }
    }

    /// A version-1 frame (no version byte) is refused by version at
    /// the dispatcher, not read as a version-2 frame.
    #[tokio::test]
    async fn wire_dispatcher_refuses_a_frame_of_another_wire_version() {
        let wire = Arc::new(InMemoryWire::default());
        let dispatcher = Arc::new(MeshDbWireDispatcher::new(Arc::new(SenderTo {
            wire,
            local_node: 0xA,
        })));
        let v1 = postcard::to_allocvec(&MeshDbFrame::Response(MeshDbResponse::End { call_id: 1 }))
            .expect("encode");
        let err = dispatcher.try_route(0xB, &v1).expect_err("v1 frame");
        assert!(
            matches!(
                err,
                MeshDbRouteError::Decode(MeshDbFrameError::WireVersion { got: 1, .. })
            ),
            "got {err:?}"
        );
    }

    // Review follow-up to #22: `run_server_call` must terminate a
    // complete result with a `final = true` batch even when the row
    // count is an EXACT multiple of `MESHDB_SERVER_BATCH_ROWS` (so the
    // residual flush is empty). Otherwise the only terminal would be the
    // separate `End` frame, and a lost `End` would be indistinguishable
    // from a truncated stream to the receiver.
    #[tokio::test]
    async fn server_emits_final_batch_for_exact_batch_multiple_row_count() {
        #[derive(Default)]
        struct CapturingSender {
            frames: parking_lot::Mutex<Vec<MeshDbFrame>>,
        }
        #[async_trait]
        impl MeshDbWireSender for CapturingSender {
            async fn send_frame(
                &self,
                _target: u64,
                frame: MeshDbFrame,
            ) -> Result<(), TransportError> {
                self.frames.lock().push(frame);
                Ok(())
            }
        }

        // Seed exactly MESHDB_SERVER_BATCH_ROWS rows so the residual is
        // empty (row count is an exact multiple of the batch size).
        let origin = 0xCAFEu64;
        let reader = Arc::new(InMemoryChainReader::default());
        for i in 0..MESHDB_SERVER_BATCH_ROWS as u64 {
            reader.append(origin, SeqNum(i), vec![i as u8]);
        }
        let executor: Arc<dyn MeshQueryExecutor> = Arc::new(LocalMeshQueryExecutor::new(reader));
        let plan = atomic_plan(OperatorPlan::BetweenRead {
            origin,
            start: SeqNum(0),
            end: SeqNum(MESHDB_SERVER_BATCH_ROWS as u64),
        });

        let sender = Arc::new(CapturingSender::default());
        let inflight = Arc::new(RwLock::new(HashMap::new()));
        let call = ServerCall {
            peer: 0xB,
            call_id: 42,
            sender: sender.clone(),
            cancel: Arc::new(Notify::new()),
            credit: None,
        };
        run_server_call(call, plan, ExecuteOptions::default(), executor, inflight).await;

        let frames = sender.frames.lock();
        let total_rows: usize = frames
            .iter()
            .filter_map(|f| match f {
                MeshDbFrame::Response(MeshDbResponse::Batch { batch, .. }) => {
                    Some(batch.rows.len())
                }
                _ => None,
            })
            .sum();
        assert_eq!(
            total_rows, MESHDB_SERVER_BATCH_ROWS,
            "all rows must be shipped"
        );
        let has_final_batch = frames.iter().any(|f| {
            matches!(
                f,
                MeshDbFrame::Response(MeshDbResponse::Batch {
                    batch: ResultBatch { r#final: true, .. },
                    ..
                })
            )
        });
        assert!(
            has_final_batch,
            "must emit a final=true terminal batch even for an exact batch-multiple row count"
        );
    }

    /// Records every frame the server sends, with its encoded size.
    #[derive(Default)]
    struct SizedCapturingSender {
        frames: parking_lot::Mutex<Vec<(usize, MeshDbFrame)>>,
    }
    #[async_trait]
    impl MeshDbWireSender for SizedCapturingSender {
        async fn send_frame(&self, _target: u64, frame: MeshDbFrame) -> Result<(), TransportError> {
            let len = frame.encode().expect("encode").len();
            self.frames.lock().push((len, frame));
            Ok(())
        }
    }

    async fn serve_rows(payloads: Vec<Vec<u8>>) -> Vec<(usize, MeshDbFrame)> {
        let origin = 0xCAFEu64;
        let reader = Arc::new(InMemoryChainReader::default());
        let n = payloads.len() as u64;
        for (i, p) in payloads.into_iter().enumerate() {
            reader.append(origin, SeqNum(i as u64), p);
        }
        let executor: Arc<dyn MeshQueryExecutor> = Arc::new(LocalMeshQueryExecutor::new(reader));
        let plan = atomic_plan(OperatorPlan::BetweenRead {
            origin,
            start: SeqNum(0),
            end: SeqNum(n),
        });
        let sender = Arc::new(SizedCapturingSender::default());
        let call = ServerCall {
            peer: 0xB,
            call_id: 42,
            sender: sender.clone(),
            cancel: Arc::new(Notify::new()),
            credit: None,
        };
        run_server_call(
            call,
            plan,
            ExecuteOptions::default(),
            executor,
            Arc::new(RwLock::new(HashMap::new())),
        )
        .await;
        let frames = std::mem::take(&mut *sender.frames.lock());
        frames
    }

    /// BUG_AUDIT_2026_11_14 MDB-02: batches are bounded by encoded bytes,
    /// so every frame fits one subprotocol event. The audit's trigger: 64
    /// rows of 128-byte payloads. Before the fix they went out as one
    /// frame of more than 8 KiB, which no receiver accepts.
    #[tokio::test]
    async fn server_batches_fit_the_transport_event_limit() {
        let frames = serve_rows((0..64u8).map(|i| vec![i; 128]).collect()).await;
        let mut rows = 0;
        for (len, frame) in &frames {
            assert!(
                *len <= MESHDB_MAX_FRAME_BYTES,
                "a {len}-byte frame exceeds the {MESHDB_MAX_FRAME_BYTES}-byte event limit"
            );
            if let MeshDbFrame::Response(MeshDbResponse::Batch { batch, .. }) = frame {
                rows += batch.rows.len();
            }
        }
        assert_eq!(rows, 64, "every row is shipped");
        assert!(frames.iter().any(|(_, f)| matches!(
            f,
            MeshDbFrame::Response(MeshDbResponse::Batch {
                batch: ResultBatch { r#final: true, .. },
                ..
            })
        )));
    }

    /// MDB-02: a row too large for any frame ends the call with a typed
    /// error instead of an undeliverable batch.
    #[tokio::test]
    async fn a_row_no_frame_can_carry_ends_the_call_with_an_error() {
        let frames = serve_rows(vec![vec![1; 16], vec![2; MESHDB_MAX_FRAME_BYTES]]).await;
        assert!(
            frames.iter().all(|(len, _)| *len <= MESHDB_MAX_FRAME_BYTES),
            "nothing oversized is sent"
        );
        assert!(
            matches!(
                frames.last(),
                Some((
                    _,
                    MeshDbFrame::Response(MeshDbResponse::Error {
                        error: MeshError::ExecutorError { .. },
                        ..
                    })
                ))
            ),
            "the call ends with an error, got {:?}",
            frames.last().map(|(l, _)| l)
        );
    }

    #[tokio::test]
    async fn wire_dispatcher_no_server_returns_route_error() {
        // Caller-only dispatcher (no server installed). An
        // inbound request frame routes to NoServer.
        let wire = Arc::new(InMemoryWire::default());
        let sender = Arc::new(SenderTo {
            wire: wire.clone(),
            local_node: 0xA,
        });
        let dispatcher = Arc::new(MeshDbWireDispatcher::new(sender));
        let frame = MeshDbFrame::Request(MeshDbRequest::Execute {
            call_id: 42,
            plan: atomic_plan(OperatorPlan::LatestRead { origin: 1 }),
            options: ExecuteOptions::default(),
        });
        let err = dispatcher
            .try_route(0xB, &frame.encode().unwrap())
            .expect_err("no server -> error");
        assert!(matches!(err, MeshDbRouteError::NoServer));
    }

    #[tokio::test]
    async fn wire_dispatcher_decode_error_surfaces_route_error() {
        let wire = Arc::new(InMemoryWire::default());
        let sender = Arc::new(SenderTo {
            wire,
            local_node: 0xA,
        });
        let dispatcher = Arc::new(MeshDbWireDispatcher::new(sender));
        let err = dispatcher
            .try_route(0xB, &[0xFFu8; 8])
            .expect_err("garbage bytes -> decode error");
        assert!(matches!(err, MeshDbRouteError::Decode(_)));
    }

    #[tokio::test]
    async fn wire_response_to_unknown_call_id_drops() {
        // A response for a call_id we never registered must
        // surface UnknownCallId rather than panic.
        let wire = Arc::new(InMemoryWire::default());
        let sender = Arc::new(SenderTo {
            wire,
            local_node: 0xA,
        });
        let dispatcher = Arc::new(MeshDbWireDispatcher::new(sender));
        let frame = MeshDbFrame::Response(MeshDbResponse::End { call_id: 999 });
        let err = dispatcher
            .try_route(0xB, &frame.encode().unwrap())
            .expect_err("no caller -> error");
        assert!(matches!(err, MeshDbRouteError::UnknownCallId(999)));
    }

    #[tokio::test]
    async fn server_rejects_resume_with_planner_error() {
        // Pin: Resume isn't surfaced from the executor yet. The
        // server replies with `MeshError::PlannerError` so the
        // caller observes a typed rejection rather than the
        // pre-fix `ExecutorError{node:0}` which falsely
        // implicated node 0 in dashboards.
        let wire = Arc::new(InMemoryWire::default());
        let node_a: u64 = 0xA;
        let node_b: u64 = 0xB;

        let sender_a = Arc::new(SenderTo {
            wire: wire.clone(),
            local_node: node_a,
        });
        let dispatcher_a = Arc::new(MeshDbWireDispatcher::new(sender_a));
        wire.register(node_a, dispatcher_a.clone());

        let reader = Arc::new(InMemoryChainReader::default());
        let executor: Arc<dyn MeshQueryExecutor> = Arc::new(LocalMeshQueryExecutor::new(reader));
        let server = MeshDbServer::new(executor, MeshDbAccessPolicy::AllPeersMayReadEveryChain);
        let sender_b = Arc::new(SenderTo {
            wire: wire.clone(),
            local_node: node_b,
        });
        let dispatcher_b = Arc::new(MeshDbWireDispatcher::new(sender_b));
        dispatcher_b.set_server(Some(server));
        wire.register(node_b, dispatcher_b);

        // Register an inflight entry on A so the server's
        // outbound Error has somewhere to land.
        let call_id = 0xBEEFu64;
        let (tx, mut rx) = mpsc::channel(8);
        dispatcher_a.inflight.insert(
            call_id,
            InflightCaller {
                tx,
                target_node: node_b,
                overflowed: Arc::default(),
            },
        );

        // Ship Resume A→B.
        let sender_to_b = SenderTo {
            wire: wire.clone(),
            local_node: node_a,
        };
        sender_to_b
            .send_frame(
                node_b,
                MeshDbFrame::Request(MeshDbRequest::Resume {
                    call_id,
                    token: super::super::protocol::ContinuationToken::new(vec![1, 2, 3]),
                }),
            )
            .await
            .expect("Resume must route");

        let resp = tokio::time::timeout(std::time::Duration::from_secs(1), rx.recv())
            .await
            .expect("timed out waiting for Resume rejection")
            .expect("server closed channel");
        match resp {
            MeshDbResponse::Error {
                call_id: got,
                error: MeshError::PlannerError { detail },
            } => {
                assert_eq!(got, call_id);
                assert!(
                    detail.contains("Resume"),
                    "detail should name the unsupported op; got {detail:?}",
                );
            }
            other => panic!("expected PlannerError; got {other:?}"),
        }
    }

    #[tokio::test]
    async fn wire_dispatcher_rejects_oversize_frame_before_decode() {
        // Pin: a frame larger than `MESHDB_MAX_INBOUND_FRAME_BYTES`
        // is rejected at the wire boundary without attempting a
        // postcard decode. Guards against a hostile peer pinning
        // a large allocation in the dispatcher.
        let wire = Arc::new(InMemoryWire::default());
        let sender = Arc::new(SenderTo {
            wire,
            local_node: 0xA,
        });
        let dispatcher = Arc::new(MeshDbWireDispatcher::new(sender));
        let oversize = vec![0u8; MESHDB_MAX_INBOUND_FRAME_BYTES + 1];
        let err = dispatcher
            .try_route(0xB, &oversize)
            .expect_err("oversize -> error");
        match err {
            MeshDbRouteError::FrameTooLarge(n) => {
                assert_eq!(n, MESHDB_MAX_INBOUND_FRAME_BYTES + 1);
            }
            other => panic!("expected FrameTooLarge; got {other:?}"),
        }
        // A frame at exactly the cap is allowed through to
        // decode (which then fails on garbage, but the size
        // gate doesn't trip).
        let at_cap = vec![0xFFu8; MESHDB_MAX_INBOUND_FRAME_BYTES];
        let err = dispatcher
            .try_route(0xB, &at_cap)
            .expect_err("garbage at cap -> decode error, not size error");
        assert!(matches!(err, MeshDbRouteError::Decode(_)));
    }

    #[tokio::test]
    async fn server_cancel_before_execute_short_circuits_to_query_cancelled() {
        // Pin: UDP reorder could in principle deliver `Cancel`
        // ahead of `Execute` on the same subprotocol stream. The
        // pre-fix behaviour: the cancel finds no matching
        // inflight handle, gets silently dropped, and the
        // following `Execute` then runs the executor to
        // completion as if cancel was never requested. The fix
        // parks early cancels in `pending_cancels`; when the
        // matching `Execute` lands, the server short-circuits to
        // `MeshError::QueryCancelled` without driving the
        // executor.
        //
        // Drive the dispatch path directly via `dispatch_request`
        // so we control the order without faking wire packets.
        use std::sync::atomic::{AtomicUsize, Ordering};

        let wire = Arc::new(InMemoryWire::default());
        let sender = Arc::new(SenderTo {
            wire: wire.clone(),
            local_node: 0xB,
        });

        // Executor that counts `execute` calls so we can prove
        // the early-cancel path skipped the executor entirely.
        use crate::adapter::net::behavior::meshdb::executor::{ExecuteOptions, RunningQuery};
        struct CountingExecutor {
            executor: Arc<dyn MeshQueryExecutor>,
            calls: Arc<AtomicUsize>,
        }
        #[async_trait]
        impl MeshQueryExecutor for CountingExecutor {
            async fn execute(&self, plan: ExecutionPlan) -> Result<RunningQuery, MeshError> {
                self.calls.fetch_add(1, Ordering::SeqCst);
                self.executor.execute(plan).await
            }
            async fn execute_with(
                &self,
                plan: ExecutionPlan,
                options: ExecuteOptions,
            ) -> Result<RunningQuery, MeshError> {
                self.calls.fetch_add(1, Ordering::SeqCst);
                self.executor.execute_with(plan, options).await
            }
        }

        let reader = Arc::new(InMemoryChainReader::default());
        reader.append(0xCAFE, SeqNum(7), b"never-read".to_vec());
        let inner: Arc<dyn MeshQueryExecutor> = Arc::new(LocalMeshQueryExecutor::new(reader));
        let calls = Arc::new(AtomicUsize::new(0));
        let executor: Arc<dyn MeshQueryExecutor> = Arc::new(CountingExecutor {
            executor: inner,
            calls: calls.clone(),
        });
        let server = MeshDbServer::new(executor, MeshDbAccessPolicy::AllPeersMayReadEveryChain);

        // Register a caller-side dispatcher on the OTHER end so
        // the server's outbound `MeshDbResponse::Error` has a
        // place to land for verification. Caller node = 0xA.
        let node_a: u64 = 0xA;
        let sender_a = Arc::new(SenderTo {
            wire: wire.clone(),
            local_node: node_a,
        });
        let dispatcher_a = Arc::new(MeshDbWireDispatcher::new(sender_a));
        wire.register(node_a, dispatcher_a.clone());

        // Register a pretend inflight caller on A keyed by
        // call_id so the server's outbound `Error` frame routes.
        // Skip the usual `transport.send()` because we want to
        // *manually* sequence Cancel-before-Execute on the
        // server side.
        let call_id = 0xC0FFEE_u64;
        let (tx, mut rx) = mpsc::channel(8);
        dispatcher_a.inflight.insert(
            call_id,
            InflightCaller {
                tx,
                target_node: 0xB,
                overflowed: Arc::default(),
            },
        );

        // 1) Cancel arrives first — no Execute yet, so it parks.
        let plan = atomic_plan(OperatorPlan::LatestRead { origin: 0xCAFE });
        let server_sender: Arc<dyn MeshDbWireSender> = sender.clone();
        server.dispatch_request(
            node_a,
            MeshDbRequest::Cancel { call_id },
            server_sender.clone(),
        );
        assert_eq!(
            server.pending_cancels(),
            1,
            "cancel without a matching inflight handle must be parked",
        );

        // 2) Execute lands — must short-circuit; executor is
        // never driven; a single `QueryCancelled` reaches A.
        server.dispatch_request(
            node_a,
            MeshDbRequest::Execute {
                call_id,
                plan,
                options: ExecuteOptions::default(),
            },
            server_sender,
        );

        // Drain the response and verify.
        let resp = tokio::time::timeout(std::time::Duration::from_secs(1), rx.recv())
            .await
            .expect("server response timed out")
            .expect("server response channel closed");
        match resp {
            MeshDbResponse::Error {
                call_id: got_id,
                error: MeshError::QueryCancelled,
            } => assert_eq!(got_id, call_id),
            other => panic!("expected QueryCancelled; got {other:?}"),
        }
        assert_eq!(
            calls.load(Ordering::SeqCst),
            0,
            "executor must not be driven when cancel arrives first",
        );
        // Park slot drained.
        assert_eq!(server.pending_cancels(), 0);
    }

    #[tokio::test]
    async fn wire_response_from_wrong_peer_rejected_without_injection() {
        // Pin: `call_id`s come from a process-global counter and
        // are therefore predictable. Without per-peer scoping any
        // authenticated mesh member could craft a Response with
        // someone else's call_id and inject arbitrary rows /
        // errors into that caller's stream. This test stands up
        // node A as the caller talking to node B (legitimate),
        // then has node C send an unsolicited Response carrying
        // A's call_id. The dispatcher must reject it with
        // `WrongPeer` and the caller's stream must stay clean.
        let wire = Arc::new(InMemoryWire::default());
        let node_a: u64 = 0xA;
        let node_b: u64 = 0xB;
        let node_c: u64 = 0xC; // hostile

        // Caller (A) — no server, just a transport pointed at B.
        let sender_a = Arc::new(SenderTo {
            wire: wire.clone(),
            local_node: node_a,
        });
        let dispatcher_a = Arc::new(MeshDbWireDispatcher::new(sender_a));
        wire.register(node_a, dispatcher_a.clone());

        // Legitimate server (B) with a chain that holds one row,
        // but we'll race C's spoofed response in first.
        let reader_b = Arc::new(InMemoryChainReader::default());
        reader_b.append(0xCAFE, SeqNum(7), b"real".to_vec());
        let executor_b: Arc<dyn MeshQueryExecutor> =
            Arc::new(LocalMeshQueryExecutor::new(reader_b));
        let server_b = MeshDbServer::new(executor_b, MeshDbAccessPolicy::AllPeersMayReadEveryChain);
        let sender_b = Arc::new(SenderTo {
            wire: wire.clone(),
            local_node: node_b,
        });
        let dispatcher_b = Arc::new(MeshDbWireDispatcher::new(sender_b));
        dispatcher_b.set_server(Some(server_b));
        wire.register(node_b, dispatcher_b);

        // A issues a query at B and registers the inflight entry.
        let transport_a = dispatcher_a.transport();
        let plan_call_id = 0xDEAD_BEEF;
        let mut stream = transport_a
            .send(
                node_b,
                MeshDbRequest::Execute {
                    call_id: plan_call_id,
                    plan: atomic_plan(OperatorPlan::LatestRead { origin: 0xCAFE }),
                    options: ExecuteOptions::default(),
                },
            )
            .await
            .expect("send to B");

        // C tries to inject a Response carrying B's call_id.
        let spoof = MeshDbFrame::Response(MeshDbResponse::Error {
            call_id: plan_call_id,
            error: MeshError::ExecutorError {
                node: node_c,
                detail: "spoofed".to_string(),
            },
        });
        let err = dispatcher_a
            .try_route(node_c, &spoof.encode().unwrap())
            .expect_err("spoofed response must be rejected");
        match err {
            MeshDbRouteError::WrongPeer {
                call_id,
                expected,
                actual,
            } => {
                assert_eq!(call_id, plan_call_id);
                assert_eq!(expected, node_b);
                assert_eq!(actual, node_c);
            }
            other => panic!("expected WrongPeer; got {other:?}"),
        }

        // B's legitimate response still arrives and the stream
        // delivers exactly what the server produced.
        let mut got = Vec::new();
        while let Some(resp) = stream.next().await {
            got.push(resp);
        }
        // Expect a terminal frame and no spoofed error to have
        // leaked through.
        assert!(
            !got.iter().any(|r| matches!(
                r,
                MeshDbResponse::Error { error: MeshError::ExecutorError { detail, .. }, .. }
                    if detail == "spoofed"
            )),
            "spoofed response must not be visible to the caller; got {got:?}",
        );
    }

    // BUG_AUDIT_2026_11_14 MDB-03: a batch dropped because the caller's
    // inbox was full must fail the call. Before, the drop was only logged
    // and a later final batch completed the stream as a success, missing
    // the dropped rows.
    #[tokio::test]
    async fn an_inbox_overflow_fails_the_call_instead_of_truncating_it() {
        use futures::StreamExt;

        let dispatcher = MeshDbWireDispatcher::new(Arc::new(OkSender));
        let transport = dispatcher.transport();
        let call_id = 0x5151;
        let mut stream = transport
            .send(
                0xB,
                MeshDbRequest::Execute {
                    call_id,
                    plan: atomic_plan(OperatorPlan::LatestRead { origin: 0xAA }),
                    options: ExecuteOptions::default(),
                },
            )
            .await
            .unwrap_or_else(|_| panic!("send registers"));
        let route = |batch: ResultBatch| {
            let bytes = MeshDbFrame::Response(MeshDbResponse::Batch { call_id, batch })
                .encode()
                .unwrap();
            dispatcher.try_route(0xB, &bytes)
        };
        for _ in 0..MESHDB_RESPONSE_INBOX_CAPACITY {
            route(ResultBatch::chunk(Vec::new())).unwrap();
        }
        // The inbox is full: this batch is dropped.
        assert!(matches!(
            route(ResultBatch::chunk(Vec::new())),
            Err(MeshDbRouteError::InboxFull(_))
        ));
        // The consumer catches up a little, and the final batch arrives.
        assert!(stream.next().await.is_some());
        let _ = route(ResultBatch::last(Vec::new()));
        let mut rest = Vec::new();
        while let Some(response) = stream.next().await {
            rest.push(response);
        }
        assert!(
            matches!(rest.last(), Some(MeshDbResponse::Error { .. })),
            "a call missing a batch must end in an error, not a final batch"
        );
        assert!(!rest
            .iter()
            .any(|r| matches!(r, MeshDbResponse::Batch { batch, .. } if batch.r#final)));
    }

    // MDB-02 review follow-up: a server-side executor error names node 0
    // (the server does not know its id); the caller names the peer.
    #[tokio::test]
    async fn an_executor_error_names_the_peer_that_answered() {
        use futures::StreamExt;
        let dispatcher = MeshDbWireDispatcher::new(Arc::new(OkSender));
        let transport = dispatcher.transport();
        let call_id = 0x5252;
        let mut stream = transport
            .send(
                0xB,
                MeshDbRequest::Execute {
                    call_id,
                    plan: atomic_plan(OperatorPlan::LatestRead { origin: 0xAA }),
                    options: ExecuteOptions::default(),
                },
            )
            .await
            .unwrap_or_else(|_| panic!("send registers"));
        let bytes = MeshDbFrame::Response(MeshDbResponse::Error {
            call_id,
            error: MeshError::ExecutorError {
                node: 0,
                detail: "row too large".into(),
            },
        })
        .encode()
        .unwrap();
        dispatcher.try_route(0xB, &bytes).unwrap();
        match stream.next().await {
            Some(MeshDbResponse::Error {
                error: MeshError::ExecutorError { node, .. },
                ..
            }) => assert_eq!(node, 0xB),
            other => panic!("expected an executor error, got {other:?}"),
        }
    }
}
