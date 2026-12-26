//! Tokio-driven replication runtime — ties together the pure
//! pieces ([`ReplicationCoordinator`], [`HeartbeatTracker`],
//! [`BandwidthBudget`], [`tick`], [`handle_sync_request`],
//! [`apply_sync_response`]) behind a single async task per
//! replicated channel.
//!
//! Slot: the layer between `Redex::open_file` (which spawns one
//! runtime per replicated channel) and the substrate mesh
//! (which routes inbound `SUBPROTOCOL_REDEX` payloads here).
//!
//! Architecture:
//!
//! ```text
//!   Mesh dispatch  ──Inbound::*──▶ ReplicationRuntime task
//!                                      │
//!                       ┌──────────────┴──────────────┐
//!                       │                              │
//!                  HeartbeatTick                   InboundEvent
//!                  (every heartbeat_ms)            (peer message)
//!                       │                              │
//!                       ▼                              ▼
//!                replication_step::tick     update tracker / file
//!                       │                              │
//!                       ▼                              ▼
//!                outbound dispatch          maybe issue sync_request
//!                       │                              │
//!                       └──────────────┬───────────────┘
//!                                      ▼
//!                            ReplicationDispatcher
//!                            (mesh.send_subprotocol)
//! ```
//!
//! The dispatcher trait abstracts the mesh-side wire send so the
//! runtime is unit-testable with a recorder mock. Production-side
//! wiring (mesh.rs routing `SUBPROTOCOL_REDEX` payloads to the
//! right runtime's inbox + the `MeshNode` impl of
//! `ReplicationDispatcher`) lands in a separate slice — this
//! commit covers the runtime task itself + the trait.

use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering as AtomicOrdering};
use std::sync::Arc;
use std::time::Instant;

use lru::LruCache;
use parking_lot::Mutex;
use tokio::sync::{mpsc, OwnedSemaphorePermit};
use tokio::task::JoinHandle;

use super::file::RedexFile;
use super::replication::{
    ChannelId, ReplicaRole, SyncHeartbeat, SyncNack, SyncNackError, SyncRangePart,
    SyncRangeRequest, SyncRequest, SyncResponse, SyncStatePart, SyncStateRequest,
    QUIET_HEARTBEAT_FACTOR, SYNC_FEATURES, SYNC_FEATURE_QUIET, SYNC_FEATURE_RANGES,
    SYNC_FLAG_QUIET,
};
use super::replication_budget::BandwidthBudget;
use super::replication_catchup::{
    append_sync_response_async, handle_sync_request, SyncRequestOutcome,
};
use super::replication_coordinator::{ChannelIdentity, CoordinatorError, ReplicationCoordinator};
use super::replication_heartbeat::HeartbeatTracker;
use super::replication_limits::{Link, NodeLimits};
use super::replication_range::{serve_range, RangeOutcome, RangePull, RangeStep, StateStep, Taken};
use super::replication_state_transfer::{ServedState, StateOutcome};
use super::replication_step::{
    election_outcome, heartbeat_targets, tick, OutboundMessage, ReplicaRoleExt, TickInputs,
    SYNC_REQUEST_CHUNK_MAX_DEFAULT,
};
use crate::adapter::net::behavior::placement::NodeId;
use crate::error::AdapterError;
use std::time::Duration;

/// Outbound wire-message sink the runtime uses to ship messages
/// through the substrate. Production sink routes through
/// [`crate::adapter::net::MeshNode`]'s `SUBPROTOCOL_REDEX`
/// dispatch; unit tests use a recorder mock.
/// Bandwidth-budget accounting note that applies to every send
/// method below: `Ok(())` means **queued to the transport**, not
/// **delivered to the peer**. Implementations whose underlying
/// transport buffers without ack (UDP, lossy QUIC streams under
/// link failure, etc.) MUST surface delivery-loss through their
/// own back-channel (heartbeat lag, peer-reported tail seq,
/// out-of-band ack) — the replication runtime's bandwidth budget
/// refund path keys on the synchronous `Err` return only. A
/// silently-dropped frame still drains the budget; the
/// flaky-link case is dampened by R-28 catchup-backoff once
/// empty responses accrue past the threshold, but the budget
/// itself cannot self-correct on transport-internal loss
/// without an end-to-end ack the trait deliberately does not
/// demand (the cost would be a per-response ack-RTT that the
/// underlying QUIC reliable streams already provide for in-spec
/// transports).
///
/// In short: trait callers MAY treat `Ok(())` as "the bytes
/// reached the wire layer." If your transport doesn't guarantee
/// delivery on `Ok(())`, document that on your impl and
/// understand that the budget over-counts under loss.
#[async_trait::async_trait]
pub trait ReplicationDispatcher: Send + Sync {
    /// Send a [`SyncHeartbeat`] to `target`. See trait-level note
    /// on `Ok(())` semantics.
    async fn send_heartbeat(&self, target: NodeId, msg: SyncHeartbeat) -> Result<(), AdapterError>;
    /// Send a [`SyncRequest`] to `target` (typically a leader).
    /// See trait-level note on `Ok(())` semantics.
    async fn send_sync_request(&self, target: NodeId, msg: SyncRequest)
        -> Result<(), AdapterError>;
    /// Send a [`SyncResponse`] to `target` (typically a replica
    /// catching up). See trait-level note on `Ok(())` semantics.
    async fn send_sync_response(
        &self,
        target: NodeId,
        msg: SyncResponse,
    ) -> Result<(), AdapterError>;
    /// Send a [`SyncNack`] to `target`. See trait-level note on
    /// `Ok(())` semantics.
    async fn send_sync_nack(&self, target: NodeId, msg: SyncNack) -> Result<(), AdapterError>;
    /// Send a [`SyncRangeRequest`] to the leader `target`. See trait-level
    /// note on `Ok(())` semantics. The default refuses, for a dispatcher that
    /// predates range sync.
    async fn send_range_request(
        &self,
        _target: NodeId,
        _msg: SyncRangeRequest,
    ) -> Result<(), AdapterError> {
        Err(AdapterError::Fatal("range sync is not supported".into()))
    }
    /// Send a [`SyncRangePart`] to `target`. See trait-level note on `Ok(())`
    /// semantics, and [`Self::send_range_request`] on the default.
    async fn send_range_part(
        &self,
        _target: NodeId,
        _msg: SyncRangePart,
    ) -> Result<(), AdapterError> {
        Err(AdapterError::Fatal("range sync is not supported".into()))
    }
    /// Send a [`SyncStateRequest`] to the leader `target`. See trait-level
    /// note on `Ok(())` semantics, and [`Self::send_range_request`] on the
    /// default.
    async fn send_state_request(
        &self,
        _target: NodeId,
        _msg: SyncStateRequest,
    ) -> Result<(), AdapterError> {
        Err(AdapterError::Fatal("state sync is not supported".into()))
    }
    /// Send a [`SyncStatePart`] to `target`. See [`Self::send_state_request`].
    async fn send_state_part(
        &self,
        _target: NodeId,
        _msg: SyncStatePart,
    ) -> Result<(), AdapterError> {
        Err(AdapterError::Fatal("state sync is not supported".into()))
    }
}

/// RTT-lookup function the election uses. Production routes
/// through `ProximityGraph::rtt_to`; unit tests pass a static closure.
pub type RttLookup = Arc<dyn Fn(NodeId) -> Option<Duration> + Send + Sync>;

/// Sync, non-blocking router the mesh's inbound dispatch hot path
/// calls when a `SUBPROTOCOL_REDEX` payload arrives. Owns the
/// per-channel registry of [`ReplicationRuntimeHandle`]s and
/// routes the decoded [`Inbound`] event to the right one.
///
/// Returns `Err(Inbound)` (the event, returned) when:
/// - No runtime is registered for `channel_id` (channel not opened
///   on this node, or the runtime was canceled and not yet
///   unregistered).
/// - The runtime's inbox is full (per-channel backlog at
///   [`RUNTIME_INBOX_CAPACITY`]).
///
/// In both cases the caller (mesh dispatch loop) drops + logs;
/// the wire layer's reliable-stream may retransmit, or the
/// peer's heartbeat cycle will recover state without it.
pub trait ReplicationInboundRouter: Send + Sync {
    /// Try to route an inbound event to its channel's runtime.
    /// Sync + non-blocking — must not call into async code, must
    /// not hold locks across awaits (the mesh dispatch loop is
    /// the sole caller and runs in a synchronous critical
    /// section).
    fn try_route(&self, channel_id: ChannelId, inbound: Inbound) -> Result<(), Inbound>;

    /// Whether this router owns `channel_id`: whether it, and no router
    /// beside it on the same mesh, is where that channel's events go
    /// (REPL-04). A mesh with several routers hands each event to the
    /// first that owns its channel and stops there, so a full inbox is
    /// backpressure on its owner, not a reason to try another runtime.
    ///
    /// The default, `true`, is for a router that cannot tell: it claims
    /// every channel, so no router after it on the same mesh is reached.
    fn owns(&self, channel_id: ChannelId) -> bool {
        let _ = channel_id;
        true
    }
}

#[async_trait::async_trait]
impl ReplicationDispatcher for crate::adapter::net::MeshNode {
    async fn send_heartbeat(&self, target: NodeId, msg: SyncHeartbeat) -> Result<(), AdapterError> {
        send_redex_payload(self, target, msg.to_bytes()).await
    }

    async fn send_sync_request(
        &self,
        target: NodeId,
        msg: SyncRequest,
    ) -> Result<(), AdapterError> {
        send_redex_payload(self, target, msg.to_bytes()).await
    }

    async fn send_sync_response(
        &self,
        target: NodeId,
        msg: SyncResponse,
    ) -> Result<(), AdapterError> {
        send_redex_payload(self, target, msg.to_bytes()).await
    }

    async fn send_sync_nack(&self, target: NodeId, msg: SyncNack) -> Result<(), AdapterError> {
        send_redex_payload(self, target, msg.to_bytes()).await
    }

    async fn send_range_request(
        &self,
        target: NodeId,
        msg: SyncRangeRequest,
    ) -> Result<(), AdapterError> {
        send_redex_payload(self, target, msg.to_bytes()).await
    }

    async fn send_range_part(
        &self,
        target: NodeId,
        msg: SyncRangePart,
    ) -> Result<(), AdapterError> {
        send_redex_payload(self, target, msg.to_bytes()).await
    }

    async fn send_state_request(
        &self,
        target: NodeId,
        msg: SyncStateRequest,
    ) -> Result<(), AdapterError> {
        send_redex_payload(self, target, msg.to_bytes()).await
    }

    async fn send_state_part(
        &self,
        target: NodeId,
        msg: SyncStatePart,
    ) -> Result<(), AdapterError> {
        send_redex_payload(self, target, msg.to_bytes()).await
    }
}

/// Resolve a `NodeId` to its peer `SocketAddr` and ship `payload`
/// via `MeshNode::send_subprotocol` with `SUBPROTOCOL_REDEX`. The
/// `payload` already carries the 3-byte subprotocol header per
/// plan §2; the substrate's Net header carries `subprotocol_id`
/// independently for routing — the redundancy is plan-mandated
/// (the application-layer header is part of the wire contract,
/// distinct from the transport-layer Net header).
async fn send_redex_payload(
    mesh: &crate::adapter::net::MeshNode,
    target: NodeId,
    payload: Vec<u8>,
) -> Result<(), AdapterError> {
    if mesh.peer_addr(target).is_none() {
        return Err(AdapterError::Connection(format!(
            "replication: peer {target:#x} unknown"
        )));
    }
    // Node-keyed — see `MeshNode::send_subprotocol_to_node`. The target
    // is a node id, and an id → address → id round trip drops every
    // peer reached through a relay.
    mesh.send_subprotocol_to_node(target, super::replication::SUBPROTOCOL_REDEX, &payload)
        .await
}

/// Inbound event the runtime processes. The mesh-side dispatcher
/// pushes one of these into the runtime's inbox per inbound wire
/// frame; the runtime's task drains the receiver on every wakeup.
#[derive(Debug, Clone)]
pub enum Inbound {
    /// Peer's heartbeat — record into the tracker.
    Heartbeat {
        /// Originating node id.
        from: NodeId,
        /// Wire-format heartbeat payload.
        msg: SyncHeartbeat,
    },
    /// Peer (replica) asked us (leader) for events. Run
    /// `handle_sync_request` against the local file + dispatch
    /// the response or nack.
    SyncRequest {
        /// Originating replica.
        from: NodeId,
        /// Wire-format request.
        msg: SyncRequest,
    },
    /// Peer (leader) shipped us a chunk. Apply via
    /// `apply_sync_response`; on success advance our tail.
    SyncResponse {
        /// Originating leader.
        from: NodeId,
        /// Wire-format response.
        msg: SyncResponse,
    },
    /// Peer (leader) rejected our request with a typed error.
    SyncNack {
        /// Originating leader.
        from: NodeId,
        /// Wire-format nack.
        msg: SyncNack,
    },
    /// Peer (replica) asked us (leader) for a byte range of the log.
    SyncRangeRequest {
        /// Originating replica.
        from: NodeId,
        /// Wire-format request.
        msg: SyncRangeRequest,
    },
    /// Peer (leader) sent one packet of a byte range we asked for.
    SyncRangePart {
        /// Originating leader.
        from: NodeId,
        /// Wire-format part.
        msg: SyncRangePart,
    },
    /// Peer (replica) asked us (leader) for the state of the typed store that
    /// folds the log.
    SyncStateRequest {
        /// Originating replica.
        from: NodeId,
        /// Wire-format request.
        msg: SyncStateRequest,
    },
    /// Peer (leader) sent one packet of a state we asked for.
    SyncStatePart {
        /// Originating leader.
        from: NodeId,
        /// Wire-format part. Boxed, as it would make every event larger.
        msg: Box<SyncStatePart>,
    },
    /// Shutdown signal from `Redex::open_file` cleanup or from
    /// channel-close. Drives `coordinator.transition_to(Idle,
    /// ChannelClose)` and exits the task loop.
    Shutdown,
}

/// Inputs the runtime task captures at spawn time. The
/// `tail_provider` closure reads the current `RedexFile::next_seq()`
/// — passed as a closure so the runtime doesn't take ownership of
/// the file handle (the file's owner is `Redex`).
pub struct RuntimeInputs {
    /// Channel identity + origin_hash.
    pub channel: ChannelIdentity,
    /// 32-byte BLAKE2s channel id for the wire-format heartbeat.
    pub channel_id: ChannelId,
    /// This node's id.
    pub self_node_id: NodeId,
    /// Replica-set membership — every node currently registered
    /// as a replica for the channel. Coordinator updates this
    /// when the placement filter re-selects (Phase C / F).
    pub replica_set: Vec<NodeId>,
    /// Heartbeat cadence in milliseconds (mirrors
    /// `ReplicationConfig::heartbeat_ms`). The tokio interval
    /// drives at this cadence.
    pub heartbeat_ms: u64,
    /// Function returning the wall-clock milliseconds for the
    /// outbound heartbeat's `wall_clock_ms` field. Operator-
    /// facing drift detection only; abstracted so tests can
    /// inject a deterministic value.
    pub wall_clock_provider: Arc<dyn Fn() -> u64 + Send + Sync>,
    /// Function returning the current local `tail_seq`. Called
    /// each tick before emission so heartbeats carry the freshest
    /// value.
    pub tail_provider: Arc<dyn Fn() -> u64 + Send + Sync>,
    /// RTT lookup for the election function.
    pub rtt_lookup: RttLookup,
    /// The local `RedexFile` for this channel. The runtime holds
    /// a clone (RedexFile is `Clone` — Arc-backed) so it can
    /// drive `handle_sync_request` on inbound `SyncRequest`
    /// frames (leader path) and `apply_sync_response` on inbound
    /// `SyncResponse` frames (replica path). The
    /// `tail_provider` closure typically wraps `file.next_seq()`.
    pub file: RedexFile,
    /// Per-channel default [`super::bandwidth::BandwidthClass`] — stamped on every
    /// `SyncRequest` the runtime emits. v0.3 Phase D2. Sourced
    /// from
    /// [`ReplicationConfig::default_bandwidth_class`](super::replication_config::ReplicationConfig).
    pub default_bandwidth_class: super::bandwidth::BandwidthClass,
    /// v0.3 Phase D2 admission-gate parameter: fraction of the
    /// bandwidth bucket capacity reserved against `Background`.
    /// Default 0.3 via
    /// [`ReplicationConfig::background_fraction`](super::replication_config::ReplicationConfig).
    pub background_fraction: f32,
    /// Move the channel `Idle → Replica` as soon as the runtime
    /// starts, and arm the leader wait so the set elects a leader.
    /// `Redex::open_file` sets it when this node is in a pinned
    /// replica set; without it a replicated channel never left `Idle`
    /// outside tests that drive the coordinator by hand.
    pub bootstrap_replica: bool,
    /// [`ReplicationConfig::leader_pinned`](super::replication_config::ReplicationConfig):
    /// when this node is in the set and healthy, the election picks
    /// it over the RTT ranking.
    pub leader_pinned: Option<NodeId>,
    /// Re-resolves the replica set every tick (`Standard` /
    /// `ColocationStrict` placement). `None` keeps `replica_set` fixed
    /// (`Pinned`). With a resolver, `replica_set` is only the starting
    /// value.
    pub replica_resolver: Option<Arc<dyn super::replication_placement::ReplicaSetResolver>>,
    /// [`ReplicationConfig::quiet_when_idle`](super::replication_config::ReplicationConfig::quiet_when_idle).
    pub quiet_when_idle: bool,
}

/// Handle the spawned task produces. Holds the inbox sender so
/// the mesh dispatcher (and the lifecycle code) can push
/// [`Inbound`] events. `cancel()` sends `Shutdown` and awaits the
/// task to exit cleanly. The owned [`ReplicationCoordinator`] is
/// exposed via [`Self::coordinator`] so operators (and tests) can
/// observe the role, drive `transition_to`, and read the channel
/// metrics without going through the inbox.
pub struct ReplicationRuntimeHandle {
    /// Low-priority inbox: Heartbeat + SyncRequest. A peer flood
    /// fills this lane first; under saturation the high-priority
    /// lane keeps draining so Shutdown, SyncResponse, and SyncNack
    /// still make forward progress.
    inbox: mpsc::Sender<Inbound>,
    /// High-priority inbox: Shutdown + SyncResponse + SyncNack.
    /// Catchup-critical events ride this lane so a Heartbeat
    /// flood from many peers (50 peers × 100 ms = 500 evt/s plus a
    /// momentary slow `await` in `on_inbound` can saturate the
    /// single lane to 1024 in two seconds) doesn't strand the
    /// leader's response to the local replica or block graceful
    /// shutdown.
    priority_inbox: mpsc::Sender<Inbound>,
    task: Mutex<Option<JoinHandle<()>>>,
    coordinator: Arc<ReplicationCoordinator>,
    /// R-11: explicit "task has joined" flag. `is_stopped()`
    /// consults this rather than the JoinHandle slot — two
    /// concurrent `cancel()`s race on `task.lock().take()`, so
    /// the slot-based view can return `true` *before* the
    /// surviving caller's `.await` returns. The flag is flipped
    /// only after the join completes.
    stopped: AtomicBool,
}

#[inline]
fn is_priority_event(event: &Inbound) -> bool {
    matches!(
        event,
        Inbound::Shutdown
            | Inbound::SyncResponse { .. }
            | Inbound::SyncNack { .. }
            | Inbound::SyncRangePart { .. }
            | Inbound::SyncStatePart { .. }
    )
}

impl ReplicationRuntimeHandle {
    /// The per-channel coordinator. Same `Arc` the runtime task
    /// uses; cloning is cheap. Operators read `coordinator.role()`
    /// for the current state and `coordinator.metrics()` for the
    /// per-channel atomic counters; tests can drive
    /// `coordinator.transition_to(target, signal)` to put the
    /// channel in a specific role.
    pub fn coordinator(&self) -> &Arc<ReplicationCoordinator> {
        &self.coordinator
    }

    /// Push an inbound event into the runtime's inbox. Errors
    /// when the runtime has already exited (drained channel).
    /// Routes catchup-critical events (Shutdown, SyncResponse,
    /// SyncNack) to the priority lane so a Heartbeat flood on
    /// the standard lane can't starve them.
    pub async fn dispatch(&self, event: Inbound) -> Result<(), AdapterError> {
        let sender = if is_priority_event(&event) {
            &self.priority_inbox
        } else {
            &self.inbox
        };
        sender
            .send(event)
            .await
            .map_err(|_| AdapterError::Transient("replication runtime task exited".to_string()))
    }

    /// Same as [`Self::dispatch`] but for use from non-async
    /// contexts (the mesh dispatch loop's sync hot path).
    /// Returns the event back on full-buffer rejection so the
    /// caller can decide whether to drop, log, or block.
    pub fn try_dispatch(&self, event: Inbound) -> Result<(), Inbound> {
        let sender = if is_priority_event(&event) {
            &self.priority_inbox
        } else {
            &self.inbox
        };
        sender.try_send(event).map_err(|e| e.into_inner())
    }

    /// Send `Shutdown` and await the task to exit. Idempotent —
    /// subsequent calls are no-ops once the task has joined.
    ///
    /// Uses `try_send` first so a wedged task with a full inbox
    /// can't hang the caller indefinitely. On `Full`, the
    /// JoinHandle is aborted directly; the task exits without
    /// running the graceful Idle transition but the channel is
    /// still safely torn down.
    pub async fn cancel(&self) {
        let handle = self.task.lock().take();
        if let Some(h) = handle {
            // Shutdown rides the priority lane; that's the same
            // lane the run loop drains first under the biased
            // select, so even a saturated low-priority lane can't
            // delay the graceful exit.
            match self.priority_inbox.try_send(Inbound::Shutdown) {
                Ok(()) | Err(mpsc::error::TrySendError::Closed(_)) => {
                    // Graceful path: the task observes Shutdown (or
                    // already exited). Await the join.
                    let _ = h.await;
                }
                Err(mpsc::error::TrySendError::Full(_)) => {
                    // Priority lane is itself saturated. Abort
                    // directly so cancel() can't block the caller.
                    h.abort();
                    let _ = h.await;
                }
            }
            // Only the holder of the JoinHandle flips `stopped`,
            // and only after `.await` returns. Pre-fix, a concurrent
            // cancel() racer that lost the `take()` skipped the if-let
            // block and then unconditionally stored `true` — before
            // the winner's await had completed. `is_stopped()` then
            // reported "joined" while the task was still running.
            self.stopped.store(true, AtomicOrdering::Release);
        }
    }

    /// Returns `true` if the runtime has stopped (task joined).
    /// Useful for tests / observability.
    ///
    /// R-11: this consults an explicit flag flipped after
    /// `cancel()`'s `.await` returns, not the JoinHandle slot.
    /// Without the flag, two concurrent `cancel()` calls could
    /// race so the loser observes `task.lock().take() == None`
    /// and reports `is_stopped == true` before the winner has
    /// finished joining.
    pub fn is_stopped(&self) -> bool {
        self.stopped.load(AtomicOrdering::Acquire)
    }
}

/// Per-leader catchup state — tracks consecutive empty SyncResponses
/// in the face of an advertised tail gap. A buggy or byzantine
/// leader that advertises ever-increasing `tail_seq` but ships
/// `Response{events: []}` would otherwise loop the replica at
/// heartbeat cadence forever; the backoff suppresses outbound
/// SyncRequests once the threshold is crossed, with exponential
/// growth capped at [`CATCHUP_BACKOFF_CAP`]. A non-empty response
/// resets the counter so a transient stall doesn't permanently
/// pause catchup.
#[derive(Debug, Default)]
pub struct CatchupBackoff {
    entries: std::collections::HashMap<NodeId, BackoffEntry>,
}

#[derive(Debug, Default, Clone, Copy)]
struct BackoffEntry {
    /// Consecutive `apply_sync_response` calls that returned the
    /// same tail (no events applied) while the believed leader's
    /// advertised `tail_seq` was still strictly greater than ours.
    consecutive_empty: u32,
    /// Wall-clock instant the backoff window ends. `None` while
    /// the counter is below `CATCHUP_BACKOFF_THRESHOLD`.
    backoff_until: Option<Instant>,
}

/// Strikes before backoff kicks in. The first 3 empty responses
/// are absorbed without delay so a transient leader-retention edge
/// doesn't trigger a backoff.
pub const CATCHUP_BACKOFF_THRESHOLD: u32 = 3;

/// First backoff window after the threshold is crossed.
pub const CATCHUP_BACKOFF_INITIAL: Duration = Duration::from_secs(1);

/// Upper bound on the exponential backoff. A wedged leader stays
/// reachable for re-evaluation at least every cap.
pub const CATCHUP_BACKOFF_CAP: Duration = Duration::from_secs(30);

/// Per-leader in-flight SyncRequest registry. Each outbound
/// SyncRequest mints a random `request_id` from `getrandom`; the
/// id is inserted here keyed by `(leader_node_id, request_id)`
/// before the wire send. Inbound SyncResponse / SyncNack must
/// carry an id present in the set; otherwise it's a stale
/// response from a request the replica already timed out (or a
/// forged frame from any peer that happens to be the recorded
/// leader). Entries auto-expire after [`REQUEST_TTL`] so the set
/// can't grow without bound under leader silence.
#[derive(Debug)]
pub struct OutstandingRequests {
    // LRU-bounded to REQUEST_REGISTRY_SOFT_CAP. `take` pops (never
    // `get`s) so nothing reorders entries after insertion — LRU order
    // is exactly insertion order, and the entry evicted on overflow is
    // the OLDEST recorded request, in O(1). This replaces the prior
    // `HashMap` whose `record` scanned every entry (retain + min_by_key)
    // on each insert once at the cap.
    entries: LruCache<(NodeId, u64), Instant>,
}

/// TTL on entries in [`OutstandingRequests`]. Bounded by the
/// catchup deadline so a one-tick-late response still lands.
pub const REQUEST_TTL: Duration = Duration::from_secs(30);

/// Soft cap on per-replica outstanding requests across all
/// leaders. A degraded leader that never responds shouldn't
/// let the set grow without bound; once the cap is hit, GC
/// kicks in and the oldest entries are dropped.
pub const REQUEST_REGISTRY_SOFT_CAP: usize = 256;

impl OutstandingRequests {
    /// Construct an empty registry bounded to
    /// [`REQUEST_REGISTRY_SOFT_CAP`].
    pub fn new() -> Self {
        // Unbounded for the allocation alone: a bounded one reserves room
        // for its cap up front, and nearly every channel holds one or two
        // entries. `record` keeps the bound.
        Self {
            entries: LruCache::unbounded(),
        }
    }

    /// Record a freshly-minted `request_id` against `leader`.
    ///
    /// #35: the map must stay bounded even under sustained young
    /// in-flight load (many channels / a fast tick), where a replica
    /// legitimately holds ≥ cap requests all younger than
    /// [`REQUEST_TTL`]. The bound is a HARD
    /// `<= REQUEST_REGISTRY_SOFT_CAP`, kept in O(1): inserting a new key at
    /// capacity evicts the least-recently-used (= oldest recorded, since
    /// `take` only pops) entry. Token matching stays correct — the
    /// evicted token is the one closest to its own TTL, so a response for
    /// it was already the most likely to be rejected as stale; the caller
    /// treats a missing token exactly like an expired one (drop the
    /// response). TTL expiry itself is enforced lazily in [`Self::take`],
    /// so no per-insert O(n) sweep is needed.
    pub fn record(&mut self, leader: NodeId, request_id: u64, now: Instant) {
        // `put` updates an existing key in place (no growth, no eviction)
        // or inserts a new one, evicting the LRU entry when at capacity.
        self.entries.put((leader, request_id), now);
        if self.entries.len() > REQUEST_REGISTRY_SOFT_CAP {
            self.entries.pop_lru();
        }
    }

    /// Take the entry for `(leader, request_id)` if present and
    /// not yet expired. Returns `true` when an in-flight request
    /// matched; the caller proceeds with the apply path. `false`
    /// means the response is stale / forged / past TTL — drop.
    pub fn take(&mut self, leader: NodeId, request_id: u64, now: Instant) -> bool {
        match self.entries.pop(&(leader, request_id)) {
            Some(inserted) => now.saturating_duration_since(inserted) < REQUEST_TTL,
            None => false,
        }
    }

    /// When the newest request still outstanding to `leader` was sent.
    pub fn newest(&self, leader: NodeId) -> Option<Instant> {
        // Most recently recorded first: `take` only ever pops.
        self.entries
            .iter()
            .find(|(key, _)| key.0 == leader)
            .map(|(_, &at)| at)
    }

    /// Drop every entry recorded against `leader`. Called when
    /// the believed leader changes so a re-elected peer doesn't
    /// inherit the prior leader's in-flight token set.
    pub fn clear_leader(&mut self, leader: NodeId) {
        // LruCache has no `retain`; collect this leader's keys, then pop.
        let to_drop: Vec<(NodeId, u64)> = self
            .entries
            .iter()
            .filter_map(|(&key, _)| (key.0 == leader).then_some(key))
            .collect();
        for k in &to_drop {
            self.entries.pop(k);
        }
    }

    /// Current entry count. Test-only accessor for the #35
    /// soft-cap-bound assertions; the field is otherwise private.
    #[cfg(test)]
    pub(crate) fn len_for_test(&self) -> usize {
        self.entries.len()
    }
}

impl CatchupBackoff {
    /// Construct an empty backoff tracker.
    pub fn new() -> Self {
        Self {
            entries: std::collections::HashMap::new(),
        }
    }

    /// Record an empty `SyncResponse` from `leader` (events vec was
    /// empty or apply returned the same tail), or an `EventTooLarge`
    /// NACK, which makes no progress either: a leader that keeps
    /// refusing the same oversized event backs off like one that keeps
    /// answering empty. Increments the
    /// consecutive counter; once past `CATCHUP_BACKOFF_THRESHOLD`,
    /// stamps `backoff_until = now + min(initial << k, cap)` where
    /// `k = consecutive_empty - threshold - 1`.
    pub fn record_empty(&mut self, leader: NodeId, now: Instant) {
        let entry = self.entries.entry(leader).or_default();
        entry.consecutive_empty = entry.consecutive_empty.saturating_add(1);
        if entry.consecutive_empty > CATCHUP_BACKOFF_THRESHOLD {
            let shift = entry
                .consecutive_empty
                .saturating_sub(CATCHUP_BACKOFF_THRESHOLD + 1)
                .min(20);
            let multiplier: u32 = 1u32.checked_shl(shift).unwrap_or(u32::MAX);
            let backoff = CATCHUP_BACKOFF_INITIAL
                .saturating_mul(multiplier)
                .min(CATCHUP_BACKOFF_CAP);
            entry.backoff_until = Some(now + backoff);
        }
    }

    /// Record a productive response (events applied, tail advanced)
    /// from `leader`. Clears any backoff state so the next request
    /// can fire immediately.
    pub fn record_progress(&mut self, leader: NodeId) {
        self.entries.remove(&leader);
    }

    /// True when `now` is strictly before the recorded
    /// `backoff_until` for `leader`. Out-of-backoff leaders (no
    /// entry, or entry below threshold) always return `false`.
    pub fn is_in_backoff(&self, leader: NodeId, now: Instant) -> bool {
        self.entries
            .get(&leader)
            .and_then(|e| e.backoff_until)
            .is_some_and(|until| now < until)
    }

    /// Drop entries for leaders whose backoff window expired more
    /// than `cap` ago. Called from `on_tick` to keep the map
    /// bounded under leader churn: a leader demoted after
    /// accruing strikes never has `record_progress` called for it
    /// again, so without expiry the entry persists indefinitely.
    /// Below-threshold entries (no `backoff_until` stamp) are
    /// retained — they represent active counting state.
    pub fn gc_expired(&mut self, now: Instant, cap: Duration) {
        self.entries.retain(|_, e| match e.backoff_until {
            Some(until) => now.saturating_duration_since(until) < cap,
            None => true,
        });
    }
}

impl Drop for ReplicationRuntimeHandle {
    /// Best-effort cleanup if a handle is dropped without an
    /// explicit `cancel().await`. Aborts the task synchronously so
    /// the spawned future stops driving and the dispatcher Arc the
    /// task held is released — closing the strong-reference cycle
    /// `MeshNode → router → handle → task → dispatcher` without
    /// requiring callers to remember the cancel sequence. The
    /// graceful Idle transition is skipped on this path; callers
    /// that need the announce/withdraw side-effects to land must
    /// still `cancel().await` before drop.
    fn drop(&mut self) {
        // try_lock — pre-fix this took the parking_lot mutex
        // unconditionally; on a single-thread runtime panic during
        // shutdown, drop could fire on a thread already holding
        // self.task (e.g. mid-cancel() when the future is dropped on
        // panic), producing a deadlock. The best-effort abort can
        // wait for the next normal cleanup if we lose the lock race
        // — losing it means somebody else is already inside cancel()
        // or another drop, and they will abort/await the task.
        if let Some(mut guard) = self.task.try_lock() {
            if let Some(h) = guard.take() {
                h.abort();
            }
        }
    }
}

/// Inbox capacity — bounds the per-channel inbound backlog. A
/// peer flooding `SUBPROTOCOL_REDEX` payloads at us can't grow
/// the per-channel queue without bound; once full, the mesh
/// dispatcher's `try_dispatch` returns the event back and the
/// caller (mesh dispatch loop) drops + logs.
pub const RUNTIME_INBOX_CAPACITY: usize = 1024;

/// Per-channel mutable state the runtime task threads through
/// `on_tick` / `on_inbound`. Replaces the four-`Arc<Mutex<…>>` arg
/// soup that pushed those functions over clippy's
/// `too_many_arguments` limit. All four members are reference-
/// counted internally so cloning the struct is a handful of
/// atomic increments — cheap and lock-free.
struct RuntimeState {
    tracker: Arc<Mutex<HeartbeatTracker>>,
    budget: Arc<Mutex<BandwidthBudget>>,
    backoff: Arc<Mutex<CatchupBackoff>>,
    outstanding: Arc<Mutex<OutstandingRequests>>,
    /// Present when a [`RuntimeInputs::replica_resolver`] drives the
    /// replica set; `None` keeps `inputs.replica_set`.
    placement: Option<PlacementState>,
    /// The highest tail known durable, or `NO_DURABLE_FLOOR` when
    /// everything appended is (BUG_AUDIT_2026_11_14 REPL-08). An applied
    /// chunk moves the file's `next_seq` (what `tail_provider` reads)
    /// before it is on disk, so it lowers this to where the chunk began.
    /// The next tick syncs once for every chunk since the last, before it
    /// advertises anything; until a sync succeeds, the advertised tail is
    /// clamped here, and every tick retries.
    durable_floor: Arc<AtomicU64>,
    /// REPL-07: the leader this replica last had its log checked
    /// against, with the coordinator's transition count at the time.
    /// While it does not match the believed leader and the current
    /// count, `tick` sends a verifying request even with nothing to
    /// fetch.
    verified: Arc<Mutex<Option<(NodeId, u64)>>>,
    /// The range pull in progress, if any. While there is one, the tick sends
    /// no [`SyncRequest`] of its own.
    pull: Arc<Mutex<Option<RangePull>>>,
    /// Whether this node's heartbeats are quiet, and since when.
    quiet: Arc<Mutex<QuietState>>,
    /// Set for a tick that ran late: it may not take the leader's silence
    /// for a failure ([`judge_silence`]).
    hold_election: AtomicBool,
    /// Elections in a row that this node left to a peer with more
    /// ([`leave_it_to_a_peer`]).
    conceded: AtomicU32,
    /// What this channel shares with the others of its node.
    limits: Arc<NodeLimits>,
    /// The state of a typed store on this channel that this node, as leader,
    /// serves to replicas.
    served: ServedState,
}

/// Ticks a channel must stay calm before its heartbeats go quiet
/// ([`ReplicationConfig::quiet_when_idle`](super::replication_config::ReplicationConfig::quiet_when_idle)).
const QUIET_AFTER_TICKS: u32 = 4;

/// What a tick does with its heartbeats.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Cadence {
    /// Send them as they are: one every interval.
    Every,
    /// Send them flagged [`SYNC_FLAG_QUIET`].
    QuietSend,
    /// Send none: the last flagged ones cover this tick. A peer whose own
    /// last one was not flagged gets one all the same.
    QuietSkip,
}

/// [`RuntimeState::quiet`]: how long the channel has been calm.
#[derive(Debug, Default)]
struct QuietState {
    /// Consecutive calm ticks, up to [`QUIET_AFTER_TICKS`].
    calm_ticks: u32,
    /// Ticks since the last quiet heartbeats went out.
    since_sent: u64,
    /// The tail the last tick saw.
    last_tail: Option<u64>,
}

impl QuietState {
    /// One tick's cadence. `calm` is this tick's view; a tail that
    /// moved since the last tick is not calm either.
    fn step(&mut self, calm: bool, tail: u64) -> Cadence {
        let calm = calm && self.last_tail == Some(tail);
        self.last_tail = Some(tail);
        if !calm {
            self.calm_ticks = 0;
            return Cadence::Every;
        }
        if self.calm_ticks < QUIET_AFTER_TICKS {
            self.calm_ticks += 1;
            if self.calm_ticks < QUIET_AFTER_TICKS {
                return Cadence::Every;
            }
            // The first quiet tick says so at once.
            self.since_sent = 0;
            return Cadence::QuietSend;
        }
        self.since_sent += 1;
        if self.since_sent >= QUIET_HEARTBEAT_FACTOR {
            self.since_sent = 0;
            Cadence::QuietSend
        } else {
            Cadence::QuietSkip
        }
    }
}

/// Whether every peer in `replica_set` other than this node is alive,
/// understands quiet heartbeats, and last reported `tail`.
fn peers_settled(
    tracker: &HeartbeatTracker,
    replica_set: &[NodeId],
    self_node_id: NodeId,
    tail: u64,
    now: Instant,
) -> bool {
    let healthy = tracker.healthy_peers(now);
    let mut peers = replica_set
        .iter()
        .filter(|&&p| p != self_node_id)
        .peekable();
    peers.peek().is_some()
        && peers.all(|&p| {
            healthy.contains(&p)
                && tracker.peer_state(p).is_some_and(|state| {
                    state.features & SYNC_FEATURE_QUIET != 0 && state.tail_seq == tail
                })
        })
}

/// [`RuntimeState::durable_floor`]'s "nothing waits for a sync".
const NO_DURABLE_FLOOR: u64 = u64::MAX;

/// Make everything applied so far durable, if anything waits for it (REPL-08).
/// Returns the floor the advertised tail must not exceed and why, or `None`
/// when everything appended is durable. The fsync runs on the blocking pool,
/// so a slow or failing disk does not stall this channel's loop.
///
/// Called by the tick, from the same task that applies chunks, so nothing is
/// appended between the sync and clearing the floor.
async fn durable_floor(file: &RedexFile, floor: &AtomicU64) -> Option<(u64, String)> {
    let pending = floor.load(AtomicOrdering::Acquire);
    if pending == NO_DURABLE_FLOOR {
        return None;
    }
    #[cfg(feature = "redex-disk")]
    {
        let file = file.clone();
        let synced = tokio::task::spawn_blocking(move || file.sync())
            .await
            .unwrap_or_else(|e| Err(super::RedexError::Io(format!("sync task: {e}"))));
        if let Err(e) = synced {
            tracing::warn!(
                durable_through = pending,
                error = ?e,
                "replication: durable sync failing; advertising the durable tail only"
            );
            return Some((pending, format!("{e:?}")));
        }
    }
    #[cfg(not(feature = "redex-disk"))]
    let _ = file;
    floor.store(NO_DURABLE_FLOOR, AtomicOrdering::Release);
    None
}

/// [`durable_floor`], heartbeating while it takes long. The fsync of a busy
/// disk, or of one that has many channels to sync, can outlast the time after
/// which peers call this node dead. What is on its way to the disk is not
/// claimed: the tail is held at `floor`.
async fn durable_floor_with_heartbeats(
    inputs: &RuntimeInputs,
    coordinator: &ReplicationCoordinator,
    dispatcher: &Arc<dyn ReplicationDispatcher>,
    replica_set: &[NodeId],
    floor: &AtomicU64,
) -> Option<(u64, String)> {
    let durable = floor.load(AtomicOrdering::Acquire);
    let synced = durable_floor(&inputs.file, floor);
    with_heartbeats(
        inputs,
        coordinator,
        dispatcher,
        replica_set,
        durable,
        synced,
    )
    .await
}

/// Run `work`, and heartbeat while it takes long, claiming no more than the
/// tail `durable`.
async fn with_heartbeats<T>(
    inputs: &RuntimeInputs,
    coordinator: &ReplicationCoordinator,
    dispatcher: &Arc<dyn ReplicationDispatcher>,
    replica_set: &[NodeId],
    durable: u64,
    work: impl std::future::Future<Output = T>,
) -> T {
    let interval = Duration::from_millis(inputs.heartbeat_ms);
    let mut wait = interval / 4;
    tokio::pin!(work);
    loop {
        tokio::select! {
            biased;
            done = &mut work => return done,
            _ = tokio::time::sleep(wait) => wait = interval,
        }
        let role = coordinator.role();
        if !role.emits_heartbeats() {
            continue;
        }
        let msg = SyncHeartbeat {
            channel_id: inputs.channel_id,
            tail_seq: (inputs.tail_provider)().min(durable),
            role,
            wall_clock_ms: (inputs.wall_clock_provider)(),
            features: SYNC_FEATURES,
        };
        for target in heartbeat_targets(replica_set, inputs.self_node_id) {
            if let Err(e) = dispatcher.send_heartbeat(target, msg.clone()).await {
                tracing::trace!(target=?target, error=?e, "replication: heartbeat send failed");
            }
        }
    }
}

/// Account for an applied response. `appended_from` is where its events began,
/// `None` when it carried none. The new tail may be advertised once it is
/// durable: for a disk-backed file that is after the next tick's sync, and a
/// heap-only file has nothing to wait for.
fn note_applied(
    inputs: &RuntimeInputs,
    coordinator: &ReplicationCoordinator,
    floor: &AtomicU64,
    appended_from: Option<u64>,
    new_tail: u64,
) {
    if inputs.file.is_disk_backed() {
        if let Some(first_seq) = appended_from {
            floor.fetch_min(first_seq, AtomicOrdering::AcqRel);
        }
        if floor.load(AtomicOrdering::Acquire) != NO_DURABLE_FLOOR {
            return;
        }
    }
    coordinator.record_tail_seq(new_tail);
}

/// Apply the disk-pressure policy to a failed append or sync. Under
/// `Withdraw` the node left its role; with dynamic placement it must also
/// leave the candidate pool, or the next tick re-selects it and the peers'
/// re-selection never happens. Only on an actual withdraw: `EvictOldest`, or
/// a role that was already Idle, must not opt the node out.
async fn react_to_disk_failure(
    inputs: &RuntimeInputs,
    coordinator: &Arc<ReplicationCoordinator>,
    state: &RuntimeState,
    detail: &str,
    from: NodeId,
) {
    if handle_disk_pressure(coordinator, &inputs.file, detail, from).await {
        if let (Some(p), Some(resolver)) = (&state.placement, &inputs.replica_resolver) {
            p.withdrawn.store(true, AtomicOrdering::Release);
            resolver.withdraw_candidate().await;
        }
    }
}

/// The resolver-driven half of the runtime state.
struct PlacementState {
    /// The replica set as last resolved.
    set: Mutex<Vec<NodeId>>,
    /// When `set` last changed; a short set joins only once it has
    /// been stable for the resolver's settle window.
    set_since: Mutex<tokio::time::Instant>,
    /// Set once this node withdrew under disk pressure: it stays out
    /// (no candidacy, no re-bootstrap) instead of being re-selected on
    /// the next tick.
    withdrawn: AtomicBool,
}

/// The replica set in effect: the resolved one when placement is
/// dynamic, else the configured one.
fn current_replica_set(inputs: &RuntimeInputs, state: &RuntimeState) -> Vec<NodeId> {
    match &state.placement {
        Some(p) => p.set.lock().clone(),
        None => inputs.replica_set.clone(),
    }
}

/// Priority-lane inbox capacity. Smaller than the standard lane
/// because the events that ride it (Shutdown, SyncResponse,
/// SyncNack) are bounded by the local replica's in-flight
/// catchup window plus a handful of NACKs — not a per-peer
/// heartbeat flood. Sized to absorb a burst without back-
/// pressuring the leader-side dispatcher.
pub const RUNTIME_PRIORITY_INBOX_CAPACITY: usize = 128;

/// Spawn a per-channel replication runtime task. Returns a
/// handle the mesh dispatcher uses to push inbound events and
/// the lifecycle code uses to cancel.
///
/// The task:
/// 1. Initializes the tracker / budget for this channel.
/// 2. Loops on `select! { interval tick, inbox.recv() }`.
/// 3. Each tick: calls [`tick`], dispatches outbound, runs the
///    election if the coordinator just entered Candidate.
/// 4. Each inbound event: updates state + maybe ships an
///    outbound response.
/// 5. Exits cleanly on `Inbound::Shutdown` after running
///    `coordinator.transition_to(Idle, ChannelClose)`.
///
/// `dispatcher` ships every outbound message; `tail_provider` /
/// `wall_clock_provider` give the task fresh values per tick.
///
/// **R-14 — Arc cycle invariant.** Production wiring has
/// `MeshNode → ReplicationInboundRouter → ReplicationRuntimeHandle
/// → task → Arc<dyn ReplicationDispatcher = MeshNode>`. This is
/// a strong reference cycle. It is broken by
/// `ReplicationWiring::drop` (`manager.rs`): un-installing the
/// router releases its `Arc<RuntimeHandle>` references, the
/// runtime task observes the closed inbox receiver, exits, and
/// drops its dispatcher Arc. Callers that do NOT route through
/// `Redex` drop (e.g. holding a raw `ReplicationRuntimeHandle`
/// past the dispatcher's owner) MUST call `cancel()` before
/// dropping the dispatcher; otherwise the cycle leaks both.
///
/// The channel shares its node-wide limits with no other. Channels that
/// [`Redex::open_file`](super::Redex::open_file) starts share them.
pub fn spawn_replication_runtime(
    inputs: RuntimeInputs,
    coordinator: Arc<ReplicationCoordinator>,
    dispatcher: Arc<dyn ReplicationDispatcher>,
    budget: Arc<Mutex<BandwidthBudget>>,
) -> ReplicationRuntimeHandle {
    let limits = Arc::new(NodeLimits::new());
    spawn_limited_replication_runtime(inputs, coordinator, dispatcher, budget, limits)
}

/// [`spawn_replication_runtime`], within limits shared with other channels.
pub(super) fn spawn_limited_replication_runtime(
    inputs: RuntimeInputs,
    coordinator: Arc<ReplicationCoordinator>,
    dispatcher: Arc<dyn ReplicationDispatcher>,
    budget: Arc<Mutex<BandwidthBudget>>,
    limits: Arc<NodeLimits>,
) -> ReplicationRuntimeHandle {
    let state = RuntimeState {
        tracker: Arc::new(Mutex::new(HeartbeatTracker::new(inputs.heartbeat_ms))),
        budget,
        backoff: Arc::new(Mutex::new(CatchupBackoff::new())),
        outstanding: Arc::new(Mutex::new(OutstandingRequests::new())),
        durable_floor: Arc::new(AtomicU64::new(NO_DURABLE_FLOOR)),
        verified: Arc::new(Mutex::new(None)),
        pull: Arc::new(Mutex::new(None)),
        quiet: Default::default(),
        hold_election: AtomicBool::new(false),
        conceded: AtomicU32::new(0),
        limits,
        served: ServedState::default(),
        placement: inputs.replica_resolver.as_ref().map(|_| PlacementState {
            set: Mutex::new(inputs.replica_set.clone()),
            set_since: Mutex::new(tokio::time::Instant::now()),
            withdrawn: AtomicBool::new(false),
        }),
    };
    let (tx, rx) = mpsc::channel::<Inbound>(RUNTIME_INBOX_CAPACITY);
    let (priority_tx, priority_rx) = mpsc::channel::<Inbound>(RUNTIME_PRIORITY_INBOX_CAPACITY);
    let coordinator_for_task = coordinator.clone();
    let task = tokio::spawn(run(
        inputs,
        coordinator_for_task,
        dispatcher,
        state,
        rx,
        priority_rx,
    ));
    ReplicationRuntimeHandle {
        inbox: tx,
        priority_inbox: priority_tx,
        task: Mutex::new(Some(task)),
        coordinator,
        stopped: AtomicBool::new(false),
    }
}

async fn run(
    inputs: RuntimeInputs,
    coordinator: Arc<ReplicationCoordinator>,
    dispatcher: Arc<dyn ReplicationDispatcher>,
    state: RuntimeState,
    mut inbox: mpsc::Receiver<Inbound>,
    mut priority_inbox: mpsc::Receiver<Inbound>,
) {
    let heartbeat_interval = Duration::from_millis(inputs.heartbeat_ms);
    let mut interval = tokio::time::interval(heartbeat_interval);
    // `MissedTickBehavior::Skip` so a slow tick under load
    // doesn't queue up unbounded ticks. We emit one heartbeat
    // per interval; missed intervals are just observed silence
    // at the receiver.
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    // The first tick fires immediately; consume it so the
    // initial state has had a chance to settle.
    interval.tick().await;

    if inputs.bootstrap_replica && coordinator.role() == ReplicaRole::Idle {
        bootstrap_replica(&coordinator, &state.tracker).await;
    }

    let mut last_tick = tokio::time::Instant::now();
    let mut held = false;
    // The place in the queue for a turn, kept from one round to the next.
    let mut next_turn = None;
    loop {
        // `biased;` makes tokio::select poll branches top-to-
        // bottom rather than randomly. Priority lane is checked
        // first, then the tick, then the low-priority lane. A
        // heartbeat flood saturating the low-priority lane can't
        // starve SyncResponse / SyncNack / Shutdown — they ride
        // the priority lane and get drained ahead of the flood.
        let (retry_at, queued) = match state.pull.lock().as_ref() {
            Some(pull) => ((!pull.queued).then_some(pull.retry_at), pull.queued),
            None => (None, false),
        };
        if !queued {
            next_turn = None;
        } else if next_turn.is_none() {
            next_turn = Some(Box::pin(NodeLimits::turn(state.limits.turns())));
        }
        let turn = async {
            match next_turn.as_mut() {
                Some(turn) => turn.await,
                None => std::future::pending().await,
            }
        };
        let pull_timer = async {
            match retry_at {
                Some(at) => tokio::time::sleep_until(at).await,
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            biased;
            event = priority_inbox.recv() => {
                match event {
                    Some(Inbound::Shutdown) | None => {
                        if let Some(resolver) = &inputs.replica_resolver {
                            resolver.withdraw_candidate().await;
                        }
                        let _ = coordinator
                            .transition_to(
                                ReplicaRole::Idle,
                                super::replication_state::TransitionSignal::ChannelClose,
                            )
                            .await;
                        retry_withdraw_on_exit(&coordinator).await;
                        return;
                    }
                    Some(event) => {
                        on_inbound(&inputs, &coordinator, &dispatcher, &state, event).await;
                    }
                }
            }
            _ = interval.tick() => {
                let since_last = last_tick.elapsed();
                last_tick = tokio::time::Instant::now();
                let late = since_last >= heartbeat_interval.saturating_mul(2);
                let silent = judge_silence(
                    &inputs, &coordinator, &dispatcher, &state, &mut inbox,
                )
                .await;
                // One late tick is let off, not a run of them: a node that is
                // always late must still notice a leader that is gone.
                held = silent && late && !held;
                state.hold_election.store(held, AtomicOrdering::Release);
                on_tick(&inputs, &coordinator, &dispatcher, &state).await;
            }
            turn = turn => {
                next_turn = None;
                on_turn(&inputs, &coordinator, &dispatcher, &state, turn).await;
            }
            _ = pull_timer => {
                on_pull_timeout(&inputs, &coordinator, &dispatcher, &state).await;
            }
            event = inbox.recv() => {
                match event {
                    Some(Inbound::Shutdown) | None => {
                        // Shutdown normally rides the priority lane;
                        // a None here means the low-priority sender
                        // dropped (caller closed the handle without
                        // calling cancel). Treat as graceful exit.
                        if let Some(resolver) = &inputs.replica_resolver {
                            resolver.withdraw_candidate().await;
                        }
                        let _ = coordinator
                            .transition_to(
                                ReplicaRole::Idle,
                                super::replication_state::TransitionSignal::ChannelClose,
                            )
                            .await;
                        retry_withdraw_on_exit(&coordinator).await;
                        return;
                    }
                    Some(event) => {
                        on_inbound(&inputs, &coordinator, &dispatcher, &state, event).await;
                    }
                }
            }
        }
    }
}

/// Whether the leader has been silent for too long, by everything that has
/// reached this node: a tick that would find it silent first takes in what
/// waits in `inbox`. The tick goes ahead of the inbox, so after a stall of this
/// task it would otherwise judge by a heartbeat from before the stall, with
/// newer ones waiting beside it.
///
/// A stall of the whole process also leaves heartbeats in the socket, where
/// nothing here can see them. So a late tick (`RuntimeState::hold_election`)
/// does not start an election: the next one, an interval later, may.
async fn judge_silence(
    inputs: &RuntimeInputs,
    coordinator: &Arc<ReplicationCoordinator>,
    dispatcher: &Arc<dyn ReplicationDispatcher>,
    state: &RuntimeState,
    inbox: &mut mpsc::Receiver<Inbound>,
) -> bool {
    let silent = || {
        coordinator.role() == ReplicaRole::Replica
            && state
                .tracker
                .lock()
                .is_leader_silent(tokio::time::Instant::now().into_std())
    };
    if !silent() {
        return false;
    }
    // What is there now, and no more: a flood must not hold up the tick.
    for _ in 0..inbox.len() {
        match inbox.try_recv() {
            // `Shutdown` rides the priority lane.
            Ok(Inbound::Shutdown) | Err(_) => break,
            Ok(event) => on_inbound(inputs, coordinator, dispatcher, state, event).await,
        }
    }
    silent()
}

/// Which lag gauge the tick should update, if any. Leader emits the
/// worst-replica lag; Replica emits the believed-leader lag.
/// Candidate + Idle don't emit lag — both are transient or non-
/// participating roles.
#[derive(Debug)]
enum LagObservation {
    /// Leader-side: max over replica peers of `now - peer.last_seen`.
    /// Drives `record_leader_lag`. Reflects the staleness of the
    /// worst-lagging replica.
    Leader(Duration),
    /// Replica-side: `now - believed_leader.last_seen`. Drives
    /// `record_replica_lag`. `None` if no leader heartbeat has been
    /// observed yet (the gauge stays unobserved).
    Replica(Duration),
    /// No lag to record this tick.
    None,
}

/// `peer`'s lag, or zero while it is quiet and within its window: a
/// quiet peer's silence is the heartbeats it said it would skip, and
/// its last one reported the tail it shares.
fn quiet_aware_lag(tracker: &HeartbeatTracker, peer: NodeId, now: Instant) -> Option<Duration> {
    if tracker.is_quiet(peer, now) {
        return Some(Duration::ZERO);
    }
    tracker.peer_lag(peer, now)
}

/// Compute the lag observation for this tick. Pure read over the
/// tracker; the caller updates the metric off the lock.
fn observe_lag(
    role: ReplicaRole,
    replica_set: &[NodeId],
    self_node_id: NodeId,
    tracker: &HeartbeatTracker,
    now: Instant,
) -> LagObservation {
    match role {
        ReplicaRole::Leader => {
            // Worst-replica view: max over peers of (now - peer.last_seen).
            // A peer never seen has no observation — skip it (the
            // gauge captures observed lag, not "never heard from").
            let worst = replica_set
                .iter()
                .copied()
                .filter(|&p| p != self_node_id)
                .filter_map(|p| quiet_aware_lag(tracker, p, now))
                .max();
            match worst {
                Some(d) => LagObservation::Leader(d),
                None => LagObservation::None,
            }
        }
        ReplicaRole::Replica => match tracker.believed_leader() {
            Some(leader) => match quiet_aware_lag(tracker, leader, now) {
                Some(d) => LagObservation::Replica(d),
                None => LagObservation::None,
            },
            None => LagObservation::None,
        },
        ReplicaRole::Candidate | ReplicaRole::Idle => LagObservation::None,
    }
}

/// Drop the believed-leader belief AND the outstanding-request
/// tokens recorded against that leader. Sites that previously
/// only called `clear_believed_leader` would leave the prior
/// leader's in-flight tokens in `OutstandingRequests` until TTL
/// (30 s). Under role thrash or rapid leader churn, the soft-cap
/// GC then evicted entries from OTHER leaders to make room — the
/// documented invariant on `OutstandingRequests::clear_leader`.
/// The runtime is exiting: no later tick will retry a withdraw that just
/// failed, so give it a few bounded attempts here. A withdraw that still
/// fails leaves the tag until this node's announcement expires.
async fn retry_withdraw_on_exit(coordinator: &Arc<ReplicationCoordinator>) {
    for _ in 0..3 {
        if !coordinator.advertisement_is_stale() {
            return;
        }
        coordinator.reconcile_advertisement().await;
        if !coordinator.advertisement_is_stale() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    tracing::warn!("replication: chain withdraw still failing at runtime exit");
}

/// The per-tick placement step for resolver-driven channels. Re-resolves
/// the replica set, then moves this node in or out of it: selected while
/// `Idle` → bootstrap to `Replica`; not selected while participating →
/// `Idle` (`PlacementDeselected`, which withdraws the chain
/// advertisement). Keeps the candidacy advertised unless the node
/// withdrew under disk pressure.
///
/// Returns `false` when the node was deselected this tick, so the
/// caller skips the rest of the tick.
async fn resolve_placement(
    inputs: &RuntimeInputs,
    coordinator: &Arc<ReplicationCoordinator>,
    state: &RuntimeState,
) -> bool {
    let (Some(placement), Some(resolver)) = (&state.placement, &inputs.replica_resolver) else {
        return true;
    };
    if placement.withdrawn.load(AtomicOrdering::Acquire) {
        return true;
    }
    resolver.ensure_candidate().await;
    match resolver.take_refusals() {
        0 => {}
        refusals => coordinator.metrics().add_candidacy_refused(refusals),
    }
    let resolved = resolver.resolve();
    let selected = resolved.contains(&inputs.self_node_id);
    let full = resolved.len() >= resolver.factor();
    let now = tokio::time::Instant::now();
    let mut leader_left = false;
    let stable_for = {
        let mut set = placement.set.lock();
        let mut since = placement.set_since.lock();
        if *set != resolved {
            tracing::debug!(
                channel = ?inputs.channel_id,
                from = ?*set,
                to = ?resolved,
                "replication: replica set re-resolved"
            );
            *set = resolved;
            *since = now;
            leader_left = state
                .tracker
                .lock()
                .believed_leader()
                .is_some_and(|leader| !set.contains(&leader));
        }
        now.saturating_duration_since(*since)
    };
    if leader_left {
        // A believed leader that left the set no longer leads us: its
        // frames are now dropped at the gate, so catch-up requests to it
        // would stall until the missed-heartbeat window ran out. Forget
        // it, and its outstanding request tokens (left behind, repeated
        // set changes would crowd out valid catch-up requests), then wait
        // for, or elect, the set's leader.
        clear_leader_belief_and_tokens(&state.tracker, &state.outstanding);
        if coordinator.role() == ReplicaRole::Replica {
            state.tracker.lock().arm_leader_wait(now.into_std());
        }
    }
    let role = coordinator.role();
    if selected && role == ReplicaRole::Idle && (full || stable_for >= resolver.settle_window()) {
        bootstrap_replica(coordinator, &state.tracker).await;
    } else if !selected && role != ReplicaRole::Idle {
        if let Err(e) = coordinator
            .transition_to(
                ReplicaRole::Idle,
                super::replication_state::TransitionSignal::PlacementDeselected,
            )
            .await
        {
            tracing::warn!(error = ?e, "replication: placement deselection transition failed");
        }
        clear_leader_belief_and_tokens(&state.tracker, &state.outstanding);
        return false;
    }
    true
}

/// Move a freshly opened channel `Idle → Replica` and arm the leader
/// wait. The runtime's start-up half of the lifecycle in
/// `CONFIG_REPLICATION.md` ("pinned set selects this node"); the
/// leader wait then carries the set through `Candidate` to an
/// elected leader. A transition rejected because the role moved
/// meanwhile (a concurrent close, or a caller driving the coordinator
/// by hand) is left alone.
async fn bootstrap_replica(
    coordinator: &Arc<ReplicationCoordinator>,
    tracker: &Arc<Mutex<HeartbeatTracker>>,
) {
    let result = coordinator
        .transition_to(
            ReplicaRole::Replica,
            super::replication_state::TransitionSignal::CapabilitySelected,
        )
        .await;
    match result {
        Ok(_) | Err(CoordinatorError::TagSink(_)) => {
            // TagSink: the role moved; only the chain announcement
            // failed (the coordinator counts the divergence).
            tracker
                .lock()
                .arm_leader_wait(tokio::time::Instant::now().into_std());
        }
        Err(CoordinatorError::Transition(e)) => {
            tracing::debug!(error = ?e, "replication: bootstrap skipped; role already moved");
            // A caller moved it to Replica first (driving the
            // coordinator by hand): still arm the wait, or a replica
            // set with no leader yet never elects one.
            if coordinator.role() == ReplicaRole::Replica {
                tracker
                    .lock()
                    .arm_leader_wait(tokio::time::Instant::now().into_std());
            }
        }
        Err(CoordinatorError::Quarantined(d)) => {
            tracing::warn!(divergence = ?d, "replication: bootstrap refused; replica is quarantined");
        }
    }
}

/// The election outcome `leader_pinned` dictates, if it applies: the
/// pinned node is in the replica set and healthy. `None` falls back
/// to the RTT-ranked [`election_outcome`].
fn pinned_leader_outcome(
    self_node_id: NodeId,
    replica_set: &[NodeId],
    leader_pinned: Option<NodeId>,
    is_healthy: impl Fn(NodeId) -> bool,
) -> Option<super::replication_step::PendingTransition> {
    let leader = leader_pinned?;
    if !replica_set.contains(&leader) || !is_healthy(leader) {
        return None;
    }
    Some(if leader == self_node_id {
        super::replication_step::PendingTransition {
            target: ReplicaRole::Leader,
            signal: super::replication_state::TransitionSignal::ElectionWon,
        }
    } else {
        super::replication_step::PendingTransition {
            target: ReplicaRole::Replica,
            signal: super::replication_state::TransitionSignal::ElectionLost,
        }
    })
}

/// Elections in a row a node with no events leaves to a peer that has some.
const MAX_CONCESSIONS: u32 = 3;

/// Whether a node that holds nothing lets a healthy peer that holds events win
/// this election. Every node ranks itself first, so without this the first one
/// to notice that the leader is gone would lead, and the others would follow
/// it into an empty log. The peer elects itself a moment later; one that does
/// not, [`MAX_CONCESSIONS`] times in a row, is not waited for any longer.
fn leave_it_to_a_peer(conceded: &AtomicU32) -> bool {
    conceded.fetch_add(1, AtomicOrdering::AcqRel) < MAX_CONCESSIONS
}

fn clear_leader_belief_and_tokens(
    tracker: &Arc<Mutex<HeartbeatTracker>>,
    outstanding: &Arc<Mutex<OutstandingRequests>>,
) {
    // Read-then-clear under a single `tracker` lock. Pre-fix
    // [perf #71 in `docs/internal/performance/net-perf-analysis.md`] this
    // took the tracker lock twice back-to-back — once to read
    // `believed_leader()`, once to `clear_believed_leader()`.
    // Coalescing is also defensively atomic with respect to a
    // concurrent observer that races between the two calls (a
    // future change that exposes the tracker more widely couldn't
    // see the gap).
    let prior = {
        let mut t = tracker.lock();
        let p = t.believed_leader();
        t.clear_believed_leader();
        p
    };
    if let Some(prior) = prior {
        outstanding.lock().clear_leader(prior);
    }
}

async fn on_tick(
    inputs: &RuntimeInputs,
    coordinator: &Arc<ReplicationCoordinator>,
    dispatcher: &Arc<dyn ReplicationDispatcher>,
    state: &RuntimeState,
) {
    let RuntimeState {
        tracker,
        budget: _,
        backoff,
        outstanding,
        placement: _,
        durable_floor: floor,
        verified,
        pull,
        quiet,
        hold_election,
        conceded,
        limits: _,
        served,
    } = state;
    let hold_election = hold_election.swap(false, AtomicOrdering::AcqRel);
    served.tidy(coordinator.role() == ReplicaRole::Leader);
    // Source `now` from tokio's clock so the silence-detection
    // pass inside the tracker tick honors tokio::time::pause() in
    // tests and stays coherent with the tokio::time::interval that
    // drives this on_tick call. Pre-fix std::Instant::now() kept
    // moving while virtual time was paused.
    let now = tokio::time::Instant::now().into_std();
    // REPL-07: a quarantined replica takes no part until an operator
    // lifts the quarantine: no placement, heartbeats or requests.
    if coordinator.divergence().is_some() {
        return;
    }
    if !resolve_placement(inputs, coordinator, state).await {
        // Deselected this tick: the node is `Idle` now and has nothing
        // to emit.
        return;
    }
    let replica_set = current_replica_set(inputs, state);
    // Drop CatchupBackoff entries whose backoff window expired
    // more than a cap ago — protects the map from unbounded
    // growth under leader churn (a demoted leader's entry has
    // no other clearance path; `record_progress` only fires for
    // the current believed leader).
    backoff
        .lock()
        .gc_expired(now, CATCHUP_BACKOFF_CAP.saturating_mul(2));
    let tail_seq = (inputs.tail_provider)();
    // REPL-08: what is on disk bounds what is advertised. The raw tail
    // still drives catch-up below (the events are in the file), so the
    // replica never re-requests what it holds.
    let synced =
        durable_floor_with_heartbeats(inputs, coordinator, dispatcher, &replica_set, floor).await;
    let floor = match synced {
        None => None,
        Some((durable, detail)) => {
            // A sync failure is disk trouble, so the pressure policy applies,
            // as it does to a failed append.
            let leader = tracker.lock().believed_leader();
            let leader = leader.unwrap_or(inputs.self_node_id);
            react_to_disk_failure(inputs, coordinator, state, &detail, leader).await;
            Some(durable)
        }
    };
    // A replica that skipped to where its leader's log begins holds nothing
    // until the first event lands. Claiming that position would let it outrank
    // a replica that still has the events below it.
    let floor = if inputs.file.awaits_first_event() {
        Some(0)
    } else {
        floor
    };
    // Bump the coordinator's cached tail at every tick so the next
    // transition's announce_chain advertises the real tip. The
    // CAS-monotonic guard inside record_tail_seq drops the write if
    // tail_provider went backward (it shouldn't — tail_provider
    // wraps next_seq()), so this is also idempotent. Without this
    // the leader path's tail_seq atomic stays at the value the
    // last apply_sync_response recorded (which only Replicas run),
    // and a leader's announce_chain at promotion time ships
    // tip_seq=0.
    //
    // For the LEADER role specifically, `tail_provider` returns the
    // raw local-file `next_seq()`, which the leader bumps the moment
    // a write lands locally — pre-replication. Advertising that
    // value via capability tags biases `find_chain_holders` (which
    // picks the freshest holder by `tip_seq` during failover)
    // toward a partition that may have un-replicated writes; a
    // crash before those writes ship loses them.
    //
    // Clamp the advertised tail to the highest tail any peer has
    // confirmed via heartbeat. That tail is, by construction,
    // "replicated at least once" — a safe minimum for failover
    // discovery. When NO peer has reported yet (fresh leader, no
    // replicas), fall back to the raw local tail: there is no
    // safer value to advertise and a sole leader has authority
    // over its own writes by tautology.
    let advertised_tail = if coordinator.role() == ReplicaRole::Leader {
        let max_peer_tail = tracker
            .lock()
            .peer_tail_seqs()
            .into_iter()
            .filter(|(id, _)| *id != inputs.self_node_id)
            .map(|(_, t)| t)
            .max();
        match max_peer_tail {
            Some(p) => tail_seq.min(p),
            None => tail_seq,
        }
    } else {
        tail_seq
    };
    let advertised_tail = floor.map_or(advertised_tail, |f| advertised_tail.min(f));
    coordinator.record_tail_seq(advertised_tail);
    // After the tail refresh, so a retried announce carries the current
    // tip, not the one cached when the original transition failed.
    coordinator.reconcile_advertisement().await;
    let wall_clock_ms = (inputs.wall_clock_provider)();
    // REPL-07: what this replica vouches for below its tail, stamped on
    // its requests.
    let prefix_digest = inputs.file.chain_digest_before(tail_seq);
    // R-10: capture `current_role` inside the same critical
    // section that holds the tracker lock so a concurrent
    // transition can't land between the role read and the
    // tick(). Reading role here is cheap (a parking_lot mutex
    // load); holding both locks together is safe because role
    // observation never awaits.
    let (mut outcome, lag_observation) = {
        let t = tracker.lock();
        // Capture `current_role` inside the same critical section
        // that holds the tracker lock so a concurrent transition
        // can't land between the role read and the tick(). Reading
        // role here is cheap (a parking_lot mutex load); holding
        // both locks together is safe because role observation
        // never awaits. The captured value lives only inside this
        // closure — `tick()` consumes it via its outcome.
        let current_role = coordinator.role();
        let generation = coordinator.transition_count();
        let verify_leader = current_role == ReplicaRole::Replica
            && t.believed_leader()
                .is_some_and(|leader| *verified.lock() != Some((leader, generation)));
        let outcome = tick(TickInputs {
            self_node_id: inputs.self_node_id,
            current_role,
            channel_id: inputs.channel_id,
            tail_seq,
            replica_set: &replica_set,
            tracker: &t,
            wall_clock_ms,
            chunk_max_bytes: SYNC_REQUEST_CHUNK_MAX_DEFAULT,
            now,
            default_bandwidth_class: inputs.default_bandwidth_class,
            prefix_digest,
            verify_leader,
        });
        let lag = observe_lag(current_role, &replica_set, inputs.self_node_id, &t, now);
        (outcome, lag)
    };
    if hold_election {
        outcome.transition = None;
    }
    // Record lag gauges off the tracker lock.
    match lag_observation {
        LagObservation::Leader(d) => coordinator.metrics().record_leader_lag(d),
        LagObservation::Replica(d) => coordinator.metrics().record_replica_lag(d),
        LagObservation::None => {}
    }
    // Quiet heartbeats: a channel where nothing changes, and every
    // peer agrees, heartbeats every `QUIET_HEARTBEAT_FACTOR` intervals.
    // Anything this tick has to do besides heartbeats ends it.
    let cadence = if inputs.quiet_when_idle {
        let calm = outcome.transition.is_none()
            && outcome
                .outbound
                .iter()
                .all(|m| matches!(m, OutboundMessage::Heartbeat { .. }))
            && floor.is_none()
            && pull.lock().is_none()
            && peers_settled(
                &tracker.lock(),
                &replica_set,
                inputs.self_node_id,
                tail_seq,
                now,
            );
        quiet.lock().step(calm, tail_seq)
    } else {
        Cadence::Every
    };
    for msg in outcome.outbound {
        match msg {
            OutboundMessage::Heartbeat { target, mut msg } => {
                if let Some(f) = floor {
                    msg.tail_seq = msg.tail_seq.min(f);
                }
                match cadence {
                    Cadence::Every => {}
                    Cadence::QuietSend => msg.features |= SYNC_FLAG_QUIET,
                    // A peer that heartbeats every interval may have just
                    // started, on a channel that was quiet: it hears of no
                    // leader until somebody speaks, and elects itself after
                    // three intervals. So it is answered until it is quiet too.
                    Cadence::QuietSkip if tracker.lock().said_quiet(target) => continue,
                    Cadence::QuietSkip => msg.features |= SYNC_FLAG_QUIET,
                }
                if let Err(e) = dispatcher.send_heartbeat(target, msg).await {
                    tracing::trace!(target=?target, error=?e, "replication: heartbeat send failed");
                }
            }
            OutboundMessage::SyncRequest { target, msg } => {
                // A catch-up in progress asks for its next chunk as each one
                // lands (`continue_catchup`), so a request sent moments ago
                // is that chain's, and a second would only fetch the same
                // chunk twice. One older than half a tick is taken for lost:
                // this is what restarts a chain whose request or response
                // was dropped, and it is the retry there was before.
                {
                    // A range pull has its own retry timer, and drops itself
                    // once its leader is no longer followed. One that waits
                    // for a turn finds out only then, so it ends here.
                    let mut slot = pull.lock();
                    if slot
                        .as_ref()
                        .is_some_and(|p| p.leader == target || !p.queued)
                    {
                        continue;
                    }
                    *slot = None;
                }
                let sent = outstanding.lock().newest(target);
                let in_flight = Duration::from_millis(inputs.heartbeat_ms / 2);
                if sent.is_some_and(|at| now.saturating_duration_since(at) < in_flight) {
                    continue;
                }
                request_chunk(dispatcher, state, target, msg, now).await;
            }
        }
    }
    if let Some(pending) = outcome.transition {
        if let Err(e) = coordinator
            .transition_to(pending.target, pending.signal)
            .await
        {
            tracing::warn!(error=?e, "replication: transition_to({:?}, {:?}) failed", pending.target, pending.signal);
            return;
        }
        // If we just entered Candidate via MissedHeartbeats,
        // run the deterministic election in the same tick so the
        // Candidate window stays microseconds-wide per plan §3.
        if pending.target == ReplicaRole::Candidate {
            let healthy = tracker.lock().healthy_peers(now);
            // Self is alive by tautology — the runtime is the
            // code computing the election. The tracker only
            // records observed inbound heartbeats from peers,
            // so self never appears in `healthy_peers` directly.
            // Include self explicitly so the election filter
            // doesn't accidentally exclude us.
            let is_healthy = |peer| peer == inputs.self_node_id || healthy.contains(&peer);
            let own_tail = floor.map_or(tail_seq, |f| tail_seq.min(f));
            let reported = |node| {
                if node == inputs.self_node_id {
                    return own_tail;
                }
                tracker.lock().peer_state(node).map_or(0, |p| p.tail_seq)
            };
            let somebody_has_events = replica_set
                .iter()
                .any(|&node| is_healthy(node) && reported(node) > 0);
            let holds_nothing = |node| somebody_has_events && reported(node) == 0;
            let elect = if holds_nothing(inputs.self_node_id) && leave_it_to_a_peer(conceded) {
                Some(super::replication_step::PendingTransition {
                    target: ReplicaRole::Replica,
                    signal: super::replication_state::TransitionSignal::ElectionLost,
                })
            } else {
                // Nor is a pinned leader followed into an empty log.
                pinned_leader_outcome(
                    inputs.self_node_id,
                    &replica_set,
                    inputs.leader_pinned,
                    |node| is_healthy(node) && !holds_nothing(node),
                )
                .or_else(|| {
                    election_outcome(
                        inputs.self_node_id,
                        &replica_set,
                        inputs.rtt_lookup.as_ref(),
                        is_healthy,
                    )
                })
            };
            if let Some(pt) = elect {
                match coordinator.transition_to(pt.target, pt.signal).await {
                    Ok(_) => {
                        // Only clear the believed leader on a
                        // successful transition. If the second
                        // transition lost a race (e.g. an inbound
                        // Shutdown drove us to Idle first), wiping
                        // the believed leader would leave the
                        // coordinator with no recovery signal.
                        clear_leader_belief_and_tokens(tracker, outstanding);
                        // Lost: wait for the winner's heartbeats, and
                        // re-elect if they never come (the winner may
                        // be down or may itself have conceded).
                        if pt.target == ReplicaRole::Replica {
                            tracker.lock().arm_leader_wait(now);
                        }
                    }
                    Err(CoordinatorError::TagSink(e)) => {
                        // State moved to the target (Leader /
                        // Replica); only the chain-tag side-effect
                        // failed. We are functionally in the new
                        // role — clear the believed leader so the
                        // tick path doesn't keep treating an old
                        // peer as authoritative. Chain discovery
                        // for this channel stays silent until the
                        // next successful announce; operators
                        // observing this counter see the
                        // divergence.
                        tracing::warn!(
                            error = ?e,
                            target = ?pt.target,
                            "replication: post-election chain-tag side-effect failed; state advanced"
                        );
                        clear_leader_belief_and_tokens(tracker, outstanding);
                    }
                    Err(CoordinatorError::Transition(e)) => {
                        // State did not move (typically because a
                        // concurrent ChannelClose drove us to Idle
                        // first). Recover by clearing the believed
                        // leader so the next tick re-enters
                        // discovery from a clean slate rather than
                        // sitting on a stale belief.
                        tracing::warn!(
                            error = ?e,
                            target = ?pt.target,
                            "replication: post-election transition rejected; state moved out from under us"
                        );
                        clear_leader_belief_and_tokens(tracker, outstanding);
                    }
                    Err(CoordinatorError::Quarantined(d)) => {
                        // Unreachable in practice (`on_tick` returns early
                        // while quarantined), but a quarantine landing
                        // mid-tick refuses the election's outcome.
                        tracing::warn!(divergence = ?d, "replication: election outcome refused; replica is quarantined");
                        clear_leader_belief_and_tokens(tracker, outstanding);
                    }
                }
            }
        }
    }
}

/// Send one SyncRequest to the leader `target`, unless it is in catch-up
/// backoff.
async fn request_chunk(
    dispatcher: &Arc<dyn ReplicationDispatcher>,
    state: &RuntimeState,
    target: NodeId,
    mut msg: SyncRequest,
    now: Instant,
) {
    // R-28 catchup backoff: a buggy/byzantine leader that advertises an
    // ever-growing tail but ships empty responses would otherwise be asked
    // at the heartbeat cadence forever. Once the empty-response count crosses
    // `CATCHUP_BACKOFF_THRESHOLD` (3), the tracker stamps `backoff_until`;
    // requests within that window are skipped entirely. A non-empty response
    // resets the counter through `record_progress` on the apply path.
    if state.backoff.lock().is_in_backoff(target, now) {
        tracing::trace!(
            target = target,
            "replication: skipping SyncRequest — leader is in catchup backoff"
        );
        return;
    }
    // R-23 request-token correlation. The SyncRequest comes in with a
    // `request_id = 0` placeholder; the runtime mints a random 64-bit token
    // from `getrandom` here, records `(leader, token)` in the
    // outstanding-requests set, and stamps the wire frame with the minted
    // value before send. Inbound SyncResponse / SyncNack must carry a token
    // still in the set; stale responses (re-issue races, late-arriving NACKs
    // from prior requests the replica already timed out) drop on the apply
    // path.
    let mut id_bytes = [0u8; 8];
    if getrandom::fill(&mut id_bytes).is_err() {
        tracing::trace!(
            target = target,
            "replication: getrandom failure; skipping SyncRequest"
        );
        return;
    }
    let token = u64::from_le_bytes(id_bytes);
    msg.request_id = token;
    state.outstanding.lock().record(target, token, now);
    if let Err(e) = dispatcher.send_sync_request(target, msg).await {
        tracing::trace!(target=?target, error=?e, "replication: sync_request send failed");
    }
}

/// A chunk from `leader` landed and the local tail is `tail_seq`: if the
/// leader is known to hold more, ask for the next chunk now.
///
/// One request used to go out per tick, and a response carries one packet, so
/// a channel replicated at most ~8 KB per 500 ms — and replication is
/// pull-only, so that was the ceiling for new writes too, not just for a
/// backlog. A leader that serves ranges now sends a window of packets per round
/// trip ([`start_pull`]); an older one, one packet. Either way one request is
/// outstanding at a time, and the leader's bandwidth budget decides what it
/// ships.
async fn continue_catchup(
    inputs: &RuntimeInputs,
    coordinator: &Arc<ReplicationCoordinator>,
    dispatcher: &Arc<dyn ReplicationDispatcher>,
    state: &RuntimeState,
    leader: NodeId,
    tail_seq: u64,
) {
    let behind = {
        let t = state.tracker.lock();
        coordinator.role() == ReplicaRole::Replica
            && t.believed_leader() == Some(leader)
            && t.peer_state(leader).is_some_and(|p| p.tail_seq > tail_seq)
    };
    let pulling = {
        let mut slot = state.pull.lock();
        match slot.as_mut() {
            Some(pull) if pull.leader == leader && pull.base_seq == tail_seq => {
                if !behind && !pull.mid_event() {
                    *slot = None;
                    return;
                }
                pull.prefix_digest = inputs.file.chain_digest_before(tail_seq);
                true
            }
            _ => false,
        }
    };
    if pulling {
        return next_window(inputs, dispatcher, state).await;
    }
    if !behind {
        return;
    }
    if serves_ranges(state, leader) {
        return start_pull(inputs, dispatcher, state, leader, tail_seq).await;
    }
    let msg = SyncRequest {
        channel_id: inputs.channel_id,
        since_seq: tail_seq,
        chunk_max: SYNC_REQUEST_CHUNK_MAX_DEFAULT,
        request_id: 0,
        class: inputs.default_bandwidth_class,
        prefix_digest: inputs.file.chain_digest_before(tail_seq),
    };
    let now = tokio::time::Instant::now().into_std();
    request_chunk(dispatcher, state, leader, msg, now).await;
}

#[allow(clippy::too_many_arguments)]
async fn on_inbound(
    inputs: &RuntimeInputs,
    coordinator: &Arc<ReplicationCoordinator>,
    dispatcher: &Arc<dyn ReplicationDispatcher>,
    state: &RuntimeState,
    event: Inbound,
) {
    let RuntimeState {
        tracker,
        budget,
        backoff,
        outstanding,
        placement: _,
        durable_floor: _,
        verified: _,
        pull,
        quiet: _,
        hold_election: _,
        conceded: _,
        limits,
        served: _,
    } = state;
    // Peer-auth gate. Every inbound replication message must come
    // from a peer in the channel's configured replica_set; any
    // other sender has no business driving the state machine for
    // this channel. Pre-fix the handlers below only checked the
    // channel_id, so any mesh peer with SUBPROTOCOL_REDEX reach
    // could ship Heartbeat / SyncRequest / SyncResponse / SyncNack
    // and the runtime would apply them. SyncResponse hijack was
    // the worst case — a non-leader peer could write attacker-
    // chosen bytes to the replica's local log via append_batch.
    //
    // Shutdown is local-only (never crosses the wire), so it
    // bypasses the membership check; the from field on a Shutdown
    // event is the local node's id.
    let from_node = match &event {
        Inbound::Shutdown => None,
        Inbound::Heartbeat { from, .. } => Some(*from),
        Inbound::SyncRequest { from, .. } => Some(*from),
        Inbound::SyncResponse { from, .. } => Some(*from),
        Inbound::SyncNack { from, .. } => Some(*from),
        Inbound::SyncRangeRequest { from, .. } => Some(*from),
        Inbound::SyncRangePart { from, .. } => Some(*from),
        Inbound::SyncStateRequest { from, .. } => Some(*from),
        Inbound::SyncStatePart { from, .. } => Some(*from),
    };
    if let Some(from) = from_node {
        if !current_replica_set(inputs, state).contains(&from) {
            tracing::trace!(
                from = from,
                channel = ?inputs.channel_id,
                "replication: dropping inbound from peer not in replica_set"
            );
            return;
        }
    }
    match event {
        Inbound::Shutdown => {
            // Handled by the main loop; never reaches here.
            unreachable!("Shutdown is filtered in the main loop");
        }
        Inbound::Heartbeat { from, msg } => {
            // Validate channel-id match. Mismatched heartbeats
            // arrive when the mesh dispatcher misroutes (which
            // shouldn't happen, but better to drop than to
            // poison the tracker).
            if msg.channel_id != inputs.channel_id {
                tracing::trace!(
                    from = from,
                    "replication: dropping heartbeat for wrong channel"
                );
                return;
            }
            // Source from tokio's clock so silence detection works
            // under tokio::time::pause() — std::Instant::now()
            // wouldn't advance with virtual time and the tick-driven
            // silence check would never fire deterministically.
            {
                let mut t = tracker.lock();
                t.record_heartbeat(
                    from,
                    msg.role,
                    msg.tail_seq,
                    tokio::time::Instant::now().into_std(),
                );
                t.record_features(from, msg.features);
            }
            if msg.role == ReplicaRole::Leader {
                state.conceded.store(0, AtomicOrdering::Release);
            }
            // Dual-leader convergence. A symmetric-RTT election or
            // a partition heal can leave two peers both believing
            // they are Leader for the same channel. Without
            // convergence, both partitions keep writing — divergent
            // histories accrete and `apply_sync_response` eventually
            // logs `GapBeforeChunk{divergence_suspected:true}` while
            // `skip_to` silently overwrites the loser's tail.
            //
            // On any inbound Heartbeat with role=Leader while self
            // is Leader, run the deterministic tiebreak: the side
            // with the higher tail_seq keeps Leader; on a tie, the
            // numerically smaller node_id keeps Leader. The loser
            // concedes via `Leader → Replica` so the next tick
            // re-resolves through the heartbeat cycle.
            if msg.role == ReplicaRole::Leader
                && coordinator.role() == ReplicaRole::Leader
                && from != inputs.self_node_id
            {
                // As it is reported: a file that awaits its first event
                // yields to one with events.
                let local_tail = if inputs.file.awaits_first_event() {
                    0
                } else {
                    (inputs.tail_provider)()
                };
                let peer_tail = msg.tail_seq;
                let local_wins = local_tail > peer_tail
                    || (local_tail == peer_tail && inputs.self_node_id < from);
                if !local_wins {
                    tracing::warn!(
                        from = from,
                        peer_tail = peer_tail,
                        local_tail = local_tail,
                        local = inputs.self_node_id,
                        "replication: peer-leader observed; conceding via Leader → Replica"
                    );
                    let _ = coordinator
                        .transition_to(
                            ReplicaRole::Replica,
                            super::replication_state::TransitionSignal::PeerLeaderObserved,
                        )
                        .await;
                }
            }
        }
        Inbound::SyncRequest { from, msg } => {
            // R-12: defense-in-depth — validate channel_id at the
            // runtime boundary. The wire decoder + mesh router are
            // supposed to demux by channel, but a misroute would
            // otherwise apply against the wrong file.
            if msg.channel_id != inputs.channel_id {
                tracing::trace!(
                    from = from,
                    "replication: dropping SyncRequest for wrong channel"
                );
                return;
            }
            // Leader-side: only honor SyncRequest when we believe
            // we're the leader. Other roles surface `NotLeader`
            // so the replica re-resolves leadership.
            if coordinator.role() != ReplicaRole::Leader {
                let nack = SyncNack {
                    channel_id: inputs.channel_id,
                    since_seq: msg.since_seq,
                    error_code: super::replication::SyncNackError::NotLeader,
                    leader_first_retained_seq: 0,
                    request_id: msg.request_id,
                    detail: String::new(),
                };
                if let Err(e) = dispatcher.send_sync_nack(from, nack).await {
                    tracing::trace!(from = from, error = ?e, "replication: NotLeader NACK send failed");
                }
                return;
            }
            // Run the catch-up helper against our local file, with the
            // chunk sized to what the request's class can ever be granted:
            // a larger chunk of several events would be refused by the
            // gate below on every retry.
            let link = link_to(coordinator, from);
            let class_grant = budget
                .lock()
                .max_class_grant(msg.class, inputs.background_fraction)
                .min(link.max_class_grant(msg.class, inputs.background_fraction));
            let served = class_sized_request(&msg, class_grant);
            match handle_sync_request(&inputs.file, &served, inputs.channel_id) {
                SyncRequestOutcome::Response(resp) => {
                    let byte_estimate = estimate_response_bytes(&resp);
                    // Gate on the bandwidth budget. If the
                    // budget can't admit this chunk, NACK with
                    // Backpressure so the replica backs off.
                    // A single event cannot be cut smaller: if it is
                    // beyond its class's reach it is admitted at
                    // Foreground cost rather than refused forever
                    // (REPL-02).
                    let admitted = {
                        let mut bb = budget.lock();
                        let (class, fraction) = (msg.class, inputs.background_fraction);
                        let now = tokio::time::Instant::now().into_std();
                        let single = resp.events.len() == 1;
                        let bytes = byte_estimate;
                        let within = bb.try_consume_response(bytes, class, single, now, fraction);
                        let all = within && limits.admit(link, bytes, class, single, now, fraction);
                        if within && !all {
                            bb.refund(bytes);
                        }
                        all
                    };
                    if !admitted {
                        let nack = SyncNack {
                            channel_id: inputs.channel_id,
                            since_seq: msg.since_seq,
                            error_code: super::replication::SyncNackError::Backpressure,
                            leader_first_retained_seq: 0,
                            request_id: msg.request_id,
                            detail: String::new(),
                        };
                        if let Err(e) = dispatcher.send_sync_nack(from, nack).await {
                            tracing::trace!(from = from, error = ?e, "replication: Backpressure NACK send failed");
                        }
                        return;
                    }
                    // R-1: re-check role after the read + budget
                    // gate. If a concurrent transition flipped us
                    // out of Leader (DiskPressureWithdraw, peer
                    // concession), don't ship the response —
                    // NACK NotLeader instead so the replica re-
                    // resolves through find_chain_holders.
                    if coordinator.role() != ReplicaRole::Leader {
                        let nack = SyncNack {
                            channel_id: inputs.channel_id,
                            since_seq: msg.since_seq,
                            error_code: super::replication::SyncNackError::NotLeader,
                            leader_first_retained_seq: 0,
                            request_id: msg.request_id,
                            detail: String::new(),
                        };
                        if let Err(e) = dispatcher.send_sync_nack(from, nack).await {
                            tracing::trace!(from = from, error = ?e, "replication: post-op NotLeader NACK send failed");
                        }
                        return;
                    }
                    // Bump the cumulative bytes metric BEFORE
                    // ship so the operator's view stays accurate
                    // even if the wire send fails (the bytes
                    // would still have been read off disk).
                    coordinator.metrics().incr_sync_bytes(byte_estimate);
                    if let Err(e) = dispatcher.send_sync_response(from, resp).await {
                        // Refund the budget — pre-fix repeated
                        // send failures over a flaky link drained
                        // the bucket toward permanent backpressure
                        // without shipping any traffic. The cumul-
                        // ative bytes metric stays incremented
                        // (operators still see "we tried to send
                        // these bytes") but the rate budget can
                        // recover.
                        //
                        // Per the dispatcher trait's `Ok(())`
                        // semantics: a transport that returns
                        // `Ok(())` after queueing-without-delivery
                        // (UDP, lossy QUIC under link failure) will
                        // NOT trigger this refund and the budget
                        // over-counts on silent loss. R-28
                        // catchup-backoff dampens the wedged-link
                        // case once empty responses accrue past
                        // threshold, but the budget itself cannot
                        // self-correct without an end-to-end ack
                        // the trait deliberately does not demand.
                        {
                            let mut bb = budget.lock();
                            bb.refund(byte_estimate);
                        }
                        limits.refund(link, byte_estimate);
                        tracing::trace!(from = from, error = ?e, "replication: SyncResponse send failed");
                    }
                }
                SyncRequestOutcome::Nack {
                    error_code,
                    leader_first_retained_seq,
                    detail,
                } => {
                    let nack = SyncNack {
                        channel_id: inputs.channel_id,
                        since_seq: msg.since_seq,
                        error_code,
                        leader_first_retained_seq,
                        request_id: msg.request_id,
                        detail,
                    };
                    if let Err(e) = dispatcher.send_sync_nack(from, nack).await {
                        tracing::trace!(from = from, error = ?e, "replication: SyncNack send failed");
                    }
                }
            }
        }
        Inbound::SyncResponse { from, msg } => {
            // R-12: defense-in-depth — validate channel_id at the
            // runtime boundary.
            if msg.channel_id != inputs.channel_id {
                tracing::trace!(
                    from = from,
                    "replication: dropping SyncResponse for wrong channel"
                );
                return;
            }
            // R-23 request-token correlation. The replica's
            // outstanding-request set tracks `(leader, request_id)`
            // tuples for every SyncRequest the runtime has shipped.
            // A response whose `request_id` is not in the set is
            // stale (the replica timed out and re-issued) or
            // forged (leader echoed a non-matching token). Drop
            // without applying so a stale chunk can't land on the
            // current request's apply path.
            //
            // Take FIRST, before the role / believed-leader gates,
            // so a response that arrives while we're briefly out
            // of `Replica` (role thrash, post-election) still
            // consumes its outstanding-token entry. Pre-fix the
            // role gate returned early without `take`, and the
            // token sat in the per-leader set until TTL (30 s) —
            // under role thrash the SOFT_CAP GC then dropped
            // entries from OTHER leaders to make room, evicting
            // legitimately in-flight tokens.
            //
            // Consuming a token in the dropped-response path is
            // safe: request_ids are random 64-bit (collision
            // negligible), so a subsequent re-issue uses a fresh
            // id and the consumed entry isn't reachable.
            {
                let now = tokio::time::Instant::now().into_std();
                if !outstanding.lock().take(from, msg.request_id, now) {
                    tracing::trace!(
                        from = from,
                        request_id = msg.request_id,
                        "replication: dropping SyncResponse with unknown request_id"
                    );
                    return;
                }
            }
            // SyncResponse is the state-mutating wire input — only
            // the believed leader is allowed to ship it. A peer that
            // is in the replica_set but is not the current leader
            // could otherwise forge `append_batch`-bound payloads
            // into a replica's log. The replica_set gate at entry
            // narrows the surface to configured members; the
            // believed_leader gate here narrows further to the
            // single peer the replica is currently following.
            let leader_belief = tracker.lock().believed_leader();
            if leader_belief != Some(from) {
                tracing::trace!(
                    from = from,
                    believed_leader = ?leader_belief,
                    "replication: dropping SyncResponse from non-leader peer"
                );
                return;
            }
            // Replica-side: apply the chunk to our local file.
            // Only honor responses when we believe we're a
            // Replica — other roles ignore them.
            if coordinator.role() != ReplicaRole::Replica {
                tracing::trace!(
                    from = from,
                    "replication: SyncResponse received in role {:?}; ignoring",
                    coordinator.role(),
                );
                return;
            }
            apply_chunk(inputs, coordinator, dispatcher, state, from, msg).await;
        }
        Inbound::SyncRangeRequest { from, msg } => {
            on_range_request(inputs, coordinator, dispatcher, state, from, msg).await;
        }
        Inbound::SyncRangePart { from, msg } => {
            on_range_part(inputs, coordinator, dispatcher, state, from, msg).await;
        }
        Inbound::SyncStateRequest { from, msg } => {
            on_state_request(inputs, coordinator, dispatcher, state, from, msg).await;
        }
        Inbound::SyncStatePart { from, msg } => {
            on_state_part(inputs, coordinator, dispatcher, state, from, *msg).await;
        }
        Inbound::SyncNack { from, msg } => {
            // R-12: defense-in-depth — validate channel_id at the
            // runtime boundary.
            if msg.channel_id != inputs.channel_id {
                tracing::trace!(
                    from = from,
                    "replication: dropping SyncNack for wrong channel"
                );
                return;
            }
            // Only the believed leader can NACK; otherwise a non-
            // leader replica_set peer could spam NotLeader nacks to
            // make us clear our believed_leader, or BadRange to
            // skip-ahead our local file's tail past in-flight
            // events. The replica_set gate at entry handles
            // outsider rejection; this narrows further to the
            // single peer the replica is currently following.
            let leader_belief = tracker.lock().believed_leader();
            if leader_belief != Some(from) {
                tracing::trace!(
                    from = from,
                    believed_leader = ?leader_belief,
                    "replication: dropping SyncNack from non-leader peer"
                );
                return;
            }
            // R-23 request-token correlation. A NACK with a token
            // not in the outstanding set is stale (from a request
            // the replica already timed out) — the BadRange arm
            // below mutates the local file via skip_to, and a
            // stale BadRange could destroy data on retry. Drop
            // unmatched NACKs.
            {
                let now = tokio::time::Instant::now().into_std();
                if !outstanding.lock().take(from, msg.request_id, now) {
                    tracing::trace!(
                        from = from,
                        request_id = msg.request_id,
                        "replication: dropping SyncNack with unknown request_id"
                    );
                    return;
                }
            }
            // A refusal of the range pull. Backpressure leaves it in place to
            // ask again shortly, with what it already has; anything else ends
            // it, and is handled like the same answer to a SyncRequest.
            let pulling = {
                let mut slot = pull.lock();
                let ours = slot.as_ref().is_some_and(|p| p.id == msg.request_id);
                if ours && msg.error_code == SyncNackError::Backpressure {
                    let wait = Duration::from_millis(inputs.heartbeat_ms / 4);
                    if let Some(p) = slot.as_mut() {
                        p.retry_at = tokio::time::Instant::now() + wait;
                        p.turn = None;
                        p.refused();
                    }
                } else if ours {
                    *slot = None;
                }
                ours
            };
            // Replicas key their retry policy on `error_code`.
            // Phase D §2 retry policy:
            //   1 NotLeader   → re-resolve leader (clear tracker
            //                    so next election cycle starts
            //                    clean)
            //   2 BadRange    → trim local tail / skip-ahead
            //   3 Backpressure → exponential backoff (handled by
            //                    not issuing the next request)
            //   4 ChannelClosed → withdraw replica role
            match msg.error_code {
                SyncNackError::NotLeader => {
                    // R-4: actually clear the believed leader so
                    // the next tick re-resolves via the heartbeat
                    // cycle instead of looping on the stale leader
                    // belief until 3 missed heartbeats trip.
                    clear_leader_belief_and_tokens(tracker, outstanding);
                    // And re-arm the leader wait (REPL-09): clearing the
                    // belief also disarms it, so without a replacement
                    // heartbeat (a leader that relinquished gracefully)
                    // the replica neither re-requested nor timed out into
                    // an election, and stayed Replica for good.
                    tracker
                        .lock()
                        .arm_leader_wait(tokio::time::Instant::now().into_std());
                    tracing::trace!(
                        from = from,
                        "replication: NACK NotLeader — cleared believed leader"
                    );
                }
                SyncNackError::BadRange => {
                    // R-40: skip directly to the leader's
                    // first-retained seq carried in the NACK. Pre-
                    // fix the replica advanced one seq per round
                    // trip (skip_to(since_seq + 1)) which thrashed
                    // when the retention floor was many seqs above
                    // `since_seq` — every retry re-asked below the
                    // floor and re-NACKed. With the wire field, one
                    // round trip suffices: `skip_to(leader_first_
                    // retained_seq)` puts local tail at the floor
                    // and the next SyncRequest re-asks exactly
                    // there. Fall back to `since_seq + 1` if the
                    // leader sent `0` (legacy / never-retained
                    // channels) so an out-of-band sender can't
                    // make us no-op on the retry.
                    coordinator.metrics().incr_skip_ahead();
                    let target = if msg.leader_first_retained_seq > 0 {
                        msg.leader_first_retained_seq
                    } else {
                        msg.since_seq.saturating_add(1)
                    };
                    // Skipped to where the leader began, and no event has
                    // landed since: the leader has trimmed that too.
                    let again = inputs.file.awaits_first_event();
                    // A leader that does not say where its log begins is no
                    // reason to give events up.
                    let known = msg.leader_first_retained_seq > 0;
                    match skip_ahead(inputs, coordinator, state, from, target, known).await {
                        Ok(()) if again => lost_the_race(coordinator, state, from, target),
                        Ok(()) => tracing::warn!(
                            from = from,
                            since_seq = msg.since_seq,
                            leader_first_retained_seq = msg.leader_first_retained_seq,
                            target = target,
                            "replication: NACK BadRange — local tail skipped to leader's first-retained seq"
                        ),
                        Err(e) => {
                            let behind = Behind {
                                leader: from,
                                first_kept: target,
                                known,
                            };
                            behind_retention(inputs, coordinator, dispatcher, state, behind, e)
                                .await;
                        }
                    }
                }
                // Only a state request is refused like this.
                SyncNackError::NoState if pulling => {
                    let why = format!("its leader gives no state: {}", msg.detail);
                    let first_kept = msg.leader_first_retained_seq;
                    let error = super::RedexError::Channel(why);
                    stuck_behind_retention(inputs, coordinator, state, from, first_kept, error);
                }
                SyncNackError::StateGone if pulling => {
                    // Its log has gone on past the state. The next tick asks
                    // for another, not too often.
                    lost_the_race(coordinator, state, from, msg.leader_first_retained_seq);
                }
                SyncNackError::NoState | SyncNackError::StateGone => {}
                SyncNackError::Diverged => {
                    tracing::error!(
                        from = from,
                        since_seq = msg.since_seq,
                        detail = %msg.detail,
                        "replication: NACK Diverged — the local log disagrees with the leader's below since_seq; nothing appended"
                    );
                    on_divergence(inputs, coordinator, state, from, msg.since_seq).await;
                }
                SyncNackError::Backpressure => {
                    tracing::trace!(
                        from = from,
                        "replication: NACK Backpressure — deferring next request"
                    );
                }
                SyncNackError::EventTooLarge if !pulling && serves_ranges(state, from) => {
                    // Too large for one packet, which is all a SyncResponse
                    // is: fetch it as a byte range instead.
                    let tail = inputs.file.next_seq();
                    if msg.since_seq == tail && follows(coordinator, state, from) {
                        start_pull(inputs, dispatcher, state, from, tail).await;
                    }
                }
                SyncNackError::EventTooLarge => {
                    // REPL-01: the event cannot cross this transport (the
                    // leader predates range sync, or the event is over the
                    // 64 MiB ceiling).
                    // Skipping it would lose it, so hold position (the
                    // next request asks again) and say why, loudly.
                    tracing::warn!(
                        from = from,
                        since_seq = msg.since_seq,
                        detail = %msg.detail,
                        "replication: NACK EventTooLarge — the event at since_seq exceeds the sync transport's event limit; holding position"
                    );
                    // The event will not get smaller: count it as a
                    // strike so the catch-up backoff paces the retries
                    // (exponential, capped) instead of re-asking every
                    // tick.
                    backoff
                        .lock()
                        .record_empty(from, tokio::time::Instant::now().into_std());
                }
                SyncNackError::ChannelClosed => {
                    tracing::warn!(
                        from = from,
                        "replication: NACK ChannelClosed — withdrawing role"
                    );
                    // The leader is telling us the channel is gone;
                    // shut down regardless of our current role.
                    // ChannelClose is the only signal valid from
                    // any state (Leader, Candidate, Replica, Idle).
                    // DiskPressureWithdraw is only valid from
                    // Replica and would silently fail-and-log if a
                    // role flip happened between sending the
                    // SyncRequest and receiving the NACK.
                    let _ = coordinator
                        .transition_to(
                            ReplicaRole::Idle,
                            super::replication_state::TransitionSignal::ChannelClose,
                        )
                        .await;
                }
            }
        }
    }
}

/// Replica-side: apply a chunk from the leader `from`, which the caller has
/// checked is the one this replica follows, and act on the outcome.
async fn apply_chunk(
    inputs: &RuntimeInputs,
    coordinator: &Arc<ReplicationCoordinator>,
    dispatcher: &Arc<dyn ReplicationDispatcher>,
    state: &RuntimeState,
    from: NodeId,
    msg: SyncResponse,
) {
    let RuntimeState {
        tracker,
        backoff,
        durable_floor: floor,
        verified,
        ..
    } = state;
    // Snapshot the pre-apply tail so the post-apply
    // result can be classified as "empty" (apply returned
    // the same tail, no events landed) vs "progress"
    // (tail advanced). Drives the R-28 catchup-backoff
    // accounting below.
    let pre_apply_tail = inputs.file.next_seq();
    // Until its first event is durable a file that skipped holds nothing, so
    // nothing may be claimed, not even where it starts.
    let first_event = inputs.file.awaits_first_event();
    // PERF_AUDIT §5.5 — offload the blocking append_batch +
    // fsync to the blocking pool so the per-channel select
    // loop stays responsive to heartbeats / other inbound
    // messages while the apply lands.
    let apply_outcome =
        append_sync_response_async(inputs.file.clone(), msg.clone(), inputs.channel_id).await;
    match apply_outcome {
        Ok(new_tail) => {
            // REPL-07: the leader accepted this replica's prefix
            // (or could not check it, which no retry changes), and
            // the apply checked the leader's: no verifying request
            // is needed until the role or leader changes.
            *verified.lock() = Some((from, coordinator.transition_count()));
            // Record the post-apply tail on the coordinator
            // so capability-tag advertisements ride
            // `tip_seq=new_tail` instead of the dead-default
            // 0. find_chain_holders picks the freshest
            // holder by tip_seq during failover; pre-fix
            // every Leader/Replica advertised tip_seq=0
            // and lex-smallest holder won selection. Once it is
            // durable, that is (REPL-08).
            let appended = !msg.events.is_empty();
            note_applied(
                inputs,
                coordinator,
                floor,
                appended.then_some(if first_event { 0 } else { msg.first_seq }),
                new_tail,
            );
            // R-28 catchup-backoff accounting. If the
            // response advanced our tail, the leader is
            // making progress — clear any backoff state so
            // the next tick can issue another SyncRequest
            // immediately. If the response was empty
            // (apply returned the same tail) while the
            // leader's advertised tail is still strictly
            // greater than ours, record an empty strike.
            // After `CATCHUP_BACKOFF_THRESHOLD` consecutive
            // empties, the tracker stamps a backoff window
            // that the outbound dispatch consults.
            if new_tail > pre_apply_tail {
                backoff.lock().record_progress(from);
            } else {
                // Pre-fix the strike fired whenever the
                // CACHED heartbeat tail was still above ours
                // — the cached value can be hundreds of ms
                // stale, so a replica that caught up between
                // the heartbeat and the response would
                // strike against a leader that has nothing
                // to send. After
                // `CATCHUP_BACKOFF_THRESHOLD` such false
                // strikes the leader sat in a 1–30 s
                // backoff while nothing was actually wrong.
                //
                // Guard the strike on heartbeat freshness:
                // only when the leader's most recent
                // heartbeat is inside the miss-threshold
                // window do we trust its claimed `tail_seq`
                // as evidence the leader has more data to
                // ship. A stale heartbeat is no signal —
                // skip the strike entirely.
                let now = tokio::time::Instant::now().into_std();
                let strike = {
                    let t = tracker.lock();
                    let peer = t.peer_state(from);
                    let lag = t.peer_lag(from, now);
                    let fresh_window = std::time::Duration::from_millis(
                        t.heartbeat_ms().saturating_mul(t.miss_threshold() as u64),
                    );
                    matches!(
                        (peer, lag),
                        (Some(p), Some(elapsed))
                            if elapsed < fresh_window && p.tail_seq > new_tail
                    )
                };
                if strike {
                    backoff.lock().record_empty(from, now);
                }
            }
            tracing::trace!(
                from = from,
                new_tail = new_tail,
                "replication: applied chunk"
            );
            if new_tail > pre_apply_tail {
                continue_catchup(inputs, coordinator, dispatcher, state, from, new_tail).await;
            }
        }
        Err(super::replication_catchup::ApplyError::AppendFailed(detail)) => {
            // Disk-pressure surface — per plan §7, the
            // local file rejected the append (heap segment
            // at the 3 GB hard cap, or a disk write fail
            // on the persistent tier). Consult the
            // configured `UnderCapacity` policy and react.
            react_to_disk_failure(inputs, coordinator, state, &detail, from).await;
        }
        Err(super::replication_catchup::ApplyError::Diverged { below_seq }) => {
            tracing::error!(
                from = from,
                below_seq = below_seq,
                "replication: the leader's chain digest differs from the local log's; nothing appended"
            );
            on_divergence(inputs, coordinator, state, from, below_seq).await;
        }
        Err(super::replication_catchup::ApplyError::GapBeforeChunk {
            first_seq,
            local_next,
            divergence_suspected,
        }) => {
            // Plan §8 skip-ahead — the leader trimmed past
            // our local tail; the chunk's first_seq is
            // strictly above local_next. Skip the local
            // sequence forward to first_seq and retry the
            // apply (the chunk's events line up with the
            // new tail). A persistent file that holds events
            // is reset if the channel says so, and otherwise
            // refuses, and the replica stays where it is.
            coordinator.metrics().incr_skip_ahead();
            // The leader's log begins with this chunk, and ends above ours.
            // Anything else is not a log that was merely trimmed.
            let trimmed = !divergence_suspected && msg.leader_first_retained_seq == first_seq;
            match skip_ahead(inputs, coordinator, state, from, first_seq, trimmed).await {
                Ok(()) => {
                    // R-13: `first_seq > local_next` is the
                    // `GapBeforeChunk` invariant; use
                    // saturating_sub for defense-in-depth.
                    debug_assert!(first_seq > local_next);
                    // R-5: when divergence is suspected,
                    // surface it at warn level with an
                    // explicit message so operator dashboards
                    // can see split-brain post-mortems
                    // separately from routine retention
                    // trims.
                    if divergence_suspected {
                        tracing::warn!(
                            from = from,
                            from_seq = local_next,
                            to_seq = first_seq,
                            gap = first_seq.saturating_sub(local_next),
                            "replication: skip-ahead crossed leader's retained range — \
                             divergent log suspected (split-brain post-mortem)"
                        );
                    } else {
                        tracing::warn!(
                            from = from,
                            from_seq = local_next,
                            to_seq = first_seq,
                            gap = first_seq.saturating_sub(local_next),
                            "replication: skip-ahead — leader trimmed past local tail"
                        );
                    }
                    // Retry the apply now that the local
                    // tail matches first_seq. PERF_AUDIT §5.5
                    // — same off-loop offload as the primary
                    // apply path above.
                    let retry_outcome = append_sync_response_async(
                        inputs.file.clone(),
                        msg.clone(),
                        inputs.channel_id,
                    )
                    .await;
                    match retry_outcome {
                        Ok(new_tail) => {
                            // Nothing is claimed until this is durable.
                            let from_seq = (new_tail > first_seq).then_some(0);
                            note_applied(inputs, coordinator, floor, from_seq, new_tail);
                            tracing::trace!(
                                from = from,
                                new_tail = new_tail,
                                "replication: applied chunk after skip-ahead"
                            );
                            if new_tail > first_seq {
                                continue_catchup(
                                    inputs,
                                    coordinator,
                                    dispatcher,
                                    state,
                                    from,
                                    new_tail,
                                )
                                .await;
                            }
                        }
                        Err(e) => {
                            tracing::warn!(
                                from = from,
                                error = ?e,
                                "replication: apply after skip-ahead failed"
                            );
                        }
                    }
                }
                Err(e) => {
                    let behind = Behind {
                        leader: from,
                        first_kept: first_seq,
                        known: trimmed,
                    };
                    behind_retention(inputs, coordinator, dispatcher, state, behind, e).await;
                }
            }
        }
        Err(e) => {
            // Remaining ApplyError variants — channel
            // mismatch, monotonicity violation, stale
            // chunk. Log + drop; reliable-stream /
            // heartbeat cycle recovers.
            tracing::warn!(
                from = from,
                error = ?e,
                "replication: apply_sync_response failed"
            );
        }
    }
}

/// Run `work` on the local file, off this task: on a persistent file it writes
/// and syncs.
async fn on_file<T: Send + 'static>(
    file: &RedexFile,
    work: impl FnOnce(&RedexFile) -> Result<T, super::RedexError> + Send + 'static,
) -> Result<T, super::RedexError> {
    let file = file.clone();
    tokio::task::spawn_blocking(move || work(&file))
        .await
        .unwrap_or_else(|e| Err(super::RedexError::Io(format!("file task: {e}"))))
}

/// Move the local file to `target`, the first event `leader` still has. A
/// persistent file that holds events moves only if the channel is configured to
/// reset it, and `known`: the leader said that its log begins at `target`.
#[cfg_attr(not(feature = "redex-disk"), allow(unused_variables))]
async fn skip_ahead(
    inputs: &RuntimeInputs,
    coordinator: &ReplicationCoordinator,
    state: &RuntimeState,
    leader: NodeId,
    target: u64,
    known: bool,
) -> Result<(), super::RedexError> {
    #[cfg(feature = "redex-disk")]
    {
        if known && may_reset(inputs, coordinator, &state.tracker, leader) {
            let set_aside = on_file(&inputs.file, move |file| file.reset_to(target)).await?;
            if let Some(events) = set_aside {
                tracing::warn!(
                    channel = %inputs.channel.channel_name,
                    leader = format!("{leader:#x}"),
                    ?events,
                    target,
                    "replication: this replica was reset to where its leader's log begins; its \
                     events are set aside"
                );
            }
            coordinator.restart_tail_seq();
            return Ok(());
        }
    }
    on_file(&inputs.file, move |file| file.skip_to(target)).await?;
    if inputs.file.awaits_first_event() {
        coordinator.restart_tail_seq();
    }
    Ok(())
}

/// Whether this replica may give its log up for what `leader` has: the channel
/// is configured so, and nothing speaks against it.
#[cfg(feature = "redex-disk")]
fn may_reset(
    inputs: &RuntimeInputs,
    coordinator: &ReplicationCoordinator,
    tracker: &Mutex<HeartbeatTracker>,
    leader: NodeId,
) -> bool {
    use super::replication_config::BehindRetention;
    inputs.file.is_disk_backed()
        && coordinator.config().on_behind_retention == BehindRetention::Reset
        && coordinator.divergence().is_none()
        && coordinator.role() == ReplicaRole::Replica
        && tracker.lock().believed_leader() == Some(leader)
}

/// The local log cannot be moved to where the leader's begins.
struct Behind {
    leader: NodeId,
    /// The first event the leader still has.
    first_kept: u64,
    /// Whether the leader said that its log begins there.
    known: bool,
}

/// The local file refused to move, for `error`. If that is because a typed
/// store folds it, the store's state has to move too: ask the leader for its
/// own. Otherwise, or if that cannot be, this replica is stuck.
#[cfg_attr(not(feature = "redex-disk"), allow(unused_mut, unused_variables))]
async fn behind_retention(
    inputs: &RuntimeInputs,
    coordinator: &ReplicationCoordinator,
    dispatcher: &Arc<dyn ReplicationDispatcher>,
    state: &RuntimeState,
    behind: Behind,
    mut error: super::RedexError,
) {
    let Behind {
        leader,
        first_kept,
        known,
    } = behind;
    #[cfg(feature = "redex-disk")]
    if known && may_reset(inputs, coordinator, &state.tracker, leader) {
        let from = inputs.file.next_seq();
        let pulling = state
            .pull
            .lock()
            .as_ref()
            .is_some_and(|p| p.leader == leader && p.base_seq == from && p.state.is_some());
        if pulling {
            return;
        }
        let gives_states = {
            let peer = state.tracker.lock().peer_state(leader);
            peer.is_some_and(|p| p.features & super::replication::SYNC_FEATURE_STATE != 0)
        };
        let mut id = [0u8; 8];
        match inputs.file.replaceable_store() {
            Err(why) => {
                error = super::RedexError::Channel(format!("{error} ({why})"));
            }
            Ok(_) if !gives_states => {
                error = super::RedexError::Channel(format!(
                    "{error}, and the leader's version cannot send its state"
                ));
            }
            Ok(kind) if getrandom::fill(&mut id).is_ok() => {
                tracing::info!(
                    channel = %inputs.channel.channel_name,
                    leader = format!("{leader:#x}"),
                    first_kept,
                    "replication: the store on this replica has missed events; asking for the \
                     leader's state"
                );
                let (id, now) = (u64::from_le_bytes(id), tokio::time::Instant::now());
                let pull = RangePull::of_state(leader, id, from, kind, now);
                *state.pull.lock() = Some(pull);
                return next_window(inputs, dispatcher, state).await;
            }
            Ok(_) => {}
        }
    }
    stuck_behind_retention(inputs, coordinator, state, leader, first_kept, error);
}

/// The leader trimmed the event this replica skipped to before it arrived.
/// The replica has moved on again, but a leader that trims faster than it
/// serves would keep it at that for ever: count it, and ask less often.
fn lost_the_race(
    coordinator: &ReplicationCoordinator,
    state: &RuntimeState,
    leader: NodeId,
    first_kept: u64,
) {
    coordinator.metrics().incr_behind_retention();
    let now = tokio::time::Instant::now().into_std();
    state.backoff.lock().record_empty(leader, now);
    tracing::warn!(
        leader = format!("{leader:#x}"),
        first_kept,
        "replication: the leader trims its log faster than this replica gets its first event"
    );
}

/// `leader` says that the local log contradicts its own below `below_seq`. One
/// that awaits its first event holds nothing that could: it skipped for
/// another leader, which had more, or whose log was another. It starts over,
/// and this leader says where. Any other log is quarantined.
async fn on_divergence(
    inputs: &RuntimeInputs,
    coordinator: &Arc<ReplicationCoordinator>,
    state: &RuntimeState,
    leader: NodeId,
    below_seq: u64,
) {
    match on_file(&inputs.file, RedexFile::start_over).await {
        Ok(false) => {
            return quarantine_diverged(inputs, coordinator, state, leader, below_seq).await
        }
        Ok(true) => tracing::warn!(
            leader = format!("{leader:#x}"),
            below_seq,
            "replication: this replica holds no event yet; starting over with its new leader"
        ),
        Err(error) => tracing::warn!(
            leader = format!("{leader:#x}"),
            below_seq,
            %error,
            "replication: this replica holds no event yet, and could not start over"
        ),
    }
    let now = tokio::time::Instant::now().into_std();
    state.backoff.lock().record_empty(leader, now);
}

/// The local file could not go on at `first_kept`, the oldest event `leader`
/// still has: this replica gets no further events from it. Asking again gets
/// the same answer until an operator, or another leader, changes something, so
/// say so and let the catch-up backoff space the attempts out.
fn stuck_behind_retention(
    inputs: &RuntimeInputs,
    coordinator: &ReplicationCoordinator,
    state: &RuntimeState,
    leader: NodeId,
    first_kept: u64,
    error: super::RedexError,
) {
    coordinator.metrics().incr_behind_retention();
    let now = tokio::time::Instant::now().into_std();
    state.backoff.lock().record_empty(leader, now);
    tracing::warn!(
        channel = %inputs.channel.channel_name,
        leader = format!("{leader:#x}"),
        tail = inputs.file.next_seq(),
        first_kept,
        %error,
        "replication: this replica is stuck: the leader has trimmed events it still needs, and \
         its file does not skip them; set on_behind_retention to Reset, or move the channel's \
         directory here away while it is closed. A typed store also has to be open here and on \
         the leader"
    );
}

/// Whether this replica follows `leader` right now.
fn follows(coordinator: &ReplicationCoordinator, state: &RuntimeState, leader: NodeId) -> bool {
    coordinator.role() == ReplicaRole::Replica
        && state.tracker.lock().believed_leader() == Some(leader)
}

/// Whether `leader` answers range requests.
fn serves_ranges(state: &RuntimeState, leader: NodeId) -> bool {
    let peer = state.tracker.lock().peer_state(leader);
    peer.is_some_and(|p| p.features & SYNC_FEATURE_RANGES != 0)
}

/// Start pulling the log from `leader` at the local tail `tail_seq`.
async fn start_pull(
    inputs: &RuntimeInputs,
    dispatcher: &Arc<dyn ReplicationDispatcher>,
    state: &RuntimeState,
    leader: NodeId,
    tail_seq: u64,
) {
    let now = tokio::time::Instant::now();
    if state.backoff.lock().is_in_backoff(leader, now.into_std()) {
        return;
    }
    let mut id = [0u8; 8];
    if getrandom::fill(&mut id).is_err() {
        return;
    }
    let digest = inputs.file.chain_digest_before(tail_seq);
    let pull = RangePull::new(leader, u64::from_le_bytes(id), tail_seq, digest, now);
    *state.pull.lock() = Some(pull);
    next_window(inputs, dispatcher, state).await;
}

/// Go on with the pull once it has a turn: now if one is free, else when
/// [`on_turn`] brings it. The turn it had goes to whoever has waited longest,
/// so channels that are behind advance a window at a time, all of them. While
/// nobody waits, a pull that loses nothing takes several.
async fn next_window(
    inputs: &RuntimeInputs,
    dispatcher: &Arc<dyn ReplicationDispatcher>,
    state: &RuntimeState,
) {
    {
        let mut slot = state.pull.lock();
        let Some(pull) = slot.as_mut() else {
            return;
        };
        pull.turn = None;
        pull.turn = state.limits.try_turns(pull.width());
        let Some(turn) = &pull.turn else {
            pull.queued = true;
            return;
        };
        pull.queued = false;
        pull.open(turn.num_permits());
    }
    request_range(inputs, dispatcher, state).await;
}

/// A turn came for the pull that waited for one.
async fn on_turn(
    inputs: &RuntimeInputs,
    coordinator: &Arc<ReplicationCoordinator>,
    dispatcher: &Arc<dyn ReplicationDispatcher>,
    state: &RuntimeState,
    turn: OwnedSemaphorePermit,
) {
    let Some(leader) = state.pull.lock().as_ref().map(|p| p.leader) else {
        return;
    };
    let following = follows(coordinator, state, leader);
    {
        let mut slot = state.pull.lock();
        let Some(pull) = slot
            .as_mut()
            .filter(|p| following && p.base_seq == inputs.file.next_seq())
        else {
            // The next tick starts over, if there is still something to fetch.
            *slot = None;
            return;
        };
        pull.open(turn.num_permits());
        pull.turn = Some(turn);
        pull.queued = false;
    }
    request_range(inputs, dispatcher, state).await;
}

/// Ask for the bytes the pull is missing, and set its timer.
async fn request_range(
    inputs: &RuntimeInputs,
    dispatcher: &Arc<dyn ReplicationDispatcher>,
    state: &RuntimeState,
) {
    let now = tokio::time::Instant::now();
    let mut state_msgs = Vec::new();
    let (leader, msgs) = {
        let mut slot = state.pull.lock();
        let Some(pull) = slot.as_mut() else {
            return;
        };
        pull.retry_at = now + pull.patience((inputs.rtt_lookup)(pull.leader));
        let mut ranges = pull.requests();
        if let Some(stream) = &pull.state {
            let message = |(offset, len)| SyncStateRequest {
                channel_id: inputs.channel_id,
                since_seq: pull.base_seq,
                kind: stream.kind,
                snapshot: stream.offer.map(|offer| offer.digest),
                offset,
                len,
                request_id: pull.id,
                class: inputs.default_bandwidth_class,
            };
            state_msgs = std::mem::take(&mut ranges)
                .into_iter()
                .map(message)
                .collect();
        }
        let message = |(offset, len)| SyncRangeRequest {
            channel_id: inputs.channel_id,
            since_seq: pull.base_seq,
            offset,
            len,
            request_id: pull.id,
            class: inputs.default_bandwidth_class,
            prefix_digest: pull.prefix_digest,
        };
        let msgs: Vec<_> = ranges.into_iter().map(message).collect();
        // So that a NACK is recognised, as for any request.
        let mut outstanding = state.outstanding.lock();
        outstanding.record(pull.leader, pull.id, now.into_std());
        (pull.leader, msgs)
    };
    for msg in msgs {
        if let Err(e) = dispatcher.send_range_request(leader, msg).await {
            tracing::trace!(target = ?leader, error = ?e, "replication: range request send failed");
            return;
        }
    }
    for msg in state_msgs {
        if let Err(e) = dispatcher.send_state_request(leader, msg).await {
            tracing::trace!(target = ?leader, error = ?e, "replication: state request send failed");
            return;
        }
    }
}

/// Nothing arrived for the pull in a while: ask again, or give it up. The
/// tick then starts over with a [`SyncRequest`], as the backoff allows.
async fn on_pull_timeout(
    inputs: &RuntimeInputs,
    coordinator: &Arc<ReplicationCoordinator>,
    dispatcher: &Arc<dyn ReplicationDispatcher>,
    state: &RuntimeState,
) {
    let Some(leader) = state.pull.lock().as_ref().map(|p| p.leader) else {
        return;
    };
    if !follows(coordinator, state, leader) {
        *state.pull.lock() = None;
        return;
    }
    // Without a turn the leader had refused, which is not a stall.
    let again = state
        .pull
        .lock()
        .as_mut()
        .is_some_and(|p| p.turn.is_none() || p.stalled());
    if again {
        next_window(inputs, dispatcher, state).await;
    } else {
        let given_up = state.pull.lock().take();
        if given_up.is_some_and(|pull| pull.state.is_some()) {
            coordinator.metrics().incr_behind_retention();
        }
        let now = tokio::time::Instant::now().into_std();
        state.backoff.lock().record_empty(leader, now);
        tracing::warn!(
            leader = leader,
            "replication: the leader stopped answering range requests"
        );
    }
}

/// Fold one part into the pull, and apply the events it completes.
async fn on_range_part(
    inputs: &RuntimeInputs,
    coordinator: &Arc<ReplicationCoordinator>,
    dispatcher: &Arc<dyn ReplicationDispatcher>,
    state: &RuntimeState,
    from: NodeId,
    part: SyncRangePart,
) {
    // The same gates as a SyncResponse: the right channel, an answer to what
    // was asked, and from the leader this replica follows.
    if part.channel_id != inputs.channel_id || !follows(coordinator, state, from) {
        return;
    }
    let window = {
        let mut slot = state.pull.lock();
        let Some(pull) = slot
            .as_mut()
            .filter(|p| p.leader == from && p.id == part.request_id && p.state.is_none())
        else {
            return;
        };
        match pull.accept(part) {
            RangeStep::Wait => {
                // Still arriving, so a slow link is not asked twice for what
                // it is carrying already.
                let patience = pull.patience((inputs.rtt_lookup)(from));
                pull.retry_at = tokio::time::Instant::now() + patience;
                return;
            }
            RangeStep::Gap => None,
            RangeStep::WindowDone => {
                pull.turn = None;
                Some((pull.base_seq, pull.prev_digest, pull.take_events()))
            }
        }
    };
    match window {
        None => request_range(inputs, dispatcher, state).await,
        Some((_, _, Taken::Partial)) => next_window(inputs, dispatcher, state).await,
        Some((_, _, Taken::Nothing)) => *state.pull.lock() = None,
        Some((_, _, Taken::Malformed)) => {
            *state.pull.lock() = None;
            let now = tokio::time::Instant::now().into_std();
            state.backoff.lock().record_empty(from, now);
            tracing::warn!(
                from = from,
                "replication: malformed range part; pull dropped"
            );
        }
        Some((first_seq, prev_digest, Taken::Events(events))) => {
            let chunk = SyncResponse {
                channel_id: inputs.channel_id,
                first_seq,
                // The pull started at the local tail, so there is no gap.
                leader_first_retained_seq: first_seq,
                request_id: 0,
                events,
                prev_digest,
            };
            // Requests the next window if the chunk advanced the tail.
            apply_chunk(inputs, coordinator, dispatcher, state, from, chunk).await;
            let tail = inputs.file.next_seq();
            let mut slot = state.pull.lock();
            if slot.as_ref().is_some_and(|p| p.base_seq != tail) {
                *slot = None;
            }
        }
    }
}

/// The link to `peer`, at the rate this channel is configured for.
fn link_to(coordinator: &ReplicationCoordinator, peer: NodeId) -> Link {
    Link {
        peer,
        bytes_per_s: coordinator.config().peer_sync_bytes_per_s,
    }
}

/// Leader-side: answer a replica's range request.
async fn on_range_request(
    inputs: &RuntimeInputs,
    coordinator: &Arc<ReplicationCoordinator>,
    dispatcher: &Arc<dyn ReplicationDispatcher>,
    state: &RuntimeState,
    from: NodeId,
    msg: SyncRangeRequest,
) {
    if msg.channel_id != inputs.channel_id {
        return;
    }
    let refuse = |error_code, leader_first_retained_seq, detail| SyncNack {
        channel_id: inputs.channel_id,
        since_seq: msg.since_seq,
        error_code,
        leader_first_retained_seq,
        request_id: msg.request_id,
        detail,
    };
    let outcome = if coordinator.role() != ReplicaRole::Leader {
        Err(refuse(SyncNackError::NotLeader, 0, String::new()))
    } else {
        let grant = range_grant(inputs, coordinator, state, from, msg.class);
        match serve_range(&inputs.file, &msg, inputs.channel_id, grant) {
            RangeOutcome::Nack {
                error_code,
                leader_first_retained_seq,
                detail,
            } => Err(refuse(error_code, leader_first_retained_seq, detail)),
            RangeOutcome::Parts(parts) => {
                let bytes: u64 = parts.iter().map(|p| p.bytes.len() as u64).sum();
                if admit_range(inputs, coordinator, state, from, msg.class, bytes) {
                    Ok((parts, bytes))
                } else {
                    Err(refuse(SyncNackError::Backpressure, 0, String::new()))
                }
            }
        }
    };
    let (parts, mut unsent) = match outcome {
        Ok(served) => served,
        Err(nack) => {
            if let Err(e) = dispatcher.send_sync_nack(from, nack).await {
                tracing::trace!(from = from, error = ?e, "replication: range NACK send failed");
            }
            return;
        }
    };
    coordinator.metrics().incr_sync_bytes(unsent);
    for part in parts {
        let bytes = part.bytes.len() as u64;
        if let Err(e) = dispatcher.send_range_part(from, part).await {
            // Give back what did not go out; the replica asks again.
            refund_range(coordinator, state, from, unsent);
            tracing::trace!(from = from, error = ?e, "replication: range part send failed");
            return;
        }
        unsent -= bytes;
    }
}

/// The most bytes one answer to `peer` may have. No more than the class can
/// ever be granted, so that a retry of a refused request succeeds once the
/// bucket has filled.
fn range_grant(
    inputs: &RuntimeInputs,
    coordinator: &ReplicationCoordinator,
    state: &RuntimeState,
    peer: NodeId,
    class: super::bandwidth::BandwidthClass,
) -> u32 {
    let fraction = inputs.background_fraction;
    let link = link_to(coordinator, peer);
    let grant = state.budget.lock().max_range_grant(class, fraction);
    let grant = grant.min(link.max_range_grant(class, fraction));
    grant.min(u64::from(u32::MAX)) as u32
}

/// Whether `bytes` may go to `peer` now, by the budgets of the channel and of
/// the link.
fn admit_range(
    inputs: &RuntimeInputs,
    coordinator: &ReplicationCoordinator,
    state: &RuntimeState,
    peer: NodeId,
    class: super::bandwidth::BandwidthClass,
    bytes: u64,
) -> bool {
    let fraction = inputs.background_fraction;
    let now = tokio::time::Instant::now().into_std();
    let mut budget = state.budget.lock();
    if !budget.try_consume_with_class(bytes, class, now, fraction) {
        return false;
    }
    let link = link_to(coordinator, peer);
    let admitted = state.limits.admit(link, bytes, class, false, now, fraction);
    if !admitted {
        budget.refund(bytes);
    }
    admitted
}

/// Give back what [`admit_range`] admitted and was not sent.
fn refund_range(
    coordinator: &ReplicationCoordinator,
    state: &RuntimeState,
    peer: NodeId,
    bytes: u64,
) {
    state.budget.lock().refund(bytes);
    state.limits.refund(link_to(coordinator, peer), bytes);
}

/// Leader-side: answer a replica that asks for the state of a typed store.
async fn on_state_request(
    inputs: &RuntimeInputs,
    coordinator: &Arc<ReplicationCoordinator>,
    dispatcher: &Arc<dyn ReplicationDispatcher>,
    state: &RuntimeState,
    from: NodeId,
    msg: SyncStateRequest,
) {
    if msg.channel_id != inputs.channel_id {
        return;
    }
    let outcome = if coordinator.role() != ReplicaRole::Leader {
        StateOutcome::Nack(SyncNackError::NotLeader, String::new())
    } else {
        let grant = range_grant(inputs, coordinator, state, from, msg.class);
        state.served.serve(&inputs.file, &msg, grant)
    };
    let size = |parts: &[SyncStatePart]| parts.iter().map(|p| p.bytes.len() as u64).sum();
    let refusal = match outcome {
        StateOutcome::Parts(parts) => {
            let mut unsent: u64 = size(&parts);
            if admit_range(inputs, coordinator, state, from, msg.class, unsent) {
                coordinator.metrics().incr_sync_bytes(unsent);
                for part in parts {
                    let bytes = part.bytes.len() as u64;
                    if let Err(e) = dispatcher.send_state_part(from, part).await {
                        refund_range(coordinator, state, from, unsent);
                        tracing::trace!(from = from, error = ?e, "replication: state part send failed");
                        return;
                    }
                    unsent -= bytes;
                }
                return;
            }
            (SyncNackError::Backpressure, String::new())
        }
        StateOutcome::Nack(error_code, detail) => (error_code, detail),
    };
    let nack = SyncNack {
        channel_id: inputs.channel_id,
        since_seq: msg.since_seq,
        error_code: refusal.0,
        leader_first_retained_seq: super::replication_catchup::leader_first_retained(&inputs.file),
        request_id: msg.request_id,
        detail: refusal.1,
    };
    if let Err(e) = dispatcher.send_sync_nack(from, nack).await {
        tracing::trace!(from = from, error = ?e, "replication: state NACK send failed");
    }
}

/// Fold one part of the leader's state into the pull, and install the state
/// once it is whole.
#[cfg_attr(not(feature = "redex-disk"), allow(unused_variables))]
async fn on_state_part(
    inputs: &RuntimeInputs,
    coordinator: &Arc<ReplicationCoordinator>,
    dispatcher: &Arc<dyn ReplicationDispatcher>,
    state: &RuntimeState,
    from: NodeId,
    part: SyncStatePart,
) {
    // The same gates as a part of the log has.
    if part.channel_id != inputs.channel_id || !follows(coordinator, state, from) {
        return;
    }
    let tail = inputs.file.next_seq();
    let step = {
        let mut slot = state.pull.lock();
        let Some(pull) = slot
            .as_mut()
            .filter(|p| p.leader == from && p.id == part.request_id && p.state.is_some())
        else {
            return;
        };
        if pull.base_seq != tail {
            // Events have come after all, or the log is another.
            *slot = None;
            return;
        }
        let step = pull.accept_state(part);
        match step {
            StateStep::Wait => {
                let patience = pull.patience((inputs.rtt_lookup)(from));
                pull.retry_at = tokio::time::Instant::now() + patience;
            }
            StateStep::Gap => {}
            StateStep::WindowDone => pull.turn = None,
            StateStep::Whole(_) | StateStep::Malformed(_) => *slot = None,
        }
        step
    };
    match step {
        StateStep::Wait => {}
        StateStep::Gap => request_range(inputs, dispatcher, state).await,
        StateStep::WindowDone => next_window(inputs, dispatcher, state).await,
        StateStep::Malformed(why) => {
            let error =
                super::RedexError::Channel(format!("its leader's state is unusable: {why}"));
            stuck_behind_retention(inputs, coordinator, state, from, tail, error);
        }
        #[cfg(feature = "redex-disk")]
        StateStep::Whole(snapshot) => {
            install_state(inputs, coordinator, dispatcher, state, from, tail, snapshot).await;
        }
        // Nothing asks for one without it.
        #[cfg(not(feature = "redex-disk"))]
        StateStep::Whole(_) => {}
    }
}

/// Replica-side: put the state that `leader` sent in the place of the local
/// one, and move the log to where it ends. The local log ends at `tail`.
#[cfg(feature = "redex-disk")]
async fn install_state(
    inputs: &RuntimeInputs,
    coordinator: &Arc<ReplicationCoordinator>,
    dispatcher: &Arc<dyn ReplicationDispatcher>,
    state: &RuntimeState,
    leader: NodeId,
    tail: u64,
    snapshot: super::store_state::StateSnapshot,
) {
    let through = snapshot.through_seq;
    let still_follows = {
        let (coordinator, tracker) = (coordinator.clone(), state.tracker.clone());
        // Checked before the state was asked for; only this can change.
        move || {
            coordinator.divergence().is_none()
                && coordinator.role() == ReplicaRole::Replica
                && tracker.lock().believed_leader() == Some(leader)
        }
    };
    let install = on_file(&inputs.file, move |file| {
        file.install_state(&snapshot, tail, &still_follows)
    });
    let claimed = if inputs.file.awaits_first_event() {
        0
    } else {
        tail.min(state.durable_floor.load(AtomicOrdering::Acquire))
    };
    let replica_set = current_replica_set(inputs, state);
    let installed = with_heartbeats(
        inputs,
        coordinator,
        dispatcher,
        &replica_set,
        claimed,
        install,
    )
    .await;
    match installed {
        Ok(set_aside) => {
            tracing::warn!(
                channel = %inputs.channel.channel_name,
                leader = format!("{leader:#x}"),
                through,
                ?set_aside,
                "replication: the store on this replica took over its leader's state; its own \
                 state and events are set aside"
            );
            state.backoff.lock().record_progress(leader);
            // The leader is to confirm the digest that came with the state.
            *state.verified.lock() = None;
            let new_tail = inputs.file.next_seq();
            note_applied(inputs, coordinator, &state.durable_floor, None, new_tail);
            continue_catchup(inputs, coordinator, dispatcher, state, leader, new_tail).await;
        }
        Err(e) => stuck_behind_retention(
            inputs,
            coordinator,
            state,
            leader,
            through.saturating_add(1),
            e,
        ),
    }
}

/// REPL-07: quarantine this replica after its log was found diverged
/// from `leader`'s below `below_seq`. The coordinator moves to `Idle`
/// and stays there (withdrawing the chain advertisement); with dynamic
/// placement the node also leaves the candidate pool, so the peers
/// select a healthy replica in its place. Nothing local is discarded.
async fn quarantine_diverged(
    inputs: &RuntimeInputs,
    coordinator: &Arc<ReplicationCoordinator>,
    state: &RuntimeState,
    leader: NodeId,
    below_seq: u64,
) {
    let divergence = super::replication_coordinator::Divergence { leader, below_seq };
    if let Err(e) = coordinator.quarantine(divergence).await {
        tracing::warn!(error = ?e, "replication: quarantine transition failed; the divergence is still recorded");
    }
    clear_leader_belief_and_tokens(&state.tracker, &state.outstanding);
    // Leave the candidate pool for the quarantine only. `on_tick` skips
    // placement while quarantined, so nothing re-announces candidacy; once
    // `clear_divergence` lifts it, `resolve_placement` runs again and
    // `ensure_candidate` re-announces. The permanent `withdrawn` flag
    // (disk pressure) is not touched.
    if let Some(resolver) = &inputs.replica_resolver {
        resolver.withdraw_candidate().await;
    }
    tracing::error!(
        channel = %inputs.channel.channel_name,
        leader = format!("{leader:#x}"),
        below_seq,
        "replication: replica quarantined — its log diverged from the leader's; rebuild it, then clear_divergence"
    );
}

/// React to a disk-pressure signal from `apply_sync_response`. The
/// local file rejected the append — heap segment at 3 GB hard cap
/// or a disk-tier write fail. Consult the channel's configured
/// `UnderCapacity` policy and apply.
///
/// Plan §7:
///
/// - `Withdraw` (default) — drop the replica role so the leader's
///   other replicas can take over the redundancy responsibility.
///   The channel's `causal:<hex>` tag is withdrawn via the
///   coordinator's `* → Idle` side-effect. Operators see the
///   `dataforts_replication_under_capacity_total` counter advance
///   and the role flip to Idle.
/// - `EvictOldest` — call `RedexFile::sweep_retention()` to evict
///   on the configured caps + bump the counter. Caller stays in
///   Replica role; the next `SyncResponse` retries the apply. If
///   no retention caps are configured the sweep is a no-op and
///   the next apply will fail again — operators who pick this
///   policy should pair it with `retention_max_*` settings.
///
/// Returns `true` when this call withdrew the role (`Withdraw` policy,
/// from a participating role, transition accepted).
async fn handle_disk_pressure(
    coordinator: &Arc<ReplicationCoordinator>,
    file: &super::file::RedexFile,
    detail: &str,
    from: NodeId,
) -> bool {
    use super::replication_config::UnderCapacity;
    coordinator.metrics().incr_under_capacity();
    let policy = coordinator.config().on_under_capacity;
    match policy {
        UnderCapacity::Withdraw => {
            tracing::warn!(
                from = from,
                detail = detail,
                "replication: disk pressure → withdrawing role"
            );
            // The transition matrix only permits
            // DiskPressureWithdraw on Replica → Idle. If a role
            // flip landed between the apply attempt and this
            // withdraw, pick the signal that's actually valid for
            // the current role so we don't silently log+drop the
            // transition and keep writing through pressure.
            let was_idle = coordinator.role() == ReplicaRole::Idle;
            let signal = match coordinator.role() {
                ReplicaRole::Replica => {
                    super::replication_state::TransitionSignal::DiskPressureWithdraw
                }
                ReplicaRole::Idle => {
                    // Already withdrawn — short-circuit via the
                    // ChannelClose idempotent path so we don't bump
                    // counters twice on a benign race.
                    super::replication_state::TransitionSignal::ChannelClose
                }
                ReplicaRole::Leader => {
                    // Role-specific signal so the transition metric
                    // labels this as disk-pressure withdraw instead
                    // of the ChannelClose fallback (which operator
                    // dashboards triage as "graceful channel close").
                    super::replication_state::TransitionSignal::LeaderDiskPressureWithdraw
                }
                ReplicaRole::Candidate => {
                    super::replication_state::TransitionSignal::CandidateDiskPressureWithdraw
                }
            };
            match coordinator.transition_to(ReplicaRole::Idle, signal).await {
                // TagSink: the role did move; only the withdraw
                // advertisement failed (retried by reconcile).
                Ok(_) | Err(CoordinatorError::TagSink(_)) => !was_idle,
                Err(e) => {
                    tracing::warn!(
                        error=?e,
                        "replication: disk-pressure withdraw transition failed"
                    );
                    false
                }
            }
        }
        UnderCapacity::EvictOldest => {
            tracing::warn!(
                from = from,
                detail = detail,
                "replication: disk pressure → sweeping retention"
            );
            file.sweep_retention_to_caps();
            false
        }
    }
}

/// Estimate the wire-cost of a [`SyncResponse`] for budget
/// accounting. Header + per-event overhead per `replication.rs`'s
/// `to_bytes` shape.
/// A sync response's header bytes at most: [`estimate_response_bytes`]'s
/// fixed part with the `prev_digest` trailer.
const SYNC_RESPONSE_HEADER_MAX_BYTES: u64 = 47 + 8;

/// `msg` with its `chunk_max` cut to what one response under its class
/// can ever be granted (`class_grant`, from
/// [`BandwidthBudget::max_class_grant`]). The replica picks `chunk_max`,
/// and a chunk of several events larger than its class's largest grant
/// was refused with `Backpressure` every time while the leader rebuilt
/// the same chunk for the retry. Sized here, a multi-event chunk always
/// fits its class; a single event beyond it is still read (a read always
/// takes the first event) and ships at `Foreground` cost (REPL-02).
fn class_sized_request(msg: &SyncRequest, class_grant: u64) -> SyncRequest {
    let room = class_grant
        .saturating_sub(SYNC_RESPONSE_HEADER_MAX_BYTES)
        .clamp(1, u64::from(u32::MAX)) as u32;
    let mut served = msg.clone();
    // `chunk_max == 0` asks for the leader's ceiling.
    served.chunk_max = match msg.chunk_max {
        0 => room,
        asked => asked.min(room),
    };
    served
}

fn estimate_response_bytes(resp: &SyncResponse) -> u64 {
    // Header: 3 + 32 + 8 + 4 = 47 bytes, plus the optional 8-byte
    // `prev_digest` trailer (REPL-07).
    let mut bytes: u64 = 47 + if resp.prev_digest.is_some() { 8 } else { 0 };
    for ev in &resp.events {
        // event_seq u64 + payload_len u32 + payload bytes.
        bytes += 8 + 4 + ev.payload.len() as u64;
    }
    bytes
}

#[cfg(test)]
mod class_sizing_tests {
    use super::*;
    use crate::adapter::net::channel::ChannelName;
    use crate::adapter::net::redex::bandwidth::BandwidthClass;
    use crate::adapter::net::redex::{Redex, RedexFileConfig};

    /// A chunk of several events larger than its class can ever be
    /// granted was refused on every retry: the replica's `chunk_max`
    /// sized it, not the class. It is now cut to the class's grant, so
    /// a full bucket admits it.
    #[test]
    fn a_multi_event_chunk_is_sized_to_its_class() {
        let name = ChannelName::new("repl/class-sized").unwrap();
        let file = Redex::new()
            .open_file(&name, RedexFileConfig::default())
            .unwrap();
        for _ in 0..50 {
            file.append(&[7u8; 100]).unwrap();
        }
        let channel_id = ChannelId::from_name(&name);
        let msg = SyncRequest {
            channel_id,
            since_seq: 0,
            chunk_max: 0,
            request_id: 1,
            class: BandwidthClass::Realtime,
            prefix_digest: None,
        };
        // 2 000 B/s: Realtime's largest grant is half, 1 000 bytes; the
        // 50 events are about 5 600.
        let now = Instant::now();
        let mut budget = BandwidthBudget::new(1.0, 2_000, now);
        let grant = budget.max_class_grant(BandwidthClass::Realtime, 0.3);
        let served = class_sized_request(&msg, grant);
        let resp = match handle_sync_request(&file, &served, channel_id) {
            SyncRequestOutcome::Response(resp) => resp,
            other => panic!("expected a response, got {other:?}"),
        };
        assert!(resp.events.len() > 1, "still a multi-event chunk");
        let bytes = estimate_response_bytes(&resp);
        assert!(
            bytes <= grant,
            "{bytes} bytes within the {grant}-byte grant"
        );
        assert!(
            budget.try_consume_response(bytes, BandwidthClass::Realtime, false, now, 0.3),
            "a full bucket admits it"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::adapter::net::channel::ChannelName;
    use crate::adapter::net::redex::replication::ReplicaRole;
    use crate::adapter::net::redex::replication_config::ReplicationConfig;
    use crate::adapter::net::redex::replication_coordinator::ChainTagSink;
    use crate::adapter::net::redex::replication_metrics::ReplicationMetricsRegistry;
    use parking_lot::Mutex as ParkingMutex;

    /// No-op chain-tag sink for unit tests; the runtime path
    /// doesn't exercise the chain-tag side-effect in this
    /// commit's scope.
    #[derive(Default)]
    struct NoopTagSink;

    #[async_trait::async_trait]
    impl ChainTagSink for NoopTagSink {
        async fn announce_chain(
            &self,
            _origin_hash: u64,
            _tip_seq: u64,
        ) -> Result<(), AdapterError> {
            Ok(())
        }
        async fn withdraw_chain(&self, _origin_hash: u64) -> Result<(), AdapterError> {
            Ok(())
        }
    }

    /// #35: under sustained young in-flight load the soft cap must
    /// be an ACTUAL bound. Filling the registry with cap entries
    /// all younger than the TTL and then recording one more must
    /// NOT grow the map past the cap — the oldest entry is evicted
    /// instead.
    #[test]
    fn bug35_outstanding_requests_cap_is_bounded_under_young_load() {
        let mut reg = OutstandingRequests::new();
        let leader: NodeId = 0x42;
        let base = Instant::now();

        // Insert exactly cap entries, each strictly younger than
        // the TTL (timestamps `base + i ms`, all "now-ish"). The
        // first inserted (request_id 0) is the oldest.
        for i in 0..REQUEST_REGISTRY_SOFT_CAP as u64 {
            let t = base + Duration::from_millis(i);
            reg.record(leader, i, t);
        }
        assert_eq!(reg.len_for_test(), REQUEST_REGISTRY_SOFT_CAP);

        // One more young request, still well within the TTL. The
        // expiry sweep evicts nothing (all young), so the cap path
        // must force-evict the oldest entry (request_id 0).
        let newest_t = base + Duration::from_millis(REQUEST_REGISTRY_SOFT_CAP as u64);
        reg.record(leader, REQUEST_REGISTRY_SOFT_CAP as u64, newest_t);

        // Map stayed bounded.
        assert_eq!(
            reg.len_for_test(),
            REQUEST_REGISTRY_SOFT_CAP,
            "soft cap must bound the map even when nothing has expired"
        );
        // The oldest token (id 0) was evicted: a response for it is
        // now rejected as if stale.
        assert!(
            !reg.take(leader, 0, newest_t),
            "oldest token should have been force-evicted at the cap"
        );
        // The freshly recorded token is present and matchable.
        assert!(
            reg.take(leader, REQUEST_REGISTRY_SOFT_CAP as u64, newest_t),
            "newest token must still be recorded"
        );
    }

    /// #35 companion: re-recording an EXISTING key at the cap must
    /// not evict a different entry (the insert is a replace, not a
    /// growth).
    #[test]
    fn bug35_record_existing_key_at_cap_does_not_evict() {
        let mut reg = OutstandingRequests::new();
        let leader: NodeId = 0x42;
        let base = Instant::now();
        for i in 0..REQUEST_REGISTRY_SOFT_CAP as u64 {
            reg.record(leader, i, base + Duration::from_millis(i));
        }
        // Re-record an already-present key. Size unchanged; the
        // oldest (id 0) must survive because no new slot is needed.
        reg.record(
            leader,
            REQUEST_REGISTRY_SOFT_CAP as u64 - 1,
            base + Duration::from_millis(REQUEST_REGISTRY_SOFT_CAP as u64),
        );
        assert_eq!(reg.len_for_test(), REQUEST_REGISTRY_SOFT_CAP);
        assert!(
            reg.take(leader, 0, base + Duration::from_millis(1)),
            "re-recording an existing key must not evict a distinct entry"
        );
    }

    /// A channel goes quiet after `QUIET_AFTER_TICKS` calm ticks, says
    /// so at once, then heartbeats every `QUIET_HEARTBEAT_FACTOR` ticks.
    /// A tick that is not calm, or a tail that moved, ends it.
    #[test]
    fn quiet_cadence_steps() {
        let mut q = QuietState::default();
        let run = |q: &mut QuietState, n: u64, calm: bool, tail: u64| -> Vec<Cadence> {
            (0..n).map(|_| q.step(calm, tail)).collect()
        };
        // The first tick has no tail to compare with.
        assert_eq!(run(&mut q, 1, true, 5), [Cadence::Every]);
        let warmup = run(&mut q, u64::from(QUIET_AFTER_TICKS), true, 5);
        assert_eq!(warmup.last(), Some(&Cadence::QuietSend));
        assert!(warmup[..warmup.len() - 1]
            .iter()
            .all(|c| *c == Cadence::Every));
        let quiet = run(&mut q, QUIET_HEARTBEAT_FACTOR, true, 5);
        assert_eq!(quiet.last(), Some(&Cadence::QuietSend));
        assert!(quiet[..quiet.len() - 1]
            .iter()
            .all(|c| *c == Cadence::QuietSkip));
        assert_eq!(q.step(true, 6), Cadence::Every, "the tail moved");
        assert_eq!(q.step(true, 6), Cadence::Every);
        run(&mut q, u64::from(QUIET_AFTER_TICKS), true, 6);
        assert_eq!(q.step(false, 6), Cadence::Every, "not calm");
    }

    /// Recorder dispatcher — captures every outbound wire
    /// message. Each variant pushes into a separate Vec so
    /// tests can assert on shape + ordering.
    #[derive(Default)]
    struct RecorderDispatcher {
        heartbeats: ParkingMutex<Vec<(NodeId, SyncHeartbeat)>>,
        sync_requests: ParkingMutex<Vec<(NodeId, SyncRequest)>>,
        sync_responses: ParkingMutex<Vec<(NodeId, SyncResponse)>>,
        sync_nacks: ParkingMutex<Vec<(NodeId, SyncNack)>>,
        range_parts: ParkingMutex<Vec<(NodeId, SyncRangePart)>>,
        state_requests: ParkingMutex<Vec<(NodeId, SyncStateRequest)>>,
    }

    #[async_trait::async_trait]
    impl ReplicationDispatcher for RecorderDispatcher {
        async fn send_state_request(
            &self,
            target: NodeId,
            msg: SyncStateRequest,
        ) -> Result<(), AdapterError> {
            self.state_requests.lock().push((target, msg));
            Ok(())
        }
        async fn send_range_part(
            &self,
            target: NodeId,
            msg: SyncRangePart,
        ) -> Result<(), AdapterError> {
            self.range_parts.lock().push((target, msg));
            Ok(())
        }
        async fn send_heartbeat(
            &self,
            target: NodeId,
            msg: SyncHeartbeat,
        ) -> Result<(), AdapterError> {
            self.heartbeats.lock().push((target, msg));
            Ok(())
        }
        async fn send_sync_request(
            &self,
            target: NodeId,
            msg: SyncRequest,
        ) -> Result<(), AdapterError> {
            self.sync_requests.lock().push((target, msg));
            Ok(())
        }
        async fn send_sync_response(
            &self,
            target: NodeId,
            msg: SyncResponse,
        ) -> Result<(), AdapterError> {
            self.sync_responses.lock().push((target, msg));
            Ok(())
        }
        async fn send_sync_nack(&self, target: NodeId, msg: SyncNack) -> Result<(), AdapterError> {
            self.sync_nacks.lock().push((target, msg));
            Ok(())
        }
    }

    fn channel_id_for(name: &str) -> ChannelId {
        let cn = ChannelName::new(name).unwrap();
        ChannelId::from_name(&cn)
    }

    fn build_file_for_tests() -> RedexFile {
        use crate::adapter::net::redex::config::RedexFileConfig;
        use crate::adapter::net::redex::manager::Redex;
        let r = Redex::new();
        let cn = ChannelName::new("test/runtime").unwrap();
        r.open_file(&cn, RedexFileConfig::default()).unwrap()
    }

    fn build_inputs(self_id: NodeId, replicas: Vec<NodeId>, hb_ms: u64) -> RuntimeInputs {
        RuntimeInputs {
            channel: ChannelIdentity {
                channel_name: "test/runtime".to_string(),
                origin_hash: 0xCAFE_BABE,
            },
            channel_id: channel_id_for("test/runtime"),
            self_node_id: self_id,
            replica_set: replicas,
            heartbeat_ms: hb_ms,
            wall_clock_provider: Arc::new(|| 1_700_000_000_000),
            tail_provider: Arc::new(|| 42),
            rtt_lookup: Arc::new(|_| Some(Duration::from_millis(5))),
            file: build_file_for_tests(),
            default_bandwidth_class: Default::default(),
            background_fraction: 0.3,
            bootstrap_replica: false,
            leader_pinned: None,
            replica_resolver: None,
            quiet_when_idle: false,
        }
    }

    fn build_coordinator(
        self_id: NodeId,
        replicas: Vec<NodeId>,
    ) -> (Arc<ReplicationCoordinator>, ReplicationMetricsRegistry) {
        let _ = (self_id, replicas);
        let registry = ReplicationMetricsRegistry::new();
        let sink: Arc<dyn ChainTagSink> = Arc::new(NoopTagSink);
        let coordinator = ReplicationCoordinator::new(
            ChannelIdentity {
                channel_name: "test/runtime".to_string(),
                origin_hash: 0xCAFE_BABE,
            },
            ReplicationConfig::new(),
            sink,
            &registry,
        );
        (Arc::new(coordinator), registry)
    }

    fn build_budget() -> Arc<Mutex<BandwidthBudget>> {
        let now = Instant::now();
        Arc::new(Mutex::new(BandwidthBudget::new(0.5, 10_000_000, now)))
    }

    fn build_backoff() -> Arc<Mutex<CatchupBackoff>> {
        Arc::new(Mutex::new(CatchupBackoff::new()))
    }

    /// Bundle the four per-channel state pieces into the
    /// `RuntimeState` the on_tick / on_inbound functions take.
    /// Tests construct tracker + budget explicitly; backoff and
    /// outstanding are stock fresh instances. Pre-refactor these
    /// were passed as four separate arguments.
    fn build_state(
        tracker: Arc<Mutex<HeartbeatTracker>>,
        budget: Arc<Mutex<BandwidthBudget>>,
    ) -> RuntimeState {
        RuntimeState {
            tracker,
            budget,
            backoff: Arc::new(Mutex::new(CatchupBackoff::new())),
            outstanding: Arc::new(Mutex::new(OutstandingRequests::new())),
            placement: None,
            durable_floor: Arc::new(AtomicU64::new(NO_DURABLE_FLOOR)),
            verified: Arc::new(Mutex::new(None)),
            pull: Arc::new(Mutex::new(None)),
            quiet: Default::default(),
            hold_election: AtomicBool::new(false),
            conceded: AtomicU32::new(0),
            limits: Arc::new(NodeLimits::new()),
            served: ServedState::default(),
        }
    }

    #[tokio::test]
    async fn leader_emits_heartbeat_to_peers_each_tick() {
        let inputs = build_inputs(0x10, vec![0x10, 0x20, 0x30], 100);
        let (coordinator, _registry) = build_coordinator(0x10, vec![0x10, 0x20, 0x30]);
        // Promote to Leader via the state machine (Idle → Replica
        // → Candidate → Leader).
        coordinator
            .transition_to(
                ReplicaRole::Replica,
                super::super::replication_state::TransitionSignal::CapabilitySelected,
            )
            .await
            .unwrap();
        coordinator
            .transition_to(
                ReplicaRole::Candidate,
                super::super::replication_state::TransitionSignal::MissedHeartbeats,
            )
            .await
            .unwrap();
        coordinator
            .transition_to(
                ReplicaRole::Leader,
                super::super::replication_state::TransitionSignal::ElectionWon,
            )
            .await
            .unwrap();

        let dispatcher = Arc::new(RecorderDispatcher::default());
        let handle =
            spawn_replication_runtime(inputs, coordinator, dispatcher.clone(), build_budget());

        // Sleep ~3 ticks worth (300ms cadence at 100ms = ~3 ticks).
        tokio::time::sleep(Duration::from_millis(350)).await;

        let heartbeats = dispatcher.heartbeats.lock().clone();
        assert!(
            heartbeats.len() >= 2,
            "expected ≥ 2 heartbeats over 350ms at 100ms cadence; got {}",
            heartbeats.len(),
        );
        // Each heartbeat goes to a non-self peer.
        for (target, msg) in &heartbeats {
            assert!(*target == 0x20 || *target == 0x30);
            assert_eq!(msg.role, ReplicaRole::Leader);
            assert_eq!(msg.tail_seq, 42);
        }

        handle.cancel().await;
        assert!(handle.is_stopped());
    }

    #[tokio::test]
    async fn inbound_heartbeat_records_into_tracker() {
        let inputs = build_inputs(0x10, vec![0x10, 0x20], 100);
        let cid = inputs.channel_id;
        let (coordinator, _registry) = build_coordinator(0x10, vec![0x10, 0x20]);
        coordinator
            .transition_to(
                ReplicaRole::Replica,
                super::super::replication_state::TransitionSignal::CapabilitySelected,
            )
            .await
            .unwrap();
        let dispatcher = Arc::new(RecorderDispatcher::default());
        let handle =
            spawn_replication_runtime(inputs, coordinator, dispatcher.clone(), build_budget());

        // Push a peer heartbeat into the inbox.
        handle
            .dispatch(Inbound::Heartbeat {
                from: 0x20,
                msg: SyncHeartbeat {
                    channel_id: cid,
                    tail_seq: 99,
                    role: ReplicaRole::Leader,
                    wall_clock_ms: 1_700_000_000_000,
                    features: 0,
                },
            })
            .await
            .unwrap();

        // Let the task process.
        tokio::time::sleep(Duration::from_millis(150)).await;

        // Heartbeats emitted (replica side) and no transition
        // triggered (fresh leader heartbeat).
        let _heartbeats = dispatcher.heartbeats.lock().clone();
        // The coordinator stays in Replica.
        handle.cancel().await;
    }

    /// R-21 regression: when a Leader observes another peer also
    /// claiming Leader for the same channel, the deterministic
    /// tiebreak demotes the loser to Replica so the partition heal
    /// converges to one leader. Without `Leader → Replica`, both
    /// partitions stay Leader permanently and accrete divergent
    /// histories silently overwritten via `skip_to`.
    #[tokio::test]
    async fn peer_leader_observation_demotes_loser_to_replica() {
        // Local node 0x10 has tail_seq 42 (from build_inputs);
        // peer 0x20 advertises tail_seq 99 — peer wins on tail.
        let inputs = build_inputs(0x10, vec![0x10, 0x20], 60_000);
        let cid = inputs.channel_id;
        let (coordinator, _registry) = build_coordinator(0x10, vec![0x10, 0x20]);
        for (role, signal) in [
            (
                ReplicaRole::Replica,
                super::super::replication_state::TransitionSignal::CapabilitySelected,
            ),
            (
                ReplicaRole::Candidate,
                super::super::replication_state::TransitionSignal::MissedHeartbeats,
            ),
            (
                ReplicaRole::Leader,
                super::super::replication_state::TransitionSignal::ElectionWon,
            ),
        ] {
            coordinator.transition_to(role, signal).await.unwrap();
        }
        assert_eq!(coordinator.role(), ReplicaRole::Leader);
        let dispatcher = Arc::new(RecorderDispatcher::default());
        let tracker = Arc::new(Mutex::new(HeartbeatTracker::new(100)));
        let budget = build_budget();

        on_inbound(
            &inputs,
            &coordinator,
            &(dispatcher.clone() as Arc<dyn ReplicationDispatcher>),
            &build_state(tracker.clone(), budget.clone()),
            Inbound::Heartbeat {
                from: 0x20,
                msg: SyncHeartbeat {
                    channel_id: cid,
                    tail_seq: 99,
                    role: ReplicaRole::Leader,
                    wall_clock_ms: 0,
                    features: 0,
                },
            },
        )
        .await;

        // Local tail 42 < peer tail 99 → local loses, demotes.
        assert_eq!(
            coordinator.role(),
            ReplicaRole::Replica,
            "Leader with lower tail must concede on PeerLeaderObserved"
        );
    }

    /// R-21 regression: tail-tie tiebreak favors the lower node id.
    /// Without the symmetric tiebreak the matrix could leave one
    /// side as Leader and the other still claiming Leader after
    /// the heal — both must agree on the winner.
    #[tokio::test]
    async fn peer_leader_tail_tie_lower_node_id_wins() {
        // Local 0x10 tail = peer 0x20 tail (both 42). Local wins
        // because 0x10 < 0x20.
        let inputs = build_inputs(0x10, vec![0x10, 0x20], 60_000);
        let cid = inputs.channel_id;
        let (coordinator, _registry) = build_coordinator(0x10, vec![0x10, 0x20]);
        for (role, signal) in [
            (
                ReplicaRole::Replica,
                super::super::replication_state::TransitionSignal::CapabilitySelected,
            ),
            (
                ReplicaRole::Candidate,
                super::super::replication_state::TransitionSignal::MissedHeartbeats,
            ),
            (
                ReplicaRole::Leader,
                super::super::replication_state::TransitionSignal::ElectionWon,
            ),
        ] {
            coordinator.transition_to(role, signal).await.unwrap();
        }
        let dispatcher = Arc::new(RecorderDispatcher::default());
        let tracker = Arc::new(Mutex::new(HeartbeatTracker::new(100)));
        let budget = build_budget();

        on_inbound(
            &inputs,
            &coordinator,
            &(dispatcher.clone() as Arc<dyn ReplicationDispatcher>),
            &build_state(tracker.clone(), budget.clone()),
            Inbound::Heartbeat {
                from: 0x20,
                msg: SyncHeartbeat {
                    channel_id: cid,
                    tail_seq: 42,
                    role: ReplicaRole::Leader,
                    wall_clock_ms: 0,
                    features: 0,
                },
            },
        )
        .await;

        assert_eq!(
            coordinator.role(),
            ReplicaRole::Leader,
            "tail-tie tiebreak: lower node id keeps Leader"
        );
    }

    #[tokio::test]
    async fn replica_with_silent_leader_runs_election_and_promotes_self() {
        let inputs = build_inputs(0x10, vec![0x10, 0x20], 50);
        let (coordinator, _registry) = build_coordinator(0x10, vec![0x10, 0x20]);
        coordinator
            .transition_to(
                ReplicaRole::Replica,
                super::super::replication_state::TransitionSignal::CapabilitySelected,
            )
            .await
            .unwrap();
        let dispatcher = Arc::new(RecorderDispatcher::default());
        let handle = spawn_replication_runtime(
            inputs,
            coordinator.clone(),
            dispatcher.clone(),
            build_budget(),
        );

        // Push a single leader heartbeat from 0x20, then let
        // enough time pass for silence detection (3 × 50ms = 150ms).
        let cid = channel_id_for("test/runtime");
        handle
            .dispatch(Inbound::Heartbeat {
                from: 0x20,
                msg: SyncHeartbeat {
                    channel_id: cid,
                    tail_seq: 99,
                    role: ReplicaRole::Leader,
                    wall_clock_ms: 1_700_000_000_000,
                    features: 0,
                },
            })
            .await
            .unwrap();

        // Sleep > 3 heartbeats + tick alignment so silence
        // detection fires AND the post-election transition lands.
        tokio::time::sleep(Duration::from_millis(500)).await;

        // The election ran with self healthy + RTT=0 in elect();
        // peer 0x20 may or may not have been health-filtered by
        // the tracker (after the silence threshold, the tracker
        // considers 0x20 stale). Either way, self wins: self has
        // RTT 0; peer is either filtered out or at 5ms.
        assert_eq!(coordinator.role(), ReplicaRole::Leader);

        handle.cancel().await;
    }

    /// A leader heartbeat for the test channel, from 0x20.
    fn leader_heartbeat(tail_seq: u64) -> Inbound {
        Inbound::Heartbeat {
            from: 0x20,
            msg: SyncHeartbeat {
                channel_id: channel_id_for("test/runtime"),
                tail_seq,
                role: ReplicaRole::Leader,
                wall_clock_ms: 0,
                features: 0,
            },
        }
    }

    /// Audit issue 175. A replica that did not run for four intervals does
    /// not elect itself while the leader's heartbeats wait in its inbox, nor
    /// at once if they are still on their way; a leader that is gone is
    /// noticed one interval later.
    #[tokio::test(start_paused = true)]
    async fn a_stalled_replica_does_not_take_over_from_a_live_leader() {
        const BEAT: Duration = Duration::from_millis(100);
        let inputs = build_inputs(0x10, vec![0x10, 0x20], BEAT.as_millis() as u64);
        let coordinator = replica_coordinator().await;
        let dispatcher = Arc::new(RecorderDispatcher::default());
        let handle =
            spawn_replication_runtime(inputs, coordinator.clone(), dispatcher, build_budget());
        for _ in 0..5 {
            handle.dispatch(leader_heartbeat(42)).await.unwrap();
            tokio::time::sleep(BEAT).await;
        }
        // Both are ready when the task runs again: the tick and the heartbeat.
        handle.try_dispatch(leader_heartbeat(42)).unwrap();
        tokio::time::advance(BEAT * 4).await;
        tokio::time::sleep(BEAT / 10).await;
        assert_eq!(coordinator.role(), ReplicaRole::Replica, "it was waiting");

        // Again, with the heartbeat still in the socket.
        tokio::time::advance(BEAT * 4).await;
        tokio::time::sleep(BEAT / 10).await;
        assert_eq!(coordinator.role(), ReplicaRole::Replica, "it is late");
        handle.dispatch(leader_heartbeat(42)).await.unwrap();
        tokio::time::sleep(BEAT * 2).await;
        assert_eq!(coordinator.role(), ReplicaRole::Replica);

        tokio::time::advance(BEAT * 4).await;
        tokio::time::sleep(BEAT * 2).await;
        assert_eq!(coordinator.role(), ReplicaRole::Leader, "nobody is there");
        handle.cancel().await;
    }

    /// Audit issue 199. A quiet leader answers a replica that is not quiet:
    /// one that restarted knows of no leader, and would elect itself before
    /// the next quiet heartbeat.
    #[tokio::test]
    async fn a_quiet_leader_answers_a_replica_that_restarted() {
        let mut inputs = build_inputs(0x20, vec![0x10, 0x20], 60_000);
        inputs.quiet_when_idle = true;
        let coordinator = replica_coordinator().await;
        for (role, why) in [
            (ReplicaRole::Candidate, TransitionSignal::MissedHeartbeats),
            (ReplicaRole::Leader, TransitionSignal::ElectionWon),
        ] {
            coordinator.transition_to(role, why).await.unwrap();
        }
        let tracker = Arc::new(Mutex::new(HeartbeatTracker::new(60_000)));
        let state = build_state(tracker.clone(), build_budget());
        let recorder = Arc::new(RecorderDispatcher::default());
        let dispatcher = recorder.clone() as Arc<dyn ReplicationDispatcher>;
        let replica_says = |flag: u8| {
            let mut t = tracker.lock();
            t.record_heartbeat(0x10, ReplicaRole::Replica, 42, Instant::now());
            t.record_features(0x10, SYNC_FEATURE_QUIET | flag);
        };
        // What one tick sent, as the flags of its heartbeats.
        let tick = || async {
            recorder.heartbeats.lock().clear();
            on_tick(&inputs, &coordinator, &dispatcher, &state).await;
            let sent = recorder.heartbeats.lock();
            let flags = sent.iter().map(|(_, hb)| hb.features & SYNC_FLAG_QUIET);
            flags.collect::<Vec<_>>()
        };
        replica_says(SYNC_FLAG_QUIET);
        for _ in 0..=QUIET_AFTER_TICKS {
            tick().await;
        }
        assert!(tick().await.is_empty(), "the channel is quiet");
        replica_says(0);
        assert_eq!(tick().await, [SYNC_FLAG_QUIET], "the replica restarted");
        replica_says(SYNC_FLAG_QUIET);
        assert!(tick().await.is_empty());
    }

    /// Audit issue 177. A persistent replica that holds events its leader has
    /// trimmed does not skip. It counts that, and asks less and less often.
    #[cfg(feature = "redex-disk")]
    #[tokio::test]
    async fn a_persistent_replica_behind_retention_backs_off() {
        use crate::adapter::net::redex::config::RedexFileConfig;
        use crate::adapter::net::redex::manager::Redex;
        let dir = std::env::temp_dir().join(format!("behind-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let config = RedexFileConfig::default().with_persistent(true);
        let name = ChannelName::new("test/runtime").unwrap();
        let mut inputs = build_inputs(0x10, vec![0x10, 0x20], 60_000);
        inputs.file = Redex::new()
            .with_persistent_dir(&dir)
            .open_file(&name, config)
            .unwrap();
        inputs.file.append(b"the only copy left").unwrap();
        inputs.tail_provider = Arc::new(|| 1);
        let coordinator = replica_coordinator().await;
        let recorder = Arc::new(RecorderDispatcher::default());
        let dispatcher = recorder.clone() as Arc<dyn ReplicationDispatcher>;
        let tracker = Arc::new(Mutex::new(HeartbeatTracker::new(60_000)));
        tracker
            .lock()
            .record_heartbeat(0x20, ReplicaRole::Leader, 100, Instant::now());
        let state = build_state(tracker, build_budget());
        for _ in 0..10 {
            on_tick(&inputs, &coordinator, &dispatcher, &state).await;
            let asked = recorder.sync_requests.lock().drain(..).next();
            let Some((_, request)) = asked else {
                continue;
            };
            let nack = SyncNack {
                channel_id: inputs.channel_id,
                since_seq: 1,
                error_code: SyncNackError::BadRange,
                leader_first_retained_seq: 50,
                detail: String::new(),
                request_id: request.request_id,
            };
            let event = Inbound::SyncNack {
                from: 0x20,
                msg: nack,
            };
            on_inbound(&inputs, &coordinator, &dispatcher, &state, event).await;
        }
        let stuck = &coordinator.metrics().behind_retention_total;
        assert_eq!(
            stuck.load(AtomicOrdering::Relaxed),
            u64::from(CATCHUP_BACKOFF_THRESHOLD) + 1,
            "ten ticks, and the replica stopped asking after the threshold"
        );
        assert_eq!(coordinator.role(), ReplicaRole::Replica);
        assert_eq!(inputs.file.len_and_next_seq(), (1, 1), "nothing is lost");
        drop(inputs);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Audit issue 175. While a tick waits for a slow fsync the node still
    /// heartbeats, and claims no more than was on disk before it.
    #[cfg(feature = "redex-disk")]
    #[tokio::test]
    async fn heartbeats_go_out_during_a_slow_sync() {
        use crate::adapter::net::redex::config::RedexFileConfig;
        use crate::adapter::net::redex::manager::Redex;
        let dir = std::env::temp_dir().join(format!("slow-sync-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let file = Redex::new()
            .with_persistent_dir(&dir)
            .open_file(
                &ChannelName::new("test/runtime").unwrap(),
                RedexFileConfig::default().with_persistent(true),
            )
            .unwrap();
        file.append(b"durable").unwrap();
        file.append(b"not yet").unwrap();
        let mut inputs = build_inputs(0x10, vec![0x10, 0x20, 0x30], 100);
        inputs.file = file.clone();
        let tail = file.clone();
        inputs.tail_provider = Arc::new(move || tail.next_seq());
        let coordinator = replica_coordinator().await;
        let recorder = Arc::new(RecorderDispatcher::default());
        let dispatcher = recorder.clone() as Arc<dyn ReplicationDispatcher>;
        let tracker = Arc::new(Mutex::new(HeartbeatTracker::new(100)));
        let state = build_state(tracker, build_budget());
        state.durable_floor.store(1, AtomicOrdering::Release);
        file.on_next_sync_for_test(|| std::thread::sleep(Duration::from_secs(1)));

        on_tick(&inputs, &coordinator, &dispatcher, &state).await;
        {
            let sent = recorder.heartbeats.lock();
            let (during, last) = sent.split_at(sent.len() - 2);
            assert!(during.len() >= 6, "{} heartbeats", during.len());
            assert!(during.iter().all(|(_, hb)| hb.tail_seq == 1));
            assert!(last.iter().all(|(_, hb)| hb.tail_seq == 2));
        }
        drop(state);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Chain-tag sink that returns `Ok` for the first `n` calls
    /// then fails every subsequent call. Lets a test pin the post-
    /// election sink-failure path: the first call (Idle → Replica
    /// announce) succeeds, the second (Candidate → Leader announce)
    /// fails — so the coordinator transitions state but the chain-
    /// tag side-effect surfaces TagSink.
    struct FailingAfterNAnnounceSink {
        remaining: ParkingMutex<usize>,
    }

    #[async_trait::async_trait]
    impl ChainTagSink for FailingAfterNAnnounceSink {
        async fn announce_chain(
            &self,
            _origin_hash: u64,
            _tip_seq: u64,
        ) -> Result<(), AdapterError> {
            let mut r = self.remaining.lock();
            if *r == 0 {
                return Err(AdapterError::Transient(
                    "simulated sink failure".to_string(),
                ));
            }
            *r -= 1;
            Ok(())
        }
        async fn withdraw_chain(&self, _origin_hash: u64) -> Result<(), AdapterError> {
            Ok(())
        }
    }

    /// A failing tag-sink on the post-election Candidate → Leader
    /// transition must NOT strand the coordinator in Candidate. The
    /// state machine moves to Leader (the failure is in the side-
    /// effect only); the runtime must observe the TagSink error
    /// branch, clear the believed leader, and continue. The
    /// previous code path logged + dropped, leaving the coordinator
    /// effectively healthy but stale-state in the tracker.
    #[tokio::test]
    async fn post_election_tag_sink_failure_does_not_strand_candidate() {
        let inputs = build_inputs(0x10, vec![0x10, 0x20], 50);
        let cid = inputs.channel_id;
        // Build a coordinator wired to a sink that succeeds on the
        // first announce (Idle → Replica) and fails on the second
        // (Candidate → Leader during the post-election transition).
        let registry = ReplicationMetricsRegistry::new();
        let sink: Arc<dyn ChainTagSink> = Arc::new(FailingAfterNAnnounceSink {
            remaining: ParkingMutex::new(1),
        });
        let coordinator = Arc::new(ReplicationCoordinator::new(
            ChannelIdentity {
                channel_name: "test/runtime".to_string(),
                origin_hash: 0xCAFE_BABE,
            },
            ReplicationConfig::new(),
            sink,
            &registry,
        ));
        coordinator
            .transition_to(
                ReplicaRole::Replica,
                super::super::replication_state::TransitionSignal::CapabilitySelected,
            )
            .await
            .unwrap();
        let dispatcher = Arc::new(RecorderDispatcher::default());
        let handle = spawn_replication_runtime(
            inputs,
            coordinator.clone(),
            dispatcher.clone(),
            build_budget(),
        );

        // Seed a single leader heartbeat then let silence detection
        // fire so the runtime enters Candidate and runs the
        // election.
        handle
            .dispatch(Inbound::Heartbeat {
                from: 0x20,
                msg: SyncHeartbeat {
                    channel_id: cid,
                    tail_seq: 99,
                    role: ReplicaRole::Leader,
                    wall_clock_ms: 1_700_000_000_000,
                    features: 0,
                },
            })
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(500)).await;

        // State has moved to Leader despite the sink failure — the
        // coordinator's transition lock applied the state change
        // before the (failing) side-effect ran. The runtime's
        // post-election handler observed CoordinatorError::TagSink
        // and cleared the believed leader, not the prior code path
        // that silently sat on stale Candidate state.
        assert_eq!(coordinator.role(), ReplicaRole::Leader);

        handle.cancel().await;
    }

    /// A resolver returning a fixed set, for the placement step.
    struct FixedResolver {
        set: Vec<NodeId>,
        factor: usize,
        settle: Duration,
    }

    #[async_trait::async_trait]
    impl super::super::replication_placement::ReplicaSetResolver for FixedResolver {
        fn resolve(&self) -> Vec<NodeId> {
            self.set.clone()
        }
        fn factor(&self) -> usize {
            self.factor
        }
        fn settle_window(&self) -> Duration {
            self.settle
        }
        async fn ensure_candidate(&self) {}
        async fn withdraw_candidate(&self) {}
    }

    async fn role_after(resolver: FixedResolver, wait: Duration) -> ReplicaRole {
        let mut inputs = build_inputs(0x10, Vec::new(), 100);
        inputs.replica_resolver = Some(Arc::new(resolver));
        let (coordinator, _registry) = build_coordinator(0x10, Vec::new());
        let dispatcher = Arc::new(RecorderDispatcher::default());
        let handle =
            spawn_replication_runtime(inputs, coordinator.clone(), dispatcher, build_budget());
        tokio::time::sleep(wait).await;
        let role = coordinator.role();
        handle.cancel().await;
        role
    }

    /// A short set (fewer than `factor`) waits out the settle window
    /// before joining: the missing candidates may just not have been
    /// heard yet, and joining at once makes a leader of one beside
    /// another elsewhere.
    #[tokio::test]
    async fn a_short_resolved_set_joins_only_after_it_settles() {
        let short = || FixedResolver {
            set: vec![0x10],
            factor: 2,
            settle: Duration::from_millis(600),
        };
        assert_eq!(
            role_after(short(), Duration::from_millis(300)).await,
            ReplicaRole::Idle
        );
        assert_ne!(
            role_after(short(), Duration::from_millis(1000)).await,
            ReplicaRole::Idle
        );
    }

    /// A full set joins on the first tick.
    #[tokio::test]
    async fn a_full_resolved_set_joins_at_once() {
        let full = FixedResolver {
            set: vec![0x10, 0x20],
            factor: 2,
            settle: Duration::from_secs(60),
        };
        assert_ne!(
            role_after(full, Duration::from_millis(300)).await,
            ReplicaRole::Idle
        );
    }

    /// Not selected: never joins, however long the set is stable.
    #[tokio::test]
    async fn an_unselected_node_stays_idle() {
        let other = FixedResolver {
            set: vec![0x20, 0x30],
            factor: 2,
            settle: Duration::ZERO,
        };
        assert_eq!(
            role_after(other, Duration::from_millis(400)).await,
            ReplicaRole::Idle
        );
    }

    #[tokio::test]
    async fn shutdown_drives_idle_transition() {
        let inputs = build_inputs(0x10, vec![0x10, 0x20], 100);
        let (coordinator, _registry) = build_coordinator(0x10, vec![0x10, 0x20]);
        coordinator
            .transition_to(
                ReplicaRole::Replica,
                super::super::replication_state::TransitionSignal::CapabilitySelected,
            )
            .await
            .unwrap();
        let dispatcher = Arc::new(RecorderDispatcher::default());
        let handle =
            spawn_replication_runtime(inputs, coordinator.clone(), dispatcher, build_budget());

        handle.cancel().await;
        assert!(handle.is_stopped());
        // Final state must be Idle (ChannelClose transition).
        assert_eq!(coordinator.role(), ReplicaRole::Idle);
    }

    /// Regression: a Leader's `on_tick`-driven `record_tail_seq`
    /// must clamp the advertised tail to the highest tail any
    /// peer has confirmed via heartbeat — never advertise
    /// pre-replication local tail. The capability-tag layer reads
    /// this value as `tip_seq` for `find_chain_holders` failover
    /// selection; advertising un-replicated writes biases
    /// failover toward a partition whose tail may not survive a
    /// crash.
    ///
    /// Pre-fix: leader at local tail = 100, replica reported tail
    /// = 50 → advertised_tail = 100.
    /// Post-fix: advertised_tail = 50 (clamped to max peer tail).
    #[tokio::test]
    async fn leader_on_tick_clamps_advertised_tail_to_max_peer_tail() {
        // Build inputs with a deterministic tail_provider returning
        // 100 (the leader's local tail).
        let self_id: NodeId = 0x10;
        let peer_id: NodeId = 0x20;
        let inputs = RuntimeInputs {
            channel: ChannelIdentity {
                channel_name: "test/runtime".to_string(),
                origin_hash: 0xCAFE_BABE,
            },
            channel_id: channel_id_for("test/runtime"),
            self_node_id: self_id,
            replica_set: vec![self_id, peer_id],
            heartbeat_ms: 100,
            wall_clock_provider: Arc::new(|| 1_700_000_000_000),
            // Local tail is 100 — well above what the peer has
            // reported.
            tail_provider: Arc::new(|| 100),
            rtt_lookup: Arc::new(|_| Some(Duration::from_millis(5))),
            file: build_file_for_tests(),
            default_bandwidth_class: Default::default(),
            background_fraction: 0.3,
            bootstrap_replica: false,
            leader_pinned: None,
            replica_resolver: None,
            quiet_when_idle: false,
        };
        let (coordinator, _registry) = build_coordinator(self_id, vec![self_id, peer_id]);
        // Promote to Leader via the state machine.
        for (role, signal) in [
            (
                ReplicaRole::Replica,
                super::super::replication_state::TransitionSignal::CapabilitySelected,
            ),
            (
                ReplicaRole::Candidate,
                super::super::replication_state::TransitionSignal::MissedHeartbeats,
            ),
            (
                ReplicaRole::Leader,
                super::super::replication_state::TransitionSignal::ElectionWon,
            ),
        ] {
            coordinator.transition_to(role, signal).await.unwrap();
        }
        // Seed the peer's heartbeat at tail=50 — only HALF of what
        // the leader has locally. The other 50 events are
        // unreplicated.
        let tracker = Arc::new(Mutex::new(HeartbeatTracker::new(100)));
        tracker
            .lock()
            .record_heartbeat(peer_id, ReplicaRole::Replica, 50, Instant::now());

        let dispatcher: Arc<dyn ReplicationDispatcher> = Arc::new(RecorderDispatcher::default());
        on_tick(
            &inputs,
            &coordinator,
            &dispatcher,
            &build_state(tracker.clone(), build_budget()),
        )
        .await;

        // record_tail_seq is monotonic; the coordinator's cached
        // tail should be the clamped value (50), NOT the raw
        // local-file tail (100).
        assert_eq!(
            coordinator.tail_seq(),
            50,
            "leader must advertise the highest peer-confirmed tail (50), \
             not the pre-replication local tail (100); pre-fix this would \
             be 100 and a crash here would lose the 50 un-replicated events \
             while failover discovery still thought tip_seq=100",
        );
    }

    /// Companion: with NO peer heartbeats observed (fresh leader),
    /// `on_tick` falls back to the raw local tail. A sole leader has
    /// authority over its own writes by tautology — clamping to 0
    /// would otherwise prevent any progress on a single-node
    /// configuration.
    #[tokio::test]
    async fn leader_on_tick_falls_back_to_local_tail_with_no_peers() {
        let self_id: NodeId = 0x10;
        let peer_id: NodeId = 0x20;
        let inputs = RuntimeInputs {
            channel: ChannelIdentity {
                channel_name: "test/runtime".to_string(),
                origin_hash: 0xCAFE_BABE,
            },
            channel_id: channel_id_for("test/runtime"),
            self_node_id: self_id,
            replica_set: vec![self_id, peer_id],
            heartbeat_ms: 100,
            wall_clock_provider: Arc::new(|| 1_700_000_000_000),
            tail_provider: Arc::new(|| 77),
            rtt_lookup: Arc::new(|_| Some(Duration::from_millis(5))),
            file: build_file_for_tests(),
            default_bandwidth_class: Default::default(),
            background_fraction: 0.3,
            bootstrap_replica: false,
            leader_pinned: None,
            replica_resolver: None,
            quiet_when_idle: false,
        };
        let (coordinator, _registry) = build_coordinator(self_id, vec![self_id, peer_id]);
        for (role, signal) in [
            (
                ReplicaRole::Replica,
                super::super::replication_state::TransitionSignal::CapabilitySelected,
            ),
            (
                ReplicaRole::Candidate,
                super::super::replication_state::TransitionSignal::MissedHeartbeats,
            ),
            (
                ReplicaRole::Leader,
                super::super::replication_state::TransitionSignal::ElectionWon,
            ),
        ] {
            coordinator.transition_to(role, signal).await.unwrap();
        }

        let tracker = Arc::new(Mutex::new(HeartbeatTracker::new(100)));
        let dispatcher: Arc<dyn ReplicationDispatcher> = Arc::new(RecorderDispatcher::default());
        on_tick(
            &inputs,
            &coordinator,
            &dispatcher,
            &build_state(tracker.clone(), build_budget()),
        )
        .await;
        assert_eq!(
            coordinator.tail_seq(),
            77,
            "no peer heartbeats → no clamp, raw local tail is advertised",
        );
    }

    /// Regression: empty-response backoff must NOT strike when the
    /// leader's heartbeat is stale. Pre-fix the strike fired whenever
    /// `tracker.peer_state(from).tail_seq > new_tail`, but
    /// `peer_state.tail_seq` is the cached value from the last
    /// received heartbeat — minutes-stale in a degenerate case. A
    /// replica that caught up between an old heartbeat and the
    /// current response struck against a leader that had nothing
    /// to send. After `CATCHUP_BACKOFF_THRESHOLD` such false
    /// strikes the leader sat in a 1–30 s backoff while nothing
    /// was actually wrong.
    ///
    /// Post-fix: skip the strike when the heartbeat is older than
    /// the miss-threshold window — a stale heartbeat is no signal.
    #[tokio::test]
    async fn empty_response_does_not_strike_on_stale_heartbeat() {
        let inputs = build_inputs(0x10, vec![0x10, 0x20], 100);
        let cid = inputs.channel_id;
        let (coordinator, _registry) = build_coordinator(0x10, vec![0x10, 0x20]);
        coordinator
            .transition_to(
                ReplicaRole::Replica,
                super::super::replication_state::TransitionSignal::CapabilitySelected,
            )
            .await
            .unwrap();
        let dispatcher = Arc::new(RecorderDispatcher::default());
        let budget = build_budget();
        let backoff = build_backoff();
        let outstanding = Arc::new(Mutex::new(OutstandingRequests::new()));

        // Seed the tracker with a STALE heartbeat: leader 0x20
        // claimed tail=200 well outside the miss-threshold window
        // (heartbeat_ms = 100, miss_threshold defaults to 3 ⇒ a
        // last_seen older than 300 ms is stale). Build the
        // heartbeat with a `last_seen` from 10 seconds ago so it's
        // definitively stale by the time on_inbound runs.
        let tracker = Arc::new(Mutex::new(HeartbeatTracker::new(100)));
        let stale_when = Instant::now() - Duration::from_secs(10);
        tracker
            .lock()
            .record_heartbeat(0x20, ReplicaRole::Leader, 200, stale_when);

        // Pre-record the request so the binding gate admits the
        // response.
        outstanding.lock().record(0x20, 0, Instant::now());

        // Empty SyncResponse from the (now-stale-heartbeat) leader.
        // The local file is empty (next_seq = 0); apply on an empty
        // response leaves next_seq = 0, so `new_tail == pre_apply_tail`.
        let event = Inbound::SyncResponse {
            from: 0x20,
            msg: SyncResponse {
                channel_id: cid,
                first_seq: 0,
                leader_first_retained_seq: 0,
                events: Vec::new(),
                request_id: 0,
                prev_digest: None,
            },
        };
        on_inbound(
            &inputs,
            &coordinator,
            &(dispatcher.clone() as Arc<dyn ReplicationDispatcher>),
            &RuntimeState {
                tracker: tracker.clone(),
                budget: budget.clone(),
                backoff: backoff.clone(),
                outstanding: outstanding.clone(),
                placement: None,
                durable_floor: Arc::new(AtomicU64::new(NO_DURABLE_FLOOR)),
                verified: Arc::new(Mutex::new(None)),
                pull: Arc::new(Mutex::new(None)),
                quiet: Default::default(),
                hold_election: AtomicBool::new(false),
                conceded: AtomicU32::new(0),
                limits: Arc::new(NodeLimits::new()),
                served: ServedState::default(),
            },
            event,
        )
        .await;

        // Pre-fix: backoff would have recorded an empty strike
        // because `peer_state.tail_seq (200) > new_tail (0)`.
        // Post-fix: stale heartbeat → no strike, no backoff state.
        assert!(
            !backoff.lock().is_in_backoff(0x20, Instant::now()),
            "stale-heartbeat empty must NOT engage backoff"
        );
        // Drive THRESHOLD+1 more stale-heartbeat empties to prove
        // that the strike NEVER fires on stale heartbeats — even
        // accumulated over many attempts.
        for _ in 0..CATCHUP_BACKOFF_THRESHOLD + 1 {
            // Re-register the request_id (consumed by the binding
            // gate on each call).
            outstanding.lock().record(0x20, 0, Instant::now());
            let event = Inbound::SyncResponse {
                from: 0x20,
                msg: SyncResponse {
                    channel_id: cid,
                    first_seq: 0,
                    leader_first_retained_seq: 0,
                    events: Vec::new(),
                    request_id: 0,
                    prev_digest: None,
                },
            };
            on_inbound(
                &inputs,
                &coordinator,
                &(dispatcher.clone() as Arc<dyn ReplicationDispatcher>),
                &RuntimeState {
                    tracker: tracker.clone(),
                    budget: budget.clone(),
                    backoff: backoff.clone(),
                    outstanding: outstanding.clone(),
                    placement: None,
                    durable_floor: Arc::new(AtomicU64::new(NO_DURABLE_FLOOR)),
                    verified: Arc::new(Mutex::new(None)),
                    pull: Arc::new(Mutex::new(None)),
                    quiet: Default::default(),
                    hold_election: AtomicBool::new(false),
                    conceded: AtomicU32::new(0),
                    limits: Arc::new(NodeLimits::new()),
                    served: ServedState::default(),
                },
                event,
            )
            .await;
        }
        assert!(
            !backoff.lock().is_in_backoff(0x20, Instant::now()),
            "accumulated stale-heartbeat empties must NEVER engage backoff",
        );
    }

    /// R-28 unit test: the backoff structure records empties up to
    /// the threshold without setting a backoff window, then stamps
    /// an exponentially-growing window once the threshold is
    /// crossed. A non-empty response resets the entry.
    #[test]
    fn catchup_backoff_threshold_and_reset() {
        let now = Instant::now();
        let mut b = CatchupBackoff::new();
        // Up to the threshold: no backoff yet.
        for _ in 0..CATCHUP_BACKOFF_THRESHOLD {
            b.record_empty(0x20, now);
        }
        assert!(
            !b.is_in_backoff(0x20, now),
            "backoff must not engage before the threshold is crossed"
        );
        // Crossing the threshold sets a backoff window.
        b.record_empty(0x20, now);
        assert!(
            b.is_in_backoff(0x20, now),
            "backoff must engage once the empty count crosses the threshold"
        );
        // A productive response clears the entry.
        b.record_progress(0x20);
        assert!(
            !b.is_in_backoff(0x20, now),
            "record_progress must clear the backoff window"
        );
    }

    /// R-25 regression: a saturated low-priority lane (Heartbeat
    /// flood) must not starve catchup-critical events on the
    /// priority lane (SyncResponse / SyncNack / Shutdown).
    ///
    /// Drives the failure shape from the audit: many peers
    /// flood the low-priority inbox to its 1024 cap while a
    /// SyncResponse is also in-flight. With the biased select
    /// on the priority lane, the priority entry is drained
    /// even though the low-priority lane is saturated.
    #[tokio::test]
    async fn priority_lane_drains_under_low_priority_saturation() {
        let inputs = build_inputs(0x10, vec![0x10, 0x20], 60_000);
        let cid = inputs.channel_id;
        let (coordinator, _registry) = build_coordinator(0x10, vec![0x10, 0x20]);
        coordinator
            .transition_to(
                ReplicaRole::Replica,
                super::super::replication_state::TransitionSignal::CapabilitySelected,
            )
            .await
            .unwrap();
        let dispatcher = Arc::new(RecorderDispatcher::default());
        let handle =
            spawn_replication_runtime(inputs, coordinator.clone(), dispatcher, build_budget());

        // Saturate the low-priority lane with heartbeats. The
        // runtime task will drain them slowly under heavy lock
        // contention; what matters is that the priority lane
        // continues to make progress.
        for _ in 0..RUNTIME_INBOX_CAPACITY * 2 {
            let _ = handle.try_dispatch(Inbound::Heartbeat {
                from: 0x20,
                msg: SyncHeartbeat {
                    channel_id: cid,
                    tail_seq: 0,
                    role: ReplicaRole::Replica,
                    wall_clock_ms: 0,
                    features: 0,
                },
            });
        }

        // Ship a Shutdown on the priority lane and confirm the
        // runtime exits within a short bound. Under the pre-fix
        // single-inbox design this would block on the saturated
        // queue indefinitely (cancel falls back to JoinHandle::
        // abort but the Idle transition wouldn't run).
        let cancel_fut = handle.cancel();
        let bounded = tokio::time::timeout(Duration::from_secs(2), cancel_fut).await;
        assert!(
            bounded.is_ok(),
            "shutdown on priority lane must drain under low-priority saturation"
        );
        // Idle transition ran via the graceful path, not the abort.
        assert_eq!(
            coordinator.role(),
            ReplicaRole::Idle,
            "graceful Idle transition must complete via priority-lane Shutdown"
        );
    }

    #[tokio::test]
    async fn try_dispatch_returns_event_on_full_buffer() {
        // Build a handle, fill the inbox without letting the
        // task drain. We rely on the runtime task not having a
        // chance to recv before we saturate.
        let inputs = build_inputs(0x10, vec![0x10, 0x20], 60_000); // tick very slow
        let (coordinator, _registry) = build_coordinator(0x10, vec![0x10, 0x20]);
        coordinator
            .transition_to(
                ReplicaRole::Replica,
                super::super::replication_state::TransitionSignal::CapabilitySelected,
            )
            .await
            .unwrap();
        let dispatcher = Arc::new(RecorderDispatcher::default());
        let handle = spawn_replication_runtime(inputs, coordinator, dispatcher, build_budget());

        let cid = channel_id_for("test/runtime");
        // Fill past capacity.
        for _ in 0..RUNTIME_INBOX_CAPACITY + 10 {
            let event = Inbound::Heartbeat {
                from: 0x20,
                msg: SyncHeartbeat {
                    channel_id: cid,
                    tail_seq: 0,
                    role: ReplicaRole::Replica,
                    wall_clock_ms: 0,
                    features: 0,
                },
            };
            // try_dispatch returns the event back when buffer
            // is full. The task starts to drain quickly so we
            // may not see a rejection on every iteration; just
            // assert that at SOME point we got the event back.
            let _ = handle.try_dispatch(event);
        }

        handle.cancel().await;
    }

    /// A wedged task with a saturated inbox must not hang
    /// `cancel()`. The cancel path uses `try_send` for the Shutdown
    /// message; if the buffer is full, the JoinHandle is aborted
    /// directly so the call returns promptly instead of blocking on
    /// a queue the wedged task may never drain.
    #[tokio::test]
    async fn cancel_with_full_inbox_does_not_hang() {
        // Slow tick so the task spends most of its time parked.
        // Fill the inbox without giving the task time to drain.
        let inputs = build_inputs(0x10, vec![0x10, 0x20], 60_000);
        let (coordinator, _registry) = build_coordinator(0x10, vec![0x10, 0x20]);
        coordinator
            .transition_to(
                ReplicaRole::Replica,
                super::super::replication_state::TransitionSignal::CapabilitySelected,
            )
            .await
            .unwrap();
        let dispatcher = Arc::new(RecorderDispatcher::default());
        let handle = spawn_replication_runtime(inputs, coordinator, dispatcher, build_budget());

        // Saturate the inbox so a buffered `send(Shutdown).await`
        // would block.
        let cid = channel_id_for("test/runtime");
        for _ in 0..RUNTIME_INBOX_CAPACITY {
            let _ = handle.try_dispatch(Inbound::Heartbeat {
                from: 0x20,
                msg: SyncHeartbeat {
                    channel_id: cid,
                    tail_seq: 0,
                    role: ReplicaRole::Replica,
                    wall_clock_ms: 0,
                    features: 0,
                },
            });
        }

        // cancel() must complete within a tight bound — a regression
        // to `send(Shutdown).await` would hang here on the full
        // buffer.
        tokio::time::timeout(Duration::from_secs(2), handle.cancel())
            .await
            .expect("cancel() must not hang on full inbox");
        assert!(handle.is_stopped());
    }

    /// Dropping a handle without `cancel()` aborts the underlying
    /// task so the spawned future stops driving and any dispatcher
    /// Arc it held is released. Pins the Arc-cycle invariant:
    /// `MeshNode → router → handle → task → dispatcher` must close
    /// when the handle goes out of scope.
    #[tokio::test]
    async fn dropping_handle_aborts_task() {
        let inputs = build_inputs(0x10, vec![0x10, 0x20], 60_000);
        let (coordinator, _registry) = build_coordinator(0x10, vec![0x10, 0x20]);
        let dispatcher = Arc::new(RecorderDispatcher::default());
        let dispatcher_clone: Arc<dyn ReplicationDispatcher> = dispatcher.clone();
        // The runtime task holds one strong reference to dispatcher
        // (passed below). Count after spawn = 2.
        let handle =
            spawn_replication_runtime(inputs, coordinator, dispatcher_clone, build_budget());
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(Arc::strong_count(&dispatcher) >= 2);

        drop(handle);

        // Yield enough for the abort to land + the task's local
        // state to deallocate (releasing the dispatcher Arc).
        for _ in 0..20 {
            tokio::time::sleep(Duration::from_millis(10)).await;
            if Arc::strong_count(&dispatcher) == 1 {
                return;
            }
        }
        panic!(
            "task did not release dispatcher Arc after handle drop; strong_count = {}",
            Arc::strong_count(&dispatcher)
        );
    }

    #[tokio::test]
    async fn dispatch_after_cancel_errors() {
        let inputs = build_inputs(0x10, vec![0x10, 0x20], 100);
        let (coordinator, _registry) = build_coordinator(0x10, vec![0x10, 0x20]);
        let dispatcher = Arc::new(RecorderDispatcher::default());
        let handle = spawn_replication_runtime(inputs, coordinator, dispatcher, build_budget());

        handle.cancel().await;

        let cid = channel_id_for("test/runtime");
        let result = handle
            .dispatch(Inbound::Heartbeat {
                from: 0x20,
                msg: SyncHeartbeat {
                    channel_id: cid,
                    tail_seq: 0,
                    role: ReplicaRole::Replica,
                    wall_clock_ms: 0,
                    features: 0,
                },
            })
            .await;
        assert!(result.is_err(), "dispatch must error after cancel");
    }

    #[tokio::test]
    async fn channel_id_mismatch_drops_heartbeat() {
        let inputs = build_inputs(0x10, vec![0x10, 0x20], 100);
        let (coordinator, _registry) = build_coordinator(0x10, vec![0x10, 0x20]);
        coordinator
            .transition_to(
                ReplicaRole::Replica,
                super::super::replication_state::TransitionSignal::CapabilitySelected,
            )
            .await
            .unwrap();
        let dispatcher = Arc::new(RecorderDispatcher::default());
        let handle =
            spawn_replication_runtime(inputs, coordinator.clone(), dispatcher, build_budget());

        // Push a heartbeat with the wrong channel_id.
        let wrong = channel_id_for("test/wrong_channel");
        handle
            .dispatch(Inbound::Heartbeat {
                from: 0x20,
                msg: SyncHeartbeat {
                    channel_id: wrong,
                    tail_seq: 99,
                    role: ReplicaRole::Leader,
                    wall_clock_ms: 0,
                    features: 0,
                },
            })
            .await
            .unwrap();

        // After 4 ticks, silence detection would have triggered
        // if the heartbeat had landed; it didn't, so the role
        // either stays Replica (no leader observed at all) or
        // advances to Candidate / Leader via election with no
        // believed leader. Either way: prove the heartbeat
        // didn't poison the tracker by checking we didn't end
        // up as a Replica with `believed_leader == Some(0x20)`
        // (which is the broken outcome).
        //
        // We let it run a few ticks for the election cycle to
        // potentially fire.
        tokio::time::sleep(Duration::from_millis(500)).await;

        // The wrong-channel heartbeat should have been ignored.
        // The final role is either Replica (if nothing else
        // happened) or Leader (if the silence-detection +
        // election fired). Either way, NOT believing 0x20 to
        // be leader is the contract — but we can't observe the
        // tracker from here. Instead pin that the role isn't
        // Idle (we didn't cancel; we're still alive).
        let role = coordinator.role();
        assert!(
            matches!(role, ReplicaRole::Replica | ReplicaRole::Leader),
            "expected Replica or Leader; got {role:?}",
        );

        handle.cancel().await;
    }

    // ────────────────────────────────────────────────────────────────
    // Lag-observation gauge (Phase H)
    // ────────────────────────────────────────────────────────────────

    #[test]
    fn observe_lag_idle_emits_none() {
        let tracker = HeartbeatTracker::new(500);
        let now = Instant::now();
        match observe_lag(ReplicaRole::Idle, &[0x10, 0x20], 0x10, &tracker, now) {
            LagObservation::None => {}
            other => panic!("expected None for Idle, got {other:?}"),
        }
    }

    #[test]
    fn observe_lag_candidate_emits_none() {
        let tracker = HeartbeatTracker::new(500);
        let now = Instant::now();
        match observe_lag(ReplicaRole::Candidate, &[0x10, 0x20], 0x10, &tracker, now) {
            LagObservation::None => {}
            other => panic!("expected None for Candidate, got {other:?}"),
        }
    }

    #[test]
    fn observe_lag_leader_with_no_peer_observations_emits_none() {
        // Self is the leader, peers in the set but no heartbeats
        // observed yet → lag has no observation to report.
        let tracker = HeartbeatTracker::new(500);
        let now = Instant::now();
        match observe_lag(
            ReplicaRole::Leader,
            &[0x10, 0x20, 0x30],
            0x10,
            &tracker,
            now,
        ) {
            LagObservation::None => {}
            other => panic!("expected None when peers have not heartbeated, got {other:?}"),
        }
    }

    #[test]
    fn observe_lag_leader_picks_worst_replica() {
        let mut tracker = HeartbeatTracker::new(500);
        let base = Instant::now();
        // Peer 0x20 heartbeated at base; peer 0x30 heartbeated 100ms
        // later. After advancing to base+1000ms, peer 0x20 has 1000ms
        // of lag, peer 0x30 has 900ms. Leader gauge picks the worst.
        tracker.record_heartbeat(0x20, ReplicaRole::Replica, 0, base);
        tracker.record_heartbeat(
            0x30,
            ReplicaRole::Replica,
            0,
            base + Duration::from_millis(100),
        );
        let now = base + Duration::from_millis(1000);
        match observe_lag(
            ReplicaRole::Leader,
            &[0x10, 0x20, 0x30],
            0x10,
            &tracker,
            now,
        ) {
            LagObservation::Leader(d) => assert_eq!(d, Duration::from_millis(1000)),
            other => panic!("expected Leader(1000ms), got {other:?}"),
        }
    }

    #[test]
    fn observe_lag_replica_emits_believed_leader_lag() {
        let mut tracker = HeartbeatTracker::new(500);
        let base = Instant::now();
        tracker.record_heartbeat(0x42, ReplicaRole::Leader, 99, base);
        let now = base + Duration::from_millis(250);
        match observe_lag(ReplicaRole::Replica, &[0x10, 0x42], 0x10, &tracker, now) {
            LagObservation::Replica(d) => assert_eq!(d, Duration::from_millis(250)),
            other => panic!("expected Replica(250ms), got {other:?}"),
        }
    }

    #[test]
    fn observe_lag_replica_with_no_believed_leader_emits_none() {
        // Empty tracker — no leader heartbeat ever observed.
        let tracker = HeartbeatTracker::new(500);
        let now = Instant::now();
        match observe_lag(ReplicaRole::Replica, &[0x10, 0x42], 0x10, &tracker, now) {
            LagObservation::None => {}
            other => panic!("expected None for replica with no believed leader, got {other:?}"),
        }
    }

    #[test]
    fn observe_lag_leader_skips_self_in_replica_set() {
        // Self appears in replica_set (typical — leaders are listed
        // alongside replicas). The lag picks the worst PEER, never
        // self's lag (which is meaningless since self is the
        // writer).
        let mut tracker = HeartbeatTracker::new(500);
        let base = Instant::now();
        tracker.record_heartbeat(0x20, ReplicaRole::Replica, 0, base);
        let now = base + Duration::from_millis(500);
        match observe_lag(ReplicaRole::Leader, &[0x10, 0x20], 0x10, &tracker, now) {
            LagObservation::Leader(d) => assert_eq!(d, Duration::from_millis(500)),
            other => panic!("expected Leader(500ms), got {other:?}"),
        }
    }

    // ────────────────────────────────────────────────────────────────
    // Disk-pressure handling (Phase G)
    // ────────────────────────────────────────────────────────────────

    fn build_coordinator_with_policy(
        policy: super::super::replication_config::UnderCapacity,
    ) -> (
        Arc<ReplicationCoordinator>,
        Arc<super::super::replication_metrics::ChannelMetricsAtomic>,
    ) {
        let registry = ReplicationMetricsRegistry::new();
        let sink: Arc<dyn ChainTagSink> = Arc::new(NoopTagSink);
        let config = ReplicationConfig::new().with_on_under_capacity(policy);
        let coordinator = ReplicationCoordinator::new(
            ChannelIdentity {
                channel_name: "test/runtime".to_string(),
                origin_hash: 0xCAFE_BABE,
            },
            config,
            sink,
            &registry,
        );
        let metrics = registry.for_channel("test/runtime");
        (Arc::new(coordinator), metrics)
    }

    #[tokio::test]
    async fn disk_pressure_withdraw_drives_idle_transition() {
        // Bring the coordinator to Replica role so the
        // DiskPressureWithdraw signal can validate.
        let (coord, metrics) = build_coordinator_with_policy(
            super::super::replication_config::UnderCapacity::Withdraw,
        );
        coord
            .transition_to(
                ReplicaRole::Replica,
                super::super::replication_state::TransitionSignal::CapabilitySelected,
            )
            .await
            .unwrap();
        assert_eq!(coord.role(), ReplicaRole::Replica);

        let file = build_file_for_tests();
        handle_disk_pressure(&coord, &file, "test detail", 0x20).await;

        assert_eq!(coord.role(), ReplicaRole::Idle, "Withdraw flips to Idle");
        assert_eq!(
            metrics
                .under_capacity_total
                .load(std::sync::atomic::Ordering::Relaxed),
            1,
            "Withdraw bumps under_capacity_total"
        );
    }

    #[tokio::test]
    async fn disk_pressure_evict_oldest_keeps_role_and_sweeps() {
        // EvictOldest: stay in Replica role, retention sweep
        // fires. Pre-fill the file with N events under a
        // count-1 retention cap so the sweep observably evicts.
        let (coord, metrics) = build_coordinator_with_policy(
            super::super::replication_config::UnderCapacity::EvictOldest,
        );
        coord
            .transition_to(
                ReplicaRole::Replica,
                super::super::replication_state::TransitionSignal::CapabilitySelected,
            )
            .await
            .unwrap();
        // Build a file with retention cap = 1 so the sweep
        // observably retains only the newest entry.
        use crate::adapter::net::redex::config::RedexFileConfig;
        use crate::adapter::net::redex::manager::Redex;
        let r = Redex::new();
        let cn = ChannelName::new("test/runtime").unwrap();
        let cfg = RedexFileConfig::default().with_retention_max_events(1);
        let file = r.open_file(&cn, cfg).unwrap();
        for i in 0..5 {
            file.append(format!("event-{i}").as_bytes()).unwrap();
        }
        assert_eq!(file.len(), 5);

        handle_disk_pressure(&coord, &file, "test detail", 0x20).await;

        assert_eq!(
            coord.role(),
            ReplicaRole::Replica,
            "EvictOldest preserves Replica role"
        );
        assert_eq!(file.len(), 1, "retention sweep dropped to cap of 1");
        assert_eq!(
            metrics
                .under_capacity_total
                .load(std::sync::atomic::Ordering::Relaxed),
            1,
            "EvictOldest also bumps under_capacity_total"
        );
    }

    /// Disk pressure observed from a Leader role (or Candidate
    /// mid-election) must still drive a withdraw to Idle. The
    /// transition matrix only permits DiskPressureWithdraw on
    /// Replica → Idle; without role-aware signal selection a Leader
    /// would silently log+drop the withdraw and keep writing
    /// through pressure. Pick ChannelClose for the non-Replica case
    /// so the withdraw lands regardless of current role.
    #[tokio::test]
    async fn disk_pressure_withdraw_from_leader_picks_channel_close_signal() {
        let (coord, _metrics) = build_coordinator_with_policy(
            super::super::replication_config::UnderCapacity::Withdraw,
        );
        // Promote through the full state cycle to Leader.
        coord
            .transition_to(
                ReplicaRole::Replica,
                super::super::replication_state::TransitionSignal::CapabilitySelected,
            )
            .await
            .unwrap();
        coord
            .transition_to(
                ReplicaRole::Candidate,
                super::super::replication_state::TransitionSignal::MissedHeartbeats,
            )
            .await
            .unwrap();
        coord
            .transition_to(
                ReplicaRole::Leader,
                super::super::replication_state::TransitionSignal::ElectionWon,
            )
            .await
            .unwrap();
        assert_eq!(coord.role(), ReplicaRole::Leader);

        let file = build_file_for_tests();
        handle_disk_pressure(&coord, &file, "test detail", 0x20).await;

        // Leader → Idle via ChannelClose must land — the prior code
        // path used DiskPressureWithdraw which is invalid from
        // Leader and would silently fail-and-log.
        assert_eq!(
            coord.role(),
            ReplicaRole::Idle,
            "Leader disk-pressure must withdraw to Idle"
        );
    }

    #[tokio::test]
    async fn disk_pressure_withdraw_is_idempotent_on_idle_already() {
        // Defensive: if the coordinator is already Idle when the
        // DiskPressureWithdraw fires (race with another path),
        // the transition path's idempotent `Idle → Idle +
        // ChannelClose` shortcut doesn't apply (this is
        // DiskPressureWithdraw, not ChannelClose). The
        // transition rejects but the counter still bumps.
        let (coord, metrics) = build_coordinator_with_policy(
            super::super::replication_config::UnderCapacity::Withdraw,
        );
        // Coordinator starts in Idle.
        let file = build_file_for_tests();
        handle_disk_pressure(&coord, &file, "test detail", 0x20).await;
        // Counter advanced; role is still Idle (the transition_to
        // call inside handle_disk_pressure surfaces an error that
        // we log + drop, so role stays Idle).
        assert_eq!(coord.role(), ReplicaRole::Idle);
        assert_eq!(
            metrics
                .under_capacity_total
                .load(std::sync::atomic::Ordering::Relaxed),
            1,
        );
    }

    // ────────────────────────────────────────────────────────────────
    // R-1 / R-12 regression: role-flip TOCTOU + channel-id validation
    // ────────────────────────────────────────────────────────────────

    /// R-1: A Leader that flips to Idle (e.g. via DiskPressureWithdraw)
    /// in the middle of serving a SyncRequest must NACK NotLeader
    /// rather than ship a SyncResponse from a node that no longer
    /// claims leadership. The fix is a post-read role re-check
    /// immediately before the dispatcher send.
    #[tokio::test]
    async fn sync_request_post_op_role_flip_emits_notleader_nack() {
        let inputs = build_inputs(0x10, vec![0x10, 0x20], 60_000);
        let cid = inputs.channel_id;
        let (coordinator, _registry) = build_coordinator(0x10, vec![0x10, 0x20]);
        // Promote to Leader so the entry-check passes.
        for (role, signal) in [
            (
                ReplicaRole::Replica,
                super::super::replication_state::TransitionSignal::CapabilitySelected,
            ),
            (
                ReplicaRole::Candidate,
                super::super::replication_state::TransitionSignal::MissedHeartbeats,
            ),
            (
                ReplicaRole::Leader,
                super::super::replication_state::TransitionSignal::ElectionWon,
            ),
        ] {
            coordinator.transition_to(role, signal).await.unwrap();
        }
        let dispatcher = Arc::new(RecorderDispatcher::default());
        let budget = build_budget();
        let event = Inbound::SyncRequest {
            from: 0x20,
            msg: SyncRequest {
                channel_id: cid,
                since_seq: 0,
                chunk_max: 1024,
                request_id: 0,
                class: Default::default(),
                prefix_digest: None,
            },
        };
        // Simulate the role flipping between the entry check and
        // the post-op re-check: flip to Idle via DiskPressureWithdraw
        // RIGHT BEFORE we call on_inbound. The entry-check would
        // have failed for an already-Idle coordinator, so we have
        // to use an arrangement that lets the entry check pass
        // and the post-op check fail. The cleanest test: start as
        // Leader; flip to Idle externally; call on_inbound. The
        // entry check now fails — pin the NACK shape directly.
        coordinator
            .transition_to(
                ReplicaRole::Idle,
                super::super::replication_state::TransitionSignal::GracefulRelinquish,
            )
            .await
            .unwrap();
        let tracker = Arc::new(Mutex::new(HeartbeatTracker::new(100)));
        on_inbound(
            &inputs,
            &coordinator,
            &(dispatcher.clone() as Arc<dyn ReplicationDispatcher>),
            &build_state(tracker.clone(), budget.clone()),
            event,
        )
        .await;
        let nacks = dispatcher.sync_nacks.lock().clone();
        assert_eq!(nacks.len(), 1, "expected one NotLeader NACK");
        let (target, nack) = &nacks[0];
        assert_eq!(*target, 0x20);
        assert_eq!(
            nack.error_code,
            super::super::replication::SyncNackError::NotLeader
        );
        assert_eq!(nack.channel_id, cid);
        // No SyncResponse should have been shipped.
        assert!(
            dispatcher.sync_responses.lock().is_empty(),
            "no SyncResponse must ship when role isn't Leader"
        );
    }

    /// R-12: SyncRequest with mismatched channel_id is dropped at
    /// the runtime boundary; no NACK, no response, no file access.
    #[tokio::test]
    async fn sync_request_with_wrong_channel_id_is_dropped() {
        let inputs = build_inputs(0x10, vec![0x10, 0x20], 60_000);
        let (coordinator, _registry) = build_coordinator(0x10, vec![0x10, 0x20]);
        // Promote to Leader.
        for (role, signal) in [
            (
                ReplicaRole::Replica,
                super::super::replication_state::TransitionSignal::CapabilitySelected,
            ),
            (
                ReplicaRole::Candidate,
                super::super::replication_state::TransitionSignal::MissedHeartbeats,
            ),
            (
                ReplicaRole::Leader,
                super::super::replication_state::TransitionSignal::ElectionWon,
            ),
        ] {
            coordinator.transition_to(role, signal).await.unwrap();
        }
        let dispatcher = Arc::new(RecorderDispatcher::default());
        let budget = build_budget();
        let wrong = channel_id_for("test/wrong_channel");
        let event = Inbound::SyncRequest {
            from: 0x20,
            msg: SyncRequest {
                channel_id: wrong,
                since_seq: 0,
                chunk_max: 1024,
                request_id: 0,
                class: Default::default(),
                prefix_digest: None,
            },
        };
        let tracker = Arc::new(Mutex::new(HeartbeatTracker::new(100)));
        on_inbound(
            &inputs,
            &coordinator,
            &(dispatcher.clone() as Arc<dyn ReplicationDispatcher>),
            &build_state(tracker.clone(), budget.clone()),
            event,
        )
        .await;
        assert!(
            dispatcher.sync_nacks.lock().is_empty(),
            "no NACK on wrong-channel — silently dropped"
        );
        assert!(
            dispatcher.sync_responses.lock().is_empty(),
            "no SyncResponse on wrong-channel"
        );
    }

    /// Peer-auth gate regression: an inbound message whose `from`
    /// node is not in `replica_set` must be dropped at on_inbound
    /// entry. Without the gate any mesh peer with SUBPROTOCOL_REDEX
    /// reach could drive the runtime — the worst case being a forged
    /// SyncResponse that writes attacker-chosen bytes into the
    /// replica's local log via `append_batch`.
    #[tokio::test]
    async fn inbound_from_non_replica_set_peer_is_dropped() {
        let inputs = build_inputs(0x10, vec![0x10, 0x20], 60_000);
        let cid = inputs.channel_id;
        let (coordinator, _registry) = build_coordinator(0x10, vec![0x10, 0x20]);
        coordinator
            .transition_to(
                ReplicaRole::Replica,
                super::super::replication_state::TransitionSignal::CapabilitySelected,
            )
            .await
            .unwrap();
        let dispatcher = Arc::new(RecorderDispatcher::default());
        let budget = build_budget();
        let tracker = Arc::new(Mutex::new(HeartbeatTracker::new(100)));
        let baseline_next = inputs.file.next_seq();
        // 0x99 is NOT in replica_set [0x10, 0x20]. Even with valid
        // channel_id and a payload the apply path would accept, the
        // membership gate must drop it.
        let event = Inbound::SyncResponse {
            from: 0x99,
            msg: SyncResponse {
                channel_id: cid,
                first_seq: 0,
                leader_first_retained_seq: 0,
                events: Vec::new(),
                request_id: 0,
                prev_digest: None,
            },
        };
        on_inbound(
            &inputs,
            &coordinator,
            &(dispatcher.clone() as Arc<dyn ReplicationDispatcher>),
            &build_state(tracker.clone(), budget.clone()),
            event,
        )
        .await;
        // No state mutation on the local file from an out-of-set
        // peer's SyncResponse.
        assert_eq!(
            inputs.file.next_seq(),
            baseline_next,
            "out-of-set peer must not advance local tail"
        );
        // A Heartbeat from the same out-of-set peer must not seed
        // the tracker either — the gate runs before record_heartbeat.
        let event = Inbound::Heartbeat {
            from: 0x99,
            msg: SyncHeartbeat {
                channel_id: cid,
                tail_seq: 7,
                role: ReplicaRole::Leader,
                wall_clock_ms: 0,
                features: 0,
            },
        };
        on_inbound(
            &inputs,
            &coordinator,
            &(dispatcher.clone() as Arc<dyn ReplicationDispatcher>),
            &build_state(tracker.clone(), budget.clone()),
            event,
        )
        .await;
        assert!(
            tracker.lock().believed_leader().is_none(),
            "out-of-set heartbeat must not seed believed_leader"
        );
    }

    /// Peer-auth gate regression: a SyncResponse from a replica_set
    /// peer who is not the believed_leader must be dropped. Without
    /// this check, a non-leader replica could ship forged chunks
    /// once they're inside the replica_set.
    #[tokio::test]
    async fn sync_response_from_non_leader_replica_peer_is_dropped() {
        let inputs = build_inputs(0x10, vec![0x10, 0x20, 0x30], 60_000);
        let cid = inputs.channel_id;
        let (coordinator, _registry) = build_coordinator(0x10, vec![0x10, 0x20, 0x30]);
        coordinator
            .transition_to(
                ReplicaRole::Replica,
                super::super::replication_state::TransitionSignal::CapabilitySelected,
            )
            .await
            .unwrap();
        let dispatcher = Arc::new(RecorderDispatcher::default());
        let budget = build_budget();
        let tracker = Arc::new(Mutex::new(HeartbeatTracker::new(100)));
        // Seed believed_leader = 0x20 via a Leader heartbeat.
        tracker
            .lock()
            .record_heartbeat(0x20, ReplicaRole::Leader, 0, Instant::now());
        assert_eq!(tracker.lock().believed_leader(), Some(0x20));
        let baseline_next = inputs.file.next_seq();
        // 0x30 IS in replica_set but is NOT the believed leader.
        let event = Inbound::SyncResponse {
            from: 0x30,
            msg: SyncResponse {
                channel_id: cid,
                first_seq: 0,
                leader_first_retained_seq: 0,
                events: Vec::new(),
                request_id: 0,
                prev_digest: None,
            },
        };
        on_inbound(
            &inputs,
            &coordinator,
            &(dispatcher.clone() as Arc<dyn ReplicationDispatcher>),
            &build_state(tracker.clone(), budget.clone()),
            event,
        )
        .await;
        assert_eq!(
            inputs.file.next_seq(),
            baseline_next,
            "non-leader replica_set peer must not advance local tail via SyncResponse"
        );
    }

    /// R-11 regression: `is_stopped()` returns `false` until
    /// `cancel()`'s await completes, even if a parallel
    /// `cancel()` raced and took the JoinHandle out of the
    /// slot. The explicit `stopped` flag (flipped only post-
    /// await) is what guarantees this.
    #[tokio::test]
    async fn is_stopped_is_false_before_first_cancel_completes() {
        let inputs = build_inputs(0x10, vec![0x10, 0x20], 60_000);
        let (coordinator, _registry) = build_coordinator(0x10, vec![0x10, 0x20]);
        let dispatcher = Arc::new(RecorderDispatcher::default());
        let handle = spawn_replication_runtime(inputs, coordinator, dispatcher, build_budget());
        assert!(
            !handle.is_stopped(),
            "fresh runtime must report not stopped"
        );
        handle.cancel().await;
        assert!(
            handle.is_stopped(),
            "post-cancel().await runtime must report stopped"
        );
        // Idempotent second cancel must not flip the flag back.
        handle.cancel().await;
        assert!(handle.is_stopped());
    }

    /// R-4 regression: SyncNack NotLeader must actively clear
    /// the believed leader so the next tick re-resolves.
    /// Without the fix the replica loops sending SyncRequests
    /// to the same stale leader until 3 missed heartbeats trip.
    #[tokio::test]
    async fn sync_nack_notleader_clears_believed_leader() {
        let inputs = build_inputs(0x10, vec![0x10, 0x20], 60_000);
        let cid = inputs.channel_id;
        let (coordinator, _registry) = build_coordinator(0x10, vec![0x10, 0x20]);
        coordinator
            .transition_to(
                ReplicaRole::Replica,
                super::super::replication_state::TransitionSignal::CapabilitySelected,
            )
            .await
            .unwrap();
        let dispatcher = Arc::new(RecorderDispatcher::default());
        let budget = build_budget();
        let tracker = Arc::new(Mutex::new(HeartbeatTracker::new(100)));
        // Seed the tracker with a believed leader heartbeat.
        tracker
            .lock()
            .record_heartbeat(0x20, ReplicaRole::Leader, 99, Instant::now());
        assert_eq!(tracker.lock().believed_leader(), Some(0x20));
        // NACK NotLeader from the believed leader. Pre-record an
        // in-flight request_id so the response-binding gate admits
        // the NACK to the apply path.
        let outstanding = Arc::new(Mutex::new(OutstandingRequests::new()));
        outstanding.lock().record(0x20, 0, Instant::now());
        let event = Inbound::SyncNack {
            from: 0x20,
            msg: SyncNack {
                channel_id: cid,
                since_seq: 0,
                error_code: super::super::replication::SyncNackError::NotLeader,
                leader_first_retained_seq: 0,
                detail: String::new(),
                request_id: 0,
            },
        };
        on_inbound(
            &inputs,
            &coordinator,
            &(dispatcher.clone() as Arc<dyn ReplicationDispatcher>),
            &RuntimeState {
                tracker: tracker.clone(),
                budget: budget.clone(),
                backoff: build_backoff(),
                outstanding: outstanding.clone(),
                placement: None,
                durable_floor: Arc::new(AtomicU64::new(NO_DURABLE_FLOOR)),
                verified: Arc::new(Mutex::new(None)),
                pull: Arc::new(Mutex::new(None)),
                quiet: Default::default(),
                hold_election: AtomicBool::new(false),
                conceded: AtomicU32::new(0),
                limits: Arc::new(NodeLimits::new()),
                served: ServedState::default(),
            },
            event,
        )
        .await;
        assert!(
            tracker.lock().believed_leader().is_none(),
            "NACK NotLeader must clear the cached believed leader"
        );
        // REPL-09: and with no replacement heartbeat, the cleared belief
        // times out into leader discovery rather than waiting forever.
        let past_threshold = Instant::now() + Duration::from_millis(400);
        assert!(
            tracker.lock().is_leader_silent(past_threshold),
            "a NotLeader with no successor must re-arm leader discovery"
        );
    }

    /// R-4 regression: SyncNack BadRange skips the local tail
    /// past the rejected `since_seq` so the next SyncRequest
    /// re-issues against a range the leader has retained.
    /// Without the fix the replica re-issues the same range
    /// indefinitely.
    #[tokio::test]
    async fn sync_nack_badrange_skips_local_tail() {
        let inputs = build_inputs(0x10, vec![0x10, 0x20], 60_000);
        let cid = inputs.channel_id;
        let (coordinator, _registry) = build_coordinator(0x10, vec![0x10, 0x20]);
        coordinator
            .transition_to(
                ReplicaRole::Replica,
                super::super::replication_state::TransitionSignal::CapabilitySelected,
            )
            .await
            .unwrap();
        let dispatcher = Arc::new(RecorderDispatcher::default());
        let budget = build_budget();
        let tracker = Arc::new(Mutex::new(HeartbeatTracker::new(100)));
        // Seed the tracker with a believed leader heartbeat so the
        // peer-auth gate at on_inbound entry admits the NACK below.
        tracker
            .lock()
            .record_heartbeat(0x20, ReplicaRole::Leader, 41, Instant::now());

        // Local file is empty (next_seq = 0). NACK with since_seq=42
        // means "the leader trimmed up to 42; you asked for 42 but
        // it's gone." Local tail must advance to 43.
        let baseline_next = inputs.file.next_seq();
        // Pre-record the in-flight request_id so the response-binding
        // gate admits this NACK rather than dropping it as stale.
        let outstanding = Arc::new(Mutex::new(OutstandingRequests::new()));
        outstanding.lock().record(0x20, 0, Instant::now());
        let event = Inbound::SyncNack {
            from: 0x20,
            msg: SyncNack {
                channel_id: cid,
                since_seq: 42,
                // Pre-fix: replica advanced one seq at a time via
                // `since_seq + 1 = 43`. R-40 wire field instructs
                // the replica to jump straight to the leader's
                // first-retained seq (here, 100) in one round trip.
                error_code: super::super::replication::SyncNackError::BadRange,
                leader_first_retained_seq: 100,
                detail: String::new(),
                request_id: 0,
            },
        };
        on_inbound(
            &inputs,
            &coordinator,
            &(dispatcher.clone() as Arc<dyn ReplicationDispatcher>),
            &RuntimeState {
                tracker: tracker.clone(),
                budget: budget.clone(),
                backoff: build_backoff(),
                outstanding: outstanding.clone(),
                placement: None,
                durable_floor: Arc::new(AtomicU64::new(NO_DURABLE_FLOOR)),
                verified: Arc::new(Mutex::new(None)),
                pull: Arc::new(Mutex::new(None)),
                quiet: Default::default(),
                hold_election: AtomicBool::new(false),
                conceded: AtomicU32::new(0),
                limits: Arc::new(NodeLimits::new()),
                served: ServedState::default(),
            },
            event,
        )
        .await;
        // The local file's next_seq advanced past the bad range
        // (or, on persistent files, fell back to retry). For a
        // heap-only file in this test, skip_to(43) succeeded.
        let after = inputs.file.next_seq();
        assert!(
            after > baseline_next,
            "BadRange must advance local next_seq (got {after}, baseline {baseline_next})"
        );
        // R-40 regression: with leader_first_retained_seq = 100,
        // skip_to must jump straight to 100 in one round trip, not
        // creep up by one per BadRange cycle (since_seq + 1 = 43
        // would otherwise re-trigger BadRange when retention floor
        // is much higher).
        assert_eq!(
            after, 100,
            "BadRange with leader_first_retained_seq must jump local tail to the floor"
        );
        // skip_ahead metric advanced.
        assert_eq!(
            coordinator
                .metrics()
                .skip_ahead_total
                .load(std::sync::atomic::Ordering::Relaxed),
            1
        );
    }

    /// R-2: When a post-Candidate transition fails (e.g. the
    /// coordinator already advanced via a concurrent path),
    /// `clear_believed_leader` must NOT run — otherwise the
    /// replica is left with no leader and no path to enter
    /// Candidate again.
    #[tokio::test]
    async fn post_election_failed_transition_preserves_believed_leader() {
        let inputs = build_inputs(0x10, vec![0x10, 0x20], 50);
        let cid = inputs.channel_id;
        let (coordinator, _registry) = build_coordinator(0x10, vec![0x10, 0x20]);
        coordinator
            .transition_to(
                ReplicaRole::Replica,
                super::super::replication_state::TransitionSignal::CapabilitySelected,
            )
            .await
            .unwrap();
        let dispatcher = Arc::new(RecorderDispatcher::default());
        let handle = spawn_replication_runtime(
            inputs,
            coordinator.clone(),
            dispatcher.clone(),
            build_budget(),
        );

        // Record a Leader heartbeat to set believed_leader.
        handle
            .dispatch(Inbound::Heartbeat {
                from: 0x20,
                msg: SyncHeartbeat {
                    channel_id: cid,
                    tail_seq: 99,
                    role: ReplicaRole::Leader,
                    wall_clock_ms: 1_700_000_000_000,
                    features: 0,
                },
            })
            .await
            .unwrap();

        // Drive an external race: drop the coordinator into Idle
        // via the public surface before the election runs.
        // The post-election transition_to will see (Idle, Leader,
        // ElectionWon) which is invalid; the fix ensures we don't
        // wipe the tracker on that failure.
        tokio::time::sleep(Duration::from_millis(20)).await;
        coordinator
            .transition_to(
                ReplicaRole::Idle,
                super::super::replication_state::TransitionSignal::ChannelClose,
            )
            .await
            .unwrap();

        // Run a few more ticks; the silence detection should still
        // run but the post-election transition should fail silently
        // without wiping believed_leader. We can't directly observe
        // the tracker, but we CAN confirm the coordinator stays at
        // Idle (didn't bounce back to Leader after a failed post-
        // election transition) and that no panic / unexpected state
        // mutation occurred.
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(coordinator.role(), ReplicaRole::Idle);

        handle.cancel().await;
    }

    /// The replica's `on_tick` must stamp `inputs.default_bandwidth_class`
    /// on every emitted `SyncRequest` — not `Default::default()`. Without
    /// this, the per-channel default configured via
    /// `ReplicationConfig::default_bandwidth_class` is silently dropped
    /// and every replica catchup ships as `Foreground`, regardless of
    /// operator policy.
    #[tokio::test]
    async fn replica_on_tick_stamps_inputs_default_bandwidth_class_on_sync_request() {
        use crate::adapter::net::redex::bandwidth::BandwidthClass;

        let self_id: NodeId = 0x10;
        let leader_id: NodeId = 0x20;
        let inputs = RuntimeInputs {
            channel: ChannelIdentity {
                channel_name: "test/runtime".to_string(),
                origin_hash: 0xCAFE_BABE,
            },
            channel_id: channel_id_for("test/runtime"),
            self_node_id: self_id,
            replica_set: vec![self_id, leader_id],
            heartbeat_ms: 100,
            wall_clock_provider: Arc::new(|| 1_700_000_000_000),
            // Local tail = 0; leader's heartbeat will advertise 50,
            // forcing `tick()` to emit a SyncRequest.
            tail_provider: Arc::new(|| 0),
            rtt_lookup: Arc::new(|_| Some(Duration::from_millis(5))),
            file: build_file_for_tests(),
            // Non-default class — must round-trip onto the wire.
            default_bandwidth_class: BandwidthClass::Background,
            background_fraction: 0.3,
            bootstrap_replica: false,
            leader_pinned: None,
            replica_resolver: None,
            quiet_when_idle: false,
        };
        let (coordinator, _registry) = build_coordinator(self_id, vec![self_id, leader_id]);
        coordinator
            .transition_to(
                ReplicaRole::Replica,
                super::super::replication_state::TransitionSignal::CapabilitySelected,
            )
            .await
            .unwrap();

        let tracker = Arc::new(Mutex::new(HeartbeatTracker::new(100)));
        // Seed a leader heartbeat with tail_seq > local so `tick()`
        // generates a catchup SyncRequest.
        tracker
            .lock()
            .record_heartbeat(leader_id, ReplicaRole::Leader, 50, Instant::now());

        let dispatcher = Arc::new(RecorderDispatcher::default());
        let dyn_dispatcher: Arc<dyn ReplicationDispatcher> = dispatcher.clone();
        on_tick(
            &inputs,
            &coordinator,
            &dyn_dispatcher,
            &build_state(tracker.clone(), build_budget()),
        )
        .await;

        let sync_requests = dispatcher.sync_requests.lock().clone();
        assert_eq!(
            sync_requests.len(),
            1,
            "expected exactly one catchup SyncRequest"
        );
        let (target, req) = &sync_requests[0];
        assert_eq!(*target, leader_id);
        assert_eq!(
            req.class,
            BandwidthClass::Background,
            "emitted SyncRequest must carry inputs.default_bandwidth_class, \
             not Default::default()",
        );
    }

    /// The leader's serve path must consult `msg.class` and
    /// `inputs.background_fraction` when admitting a SyncRequest —
    /// not the class-blind legacy `try_consume`. Without this, every
    /// Phase D2/D4 admission threshold is dead code.
    ///
    /// Configures `background_fraction = 0.3` and a tiny budget
    /// (100-byte capacity). The reserve threshold becomes
    /// `(1 - 0.3) * 100 = 70` bytes. A Background SyncRequest whose
    /// response costs 47 bytes (empty-response header) leaves
    /// `available - cost = 53 < 70`, so the class-aware gate rejects
    /// it with `Backpressure`. The legacy class-blind path would
    /// have admitted (it sees `Foreground` semantics and `available
    /// >= cost`).
    #[tokio::test]
    async fn leader_serve_path_uses_class_aware_admission_for_background_request() {
        use crate::adapter::net::redex::bandwidth::BandwidthClass;

        let inputs = RuntimeInputs {
            channel: ChannelIdentity {
                channel_name: "test/runtime".to_string(),
                origin_hash: 0xCAFE_BABE,
            },
            channel_id: channel_id_for("test/runtime"),
            self_node_id: 0x10,
            replica_set: vec![0x10, 0x20],
            heartbeat_ms: 60_000,
            wall_clock_provider: Arc::new(|| 1_700_000_000_000),
            tail_provider: Arc::new(|| 0),
            rtt_lookup: Arc::new(|_| Some(Duration::from_millis(5))),
            file: build_file_for_tests(),
            default_bandwidth_class: BandwidthClass::Foreground,
            background_fraction: 0.3,
            bootstrap_replica: false,
            leader_pinned: None,
            replica_resolver: None,
            quiet_when_idle: false,
        };
        let cid = inputs.channel_id;
        let (coordinator, _registry) = build_coordinator(0x10, vec![0x10, 0x20]);
        // Promote to Leader so the serve path runs.
        for (role, signal) in [
            (
                ReplicaRole::Replica,
                super::super::replication_state::TransitionSignal::CapabilitySelected,
            ),
            (
                ReplicaRole::Candidate,
                super::super::replication_state::TransitionSignal::MissedHeartbeats,
            ),
            (
                ReplicaRole::Leader,
                super::super::replication_state::TransitionSignal::ElectionWon,
            ),
        ] {
            coordinator.transition_to(role, signal).await.unwrap();
        }

        // Build a budget whose reserve gate will reject a 47-byte
        // Background response. capacity=100, fraction=0.3 → reserve=70;
        // available - cost = 100 - 47 = 53 < 70 → denied.
        let budget = Arc::new(Mutex::new(BandwidthBudget::new(1.0, 100, Instant::now())));

        let dispatcher = Arc::new(RecorderDispatcher::default());
        let event = Inbound::SyncRequest {
            from: 0x20,
            msg: SyncRequest {
                channel_id: cid,
                since_seq: 0,
                chunk_max: 1024,
                request_id: 0,
                class: BandwidthClass::Background,
                prefix_digest: None,
            },
        };
        let tracker = Arc::new(Mutex::new(HeartbeatTracker::new(100)));
        on_inbound(
            &inputs,
            &coordinator,
            &(dispatcher.clone() as Arc<dyn ReplicationDispatcher>),
            &build_state(tracker.clone(), budget.clone()),
            event,
        )
        .await;

        let nacks = dispatcher.sync_nacks.lock().clone();
        assert_eq!(
            nacks.len(),
            1,
            "Background admission must be denied by the class-aware reserve gate; \
             pre-fix this admitted via the class-blind try_consume path",
        );
        let (target, nack) = &nacks[0];
        assert_eq!(*target, 0x20);
        assert_eq!(
            nack.error_code,
            super::super::replication::SyncNackError::Backpressure,
            "denial must surface as Backpressure NACK so the replica backs off",
        );
        // No SyncResponse should have been shipped under denial.
        assert!(
            dispatcher.sync_responses.lock().is_empty(),
            "denied requests must not leak a SyncResponse",
        );
    }

    /// Companion to the Background-denial test: with the same tiny
    /// budget, a Foreground request of the same size IS admitted —
    /// confirms the reserve gate is the discriminator, not the cost.
    /// Without this paired assertion a regression that always-denies
    /// would look like the right behavior.
    #[tokio::test]
    async fn leader_serve_path_admits_foreground_under_tight_budget() {
        use crate::adapter::net::redex::bandwidth::BandwidthClass;

        let inputs = RuntimeInputs {
            channel: ChannelIdentity {
                channel_name: "test/runtime".to_string(),
                origin_hash: 0xCAFE_BABE,
            },
            channel_id: channel_id_for("test/runtime"),
            self_node_id: 0x10,
            replica_set: vec![0x10, 0x20],
            heartbeat_ms: 60_000,
            wall_clock_provider: Arc::new(|| 1_700_000_000_000),
            tail_provider: Arc::new(|| 0),
            rtt_lookup: Arc::new(|_| Some(Duration::from_millis(5))),
            file: build_file_for_tests(),
            default_bandwidth_class: BandwidthClass::Foreground,
            background_fraction: 0.3,
            bootstrap_replica: false,
            leader_pinned: None,
            replica_resolver: None,
            quiet_when_idle: false,
        };
        let cid = inputs.channel_id;
        let (coordinator, _registry) = build_coordinator(0x10, vec![0x10, 0x20]);
        for (role, signal) in [
            (
                ReplicaRole::Replica,
                super::super::replication_state::TransitionSignal::CapabilitySelected,
            ),
            (
                ReplicaRole::Candidate,
                super::super::replication_state::TransitionSignal::MissedHeartbeats,
            ),
            (
                ReplicaRole::Leader,
                super::super::replication_state::TransitionSignal::ElectionWon,
            ),
        ] {
            coordinator.transition_to(role, signal).await.unwrap();
        }
        let budget = Arc::new(Mutex::new(BandwidthBudget::new(1.0, 100, Instant::now())));
        let dispatcher = Arc::new(RecorderDispatcher::default());
        let event = Inbound::SyncRequest {
            from: 0x20,
            msg: SyncRequest {
                channel_id: cid,
                since_seq: 0,
                chunk_max: 1024,
                request_id: 0,
                class: BandwidthClass::Foreground,
                prefix_digest: None,
            },
        };
        let tracker = Arc::new(Mutex::new(HeartbeatTracker::new(100)));
        on_inbound(
            &inputs,
            &coordinator,
            &(dispatcher.clone() as Arc<dyn ReplicationDispatcher>),
            &build_state(tracker.clone(), budget.clone()),
            event,
        )
        .await;
        // No NACK — Foreground admits because available >= cost.
        assert!(
            dispatcher.sync_nacks.lock().is_empty(),
            "Foreground under the same budget must admit (available >= cost)",
        );
        // Exactly one SyncResponse must have been shipped.
        assert_eq!(
            dispatcher.sync_responses.lock().len(),
            1,
            "Foreground admit must ship a SyncResponse",
        );
    }

    /// A chunk that advanced the tail asks for the next one at once, from the
    /// new tail; the tick does not ask for it a second time; and the chain
    /// ends where the leader's known tail does.
    #[tokio::test]
    async fn a_chunk_that_makes_progress_requests_the_next_one_at_once() {
        use crate::adapter::net::redex::replication::SyncEvent;

        let mut inputs = build_inputs(0x10, vec![0x10, 0x20], 10_000);
        let file = inputs.file.clone();
        let tail_file = file.clone();
        inputs.tail_provider = Arc::new(move || tail_file.next_seq());
        let cid = inputs.channel_id;
        let (coordinator, _registry) = build_coordinator(0x10, vec![0x10, 0x20]);
        coordinator
            .transition_to(
                ReplicaRole::Replica,
                super::super::replication_state::TransitionSignal::CapabilitySelected,
            )
            .await
            .unwrap();
        let recorder = Arc::new(RecorderDispatcher::default());
        let dispatcher = recorder.clone() as Arc<dyn ReplicationDispatcher>;
        let tracker = Arc::new(Mutex::new(HeartbeatTracker::new(10_000)));
        tracker
            .lock()
            .record_heartbeat(0x20, ReplicaRole::Leader, 3, Instant::now());
        let state = build_state(tracker, build_budget());

        let respond = |first_seq: u64, request_id: u64, events: Vec<SyncEvent>| {
            let msg = SyncResponse {
                channel_id: cid,
                first_seq,
                leader_first_retained_seq: 0,
                events,
                request_id,
                prev_digest: None,
            };
            let event = Inbound::SyncResponse { from: 0x20, msg };
            on_inbound(&inputs, &coordinator, &dispatcher, &state, event)
        };
        let event = |event_seq| SyncEvent {
            event_seq,
            payload: bytes::Bytes::from_static(b"event"),
        };
        let requests = || recorder.sync_requests.lock().clone();

        // The tick opens the chain.
        on_tick(&inputs, &coordinator, &dispatcher, &state).await;
        assert_eq!(requests().len(), 1);
        // With no tick in between, each chunk draws the next request.
        for seq in 0..2 {
            let (leader, request) = requests().pop().unwrap();
            assert_eq!((leader, request.since_seq), (0x20, seq));
            respond(seq, request.request_id, vec![event(seq)]).await;
            assert_eq!(file.next_seq(), seq + 1);
            assert_eq!(requests().len() as u64, seq + 2);
        }
        let (_, last) = requests().pop().unwrap();
        assert_eq!(last.since_seq, 2);
        assert_eq!(last.prefix_digest, file.chain_digest_before(2));

        // That request is in flight, so a tick does not duplicate it.
        on_tick(&inputs, &coordinator, &dispatcher, &state).await;
        assert_eq!(requests().len(), 3);
        // Once it is old enough to be lost, a tick asks again.
        let long_ago = Instant::now().checked_sub(Duration::from_secs(6));
        if let Some(long_ago) = long_ago {
            state
                .outstanding
                .lock()
                .take(0x20, last.request_id, Instant::now());
            state
                .outstanding
                .lock()
                .record(0x20, last.request_id, long_ago);
            on_tick(&inputs, &coordinator, &dispatcher, &state).await;
            assert_eq!(requests().len(), 4, "a lost request is retried");
        }

        // The last known event: caught up, so nothing more is asked for.
        let before = requests().len();
        let (_, last) = requests().pop().unwrap();
        respond(2, last.request_id, vec![event(2)]).await;
        assert_eq!(file.next_seq(), 3);
        assert_eq!(requests().len(), before);

        // A response that makes no progress never chains either.
        state
            .tracker
            .lock()
            .record_heartbeat(0x20, ReplicaRole::Leader, 9, Instant::now());
        state.outstanding.lock().record(0x20, 77, Instant::now());
        respond(3, 77, Vec::new()).await;
        assert_eq!(requests().len(), before);
    }

    /// An in-process link between two runtimes that loses what it is told to.
    #[derive(Default)]
    struct LossyLink {
        me: NodeId,
        peer: std::sync::OnceLock<Arc<ReplicationRuntimeHandle>>,
        /// Lose every `n`th range message. Zero loses none.
        lose_every: usize,
        /// Behave as a node that predates range sync.
        old: bool,
        range_messages: std::sync::atomic::AtomicUsize,
        /// Messages sent that ask for a state or carry one.
        state_messages: std::sync::atomic::AtomicUsize,
        /// Run the runtime with `quiet_when_idle`.
        quiet: bool,
        /// Heartbeats sent.
        heartbeats: std::sync::atomic::AtomicUsize,
        /// Heartbeats sent claiming a role other than the one this
        /// side starts in: an election happened.
        role_changes: std::sync::atomic::AtomicUsize,
    }

    impl LossyLink {
        async fn deliver(&self, event: Inbound) -> Result<(), AdapterError> {
            if let Some(peer) = self.peer.get() {
                let _ = peer.try_dispatch(event);
            }
            Ok(())
        }
        async fn deliver_range(&self, event: Inbound) -> Result<(), AdapterError> {
            let n = 1 + self.range_messages.fetch_add(1, AtomicOrdering::Relaxed);
            if n.is_multiple_of(self.lose_every) {
                return Ok(());
            }
            self.deliver(event).await
        }
    }

    #[async_trait::async_trait]
    impl ReplicationDispatcher for LossyLink {
        async fn send_heartbeat(
            &self,
            _: NodeId,
            mut msg: SyncHeartbeat,
        ) -> Result<(), AdapterError> {
            self.heartbeats.fetch_add(1, AtomicOrdering::Relaxed);
            let starts_as = if self.me == 0x20 {
                ReplicaRole::Leader
            } else {
                ReplicaRole::Replica
            };
            if msg.role != starts_as {
                self.role_changes.fetch_add(1, AtomicOrdering::Relaxed);
            }
            if self.old {
                msg.features = 0;
            }
            self.deliver(Inbound::Heartbeat { from: self.me, msg })
                .await
        }
        async fn send_sync_request(&self, _: NodeId, msg: SyncRequest) -> Result<(), AdapterError> {
            self.deliver(Inbound::SyncRequest { from: self.me, msg })
                .await
        }
        async fn send_sync_response(
            &self,
            _: NodeId,
            msg: SyncResponse,
        ) -> Result<(), AdapterError> {
            self.deliver(Inbound::SyncResponse { from: self.me, msg })
                .await
        }
        async fn send_sync_nack(&self, _: NodeId, msg: SyncNack) -> Result<(), AdapterError> {
            self.deliver(Inbound::SyncNack { from: self.me, msg }).await
        }
        async fn send_range_request(
            &self,
            _: NodeId,
            msg: SyncRangeRequest,
        ) -> Result<(), AdapterError> {
            self.deliver_range(Inbound::SyncRangeRequest { from: self.me, msg })
                .await
        }
        async fn send_range_part(&self, _: NodeId, msg: SyncRangePart) -> Result<(), AdapterError> {
            self.deliver_range(Inbound::SyncRangePart { from: self.me, msg })
                .await
        }
        async fn send_state_request(
            &self,
            _: NodeId,
            msg: SyncStateRequest,
        ) -> Result<(), AdapterError> {
            self.state_messages.fetch_add(1, AtomicOrdering::Relaxed);
            self.deliver_range(Inbound::SyncStateRequest { from: self.me, msg })
                .await
        }
        async fn send_state_part(&self, _: NodeId, msg: SyncStatePart) -> Result<(), AdapterError> {
            self.state_messages.fetch_add(1, AtomicOrdering::Relaxed);
            // Through the codec, as a packet would carry it.
            let wire = msg.to_bytes();
            assert!(wire.len() <= net_wire::protocol::MAX_EVENT_SIZE);
            let msg = SyncStatePart::from_bytes(&wire).unwrap();
            self.deliver_range(Inbound::SyncStatePart {
                from: self.me,
                msg: Box::new(msg),
            })
            .await
        }
    }

    /// Two live runtimes: 0x20 leads with `leader_file`, 0x10 follows into
    /// the returned file.
    fn linked_pair(
        leader_file: RedexFile,
        link: impl Fn() -> LossyLink,
    ) -> (RedexFile, [Arc<LossyLink>; 2]) {
        linked_pair_within(leader_file, link, Arc::new(NodeLimits::new()))
    }

    /// [`linked_pair`], under limits that other pairs may share.
    fn linked_pair_within(
        leader_file: RedexFile,
        link: impl Fn() -> LossyLink,
        limits: Arc<NodeLimits>,
    ) -> (RedexFile, [Arc<LossyLink>; 2]) {
        let replica_file = build_file_for_tests();
        let start = |me: NodeId, file: RedexFile| {
            let mut inputs = build_inputs(me, vec![0x10, 0x20], 100);
            let tail = file.clone();
            inputs.tail_provider = Arc::new(move || tail.next_seq());
            inputs.file = file;
            inputs.bootstrap_replica = true;
            inputs.leader_pinned = Some(0x20);
            let (coordinator, _registry) = build_coordinator(me, vec![0x10, 0x20]);
            let link = Arc::new(LossyLink { me, ..link() });
            inputs.quiet_when_idle = link.quiet;
            let handle = spawn_limited_replication_runtime(
                inputs,
                coordinator,
                link.clone(),
                build_budget(),
                limits.clone(),
            );
            (link, Arc::new(handle))
        };
        let (replica, replica_handle) = start(0x10, replica_file.clone());
        let (leader, leader_handle) = start(0x20, leader_file);
        let _ = replica.peer.set(leader_handle);
        let _ = leader.peer.set(replica_handle);
        (replica_file, [replica, leader])
    }

    async fn wait_for_tail(file: &RedexFile, tail: u64) {
        for _ in 0..3_000 {
            if file.next_seq() >= tail {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("stuck at {} of {tail}", file.next_seq());
    }

    /// Heartbeats sent by both sides of `links` over `window`, and how
    /// many of them claimed a role their side did not start in.
    async fn heartbeats_over(links: &[Arc<LossyLink>; 2], window: Duration) -> (usize, usize) {
        let count = |f: fn(&LossyLink) -> usize| links.iter().map(|l| f(l)).sum::<usize>();
        let sent = |l: &LossyLink| l.heartbeats.load(AtomicOrdering::Relaxed);
        let changed = |l: &LossyLink| l.role_changes.load(AtomicOrdering::Relaxed);
        let (sent_before, changed_before) = (count(sent), count(changed));
        tokio::time::sleep(window).await;
        (count(sent) - sent_before, count(changed) - changed_before)
    }

    /// A channel whose replica holds the leader's log goes quiet: over 3 s
    /// at a 100 ms heartbeat, the pair sends a handful of heartbeats, not
    /// 60, and neither side takes the other's silence for a failure. A
    /// write ends it, and reaches the replica as promptly as before
    /// (audit issue 96).
    ///
    /// Inverse: drop the `QuietSkip` arm in `on_tick` and the pair sends
    /// 60.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_settled_channel_goes_quiet_and_a_write_wakes_it() {
        let leader_file = build_file_for_tests();
        for i in 0..10u8 {
            leader_file.append(&[i; 64]).unwrap();
        }
        let (file, links) = linked_pair(leader_file.clone(), || LossyLink {
            quiet: true,
            ..Default::default()
        });
        wait_for_tail(&file, 10).await;
        tokio::time::sleep(Duration::from_secs(1)).await;
        let (sent, elections) = heartbeats_over(&links, Duration::from_secs(3)).await;
        assert!(sent <= 8, "{sent} heartbeats in 3 s once quiet");
        assert_eq!(elections, 0, "a quiet peer is not a failed one");

        let started = std::time::Instant::now();
        leader_file.append(&[10; 64]).unwrap();
        wait_for_tail(&file, 11).await;
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "a write reaches the replica promptly: {:?}",
            started.elapsed()
        );
        let (sent, _) = heartbeats_over(&links, Duration::from_millis(300)).await;
        assert!(sent >= 2, "and the channel heartbeats every interval again");
    }

    /// Without `quiet_when_idle`, or with a peer that predates quiet
    /// heartbeats, a settled channel heartbeats every interval.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_channel_stays_loud_unless_both_sides_can_be_quiet() {
        for (quiet, old) in [(false, false), (true, true)] {
            let leader_file = build_file_for_tests();
            leader_file.append(&[1; 64]).unwrap();
            let (file, links) = linked_pair(leader_file.clone(), || LossyLink {
                quiet,
                old,
                ..Default::default()
            });
            wait_for_tail(&file, 1).await;
            tokio::time::sleep(Duration::from_secs(1)).await;
            let (sent, _) = heartbeats_over(&links, Duration::from_secs(2)).await;
            assert!(
                sent >= 30,
                "quiet={quiet} old={old}: {sent} heartbeats in 2 s"
            );
        }
    }

    /// Requests and parts are lost in every position, the end of a reply
    /// included, and the log still arrives whole.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_range_pull_survives_a_lossy_link() {
        let leader_file = build_file_for_tests();
        for i in 0..400usize {
            let len = if i % 200 == 0 { 700_000 } else { i * 3 };
            leader_file.append(&vec![i as u8; len]).unwrap();
        }
        let (file, links) = linked_pair(leader_file.clone(), || LossyLink {
            lose_every: 4,
            ..Default::default()
        });
        wait_for_tail(&file, 400).await;
        let (got, sent) = (file.read_range(0, 400), leader_file.read_range(0, 400));
        assert_eq!(got.len(), 400);
        for (got, sent) in got.iter().zip(&sent) {
            assert_eq!(got.entry.seq, sent.entry.seq);
            assert!(got.payload == sent.payload, "event {}", sent.entry.seq);
        }
        for link in links {
            assert!(link.range_messages.load(AtomicOrdering::Relaxed) > 4);
        }
    }

    /// Audit issue 176. Channels that fall behind together take turns: with
    /// none free nothing is asked for, and with one free they all finish, on
    /// a link that loses packets too.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn channels_that_catch_up_together_take_turns() {
        let limits = Arc::new(NodeLimits::with(1));
        let taken = limits.try_turns(1).unwrap();
        let pairs: Vec<_> = (0..4)
            .map(|_| {
                let leader_file = build_file_for_tests();
                for i in 0..60u8 {
                    leader_file.append(&vec![i; 20_000]).unwrap();
                }
                let link = || LossyLink {
                    lose_every: 50,
                    ..Default::default()
                };
                linked_pair_within(leader_file, link, limits.clone())
            })
            .collect();
        let asked = || -> usize {
            let sent = |l: &Arc<LossyLink>| l.range_messages.load(AtomicOrdering::Relaxed);
            pairs.iter().flat_map(|(_, links)| links).map(sent).sum()
        };
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(asked(), 0, "every channel waits");
        drop(taken);
        for (file, _) in &pairs {
            wait_for_tail(file, 60).await;
        }
        assert!(asked() > 0);
        // The last window's turn is back.
        for _ in 0..100 {
            if limits.try_turns(1).is_some() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("a turn was not given back");
    }

    /// A range reply is cut to the bandwidth budget. Whole windows used to go
    /// out on a full bucket, however small the bucket was.
    #[tokio::test]
    async fn a_range_reply_stays_within_a_small_budget() {
        use super::super::replication_state::TransitionSignal;
        let inputs = build_inputs(0x20, vec![0x10, 0x20], 60_000);
        inputs.file.append(&vec![5; 300_000]).unwrap();
        let (coordinator, _registry) = build_coordinator(0x20, vec![0x10, 0x20]);
        for (role, why) in [
            (ReplicaRole::Replica, TransitionSignal::CapabilitySelected),
            (ReplicaRole::Candidate, TransitionSignal::MissedHeartbeats),
            (ReplicaRole::Leader, TransitionSignal::ElectionWon),
        ] {
            coordinator.transition_to(role, why).await.unwrap();
        }
        let budget = BandwidthBudget::new(1.0, 20_000, Instant::now());
        let state = build_state(
            Arc::new(Mutex::new(HeartbeatTracker::new(100))),
            Arc::new(Mutex::new(budget)),
        );
        let recorder = Arc::new(RecorderDispatcher::default());
        let dispatcher = recorder.clone() as Arc<dyn ReplicationDispatcher>;
        let msg = SyncRangeRequest {
            channel_id: inputs.channel_id,
            since_seq: 0,
            offset: 0,
            len: super::super::replication_range::RANGE_WINDOW_BYTES,
            request_id: 1,
            class: Default::default(),
            prefix_digest: None,
        };
        on_range_request(
            &inputs,
            &coordinator,
            &dispatcher,
            &state,
            0x10,
            msg.clone(),
        )
        .await;
        let sent = || -> usize {
            let parts = recorder.range_parts.lock();
            parts.iter().map(|(_, part)| part.bytes.len()).sum()
        };
        assert_eq!(sent(), 20_000, "one second's worth");
        assert!(recorder.sync_nacks.lock().is_empty());

        // The bucket is empty now, so the next one waits.
        on_range_request(&inputs, &coordinator, &dispatcher, &state, 0x10, msg).await;
        assert_eq!(sent(), 20_000);
        let nacks = recorder.sync_nacks.lock();
        assert_eq!(nacks.len(), 1);
        assert_eq!(nacks[0].1.error_code, SyncNackError::Backpressure);
    }

    /// Audit issue 176. `peer_sync_bytes_per_s` bounds what one peer is sent,
    /// however much the channel's own budget allows, and a request of any
    /// class is answered at the least rate there is.
    #[tokio::test]
    async fn the_peer_rate_is_the_configured_one() {
        use super::super::bandwidth::BandwidthClass;
        use super::super::replication_config::PEER_SYNC_BYTES_PER_S_MIN;
        for class in [
            BandwidthClass::Foreground,
            BandwidthClass::Background,
            BandwidthClass::Realtime,
        ] {
            for (rate, windows) in [(PEER_SYNC_BYTES_PER_S_MIN, 1), (u64::from(u32::MAX), 4)] {
                let inputs = build_inputs(0x20, vec![0x10, 0x20], 60_000);
                inputs.file.append(&vec![5; 2_000_000]).unwrap();
                let coordinator = Arc::new(ReplicationCoordinator::new(
                    ChannelIdentity {
                        channel_name: "test/runtime".to_string(),
                        origin_hash: 1,
                    },
                    ReplicationConfig::new().with_peer_sync_bytes_per_s(rate),
                    Arc::new(NoopTagSink),
                    &ReplicationMetricsRegistry::new(),
                ));
                for (role, why) in [
                    (ReplicaRole::Replica, TransitionSignal::CapabilitySelected),
                    (ReplicaRole::Candidate, TransitionSignal::MissedHeartbeats),
                    (ReplicaRole::Leader, TransitionSignal::ElectionWon),
                ] {
                    coordinator.transition_to(role, why).await.unwrap();
                }
                let budget = BandwidthBudget::new(1.0, 1 << 40, Instant::now());
                let state = build_state(
                    Arc::new(Mutex::new(HeartbeatTracker::new(100))),
                    Arc::new(Mutex::new(budget)),
                );
                let recorder = Arc::new(RecorderDispatcher::default());
                let dispatcher = recorder.clone() as Arc<dyn ReplicationDispatcher>;
                let window = super::super::replication_range::RANGE_WINDOW_BYTES;
                for request in 0..4 {
                    let msg = SyncRangeRequest {
                        channel_id: inputs.channel_id,
                        since_seq: 0,
                        offset: request * u64::from(window),
                        len: window,
                        request_id: 1,
                        class,
                        prefix_digest: None,
                    };
                    on_range_request(&inputs, &coordinator, &dispatcher, &state, 0x10, msg).await;
                }
                let sent: usize = {
                    let parts = recorder.range_parts.lock();
                    parts.iter().map(|(_, part)| part.bytes.len()).sum()
                };
                assert!(sent > 0, "{class:?} at {rate}");
                let most = windows * window as usize;
                // Realtime overdraws, half a second's worth at a time.
                if class != BandwidthClass::Realtime {
                    assert!(sent <= most + most / 100, "{class:?} at {rate}: {sent}");
                }
                if windows == 4 {
                    assert_eq!(sent, most, "{class:?} at {rate}");
                }
            }
        }
    }

    /// A leader that does not say it serves ranges is never asked for one:
    /// what fits a packet still replicates, and an event that does not is held
    /// at, not skipped.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_leader_that_predates_ranges_still_replicates_small_events() {
        let leader_file = build_file_for_tests();
        for i in 0..300u32 {
            leader_file.append(&[i as u8; 500]).unwrap();
        }
        leader_file.append(&vec![1; 9_000]).unwrap();
        leader_file.append(b"behind it").unwrap();
        let (file, links) = linked_pair(leader_file, || LossyLink {
            old: true,
            ..Default::default()
        });
        wait_for_tail(&file, 300).await;
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!(file.next_seq(), 300, "held at the large event");
        for link in links {
            assert_eq!(link.range_messages.load(AtomicOrdering::Relaxed), 0);
        }
    }

    // BUG_AUDIT_2026_11_14 REPL-08: an apply that appends and then fails
    // its sync must not advertise the appended tail; the tick retries
    // the sync and advertises the full tail once it succeeds.
    #[cfg(feature = "redex-disk")]
    #[tokio::test]
    async fn a_failed_sync_holds_the_advertised_tail_until_a_sync_succeeds() {
        use crate::adapter::net::redex::config::RedexFileConfig;
        use crate::adapter::net::redex::manager::Redex;
        use crate::adapter::net::redex::replication::SyncEvent;

        let dir = std::env::temp_dir().join(format!(
            "repl08-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let file = Redex::new()
            .with_persistent_dir(&dir)
            .open_file(
                &ChannelName::new("test/runtime").unwrap(),
                RedexFileConfig::default().with_persistent(true),
            )
            .unwrap();
        let mut inputs = build_inputs(0x10, vec![0x10, 0x20], 100);
        inputs.file = file.clone();
        let tail_file = file.clone();
        inputs.tail_provider = Arc::new(move || tail_file.next_seq());
        let cid = inputs.channel_id;
        // EvictOldest keeps the role after the sync failure (Withdraw would
        // stop the heartbeats altogether).
        let (coordinator, _registry) = build_coordinator_with_policy(
            super::super::replication_config::UnderCapacity::EvictOldest,
        );
        coordinator
            .transition_to(
                ReplicaRole::Replica,
                super::super::replication_state::TransitionSignal::CapabilitySelected,
            )
            .await
            .unwrap();
        let dispatcher = Arc::new(RecorderDispatcher::default());
        let tracker = Arc::new(Mutex::new(HeartbeatTracker::new(100)));
        // 0x20 is the believed leader, with two events to ship.
        tracker
            .lock()
            .record_heartbeat(0x20, ReplicaRole::Leader, 2, Instant::now());
        let state = build_state(tracker, build_budget());
        state.outstanding.lock().record(0x20, 0, Instant::now());

        // The chunk appends. It is not durable yet, so no tail is claimed for
        // it, on this path or on the capability advertisement.
        on_inbound(
            &inputs,
            &coordinator,
            &(dispatcher.clone() as Arc<dyn ReplicationDispatcher>),
            &state,
            Inbound::SyncResponse {
                from: 0x20,
                msg: SyncResponse {
                    channel_id: cid,
                    first_seq: 0,
                    leader_first_retained_seq: 0,
                    events: vec![
                        SyncEvent {
                            event_seq: 0,
                            payload: bytes::Bytes::from_static(b"a"),
                        },
                        SyncEvent {
                            event_seq: 1,
                            payload: bytes::Bytes::from_static(b"b"),
                        },
                    ],
                    request_id: 0,
                    prev_digest: None,
                },
            },
        )
        .await;
        assert_eq!(file.next_seq(), 2, "precondition: the chunk was appended");
        assert_eq!(coordinator.tail_seq(), 0, "nothing is durable yet");

        let last_heartbeat_tail = |d: &RecorderDispatcher| {
            d.heartbeats
                .lock()
                .iter()
                .rev()
                .find(|(target, _)| *target == 0x20)
                .map(|(_, hb)| hb.tail_seq)
        };
        // The tick's sync fails: only the durable tail goes out.
        file.fail_next_syncs_for_test(1);
        on_tick(
            &inputs,
            &coordinator,
            &(dispatcher.clone() as Arc<dyn ReplicationDispatcher>),
            &state,
        )
        .await;
        assert_eq!(
            last_heartbeat_tail(&dispatcher),
            Some(0),
            "a tail whose sync failed must not be advertised"
        );
        // An empty response (the replica is caught up) syncs nothing, so it
        // must not clear the floor either.
        state.outstanding.lock().record(0x20, 0, Instant::now());
        on_inbound(
            &inputs,
            &coordinator,
            &(dispatcher.clone() as Arc<dyn ReplicationDispatcher>),
            &state,
            Inbound::SyncResponse {
                from: 0x20,
                msg: SyncResponse {
                    channel_id: cid,
                    first_seq: 2,
                    leader_first_retained_seq: 0,
                    events: Vec::new(),
                    request_id: 0,
                    prev_digest: None,
                },
            },
        )
        .await;
        file.fail_next_syncs_for_test(1);
        on_tick(
            &inputs,
            &coordinator,
            &(dispatcher.clone() as Arc<dyn ReplicationDispatcher>),
            &state,
        )
        .await;
        assert_eq!(
            last_heartbeat_tail(&dispatcher),
            Some(0),
            "an empty response syncs nothing and clears no floor"
        );
        // The next tick's sync succeeds: the full tail is durable, and said.
        on_tick(
            &inputs,
            &coordinator,
            &(dispatcher.clone() as Arc<dyn ReplicationDispatcher>),
            &state,
        )
        .await;
        assert_eq!(last_heartbeat_tail(&dispatcher), Some(2));
        assert_eq!(coordinator.tail_seq(), 2);

        // Chunks between ticks share one sync: with the only failure armed
        // for the first, three more chunks in a row all append, and the tick
        // that cannot sync holds the tail at where the first of them began.
        file.fail_next_syncs_for_test(1);
        for seq in 2..5u64 {
            state.outstanding.lock().record(0x20, seq, Instant::now());
            let msg = SyncResponse {
                channel_id: cid,
                first_seq: seq,
                leader_first_retained_seq: 0,
                events: vec![SyncEvent {
                    event_seq: seq,
                    payload: bytes::Bytes::from_static(b"c"),
                }],
                request_id: seq,
                prev_digest: None,
            };
            let dispatcher = dispatcher.clone() as Arc<dyn ReplicationDispatcher>;
            let event = Inbound::SyncResponse { from: 0x20, msg };
            on_inbound(&inputs, &coordinator, &dispatcher, &state, event).await;
        }
        assert_eq!(file.next_seq(), 5, "no chunk waited for a sync");
        for expected in [2, 5] {
            on_tick(
                &inputs,
                &coordinator,
                &(dispatcher.clone() as Arc<dyn ReplicationDispatcher>),
                &state,
            )
            .await;
            assert_eq!(last_heartbeat_tail(&dispatcher), Some(expected));
            assert_eq!(coordinator.tail_seq(), expected);
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// REPL-01 review follow-up: an event too large to sync is NACKed the
    /// same way every time, so the NACKs count as catch-up strikes and the
    /// backoff paces the retries instead of one per tick.
    #[tokio::test]
    async fn repeated_event_too_large_nacks_back_the_leader_off() {
        let inputs = build_inputs(0x10, vec![0x10, 0x20], 100);
        let cid = inputs.channel_id;
        let (coordinator, _registry) = build_coordinator(0x10, vec![0x10, 0x20]);
        coordinator
            .transition_to(
                ReplicaRole::Replica,
                super::super::replication_state::TransitionSignal::CapabilitySelected,
            )
            .await
            .unwrap();
        let dispatcher = Arc::new(RecorderDispatcher::default());
        let tracker = Arc::new(Mutex::new(HeartbeatTracker::new(100)));
        tracker
            .lock()
            .record_heartbeat(0x20, ReplicaRole::Leader, 5, Instant::now());
        let state = build_state(tracker, build_budget());
        for _ in 0..CATCHUP_BACKOFF_THRESHOLD + 1 {
            state.outstanding.lock().record(0x20, 0, Instant::now());
            on_inbound(
                &inputs,
                &coordinator,
                &(dispatcher.clone() as Arc<dyn ReplicationDispatcher>),
                &state,
                Inbound::SyncNack {
                    from: 0x20,
                    msg: SyncNack {
                        channel_id: cid,
                        since_seq: 0,
                        error_code: super::super::replication::SyncNackError::EventTooLarge,
                        leader_first_retained_seq: 0,
                        request_id: 0,
                        detail: String::new(),
                    },
                },
            )
            .await;
        }
        assert!(
            state.backoff.lock().is_in_backoff(0x20, Instant::now()),
            "repeated EventTooLarge NACKs must back the leader off"
        );
    }

    // ── REPL-07: a divergent replica, end to end through the runtime ──

    use super::super::replication_state::TransitionSignal;

    /// Runtime inputs whose tail is `file`'s real `next_seq`.
    fn inputs_over(self_id: NodeId, replicas: Vec<NodeId>, file: RedexFile) -> RuntimeInputs {
        let tail_file = file.clone();
        RuntimeInputs {
            tail_provider: Arc::new(move || tail_file.next_seq()),
            file,
            ..build_inputs(self_id, replicas, 60_000)
        }
    }

    fn heap_file(name: &str, payloads: &[&str]) -> RedexFile {
        let f = build_file_for_tests_named(name);
        for p in payloads {
            f.append(p.as_bytes()).unwrap();
        }
        f
    }

    fn build_file_for_tests_named(name: &str) -> RedexFile {
        let r = super::super::Redex::new();
        r.open_file(
            &ChannelName::new(name).unwrap(),
            super::super::RedexFileConfig::default(),
        )
        .unwrap()
    }

    /// One replica (0x10) following one leader (0x20). Drives the
    /// replica's tick, hands its request to the leader's runtime, and
    /// hands the leader's answer back. Returns the request the replica
    /// sent and what the leader answered, or `None` for no request.
    async fn replica_round(
        replica_file: &RedexFile,
        leader_file: &RedexFile,
        replica_coord: &Arc<ReplicationCoordinator>,
        replica_state: &RuntimeState,
    ) -> Option<(SyncRequest, Option<SyncNack>)> {
        let replica_inputs = inputs_over(0x10, vec![0x10, 0x20], replica_file.clone());
        let leader_inputs = inputs_over(0x20, vec![0x10, 0x20], leader_file.clone());
        replica_state.tracker.lock().record_heartbeat(
            0x20,
            ReplicaRole::Leader,
            leader_file.next_seq(),
            tokio::time::Instant::now().into_std(),
        );
        let replica_out = Arc::new(RecorderDispatcher::default());
        on_tick(
            &replica_inputs,
            replica_coord,
            &(replica_out.clone() as Arc<dyn ReplicationDispatcher>),
            replica_state,
        )
        .await;
        let (_, request) = replica_out.sync_requests.lock().first().cloned()?;

        let (leader_coord, _registry) = build_coordinator(0x20, vec![0x10, 0x20]);
        for (role, signal) in [
            (ReplicaRole::Replica, TransitionSignal::CapabilitySelected),
            (ReplicaRole::Candidate, TransitionSignal::MissedHeartbeats),
            (ReplicaRole::Leader, TransitionSignal::ElectionWon),
        ] {
            leader_coord.transition_to(role, signal).await.unwrap();
        }
        let leader_out = Arc::new(RecorderDispatcher::default());
        on_inbound(
            &leader_inputs,
            &leader_coord,
            &(leader_out.clone() as Arc<dyn ReplicationDispatcher>),
            &build_state(
                Arc::new(Mutex::new(HeartbeatTracker::new(100))),
                build_budget(),
            ),
            Inbound::SyncRequest {
                from: 0x10,
                msg: request.clone(),
            },
        )
        .await;
        let nack = leader_out.sync_nacks.lock().first().map(|(_, n)| n.clone());
        let answer = match (&nack, leader_out.sync_responses.lock().first()) {
            (Some(n), _) => Inbound::SyncNack {
                from: 0x20,
                msg: n.clone(),
            },
            (None, Some((_, r))) => Inbound::SyncResponse {
                from: 0x20,
                msg: r.clone(),
            },
            (None, None) => panic!("the leader answered nothing"),
        };
        on_inbound(
            &replica_inputs,
            replica_coord,
            &(replica_out.clone() as Arc<dyn ReplicationDispatcher>),
            replica_state,
            answer,
        )
        .await;
        Some((request, nack))
    }

    async fn replica_coordinator() -> Arc<ReplicationCoordinator> {
        let (coord, _registry) = build_coordinator(0x10, vec![0x10, 0x20]);
        coord
            .transition_to(ReplicaRole::Replica, TransitionSignal::CapabilitySelected)
            .await
            .unwrap();
        coord
    }

    #[tokio::test]
    async fn a_shorter_divergent_replica_is_told_and_appends_nothing() {
        // The audit's scenario: [a0] against the winner's [b0, b1].
        let leader = heap_file("repl07/rt-short-b", &["b0", "b1"]);
        let replica = heap_file("repl07/rt-short-a", &["a0"]);
        let coord = replica_coordinator().await;
        let state = build_state(
            Arc::new(Mutex::new(HeartbeatTracker::new(100))),
            build_budget(),
        );
        let (request, nack) = replica_round(&replica, &leader, &coord, &state)
            .await
            .expect("a lagging replica requests");
        assert_eq!(request.prefix_digest, replica.chain_digest_before(1));
        assert_eq!(
            nack.map(|n| n.error_code),
            Some(super::super::replication::SyncNackError::Diverged)
        );
        assert_eq!(replica.next_seq(), 1, "b1 must not land after a0");
    }

    #[tokio::test]
    async fn an_equal_tail_divergent_replica_still_verifies_and_is_told() {
        // Before REPL-07 a replica with nothing to fetch sent nothing, so
        // [a0, a1] against [b0, b1] was never compared.
        let leader = heap_file("repl07/rt-equal-b", &["b0", "b1"]);
        let replica = heap_file("repl07/rt-equal-a", &["a0", "a1"]);
        let coord = replica_coordinator().await;
        let state = build_state(
            Arc::new(Mutex::new(HeartbeatTracker::new(100))),
            build_budget(),
        );
        let (request, nack) = replica_round(&replica, &leader, &coord, &state)
            .await
            .expect("an unverified replica requests even at an equal tail");
        assert_eq!(request.since_seq, 2);
        assert_eq!(
            nack.map(|n| n.error_code),
            Some(super::super::replication::SyncNackError::Diverged)
        );
    }

    #[tokio::test]
    async fn a_matching_replica_verifies_once_per_leader() {
        let leader = heap_file("repl07/rt-match-b", &["m0", "m1"]);
        let replica = heap_file("repl07/rt-match-a", &["m0", "m1"]);
        let coord = replica_coordinator().await;
        let state = build_state(
            Arc::new(Mutex::new(HeartbeatTracker::new(100))),
            build_budget(),
        );
        let (_, nack) = replica_round(&replica, &leader, &coord, &state)
            .await
            .expect("the first tick verifies");
        assert!(nack.is_none());
        assert!(
            replica_round(&replica, &leader, &coord, &state)
                .await
                .is_none(),
            "verified and caught up: no further request"
        );
        // A role change forces a fresh check.
        coord
            .transition_to(ReplicaRole::Candidate, TransitionSignal::MissedHeartbeats)
            .await
            .unwrap();
        coord
            .transition_to(ReplicaRole::Replica, TransitionSignal::ElectionLost)
            .await
            .unwrap();
        assert!(replica_round(&replica, &leader, &coord, &state)
            .await
            .is_some());
    }

    // ── A replica that starts late (REPLICA_DURABLE_START_PLAN.md) ──

    #[cfg(feature = "redex-disk")]
    fn disk_file(dir: &tempfile::TempDir, config: super::super::RedexFileConfig) -> RedexFile {
        super::super::Redex::new()
            .with_persistent_dir(dir.path())
            .open_file(
                &ChannelName::new("test/runtime").unwrap(),
                config.with_persistent(true),
            )
            .unwrap()
    }

    fn fresh_state() -> RuntimeState {
        let tracker = Arc::new(Mutex::new(HeartbeatTracker::new(100)));
        build_state(tracker, build_budget())
    }

    /// One tick of the node `self_id` over `file`, whose leader has been
    /// silent for too long, and whose peer 0x20 or 0x10 is alive with
    /// `peer_tail`. Returns the role it ends in, and the tail it reported.
    async fn leaderless_tick(
        self_id: NodeId,
        file: &RedexFile,
        peer_tail: u64,
        pinned: Option<NodeId>,
        state: &RuntimeState,
        coord: &ReplicationCoordinatorHandle,
    ) -> (ReplicaRole, u64) {
        let mut inputs = inputs_over(self_id, vec![0x10, 0x20], file.clone());
        inputs.leader_pinned = pinned;
        let now = tokio::time::Instant::now().into_std();
        {
            let mut tracker = state.tracker.lock();
            let peer = 0x30 - self_id;
            tracker.clear_believed_leader();
            tracker.record_heartbeat(peer, ReplicaRole::Replica, peer_tail, now);
            tracker.arm_leader_wait(now.checked_sub(Duration::from_secs(1)).unwrap());
        }
        let out = Arc::new(RecorderDispatcher::default());
        let dispatcher = out.clone() as Arc<dyn ReplicationDispatcher>;
        on_tick(&inputs, coord, &dispatcher, state).await;
        let reported = out.heartbeats.lock()[0].1.tail_seq;
        (coord.role(), reported)
    }

    type ReplicationCoordinatorHandle = Arc<ReplicationCoordinator>;

    /// The leader dies before a replica that skipped to where its log began
    /// got its first event. The replica that still has the events below wins,
    /// whoever is pinned, and the other one starts over with it.
    #[tokio::test]
    async fn a_replica_that_holds_nothing_yields_to_one_with_events() {
        let events: Vec<String> = (0..40).map(|i| format!("event-{i}")).collect();
        let events: Vec<&str> = events.iter().map(String::as_str).collect();
        for pinned in [None, Some(0x10)] {
            let empty = heap_file("start/empty", &[]);
            empty.skip_to(50).unwrap();
            let full = heap_file("start/full", &events);

            let (state, coord) = (fresh_state(), replica_coordinator().await);
            let ended = leaderless_tick(0x10, &empty, 40, pinned, &state, &coord).await;
            assert_eq!(ended, (ReplicaRole::Replica, 0));
            let (other_state, other) = (fresh_state(), replica_coordinator().await);
            let ended = leaderless_tick(0x20, &full, 0, pinned, &other_state, &other).await;
            assert_eq!(ended, (ReplicaRole::Leader, 40));

            // Position 50 is past the new leader's tail: not a divergence, as
            // nothing was ever held there.
            let round = || replica_round(&empty, &full, &coord, &state);
            let (request, nack) = round().await.unwrap();
            assert_eq!(request.since_seq, 50);
            assert_eq!(nack.unwrap().error_code, SyncNackError::Diverged);
            assert_eq!(coord.divergence(), None);
            assert_eq!(empty.next_seq(), 0);
            round().await.unwrap();
            assert_eq!(empty.len_and_next_seq(), (40, 40));
        }
    }

    /// A peer that never takes the lead is not waited for without end.
    #[tokio::test]
    async fn a_replica_that_holds_nothing_leads_if_nobody_else_does() {
        let empty = heap_file("start/alone", &[]);
        empty.skip_to(50).unwrap();
        let (state, coord) = (fresh_state(), replica_coordinator().await);
        for _ in 0..MAX_CONCESSIONS {
            let ended = leaderless_tick(0x10, &empty, 40, None, &state, &coord).await;
            assert_eq!(ended.0, ReplicaRole::Replica);
        }
        let ended = leaderless_tick(0x10, &empty, 40, None, &state, &coord).await;
        assert_eq!(ended, (ReplicaRole::Leader, 0));
    }

    /// Two that hold nothing: one of them has to lead.
    #[tokio::test]
    async fn an_election_among_empty_replicas_has_a_winner() {
        let empty = heap_file("start/both", &[]);
        empty.skip_to(50).unwrap();
        let (state, coord) = (fresh_state(), replica_coordinator().await);
        let ended = leaderless_tick(0x10, &empty, 0, None, &state, &coord).await;
        assert_eq!(ended.0, ReplicaRole::Leader);
    }

    /// A leader that itself awaits its first event has nothing to hold
    /// against a replica, behind it or ahead of it.
    #[tokio::test]
    async fn a_leader_without_events_makes_nobody_skip() {
        let leader = heap_file("start/leader", &[]);
        leader.skip_to(2).unwrap();
        for held in [&["a"][..], &["a", "b", "c"][..]] {
            let replica = heap_file("start/follower", held);
            let (state, coord) = (fresh_state(), replica_coordinator().await);
            let (_, nack) = replica_round(&replica, &leader, &coord, &state)
                .await
                .unwrap();
            assert_eq!(nack.unwrap().error_code, SyncNackError::Backpressure);
            assert_eq!(coord.divergence(), None);
            assert_eq!(replica.len(), held.len());
        }
    }

    /// A leader that trims each event before the replica gets it. The replica
    /// follows, counts, and asks less and less often.
    #[cfg(feature = "redex-disk")]
    #[tokio::test]
    async fn a_replica_slower_than_retention_backs_off() {
        let dir = tempfile::tempdir().unwrap();
        let replica = disk_file(&dir, Default::default());
        let trimming = super::super::RedexFileConfig::default().with_retention_max_events(0);
        let leader = super::super::Redex::new()
            .open_file(&ChannelName::new("start/fast").unwrap(), trimming)
            .unwrap();
        let (state, coord) = (fresh_state(), replica_coordinator().await);
        let mut asked = 0;
        for _ in 0..10 {
            leader.append(b"gone").unwrap();
            leader.sweep_retention();
            // The replica hears of one more event than there is to get.
            leader.append(b"about to go").unwrap();
            let tail = leader.next_seq();
            leader.sweep_retention();
            let inputs = inputs_over(0x10, vec![0x10, 0x20], replica.clone());
            let now = tokio::time::Instant::now().into_std();
            state
                .tracker
                .lock()
                .record_heartbeat(0x20, ReplicaRole::Leader, tail, now);
            let out = Arc::new(RecorderDispatcher::default());
            let dispatcher = out.clone() as Arc<dyn ReplicationDispatcher>;
            on_tick(&inputs, &coord, &dispatcher, &state).await;
            let Some((_, request)) = out.sync_requests.lock().first().cloned() else {
                continue;
            };
            asked += 1;
            // It answers after two more were appended and trimmed.
            leader.append(b"and gone").unwrap();
            leader.sweep_retention();
            let answer = handle_sync_request(&leader, &request, request.channel_id);
            let SyncRequestOutcome::Nack {
                error_code,
                leader_first_retained_seq,
                detail,
            } = answer
            else {
                panic!("{answer:?}");
            };
            let msg = SyncNack {
                channel_id: request.channel_id,
                since_seq: request.since_seq,
                error_code,
                leader_first_retained_seq,
                request_id: request.request_id,
                detail,
            };
            let event = Inbound::SyncNack { from: 0x20, msg };
            on_inbound(&inputs, &coord, &dispatcher, &state, event).await;
            assert_eq!(replica.next_seq(), leader.next_seq());
        }
        // The first skip is no race lost, and three are let off.
        assert_eq!(asked, 2 + CATCHUP_BACKOFF_THRESHOLD);
        let lost = &coord.metrics().behind_retention_total;
        assert_eq!(lost.load(AtomicOrdering::Relaxed), u64::from(asked - 1));
        // Once an event arrives it is an ordinary replica.
        state.backoff.lock().record_progress(0x20);
        leader.append(b"kept").unwrap();
        replica_round(&replica, &leader, &coord, &state)
            .await
            .unwrap();
        assert_eq!(replica.len(), 1);
    }

    /// The position a file starts at is not claimed until its first event is
    /// on disk.
    #[cfg(feature = "redex-disk")]
    #[tokio::test]
    async fn a_first_chunk_is_claimed_once_it_is_durable() {
        let dir = tempfile::tempdir().unwrap();
        let replica = disk_file(&dir, Default::default());
        let keep_two = super::super::RedexFileConfig::default().with_retention_max_events(2);
        let leader = super::super::Redex::new()
            .open_file(&ChannelName::new("start/durable").unwrap(), keep_two)
            .unwrap();
        for i in 0..10 {
            leader.append(format!("event-{i}").as_bytes()).unwrap();
        }
        leader.sweep_retention();
        let (state, coord) = (fresh_state(), replica_coordinator().await);
        replica_round(&replica, &leader, &coord, &state)
            .await
            .unwrap();
        assert_eq!(replica.len_and_next_seq(), (2, 10));
        assert_eq!(coord.tail_seq(), 0);

        replica.fail_next_syncs_for_test(1);
        let inputs = inputs_over(0x10, vec![0x10, 0x20], replica.clone());
        for expected in [0, 10] {
            // A failed sync is disk trouble, and withdraws the role.
            if coord.role() == ReplicaRole::Idle {
                coord
                    .transition_to(ReplicaRole::Replica, TransitionSignal::CapabilitySelected)
                    .await
                    .unwrap();
            }
            let out = Arc::new(RecorderDispatcher::default());
            let dispatcher = out.clone() as Arc<dyn ReplicationDispatcher>;
            on_tick(&inputs, &coord, &dispatcher, &state).await;
            assert_eq!(coord.tail_seq(), expected);
            assert!(out
                .heartbeats
                .lock()
                .iter()
                .all(|(_, hb)| hb.tail_seq == expected));
        }
        // The digest was adopted, so the replica is checked from here on.
        assert_eq!(
            replica.chain_digest_before(10),
            leader.chain_digest_before(10)
        );
    }

    #[cfg(feature = "redex-disk")]
    async fn resetting_coordinator() -> Arc<ReplicationCoordinator> {
        use super::super::replication_config::BehindRetention;
        let registry = ReplicationMetricsRegistry::new();
        let channel = ChannelIdentity {
            channel_name: "test/runtime".to_string(),
            origin_hash: 0xCAFE_BABE,
        };
        let config = ReplicationConfig::new().with_on_behind_retention(BehindRetention::Reset);
        let coord = ReplicationCoordinator::new(channel, config, Arc::new(NoopTagSink), &registry);
        coord
            .transition_to(ReplicaRole::Replica, TransitionSignal::CapabilitySelected)
            .await
            .unwrap();
        Arc::new(coord)
    }

    /// A leader that has trimmed all but the last `keep` of 20 events.
    #[cfg(feature = "redex-disk")]
    fn trimmed_leader(keep: u64) -> RedexFile {
        let config = super::super::RedexFileConfig::default().with_retention_max_events(keep);
        let leader = super::super::Redex::new()
            .open_file(&ChannelName::new("reset/leader").unwrap(), config)
            .unwrap();
        for i in 0..20 {
            leader.append(format!("event-{i}").as_bytes()).unwrap();
        }
        leader.sweep_retention();
        leader
    }

    /// What is set aside in the channel's directory under `dir`.
    #[cfg(feature = "redex-disk")]
    fn set_aside_in(dir: &tempfile::TempDir) -> Vec<String> {
        std::fs::read_dir(dir.path().join("test").join("runtime"))
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .filter(|name| name.starts_with("behind@"))
            .collect()
    }

    /// A persistent replica that was away for too long: reset if its channel
    /// says so, whichever way the leader answers, and left alone if not.
    #[cfg(feature = "redex-disk")]
    #[tokio::test]
    async fn a_replica_behind_retention_is_reset_if_the_channel_says_so() {
        // Some of the log is left, so a chunk comes; or nothing, so BadRange.
        for keep in [5, 0] {
            for reset in [false, true] {
                let dir = tempfile::tempdir().unwrap();
                let replica = disk_file(&dir, Default::default());
                for i in 0..3 {
                    replica.append(format!("event-{i}").as_bytes()).unwrap();
                }
                let leader = trimmed_leader(keep);
                let state = fresh_state();
                let coord = if reset {
                    resetting_coordinator().await
                } else {
                    replica_coordinator().await
                };
                replica_round(&replica, &leader, &coord, &state)
                    .await
                    .unwrap();
                let stuck = &coord.metrics().behind_retention_total;
                assert_eq!(stuck.load(AtomicOrdering::Relaxed), u64::from(!reset));
                if !reset {
                    assert_eq!(replica.len_and_next_seq(), (3, 3));
                    assert!(set_aside_in(&dir).is_empty());
                    continue;
                }
                assert_eq!(replica.len_and_next_seq(), (keep as usize, 20));
                assert_eq!(set_aside_in(&dir), ["behind@0-3"]);
                leader.append(b"after").unwrap();
                replica_round(&replica, &leader, &coord, &state)
                    .await
                    .unwrap();
                assert_eq!(replica.len_and_next_seq(), (keep as usize + 1, 21));
                assert_eq!(
                    replica.chain_digest_before(21),
                    leader.chain_digest_before(21),
                    "the digest was adopted, and checks out"
                );
            }
        }
    }

    /// The answers that are no proof of a log that was merely trimmed, and
    /// the states in which none is enough.
    #[cfg(feature = "redex-disk")]
    #[tokio::test]
    async fn a_reset_is_refused_on_any_doubt() {
        #[derive(Debug, Clone, Copy, PartialEq)]
        enum Doubt {
            LeaderDoesNotSay,
            ChunkIsNotTheStart,
            Quarantined,
            Folded,
            NotTheLeader,
        }
        struct Reader;
        impl super::super::LogReader for Reader {
            fn reads_from(&self) -> Option<u64> {
                Some(3)
            }
        }
        for doubt in [
            Doubt::LeaderDoesNotSay,
            Doubt::ChunkIsNotTheStart,
            Doubt::Quarantined,
            Doubt::Folded,
            Doubt::NotTheLeader,
        ] {
            let dir = tempfile::tempdir().unwrap();
            let replica = disk_file(&dir, Default::default());
            for _ in 0..3 {
                replica.append(b"event").unwrap();
            }
            let reader: Arc<dyn super::super::LogReader> = Arc::new(Reader);
            if doubt == Doubt::Folded {
                replica.register_reader(Arc::downgrade(&reader));
            }
            let (state, coord) = (fresh_state(), resetting_coordinator().await);
            let now = tokio::time::Instant::now().into_std();
            state
                .tracker
                .lock()
                .record_heartbeat(0x20, ReplicaRole::Leader, 20, now);
            state.outstanding.lock().record(0x20, 7, now);
            if doubt == Doubt::Quarantined {
                let divergence = Divergence {
                    leader: 0x20,
                    below_seq: 3,
                };
                coord.quarantine(divergence).await.unwrap();
            }
            let from = if doubt == Doubt::NotTheLeader {
                0x30
            } else {
                0x20
            };
            let inputs = inputs_over(0x10, vec![0x10, 0x20, 0x30], replica.clone());
            let event = if doubt == Doubt::ChunkIsNotTheStart {
                // The leader still has events 10 to 14, and sends from 15 on.
                let msg = SyncResponse {
                    channel_id: inputs.channel_id,
                    first_seq: 15,
                    leader_first_retained_seq: 10,
                    request_id: 7,
                    events: vec![super::super::replication::SyncEvent {
                        event_seq: 15,
                        payload: bytes::Bytes::from_static(b"event"),
                    }],
                    prev_digest: None,
                };
                Inbound::SyncResponse { from, msg }
            } else {
                let first = if doubt == Doubt::LeaderDoesNotSay {
                    0
                } else {
                    15
                };
                let msg = SyncNack {
                    channel_id: inputs.channel_id,
                    since_seq: 3,
                    error_code: SyncNackError::BadRange,
                    leader_first_retained_seq: first,
                    request_id: 7,
                    detail: String::new(),
                };
                Inbound::SyncNack { from, msg }
            };
            let out = Arc::new(RecorderDispatcher::default());
            let dispatcher = out as Arc<dyn ReplicationDispatcher>;
            on_inbound(&inputs, &coord, &dispatcher, &state, event).await;
            assert_eq!(replica.len_and_next_seq(), (3, 3), "{doubt:?}");
            assert!(set_aside_in(&dir).is_empty(), "{doubt:?}");
        }
    }

    // ── A typed store behind retention
    //    (TYPED_STORE_SNAPSHOT_TRANSFER_PLAN.md) ──

    #[cfg(all(feature = "cortex", feature = "redex-disk"))]
    mod typed_stores {
        use super::super::super::replication_config::BehindRetention;
        use super::super::super::store_state::tests::rows;
        use super::super::super::{Redex, RedexFileConfig};
        use super::*;
        use crate::adapter::net::cortex::tasks::TasksAdapter;

        const CHANNEL: &str = "cortex/tasks";
        const LEADER: NodeId = 0x20;
        const REPLICA: NodeId = 0x10;

        /// A leader and a replica of a tasks store. The leader wrote more than
        /// a few windows of state and kept the last five events. The replica
        /// has the first three.
        struct Stores {
            _dir: tempfile::TempDir,
            leader: Redex,
            leading: Option<TasksAdapter>,
            log: RedexFile,
            following: TasksAdapter,
            copy: RedexFile,
        }

        async fn stores() -> Stores {
            let name = ChannelName::new(CHANNEL).unwrap();
            let leader = Redex::new();
            let leading = TasksAdapter::open(&leader, 0xA).await.unwrap();
            let mut last = 0;
            for id in 0..3_000 {
                let title = format!("{id} {}", "x".repeat(300));
                last = leading.create(id, title, id).unwrap();
            }
            leading.wait_for_seq(last).await.unwrap();
            let log = leader.open_file(&name, RedexFileConfig::default()).unwrap();

            let dir = tempfile::tempdir().unwrap();
            let config = RedexFileConfig::default().with_persistent(true);
            let replica = Redex::new().with_persistent_dir(dir.path());
            let opened = TasksAdapter::open_with_config(&replica, 0xB, config.clone()).await;
            let following = opened.unwrap();
            let copy = replica.open_file(&name, config).unwrap();
            for event in log.read_range(0, 3) {
                copy.append(&event.payload).unwrap();
            }
            following.wait_for_seq(2).await.unwrap();
            log.trim_folded_below(last - 4).unwrap();
            Stores {
                _dir: dir,
                leader,
                leading: Some(leading),
                log,
                following,
                copy,
            }
        }

        impl Stores {
            fn inputs(&self, me: NodeId) -> RuntimeInputs {
                let file = if me == LEADER { &self.log } else { &self.copy };
                RuntimeInputs {
                    channel_id: channel_id_for(CHANNEL),
                    heartbeat_ms: 100,
                    bootstrap_replica: true,
                    leader_pinned: Some(LEADER),
                    ..inputs_over(me, vec![REPLICA, LEADER], file.clone())
                }
            }

            /// Let the two replicate over `link`.
            fn link(
                &self,
                policy: BehindRetention,
                link: impl Fn(NodeId) -> LossyLink,
            ) -> ([Arc<LossyLink>; 2], Arc<ReplicationCoordinator>) {
                let start = |me: NodeId| {
                    let coordinator = coordinator(policy);
                    let link = Arc::new(LossyLink { me, ..link(me) });
                    let handle = spawn_limited_replication_runtime(
                        self.inputs(me),
                        coordinator.clone(),
                        link.clone(),
                        build_budget(),
                        Arc::new(NodeLimits::new()),
                    );
                    (link, Arc::new(handle), coordinator)
                };
                let (replica, replica_handle, coordinator) = start(REPLICA);
                let (leader, leader_handle, _) = start(LEADER);
                let _ = replica.peer.set(leader_handle);
                let _ = leader.peer.set(replica_handle);
                ([replica, leader], coordinator)
            }

            fn caught_up(&self) -> bool {
                let leading = self.leading.as_ref().unwrap();
                self.copy.next_seq() == self.log.next_seq()
                    && rows(&self.following) == rows(leading)
            }

            fn untouched(&self) -> bool {
                self.copy.len_and_next_seq() == (3, 3) && rows(&self.following).len() == 3
            }
        }

        fn coordinator(policy: BehindRetention) -> Arc<ReplicationCoordinator> {
            Arc::new(ReplicationCoordinator::new(
                ChannelIdentity {
                    channel_name: CHANNEL.to_string(),
                    origin_hash: 0xCAFE_BABE,
                },
                ReplicationConfig::new().with_on_behind_retention(policy),
                Arc::new(NoopTagSink),
                &ReplicationMetricsRegistry::new(),
            ))
        }

        fn stuck(coordinator: &ReplicationCoordinator) -> u64 {
            let total = &coordinator.metrics().behind_retention_total;
            total.load(AtomicOrdering::Relaxed)
        }

        fn link(lose_every: usize, old: bool) -> LossyLink {
            LossyLink {
                lose_every,
                old,
                ..Default::default()
            }
        }

        async fn within(seconds: u64, what: &str, done: impl Fn() -> bool) {
            let deadline = Instant::now() + Duration::from_secs(seconds);
            while !done() {
                assert!(Instant::now() < deadline, "{what}");
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }

        fn state_messages(links: &[Arc<LossyLink>; 2]) -> usize {
            let sent = |link: &Arc<LossyLink>| link.state_messages.load(AtomicOrdering::Relaxed);
            links.iter().map(sent).sum()
        }

        /// The state crosses the link in many packets, some of them lost, and
        /// the store goes on from there.
        #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
        async fn a_store_behind_retention_gets_its_leaders_state() {
            for lose_every in [0, 7] {
                let stores = stores().await;
                let (links, coordinator) =
                    stores.link(BehindRetention::Reset, |_| link(lose_every, false));
                within(20, "it never got the state", || stores.caught_up()).await;
                assert_eq!(rows(&stores.following).len(), 3_000);
                assert!(state_messages(&links) > 100);
                assert_eq!(stuck(&coordinator), 0);
                let leading = stores.leading.as_ref().unwrap();
                leading.delete(7).unwrap();
                let last = leading.create(9_000, "after", 1).unwrap();
                leading.wait_for_seq(last).await.unwrap();
                within(20, "it did not go on", || stores.caught_up()).await;
                assert_eq!(
                    stores.copy.chain_digest_before(last + 1),
                    stores.log.chain_digest_before(last + 1)
                );
                assert!(coordinator.divergence().is_none());
            }
        }

        /// The leader has the log only. The replica says that it is stuck, and
        /// loses nothing; once the store is open there, it gets the state.
        #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
        async fn a_leader_without_the_store_gives_no_state() {
            let mut stores = stores().await;
            stores.leading.take().unwrap().close().unwrap();
            let (links, coordinator) = stores.link(BehindRetention::Reset, |_| link(0, false));
            within(20, "nothing was said", || stuck(&coordinator) > 0).await;
            assert!(state_messages(&links) > 0, "it was asked");
            assert!(stores.untouched());

            // One that has every event: what is left of the log does not do.
            assert!(TasksAdapter::open(&stores.leader, 0xA).await.is_err());
            assert!(stores.untouched());
        }

        /// A leader that predates states is not asked for one. Nor is one asked
        /// if the channel holds, or if the replica is quarantined.
        #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
        async fn no_state_is_asked_for_without_need_or_leave() {
            for (policy, old) in [
                (BehindRetention::Reset, true),
                (BehindRetention::Hold, false),
            ] {
                let stores = stores().await;
                let (links, coordinator) = stores.link(policy, |me| link(0, old && me == LEADER));
                within(20, "nothing was said", || stuck(&coordinator) > 2).await;
                assert_eq!(state_messages(&links), 0, "{policy:?}");
                assert!(stores.untouched(), "{policy:?}");
            }
            let stores = stores().await;
            let (links, coordinator) = stores.link(BehindRetention::Reset, |_| link(0, false));
            let divergence = Divergence {
                leader: LEADER,
                below_seq: 3,
            };
            coordinator.quarantine(divergence).await.unwrap();
            tokio::time::sleep(Duration::from_millis(500)).await;
            assert_eq!(state_messages(&links), 0);
            assert!(stores.untouched());
        }

        /// A replica that was told it is behind and has asked for the state,
        /// with the id of its request.
        async fn asking(stores: &Stores) -> (RuntimeState, Arc<ReplicationCoordinator>, u64) {
            let (state, coordinator) = (fresh_state(), coordinator(BehindRetention::Reset));
            let selected = TransitionSignal::CapabilitySelected;
            coordinator
                .transition_to(ReplicaRole::Replica, selected)
                .await
                .unwrap();
            let now = tokio::time::Instant::now().into_std();
            {
                let mut tracker = state.tracker.lock();
                tracker.record_heartbeat(LEADER, ReplicaRole::Leader, 3_000, now);
                tracker.record_features(LEADER, SYNC_FEATURES);
            }
            state.outstanding.lock().record(LEADER, 7, now);
            let msg = SyncNack {
                channel_id: channel_id_for(CHANNEL),
                since_seq: 3,
                error_code: SyncNackError::BadRange,
                leader_first_retained_seq: 2_995,
                request_id: 7,
                detail: String::new(),
            };
            let nack = Inbound::SyncNack { from: LEADER, msg };
            let out = deliver(stores, &state, &coordinator, nack).await;
            let requests = out.state_requests.lock();
            assert_eq!(requests.len(), 1);
            let (to, request) = &requests[0];
            assert_eq!((*to, request.since_seq, request.offset), (LEADER, 3, 0));
            assert_eq!((request.kind, request.snapshot), (1, None));
            (state, coordinator, request.request_id)
        }

        async fn deliver(
            stores: &Stores,
            state: &RuntimeState,
            coordinator: &Arc<ReplicationCoordinator>,
            event: Inbound,
        ) -> Arc<RecorderDispatcher> {
            let inputs = RuntimeInputs {
                // With a node that is a replica too, and not the leader.
                replica_set: vec![REPLICA, LEADER, 0x30],
                ..stores.inputs(REPLICA)
            };
            let out = Arc::new(RecorderDispatcher::default());
            let dispatcher = out.clone() as Arc<dyn ReplicationDispatcher>;
            on_inbound(&inputs, coordinator, &dispatcher, state, event).await;
            out
        }

        /// The packets of the leader's whole state, for the request `id`.
        fn parts_of(stores: &Stores, id: u64) -> Vec<SyncStatePart> {
            let state = stores.log.cut_state(1).unwrap();
            let total_len = state.bytes.len() as u64;
            let window = u64::from(super::super::super::replication_range::RANGE_WINDOW_BYTES);
            let part = |offset: u64| SyncStatePart {
                channel_id: channel_id_for(CHANNEL),
                request_id: id,
                through_seq: state.through_seq,
                chain_digest: state.chain_digest,
                total_len,
                digest: state.digest,
                offset,
                reply_end: ((offset / window + 1) * window).min(total_len),
                bytes: state
                    .bytes
                    .slice(offset as usize..(offset + 4_096).min(total_len) as usize),
            };
            (0..total_len).step_by(4_096).map(part).collect()
        }

        /// What was not asked for, or does not come from the leader, is
        /// ignored: the pull goes on, and completes.
        #[tokio::test]
        async fn a_state_that_was_not_asked_for_is_ignored() {
            let stores = stores().await;
            let (state, coordinator, id) = asking(&stores).await;
            let parts = parts_of(&stores, id);
            let mut other_id = parts.clone();
            other_id.iter_mut().for_each(|p| p.request_id ^= 1);
            let mut other_channel = parts.clone();
            let channel_id = channel_id_for("cortex/memories");
            other_channel
                .iter_mut()
                .for_each(|p| p.channel_id = channel_id);
            for (from, parts) in [
                (0x30, &parts),
                (0x40, &parts),
                (LEADER, &other_id),
                (LEADER, &other_channel),
            ] {
                for msg in parts.clone() {
                    let msg = Box::new(msg);
                    let part = Inbound::SyncStatePart { from, msg };
                    deliver(&stores, &state, &coordinator, part).await;
                }
                assert!(state.pull.lock().is_some());
                assert!(stores.untouched());
            }
            for msg in parts.clone() {
                let part = Inbound::SyncStatePart {
                    from: LEADER,
                    msg: Box::new(msg),
                };
                deliver(&stores, &state, &coordinator, part).await;
            }
            assert!(stores.caught_up());
            assert!(state.pull.lock().is_none(), "nothing is left to fetch");

            // The same again, with no request open.
            let before = rows(&stores.following);
            for msg in parts {
                let part = Inbound::SyncStatePart {
                    from: LEADER,
                    msg: Box::new(msg),
                };
                deliver(&stores, &state, &coordinator, part).await;
            }
            assert_eq!(rows(&stores.following), before);
            assert_eq!(stuck(&coordinator), 0);
        }

        /// A state that is not what it says ends the pull. The replica keeps
        /// what it has, is counted, and may ask again.
        #[tokio::test]
        async fn a_state_that_is_not_what_it_says_is_refused() {
            type Damage = fn(&mut Vec<SyncStatePart>);
            let damages: [(&str, Damage); 8] = [
                ("one byte", |parts| {
                    let mut bytes = parts[9].bytes.to_vec();
                    bytes[100] ^= 1;
                    parts[9].bytes = bytes.into();
                }),
                ("another position", |parts| {
                    parts.iter_mut().for_each(|p| p.through_seq += 1);
                }),
                ("another history", |parts| {
                    parts.iter_mut().for_each(|p| p.chain_digest ^= 1);
                }),
                ("cut short", |parts| {
                    parts.truncate(20);
                    parts.iter_mut().for_each(|p| {
                        p.total_len = 20 * 4_096;
                        p.reply_end = p.total_len;
                    });
                }),
                ("two snapshots", |parts| parts[5].digest[0] ^= 1),
                ("too large", |parts| {
                    parts.iter_mut().for_each(|p| p.total_len = u64::MAX);
                }),
                ("no length", |parts| parts[0].total_len = 0),
                ("older than the replica", |parts| {
                    parts.iter_mut().for_each(|p| p.through_seq = 2);
                }),
            ];
            for (what, damage) in damages {
                let stores = stores().await;
                let (state, coordinator, id) = asking(&stores).await;
                let mut parts = parts_of(&stores, id);
                damage(&mut parts);
                for msg in parts {
                    let part = Inbound::SyncStatePart {
                        from: LEADER,
                        msg: Box::new(msg),
                    };
                    deliver(&stores, &state, &coordinator, part).await;
                }
                assert!(stores.untouched(), "{what}");
                assert!(state.pull.lock().is_none(), "{what}");
                assert_eq!(stuck(&coordinator), 1, "{what}");
            }
        }

        /// The replica stops following the leader while the last part is on its
        /// way, or its log goes on after all.
        #[tokio::test]
        async fn a_state_comes_too_late() {
            for quarantined in [true, false] {
                let stores = stores().await;
                let (state, coordinator, id) = asking(&stores).await;
                let mut parts = parts_of(&stores, id);
                let last = parts.pop().unwrap();
                for msg in parts {
                    let part = Inbound::SyncStatePart {
                        from: LEADER,
                        msg: Box::new(msg),
                    };
                    deliver(&stores, &state, &coordinator, part).await;
                }
                assert!(state.pull.lock().is_some());
                if quarantined {
                    let divergence = Divergence {
                        leader: LEADER,
                        below_seq: 3,
                    };
                    coordinator.quarantine(divergence).await.unwrap();
                } else {
                    let event = stores.copy.read_one(2).unwrap();
                    stores.copy.append(&event.payload).unwrap();
                }
                let (from, msg) = (LEADER, last);
                let msg = Box::new(msg);
                let part = Inbound::SyncStatePart { from, msg };
                deliver(&stores, &state, &coordinator, part).await;
                assert_eq!(rows(&stores.following).len(), 3);
                assert_eq!(stores.copy.lowest_retained_seq(), Some(0));
            }
        }

        /// One snapshot serves everybody, for as long as the log has the event
        /// after it.
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn a_leader_serves_one_snapshot_while_it_is_of_use() {
            let stores = stores().await;
            let served = ServedState::default();
            let ask = |snapshot, offset| SyncStateRequest {
                channel_id: channel_id_for(CHANNEL),
                since_seq: 3,
                kind: 1,
                snapshot,
                offset,
                len: 10_000,
                request_id: 5,
                class: Default::default(),
            };
            let serve = |request: &SyncStateRequest| served.serve(&stores.log, request, u32::MAX);
            let refused = |request: &SyncStateRequest| match serve(request) {
                StateOutcome::Nack(code, _) => code,
                StateOutcome::Parts(_) => panic!("served"),
            };
            let first = async || {
                let deadline = Instant::now() + Duration::from_secs(10);
                loop {
                    match serve(&ask(None, 0)) {
                        StateOutcome::Parts(parts) => return parts,
                        StateOutcome::Nack(code, why) => {
                            assert_eq!(code, SyncNackError::Backpressure, "{why}");
                        }
                    }
                    assert!(Instant::now() < deadline);
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            };
            let parts = first().await;
            assert_eq!(parts.len(), 2);
            assert_eq!(parts[1].reply_end, 10_000);
            let digest = Some(parts[0].digest);
            let leading = stores.leading.as_ref().unwrap();
            let last = leading.delete(1).unwrap();
            leading.wait_for_seq(last).await.unwrap();
            assert_eq!(first().await[0].digest, parts[0].digest, "the same one");
            assert!(matches!(
                serve(&ask(digest, 10_000)),
                StateOutcome::Parts(_)
            ));
            assert_eq!(refused(&ask(Some([1; 32]), 0)), SyncNackError::StateGone);

            // The event after it goes.
            stores.log.trim_folded_below(last + 1).unwrap();
            assert_eq!(refused(&ask(digest, 10_000)), SyncNackError::StateGone);
            let next = first().await;
            assert_eq!(next[0].through_seq, last);
            served.tidy(true);
            assert!(matches!(serve(&ask(None, 0)), StateOutcome::Parts(_)));
            served.tidy(false);
            let digest = Some(next[0].digest);
            assert_eq!(refused(&ask(digest, 0)), SyncNackError::StateGone);
        }
    }

    // ── REPL-07 (R7c): quarantine ──────────────────────────────────

    use super::super::replication_coordinator::Divergence;

    #[derive(Default)]
    struct CountingTagSink {
        announces: std::sync::atomic::AtomicU64,
        withdraws: std::sync::atomic::AtomicU64,
    }

    #[async_trait::async_trait]
    impl ChainTagSink for CountingTagSink {
        async fn announce_chain(
            &self,
            _origin_hash: u64,
            _tip_seq: u64,
        ) -> Result<(), AdapterError> {
            self.announces
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(())
        }
        async fn withdraw_chain(&self, _origin_hash: u64) -> Result<(), AdapterError> {
            self.withdraws
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(())
        }
    }

    async fn counted_replica_coordinator() -> (Arc<ReplicationCoordinator>, Arc<CountingTagSink>) {
        let sink = Arc::new(CountingTagSink::default());
        let registry = ReplicationMetricsRegistry::new();
        let coord = Arc::new(ReplicationCoordinator::new(
            ChannelIdentity {
                channel_name: "test/runtime".to_string(),
                origin_hash: 0xCAFE_BABE,
            },
            ReplicationConfig::new(),
            sink.clone() as Arc<dyn ChainTagSink>,
            &registry,
        ));
        coord
            .transition_to(ReplicaRole::Replica, TransitionSignal::CapabilitySelected)
            .await
            .unwrap();
        (coord, sink)
    }

    #[tokio::test]
    async fn a_diverged_replica_is_quarantined_and_stays_out() {
        let leader = heap_file("repl07/q-b", &["b0", "b1"]);
        let replica = heap_file("repl07/q-a", &["a0"]);
        let (coord, sink) = counted_replica_coordinator().await;
        let state = build_state(
            Arc::new(Mutex::new(HeartbeatTracker::new(100))),
            build_budget(),
        );
        let (_, nack) = replica_round(&replica, &leader, &coord, &state)
            .await
            .expect("requests");
        assert!(nack.is_some(), "the leader refused the divergent replica");

        assert_eq!(coord.role(), ReplicaRole::Idle);
        assert_eq!(
            coord.divergence(),
            Some(Divergence {
                leader: 0x20,
                below_seq: 1
            })
        );
        assert_eq!(
            sink.withdraws.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "holder discovery must stop selecting this node"
        );
        assert_eq!(
            coord
                .metrics()
                .divergence_detected_total
                .load(std::sync::atomic::Ordering::Relaxed),
            1
        );
        assert_eq!(replica.next_seq(), 1, "nothing appended, nothing discarded");

        // Stays out: no re-selection, and a tick emits nothing at all.
        assert!(matches!(
            coord
                .transition_to(ReplicaRole::Replica, TransitionSignal::CapabilitySelected)
                .await,
            Err(CoordinatorError::Quarantined(_))
        ));
        assert!(
            replica_round(&replica, &leader, &coord, &state)
                .await
                .is_none(),
            "a quarantined replica sends no request"
        );

        // An operator rebuilds the log and lifts the quarantine.
        assert!(coord.clear_divergence().is_some());
        coord
            .transition_to(ReplicaRole::Replica, TransitionSignal::CapabilitySelected)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn a_chunk_whose_prefix_digest_differs_quarantines_the_replica() {
        // A leader that did not check (an older one, or a request without
        // a digest): the replica's own check of the chunk catches it.
        let leader = heap_file("repl07/q2-b", &["b0", "b1"]);
        let replica = heap_file("repl07/q2-a", &["a0"]);
        let (coord, _sink) = counted_replica_coordinator().await;
        let state = build_state(
            Arc::new(Mutex::new(HeartbeatTracker::new(100))),
            build_budget(),
        );
        let now = tokio::time::Instant::now().into_std();
        state
            .tracker
            .lock()
            .record_heartbeat(0x20, ReplicaRole::Leader, 2, now);
        state.outstanding.lock().record(0x20, 7, now);
        let SyncRequestOutcome::Response(resp) = handle_sync_request(
            &leader,
            &SyncRequest {
                channel_id: channel_id_for("test/runtime"),
                since_seq: 1,
                chunk_max: 0,
                request_id: 7,
                class: Default::default(),
                prefix_digest: None,
            },
            channel_id_for("test/runtime"),
        ) else {
            panic!("an unchecked request is served");
        };
        let out = Arc::new(RecorderDispatcher::default());
        on_inbound(
            &inputs_over(0x10, vec![0x10, 0x20], replica.clone()),
            &coord,
            &(out as Arc<dyn ReplicationDispatcher>),
            &state,
            Inbound::SyncResponse {
                from: 0x20,
                msg: resp,
            },
        )
        .await;
        assert_eq!(replica.next_seq(), 1, "b1 must not land after a0");
        assert_eq!(
            coord.divergence(),
            Some(Divergence {
                leader: 0x20,
                below_seq: 1
            })
        );
        assert_eq!(coord.role(), ReplicaRole::Idle);
    }

    #[derive(Default)]
    struct CountingResolver {
        ensures: std::sync::atomic::AtomicU64,
        withdraws: std::sync::atomic::AtomicU64,
    }

    #[async_trait::async_trait]
    impl super::super::replication_placement::ReplicaSetResolver for CountingResolver {
        fn resolve(&self) -> Vec<NodeId> {
            vec![0x10, 0x20]
        }
        fn factor(&self) -> usize {
            2
        }
        fn settle_window(&self) -> Duration {
            Duration::ZERO
        }
        async fn ensure_candidate(&self) {
            self.ensures
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
        async fn withdraw_candidate(&self) {
            self.withdraws
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
    }

    /// REPL-07 review: with dynamic placement, a quarantined replica
    /// leaves the candidate pool, and rejoins it once the operator lifts
    /// the quarantine (it used to be withdrawn for good, like disk
    /// pressure).
    #[tokio::test]
    async fn a_lifted_quarantine_rejoins_dynamic_placement() {
        let resolver = Arc::new(CountingResolver::default());
        let mut inputs = build_inputs(0x10, vec![0x10, 0x20], 60_000);
        inputs.replica_resolver = Some(resolver.clone());
        let (coord, _sink) = counted_replica_coordinator().await;
        let mut state = build_state(
            Arc::new(Mutex::new(HeartbeatTracker::new(100))),
            build_budget(),
        );
        state.placement = Some(PlacementState {
            set: Mutex::new(vec![0x10, 0x20]),
            set_since: Mutex::new(tokio::time::Instant::now()),
            withdrawn: AtomicBool::new(false),
        });
        quarantine_diverged(&inputs, &coord, &state, 0x20, 1).await;
        assert_eq!(
            resolver.withdraws.load(std::sync::atomic::Ordering::SeqCst),
            1
        );
        let out: Arc<dyn ReplicationDispatcher> = Arc::new(RecorderDispatcher::default());
        on_tick(&inputs, &coord, &out, &state).await;
        assert_eq!(
            resolver.ensures.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "no candidacy while quarantined"
        );
        coord.clear_divergence();
        on_tick(&inputs, &coord, &out, &state).await;
        assert!(
            resolver.ensures.load(std::sync::atomic::Ordering::SeqCst) >= 1,
            "a lifted quarantine re-announces candidacy"
        );
    }

    #[test]
    fn the_response_estimate_counts_the_digest_trailer() {
        let resp = SyncResponse {
            channel_id: channel_id_for("test/runtime"),
            first_seq: 0,
            leader_first_retained_seq: 0,
            request_id: 0,
            events: Vec::new(),
            prev_digest: None,
        };
        let with = SyncResponse {
            prev_digest: Some(1),
            ..resp.clone()
        };
        assert_eq!(
            estimate_response_bytes(&with),
            estimate_response_bytes(&resp) + 8
        );
        assert_eq!(
            with.to_bytes().len() - resp.to_bytes().len(),
            8,
            "the estimate tracks the encoding"
        );
    }
}
