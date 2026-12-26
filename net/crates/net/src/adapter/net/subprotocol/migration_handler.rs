//! Migration subprotocol message handler.
//!
//! Dispatches inbound migration messages (subprotocol 0x0500) to the
//! appropriate handler: orchestrator, source, or target.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use dashmap::DashMap;
use parking_lot::Mutex;

use crate::adapter::net::compute::handover::{HandoverClaim, HandoverStatus, Status};
use crate::adapter::net::compute::large_log::{read_entry, FinalLog};
use crate::adapter::net::compute::large_moves::{
    Expected, FetchOrder, Move, KEEP_FOR_RETRY, PROGRESS_INTERVAL,
};
use crate::adapter::net::compute::large_snapshot::{ChunkList, ChunkReader, RefKind};
use crate::adapter::net::compute::migration_source::{
    Back, Keep, Resumed, TakenSnapshot, HANDED_OVER_TTL,
};
use crate::adapter::net::compute::migration_target::{
    PartOutcome, RestoreContext, RestoredCopy, SnapshotId,
};
use crate::adapter::net::compute::orchestrator::{wire, MAX_PENDING_REASSEMBLY_AGE};
use crate::adapter::net::compute::restored::RestoredSnapshots;
use crate::adapter::net::compute::snapshot_proof::now_us;
use crate::adapter::net::compute::{
    DaemonError, Handover, MeshDaemon, MigrationCheck, MigrationError, MigrationMessage,
    MigrationOrchestrator, MigrationPhase, MigrationSourceHandler, MigrationTargetHandler,
    MoveEntry, ProofCheck, Replays, SnapshotProof, SnapshotReassembler, SnapshotRef,
    SubscriptionBinding, SubscriptionChange, MAX_SNAPSHOT_AGE, MAX_SNAPSHOT_CHUNK_SIZE,
    MAX_SNAPSHOT_SIZE,
};
use crate::adapter::net::identity::EntityKeypair;
use crate::adapter::net::state::snapshot::StateSnapshot;

/// Identity-transport context for automatic envelope seal/open in
/// the migration dispatcher.
///
/// When populated, the handler:
/// - **Source path**: after taking a snapshot, if the target's
///   X25519 static pub is known (via `peer_static_lookup`) AND the
///   local daemon's keypair is available, seal the envelope into
///   the snapshot before chunking.
/// - **Target path**: on `SnapshotReady` with an attached envelope,
///   call `unseal_snapshot` to recover the daemon's keypair, and
///   pass that into `restore_snapshot` instead of whatever the
///   factory registry has pre-registered.
///
/// A `None` context means the dispatcher ignores envelopes — the
/// pre-identity-envelope fallback path where both nodes pre-register
/// matching keypairs.
///
/// # Key hygiene
///
/// This struct used to carry the local Noise static private key as a
/// `pub [u8; 32]` field. Any SDK caller with access to a
/// `MigrationIdentityContext` could copy the node's long-term secret
/// out, which is unacceptable — the Noise static is what backs the
/// node's identity in the mesh, not just the envelope-open path.
///
/// The private key is now captured inside the `unseal_snapshot`
/// closure (built by [`MeshNode::migration_identity_context`](crate::adapter::net::MeshNode::migration_identity_context)) and
/// never surfaced as a struct field. Callers can still hand the
/// context to the dispatcher, but they cannot extract the key from
/// it. This matches how `peer_static_lookup` already worked.
#[derive(Clone)]
pub struct MigrationIdentityContext {
    /// Open an identity envelope attached to `snapshot`, if present,
    /// using the local static X25519 private key captured at
    /// construction time. Returns `Ok(None)` when the snapshot has
    /// no envelope, `Ok(Some(kp))` on a successful open, and an
    /// error string on seal-open / attestation failure.
    ///
    /// Built by [`MeshNode::migration_identity_context`](crate::adapter::net::MeshNode::migration_identity_context); the
    /// closure owns a `zeroize`-on-drop `StaticSecret` so the key
    /// material is wiped when the context is dropped.
    pub unseal_snapshot: EnvelopeUnsealFn,
    /// Callback: given a peer node_id, return its X25519 static
    /// public key if we have an active session with it. Used by the
    /// source path to pick the seal recipient.
    pub peer_static_lookup: Arc<dyn Fn(u64) -> Option<[u8; 32]> + Send + Sync>,
}

impl std::fmt::Debug for MigrationIdentityContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MigrationIdentityContext")
            .field("unseal_snapshot", &"<fn>")
            .field("peer_static_lookup", &"<fn>")
            .finish()
    }
}

/// Outbound message with destination node.
#[derive(Debug)]
pub struct OutboundMigrationMessage {
    /// Destination node ID.
    pub dest_node: u64,
    /// Encoded wire message.
    pub payload: Vec<u8>,
}

/// Which peers may drive a migration against daemons hosted on this
/// node — the source-side authority gate for `TakeSnapshot`.
///
/// # Why this exists
///
/// `TakeSnapshot` is the one migration message with no prior state to
/// authenticate against: every other inbound type is checked against a
/// principal recorded earlier in the migration (see the `WrongPeer`
/// gates on `SnapshotReady`, `CleanupComplete`, `ActivateTarget`).
/// Being first, it *establishes* the orchestrator binding — so without
/// a policy, whichever admitted peer sends it first becomes the trusted
/// orchestrator for that daemon.
///
/// That is not a small privilege. Handling `TakeSnapshot` snapshots the
/// named daemon and returns the chunks to the sender, and when identity
/// transport is live the source seals the daemon's private Ed25519 seed
/// to the `target_node` the *sender* chose. A peer that names itself as
/// target therefore receives the daemon's signing key. `daemon_origin`
/// is an operational identifier, not a secret, so knowing which daemon
/// to name is not a meaningful barrier.
///
/// Mesh admission alone is the wrong boundary for that: completing the
/// handshake proves PSK possession and nothing about operator intent.
///
/// # Default
///
/// [`LocalOnly`](Self::LocalOnly) — remote orchestration is refused
/// until an operator names the nodes that may drive it. This is a
/// deliberate fail-closed default and a **breaking change** for
/// deployments that migrate daemons between nodes: the source must now
/// name its orchestrators (or opt into
/// [`AnyAdmittedPeer`](Self::AnyAdmittedPeer)) for a cross-node
/// migration to be accepted.
///
/// # On a target
///
/// A target asks for the daemon's signature instead ([`SnapshotProof`]), and
/// takes an unsigned snapshot only from a node that this policy permits.
///
/// # Scope
///
/// This is a deployment control, not a transferable migration
/// authority. It answers "which nodes may orchestrate here" and cannot
/// express delegation, expiry, or per-daemon scope. An issuer-signed
/// migration entitlement — binding subject, source origin, target,
/// permitted phases, validity and generation — remains the complete
/// design; this closes the open door in the meantime.
#[derive(Debug, Clone, Default)]
pub enum MigrationOrchestratorPolicy {
    /// Only this node may orchestrate. A `TakeSnapshot` from any
    /// remote peer is refused before the daemon is snapshotted and
    /// before any migration state is recorded.
    ///
    /// Locally-orchestrated migrations still work: the dispatcher's
    /// loopback path delivers self-addressed messages with
    /// `from_node == local_node_id`.
    #[default]
    LocalOnly,
    /// This node plus an explicit set of operator-nominated node IDs.
    ///
    /// An empty set is equivalent to [`LocalOnly`](Self::LocalOnly) —
    /// it is not a synonym for "allow all", which would invert the
    /// meaning of an unpopulated config file.
    Allowlist(Arc<HashSet<u64>>),
    /// Any peer that completed the mesh handshake may orchestrate.
    ///
    /// This is the pre-0.35 behaviour and reopens the finding above.
    /// Defensible only when mesh admission *is* the operator boundary
    /// — a single-tenant mesh whose PSK is held exclusively by trusted
    /// operators. If ordinary workloads or providers hold the PSK, do
    /// not use this.
    AnyAdmittedPeer,
}

impl MigrationOrchestratorPolicy {
    /// Build an [`Allowlist`](Self::Allowlist) from anything iterable.
    pub fn allowlist<I: IntoIterator<Item = u64>>(nodes: I) -> Self {
        Self::Allowlist(Arc::new(nodes.into_iter().collect()))
    }

    /// Whether `from_node` may orchestrate a migration here, given
    /// that this node is `local_node_id`.
    ///
    /// The local node is always permitted regardless of variant: a
    /// policy that locked out the node's own orchestrator would break
    /// local-source migration without closing any remote path.
    pub fn permits(&self, from_node: u64, local_node_id: u64) -> bool {
        if from_node == local_node_id {
            return true;
        }
        match self {
            Self::LocalOnly => false,
            Self::Allowlist(nodes) => nodes.contains(&from_node),
            Self::AnyAdmittedPeer => true,
        }
    }
}

/// Handles inbound migration subprotocol messages.
///
/// Routes each message type to the orchestrator, source handler, or target
/// handler as appropriate, and produces outbound response messages.
/// Callback fired after the target-side dispatcher successfully
/// restores a daemon from a migration snapshot. Invoked with the
/// daemon's `origin_hash`. Used by the SDK to drive channel
/// re-bind replay (`DAEMON_CHANNEL_REBIND_PLAN.md` Stage 3): the
/// callback walks the restored daemon's subscription ledger and
/// spawns asynchronous `subscribe_channel` calls so publishers
/// start fanning out to the target before the source tears down.
///
/// The callback runs synchronously on the dispatcher thread; it
/// should kick off any async work via `tokio::spawn` rather than
/// blocking the dispatch loop.
pub type PostRestoreCallback = Arc<dyn Fn(u64) + Send + Sync>;

/// Callback fired on the source side at `CutoverNotify` handling,
/// immediately before `source_handler.cleanup` unregisters the
/// daemon. Stage 4 of `DAEMON_CHANNEL_REBIND_PLAN.md`: the SDK's
/// hook snapshots the daemon's subscription ledger here and spawns
/// async `unsubscribe_channel` calls to each publisher so rosters
/// drop the source immediately rather than aging out over the
/// session-timeout window.
///
/// Sync on the dispatcher thread; async work must `tokio::spawn`.
pub type PreCleanupCallback = Arc<dyn Fn(u64) + Send + Sync>;

/// Fired on the target when a moved daemon goes live, with the
/// `(publisher, channel)` pairs whose subscription changed at the source after
/// the snapshot. The snapshot's ledger has been replayed to the publishers by
/// then ([`PostRestoreCallback`]); these are to be brought in line with the
/// daemon's ledger as it is now.
///
/// Sync on the dispatcher thread; async work must `tokio::spawn`.
pub type SubscriptionsChangedCallback =
    Arc<dyn Fn(u64, Vec<(u64, crate::adapter::net::channel::ChannelName)>) + Send + Sync>;

/// Callback fired on the target for each channel that the daemon subscribed to
/// during the move, before its source stops it: the daemon, its source, and the
/// subscription. It has this node join the channel, and then sends the source a
/// [`MigrationMessage::ChannelJoined`], also if that failed.
pub type JoinChannelCallback = Arc<dyn Fn(u64, u64, SubscriptionBinding) + Send + Sync>;

/// Readiness predicate — returns `true` when the local runtime is
/// prepared to accept inbound migrations (target path). When
/// populated and the predicate returns `false`, the dispatcher
/// responds to `SnapshotReady` with
/// [`MigrationFailureReason::NotReady`](crate::adapter::net::compute::MigrationFailureReason::NotReady)
/// so the source can retry with backoff rather than surfacing a
/// terminal error while the target is still booting.
///
/// The callback is consulted synchronously on the dispatcher
/// thread — it must return quickly.
pub type ReadinessCallback = Arc<dyn Fn() -> bool + Send + Sync>;

/// Callback fired on the source side whenever the dispatcher
/// observes an inbound `MigrationFailed` message. The SDK uses this
/// to surface the structured reason code to the
/// [`MigrationHandle::wait`](crate) caller so they can distinguish
/// retriable from terminal failures.
///
/// Sync on the dispatcher thread.
pub type FailureCallback =
    Arc<dyn Fn(u64, crate::adapter::net::compute::MigrationFailureReason) + Send + Sync>;

/// Callback that opens an identity envelope carried on a
/// [`crate::adapter::net::state::snapshot::StateSnapshot`], using a
/// local private key captured inside the closure. See
/// [`MigrationIdentityContext`] for key-hygiene rationale.
pub type EnvelopeUnsealFn = Arc<
    dyn Fn(
            &crate::adapter::net::state::snapshot::StateSnapshot,
        ) -> Result<Option<EntityKeypair>, crate::adapter::net::identity::EnvelopeError>
        + Send
        + Sync,
>;

/// Optional cross-cutting hooks consumed by
/// [`MigrationSubprotocolHandler::with_hooks`]. Each field is
/// independently opt-in so a test that cares about one hook doesn't
/// have to fabricate the others; `Default` = nothing wired.
///
/// | Field             | Side     | Purpose                                    |
/// |-------------------|----------|--------------------------------------------|
/// | `identity`        | both     | auto-seal / auto-open identity envelopes   |
/// | `post_restore`    | target   | kick off channel re-bind replay            |
/// | `subscriptions_changed` | target | re-bind what changed during the move  |
/// | `join_channel`    | target   | join a channel before the daemon is live   |
/// | `pre_cleanup`     | source   | source-side Unsubscribe teardown           |
/// | `readiness`       | target   | gate inbound migrations on runtime state   |
/// | `failure`         | source   | surface structured reason to SDK caller    |
/// | `orchestrator_policy` | both   | who may drive a migration against us   |
///
/// `orchestrator_policy` is not an `Option`: its `Default` is the
/// fail-closed [`MigrationOrchestratorPolicy::LocalOnly`], so a test
/// or caller that omits it gets the safe variant rather than an
/// implicit "no policy configured, allow everything".
#[derive(Default, Clone)]
pub struct MigrationHandlerHooks {
    /// Identity-transport context. `None` = envelopes ignored
    /// (pre-identity-envelope fallback).
    pub identity: Option<MigrationIdentityContext>,
    /// Target-side post-restore callback — drives subscription
    /// replay.
    pub post_restore: Option<PostRestoreCallback>,
    /// Target-side callback for subscriptions that changed during the move.
    pub subscriptions_changed: Option<SubscriptionsChangedCallback>,
    /// Target-side callback for a channel to join before the daemon is live.
    /// Without it the target does not offer to.
    pub join_channel: Option<JoinChannelCallback>,
    /// Source-side pre-cleanup callback — drives Unsubscribe
    /// teardown.
    pub pre_cleanup: Option<PreCleanupCallback>,
    /// Target-side readiness predicate — returns `false` to reply
    /// `NotReady` instead of attempting restore.
    pub readiness: Option<ReadinessCallback>,
    /// Source-side failure observer — surfaces structured reason
    /// codes to the SDK.
    pub failure: Option<FailureCallback>,
    /// Authority gate for inbound `TakeSnapshot`, and for a snapshot that its
    /// daemon has not signed. See [`MigrationOrchestratorPolicy`]; defaults to
    /// `LocalOnly`.
    pub orchestrator_policy: MigrationOrchestratorPolicy,
}

/// A snapshot on its way to this node.
struct Incoming {
    /// Who sends it, and the proof that they may. The chunks that follow the
    /// first are only compared with these, which spares a signature check for
    /// each.
    from_node: u64,
    proof: Option<SnapshotProof>,
    reassembler: SnapshotReassembler,
}

/// What a `SnapshotReady` carries besides the daemon.
struct SnapshotChunk {
    snapshot_bytes: Vec<u8>,
    seq_through: u64,
    chunk_index: u32,
    total_chunks: u32,
    proof: Option<SnapshotProof>,
}

/// A whole snapshot that has arrived here, and who brought it.
struct Arrived<'a> {
    snapshot: StateSnapshot,
    /// Gives the daemon its state, if that is not in `snapshot`.
    restore: Option<RestoreState<'a>>,
    id: SnapshotId,
    /// Whose word this is: the orchestrator, or the source if this node is the
    /// orchestrator.
    from_node: u64,
    orchestrator_node: u64,
}

type RestoreState<'a> = Box<dyn FnOnce(&mut dyn MeshDaemon) -> Result<(), DaemonError> + 'a>;

/// Dispatcher for migration subprotocol (`0x0500`) messages.
///
/// Wraps the three handler halves — orchestrator, source, target —
/// plus the optional cross-cutting hooks that let the SDK drive
/// identity-envelope seal/open, channel-re-bind replay,
/// source-side Unsubscribe teardown, runtime-readiness gating, and
/// source-side failure observation. Constructed by the SDK's
/// `DaemonRuntime::start` via [`Self::with_hooks`]; tests use
/// [`Self::new`] when they don't need any hooks.
///
/// Install onto a `MeshNode` via `MeshNode::set_migration_handler`.
pub struct MigrationSubprotocolHandler {
    orchestrator: Arc<MigrationOrchestrator>,
    source_handler: Arc<MigrationSourceHandler>,
    target_handler: Arc<MigrationTargetHandler>,
    local_node_id: u64,
    /// Snapshots on their way here, from nodes that may send them. One entry
    /// per in-flight inbound migration. Lazily created on first chunk,
    /// torn down after successful restore or failure.
    ///
    /// Wrapped in `Mutex` because `SnapshotReassembler::feed` requires
    /// `&mut self`.
    reassemblers: DashMap<u64, Mutex<Incoming>>,
    /// Which snapshots were restored here, until they are too old to be taken:
    /// none is taken twice.
    restored: RestoredSnapshots,
    /// Identity-transport context. `None` = envelopes ignored
    /// (pre-identity-envelope fallback).
    identity_context: Option<MigrationIdentityContext>,
    /// Post-restore callback, fired on the target side after
    /// `restore_snapshot` succeeds. Used by the SDK to drive
    /// subscription replay. `None` = no hook (used by tests and
    /// pre-Stage-3 callers).
    post_restore_callback: Option<PostRestoreCallback>,
    subscriptions_changed_callback: Option<SubscriptionsChangedCallback>,
    join_channel_callback: Option<JoinChannelCallback>,
    /// Pre-cleanup callback, fired on the source side at
    /// `CutoverNotify` handling just before the daemon is
    /// unregistered. Drives source-side Unsubscribe teardown
    /// (Stage 4 of the channel re-bind plan). `None` = no hook.
    pre_cleanup_callback: Option<PreCleanupCallback>,
    /// Target-side readiness predicate. When `Some` and returns
    /// `false`, the dispatcher responds to inbound migration
    /// attempts with `NotReady` instead of attempting restore.
    /// Drives the runtime-readiness retry path
    /// (`DAEMON_RUNTIME_READINESS_PLAN.md` Stage 3). `None` = always
    /// treat target as ready (pre-Stage-3 behaviour).
    readiness_callback: Option<ReadinessCallback>,
    /// Source-side failure observer — fired when the dispatcher
    /// receives an inbound `MigrationFailed` message. Lets the SDK
    /// hand the structured reason to the caller via
    /// [`MigrationHandle::wait`] rather than swallowing it at the
    /// dispatcher layer. `None` = no hook; failures are still
    /// processed (orchestrator aborted) but the SDK can't
    /// distinguish retriable (NotReady) from terminal.
    failure_callback: Option<FailureCallback>,
    /// Source-side authority gate consulted before an inbound
    /// `TakeSnapshot` is allowed to snapshot a local daemon. See
    /// [`MigrationOrchestratorPolicy`].
    orchestrator_policy: MigrationOrchestratorPolicy,
    /// Test-only: act as a target of a version without `HandoverStatus`.
    #[cfg(test)]
    pub(crate) older: std::sync::atomic::AtomicBool,
}

/// Have the target of a migration join the channels of these subscriptions.
fn ask_to_join(
    daemon_origin: u64,
    target_node: u64,
    subscriptions: Vec<SubscriptionBinding>,
    outbound: &mut Vec<OutboundMigrationMessage>,
) -> Result<(), MigrationError> {
    for binding in subscriptions {
        let change = SubscriptionChange {
            binding,
            held: true,
        };
        outbound.push(OutboundMigrationMessage {
            dest_node: target_node,
            payload: wire::encode(&MigrationMessage::JoinChannel {
                daemon_origin,
                change,
            })?,
        });
    }
    Ok(())
}

/// How long a restored copy waits for the next message of its migration. Far
/// past any orchestrator that is still sending one.
const ORPHAN_AGE: Duration = Duration::from_secs(60 * 60);

/// The answer to a snapshot that this node does not take.
fn refused<T>(why: &str) -> Result<T, crate::adapter::net::compute::MigrationFailureReason> {
    use crate::adapter::net::compute::MigrationFailureReason as Reason;
    Err(Reason::StateFailed(format!("target refused: {why}")))
}

/// The message that names a log for the target to fetch.
fn name_log(
    daemon_origin: u64,
    dest_node: u64,
    log: &FinalLog,
) -> Result<OutboundMigrationMessage, MigrationError> {
    let message = MigrationMessage::LogByRef {
        daemon_origin,
        log: Box::new(log.signed.clone()),
    };
    Ok(OutboundMigrationMessage {
        dest_node,
        payload: wire::encode(&message)?,
    })
}

/// Refuse a snapshot that was signed too long ago, in microseconds since the
/// Unix epoch.
fn check_age(
    signed_at_us: u64,
) -> Result<(), crate::adapter::net::compute::MigrationFailureReason> {
    let age = now_us().abs_diff(signed_at_us);
    if age > MAX_SNAPSHOT_AGE.as_micros() as u64 {
        return refused(&format!(
            "the snapshot was signed {} seconds away from this node's \
             time, more than the {} allowed. It is an old one, or the \
             clocks of the two nodes differ",
            age / 1_000_000,
            MAX_SNAPSHOT_AGE.as_secs(),
        ));
    }
    Ok(())
}

impl MigrationSubprotocolHandler {
    /// Create a new handler with no hooks wired. Envelopes on
    /// inbound snapshots are ignored; outbound snapshots don't
    /// carry an envelope; readiness is treated as always-ready;
    /// no failure observer; no channel-re-bind callbacks. Matches
    /// the pre-Stage-5b behaviour and is the right shape for tests
    /// that only need the bare three-handler dispatcher.
    pub fn new(
        orchestrator: Arc<MigrationOrchestrator>,
        source_handler: Arc<MigrationSourceHandler>,
        target_handler: Arc<MigrationTargetHandler>,
        local_node_id: u64,
    ) -> Self {
        Self::with_hooks(
            orchestrator,
            source_handler,
            target_handler,
            local_node_id,
            MigrationHandlerHooks::default(),
        )
    }

    /// Create a handler with an explicit [`MigrationHandlerHooks`]
    /// bundle. Each hook field is independently optional; the SDK
    /// supplies all five at once from `DaemonRuntime::start`, tests
    /// populate only the subset they need.
    pub fn with_hooks(
        orchestrator: Arc<MigrationOrchestrator>,
        source_handler: Arc<MigrationSourceHandler>,
        target_handler: Arc<MigrationTargetHandler>,
        local_node_id: u64,
        hooks: MigrationHandlerHooks,
    ) -> Self {
        Self {
            orchestrator,
            source_handler,
            target_handler,
            local_node_id,
            reassemblers: DashMap::new(),
            restored: RestoredSnapshots::default(),
            identity_context: hooks.identity,
            post_restore_callback: hooks.post_restore,
            subscriptions_changed_callback: hooks.subscriptions_changed,
            join_channel_callback: hooks.join_channel,
            pre_cleanup_callback: hooks.pre_cleanup,
            readiness_callback: hooks.readiness,
            failure_callback: hooks.failure,
            orchestrator_policy: hooks.orchestrator_policy,
            #[cfg(test)]
            older: std::sync::atomic::AtomicBool::new(false),
        }
    }

    /// Drop the reassemblers that have had no chunk for `max_age`, with
    /// what they hold.
    fn drop_stale_reassemblers(&self, max_age: Duration) {
        self.reassemblers.retain(|_, reassembler| {
            let reassembler = &mut reassembler.get_mut().reassembler;
            reassembler.sweep_stale(max_age);
            reassembler.pending_count() > 0
        });
    }

    /// The source-side authority gate this handler was built with.
    pub fn orchestrator_policy(&self) -> &MigrationOrchestratorPolicy {
        &self.orchestrator_policy
    }

    /// Handle an inbound migration message.
    ///
    /// Returns zero or more outbound messages to send to other nodes.
    pub fn handle_message(
        &self,
        data: &[u8],
        from_node: u64,
    ) -> Result<Vec<OutboundMigrationMessage>, MigrationError> {
        let msg = wire::decode(data)?;
        self.dispatch(msg, from_node)
    }

    /// Dispatch a decoded message to the appropriate handler.
    fn dispatch(
        &self,
        msg: MigrationMessage,
        from_node: u64,
    ) -> Result<Vec<OutboundMigrationMessage>, MigrationError> {
        let mut outbound = Vec::new();

        match msg {
            MigrationMessage::TakeSnapshot {
                daemon_origin,
                target_node,
            } => {
                // Authority gate. `TakeSnapshot` is the message that
                // *establishes* the orchestrator binding, so unlike
                // the `WrongPeer` gates below there is no recorded
                // principal to check against — only policy. Without
                // this, the first admitted peer to send it becomes
                // the trusted orchestrator, and handling the message
                // hands them the daemon's state plus (under identity
                // transport) its private key sealed to a target they
                // chose. See `MigrationOrchestratorPolicy`.
                //
                // Refuse BEFORE `start_snapshot`: that call runs the
                // user's `MeshDaemon::snapshot()` and records source
                // migration state, so an unauthorized sender must not
                // reach it. Refusing later would still leak the
                // snapshot side-effect and leave `AlreadyMigrating`
                // wedged against the legitimate orchestrator — which
                // is a denial-of-service in its own right.
                if !self
                    .orchestrator_policy
                    .permits(from_node, self.local_node_id)
                {
                    tracing::warn!(
                        from = format!("{:#x}", from_node),
                        origin = format!("{:#x}", daemon_origin),
                        target = format!("{:#x}", target_node),
                        policy = ?self.orchestrator_policy,
                        "refused TakeSnapshot from an unauthorized orchestrator",
                    );
                    // Answer rather than drop. A silent drop is
                    // indistinguishable from a lost packet, so a
                    // misconfigured-but-legitimate orchestrator would
                    // retry until timeout with nothing to diagnose.
                    // The reply says only that this node refused —
                    // it does not disclose whether `daemon_origin`
                    // is hosted here, so it is not a probe oracle.
                    let reason =
                        crate::adapter::net::compute::MigrationFailureReason::StateFailed(format!(
                            "migration refused: node {from_node:#x} is not an authorized \
                             orchestrator for this node"
                        ));
                    outbound.push(OutboundMigrationMessage {
                        dest_node: from_node,
                        payload: wire::encode(&MigrationMessage::MigrationFailed {
                            daemon_origin,
                            reason,
                        })?,
                    });
                    return Ok(outbound);
                }

                // We are the source — take snapshot and reply.
                // Record `from_node` as the orchestrator: it's the node
                // that sent us TakeSnapshot, and replies (SnapshotReady,
                // CleanupComplete) must reach it. The source-side handler
                // stores this so subsequent replies don't drift if a
                // future forwarding layer rewrites `from_node`.
                // A refusal is answered, not dropped (BUG_AUDIT_2026_11_14
                // SUBP-06): an orchestrator on another node otherwise waits
                // on a reply that never comes. The orchestrator passed the
                // policy gate above, so naming the cause discloses nothing
                // to an unauthorized peer.
                let start = || {
                    self.orchestrator
                        .check_size_hint(daemon_origin, target_node)?;
                    let large = self.orchestrator.large_moves();
                    let route = (self.local_node_id, target_node, from_node);
                    let room = large.move_room(daemon_origin, route);
                    self.source_handler.start_snapshot_with_room(
                        daemon_origin,
                        target_node,
                        from_node,
                        room,
                    )
                };
                let started = match start() {
                    // A stale attempt from this same orchestrator: it
                    // admits one migration per origin, so a new TakeSnapshot
                    // from it means it has given that attempt up (its abort
                    // did not reach this node). Supersede it.
                    Err(MigrationError::AlreadyMigrating(_))
                        if self.source_handler.orchestrator_node(daemon_origin)
                            == Some(from_node) =>
                    {
                        let _ = self.source_handler.abort(daemon_origin);
                        start()
                    }
                    other => other,
                };
                let TakenSnapshot { snapshot, on_disk } = match started {
                    Ok(taken) => taken,
                    Err(e) => {
                        let reason = match e {
                            MigrationError::AlreadyMigrating(_) => {
                                crate::adapter::net::compute::MigrationFailureReason::AlreadyMigrating
                            }
                            other => crate::adapter::net::compute::MigrationFailureReason::StateFailed(
                                format!("source refused the snapshot: {other}"),
                            ),
                        };
                        outbound.push(OutboundMigrationMessage {
                            dest_node: from_node,
                            payload: wire::encode(&MigrationMessage::MigrationFailed {
                                daemon_origin,
                                reason,
                            })?,
                        });
                        return Ok(outbound);
                    }
                };

                // Identity envelope: if we have a transport context
                // and can find the target's X25519 pubkey, seal the
                // daemon's keypair into the snapshot before chunking
                // so the target can reconstruct identity without an
                // out-of-band pre-registration.
                //
                // Seal failure needs a wire reply, not just `?`. The
                // orchestrator (remote) is blocked waiting for this
                // node's `SnapshotReady`; bailing with a dispatcher
                // error would leave it waiting forever and leave our
                // own `source_handler.start_snapshot` state dangling
                // for `daemon_origin`. Convert to a `MigrationFailed`
                // reply — the orchestrator consumes it, the SDK
                // surfaces the reason, retry semantics kick in if
                // applicable.
                let snapshot = match self.maybe_seal_envelope(snapshot, daemon_origin, target_node)
                {
                    Ok(s) => s,
                    Err(e) => {
                        let _ = self.source_handler.abort(daemon_origin);
                        let reason =
                            crate::adapter::net::compute::MigrationFailureReason::StateFailed(
                                format!("identity envelope seal failed: {e}"),
                            );
                        outbound.push(OutboundMigrationMessage {
                            dest_node: from_node,
                            payload: wire::encode(&MigrationMessage::MigrationFailed {
                                daemon_origin,
                                reason,
                            })?,
                        });
                        return Ok(outbound);
                    }
                };

                // Chunk the snapshot for transport
                //
                // Oversized state/bindings surfaces as a
                // `MigrationFailed` reply (StateFailed) rather than
                // a panic in the dispatch task. The orchestrator
                // consumes the reply and retry semantics kick in,
                // the same shape as `maybe_seal_envelope` failure
                // above. So does a snapshot larger than any target accepts.
                let orch = self
                    .source_handler
                    .orchestrator_node(daemon_origin)
                    .unwrap_or(from_node);
                let messages = self.orchestrator.snapshot_messages(
                    daemon_origin,
                    TakenSnapshot { snapshot, on_disk },
                    target_node,
                    orch,
                );
                let messages = match messages {
                    Ok(messages) => messages,
                    Err(e) => {
                        let detail = e.to_string();
                        let _ = self.source_handler.abort(daemon_origin);
                        let reason =
                            crate::adapter::net::compute::MigrationFailureReason::StateFailed(
                                detail,
                            );
                        outbound.push(OutboundMigrationMessage {
                            dest_node: from_node,
                            payload: wire::encode(&MigrationMessage::MigrationFailed {
                                daemon_origin,
                                reason,
                            })?,
                        });
                        return Ok(outbound);
                    }
                };
                for chunk in messages {
                    outbound.push(OutboundMigrationMessage {
                        dest_node: orch,
                        payload: wire::encode(&chunk)?,
                    });
                }
            }

            MigrationMessage::SnapshotReady {
                daemon_origin,
                snapshot_bytes,
                seq_through,
                chunk_index,
                total_chunks,
                proof,
            } => {
                // Peer-auth gate. SnapshotReady is always source→
                // {orchestrator,target}. The orchestrator records
                // source_node at start_migration time; the target's
                // local record (if any) keeps the orchestrator
                // binding from its own start path. Reject if the
                // sender doesn't match the recorded principal for
                // whichever role we are in.
                //
                // With neither, this is a target hearing of the
                // migration for the first time: `restore_on_target`
                // asks for the daemon's signature, or that the
                // orchestrator has been named here in advance.
                if let Some(expected) = self.orchestrator.source_node(daemon_origin) {
                    if expected != from_node {
                        return Err(MigrationError::WrongPeer {
                            daemon_origin,
                            from: from_node,
                            expected,
                        });
                    }
                } else if let Some(expected) =
                    self.target_handler.active_orchestrator_node(daemon_origin)
                {
                    if expected != from_node {
                        return Err(MigrationError::WrongPeer {
                            daemon_origin,
                            from: from_node,
                            expected,
                        });
                    }
                } else if let Some(expected) = self
                    .target_handler
                    .factories()
                    .expected_orchestrator(daemon_origin)
                {
                    if expected != from_node {
                        return Err(MigrationError::WrongPeer {
                            daemon_origin,
                            from: from_node,
                            expected,
                        });
                    }
                }
                // If the orchestrator is local, let it record this chunk and
                // forward to target. `target_node` identifies where the
                // snapshot should be restored; if that's us, we reassemble
                // and restore instead of forwarding.
                let orch_target = self.orchestrator.target_node(daemon_origin);

                match orch_target {
                    Some(target) if target == self.local_node_id => {
                        // We are the target — advance orchestrator state
                        // (safe: on_snapshot_ready is idempotent on the
                        // target side because it just re-derives the
                        // forward message we ignore), then reassemble.
                        //
                        // Errors are informational: the restore path below
                        // is the authoritative check for whether the
                        // snapshot is usable. We log at `debug` rather
                        // than ignore so non-idempotent failures (e.g.,
                        // unexpected phase transitions on a stale record)
                        // are observable during triage.
                        if let Err(e) = self.orchestrator.on_snapshot_ready(
                            daemon_origin,
                            snapshot_bytes.clone(),
                            seq_through,
                            chunk_index,
                            total_chunks,
                        ) {
                            tracing::debug!(
                                ?e,
                                origin = format!("{:#x}", daemon_origin),
                                "on_snapshot_ready (local target): ignored"
                            );
                        }

                        if let Some(out) = self.restore_on_target(
                            daemon_origin,
                            SnapshotChunk {
                                snapshot_bytes,
                                seq_through,
                                chunk_index,
                                total_chunks,
                                proof,
                            },
                            from_node,
                        )? {
                            outbound.extend(out);
                        }
                    }
                    Some(target) => {
                        // Middle of the chain (or orchestrator node forwarding
                        // to a remote target). Let the orchestrator update its
                        // own phase state and emit the forward.
                        let mut forward = self.orchestrator.on_snapshot_ready(
                            daemon_origin,
                            snapshot_bytes,
                            seq_through,
                            chunk_index,
                            total_chunks,
                        )?;
                        if let MigrationMessage::SnapshotReady {
                            proof: forwarded, ..
                        } = &mut forward
                        {
                            *forwarded = proof;
                            outbound.push(OutboundMigrationMessage {
                                dest_node: target,
                                payload: wire::encode(&forward)?,
                            });
                        }
                    }
                    None => {
                        // No local migration record — this node may be a
                        // target that has no orchestrator-side state (the
                        // orchestrator lives on a different node). Try to
                        // restore anyway; the factory registry is the
                        // authority on whether this node should accept.
                        if let Some(out) = self.restore_on_target(
                            daemon_origin,
                            SnapshotChunk {
                                snapshot_bytes,
                                seq_through,
                                chunk_index,
                                total_chunks,
                                proof,
                            },
                            from_node,
                        )? {
                            outbound.extend(out);
                        }
                    }
                }
            }

            MigrationMessage::SnapshotByRef {
                daemon_origin,
                snapshot,
            } => {
                // Peer-auth gate, as for `SnapshotReady`: from the source to
                // its orchestrator, and from there to the target.
                if let Some(source) = self.orchestrator.source_node(daemon_origin) {
                    require_peer(daemon_origin, from_node, Some(source))?;
                    self.orchestrator
                        .on_snapshot_by_ref(daemon_origin, snapshot.seq_through)?;
                } else {
                    let target = &self.target_handler;
                    let named = target
                        .active_orchestrator_node(daemon_origin)
                        .or_else(|| target.factories().expected_orchestrator(daemon_origin));
                    require_peer(daemon_origin, from_node, named)?;
                }
                match self.orchestrator.target_node(daemon_origin) {
                    Some(target) if target != self.local_node_id => {
                        let large = self.orchestrator.large_moves();
                        // It says which limit it has, so it knows the message.
                        if let Err(e) = large.check_accepted(snapshot.encoded_len(), target) {
                            let reason =
                                crate::adapter::net::compute::MigrationFailureReason::StateFailed(
                                    e.to_string(),
                                );
                            // Before the record goes, as in `check_progress`.
                            if let Some(callback) = &self.failure_callback {
                                callback(daemon_origin, reason.clone());
                            }
                            let failed = self
                                .orchestrator
                                .abort_migration_with_reason(daemon_origin, reason)?;
                            outbound.push(OutboundMigrationMessage {
                                dest_node: from_node,
                                payload: wire::encode(&failed)?,
                            });
                            return Ok(outbound);
                        }
                        outbound.push(OutboundMigrationMessage {
                            dest_node: target,
                            payload: wire::encode(&MigrationMessage::SnapshotByRef {
                                daemon_origin,
                                snapshot,
                            })?,
                        });
                    }
                    _ => outbound.extend(self.expect_large(daemon_origin, *snapshot, from_node)?),
                }
            }

            MigrationMessage::SnapshotProgress { daemon_origin, .. } => {
                // Peer-auth gate: source or target→orchestrator.
                let parties = [
                    self.orchestrator.source_node(daemon_origin),
                    self.orchestrator.target_node(daemon_origin),
                ];
                if parties.contains(&Some(from_node)) {
                    self.orchestrator.snapshot_piece_sent(daemon_origin);
                }
                if parties[1] == Some(from_node) {
                    self.orchestrator.log_moved_on(daemon_origin);
                }
            }

            MigrationMessage::LogByRef { daemon_origin, log } => {
                let target = &self.target_handler;
                let Some(orchestrator) = target.active_orchestrator_node(daemon_origin) else {
                    return Ok(outbound); // it is live here already
                };
                // Peer-auth gate: source→target.
                require_peer(daemon_origin, from_node, target.source_node(daemon_origin))?;
                let check = log.check(
                    RefKind::Log,
                    daemon_origin,
                    self.local_node_id,
                    orchestrator,
                );
                let ProofCheck::SignedAt(at) = check else {
                    return Err(MigrationError::StateFailed(
                        "the daemon has not signed this log for this migration".into(),
                    ));
                };
                if target.note_log(daemon_origin, log.seq_through, at) {
                    // The source has stopped the daemon, so this is not the end
                    // of the migration: the orchestrator has the log named
                    // again.
                    let large = self.orchestrator.large_moves();
                    large
                        .expect(RefKind::Log, daemon_origin, orchestrator, *log)
                        .map_err(MigrationError::StateFailed)?;
                }
            }

            MigrationMessage::RestoreComplete {
                daemon_origin,
                restored_seq,
            } => {
                // This node ended the migration while it was also restoring
                // the daemon: undo that.
                if from_node == self.local_node_id && !self.orchestrator.is_migrating(daemon_origin)
                {
                    let _ = self.target_handler.abort(daemon_origin);
                    return Ok(outbound);
                }
                // Peer-auth gate: target→orchestrator.
                let source = self.orchestrator.source_node(daemon_origin);
                let target = self.orchestrator.target_node(daemon_origin);
                require_peer(daemon_origin, from_node, target)?;
                // Target has restored. Send it an empty BufferedEvents: its
                // reply (ReplayComplete) is what drives the chain forward into
                // Cutover, and the message names the source, whose events the
                // target is to accept after that.
                let buffered_msg = self
                    .orchestrator
                    .on_restore_complete(daemon_origin, restored_seq)?
                    .unwrap_or(MigrationMessage::BufferedEvents {
                        daemon_origin,
                        events: Vec::new(),
                        first: None,
                        source,
                    });
                outbound.push(OutboundMigrationMessage {
                    dest_node: from_node, // send back to target
                    payload: wire::encode(&buffered_msg)?,
                });
            }

            MigrationMessage::ReplayComplete {
                daemon_origin,
                replayed_seq,
                target_head,
                replays,
                joins,
                event_parts,
                reports,
            } => {
                // Peer-auth gate: target→orchestrator. The source hands its
                // daemon over on this, so a forged one could leave the daemon
                // nowhere.
                let target = self.orchestrator.target_node(daemon_origin);
                require_peer(daemon_origin, from_node, target)?;
                // Once is enough. The target also says this after the source's
                // final events, which follow the cutover; answering with
                // another made the source confirm again, and the target go
                // live on that with the rest of those events on their way.
                // A cutover that got lost is repeated by `check_progress`.
                if matches!(
                    self.orchestrator.status(daemon_origin),
                    Some(MigrationPhase::Cutover | MigrationPhase::Complete)
                ) {
                    self.orchestrator
                        .final_events_replayed(daemon_origin, replayed_seq);
                    return Ok(outbound);
                }
                let replays = Replays {
                    events: replays,
                    event_parts,
                    reports,
                };
                self.orchestrator
                    .set_target_abilities(daemon_origin, replays, joins);
                // Target finished replay — orchestrator initiates cutover
                let cutover_msg = self.orchestrator.on_replay_complete(
                    daemon_origin,
                    replayed_seq,
                    target_head,
                )?;

                // Send CutoverNotify to source (from_node is the target that reported)
                if let MigrationMessage::CutoverNotify { .. } = &cutover_msg {
                    let source_node = self
                        .orchestrator
                        .source_node(daemon_origin)
                        .unwrap_or(from_node);

                    outbound.push(OutboundMigrationMessage {
                        dest_node: source_node,
                        payload: wire::encode(&cutover_msg)?,
                    });
                }
            }

            MigrationMessage::CutoverNotify {
                daemon_origin,
                target_node,
                replays,
                joins,
                event_parts,
                reports,
            } => {
                let replays = Replays {
                    events: replays,
                    event_parts,
                    reports,
                };
                // Peer-auth gate: orchestrator→source. It ends this node's
                // copy of the daemon, and says where its events go.
                let done = self.source_handler.handed_over(daemon_origin);
                let orchestrator = self
                    .source_handler
                    .orchestrator_node(daemon_origin)
                    .or(done.as_ref().map(|done| done.orchestrator_node));
                require_peer(daemon_origin, from_node, orchestrator)?;
                if !self.source_handler.is_migrating(daemon_origin) {
                    // A repeat: our answer, or the events, did not arrive.
                    if let Some(done) = done {
                        self.hand_over(daemon_origin, done, &mut outbound)?;
                        return Ok(outbound);
                    }
                    // This node gave the migration up, and the daemon goes on
                    // here. Confirming would make it live on the target too.
                    if from_node != self.local_node_id
                        && self.source_handler.runs_here(daemon_origin)
                    {
                        let reason =
                            crate::adapter::net::compute::MigrationFailureReason::StateFailed(
                                "the source had given the migration up and kept the daemon".into(),
                            );
                        outbound.push(OutboundMigrationMessage {
                            dest_node: from_node,
                            payload: wire::encode(&MigrationMessage::MigrationFailed {
                                daemon_origin,
                                reason,
                            })?,
                        });
                        return Ok(outbound);
                    }
                }

                if joins {
                    let ask = self
                        .source_handler
                        .channels_to_join(daemon_origin, replays, true);
                    if let Some(ask) = ask {
                        // The answers, or a repeat of this message, lead on.
                        ask_to_join(daemon_origin, target_node, ask, &mut outbound)?;
                        return Ok(outbound);
                    }
                }
                self.cut_over(
                    daemon_origin,
                    target_node,
                    replays,
                    from_node,
                    &mut outbound,
                )?;
            }

            MigrationMessage::CleanupComplete {
                daemon_origin,
                final_through,
                held,
            } => {
                // Peer-auth gate. CleanupComplete is source→
                // orchestrator. Without binding, a forged
                // CleanupComplete from any peer makes the
                // orchestrator emit ActivateTarget to a target that
                // hasn't necessarily finished restore.
                if let Some(expected) = self.orchestrator.source_node(daemon_origin) {
                    if expected != from_node {
                        return Err(MigrationError::WrongPeer {
                            daemon_origin,
                            from: from_node,
                            expected,
                        });
                    }
                }
                // Source reports its cleanup done. The orchestrator now
                // tells the target to activate.
                let activate = self.orchestrator.on_cleanup_complete_through(
                    daemon_origin,
                    final_through,
                    held,
                )?;
                // Route the ActivateTarget to whichever node is the target.
                let target = self
                    .orchestrator
                    .target_node(daemon_origin)
                    .unwrap_or(from_node);
                outbound.push(OutboundMigrationMessage {
                    dest_node: target,
                    payload: wire::encode(&activate)?,
                });
            }

            MigrationMessage::ActivateTarget {
                daemon_origin,
                final_through,
                held,
            } => {
                // Peer-auth gate. ActivateTarget is orchestrator→
                // target. Without binding, any peer with subprotocol
                // reach forces the target to flip live while the
                // source still believes it owns the daemon —
                // divergent chain heads. The target_handler records
                // the orchestrator at restore_snapshot time; reject
                // unless from_node matches.
                if let Some(expected) = self.target_handler.orchestrator_node(daemon_origin) {
                    if expected != from_node {
                        return Err(MigrationError::WrongPeer {
                            daemon_origin,
                            from: from_node,
                            expected,
                        });
                    }
                }
                if let Some(held) = held {
                    self.target_handler.note_held_copy(daemon_origin, held);
                }
                // The source's final events travel S → T on their own
                // session and can lose the race against S → O → T. Going
                // live without them drops them: `replay_events` refuses
                // after cutover and the source has already retired its copy
                // (BUG_AUDIT_2026_11_14 SUBP-05). Until events through the
                // source's frontier have been applied, the activation waits; the
                // `BufferedEvents` arm completes it.
                if let Some(through) = final_through {
                    if self
                        .target_handler
                        .defer_activation_unless_replayed(daemon_origin, through)
                    {
                        tracing::debug!(
                            origin = format!("{daemon_origin:#x}"),
                            final_through = through,
                            "ActivateTarget ahead of the source's final events; deferred",
                        );
                        return Ok(outbound);
                    }
                }
                self.activate_and_ack(daemon_origin, &mut outbound)?;
            }

            MigrationMessage::ActivateAck {
                daemon_origin,
                replayed_seq,
            } => {
                // Peer-auth gate: target→orchestrator. It is what a caller
                // sees as success.
                let target = self.orchestrator.target_node(daemon_origin);
                require_peer(daemon_origin, from_node, target)?;
                // The source may not reach the target, and would keep its
                // frozen copy for nothing.
                let held = self.orchestrator.held_copy(daemon_origin);
                let source = self.orchestrator.source_node(daemon_origin);
                if let Some((held, source)) = held.zip(source) {
                    if source == self.local_node_id {
                        let handovers = self.source_handler.handovers();
                        handovers.release(daemon_origin, Some(held.handover));
                    } else if from_node != self.local_node_id {
                        let live = (source, daemon_origin, held.handover, HandoverStatus::Live);
                        outbound.extend(self.tell(live));
                    }
                }
                // Target acknowledged — migration terminus on the
                // orchestrator.
                self.orchestrator
                    .on_activate_ack(daemon_origin, replayed_seq)?;
            }

            MigrationMessage::MigrationFailed {
                daemon_origin,
                reason,
            } => {
                // Peer-auth gate. MigrationFailed can come from any
                // participant (orchestrator, source, or target).
                // Without binding, a forged MigrationFailed from any
                // peer drives a rollback after a legitimate
                // cutover. Accept only when from_node matches a
                // recorded principal on at least one of the local
                // handler views; if no record exists at all (e.g.,
                // late-arriving for a migration already cleaned up),
                // drop silently rather than abort phantom state.
                let recorded = [
                    self.orchestrator.source_node(daemon_origin),
                    self.orchestrator.target_node(daemon_origin),
                    self.source_handler.orchestrator_node(daemon_origin),
                    self.target_handler.orchestrator_node(daemon_origin),
                ];
                let known = recorded.iter().any(|p| p.is_some());
                if known && !recorded.contains(&Some(from_node)) {
                    return Err(MigrationError::WrongPeer {
                        daemon_origin,
                        from: from_node,
                        expected: recorded.iter().find_map(|p| *p).unwrap_or(0),
                    });
                }
                // The source has stopped the daemon and keeps it frozen. What
                // the target says then does not end the migration: the source
                // hears from the target what has become of the daemon, and
                // tells this node.
                if self.orchestrator.held_copy(daemon_origin).is_some()
                    && self.orchestrator.source_node(daemon_origin) != Some(from_node)
                {
                    tracing::debug!(
                        origin = format!("{daemon_origin:#x}"),
                        from = format!("{from_node:#x}"),
                        %reason,
                        "failure after the handover; waiting for the source",
                    );
                    return Ok(outbound);
                }
                // The orchestrator's own participants, read before the
                // abort below clears its record. A failure one remote
                // participant reports is forwarded to the other, which
                // otherwise keeps its migration state: a source left
                // migrating answers the retry's TakeSnapshot with
                // AlreadyMigrating (BUG_AUDIT_2026_11_14 SUBP-06). Only
                // the node holding the orchestrator record forwards, and
                // never to itself or back to the reporter, so a forwarded
                // failure is not forwarded again.
                let forward_to: Vec<u64> = {
                    let mut peers: Vec<u64> = [
                        self.orchestrator.source_node(daemon_origin),
                        self.orchestrator.target_node(daemon_origin),
                    ]
                    .into_iter()
                    .flatten()
                    .filter(|peer| *peer != self.local_node_id && *peer != from_node)
                    .collect();
                    peers.dedup();
                    peers
                };
                // Fire the SDK's observer BEFORE abort, so the
                // observer sees the structured reason while the
                // migration record is still alive — the SDK uses
                // this to surface NotReady vs terminal to the
                // caller of `MigrationHandle::wait`. Not for a migration this
                // node knows nothing of: nobody waits for it, and any peer
                // could make up as many as it likes.
                if let Some(cb) = self.failure_callback.as_ref().filter(|_| known) {
                    cb(daemon_origin, reason.clone());
                }
                // Abort on all local handlers. This is correct for
                // terminal reasons; for `NotReady` the SDK may
                // elect to retry, which will re-`start_migration`
                // from scratch (re-snapshotting on local source,
                // re-sending TakeSnapshot on remote source).
                for peer in forward_to {
                    outbound.push(OutboundMigrationMessage {
                        dest_node: peer,
                        payload: wire::encode(&MigrationMessage::MigrationFailed {
                            daemon_origin,
                            reason: reason.clone(),
                        })?,
                    });
                }
                let _ = self.source_handler.abort(daemon_origin);
                let _ = self.target_handler.abort(daemon_origin);
                let _ = self
                    .orchestrator
                    .abort_migration_with_reason(daemon_origin, reason);
                // Also drop any partial reassembler we accumulated
                // as the target. The local-source-failure path
                // (`fail_migration_with_reason`, line ~1061)
                // already clears this; an inbound `MigrationFailed`
                // after the target had received some snapshot
                // chunks would otherwise leave ~`chunk_size *
                // chunks_received` bytes pinned in the DashMap
                // forever (or until the same origin migrated again
                // with a higher `seq_through`). With many ephemeral
                // daemons this would be an unbounded leak.
                //
                // Without a record, only the word of who sends the
                // chunks counts.
                self.reassemblers.remove_if(&daemon_origin, |_, incoming| {
                    known || incoming.lock().from_node == from_node
                });
                self.orchestrator
                    .large_moves()
                    .forget_incoming(daemon_origin, (!known).then_some(from_node));

                // Cleanup completeness: neither `StandbyGroup` nor
                // `CapabilityIndex` holds per-daemon
                // migration-coupled state today.
                //
                //   * `StandbyGroup::promote` is synchronous —
                //     either succeeds or rolls back atomically.
                //     There is no "promotion in flight across
                //     migration phases" state.
                //   * `CapabilityIndex` indexes by `node_id`, not
                //     by `daemon_origin` (verified by `grep -rn
                //     daemon_origin src/adapter/net/behavior/
                //     capability.rs` returning no matches).
                //     Capabilities are node-level; failure of a
                //     specific daemon's migration doesn't change
                //     what the source node is advertising.
                //
                // So no additional teardown is needed today. If a
                // future change adds per-daemon coupling in either
                // subsystem, the regression test for this invariant
                // fires loudly and the maintainer must wire
                // teardown HERE.
            }

            MigrationMessage::BufferedEvents {
                daemon_origin,
                events,
                first,
                source,
            } => {
                // Peer-auth gate. Without events it is from the orchestrator,
                // which names the source; with events, from the source.
                let target = &self.target_handler;
                if events.is_empty() {
                    let orchestrator = target.orchestrator_node(daemon_origin);
                    require_peer(daemon_origin, from_node, orchestrator)?;
                    if let Some(source) = source {
                        target.set_source_node(daemon_origin, source);
                    }
                } else {
                    require_peer(daemon_origin, from_node, target.source_node(daemon_origin))?;
                }
                // We are the target — replay events
                let replayed_seq = match first {
                    Some(first) => {
                        let events = events.into_iter().map(MoveEntry::Event).collect();
                        target.replay_from(daemon_origin, first, events)?
                    }
                    None => target.replay_events(daemon_origin, events)?,
                };

                self.replayed(daemon_origin, replayed_seq, from_node, &mut outbound)?;
            }

            MigrationMessage::EventPart {
                daemon_origin,
                part,
            } => {
                // Peer-auth gate: source→target.
                let target = &self.target_handler;
                require_peer(daemon_origin, from_node, target.source_node(daemon_origin))?;
                match target.replay_part(daemon_origin, part)? {
                    PartOutcome::Ignored | PartOutcome::Kept { tell: None } => {}
                    PartOutcome::Kept { tell: Some(done) } => {
                        // The parts passed the orchestrator's `event_parts`, so
                        // it knows this message too.
                        let dest = target.orchestrator_node(daemon_origin);
                        if dest == Some(self.local_node_id) {
                            self.orchestrator.log_moved_on(daemon_origin);
                        } else if let Some(dest_node) = dest {
                            outbound.push(OutboundMigrationMessage {
                                dest_node,
                                payload: wire::encode(&MigrationMessage::SnapshotProgress {
                                    daemon_origin,
                                    done,
                                })?,
                            });
                        }
                    }
                    PartOutcome::Replayed(through) => {
                        self.replayed(daemon_origin, through, from_node, &mut outbound)?;
                    }
                }
            }

            MigrationMessage::SubscriptionChanged {
                daemon_origin,
                position,
                change,
            } => {
                // Peer-auth gate: source→target.
                let target = &self.target_handler;
                require_peer(daemon_origin, from_node, target.source_node(daemon_origin))?;
                let entry = MoveEntry::Subscription(change);
                target.replay_from(daemon_origin, position, vec![entry])?;
                // It may be what an earlier ActivateTarget waited for.
                if target.take_ready_activation(daemon_origin) {
                    self.activate_and_ack(daemon_origin, &mut outbound)?;
                }
            }

            MigrationMessage::JoinChannel {
                daemon_origin,
                change,
            } => {
                // Peer-auth gate: source→target. Without a migration there is
                // no source, and anybody could have this node join channels.
                let Some(source) = self.target_handler.source_node(daemon_origin) else {
                    return Ok(outbound);
                };
                require_peer(daemon_origin, from_node, Some(source))?;
                if let Some(callback) = &self.join_channel_callback {
                    callback(daemon_origin, from_node, change.binding);
                }
            }

            MigrationMessage::ChannelJoined {
                daemon_origin,
                change,
            } => {
                // Peer-auth gate: target→source. After the cutover there is
                // nobody to ask, and nothing to do.
                let source = &self.source_handler;
                let Some(target_node) = source.target_node(daemon_origin) else {
                    return Ok(outbound);
                };
                require_peer(daemon_origin, from_node, Some(target_node))?;
                let SubscriptionBinding {
                    publisher, channel, ..
                } = change.binding;
                let waiting = source.channel_joined(daemon_origin, publisher, channel);
                if let Some(replays) = waiting {
                    match source.channels_to_join(daemon_origin, replays, false) {
                        // One that was subscribed to only now.
                        Some(ask) => ask_to_join(daemon_origin, target_node, ask, &mut outbound)?,
                        None => {
                            let orchestrator = source.orchestrator_node(daemon_origin);
                            self.cut_over(
                                daemon_origin,
                                target_node,
                                replays,
                                orchestrator.unwrap_or(from_node),
                                &mut outbound,
                            )?;
                        }
                    }
                }
            }

            MigrationMessage::HandoverStatus {
                daemon_origin,
                handover,
                status,
            } => {
                self.on_handover_status(daemon_origin, handover, status, from_node, &mut outbound)?;
            }
        }

        Ok(outbound)
    }

    /// The message that tells another node about a handover.
    fn tell(
        &self,
        (dest_node, daemon_origin, handover, status): Status,
    ) -> Option<OutboundMigrationMessage> {
        let message = MigrationMessage::HandoverStatus {
            daemon_origin,
            handover,
            status,
        };
        let payload = wire::encode(&message)
            .inspect_err(|e| tracing::warn!(error = %e, "migration message not sent"))
            .ok()?;
        Some(OutboundMigrationMessage { dest_node, payload })
    }

    /// Whether the runtime on this node has started, and has not been shut down.
    fn is_ready(&self) -> bool {
        self.readiness_callback.as_ref().is_none_or(|ready| ready())
    }

    /// The other node of a handover asks or tells what has become of the daemon.
    fn on_handover_status(
        &self,
        daemon_origin: u64,
        handover: u64,
        status: HandoverStatus,
        from_node: u64,
        outbound: &mut Vec<OutboundMigrationMessage>,
    ) -> Result<(), MigrationError> {
        let source = &self.source_handler;
        let handovers = source.handovers();
        let mut answer = |status| {
            outbound.extend(self.tell((from_node, daemon_origin, handover, status)));
        };
        match status {
            // From the source, to this node as the target.
            HandoverStatus::Held(claim) => {
                let status =
                    self.on_held(daemon_origin, handover, claim.as_deref(), from_node, false)?;
                status.into_iter().for_each(answer);
            }
            HandoverStatus::Recall(claim) => {
                let status =
                    self.on_held(daemon_origin, handover, claim.as_deref(), from_node, true)?;
                status.into_iter().for_each(answer);
            }
            HandoverStatus::TakenBack => {
                let target = &self.target_handler;
                let arrived = handovers.settled(daemon_origin, handover, from_node);
                if arrived.is_some() {
                    if let Some(callback) = &self.pre_cleanup_callback {
                        callback(daemon_origin);
                    }
                    if source.give_up_live_copy(daemon_origin, from_node) {
                        tracing::error!(
                            origin = format!("{daemon_origin:#x}"),
                            source_node = format!("{from_node:#x}"),
                            "this node's daemon has been stopped: its last source has brought its \
                             own copy back. What it did here since it moved is only in the copy \
                             that stays frozen here for an hour",
                        );
                    }
                } else if target.source_node(daemon_origin) == Some(from_node) {
                    self.drop_waiting_copy(daemon_origin);
                }
                answer(HandoverStatus::GivenBack);
            }
            HandoverStatus::Settled => {
                if handovers.settled(daemon_origin, handover, from_node) == Some(true) {
                    outbound.extend(self.acknowledge(daemon_origin)?);
                }
            }

            // From the target or the orchestrator, to this node as the source.
            HandoverStatus::Live => {
                if handovers.was_taken_back(daemon_origin, handover) {
                    answer(HandoverStatus::TakenBack);
                } else {
                    // Also if this node knows nothing of it: then it has no copy.
                    handovers.release(daemon_origin, Some(handover));
                    answer(HandoverStatus::Settled);
                }
            }
            HandoverStatus::Waiting { .. }
            | HandoverStatus::NotHere
            | HandoverStatus::GivenBack => {
                handovers.target_stopped(daemon_origin, handover, from_node);
                if !self.is_ready() {
                    return Ok(());
                }
                let resumed = source.target_answered(daemon_origin, handover, from_node, &status);
                if let Some(resumed) = resumed {
                    let why = "the target does not have the daemon, which was not known to be \
                               live there. It goes on at its source, as it was at the handover";
                    outbound.extend(self.on_resumed(daemon_origin, resumed, why));
                }
            }
        }
        Ok(())
    }

    /// Target side: what has become of a daemon whose source keeps a frozen
    /// copy. With `recall`, a copy here that is not live goes.
    ///
    /// `NotHere` and `GivenBack` let the source go on with the daemon. So this
    /// node says that only once it is certain that it will not go live here any
    /// more. It says nothing if it cannot be.
    fn on_held(
        &self,
        daemon_origin: u64,
        handover: u64,
        claim: Option<&HandoverClaim>,
        from_node: u64,
        recall: bool,
    ) -> Result<Option<HandoverStatus>, MigrationError> {
        // A runtime that is still starting may be about to have it.
        if !self.is_ready() {
            return Ok(None);
        }
        let target = &self.target_handler;
        let handovers = self.source_handler.handovers();
        if handovers.has_arrived(daemon_origin, handover, from_node) {
            return Ok(Some(HandoverStatus::Live));
        }
        let snapshot = claim
            .and_then(|claim| claim.check(daemon_origin, handover, from_node, self.local_node_id));
        let refuse = |snapshot: &SnapshotId| {
            let dir = self.orchestrator.large_moves().limits().chunk_dir;
            let refused = self
                .restored
                .refuse(dir.as_deref(), daemon_origin, snapshot)
                .inspect_err(|why| {
                    tracing::warn!(
                        origin = format!("{daemon_origin:#x}"),
                        why,
                        "cannot give a daemon back to its source",
                    );
                });
            refused.is_ok()
        };
        if target.is_migrating(daemon_origin) {
            require_peer(daemon_origin, from_node, target.source_node(daemon_origin))?;
            let waiting = HandoverStatus::Waiting {
                progress: target.progress(daemon_origin),
            };
            if !recall || !snapshot.as_ref().is_some_and(refuse) {
                return Ok(Some(waiting));
            }
            self.drop_waiting_copy(daemon_origin);
            return Ok(Some(HandoverStatus::GivenBack));
        }
        // It came here some other way, or its source has lost count.
        if self.orchestrator.daemon_registry().contains(daemon_origin) {
            return Ok(Some(HandoverStatus::Live));
        }
        if !snapshot.as_ref().is_some_and(refuse) {
            return Ok(None);
        }
        self.forget_incoming(daemon_origin);
        Ok(Some(HandoverStatus::NotHere))
    }

    /// Target side: drop a copy that is not live.
    fn drop_waiting_copy(&self, daemon_origin: u64) {
        tracing::warn!(
            origin = format!("{daemon_origin:#x}"),
            "restored copy dropped: its source has asked for the daemon back",
        );
        if let Some(callback) = &self.failure_callback {
            callback(
                daemon_origin,
                crate::adapter::net::compute::MigrationFailureReason::StateFailed(
                    "the source has asked for the daemon back".into(),
                ),
            );
        }
        let _ = self.target_handler.abort(daemon_origin);
        self.forget_incoming(daemon_origin);
    }

    /// Target side: drop what has arrived of a daemon that does not come.
    fn forget_incoming(&self, daemon_origin: u64) {
        self.reassemblers.remove(&daemon_origin);
        let large = self.orchestrator.large_moves();
        large.forget_incoming(daemon_origin, None);
    }

    /// Source side: a frozen daemon goes on here. Join its channels again, and
    /// tell the orchestrator that the move has failed.
    fn on_resumed(
        &self,
        daemon_origin: u64,
        resumed: Resumed,
        why: &str,
    ) -> Option<OutboundMigrationMessage> {
        tracing::warn!(
            origin = format!("{daemon_origin:#x}"),
            why,
            "a daemon that had been handed over goes on here",
        );
        if let Some(callback) = &self.post_restore_callback {
            callback(daemon_origin);
        }
        let reason = crate::adapter::net::compute::MigrationFailureReason::StateFailed(why.into());
        let message = MigrationMessage::MigrationFailed {
            daemon_origin,
            reason,
        };
        Some(OutboundMigrationMessage {
            dest_node: resumed.orchestrator_node?,
            payload: wire::encode(&message)
                .inspect_err(|e| tracing::warn!(error = %e, "migration message not sent"))
                .ok()?,
        })
    }

    /// Have a daemon that is frozen on this node go on here, because the caller
    /// knows that its target is gone for good. Returns whether it does, and
    /// what to send.
    ///
    /// If the target still answers and its copy is not live, that copy goes
    /// first: this returns `false`, and the daemon goes on once the target has
    /// said that it has dropped it. If it is live there after all, it stays
    /// there.
    ///
    /// If the target turns up later with the daemon live, it stops it and keeps
    /// it frozen.
    pub fn bring_back(
        &self,
        daemon_origin: u64,
    ) -> Result<(bool, Vec<OutboundMigrationMessage>), MigrationError> {
        match self.source_handler.bring_back(daemon_origin)? {
            Back::Asked(question) => {
                let question = question.and_then(|question| self.tell(question));
                Ok((false, question.into_iter().collect()))
            }
            Back::Resumed(resumed) => {
                let why = "the target did not answer, and the daemon was brought back at its \
                           source, as it was at the handover";
                let told = self.on_resumed(daemon_origin, resumed, why);
                Ok((true, told.into_iter().collect()))
            }
        }
    }

    /// Target side: tell the orchestrator how far the daemon has replayed, and
    /// go live if that is what it waits for.
    fn replayed(
        &self,
        daemon_origin: u64,
        replayed_seq: u64,
        from_node: u64,
        outbound: &mut Vec<OutboundMigrationMessage>,
    ) -> Result<(), MigrationError> {
        // The daemon's chain head goes with it, so that the continuity proof
        // of an orchestrator on a third node, which has no registry entry to
        // read, is anchored to the real one.
        let target_head = self.target_handler.host_head_link(daemon_origin)?;
        #[cfg(test)]
        let reports = !self.older.load(std::sync::atomic::Ordering::Relaxed);
        #[cfg(not(test))]
        let reports = true;
        let reply = MigrationMessage::ReplayComplete {
            daemon_origin,
            replayed_seq,
            target_head,
            replays: true,
            joins: self.join_channel_callback.is_some(),
            event_parts: true,
            reports,
        };
        let dest = self
            .target_handler
            .orchestrator_node(daemon_origin)
            .unwrap_or(from_node);
        outbound.push(OutboundMigrationMessage {
            dest_node: dest,
            payload: wire::encode(&reply)?,
        });
        // These were the final events an earlier ActivateTarget waited for
        // (SUBP-05): go live now.
        if self.target_handler.take_ready_activation(daemon_origin) {
            self.activate_and_ack(daemon_origin, outbound)?;
        }
        Ok(())
    }

    /// Source side: stop the daemon here and hand it over.
    fn cut_over(
        &self,
        daemon_origin: u64,
        target_node: u64,
        replays: Replays,
        from_node: u64,
        outbound: &mut Vec<OutboundMigrationMessage>,
    ) -> Result<(), MigrationError> {
        // We are the source — stop accepting writes.
        //
        // `on_cutover` returns `DaemonNotFound` if this node didn't
        // handle a `TakeSnapshot` (the orchestrator took the snapshot
        // locally and never involved `source_handler`). Treat that as
        // "no buffered events to drain" rather than a hard error so
        // local-source migrations can still reach cleanup.
        //
        // The orchestrator is read first: a refusal and `cleanup` both
        // clear the record, and the answer must not go to whatever hop
        // the message came from.
        let dest = self
            .source_handler
            .orchestrator_node(daemon_origin)
            .unwrap_or(from_node);
        // A frozen copy is for a target on another node, of a daemon that this
        // node has sent. If it cannot be kept, the daemon does not stop.
        let keeps = replays.reports
            && target_node != self.local_node_id
            && self.source_handler.is_migrating(daemon_origin);
        let keep = if keeps {
            self.keep(target_node)
        } else {
            Ok(None)
        };
        let cut = match &keep {
            Ok(_) => self.source_handler.on_cutover(daemon_origin, replays),
            Err(why) => {
                let _ = self.source_handler.abort(daemon_origin);
                Err(MigrationError::StateFailed(why.clone()))
            }
        };
        let final_events = match cut {
            Ok(events) => events,
            Err(MigrationError::DaemonNotFound(_)) => Vec::new(),
            // The target could not take over without losing events, so
            // the daemon has stayed here.
            Err(MigrationError::StateFailed(why)) => {
                tracing::warn!(
                    origin = format!("{daemon_origin:#x}"),
                    why,
                    "migration refused at the cutover; the daemon goes on here",
                );
                let reason = crate::adapter::net::compute::MigrationFailureReason::StateFailed(why);
                outbound.push(OutboundMigrationMessage {
                    dest_node: dest,
                    payload: wire::encode(&MigrationMessage::MigrationFailed {
                        daemon_origin,
                        reason,
                    })?,
                });
                return Ok(());
            }
            Err(e) => return Err(e),
        };
        // Carried to the target, which activates only once it has
        // replayed the events through it (SUBP-05).
        let final_through = self.source_handler.final_through(daemon_origin);
        let first = first_position(final_through, final_events.len());

        // If there are last-moment events, send them to target,
        // chunked so each message fits one packet (SUBP-04).
        // Before, they all went in one message, and two 4 KiB
        // events already made it undeliverable.
        for events_msg in wire::handover_messages(daemon_origin, first, final_events) {
            outbound.push(OutboundMigrationMessage {
                dest_node: target_node,
                payload: wire::encode(&events_msg)?,
            });
        }
        if let Some(log) = self.source_handler.final_log(daemon_origin) {
            outbound.push(name_log(daemon_origin, target_node, &log)?);
        }

        // Acknowledge cutover to the local orchestrator. When the
        // orchestrator lives on a different node, this local call
        // has no record to advance; the remote orchestrator learns
        // about cutover from `CleanupComplete`, which does the same
        // phase advance there.
        match self.orchestrator.on_cutover_acknowledged(daemon_origin) {
            Ok(()) => {}
            Err(MigrationError::DaemonNotFound(_)) => {}
            Err(e) => return Err(e),
        }

        // Fire the pre-cleanup callback BEFORE unregistering
        // the daemon — the host still holds the subscription
        // ledger, which the SDK's hook snapshots here so it
        // can send `Unsubscribe` messages to every publisher
        // after cleanup. This is Stage 4 of the channel
        // re-bind plan: without it, the publishers' rosters
        // keep pointing at the source until their session
        // timeout (~30 s), causing duplicate deliveries to
        // a now-gone daemon and unnecessary bandwidth.
        if let Some(cb) = &self.pre_cleanup_callback {
            cb(daemon_origin);
        }

        // Cleanup source. No-op if this node never authored the
        // migration (e.g. a replayed CutoverNotify after the
        // record was already cleared); only an authored
        // migration in Cutover phase actually unregisters the
        // local daemon. A forged CutoverNotify for an origin
        // we never migrated leaves the local daemon untouched.
        // With a frozen copy, the daemon is not dropped yet.
        let held = self
            .source_handler
            .cleanup_keeping(daemon_origin, keep.ok().flatten())
            .ok()
            .flatten();

        let cleanup_msg = MigrationMessage::CleanupComplete {
            daemon_origin,
            final_through,
            held,
        };
        outbound.push(OutboundMigrationMessage {
            dest_node: dest,
            payload: wire::encode(&cleanup_msg)?,
        });
        Ok(())
    }

    /// Source side: what is needed to keep a frozen copy, if there is room for
    /// one more.
    fn keep(&self, target_node: u64) -> Result<Option<Keep>, String> {
        if !self.source_handler.handovers().has_room() {
            return Err(
                "this node keeps too many daemons frozen whose targets have not confirmed that \
                 they are live there"
                    .into(),
            );
        }
        let mut handover = [0; 8];
        getrandom::fill(&mut handover).map_err(|e| format!("no random bytes: {e}"))?;
        Ok(Some(Keep {
            handover: u64::from_le_bytes(handover),
            source_node: self.local_node_id,
            reaches_target: self.orchestrator.large_moves().reaches(target_node),
        }))
    }

    /// Source side: send the final events to the target and the confirmation
    /// to the orchestrator.
    fn hand_over(
        &self,
        daemon_origin: u64,
        done: Handover,
        outbound: &mut Vec<OutboundMigrationMessage>,
    ) -> Result<(), MigrationError> {
        let first = first_position(Some(done.final_through), done.final_events.len());
        for events in wire::handover_messages(daemon_origin, first, done.final_events) {
            outbound.push(OutboundMigrationMessage {
                dest_node: done.target_node,
                payload: wire::encode(&events)?,
            });
        }
        if let Some(log) = &done.final_log {
            outbound.push(name_log(daemon_origin, done.target_node, log)?);
        }
        outbound.push(OutboundMigrationMessage {
            dest_node: done.orchestrator_node,
            payload: wire::encode(&MigrationMessage::CleanupComplete {
                daemon_origin,
                final_through: Some(done.final_through),
                held: done.held,
            })?,
        });
        Ok(())
    }

    /// Move on the migrations that have stopped: end those that cannot finish
    /// and repeat what others wait for (see
    /// [`MigrationOrchestrator::check_progress`]). Returns the messages to
    /// send. The node calls this on its heartbeat.
    pub fn check_progress(&self, failed: &dyn Fn(u64) -> bool) -> Vec<OutboundMigrationMessage> {
        for daemon_origin in self.source_handler.abandon_orphans(failed) {
            tracing::warn!(
                origin = format!("{daemon_origin:#x}"),
                "migration given up: its orchestrator failed; the daemon goes on here",
            );
        }
        self.source_handler.forget_handovers(HANDED_OVER_TTL);
        let statuses = self.source_handler.sweep_handovers();
        let statuses: Vec<_> = statuses
            .into_iter()
            .filter_map(|it| self.tell(it))
            .collect();
        self.sweep_chunks(KEEP_FOR_RETRY);
        for daemon_origin in self.target_handler.abandon_orphans(ORPHAN_AGE) {
            tracing::warn!(
                origin = format!("{daemon_origin:#x}"),
                "restored copy dropped: nothing more was heard of its migration",
            );
        }
        let mut to_send = Vec::new();
        for check in self.orchestrator.check_progress(failed) {
            match check {
                MigrationCheck::Repeat { dest_node, message } => {
                    to_send.push((dest_node, message));
                }
                MigrationCheck::Failed {
                    daemon_origin,
                    reason,
                    tell,
                } => {
                    tracing::warn!(
                        origin = format!("{daemon_origin:#x}"),
                        reason = %reason,
                        "migration stopped",
                    );
                    // Before the record goes: a waiter takes "no record and
                    // no reason" for success.
                    if let Some(callback) = &self.failure_callback {
                        callback(daemon_origin, reason.clone());
                    }
                    if tell.contains(&self.local_node_id) {
                        let _ = self.target_handler.abort(daemon_origin);
                        self.reassemblers.remove(&daemon_origin);
                        self.orchestrator
                            .large_moves()
                            .forget_incoming(daemon_origin, None);
                    }
                    let aborted = self
                        .orchestrator
                        .abort_migration_with_reason(daemon_origin, reason);
                    if let Ok(message) = aborted {
                        let remote = tell.into_iter().filter(|node| *node != self.local_node_id);
                        to_send.extend(remote.map(|node| (node, message.clone())));
                    }
                }
            }
        }
        to_send
            .into_iter()
            .filter_map(|(dest_node, message)| {
                let payload = wire::encode(&message)
                    .inspect_err(|e| tracing::warn!(error = %e, "migration message not sent"))
                    .ok()?;
                Some(OutboundMigrationMessage { dest_node, payload })
            })
            .chain(statuses)
            .collect()
    }

    /// Delete the chunks of large daemons that have moved, and of moves that
    /// failed `keep` ago.
    fn sweep_chunks(&self, keep: Duration) {
        let large = self.orchestrator.large_moves();
        let source = &self.source_handler;
        large.sweep_outgoing(
            |origin| match source.is_migrating(origin) {
                true => Move::Moving,
                false if source.has_handed_over(origin) => Move::Done,
                false => Move::Failed,
            },
            keep,
        );
        let target = &self.target_handler;
        large.sweep_incoming(
            |origin| match target.is_migrating(origin) {
                true => Move::Moving,
                // The last word about it, which `abort` takes back.
                false if target.orchestrator_node(origin).is_some() => Move::Done,
                false => Move::Failed,
            },
            keep,
        );
    }

    /// Target side: drain the remaining events, go live, and acknowledge
    /// to the recorded orchestrator.
    ///
    /// Retry-safe: `activate()` is idempotent once the migration has been
    /// completed, and the ack is routed to the recorded orchestrator BEFORE
    /// `complete()` moves the state to the idempotency index. If the ack
    /// packet is lost, a retried ActivateTarget finds the completed record,
    /// returns the same replayed_seq, and re-sends the ack, so the
    /// orchestrator can't get wedged waiting for a completion that already
    /// happened.
    fn activate_and_ack(
        &self,
        daemon_origin: u64,
        outbound: &mut Vec<OutboundMigrationMessage>,
    ) -> Result<(), MigrationError> {
        // A runtime that has been shut down has dropped its daemons. The source
        // must not let go of its copy for one of those.
        let runs = self.is_ready() && self.orchestrator.daemon_registry().contains(daemon_origin);
        if self.target_handler.is_migrating(daemon_origin) && !runs {
            return Err(MigrationError::DaemonNotFound(daemon_origin));
        }
        let held = self.target_handler.held_copy(daemon_origin);
        self.target_handler.activate(daemon_origin)?;
        // Everything the source did is applied, so the ledger is final.
        let changed = self
            .target_handler
            .take_changed_subscriptions(daemon_origin);
        if let Some(callback) = self
            .subscriptions_changed_callback
            .as_ref()
            .filter(|_| !changed.is_empty())
        {
            callback(daemon_origin, changed);
        }
        // `complete()` is idempotent: a retried ActivateTarget after a lost
        // ack re-runs `activate()` (idempotent) and `complete()` (no-op once
        // Complete).
        let _ = self.target_handler.complete(daemon_origin);
        // This node has the daemon now, and an older frozen copy is worthless.
        self.source_handler.handovers().release(daemon_origin, None);
        if let Some((held, source_node)) = held {
            // The first time. The source lets go of its frozen copy on this. The
            // orchestrator hears of the end after that, so that the daemon can
            // move on at once ([`Handovers::may_move_on`]). If the source does
            // not answer, the orchestrator asks again and is told then.
            let handovers = self.source_handler.handovers();
            let orchestrator = self.target_handler.orchestrator_node(daemon_origin);
            // A source that orchestrates hears both, one after the other.
            let later = held.settle && orchestrator != Some(source_node);
            handovers.arrived(daemon_origin, source_node, held, later);
            let live = HandoverStatus::Live;
            outbound.extend(self.tell((source_node, daemon_origin, held.handover, live)));
            if later {
                return Ok(());
            }
        }
        self.source_handler.handovers().acknowledged(daemon_origin);
        outbound.extend(self.acknowledge(daemon_origin)?);
        Ok(())
    }

    /// Target side: tell the orchestrator that a daemon is live here, if it is.
    fn acknowledge(
        &self,
        daemon_origin: u64,
    ) -> Result<Option<OutboundMigrationMessage>, MigrationError> {
        let target = &self.target_handler;
        let Some((dest_node, replayed_seq)) = target.completed(daemon_origin) else {
            return Ok(None);
        };
        let ack = MigrationMessage::ActivateAck {
            daemon_origin,
            replayed_seq,
        };
        Ok(Some(OutboundMigrationMessage {
            dest_node,
            payload: wire::encode(&ack)?,
        }))
    }

    /// Whether this node takes a snapshot of `daemon_origin` from the migration
    /// that `orchestrator_node` drives, decided before any of it is kept.
    /// `shape` is its `seq_through` and number of chunks.
    fn admit_snapshot(
        &self,
        daemon_origin: u64,
        shape: (u64, u32),
        proof: Option<&SnapshotProof>,
        orchestrator_node: u64,
    ) -> Result<(), crate::adapter::net::compute::MigrationFailureReason> {
        let refused = refused::<()>;
        let named = || {
            self.target_handler
                .factories()
                .expected_orchestrator(daemon_origin)
                == Some(orchestrator_node)
                || self
                    .orchestrator_policy
                    .permits(orchestrator_node, self.local_node_id)
        };
        match proof {
            Some(proof) => {
                // Not again for each chunk.
                let checked = self.reassemblers.get(&daemon_origin).is_some_and(|known| {
                    let known = known.lock();
                    known.proof.as_ref() == Some(proof)
                        && (known.from_node == orchestrator_node
                            || orchestrator_node == self.local_node_id)
                });
                let (through, chunks) = shape;
                let local = self.local_node_id;
                if !checked {
                    match proof.check(daemon_origin, through, chunks, local, orchestrator_node) {
                        ProofCheck::Invalid => {
                            return refused(
                                "the daemon has not signed this snapshot for this migration",
                            );
                        }
                        ProofCheck::Undated if !named() => {
                            return refused(
                                "the snapshot does not say when the daemon signed it, because \
                                 the source or the orchestrator runs an older version. This \
                                 target takes it only from an orchestrator that its own \
                                 migration policy names",
                            );
                        }
                        ProofCheck::SignedAt(at) => check_age(at)?,
                        ProofCheck::Undated => {}
                    }
                }
            }
            None => {
                if !named() {
                    return refused(
                        "the snapshot is not signed by the daemon, because the source runs an \
                         older version or without the daemon's private key. This target takes \
                         it only from an orchestrator that its own migration policy names",
                    );
                }
            }
        }
        // No source cuts one into more parts than this.
        let parts = MAX_SNAPSHOT_SIZE.div_ceil(MAX_SNAPSHOT_CHUNK_SIZE);
        if shape.1 as usize > parts {
            return refused("the snapshot is larger than 64 MiB");
        }
        self.admit_daemon(daemon_origin, proof.map(SnapshotId::of_proven).as_ref())
    }

    /// The part of [`Self::admit_snapshot`] that does not depend on how the
    /// snapshot comes.
    fn admit_daemon(
        &self,
        daemon_origin: u64,
        id: Option<&SnapshotId>,
    ) -> Result<(), crate::adapter::net::compute::MigrationFailureReason> {
        use crate::adapter::net::compute::MigrationFailureReason as Reason;

        let factories = self.target_handler.factories();
        if self.target_handler.is_migrating(daemon_origin) {
            return Ok(());
        }
        if let Some(id) = id {
            let dir = self.orchestrator.large_moves().limits().chunk_dir;
            let new = self.restored.check(dir.as_deref(), daemon_origin, id);
            new.or_else(refused)?;
        }
        // Readiness first: a runtime that is still registering may not have
        // come to this daemon's factory yet. The source retries with backoff.
        if self
            .readiness_callback
            .as_ref()
            .is_some_and(|ready| !ready())
        {
            return Err(Reason::NotReady);
        }
        if !factories.contains(daemon_origin) {
            return Err(Reason::FactoryNotFound);
        }
        Ok(())
    }

    /// Feed a snapshot chunk into the target-side reassembler. When the
    /// full snapshot is assembled, resolve a factory for the daemon and
    /// call `restore_snapshot`, then emit `RestoreComplete` back to the
    /// source node (`from_node`).
    ///
    /// Returns `Ok(None)` while waiting for more chunks, `Ok(Some(outbound))`
    /// with the `RestoreComplete` (or a `MigrationFailed`) once restore has
    /// been attempted.
    fn restore_on_target(
        &self,
        daemon_origin: u64,
        chunk: SnapshotChunk,
        from_node: u64,
    ) -> Result<Option<Vec<OutboundMigrationMessage>>, MigrationError> {
        let SnapshotChunk {
            snapshot_bytes,
            seq_through,
            chunk_index,
            total_chunks,
            proof,
        } = chunk;
        // Nothing is kept for a sender that may not send it, or for a daemon
        // that is not expected. One answer says so, to the first chunk, and
        // leaves alone what others may be sending for the same daemon.
        let drives = self.orchestrator.is_migrating(daemon_origin);
        let orchestrator_node = if drives {
            self.local_node_id
        } else {
            from_node
        };
        let shape = (seq_through, total_chunks);
        if let Err(reason) =
            self.admit_snapshot(daemon_origin, shape, proof.as_ref(), orchestrator_node)
        {
            tracing::debug!(
                origin = format!("{daemon_origin:#x}"),
                from = format!("{from_node:#x}"),
                %reason,
                "snapshot refused",
            );
            // A late copy of a chunk whose daemon has gone live here.
            let arrived = self.target_handler.orchestrator_node(daemon_origin) == Some(from_node)
                && self.orchestrator.daemon_registry().contains(daemon_origin);
            if chunk_index > 0 || arrived {
                return Ok(None);
            }
            return Ok(Some(vec![OutboundMigrationMessage {
                dest_node: from_node,
                payload: wire::encode(&MigrationMessage::MigrationFailed {
                    daemon_origin,
                    reason,
                })?,
            }]));
        }
        // A reassembler sweeps itself only when it is fed, which one whose
        // sender gave up never is again: look at the others when a new one
        // starts.
        if !self.reassemblers.contains_key(&daemon_origin) {
            self.drop_stale_reassemblers(MAX_PENDING_REASSEMBLY_AGE);
        }
        let reassembler_entry = self.reassemblers.entry(daemon_origin).or_insert_with(|| {
            Mutex::new(Incoming {
                from_node,
                proof: proof.clone(),
                reassembler: SnapshotReassembler::new(),
            })
        });

        let assembled = {
            let mut incoming = reassembler_entry.lock();
            if (incoming.from_node, &incoming.proof) != (from_node, &proof) {
                // Another attempt: none of the chunks of the last one fit.
                *incoming = Incoming {
                    from_node,
                    proof: proof.clone(),
                    reassembler: SnapshotReassembler::new(),
                };
            }
            incoming
                .reassembler
                .feed(
                    daemon_origin,
                    snapshot_bytes,
                    seq_through,
                    chunk_index,
                    total_chunks,
                )
                .map_err(|e| {
                    MigrationError::StateFailed(format!("snapshot reassembly failed: {:?}", e))
                })?
        };
        drop(reassembler_entry); // release DashMap read lock

        let assembled_bytes = match assembled {
            Some(bytes) => bytes,
            None => return Ok(None), // still waiting for more chunks
        };

        // Drop the reassembler entry now that we've completed.
        self.reassemblers.remove(&daemon_origin);
        if proof
            .as_ref()
            .is_some_and(|proof| !proof.covers(&assembled_bytes))
        {
            return Ok(Some(self.fail_migration(
                daemon_origin,
                from_node,
                "the snapshot is not the one that the daemon signed",
            )?));
        }

        // Parse the snapshot. A parse failure is a hard migration failure.
        let snapshot = match StateSnapshot::from_bytes(&assembled_bytes) {
            Some(s) => s,
            None => {
                return Ok(Some(self.fail_migration(
                    daemon_origin,
                    from_node,
                    "failed to parse snapshot bytes on target",
                )?));
            }
        };

        let id = match &proof {
            Some(proof) => SnapshotId::of_proven(proof),
            None => SnapshotId {
                digest: *blake3::hash(&assembled_bytes).as_bytes(),
                signed_at_us: None,
            },
        };
        drop(assembled_bytes);
        self.restore_arrived(
            daemon_origin,
            Arrived {
                snapshot,
                restore: None,
                id,
                from_node,
                orchestrator_node,
            },
        )
    }

    /// Target side: a snapshot is to be fetched. Everything is checked before
    /// anything is reserved or asked for, and what somebody costs who cannot
    /// sign for the daemon is one signature check.
    fn expect_large(
        &self,
        daemon_origin: u64,
        snapshot: SnapshotRef,
        from_node: u64,
    ) -> Result<Vec<OutboundMigrationMessage>, MigrationError> {
        let drives = self.orchestrator.is_migrating(daemon_origin);
        let orchestrator_node = if drives {
            self.local_node_id
        } else {
            from_node
        };
        let id = SnapshotId::of_large(&snapshot);
        let check = snapshot.check(
            RefKind::Snapshot,
            daemon_origin,
            self.local_node_id,
            orchestrator_node,
        );
        let admitted = match check {
            ProofCheck::SignedAt(at) => {
                check_age(at).and_then(|()| self.admit_daemon(daemon_origin, Some(&id)))
            }
            _ => refused("the daemon has not signed this snapshot for this migration"),
        };
        let large = self.orchestrator.large_moves();
        let admitted = admitted.and_then(|()| {
            large
                .expect(
                    RefKind::Snapshot,
                    daemon_origin,
                    orchestrator_node,
                    snapshot,
                )
                .or_else(|why| refused(&why))
        });
        let reason = match admitted {
            Ok(Expected::New | Expected::Already) => return Ok(Vec::new()),
            Err(reason) => reason,
        };
        tracing::debug!(
            origin = format!("{daemon_origin:#x}"),
            from = format!("{from_node:#x}"),
            %reason,
            "large snapshot refused",
        );
        Ok(vec![OutboundMigrationMessage {
            dest_node: from_node,
            payload: wire::encode(&MigrationMessage::MigrationFailed {
                daemon_origin,
                reason,
            })?,
        }])
    }

    /// The file of the chunk with this hash, if it is part of a daemon on its
    /// way from here.
    #[cfg(feature = "dataforts")]
    pub(crate) fn moving_chunk(&self, hash: &[u8; 32]) -> Option<std::path::PathBuf> {
        let served = self.orchestrator.large_moves().served_chunk(hash);
        served.or_else(|| self.source_handler.final_log_chunk(hash))
    }

    /// Target side: the log of `order` has arrived, or could not be fetched.
    /// Replay it, and go live if that is what the daemon waits for.
    fn on_log_fetched(
        &self,
        order: &FetchOrder,
        fetched: Result<ChunkList, String>,
    ) -> Result<Vec<OutboundMigrationMessage>, MigrationError> {
        let mut outbound = Vec::new();
        let daemon_origin = order.daemon_origin;
        let replayed = fetched.and_then(|list| self.replay_log(order, &list.chunks));
        let large = self.orchestrator.large_moves();
        large.log_done(order, replayed.is_ok());
        if let Err(why) = replayed {
            tracing::warn!(
                origin = format!("{daemon_origin:#x}"),
                why,
                "the log of a move could not be replayed; it is tried again",
            );
            return Ok(outbound);
        }
        if self.target_handler.take_ready_activation(daemon_origin) {
            self.activate_and_ack(daemon_origin, &mut outbound)?;
        }
        Ok(outbound)
    }

    /// Replay a log a little at a time, as it may be larger than what is kept
    /// in memory. What an earlier attempt has replayed is passed over.
    ///
    /// Each chunk is authentic by itself: the daemon has signed the hash of the
    /// list, and the list has the hashes of the chunks.
    fn replay_log(&self, order: &FetchOrder, chunks: &[([u8; 32], u32)]) -> Result<(), String> {
        /// The most entries to hold at once.
        const BATCH: usize = 1024;
        /// And bytes of them, unless one alone has more. The target handler
        /// takes 64 MiB.
        const BATCH_BYTES: usize = 8 << 20;
        let daemon_origin = order.daemon_origin;
        let mut log = ChunkReader::new(&order.dir, &order.cipher, chunks);
        let mut first = order.snapshot.seq_through.saturating_add(1);
        let mut told = std::time::Instant::now();
        // Read, and left for the next batch.
        let mut left = None;
        loop {
            let mut batch = Vec::new();
            let mut bytes = 0;
            while batch.len() < BATCH {
                let entry = match left.take() {
                    Some(entry) => Some(entry),
                    None => read_entry(&mut log).map_err(|e| e.to_string())?,
                };
                let Some(entry) = entry else {
                    break;
                };
                bytes += entry.size();
                if bytes > BATCH_BYTES && !batch.is_empty() {
                    left = Some(entry);
                    break;
                }
                batch.push(entry);
            }
            if batch.is_empty() {
                return log
                    .finish(&order.snapshot.digest)
                    .map_err(|e| e.to_string());
            }
            let next = first.saturating_add(batch.len() as u64);
            let replayed = self
                .target_handler
                .replay_from(daemon_origin, first, batch)
                .map_err(|e| e.to_string())?;
            if replayed < next - 1 {
                return Err(format!("replayed to {replayed}, and not to {}", next - 1));
            }
            first = next;
            if told.elapsed() >= PROGRESS_INTERVAL {
                told = std::time::Instant::now();
                if order.orchestrator_node == self.local_node_id {
                    // A message would wait until this is over.
                    self.orchestrator.log_moved_on(daemon_origin);
                } else {
                    let large = self.orchestrator.large_moves();
                    large.tell(order.orchestrator_node, daemon_origin, first);
                }
            }
        }
    }

    /// Target side: all of `snapshot` is in its directory, in the chunks that
    /// its list says, or it could not be fetched.
    pub(crate) fn on_snapshot_fetched(
        &self,
        daemon_origin: u64,
        snapshot: &Arc<SnapshotRef>,
        fetched: Result<ChunkList, String>,
    ) -> Result<Vec<OutboundMigrationMessage>, MigrationError> {
        let large = self.orchestrator.large_moves();
        let Some(order) = large.expected(daemon_origin, snapshot) else {
            return Ok(Vec::new()); // given up meanwhile
        };
        if order.kind == RefKind::Log {
            return self.on_log_fetched(&order, fetched);
        }
        let orchestrator_node = order.orchestrator_node;
        let arrived = fetched.and_then(|list| {
            let snapshot = StateSnapshot::from_bytes(&list.head)
                .filter(|snapshot| {
                    snapshot.state.is_empty()
                        && snapshot.through_seq == order.snapshot.seq_through
                        && snapshot.entity_id == order.snapshot.entity_id
                })
                .ok_or("failed to parse the snapshot on the target")?;
            Ok((snapshot, list.chunks))
        });
        let (snapshot, chunks) = match arrived {
            Ok(arrived) => arrived,
            // Not `fail_migration`: a copy of the daemon that is here is from
            // another attempt, and this says nothing about it.
            Err(why) => {
                tracing::warn!(
                    origin = format!("{daemon_origin:#x}"),
                    why,
                    "large snapshot did not arrive",
                );
                large.forget_incoming(daemon_origin, None);
                let reason = crate::adapter::net::compute::MigrationFailureReason::StateFailed(why);
                return Ok(vec![OutboundMigrationMessage {
                    dest_node: orchestrator_node,
                    payload: wire::encode(&MigrationMessage::MigrationFailed {
                        daemon_origin,
                        reason,
                    })?,
                }]);
            }
        };
        // The daemon gets no byte that has not been checked with its chunk, and
        // is not registered unless all of them together are what was signed.
        let restore = |daemon: &mut dyn MeshDaemon| {
            let mut state = ChunkReader::new(&order.dir, &order.cipher, &chunks);
            daemon.restore_from(&mut state, order.snapshot.total_len)?;
            state
                .finish(&order.snapshot.digest)
                .map_err(|e| DaemonError::RestoreFailed(e.to_string()))
        };
        let arrived = Arrived {
            snapshot,
            restore: Some(Box::new(restore)),
            id: SnapshotId::of_large(&order.snapshot),
            from_node: if orchestrator_node == self.local_node_id {
                order.snapshot.source_node
            } else {
                orchestrator_node
            },
            orchestrator_node,
        };
        let answer = self.restore_arrived(daemon_origin, arrived);
        // Not before, as this keeps the chunks where they are.
        large.forget_incoming(daemon_origin, None);
        Ok(answer?.unwrap_or_default())
    }

    /// Restore the daemon from a snapshot that is all here.
    fn restore_arrived(
        &self,
        daemon_origin: u64,
        arrived: Arrived,
    ) -> Result<Option<Vec<OutboundMigrationMessage>>, MigrationError> {
        let Arrived {
            snapshot,
            id,
            from_node,
            orchestrator_node,
            restore,
        } = arrived;
        let seq_through = snapshot.through_seq;

        // Who drives the migration, and where the daemon comes from. This
        // node knows both if it is the orchestrator itself; the snapshot then
        // came straight from the source. Otherwise it came from the
        // orchestrator, who names the source once the daemon is restored.
        let source_node = self.orchestrator.source_node(daemon_origin);
        let source_node = source_node.unwrap_or(from_node);

        // If this very snapshot was restored here, the source is
        // retrying because our earlier `RestoreComplete` didn't make it
        // back. Don't touch the already-restored daemon; just re-emit
        // `RestoreComplete` so the orchestrator can advance. This also
        // means we DO NOT consume the factory on the retry — the factory
        // registration must survive until the migration is truly complete
        // (`ActivateAck`), not just until the first locally-successful
        // restore.
        //
        // Another snapshot is another attempt: the last one ended without
        // this node hearing of it, and its copy lacks what the daemon has
        // done since.
        let copy = self.target_handler.make_way(
            daemon_origin,
            &id,
            snapshot.through_seq,
            orchestrator_node,
        );
        if copy == RestoredCopy::Newer {
            tracing::debug!(
                origin = format!("{daemon_origin:#x}"),
                "late snapshot ignored: the copy here is ahead of it",
            );
            return Ok(None);
        }
        if copy != RestoredCopy::Same {
            let inputs = match self.target_handler.factories().construct(daemon_origin) {
                Some(i) => i,
                None => {
                    return Ok(Some(self.fail_migration_with_reason(
                        daemon_origin,
                        from_node,
                        crate::adapter::net::compute::MigrationFailureReason::FactoryNotFound,
                    )?));
                }
            };

            // Identity envelope: if the snapshot carries one and we
            // have the X25519 private key to unseal it, the envelope
            // supplies the real daemon keypair. Otherwise fall back
            // to whatever keypair the factory was registered with —
            // which, for public-identity migrations or pre-Stage-5b
            // callers, is either a placeholder or a manually-shared
            // keypair. A present-but-invalid envelope is a hard
            // failure, not a fallback — otherwise an attacker who
            // tampers with the envelope could downgrade identity
            // transport silently.
            let keypair = match self.resolve_restore_keypair(&snapshot, inputs.keypair.as_ref()) {
                Ok(kp) => kp,
                Err(e) => {
                    return Ok(Some(self.fail_migration(
                        daemon_origin,
                        from_node,
                        &format!("identity envelope open failed: {e}"),
                    )?));
                }
            };

            let daemon = inputs.daemon;
            let context = RestoreContext {
                daemon_origin,
                snapshot: &snapshot,
                source_node,
                orchestrator_node,
            };
            let target = &self.target_handler;
            let (new, config) = (move || daemon, inputs.config);
            let restored = match restore {
                Some(restore) => {
                    target.restore_snapshot_with(context, keypair, new, config, restore)
                }
                None => target.restore_snapshot(context, keypair, new, config),
            };
            if let Err(e) = restored {
                // Factory is still registered — next `SnapshotReady` for
                // this origin (e.g., from an orchestrator retry) can try
                // again. On successful completion (`complete()`), the
                // factory is auto-removed so a stale or replayed
                // SnapshotReady can't re-trigger restore against what is
                // already the authoritative copy.
                return Ok(Some(self.fail_migration(
                    daemon_origin,
                    from_node,
                    &format!("restore_snapshot failed: {:?}", e),
                )?));
            }

            self.target_handler.note_snapshot(daemon_origin, id);
            // Before the answer, on which the source may let its copy go. If
            // this node stops before it is written, nobody has been told of the
            // restore, and doing it again does no harm.
            let dir = self.orchestrator.large_moves().limits().chunk_dir;
            let noted = self.restored.note(dir.as_deref(), daemon_origin, &id);
            if let Err(why) = noted {
                return Ok(Some(self.fail_migration(
                    daemon_origin,
                    from_node,
                    &format!("the target cannot record that it restored the daemon: {why}"),
                )?));
            }

            // Fire the post-restore callback. The SDK-supplied hook
            // drives channel re-bind replay (Stage 3 of the channel
            // re-bind plan): walks the restored daemon's ledger and
            // spawns async `subscribe_channel` calls so publishers
            // start fanning out to the target before the source
            // tears down. Sync callback; the hook itself should
            // `tokio::spawn` the actual work.
            if let Some(cb) = &self.post_restore_callback {
                cb(daemon_origin);
            }
        }

        // Route `RestoreComplete` to the recorded orchestrator. Only the
        // orchestrator holds the migration record; sending to a relay
        // would stall the state machine. `from_node` is used as a
        // fallback when the target-side record has been lost (e.g. a
        // very late chunk after the migration record timed out).
        let reply = MigrationMessage::RestoreComplete {
            daemon_origin,
            restored_seq: seq_through,
        };
        let dest = self
            .target_handler
            .orchestrator_node(daemon_origin)
            .unwrap_or(from_node);
        Ok(Some(vec![OutboundMigrationMessage {
            dest_node: dest,
            payload: wire::encode(&reply)?,
        }]))
    }

    /// Source-side helper: if we have an identity-transport context
    /// and the target's X25519 pubkey is available, seal the
    /// daemon's keypair into the snapshot.
    ///
    /// Resolution:
    /// - **Prerequisite missing** (no context, target key not known,
    ///   or daemon keypair absent from the local registry): return
    ///   the snapshot unchanged. This is the legitimate public-
    ///   identity / NKpsk0-responder fallback — the target is
    ///   expected to have a pre-registered keypair.
    /// - **Prerequisites met, seal crypto succeeds**: return the
    ///   sealed snapshot.
    /// - **Prerequisites met, seal crypto fails**: fail the
    ///   migration. Silently downgrading to unsealed transport would
    ///   break the identity-transport guarantee the caller installed
    ///   `identity_context` to obtain — the target would restore
    ///   using whatever fallback keypair the factory registry carries
    ///   (possibly nothing, possibly a stale mismatch), and any later
    ///   signature the daemon produces on the target would be bound
    ///   to the wrong identity. The only honest response is to abort.
    fn maybe_seal_envelope(
        &self,
        snapshot: StateSnapshot,
        daemon_origin: u64,
        target_node: u64,
    ) -> Result<StateSnapshot, MigrationError> {
        let Some(ctx) = &self.identity_context else {
            return Ok(snapshot);
        };
        // Skip if the snapshot already carries an envelope (e.g. the
        // SDK pre-sealed at `start_migration` time for a local-source
        // case).
        if snapshot.identity_envelope.is_some() {
            return Ok(snapshot);
        }
        let Some(target_pub) = (ctx.peer_static_lookup)(target_node) else {
            return Ok(snapshot);
        };
        // Find the daemon's keypair in the local registry. The
        // orchestrator + source_handler + target_handler share one
        // registry, so whichever owns this daemon, we see it.
        let kp = match self
            .source_handler_registry_keypair(daemon_origin)
            .or_else(|| self.target_handler_registry_keypair(daemon_origin))
        {
            Some(kp) => kp,
            None => return Ok(snapshot),
        };
        snapshot
            .with_identity_envelope(&kp, target_pub)
            .map_err(|e| {
                MigrationError::StateFailed(format!(
                    "identity envelope seal failed for daemon {daemon_origin:#x}: {e}"
                ))
            })
    }

    /// Read-only keypair fetch from the shared daemon registry
    /// reachable via `source_handler`. `source_handler` and
    /// `target_handler` hold `Arc` clones of the same registry in
    /// typical wiring, so checking via source is sufficient; the
    /// `target_handler_registry_keypair` fallback exists for
    /// asymmetric setups where they diverge.
    fn source_handler_registry_keypair(&self, daemon_origin: u64) -> Option<EntityKeypair> {
        let _ = daemon_origin;
        // `MigrationSourceHandler` doesn't expose the registry
        // publicly, so reach through the orchestrator which shares
        // the same `Arc<DaemonRegistry>`.
        self.orchestrator
            .daemon_registry()
            .daemon_keypair(daemon_origin)
    }

    fn target_handler_registry_keypair(&self, daemon_origin: u64) -> Option<EntityKeypair> {
        // Parallel path — the target-side registry may in some
        // configurations be distinct. Today it's the same `Arc`, so
        // this returns the same value as the source path; kept as a
        // seam.
        self.orchestrator
            .daemon_registry()
            .daemon_keypair(daemon_origin)
    }

    /// Target-side helper: pick the keypair to hand to
    /// `restore_snapshot`. Resolution order:
    ///
    /// 1. If the snapshot carries an identity envelope AND we have
    ///    the X25519 private key to unseal it → use the envelope's
    ///    keypair. (Non-envelope cases fall through.)
    /// 2. Otherwise, if `fallback` was provided — the factory was
    ///    registered via `DaemonFactoryRegistry::register` with a
    ///    pre-provisioned keypair — use that.
    /// 3. If neither is available (placeholder registration +
    ///    no envelope in the snapshot), fail: a placeholder factory
    ///    expects the envelope to supply the keypair, and its
    ///    absence means the source skipped identity transport
    ///    without the target being prepared for that.
    ///
    /// Once an envelope is **present** on the snapshot, envelope
    /// transport is mandatory — the fallback keypair is NEVER used
    /// on that path. Present-but-invalid envelopes are terminal
    /// (propagating the envelope error rather than falling back
    /// prevents an attacker from downgrading identity transport by
    /// tampering with the envelope bytes), and a misbehaving
    /// `unseal_snapshot` that returns `Ok(None)` despite an
    /// envelope being present is treated as a terminal error for
    /// the same reason: silently falling through to the
    /// pre-provisioned keypair would defeat the identity-transport
    /// guarantee callers installed the context to obtain.
    fn resolve_restore_keypair(
        &self,
        snapshot: &StateSnapshot,
        fallback: Option<&EntityKeypair>,
    ) -> Result<EntityKeypair, String> {
        if let (Some(ctx), Some(_)) = (&self.identity_context, &snapshot.identity_envelope) {
            // The private key stays inside the closure owned by
            // `ctx.unseal_snapshot` — the dispatcher never sees it.
            //
            // Both `Ok(None)` and `Err` terminate resolution. The
            // envelope has been attached to the snapshot, so we've
            // already committed to envelope transport; falling back
            // to the pre-provisioned keypair here would silently
            // downgrade a migration the caller asked to carry
            // identity. A conforming `unseal_snapshot` returns
            // `Ok(Some(_))` or `Err(_)` when handed a snapshot with
            // a present envelope — `Ok(None)` indicates a broken
            // unsealer and must not mask the breakage.
            return match (ctx.unseal_snapshot)(snapshot) {
                Ok(Some(kp)) => Ok(kp),
                Ok(None) => Err("identity envelope present on snapshot but \
                     `unseal_snapshot` returned Ok(None) — refusing to \
                     fall back to the pre-provisioned keypair; a \
                     present envelope mandates envelope-sourced \
                     identity transport"
                    .to_string()),
                Err(e) => Err(format!("{e}")),
            };
        }
        fallback.cloned().ok_or_else(|| {
            "placeholder factory registered but snapshot has no \
             identity envelope (and no local fallback keypair available)"
                .to_string()
        })
    }

    /// Build a `MigrationFailed` outbound message and clean up local state.
    /// Convenience wrapper that wraps `reason` in
    /// [`MigrationFailureReason::StateFailed`] for generic failures;
    /// callers that need a specific reason code (e.g. `NotReady`,
    /// `FactoryNotFound`) should use
    /// [`Self::fail_migration_with_reason`].
    fn fail_migration(
        &self,
        daemon_origin: u64,
        from_node: u64,
        reason: &str,
    ) -> Result<Vec<OutboundMigrationMessage>, MigrationError> {
        self.fail_migration_with_reason(
            daemon_origin,
            from_node,
            crate::adapter::net::compute::MigrationFailureReason::StateFailed(reason.to_string()),
        )
    }

    /// Build a `MigrationFailed` outbound message with a structured
    /// reason. Clean-up is the same as [`Self::fail_migration`]: the
    /// reassembler entry + target-handler state are dropped so a
    /// retry from the source can start fresh (unless the reason is
    /// `FactoryNotFound` — a retry won't find what isn't there).
    fn fail_migration_with_reason(
        &self,
        daemon_origin: u64,
        from_node: u64,
        reason: crate::adapter::net::compute::MigrationFailureReason,
    ) -> Result<Vec<OutboundMigrationMessage>, MigrationError> {
        tracing::warn!(
            daemon_origin = format!("{:#x}", daemon_origin),
            reason = %reason,
            "migration failed on target",
        );
        self.reassemblers.remove(&daemon_origin);
        let _ = self.target_handler.abort(daemon_origin);
        let msg = MigrationMessage::MigrationFailed {
            daemon_origin,
            reason,
        };
        Ok(vec![OutboundMigrationMessage {
            dest_node: from_node,
            payload: wire::encode(&msg)?,
        }])
    }

    /// Get a reference to the orchestrator.
    pub fn orchestrator(&self) -> &Arc<MigrationOrchestrator> {
        &self.orchestrator
    }

    /// Get a reference to the source handler.
    pub fn source_handler(&self) -> &Arc<MigrationSourceHandler> {
        &self.source_handler
    }

    /// Get a reference to the target handler.
    pub fn target_handler(&self) -> &Arc<MigrationTargetHandler> {
        &self.target_handler
    }
}

impl std::fmt::Debug for MigrationSubprotocolHandler {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MigrationSubprotocolHandler")
            .field("local_node_id", &format!("{:#x}", self.local_node_id))
            .finish()
    }
}

/// Refuse a message that did not come from the one node that sends its type.
///
/// `expected` is `None` when this node has no record of the migration; the
/// handlers then find nothing to act on.
fn require_peer(
    daemon_origin: u64,
    from: u64,
    expected: Option<u64>,
) -> Result<(), MigrationError> {
    match expected {
        Some(expected) if expected != from => Err(MigrationError::WrongPeer {
            daemon_origin,
            from,
            expected,
        }),
        _ => Ok(()),
    }
}

/// The position of the first of `count` events that end at `through`.
fn first_position(through: Option<u64>, count: usize) -> u64 {
    let next = through.unwrap_or(0).saturating_add(1);
    next.saturating_sub(count as u64)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::adapter::net::behavior::capability::CapabilityFilter;
    #[cfg(feature = "dataforts")]
    use crate::adapter::net::compute::large_moves::MigrationNode;
    #[cfg(feature = "dataforts")]
    use crate::adapter::net::compute::large_snapshot::ChunkCipher;
    use crate::adapter::net::compute::orchestrator::wire;
    use crate::adapter::net::compute::{
        DaemonError, DaemonFactoryRegistry, DaemonHost, DaemonHostConfig, DaemonRegistry,
        MeshDaemon, MigrationOrchestrator, MigrationSourceHandler, MigrationTargetHandler,
    };
    use crate::adapter::net::identity::EntityKeypair;
    use crate::adapter::net::state::causal::{CausalEvent, CausalLink};
    use bytes::Bytes;

    /// Regression (Cubic-AI P1: leaking Noise static private key):
    /// `MigrationIdentityContext` previously exposed
    /// `pub local_x25519_priv: [u8; 32]`, which meant any SDK caller
    /// holding a context (or calling the now-removed
    /// `MeshNode::static_x25519_priv`) could copy the node's
    /// long-term identity key out.
    ///
    /// The fix moves the key into an `unseal_snapshot` closure owned
    /// by the context, with the raw bytes never reachable as a
    /// readable field. This test pins the struct's size so a
    /// blind re-add of a `[u8; 32]` or similar secret-bearing field
    /// trips the canary.
    ///
    /// Two `Arc<dyn Fn ...>` are fat pointers — two `usize`s each —
    /// so the context is `4 * size_of::<usize>()`. If someone adds a
    /// 32-byte key field, size jumps to that + 32 and this assertion
    /// fails. Not a true API-surface guard (PR review is the real
    /// guard) but an honest canary for the specific regression.
    #[test]
    fn migration_identity_context_has_no_plaintext_secret_field_regression() {
        use std::mem::size_of;
        let fat_ptr = 2 * size_of::<usize>();
        assert_eq!(
            size_of::<MigrationIdentityContext>(),
            2 * fat_ptr,
            "MigrationIdentityContext must stay two Arc<dyn Fn ...> and \
             nothing else — a size change means a new field was added, \
             most likely re-exposing the Noise static private key the \
             way `local_x25519_priv: [u8; 32]` used to.",
        );
    }

    struct TestDaemon {
        value: u64,
    }

    impl MeshDaemon for TestDaemon {
        fn name(&self) -> &str {
            "test"
        }
        fn requirements(&self) -> CapabilityFilter {
            CapabilityFilter::default()
        }
        fn process(&mut self, event: &CausalEvent) -> Result<Vec<Bytes>, DaemonError> {
            self.value += 1;
            Ok(if &event.payload[..] == b"answer" {
                vec![Bytes::from_static(b"answered")]
            } else {
                vec![]
            })
        }
        fn snapshot(&self) -> Option<Bytes> {
            Some(Bytes::from(self.value.to_le_bytes().to_vec()))
        }
        fn restore(&mut self, state: Bytes) -> Result<(), DaemonError> {
            self.value = u64::from_le_bytes(state[..8].try_into().unwrap());
            Ok(())
        }
    }

    fn setup() -> (MigrationSubprotocolHandler, Arc<DaemonRegistry>, u64) {
        let reg = Arc::new(DaemonRegistry::new());
        let kp = EntityKeypair::generate();
        let origin = kp.origin_hash();
        let host = DaemonHost::new(
            Box::new(TestDaemon { value: 100 }),
            kp,
            DaemonHostConfig::default(),
        );
        reg.register(host).unwrap();

        let orch = Arc::new(MigrationOrchestrator::new(reg.clone(), 0x1111));
        let source = Arc::new(MigrationSourceHandler::new(reg.clone()));
        let target = Arc::new(MigrationTargetHandler::new(reg.clone()));

        let handler = MigrationSubprotocolHandler::new(orch, source, target, 0x1111);
        (handler, reg, origin)
    }

    /// An abandoned inbound migration does not pin its chunks for ever.
    #[test]
    fn a_stale_reassembler_is_dropped_and_a_live_one_kept() {
        let (handler, _reg, _origin) = setup();
        let factories = handler.target_handler().factories();
        let chunk = |origin: u64| {
            let new = || Box::new(TestDaemon { value: 0 }) as Box<dyn MeshDaemon>;
            factories
                .register_placeholder(origin, DaemonHostConfig::default(), new)
                .unwrap();
            assert!(factories.bind_expected_orchestrator(origin, 0x2222));
            let first_of_two = SnapshotChunk {
                snapshot_bytes: vec![0; 64],
                seq_through: 5,
                chunk_index: 0,
                total_chunks: 2,
                proof: None,
            };
            let answer = handler.restore_on_target(origin, first_of_two, 0x2222);
            answer.unwrap()
        };
        assert!(chunk(1).is_none());
        std::thread::sleep(Duration::from_millis(60));
        assert!(chunk(2).is_none());
        assert_eq!(handler.reassemblers.len(), 2, "neither is old yet");

        handler.drop_stale_reassemblers(Duration::from_millis(50));
        assert!(!handler.reassemblers.contains_key(&1));
        assert!(handler.reassemblers.contains_key(&2));
    }

    /// Three nodes' handlers with a network between them that loses what it
    /// is told to. No clock but `tick`.
    struct Net {
        nodes: std::collections::BTreeMap<u64, (MigrationSubprotocolHandler, Arc<DaemonRegistry>)>,
        orchestrator: u64,
        failures: Arc<Mutex<Vec<crate::adapter::net::compute::MigrationFailureReason>>>,
        origin: u64,
        keypair: EntityKeypair,
        /// Where `TARGET` keeps what it has restored.
        records: Option<Arc<tempfile::TempDir>>,
        /// Whether to lose the message, given its type and the sender.
        lose: Box<dyn FnMut(u8, u64) -> bool>,
        /// The target is of a version that does not say it can replay.
        old_target: bool,
        /// Messages of this type come from a version that knows no
        /// `event_parts`.
        no_parts: Option<u8>,
        /// The source is of a version that does not sign snapshots.
        old_source: Option<usize>,
        /// Before each message, its receiver gets these from an outsider, and
        /// the message itself.
        forged: Vec<MigrationMessage>,
        dead: Vec<u64>,
        /// The channels a node was asked to join early, and by whom.
        asked: Arc<Mutex<Vec<(u64, SubscriptionBinding)>>>,
        /// Set if every snapshot counts as large.
        #[cfg(feature = "dataforts")]
        large: Option<LargeNet>,
    }

    /// The directories of the nodes, and what they have been told to fetch.
    #[cfg(feature = "dataforts")]
    struct LargeNet {
        dir: tempfile::TempDir,
        wanted: Arc<Mutex<Vec<FetchOrder>>>,
    }

    /// A node that has a session with every other, and leaves the fetching to
    /// [`Net::deliver`].
    #[cfg(feature = "dataforts")]
    struct NodeInNet {
        id: u64,
        wanted: Arc<Mutex<Vec<FetchOrder>>>,
    }

    #[cfg(feature = "dataforts")]
    impl NodeInNet {
        fn private(id: u64) -> x25519_dalek::StaticSecret {
            x25519_dalek::StaticSecret::from([id as u8; 32])
        }
    }

    #[cfg(feature = "dataforts")]
    impl MigrationNode for NodeInNet {
        fn announced_snapshot_limit(&self, _: u64) -> Option<u64> {
            Some(1 << 30)
        }
        fn announced_log_limit(&self, _: u64) -> Option<u64> {
            Some(1 << 30)
        }
        fn knows_snapshot_refs(&self, _: u64) -> bool {
            true
        }
        fn static_key_of(&self, peer: u64) -> Option<[u8; 32]> {
            let private = Self::private(peer);
            Some(*x25519_dalek::PublicKey::from(&private).as_bytes())
        }
        fn has_session(&self, _: u64) -> bool {
            true
        }
        fn open_key(&self, snapshot: &SnapshotRef) -> Option<ChunkCipher> {
            snapshot.open_key(&Self::private(self.id))
        }
        fn fetch(&self, order: FetchOrder) {
            self.wanted.lock().push(order);
        }
        fn send(&self, _: u64, _: Vec<u8>) {}
    }

    const SOURCE: u64 = 0x1111;
    const TARGET: u64 = 0x2222;

    impl Net {
        /// A daemon on `SOURCE` that `TARGET` can restore, its migration
        /// driven from `orchestrator`.
        fn new(orchestrator: u64, lose: impl FnMut(u8, u64) -> bool + 'static) -> Self {
            let keypair = EntityKeypair::generate();
            let origin = keypair.origin_hash();
            let failures = Arc::new(Mutex::new(Vec::new()));
            let asked = Arc::new(Mutex::new(Vec::new()));
            let mut nodes = std::collections::BTreeMap::new();
            for id in [SOURCE, TARGET, orchestrator] {
                let node = Self::node(id, orchestrator, &keypair, &failures, &asked);
                nodes.entry(id).or_insert(node);
            }
            Self {
                nodes,
                orchestrator,
                failures,
                origin,
                keypair,
                records: None,
                lose: Box::new(lose),
                old_target: false,
                no_parts: None,
                old_source: None,
                forged: Vec::new(),
                dead: Vec::new(),
                asked,
                #[cfg(feature = "dataforts")]
                large: None,
            }
        }

        /// A node as it is when it starts.
        fn node(
            id: u64,
            orchestrator: u64,
            keypair: &EntityKeypair,
            failures: &Arc<Mutex<Vec<crate::adapter::net::compute::MigrationFailureReason>>>,
            asked: &Arc<Mutex<Vec<(u64, SubscriptionBinding)>>>,
        ) -> (MigrationSubprotocolHandler, Arc<DaemonRegistry>) {
            let reg = Arc::new(DaemonRegistry::new());
            let factories = DaemonFactoryRegistry::empty();
            if id == SOURCE {
                let host = DaemonHost::new(
                    Box::new(TestDaemon { value: 100 }),
                    keypair.clone(),
                    DaemonHostConfig::default(),
                );
                reg.register(host).unwrap();
            } else if id == TARGET {
                factories
                    .register(keypair.clone(), DaemonHostConfig::default(), || {
                        Box::new(TestDaemon { value: 0 })
                    })
                    .unwrap();
            }
            let source = Arc::new(MigrationSourceHandler::new(reg.clone()));
            let orch = MigrationOrchestrator::new(reg.clone(), id);
            let orch = Arc::new(orch.with_source_handler(source.clone()));
            let target = MigrationTargetHandler::new_with_factories(reg.clone(), factories);
            let seen = failures.clone();
            let asks = asked.clone();
            // Only the source has to name the orchestrator.
            let orchestrator_policy = if id == SOURCE {
                MigrationOrchestratorPolicy::allowlist([orchestrator])
            } else {
                MigrationOrchestratorPolicy::LocalOnly
            };
            let hooks = MigrationHandlerHooks {
                failure: Some(Arc::new(move |_, reason| seen.lock().push(reason))),
                join_channel: Some(Arc::new(move |_, by, sub| asks.lock().push((by, sub)))),
                orchestrator_policy,
                ..Default::default()
            };
            let handler =
                MigrationSubprotocolHandler::with_hooks(orch, source, Arc::new(target), id, hooks);
            (handler, reg)
        }

        /// Have `TARGET` keep its records in `dir`.
        fn keep_records(&mut self, dir: Option<Arc<tempfile::TempDir>>) {
            if let Some(dir) = &dir {
                let limits = crate::adapter::net::compute::MigrationLimits::new();
                let limits = limits.with_chunk_dir(dir.path());
                let moves = self.orchestrator(TARGET).large_moves();
                moves.set_limits(limits).unwrap();
            }
            self.records = dir;
        }

        /// Lose all that a node has in memory. It expects the daemon again.
        fn restart(&mut self, id: u64) {
            let node = Self::node(
                id,
                self.orchestrator,
                &self.keypair,
                &self.failures,
                &self.asked,
            );
            self.nodes.insert(id, node);
            self.keep_records(self.records.clone());
            #[cfg(feature = "dataforts")]
            if let Some(large) = &self.large {
                self.make_large(id, large);
            }
        }

        /// [`Self::new`], with every snapshot sent as a large one is.
        #[cfg(feature = "dataforts")]
        fn large(orchestrator: u64, lose: impl FnMut(u8, u64) -> bool + 'static) -> Self {
            let mut net = Self::new(orchestrator, lose);
            let large = LargeNet {
                dir: tempfile::tempdir().unwrap(),
                wanted: Arc::default(),
            };
            for id in net.nodes.keys() {
                net.make_large(*id, &large);
            }
            net.large = Some(large);
            net
        }

        #[cfg(feature = "dataforts")]
        fn make_large(&self, id: u64, large: &LargeNet) {
            let moves = self.orchestrator(id).large_moves();
            let limits = crate::adapter::net::compute::MigrationLimits::new()
                .with_max_snapshot_bytes(1 << 30)
                .with_max_log_bytes(1 << 30)
                .with_chunk_dir(large.dir.path().join(id.to_string()));
            moves.set_limits(limits).unwrap();
            moves
                .large_from
                .store(1, std::sync::atomic::Ordering::Relaxed);
            moves.attach(Arc::new(NodeInNet {
                id,
                wanted: Arc::clone(&large.wanted),
            }));
        }

        /// Fetch what `TARGET` has been told to, if both nodes are up.
        #[cfg(feature = "dataforts")]
        fn fetch(&self) -> Vec<OutboundMigrationMessage> {
            let mut answers = Vec::new();
            let Some(large) = &self.large else {
                return answers;
            };
            let wanted = std::mem::take(&mut *large.wanted.lock());
            for order in wanted {
                if [SOURCE, TARGET].iter().any(|id| self.dead.contains(id)) {
                    continue;
                }
                let source = &self.nodes[&SOURCE].0;
                let get = |hash: &[u8; 32]| {
                    let chunk = std::fs::read(source.moving_chunk(hash).unwrap()).unwrap();
                    order.store(hash, &chunk).unwrap();
                    chunk
                };
                let list = get(&order.snapshot.list_hash);
                let list = order.snapshot.read_list(&order.cipher, &list).unwrap();
                for (hash, _) in &list.chunks {
                    get(hash);
                }
                let target = &self.nodes[&TARGET].0;
                let fetched = target.on_snapshot_fetched(self.origin, &order.snapshot, Ok(list));
                answers.extend(fetched.unwrap());
            }
            answers
        }

        /// The directories of moves that are left, once every live node has
        /// been told not to keep any.
        #[cfg(feature = "dataforts")]
        fn chunks_left(&self) -> Vec<std::path::PathBuf> {
            let dir = self.large.as_ref().unwrap().dir.path();
            let mut left = Vec::new();
            for (id, (handler, _)) in &self.nodes {
                if self.dead.contains(id) {
                    continue;
                }
                handler.sweep_chunks(Duration::ZERO);
                handler.sweep_chunks(Duration::ZERO);
                for kind in ["out", "in"] {
                    let moves = std::fs::read_dir(dir.join(id.to_string()).join(kind));
                    let moves = moves.into_iter().flatten();
                    left.extend(moves.map(|entry| entry.unwrap().path()));
                }
            }
            left
        }

        fn orchestrator(&self, id: u64) -> &Arc<MigrationOrchestrator> {
            self.nodes[&id].0.orchestrator()
        }

        fn start(&mut self, orchestrator: u64) {
            let first = self
                .orchestrator(orchestrator)
                .start_migration(self.origin, SOURCE, TARGET)
                .unwrap();
            let to = if orchestrator == SOURCE {
                TARGET
            } else {
                SOURCE
            };
            let first = first.iter().map(|message| OutboundMigrationMessage {
                dest_node: to,
                payload: wire::encode(message).unwrap(),
            });
            let first: Vec<_> = first.collect();
            self.deliver(orchestrator, first);
        }

        fn deliver(&mut self, from: u64, messages: Vec<OutboundMigrationMessage>) {
            let mut queue: std::collections::VecDeque<_> =
                messages.into_iter().map(|m| (from, m)).collect();
            while let Some((from, mut message)) = queue.pop_front() {
                let to = message.dest_node;
                if self.old_target && message.payload[0] == wire::MSG_REPLAY_COMPLETE {
                    message.payload.truncate(1 + 8 + 8 + 32);
                }
                if self.no_parts == Some(message.payload[0]) {
                    *message.payload.last_mut().unwrap() &= 3;
                }
                let cut = self.old_source.filter(|_| from == SOURCE);
                if let (Some(cut), wire::MSG_SNAPSHOT_READY) = (cut, message.payload[0]) {
                    let signed = message.payload.len();
                    message.payload.truncate(signed - cut);
                }
                let remote = from != to;
                let gone = self.dead.contains(&from) || self.dead.contains(&to);
                if gone || (remote && (self.lose)(message.payload[0], from)) {
                    continue;
                }
                let copied = (!self.forged.is_empty()).then(|| message.payload.clone());
                let forged = self.forged.iter().map(|m| wire::encode(m).unwrap());
                for forged in forged.chain(copied) {
                    let drives = self.orchestrator(to).is_migrating(self.origin);
                    let answers = self.nodes[&to].0.handle_message(&forged, 0x6666);
                    // The migration may well recover from these; refused they
                    // must be all the same.
                    let for_the_orchestrator = [
                        wire::MSG_RESTORE_COMPLETE,
                        wire::MSG_REPLAY_COMPLETE,
                        wire::MSG_CLEANUP_COMPLETE,
                        wire::MSG_ACTIVATE_ACK,
                    ];
                    if drives && for_the_orchestrator.contains(&forged[0]) {
                        assert!(matches!(answers, Err(MigrationError::WrongPeer { .. })));
                    }
                    for answer in answers.unwrap_or_default() {
                        if answer.dest_node == 0x6666 {
                            assert_ne!(answer.payload[0], wire::MSG_BUFFERED_EVENTS);
                        } else {
                            queue.push_back((to, answer));
                        }
                    }
                }
                let answers = self.nodes[&to].0.handle_message(&message.payload, from);
                for answer in answers.unwrap_or_default() {
                    queue.push_back((to, answer));
                }
                #[cfg(feature = "dataforts")]
                queue.extend(self.fetch().into_iter().map(|answer| (TARGET, answer)));
            }
        }

        /// What a heartbeat does on each node.
        fn tick(&mut self) {
            let ids: Vec<u64> = self.nodes.keys().copied().collect();
            let dead = self.dead.clone();
            for id in ids.into_iter().filter(|id| !dead.contains(id)) {
                let out = self.nodes[&id].0.check_progress(&|n| dead.contains(&n));
                self.deliver(id, out);
            }
        }

        /// Where the daemon is and not merely being restored.
        fn live_on(&self) -> Vec<u64> {
            let live = |id: &&u64| {
                let (handler, reg) = &self.nodes[*id];
                reg.contains(self.origin) && !handler.target_handler().is_migrating(self.origin)
            };
            self.nodes.keys().filter(live).copied().collect()
        }

        fn run_until_over(&mut self, orchestrator: u64) {
            for _ in 0..200 {
                if !self.orchestrator(orchestrator).is_migrating(self.origin) {
                    return;
                }
                std::thread::sleep(Duration::from_millis(10));
                self.tick();
            }
            panic!("the migration neither finishes nor fails");
        }
    }

    const ALL_TYPES: std::ops::RangeInclusive<u8> =
        wire::MSG_TAKE_SNAPSHOT..=wire::MSG_SUBSCRIPTION_CHANGED;

    /// Lose each message type once, then always. Whatever is lost, the
    /// migration ends, and the daemon is live in exactly one place unless the
    /// caller is told that this is not known. Before, every row but the first
    /// waited for ever.
    #[test]
    fn a_migration_that_loses_a_message_still_ends() {
        for orchestrator in [SOURCE, TARGET, 0x3333] {
            for lost in ALL_TYPES.chain([wire::MSG_HANDOVER_STATUS]) {
                for times in [1, usize::MAX] {
                    let case = format!("from {orchestrator:#x}, type {lost} lost {times} times");
                    let mut left = times;
                    let mut net = Net::new(orchestrator, move |kind, _| {
                        let lose = kind == lost && left > 0;
                        left -= usize::from(lose);
                        lose
                    });
                    net.start(orchestrator);
                    let timeout = Duration::from_millis(150);
                    net.orchestrator(orchestrator)
                        .set_progress_timeout(net.origin, timeout);
                    net.run_until_over(orchestrator);

                    use crate::adapter::net::compute::MigrationFailureReason as Reason;
                    let failures = net.failures.lock().clone();
                    let live = net.live_on();
                    match failures.first() {
                        None => assert_eq!(live, [TARGET], "{case}"),
                        Some(Reason::OutcomeUnknown(_)) => {
                            assert_eq!(times, usize::MAX, "{case}");
                            assert!(live.len() <= 1, "{case}: {live:?}");
                        }
                        Some(_) => assert_eq!(live, [SOURCE], "{case}: {failures:?}"),
                    }
                    // One loss from the handover on is made good. (The first
                    // `BufferedEvents` is the empty one before it.)
                    let after = lost >= wire::MSG_CUTOVER_NOTIFY;
                    if after && lost != wire::MSG_BUFFERED_EVENTS && times == 1 {
                        assert_eq!(failures, [], "{case}");
                    }
                }
            }
        }
    }

    /// An event of one of several senders, each of which counts its own.
    fn event(from: u64) -> CausalEvent {
        CausalEvent {
            link: CausalLink {
                sequence: 40,
                ..CausalLink::genesis(from, 0)
            },
            payload: Bytes::from_static(b"event"),
            received_at: 0,
        }
    }

    fn value(net: &Net, on: u64) -> u64 {
        let snapshot = net.nodes[&on].1.snapshot(net.origin).unwrap().unwrap();
        u64::from_le_bytes(snapshot.state[..8].try_into().unwrap())
    }

    /// An admitted peer that has no part in a migration forges every message
    /// of one, to each participant at every step, and changes nothing. Nor
    /// does it by sending on what the participants say themselves.
    ///
    /// The target holds the daemon's key already, so a snapshot of the daemon
    /// in any state is one that it could restore.
    #[test]
    fn an_outsider_cannot_take_part_in_a_migration() {
        use crate::adapter::net::compute::MigrationFailureReason;
        let channel = |name| crate::adapter::net::channel::ChannelName::new(name).unwrap();
        for orchestrator in [SOURCE, TARGET, 0x3333] {
            let mut net = Net::new(orchestrator, |_, _| false);
            let daemon_origin = net.origin;
            let source = net.nodes[&SOURCE].1.clone();
            let mut sent = false;
            net.lose = Box::new(move |kind, _| {
                if kind == wire::MSG_SNAPSHOT_READY && !std::mem::replace(&mut sent, true) {
                    source.deliver(daemon_origin, &event(0xA)).unwrap();
                }
                false
            });
            let binding = SubscriptionBinding {
                publisher: 0x6666,
                channel: channel("forged"),
                token_bytes: None,
            };
            let change = SubscriptionChange {
                binding,
                held: true,
            };
            let snapshot = net.nodes[&SOURCE].1.snapshot(daemon_origin);
            let mut snapshot = snapshot.unwrap().unwrap();
            snapshot.state = Bytes::copy_from_slice(&999u64.to_le_bytes());
            let of_its_own = signed_chunks(&snapshot, 1, &EntityKeypair::generate(), 0x6666);
            let unsigned = |chunk_index, total_chunks| MigrationMessage::SnapshotReady {
                daemon_origin,
                snapshot_bytes: snapshot.to_bytes(),
                seq_through: 0,
                chunk_index,
                total_chunks,
                proof: None,
            };
            net.forged = vec![
                MigrationMessage::TakeSnapshot {
                    daemon_origin,
                    target_node: 0x6666,
                },
                unsigned(0, 1),
                unsigned(0, 2),
                of_its_own[0].clone(),
                MigrationMessage::RestoreComplete {
                    daemon_origin,
                    restored_seq: 0,
                },
                MigrationMessage::ReplayComplete {
                    daemon_origin,
                    replayed_seq: 0,
                    target_head: CausalLink::genesis(daemon_origin, 0),
                    replays: true,
                    joins: true,
                    event_parts: true,
                    reports: true,
                },
                MigrationMessage::CutoverNotify {
                    daemon_origin,
                    target_node: 0x6666,
                    replays: true,
                    joins: true,
                    event_parts: true,
                    reports: true,
                },
                MigrationMessage::CleanupComplete {
                    daemon_origin,
                    final_through: None,
                    held: None,
                },
                MigrationMessage::MigrationFailed {
                    daemon_origin,
                    reason: MigrationFailureReason::StateFailed("forged".into()),
                },
                MigrationMessage::BufferedEvents {
                    daemon_origin,
                    events: vec![],
                    first: None,
                    source: Some(0x6666),
                },
                MigrationMessage::BufferedEvents {
                    daemon_origin,
                    events: vec![event(0xB), event(0xB), event(0xB)],
                    first: Some(1),
                    source: None,
                },
                MigrationMessage::SubscriptionChanged {
                    daemon_origin,
                    position: 1,
                    change: change.clone(),
                },
                MigrationMessage::JoinChannel {
                    daemon_origin,
                    change: change.clone(),
                },
                MigrationMessage::ChannelJoined {
                    daemon_origin,
                    change,
                },
                MigrationMessage::ActivateTarget {
                    daemon_origin,
                    final_through: None,
                    held: None,
                },
                MigrationMessage::ActivateAck {
                    daemon_origin,
                    replayed_seq: 0,
                },
            ];
            net.start(orchestrator);
            net.run_until_over(orchestrator);
            let case = format!("from {orchestrator:#x}");
            assert_eq!(*net.failures.lock(), [], "{case}");
            assert_eq!(net.live_on(), [TARGET], "{case}");
            assert_eq!(value(&net, TARGET), 101, "{case}: the real event only");
            let host = |host: &DaemonHost| host.subscription_count();
            let subscriptions = net.nodes[&TARGET].1.with_host(daemon_origin, host);
            assert_eq!(subscriptions.unwrap(), 0, "{case}: no forged subscription");
            assert!(net.asked.lock().is_empty(), "{case}: nor a forged join");
        }
    }

    /// `snapshot` in `parts` chunks, signed by `keypair` for `TARGET`.
    fn signed_chunks(
        snapshot: &StateSnapshot,
        parts: usize,
        keypair: &EntityKeypair,
        orchestrator: u64,
    ) -> Vec<MigrationMessage> {
        let bytes = snapshot.to_bytes();
        let chunks = bytes.chunks(bytes.len().div_ceil(parts));
        let mut chunks: Vec<_> = chunks
            .enumerate()
            .map(|(i, chunk)| MigrationMessage::SnapshotReady {
                daemon_origin: snapshot.entity_id.origin_hash(),
                snapshot_bytes: chunk.to_vec(),
                seq_through: snapshot.through_seq,
                chunk_index: i as u32,
                total_chunks: parts as u32,
                proof: None,
            })
            .collect();
        SnapshotProof::sign(&mut chunks, keypair, TARGET, orchestrator).unwrap();
        chunks
    }

    /// An older source does not sign, or does not say when, and its daemon
    /// stays with it unless the target has named the orchestrator itself.
    #[test]
    fn an_undated_snapshot_needs_an_orchestrator_the_target_has_named() {
        const DATE: usize = SnapshotProof::SIZE - SnapshotProof::UNDATED_SIZE;
        let sources = [
            (SnapshotProof::SIZE, "not signed by the daemon"),
            (DATE, "does not say when"),
        ];
        for (named, (cut, answer)) in [false, true]
            .into_iter()
            .flat_map(|named| sources.map(|source| (named, source)))
        {
            let mut net = Net::new(0x3333, |_, _| false);
            net.old_source = Some(cut);
            if named {
                let target = net.nodes[&TARGET].0.target_handler();
                let factories = target.factories();
                assert!(factories.bind_expected_orchestrator(net.origin, 0x3333));
            }
            net.start(0x3333);
            net.run_until_over(0x3333);
            let failures = net.failures.lock();
            if named {
                assert_eq!((net.live_on(), &failures[..]), (vec![TARGET], &[][..]));
            } else {
                assert_eq!(net.live_on(), [SOURCE]);
                let why = failures[0].to_string();
                assert!(why.contains(answer), "{why}");
            }
        }
    }

    /// Nothing is kept of a snapshot before it is known to be welcome, and
    /// one node's word does not disturb what another is sending.
    #[test]
    fn a_target_keeps_only_chunks_it_may_take() {
        let keypair = EntityKeypair::generate();
        let daemon = DaemonHost::new(
            Box::new(TestDaemon { value: 1 }),
            keypair.clone(),
            DaemonHostConfig::default(),
        );
        let snapshot = |value: u64| {
            let mut snapshot = daemon.take_snapshot().unwrap();
            snapshot.state = Bytes::copy_from_slice(&value.to_le_bytes());
            snapshot
        };
        let net = Net::new(0x3333, |_, _| false);
        let (target, daemons) = &net.nodes[&TARGET];
        let send = |message: &MigrationMessage, from| {
            let answers = target.handle_message(&wire::encode(message).unwrap(), from);
            let answers = answers.unwrap().into_iter();
            answers
                .map(|answer| (answer.dest_node, wire::decode(&answer.payload).unwrap()))
                .collect::<Vec<_>>()
        };
        let genuine = signed_chunks(&snapshot(7), 2, &keypair, 0x3333);

        // Signed, but this node does not expect the daemon.
        match &send(&genuine[0], 0x3333)[..] {
            [(0x3333, MigrationMessage::MigrationFailed { reason, .. })] => {
                assert_eq!(
                    reason.to_string(),
                    "no factory registered on target for this daemon"
                );
            }
            other => panic!("{other:?}"),
        }
        assert!(target.reassemblers.is_empty());

        let factories = target.target_handler().factories();
        let new = || Box::new(TestDaemon { value: 0 }) as Box<dyn MeshDaemon>;
        factories
            .register(keypair.clone(), DaemonHostConfig::default(), new)
            .unwrap();
        // The end of an earlier attempt of the same orchestrator. The daemon
        // had other state then, at the same sequence.
        let earlier = signed_chunks(&snapshot(6), 2, &keypair, 0x3333);
        assert!(send(&earlier[1], 0x3333).is_empty());
        assert!(send(&genuine[0], 0x3333).is_empty());
        assert_eq!(target.reassemblers.len(), 1);

        // Others sending the same, and their own, are told no, once.
        let forged = signed_chunks(&snapshot(666), 2, &EntityKeypair::generate(), 0x6666);
        for chunks in [&genuine, &forged] {
            let answers = send(&chunks[0], 0x6666);
            assert!(
                matches!(
                    answers[..],
                    [(0x6666, MigrationMessage::MigrationFailed { .. })]
                ),
                "{answers:?}"
            );
            assert!(send(&chunks[1], 0x6666).is_empty());
        }
        let failed = MigrationMessage::MigrationFailed {
            daemon_origin: keypair.origin_hash(),
            reason: crate::adapter::net::compute::MigrationFailureReason::NotReady,
        };
        send(&failed, 0x6666);

        let answers = send(&genuine[1], 0x3333);
        assert!(
            matches!(
                answers[..],
                [(0x3333, MigrationMessage::RestoreComplete { .. })]
            ),
            "{answers:?}"
        );
        let restored = daemons.snapshot(keypair.origin_hash()).unwrap().unwrap();
        assert_eq!(restored.state[..], 7u64.to_le_bytes());
    }

    /// Whoever delivered a snapshot once cannot do it again, even where the
    /// target expects the daemon once more.
    #[test]
    fn a_snapshot_is_taken_once_and_only_while_it_is_new() {
        let keypair = EntityKeypair::generate();
        let origin = keypair.origin_hash();
        let daemon = DaemonHost::new(
            Box::new(TestDaemon { value: 1 }),
            keypair.clone(),
            DaemonHostConfig::default(),
        );
        let net = Net::new(0x3333, |_, _| false);
        let (target, daemons) = &net.nodes[&TARGET];
        let expect = || {
            let new = || Box::new(TestDaemon { value: 0 }) as Box<dyn MeshDaemon>;
            let factories = target.target_handler().factories();
            factories
                .register(keypair.clone(), DaemonHostConfig::default(), new)
                .unwrap();
        };
        let signed_at = |at| {
            let mut chunks = signed_chunks(&daemon.take_snapshot().unwrap(), 1, &keypair, 0x3333);
            SnapshotProof::sign_at(&mut chunks, &keypair, TARGET, 0x3333, at).unwrap();
            wire::encode(&chunks[0]).unwrap()
        };
        let send = |message: &[u8]| {
            let answers = target.handle_message(message, 0x3333).unwrap();
            match wire::decode(&answers[0].payload).unwrap() {
                MigrationMessage::RestoreComplete { .. } => None,
                MigrationMessage::MigrationFailed { reason, .. } => Some(reason.to_string()),
                other => panic!("{other:?}"),
            }
        };
        expect();
        let age = MAX_SNAPSHOT_AGE.as_micros() as u64;
        let minute = 60_000_000;
        for at in [now_us() - age - minute, now_us() + age + minute] {
            let why = send(&signed_at(at)).expect("refused");
            assert!(why.contains("clocks of the two nodes differ"), "{why}");
        }

        let good = signed_at(now_us() - age + minute);
        assert_eq!(send(&good), None);
        assert_eq!(send(&good), None, "the first answer was lost");

        // The daemon moves on, and later this node expects it again.
        target.target_handler().complete(origin).unwrap();
        daemons.unregister(origin).unwrap();
        expect();
        let why = send(&good).expect("refused");
        assert!(why.contains("restored here before"), "{why}");
        assert!(!daemons.contains(origin));
        assert_eq!(send(&signed_at(now_us())), None);
    }

    /// What the source sends for a move that it drives itself.
    fn first_messages(net: &Net) -> Vec<OutboundMigrationMessage> {
        let source = net.orchestrator(SOURCE);
        let messages = source.start_migration(net.origin, SOURCE, TARGET);
        let messages = messages.unwrap().into_iter();
        messages
            .map(|message| OutboundMigrationMessage {
                dest_node: TARGET,
                payload: wire::encode(&message).unwrap(),
            })
            .collect()
    }

    fn copies(messages: &[OutboundMigrationMessage]) -> Vec<OutboundMigrationMessage> {
        let copy = |message: &OutboundMigrationMessage| OutboundMigrationMessage {
            dest_node: message.dest_node,
            payload: message.payload.clone(),
        };
        messages.iter().map(copy).collect()
    }

    /// A target that restarts, and expects the daemon again, does not restore
    /// the snapshot that it had restored before: that would be an old copy of a
    /// daemon that has moved on, or that still runs at its source. A new
    /// snapshot is welcome.
    #[test]
    fn a_restarted_target_knows_what_it_has_restored() {
        #[cfg_attr(not(feature = "dataforts"), allow(unused_mut))]
        let mut nets: Vec<Net> = (0..2)
            .map(|_| {
                let mut net = Net::new(SOURCE, |_, _| false);
                net.keep_records(Some(Arc::new(tempfile::tempdir().unwrap())));
                net
            })
            .collect();
        #[cfg(feature = "dataforts")]
        nets.extend((0..2).map(|_| Net::large(SOURCE, |_, _| false)));
        for (i, mut net) in nets.into_iter().enumerate() {
            // Whether the target restarts before the daemon has moved.
            let early = i % 2 == 1;
            if early {
                net.lose = Box::new(|kind, _| kind == wire::MSG_RESTORE_COMPLETE);
            }
            let first = first_messages(&net);
            net.deliver(SOURCE, copies(&first));
            net.lose = Box::new(|_, _| false);
            assert!(net.nodes[&TARGET].1.contains(net.origin));
            assert_eq!(net.live_on(), [if early { SOURCE } else { TARGET }]);

            net.restart(TARGET);
            assert!(!net.nodes[&TARGET].1.contains(net.origin));
            net.deliver(SOURCE, first);
            assert!(!net.nodes[&TARGET].1.contains(net.origin), "case {i}");
            // Nor does a late message bring anything to life.
            let activate = MigrationMessage::ActivateTarget {
                daemon_origin: net.origin,
                final_through: None,
                held: None,
            };
            let activate = OutboundMigrationMessage {
                dest_node: TARGET,
                payload: wire::encode(&activate).unwrap(),
            };
            net.deliver(SOURCE, vec![activate]);
            if !early {
                assert_eq!(net.live_on(), [] as [u64; 0]);
                continue;
            }
            // The move has ended, and the daemon has stayed. It can move now.
            assert_eq!(net.live_on(), [SOURCE]);
            let why = net.failures.lock().pop().unwrap().to_string();
            assert!(why.contains("restored here before"), "{why}");
            assert!(!net.orchestrator(SOURCE).is_migrating(net.origin));
            let again = first_messages(&net);
            net.deliver(SOURCE, again);
            assert_eq!(net.live_on(), [TARGET], "case {i}");
            assert_eq!(value(&net, TARGET), 100);
        }
    }

    /// If the record cannot be written, the daemon stays where it is.
    #[test]
    fn a_target_that_cannot_record_a_restore_does_not_do_it() {
        let dir = tempfile::NamedTempFile::new().unwrap();
        let mut net = Net::new(0x3333, |_, _| false);
        let large = net.orchestrator(TARGET).large_moves();
        let limits = crate::adapter::net::compute::MigrationLimits::new();
        // A file, where nothing can be put.
        large.set_limits(limits.with_chunk_dir(dir.path())).unwrap();
        net.start(0x3333);
        net.run_until_over(0x3333);
        assert_eq!(net.live_on(), [SOURCE]);
        assert!(!net.nodes[&TARGET].1.contains(net.origin));
        assert_eq!(value(&net, SOURCE), 100);
        let failures = net.failures.lock();
        let why = failures.first().expect("it has failed").to_string();
        assert!(why.contains("cannot"), "{why}");
    }

    /// The orchestrator passes the chunks on and cannot change them.
    #[test]
    fn a_snapshot_changed_on_the_way_is_not_restored() {
        let keypair = EntityKeypair::generate();
        let daemon = DaemonHost::new(
            Box::new(TestDaemon { value: 1 }),
            keypair.clone(),
            DaemonHostConfig::default(),
        );
        let net = Net::new(0x3333, |_, _| false);
        let (target, daemons) = &net.nodes[&TARGET];
        let factories = target.target_handler().factories();
        let new = || Box::new(TestDaemon { value: 0 }) as Box<dyn MeshDaemon>;
        factories
            .register(keypair.clone(), DaemonHostConfig::default(), new)
            .unwrap();
        let snapshot = daemon.take_snapshot().unwrap();
        let mut chunks = signed_chunks(&snapshot, 1, &keypair, 0x3333);
        let mut changed = snapshot;
        changed.state = Bytes::copy_from_slice(&666u64.to_le_bytes());
        if let MigrationMessage::SnapshotReady { snapshot_bytes, .. } = &mut chunks[0] {
            *snapshot_bytes = changed.to_bytes();
        }
        let message = wire::encode(&chunks[0]).unwrap();
        let answers = target.handle_message(&message, 0x3333).unwrap();
        assert!(matches!(
            wire::decode(&answers[0].payload),
            Ok(MigrationMessage::MigrationFailed { .. })
        ));
        assert!(!daemons.contains(keypair.origin_hash()));
    }

    /// A target that cannot replay events takes over a daemon that had none,
    /// and leaves one that did at its source, events included.
    #[test]
    fn an_old_target_does_not_lose_events() {
        for events in [0, 3] {
            let mut net = Net::new(0x3333, |_, _| false);
            net.old_target = true;
            let (origin, source) = (net.origin, net.nodes[&SOURCE].1.clone());
            let mut left = events;
            net.lose = Box::new(move |kind, _| {
                if kind == wire::MSG_RESTORE_COMPLETE {
                    for _ in 0..std::mem::take(&mut left) {
                        source.deliver(origin, &event(0xA)).unwrap();
                    }
                }
                false
            });
            net.start(0x3333);
            net.run_until_over(0x3333);
            let failures = net.failures.lock().clone();
            if events == 0 {
                assert_eq!((net.live_on(), failures), (vec![TARGET], vec![]));
            } else {
                assert_eq!(net.live_on(), [SOURCE]);
                assert_eq!(value(&net, SOURCE), 103);
                let why = failures[0].to_string();
                assert!(
                    why.contains("3 events or subscription changes arrived"),
                    "{why}"
                );
            }
        }
    }

    /// An event of one large size, from a sender that has sent `sequence` - 1.
    fn large_event(sequence: u64, len: usize) -> CausalEvent {
        CausalEvent {
            link: CausalLink {
                sequence,
                ..CausalLink::genesis(0xA, 0)
            },
            payload: vec![sequence as u8; len].into(),
            received_at: 0,
        }
    }

    /// Deliver to the daemon at its source, just before it is told to
    /// stop, a small event, a large one and another small one.
    fn send_a_large_event(net: &mut Net, len: usize) {
        let (origin, mut sent) = (net.origin, false);
        let source = net.nodes[&SOURCE].1.clone();
        let mut inner = std::mem::replace(&mut net.lose, Box::new(|_, _| false));
        net.lose = Box::new(move |kind, from| {
            if kind == wire::MSG_CUTOVER_NOTIFY && !std::mem::replace(&mut sent, true) {
                for (sequence, len) in [(1, 5), (2, len), (3, 5)] {
                    source.deliver(origin, &large_event(sequence, len)).unwrap();
                }
            }
            inner(kind, from)
        });
    }

    /// Whichever parts of a large event are lost, once or always, the target
    /// goes live with every event, once, or the caller hears that it did not.
    #[test]
    fn a_large_event_that_loses_parts_is_replayed_once() {
        use crate::adapter::net::compute::MigrationFailureReason as Reason;
        for orchestrator in [0x3333, TARGET] {
            for (skip, times) in [(0, 0), (0, 1), (1, 3), (4, 1), (2, usize::MAX)] {
                let case = format!("from {orchestrator:#x}, {times} parts lost after {skip}");
                let (mut skip, mut left) = (skip, times);
                let mut net = Net::new(orchestrator, move |kind, _| {
                    if kind != wire::MSG_EVENT_PART || left == 0 {
                        return false;
                    }
                    let lose = skip == 0;
                    skip -= usize::from(!lose);
                    left -= usize::from(lose);
                    lose
                });
                send_a_large_event(&mut net, 5 * wire::MAX_BUFFERED_EVENT_PAYLOAD - 1);
                net.start(orchestrator);
                net.orchestrator(orchestrator)
                    .set_progress_timeout(net.origin, Duration::from_millis(1500));
                net.run_until_over(orchestrator);
                let failures = net.failures.lock().clone();
                match failures.first() {
                    None => {
                        assert_eq!(net.live_on(), [TARGET], "{case}");
                        assert_eq!(value(&net, TARGET), 103, "{case}");
                    }
                    // The target gets no further, so the source takes it back.
                    Some(Reason::StateFailed(_)) => {
                        assert_eq!(times, usize::MAX, "{case}");
                        assert_eq!(net.live_on(), [SOURCE], "{case}");
                        assert_eq!(value(&net, SOURCE), 103, "{case}");
                        assert!(!net.nodes[&TARGET].1.contains(net.origin), "{case}");
                    }
                    Some(why) => panic!("{case}: {why}"),
                }
            }
        }
    }

    /// If the target or the orchestrator does not know events in parts, the
    /// daemon stays at its source with all it has processed, as it always did.
    #[test]
    fn an_older_node_does_not_get_events_in_parts() {
        let older = [wire::MSG_REPLAY_COMPLETE, wire::MSG_CUTOVER_NOTIFY];
        for (older, len) in older.into_iter().flat_map(|it| [(it, 7000), (it, 7001)]) {
            let mut net = Net::new(0x3333, |kind, _| {
                assert_ne!(kind, wire::MSG_EVENT_PART);
                false
            });
            net.no_parts = Some(older);
            send_a_large_event(&mut net, len);
            net.start(0x3333);
            net.run_until_over(0x3333);
            let failures = net.failures.lock().clone();
            if len == 7000 {
                assert_eq!((net.live_on(), failures), (vec![TARGET], vec![]));
                continue;
            }
            assert_eq!(net.live_on(), [SOURCE]);
            assert_eq!(value(&net, SOURCE), 103);
            let why = failures[0].to_string();
            assert!(why.contains("at most 7000 can be sent on"), "{why}");
            let deliver = net.nodes[&SOURCE].1.deliver(net.origin, &event(0xB));
            deliver.expect("it goes on");
        }
    }

    /// A log on disk may have more of large events than a target holds at once.
    #[cfg(feature = "dataforts")]
    #[test]
    fn a_log_with_large_events_is_replayed_a_little_at_a_time() {
        let mut net = Net::large(0x3333, |_, _| false);
        send_a_large_event(&mut net, 33 << 20);
        let (origin, mut sent) = (net.origin, false);
        let source = net.nodes[&SOURCE].1.clone();
        let mut inner = std::mem::replace(&mut net.lose, Box::new(|_, _| false));
        net.lose = Box::new(move |kind, from| {
            let lose = inner(kind, from);
            if kind == wire::MSG_RESTORE_COMPLETE && !std::mem::replace(&mut sent, true) {
                source.deliver(origin, &large_event(4, 33 << 20)).unwrap();
            }
            lose
        });
        net.start(0x3333);
        net.run_until_over(0x3333);
        assert_eq!(*net.failures.lock(), []);
        assert_eq!(net.live_on(), [TARGET]);
        assert_eq!(value(&net, TARGET), 104);
    }

    /// The message types of a large move.
    #[cfg(feature = "dataforts")]
    const LARGE_TYPES: [u8; 10] = [
        wire::MSG_TAKE_SNAPSHOT,
        wire::MSG_SNAPSHOT_BY_REF,
        wire::MSG_RESTORE_COMPLETE,
        wire::MSG_REPLAY_COMPLETE,
        wire::MSG_CUTOVER_NOTIFY,
        wire::MSG_CLEANUP_COMPLETE,
        wire::MSG_FAILED,
        wire::MSG_BUFFERED_EVENTS,
        wire::MSG_ACTIVATE_TARGET,
        wire::MSG_ACTIVATE_ACK,
    ];

    /// A large move is as safe as a small one when messages are lost, and
    /// leaves nothing on disk.
    #[cfg(feature = "dataforts")]
    #[test]
    fn a_large_move_that_loses_a_message_still_ends() {
        use crate::adapter::net::compute::MigrationFailureReason as Reason;
        for orchestrator in [SOURCE, TARGET, 0x3333] {
            for lost in LARGE_TYPES {
                for times in [1, usize::MAX] {
                    let case = format!("from {orchestrator:#x}, type {lost} lost {times} times");
                    let mut left = times;
                    let mut net = Net::large(orchestrator, move |kind, _| {
                        assert_ne!(kind, wire::MSG_SNAPSHOT_READY);
                        let lose = kind == lost && left > 0;
                        left -= usize::from(lose);
                        lose
                    });
                    net.start(orchestrator);
                    net.orchestrator(orchestrator)
                        .set_progress_timeout(net.origin, Duration::from_millis(150));
                    net.run_until_over(orchestrator);
                    let failures = net.failures.lock().clone();
                    let live = net.live_on();
                    match failures.first() {
                        None => {
                            assert_eq!(live, [TARGET], "{case}");
                            assert_eq!(value(&net, TARGET), 100, "{case}");
                        }
                        Some(Reason::OutcomeUnknown(_)) => {
                            assert_eq!(times, usize::MAX, "{case}");
                            assert!(live.len() <= 1, "{case}: {live:?}");
                            continue; // a restored copy may still need its own
                        }
                        Some(_) => assert_eq!(live, [SOURCE], "{case}: {failures:?}"),
                    }
                    // A target that has not heard of the end keeps its copy,
                    // and what it came from, until that is dropped.
                    let target = net.nodes[&TARGET].0.target_handler();
                    target.abandon_orphans(Duration::ZERO);
                    let _ = net.nodes[&SOURCE].0.source_handler().abort(net.origin);
                    let large = net.orchestrator(TARGET).large_moves();
                    large.forget_incoming(net.origin, None);
                    assert_eq!(net.chunks_left(), [] as [std::path::PathBuf; 0], "{case}");
                }
            }
        }
    }

    /// So is one whose log is large: whichever message is lost, once or always,
    /// the target goes live with every entry or not at all.
    #[cfg(feature = "dataforts")]
    #[test]
    fn a_large_log_that_loses_a_message_is_replayed_once() {
        use crate::adapter::net::compute::MigrationFailureReason as Reason;
        let lossy = LARGE_TYPES.into_iter().chain([wire::MSG_LOG_BY_REF, 0xFF]);
        for (lost, times) in lossy.flat_map(|lost| [1, usize::MAX].map(|times| (lost, times))) {
            let case = format!("type {lost} lost {times} times");
            let named = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let mut net = Net::large(0x3333, |_, _| false);
            let (origin, mut sent, mut left) = (net.origin, false, times);
            let (source, count) = (net.nodes[&SOURCE].1.clone(), named.clone());
            net.lose = Box::new(move |kind, from| {
                if kind == wire::MSG_RESTORE_COMPLETE && !std::mem::replace(&mut sent, true) {
                    for from in 0..3000 {
                        source.deliver(origin, &event(from)).unwrap();
                    }
                    let name = crate::adapter::net::channel::ChannelName::new("taken").unwrap();
                    let taken = |host: &DaemonHost| host.record_subscription(0xA, name, None);
                    source.with_host(origin, taken).unwrap();
                }
                // Three thousand events would be some messages of their own.
                assert!(kind != wire::MSG_BUFFERED_EVENTS || from != SOURCE);
                let named = kind == wire::MSG_LOG_BY_REF;
                count.fetch_add(usize::from(named), std::sync::atomic::Ordering::Relaxed);
                let lose = kind == lost && left > 0;
                left -= usize::from(lose);
                lose
            });
            net.start(0x3333);
            net.orchestrator(0x3333)
                .set_progress_timeout(origin, Duration::from_millis(1500));
            net.run_until_over(0x3333);
            let failures = net.failures.lock().clone();
            let live = net.live_on();
            match failures.first() {
                None => {
                    assert_eq!(live, [TARGET], "{case}");
                    assert_eq!(value(&net, TARGET), 100 + 3000, "{case}");
                    let ledger = net.nodes[&TARGET]
                        .1
                        .with_host(origin, |host| host.bindings_snapshot());
                    assert_eq!(ledger.unwrap().subscriptions.len(), 1, "{case}");
                    assert!(named.load(std::sync::atomic::Ordering::Relaxed) > 0);
                    let source = net.nodes[&SOURCE].0.source_handler();
                    source.forget_handovers(Duration::ZERO);
                    assert!(net.chunks_left().is_empty(), "{case}");
                }
                Some(Reason::OutcomeUnknown(_)) => {
                    assert_eq!(times, usize::MAX, "{case}");
                    assert!(live.len() <= 1, "{case}: {live:?}");
                }
                Some(_) => assert_eq!(live, [SOURCE], "{case}: {failures:?}"),
            }
        }
    }

    /// Nobody but the source names a log, and only one that the daemon has
    /// signed for this move.
    #[cfg(feature = "dataforts")]
    #[test]
    fn a_target_fetches_only_the_log_of_its_source() {
        let mut net = Net::large(0x3333, |_, _| false);
        let (origin, source) = (net.origin, net.nodes[&SOURCE].1.clone());
        // The log itself does not arrive.
        net.lose = Box::new(move |kind, _| {
            if kind == wire::MSG_RESTORE_COMPLETE {
                source.deliver(origin, &event(1)).unwrap();
            }
            kind == wire::MSG_LOG_BY_REF
        });
        net.start(0x3333);
        let done = net.nodes[&SOURCE].0.source_handler().handed_over(origin);
        let signed = done.unwrap().final_log.unwrap().signed.clone();
        let target = &net.nodes[&TARGET].0;
        let send = |signed: &SnapshotRef, from| {
            let message = MigrationMessage::LogByRef {
                daemon_origin: origin,
                log: Box::new(signed.clone()),
            };
            target.handle_message(&wire::encode(&message).unwrap(), from)
        };
        let wanted = || net.large.as_ref().unwrap().wanted.lock().len();
        let mut changed = signed.clone();
        changed.seq_through += 1;
        assert!(send(&signed, 0x6666).is_err(), "not the source");
        assert!(send(&changed, SOURCE).is_err(), "not what was signed");
        assert_eq!(wanted(), 0);
        send(&signed, SOURCE).unwrap();
        send(&signed, SOURCE).unwrap();
        assert_eq!(wanted(), 1, "once");
        // From here on the copy may be the only one, so it stays.
        let handler = target.target_handler();
        assert!(handler.abandon_orphans(Duration::ZERO).is_empty());
    }

    /// Either node dies at any message of a large move: never two daemons, and
    /// the daemon stays where it was if the source is up and had not let go.
    #[cfg(feature = "dataforts")]
    #[test]
    fn a_large_move_survives_the_death_of_either_node() {
        use std::sync::atomic::{AtomicBool, Ordering};
        for dead in [SOURCE, TARGET] {
            for at in LARGE_TYPES {
                let case = format!("{dead:#x} dies at message type {at}");
                let died = Arc::new(AtomicBool::new(false));
                let flag = died.clone();
                let mut net = Net::large(0x3333, move |kind, _| {
                    let now = flag.load(Ordering::Relaxed) || kind == at;
                    flag.store(now, Ordering::Relaxed);
                    now
                });
                net.start(0x3333);
                if !died.load(Ordering::Relaxed) {
                    continue; // not a message of an undisturbed migration
                }
                let orchestrator = net.orchestrator(0x3333).clone();
                orchestrator.set_progress_timeout(net.origin, Duration::from_millis(100));
                let phase = orchestrator.status(net.origin).unwrap();
                let undone = !matches!(phase, MigrationPhase::Cutover | MigrationPhase::Complete);
                net.dead.push(dead);
                net.lose = Box::new(|_, _| false);
                net.run_until_over(0x3333);
                let live = net.live_on();
                assert!(live.len() <= 1, "{case}: {live:?}");
                if dead == TARGET && undone {
                    assert_eq!(live, [SOURCE], "{case}");
                    assert_eq!(net.chunks_left(), [] as [std::path::PathBuf; 0], "{case}");
                    // The target comes back, and the daemon moves after all.
                    net.dead.clear();
                    net.failures.lock().clear();
                    net.start(0x3333);
                    net.run_until_over(0x3333);
                    assert_eq!(*net.failures.lock(), [], "{case}");
                    assert_eq!(net.live_on(), [TARGET], "{case}");
                    assert_eq!(net.chunks_left(), [] as [std::path::PathBuf; 0], "{case}");
                }
            }
        }
    }

    /// The source's final events survive a loss: the repeated cutover brings
    /// the same events and the same frontier, not a confirmation without them.
    #[test]
    fn a_repeated_cutover_carries_the_final_events_again() {
        let channel = |name| crate::adapter::net::channel::ChannelName::new(name).unwrap();
        for lost in [
            wire::MSG_BUFFERED_EVENTS,
            wire::MSG_SUBSCRIPTION_CHANGED,
            wire::MSG_CLEANUP_COMPLETE,
        ] {
            let mut left = 1;
            let mut net = Net::new(0x3333, move |kind, from| {
                let lose = kind == lost && from == SOURCE && left > 0;
                left -= usize::from(lose);
                lose
            });
            let (origin, mut sent) = (net.origin, false);
            let source = net.nodes[&SOURCE].1.clone();
            let inner = std::mem::replace(&mut net.lose, Box::new(|_, _| false));
            let mut inner = inner;
            net.lose = Box::new(move |kind, from| {
                // Two events reach the source once it has taken the snapshot.
                if kind == wire::MSG_RESTORE_COMPLETE && !std::mem::replace(&mut sent, true) {
                    for from in [0xA, 0xB] {
                        source.deliver(origin, &event(from)).unwrap();
                        let subscribe = |host: &DaemonHost| {
                            host.record_subscription(from, channel("taken"), None);
                            host.record_subscription(from, channel("dropped"), None);
                            host.forget_subscription(from, &channel("dropped"));
                        };
                        source.with_host(origin, subscribe).unwrap();
                    }
                }
                inner(kind, from)
            });
            net.start(0x3333);
            net.run_until_over(0x3333);
            assert_eq!(*net.failures.lock(), [], "type {lost}");
            assert_eq!(net.live_on(), [TARGET]);
            assert_eq!(value(&net, TARGET), 102, "type {lost}: both events");
            let target = &net.nodes[&TARGET].1;
            let ledger = target.with_host(net.origin, |host| host.bindings_snapshot());
            let mut held: Vec<_> = ledger
                .unwrap()
                .subscriptions
                .into_iter()
                .map(|sub| (sub.publisher, sub.channel))
                .collect();
            held.sort_by_key(|(publisher, _)| *publisher);
            assert_eq!(held, [0xA, 0xB].map(|from| (from, channel("taken"))));
        }
    }

    /// Have the daemon subscribe to `name` at its source.
    fn subscribe(net: &Net, name: &str) {
        let channel = crate::adapter::net::channel::ChannelName::new(name).unwrap();
        let record = |host: &DaemonHost| host.record_subscription(0xA, channel, None);
        net.nodes[&SOURCE].1.with_host(net.origin, record).unwrap();
    }

    /// A long log takes longer than the progress timeout to replay. While the
    /// target gets on with it the migration goes on, and the source is not
    /// asked for the log again.
    #[test]
    fn replaying_the_final_events_is_progress() {
        let mut net = Net::new(0x3333, |kind, _| kind == wire::MSG_CLEANUP_COMPLETE);
        net.start(0x3333);
        let origin = net.origin;
        let handler = &net.nodes[&0x3333].0;
        assert_eq!(
            handler.orchestrator().status(origin),
            Some(MigrationPhase::Cutover)
        );
        handler
            .orchestrator()
            .set_progress_timeout(origin, Duration::from_millis(200));
        let replayed = |replayed_seq| {
            let message = MigrationMessage::ReplayComplete {
                daemon_origin: origin,
                replayed_seq,
                target_head: CausalLink::genesis(origin, 0),
                replays: true,
                joins: true,
                event_parts: true,
                reports: true,
            };
            let message = wire::encode(&message).unwrap();
            assert!(handler.handle_message(&message, TARGET).unwrap().is_empty());
            handler.check_progress(&|_| false).len()
        };
        let mut repeats = 0;
        for seq in 1..=10 {
            std::thread::sleep(Duration::from_millis(30));
            repeats += replayed(seq);
        }
        // None, but for a machine that stops for long between two lines.
        assert!(repeats <= 3, "{repeats} of 10");
        assert_eq!(*net.failures.lock(), []);

        // The same position again is not progress.
        std::thread::sleep(Duration::from_millis(30));
        assert_eq!(replayed(10), 1, "asked for again");
        std::thread::sleep(Duration::from_millis(250));
        replayed(10);
        assert!(net.failures.lock()[0].to_string().contains("no answer for"));
    }

    /// The channels the target was asked to join since the last call.
    fn asked(net: &Net) -> Vec<String> {
        let asked = std::mem::take(&mut *net.asked.lock());
        assert!(asked.iter().all(|(by, _)| *by == SOURCE));
        let names = asked.iter().map(|(_, sub)| sub.channel.to_string());
        names.collect()
    }

    /// The target tells the source that it is done with channel `name`.
    fn joined(net: &mut Net, name: &str) {
        let binding = SubscriptionBinding {
            publisher: 0xA,
            channel: crate::adapter::net::channel::ChannelName::new(name).unwrap(),
            token_bytes: None,
        };
        let change = SubscriptionChange {
            binding,
            held: true,
        };
        let daemon_origin = net.origin;
        let answer = OutboundMigrationMessage {
            dest_node: SOURCE,
            payload: wire::encode(&MigrationMessage::ChannelJoined {
                daemon_origin,
                change,
            })
            .unwrap(),
        };
        net.deliver(TARGET, vec![answer]);
    }

    /// A migration that has come as far as the restore on the target when the
    /// daemon subscribes to "early".
    fn subscribing_during_a_move() -> Net {
        let mut net = Net::new(0x3333, |kind, _| kind == wire::MSG_CUTOVER_NOTIFY);
        net.start(0x3333);
        subscribe(&net, "early");
        net.lose = Box::new(|_, _| false);
        std::thread::sleep(Duration::from_millis(30));
        net.tick();
        net
    }

    /// The source stops a daemon only once the target has joined every channel
    /// that the daemon took during the move. Joining after that, it missed what
    /// was published in between.
    #[test]
    fn a_target_joins_new_channels_before_the_source_stops() {
        let mut net = subscribing_during_a_move();
        assert_eq!(asked(&net), ["early"]);
        assert_eq!(net.live_on(), [SOURCE]);
        let origin = net.origin;
        net.nodes[&SOURCE].1.deliver(origin, &event(0xA)).unwrap();

        // Another one meanwhile. It is asked for, and waited for as well.
        subscribe(&net, "late");
        joined(&mut net, "early");
        assert_eq!(asked(&net), ["late"]);
        assert_eq!(net.live_on(), [SOURCE]);

        // The request may have been lost, so the repeated cutover asks again,
        // for the one that is missing.
        std::thread::sleep(Duration::from_millis(30));
        net.tick();
        assert_eq!(asked(&net), ["late"]);

        joined(&mut net, "late");
        assert_eq!(net.live_on(), [TARGET]);
        assert_eq!(value(&net, TARGET), 101);
        let count = net.nodes[&TARGET]
            .1
            .with_host(origin, |h| h.subscription_count());
        assert_eq!(count.unwrap(), 2);
        assert_eq!(*net.failures.lock(), []);
    }

    /// A target that never says it is done delays the daemon's move and does
    /// not prevent it.
    #[test]
    fn a_source_does_not_wait_for_ever_for_a_join() {
        let mut net = subscribing_during_a_move();
        let start = std::time::Instant::now();
        net.run_until_over(0x3333);
        assert!(start.elapsed() > Duration::from_millis(100));
        assert_eq!(net.live_on(), [TARGET]);
        assert_eq!(*net.failures.lock(), []);
    }

    /// A node dies in each phase, and the migration ends at once rather than
    /// at the timeout where it can still be undone.
    #[test]
    fn a_failed_peer_ends_a_migration_and_never_leaves_two_daemons() {
        for dead in [SOURCE, TARGET] {
            for at in ALL_TYPES.chain([wire::MSG_HANDOVER_STATUS]) {
                let case = format!("{dead:#x} dies at message type {at}");
                let died = Arc::new(std::sync::atomic::AtomicBool::new(false));
                let flag = died.clone();
                // From that message on nothing reaches it or comes from it.
                let mut net = Net::new(0x3333, move |kind, _| {
                    let now = flag.load(std::sync::atomic::Ordering::Relaxed) || kind == at;
                    flag.store(now, std::sync::atomic::Ordering::Relaxed);
                    now
                });
                net.start(0x3333);
                if !died.load(std::sync::atomic::Ordering::Relaxed) {
                    continue; // not a message of an undisturbed migration
                }
                let orchestrator = net.orchestrator(0x3333).clone();
                orchestrator.set_progress_timeout(net.origin, Duration::from_millis(100));
                let phase = orchestrator.status(net.origin).unwrap();
                net.dead.push(dead);
                net.lose = Box::new(|_, _| false);
                net.tick();
                let undone = !matches!(phase, MigrationPhase::Cutover | MigrationPhase::Complete);
                assert_eq!(!orchestrator.is_migrating(net.origin), undone, "{case}");
                net.run_until_over(0x3333);
                let live: Vec<u64> = net.live_on();
                let live: Vec<u64> = live.into_iter().filter(|id| *id != dead).collect();
                if dead == TARGET && undone {
                    assert_eq!(live, [SOURCE], "{case}");
                }
                assert!(net.live_on().len() <= 1, "{case}: {:?}", net.live_on());
            }
        }
    }

    /// The messages from the cutover on, but for the last word.
    const HANDOVER_TYPES: [u8; 4] = [
        wire::MSG_CUTOVER_NOTIFY,
        wire::MSG_BUFFERED_EVENTS,
        wire::MSG_CLEANUP_COMPLETE,
        wire::MSG_ACTIVATE_TARGET,
    ];

    /// Have the source process two events once the target has restored, and lose
    /// every message from the first of type `at` on that follows the cutover.
    fn cut_off(net: &mut Net, orchestrator: u64, at: u8) {
        let (origin, source) = (net.origin, net.nodes[&SOURCE].1.clone());
        let (mut sent, mut cut) = (false, false);
        net.lose = Box::new(move |kind, _| {
            // Whichever the target sends to another node first.
            let restored = [wire::MSG_RESTORE_COMPLETE, wire::MSG_CUTOVER_NOTIFY];
            if restored.contains(&kind) && !std::mem::replace(&mut sent, true) {
                for from in [0xA, 0xB] {
                    source.deliver(origin, &event(from)).unwrap();
                }
            }
            // The first `BufferedEvents` is the orchestrator's, without events.
            let events = kind != wire::MSG_BUFFERED_EVENTS || !source.contains(origin);
            cut |= kind == at && events;
            cut
        });
        net.start(orchestrator);
        net.lose = Box::new(|_, _| false);
    }

    fn cut_off_at(orchestrator: u64, at: u8) -> Net {
        let mut net = Net::new(orchestrator, |_, _| false);
        cut_off(&mut net, orchestrator, at);
        net
    }

    /// Let time pass, in which there is never more than one live copy.
    fn wait(net: &mut Net, case: &str) {
        for _ in 0..40 {
            std::thread::sleep(Duration::from_millis(10));
            net.tick();
            assert!(net.live_on().len() <= 1, "{case}: {:?}", net.live_on());
        }
    }

    /// Have the source ask the target about its frozen copy.
    fn ask(net: &mut Net) {
        let source = &net.nodes[&SOURCE].0;
        let question = source.source_handler().handovers().question(net.origin);
        let question = source.tell(question.unwrap()).unwrap();
        net.deliver(SOURCE, vec![question]);
    }

    fn frozen_on(net: &Net, id: u64) -> Vec<crate::adapter::net::compute::FrozenReason> {
        let frozen = net.nodes[&id].0.source_handler().frozen_daemons();
        frozen.into_iter().map(|it| it.reason).collect()
    }

    /// The target crashes once the source has let the daemon go, and comes back
    /// without it. The daemon must be somewhere, once, with all its events.
    #[test]
    fn a_target_that_crashes_in_the_handover_does_not_lose_the_daemon() {
        let mut cut = 0;
        let orchestrators = [SOURCE, TARGET, 0x3333];
        for (orchestrator, records) in orchestrators
            .into_iter()
            .flat_map(|it| [(it, false), (it, true)])
        {
            for at in HANDOVER_TYPES {
                let case = format!("from {orchestrator:#x}, cut off at type {at}, {records}");
                let mut net = Net::new(orchestrator, |_, _| false);
                if records {
                    net.keep_records(Some(Arc::new(tempfile::tempdir().unwrap())));
                }
                cut_off(&mut net, orchestrator, at);
                if net.live_on() == [TARGET] {
                    continue; // a message from a node to itself is not lost
                }
                cut += 1;
                net.restart(TARGET);
                wait(&mut net, &case);
                assert_eq!(net.live_on(), [SOURCE], "{case}");
                assert_eq!(value(&net, SOURCE), 102, "{case}");
                assert!(frozen_on(&net, SOURCE).is_empty(), "{case}");
                if orchestrator != TARGET {
                    let why = net.failures.lock()[0].to_string();
                    assert!(why.contains("goes on at its source"), "{case}: {why}");
                }
                // It works, and can move after all.
                net.nodes[&SOURCE]
                    .1
                    .deliver(net.origin, &event(0xC))
                    .unwrap();
                net.failures.lock().clear();
                net.start(orchestrator);
                wait(&mut net, &case);
                assert_eq!(*net.failures.lock(), [], "{case}");
                assert_eq!(net.live_on(), [TARGET], "{case}");
                assert_eq!(value(&net, TARGET), 103, "{case}");
                assert!(frozen_on(&net, SOURCE).is_empty(), "{case}");
            }
        }
        assert_eq!(cut, 2 * (2 + 3 + 4));
    }

    /// So it is with a large daemon and a large log.
    #[cfg(feature = "dataforts")]
    #[test]
    fn a_large_daemon_survives_a_crash_of_its_target_in_the_handover() {
        for at in [
            wire::MSG_LOG_BY_REF,
            wire::MSG_CLEANUP_COMPLETE,
            wire::MSG_ACTIVATE_TARGET,
        ] {
            let case = format!("cut off at type {at}");
            let mut net = Net::large(0x3333, |_, _| false);
            cut_off(&mut net, 0x3333, at);
            net.restart(TARGET);
            wait(&mut net, &case);
            assert_eq!(net.live_on(), [SOURCE], "{case}");
            assert_eq!(value(&net, SOURCE), 102, "{case}");
            assert_eq!(net.chunks_left(), [] as [std::path::PathBuf; 0], "{case}");
        }
    }

    /// Each node crashes at each message from the cutover on, and restarts or
    /// does not. There is never more than one live copy, and the daemon is lost
    /// only with a node that had all there was of it.
    #[test]
    fn a_crash_in_the_handover_leaves_one_daemon() {
        let last = [wire::MSG_ACTIVATE_ACK, wire::MSG_HANDOVER_STATUS];
        for crashed in [SOURCE, TARGET, 0x3333] {
            for at in HANDOVER_TYPES.into_iter().chain(last) {
                for restarts in [true, false] {
                    let case = format!("{crashed:#x} at type {at}, restarts: {restarts}");
                    let mut net = cut_off_at(0x3333, at);
                    let was_live = net.live_on();
                    if restarts {
                        net.restart(crashed);
                        if crashed == SOURCE {
                            // It has no daemon any more.
                            let _ = net.nodes[&SOURCE].1.unregister(net.origin);
                        }
                    } else {
                        net.dead.push(crashed);
                        let _ = net.nodes[&crashed].1.unregister(net.origin);
                    }
                    let timeout = Duration::from_millis(150);
                    let orchestrator = net.orchestrator(0x3333).clone();
                    orchestrator.set_progress_timeout(net.origin, timeout);
                    wait(&mut net, &case);
                    let live = net.live_on();
                    match crashed {
                        // The target had it all if it had gone live.
                        SOURCE if was_live == [TARGET] => assert_eq!(live, [TARGET], "{case}"),
                        SOURCE => assert!(live.is_empty() || live == [TARGET], "{case}"),
                        // The source had let go of its copy already: from then
                        // on the daemon is lost with its node, like any other.
                        TARGET if at == wire::MSG_ACTIVATE_ACK => {
                            assert_eq!(was_live, [TARGET], "{case}");
                            assert_eq!(live, [] as [u64; 0], "{case}");
                            assert!(frozen_on(&net, SOURCE).is_empty(), "{case}");
                        }
                        TARGET if restarts => {
                            assert_eq!(live, [SOURCE], "{case}");
                            assert_eq!(value(&net, SOURCE), 102, "{case}");
                        }
                        TARGET => {
                            // Not proof that it is gone, or not yet handed over.
                            assert_eq!(live, [] as [u64; 0], "{case}");
                            assert_eq!(frozen_on(&net, SOURCE).len(), 1, "{case}");
                            let why = net.failures.lock().last().unwrap().to_string();
                            assert!(why.contains("keeps a frozen copy"), "{case}: {why}");
                            let source = &net.nodes[&SOURCE].0;
                            let (back, out) = source.bring_back(net.origin).unwrap();
                            assert!(back, "{case}");
                            net.deliver(SOURCE, out);
                            wait(&mut net, &case);
                            assert_eq!(net.live_on(), [SOURCE], "{case}");
                            assert_eq!(value(&net, SOURCE), 102, "{case}");
                        }
                        _ => {
                            assert_eq!(live.len(), 1, "{case}");
                            assert_eq!(value(&net, live[0]), 102, "{case}");
                        }
                    }
                }
            }
        }
    }

    /// The target is only cut off, and lives. The source leaves its copy frozen
    /// for as long as that lasts, and drops it once it hears from the target.
    #[test]
    fn a_partitioned_target_keeps_the_daemon() {
        for at in [wire::MSG_HANDOVER_STATUS, wire::MSG_ACTIVATE_ACK] {
            let mut net = cut_off_at(0x3333, at);
            assert_eq!(net.live_on(), [TARGET]);
            net.nodes[&TARGET]
                .1
                .deliver(net.origin, &event(0xC))
                .unwrap();
            net.lose = Box::new(|_, from| from == TARGET);
            let timeout = Duration::from_millis(100);
            net.orchestrator(0x3333)
                .set_progress_timeout(net.origin, timeout);
            wait(&mut net, "cut off");
            if at == wire::MSG_HANDOVER_STATUS {
                assert_eq!(frozen_on(&net, SOURCE).len(), 1);
            }
            net.lose = Box::new(|_, _| false);
            wait(&mut net, "and back");
            assert_eq!(net.live_on(), [TARGET]);
            assert_eq!(value(&net, TARGET), 103);
            assert!(frozen_on(&net, SOURCE).is_empty());
        }
    }

    /// If nobody tells the target to go live, the source asks for its copy back.
    #[test]
    fn a_copy_that_is_never_activated_goes_back() {
        for records in [false, true] {
            let mut net = Net::new(0x3333, |_, _| false);
            if records {
                net.keep_records(Some(Arc::new(tempfile::tempdir().unwrap())));
            }
            cut_off(&mut net, 0x3333, wire::MSG_ACTIVATE_TARGET);
            net.dead.push(0x3333);
            wait(&mut net, "no orchestrator");
            assert_eq!(net.live_on(), [SOURCE]);
            assert_eq!(value(&net, SOURCE), 102);
            assert!(!net.nodes[&TARGET].1.contains(net.origin));
            // Too late: the target has no copy to bring to life.
            net.dead.clear();
            wait(&mut net, "it is back");
            assert_eq!(net.live_on(), [SOURCE]);
        }
    }

    /// The caller says that the target is gone, and it is not. Once it answers
    /// again, one copy goes on, and what the other did is not thrown away.
    #[test]
    fn a_target_that_turns_up_after_all_stops_its_copy() {
        use crate::adapter::net::compute::FrozenReason;
        let mut net = cut_off_at(0x3333, wire::MSG_HANDOVER_STATUS);
        assert_eq!(net.live_on(), [TARGET]);
        net.lose = Box::new(|_, from| from == TARGET);
        let source = &net.nodes[&SOURCE].0;
        assert_eq!(frozen_on(&net, SOURCE), [FrozenReason::TargetSilent]);
        let (back, out) = source.bring_back(net.origin).unwrap();
        assert!(back && source.bring_back(net.origin).is_err());
        net.deliver(SOURCE, out);
        assert_eq!(net.live_on(), [SOURCE, TARGET], "as the caller wanted");
        net.lose = Box::new(|_, _| false);
        for _ in 0..40 {
            std::thread::sleep(Duration::from_millis(10));
            net.tick();
        }
        assert_eq!(net.live_on(), [SOURCE]);
        assert_eq!(frozen_on(&net, TARGET), [FrozenReason::TakenBack]);
        let target = &net.nodes[&TARGET].1;
        assert!(target.deliver(net.origin, &event(0xC)).is_err());
    }

    /// Once a target has said that it does not have the daemon, no message that
    /// comes late brings it to life there: the source goes on with it.
    #[test]
    fn a_daemon_that_was_given_back_is_not_restored_again() {
        for records in [false, true] {
            let mut net = Net::new(SOURCE, |kind, _| kind == wire::MSG_ACTIVATE_TARGET);
            if records {
                net.keep_records(Some(Arc::new(tempfile::tempdir().unwrap())));
            }
            let first = first_messages(&net);
            net.deliver(SOURCE, copies(&first));
            net.lose = Box::new(|_, _| false);
            net.restart(TARGET);
            wait(&mut net, "given back");
            assert_eq!(net.live_on(), [SOURCE]);
            if records {
                // It is written down.
                net.restart(TARGET);
            }
            let source = net.nodes[&SOURCE].0.source_handler();
            assert!(source.frozen_daemons().is_empty());
            let late = [MigrationMessage::ActivateTarget {
                daemon_origin: net.origin,
                final_through: Some(0),
                held: None,
            }];
            let late = late.iter().map(|message| OutboundMigrationMessage {
                dest_node: TARGET,
                payload: wire::encode(message).unwrap(),
            });
            let late = first.into_iter().chain(late).collect();
            net.deliver(SOURCE, late);
            assert!(!net.nodes[&TARGET].1.contains(net.origin), "{records}");
            assert_eq!(net.live_on(), [SOURCE]);
        }
    }

    /// A caller that wants the daemon back while the target answers gets it once
    /// the target has dropped its copy.
    #[test]
    fn bringing_a_daemon_back_does_not_race_with_the_target() {
        use crate::adapter::net::compute::FrozenReason;
        let mut net = cut_off_at(0x3333, wire::MSG_ACTIVATE_TARGET);
        net.dead.push(0x3333);
        ask(&mut net);
        assert_eq!(frozen_on(&net, SOURCE), [FrozenReason::TargetWaiting]);
        let (back, out) = net.nodes[&SOURCE].0.bring_back(net.origin).unwrap();
        assert!(!back);
        assert_eq!(net.live_on(), [] as [u64; 0]);
        net.deliver(SOURCE, out);
        assert_eq!(net.live_on(), [SOURCE]);
        assert!(!net.nodes[&TARGET].1.contains(net.origin));
        assert_eq!(value(&net, SOURCE), 102);
    }

    /// After ten minutes a source does not act by itself any more, and after an
    /// hour it drops its copy.
    #[test]
    fn a_frozen_copy_gets_old() {
        use crate::adapter::net::compute::{FrozenReason, FROZEN_TTL};
        let mut net = cut_off_at(SOURCE, wire::MSG_ACTIVATE_TARGET);
        let source = net.nodes[&SOURCE].0.source_handler().clone();
        source.handovers().grow_older(Duration::from_secs(600));
        net.restart(TARGET);
        // By now it asks twice a minute only.
        ask(&mut net);
        wait(&mut net, "after ten minutes");
        assert_eq!(net.live_on(), [] as [u64; 0]);
        assert_eq!(frozen_on(&net, SOURCE), [FrozenReason::TargetLostIt]);
        let again = net
            .orchestrator(SOURCE)
            .start_migration(net.origin, SOURCE, TARGET);
        assert!(again.is_err());
        let (back, _) = net.nodes[&SOURCE].0.bring_back(net.origin).unwrap();
        assert!(back);
        assert_eq!(net.live_on(), [SOURCE]);

        let mut net = cut_off_at(0x3333, wire::MSG_ACTIVATE_TARGET);
        let source = net.nodes[&SOURCE].0.source_handler().clone();
        source.handovers().grow_older(FROZEN_TTL);
        net.nodes[&SOURCE].0.check_progress(&|_| false);
        assert!(frozen_on(&net, SOURCE).is_empty());
        net.restart(TARGET);
        wait(&mut net, "after an hour");
        assert_eq!(net.live_on(), [] as [u64; 0]);
        assert!(net.nodes[&SOURCE].0.bring_back(net.origin).is_err());
    }

    /// A target passes a daemon on only once its last source has let go of it.
    /// Otherwise that source could hear from a restarted target that it does not
    /// have the daemon, while it lives on a third node.
    #[test]
    fn a_target_does_not_pass_a_daemon_on_too_early() {
        let net = cut_off_at(0x3333, wire::MSG_HANDOVER_STATUS);
        assert_eq!(net.live_on(), [TARGET]);
        let target = net.nodes[&TARGET].0.source_handler().clone();
        let moves_on = || target.start_snapshot(net.origin, 0x4444, TARGET);
        let why = moves_on().unwrap_err().to_string();
        assert!(why.contains("has not confirmed yet"), "{why}");
        target.handovers().grow_older(Duration::from_secs(600));
        moves_on().unwrap();

        // Undisturbed, it can at once.
        let mut net = Net::new(0x3333, |_, _| false);
        net.start(0x3333);
        assert!(!net.orchestrator(0x3333).is_migrating(net.origin));
        let target = net.nodes[&TARGET].0.source_handler();
        target.start_snapshot(net.origin, 0x4444, TARGET).unwrap();
        assert!(frozen_on(&net, SOURCE).is_empty());
    }

    /// With an older node in any role a move is as it was: no frozen copy, and
    /// none of the new messages.
    #[test]
    fn an_older_node_gets_no_frozen_copy() {
        for old in [
            Some(wire::MSG_REPLAY_COMPLETE),
            Some(wire::MSG_CUTOVER_NOTIFY),
            None,
        ] {
            let case = format!("{old:?}");
            let net = || {
                let mut net = Net::new(0x3333, |_, _| false);
                net.no_parts = old;
                net.old_target = old.is_none();
                net
            };
            let mut whole = net();
            whole.lose = Box::new(|kind, _| {
                assert_ne!(kind, wire::MSG_HANDOVER_STATUS);
                false
            });
            whole.start(0x3333);
            assert_eq!(whole.live_on(), [TARGET], "{case}");
            assert!(!whole.orchestrator(0x3333).is_migrating(whole.origin));

            let mut net = net();
            net.lose = Box::new(|kind, _| kind == wire::MSG_ACTIVATE_TARGET);
            net.start(0x3333);
            assert!(frozen_on(&net, SOURCE).is_empty(), "{case}");
            net.restart(TARGET);
            net.lose = Box::new(|kind, _| {
                assert_ne!(kind, wire::MSG_HANDOVER_STATUS);
                false
            });
            wait(&mut net, &case);
            assert_eq!(net.live_on(), [] as [u64; 0], "{case}");
        }
    }

    /// A target that cannot write down that it will not take the snapshot does
    /// not say that it does not have the daemon. A record that it cannot read is
    /// not an empty one: it takes no snapshot that might be in it.
    #[test]
    fn a_target_only_gives_up_what_it_can_refuse_for_good() {
        let mut net = cut_off_at(0x3333, wire::MSG_ACTIVATE_TARGET);
        net.restart(TARGET);
        let dir = tempfile::tempdir().unwrap();
        let broken = tempfile::NamedTempFile::new().unwrap();
        let limits = crate::adapter::net::compute::MigrationLimits::new();
        let set = |net: &Net, dir: &std::path::Path| {
            let moves = net.orchestrator(TARGET).large_moves();
            moves
                .set_limits(limits.clone().with_chunk_dir(dir))
                .unwrap();
        };
        set(&net, broken.path());
        wait(&mut net, "no directory");
        assert_eq!(net.live_on(), [] as [u64; 0]);
        assert_eq!(frozen_on(&net, SOURCE).len(), 1);

        std::fs::write(dir.path().join("restored"), b"damaged").unwrap();
        set(&net, dir.path());
        wait(&mut net, "a damaged file");
        assert_eq!(net.live_on(), [SOURCE]);
        // For ten minutes the target takes nothing.
        net.start(0x3333);
        wait(&mut net, "again");
        assert_eq!(net.live_on(), [SOURCE]);
        assert_eq!(value(&net, SOURCE), 102);
    }

    /// Nobody but the source learns what has become of the daemon, or has the
    /// target refuse a snapshot.
    #[test]
    fn an_outsider_cannot_ask_for_a_daemon() {
        let mut net = cut_off_at(0x3333, wire::MSG_ACTIVATE_TARGET);
        let source = net.nodes[&SOURCE].0.source_handler().clone();
        let (_, origin, handover, held) = source.handovers().question(net.origin).unwrap();
        let HandoverStatus::Held(Some(claim)) = held else {
            panic!("{held:?}");
        };
        let ask = |net: &Net, from, status: HandoverStatus| {
            let message = MigrationMessage::HandoverStatus {
                daemon_origin: origin,
                handover,
                status,
            };
            let message = wire::encode(&message).unwrap();
            net.nodes[&TARGET].0.handle_message(&message, from)
        };
        let recall = || HandoverStatus::Recall(Some(claim.clone()));
        assert!(ask(&net, 0x6666, recall()).is_err());
        assert!(net.nodes[&TARGET].1.contains(origin));
        let unsigned = ask(&net, SOURCE, HandoverStatus::Recall(None)).unwrap();
        assert_eq!(unsigned[0].payload[17], 5, "it waits, and stays");
        assert!(net.nodes[&TARGET].1.contains(origin));

        net.restart(TARGET);
        assert!(ask(&net, 0x6666, recall()).unwrap().is_empty());
        assert!(ask(&net, SOURCE, HandoverStatus::Held(None))
            .unwrap()
            .is_empty());
        let answer = ask(&net, SOURCE, recall()).unwrap();
        assert_eq!(answer[0].payload[17], 6, "it is not here");
        // An answer from somebody else brings nothing back.
        let message = MigrationMessage::HandoverStatus {
            daemon_origin: origin,
            handover,
            status: HandoverStatus::NotHere,
        };
        let message = wire::encode(&message).unwrap();
        let node = &net.nodes[&SOURCE].0;
        node.handle_message(&message, 0x6666).unwrap();
        assert_eq!(net.live_on(), [] as [u64; 0]);
        node.handle_message(&message, TARGET).unwrap();
        assert_eq!(net.live_on(), [SOURCE]);
        assert_eq!(node.handle_message(&message, TARGET).unwrap().len(), 0);
    }

    /// A node with too many frozen daemons hands no more over.
    #[test]
    fn there_is_room_for_so_many_frozen_daemons() {
        use crate::adapter::net::compute::handover::Freeze;
        use crate::adapter::net::compute::MAX_FROZEN;
        let mut net = Net::new(0x3333, |_, _| false);
        let source = net.nodes[&SOURCE].0.source_handler().clone();
        let others = DaemonRegistry::new();
        let host = DaemonHost::new(
            Box::new(TestDaemon { value: 0 }),
            EntityKeypair::generate(),
            DaemonHostConfig::default(),
        );
        let other = host.origin_hash();
        others.register(host).unwrap();
        let slot = others.take(other).unwrap();
        for i in 0..MAX_FROZEN as u64 {
            let freeze = Freeze {
                slot: slot.clone(),
                target_node: TARGET,
                orchestrator_node: SOURCE,
                source_node: SOURCE,
                snapshot: None,
                reaches_target: true,
            };
            source.handovers().freeze(i, 1, freeze);
        }
        net.start(0x3333);
        wait(&mut net, "full");
        assert_eq!(net.live_on(), [SOURCE]);
        let why = net.failures.lock()[0].to_string();
        assert!(why.contains("too many daemons frozen"), "{why}");
        assert!(source.handovers().release(0, None));
        net.failures.lock().clear();
        net.start(0x3333);
        assert_eq!(net.live_on(), [TARGET]);
    }

    /// A source whose orchestrator fails goes on with its daemon, and refuses
    /// the cutover if the orchestrator was alive after all.
    #[test]
    fn a_source_that_gave_up_refuses_a_late_cutover() {
        let mut net = Net::new(0x3333, |kind, _| kind == wire::MSG_CUTOVER_NOTIFY);
        net.start(0x3333);
        let source = net.nodes[&SOURCE].0.source_handler().clone();
        assert!(source.is_migrating(net.origin));
        let out = net.nodes[&SOURCE].0.check_progress(&|node| node == 0x3333);
        assert!(out.is_empty() && !source.is_migrating(net.origin));

        net.lose = Box::new(|_, _| false);
        net.run_until_over(0x3333);
        assert_eq!(net.live_on(), [SOURCE]);
        let failures = net.failures.lock();
        assert!(failures[0].to_string().contains("kept the daemon"));
    }

    /// An attempt whose end the target did not hear of leaves its copy there.
    /// The next attempt restores what the daemon is by then. It used to go on
    /// with that copy: the source gave its daemon up, and it was live nowhere.
    #[test]
    fn a_retry_does_not_go_on_with_the_copy_of_the_last_attempt() {
        for orchestrator in [SOURCE, 0x3333] {
            for events in [0, 1, 3] {
                let case = format!("from {orchestrator:#x}, {events} events between");
                let mut net = left_behind(orchestrator);
                for _ in 0..events {
                    let source = &net.nodes[&SOURCE].1;
                    source.deliver(net.origin, &event(0xA)).unwrap();
                }
                net.start(orchestrator);
                net.run_until_over(orchestrator);
                assert_eq!(*net.failures.lock(), [], "{case}");
                assert_eq!(net.live_on(), [TARGET], "{case}");
                assert_eq!(value(&net, TARGET), 100 + events, "{case}");
            }
        }
    }

    /// A migration that ended with `TARGET` still holding its copy.
    fn left_behind(orchestrator: u64) -> Net {
        let mut net = Net::new(orchestrator, |kind, _| {
            [wire::MSG_RESTORE_COMPLETE, wire::MSG_FAILED].contains(&kind)
        });
        net.start(orchestrator);
        let timeout = Duration::from_millis(20);
        net.orchestrator(orchestrator)
            .set_progress_timeout(net.origin, timeout);
        net.run_until_over(orchestrator);
        assert_eq!(net.live_on(), [SOURCE]);
        assert!(net.nodes[&TARGET]
            .0
            .target_handler()
            .is_migrating(net.origin));
        // The source hears of it later.
        let _ = net.nodes[&SOURCE].0.source_handler().abort(net.origin);
        net.failures.lock().clear();
        net.lose = Box::new(|_, _| false);
        net
    }

    /// A target of an older version goes on with the old copy. The source is
    /// then not told to give its daemon up.
    #[test]
    fn a_target_behind_the_snapshot_does_not_get_the_daemon() {
        let mut net = left_behind(0x3333);
        let source = net.nodes[&SOURCE].1.clone();
        // The daemon answers it, which moves its position on.
        let mut asked = event(0xA);
        asked.payload = Bytes::from_static(b"answer");
        source.deliver(net.origin, &asked).unwrap();
        let target = net.nodes[&TARGET].0.target_handler().clone();
        let origin = net.origin;
        // What such a target does: it takes any snapshot for the one it has.
        net.lose = Box::new(move |kind, _| {
            if kind == wire::MSG_SNAPSHOT_READY {
                target.pretend_restored_from_any(origin);
            }
            false
        });
        net.start(0x3333);
        net.run_until_over(0x3333);
        assert_eq!(net.live_on(), [SOURCE]);
        assert_eq!(value(&net, SOURCE), 101);
        let why = net.failures.lock()[0].to_string();
        assert!(why.contains("copy from an earlier attempt"), "{why}");
    }

    /// A snapshot that was signed before the one restored here comes too late.
    #[test]
    fn an_older_snapshot_does_not_replace_a_newer_copy() {
        let net = left_behind(0x3333);
        let target = net.nodes[&TARGET].0.target_handler();
        let id = |digest, signed_at_us| SnapshotId {
            digest: [digest; 32],
            signed_at_us: Some(signed_at_us),
        };
        target.note_snapshot(net.origin, id(1, 100));
        let arrives = |id, from| target.make_way(net.origin, &id, 0, from);
        assert_eq!(arrives(id(2, 99), 0x3333), RestoredCopy::Newer);
        assert_eq!(arrives(id(1, 100), 0x3333), RestoredCopy::Same);
        assert!(target.is_migrating(net.origin));
        assert_eq!(arrives(id(2, 101), 0x3333), RestoredCopy::Discarded);
        assert!(!net.nodes[&TARGET].1.contains(net.origin));
        assert_eq!(arrives(id(2, 101), 0x3333), RestoredCopy::None);
    }

    /// A copy nobody asks for any more goes, unless the source may have
    /// handed over to it.
    #[test]
    fn a_copy_left_behind_does_not_stay_for_ever() {
        let net = left_behind(0x3333);
        let target = net.nodes[&TARGET].0.target_handler();
        assert!(target.abandon_orphans(Duration::from_secs(60)).is_empty());
        assert!(target.defer_activation_unless_replayed(net.origin, u64::MAX));
        assert!(target.abandon_orphans(Duration::ZERO).is_empty());

        let net = left_behind(0x3333);
        let target = net.nodes[&TARGET].0.target_handler();
        assert_eq!(target.abandon_orphans(Duration::ZERO), [net.origin]);
        assert!(!net.nodes[&TARGET].1.contains(net.origin));
    }

    /// The node of a target, which fetches nothing and notes what it should.
    #[cfg(feature = "dataforts")]
    #[derive(Default)]
    struct NodeOfTarget(Mutex<Vec<FetchOrder>>);

    #[cfg(feature = "dataforts")]
    impl NodeOfTarget {
        fn private() -> x25519_dalek::StaticSecret {
            x25519_dalek::StaticSecret::from([5; 32])
        }
    }

    #[cfg(feature = "dataforts")]
    impl MigrationNode for NodeOfTarget {
        fn announced_snapshot_limit(&self, _: u64) -> Option<u64> {
            None
        }
        fn announced_log_limit(&self, _: u64) -> Option<u64> {
            None
        }
        fn knows_snapshot_refs(&self, _: u64) -> bool {
            false
        }
        fn static_key_of(&self, _: u64) -> Option<[u8; 32]> {
            None
        }
        fn has_session(&self, peer: u64) -> bool {
            peer == SOURCE
        }
        fn open_key(&self, snapshot: &SnapshotRef) -> Option<ChunkCipher> {
            snapshot.open_key(&Self::private())
        }
        fn fetch(&self, order: FetchOrder) {
            self.0.lock().push(order);
        }
        fn send(&self, _: u64, _: Vec<u8>) {}
    }

    /// Nothing is fetched or reserved for a large snapshot that the daemon has
    /// not signed for this very delivery, or that is over a limit.
    #[cfg(feature = "dataforts")]
    #[test]
    fn a_target_checks_a_large_snapshot_before_it_fetches_any_of_it() {
        use crate::adapter::net::compute::large_snapshot::WrittenSnapshot;
        const MIB: u64 = 1 << 20;
        let dir = tempfile::tempdir().unwrap();
        let net = Net::new(0x3333, |_, _| false);
        let target = &net.nodes[&TARGET].0;
        let large = target.orchestrator().large_moves();
        let limits = crate::adapter::net::compute::MigrationLimits::new()
            .with_max_snapshot_bytes(200 * MIB)
            .with_chunk_dir(dir.path());
        large.set_limits(limits).unwrap();
        let node = Arc::new(NodeOfTarget::default());
        large.attach(node.clone());
        let fetching = || node.0.lock().len();

        let daemons = [(); 2].map(|()| EntityKeypair::generate());
        for keypair in &daemons {
            let new = || Box::new(TestDaemon { value: 0 }) as Box<dyn MeshDaemon>;
            let config = DaemonHostConfig::default();
            let factories = target.target_handler().factories();
            factories.register(keypair.clone(), config, new).unwrap();
        }
        let key_of_target = *x25519_dalek::PublicKey::from(&NodeOfTarget::private()).as_bytes();
        // By default what a good source sends.
        let signed = |keypair: &EntityKeypair, mib, source, (to, key), orchestrator, at| {
            let written = WrittenSnapshot::claimed(mib * MIB);
            let by = (keypair, at);
            let kind = RefKind::Snapshot;
            SnapshotRef::sign_at(kind, &written, by, 0, source, (to, key), orchestrator).unwrap()
        };
        let to = (TARGET, key_of_target);
        // The answer: why not, or nothing.
        let send = |keypair: &EntityKeypair, snapshot: &SnapshotRef, from| {
            let message = MigrationMessage::SnapshotByRef {
                daemon_origin: keypair.origin_hash(),
                snapshot: Box::new(snapshot.clone()),
            };
            let answers = target.handle_message(&wire::encode(&message).unwrap(), from);
            let answers = answers.unwrap();
            let answer = answers.first().map(|a| wire::decode(&a.payload).unwrap());
            answer.map(|answer| match answer {
                MigrationMessage::MigrationFailed { reason, .. } => reason.to_string(),
                other => panic!("{other:?}"),
            })
        };
        let [first, second] = &daemons;
        let good = signed(first, 150, SOURCE, to, 0x3333, now_us());
        let old = now_us() - 2 * MAX_SNAPSHOT_AGE.as_micros() as u64;
        let mut longer = good.clone();
        longer.total_len += 1;
        for (snapshot, from, why) in [
            (&good, 0x6666, "has not signed"),
            (&longer, 0x3333, "has not signed"),
            (
                &signed(second, 150, SOURCE, to, 0x3333, now_us()),
                0x3333,
                "has not signed",
            ),
            (
                &signed(first, 150, SOURCE, (9, key_of_target), 0x3333, now_us()),
                0x3333,
                "has not signed",
            ),
            (
                &signed(first, 150, SOURCE, to, 0x3333, old),
                0x3333,
                "old one",
            ),
            (
                &signed(first, 201, SOURCE, to, 0x3333, now_us()),
                0x3333,
                "this node accepts",
            ),
            (
                &signed(first, 64, SOURCE, to, 0x3333, now_us()),
                0x3333,
                "sent in parts",
            ),
            (
                &signed(first, 150, 9, to, 0x3333, now_us()),
                0x3333,
                "no session with the source",
            ),
            (
                &signed(first, 150, SOURCE, (TARGET, [9; 32]), 0x3333, now_us()),
                0x3333,
                "not sealed to this node",
            ),
        ] {
            let answer = send(first, snapshot, from).expect("refused");
            assert!(answer.contains(why), "{answer}, not {why}");
            assert_eq!(fetching(), 0, "{why}");
        }

        assert_eq!(send(first, &good, 0x3333), None);
        assert_eq!(send(first, &good, 0x3333), None, "a repeat");
        assert_eq!(fetching(), 1);
        let more = signed(second, 100, SOURCE, to, 0x3333, now_us());
        let answer = send(second, &more, 0x3333).expect("refused");
        assert!(answer.contains("on their way to this node"), "{answer}");

        // Somebody else cannot end the fetch; the orchestrator can, and what
        // was reserved is free again.
        let failed = wire::encode(&MigrationMessage::MigrationFailed {
            daemon_origin: first.origin_hash(),
            reason: crate::adapter::net::compute::MigrationFailureReason::NotReady,
        });
        let failed = failed.unwrap();
        target.handle_message(&failed, 0x6666).unwrap();
        assert!(send(second, &more, 0x3333).is_some());
        target.handle_message(&failed, 0x3333).unwrap();
        assert_eq!(send(second, &more, 0x3333), None);
        assert_eq!(fetching(), 2);
    }

    /// A daemon that knows how much state it has, and whose state is not
    /// needed to refuse it.
    struct KnowsItsSize(u64);

    impl MeshDaemon for KnowsItsSize {
        fn name(&self) -> &str {
            "knows its size"
        }
        fn requirements(&self) -> CapabilityFilter {
            CapabilityFilter::default()
        }
        fn process(&mut self, _event: &CausalEvent) -> Result<Vec<Bytes>, DaemonError> {
            Ok(vec![])
        }
        fn snapshot(&self) -> Option<Bytes> {
            panic!("not asked for a snapshot that the target would refuse");
        }
        fn snapshot_size_hint(&self) -> Option<u64> {
            Some(self.0)
        }
        fn restore(&mut self, _state: Bytes) -> Result<(), DaemonError> {
            Ok(())
        }
    }

    /// The limit is looked at before `snapshot()`, wherever the migration is
    /// driven from.
    #[test]
    fn a_daemon_that_is_too_large_is_not_asked_for_a_snapshot() {
        let reg = Arc::new(DaemonRegistry::new());
        let kp = EntityKeypair::generate();
        let origin = kp.origin_hash();
        let daemon = Box::new(KnowsItsSize(MAX_SNAPSHOT_SIZE as u64 + 1));
        reg.register(DaemonHost::new(daemon, kp, DaemonHostConfig::default()))
            .unwrap();
        let source = Arc::new(MigrationSourceHandler::new(reg.clone()));
        let orch = MigrationOrchestrator::new(reg.clone(), 0x1111);
        let orch = Arc::new(orch.with_source_handler(source.clone()));
        let refused = orch.start_migration(origin, 0x1111, 0x2222);
        assert!(
            matches!(
                refused,
                Err(MigrationError::SnapshotTooLarge {
                    max: MAX_SNAPSHOT_SIZE,
                    ..
                })
            ),
            "{refused:?}"
        );
        let target = Arc::new(MigrationTargetHandler::new(reg));
        let handler = MigrationSubprotocolHandler::new(orch, source.clone(), target, 0x1111);
        let take = wire::encode(&MigrationMessage::TakeSnapshot {
            daemon_origin: origin,
            target_node: 0x2222,
        });
        let answer = handler.handle_message(&take.unwrap(), 0x1111).unwrap();
        let answer = wire::decode(&answer[0].payload).unwrap();
        assert!(matches!(answer, MigrationMessage::MigrationFailed { .. }));
        assert!(!source.is_migrating(origin));
    }

    /// Nothing is kept of a snapshot that says it is larger than any source
    /// may send in parts. It used to be refused once 64 MiB of it had come.
    #[test]
    fn a_target_refuses_too_many_chunks_at_the_first() {
        let keypair = EntityKeypair::generate();
        let daemon = DaemonHost::new(
            Box::new(TestDaemon { value: 1 }),
            keypair.clone(),
            DaemonHostConfig::default(),
        );
        let net = Net::new(0x3333, |_, _| false);
        let target = &net.nodes[&TARGET].0;
        let new = || Box::new(TestDaemon { value: 0 }) as Box<dyn MeshDaemon>;
        target
            .target_handler()
            .factories()
            .register(keypair.clone(), DaemonHostConfig::default(), new)
            .unwrap();
        let most = MAX_SNAPSHOT_SIZE.div_ceil(MAX_SNAPSHOT_CHUNK_SIZE) as u32;
        for (total, taken) in [(most, true), (most + 1, false)] {
            let mut chunks = signed_chunks(&daemon.take_snapshot().unwrap(), 1, &keypair, 0x3333);
            if let MigrationMessage::SnapshotReady { total_chunks, .. } = &mut chunks[0] {
                *total_chunks = total;
            }
            SnapshotProof::sign(&mut chunks, &keypair, TARGET, 0x3333).unwrap();
            let chunk = wire::encode(&chunks[0]).unwrap();
            let answers = target.handle_message(&chunk, 0x3333).unwrap();
            assert_eq!(answers.is_empty(), taken, "{total} chunks");
            assert_eq!(
                target.reassemblers.remove(&keypair.origin_hash()).is_some(),
                taken
            );
        }
    }

    /// A daemon whose state no target would accept.
    struct HugeDaemon;

    impl MeshDaemon for HugeDaemon {
        fn name(&self) -> &str {
            "huge"
        }
        fn requirements(&self) -> CapabilityFilter {
            CapabilityFilter::default()
        }
        fn process(&mut self, _event: &CausalEvent) -> Result<Vec<Bytes>, DaemonError> {
            Ok(vec![])
        }
        fn snapshot(&self) -> Option<Bytes> {
            let max = crate::adapter::net::compute::MAX_SNAPSHOT_SIZE;
            Some(Bytes::from(vec![1; max]))
        }
        fn restore(&mut self, _state: Bytes) -> Result<(), DaemonError> {
            Ok(())
        }
    }

    /// A snapshot too large to migrate fails the migration where it starts,
    /// on a local source and on a remote one, and leaves the daemon free. It
    /// used to be sent, and the migration waited for an answer for ever.
    #[test]
    fn a_snapshot_too_large_to_migrate_fails_at_once() {
        let reg = Arc::new(DaemonRegistry::new());
        let kp = EntityKeypair::generate();
        let origin = kp.origin_hash();
        let host = DaemonHost::new(Box::new(HugeDaemon), kp, DaemonHostConfig::default());
        reg.register(host).unwrap();
        let source = Arc::new(MigrationSourceHandler::new(reg.clone()));
        let orch = MigrationOrchestrator::new(reg.clone(), 0x1111);
        let orch = Arc::new(orch.with_source_handler(source.clone()));
        let target = Arc::new(MigrationTargetHandler::new(reg.clone()));

        let refused = orch.start_migration(origin, 0x1111, 0x2222);
        assert!(
            matches!(refused, Err(MigrationError::SnapshotTooLarge { .. })),
            "{refused:?}"
        );
        assert!(!orch.is_migrating(origin) && !source.is_migrating(origin));

        let handler = MigrationSubprotocolHandler::new(orch, source.clone(), target, 0x1111);
        let take = wire::encode(&MigrationMessage::TakeSnapshot {
            daemon_origin: origin,
            target_node: 0x2222,
        });
        let outbound = handler.handle_message(&take.unwrap(), 0x1111).unwrap();
        assert_eq!(outbound.len(), 1);
        let reply = wire::decode(&outbound[0].payload).unwrap();
        let MigrationMessage::MigrationFailed { reason, .. } = reply else {
            panic!("expected MigrationFailed");
        };
        assert!(reason.to_string().contains("too large"), "{reason}");
        assert!(!source.is_migrating(origin));
    }

    #[test]
    fn test_handle_take_snapshot() {
        let (handler, _reg, origin) = setup();

        let msg = MigrationMessage::TakeSnapshot {
            daemon_origin: origin,
            target_node: 0x2222,
        };
        let encoded = wire::encode(&msg).unwrap();

        // Orchestrated locally. This test used to drive the message
        // from a remote 0x3333 and assert a snapshot came back — i.e.
        // it asserted the AUTH-01 behaviour, that an arbitrary peer
        // can snapshot a local daemon. The dispatch mechanics it
        // actually covers are unchanged; only the sender moved to one
        // the default policy permits. `MigrationOrchestratorPolicy`'s
        // own tests cover the remote-sender cases.
        let outbound = handler.handle_message(&encoded, 0x1111).unwrap();
        assert!(!outbound.is_empty());

        // Should get SnapshotReady back
        let reply = wire::decode(&outbound[0].payload).unwrap();
        match reply {
            MigrationMessage::SnapshotReady { daemon_origin, .. } => {
                assert_eq!(daemon_origin, origin);
            }
            _ => panic!("expected SnapshotReady"),
        }
    }

    /// Regression (Cubic-AI P2): `maybe_seal_envelope` used to
    /// swallow seal-crypto errors (e.g. a public-only source
    /// keypair) and return the **unsealed** snapshot to the caller,
    /// downgrading identity transport silently. Any target that
    /// relied on the envelope to supply the daemon keypair
    /// (`expect_migration` placeholder + no out-of-band keypair)
    /// would then fail to restore, or — worse — restore under a
    /// stale fallback keypair and produce mis-signed outputs.
    ///
    /// The fix makes the helper return `Result` and propagate seal
    /// failures as `MigrationError::StateFailed`. Callers abort
    /// rather than ship an unsealed snapshot they didn't ask for.
    ///
    /// This test stages the exact failure mode: register a daemon
    /// with a public-only `EntityKeypair`, install an identity
    /// context that successfully resolves the target's static, then
    /// ask `maybe_seal_envelope` to seal. The underlying crypto
    /// rejects (public-only can't sign the attestation) and the
    /// helper must surface it.
    #[test]
    fn maybe_seal_envelope_propagates_seal_failures() {
        use crate::adapter::net::identity::IdentityEnvelope;
        use crate::adapter::net::state::snapshot::StateSnapshot;
        use x25519_dalek::{PublicKey as X25519Pub, StaticSecret as X25519Secret};

        // Target's X25519 static — arbitrary fresh key.
        let mut seed = [0u8; 32];
        getrandom::fill(&mut seed).unwrap();
        let target_priv = X25519Secret::from(seed);
        let target_pub = *X25519Pub::from(&target_priv).as_bytes();
        let target_node_id: u64 = 0x2222;

        // Daemon keypair: generate a real one for the entity_id,
        // then strip the signing half via `public_only`. The
        // registry will hand this out; the seal will try to sign
        // the attestation transcript and fail.
        let real_kp = EntityKeypair::generate();
        let origin_hash = real_kp.origin_hash();
        let public_only_kp = EntityKeypair::public_only(real_kp.entity_id().clone());
        assert!(
            public_only_kp.is_read_only(),
            "fixture: must be public-only",
        );

        // Register a DaemonHost using the public-only keypair so
        // `source_handler_registry_keypair` → `daemon_keypair`
        // returns it. The daemon body is irrelevant.
        let reg = Arc::new(DaemonRegistry::new());
        let host = DaemonHost::new(
            Box::new(TestDaemon { value: 0 }),
            public_only_kp,
            DaemonHostConfig::default(),
        );
        reg.register(host).unwrap();

        // Build a matching snapshot the normal way — same origin,
        // same entity_id.
        let snapshot = StateSnapshot {
            version: crate::adapter::net::state::snapshot::SNAPSHOT_VERSION,
            entity_id: real_kp.entity_id().clone(),
            chain_link: crate::adapter::net::state::causal::CausalLink {
                origin_hash,
                horizon_encoded: 0,
                sequence: 0,
                parent_hash: 0,
            },
            through_seq: 0,
            state: Bytes::from_static(&[0u8; 8]),
            horizon: Default::default(),
            created_at: 0,
            bindings_bytes: Vec::new(),
            identity_envelope: None,
            head_payload: None,
        };

        // Wire the identity context so `peer_static_lookup` returns
        // the target pub — i.e., every prerequisite is satisfied.
        // The unseal closure isn't exercised on the source path.
        let unseal_snapshot: EnvelopeUnsealFn =
            Arc::new(move |snap: &StateSnapshot| snap.open_identity_envelope(&target_priv));
        let peer_static_lookup: Arc<dyn Fn(u64) -> Option<[u8; 32]> + Send + Sync> =
            Arc::new(move |nid| {
                if nid == target_node_id {
                    Some(target_pub)
                } else {
                    None
                }
            });
        let ctx = MigrationIdentityContext {
            unseal_snapshot,
            peer_static_lookup,
        };

        let orch = Arc::new(MigrationOrchestrator::new(reg.clone(), 0x1111));
        let source = Arc::new(MigrationSourceHandler::new(reg.clone()));
        let target = Arc::new(MigrationTargetHandler::new(reg));
        let handler = MigrationSubprotocolHandler::with_hooks(
            orch,
            source,
            target,
            0x1111,
            MigrationHandlerHooks {
                identity: Some(ctx),
                ..Default::default()
            },
        );

        // With all prerequisites satisfied but crypto guaranteed to
        // fail (public-only keypair can't attest), the helper must
        // surface an error — not return the unsealed snapshot.
        let err = handler
            .maybe_seal_envelope(snapshot, origin_hash, target_node_id)
            .expect_err(
                "public-only daemon keypair must fail to seal; silently returning the \
                 unsealed snapshot breaks the identity-transport guarantee",
            );
        match err {
            MigrationError::StateFailed(ref msg) => {
                assert!(
                    msg.contains("envelope seal failed"),
                    "expected 'envelope seal failed' in message, got: {msg}",
                );
                assert!(
                    msg.contains(&format!("{origin_hash:#x}")),
                    "expected origin_hash in message, got: {msg}",
                );
            }
            other => panic!("expected StateFailed, got {other:?}"),
        }

        // Belt-and-braces: the unsealed-fallback path (no context)
        // still works — proves this test isn't accidentally
        // asserting `maybe_seal_envelope` always errors.
        let handler_no_ctx = MigrationSubprotocolHandler::new(
            Arc::new(MigrationOrchestrator::new(
                Arc::new(DaemonRegistry::new()),
                0x1111,
            )),
            Arc::new(MigrationSourceHandler::new(Arc::new(DaemonRegistry::new()))),
            Arc::new(MigrationTargetHandler::new(Arc::new(DaemonRegistry::new()))),
            0x1111,
        );
        let snapshot2 = StateSnapshot {
            version: crate::adapter::net::state::snapshot::SNAPSHOT_VERSION,
            entity_id: real_kp.entity_id().clone(),
            chain_link: crate::adapter::net::state::causal::CausalLink {
                origin_hash,
                horizon_encoded: 0,
                sequence: 0,
                parent_hash: 0,
            },
            through_seq: 0,
            state: Bytes::from_static(&[0u8; 8]),
            horizon: Default::default(),
            created_at: 0,
            bindings_bytes: Vec::new(),
            identity_envelope: None,
            head_payload: None,
        };
        let passthrough = handler_no_ctx
            .maybe_seal_envelope(snapshot2, origin_hash, target_node_id)
            .expect("no ctx = ok unchanged");
        assert!(passthrough.identity_envelope.is_none());
        let _ = IdentityEnvelope::new; // silence unused import
    }

    /// Regression (Cubic-AI P1): seal failure inside the
    /// `TakeSnapshot` dispatcher path was propagated as a
    /// dispatcher error via `?`, leaving the source's
    /// `start_snapshot` record in place AND starving the remote
    /// orchestrator — it's waiting for a `SnapshotReady` that
    /// will never arrive.
    ///
    /// The fix converts seal failures into a `MigrationFailed`
    /// wire reply back to the orchestrator, aborts the local
    /// source-handler record, and returns the single-message
    /// outbound so the caller dispatches it normally.
    ///
    /// Test: construct a public-only daemon keypair (seal will
    /// fail at attestation), wire an identity context that
    /// surfaces the target's static, drive the handler with a
    /// `TakeSnapshot` message. Assert:
    /// 1. `handle_message` returns `Ok(outbound)` — no bubble-up.
    /// 2. The outbound contains exactly one `MigrationFailed`
    ///    addressed to the originator (`from_node`).
    /// 3. The `source_handler` no longer tracks this daemon
    ///    (abort ran).
    #[test]
    fn take_snapshot_seal_failure_emits_migration_failed_reply() {
        use crate::adapter::net::state::snapshot::StateSnapshot;
        use x25519_dalek::{PublicKey as X25519Pub, StaticSecret as X25519Secret};

        // Target static for the context's peer lookup. The value
        // isn't exercised by the seal (it fails at attestation
        // first due to public-only keypair), but the context needs
        // a non-None for the lookup or it'd short-circuit before
        // hitting the seal at all.
        let mut x25519_seed = [0u8; 32];
        getrandom::fill(&mut x25519_seed).unwrap();
        let target_priv = X25519Secret::from(x25519_seed);
        let target_pub = *X25519Pub::from(&target_priv).as_bytes();
        let target_node_id: u64 = 0x2222;
        let orchestrator_node_id: u64 = 0x3333;

        // Daemon registered with a public-only keypair — seal's
        // attestation step needs the signing half, so this guarantees
        // `maybe_seal_envelope` returns Err once the seal runs.
        let real_kp = EntityKeypair::generate();
        let origin = real_kp.origin_hash();
        let public_only_kp = EntityKeypair::public_only(real_kp.entity_id().clone());

        let reg = Arc::new(DaemonRegistry::new());
        let host = DaemonHost::new(
            Box::new(TestDaemon { value: 7 }),
            public_only_kp,
            DaemonHostConfig::default(),
        );
        reg.register(host).unwrap();

        let unseal: EnvelopeUnsealFn =
            Arc::new(move |snap: &StateSnapshot| snap.open_identity_envelope(&target_priv));
        let peer_static_lookup: Arc<dyn Fn(u64) -> Option<[u8; 32]> + Send + Sync> =
            Arc::new(move |nid| {
                if nid == target_node_id {
                    Some(target_pub)
                } else {
                    None
                }
            });
        let ctx = MigrationIdentityContext {
            unseal_snapshot: unseal,
            peer_static_lookup,
        };

        let orch = Arc::new(MigrationOrchestrator::new(reg.clone(), 0x1111));
        let source = Arc::new(MigrationSourceHandler::new(reg.clone()));
        let target = Arc::new(MigrationTargetHandler::new(reg));
        let handler = MigrationSubprotocolHandler::with_hooks(
            orch,
            source.clone(),
            target,
            0x1111,
            MigrationHandlerHooks {
                identity: Some(ctx),
                // This test is about seal failure, not authority, so
                // the fictional orchestrator has to get past the
                // `TakeSnapshot` gate to reach the seal at all.
                orchestrator_policy: MigrationOrchestratorPolicy::allowlist([orchestrator_node_id]),
                ..Default::default()
            },
        );

        // Drive a `TakeSnapshot` from the fictional orchestrator.
        let msg = MigrationMessage::TakeSnapshot {
            daemon_origin: origin,
            target_node: target_node_id,
        };
        let encoded = wire::encode(&msg).unwrap();
        let outbound = handler
            .handle_message(&encoded, orchestrator_node_id)
            .expect("seal failure must not bubble up as dispatcher error");

        // Exactly one message back, addressed to the orchestrator
        // that sent TakeSnapshot.
        assert_eq!(
            outbound.len(),
            1,
            "expected single MigrationFailed reply, got {} messages",
            outbound.len(),
        );
        assert_eq!(outbound[0].dest_node, orchestrator_node_id);

        let reply = wire::decode(&outbound[0].payload).unwrap();
        match reply {
            MigrationMessage::MigrationFailed {
                daemon_origin,
                reason,
            } => {
                assert_eq!(daemon_origin, origin);
                let reason_msg = format!("{reason}");
                assert!(
                    reason_msg.contains("identity envelope seal failed"),
                    "expected seal-failure reason, got: {reason_msg}",
                );
            }
            other => panic!("expected MigrationFailed, got {other:?}"),
        }

        // Source-handler record was aborted — the pre-fix code
        // left this in place indefinitely.
        assert!(
            source.phase(origin).is_none(),
            "source_handler must have cleared its record for {origin:#x} after a failed TakeSnapshot",
        );
    }

    #[test]
    fn test_handle_migration_failed() {
        let (handler, _reg, origin) = setup();

        let msg = MigrationMessage::MigrationFailed {
            daemon_origin: origin,
            reason: crate::adapter::net::compute::MigrationFailureReason::StateFailed(
                "test failure".into(),
            ),
        };
        let encoded = wire::encode(&msg).unwrap();

        // Should not error — just cleans up
        let outbound = handler.handle_message(&encoded, 0x3333).unwrap();
        assert!(outbound.is_empty());
    }

    /// Regression for a test that the SDK-level suite could not
    /// honestly exercise: when the factory registry carries a
    /// pre-provisioned **fallback keypair** AND the snapshot carries
    /// a **valid identity envelope**, the envelope's keypair must
    /// win. The SDK test that used to assert this could only register
    /// a fallback keyed by the envelope's own `origin_hash`, because
    /// `origin_hash` is derived from the keypair bytes — there's no
    /// way for a user-level API to supply a "wrong" keypair at a
    /// given `origin_hash`.
    ///
    /// This unit test reaches directly into `resolve_restore_keypair`
    /// with two genuinely-distinct keypairs and asserts the envelope
    /// overrides. If someone later flips the resolution order (e.g.
    /// preferring the fallback for some misguided "backward-
    /// compatibility" reason), this test trips.
    #[test]
    fn envelope_keypair_overrides_fallback_placeholder() {
        use crate::adapter::net::identity::IdentityEnvelope;
        use crate::adapter::net::state::causal::CausalLink;
        use crate::adapter::net::state::snapshot::StateSnapshot;
        use x25519_dalek::{PublicKey as X25519Pub, StaticSecret as X25519Secret};

        // Target's Noise static X25519 keypair — used to seal and
        // then unseal the envelope.
        let mut seed = [0u8; 32];
        getrandom::fill(&mut seed).unwrap();
        let target_priv = X25519Secret::from(seed);
        let target_pub = *X25519Pub::from(&target_priv).as_bytes();

        // Real source-side daemon keypair: the one that should end
        // up being used for restore.
        let real_kp = EntityKeypair::generate();
        // Wrong fallback keypair: the one that would be used if
        // someone flipped the resolution order.
        let wrong_fallback = EntityKeypair::generate();
        assert_ne!(
            real_kp.entity_id(),
            wrong_fallback.entity_id(),
            "fixture: real and fallback must differ",
        );

        let chain_link = CausalLink {
            origin_hash: real_kp.origin_hash(),
            horizon_encoded: 0,
            sequence: 0,
            parent_hash: 0,
        };
        let envelope =
            IdentityEnvelope::new(&real_kp, target_pub, &chain_link).expect("seal envelope");

        // Snapshot carrying the envelope. The envelope's origin_hash
        // matches `real_kp`; the test doesn't need the rest of the
        // snapshot to validate, only the envelope-open path.
        let snapshot = StateSnapshot {
            version: crate::adapter::net::state::snapshot::SNAPSHOT_VERSION,
            entity_id: real_kp.entity_id().clone(),
            chain_link,
            through_seq: 0,
            state: Bytes::new(),
            horizon: Default::default(),
            created_at: 0,
            bindings_bytes: Vec::new(),
            identity_envelope: Some(envelope),
            head_payload: None,
        };

        // Build a handler with an identity_context whose unseal
        // closure holds the target's private key. This mirrors what
        // `MeshNode::migration_identity_context` produces.
        let priv_for_closure = target_priv.clone();
        let unseal_snapshot: EnvelopeUnsealFn =
            Arc::new(move |snap: &StateSnapshot| snap.open_identity_envelope(&priv_for_closure));
        let peer_static_lookup: Arc<dyn Fn(u64) -> Option<[u8; 32]> + Send + Sync> =
            Arc::new(|_| None);
        let ctx = MigrationIdentityContext {
            unseal_snapshot,
            peer_static_lookup,
        };

        let reg = Arc::new(DaemonRegistry::new());
        let orch = Arc::new(MigrationOrchestrator::new(reg.clone(), 0x1111));
        let source = Arc::new(MigrationSourceHandler::new(reg.clone()));
        let target = Arc::new(MigrationTargetHandler::new(reg));
        let handler = MigrationSubprotocolHandler::with_hooks(
            orch,
            source,
            target,
            0x1111,
            MigrationHandlerHooks {
                identity: Some(ctx),
                ..Default::default()
            },
        );

        // Both envelope and fallback present — envelope wins.
        let resolved = handler
            .resolve_restore_keypair(&snapshot, Some(&wrong_fallback))
            .expect("resolve");
        assert_eq!(
            resolved.entity_id(),
            real_kp.entity_id(),
            "envelope's keypair must win over the pre-provisioned fallback — \
             flipping this order silently downgrades identity transport to \
             whatever the factory registry was pre-populated with",
        );
        assert_ne!(
            resolved.entity_id(),
            wrong_fallback.entity_id(),
            "fallback must NOT leak through when the envelope is valid",
        );

        // Sanity: with no envelope on the snapshot, fallback is
        // returned verbatim. Proves the `Some(envelope) → envelope`
        // branch above wasn't passing by coincidence.
        let snapshot_no_envelope = StateSnapshot {
            identity_envelope: None,
            head_payload: None,
            ..snapshot.clone()
        };
        let resolved_fallback = handler
            .resolve_restore_keypair(&snapshot_no_envelope, Some(&wrong_fallback))
            .expect("resolve with fallback only");
        assert_eq!(resolved_fallback.entity_id(), wrong_fallback.entity_id());
    }

    /// Regression (Cubic-AI P2): once an identity envelope is
    /// present on the snapshot, resolution must commit to
    /// envelope transport. A misbehaving `unseal_snapshot` that
    /// returns `Ok(None)` — e.g., a partially-implemented or
    /// buggy custom closure — previously made the dispatcher
    /// fall through to the pre-provisioned fallback keypair,
    /// silently downgrading a migration the caller had opted
    /// into envelope transport for.
    ///
    /// The fix treats `Ok(None)` from a present-envelope snapshot
    /// as a terminal error, matching the policy for an explicit
    /// `Err(...)` from unseal.
    ///
    /// Test: construct a snapshot that carries an envelope, wire
    /// an identity context whose `unseal_snapshot` ignores the
    /// snapshot entirely and returns `Ok(None)`. Provide a
    /// (wrong) fallback keypair. The resolver must refuse,
    /// returning `Err(...)` — not the fallback.
    #[test]
    fn envelope_present_but_unseal_returns_none_fails_rather_than_fallback() {
        use crate::adapter::net::identity::IdentityEnvelope;
        use crate::adapter::net::state::snapshot::StateSnapshot;
        use x25519_dalek::{PublicKey as X25519Pub, StaticSecret as X25519Secret};

        // Fresh X25519 keypair — seal recipient.
        let mut seed = [0u8; 32];
        getrandom::fill(&mut seed).unwrap();
        let target_priv = X25519Secret::from(seed);
        let target_pub = *X25519Pub::from(&target_priv).as_bytes();

        // Real daemon keypair: builds a valid envelope so the
        // snapshot is well-formed from the wire's perspective.
        let real_kp = EntityKeypair::generate();
        let chain_link = crate::adapter::net::state::causal::CausalLink {
            origin_hash: real_kp.origin_hash(),
            horizon_encoded: 0,
            sequence: 0,
            parent_hash: 0,
        };
        let envelope =
            IdentityEnvelope::new(&real_kp, target_pub, &chain_link).expect("seal envelope");

        let snapshot = StateSnapshot {
            version: crate::adapter::net::state::snapshot::SNAPSHOT_VERSION,
            entity_id: real_kp.entity_id().clone(),
            chain_link,
            through_seq: 0,
            state: Bytes::new(),
            horizon: Default::default(),
            created_at: 0,
            bindings_bytes: Vec::new(),
            identity_envelope: Some(envelope),
            head_payload: None,
        };

        // Misbehaving unsealer: always returns `Ok(None)`, even
        // when handed a snapshot with a real envelope. Simulates
        // a partial implementation or a bug that would have
        // triggered the silent-downgrade previously.
        let unseal_snapshot: EnvelopeUnsealFn = Arc::new(|_snap: &StateSnapshot| Ok(None));
        let peer_static_lookup: Arc<dyn Fn(u64) -> Option<[u8; 32]> + Send + Sync> =
            Arc::new(|_| None);
        let ctx = MigrationIdentityContext {
            unseal_snapshot,
            peer_static_lookup,
        };

        let reg = Arc::new(DaemonRegistry::new());
        let orch = Arc::new(MigrationOrchestrator::new(reg.clone(), 0x1111));
        let source = Arc::new(MigrationSourceHandler::new(reg.clone()));
        let target = Arc::new(MigrationTargetHandler::new(reg));
        let handler = MigrationSubprotocolHandler::with_hooks(
            orch,
            source,
            target,
            0x1111,
            MigrationHandlerHooks {
                identity: Some(ctx),
                ..Default::default()
            },
        );

        // Fallback would have "succeeded" (wrong keypair, but
        // syntactically present) pre-fix. Post-fix the resolver
        // rejects because the envelope-present invariant commits
        // us to envelope transport.
        let wrong_fallback = EntityKeypair::generate();
        let err = handler
            .resolve_restore_keypair(&snapshot, Some(&wrong_fallback))
            .expect_err(
                "envelope present + unseal Ok(None) must fail; silently \
                 returning the fallback downgrades identity transport",
            );
        assert!(
            err.contains("refusing to fall back"),
            "expected 'refusing to fall back' in error message, got: {err}",
        );
    }

    /// CR-24: pin the no-per-daemon-coupling invariant for
    /// `StandbyGroup` and `CapabilityIndex`. The audit suggested
    /// the `MigrationFailed` arm needed teardown for both
    /// subsystems; investigation showed neither holds
    /// per-daemon migration-coupled state today (see the comment
    /// block at the MigrationFailed arm). This test fires loudly
    /// if a future change introduces such coupling, signalling
    /// that the maintainer MUST wire teardown into the arm.
    ///
    /// Mechanism: scan the source files for the canonical coupling
    /// shapes — `daemon_origin` field on `StandbyGroup` /
    /// `CapabilityIndex`, or migration-handler import of either
    /// type. Any match indicates the contract has changed and
    /// `migration_handler.rs:MigrationFailed` likely needs to
    /// call cleanup on the new state.
    #[test]
    fn cr24_no_per_daemon_migration_coupling_in_standby_or_capability() {
        let standby_src = include_str!("../compute/standby_group.rs");
        let capability_src = include_str!("../behavior/capability.rs");

        // Cubic P2: strip both line comments (`// ...`) AND block
        // comments (`/* ... */`, including `/** ... */` doc
        // comments) before scanning. The earlier filter only
        // skipped `//` lines, so a token mention inside
        // `/** ... */` would falsely trip the regression. We
        // strip block-comment ranges first; the per-line filter
        // then handles the line-comment case.
        fn strip_comments(src: &str) -> String {
            let bytes = src.as_bytes();
            let mut out = Vec::with_capacity(bytes.len());
            let mut i = 0;
            while i < bytes.len() {
                // Skip block comment.
                if i + 1 < bytes.len() && bytes[i] == b'/' && bytes[i + 1] == b'*' {
                    i += 2;
                    while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                        // Preserve newlines so per-line scanning still aligns.
                        if bytes[i] == b'\n' {
                            out.push(b'\n');
                        }
                        i += 1;
                    }
                    if i + 1 < bytes.len() {
                        i += 2; // skip closing */
                    }
                    continue;
                }
                out.push(bytes[i]);
                i += 1;
            }
            String::from_utf8_lossy(&out).into_owned()
        }

        let capability_clean = strip_comments(capability_src);
        let standby_clean = strip_comments(standby_src);

        // CapabilityIndex must NOT index by daemon_origin. Pinned
        // separately because it's the audit's specific claim.
        let capability_uses_daemon_origin = capability_clean.lines().any(|line| {
            let trimmed = line.trim_start();
            !trimmed.starts_with("//") && trimmed.contains("daemon_origin")
        });
        assert!(
            !capability_uses_daemon_origin,
            "CR-24 regression: CapabilityIndex now references `daemon_origin` in \
             non-comment source. The audit's CR-24 concern was that capabilities \
             tied to a migrating daemon need teardown on MigrationFailed. With \
             this new coupling the migration_handler MUST call \
             `capability_index.cleanup_origin(daemon_origin)` (or equivalent) \
             in the MigrationFailed arm. Add the call AND update this test."
        );

        // StandbyGroup must NOT have an "in-flight migration
        // promotion" field. The audit's scenario was "promotion
        // mid-flight" — for that to be a real concern, there
        // would need to be a state field (e.g. `pending_promotion:
        // Option<...>`) that survives across multiple migration-
        // handler dispatches.
        let standby_has_pending = standby_clean.lines().any(|line| {
            let trimmed = line.trim_start();
            if trimmed.starts_with("//") {
                return false;
            }
            trimmed.contains("pending_promotion")
                || trimmed.contains("migration_in_flight")
                || trimmed.contains("in_migration:")
        });
        assert!(
            !standby_has_pending,
            "CR-24 regression: StandbyGroup now has a pending-promotion or \
             in-migration field. The audit's CR-24 concern was that a mid- \
             flight standby promotion needs teardown on MigrationFailed. With \
             this new coupling the migration_handler MUST call rollback on \
             StandbyGroup in the MigrationFailed arm. Add the rollback call \
             AND update this test."
        );
    }

    // ── AUTH-01: source-side orchestrator authority ──────────────
    //
    // `TakeSnapshot` is the message that establishes the orchestrator
    // binding, so it cannot be checked against a recorded principal
    // the way `SnapshotReady` / `CleanupComplete` / `ActivateTarget`
    // are. Before this gate existed, the first admitted peer to send
    // one became the trusted orchestrator for that daemon — and
    // handling it returns the daemon's snapshot to the sender and,
    // under identity transport, seals the daemon's private Ed25519
    // seed to whatever `target_node` the sender named.

    /// Build a source-side fixture: one registered stateful daemon
    /// plus an identity context whose `peer_static_lookup` counts how
    /// many times it is consulted.
    ///
    /// The counter is the sharp part. Asserting only "no
    /// `SnapshotReady` came back" would still pass if the gate ran
    /// after `maybe_seal_envelope` — the snapshot and the seal would
    /// both have happened and merely not been sent. A lookup count of
    /// zero proves the source never even picked a seal recipient, so
    /// no key material was prepared for the caller.
    fn authority_fixture(
        local_node_id: u64,
        policy: MigrationOrchestratorPolicy,
    ) -> (
        MigrationSubprotocolHandler,
        Arc<MigrationSourceHandler>,
        Arc<DaemonRegistry>,
        u64,
        Arc<std::sync::atomic::AtomicUsize>,
    ) {
        use crate::adapter::net::state::snapshot::StateSnapshot;
        use std::sync::atomic::AtomicUsize;
        use x25519_dalek::{PublicKey as X25519Pub, StaticSecret as X25519Secret};

        let mut seed = [0u8; 32];
        getrandom::fill(&mut seed).unwrap();
        let attacker_priv = X25519Secret::from(seed);
        let attacker_pub = *X25519Pub::from(&attacker_priv).as_bytes();

        let kp = EntityKeypair::generate();
        let origin = kp.origin_hash();
        let reg = Arc::new(DaemonRegistry::new());
        reg.register(DaemonHost::new(
            Box::new(TestDaemon { value: 42 }),
            kp,
            DaemonHostConfig::default(),
        ))
        .unwrap();

        let lookups = Arc::new(AtomicUsize::new(0));
        let lookups_for_ctx = lookups.clone();
        let ctx = MigrationIdentityContext {
            unseal_snapshot: Arc::new(move |snap: &StateSnapshot| {
                snap.open_identity_envelope(&attacker_priv)
            }),
            // Hands out a usable static for ANY node — the most
            // permissive lookup possible, so a seal that gets this
            // far always succeeds in picking a recipient.
            peer_static_lookup: Arc::new(move |_nid| {
                lookups_for_ctx.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Some(attacker_pub)
            }),
        };

        let orch = Arc::new(MigrationOrchestrator::new(reg.clone(), local_node_id));
        let source = Arc::new(MigrationSourceHandler::new(reg.clone()));
        let target = Arc::new(MigrationTargetHandler::new(reg.clone()));
        let handler = MigrationSubprotocolHandler::with_hooks(
            orch,
            source.clone(),
            target,
            local_node_id,
            MigrationHandlerHooks {
                identity: Some(ctx),
                orchestrator_policy: policy,
                ..Default::default()
            },
        );
        (handler, source, reg, origin, lookups)
    }

    fn take_snapshot_bytes(daemon_origin: u64, target_node: u64) -> Vec<u8> {
        wire::encode(&MigrationMessage::TakeSnapshot {
            daemon_origin,
            target_node,
        })
        .unwrap()
    }

    /// RED witness for AUTH-01. An admitted-but-unapproved peer names
    /// itself as `target_node` and asks for a daemon's snapshot.
    ///
    /// Pre-fix this returned `SnapshotReady` chunks addressed to the
    /// attacker, carrying the daemon's state and an identity envelope
    /// sealed to the attacker's X25519 key. Post-fix the request is
    /// refused before any of that happens.
    #[test]
    fn migration_take_snapshot_rejects_unapproved_orchestrator() {
        let local: u64 = 0x1111;
        let attacker: u64 = 0xBAD5;
        let (handler, source, reg, origin, lookups) =
            authority_fixture(local, MigrationOrchestratorPolicy::LocalOnly);

        let outbound = handler
            .handle_message(&take_snapshot_bytes(origin, attacker), attacker)
            .expect("a refusal is an answer, not a dispatcher error");

        // 1. Nothing carrying daemon state goes anywhere.
        for frame in &outbound {
            match wire::decode(&frame.payload).unwrap() {
                MigrationMessage::SnapshotReady { .. } => panic!(
                    "unapproved orchestrator {attacker:#x} received a SnapshotReady — \
                     this is the AUTH-01 disclosure"
                ),
                MigrationMessage::MigrationFailed { .. } => {}
                other => panic!("unexpected reply to a refused TakeSnapshot: {other:?}"),
            }
        }

        // 2. Exactly one refusal, addressed to the caller.
        assert_eq!(outbound.len(), 1, "expected a single MigrationFailed reply");
        assert_eq!(outbound[0].dest_node, attacker);
        match wire::decode(&outbound[0].payload).unwrap() {
            MigrationMessage::MigrationFailed { reason, .. } => {
                let msg = format!("{reason}");
                assert!(
                    msg.contains("not an authorized orchestrator"),
                    "refusal should name the reason so a misconfigured operator can \
                     diagnose it; got: {msg}"
                );
            }
            other => panic!("expected MigrationFailed, got {other:?}"),
        }

        // 3. No seal recipient was ever looked up — no key material
        //    was prepared for the caller.
        assert_eq!(
            lookups.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "peer_static_lookup ran during a refused TakeSnapshot, so the source got \
             far enough to pick an identity-envelope recipient"
        );

        // 4. No migration state was recorded. A refusal that still
        //    claimed the origin would let any peer wedge the daemon
        //    against its legitimate orchestrator with AlreadyMigrating.
        assert!(
            source.phase(origin).is_none(),
            "refused TakeSnapshot left source-side migration state behind"
        );

        // 5. The daemon is untouched and still hosted.
        assert!(reg.contains(origin), "daemon must remain registered");

        // 6. The legitimate orchestrator is not locked out afterwards.
        let recovery = handler
            .handle_message(&take_snapshot_bytes(origin, 0x2222), local)
            .expect("local orchestrator must still be able to migrate");
        assert!(
            recovery.iter().any(|f| matches!(
                wire::decode(&f.payload),
                Ok(MigrationMessage::SnapshotReady { .. })
            )),
            "the attacker's refused attempt must not poison the real migration path"
        );
    }

    /// Positive control: the operator-nominated orchestrator is
    /// served. A gate that refused everyone would pass the RED test
    /// above while breaking migration entirely.
    #[test]
    fn migration_take_snapshot_accepts_allowlisted_orchestrator() {
        let control_plane: u64 = 0xC0FFEE;
        let (handler, source, _reg, origin, lookups) = authority_fixture(
            0x1111,
            MigrationOrchestratorPolicy::allowlist([control_plane]),
        );

        let outbound = handler
            .handle_message(&take_snapshot_bytes(origin, 0x2222), control_plane)
            .expect("allowlisted orchestrator must be served");

        assert!(
            outbound.iter().any(|f| matches!(
                wire::decode(&f.payload),
                Ok(MigrationMessage::SnapshotReady { .. })
            )),
            "allowlisted orchestrator got no SnapshotReady"
        );
        assert!(
            lookups.load(std::sync::atomic::Ordering::SeqCst) > 0,
            "the accepted path should have consulted peer_static_lookup to seal"
        );
        assert!(
            source.phase(origin).is_some(),
            "accepted TakeSnapshot must record source-side migration state"
        );
    }

    /// A locally-orchestrated migration still works under the
    /// fail-closed default: the dispatcher's loopback path delivers
    /// self-addressed messages with `from_node == local_node_id`.
    #[test]
    fn migration_take_snapshot_from_local_node_survives_local_only() {
        let local: u64 = 0x1111;
        let (handler, _source, _reg, origin, _lookups) =
            authority_fixture(local, MigrationOrchestratorPolicy::LocalOnly);

        let outbound = handler
            .handle_message(&take_snapshot_bytes(origin, 0x2222), local)
            .expect("local orchestration must survive the default policy");
        assert!(
            outbound.iter().any(|f| matches!(
                wire::decode(&f.payload),
                Ok(MigrationMessage::SnapshotReady { .. })
            )),
            "LocalOnly must not break a migration this node orchestrates itself"
        );
    }

    /// The policy's own truth table, including the two cases most
    /// likely to be got wrong by a later edit.
    #[test]
    fn orchestrator_policy_permits_only_what_it_names() {
        let local: u64 = 0x1111;
        let other: u64 = 0x2222;

        let local_only = MigrationOrchestratorPolicy::LocalOnly;
        assert!(local_only.permits(local, local));
        assert!(!local_only.permits(other, local));

        let allowed = MigrationOrchestratorPolicy::allowlist([other]);
        assert!(allowed.permits(other, local));
        assert!(allowed.permits(local, local), "local is always permitted");
        assert!(!allowed.permits(0x3333, local));

        // An empty allowlist is the unconfigured case. It must mean
        // "nobody remote", not "everybody" — otherwise an operator
        // who writes the config key but leaves the list empty gets
        // the wide-open behaviour they were trying to close.
        let empty = MigrationOrchestratorPolicy::allowlist([]);
        assert!(!empty.permits(other, local));
        assert!(empty.permits(local, local));

        let any = MigrationOrchestratorPolicy::AnyAdmittedPeer;
        assert!(any.permits(other, local));
        assert!(any.permits(local, local));

        // Default must be the fail-closed variant. If someone
        // reorders the enum or moves `#[default]`, every deployment
        // that never set a policy silently reopens AUTH-01.
        assert!(!MigrationOrchestratorPolicy::default().permits(other, local));
    }
}
