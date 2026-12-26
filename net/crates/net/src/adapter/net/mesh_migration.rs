//! The node's side of daemon migration: carrying the messages of the
//! migration handler (`docs/internal/plans/MIGRATION_RELIABLE_TRANSPORT_PLAN.md`).
//!
//! The handler takes a message and returns the messages to send. It runs user
//! code (`snapshot()`, `restore()`) over up to 64 MiB of state, so it must not
//! run on the ingress task, where it would hold up every peer. Each daemon
//! that is migrating has a queue and one task working through it, so one
//! migration's messages are handled in the order they came, one at a time,
//! and another migration's do not wait for them.
//!
//! What goes to a peer has a queue for each daemon too, and a reliable stream
//! of its own: one lost packet used to end a migration, and a snapshot is
//! thousands of them.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::Ordering;
use std::sync::{Arc, OnceLock, Weak};
use std::time::Duration;

use bytes::Bytes;
use parking_lot::Mutex;
use tokio::sync::Notify;

use super::MeshNode;
use crate::adapter::net::behavior::fold::capability::capability_tags_for;
use crate::adapter::net::behavior::fold::{CapabilityFold, Fold};
use crate::adapter::net::compute::large_moves::{
    limit_in_tag, FetchOrder, MigrationNode, MAX_LOG_TAG_PREFIX, MAX_SNAPSHOT_TAG_PREFIX,
    SNAPSHOT_REF_TAG,
};
use crate::adapter::net::compute::large_snapshot::{ChunkCipher, ChunkList, SnapshotRef};
use crate::adapter::net::compute::orchestrator::{wire, MAX_PENDING_REASSEMBLY_BYTES};
use crate::adapter::net::compute::{MigrationError, MigrationMessage, SUBPROTOCOL_MIGRATION};
use crate::adapter::net::stream::{Reliability, StreamConfig, StreamError};
use crate::adapter::net::stream_handle::Stream;
use crate::adapter::net::subprotocol::{MigrationSubprotocolHandler, OutboundMigrationMessage};

/// Announced by a node that acknowledges and orders the packets of the
/// migration subprotocol. A peer that does not announce it gets datagrams.
pub(super) const MIGRATION_STREAM_TAG: &str = "net.compute.migration_stream@1";

/// How much of a snapshot may be on its way to one peer. The receiver opens
/// its half with the same, to have room for what arrives behind a lost packet.
pub(super) const STREAM_WINDOW_BYTES: u32 = 512 * 1024;

/// How long a stream stays open for the next message of its migration.
const STREAM_LINGER: Duration = Duration::from_secs(5);

/// How long to wait, after that, for the peer to acknowledge the last one.
const STREAM_DRAIN: Duration = Duration::from_secs(30);

/// The most bytes to hold for handlers that have not got to them, and for one
/// daemon on its way to one peer. Two whole
/// snapshots; a peer that sends more than that faster than it is handled is
/// not migrating anything.
const MAX_QUEUED_BYTES: usize = 2 * MAX_PENDING_REASSEMBLY_BYTES;

/// How many answers to its own answers a node may give. A correct handler
/// converges in a few; one that does not must not run for ever.
const MAX_LOOPBACK_HOPS: u8 = 32;

/// One message waiting for the handler.
struct Queued {
    work: Work,
    from_node: u64,
    /// How many times a message led to another to this node itself.
    hops: u8,
}

/// What the handler is given.
enum Work {
    Message(Bytes),
    /// This snapshot has been fetched, or could not be.
    #[cfg_attr(not(feature = "dataforts"), allow(dead_code))]
    Fetched {
        snapshot: Arc<SnapshotRef>,
        chunks: Result<ChunkList, String>,
    },
}

impl Work {
    /// How much it counts for [`MAX_QUEUED_BYTES`].
    fn len(&self) -> usize {
        match self {
            Self::Message(payload) => payload.len(),
            Self::Fetched { .. } => 0,
        }
    }
}

#[derive(Default)]
struct Queues {
    /// By daemon. A daemon has an entry exactly while a task works on it.
    by_daemon: HashMap<u64, VecDeque<Queued>>,
    bytes: usize,
}

/// Messages waiting for the migration handler.
#[derive(Default)]
pub(super) struct MigrationInbox {
    queues: Mutex<Queues>,
}

impl MigrationInbox {
    /// Queue a message for `daemon_origin`. Returns whether the caller has to
    /// start the daemon's task.
    fn push(&self, daemon_origin: u64, message: Queued) -> bool {
        let mut queues = self.queues.lock();
        let bytes = queues.bytes.saturating_add(message.work.len());
        if bytes > MAX_QUEUED_BYTES {
            drop(queues);
            tracing::warn!(
                origin = format!("{daemon_origin:#x}"),
                from = format!("{:#x}", message.from_node),
                "migration message dropped: {MAX_QUEUED_BYTES} bytes are waiting already",
            );
            return false;
        }
        queues.bytes = bytes;
        let mut start = false;
        let queue = queues.by_daemon.entry(daemon_origin).or_insert_with(|| {
            start = true;
            VecDeque::new()
        });
        queue.push_back(message);
        start
    }

    /// The daemon's next message. `None` ends its task.
    fn next(&self, daemon_origin: u64) -> Option<Queued> {
        let mut queues = self.queues.lock();
        let next = queues.by_daemon.get_mut(&daemon_origin)?.pop_front();
        match &next {
            Some(message) => queues.bytes -= message.work.len(),
            None => {
                queues.by_daemon.remove(&daemon_origin);
            }
        }
        next
    }
}

/// The peer and the daemon a queue of outgoing messages is for.
type Route = (u64, u64);

#[derive(Default)]
struct OutQueue {
    waiting: VecDeque<Bytes>,
    bytes: usize,
    /// How many times what was waiting was dropped for a new beginning.
    attempt: u64,
    added: Arc<Notify>,
}

/// Messages on their way to peers.
#[derive(Default)]
pub(super) struct MigrationOutbox {
    /// A route has an entry exactly while a task works on it.
    queues: Mutex<HashMap<Route, OutQueue>>,
}

impl MigrationOutbox {
    /// Queue a message. Returns whether the caller has to start the route's
    /// task.
    fn push(&self, route: Route, message: Bytes) -> bool {
        let mut queues = self.queues.lock();
        let start = !queues.contains_key(&route);
        let queue = queues.entry(route).or_default();
        if wire::starts_over(&message) {
            queue.waiting.clear();
            queue.bytes = 0;
            queue.attempt += 1;
        }
        let bytes = queue.bytes.saturating_add(message.len());
        if bytes > MAX_QUEUED_BYTES {
            tracing::warn!(
                to = format!("{:#x}", route.0),
                origin = format!("{:#x}", route.1),
                "migration message not sent: {MAX_QUEUED_BYTES} bytes are waiting already",
            );
        } else {
            queue.bytes = bytes;
            queue.waiting.push_back(message);
            queue.added.notify_one();
        }
        start
    }

    /// Whether what a source hands over in `messages` is a repeat, and the
    /// same of the last time is still waiting.
    ///
    /// The last message decides: until it has gone, another copy would only
    /// follow the first one and take as long again.
    fn hands_over_already(&self, messages: &[OutboundMigrationMessage]) -> bool {
        let mut events = messages.iter().filter(|m| wire::hands_over(&m.payload));
        let Some(last) = events.next_back() else {
            return false;
        };
        let origin = wire::daemon_origin(&last.payload).unwrap_or(0);
        let queues = self.queues.lock();
        let queue = queues.get(&(last.dest_node, origin));
        queue.is_some_and(|q| q.waiting.iter().rev().any(|m| *m == last.payload))
    }

    /// The route's next message and its attempt, waiting up to `linger`.
    async fn next(&self, route: Route, linger: Duration) -> Option<(Bytes, u64)> {
        let until = tokio::time::Instant::now() + linger;
        loop {
            let added = {
                let mut queues = self.queues.lock();
                let queue = queues.get_mut(&route)?;
                if let Some(message) = queue.waiting.pop_front() {
                    queue.bytes -= message.len();
                    return Some((message, queue.attempt));
                }
                queue.added.clone()
            };
            tokio::time::timeout_at(until, added.notified())
                .await
                .ok()?;
        }
    }

    /// Whether `attempt` has been given up for another.
    fn is_over(&self, route: Route, attempt: u64) -> bool {
        let queues = self.queues.lock();
        queues.get(&route).is_none_or(|q| q.attempt != attempt)
    }

    /// End the route's task if nothing is waiting.
    fn finish(&self, route: Route) -> bool {
        let mut queues = self.queues.lock();
        let done = queues.get(&route).is_none_or(|q| q.waiting.is_empty());
        if done {
            queues.remove(&route);
        }
        done
    }
}

/// Send the messages of one route, in order, until there are none.
async fn send_route(node: Weak<MeshNode>, outbox: Arc<MigrationOutbox>, route: Route) {
    loop {
        // Chosen once for all that follow closely, so that a message sent one
        // way cannot overtake one sent the other.
        let mut reliable = None;
        let mut stream = None;
        while let Some((message, attempt)) = outbox.next(route, STREAM_LINGER).await {
            let Some(mesh) = node.upgrade() else {
                return;
            };
            let reliable = *reliable.get_or_insert_with(|| mesh.takes_migration_streams(route.0));
            if !reliable {
                mesh.send_migration_datagram(route.0, &message).await;
                continue;
            }
            drop(mesh);
            send_reliably(&node, &outbox, route, &mut stream, message, attempt).await;
        }
        // A new stream must not overtake this one, so messages that come
        // while it drains wait for it.
        if let Some(stream) = stream {
            let _ = MeshNode::close_stream_graceful_handle_weak(&node, &stream, STREAM_DRAIN).await;
        }
        if outbox.finish(route) {
            return;
        }
    }
}

/// Send one message on `stream`, which is opened if there is none and again
/// if it has ended.
async fn send_reliably(
    node: &Weak<MeshNode>,
    outbox: &MigrationOutbox,
    route: Route,
    stream: &mut Option<Stream>,
    message: Bytes,
    attempt: u64,
) {
    let (to, daemon_origin) = route;
    let mut reopened = false;
    let events = [message];
    // The node is held for one round of retries at a time.
    while let Some(mesh) = node.upgrade() {
        if mesh.shutdown.load(Ordering::Acquire) || outbox.is_over(route, attempt) {
            return;
        }
        let open = match stream {
            Some(open) => open,
            None => match mesh.open_migration_stream(to) {
                Ok(opened) => stream.insert(opened),
                Err(e) => {
                    tracing::debug!(to = format!("{to:#x}"), error = %e, "migration message not sent");
                    return;
                }
            },
        };
        match mesh.send_with_retry(open, &events, 8).await {
            Ok(()) => {
                if events[0].first() == Some(&wire::MSG_SNAPSHOT_READY) {
                    if let Some(handler) = mesh.migration_handler.load_full() {
                        handler.orchestrator().snapshot_piece_sent(daemon_origin);
                    }
                }
                return;
            }
            Err(StreamError::Backpressure) => {}
            // The session was replaced, or the peer stopped answering.
            Err(e) if reopened => {
                tracing::debug!(to = format!("{to:#x}"), error = %e, "migration message not sent");
                *stream = None;
                return;
            }
            Err(_) => {
                *stream = None;
                reopened = true;
            }
        }
    }
}

/// Give a message to the migration handler of `node`, after those that are
/// waiting for the same daemon.
pub(super) fn receive(
    node: &Weak<MeshNode>,
    inbox: &Arc<MigrationInbox>,
    payload: Bytes,
    from_node: u64,
) {
    queue(node, inbox, payload, from_node, 0);
}

fn queue(
    node: &Weak<MeshNode>,
    inbox: &Arc<MigrationInbox>,
    payload: Bytes,
    from_node: u64,
    hops: u8,
) {
    if hops > MAX_LOOPBACK_HOPS {
        tracing::warn!("migration handler keeps answering itself; message dropped");
        return;
    }
    // Too short to name a daemon: the handler will say what is wrong with it.
    let daemon_origin = wire::daemon_origin(&payload).unwrap_or(0);
    let message = Queued {
        work: Work::Message(payload),
        from_node,
        hops,
    };
    queue_work(node, inbox, daemon_origin, message);
}

fn queue_work(
    node: &Weak<MeshNode>,
    inbox: &Arc<MigrationInbox>,
    daemon_origin: u64,
    message: Queued,
) {
    if inbox.push(daemon_origin, message) {
        tokio::spawn(work(node.clone(), Arc::clone(inbox), daemon_origin));
    }
}

/// Handle the messages of one daemon until there are none.
async fn work(node: Weak<MeshNode>, inbox: Arc<MigrationInbox>, daemon_origin: u64) {
    while let Some(message) = inbox.next(daemon_origin) {
        // Held for one message at a time, so that the queue does not keep a
        // node alive that everybody else has dropped.
        let Some(mesh) = node.upgrade() else {
            continue;
        };
        let Some(handler) = mesh.migration_handler.load_full() else {
            continue;
        };
        let hops = message.hops;
        let handled = tokio::task::spawn_blocking(move || match message.work {
            Work::Message(payload) => handler.handle_message(&payload, message.from_node),
            Work::Fetched { snapshot, chunks } => {
                handler.on_snapshot_fetched(daemon_origin, &snapshot, chunks)
            }
        });
        match handled.await {
            Ok(Ok(answers)) => mesh.queue_migration(answers, hops + 1),
            Ok(Err(e)) => tracing::warn!(error = %e, "migration handler error"),
            Err(e) => tracing::warn!(error = %e, "migration handler did not return"),
        }
    }
}

impl MeshNode {
    /// Queue what the migration handler returned: for the peers it names, or
    /// for the handler itself.
    pub(super) fn queue_migration(&self, messages: Vec<OutboundMigrationMessage>, hops: u8) {
        // Nothing is received, so no handler answers, before the node starts.
        let Some(node) = self.self_weak.get() else {
            return;
        };
        let repeats = self.migration_outbox.hands_over_already(&messages);
        for message in messages {
            if repeats && wire::hands_over(&message.payload) {
                continue;
            }
            let payload = Bytes::from(message.payload);
            if message.dest_node == self.node_id {
                queue(node, &self.migration_inbox, payload, self.node_id, hops);
            } else {
                self.queue_for_peer(node, message.dest_node, payload);
            }
        }
    }

    fn queue_for_peer(&self, node: &Weak<MeshNode>, to: u64, payload: Bytes) {
        let route = (to, wire::daemon_origin(&payload).unwrap_or(0));
        if self.migration_outbox.push(route, payload) {
            let outbox = Arc::clone(&self.migration_outbox);
            tokio::spawn(send_route(node.clone(), outbox, route));
        }
    }

    /// Send a migration message to a peer, after those already on their way
    /// to it for the same daemon.
    ///
    /// Returns once the message is queued. It travels on a reliable stream if
    /// the peer announces that it takes one, and as a datagram otherwise.
    /// Either way the migration ends by its progress timeout when the peer
    /// does not answer.
    pub async fn send_migration_message(
        &self,
        to: u64,
        message: &MigrationMessage,
    ) -> Result<(), MigrationError> {
        if !self.peers.contains_key(&to) {
            return Err(MigrationError::TargetUnavailable(to));
        }
        let payload = Bytes::from(wire::encode(message)?);
        match self.self_weak.get() {
            Some(node) => self.queue_for_peer(node, to, payload),
            None => self.send_migration_datagram(to, &payload).await,
        }
        Ok(())
    }

    /// Have a daemon that is frozen on this node go on here: see
    /// [`MigrationSubprotocolHandler::bring_back`]. Call it on a tokio runtime.
    pub fn bring_back_daemon(&self, daemon_origin: u64) -> Result<bool, MigrationError> {
        let handler = self.migration_handler.load_full();
        let handler = handler.ok_or(MigrationError::DaemonNotFound(daemon_origin))?;
        let (goes_on, messages) = handler.bring_back(daemon_origin)?;
        self.queue_migration(messages, 0);
        Ok(goes_on)
    }

    async fn send_migration_datagram(&self, to: u64, message: &[u8]) {
        let sent = self.send_subprotocol_to_node(to, SUBPROTOCOL_MIGRATION, message);
        if let Err(e) = sent.await {
            tracing::debug!(to = format!("{to:#x}"), error = %e, "migration message not sent");
        }
    }

    /// The capability tags `peer` announced.
    #[cfg(feature = "meshdb")]
    pub(crate) fn peer_capability_tags(&self, peer: u64) -> Vec<String> {
        capability_tags_for(&self.capability_fold, peer)
    }

    /// Tell `handler` about this node, and peers about the handler: called when
    /// it is installed.
    pub(super) fn attach_migration_handler(&self, handler: &MigrationSubprotocolHandler) {
        let large = handler.orchestrator().large_moves();
        large.attach(Arc::new(NodeLink {
            node: Arc::clone(&self.self_weak),
            capabilities: Arc::clone(&self.capability_fold),
            // `StaticSecret` wipes itself, and the key does not leave here.
            private: x25519_dalek::StaticSecret::from(self.static_keypair.private),
        }));
        #[cfg(feature = "dataforts")]
        self.serve_moving_chunks();
        // Peers learn a larger limit from an announcement. One that was sent
        // before this does not have it.
        let node = self.self_weak.get().and_then(Weak::upgrade);
        let runtime = tokio::runtime::Handle::try_current();
        if let (false, Some(node), Ok(runtime)) = (large.tags().is_empty(), node, runtime) {
            runtime.spawn(async move {
                if let Err(e) = node.reannounce_current_capabilities().await {
                    tracing::debug!(error = %e, "migration limit not announced yet");
                }
            });
        }
    }

    /// The tags with the largest snapshot and log this node accepts, if they are
    /// more than others assume.
    pub(super) fn migration_limit_tags(&self) -> Vec<String> {
        let handler = self.migration_handler.load();
        let handler = handler.as_ref();
        handler.map_or_else(Vec::new, |h| h.orchestrator().large_moves().tags())
    }

    fn takes_migration_streams(&self, peer: u64) -> bool {
        let tags = capability_tags_for(&self.capability_fold, peer);
        tags.iter().any(|tag| tag == MIGRATION_STREAM_TAG)
    }

    /// Open a stream that nothing in the session has used. The id of one
    /// whose peer stopped answering stays refused, so every stream has a new
    /// one.
    fn open_migration_stream(&self, to: u64) -> Result<Stream, crate::error::AdapterError> {
        let mut nonce = [0; 8];
        getrandom::fill(&mut nonce)
            .map_err(|e| crate::error::AdapterError::Fatal(format!("no random bytes: {e}")))?;
        let nonce = u64::from_le_bytes(nonce) >> 16;
        let mut config = StreamConfig::new()
            .with_reliability(Reliability::Reliable)
            .with_window_bytes(STREAM_WINDOW_BYTES)
            .with_scheduled(true);
        config.subprotocol_id = SUBPROTOCOL_MIGRATION;
        self.open_stream(to, u64::from(SUBPROTOCOL_MIGRATION) << 48 | nonce, config)
    }
}

/// What the migration handler asks of the node.
struct NodeLink {
    /// Set once the node starts.
    node: Arc<OnceLock<Weak<MeshNode>>>,
    capabilities: Arc<Fold<CapabilityFold>>,
    private: x25519_dalek::StaticSecret,
}

impl NodeLink {
    fn node(&self) -> Option<Arc<MeshNode>> {
        self.node.get()?.upgrade()
    }
}

impl MigrationNode for NodeLink {
    fn announced_snapshot_limit(&self, peer: u64) -> Option<u64> {
        let tags = capability_tags_for(&self.capabilities, peer);
        tags.iter()
            .find_map(|tag| limit_in_tag(tag, MAX_SNAPSHOT_TAG_PREFIX))
    }

    fn announced_log_limit(&self, peer: u64) -> Option<u64> {
        let tags = capability_tags_for(&self.capabilities, peer);
        tags.iter()
            .find_map(|tag| limit_in_tag(tag, MAX_LOG_TAG_PREFIX))
    }

    fn knows_snapshot_refs(&self, peer: u64) -> bool {
        let tags = capability_tags_for(&self.capabilities, peer);
        tags.iter().any(|tag| tag == SNAPSHOT_REF_TAG)
    }

    fn static_key_of(&self, peer: u64) -> Option<[u8; 32]> {
        self.node()?.peer_static_x25519(peer)
    }

    fn has_session(&self, peer: u64) -> bool {
        self.node()
            .is_some_and(|node| node.peers.contains_key(&peer))
    }

    fn open_key(&self, snapshot: &SnapshotRef) -> Option<ChunkCipher> {
        snapshot.open_key(&self.private)
    }

    #[cfg(feature = "dataforts")]
    fn fetch(&self, order: FetchOrder) {
        if let Some(node) = self.node.get() {
            tokio::spawn(large::fetch(node.clone(), order));
        }
    }

    /// Without the feature no limit over 64 MiB can be set, so nothing is
    /// fetched.
    #[cfg(not(feature = "dataforts"))]
    fn fetch(&self, _order: FetchOrder) {}

    fn send(&self, dest_node: u64, payload: Vec<u8>) {
        if let Some(node) = self.node() {
            node.queue_migration(vec![OutboundMigrationMessage { dest_node, payload }], 0);
        }
    }
}

/// Fetching large snapshots.
#[cfg(feature = "dataforts")]
mod large {
    use std::io;
    use std::time::Instant;

    use futures::stream::{self, StreamExt};

    use super::*;
    use crate::adapter::net::compute::large_moves::PROGRESS_INTERVAL;
    use crate::adapter::net::dataforts::blob::fetch::fetch_chunk_with_retry;
    use crate::adapter::net::dataforts::blob::transfer::BlobTransferEngine;
    use crate::adapter::net::dataforts::blob::MAX_BLOB_CHUNKS_IN_FLIGHT;

    /// How many times a chunk is asked for before the move fails. A session
    /// may be replaced under a transfer that lasts minutes. The migration's
    /// own timeout ends one that gets nowhere.
    const ATTEMPTS: u32 = 5;
    const RETRY_AFTER: Duration = Duration::from_secs(1);

    impl MeshNode {
        /// Have the blob transfer serve the chunks of daemons that move, also
        /// on a node that has no blobs.
        pub(in super::super) fn serve_moving_chunks(&self) {
            let moves = {
                let handler = self.migration_handler.load();
                handler
                    .as_ref()
                    .is_some_and(|h| h.orchestrator().large_moves().limits().chunk_dir.is_some())
            };
            let Some(node) = self.self_weak.get().filter(|_| moves) else {
                return;
            };
            let mut engine = self.blob_transfer_engine.write();
            if engine.is_none() {
                *engine = Some(Arc::new(BlobTransferEngine::without_blobs(node.clone())));
            }
        }

        /// The chunk with this hash, if it is part of a daemon on its way from
        /// here.
        pub(crate) fn moving_chunk(&self, hash: &[u8; 32]) -> Option<std::path::PathBuf> {
            let handler = self.migration_handler.load();
            handler.as_ref()?.moving_chunk(hash)
        }
    }

    /// Fetch a snapshot, and give the handler the list of its chunks.
    pub(super) async fn fetch(node: Weak<MeshNode>, order: FetchOrder) {
        let chunks = tokio::select! {
            biased;
            _ = order.stop.notified() => return,
            chunks = fetch_all(&node, &order) => chunks,
        };
        let Some(mesh) = node.upgrade() else {
            return;
        };
        let work = Queued {
            work: Work::Fetched {
                snapshot: Arc::clone(&order.snapshot),
                chunks,
            },
            from_node: mesh.node_id,
            hops: 0,
        };
        queue_work(&node, &mesh.migration_inbox, order.daemon_origin, work);
    }

    async fn fetch_all(node: &Weak<MeshNode>, order: &FetchOrder) -> Result<ChunkList, String> {
        let snapshot = &order.snapshot;
        let failed = |e: io::Error| format!("the snapshot could not be stored: {e}");
        let hash = snapshot.list_hash;
        let kept = order.clone();
        let list = match blocking(move || Ok(kept.read(&hash)))
            .await
            .map_err(failed)?
        {
            Some(list) => list,
            None => {
                let list = fetch_chunk(node, order, hash, snapshot.list_len()).await?;
                let (kept, copy) = (order.clone(), list.clone());
                blocking(move || kept.store(&hash, &copy))
                    .await
                    .map_err(failed)?;
                list.to_vec()
            }
        };
        let list = snapshot
            .read_list(&order.cipher, &list)
            .map_err(|e| e.to_string())?;

        let mut done = 0;
        let mut told = Instant::now();
        let mut arriving = stream::iter(list.chunks.clone())
            .map(|(hash, len)| async move {
                let kept = order.clone();
                let here = blocking(move || Ok(kept.read(&hash).is_some())).await;
                if !here.map_err(failed)? {
                    let chunk = fetch_chunk(node, order, hash, u64::from(len)).await?;
                    let kept = order.clone();
                    blocking(move || kept.store(&hash, &chunk))
                        .await
                        .map_err(failed)?;
                }
                Ok::<_, String>(u64::from(len))
            })
            .buffer_unordered(MAX_BLOB_CHUNKS_IN_FLIGHT);
        while let Some(len) = arriving.next().await {
            done += len?;
            if told.elapsed() >= PROGRESS_INTERVAL {
                told = Instant::now();
                tell(node, order, done);
            }
        }
        // The restore that follows may take a while.
        tell(node, order, done);
        Ok(list)
    }

    fn tell(node: &Weak<MeshNode>, order: &FetchOrder, done: u64) {
        let Some(node) = node.upgrade() else {
            return;
        };
        if let Some(handler) = node.migration_handler.load().as_ref() {
            let large = handler.orchestrator().large_moves();
            large.tell(order.orchestrator_node, order.daemon_origin, done);
        }
    }

    /// One chunk from the source, which hashes to `hash`.
    async fn fetch_chunk(
        node: &Weak<MeshNode>,
        order: &FetchOrder,
        hash: [u8; 32],
        len: u64,
    ) -> Result<Bytes, String> {
        let mut attempt = 1;
        loop {
            let Some(mesh) = node.upgrade() else {
                return Err("the node has stopped".into());
            };
            let source = order.snapshot.source_node;
            let e = match fetch_chunk_with_retry(&mesh, source, hash, Some(len)).await {
                Ok(chunk) => return Ok(chunk),
                Err(e) => e,
            };
            drop(mesh);
            if attempt == ATTEMPTS {
                return Err(format!("a chunk of the snapshot could not be fetched: {e}"));
            }
            attempt += 1;
            tokio::time::sleep(RETRY_AFTER).await;
        }
    }

    async fn blocking<T: Send + 'static>(
        work: impl FnOnce() -> io::Result<T> + Send + 'static,
    ) -> io::Result<T> {
        tokio::task::spawn_blocking(work)
            .await
            .unwrap_or_else(|e| Err(io::Error::other(e)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn message(payload: &'static [u8], from_node: u64) -> Queued {
        Queued {
            work: Work::Message(Bytes::from_static(payload)),
            from_node,
            hops: 0,
        }
    }

    #[test]
    fn a_daemon_has_one_task_while_it_has_messages() {
        let inbox = MigrationInbox::default();
        assert!(inbox.push(1, message(b"a", 10)));
        assert!(!inbox.push(1, message(b"b", 11)), "its task runs already");
        assert!(
            inbox.push(2, message(b"c", 12)),
            "another daemon's does not"
        );
        let next = |daemon| {
            inbox.next(daemon).map(|m| match m.work {
                Work::Message(payload) => (payload, m.from_node),
                Work::Fetched { .. } => panic!("nothing was fetched"),
            })
        };
        assert_eq!(next(1), Some((Bytes::from_static(b"a"), 10)));
        assert_eq!(next(1), Some((Bytes::from_static(b"b"), 11)));
        // The task has not ended yet, so it will see this one.
        assert!(!inbox.push(1, message(b"d", 13)));
        assert_eq!(next(1), Some((Bytes::from_static(b"d"), 13)));
        assert_eq!(next(1), None);
        assert!(inbox.push(1, message(b"e", 14)), "and now it has ended");
        assert_eq!(inbox.queues.lock().bytes, 2);
    }

    #[tokio::test]
    async fn a_new_attempt_drops_what_waits_of_the_last_one() {
        let chunk = |chunk_index| {
            let message = MigrationMessage::SnapshotReady {
                daemon_origin: 1,
                snapshot_bytes: vec![1],
                seq_through: 0,
                chunk_index,
                total_chunks: 3,
                proof: None,
            };
            Bytes::from(wire::encode(&message).unwrap())
        };
        let outbox = MigrationOutbox::default();
        let (route, other) = ((9, 1), (9, 2));
        let next = |route| outbox.next(route, Duration::ZERO);
        assert!(outbox.push(route, chunk(0)));
        assert!(!outbox.push(route, chunk(1)) && !outbox.push(route, chunk(2)));
        assert!(outbox.push(other, chunk(1)), "another daemon's route");
        let (first, attempt) = next(route).await.unwrap();
        assert_eq!(first, chunk(0));
        assert!(!outbox.is_over(route, attempt));

        outbox.push(route, chunk(0));
        assert!(outbox.is_over(route, attempt), "so it is not retried");
        assert_eq!(next(route).await.unwrap().0, chunk(0), "not chunk 1");
        assert!(next(route).await.is_none());
        assert!(!outbox.finish(other), "a message waits");
        assert!(next(other).await.is_some() && outbox.finish(other));
        assert!(outbox.push(other, chunk(1)), "its task has ended");
    }

    /// A repeated cutover queues the final events again only once the last of
    /// them has been sent.
    #[tokio::test]
    async fn final_events_that_wait_are_not_queued_again() {
        let event = |at: u8| crate::adapter::net::state::causal::CausalEvent {
            link: crate::adapter::net::state::causal::CausalLink::genesis(1, 0),
            payload: Bytes::from(vec![at; 100]),
            received_at: 0,
        };
        let message = |events, source| {
            let message = MigrationMessage::BufferedEvents {
                daemon_origin: 1,
                events,
                first: Some(1),
                source,
            };
            OutboundMigrationMessage {
                dest_node: 9,
                payload: wire::encode(&message).unwrap(),
            }
        };
        let handover = [message(vec![event(1)], None), message(vec![event(2)], None)];
        let outbox = MigrationOutbox::default();
        // Names the source, and carries no events.
        let named = message(vec![], Some(5));
        outbox.push((9, 1), Bytes::from(named.payload.clone()));
        assert!(!outbox.hands_over_already(&[named]));
        assert!(!outbox.hands_over_already(&handover), "the first time");

        for message in &handover {
            outbox.push((9, 1), Bytes::from(message.payload.clone()));
        }
        for _ in 0..3 {
            assert!(outbox.hands_over_already(&handover));
            outbox.next((9, 1), Duration::ZERO).await.unwrap();
        }
        assert!(!outbox.hands_over_already(&handover), "all are sent");
    }

    #[test]
    fn what_waits_is_bounded() {
        let inbox = MigrationInbox::default();
        let big = |from_node| Queued {
            work: Work::Message(Bytes::from(vec![0; MAX_QUEUED_BYTES / 2])),
            from_node,
            hops: 0,
        };
        assert!(inbox.push(1, big(1)));
        assert!(inbox.push(2, big(2)));
        assert!(!inbox.push(3, message(b"x", 3)), "dropped");
        assert!(inbox.next(3).is_none());
        assert!(inbox.next(1).is_some());
        assert!(inbox.push(3, message(b"x", 3)));
    }
}

/// Migrations between real nodes over loopback UDP.
#[cfg(test)]
mod network_tests {
    use std::sync::atomic::AtomicU64;
    use std::time::Instant;

    use super::super::{MeshNodeConfig, StreamDeliverHook, StreamDeliverVerdict};
    use super::*;
    use crate::adapter::net::behavior::capability::{CapabilityFilter, CapabilitySet};
    use crate::adapter::net::compute::{
        DaemonError, DaemonFactoryRegistry, DaemonHost, DaemonHostConfig, DaemonRegistry,
        MeshDaemon, MigrationOrchestrator, MigrationSourceHandler, MigrationTargetHandler,
    };
    use crate::adapter::net::identity::EntityKeypair;
    use crate::adapter::net::state::causal::CausalEvent;
    use crate::adapter::net::subprotocol::{
        MigrationHandlerHooks, MigrationOrchestratorPolicy, MigrationSubprotocolHandler,
    };

    struct Blob(Bytes);

    impl MeshDaemon for Blob {
        fn name(&self) -> &str {
            "blob"
        }
        fn requirements(&self) -> CapabilityFilter {
            CapabilityFilter::default()
        }
        /// Appends the start of the event to its state.
        fn process(&mut self, event: &CausalEvent) -> Result<Vec<Bytes>, DaemonError> {
            let mut state = self.0.to_vec();
            state.extend_from_slice(&event.payload[..event.payload.len().min(8)]);
            self.0 = state.into();
            Ok(vec![])
        }
        fn snapshot(&self) -> Option<Bytes> {
            Some(self.0.clone())
        }
        fn restore(&mut self, state: Bytes) -> Result<(), DaemonError> {
            self.0 = state;
            Ok(())
        }
    }

    /// One that never has its state in one piece: `mib` pieces of 1 MiB, each
    /// with its number in every byte, and how many events it has processed.
    /// These have to come in order.
    struct Pieces {
        mib: usize,
        seen: u64,
    }

    impl Pieces {
        fn new(mib: usize) -> Self {
            Self { mib, seen: 0 }
        }
    }

    impl MeshDaemon for Pieces {
        fn name(&self) -> &str {
            "pieces"
        }
        fn requirements(&self) -> CapabilityFilter {
            CapabilityFilter::default()
        }
        fn process(&mut self, event: &CausalEvent) -> Result<Vec<Bytes>, DaemonError> {
            assert_eq!(event.link.sequence, self.seen, "once and in order");
            self.seen += 1;
            Ok(vec![Bytes::copy_from_slice(&self.seen.to_le_bytes())])
        }
        fn is_stateful(&self) -> bool {
            true
        }
        fn snapshot(&self) -> Option<Bytes> {
            panic!("all of the state at once")
        }
        fn write_snapshot(&self, out: &mut dyn std::io::Write) -> std::io::Result<bool> {
            for i in 0..self.mib {
                out.write_all(&vec![i as u8; 1 << 20])?;
            }
            out.write_all(&self.seen.to_le_bytes())?;
            Ok(true)
        }
        fn restore(&mut self, _: Bytes) -> Result<(), DaemonError> {
            panic!("all of the state at once")
        }
        fn restore_from(
            &mut self,
            state: &mut dyn std::io::Read,
            len: u64,
        ) -> Result<(), DaemonError> {
            let mut piece = vec![0; 1 << 20];
            for i in 0..len >> 20 {
                state.read_exact(&mut piece).unwrap();
                assert!(piece.iter().all(|byte| *byte == i as u8), "piece {i}");
                self.mib += 1;
            }
            let mut seen = [0; 8];
            state.read_exact(&mut seen).unwrap();
            self.seen = u64::from_le_bytes(seen);
            Ok(())
        }
    }

    struct Peer {
        mesh: Arc<MeshNode>,
        daemons: Arc<DaemonRegistry>,
        orchestrator: Arc<MigrationOrchestrator>,
        /// Where it keeps the chunks of large snapshots.
        dir: tempfile::TempDir,
    }

    fn state(len: usize) -> Bytes {
        (0..len).map(|i| (i / 7 + i) as u8).collect()
    }

    /// `N` connected nodes. The first has a daemon with `len` bytes of state
    /// and every other can restore it.
    async fn peers<const N: usize>(len: usize, announce: bool) -> ([Peer; N], u64) {
        connected(len, announce, None).await
    }

    /// Peers that accept daemons of up to 4 GiB, and move those of more than
    /// `large_from` bytes the way of a large one.
    #[cfg(feature = "dataforts")]
    async fn large_peers<const N: usize>(len: usize, large_from: u64) -> ([Peer; N], u64) {
        connected(len, true, Some(large_from)).await
    }

    async fn connected<const N: usize>(
        len: usize,
        announce: bool,
        large_from: Option<u64>,
    ) -> ([Peer; N], u64) {
        let keypair = EntityKeypair::generate();
        let origin = keypair.origin_hash();
        let mut peers = Vec::new();
        for i in 0..N {
            let config = MeshNodeConfig::new("127.0.0.1:0".parse().unwrap(), [0x42; 32])
                .with_heartbeat_interval(Duration::from_millis(100))
                .with_session_timeout(Duration::from_secs(10));
            let mesh = MeshNode::new(EntityKeypair::generate(), config).await;
            let mesh = Arc::new(mesh.unwrap());
            let daemons = Arc::new(DaemonRegistry::new());
            let factories = DaemonFactoryRegistry::empty();
            let config = DaemonHostConfig::default();
            if i == 0 {
                let host = DaemonHost::new(Box::new(Blob(state(len))), keypair.clone(), config);
                daemons.register(host).unwrap();
            } else {
                let new = || Box::new(Blob(Bytes::new())) as Box<dyn MeshDaemon>;
                factories.register(keypair.clone(), config, new).unwrap();
            }
            let source = Arc::new(MigrationSourceHandler::new(daemons.clone()));
            source.handovers().be_patient();
            let orchestrator = MigrationOrchestrator::new(daemons.clone(), mesh.node_id());
            let orchestrator = Arc::new(orchestrator.with_source_handler(source.clone()));
            let dir = tempfile::tempdir().unwrap();
            if let Some(from) = large_from {
                let large = orchestrator.large_moves();
                let limits = crate::adapter::net::compute::MigrationLimits::new()
                    .with_max_snapshot_bytes(crate::adapter::net::compute::MAX_LARGE_SNAPSHOT_SIZE)
                    .with_max_log_bytes(1 << 30)
                    .with_chunk_dir(dir.path());
                large.set_limits(limits).unwrap();
                large.large_from.store(from, Ordering::Relaxed);
            }
            let target = MigrationTargetHandler::new_with_factories(daemons.clone(), factories);
            let hooks = MigrationHandlerHooks {
                orchestrator_policy: MigrationOrchestratorPolicy::AnyAdmittedPeer,
                ..Default::default()
            };
            mesh.set_migration_handler(Arc::new(MigrationSubprotocolHandler::with_hooks(
                orchestrator.clone(),
                source,
                Arc::new(target),
                mesh.node_id(),
                hooks,
            )));
            peers.push(Peer {
                mesh,
                daemons,
                orchestrator,
                dir,
            });
        }
        for (i, a) in peers.iter().enumerate() {
            for b in &peers[i + 1..] {
                let (a, b) = (&a.mesh, &b.mesh);
                let (accepted, connected) = tokio::join!(
                    b.accept(a.node_id()),
                    a.connect(b.local_addr(), b.public_key(), b.node_id())
                );
                accepted.unwrap();
                connected.unwrap();
            }
        }
        for peer in &peers {
            peer.mesh.start();
        }
        if announce {
            for peer in &peers {
                let caps = CapabilitySet::new();
                peer.mesh.announce_capabilities(caps).await.unwrap();
            }
            until("the tag to arrive", || {
                peers.iter().all(|a| {
                    let mut others = peers.iter().map(|b| b.mesh.node_id());
                    others.all(|b| b == a.mesh.node_id() || a.mesh.takes_migration_streams(b))
                })
            })
            .await;
        }
        (peers.try_into().ok().unwrap(), origin)
    }

    async fn until(what: &str, mut done: impl FnMut() -> bool) {
        let started = Instant::now();
        while !done() {
            assert!(
                started.elapsed() < Duration::from_secs(60),
                "waited for {what}"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    impl Peer {
        async fn migrate(&self, origin: u64, source: &Peer, target: &Peer) {
            let (source, target) = (source.mesh.node_id(), target.mesh.node_id());
            let first = self.orchestrator.start_migration(origin, source, target);
            let to = if source == self.mesh.node_id() {
                target
            } else {
                source
            };
            for message in first.unwrap() {
                self.mesh
                    .send_migration_message(to, &message)
                    .await
                    .unwrap();
            }
        }

        fn drives(&self, origin: u64) -> bool {
            self.orchestrator.is_migrating(origin)
        }

        fn state(&self, origin: u64) -> Option<Bytes> {
            let snapshot = self.daemons.snapshot(origin).ok()??;
            Some(snapshot.state.clone())
        }

        /// Lose every `n`th packet of a reliable stream, resends apart, and
        /// count them.
        fn lose_every(&self, n: u64) -> Arc<AtomicU64> {
            let lost = Arc::new(AtomicU64::new(0));
            let (counter, sent) = (lost.clone(), AtomicU64::new(0));
            let hook: StreamDeliverHook = Arc::new(move |stream, _, _| {
                let migration = stream >> 48 == u64::from(SUBPROTOCOL_MIGRATION);
                let lose = migration && sent.fetch_add(1, Ordering::Relaxed) % n == n - 1;
                counter.fetch_add(u64::from(lose), Ordering::Relaxed);
                let verdict = if lose {
                    StreamDeliverVerdict::Lose
                } else {
                    StreamDeliverVerdict::Deliver
                };
                Box::pin(async move { verdict })
            });
            self.mesh.set_stream_deliver_hook_for_test(Some(hook));
            lost
        }
    }

    /// A source learns a larger limit from what the target announces, also
    /// if the handler is installed after the first announcement.
    #[cfg(feature = "dataforts")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_node_announces_the_largest_snapshot_it_accepts() {
        use crate::adapter::net::compute::MigrationLimits;
        let ([a, b], _) = peers::<2>(1, true).await;
        let link = NodeLink {
            node: Arc::clone(&a.mesh.self_weak),
            capabilities: Arc::clone(&a.mesh.capability_fold),
            private: x25519_dalek::StaticSecret::from([1; 32]),
        };
        let announced = || link.announced_snapshot_limit(b.mesh.node_id());
        assert_eq!(announced(), None, "the default says nothing");
        assert!(!a.daemons.contains(0));

        let handler = b.mesh.migration_handler.load_full().unwrap();
        let limits = MigrationLimits::new()
            .with_max_snapshot_bytes(1 << 30)
            .with_chunk_dir("unused");
        b.orchestrator.large_moves().set_limits(limits).unwrap();
        b.mesh.set_migration_handler(handler);
        until("the limit to arrive", || announced() == Some(1 << 30)).await;
    }

    /// Losing one packet of a snapshot used to end the migration. 10 MiB is
    /// some 1 500 of them.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_large_snapshot_survives_one_percent_loss() {
        let len = 10 << 20;
        let ([a, b], origin) = peers::<2>(len, true).await;
        let lost = a.lose_every(100);
        a.migrate(origin, &a, &b).await;
        until("the migration", || !a.orchestrator.is_migrating(origin)).await;
        assert!(lost.load(Ordering::Relaxed) >= 10, "precondition: loss");
        assert!(
            b.state(origin) == Some(state(len)),
            "the state arrived whole"
        );
        assert!(!a.daemons.contains(origin));
    }

    /// The same with every message crossing a third node, each hop losing
    /// every other message, which takes in each of the short ones.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_migration_driven_by_a_third_node_survives_heavy_loss() {
        let len = 100_000;
        let ([a, b, c], origin) = peers::<3>(len, true).await;
        let lost = [&a, &b, &c].map(|peer| peer.lose_every(2));
        c.migrate(origin, &a, &b).await;
        until("the migration", || !c.orchestrator.is_migrating(origin)).await;
        assert!(lost.iter().all(|lost| lost.load(Ordering::Relaxed) > 0));
        assert!(
            b.state(origin) == Some(state(len)),
            "the state arrived whole"
        );
        assert!(!a.daemons.contains(origin));
    }

    /// A peer that announces nothing gets datagrams, as before.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_peer_without_the_tag_gets_datagrams() {
        let ([a, b], origin) = peers::<2>(20_000, false).await;
        // Would lose every packet of a stream.
        let lost = a.lose_every(1);
        a.migrate(origin, &a, &b).await;
        until("the migration", || !a.orchestrator.is_migrating(origin)).await;
        assert_eq!(b.state(origin), Some(state(20_000)));
        assert_eq!(lost.load(Ordering::Relaxed), 0);
    }

    /// A target that has restarted in the handover, before it was live, does not
    /// have the daemon, and it goes on at its source. The orchestrator hears why.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_target_that_restarts_in_the_handover_gives_the_daemon_back() {
        for driver in 0..3 {
            let (peers, origin) = peers::<3>(20_000, true).await;
            let [a, b, c] = &peers;
            // From the cutover on nothing gets from the source or the
            // orchestrator to the target.
            let handler = a.mesh.migration_handler.load_full().unwrap();
            let cut = [Arc::downgrade(&a.mesh), Arc::downgrade(&c.mesh)];
            let hooks = MigrationHandlerHooks {
                orchestrator_policy: MigrationOrchestratorPolicy::AnyAdmittedPeer,
                pre_cleanup: Some(Arc::new(move |_| {
                    for mesh in cut.iter().filter_map(Weak::upgrade) {
                        let hook: StreamDeliverHook = Arc::new(move |stream, _, _| {
                            let ours = stream >> 48 == u64::from(SUBPROTOCOL_MIGRATION);
                            let verdict = match ours {
                                true => StreamDeliverVerdict::Lose,
                                false => StreamDeliverVerdict::Deliver,
                            };
                            Box::pin(async move { verdict })
                        });
                        mesh.set_stream_deliver_hook_for_test(Some(hook));
                    }
                })),
                ..Default::default()
            };
            a.mesh
                .set_migration_handler(Arc::new(MigrationSubprotocolHandler::with_hooks(
                    a.orchestrator.clone(),
                    handler.source_handler().clone(),
                    handler.target_handler().clone(),
                    a.mesh.node_id(),
                    hooks,
                )));
            let driver = &peers[driver];
            let source = handler.source_handler();
            driver.migrate(origin, a, b).await;
            until("the handover", || !source.frozen_daemons().is_empty()).await;
            assert!(!a.daemons.contains(origin));
            // The target's process starts anew.
            let daemons = Arc::new(DaemonRegistry::new());
            let orchestrator = MigrationOrchestrator::new(daemons.clone(), b.mesh.node_id());
            b.mesh
                .set_migration_handler(Arc::new(MigrationSubprotocolHandler::new(
                    Arc::new(orchestrator),
                    Arc::new(MigrationSourceHandler::new(daemons.clone())),
                    Arc::new(MigrationTargetHandler::new(daemons.clone())),
                    b.mesh.node_id(),
                )));
            for mesh in [&a.mesh, &c.mesh] {
                mesh.set_stream_deliver_hook_for_test(None);
            }
            until("the daemon to go on", || a.daemons.contains(origin)).await;
            assert!(!daemons.contains(origin) && source.frozen_daemons().is_empty());
            assert_eq!(a.state(origin), Some(state(20_000)));
            if b.mesh.node_id() != driver.mesh.node_id() {
                until("the end", || !driver.drives(origin)).await;
            }
        }
    }

    /// What the frozen copy costs a move that goes well: how long the move takes,
    /// and how long the daemon is on neither node, next to a target of an older
    /// version, with which there is no frozen copy.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[ignore = "measures"]
    async fn a_frozen_copy_does_not_slow_a_move_down() {
        let moves: usize = std::env::var("NET_TEST_MOVES").map_or(150, |n| n.parse().unwrap());
        for (third, len) in [(false, 1_000), (true, 1_000), (false, 4 << 20)] {
            // By the version of the target: how long, and how long on neither.
            let mut took = [Vec::new(), Vec::new()];
            let (peers, _) = peers::<3>(1, true).await;
            let [a, b, c] = &peers;
            let handler = b.mesh.migration_handler.load_full().unwrap();
            let target = handler.target_handler();
            let driver = if third { c } else { a };
            let moves = if len > 1 << 20 { moves / 5 } else { moves };
            for i in 0..2 * moves {
                // The two in turn, and each first as often as the other.
                let which = (i + i / 2) % 2;
                handler.older.store(which == 0, Ordering::Relaxed);
                let keypair = EntityKeypair::generate();
                let origin = keypair.origin_hash();
                let config = DaemonHostConfig::default();
                let daemon = Box::new(Blob(state(len)));
                let host = DaemonHost::new(daemon, keypair.clone(), config.clone());
                a.daemons.register(host).unwrap();
                let new = || Box::new(Blob(Bytes::new())) as Box<dyn MeshDaemon>;
                target.factories().register(keypair, config, new).unwrap();
                let (at_source, at_target) = (a.daemons.clone(), b.daemons.clone());
                let target_side = target.clone();
                let watch = std::thread::spawn(move || {
                    while at_source.contains(origin) {
                        std::hint::spin_loop();
                    }
                    let gone = Instant::now();
                    while !at_target.contains(origin) || target_side.is_migrating(origin) {
                        std::hint::spin_loop();
                    }
                    gone.elapsed()
                });
                let started = Instant::now();
                driver.migrate(origin, a, b).await;
                while driver.drives(origin) {
                    tokio::time::sleep(Duration::from_micros(50)).await;
                }
                let whole = started.elapsed();
                let pause = tokio::task::spawn_blocking(|| watch.join().unwrap());
                took[which].push((whole, pause.await.unwrap()));
                b.daemons.unregister(origin).unwrap();
            }
            for (which, took) in ["without", "with"].iter().zip(&took) {
                let sorted = |of: fn(&(Duration, Duration)) -> Duration| {
                    let mut all: Vec<_> = took.iter().map(of).collect();
                    all.sort();
                    (all[all.len() / 2], all[all.len() * 9 / 10])
                };
                println!(
                    "{len} bytes, orchestrator {}, {which} a frozen copy: move {:?}, pause {:?} \
                     (median, 90th percentile)",
                    if third { "third" } else { "source" },
                    sorted(|it| it.0),
                    sorted(|it| it.1),
                );
            }
        }
    }

    /// The receiver has room for all that the sender may have on its way. With
    /// less, one lost packet cost everything behind it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn both_ends_of_a_migration_stream_have_the_same_window() {
        let ([a, b], origin) = peers::<2>(20_000, true).await;
        a.migrate(origin, &a, &b).await;
        until("the migration", || !a.orchestrator.is_migrating(origin)).await;
        let windows = |peer: &Peer, to: &Peer| -> Vec<u32> {
            let streams = peer.mesh.all_stream_stats(to.mesh.node_id()).into_iter();
            streams
                .filter(|(id, _)| id >> 48 == u64::from(SUBPROTOCOL_MIGRATION))
                .map(|(_, stats)| stats.tx_window)
                .collect()
        };
        assert_eq!(windows(&a, &b), [STREAM_WINDOW_BYTES; 2]);
        assert_eq!(windows(&b, &a), [STREAM_WINDOW_BYTES; 2]);
    }

    /// The queues of a migration end soon after it, and each node closes the
    /// stream it opened. The one its peer opened goes when it has been idle.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_finished_migration_closes_its_streams() {
        let ([a, b], origin) = peers::<2>(20_000, true).await;
        let (to_b, to_a) = (b.mesh.node_id(), a.mesh.node_id());
        let open = |peer: &Peer, to| {
            let streams = peer.mesh.all_stream_stats(to).into_iter();
            streams
                .filter(|(id, _)| id >> 48 == u64::from(SUBPROTOCOL_MIGRATION))
                .count()
        };
        a.migrate(origin, &a, &b).await;
        until("the migration", || !a.orchestrator.is_migrating(origin)).await;
        assert_eq!(open(&a, to_b), 2, "precondition: one each way");
        until("the queues to end", || {
            let idle = |peer: &Peer| peer.mesh.migration_outbox.queues.lock().is_empty();
            idle(&a) && idle(&b)
        })
        .await;
        assert_eq!((open(&a, to_b), open(&b, to_a)), (1, 1));
    }

    #[cfg(feature = "dataforts")]
    impl Peer {
        /// The chunks it has on disk.
        fn chunks(&self) -> usize {
            let count = |dir: std::path::PathBuf| match std::fs::read_dir(dir) {
                Ok(entries) => entries.count(),
                Err(_) => 0,
            };
            let moves = ["out", "in"].map(|kind| self.dir.path().join(kind));
            let dirs = moves.iter().filter_map(|dir| std::fs::read_dir(dir).ok());
            dirs.flatten().map(|dir| count(dir.unwrap().path())).sum()
        }
    }

    /// Move a daemon that counts as large, driven by each kind of node.
    #[cfg(feature = "dataforts")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_large_daemon_moves_by_reference() {
        let len = 9 << 20;
        for driver in 0..3 {
            let (peers, origin) = large_peers::<3>(len, 1 << 20).await;
            let [a, b, _] = &peers;
            let driver = &peers[driver];
            driver.migrate(origin, a, b).await;
            until("the migration", || !driver.drives(origin)).await;
            assert!(b.state(origin) == Some(state(len)), "the state is whole");
            assert!(!a.daemons.contains(origin));
            until("the chunks to go", || a.chunks() + b.chunks() == 0).await;
        }
    }

    /// A daemon that is busy throughout a slow move has every event, once and in
    /// order, on the target, though they do not fit in memory.
    #[cfg(feature = "dataforts")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_busy_daemon_takes_all_its_events_with_it() {
        for driver in 0..3 {
            // Its state is what it has processed, so its snapshot is small and
            // its log is not.
            let (peers, origin) = large_peers::<3>(0, 64 << 10).await;
            let [a, b, _] = &peers;
            let driver = &peers[driver];
            let event = |seq: u64| {
                let mut payload = vec![0; 1000];
                payload[..8].copy_from_slice(&seq.to_le_bytes());
                CausalEvent {
                    link: crate::adapter::net::state::causal::CausalLink {
                        origin_hash: 9,
                        horizon_encoded: 0,
                        sequence: seq,
                        parent_hash: 0,
                    },
                    payload: Bytes::from(payload),
                    received_at: 0,
                }
            };
            for seq in 0..100 {
                a.daemons.deliver(origin, &event(seq)).unwrap();
            }
            let daemons = a.daemons.clone();
            let (count, progress) = tokio::sync::watch::channel(100);
            let busy = tokio::task::spawn_blocking(move || {
                let mut seq = 100;
                // Until the daemon is gone.
                while daemons.deliver(origin, &event(seq)).is_ok() {
                    seq += 1;
                    count.send_replace(seq);
                    std::thread::sleep(Duration::from_micros(50));
                }
                seq
            });
            // On a loaded machine the move can be over before the thread starts.
            until("the daemon to be busy", || *progress.borrow() > 100).await;
            let before = *progress.borrow();
            driver.migrate(origin, a, b).await;
            until("the migration", || !driver.drives(origin)).await;
            assert!(!a.daemons.contains(origin));
            let sent = busy.await.unwrap();
            assert!(sent > before, "it was busy during the move");
            let seen = b.state(origin).unwrap();
            let all: Vec<u8> = (0..sent).flat_map(u64::to_le_bytes).collect();
            assert_eq!(seen.len(), all.len());
            assert!(seen == all, "every event once, in order");
            until("the target's chunks to go", || b.chunks() == 0).await;
        }
    }

    /// Its state is a hash over all it has processed, in order.
    struct Digest(Bytes);

    impl MeshDaemon for Digest {
        fn name(&self) -> &str {
            "digest"
        }
        fn requirements(&self) -> CapabilityFilter {
            CapabilityFilter::default()
        }
        fn process(&mut self, event: &CausalEvent) -> Result<Vec<Bytes>, DaemonError> {
            let mut state = blake3::Hasher::new();
            state.update(&self.0);
            state.update(&event.link.to_bytes());
            state.update(&event.received_at.to_le_bytes());
            state.update(&event.payload);
            self.0 = Bytes::copy_from_slice(state.finalize().as_bytes());
            Ok(vec![])
        }
        fn snapshot(&self) -> Option<Bytes> {
            Some(self.0.clone())
        }
        fn restore(&mut self, state: Bytes) -> Result<(), DaemonError> {
            self.0 = state;
            Ok(())
        }
    }

    /// Events that arrive during a move go with the daemon whatever their size,
    /// in their place among the others, in messages and as a log on disk. One
    /// over 7,000 bytes used to break the move off.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_daemon_takes_its_large_events_with_it() {
        const MOST: usize = wire::MAX_BUFFERED_EVENT_PAYLOAD;
        let sizes = [
            10,
            MOST - 1,
            MOST,
            20,
            MOST + 1,
            30,
            wire::MAX_MIGRATION_MESSAGE_BYTES + 1,
            2 * MOST,
            2 * MOST + 1,
            0,
            3 << 20,
            40,
        ];
        for on_disk in [false, true] {
            if on_disk && !cfg!(feature = "dataforts") {
                continue;
            }
            let large_from = on_disk.then_some(64 << 10);
            let ([a, b], _) = connected::<2>(0, true, large_from).await;
            let keypair = EntityKeypair::generate();
            let origin = keypair.origin_hash();
            let config = DaemonHostConfig::default();
            let new = || Box::new(Digest(Bytes::new())) as Box<dyn MeshDaemon>;
            let host = DaemonHost::new(new(), keypair.clone(), config.clone());
            a.daemons.register(host).unwrap();
            let handler = b.mesh.migration_handler.load_full().unwrap();
            let factories = handler.target_handler().factories();
            factories.register(keypair, config, new).unwrap();
            let lost = a.lose_every(50);

            // The snapshot is taken by this, so the events come after it.
            let (source, target) = (a.mesh.node_id(), b.mesh.node_id());
            let first = a.orchestrator.start_migration(origin, source, target);
            for (seq, size) in sizes.into_iter().enumerate() {
                let event = CausalEvent {
                    link: crate::adapter::net::state::causal::CausalLink {
                        origin_hash: 9,
                        horizon_encoded: 1,
                        sequence: seq as u64,
                        parent_hash: 2,
                    },
                    payload: (0..size).map(|i| (i / 7 + i + seq) as u8).collect(),
                    received_at: 3,
                };
                a.daemons.deliver(origin, &event).unwrap();
            }
            let expected = a.state(origin).unwrap();
            for message in first.unwrap() {
                let sent = a.mesh.send_migration_message(target, &message);
                sent.await.unwrap();
            }
            until("the migration", || !a.orchestrator.is_migrating(origin)).await;
            assert!(!a.daemons.contains(origin), "on disk: {on_disk}");
            assert_eq!(b.state(origin), Some(expected), "on disk: {on_disk}");
            assert!(on_disk || lost.load(Ordering::Relaxed) > 0);
        }
    }

    /// A daemon that writes its state as a stream is never asked for all of it,
    /// at either end. One whose state is too large stays.
    #[cfg(feature = "dataforts")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_large_daemon_moves_as_a_stream() {
        for driver in 0..3 {
            let (peers, _) = large_peers::<3>(0, 1 << 20).await;
            let [a, b, _] = &peers;
            let driver = &peers[driver];
            let keypair = EntityKeypair::generate();
            let origin = keypair.origin_hash();
            let config = DaemonHostConfig::default();
            let host = DaemonHost::new(Box::new(Pieces::new(9)), keypair.clone(), config.clone());
            a.daemons.register(host).unwrap();
            let handler = b.mesh.migration_handler.load_full().unwrap();
            let factories = handler.target_handler().factories();
            factories
                .register(keypair, config, || Box::new(Pieces::new(0)))
                .unwrap();
            driver.migrate(origin, a, b).await;
            until("the migration", || !driver.drives(origin)).await;
            assert!(b.daemons.contains(origin) && !a.daemons.contains(origin));
            until("the chunks to go", || a.chunks() + b.chunks() == 0).await;
        }
    }

    /// Somebody else who knows a hash gets the chunk, and it says nothing.
    #[cfg(feature = "dataforts")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_peer_that_knows_a_hash_reads_only_ciphertext() {
        let len = 5 << 20;
        let ([a, b, c], origin) = large_peers::<3>(len, 1 << 20).await;
        let (source, target) = (a.mesh.node_id(), b.mesh.node_id());
        // Begun, and not sent.
        let messages = a.orchestrator.start_migration(origin, source, target);
        let messages = messages.unwrap();
        let [MigrationMessage::SnapshotByRef { snapshot, .. }] = &messages[..] else {
            panic!("{} messages", messages.len());
        };
        // Its list, which c has no key for, and by that no chunk either.
        let list = c.mesh.transfer_fetch_chunk(source, snapshot.list_hash);
        assert_eq!(list.await.unwrap().len() as u64, snapshot.list_len());
        assert!(snapshot
            .open_key(&x25519_dalek::StaticSecret::from(
                c.mesh.static_keypair.private
            ))
            .is_none());
        let private = x25519_dalek::StaticSecret::from(b.mesh.static_keypair.private);
        assert!(snapshot.open_key(&private).is_some());
    }

    /// The source loses a chunk: the move fails, and the daemon goes on there.
    /// The retry goes on from what has arrived.
    #[cfg(feature = "dataforts")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_retry_fetches_only_what_is_missing() {
        let len = 9 << 20;
        let ([a, b], origin) = large_peers::<2>(len, 1 << 20).await;
        let (source, target) = (a.mesh.node_id(), b.mesh.node_id());
        let first = a.orchestrator.start_migration(origin, source, target);
        let first = first.unwrap();
        let out = std::fs::read_dir(a.dir.path().join("out")).unwrap().next();
        let largest = std::fs::read_dir(out.unwrap().unwrap().path())
            .unwrap()
            .map(|file| file.unwrap())
            .max_by_key(|file| file.metadata().unwrap().len());
        let lost = largest.unwrap().path();
        let chunk = std::fs::read(&lost).unwrap();
        std::fs::remove_file(&lost).unwrap();
        a.mesh
            .send_migration_message(target, &first[0])
            .await
            .unwrap();
        until("the failure", || !a.drives(origin)).await;
        assert!(a.state(origin) == Some(state(len)));
        assert!(!b.daemons.contains(origin));
        assert_eq!((a.chunks(), b.chunks()), (3, 3), "kept for a retry");

        // The daemon has done nothing since, so the next attempt only fetches
        // what is missing: there is nothing else to get.
        for file in std::fs::read_dir(lost.parent().unwrap()).unwrap() {
            std::fs::remove_file(file.unwrap().path()).unwrap();
        }
        std::fs::write(&lost, chunk).unwrap();
        a.migrate(origin, &a, &b).await;
        until("the retry", || !a.drives(origin)).await;
        assert!(b.state(origin) == Some(state(len)));
        assert!(!a.daemons.contains(origin));
        until("the chunks to go", || a.chunks() + b.chunks() == 0).await;
    }

    /// The real sizes, in megabytes: 200 by default, or what is in
    /// `NET_TEST_LARGE_MOVE_MIB`.
    #[cfg(feature = "dataforts")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[ignore = "writes the state to disk twice, encrypted"]
    async fn a_really_large_daemon_moves() {
        let mib = std::env::var("NET_TEST_LARGE_MOVE_MIB");
        let mib: usize = mib.map_or(200, |mib| mib.parse().unwrap());
        let len = (mib << 20) - 1024;
        let ([a, b], origin) = large_peers::<2>(len, 64 << 20).await;
        let before = a.state(origin).unwrap();
        let started = Instant::now();
        a.migrate(origin, &a, &b).await;
        println!("{mib} MiB written after {:?}", started.elapsed());
        while a.drives(origin) {
            assert!(started.elapsed() < Duration::from_secs(3600));
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        println!("{mib} MiB moved after {:?}", started.elapsed());
        assert!(b.state(origin) == Some(before), "the state is whole");
        assert!(!a.daemons.contains(origin));
        until("the chunks to go", || a.chunks() + b.chunks() == 0).await;
    }

    /// How long a daemon stands still when its log does not fit in memory. It has
    /// `NET_TEST_LARGE_MOVE_MIB` of state, 200 by default, and gets
    /// `NET_TEST_LARGE_LOG_MIB` of events during the move, 100 by default.
    #[cfg(feature = "dataforts")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[ignore = "writes the state and the events to disk twice, encrypted"]
    async fn a_large_daemon_stands_still_for_its_log() {
        let mib = |name: &str, default| {
            std::env::var(name).map_or(default, |mib| mib.parse::<usize>().unwrap())
        };
        let state = mib("NET_TEST_LARGE_MOVE_MIB", 200);
        let log = mib("NET_TEST_LARGE_LOG_MIB", 100);
        const EVENT: usize = 6000;
        let events = ((log << 20) / EVENT) as u64;

        let ([a, b], _) = large_peers::<2>(0, 64 << 20).await;
        let keypair = EntityKeypair::generate();
        let origin = keypair.origin_hash();
        let config = DaemonHostConfig::default();
        let daemon = Box::new(Pieces::new(state));
        let host = DaemonHost::new(daemon, keypair.clone(), config.clone());
        a.daemons.register(host).unwrap();
        let handler = b.mesh.migration_handler.load_full().unwrap();
        let target = handler.target_handler();
        target
            .factories()
            .register(keypair, config, || Box::new(Pieces::new(0)))
            .unwrap();

        let started = Instant::now();
        a.migrate(origin, &a, &b).await;
        println!("{state} MiB written after {:?}", started.elapsed());
        // The snapshot is taken, so all of these are logged.
        let daemons = a.daemons.clone();
        let busy = tokio::task::spawn_blocking(move || {
            let payload = Bytes::from(vec![7; EVENT]);
            let mut sent = 0;
            loop {
                let event = CausalEvent {
                    link: crate::adapter::net::state::causal::CausalLink {
                        origin_hash: 9,
                        horizon_encoded: 0,
                        sequence: sent,
                        parent_hash: 0,
                    },
                    payload: if sent < events {
                        payload.clone()
                    } else {
                        Bytes::new()
                    },
                    received_at: 0,
                };
                if daemons.deliver(origin, &event).is_err() {
                    return (sent, Instant::now());
                }
                sent += 1;
                if sent >= events {
                    std::thread::sleep(Duration::from_millis(1));
                }
            }
        });
        let live = || b.daemons.contains(origin) && !target.is_migrating(origin);
        while !live() {
            assert!(started.elapsed() < Duration::from_secs(3600));
            assert!(a.drives(origin) || live(), "the move failed");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        let live_at = Instant::now();
        let (sent, stopped_at) = busy.await.unwrap();
        println!("live after {:?}", live_at - started);
        println!(
            "stood still for {:?} with {sent} events, {} MiB of them",
            live_at.saturating_duration_since(stopped_at),
            (sent.min(events) as usize * EVENT) >> 20,
        );
        assert!(sent >= events, "the log is as large as it should be");
        let next = CausalEvent {
            link: crate::adapter::net::state::causal::CausalLink {
                origin_hash: 9,
                horizon_encoded: 0,
                sequence: sent,
                parent_hash: 0,
            },
            payload: Bytes::new(),
            received_at: 0,
        };
        let seen = b.daemons.deliver(origin, &next).unwrap();
        assert_eq!(seen[0].payload[..], (sent + 1).to_le_bytes());
        until("the target's chunks to go", || b.chunks() == 0).await;
    }

    /// How long a snapshot takes, for the plan.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[ignore = "a measurement"]
    async fn measure_migration() {
        for (announce, loss) in [(false, 0), (true, 0), (true, 100)] {
            for mib in [1, 10, 60] {
                let len = mib << 20;
                let ([a, b], origin) = peers::<2>(len, announce).await;
                if loss > 0 {
                    a.lose_every(loss);
                }
                let timeout = Duration::from_secs(5);
                let started = Instant::now();
                a.migrate(origin, &a, &b).await;
                a.orchestrator.set_progress_timeout(origin, timeout);
                until("it", || !a.orchestrator.is_migrating(origin)).await;
                println!(
                    "streams {announce} loss 1/{loss} {mib} MiB: {:?}, arrived: {}",
                    started.elapsed(),
                    b.state(origin) == Some(state(len)),
                );
            }
        }
    }
}
