//! The node's side of daemon migration: carrying the messages of the
//! migration handler (`docs/internal/plans/MIGRATION_RELIABLE_TRANSPORT_PLAN.md`).
//!
//! The handler takes a message and returns the messages to send. It runs user
//! code (`snapshot()`, `restore()`) over up to 64 MiB of state, so it must not
//! run on the ingress task, where it would hold up every peer. Each daemon
//! that is migrating has a queue and one task working through it, so one
//! migration's messages are handled in the order they came, one at a time,
//! and another migration's do not wait for them.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Weak};

use bytes::Bytes;
use parking_lot::Mutex;

use super::MeshNode;
use crate::adapter::net::compute::orchestrator::{wire, MAX_PENDING_REASSEMBLY_BYTES};
use crate::adapter::net::compute::SUBPROTOCOL_MIGRATION;
use crate::adapter::net::subprotocol::OutboundMigrationMessage;

/// The most bytes to hold for handlers that have not got to them. Two whole
/// snapshots; a peer that sends more than that faster than it is handled is
/// not migrating anything.
const MAX_QUEUED_BYTES: usize = 2 * MAX_PENDING_REASSEMBLY_BYTES;

/// How many answers to its own answers a node may give. A correct handler
/// converges in a few; one that does not must not run for ever.
const MAX_LOOPBACK_HOPS: u8 = 32;

/// One message waiting for the handler.
struct Queued {
    payload: Bytes,
    from_node: u64,
    /// How many times a message led to another to this node itself.
    hops: u8,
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
        let bytes = queues.bytes.saturating_add(message.payload.len());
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
            Some(message) => queues.bytes -= message.payload.len(),
            None => {
                queues.by_daemon.remove(&daemon_origin);
            }
        }
        next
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
        payload,
        from_node,
        hops,
    };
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
        let handled = tokio::task::spawn_blocking(move || {
            handler.handle_message(&message.payload, message.from_node)
        });
        match handled.await {
            Ok(Ok(answers)) => mesh.send_migration(answers, hops + 1).await,
            Ok(Err(e)) => tracing::warn!(error = %e, "migration handler error"),
            Err(e) => tracing::warn!(error = %e, "migration handler did not return"),
        }
    }
}

impl MeshNode {
    /// Send what the migration handler returned, in order. A message to this
    /// node itself goes to its queue.
    pub(super) async fn send_migration(&self, messages: Vec<OutboundMigrationMessage>, hops: u8) {
        for message in messages {
            let to = message.dest_node;
            if to == self.node_id {
                if let Some(node) = self.self_weak.get() {
                    let payload = Bytes::from(message.payload);
                    queue(node, &self.migration_inbox, payload, to, hops);
                }
                continue;
            }
            let sent = self
                .send_subprotocol_to_node(to, SUBPROTOCOL_MIGRATION, &message.payload)
                .await;
            if let Err(e) = sent {
                tracing::debug!(to = format!("{to:#x}"), error = %e, "migration message not sent");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn message(payload: &'static [u8], from_node: u64) -> Queued {
        Queued {
            payload: Bytes::from_static(payload),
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
        let next = |daemon| inbox.next(daemon).map(|m| (m.payload, m.from_node));
        assert_eq!(next(1), Some((Bytes::from_static(b"a"), 10)));
        assert_eq!(next(1), Some((Bytes::from_static(b"b"), 11)));
        // The task has not ended yet, so it will see this one.
        assert!(!inbox.push(1, message(b"d", 13)));
        assert_eq!(next(1), Some((Bytes::from_static(b"d"), 13)));
        assert_eq!(next(1), None);
        assert!(inbox.push(1, message(b"e", 14)), "and now it has ended");
        assert_eq!(inbox.queues.lock().bytes, 2);
    }

    #[test]
    fn what_waits_is_bounded() {
        let inbox = MigrationInbox::default();
        let big = |from_node| Queued {
            payload: Bytes::from(vec![0; MAX_QUEUED_BYTES / 2]),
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
