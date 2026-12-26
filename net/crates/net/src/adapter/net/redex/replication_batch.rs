//! One packet for the heartbeats of many channels.
//!
//! Every replicated channel heartbeats every other member of its replica set
//! twice a second, and each heartbeat was a packet of its own: 10,000 idle
//! channels at factor 3 sent 40,000 packets a second. A node pair shares many
//! channels, and a packet holds many events, so heartbeats for one peer wait
//! [`GATHER`] for each other and travel together. A receiver of any version
//! hands each event of a packet to its channel, so nothing changes for it.
//!
//! The other messages are not held back.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures::future::BoxFuture;
use parking_lot::Mutex;
use tokio::sync::Notify;
use tokio::task::JoinHandle;

use super::replication::{
    SyncHeartbeat, SyncNack, SyncRangePart, SyncRangeRequest, SyncRequest, SyncResponse,
    SyncStatePart, SyncStateRequest, SUBPROTOCOL_REDEX,
};
use super::replication_runtime::ReplicationDispatcher;
use crate::adapter::net::behavior::placement::NodeId;
use crate::adapter::net::MeshNode;
use crate::error::AdapterError;
use net_wire::protocol::{EventFrame, MAX_PAYLOAD_SIZE};

/// How long a heartbeat may wait for others. A peer is given up on after
/// three missed intervals, of 100 ms at the least.
const GATHER: Duration = Duration::from_millis(10);

/// How long one round may spend on a peer. A path that takes nothing, such as a
/// stuck tunnel, loses its heartbeats and does not hold up those of the others.
const SEND_WITHIN: Duration = Duration::from_millis(50);

/// Sends one packet's events to a peer.
type SendPacket = Arc<dyn Fn(NodeId, Vec<Bytes>) -> BoxFuture<'static, ()> + Send + Sync>;

/// Heartbeats waiting for a packet.
#[derive(Default)]
struct Waiting {
    /// By peer, in the order they came.
    heartbeats: Mutex<BTreeMap<NodeId, Vec<Bytes>>>,
    some: Notify,
}

/// Gathers heartbeats. One task sends them, started by the first.
struct Batches {
    waiting: Arc<Waiting>,
    send: SendPacket,
    task: Mutex<Task>,
}

enum Task {
    NotStarted,
    Running(JoinHandle<()>),
    /// No heartbeat goes out any more.
    Closed,
}

impl Batches {
    fn new(send: SendPacket) -> Self {
        Self {
            waiting: Arc::default(),
            send,
            task: Mutex::new(Task::NotStarted),
        }
    }

    /// Have `heartbeat` sent to `peer` with the next packet.
    fn add(&self, peer: NodeId, heartbeat: Bytes) {
        {
            let mut task = self.task.lock();
            match *task {
                Task::Closed => return,
                Task::Running(_) => {}
                Task::NotStarted => {
                    let run = send_waiting(self.waiting.clone(), self.send.clone());
                    *task = Task::Running(tokio::spawn(run));
                }
            }
        }
        let mut heartbeats = self.waiting.heartbeats.lock();
        heartbeats.entry(peer).or_default().push(heartbeat);
        drop(heartbeats);
        self.waiting.some.notify_one();
    }

    /// Stop, and return once the task has let go of what it holds.
    async fn close(&self) {
        let task = std::mem::replace(&mut *self.task.lock(), Task::Closed);
        if let Task::Running(task) = task {
            task.abort();
            let _ = task.await;
        }
    }
}

impl Drop for Batches {
    fn drop(&mut self) {
        if let Task::Running(task) = self.task.get_mut() {
            task.abort();
        }
    }
}

async fn send_waiting(waiting: Arc<Waiting>, send: SendPacket) {
    loop {
        waiting.some.notified().await;
        tokio::time::sleep(GATHER).await;
        let taken = std::mem::take(&mut *waiting.heartbeats.lock());
        let to_each = taken.into_iter().map(|(peer, heartbeats)| {
            let send = &send;
            tokio::time::timeout(SEND_WITHIN, async move {
                for packet in packets(heartbeats) {
                    send(peer, packet).await;
                }
            })
        });
        futures::future::join_all(to_each).await;
    }
}

/// `events`, in as few packets as hold them.
fn packets(events: Vec<Bytes>) -> Vec<Vec<Bytes>> {
    let mut packets: Vec<Vec<Bytes>> = Vec::new();
    let mut room = 0;
    for event in events {
        let size = EventFrame::LEN_SIZE + event.len();
        match packets.last_mut() {
            Some(packet) if size <= room => packet.push(event),
            _ => {
                packets.push(vec![event]);
                room = MAX_PAYLOAD_SIZE;
            }
        }
        room = room.saturating_sub(size);
    }
    packets
}

/// Sends a manager's replication messages over its mesh.
pub(super) struct BatchingDispatcher {
    mesh: Arc<MeshNode>,
    batches: Batches,
}

impl BatchingDispatcher {
    pub(super) fn new(mesh: Arc<MeshNode>) -> Self {
        let over = mesh.clone();
        let send = move |peer, events: Vec<Bytes>| -> BoxFuture<'static, ()> {
            let mesh = over.clone();
            Box::pin(async move {
                let sent = mesh.send_subprotocol_events_to_node(peer, SUBPROTOCOL_REDEX, events);
                if let Err(e) = sent.await {
                    tracing::trace!(target=?peer, error=?e, "replication: heartbeat send failed");
                }
            })
        };
        Self {
            mesh,
            batches: Batches::new(Arc::new(send)),
        }
    }

    /// Send no more heartbeats, and hold the mesh in no task.
    pub(super) async fn close(&self) {
        self.batches.close().await;
    }
}

#[async_trait::async_trait]
impl ReplicationDispatcher for BatchingDispatcher {
    async fn send_heartbeat(&self, target: NodeId, msg: SyncHeartbeat) -> Result<(), AdapterError> {
        self.batches.add(target, msg.to_bytes().into());
        Ok(())
    }
    async fn send_sync_request(
        &self,
        target: NodeId,
        msg: SyncRequest,
    ) -> Result<(), AdapterError> {
        self.mesh.send_sync_request(target, msg).await
    }
    async fn send_sync_response(
        &self,
        target: NodeId,
        msg: SyncResponse,
    ) -> Result<(), AdapterError> {
        self.mesh.send_sync_response(target, msg).await
    }
    async fn send_sync_nack(&self, target: NodeId, msg: SyncNack) -> Result<(), AdapterError> {
        self.mesh.send_sync_nack(target, msg).await
    }
    async fn send_range_request(
        &self,
        target: NodeId,
        msg: SyncRangeRequest,
    ) -> Result<(), AdapterError> {
        self.mesh.send_range_request(target, msg).await
    }
    async fn send_state_request(
        &self,
        target: NodeId,
        msg: SyncStateRequest,
    ) -> Result<(), AdapterError> {
        self.mesh.send_state_request(target, msg).await
    }
    async fn send_state_part(
        &self,
        target: NodeId,
        msg: SyncStatePart,
    ) -> Result<(), AdapterError> {
        self.mesh.send_state_part(target, msg).await
    }
    async fn send_range_part(
        &self,
        target: NodeId,
        msg: SyncRangePart,
    ) -> Result<(), AdapterError> {
        self.mesh.send_range_part(target, msg).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Audit issue 197. The heartbeats of many channels to one peer share
    /// packets that fit, in order, and a lone one still goes out.
    #[tokio::test(start_paused = true)]
    async fn heartbeats_to_one_peer_share_packets() {
        type Sent = Arc<Mutex<Vec<(NodeId, Vec<Bytes>)>>>;
        let sent = Sent::default();
        let to = sent.clone();
        let batches = Batches::new(Arc::new(move |peer, events| {
            if peer == 3 {
                return Box::pin(std::future::pending());
            }
            to.lock().push((peer, events));
            Box::pin(async {})
        }));
        let heartbeat = |n: u32| {
            let mut bytes = vec![0; 53];
            bytes[..4].copy_from_slice(&n.to_le_bytes());
            Bytes::from(bytes)
        };
        for n in 0..300 {
            batches.add(1, heartbeat(n));
            batches.add(2, heartbeat(n));
        }
        tokio::time::sleep(GATHER * 2).await;
        {
            let sent = std::mem::take(&mut *sent.lock());
            assert_eq!(sent.len(), 6, "300 to a peer fill three packets");
            for peer in [1, 2] {
                let packets = sent.iter().filter(|(to, _)| *to == peer);
                let events: Vec<_> = packets.flat_map(|(_, events)| events.clone()).collect();
                assert_eq!(events, (0..300).map(heartbeat).collect::<Vec<_>>());
            }
            for (_, packet) in &sent {
                assert!(EventFrame::calculate_size(packet) <= MAX_PAYLOAD_SIZE);
            }
        }
        // A peer that takes nothing holds up a round, not the others for good.
        batches.add(3, heartbeat(7));
        tokio::time::sleep(GATHER * 2).await;
        batches.add(1, heartbeat(7));
        tokio::time::sleep(SEND_WITHIN + GATHER * 2).await;
        assert_eq!(*sent.lock(), [(1, vec![heartbeat(7)])]);

        batches.close().await;
        batches.add(1, heartbeat(8));
        tokio::time::sleep(GATHER * 2).await;
        assert_eq!(sent.lock().len(), 1);
    }
}
