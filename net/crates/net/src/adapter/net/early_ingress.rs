//! Who reads a mesh node's socket before `start()`.
//!
//! The receive loop reads it from `start()` on. Before that only a running
//! `accept()` or `connect()` does, and each stops when it returns. A peer
//! whose msg2 was lost then sends its msg1 again to a node that reads
//! nothing, and gives up, although this node installed the session.
//!
//! So while a kept msg2 may still be asked for (see [`msg2_copies`]) and no
//! one else reads, a small task does. It answers a copy of an answered msg1
//! with the same msg2. Every other datagram it sets aside, in arrival order,
//! for whoever reads next: an `accept()`, a `connect()` or the receive loop
//! takes what was set aside before it reads the socket.
//!
//! - **One reader.** The task reads and sets aside under one lock, and a
//!   later reader first retires it under the same lock. Nothing is lost
//!   between the two, and nothing arrives out of order.
//! - **Bounded.** The task ends when no kept msg2 may be asked for any more:
//!   the peers that lack one have been silent for the node's
//!   [`patience`](super::msg2_copies::patience). It also ends when it has set
//!   aside as much as the socket's own receive buffer holds. The rest then
//!   waits in the socket, as it did before this task existed.
//! - **Nothing outlives the node.** The task holds only [`EarlyIngress`]. What
//!   it reads with, the socket included, belongs to the lock's state and is
//!   dropped there when the task is retired.
//!
//! [`msg2_copies`]: super::msg2_copies

use std::collections::VecDeque;
use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use dashmap::DashMap;
use tokio::io::ReadBuf;
use tokio::net::UdpSocket;
use tokio::time::Instant;

use super::super::protocol::MAX_PACKET_SIZE;
use super::super::transport::{ParsedPacket, PeerAddr, PeerSink};
use super::msg2_copies::Msg2Copies;
use super::{MeshNode, PeerInfo};

/// A datagram as it was read, and where it came from.
pub(super) type Datagram = (Bytes, SocketAddr);

/// What the task reads with and answers from.
pub(super) struct Sources {
    pub(super) sink: PeerSink,
    pub(super) copies: Arc<Msg2Copies>,
    pub(super) peers: Arc<DashMap<u64, PeerInfo>>,
}

/// The running task's half of the state. Dropping it retires the task.
struct Watch {
    id: u64,
    sources: Sources,
    /// Most bytes to set aside.
    room: usize,
    buf: Vec<u8>,
    task: tokio::task::AbortHandle,
}

impl Drop for Watch {
    fn drop(&mut self) {
        // Only so that it does not stay parked: without its `Watch` it can
        // no longer read anything.
        self.task.abort();
    }
}

#[derive(Default)]
struct State {
    /// `accept` and `connect` calls that may be reading the socket.
    readers: usize,
    /// The receive loop has the socket, or the node is gone.
    closed: bool,
    set_aside: VecDeque<Datagram>,
    /// Bytes in `set_aside`, each entry's own size included.
    held: usize,
    watch: Option<Watch>,
    last_id: u64,
}

fn cost(data: &Bytes) -> usize {
    data.len() + std::mem::size_of::<Datagram>()
}

/// See the module docs.
#[derive(Default)]
pub(super) struct EarlyIngress {
    state: parking_lot::Mutex<State>,
}

/// Held by an `accept` or `connect` for as long as it may read the socket.
pub(super) struct ReaderGuard<'a> {
    node: &'a MeshNode,
}

impl Drop for ReaderGuard<'_> {
    fn drop(&mut self) {
        let node = self.node;
        let room = node.socket.recv_buffer_size();
        node.early_ingress.reader_left(room, || Sources {
            sink: node.sink.clone(),
            copies: node.msg2_copies.clone(),
            peers: node.peers.clone(),
        });
    }
}

impl EarlyIngress {
    /// Retire the task and keep it away until the guard is dropped.
    pub(super) fn read_by_caller(node: &MeshNode) -> ReaderGuard<'_> {
        node.early_ingress.reader_came();
        ReaderGuard { node }
    }

    fn reader_came(&self) {
        let mut state = self.state.lock();
        state.readers += 1;
        state.watch = None;
    }

    fn reader_left(self: &Arc<Self>, room: usize, sources: impl FnOnce() -> Sources) {
        let mut state = self.state.lock();
        state.readers -= 1;
        if state.readers > 0 || state.closed {
            return;
        }
        let sources = sources();
        if sources.copies.open_for(Instant::now()).is_none() {
            return;
        }
        // A caller's future can be dropped outside a runtime. Then nobody
        // reads until the next caller does.
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        state.last_id += 1;
        let id = state.last_id;
        // It cannot read before the lock is released, with `watch` set.
        let task = runtime.spawn(Arc::clone(self).run(id)).abort_handle();
        state.watch = Some(Watch {
            id,
            sources,
            room,
            buf: vec![0u8; MAX_PACKET_SIZE],
            task,
        });
    }

    /// Retire the task for good, and return what is still set aside.
    pub(super) fn close(&self) -> VecDeque<Datagram> {
        let mut state = self.state.lock();
        state.closed = true;
        state.watch = None;
        state.held = 0;
        std::mem::take(&mut state.set_aside)
    }

    /// The next datagram for a caller that holds a [`ReaderGuard`]: the oldest
    /// one set aside, else the next from `socket`. Cancel-safe.
    pub(super) async fn recv_from(
        &self,
        socket: &UdpSocket,
        buf: &mut [u8],
    ) -> io::Result<Datagram> {
        if let Some(datagram) = self.pop() {
            return Ok(datagram);
        }
        let (n, source) = socket.recv_from(buf).await?;
        Ok((Bytes::copy_from_slice(&buf[..n]), source))
    }

    fn pop(&self) -> Option<Datagram> {
        let mut state = self.state.lock();
        let datagram = state.set_aside.pop_front()?;
        state.held -= cost(&datagram.0);
        Some(datagram)
    }

    /// How long the task still has a msg2 to repeat, if nobody asks before.
    fn open_for(&self, id: u64) -> Option<Duration> {
        let state = self.state.lock();
        let watch = state.watch.as_ref().filter(|w| w.id == id)?;
        watch.sources.copies.open_for(Instant::now())
    }

    async fn run(self: Arc<Self>, id: u64) {
        // Looked at again at least once a day, so that no setting can
        // overflow the clock.
        const DAY: Duration = Duration::from_secs(24 * 60 * 60);
        let expiry = tokio::time::sleep(Duration::ZERO);
        tokio::pin!(expiry);
        std::future::poll_fn(|cx| {
            // First, so that a flood cannot use up the task's budget before
            // the timer is looked at.
            while expiry.as_mut().poll(cx).is_ready() {
                // Each copy of a msg1 moves the end.
                let Some(left) = self.open_for(id) else {
                    return Poll::Ready(());
                };
                expiry.as_mut().reset(Instant::now() + left.min(DAY));
            }
            self.poll_read(id, cx)
        })
        .await;
        let mut state = self.state.lock();
        if state.watch.as_ref().is_some_and(|w| w.id == id) {
            state.watch = None;
        }
    }

    /// Read what is there. Ready when the task is retired or has no more to
    /// do.
    fn poll_read(&self, id: u64, cx: &mut Context<'_>) -> Poll<()> {
        let mut state = self.state.lock();
        let State {
            set_aside,
            held,
            watch,
            ..
        } = &mut *state;
        let Some(watch) = watch.as_mut().filter(|w| w.id == id) else {
            return Poll::Ready(());
        };
        let Sources {
            sink,
            copies,
            peers,
        } = &watch.sources;
        while *held < watch.room {
            let mut buf = ReadBuf::new(&mut watch.buf);
            let read = sink.udp_socket().socket().poll_recv_from(cx, &mut buf);
            let source = match std::task::ready!(read) {
                Ok(source) => source,
                Err(e) => {
                    // Not fatal, as in the receive loop: Windows reports an
                    // earlier send to a closed port here.
                    tracing::debug!(error = %e, "mesh receive error before start");
                    continue;
                }
            };
            let data = Bytes::copy_from_slice(buf.filled());
            let repeated = ParsedPacket::parse(data.clone(), PeerAddr::Udp(source))
                .filter(|p| p.header.flags.is_handshake())
                .is_some_and(|p| MeshNode::repeat_msg2(&p, copies, peers, sink));
            if !repeated {
                *held += cost(&data);
                set_aside.push_back((data, source));
            }
        }
        Poll::Ready(())
    }
}

#[cfg(test)]
mod tests {
    use super::super::msg2_copies::{Resend, SessionState};
    use super::super::NetSocket;
    use super::*;

    const PATIENCE: Duration = Duration::from_secs(10);

    /// A node's socket, and an `EarlyIngress` with one msg2 to repeat.
    struct Fixture {
        early: Arc<EarlyIngress>,
        socket: Arc<NetSocket>,
        copies: Arc<Msg2Copies>,
        from: UdpSocket,
    }

    impl Fixture {
        async fn new() -> Self {
            let any: SocketAddr = "127.0.0.1:0".parse().unwrap();
            let copies = Arc::new(Msg2Copies::new(PATIENCE));
            let sent = Resend {
                peer_node_id: 1,
                session_id: 1,
                datagram: Bytes::from_static(b"msg2"),
                next_hop: PeerAddr::Udp(any),
                asked_from: None,
            };
            copies.keep([1; 32], sent, Instant::now());
            Self {
                early: Arc::default(),
                socket: Arc::new(NetSocket::new(any).await.unwrap()),
                copies,
                from: UdpSocket::bind(any).await.unwrap(),
            }
        }

        /// A caller has read the socket and returned.
        fn read_once(&self, room: usize) {
            self.early.reader_came();
            self.leave(room);
        }

        fn leave(&self, room: usize) {
            self.early.reader_left(room, || Sources {
                sink: PeerSink::new(self.socket.clone()),
                copies: self.copies.clone(),
                peers: Arc::default(),
            });
        }

        async fn send(&self, numbers: std::ops::Range<u8>) {
            for n in numbers {
                let to = self.socket.local_addr();
                self.from.send_to(&[n; 4], to).await.unwrap();
            }
        }

        async fn receive(&self) -> u8 {
            let mut buf = [0u8; 64];
            let next = self.early.recv_from(self.socket.socket(), &mut buf);
            let (data, _) = tokio::time::timeout(Duration::from_secs(5), next)
                .await
                .expect("nothing was lost")
                .unwrap();
            data[0]
        }

        fn watching(&self) -> bool {
            self.early.state.lock().watch.is_some()
        }

        fn set_aside(&self) -> usize {
            self.early.state.lock().set_aside.len()
        }
    }

    async fn until(what: &str, done: impl Fn() -> bool) {
        let waited = tokio::time::timeout(Duration::from_secs(5), async {
            while !done() {
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        });
        waited.await.unwrap_or_else(|_| panic!("{what}"));
    }

    /// The task stops when it is full, and the next reader gets everything in
    /// the order it arrived: first what was set aside, then the socket's.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_next_reader_gets_every_datagram_in_order() {
        let f = Fixture::new().await;
        let room = 3 * cost(&Bytes::from_static(&[0; 4]));
        f.read_once(room);
        f.send(0..10).await;
        until("the task stops when it is full", || !f.watching()).await;
        assert_eq!(f.set_aside(), 3);

        f.early.reader_came();
        for n in 0..10 {
            assert_eq!(f.receive().await, n);
        }
        assert_eq!(f.early.state.lock().held, 0);
    }

    /// While a caller reads, and after `close`, the task reads nothing and
    /// holds nothing of the node's.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_task_never_reads_beside_another_reader() {
        let f = Fixture::new().await;
        let held_elsewhere = Arc::strong_count(&f.socket);
        f.read_once(usize::MAX);
        f.send(0..1).await;
        until("the idle socket is read", || f.set_aside() == 1).await;

        // Two callers: it stays away until both have left.
        f.early.reader_came();
        f.early.reader_came();
        assert_eq!(Arc::strong_count(&f.socket), held_elsewhere);
        f.leave(usize::MAX);
        assert!(!f.watching(), "the other caller still reads");
        f.send(1..2).await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(f.set_aside(), 1);

        f.leave(usize::MAX);
        until("it reads again", || f.set_aside() == 2).await;

        let set_aside: Vec<u8> = f.early.close().iter().map(|(d, _)| d[0]).collect();
        assert_eq!(set_aside, [0, 1]);
        assert_eq!(Arc::strong_count(&f.socket), held_elsewhere);
        f.read_once(usize::MAX);
        assert!(!f.watching(), "closed for good");
    }

    /// No task without a msg2 to repeat, and none once nobody asks for it. A
    /// copy of the msg1 moves that end.
    #[tokio::test(start_paused = true)]
    async fn the_task_lives_only_as_long_as_a_msg2_can_be_repeated() {
        let f = Fixture::new().await;
        let held_elsewhere = Arc::strong_count(&f.socket);
        f.read_once(usize::MAX);
        assert!(f.watching());
        tokio::time::sleep(PATIENCE / 2).await;
        let from = PeerAddr::Udp(f.from.local_addr().unwrap());
        let unconfirmed = |_, _| SessionState::Unconfirmed;
        f.copies
            .asked_again(&[1; 32], from, Instant::now(), unconfirmed);
        tokio::time::sleep(PATIENCE - Duration::from_secs(1)).await;
        assert!(f.watching(), "asked for half way");
        tokio::time::sleep(Duration::from_secs(2)).await;
        assert!(!f.watching());
        assert_eq!(Arc::strong_count(&f.socket), held_elsewhere);

        let nothing_sent = Fixture {
            copies: Arc::new(Msg2Copies::new(PATIENCE)),
            ..Fixture::new().await
        };
        nothing_sent.read_once(usize::MAX);
        assert!(!nothing_sent.watching());
    }
}
