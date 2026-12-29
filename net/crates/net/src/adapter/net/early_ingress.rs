//! Who reads a mesh node's socket before `start()`, and what becomes of the
//! datagrams it has no use for.
//!
//! The receive loop reads it from `start()` on. Before that only a running
//! `accept()` or `connect()` does, and each stops when it returns. A peer
//! whose msg2 was lost then sends its msg1 again to a node that reads
//! nothing, and gives up, although this node installed the session.
//!
//! So while a kept msg2 may still be asked for (see [`msg2_copies`]) and no
//! one else reads, a small task does. The task, `accept()` and `connect()`
//! all treat what they read the same way. A copy of an answered msg1 is
//! answered with the same msg2. Every other datagram that the reader cannot
//! use is set aside, in arrival order, for the receive loop.
//!
//! - **One datagram at a time.** Each is read, judged and set aside under one
//!   lock. Nothing is lost between two readers, and nothing arrives out of
//!   order.
//! - **`accept` and `connect` only want handshakes.** They look at the ones
//!   set aside before they read the socket, and leave the rest alone. Each
//!   remembers how far it has looked, so it sees no datagram twice.
//! - **A handshake for someone else stays for a while.** Another `accept` may
//!   run now or next. It has no use for one older than [`MSG1_RESEND_CAP`]:
//!   an initiator that still waits has sent a newer copy by then.
//! - **Bounded.** The task ends when no kept msg2 may be asked for any more:
//!   the peers that lack one have been silent for the node's
//!   [`patience`](super::msg2_copies::patience). It also ends when as much is
//!   set aside as the socket's own receive buffer holds. The rest then waits
//!   in the socket, as it did before this task existed.
//! - **An `accept` or `connect` has to read on when that much is held.** Then
//!   it drops. What does not come from a connected peer may hold half of the
//!   room at most, and goes first, the oldest before the others. So strangers
//!   never push out what a connected peer sent.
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
use tokio::time::Instant;

use super::super::protocol::{HEADER_SIZE, MAX_DATAGRAM_SIZE};
use super::super::transport::{ParsedPacket, PeerAddr, PeerSink};
use super::msg2_copies::Msg2Copies;
use super::{MeshNode, PeerInfo, MSG1_RESEND_CAP};

/// A datagram as it was read, and where it came from.
pub(super) type Datagram = (Bytes, SocketAddr);

/// What a reader reads with, answers from and tells peers by.
#[derive(Clone)]
pub(super) struct Sources {
    pub(super) sink: PeerSink,
    pub(super) copies: Arc<Msg2Copies>,
    pub(super) peers: Arc<DashMap<u64, PeerInfo>>,
    pub(super) session_ids: Arc<DashMap<u64, u64>>,
    pub(super) addresses: Arc<DashMap<PeerAddr, u64>>,
}

impl Sources {
    fn repeat_msg2(&self, handshake: &ParsedPacket) -> bool {
        MeshNode::repeat_msg2(handshake, &self.copies, &self.peers, &self.sink)
    }

    /// Whether a datagram comes from a connected peer, as far as that shows
    /// without decrypting it. A stranger does not know the session id. What
    /// carries none, such as a routed packet, goes by its source address.
    fn is_from_peer(&self, packet: Option<&ParsedPacket>, source: SocketAddr) -> bool {
        match packet {
            Some(p) if p.header.flags.is_handshake() => false,
            Some(p) => self.session_ids.contains_key(&p.header.session_id),
            None => self.addresses.contains_key(&PeerAddr::Udp(source)),
        }
    }
}

struct Entry {
    /// Its place in the order of arrival.
    seq: u64,
    data: Bytes,
    source: SocketAddr,
    handshake: bool,
    /// Set when a reader left it: when no other reader wants it any more.
    stale_at: Option<Instant>,
}

impl Entry {
    fn cost(&self) -> usize {
        self.data.len() + std::mem::size_of::<Self>()
    }
}

/// What was read and not used. Both queues are in the order of arrival.
#[derive(Default)]
struct SetAside {
    from_peers: VecDeque<Entry>,
    /// Every handshake, and what comes from strangers.
    others: VecDeque<Entry>,
    /// Bytes in both, each entry's own size included.
    held: usize,
    /// Bytes in `others`.
    others_held: usize,
    next_seq: u64,
}

impl SetAside {
    fn next_seq(&mut self) -> u64 {
        self.next_seq += 1;
        self.next_seq
    }

    fn push(&mut self, entry: Entry, from_peer: bool) {
        self.held += entry.cost();
        if from_peer {
            self.from_peers.push_back(entry);
        } else {
            self.others_held += entry.cost();
            self.others.push_back(entry);
        }
    }

    /// As [`Self::push`], but hold no more than `room`: drop older entries of
    /// strangers for it, or else the entry itself.
    fn push_within(&mut self, room: usize, entry: Entry, from_peer: bool) {
        let cost = entry.cost();
        let others_room = if from_peer { room } else { room / 2 };
        if self.held - self.others_held + cost > room || cost > others_room {
            return;
        }
        while self.held + cost > room || (!from_peer && self.others_held + cost > others_room) {
            self.remove_other(0);
        }
        self.push(entry, from_peer);
    }

    fn remove_other(&mut self, at: usize) {
        if let Some(entry) = self.others.remove(at) {
            self.held -= entry.cost();
            self.others_held -= entry.cost();
        }
    }

    /// Everything, in the order of arrival.
    fn into_datagrams(self) -> VecDeque<Datagram> {
        let mut all: Vec<Entry> = self.from_peers.into();
        all.extend(self.others);
        all.sort_by_key(|e| e.seq);
        all.into_iter().map(|e| (e.data, e.source)).collect()
    }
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
    set_aside: SetAside,
    watch: Option<Watch>,
    last_id: u64,
}

/// See the module docs.
#[derive(Default)]
pub(super) struct EarlyIngress {
    state: parking_lot::Mutex<State>,
    /// A reader left a handshake that another one may want.
    left: tokio::sync::Notify,
}

/// A handshake that a reader is to judge.
pub(super) struct Candidate<'a> {
    pub(super) packet: &'a ParsedPacket,
    /// What arrived after it and is set aside.
    newer: std::collections::vec_deque::Iter<'a, Entry>,
}

impl Candidate<'_> {
    /// Whether its sender has sent a different handshake since. An initiator
    /// that dials anew has given up the old one, and an answer to that would
    /// make a session it does not know.
    pub(super) fn is_outdated(&self) -> bool {
        self.newer.clone().any(|e| {
            e.handshake
                && PeerAddr::Udp(e.source) == self.packet.source
                && e.data.get(HEADER_SIZE..) != Some(&self.packet.payload[..])
        })
    }
}

/// What a reader makes of a handshake.
pub(super) enum Verdict<T> {
    /// It is the one the reader waited for.
    Use(T),
    /// Nobody needs it any more.
    Drop,
    /// It may be for someone else.
    Leave,
}

enum Step<T> {
    Done(T),
    /// Something was read. There may be more.
    More,
    /// The socket is empty.
    Wait,
}

/// Held by an `accept` or `connect` for as long as it may read the socket.
pub(super) struct ReaderGuard {
    early: Arc<EarlyIngress>,
    sources: Sources,
    /// Most bytes to set aside.
    room: usize,
    /// How far this reader has looked at what is set aside.
    looked_until: u64,
}

impl Drop for ReaderGuard {
    fn drop(&mut self) {
        self.early.reader_left(self.room, &self.sources);
    }
}

impl ReaderGuard {
    fn new(early: Arc<EarlyIngress>, sources: Sources, room: usize) -> Self {
        early.reader_came();
        Self {
            early,
            sources,
            room,
            looked_until: 0,
        }
    }

    /// Show `judge` each handshake this reader has not seen yet, until it uses
    /// one: first those set aside, then what the socket gets. Cancel-safe.
    ///
    /// `judge` runs under the lock, so no two readers use one handshake.
    pub(super) async fn next_handshake<T>(
        &mut self,
        buf: &mut [u8],
        mut judge: impl FnMut(Candidate<'_>) -> Verdict<T>,
    ) -> io::Result<T> {
        /// Datagrams to read before the caller's timers get a turn.
        const TURN: u32 = 32;
        let early = self.early.clone();
        let sink = self.sources.sink.clone();
        let mut read = 0;
        loop {
            let left = early.left.notified();
            tokio::pin!(left);
            // Before looking, so that nothing left meanwhile is missed.
            left.as_mut().enable();
            match self.step(buf, &mut judge)? {
                Step::Done(used) => return Ok(used),
                Step::More => {
                    read += 1;
                    if read % TURN == 0 {
                        tokio::task::yield_now().await;
                    }
                }
                Step::Wait => tokio::select! {
                    ready = sink.udp_socket().socket().readable() => ready?,
                    _ = left => {}
                },
            }
        }
    }

    fn step<T>(
        &mut self,
        buf: &mut [u8],
        judge: &mut impl FnMut(Candidate<'_>) -> Verdict<T>,
    ) -> io::Result<Step<T>> {
        let mut state = self.early.state.lock();
        let several = state.readers > 1;
        let aside = &mut state.set_aside;
        let stale_at = Instant::now() + MSG1_RESEND_CAP;

        let mut at = aside.others.partition_point(|e| e.seq <= self.looked_until);
        while let Some(entry) = aside.others.get(at) {
            self.looked_until = entry.seq;
            if !entry.handshake {
                at += 1;
                continue;
            }
            let fresh = entry.stale_at.is_none_or(|at| at > Instant::now());
            let packet = ParsedPacket::parse(entry.data.clone(), PeerAddr::Udp(entry.source))
                .filter(|p| fresh && !self.sources.repeat_msg2(p));
            let verdict = packet.map_or(Verdict::Drop, |packet| {
                judge(Candidate {
                    packet: &packet,
                    newer: aside.others.range(at + 1..),
                })
            });
            match verdict {
                Verdict::Leave => {
                    if let Some(entry) = aside.others.get_mut(at) {
                        entry.stale_at.get_or_insert(stale_at);
                    }
                    at += 1;
                }
                Verdict::Drop => aside.remove_other(at),
                Verdict::Use(used) => {
                    aside.remove_other(at);
                    return Ok(Step::Done(used));
                }
            }
        }

        let socket = self.sources.sink.udp_socket().socket();
        let (n, source) = match socket.try_recv_from(buf) {
            Ok(read) => read,
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => return Ok(Step::Wait),
            Err(e) => return Err(e),
        };
        let data = Bytes::copy_from_slice(&buf[..n]);
        let packet = ParsedPacket::parse(data.clone(), PeerAddr::Udp(source));
        let from_peer = self.sources.is_from_peer(packet.as_ref(), source);
        let handshake = packet.filter(|p| p.header.flags.is_handshake());
        let mut entry = Entry {
            seq: aside.next_seq(),
            data,
            source,
            handshake: handshake.is_some(),
            stale_at: None,
        };
        self.looked_until = entry.seq;
        if let Some(packet) = handshake {
            if self.sources.repeat_msg2(&packet) {
                return Ok(Step::More);
            }
            let candidate = Candidate {
                packet: &packet,
                newer: Default::default(),
            };
            match judge(candidate) {
                Verdict::Use(used) => return Ok(Step::Done(used)),
                Verdict::Drop => return Ok(Step::More),
                Verdict::Leave => entry.stale_at = Some(stale_at),
            }
        }
        let wanted_elsewhere = several && entry.handshake;
        aside.push_within(self.room, entry, from_peer);
        if wanted_elsewhere {
            self.early.left.notify_waiters();
        }
        Ok(Step::More)
    }
}

impl EarlyIngress {
    /// Retire the task and keep it away until the guard is dropped.
    pub(super) fn read_by_caller(node: &MeshNode) -> ReaderGuard {
        let sources = Sources {
            sink: node.sink.clone(),
            copies: node.msg2_copies.clone(),
            peers: node.peers.clone(),
            session_ids: node.session_id_to_node.clone(),
            addresses: node.addr_to_node.clone(),
        };
        let room = node.socket.recv_buffer_size();
        ReaderGuard::new(node.early_ingress.clone(), sources, room)
    }

    fn reader_came(&self) {
        let mut state = self.state.lock();
        state.readers += 1;
        state.watch = None;
    }

    fn reader_left(self: &Arc<Self>, room: usize, sources: &Sources) {
        let mut state = self.state.lock();
        state.readers -= 1;
        if state.readers > 0 || state.closed {
            return;
        }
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
            sources: sources.clone(),
            room,
            buf: vec![0u8; MAX_DATAGRAM_SIZE],
            task,
        });
    }

    /// Retire the task for good, and return what is still set aside.
    pub(super) fn close(&self) -> VecDeque<Datagram> {
        let mut state = self.state.lock();
        state.closed = true;
        state.watch = None;
        std::mem::take(&mut state.set_aside).into_datagrams()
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
            set_aside, watch, ..
        } = &mut *state;
        let Some(watch) = watch.as_mut().filter(|w| w.id == id) else {
            return Poll::Ready(());
        };
        let sources = &watch.sources;
        while set_aside.held < watch.room {
            let mut buf = ReadBuf::new(&mut watch.buf);
            let read = sources
                .sink
                .udp_socket()
                .socket()
                .poll_recv_from(cx, &mut buf);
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
            let packet = ParsedPacket::parse(data.clone(), PeerAddr::Udp(source));
            let from_peer = sources.is_from_peer(packet.as_ref(), source);
            let handshake = packet.filter(|p| p.header.flags.is_handshake());
            if handshake.as_ref().is_some_and(|p| sources.repeat_msg2(p)) {
                continue;
            }
            let entry = Entry {
                seq: set_aside.next_seq(),
                data,
                source,
                handshake: handshake.is_some(),
                stale_at: None,
            };
            set_aside.push(entry, from_peer);
        }
        Poll::Ready(())
    }
}

#[cfg(test)]
mod tests {
    use tokio::net::UdpSocket;

    use super::super::msg2_copies::{Resend, SessionState};
    use super::super::{NetSocket, PacketBuilder};
    use super::*;

    const PATIENCE: Duration = Duration::from_secs(10);

    /// A node's socket, and an `EarlyIngress` with one msg2 to repeat.
    struct Fixture {
        early: Arc<EarlyIngress>,
        socket: Arc<NetSocket>,
        copies: Arc<Msg2Copies>,
        /// A connected peer.
        peer: UdpSocket,
        stranger: UdpSocket,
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
                peer: UdpSocket::bind(any).await.unwrap(),
                stranger: UdpSocket::bind(any).await.unwrap(),
            }
        }

        /// An `accept` or `connect` that may read from now on.
        fn reader(&self, room: usize) -> ReaderGuard {
            let addresses = DashMap::new();
            addresses.insert(PeerAddr::Udp(self.peer.local_addr().unwrap()), 1);
            let sources = Sources {
                sink: PeerSink::new(self.socket.clone()),
                copies: self.copies.clone(),
                peers: Arc::default(),
                session_ids: Arc::default(),
                addresses: Arc::new(addresses),
            };
            ReaderGuard::new(self.early.clone(), sources, room)
        }

        async fn send(&self, from: &UdpSocket, data: &[u8]) {
            from.send_to(data, self.socket.local_addr()).await.unwrap();
        }

        async fn peer_sends(&self, numbers: std::ops::Range<u8>) {
            for n in numbers {
                self.send(&self.peer, &[n; 4]).await;
            }
        }

        fn watching(&self) -> bool {
            self.early.state.lock().watch.is_some()
        }

        fn set_aside(&self) -> usize {
            let state = self.early.state.lock();
            state.set_aside.from_peers.len() + state.set_aside.others.len()
        }

        /// The first byte of everything that is left for the receive loop.
        fn close(&self) -> Vec<u8> {
            let left = self.early.close();
            assert_eq!(self.early.state.lock().set_aside.held, 0);
            left.iter().map(|(data, _)| data[0]).collect()
        }
    }

    fn handshake(n: u8) -> Bytes {
        PacketBuilder::new(&[0u8; 32], 0).build_handshake(&[n; 48])
    }

    fn cost_of(len: usize) -> usize {
        len + std::mem::size_of::<Entry>()
    }

    /// Let `reader` look for handshake `wanted` and leave the others, for five
    /// seconds at most. Returns the numbers of the handshakes it was shown.
    async fn look(reader: &mut ReaderGuard, wanted: u8) -> Vec<u8> {
        let mut seen = Vec::new();
        let mut buf = [0u8; 256];
        let looking = reader.next_handshake(&mut buf, |c| {
            seen.push(c.packet.payload[0]);
            if c.packet.payload[0] == wanted {
                Verdict::Use(())
            } else {
                Verdict::Leave
            }
        });
        tokio::time::timeout(Duration::from_secs(5), looking)
            .await
            .expect("it got there")
            .unwrap();
        seen
    }

    async fn until(what: &str, done: impl Fn() -> bool) {
        let waited = tokio::time::timeout(Duration::from_secs(5), async {
            while !done() {
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        });
        waited.await.unwrap_or_else(|_| panic!("{what}"));
    }

    /// The task stops when it is full. A caller then reads on, and takes only
    /// its handshake. The receive loop gets the rest in the order it arrived.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_receive_loop_gets_every_datagram_in_order() {
        let f = Fixture::new().await;
        drop(f.reader(3 * cost_of(4)));
        f.peer_sends(0..10).await;
        until("the task stops when it is full", || !f.watching()).await;
        assert_eq!(f.set_aside(), 3);

        let mut reader = f.reader(usize::MAX);
        f.send(&f.stranger, &[10; 4]).await;
        f.send(&f.stranger, &handshake(1)).await;
        f.peer_sends(11..13).await;
        f.send(&f.stranger, &handshake(2)).await;
        assert_eq!(look(&mut reader, 1).await, [1]);
        assert_eq!(look(&mut reader, 2).await, [2]);
        drop(reader);
        f.peer_sends(13..15).await;
        until("the task reads again", || f.set_aside() == 15).await;
        assert_eq!(f.close(), (0..15).collect::<Vec<_>>());
    }

    /// While a caller reads, and after `close`, the task reads nothing and
    /// holds nothing of the node's.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_task_never_reads_beside_another_reader() {
        let f = Fixture::new().await;
        let held_elsewhere = Arc::strong_count(&f.socket);
        drop(f.reader(usize::MAX));
        f.peer_sends(0..1).await;
        until("the idle socket is read", || f.set_aside() == 1).await;

        // Two callers: it stays away until both have left.
        let (one, other) = (f.reader(usize::MAX), f.reader(usize::MAX));
        assert_eq!(Arc::strong_count(&f.socket), held_elsewhere + 2);
        drop(one);
        assert!(!f.watching(), "the other caller still reads");
        f.peer_sends(1..2).await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(f.set_aside(), 1);

        drop(other);
        until("it reads again", || f.set_aside() == 2).await;

        assert_eq!(f.close(), [0, 1]);
        assert_eq!(Arc::strong_count(&f.socket), held_elsewhere);
        drop(f.reader(usize::MAX));
        assert!(!f.watching(), "closed for good");
    }

    /// No task without a msg2 to repeat, and none once nobody asks for it. A
    /// copy of the msg1 moves that end.
    #[tokio::test(start_paused = true)]
    async fn the_task_lives_only_as_long_as_a_msg2_can_be_repeated() {
        let f = Fixture::new().await;
        let held_elsewhere = Arc::strong_count(&f.socket);
        drop(f.reader(usize::MAX));
        assert!(f.watching());
        tokio::time::sleep(PATIENCE / 2).await;
        let from = PeerAddr::Udp(f.peer.local_addr().unwrap());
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
        drop(nothing_sent.reader(usize::MAX));
        assert!(!nothing_sent.watching());
    }

    /// A handshake that one caller has no use for is there for the others,
    /// now or next. None sees it twice, and it does not stay for long.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_handshake_for_another_caller_is_left_for_it() {
        let f = Fixture::new().await;
        let (mut one, mut other) = (f.reader(usize::MAX), f.reader(usize::MAX));
        for n in [1, 2, 3] {
            f.send(&f.stranger, &handshake(n)).await;
        }
        assert_eq!(look(&mut one, 3).await, [1, 2, 3]);
        assert_eq!(look(&mut other, 2).await, [1, 2]);
        f.send(&f.stranger, &handshake(4)).await;
        assert_eq!(look(&mut one, 4).await, [4], "1 is still there");
        assert_eq!(look(&mut f.reader(usize::MAX), 1).await, [1]);

        // A caller that waits already hears of it, whoever reads it.
        let waiting = tokio::spawn(async move { look(&mut other, 6).await });
        let reading = tokio::spawn(async move { look(&mut one, 7).await });
        for n in [5, 6, 7] {
            f.send(&f.stranger, &handshake(n)).await;
        }
        assert!(waiting.await.unwrap().ends_with(&[6]));
        assert!(reading.await.unwrap().ends_with(&[7]));

        tokio::time::sleep(MSG1_RESEND_CAP + Duration::from_millis(100)).await;
        f.send(&f.stranger, &handshake(8)).await;
        assert_eq!(look(&mut f.reader(usize::MAX), 8).await, [8], "5 is old");
    }

    /// A caller can tell the handshake of a dial that its sender gave up.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_handshake_is_outdated_once_its_sender_sent_another() {
        let f = Fixture::new().await;
        for (from, n) in [(&f.stranger, 1), (&f.stranger, 2), (&f.peer, 3)] {
            f.send(from, &handshake(n)).await;
        }
        f.send(&f.stranger, &handshake(2)).await;
        f.send(&f.stranger, &handshake(4)).await;
        assert_eq!(look(&mut f.reader(usize::MAX), 4).await.len(), 5);
        let (mut seen, mut buf) = (Vec::new(), [0u8; 256]);
        let mut reader = f.reader(usize::MAX);
        let all = reader.next_handshake(&mut buf, |c| {
            seen.push((c.packet.payload[0], c.is_outdated()));
            Verdict::<()>::Leave
        });
        let waited = tokio::time::timeout(Duration::from_millis(100), all).await;
        assert!(waited.is_err(), "nothing was used");
        assert_eq!(seen, [(1, true), (2, false), (3, false), (2, false)]);
    }

    /// While a caller has to read on, the bound holds, and strangers push out
    /// nothing that a connected peer sent.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn strangers_do_not_push_out_what_a_peer_sent() {
        let f = Fixture::new().await;
        let room = 10 * cost_of(4);
        let mut reader = f.reader(room);
        let strangers = async |numbers: std::ops::Range<u8>| {
            for n in numbers {
                f.send(&f.stranger, &[n; 4]).await;
            }
        };
        strangers(100..120).await;
        f.peer_sends(0..4).await;
        strangers(120..140).await;
        f.send(&f.stranger, &handshake(1)).await;
        look(&mut reader, 1).await;
        assert_eq!(f.set_aside(), 9, "strangers get half of the room");
        assert!(f.early.state.lock().set_aside.held <= room);

        f.peer_sends(4..12).await;
        strangers(140..160).await;
        f.send(&f.stranger, &handshake(2)).await;
        look(&mut reader, 2).await;
        assert_eq!(f.close(), (0..10).collect::<Vec<_>>());
    }

    /// The caller's own timers run on while others keep the socket busy.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_caller_times_out_under_a_stream_of_other_traffic() {
        let f = Arc::new(Fixture::new().await);
        let flood = {
            let f = f.clone();
            tokio::spawn(async move {
                loop {
                    f.send(&f.peer, &[0; 4]).await;
                    f.send(&f.stranger, &handshake(1)).await;
                }
            })
        };
        let mut reader = f.reader(100 * cost_of(4));
        let (mut seen, mut buf) = (0u32, [0u8; 256]);
        let begun = Instant::now();
        let looking = reader.next_handshake(&mut buf, |_| {
            seen += 1;
            Verdict::<()>::Leave
        });
        let mut ticks = 0;
        let ticking = async {
            loop {
                tokio::time::sleep(Duration::from_millis(20)).await;
                ticks += 1;
            }
        };
        let both = async {
            tokio::select! {
                biased;
                _ = looking => {}
                () = ticking => {}
            }
        };
        let timed_out = tokio::time::timeout(Duration::from_millis(500), both).await;
        flood.abort();
        assert!(timed_out.is_err());
        assert!(begun.elapsed() < Duration::from_secs(3));
        assert!(seen > 10 && ticks > 3, "{seen} handshakes, {ticks} ticks");
    }
}
