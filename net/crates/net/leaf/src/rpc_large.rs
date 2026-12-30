//! nRPC frames larger than a leaf sends in one go.
//!
//! The format is [`net_wire::rpc_fragment`], shared with the native node. A
//! leaf has no task that could wait for a stream's window, so what does not
//! fit yet waits in [`Outgoing`], and [`crate::node::LeafNode`] sends on as
//! credit comes back. [`Arriving`] puts the frames of peers together.

use crate::collections::{Map, PeerMap};
use crate::control_plane::NodeId;
use crate::rpc_wire::{
    EventMeta, RpcRequestPayload, DISPATCH_RPC_CANCEL, DISPATCH_RPC_REQUEST,
    DISPATCH_RPC_REQUEST_CHUNK, DISPATCH_RPC_RESPONSE,
};
use bytes::Bytes;
use core::time::Duration;
use net_wire::clock::Instant;
use net_wire::rpc_fragment::{Assembly, FragmentError, FragmentHeader};
use std::collections::VecDeque;

/// The most bytes of unfinished frames held for one peer and for all.
#[cfg(not(feature = "compact-buffers"))]
const ARRIVING_MAX: (usize, usize) = (16 << 20, 64 << 20);
/// Firmware: its whole heap is a few hundred KiB.
#[cfg(feature = "compact-buffers")]
const ARRIVING_MAX: (usize, usize) = (32 << 10, 64 << 10);

/// How long a frame may go without a slice. Longer than a native sender waits
/// for a full window (30 s).
const IDLE: Duration = Duration::from_secs(40);

/// Frames waiting for their stream's window, in order. A stream's later frames
/// wait behind them, small ones too.
#[derive(Default)]
pub(crate) struct Outgoing {
    streams: Map<(NodeId, u64), VecDeque<Bytes>>,
    next_item: u32,
}

impl Outgoing {
    pub(crate) fn is_waiting(&self, peer: NodeId, stream_id: u64) -> bool {
        self.streams.contains_key(&(peer, stream_id))
    }

    pub(crate) fn streams(&self) -> Vec<(NodeId, u64)> {
        self.streams.keys().copied().collect()
    }

    /// Queue `frame`, cut if it is larger than a packet.
    pub(crate) fn push(
        &mut self,
        peer: NodeId,
        stream_id: u64,
        frame: &[u8],
    ) -> Result<(), FragmentError> {
        self.next_item = self.next_item.wrapping_add(1);
        let pieces = net_wire::rpc_fragment::split(Bytes::copy_from_slice(frame), self.next_item)?;
        if !self.is_waiting(peer, stream_id) {
            self.streams.insert((peer, stream_id), VecDeque::new());
        }
        if let Some(queue) = self.streams.get_mut(&(peer, stream_id)) {
            queue.extend(pieces);
        }
        Ok(())
    }

    /// The call is cancelled: what it still had to send is not sent.
    pub(crate) fn drop_call(&mut self, peer: NodeId, stream_id: u64, call_id: u64) {
        if let Some(queue) = self.streams.get_mut(&(peer, stream_id)) {
            queue.retain(|frame| {
                EventMeta::from_bytes(frame).is_none_or(|meta| meta.seq_or_ts != call_id)
            });
        }
        self.drop_if_empty(peer, stream_id);
    }

    pub(crate) fn front(&self, peer: NodeId, stream_id: u64) -> Option<Bytes> {
        self.streams.get(&(peer, stream_id))?.front().cloned()
    }

    pub(crate) fn pop(&mut self, peer: NodeId, stream_id: u64) {
        if let Some(queue) = self.streams.get_mut(&(peer, stream_id)) {
            queue.pop_front();
        }
        self.drop_if_empty(peer, stream_id);
    }

    fn drop_if_empty(&mut self, peer: NodeId, stream_id: u64) {
        let key = (peer, stream_id);
        if self.streams.get(&key).is_some_and(VecDeque::is_empty) {
            self.streams.remove(&key);
        }
    }

    pub(crate) fn drop_stream(&mut self, peer: NodeId, stream_id: u64) {
        self.streams.remove(&(peer, stream_id));
    }

    pub(crate) fn drop_peer(&mut self, peer: NodeId) {
        self.streams.retain(|(p, _), _| *p != peer);
    }
}

/// Session incarnation, stream id, call id.
pub(crate) type FrameKey = (u64, u64, u64);

struct Partial {
    peer: NodeId,
    assembly: Assembly,
    total: usize,
    /// When its first fragment came.
    began: Instant,
    last: Instant,
    /// A request whose headers have not been looked at yet.
    wants_head: bool,
}

/// What came of a fragment.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Arrival {
    /// More is to come, or it belongs to a frame that was given up.
    Wait,
    /// The headers of a request whose body is still arriving, with an empty
    /// body: time to refuse the caller, and then [`Arriving::drop_call`]. Also
    /// when its first fragment came.
    Head(RpcRequestPayload, Instant),
    /// The whole frame, and when its first fragment came.
    Whole(Bytes, Instant),
    /// The frame is dropped, and its call cannot go on.
    Refused {
        /// Whether there was no room, rather than something wrong.
        busy: bool,
    },
}

/// Frames that peers are sending.
#[derive(Default)]
pub(crate) struct Arriving {
    frames: PeerMap<FrameKey, Partial>,
}

impl Arriving {
    fn held(&self, peer: Option<NodeId>) -> usize {
        self.frames
            .values()
            .filter(|partial| peer.is_none_or(|peer| partial.peer == peer))
            .map(|partial| partial.total)
            .sum()
    }

    /// Take a fragment. `replies` says which direction the carrier has.
    pub(crate) fn accept(
        &mut self,
        peer: NodeId,
        key: FrameKey,
        replies: bool,
        frame: &Bytes,
        now: Instant,
    ) -> Arrival {
        let Ok((header, slice)) = FragmentHeader::decode(frame) else {
            self.frames.remove(&key);
            return Arrival::Refused { busy: false };
        };
        let expected = match header.dispatch {
            DISPATCH_RPC_RESPONSE => replies,
            DISPATCH_RPC_REQUEST | DISPATCH_RPC_REQUEST_CHUNK => !replies,
            _ => false,
        };
        if !expected {
            return Arrival::Wait;
        }
        let is_next = self
            .frames
            .get(&key)
            .is_some_and(|partial| header.offset == 0 && partial.assembly.item() != header.item);
        if is_next {
            self.frames.remove(&key);
        }
        if let Some(partial) = self.frames.get_mut(&key) {
            partial.last = now;
            if partial.assembly.push(&header, &slice).is_err() {
                self.frames.remove(&key);
                return Arrival::Refused { busy: false };
            }
        } else {
            if header.offset != 0 {
                return Arrival::Wait;
            }
            let total = header.total as usize;
            let (per_peer, all) = ARRIVING_MAX;
            if self.held(Some(peer)) + total > per_peer || self.held(None) + total > all {
                return Arrival::Refused { busy: true };
            }
            let Ok(assembly) = Assembly::open(frame, &header, &slice) else {
                return Arrival::Refused { busy: false };
            };
            let partial = Partial {
                peer,
                assembly,
                total,
                began: now,
                last: now,
                wants_head: header.dispatch == DISPATCH_RPC_REQUEST,
            };
            self.frames.insert(key, partial);
        }
        let Some(partial) = self.frames.get_mut(&key) else {
            return Arrival::Wait;
        };
        if partial.assembly.is_complete() {
            return match self.frames.remove(&key) {
                Some(partial) => Arrival::Whole(partial.assembly.into_frame(), partial.began),
                None => Arrival::Wait,
            };
        }
        if !partial.wants_head {
            return Arrival::Wait;
        }
        match RpcRequestPayload::decode_head(partial.assembly.received()) {
            Ok(None) => Arrival::Wait,
            Ok(Some(head)) => {
                partial.wants_head = false;
                Arrival::Head(head, partial.began)
            }
            Err(_) => {
                self.frames.remove(&key);
                Arrival::Refused { busy: false }
            }
        }
    }

    pub(crate) fn drop_call(&mut self, key: FrameKey) {
        self.frames.remove(&key);
    }

    pub(crate) fn drop_incarnation(&mut self, incarnation: u64) {
        self.frames.retain(|(i, _, _), _| *i != incarnation);
    }

    pub(crate) fn sweep(&mut self, now: Instant) {
        self.frames
            .retain(|_, partial| now.saturating_duration_since(partial.last) < IDLE);
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.frames.len()
    }
}

/// `fragment`'s call and route, on a frame of its own with no payload.
pub(crate) fn cancel_like(fragment: &[u8]) -> Bytes {
    let mut frame = fragment[..net_wire::rpc_fragment::RPC_FRAME_PREFIX].to_vec();
    frame[0] = DISPATCH_RPC_CANCEL;
    Bytes::from(frame)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::clock;
    use net_wire::rpc_fragment::{split, RPC_FRAME_PREFIX};

    const KEY: FrameKey = (1, 2, 3);

    fn frame(dispatch: u8, payload: usize) -> Bytes {
        let mut frame = vec![dispatch];
        frame.resize(RPC_FRAME_PREFIX, 0);
        frame.extend((0..payload).map(|i| i as u8));
        Bytes::from(frame)
    }

    #[test]
    fn a_frame_comes_back_whole_and_only_on_its_own_side() {
        let whole = frame(DISPATCH_RPC_RESPONSE, 20_000);
        let pieces = split(whole.clone(), 1).expect("splits");
        let mut arriving = Arriving::default();
        let now = clock::now();
        assert_eq!(
            arriving.accept(7, KEY, false, &pieces[0], now),
            Arrival::Wait
        );
        assert_eq!(arriving.len(), 0, "a reply on a request carrier");
        for piece in &pieces[..2] {
            assert_eq!(arriving.accept(7, KEY, true, piece, now), Arrival::Wait);
        }
        let last = arriving.accept(7, KEY, true, &pieces[2], now);
        assert_eq!(last, Arrival::Whole(whole, now));
        assert_eq!(arriving.len(), 0);
    }

    #[test]
    fn a_gap_ends_the_frame_and_an_idle_one_is_dropped() {
        let pieces = split(frame(DISPATCH_RPC_REQUEST_CHUNK, 20_000), 1).expect("splits");
        let mut arriving = Arriving::default();
        let now = clock::now();
        arriving.accept(7, KEY, false, &pieces[0], now);
        assert_eq!(
            arriving.accept(7, KEY, false, &pieces[2], now),
            Arrival::Refused { busy: false }
        );
        assert_eq!(
            arriving.accept(7, KEY, false, &pieces[1], now),
            Arrival::Wait
        );
        assert_eq!(arriving.len(), 0);
        arriving.accept(7, KEY, false, &pieces[0], now);
        arriving.sweep(now + IDLE - Duration::from_secs(1));
        assert_eq!(arriving.len(), 1);
        arriving.sweep(now + IDLE);
        assert_eq!(arriving.len(), 0);
    }

    #[test]
    fn a_peer_cannot_hold_more_than_its_share() {
        let first = split(frame(DISPATCH_RPC_REQUEST_CHUNK, 20_000), 1)
            .expect("splits")
            .remove(0);
        let mut arriving = Arriving::default();
        let now = clock::now();
        let fits = ARRIVING_MAX.0 / 20_000;
        for call in 0..fits as u64 {
            let got = arriving.accept(7, (1, 2, call), false, &first, now);
            assert_eq!(got, Arrival::Wait);
        }
        let over = arriving.accept(7, (1, 2, u64::MAX), false, &first, now);
        assert_eq!(over, Arrival::Refused { busy: true });
        let other = arriving.accept(8, (2, 2, 0), false, &first, now);
        assert_eq!(other, Arrival::Wait);
    }
}
