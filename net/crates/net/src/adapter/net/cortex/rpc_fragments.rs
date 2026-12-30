// SPDX-License-Identifier: MIT OR Apache-2.0
//! Receiving nRPC frames larger than one packet: what may be held, and the
//! provider's side of putting them together. The caller's side is in
//! [`RpcClientPending`](super::RpcClientPending), since a reply belongs to a
//! pending call. The wire format is [`net_wire::rpc_fragment`].

use super::{
    decode_headers, RpcCodecError, DISPATCH_RPC_REQUEST, DISPATCH_RPC_REQUEST_CHUNK,
    MAX_RPC_SERVICE_NAME_LEN,
};
use bytes::{Buf, Bytes};
use net_wire::rpc_fragment::{
    Assembly, FragmentError, FragmentHeader, DISPATCH_RPC_FRAGMENT, RPC_FRAME_PREFIX,
};
use parking_lot::Mutex;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

const MIB: usize = 1024 * 1024;

/// How long an item may go without a slice. Longer than a sender waits for a
/// full window (30 s), so an item that is still being sent is not dropped.
const IDLE: Duration = Duration::from_secs(40);

/// The most bytes that a request's service name, headers and fixed fields can
/// take. A request whose headers have not ended by then is not one.
const MAX_HEAD: usize = 160 * 1024;

/// Bytes held for remote peers, bounded for each peer and in total.
#[derive(Debug)]
pub(crate) struct ByteBudget {
    per_peer: usize,
    total: usize,
    peers: Mutex<HashMap<u64, usize>>,
    used: AtomicUsize,
}

impl ByteBudget {
    pub(crate) fn new(per_peer: usize, total: usize) -> Arc<Self> {
        Arc::new(Self {
            per_peer,
            total,
            peers: Mutex::new(HashMap::new()),
            used: AtomicUsize::new(0),
        })
    }

    pub(crate) fn used(&self) -> usize {
        self.used.load(Ordering::Acquire)
    }

    pub(crate) fn claim(self: &Arc<Self>, peer: u64, bytes: usize) -> Option<HeldBytes> {
        let mut peers = self.peers.lock();
        let used = self.used.load(Ordering::Acquire);
        let by_peer = peers.get(&peer).copied().unwrap_or(0);
        if bytes > self.per_peer - by_peer || bytes > self.total - used {
            return None;
        }
        peers.insert(peer, by_peer + bytes);
        self.used.store(used + bytes, Ordering::Release);
        Some(HeldBytes {
            _claim: Some(Arc::new(Claim {
                budget: Arc::clone(self),
                peer,
                bytes,
            })),
            refused: Arc::default(),
            began: Instant::now(),
        })
    }
}

#[derive(Debug)]
struct Claim {
    budget: Arc<ByteBudget>,
    peer: u64,
    bytes: usize,
}

impl Drop for Claim {
    fn drop(&mut self) {
        let mut peers = self.budget.peers.lock();
        if let Some(used) = peers.get_mut(&self.peer) {
            *used -= self.bytes;
            if *used == 0 {
                peers.remove(&self.peer);
            }
        }
        self.budget.used.fetch_sub(self.bytes, Ordering::AcqRel);
    }
}

/// Memory a frame larger than one packet takes, charged to the peer that sent
/// it until the last clone is dropped. The headers of a large request, handed
/// out before the rest, come with one that takes no memory.
#[derive(Debug, Clone)]
pub struct HeldBytes {
    _claim: Option<Arc<Claim>>,
    /// Whether the request was refused on its headers. Shared by the headers
    /// and the whole request, which may already be queued behind them.
    refused: Arc<AtomicBool>,
    /// When its first packet came. The same for the headers and the whole.
    began: Instant,
}

impl HeldBytes {
    pub(crate) fn began(&self) -> Instant {
        self.began
    }

    /// The service answered this request with a refusal: it must not run.
    pub(crate) fn refuse(&self) {
        self.refused.store(true, Ordering::Release);
    }

    pub(crate) fn is_refused(&self) -> bool {
        self.refused.load(Ordering::Acquire)
    }
}

/// One call of one peer: `(peer, caller origin, call id)`.
pub(crate) type CallOfPeer = (u64, u64, u64);

struct Partial {
    session: u64,
    assembly: Assembly,
    claim: HeldBytes,
    /// Whether the request's headers are still to be handed out.
    wants_head: bool,
    last: Instant,
}

/// What a provider does with a fragment it was given.
#[derive(Debug)]
pub(crate) enum Step {
    /// Nothing yet, or it belongs to an item already given up.
    Wait,
    /// An opening request's headers are complete. The frame holds them, with
    /// no body, under the fragment dispatch code: enough to refuse the call,
    /// and not something that can start it.
    Head(Bytes, HeldBytes),
    /// The item is complete.
    Whole(Bytes, HeldBytes),
    /// The item is dropped and its call has to end.
    Refused {
        /// Whether there was no room, rather than something wrong.
        busy: bool,
        why: &'static str,
    },
}

fn refused(error: FragmentError) -> Step {
    Step::Refused {
        busy: false,
        why: match error {
            FragmentError::TooLarge => "the item exceeds the 4 MiB limit",
            FragmentError::Malformed => "malformed item fragment",
            FragmentError::OutOfPlace => "part of the item is missing",
        },
    }
}

/// The items this node's services are receiving.
pub(crate) struct InboundFragments {
    calls: dashmap::DashMap<CallOfPeer, Partial>,
    /// Items still arriving. Their senders may not have been admitted, so
    /// this is the smaller budget.
    arriving: Arc<ByteBudget>,
    /// Complete items that no handler has finished with.
    held: Arc<ByteBudget>,
}

impl Default for InboundFragments {
    fn default() -> Self {
        Self::new(
            ByteBudget::new(32 * MIB, 256 * MIB),
            ByteBudget::new(64 * MIB, 512 * MIB),
        )
    }
}

impl InboundFragments {
    fn new(arriving: Arc<ByteBudget>, held: Arc<ByteBudget>) -> Self {
        Self {
            calls: dashmap::DashMap::new(),
            arriving,
            held,
        }
    }

    /// Take one fragment of a call's request side. `call` and `session` are
    /// those of the packet it came in, checked by the caller.
    pub(crate) fn accept(
        &self,
        call: CallOfPeer,
        session: u64,
        frame: &Bytes,
        now: Instant,
    ) -> Step {
        let (header, slice) = match FragmentHeader::decode(frame) {
            Ok(parts) => parts,
            Err(error) => {
                self.calls.remove(&call);
                return refused(error);
            }
        };
        if !matches!(
            header.dispatch,
            DISPATCH_RPC_REQUEST | DISPATCH_RPC_REQUEST_CHUNK
        ) {
            return Step::Wait;
        }
        use dashmap::mapref::entry::Entry;
        let mut entry = match self.calls.entry(call) {
            // The start of the next item: the sender gave up on this one, or
            // is a new session of the same peer.
            Entry::Occupied(entry)
                if header.offset == 0
                    && (entry.get().assembly.item() != header.item
                        || entry.get().session != session) =>
            {
                entry.remove();
                return self.accept(call, session, frame, now);
            }
            Entry::Occupied(mut entry) => {
                let partial = entry.get_mut();
                if partial.session != session
                    || partial.assembly.prefix()[1..] != frame[1..RPC_FRAME_PREFIX]
                {
                    return Step::Wait;
                }
                if let Err(error) = partial.assembly.push(&header, &slice) {
                    entry.remove();
                    return refused(error);
                }
                partial.last = now;
                entry
            }
            // The rest of an item that was given up.
            Entry::Vacant(_) if header.offset != 0 => return Step::Wait,
            Entry::Vacant(entry) => {
                let Some(mut claim) = self.arriving.claim(call.0, header.total as usize) else {
                    return Step::Refused {
                        busy: true,
                        why: "too many large items are arriving",
                    };
                };
                claim.began = now;
                let assembly = match Assembly::open(frame, &header, &slice) {
                    Ok(assembly) => assembly,
                    Err(error) => return refused(error),
                };
                entry.insert_entry(Partial {
                    session,
                    assembly,
                    claim,
                    wants_head: header.dispatch == DISPATCH_RPC_REQUEST,
                    last: now,
                })
            }
        };
        if entry.get().assembly.is_complete() {
            let Partial {
                assembly, claim, ..
            } = entry.remove();
            let Some(mut held) = self.held.claim(call.0, header.total as usize) else {
                return Step::Refused {
                    busy: true,
                    why: "too many large items wait for their handlers",
                };
            };
            held.refused = Arc::clone(&claim.refused);
            held.began = claim.began;
            drop(claim);
            return Step::Whole(assembly.into_frame(), held);
        }
        let partial = entry.get_mut();
        if !partial.wants_head {
            return Step::Wait;
        }
        match head(&partial.assembly) {
            Ok(None) => Step::Wait,
            Ok(Some(head)) => {
                partial.wants_head = false;
                let held = HeldBytes {
                    _claim: None,
                    refused: Arc::clone(&partial.claim.refused),
                    began: partial.claim.began,
                };
                Step::Head(head, held)
            }
            Err(()) => {
                entry.remove();
                refused(FragmentError::Malformed)
            }
        }
    }

    /// Drop what `call` was sending: it was cancelled or refused.
    pub(crate) fn forget(&self, call: CallOfPeer) {
        if self.arriving.used() != 0 {
            self.calls.remove(&call);
        }
    }

    /// Drop the items that stopped arriving, and those whose session is gone.
    pub(crate) fn sweep(&self, now: Instant, is_live: impl Fn(u64, u64) -> bool) {
        if self.arriving.used() == 0 {
            return;
        }
        // Collected first: `is_live` reads the peer table, which must not
        // happen under a shard lock of this map.
        let calls: Vec<(CallOfPeer, u64, Instant)> = self
            .calls
            .iter()
            .map(|entry| (*entry.key(), entry.value().session, entry.value().last))
            .collect();
        for (call, session, last) in calls {
            if now.saturating_duration_since(last) >= IDLE || !is_live(call.0, session) {
                self.calls.remove_if(&call, |_, partial| {
                    partial.session == session && partial.last == last
                });
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn used_for_test(&self) -> (usize, usize) {
        (self.arriving.used(), self.held.used())
    }
}

/// A frame with everything of a request but its body, once that has arrived.
fn head(assembly: &Assembly) -> Result<Option<Bytes>, ()> {
    let received = assembly.received();
    let data = &received[..received.len().min(MAX_HEAD)];
    let unfinished = || {
        if data.len() < MAX_HEAD {
            Ok(None)
        } else {
            Err(())
        }
    };
    let Some(&service) = data.first() else {
        return unfinished();
    };
    // Service, deadline, flags.
    let fixed = 1 + service as usize + 8 + 2;
    if service == 0 || service as usize > MAX_RPC_SERVICE_NAME_LEN {
        return Err(());
    }
    if data.len() < fixed {
        return unfinished();
    }
    let mut cursor = std::io::Cursor::new(data);
    cursor.advance(fixed);
    match decode_headers(&mut cursor, data) {
        Ok(_) => {}
        Err(RpcCodecError::Truncated(_)) => return unfinished(),
        Err(_) => return Err(()),
    }
    let end = cursor.position() as usize;
    let mut frame = Vec::with_capacity(RPC_FRAME_PREFIX + end + 4);
    frame.push(DISPATCH_RPC_FRAGMENT);
    frame.extend_from_slice(&assembly.prefix()[1..]);
    frame.extend_from_slice(&data[..end]);
    // An empty body.
    frame.extend_from_slice(&0u32.to_le_bytes());
    Ok(Some(Bytes::from(frame)))
}

#[cfg(test)]
mod tests {
    use super::super::{RpcRequestChunkPayload, RpcRequestPayload, RPC_FRAME_BODY_OFFSET};
    use super::*;
    use net_wire::rpc_fragment::split;

    const CALL: CallOfPeer = (1, 2, 3);
    const SESSION: u64 = 9;

    fn frame(dispatch: u8, payload: &[u8]) -> Bytes {
        let mut frame = vec![dispatch];
        frame.resize(RPC_FRAME_PREFIX, 0xAB);
        frame.extend_from_slice(payload);
        Bytes::from(frame)
    }

    fn request(body: usize, headers: Vec<(String, Vec<u8>)>) -> (RpcRequestPayload, Bytes) {
        let request = RpcRequestPayload {
            service: "echo".into(),
            deadline_ns: 5,
            flags: 0x10,
            headers,
            body: Bytes::from(vec![7; body]),
        };
        let bytes = frame(DISPATCH_RPC_REQUEST, &request.encode());
        (request, bytes)
    }

    fn chunk(body: usize) -> Bytes {
        frame(
            DISPATCH_RPC_REQUEST_CHUNK,
            &RpcRequestChunkPayload {
                call_id: 3,
                flags: 0,
                headers: vec![],
                body: Bytes::from(vec![7; body]),
            }
            .encode(),
        )
    }

    fn small() -> InboundFragments {
        InboundFragments::new(
            ByteBudget::new(50_000, 80_000),
            ByteBudget::new(50_000, 80_000),
        )
    }

    fn accept(inbound: &InboundFragments, call: CallOfPeer, frame: &Bytes) -> Step {
        inbound.accept(call, SESSION, frame, Instant::now())
    }

    #[test]
    fn a_requests_headers_come_first_and_then_all_of_it() {
        let inbound = InboundFragments::default();
        // Headers that take more than one packet by themselves.
        let headers: Vec<_> = (0..6).map(|i| (format!("h{i}"), vec![i; 4096])).collect();
        let (request, whole) = request(100_000, headers);
        let pieces = split(whole.clone(), 1).unwrap();
        let mut heads = 0;
        for (index, piece) in pieces.iter().enumerate() {
            match accept(&inbound, CALL, piece) {
                Step::Wait => assert_ne!(index + 1, pieces.len()),
                Step::Head(head, _) => {
                    heads += 1;
                    assert_eq!(index, 3, "as soon as the headers are complete");
                    assert_eq!(head[0], DISPATCH_RPC_FRAGMENT);
                    let head =
                        RpcRequestPayload::decode(head.slice(RPC_FRAME_BODY_OFFSET..)).unwrap();
                    assert_eq!(head.headers, request.headers);
                    assert_eq!(head.flags, request.flags);
                    assert!(head.body.is_empty());
                }
                Step::Whole(frame, held) => {
                    assert_eq!(index + 1, pieces.len());
                    assert_eq!(frame, whole);
                    assert_eq!(inbound.used_for_test().0, 0);
                    assert_eq!(inbound.used_for_test().1, whole.len() - RPC_FRAME_PREFIX);
                    drop(held);
                }
                Step::Refused { why, .. } => panic!("{why}"),
            }
        }
        assert_eq!(heads, 1);
        assert_eq!(inbound.used_for_test(), (0, 0));
        assert!(inbound.calls.is_empty());
    }

    #[test]
    fn a_chunk_has_no_head() {
        let inbound = InboundFragments::default();
        let pieces = split(chunk(20_000), 1).unwrap();
        assert!(matches!(accept(&inbound, CALL, &pieces[0]), Step::Wait));
        assert!(matches!(accept(&inbound, CALL, &pieces[1]), Step::Wait));
        assert!(matches!(
            accept(&inbound, CALL, &pieces[2]),
            Step::Whole(..)
        ));
    }

    #[test]
    fn a_missing_slice_ends_the_item_and_frees_it() {
        let inbound = small();
        let pieces = split(chunk(30_000), 1).unwrap();
        accept(&inbound, CALL, &pieces[0]);
        assert!(matches!(
            accept(&inbound, CALL, &pieces[2]),
            Step::Refused { busy: false, .. }
        ));
        assert_eq!(inbound.used_for_test(), (0, 0));
        // What follows of it is not answered again.
        assert!(matches!(accept(&inbound, CALL, &pieces[3]), Step::Wait));
    }

    #[test]
    fn the_next_item_replaces_one_its_sender_gave_up() {
        let inbound = small();
        accept(&inbound, CALL, &split(chunk(30_000), 1).unwrap()[0]);
        let next = chunk(20_000);
        let pieces = split(next.clone(), 2).unwrap();
        for piece in &pieces[..2] {
            assert!(matches!(accept(&inbound, CALL, piece), Step::Wait));
        }
        match accept(&inbound, CALL, &pieces[2]) {
            Step::Whole(frame, _) => assert_eq!(frame, next),
            step => panic!("{step:?}"),
        }
        assert_eq!(inbound.used_for_test(), (0, 0));
    }

    #[test]
    fn neither_a_peer_nor_all_of_them_can_hold_more_than_allowed() {
        let inbound = small();
        let first = split(chunk(30_000), 1).unwrap().remove(0);
        let open = |peer, call| accept(&inbound, (peer, 2, call), &first);
        assert!(matches!(open(1, 1), Step::Wait));
        assert!(matches!(open(1, 2), Step::Refused { busy: true, .. }));
        assert!(matches!(open(2, 1), Step::Wait));
        assert!(matches!(open(3, 1), Step::Refused { busy: true, .. }));
        inbound.forget((1, 2, 1));
        assert!(matches!(open(3, 1), Step::Wait));
        inbound.forget((2, 2, 1));
        inbound.forget((3, 2, 1));
        assert_eq!(inbound.used_for_test(), (0, 0));
    }

    #[test]
    fn a_handler_that_holds_items_holds_up_only_its_own_caller() {
        let inbound = small();
        let send = |peer| {
            let mut last = Step::Wait;
            for piece in split(chunk(30_000), 1).unwrap() {
                last = accept(&inbound, (peer, 2, 3), &piece);
            }
            last
        };
        let held = send(1);
        assert!(matches!(held, Step::Whole(..)));
        assert!(matches!(send(1), Step::Refused { busy: true, .. }));
        assert!(matches!(send(2), Step::Whole(..)));
        drop(held);
        assert!(matches!(send(1), Step::Whole(..)));
        assert_eq!(inbound.used_for_test(), (0, 0));
    }

    #[test]
    fn an_item_is_dropped_when_it_stops_arriving_or_its_session_ends() {
        let inbound = small();
        let first = split(chunk(30_000), 1).unwrap().remove(0);
        let start = Instant::now();
        inbound.accept(CALL, SESSION, &first, start);
        inbound.sweep(start + IDLE - Duration::from_secs(1), |_, _| true);
        assert_ne!(inbound.used_for_test().0, 0);
        inbound.sweep(start + IDLE, |_, _| true);
        assert_eq!(inbound.used_for_test().0, 0);
        inbound.accept(CALL, SESSION, &first, start);
        inbound.sweep(start, |peer, session| (peer, session) != (1, SESSION));
        assert_eq!(inbound.used_for_test().0, 0);
    }

    #[test]
    fn a_slice_from_another_session_or_service_is_not_added() {
        let inbound = small();
        let pieces = split(chunk(20_000), 1).unwrap();
        accept(&inbound, CALL, &pieces[0]);
        assert!(matches!(
            inbound.accept(CALL, SESSION + 1, &pieces[1], Instant::now()),
            Step::Wait
        ));
        let mut elsewhere = pieces[1].to_vec();
        elsewhere[RPC_FRAME_PREFIX - 1] ^= 1;
        assert!(matches!(
            accept(&inbound, CALL, &Bytes::from(elsewhere)),
            Step::Wait
        ));
        accept(&inbound, CALL, &pieces[1]);
        assert!(matches!(
            accept(&inbound, CALL, &pieces[2]),
            Step::Whole(..)
        ));
    }

    /// The fixture the Node, Python and Go suites check the layout against.
    #[test]
    fn the_shared_vector_is_what_a_large_response_is_cut_into() {
        use super::super::{RpcResponsePayload, RpcStatus, MAX_RPC_BODY_LEN};
        use net_wire::rpc_fragment::{
            FRAGMENT_HEADER_SIZE, MAX_FRAGMENT_SLICE, MAX_RPC_FRAME_PAYLOAD,
        };
        let fixture: serde_json::Value = serde_json::from_str(include_str!(
            "../../../../tests/cross_lang_nrpc/golden_vectors_large_frame.json"
        ))
        .unwrap();
        let number = |name: &str| fixture[name].as_u64().unwrap() as usize;
        assert_eq!(number("fragment_dispatch"), DISPATCH_RPC_FRAGMENT as usize);
        assert_eq!(
            number("max_packet_event_bytes"),
            net_wire::protocol::MAX_EVENT_SIZE
        );
        assert_eq!(number("max_slice_bytes"), MAX_FRAGMENT_SLICE);
        assert_eq!(number("max_frame_payload_bytes"), MAX_RPC_FRAME_PAYLOAD);
        assert_eq!(number("max_body_bytes"), MAX_RPC_BODY_LEN);
        let prefix = hex::decode(fixture["frame_prefix_hex"].as_str().unwrap()).unwrap();
        let payload = RpcResponsePayload {
            status: RpcStatus::Ok,
            headers: vec![],
            body: Bytes::from(vec![number("body_byte") as u8; number("body_length")]),
        }
        .encode();
        assert_eq!(payload.len(), number("payload_bytes"));
        assert_eq!(
            hex::encode(&payload[..7]),
            fixture["payload_prefix_hex"].as_str().unwrap()
        );
        let whole = Bytes::from([prefix.as_slice(), &payload].concat());
        let pieces = split(whole, number("item") as u32).unwrap();
        let fragments = fixture["fragments"].as_array().unwrap();
        assert_eq!(pieces.len(), fragments.len());
        for (piece, fragment) in pieces.iter().zip(fragments) {
            let offset = fragment["offset"].as_u64().unwrap() as usize;
            let end = offset + fragment["slice_bytes"].as_u64().unwrap() as usize;
            let (head, slice) = piece.split_at(RPC_FRAME_PREFIX + FRAGMENT_HEADER_SIZE);
            assert_eq!(head[0], DISPATCH_RPC_FRAGMENT);
            assert_eq!(head[1..RPC_FRAME_PREFIX], prefix[1..]);
            assert_eq!(
                hex::encode(&head[RPC_FRAME_PREFIX..]),
                fragment["header_hex"].as_str().unwrap()
            );
            assert_eq!(slice, &payload[offset..end]);
        }
    }

    #[test]
    fn headers_that_never_end_are_refused() {
        let inbound = InboundFragments::default();
        // A header count over the limit cannot be told from the first slice
        // alone to be harmless, so it is refused there.
        let mut payload = vec![4];
        payload.extend_from_slice(b"echo");
        payload.extend_from_slice(&[0; 10]);
        payload.push(255);
        payload.resize(20_000, 0);
        let pieces = split(frame(DISPATCH_RPC_REQUEST, &payload), 1).unwrap();
        assert!(matches!(
            accept(&inbound, CALL, &pieces[0]),
            Step::Refused { busy: false, .. }
        ));
        assert_eq!(inbound.used_for_test(), (0, 0));
    }
}
