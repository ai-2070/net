//! The leaf node: everything above the transport, and nothing that
//! touches `web_sys`.
//!
//! This is a **sans-IO** core. It takes bytes in
//! ([`LeafNode::on_datagram`]), hands bytes out
//! ([`LeafNode::take_outbound`]), and emits events
//! ([`LeafNode::drain_events`]). The RTC driver and the control plane
//! pump it; nothing in here knows what a `RtcDataChannel` is.
//!
//! That shape is not aesthetic. It is what makes the leaf's protocol
//! behaviour — dispatch, reassembly, reorder, call disposition,
//! announcement verification — testable natively, including a full
//! handshake and round trip against a real responder session. A
//! browser is then needed only to prove the transport, which is what
//! the Playwright matrix and the wasm runner are for.

use crate::collections::{Map, PeerMap, PeerSet, Set};
use std::collections::VecDeque;

use bytes::Bytes;
use net_wire::clock::Instant;

use crate::announce::{self, AnnouncementStore, VerifiedAnnouncement, SUBPROTOCOL_CAPABILITY_ANN};
use crate::cap_parts::{
    self, EntryChangeKind, PartsChange, TokenBucket, PART_VERIFY_BUDGET_PER_SEC,
    REPAIR_SERVE_BUDGET_PER_SEC, SUBPROTOCOL_CAPABILITY_PART, SUBPROTOCOL_CAPABILITY_REPAIR,
};
use crate::channel::{reply_channel, request_channel, Channel, SUBPROTOCOL_MEMBERSHIP};
use crate::clock;
use crate::control_plane::{NodeId, SignalEnvelope};
use crate::counters::{DropReason, LeafCounters};
use crate::dispatch::{self, Decoded, SUBPROTOCOL_EVENT_PLANE};
use crate::error::{LeafError, Result, RpcError};
use crate::establish::{
    EstablishmentProof, ProofRole, PROOF_DEADLINE_MS, SUBPROTOCOL_ESTABLISHMENT_PROOF,
};
use crate::frame::{PieceMeta, Reassembler, MAX_FRAGMENTED_PAYLOAD};
use crate::identity::{unhex, LeafIdentity};
use crate::org::cert::OrgRevocationBundle;
use crate::org::entity::EntityId;
use crate::org::proof::RpcCallShape;
use crate::rpc::{CallOwner, CallResult, CallTable, DEFAULT_CALL_TIMEOUT_MS};
use crate::rpc_large::{self, Arrival, Arriving, Outgoing};
use crate::rpc_serve::{ServeAdmission, ServeHandler, ServeOptions, ServePeer};
use crate::rpc_stream::{
    attach_signed_admission, CallHandle, CallOpenError, CallPin, OrgCallIntent, RetireReason,
    SinkError, StreamOpen, StreamTerminal,
};
use crate::rpc_wire::{
    self, EventMeta, RpcFrame, RpcRequestPayload, RpcResponsePayload, RpcStatus,
};
use crate::session::{event_frame_bytes, rtc_addr, PendingHandshake, SessionTable};
use crate::signal::{self, SeenSignals};
use crate::stream::{stream_id_from_label, Reliability, RxStream, StreamRecord};
use net_wire::cap_part::{
    Emitted, NotHeld, Now as PartsNow, Part, PartEmitter, RepairMessage, SentMark,
};
use net_wire::channel::membership::{self, AckReason, MembershipMsg};
use net_wire::reliability::ReliableStream;
use net_wire::route_codec::{RoutingHeader, ROUTING_HEADER_SIZE, ROUTING_MAGIC};
use net_wire::stream_window::{
    NamedSeq, StreamWindow, SUBPROTOCOL_STREAM_NACK, SUBPROTOCOL_STREAM_RESET,
    SUBPROTOCOL_STREAM_RESET_ACK, SUBPROTOCOL_STREAM_WINDOW,
};

/// One thing that happened, as the SDK sees it.
///
/// Every `u64` crosses the wasm boundary as a decimal **string**:
/// `channel_hash`, `origin_hash`, `stream_id`, `node_id` and
/// `call_id` all exceed 2^53, and `JSON.parse` would round them — a
/// page filtering `channel_message` by hash would silently match the
/// wrong channel.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LeafEvent {
    /// A session with `peer` is established.
    Connected {
        /// This leaf's node id.
        node_id: NodeId,
        /// The peer's node id.
        peer_node: NodeId,
        /// The peer's public RTC socket, when the bootstrap
        /// published one. The datum the `UdpBlocked` correction
        /// needs: the STUN probe aims here, never at an ICE server.
        rtc_addr: Option<String>,
        /// **Every** endpoint the peer published, primary first, when
        /// there is more than one (a dual-stack anchor); empty
        /// otherwise, and then `rtc_addr` is the whole answer. The
        /// STUN probe aims at all of them under one deadline.
        rtc_addrs: Vec<String>,
    },
    /// A session with `peer` is gone.
    Disconnected {
        /// The peer.
        peer_node: NodeId,
        /// Why.
        reason: String,
    },
    /// An event-plane frame that is not an nRPC reply.
    ChannelMessage {
        /// Wire `u16` channel hint.
        channel_hash: u16,
        /// The publisher's origin hash.
        origin_hash: NodeId,
        /// The payload.
        payload: Bytes,
    },
    /// Data on an application stream, already reordered.
    ///
    /// **A stream id is not an address.** It is derived from a
    /// label, or supplied outright to match a publish contract, and
    /// neither derivation involves the peer — so one label opened
    /// to two peers is one id on two sessions, which is a supported
    /// composition and not a collision. Without the peer on the
    /// event, every consumer that filters the node-wide event
    /// stream by id alone accepts whichever peer's payload arrived,
    /// and two wrappers under one label both receive one peer's
    /// bytes while the other peer's are delivered to the wrong
    /// application inbox. The peer is authenticated by the session
    /// the packet was opened on; what was missing was carrying it
    /// this far.
    StreamData {
        /// The peer whose session delivered this.
        peer_node: NodeId,
        /// That session's incarnation.
        ///
        /// Provenance, not part of any filter key: a consumer can
        /// attribute a payload to an exact establishment rather
        /// than to a peer id that may have been re-handshaked. The
        /// receive path already cannot deliver under a retired
        /// incarnation — replacement retires the predecessor's
        /// cursors and partial reassemblies — so nothing needs to
        /// reject on it.
        incarnation: u64,
        /// The stream.
        stream_id: u64,
        /// The sequence this batch arrived under.
        seq: u64,
        /// The payload.
        payload: Bytes,
    },
    /// A reliable stream ended without delivering everything, and
    /// nothing will recover it.
    ///
    /// The alternative — letting a hole be abandoned and a counter
    /// move — turns a reliability failure into silence the consumer
    /// cannot distinguish from a quiet peer. This says it.
    StreamFailed {
        /// The peer whose stream failed.
        peer_node: NodeId,
        /// The stream.
        stream_id: u64,
        /// Which end gave up.
        reason: StreamFailure,
    },
    /// A verified announcement was ingested.
    Announcement(VerifiedAnnouncement),
    /// One capability entry of an origin that announces as signed
    /// parts landed, changed or left (slice 7 of the parts design) —
    /// the per-entry form of [`Self::Announcement`]: each entry is
    /// usable on its own as it verifies (rule 4).
    CapabilityEntry {
        /// The origin.
        node_id: NodeId,
        /// The entry's kind: `node`, `service`, `tool`, `model`,
        /// `tags`, `meta`, or a number for a kind this build does not
        /// know.
        kind: String,
        /// The entry's id (a tool id, a service name, a tag namespace,
        /// a metadata key; `""` for `node`).
        id: String,
        /// What happened to it.
        change: EntryChangeKind,
    },
    /// An origin that announces as parts became complete — every part
    /// of its era up to its latest revision held — or stopped being.
    CapabilityCompleteness {
        /// The origin.
        node_id: NodeId,
        /// Whether it is now complete.
        complete: bool,
        /// Its era.
        era: u64,
        /// The highest revision of that era seen.
        revision: u32,
    },
    /// A verified signalling envelope arrived for this leaf.
    Signal(SignalEnvelope),
    /// Something was refused. Carries the reason's stable name.
    Dropped {
        /// The reason.
        reason: DropReason,
    },
}

/// Which end of a reliable stream gave up, and how.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamFailure {
    /// This leaf resent a packet `max_retries` times and the peer
    /// never acknowledged it.
    RetransmitsExhausted,
    /// The peer sent a `StreamReset`: its own retransmits are
    /// exhausted, so the rest of the stream is never coming.
    PeerReset,
    /// This leaf held [`MAX_REORDER_HELD`](crate::stream::MAX_REORDER_HELD)
    /// records on a reliable stream and the head gap was still
    /// open.
    ///
    /// The bound is memory, and memory is finite; what is *not*
    /// forced is releasing the records behind the hole and moving a
    /// counter, which is silent loss on the one stream mode whose
    /// contract is that nothing is lost. So the receive half ends
    /// here, typed, naming the stream.
    ///
    /// **No RESET is sent for this.** A `StreamReset` means "my
    /// send half gave up", and its receiver answers by resetting
    /// its own receive cursor to zero so the sender can restart the
    /// id — send it for a receive-side failure and the peer would
    /// re-accept sequences it had already delivered on a stream
    /// this leaf is still sending on. The sender learns instead
    /// from the fact it is holding: the head gap it never got an
    /// ack for is exactly the packet its own retransmit loop
    /// exhausts and RESETs.
    ReorderOverflow,
    /// A fragment group this leaf had already acknowledged was
    /// given up on before it completed — reaped at the reassembly
    /// TTL, or destroyed because a later piece contradicted it.
    ///
    /// The acknowledgement is what makes this terminal rather than
    /// a counter. Once the receive half acknowledges a fragment's
    /// sequence, the sender retires its only copy: there is nothing
    /// left to rebuild the group from, and no wire gap left to NACK
    /// either, because the sequences were consumed. The bytes are
    /// gone, and the consumer that was promised them has to be told
    /// which stream lost them — the alternative, which is what this
    /// replaced, is a stream that simply stops delivering with
    /// `events == []`.
    ///
    /// **No RESET is sent for this**, for the same reason
    /// [`Self::ReorderOverflow`] sends none: it is a receive-side
    /// verdict, and a `StreamReset` announces a *send* half giving
    /// up. The peer's own send half is unaffected and this leaf may
    /// still be sending on the id.
    ReassemblyAbandoned,
}

impl StreamFailure {
    /// The stable string the JSON event carries.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::RetransmitsExhausted => "retransmits_exhausted",
            Self::PeerReset => "peer_reset",
            Self::ReorderOverflow => "reorder_overflow",
            Self::ReassemblyAbandoned => "reassembly_abandoned",
        }
    }
}

/// What one [`LeafNode::announce_capabilities`] sent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AnnounceReport {
    /// What the emitter did: a new era, a diff, a refresh, or nothing.
    pub emitted: Emitted,
    /// Capability parts sent to the peer now.
    pub parts_sent: usize,
    /// Parts queued behind the peer's stream credit, sent as it returns
    /// ([`LeafNode::tick`]); a peer that misses one asks for it by
    /// `Want`.
    pub parts_pending: usize,
    /// The bytes of every part this announce emitted.
    pub part_bytes: usize,
    /// Whether the whole-set `0x0C00` copy went too (only when it fits
    /// one packet).
    pub legacy_sent: bool,
}

impl LeafEvent {
    /// The JSON one `on_event` callback receives.
    pub fn to_json(&self) -> String {
        match self {
            Self::Connected {
                node_id,
                peer_node,
                rtc_addr,
                rtc_addrs,
            } => {
                // `rtc_addrs` only when there is more than one, so a
                // single-stack anchor's event is unchanged byte for
                // byte (the `GET /rtc/anchor` serialization rule).
                let rtc_addrs = if rtc_addrs.len() > 1 {
                    let list: Vec<String> = rtc_addrs.iter().map(|addr| json_string(addr)).collect();
                    format!(",\"rtc_addrs\":[{}]", list.join(","))
                } else {
                    String::new()
                };
                format!(
                    "{{\"type\":\"connected\",\"node_id\":\"{node_id}\",\"node_id_hex\":\"{node_id:016x}\",\"peer_node\":\"{peer_node}\",\"rtc_addr\":{}{rtc_addrs}}}",
                    json_string_or_null(rtc_addr.as_deref())
                )
            }
            Self::Disconnected { peer_node, reason } => format!(
                "{{\"type\":\"disconnected\",\"peer_node\":\"{peer_node}\",\"reason\":{}}}",
                json_string(reason)
            ),
            Self::ChannelMessage {
                channel_hash,
                origin_hash,
                payload,
            } => format!(
                "{{\"type\":\"channel_message\",\"channel_hash\":\"{channel_hash}\",\"origin_hash\":\"{origin_hash}\",\"payload\":\"{}\"}}",
                base64(payload)
            ),
            Self::StreamData {
                peer_node,
                incarnation,
                stream_id,
                seq,
                payload,
            } => format!(
                "{{\"type\":\"stream_data\",\"peer_node\":\"{peer_node}\",\"incarnation\":\"{incarnation}\",\"stream_id\":\"{stream_id}\",\"seq\":\"{seq}\",\"payload\":\"{}\"}}",
                base64(payload)
            ),
            Self::StreamFailed {
                peer_node,
                stream_id,
                reason,
            } => format!(
                "{{\"type\":\"stream_failed\",\"peer_node\":\"{peer_node}\",\"stream_id\":\"{stream_id}\",\"reason\":\"{}\"}}",
                reason.as_str()
            ),
            Self::Announcement(a) => {
                format!("{{\"type\":\"announcement\",\"announcement\":{}}}", a.to_json())
            }
            Self::CapabilityEntry {
                node_id,
                kind,
                id,
                change,
            } => format!(
                "{{\"type\":\"capability_entry\",\"node_id\":\"{node_id}\",\"kind\":{},\"id\":{},\"change\":\"{}\"}}",
                json_string(kind),
                json_string(id),
                change.as_str()
            ),
            Self::CapabilityCompleteness {
                node_id,
                complete,
                era,
                revision,
            } => format!(
                "{{\"type\":\"capability_complete\",\"node_id\":\"{node_id}\",\"complete\":{complete},\"era\":\"{era}\",\"revision\":{revision}}}"
            ),
            Self::Signal(envelope) => format!(
                "{{\"type\":\"signal\",\"from\":\"{}\",\"to\":\"{}\",\"dialog\":\"{}\",\"kind\":{},\"payload\":\"{}\",\"not_after\":\"{}\"}}",
                envelope.from,
                envelope.to,
                envelope.dialog,
                envelope.kind.tag(),
                base64(&envelope.payload),
                envelope.not_after
            ),
            Self::Dropped { reason } => format!(
                "{{\"type\":\"dropped\",\"reason\":\"{}\"}}",
                reason.as_str()
            ),
        }
    }

    /// The `(peer_node, stream_id)` a `stream_data` event is for,
    /// read back from [`Self::to_json`]'s own spelling; `None` for
    /// every other event.
    ///
    /// For a consumer that holds only the text — a session's
    /// listeners, which are handed events relayed between tabs as
    /// JSON — so it can route an event to its stream once, instead
    /// of handing every event to every stream's filter to read.
    pub fn stream_data_key(json: &str) -> Option<(NodeId, u64)> {
        let rest = json.strip_prefix("{\"type\":\"stream_data\",")?;
        // The first occurrence is the field: the fields before the
        // payload are decimal strings, and base64 has no quote.
        let field = |name: &str| -> Option<u64> {
            let start = rest.find(&format!("\"{name}\":\""))? + name.len() + 4;
            let len = rest[start..].find('"')?;
            rest[start..start + len].parse().ok()
        };
        Some((field("peer_node")?, field("stream_id")?))
    }
}

/// One outbound packet and who it is for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Outbound {
    /// The peer whose DataChannel carries it.
    pub peer: NodeId,
    /// The packet.
    pub packet: Bytes,
}

/// The TTL a relayed packet leaves with.
///
/// Eight, mirroring the native routed `0x0D02` send. See
/// [`LeafNode::route_outbound`].
const RELAY_TTL: u8 = 8;

/// What the transport delivered, once its routing envelope — if it
/// had one — has been stripped and its sender resolved.
///
/// Produced by [`LeafNode::classify_datagram`], which documents what
/// `from` is derived from and, for a relayed packet, what it is not
/// authority for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Inbound {
    /// A Noise handshake packet. The driver runs
    /// [`LeafNode::complete_handshake`] or
    /// [`LeafNode::accept_handshake`] according to
    /// [`LeafNode::is_handshaking`].
    Handshake {
        /// Who it is from.
        from: NodeId,
        /// The packet, routing envelope removed.
        packet: Bytes,
        /// Whether it arrived through a relay. The answer decides
        /// which transport message 2 goes back on, and it is the
        /// only thing that distinguishes a relayed session being
        /// established from a direct one **replacing** it (§9 step
        /// 4).
        relayed: bool,
    },
    /// Anything else: hand `packet` to
    /// [`LeafNode::on_datagram`] with `from` as the peer.
    Session {
        /// Who it is from.
        from: NodeId,
        /// The packet, routing envelope removed.
        packet: Bytes,
        /// Whether it arrived through a relay.
        relayed: bool,
    },
    /// Refused; a counter moved. The driver does nothing.
    Refused,
}

/// A Net handshake packet: `0x4E45` magic and the HANDSHAKE flag.
///
/// The one place this is decided. The wasm driver and the
/// classifier above both read it, and two spellings of "is this a
/// handshake" is how a driver ends up feeding message 1 to the
/// session path.
pub fn is_handshake_packet(bytes: &[u8]) -> bool {
    bytes.len() >= net_wire::protocol::HEADER_SIZE
        && u16::from_le_bytes([bytes[0], bytes[1]]) == net_wire::protocol::MAGIC
        && net_wire::protocol::PacketFlags::from_bits(bytes[3]).is_handshake()
}

/// An open application stream's parameters.
///
/// **The handle carries the incarnation it was opened on**, and
/// [`LeafNode::stream_send`] / [`LeafNode::close_stream`] refuse a
/// handle whose incarnation is not the peer's current session. A
/// replacement retires the predecessor's receive cursors, partial
/// reassemblies and pending calls, but it cannot reach into a
/// `StreamHandle` the caller already holds: a value is not a table
/// entry. Without the fence, a stale handle's `stream_send`
/// resolved the peer's *current* session and pushed application
/// bytes onto a stream the far end never opened under that
/// incarnation — the same alias the native R12 fix closed by
/// binding session incarnation into the native handle.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StreamHandle {
    /// The peer.
    pub peer: NodeId,
    /// The incarnation of the session this stream was opened on.
    pub incarnation: u64,
    /// The wire stream id.
    pub stream_id: u64,
    /// The `u16` channel hint stamped on its packets.
    pub channel_hash: u16,
    /// Reliable or fire-and-forget.
    pub reliability: Reliability,
    /// Fire-and-forget packets of this stream ride the session's lossy,
    /// unordered DataChannel ([`net_wire::carrier`]): a lost or late one
    /// never delays anything. Only with [`Reliability::FireAndForget`].
    pub lossy: bool,
}

/// What a stream id is, in this leaf's own namespace.
///
/// Classification is a **registry** question, not a bit test. Both
/// id formulas `OR` a discriminator into a full 64-bit hash, so
/// roughly half of all channel hashes already carry the leaf bit —
/// reading that one bit made an ordinary subscribed channel emit
/// `StreamData`. What the leaf actually knows is which ids it
/// opened as streams and which it subscribed to or published on as
/// channels; that is what decides.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StreamKind {
    /// An application stream this leaf opened.
    Stream,
    /// A channel this leaf subscribed to or publishes on.
    Channel,
}

/// A responder establishment whose initiator has **not yet proved**
/// that it owns the identity it claimed.
///
/// NKpsk0's responder finishes on message 1, so keys exist before
/// anything has authenticated the initiator individually (see
/// [`crate::establish`] for why the prologue is not that proof).
/// This is the bounded state that holds those keys and nothing else:
/// the peer is **not** in [`SessionTable`], so
/// [`LeafNode::has_session`] is false, no `Connected` event has been
/// emitted, no stream can be opened to the claimed identity, and the
/// only frame the leaf will open on it is the establishment proof.
///
/// **The attempt owns the installation right, and the attempt is its
/// incarnation.** `session.incarnation()` is minted once, process
/// wide, when the responder handshake completes; it is this
/// attempt's name. Supersession replaces the map entry and drops the
/// predecessor's `LeafSession` outright, expiry removes it, and
/// close removes it — after any of those there is no object left to
/// install, so a proof arriving late has nothing to promote. That is
/// the Stage 5 sequence-ownership discipline with the same shape:
/// the right to install belongs to an exact attempt, never to a peer
/// id.
struct ProvisionalAdmission {
    /// The negotiated session, held out of the table until the proof
    /// verifies.
    session: crate::session::LeafSession,
    /// This establishment's final Noise transcript hash — what the
    /// proof must be signed over. Copied out of the session so the
    /// verification reads the attempt's own value and never a
    /// current-peer lookup.
    handshake_hash: [u8; 32],
    /// When this attempt's right to install expires.
    ///
    /// [`crate::clock::Deadline`], the leaf's one deadline type —
    /// evaluated against the same `Instant` reading the inbound path
    /// already takes, so there is no second clock.
    deadline: crate::clock::Deadline,
}

/// How long a pending initiator handshake may sit in
/// [`LeafNode::handshakes`] before [`LeafNode::tick`] reaps it.
///
/// A **backstop**, not the attempt's deadline: the owning attempt's
/// retirement ([`LeafNode::release_handshake`]) is the normal
/// disposition, and this only bounds the entry a dead owner left
/// behind — the one whose `is_handshaking` answer used to stay `true`
/// forever, steering every later handshake packet from the peer into
/// the message-2 branch where it was refused without clearing the
/// entry, so the peer could never initiate again.
const HANDSHAKE_DEADLINE_MS: u64 = 30_000;

/// How long a `0x0A00` request waits for its Ack before the
/// correlation is reaped. Bounds [`LeafNode::pending_memberships`]:
/// one nonce per request, so without a deadline a peer that never
/// answers grows the table one entry per call.
const MEMBERSHIP_ACK_DEADLINE_MS: u64 = 30_000;

/// An initiator handshake in flight at the node level: the pending
/// state, the attempt it superseded, and the node's deadline for the
/// entry.
struct InFlightHandshake {
    /// The live attempt's state. Read by
    /// [`LeafNode::complete_handshake`] only when it produces a
    /// session — a failed read takes neither this nor the entry.
    pending: PendingHandshake,
    /// The attempt this one superseded, kept solely as a message-2
    /// classifier: its delayed message 2 completes *it* (a retired
    /// attempt — nothing installs), which is how a stale message is
    /// refused without ever reading against `pending`. One slot: an
    /// older supersession goes when its successor arrives.
    superseded: Option<PendingHandshake>,
    /// When [`LeafNode::tick`] gives up on the entry.
    deadline: clock::Deadline,
}

/// Which membership request an in-flight nonce asked for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MembershipKind {
    /// A `Subscribe`.
    Subscribe,
    /// An `Unsubscribe`.
    Unsubscribe,
}

/// A `0x0A00` request awaiting its Ack, by the nonce the request
/// carries and the Ack echoes.
#[derive(Debug, Clone, Copy)]
struct PendingMembership {
    /// The peer the request was sent to. An Ack from anyone else is
    /// not this request's answer.
    peer: NodeId,
    /// Which request it was.
    kind: MembershipKind,
    /// The `stream_kinds` registration id the request created.
    stream_id: u64,
    /// The canonical channel hash — the `reply_subscriptions` key's
    /// second field, for the rollback a refusal performs.
    canonical: u64,
    /// When the correlation is reaped.
    deadline: clock::Deadline,
}

/// How often a leaf tells its peers that it is still there. An anchor calls
/// a peer failed after 90 s of silence and removes it from every channel, and
/// recovery does not bring its subscriptions back.
const KEEPALIVE_INTERVAL: core::time::Duration = core::time::Duration::from_secs(20);

/// The leaf.
pub struct LeafNode {
    identity: LeafIdentity,
    sessions: SessionTable,
    handshakes: Map<NodeId, InFlightHandshake>,
    /// Responder establishments waiting for their initiator's
    /// establishment proof, keyed by the **claimed** peer id.
    ///
    /// One per claimed peer: a second message 1 for the same claim
    /// supersedes the first, and replacing the entry is what retires
    /// the predecessor's right to install.
    provisional: Map<NodeId, ProvisionalAdmission>,
    /// Peers whose provisional establishment was promoted by a
    /// verified proof since the driver last read this.
    ///
    /// The driver's cue that an inbound establishment became real,
    /// which is the moment — and the only moment — a responder may
    /// report success for it.
    verified_admissions: Vec<NodeId>,
    reassembler: Reassembler,
    /// Consumer-side reorder, keyed by **session incarnation** and
    /// stream id. Keying on the peer would hand a replacement its
    /// predecessor's cursor, and the successor's sequence zero would
    /// be refused as a duplicate.
    ///
    /// Hashed under every feature set ([`PeerMap`]): the peer picks the
    /// stream ids, so it picks how many keys there are. The same holds
    /// for `grants_sent`, `acks_sent` and `recv_failed` below.
    rx_streams: PeerMap<(u64, u64), RxStream>,
    calls: CallTable,
    /// What this leaf has registered each `(peer, stream id)` as.
    stream_kinds: Map<(NodeId, u64), StreamKind>,
    /// `(peer, stream id)` → the nonce of the `0x0A00` request whose
    /// registration is the one now in `stream_kinds`, so a refusal
    /// rolls back only the registration **its own request** created.
    ///
    /// Kept in step with `stream_kinds`'s registrations at every
    /// writer: `subscribe` stamps the registration with its own
    /// nonce, and anything that replaces or removes a registration
    /// (`publish`'s re-registration, `unsubscribe`, `open_stream`'s
    /// overwrite, `close_stream`, session teardown) retires the
    /// stamp. An entry is therefore absent exactly when the current
    /// registration is not one a membership request created.
    ///
    /// Rollback keyed by `(peer, stream id)` alone removed the
    /// **later** registration's claim when two registrations of one
    /// channel id overlapped — `subscribe` called twice for one name
    /// (it does not dedup), or a `publish` re-registering the id
    /// between a subscribe and its Ack — and the earlier request's
    /// Ack was a refusal: the anchor admitted the surviving
    /// Subscribe while the local claim was gone, and the same keying
    /// could retire an nRPC reply-carrier reservation re-established
    /// after an earlier refusal.
    channel_claims: Map<(NodeId, u64), u64>,
    /// `(incarnation, stream id)` → the receiver's cumulative
    /// consumed-byte count as of the last stream-window frame this
    /// leaf sent, so *credit* is granted on a volume threshold
    /// rather than per packet.
    grants_sent: PeerMap<(u64, u64), u64>,
    /// `(incarnation, stream id)` → the cumulative ack the last
    /// stream-window frame carried. The peer's retransmit window
    /// prunes against this number, and it is not a volume — see
    /// [`LeafNode::maybe_grant`] for why it cannot share the
    /// credit cadence.
    acks_sent: PeerMap<(u64, u64), u64>,
    announcements: AnnouncementStore,
    seen_signals: SeenSignals,
    counters: LeafCounters,
    outbound: VecDeque<Outbound>,
    events: Vec<LeafEvent>,
    /// Monotonic announcement version. Starts at 1: the fold rejects
    /// generation 0 outright.
    announcement_version: u64,
    /// This leaf's own announcement as signed parts (slice 7 of the
    /// parts design): the shared `net-mesh-wire` emitter, which also
    /// keeps the current era's parts to answer `Want`s with.
    part_emitter: PartEmitter,
    /// Part verifications each session peer may still cost this
    /// second (decision 12, [`PART_VERIFY_BUDGET_PER_SEC`]).
    part_verify_budget: Map<NodeId, TokenBucket>,
    /// Own parts each session peer may still draw by `Want` this second
    /// ([`REPAIR_SERVE_BUDGET_PER_SEC`]).
    part_serve_budget: Map<NodeId, TokenBucket>,
    /// The monotonic origin the parts path measures its windows from.
    mono_epoch: Instant,
    /// When every session is next sent a heartbeat.
    next_keepalive: Instant,
    /// Own parts an announce could not send yet because the peer's
    /// stream credit ran out mid-burst (`0x0C05` is credit-gated like
    /// any non-feedback stream). Sent in order as credit returns, from
    /// [`Self::tick`]; dropped when a new era supersedes them or the
    /// peer's session goes.
    pending_parts: VecDeque<(NodeId, Bytes)>,
    /// What each session peer was sent of this leaf's era of own parts
    /// ([`PartEmitter::catch_up`]): an announce sends a peer what IT
    /// lacks — the whole era to a peer sent nothing yet (a second
    /// anchor, a new session after a reconnect), else the diffs and
    /// refresh since. Cleared with the peer's session.
    part_marks: Map<NodeId, SentMark>,
    /// The peer's published RTC socket, per peer, for the
    /// `UdpBlocked` evidence and the `connected` event.
    peer_rtc_addr: Map<NodeId, String>,
    /// Every endpoint the peer published, when there is more than one
    /// (a dual-stack anchor). Set and cleared beside
    /// [`Self::peer_rtc_addr`], for the same establishment.
    peer_rtc_addrs: Map<NodeId, Vec<String>>,
    /// `peer` → the peer that **relays** for it: every packet for
    /// `peer` leaves wrapped in a routing envelope and addressed to
    /// the relay's transport instead (plan §9 step 3).
    ///
    /// Empty for a leaf that talks only to its anchor, which is why
    /// [`Self::take_outbound`] costs nothing until something is in
    /// here. A direct DataChannel for `peer` is what removes the
    /// entry ([`Self::clear_peer_relay`]) — §9 step 4's replacement,
    /// from the addressing side.
    relays: Map<NodeId, NodeId>,
    /// Subscribe nonces, so an Ack can be correlated.
    next_nonce: u64,
    /// The `0x0A00` requests this leaf is waiting for an Ack to, by
    /// the nonce [`Self::subscribe`] / [`Self::unsubscribe`] returned.
    ///
    /// Correlation is what makes an anchor-side refusal visible: the
    /// Ack carrying the nonce is the protocol's own "admitted or
    /// refused", and one that lands nowhere is indistinguishable from
    /// admission — the failure this table exists to end. Bounded by
    /// [`MEMBERSHIP_ACK_DEADLINE_MS`] and swept in [`Self::tick`].
    pending_memberships: Map<u64, PendingMembership>,
    /// The delegation chain the anchor issued at enrollment. `None`
    /// means the session is still PROVISIONAL, and §12 refuses
    /// everything above the transport.
    delegation_chain: Option<Vec<u8>>,
    /// The peer whose session [`Self::delegation_chain`] was issued
    /// for — the [`Self::begin_enrollment`] caller. The chain
    /// certifies **that session's** admission ("the session is no
    /// longer provisional"), so it is released with that session, and
    /// with the last session for a chain this node cannot attribute.
    enrolled_peer: Option<NodeId>,
    /// `(peer, reply-channel canonical hash)` this leaf has already
    /// subscribed to.
    ///
    /// **Why a set and not a subscribe per call.** An anchor
    /// publishes an nRPC RESPONSE on `<service>.replies.<origin>`
    /// and forwards it only to subscribers, so a call whose reply
    /// channel was never subscribed runs the handler and then
    /// strands the reply — the caller sees a bare deadline. But
    /// re-subscribing per call would put a `0x0A00` membership frame
    /// on the wire per call, which §2's admission would rightly
    /// start refusing under load. Once per (peer, service) is the
    /// only correct cadence; cleared for a peer when its session
    /// goes, because the anchor's roster entry goes with it.
    reply_subscriptions: Set<(NodeId, u64)>,
    /// `(peer, carrier stream id)` the **nRPC plane owns** on the
    /// receive side.
    ///
    /// This is the plane-ownership registry the event-plane
    /// classifier reads, and it is the *only* thing that can make
    /// an inbound event-plane frame an nRPC reply — see
    /// [`LeafNode::handle_event_plane`]. One entry per reply channel
    /// this leaf's nRPC client subscribed to in order to be answered
    /// (`<service>.replies.<own origin>`), held as the stream id a
    /// publisher of that channel derives, which is exactly the
    /// carrier a pending call's `CallOwner` demands. Written only by
    /// [`LeafNode::ensure_reply_subscription`] — application
    /// `subscribe` / `publish` / `open_stream` never reach it — and
    /// cleared with `reply_subscriptions` when the session goes,
    /// because a carrier whose subscription the anchor forgot is not
    /// one the RPC plane still owns.
    rpc_reply_carriers: Set<(NodeId, u64)>,
    /// `(incarnation, stream id)` whose **send** half this leaf gave
    /// up on, and will not send on again.
    ///
    /// **A `StreamFailed` event is a notification, not retirement.**
    /// When this leaf's retransmits are exhausted it sends a RESET
    /// and the wire drops the given-up packet — but `next_tx_seq`
    /// does not rewind, and the peer answers a RESET by resetting
    /// its *receive* half to sequence zero
    /// (`NetSession::reset_rx_stream`, the same thing this leaf
    /// does). So the next byte pushed onto that id would arrive as
    /// sequence *K* against a cursor expecting zero: a K-deep hole
    /// the peer NACKs for sequences that were never lost, behind
    /// which nothing is delivered. The disposition is therefore
    /// explicit rather than assumed: the id is terminal for this
    /// incarnation, handle-addressed send and close refuse typed,
    /// [`Self::open_stream`] refuses to hand out a fresh handle for
    /// it, and a new session is what makes the id usable again —
    /// which is what [`Self::retire_incarnation`] clears it for.
    send_failed: Set<(u64, u64)>,
    /// `(incarnation, stream id)` whose **receive** half this leaf
    /// gave up on, and will not reassemble again.
    ///
    /// Set by a reliable reorder overflow
    /// ([`StreamFailure::ReorderOverflow`]) and by an acknowledged
    /// fragment group being abandoned
    /// ([`StreamFailure::ReassemblyAbandoned`]). Without it the
    /// consumer's failure would not be terminal: the very next
    /// arrival would build a fresh `RxStream` at sequence zero,
    /// hold the same 64 records against the same unfillable hole
    /// and fail again, once per bound, forever. Further arrivals
    /// are dropped and counted instead — which is also what stops
    /// a delayed tail being acknowledged into a group whose head
    /// was just reaped. A peer RESET **clears** it — that is the
    /// peer's send half restarting, which is exactly the case a
    /// new receive cursor is correct for. So does a new packet of a
    /// sender that is fire-and-forget by now and never resets.
    recv_failed: PeerSet<(u64, u64)>,
    /// The org-scoped streaming **caller** half: one sans-IO state
    /// machine per shape, its frames pumped onto the event plane
    /// beside the unary call table ([`crate::rpc_stream`]).
    org_calls: crate::rpc_stream::StreamCallRegistry,
    /// The org-scoped streaming **provider** half: served services and
    /// every live protected call keyed `(peer, incarnation, call_id)`
    /// ([`crate::rpc_serve`]).
    org_serves: crate::rpc_serve::ServeRegistry,
    /// `(peer, request-channel stream id)` → the service it serves:
    /// the SERVED plane's carrier registry, beside
    /// [`Self::rpc_reply_carriers`]. Written only by [`Self::org_serve`]
    /// and [`Self::resubscribe_served`]; exactly one plane owner per
    /// carrier.
    served_carriers: Map<(NodeId, u64), String>,
    /// nRPC frames that wait for their stream's window.
    rpc_outgoing: Outgoing,
    /// nRPC frames larger than a packet that are still arriving.
    rpc_arriving: Arriving,
    /// `(peer, canonical channel hash)` the peer SUBSCRIBED here — the
    /// leaf's mirror of core's `SubscriberRoster` for the channels it
    /// serves. Written by [`Self::handle_membership`]; read by
    /// [`Self::is_channel_subscriber`]. The leaf's response path is
    /// peer-addressed `DirectOnly`, so this roster never widens
    /// delivery — it is membership truth, not a fan-out list.
    channel_subscribers: PeerSet<(NodeId, u64)>,
    /// This leaf's entity as the org authority sees it
    /// (`AdmissionContext::provider`).
    org_entity: EntityId,
    /// The merged raise-only revocation view admission consults; fed
    /// by [`Self::ingest_org_revocation_bundle`].
    org_revocation: crate::org::revocation::RevocationFacts,
    /// The replay guard (insert-or-deny at admission step 10).
    org_replay: crate::org::replay::AdmissionReplayGuard,
}

impl LeafNode {
    /// A node with this identity and no sessions.
    ///
    /// `call_id_seed` seeds the call table — see
    /// [`CallTable::with_seed`] for why it is not zero.
    pub fn new(identity: LeafIdentity, call_id_seed: u64) -> Self {
        let org_entity = EntityId::from_bytes(*identity.entity().entity_id());
        let org_calls =
            crate::rpc_stream::StreamCallRegistry::new(identity.origin_hash(), call_id_seed);
        let org_serves = crate::rpc_serve::ServeRegistry::new(identity.origin_hash());
        Self {
            identity,
            sessions: SessionTable::new(),
            handshakes: Map::new(),
            provisional: Map::new(),
            verified_admissions: Vec::new(),
            reassembler: Reassembler::new(),
            rx_streams: PeerMap::new(),
            calls: CallTable::with_seed(call_id_seed),
            stream_kinds: Map::new(),
            channel_claims: Map::new(),
            grants_sent: PeerMap::new(),
            acks_sent: PeerMap::new(),
            announcements: AnnouncementStore::new(),
            seen_signals: SeenSignals::new(),
            counters: LeafCounters::new(),
            outbound: VecDeque::new(),
            events: Vec::new(),
            announcement_version: 1,
            part_emitter: PartEmitter::new(),
            part_verify_budget: Map::new(),
            part_serve_budget: Map::new(),
            mono_epoch: clock::now(),
            next_keepalive: clock::now() + KEEPALIVE_INTERVAL,
            pending_parts: VecDeque::new(),
            part_marks: Map::new(),
            peer_rtc_addr: Map::new(),
            peer_rtc_addrs: Map::new(),
            relays: Map::new(),
            next_nonce: 1,
            pending_memberships: Map::new(),
            reply_subscriptions: Set::new(),
            rpc_reply_carriers: Set::new(),
            send_failed: Set::new(),
            recv_failed: PeerSet::new(),
            delegation_chain: None,
            org_calls,
            org_serves,
            served_carriers: Map::new(),
            rpc_outgoing: Outgoing::default(),
            rpc_arriving: Arriving::default(),
            channel_subscribers: PeerSet::new(),
            org_entity,
            org_revocation: crate::org::revocation::RevocationFacts::default(),
            org_replay: crate::org::replay::AdmissionReplayGuard::with_defaults(),
            enrolled_peer: None,
        }
    }

    /// This node's id.
    #[inline]
    pub fn node_id(&self) -> NodeId {
        self.identity.node_id()
    }

    /// This node's origin hash — the value every packet header it
    /// seals carries, and the one a receiver checks an event
    /// payload's `EventMeta.origin_hash` against.
    #[inline]
    pub fn origin_hash(&self) -> u64 {
        self.identity.origin_hash()
    }

    /// This node's identity.
    #[inline]
    pub fn identity(&self) -> &LeafIdentity {
        &self.identity
    }

    /// The counters.
    #[inline]
    pub fn counters(&self) -> &LeafCounters {
        &self.counters
    }

    /// Whether a session with `peer` is installed.
    pub fn has_session(&self, peer: NodeId) -> bool {
        self.sessions.get(peer).is_some()
    }

    /// Record **every** endpoint the bootstrap published for `peer`,
    /// primary first. Kept only when there is more than one; a single
    /// endpoint is [`Self::set_peer_rtc_addr`]'s alone.
    pub fn set_peer_rtc_addrs(&mut self, peer: NodeId, addrs: Vec<String>) {
        if addrs.len() > 1 {
            self.peer_rtc_addrs.insert(peer, addrs);
        } else {
            self.peer_rtc_addrs.remove(&peer);
        }
    }

    /// Record what the bootstrap published for `peer`.
    pub fn set_peer_rtc_addr(&mut self, peer: NodeId, addr: Option<String>) {
        match addr {
            Some(addr) => {
                self.peer_rtc_addr.insert(peer, addr);
            }
            None => {
                self.peer_rtc_addr.remove(&peer);
            }
        }
    }

    // ──────────────── the relayed path (plan §9 step 3) ─────────────

    /// Send everything for `peer` through `relay`, wrapped in a
    /// routing envelope.
    ///
    /// This is plan §9 step 2–3 from the leaf's side: before ICE has
    /// solved anything, A reaches B by handing packets to a peer that
    /// forwards them **blind**. The relay learns `(src, dest, ttl)`
    /// and the inner packet's cleartext subprotocol id — the metadata
    /// it already sees for every packet it carries today — and can
    /// drop or delay, which is a liveness failure, not an
    /// authenticity one. It cannot read the payload: the inner packet
    /// is sealed to the A↔B session, and a `0x0D02` envelope riding
    /// inside it is additionally signed by the sender's entity key.
    ///
    /// Nothing about the session changes. The relay is an
    /// **addressing** fact, which is why it lives in its own map and
    /// not in the session table: `SessionTable` is keyed on identity
    /// exactly so that §9 step 4 can replace a relayed session with a
    /// direct one as a table update rather than a route install.
    pub fn set_peer_relay(&mut self, peer: NodeId, relay: NodeId) {
        self.relays.insert(peer, relay);
    }

    /// Stop relaying for `peer`: its packets go out on its own
    /// transport again. `true` if a relay was set.
    ///
    /// The addressing half of §9 step 4. Called once a direct
    /// DataChannel to `peer` is carrying its session; the session
    /// replacement itself is `install_session`'s, and this
    /// does not touch it.
    pub fn clear_peer_relay(&mut self, peer: NodeId) -> bool {
        self.relays.remove(&peer).is_some()
    }

    /// The relay set for `peer`, if any.
    pub fn peer_relay(&self, peer: NodeId) -> Option<NodeId> {
        self.relays.get(&peer).copied()
    }

    /// Address one packet for the wire: which transport carries it,
    /// and what bytes go on it.
    ///
    /// With no relay for `peer` this is the identity function, which
    /// is the Stage 5 path unchanged. With one, the packet is wrapped
    /// in a `RoutingHeader` naming `peer` as the destination and this
    /// leaf's 32-bit projection as the source, and handed to the
    /// relay's transport.
    ///
    /// The TTL is 8, which is what the native side stamps on a routed
    /// `0x0D02` frame (`adapter/net/mesh.rs`'s `send_rtc_signal`:
    /// `RoutingHeader::new(peer_node_id, self.node_id as u32, 8)`).
    /// Mirrored rather than re-chosen — a leaf relaying with a
    /// different hop count than the mesh's own signalling would be a
    /// second policy for one number.
    pub fn route_outbound(&self, peer: NodeId, packet: Bytes) -> Outbound {
        let Some(relay) = self.peer_relay(peer) else {
            return Outbound { peer, packet };
        };
        // The 32-bit projection is the wire format, not a narrowing
        // this code chose: `RoutingHeader::src_id` is a `u32` and
        // `session::routing_id` already binds the same projection
        // into the handshake prologue.
        #[allow(clippy::cast_possible_truncation)]
        let header = RoutingHeader::new(peer, self.identity.node_id() as u32, RELAY_TTL);
        let mut wire = Vec::with_capacity(ROUTING_HEADER_SIZE + packet.len());
        wire.extend_from_slice(&header.to_bytes());
        wire.extend_from_slice(&packet);
        Outbound {
            peer: relay,
            packet: Bytes::from(wire),
        }
    }

    /// Whether an **initiator** handshake with `peer` is in flight.
    ///
    /// The driver's discriminator for an inbound handshake packet:
    /// `true` means it is message 2 for a handshake this leaf started
    /// and [`Self::complete_handshake`] owns it; `false` means it is
    /// somebody's message 1 and only [`Self::accept_handshake`] can.
    /// Guessing from "do I have a session" cannot tell them apart
    /// once a session exists, which is exactly the §9 step 4 case.
    pub fn is_handshaking(&self, peer: NodeId) -> bool {
        self.handshakes.contains_key(&peer)
    }

    /// Send one signed envelope to `peer` as a `0x0D02` frame on the
    /// session with `peer`.
    ///
    /// Plan §9 step 3, verbatim: the signalling rides the A↔B session
    /// and the relay forwards it blind. The stream id is the
    /// subprotocol id and the frame is fire-and-forget, which is the
    /// framing the native `send_rtc_signal` uses for the same message
    /// (`PacketFlags::NONE`, `stream_id = SUBPROTOCOL_RTC_SIGNAL as
    /// u64`) — so an anchor that counts per-pair *application* data
    /// excludes these by subprotocol id, and signalling can never be
    /// mistaken for payload in the §10 witness.
    ///
    /// Requires a session with `peer`; a peer with no session is
    /// [`crate::control_plane::ControlPlane::signal`]'s job, and that
    /// carrier is the serverless one.
    pub fn send_signal_frame(&mut self, peer: NodeId, envelope: &SignalEnvelope) -> Result<()> {
        let payload = signal::encode(envelope)?;
        self.send_subprotocol(
            peer,
            u64::from(signal::SUBPROTOCOL_RTC_SIGNAL),
            signal::SUBPROTOCOL_RTC_SIGNAL,
            0,
            &payload,
            false,
        )
    }

    /// Classify one datagram the transport delivered: who it is from,
    /// and whether it is a handshake.
    ///
    /// # Why the driver needs this
    ///
    /// A **relayed** packet arrives on the RELAY's DataChannel, so
    /// the transport-level peer is the relay and not the sender.
    /// [`Self::on_datagram`] is unchanged and still resolves an
    /// ordinary datagram's session by the peer the transport named;
    /// this function is what turns a relayed datagram into the
    /// `(sender, inner packet)` pair `on_datagram` already knows how
    /// to take. A datagram with no routing envelope comes back with
    /// its bytes and its peer untouched.
    ///
    /// # What `src_id` is, and what it is NOT
    ///
    /// The only hint about who sent a relayed packet is
    /// `RoutingHeader::src_id`: the low 32 bits of a node id, written
    /// by the sender and rewritable by any hop.
    ///
    /// It is used for exactly one thing — choosing **which key to
    /// try**. It is authority for nothing. A [`Inbound::Session`]
    /// packet still has to open under that session's AEAD, and an
    /// [`Inbound::Handshake`] still has to complete NKpsk0 against
    /// this leaf's own static key with the trust domain's PSK and the
    /// claimed id bound into the prologue. So a forged `src_id` can
    /// only make this leaf try the wrong key — which fails and is
    /// counted — and can never make a frame speak for a peer.
    ///
    /// Resolution is through the **announcement store**, so the
    /// sender must be a node whose signed announcement this leaf
    /// verified: §5 Layer 1's "key discovery precedes signalling",
    /// applied to the session seam as well as to the envelope. An
    /// unresolvable source is refused and counted, and a projection
    /// shared by two fresh announcements is refused rather than
    /// guessed.
    pub fn classify_datagram(&self, transport_peer: NodeId, bytes: Bytes) -> Inbound {
        if bytes.len() < 2 {
            self.counters.drop_for(DropReason::Unparsable);
            return Inbound::Refused;
        }
        if u16::from_le_bytes([bytes[0], bytes[1]]) != ROUTING_MAGIC {
            // Not relayed: the Stage 5 path, byte for byte.
            return Self::classified(transport_peer, bytes, false);
        }
        let Some(header) = RoutingHeader::from_bytes(&bytes) else {
            self.counters.drop_for(DropReason::Unparsable);
            return Inbound::Refused;
        };
        if header.dest_id != self.identity.node_id() {
            // The role: a leaf never forwards.
            self.counters.drop_for(DropReason::NotAddressedToUs);
            return Inbound::Refused;
        }
        if header.is_expired() {
            self.counters.drop_for(DropReason::RoutingExpired);
            return Inbound::Refused;
        }
        if bytes.len() <= ROUTING_HEADER_SIZE {
            self.counters.drop_for(DropReason::Unparsable);
            return Inbound::Refused;
        }
        let Some(from) = self.resolve_relayed_source(header.src_id) else {
            // Nothing this leaf has verified an announcement for, or
            // two that share the projection. Either way there is no
            // key to try, which is the same disposition an ordinary
            // datagram from an unknown peer gets.
            self.counters.drop_for(DropReason::NoSession);
            return Inbound::Refused;
        };
        Self::classified(from, bytes.slice(ROUTING_HEADER_SIZE..), true)
    }

    /// The full node id a relayed packet's 32-bit source names.
    ///
    /// A live session's peer first — a pair already talking resolves
    /// without consulting discovery at all, and its own AEAD is what
    /// confirms the guess — then a verified announcement. Ambiguity
    /// in either direction is `None`.
    fn resolve_relayed_source(&self, src_id: u32) -> Option<NodeId> {
        let mut found = None;
        #[allow(clippy::cast_possible_truncation)]
        for peer in self.sessions.peers().filter(|p| *p as u32 == src_id) {
            if found.replace(peer).is_some() {
                return None;
            }
        }
        found.or_else(|| self.announcements.resolve_routing_id(src_id))
    }

    /// Split a packet with a known sender into handshake or session.
    fn classified(from: NodeId, packet: Bytes, relayed: bool) -> Inbound {
        if is_handshake_packet(&packet) {
            Inbound::Handshake {
                from,
                packet,
                relayed,
            }
        } else {
            Inbound::Session {
                from,
                packet,
                relayed,
            }
        }
    }

    /// Start the NKpsk0 handshake with `peer` as initiator, returning
    /// the message-1 packet to put on the wire.
    ///
    /// `responder_static` must come from the bootstrap credential.
    /// Passing a key read from `GET /rtc/anchor` would make the MITM
    /// witness meaningless, which is why this takes the key rather
    /// than fetching one.
    pub fn begin_handshake(
        &mut self,
        peer: NodeId,
        psk: &[u8; 32],
        responder_static: &[u8; 32],
        slot: u32,
    ) -> Result<Bytes> {
        let (pending, packet) = PendingHandshake::initiate(
            psk,
            responder_static,
            self.identity.node_id(),
            peer,
            rtc_addr(slot, 1),
        )?;
        // Superseding keeps the predecessor in the entry, one slot,
        // as a message-2 classifier: its delayed message 2 must be
        // recognisable without ever being read against this pending
        // (`Self::complete_handshake`). Older supersessions go with
        // it — the classifier is bounded at one per peer.
        let superseded = self.handshakes.remove(&peer).map(|old| old.pending);
        self.handshakes.insert(
            peer,
            InFlightHandshake {
                pending,
                superseded,
                deadline: clock::Deadline::in_ms(HANDSHAKE_DEADLINE_MS),
            },
        );
        Ok(packet)
    }

    /// Finish the handshake with `peer` from its message-2 packet.
    ///
    /// **The initiator also pays its own bill here.** NKpsk0 leaves
    /// the initiator anonymous, so a responder cannot attribute this
    /// session to this leaf's identity on the strength of the
    /// handshake alone. The moment message 2 is read the final
    /// transcript hash exists, and this leaf signs
    /// [`crate::establish`]'s statement over it with its **entity**
    /// key — the same key its capability announcement is signed with
    /// — and queues it on the session that just installed. No key
    /// material and no identity argument crosses the public API: the
    /// proof is made from the identity this node already holds.
    pub fn complete_handshake(&mut self, peer: NodeId, msg2: &[u8]) -> Result<()> {
        let Some(entry) = self.handshakes.get_mut(&peer) else {
            return Err(LeafError::Session(format!(
                "no handshake in flight with {peer:#x}"
            )));
        };
        // **Whose message 2 is this?** The `CallTable::deliver` rule:
        // a frame that is not this attempt's neither completes the
        // handshake nor takes its pending. The superseded attempt is
        // kept in the entry to answer exactly that — a message 2 it
        // accepts is a *stale* one (its transcript is the only thing
        // that could complete it), so the live pending is never read
        // against it and the attempt survives. The difference is a
        // delayed message costing one refused frame instead of the
        // whole connect attempt.
        if let Some(stale) = entry.superseded.as_ref() {
            if stale.read_msg2(msg2).is_ok() {
                entry.superseded = None;
                return Err(LeafError::Session(format!(
                    "message 2 for {peer:#x} completes a superseded handshake attempt; the \
                     live attempt's pending is untouched"
                )));
            }
            // Not the superseded attempt's message either: the
            // classifier keeps what state it has (a failed read takes
            // nothing) and the live pending gets the read.
        }
        let session = entry.pending.read_msg2(msg2)?;
        self.handshakes.remove(&peer);
        let handshake_hash = *session.handshake_hash();
        self.install_session(peer, session);
        if self.peer_is_leaf(peer) {
            self.send_establishment_proof(peer, &handshake_hash)?;
        }
        Ok(())
    }

    /// Whether `peer`'s own verified announcement says it is a leaf.
    ///
    /// **An emission gate, with no security weight whatever.** The
    /// verifier's demand is unconditional — a leaf responder promotes
    /// nothing without a valid proof — so a sender that withholds a
    /// proof only denies itself a session. What this avoids is
    /// handing a *native* responder a subprotocol it has no arm for:
    /// a native node's responder contract is `MeshNode::accept_rtc`,
    /// which this repair does not change, and the anchor bootstrap
    /// handshake would otherwise cost one counted
    /// unknown-subprotocol drop on the anchor per connect. A native
    /// node never announces [`announce::TAG_LEAF`] and a leaf always
    /// does ([`announce::build_announcement`] adds it
    /// unconditionally), so the reading is not a heuristic.
    ///
    /// Both §9 initiator paths already hold the peer's verified
    /// announcement — it is where the responder static key came from
    /// — so this never suppresses a proof a peer establishment needs.
    fn peer_is_leaf(&self, peer: NodeId) -> bool {
        self.announcements.get(peer).is_some_and(|a| {
            a.capabilities
                .iter()
                .any(|c| c.as_str() == announce::TAG_LEAF)
        })
    }

    /// Sign and queue this leaf's establishment proof for `peer`.
    fn send_establishment_proof(&mut self, peer: NodeId, handshake_hash: &[u8; 32]) -> Result<()> {
        let proof = EstablishmentProof::sign(
            self.identity.entity(),
            ProofRole::Initiator,
            self.identity.node_id(),
            peer,
            handshake_hash,
        );
        self.send_subprotocol(
            peer,
            u64::from(SUBPROTOCOL_ESTABLISHMENT_PROOF),
            SUBPROTOCOL_ESTABLISHMENT_PROOF,
            0,
            &proof.encode(),
            false,
        )
    }

    /// Accept a peer's NKpsk0 message 1 as **responder**, returning
    /// the message-2 packet to put on the wire.
    ///
    /// §9's browser ↔ browser attempt has no anchor to be the
    /// responder, so one of the two leaves answers with its own
    /// Noise static key.
    ///
    /// **What this does NOT do is install a session.** The PSK is
    /// the trust domain's and the claimed initiator id is in the
    /// prologue, and neither of those authenticates the *individual*
    /// that built the handshake: any holder of the domain PSK can
    /// write any id into a prologue, which is exactly the
    /// reproduction [`crate::establish`] describes. So the keys go
    /// into a bounded provisional admission instead — no session
    /// table entry, no `Connected` event, no stream, no delivery —
    /// and only a verified establishment proof over *this*
    /// handshake's transcript promotes it
    /// ([`Self::take_verified_admissions`] is the driver's cue).
    /// There is no PSK-only path to an application-capable session,
    /// routed or direct: this is the single responder entry point for
    /// both.
    ///
    /// A second message 1 for the same claimed peer **supersedes**:
    /// the predecessor's `LeafSession` is dropped with the map entry,
    /// so its proof can no longer install anything. An existing
    /// *proven* session for the peer is untouched until the new
    /// attempt proves itself, which is strictly stronger than the
    /// replace-on-arrival it used to do.
    ///
    /// `slot` is the transport slot the DataChannel occupies, the
    /// same value [`Self::begin_handshake`] takes.
    pub fn accept_handshake(
        &mut self,
        peer: NodeId,
        psk: &[u8; 32],
        msg1: &[u8],
        slot: u32,
    ) -> Result<Bytes> {
        let (session, msg2) = PendingHandshake::respond(
            psk,
            self.identity.noise(),
            peer,
            self.identity.node_id(),
            rtc_addr(slot, 1),
            msg1,
        )?;
        let handshake_hash = *session.handshake_hash();
        self.provisional.insert(
            peer,
            ProvisionalAdmission {
                session,
                handshake_hash,
                deadline: clock::Deadline::in_ms(PROOF_DEADLINE_MS),
            },
        );
        Ok(msg2)
    }

    /// The incarnation of the provisional establishment held for
    /// `peer`, if any — this attempt's name, and the thing
    /// supersession changes.
    pub fn provisional_attempt(&self, peer: NodeId) -> Option<u64> {
        self.provisional.get(&peer).map(|a| a.session.incarnation())
    }

    /// Retire the provisional establishment held for `peer`, if any;
    /// `true` if one was dropped.
    ///
    /// **Retirement is destruction, not a flag.** Dropping the entry
    /// drops the `LeafSession` that holds this establishment's only
    /// copy of its keys, so a proof for it can no longer be opened,
    /// let alone promoted.
    ///
    /// [`Self::drop_session`] already does this for a close, and
    /// [`Self::tick`] does it at the deadline. This is the seam the
    /// **attempt's** terminal transition needs: an attempt can reach
    /// a terminal term — ICE timeout, supersession, an explicit
    /// reject — while its unproven establishment is still inside
    /// [`crate::establish::PROOF_DEADLINE_MS`], and a proof arriving
    /// over a relay in that window would otherwise install a session
    /// for an attempt the driver's ledger has already retired.
    /// Bounding that to the proof deadline is not the same as
    /// excluding it.
    pub fn retire_provisional(&mut self, peer: NodeId) -> bool {
        self.provisional.remove(&peer).is_some()
    }

    /// Take the peers whose inbound establishment became real since
    /// the last read.
    ///
    /// A responder may report success for an attempt **only** from
    /// here: `accept_handshake` returning message 2 means keys, not
    /// an authenticated peer.
    pub fn take_verified_admissions(&mut self) -> Vec<NodeId> {
        core::mem::take(&mut self.verified_admissions)
    }

    /// Whether `peer`'s establishment proof verified and is waiting to
    /// be taken by [`Self::take_verified_admissions`] — so its
    /// provisional entry is gone because it was PROMOTED, not because
    /// it expired.
    pub fn verified_admission_pending(&self, peer: NodeId) -> bool {
        self.verified_admissions.contains(&peer)
    }

    /// Retire every provisional establishment whose deadline has
    /// passed as of `now`.
    ///
    /// Dropping the entry drops the `LeafSession` with it, so the
    /// attempt's right to install is gone rather than merely flagged
    /// — including while its proof is in flight.
    fn sweep_provisional(&mut self, now: Instant) {
        self.provisional.retain(|_, a| !a.deadline.expired_at(now));
    }

    /// Try to read `packet` as the establishment proof the
    /// provisional admission for `peer` is waiting for.
    ///
    /// `true` means the packet belonged to the provisional
    /// establishment and is fully disposed of — promoted, or refused
    /// and counted. `false` means it did not open under the
    /// provisional keys at all, so it is some other session's and the
    /// ordinary receive path owns it (which is how a §9 step 4 direct
    /// attempt can be provisional while the relayed session it will
    /// replace keeps delivering).
    ///
    /// **Everything that is not a valid proof is refused here.** An
    /// application frame sealed under an unproven establishment's
    /// keys is dropped and counted, never delivered and never
    /// answered: that is the "nothing application-visible" bound,
    /// enforced on the receive path rather than promised.
    ///
    /// **Why there is no separate "did the attempt survive
    /// verification" re-check.** The right to install is not a flag
    /// consulted after the fact; it is the `LeafSession` object
    /// itself, and that object holds the only copy of this
    /// establishment's keys. Expiry (below and in [`Self::tick`]),
    /// supersession ([`Self::accept_handshake`] replacing the entry)
    /// and close ([`Self::drop_session`]) all *destroy* it, so a
    /// proof for a retired attempt cannot be opened at all, let
    /// alone promoted — it is refused one step earlier, as a packet
    /// no session can read. The leaf is sans-IO and this whole
    /// function is synchronous, so there is also no await for a
    /// revocation to race: nothing can retire the attempt between
    /// the signature check and the install.
    fn admit_establishment_proof(&mut self, peer: NodeId, packet: &Bytes, now: Instant) -> bool {
        let Some(admission) = self.provisional.get(&peer) else {
            return false;
        };
        // **The deadline is judged against this arrival's own clock
        // reading, before the arrival can promote anything** — the
        // same discipline the reassembly sweep follows. Read here
        // rather than in a sweep at the top of `on_datagram` so that
        // a proof that lost its race is refused under the name that
        // says why (`establishment_unproven`), not as an
        // unattributable packet.
        if admission.deadline.expired_at(now) {
            self.provisional.remove(&peer);
            self.counters.drop_for(DropReason::EstablishmentUnproven);
            self.events.push(LeafEvent::Dropped {
                reason: DropReason::EstablishmentUnproven,
            });
            return true;
        }
        let Ok(opened) = admission.session.open_packet(packet) else {
            return false;
        };
        let handshake_hash = admission.handshake_hash;
        let verified = opened.subprotocol_id == SUBPROTOCOL_ESTABLISHMENT_PROOF
            && opened.events.len() == 1
            && self
                .verify_establishment(peer, &opened.events[0], &handshake_hash)
                .is_ok();
        if !verified {
            self.counters.drop_for(DropReason::EstablishmentUnproven);
            self.events.push(LeafEvent::Dropped {
                reason: DropReason::EstablishmentUnproven,
            });
            return true;
        }
        #[expect(
            clippy::unwrap_used,
            reason = "the entry was read at the top of this synchronous function and nothing \
                      since then can remove it"
        )]
        let admission = self.provisional.remove(&peer).unwrap();
        self.install_session(peer, admission.session);
        self.verified_admissions.push(peer);
        true
    }

    /// Verify one establishment-proof frame against the initiator's
    /// **announced** entity key.
    ///
    /// The key is resolved here, from a signed announcement this leaf
    /// already verified — the caller never supplies one, which is
    /// what keeps the public surface peer-only. The same expiry that
    /// removes a peer from discovery removes its ability to prove an
    /// establishment, because `AnnouncementStore::get` is
    /// freshness-filtered.
    fn verify_establishment(
        &self,
        initiator: NodeId,
        frame: &[u8],
        handshake_hash: &[u8; 32],
    ) -> Result<()> {
        let entity_hex = self
            .announcements
            .get(initiator)
            .map(|a| a.entity_id.clone())
            .ok_or_else(|| {
                LeafError::Session(format!(
                    "no fresh verified announcement for {initiator:#018x}, so there is no key \
                     its establishment proof could be checked against"
                ))
            })?;
        let entity_id: [u8; 32] = unhex(&entity_hex)?
            .try_into()
            .map_err(|_| LeafError::Session("announced entity_id is not 32 bytes".into()))?;
        EstablishmentProof::decode(frame)?.verify(
            &entity_id,
            ProofRole::Initiator,
            initiator,
            self.identity.node_id(),
            handshake_hash,
        )
    }

    /// Install a session, retiring whatever it replaced.
    ///
    /// **Replacement is not a table update alone.** The predecessor
    /// owns receive cursors, partial reassemblies and pending calls;
    /// left behind, its reorder state suppresses the successor's
    /// sequence zero as a duplicate and its calls wait for a reply
    /// no one will send on a session that no longer exists. Each of
    /// those is keyed by incarnation, so retirement is exact: the
    /// old incarnation's work ends once, typed, and the successor —
    /// which already holds a different incarnation — is untouched.
    fn install_session(&mut self, peer: NodeId, session: crate::session::LeafSession) {
        let replaced = self.sessions.install(session);
        if let Some(old) = replaced {
            // A superseded incarnation retires `Replaced` — typed, and
            // first writer wins over the teardown reason inside
            // `retire_incarnation`.
            self.rpc_outgoing.drop_peer(peer);
            self.org_calls
                .fail_incarnation(old.incarnation(), RetireReason::Replaced);
            self.org_serves
                .fail_incarnation(old.incarnation(), RetireReason::Replaced);
            self.retire_incarnation(old.incarnation());
            // The peer's roster entry went with the old session, so
            // a reply channel subscribed on it is not subscribed on
            // this one.
            self.reply_subscriptions.retain(|(p, _)| *p != peer);
            self.rpc_reply_carriers.retain(|(p, _)| *p != peer);
            self.served_carriers.retain(|(p, _), _| *p != peer);
            self.channel_subscribers.retain(|(p, _)| *p != peer);
            self.stream_kinds.retain(|(p, _), _| *p != peer);
            self.channel_claims.retain(|(p, _), _| *p != peer);
            // In-flight membership requests rode the predecessor and
            // cannot be answered for the successor.
            self.pending_memberships.retain(|_, m| m.peer != peer);
            // The chain certified the PREDECESSOR's admission; a
            // successor session is provisional again until
            // re-enrolled, exactly as `drop_session` disposes of the
            // claim.
            if self.enrolled_peer == Some(peer) {
                self.delegation_chain = None;
                self.enrolled_peer = None;
            }
        }
        // A fresh session carries no channel roster: every service
        // this leaf serves must re-claim its request carrier on it.
        self.resubscribe_served(peer);
        self.events.push(LeafEvent::Connected {
            node_id: self.identity.node_id(),
            peer_node: peer,
            rtc_addr: self.peer_rtc_addr.get(&peer).cloned(),
            rtc_addrs: self.peer_rtc_addrs.get(&peer).cloned().unwrap_or_default(),
        });
    }

    /// End every piece of work one incarnation owned, exactly once.
    fn retire_incarnation(&mut self, incarnation: u64) {
        self.rx_streams.retain(|(i, _), _| *i != incarnation);
        self.grants_sent.retain(|(i, _), _| *i != incarnation);
        self.acks_sent.retain(|(i, _), _| *i != incarnation);
        self.send_failed.retain(|(i, _)| *i != incarnation);
        self.recv_failed.retain(|(i, _)| *i != incarnation);
        self.reassembler.retire(incarnation);
        self.rpc_arriving.drop_incarnation(incarnation);
        self.calls.fail_incarnation(incarnation);
        // The org-scoped halves retire with the incarnation exactly
        // once (first writer wins: a supersession's `Replaced` reason
        // outranks this teardown's `SessionLost` when both run).
        self.org_calls
            .fail_incarnation(incarnation, RetireReason::SessionLost);
        self.org_serves
            .fail_incarnation(incarnation, RetireReason::SessionLost);
        self.pump_org_frames();
    }

    /// Release the pending handshake for `peer`, if any; `true` if an
    /// entry was dropped.
    ///
    /// The seam the **attempt's** terminal transition needs — the
    /// initiator-side mirror of [`Self::retire_provisional`]: an
    /// attempt can reach a terminal term while its message 2 is still
    /// in flight, and without this the entry outlives its owner and
    /// steers every later handshake packet from the peer into the
    /// message-2 branch until [`Self::tick`]'s deadline sweep. The
    /// superseded classifier goes with it.
    pub fn release_handshake(&mut self, peer: NodeId) -> bool {
        self.handshakes.remove(&peer).is_some()
    }

    /// The incarnation of the session with `peer`, if any — the
    /// establishment a channel that installed it carried, and the
    /// value [`Self::drop_session_if_incarnation`] fences on.
    pub fn session_incarnation(&self, peer: NodeId) -> Option<u64> {
        self.sessions.get(peer).map(|s| s.incarnation())
    }

    /// Tear down the session with `peer` **only if it is still the
    /// `incarnation` named** — the transport-loss path's fenced
    /// variant of [`Self::drop_session`]. Returns whether it dropped.
    ///
    /// A channel close is a fact about the establishment that channel
    /// carried. Fencing on its incarnation is what stops a
    /// predecessor channel's late `close` removing the **successor's**
    /// entry and failing the successor's in-flight calls — the same
    /// fence `check_handle` and `CallTable::fail_incarnation` apply
    /// to every other teardown in this file.
    pub fn drop_session_if_incarnation(
        &mut self,
        peer: NodeId,
        incarnation: u64,
        reason: impl Into<String>,
    ) -> bool {
        if self.session_incarnation(peer) != Some(incarnation) {
            return false;
        }
        self.drop_session(peer, reason);
        true
    }

    /// Tear down the session with `peer`.
    ///
    /// Pending calls on it fail [`RpcError::SessionLost`] — typed,
    /// never silently retried (§8).
    pub fn drop_session(&mut self, peer: NodeId, reason: impl Into<String>) {
        if let Some(old) = self.sessions.remove(peer) {
            self.retire_incarnation(old.incarnation());
        }
        self.handshakes.remove(&peer);
        // Close retires an unproven establishment too, and retires
        // it by DELETING it: an in-flight proof for this peer then
        // has no attempt object left to install, which is the whole
        // of "close revokes the ability to install".
        self.provisional.remove(&peer);
        // A call registered before its session existed has no
        // incarnation to retire it; the peer is still the right key
        // for those.
        self.calls.fail_peer(peer);
        self.rpc_outgoing.drop_peer(peer);
        // Its partial capability entries can no longer complete from
        // it, and its budgets die with it.
        self.announcements.parts_mut().forget_peer(peer);
        self.part_verify_budget.remove(&peer);
        self.part_serve_budget.remove(&peer);
        self.pending_parts.retain(|(p, _)| *p != peer);
        self.part_marks.remove(&peer);
        self.org_calls.fail_peer(peer, RetireReason::SessionLost);
        self.org_serves.fail_peer(peer, RetireReason::SessionLost);
        self.stream_kinds.retain(|(p, _), _| *p != peer);
        self.served_carriers.retain(|(p, _), _| *p != peer);
        self.channel_subscribers.retain(|(p, _)| *p != peer);
        self.channel_claims.retain(|(p, _), _| *p != peer);
        // The anchor's roster entry died with the session, so a
        // reconnect must re-subscribe or its replies strand again.
        self.reply_subscriptions.retain(|(p, _)| *p != peer);
        self.rpc_reply_carriers.retain(|(p, _)| *p != peer);
        // Membership requests riding the dead session can no longer
        // be answered for it: a late Ack must not move state that
        // belongs to a different establishment.
        self.pending_memberships.retain(|_, m| m.peer != peer);
        // Addressing dies with the session it addressed. A relay
        // entry left behind would wrap the next attempt's packets
        // for a session that no longer exists.
        self.relays.remove(&peer);
        // The published socket was that ESTABLISHMENT's: reporting it
        // again after a reconnect aims the STUN probe at a stale
        // address and can mint a false `udp_blocked`. The next
        // establishment re-supplies it via `set_peer_rtc_addr`.
        self.peer_rtc_addr.remove(&peer);
        self.peer_rtc_addrs.remove(&peer);
        // The chain certified this session's admission — "the session
        // is no longer provisional" — so with the session gone the
        // claim is gone: `is_enrolled` must not keep reporting a
        // state whose one diagnostic explains a call dying at §12
        // with the service's handler never having run. The
        // empty-table clause covers a chain this node cannot
        // attribute to a peer (one earned without
        // `begin_enrollment`).
        if self.enrolled_peer == Some(peer) || self.sessions.is_empty() {
            self.delegation_chain = None;
            self.enrolled_peer = None;
        }
        self.events.push(LeafEvent::Disconnected {
            peer_node: peer,
            reason: reason.into(),
        });
    }

    /// Tear down every session and fail every call still pending,
    /// because the node is closing. Returns how many calls failed.
    ///
    /// BUG_AUDIT_2026_11_14 LEAF-02: closing used to drop only the
    /// anchor's session. A call to a peer reached directly stayed
    /// pending, because its session outlived the close and the pump
    /// and the deadline sweep that could have settled it stopped with
    /// the node. Every pending call fails [`RpcError::SessionLost`]
    /// here (org-scoped ones [`RetireReason::SessionLost`]), a call
    /// registered before its session existed included, and then every
    /// session, provisional admission and in-flight handshake goes,
    /// each with one [`LeafEvent::Disconnected`]. The calls fail
    /// first so the count covers all of them: a session's own
    /// teardown would otherwise fail its calls uncounted. Nothing is
    /// re-issued.
    pub fn close_all_sessions(&mut self, reason: &str) -> usize {
        let unary = self.calls.fail_all(RpcError::SessionLost);
        let streaming = self.org_calls.fail_all(RetireReason::SessionLost);
        let serving = self.org_serves.fail_all(RetireReason::SessionLost);
        let mut peers: Vec<NodeId> = self.sessions.peers().collect();
        peers.extend(self.provisional.keys().copied());
        peers.extend(self.handshakes.keys().copied());
        peers.sort_unstable();
        peers.dedup();
        for peer in peers {
            self.drop_session(peer, reason);
        }
        self.pump_org_frames();
        unary + streaming + serving
    }

    /// Fail every in-flight call because this tab lost the identity.
    ///
    /// §8's disposition rule: the caller is told which generation
    /// owned the call and decides. Nothing is re-issued.
    pub fn fail_calls_on_leader_loss(&mut self, generation: u64) -> usize {
        let unary = self.calls.fail_all(RpcError::LeaderLost { generation });
        // Typed failures, no CANCELs: the transport is gone with the
        // identity (§4.3's handle-drop contract is for live handles on
        // live transports only).
        let streaming = self.org_calls.fail_all(RetireReason::LeaderLost);
        let serving = self.org_serves.fail_all(RetireReason::LeaderLost);
        self.pump_org_frames();
        unary + streaming + serving
    }

    /// Periodic work: expire call deadlines and stale reassemblies,
    /// and drive the wire's send-side recovery.
    ///
    /// Called on every inbound packet and from the wasm surface's
    /// timer. Returns how many calls timed out.
    ///
    /// **The retransmit timer has no thread.** A browser leaf has no
    /// runtime, so the reliability layer's RTO is swept here, the
    /// same way call deadlines are: each due descriptor is rebuilt
    /// with a fresh AEAD counter and queued, each stream whose
    /// retries are exhausted becomes a typed terminal failure and a
    /// RESET to the peer, and each gap this leaf is holding becomes
    /// a NACK.
    pub fn tick(&mut self, now: Instant) -> usize {
        let expired = self.calls.expire(now);
        for call in &expired {
            // Tell the server, so it is not left running work
            // nobody awaits.
            let frame = rpc_wire::encode_cancel_frame(
                self.identity.origin_hash(),
                call.call_id,
                call.route,
            );
            let _ = self.send_rpc_frame(call.peer, call.route, &frame);
        }
        self.rpc_arriving.sweep(now);
        self.sweep_reassemblies(now);
        self.sweep_provisional(now);
        self.sweep_handshakes(now);
        self.sweep_memberships(now);
        self.keep_sessions_alive(now);
        self.drive_reliability();
        // The org-scoped halves sweep their ABSOLUTE deadlines on the
        // wall clock (§4.5: a frozen tab's ticker stopping extends
        // nothing — the first sweep after wake retires everything
        // overdue with its deadline terminal), then pump their queued
        // frames. There is no automatic resume, ever.
        let now_unix_ns = clock::now_unix_nanos();
        self.org_calls.advance(now_unix_ns);
        self.org_serves.advance(now_unix_ns);
        self.pump_org_frames();
        self.tick_capability_parts(now);
        expired.len()
    }

    /// Send each session a heartbeat every [`KEEPALIVE_INTERVAL`].
    fn keep_sessions_alive(&mut self, now: Instant) {
        if now < self.next_keepalive {
            return;
        }
        self.next_keepalive = now + KEEPALIVE_INTERVAL;
        let peers: Vec<NodeId> = self.sessions.peers().collect();
        for peer in peers {
            if let Some(session) = self.sessions.get(peer) {
                let packet = session.wire().build_heartbeat();
                self.outbound.push_back(Outbound { peer, packet });
            }
        }
    }

    /// The parts path's clock reading: monotonic ms since this node
    /// started, and wall-clock ms.
    fn parts_now(&self, now: Instant) -> PartsNow {
        PartsNow {
            mono_ms: u64::try_from(now.saturating_duration_since(self.mono_epoch).as_millis())
                .unwrap_or(u64::MAX),
            unix_ms: clock::now_unix_nanos() / 1_000_000,
        }
    }

    /// Capability-parts housekeeping: expired partials and entries
    /// leave (rule 10), and the repair client asks the delivering peer
    /// for whatever a quiet stream is missing (rule 6).
    fn tick_capability_parts(&mut self, now: Instant) {
        self.flush_pending_parts();
        let at = self.parts_now(now);
        let mut changes = Vec::new();
        self.announcements.parts_mut().tick(at, &mut changes);
        self.push_parts_changes(changes);
        // A round asks each peer for no more parts than its verification
        // bucket can take when they arrive (slice 8).
        let buckets = &self.part_verify_budget;
        let room = |peer: NodeId| {
            buckets
                .get(&peer)
                .map_or(PART_VERIFY_BUDGET_PER_SEC, |b| b.available(at.mono_ms))
                as usize
        };
        let wants = self.announcements.parts_mut().due_wants(at.mono_ms, room);
        for (peer, want) in wants {
            let Ok(message) = RepairMessage::Want(want).encode() else {
                continue;
            };
            let _ = self.send_subprotocol(
                peer,
                u64::from(SUBPROTOCOL_CAPABILITY_REPAIR),
                SUBPROTOCOL_CAPABILITY_REPAIR,
                0,
                &message,
                false,
            );
        }
    }

    fn push_parts_changes(&mut self, changes: Vec<PartsChange>) {
        for change in changes {
            self.events.push(match change {
                PartsChange::Entry {
                    origin,
                    kind,
                    id,
                    change,
                } => LeafEvent::CapabilityEntry {
                    node_id: origin,
                    kind: cap_parts::kind_name(kind),
                    id,
                    change,
                },
                PartsChange::Completeness {
                    origin,
                    complete,
                    era,
                    revision,
                } => LeafEvent::CapabilityCompleteness {
                    node_id: origin,
                    complete,
                    era,
                    revision,
                },
            });
        }
    }

    /// Reap pending handshakes past their deadline, and the
    /// superseded classifiers with them.
    ///
    /// The bounded backstop for [`Self::release_handshake`]: a
    /// pending that ends only on a message a dead peer will never
    /// send must not wedge that peer's every future handshake.
    fn sweep_handshakes(&mut self, now: Instant) {
        self.handshakes.retain(|_, h| !h.deadline.expired_at(now));
    }

    /// Reap membership requests the anchor never answered.
    fn sweep_memberships(&mut self, now: Instant) {
        self.pending_memberships
            .retain(|_, m| !m.deadline.expired_at(now));
    }

    /// Tell each session whether its carrier repairs its own losses all the
    /// way to the peer: whether the transport's channel to that peer
    /// `is_reliable`, and no relay sends the packets on. A resend then waits
    /// for seconds instead of a round trip
    /// ([`net_wire::session::NetSession::set_reliable_carrier`]).
    pub fn note_carriers(&self, is_reliable: impl Fn(NodeId) -> bool) {
        for peer in self.sessions.peers() {
            if let Some(session) = self.sessions.get(peer) {
                session
                    .wire()
                    .set_reliable_carrier(self.peer_relay(peer).is_none() && is_reliable(peer));
            }
        }
    }

    /// One sweep of the wire's send-side recovery across every
    /// session: retransmits, exhaustion, and the NACKs this leaf
    /// owes for gaps it is holding.
    fn drive_reliability(&mut self) {
        let peers: Vec<NodeId> = self.sessions.peers().collect();
        for peer in peers {
            let Some(session) = self.sessions.get(peer) else {
                continue;
            };
            let mut queued: Vec<Bytes> = session.due_retransmits();
            let failed = session.wire().take_failed_stream_ids();
            let nacks = session.gap_nacks();
            let incarnation = session.incarnation();
            // One terminal per stream, by the `send_failed` latch —
            // exactly the rule `end_receive_half` states for the
            // receive half ("the consumer is told once"). The wire's
            // give-up flag is take-and-clear and re-set by EVERY
            // later give-up pass, and a stream whose descriptors are
            // born over a span wider than one sweep cadence splits
            // its retry ladder: one wave exhausts and the next wave
            // runs a sweep behind it for its whole life, so the wire
            // gives up on the ONE stream in two passes. Without the
            // latch each later wave was a second `StreamFailed`, a
            // second `StreamReset` at a peer that had already reset
            // — and may have reopened — the id, a second
            // `DropReason::StreamFailed` count, and a second
            // `retire_stream_stamps` against stamps the terminal
            // already gave back. The first flag IS the terminal; a
            // later one is a straggler of the same death.
            let failed: Vec<u64> = failed
                .into_iter()
                .filter(|stream_id| self.send_failed.insert((incarnation, *stream_id)))
                .collect();
            let origin = self.identity.origin_hash();
            for stream_id in &failed {
                session.wire().begin_stream_reset(*stream_id);
            }
            // The first copy of a reset, and repeats until the peer
            // acknowledges it: it is sent because the link is down.
            let resets = session.wire().take_due_resets().into_iter();
            let acks = session.wire().take_reset_acks().into_iter();
            let control = resets
                .map(|reset| (SUBPROTOCOL_STREAM_RESET, reset.encode()))
                .chain(acks.map(|ack| (SUBPROTOCOL_STREAM_RESET_ACK, ack.encode())));
            for (subprotocol, event) in control {
                if let Ok(packets) = session.build_packets(
                    net_wire::session::CONTROL_STREAM_ID,
                    subprotocol,
                    0,
                    origin,
                    false,
                    &event,
                ) {
                    queued.extend(packets);
                }
            }
            for nack in &nacks {
                if let Ok(packets) = session.build_packets(
                    net_wire::session::CONTROL_STREAM_ID,
                    SUBPROTOCOL_STREAM_NACK,
                    0,
                    origin,
                    false,
                    &nack.encode(),
                ) {
                    queued.extend(packets);
                }
            }
            for packet in queued {
                self.counters.packet_out();
                self.outbound.push_back(Outbound { peer, packet });
            }
            for stream_id in failed {
                // Terminal, not merely reported: the RESET queued
                // above tells the peer to reset its receive cursor
                // for this id, and `next_tx_seq` does not rewind to
                // match it.
                //
                // Terminal also means the reservation ends. The wire
                // dropped this stream's descriptors when its retries
                // ran out, so nothing of its can be rebuilt — but its
                // header stamps were only released by a cumulative
                // ack or by destroying the session, and a stream that
                // ended this way will never be acked. The slots sat
                // occupied by an owner that owned nothing, and the
                // session's stamp budget is shared, so enough ended
                // streams permanently refused fresh ones with
                // `ReliableWindowFull` — exactly the recovery that
                // error tells the caller to attempt. Retiring by the
                // exact owner keeps the cap intact and evicts nothing
                // live. (`failed` is already the fresh-terminals
                // list, latched above: one retire, one report.)
                session.retire_stream_stamps(stream_id);
                self.counters.drop_for(DropReason::StreamFailed);
                self.events.push(LeafEvent::StreamFailed {
                    peer_node: peer,
                    stream_id,
                    reason: StreamFailure::RetransmitsExhausted,
                });
            }
        }
    }

    /// Take everything queued for the transport, addressed.
    ///
    /// Addressing is applied here and nowhere else: every packet the
    /// node enqueues names the peer it is *for*, and a peer reached
    /// through a relay needs a routing envelope and the relay's
    /// transport instead (see [`Self::route_outbound`]). One place,
    /// so a send path added later cannot forget. A leaf with no
    /// relays — every leaf that talks only to its anchor — takes the
    /// original path, allocation for allocation.
    pub fn take_outbound(&mut self) -> Vec<Outbound> {
        if self.relays.is_empty() {
            return self.outbound.drain(..).collect();
        }
        let queued: Vec<Outbound> = self.outbound.drain(..).collect();
        queued
            .into_iter()
            .map(|out| self.route_outbound(out.peer, out.packet))
            .collect()
    }

    /// Take everything queued for the application.
    pub fn drain_events(&mut self) -> Vec<LeafEvent> {
        core::mem::take(&mut self.events)
    }

    // ───────────────────────────── outbound ─────────────────────────

    /// Queue one payload on the event plane.
    fn send_event_plane(
        &mut self,
        peer: NodeId,
        stream_id: u64,
        channel_hash: u16,
        payload: &[u8],
        reliable: bool,
    ) -> Result<()> {
        self.send_subprotocol(
            peer,
            stream_id,
            SUBPROTOCOL_EVENT_PLANE,
            channel_hash,
            payload,
            reliable,
        )
    }

    /// Queue one payload under `subprotocol_id`.
    ///
    /// **The shared terminal fence.** `drive_reliability` marks a
    /// stream's send half `send_failed` when its retransmits are
    /// exhausted, queues a RESET, and does not rewind `next_tx_seq`
    /// to meet the peer's reset receive cursor — so anything queued
    /// afterwards lands on a sequence space the peer has abandoned.
    /// The handle API refused that ([`Self::open_stream`],
    /// `check_handle`), but every producer that does not go through a
    /// handle — [`Self::publish`], [`Self::subscribe`], request
    /// emission, the event plane — arrived here and built anyway.
    /// Terminal disposition belongs to the path they all share.
    ///
    /// Stream-control subprotocols are exempt, and must be: the RESET
    /// that tells the peer about the failure, and the acks, grants and
    /// NACKs the credit loop runs on, are the feedback this refusal is
    /// reporting. Refusing them would refuse the message that carries
    /// the news. Same exemption, same reason, as the receive half's
    /// `recv_failed` gate.
    fn send_subprotocol(
        &mut self,
        peer: NodeId,
        stream_id: u64,
        subprotocol_id: u16,
        channel_hash: u16,
        payload: &[u8],
        reliable: bool,
    ) -> Result<()> {
        self.send_subprotocol_carried(
            peer,
            stream_id,
            subprotocol_id,
            channel_hash,
            payload,
            reliable,
            false,
        )
    }

    /// [`Self::send_subprotocol`], optionally on the lossy carrier.
    #[allow(clippy::too_many_arguments)]
    fn send_subprotocol_carried(
        &mut self,
        peer: NodeId,
        stream_id: u64,
        subprotocol_id: u16,
        channel_hash: u16,
        payload: &[u8],
        reliable: bool,
        lossy: bool,
    ) -> Result<()> {
        let origin_hash = self.identity.origin_hash();
        let session = self
            .sessions
            .get(peer)
            .ok_or_else(|| LeafError::Session(format!("no session with {peer:#x}")))?;
        let incarnation = session.incarnation();
        if !crate::session::is_stream_control(subprotocol_id)
            && self.send_failed.contains(&(incarnation, stream_id))
        {
            return Err(LeafError::Session(format!(
                "stream {stream_id:#x} on the session with {peer:#x} failed terminally \
                 (incarnation {incarnation}); reconnect or use another stream id"
            )));
        }
        let packets = session.build_packets_carried(
            stream_id,
            subprotocol_id,
            channel_hash,
            origin_hash,
            reliable,
            lossy,
            payload,
        )?;
        let fragmented = packets.len() > 1;
        for packet in packets {
            self.counters.packet_out();
            if fragmented {
                self.counters.fragment_out();
            }
            self.outbound.push_back(Outbound { peer, packet });
        }
        Ok(())
    }

    /// Subscribe to `channel` on `peer`, through the production
    /// `0x0A00` encoder.
    ///
    /// Returns the nonce the Ack will echo.
    pub fn subscribe(&mut self, peer: NodeId, channel: &str) -> Result<u64> {
        let requested = channel;
        let channel = Channel::new(requested)?;
        // **A reply carrier is the nRPC plane's reservation**, and
        // registration is where that is settled in BOTH directions:
        // an application subscribe on an id the reply plane already
        // owns would claim traffic the receive path dispatches as
        // replies (`rpc_reply_carriers`), and its own payloads would
        // come back `Dropped { UnknownCall }`. Exactly
        // [`Self::open_stream`]'s fence, for the channel plane.
        if self
            .rpc_reply_carriers
            .contains(&(peer, channel.publish_stream_id()))
        {
            return Err(LeafError::Session(format!(
                "channel {requested:?} on the session with {peer:#x} is reserved by this \
                 leaf's nRPC reply plane (its id is a reply carrier this leaf subscribed to \
                 for its own calls, so frames there are dispatched as replies and application \
                 payloads would be refused as UnknownCall); use another channel name"
            )));
        }
        let nonce = self.next_nonce;
        self.next_nonce = self.next_nonce.wrapping_add(1);
        let payload = channel.subscribe_payload(nonce);
        self.send_subprotocol(
            peer,
            channel.publish_stream_id(),
            SUBPROTOCOL_MEMBERSHIP,
            channel.wire_hash(),
            &payload,
            true,
        )?;
        // Registered only after the frame is queued: an id this
        // leaf failed to subscribe to is not a channel it knows.
        self.stream_kinds
            .insert((peer, channel.publish_stream_id()), StreamKind::Channel);
        // The registration is THIS request's claim (see
        // `LeafNode::channel_claims`): a later registration replaces
        // the stamp, so a refusal rolls back only a stamp that is
        // still its own.
        self.channel_claims
            .insert((peer, channel.publish_stream_id()), nonce);
        self.note_membership(peer, nonce, &channel, MembershipKind::Subscribe);
        Ok(nonce)
    }

    /// Release membership of `channel` on `peer`, through the same
    /// production `0x0A00` encoder [`Self::subscribe`] uses.
    ///
    /// Returns the nonce the Ack will echo.
    ///
    /// The channel's stream id is **deregistered**, and that is the
    /// point of the operation rather than tidiness: `stream_kinds` is
    /// what the receive path classifies on, so a frame that arrives
    /// after this leaf gave up the channel is no longer claimed as
    /// channel traffic. Leaving the registration behind would make an
    /// unsubscribed channel keep dispatching to a consumer that asked
    /// to stop.
    ///
    /// Only a `Channel` registration is removed. An id the nRPC reply
    /// plane owns is a different plane's reservation, and unsubscribing
    /// an application channel must not strand a reply carrier that
    /// happens to hash to the same id.
    pub fn unsubscribe(&mut self, peer: NodeId, channel: &str) -> Result<u64> {
        let requested = channel;
        let channel = Channel::new(requested)?;
        // **The nRPC plane's membership is not this call's to
        // release.** An id that is a live reply carrier is a
        // different plane's reservation: the wire Unsubscribe would
        // destroy the anchor's roster entry while
        // `reply_subscriptions` still reports the channel subscribed,
        // `ensure_reply_subscription` then answers `Ok(false)`
        // forever and never re-subscribes, and every later call to
        // that service runs its handler at the anchor and strands its
        // reply to a bare deadline. Refused before ANY frame is
        // queued — the wire release and the local deregistration are
        // one disposition, and the doc above is now enforced rather
        // than claimed.
        if self
            .rpc_reply_carriers
            .contains(&(peer, channel.publish_stream_id()))
        {
            return Err(LeafError::Session(format!(
                "channel {requested:?} on the session with {peer:#x} is reserved by this \
                 leaf's nRPC reply plane (it is a reply carrier this leaf subscribed to for \
                 its own calls, and releasing it would strand those replies); wait for the \
                 calls to end or use another channel name"
            )));
        }
        let nonce = self.next_nonce;
        self.next_nonce = self.next_nonce.wrapping_add(1);
        let payload = channel.unsubscribe_payload(nonce);
        self.send_subprotocol(
            peer,
            channel.publish_stream_id(),
            SUBPROTOCOL_MEMBERSHIP,
            channel.wire_hash(),
            &payload,
            true,
        )?;
        // Deregistered only after the frame is queued: a release this
        // leaf could not send is not one the anchor knows about, and
        // dropping the classification first would blind the consumer
        // to traffic it is still subscribed to.
        let key = (peer, channel.publish_stream_id());
        if self.stream_kinds.get(&key) == Some(&StreamKind::Channel) {
            self.stream_kinds.remove(&key);
        }
        // The claim goes with the registration it named.
        self.channel_claims.remove(&key);
        self.note_membership(peer, nonce, &channel, MembershipKind::Unsubscribe);
        Ok(nonce)
    }

    /// Publish `payload` on `channel` to `peer`.
    ///
    /// The stream id and the header's channel hint are the ones
    /// `MeshNode::try_publish_to_peer` derives, so the receiver's
    /// per-channel dispatcher sees the frame.
    pub fn publish(&mut self, peer: NodeId, channel: &str, payload: &[u8]) -> Result<()> {
        let requested = channel;
        let channel = Channel::new(requested)?;
        // The same reply-carrier fence as [`Self::subscribe`] — a
        // publish also registers the id as the application's channel.
        if self
            .rpc_reply_carriers
            .contains(&(peer, channel.publish_stream_id()))
        {
            return Err(LeafError::Session(format!(
                "channel {requested:?} on the session with {peer:#x} is reserved by this \
                 leaf's nRPC reply plane (its id is a reply carrier this leaf subscribed to \
                 for its own calls, so frames there are dispatched as replies and application \
                 payloads would be refused as UnknownCall); use another channel name"
            )));
        }
        self.send_event_plane(
            peer,
            channel.publish_stream_id(),
            channel.wire_hash(),
            payload,
            true,
        )?;
        self.stream_kinds
            .insert((peer, channel.publish_stream_id()), StreamKind::Channel);
        // A publish re-registers the id without a membership request:
        // the new registration is nobody's claim, so any earlier
        // request's refusal must not reach it.
        self.channel_claims
            .remove(&(peer, channel.publish_stream_id()));
        Ok(())
    }

    /// Record what a membership nonce asked for, so its Ack can be
    /// correlated — and, on a refusal, the claim taken back.
    fn note_membership(
        &mut self,
        peer: NodeId,
        nonce: u64,
        channel: &Channel,
        kind: MembershipKind,
    ) {
        self.pending_memberships.insert(
            nonce,
            PendingMembership {
                peer,
                kind,
                stream_id: channel.publish_stream_id(),
                canonical: channel.canonical(),
                deadline: clock::Deadline::in_ms(MEMBERSHIP_ACK_DEADLINE_MS),
            },
        );
    }

    /// Open an application stream.
    ///
    /// `stream_id` and `channel_hash` override the derivation when
    /// the caller must match a specific publish contract — which is
    /// how a stream's payload reaches a native node's real handler
    /// rather than only moving a counter.
    ///
    /// The returned handle is **scoped to the session that is
    /// current now**: it carries that session's incarnation, and
    /// [`Self::stream_send`] refuses it once the peer's session has
    /// been replaced. An unfenced id-addressed send is a different
    /// operation and is not what this returns.
    ///
    /// Refuses an id whose send half already failed terminally on
    /// this session — its sequence space cannot rewind to meet the
    /// peer's reset receive cursor, so a handle for it would be a
    /// handle onto a stream that cannot deliver.
    ///
    /// **Refuses an id the nRPC plane already owns on this peer.**
    /// A reply carrier is a reservation, and the receive path
    /// resolves a frame's plane by that reservation before it looks
    /// at any byte of the payload — so an application stream
    /// admitted on a reserved id was admitted onto a carrier it
    /// could never be delivered on. Its first ordinary payload came
    /// back `Dropped { UnknownCall }`, which is the RPC plane
    /// correctly refusing a frame that is not a reply, on a stream
    /// the caller had been told it owned. Contradictory owners are
    /// therefore resolved **here**, at registration, where the
    /// caller can still pick another id, rather than silently at
    /// dispatch where it cannot. The conflict names the owning
    /// plane and the recovery.
    pub fn open_stream(
        &mut self,
        peer: NodeId,
        label: &str,
        reliability: Reliability,
        stream_id: Option<u64>,
        channel_hash: Option<u16>,
    ) -> Result<StreamHandle> {
        self.open_stream_carried(peer, label, reliability, stream_id, channel_hash, false)
    }

    /// [`Self::open_stream`], choosing whether the stream's packets ride
    /// the lossy, unordered carrier (`lossy`, fire-and-forget only).
    pub fn open_stream_carried(
        &mut self,
        peer: NodeId,
        label: &str,
        reliability: Reliability,
        stream_id: Option<u64>,
        channel_hash: Option<u16>,
        lossy: bool,
    ) -> Result<StreamHandle> {
        if lossy && reliability.is_reliable() {
            return Err(LeafError::Session(
                "a lossy stream is fire-and-forget: a reliable stream cannot ride the lossy carrier"
                    .into(),
            ));
        }
        let Some(incarnation) = self.sessions.get(peer).map(|s| s.incarnation()) else {
            return Err(LeafError::Session(format!("no session with {peer:#x}")));
        };
        let stream_id = stream_id.unwrap_or_else(|| stream_id_from_label(label));
        if self.send_failed.contains(&(incarnation, stream_id)) {
            return Err(LeafError::Session(format!(
                "stream {stream_id:#x} on the session with {peer:#x} failed terminally \
                 (incarnation {incarnation}); reconnect or use another stream id"
            )));
        }
        // The nRPC reply plane's reservation. Checked before the
        // stream registry is written, so a refused open leaves no
        // classification behind and the carrier keeps exactly one
        // owner.
        if self.rpc_reply_carriers.contains(&(peer, stream_id)) {
            return Err(LeafError::Session(format!(
                "stream {stream_id:#x} on the session with {peer:#x} is reserved by this \
                 leaf's nRPC reply plane (it is a reply carrier this leaf subscribed to for \
                 its own calls, so a frame arriving there is dispatched as a reply and an \
                 application payload would be refused as UnknownCall); use another stream id"
            )));
        }
        // The registry is what the receive path classifies on: an
        // id this leaf opened as a stream is a stream, whatever
        // bits its hash happens to carry. The overwrite is no
        // membership request's claim either, so a stale refusal
        // cannot reach it.
        self.stream_kinds
            .insert((peer, stream_id), StreamKind::Stream);
        self.channel_claims.remove(&(peer, stream_id));
        // The cursor a previous `close_stream` left in place is
        // deliberately still there, at the peer's next sequence, so
        // this consumer resumes where the peer actually is instead
        // of waiting for a sequence zero the peer sent long ago.
        Ok(StreamHandle {
            peer,
            incarnation,
            stream_id,
            channel_hash: channel_hash.unwrap_or(0),
            reliability,
            lossy,
        })
    }

    /// Send on an open stream.
    ///
    /// Refuses a handle opened on a session that has since been
    /// replaced, and a stream whose send half failed terminally.
    /// Both refusals are typed and nothing is queued — the caller
    /// holding a stale value learns it now rather than having its
    /// bytes land on the successor's stream.
    pub fn stream_send(&mut self, handle: StreamHandle, payload: &[u8]) -> Result<()> {
        self.check_handle(handle)?;
        if handle.lossy {
            return self.send_subprotocol_carried(
                handle.peer,
                handle.stream_id,
                SUBPROTOCOL_EVENT_PLANE,
                handle.channel_hash,
                payload,
                false,
                true,
            );
        }
        self.send_event_plane(
            handle.peer,
            handle.stream_id,
            handle.channel_hash,
            payload,
            handle.reliability.is_reliable(),
        )
    }

    /// Close an open stream: drop its stream registration.
    ///
    /// **Close ends this consumer, not the peer's traffic.** Close
    /// is local — nothing goes on the wire, one DataChannel carries
    /// every stream, and the peer's half is its own to close — so
    /// the peer may go on sending on the id. The stream's own
    /// consumers are detached by whoever holds them (the wasm
    /// `LeafStream::close` removes its listeners before it calls
    /// this), and later arrivals are delivered exactly as for a
    /// stream this leaf never opened: classified by the id's
    /// derivation and handed to node-wide listeners. Before 0.45.1
    /// they were dropped (counted [`DropReason::StreamClosed`])
    /// until a reopen, which made closing a stream worse than never
    /// opening it: the netcode host closes a timed-out player's
    /// stream, on the label that player sends on, and then never
    /// heard the player again, so it could never re-admit it.
    ///
    /// **The receive cursor stays**, for the rest of this stream's
    /// lifetime within the session: the peer's transmit sequence
    /// for the id keeps counting up and the wire's receive state
    /// keeps acknowledging it. Deleting the cursor here made
    /// [`Self::open_stream`] on the same id build a fresh one
    /// waiting for sequence zero while the peer sent sequence one:
    /// the record was accepted and acknowledged on the wire and
    /// then held against a gap nothing could ever fill, so a
    /// successful close/reopen silently stranded every later
    /// payload with no loss and no event. Keeping it means a reopen
    /// resumes at the peer's next sequence.
    ///
    /// The send half is untouched: the same id stays sendable, and
    /// the caller's own transmit sequence is not rewound either.
    ///
    /// Fenced exactly like [`Self::stream_send`], and for the same
    /// reason — a stale handle must not retire the successor's
    /// stream state.
    pub fn close_stream(&mut self, handle: StreamHandle) -> Result<()> {
        self.check_handle(handle)?;
        self.stream_kinds.remove(&(handle.peer, handle.stream_id));
        self.channel_claims.remove(&(handle.peer, handle.stream_id));
        Ok(())
    }

    /// The fence both handle-addressed operations share.
    ///
    /// A `StreamHandle` is a value the caller keeps. Replacement
    /// retires the predecessor's tables, but it cannot reach a
    /// value already handed out, so the check belongs where the
    /// handle is *used*: the incarnation it was opened on must
    /// still be the peer's current session.
    fn check_handle(&self, handle: StreamHandle) -> Result<()> {
        let current = self
            .sessions
            .get(handle.peer)
            .map(|s| s.incarnation())
            .ok_or_else(|| LeafError::Session(format!("no session with {:#x}", handle.peer)))?;
        if current != handle.incarnation {
            return Err(LeafError::Session(format!(
                "stale stream handle: opened on incarnation {} of the session with {:#x}, \
                 which now holds incarnation {current}; reopen the stream",
                handle.incarnation, handle.peer
            )));
        }
        if self.send_failed.contains(&(current, handle.stream_id)) {
            return Err(LeafError::Session(format!(
                "stream {:#x} failed terminally on this session (incarnation {current})",
                handle.stream_id
            )));
        }
        Ok(())
    }

    /// Make an nRPC call. The future resolves to the reply body or a
    /// typed failure.
    ///
    /// Registers the call **before** the request goes out, so a
    /// reply that arrives while this function is still returning
    /// cannot find an empty table.
    pub fn call(
        &mut self,
        peer: NodeId,
        service: &str,
        payload: &[u8],
        timeout_ms: Option<u64>,
    ) -> Result<CallResult> {
        let request = request_channel(service)?;
        let request = Channel::from_name(request);
        // The route discriminator is the CANONICAL u64 hash of the
        // channel the frame rides, not the u16 bucket.
        let route = request.canonical();

        // **Subscribe to the reply channel before the REQUEST goes
        // out.** An anchor forwards an nRPC RESPONSE only to
        // subscribers of `<service>.replies.<origin>`, so without
        // this the handler runs, the reply is published, nothing
        // routes it here, and the caller sees `rpc: the call's
        // deadline elapsed` — indistinguishable from a service that
        // never answered. Once per (peer, service): the membership
        // frame is reliable and ordered ahead of the REQUEST on the
        // same channel, and re-sending it per call would be traffic
        // §2's admission should refuse.
        self.ensure_reply_subscription(peer, service)?;

        // The triple a reply must present. The incarnation is read
        // now, so a session replaced while the call is in flight
        // retires it rather than letting the successor's traffic
        // answer it.
        let incarnation = self
            .sessions
            .get(peer)
            .ok_or_else(|| LeafError::Session(format!("no session with {peer:#x}")))?
            .incarnation();
        let reply_route =
            Channel::from_name(reply_channel(service, self.identity.origin_hash())?).canonical();
        // The channel the reply must ride, as a stream id: the same
        // derivation the publisher uses for that channel name, so
        // the expected carrier is computed from the reply channel
        // this leaf subscribed to and never taken from the frame.
        let carrier_stream_id = route_stream_id(reply_route);

        let timeout_ms = timeout_ms.unwrap_or(DEFAULT_CALL_TIMEOUT_MS);
        let (call_id, receiver) = self
            .calls
            .register(
                CallOwner {
                    peer,
                    incarnation,
                    reply_route,
                    carrier_stream_id,
                },
                route,
                timeout_ms,
            )
            .map_err(LeafError::Rpc)?;

        let deadline_ns =
            clock::now_unix_nanos().saturating_add(timeout_ms.saturating_mul(1_000_000));
        let frame = match rpc_wire::encode_request_frame(
            self.identity.origin_hash(),
            call_id,
            route,
            &RpcRequestPayload::unary(service, deadline_ns, Bytes::copy_from_slice(payload)),
        ) {
            Ok(frame) => frame,
            Err(e) => {
                // The REQUEST never left the leaf. Release the slot
                // exactly as the send-failure arm below does — the
                // asymmetry leaked one registration (and one of
                // `MAX_IN_FLIGHT_CALLS`' 256 slots) per refused body
                // until its deadline, `Backpressure`-refusing every
                // later call behind one oversized one.
                self.calls.take(call_id);
                return Err(e);
            }
        };
        if let Err(e) = self.send_rpc_frame(peer, route, &frame) {
            // The call never reached the wire. Fail it now rather
            // than let it time out — and never retry it.
            self.calls.take(call_id);
            return Err(e);
        }
        Ok(receiver)
    }

    /// Subscribe to `service`'s reply channel on `peer`, unless this
    /// leaf already has.
    ///
    /// Idempotent per `(peer, service)`. Returns whether a
    /// membership frame was queued, so a test can assert the
    /// cadence rather than infer it from packet counts.
    ///
    /// **The other half of the reservation.** A carrier has exactly
    /// one owner, and registration is where that is settled — so
    /// this refuses a reply carrier the application already holds
    /// an open stream on, exactly as [`Self::open_stream`] refuses
    /// an id the RPC plane already reserved. Without it the
    /// conflict merely changed order: open the stream first, call
    /// afterwards, and the RPC plane would take a carrier whose
    /// application owner had been admitted and was already
    /// receiving on it — that owner's next payload becoming
    /// `Dropped { UnknownCall }` with no refusal anywhere.
    /// Refusing before the membership frame is queued means a
    /// refused call leaves no reservation and no subscription
    /// behind.
    pub fn ensure_reply_subscription(&mut self, peer: NodeId, service: &str) -> Result<bool> {
        let reply = reply_channel(service, self.identity.origin_hash())?;
        let key = (peer, net_wire::channel::name::channel_hash(reply.as_str()));
        if self.reply_subscriptions.contains(&key) {
            return Ok(false);
        }
        // The application's registration. Nothing has been queued
        // and nothing recorded yet, so this is a refusal before
        // success rather than a rollback.
        let carrier = route_stream_id(key.1);
        match self.stream_kinds.get(&(peer, carrier)) {
            Some(StreamKind::Stream) => {
                return Err(LeafError::Session(format!(
                    "the reply carrier for {service:?} on the session with {peer:#x} is stream \
                     {carrier:#x}, which this leaf already opened as an application stream; \
                     close that stream or call a service whose reply channel does not collide"
                )));
            }
            Some(StreamKind::Channel) => {
                return Err(LeafError::Session(format!(
                    "the reply carrier for {service:?} on the session with {peer:#x} is \
                     channel stream {carrier:#x}, which this leaf already subscribed to or \
                     published on as an application channel; unsubscribe that channel or call \
                     a service whose reply channel does not collide"
                )));
            }
            None => {}
        }
        self.subscribe(peer, reply.as_str())?;
        // Recorded only after the frame is queued: a refused
        // subscribe must not mark the channel as subscribed, or
        // every later call on it strands its reply silently.
        self.reply_subscriptions.insert(key);
        // The same fact, in the form the receive path classifies
        // on: from here the RPC plane OWNS this carrier, so a frame
        // arriving on it is RPC-plane traffic and a frame arriving
        // anywhere else is not. `key.1` is the reply channel's
        // canonical hash, and `route_stream_id` is the derivation
        // both its publisher and `call`'s
        // `CallOwner::carrier_stream_id` use.
        self.rpc_reply_carriers.insert((peer, carrier));
        Ok(true)
    }

    /// The reply channel this leaf must be subscribed to before a
    /// call to `service` can be answered.
    pub fn reply_channel_for(&self, service: &str) -> Result<String> {
        reply_channel(service, self.identity.origin_hash()).map(|c| c.as_str().to_string())
    }

    /// The TOFU-pinned entity of `peer`, from the verified announcement
    /// this leaf holds (signature and R1 node-id binding verified at
    /// ingest) — the AEAD-authenticated attribution fact the org paths
    /// key on, never a wire claim.
    pub fn peer_entity_id(&self, peer: NodeId) -> Option<EntityId> {
        let announcement = self.announcements.get(peer)?;
        let bytes = unhex(&announcement.entity_id).ok()?;
        let array: [u8; 32] = bytes.as_slice().try_into().ok()?;
        Some(EntityId::from_bytes(array))
    }

    /// The receiving session's full Noise handshake hash — the §1.3
    /// session binding a streaming proof signs (the core's
    /// `MeshNode::peer_session_binding` seam). `None` for a hand-built
    /// session, which can never admit a protected stream.
    pub fn peer_session_binding(&self, peer: NodeId) -> Option<[u8; 32]> {
        self.sessions.get(peer).map(|s| *s.handshake_hash())
    }

    /// Send one nRPC frame on `route`'s stream, or queue it to go as the
    /// stream's window allows: a frame too large to go at once, and any frame
    /// behind one.
    fn send_rpc_frame(&mut self, peer: NodeId, route: u64, frame: &[u8]) -> Result<()> {
        let stream_id = route_stream_id(route);
        if let Some(meta) = EventMeta::from_bytes(frame) {
            if meta.dispatch == rpc_wire::DISPATCH_RPC_CANCEL {
                self.rpc_outgoing.drop_call(peer, stream_id, meta.seq_or_ts);
            }
        }
        if frame.len() <= MAX_FRAGMENTED_PAYLOAD && !self.rpc_outgoing.is_waiting(peer, stream_id) {
            return self.send_event_plane(peer, stream_id, route as u16, frame, true);
        }
        if !self.sessions.get(peer).is_some() {
            return Err(LeafError::Session(format!("no session with {peer:#x}")));
        }
        self.rpc_outgoing
            .push(peer, stream_id, frame)
            .map_err(|e| LeafError::Wire(e.to_string()))?;
        self.flush_rpc_frames();
        Ok(())
    }

    /// [`Self::send_rpc_frame`] for a frame of a stream call, which nobody
    /// would send again: one that meets a full window waits as well.
    fn send_rpc_frame_later(&mut self, peer: NodeId, route: u64, frame: &[u8]) {
        if let Err(LeafError::Backpressure { .. } | LeafError::ReliableWindowFull { .. }) =
            self.send_rpc_frame(peer, route, frame)
        {
            let _ = self.rpc_outgoing.push(peer, route_stream_id(route), frame);
        }
    }

    /// Send the nRPC frames that were waiting, as far as the windows allow.
    fn flush_rpc_frames(&mut self) {
        for (peer, stream_id) in self.rpc_outgoing.streams() {
            while let Some(frame) = self.rpc_outgoing.front(peer, stream_id) {
                let Some(route) = rpc_wire::decode_route(&frame) else {
                    self.rpc_outgoing.pop(peer, stream_id);
                    continue;
                };
                match self.send_event_plane(peer, stream_id, route as u16, &frame, true) {
                    Ok(()) => self.rpc_outgoing.pop(peer, stream_id),
                    Err(LeafError::Backpressure { .. } | LeafError::ReliableWindowFull { .. }) => {
                        break
                    }
                    // The stream or its session is gone, and its calls with it.
                    Err(_) => self.rpc_outgoing.drop_stream(peer, stream_id),
                }
            }
        }
    }

    /// Put an nRPC frame that arrives in fragments together. Returns the frame
    /// to dispatch: `payload` itself if it is not a fragment, or the whole
    /// frame with its last one, and when its first one came. `None` while more
    /// is to come.
    ///
    /// A frame that cannot be completed ends its call: this leaf's own as if
    /// refused by the peer, and one it serves with a refusal sent to the
    /// caller.
    fn assemble_rpc_frame(
        &mut self,
        peer: NodeId,
        incarnation: u64,
        stream_id: u64,
        replies: bool,
        payload: Bytes,
    ) -> Option<(Bytes, Option<Instant>)> {
        let Some(meta) = EventMeta::from_bytes(&payload) else {
            return Some((payload, None));
        };
        let key = (incarnation, stream_id, meta.seq_or_ts);
        if meta.dispatch == rpc_wire::DISPATCH_RPC_CANCEL {
            self.rpc_arriving.drop_call(key);
        }
        if meta.dispatch != net_wire::rpc_fragment::DISPATCH_RPC_FRAGMENT {
            return Some((payload, None));
        }
        let route = rpc_wire::decode_route(&payload).filter(|r| route_stream_id(*r) == stream_id);
        let known = route.is_some_and(|reply_route| {
            let presented = CallOwner {
                peer,
                incarnation,
                reply_route,
                carrier_stream_id: stream_id,
            };
            !replies
                || self.calls.owns(presented, meta.seq_or_ts)
                || self.org_calls.owns(presented, meta.seq_or_ts)
        });
        let Some(route) = route.filter(|_| known) else {
            self.rpc_arriving.drop_call(key);
            self.drop_counted(DropReason::UnknownCall);
            return None;
        };
        let busy = match self
            .rpc_arriving
            .accept(peer, key, replies, &payload, clock::now())
        {
            Arrival::Wait => return None,
            Arrival::Head(head, began) => {
                let call = (stream_id, meta.seq_or_ts);
                if !self.may_send_body(peer, incarnation, call, &head, began) {
                    self.rpc_arriving.drop_call(key);
                    self.pump_org_frames();
                }
                return None;
            }
            Arrival::Whole(frame, began) => return Some((frame, Some(began))),
            Arrival::Refused { busy } => busy,
        };
        let refusal = RpcResponsePayload {
            status: if busy {
                RpcStatus::Backpressure
            } else {
                RpcStatus::Internal
            },
            headers: Vec::new(),
            body: Bytes::from_static(if busy {
                b"too many large nRPC frames are arriving"
            } else {
                b"part of a large nRPC frame is missing"
            }),
        };
        if replies {
            return rpc_wire::encode_response_frame(
                meta.origin_hash,
                meta.seq_or_ts,
                route,
                &refusal,
            )
            .ok()
            .map(|frame| (Bytes::from(frame), None));
        }
        let caller = self.peer_entity_id(peer)?;
        let service = self.served_carriers.get(&(peer, stream_id))?.clone();
        let reply = reply_channel(&service, caller.origin_hash()).ok()?;
        let reply_route = Channel::from_name(reply).canonical();
        let frame = rpc_wire::encode_response_frame(
            self.identity.origin_hash(),
            meta.seq_or_ts,
            reply_route,
            &refusal,
        )
        .ok()?;
        self.send_rpc_frame_later(peer, reply_route, &frame);
        // A handler that is running would wait for the item.
        Some((rpc_large::cancel_like(&payload), None))
    }

    /// Whether a request whose headers are here may go on to send its body. A
    /// caller refused by its headers has been answered.
    fn may_send_body(
        &mut self,
        peer: NodeId,
        incarnation: u64,
        (stream_id, call_id): (u64, u64),
        head: &rpc_wire::RpcRequestPayload,
        began: Instant,
    ) -> bool {
        let from = self.serve_peer(peer, incarnation);
        let service = self.served_carriers.get(&(peer, stream_id)).cloned();
        let (Some(from), Some(service)) = (from, service) else {
            self.drop_counted(DropReason::UnknownCall);
            return false;
        };
        let admission = ServeAdmission {
            provider: &self.org_entity,
            facts: &self.org_revocation,
            replay: &self.org_replay,
        };
        let now = clock::now_unix_nanos();
        self.org_serves
            .on_request_head(
                &from,
                &service,
                call_id,
                head,
                now,
                unix_nanos_of(began, now),
                &admission,
            )
            .is_none()
    }

    /// Who is calling a service of this leaf. `None` without a pinned entity:
    /// then there is no authenticated caller, and nothing org-protected can be
    /// admitted.
    fn serve_peer(&self, peer: NodeId, incarnation: u64) -> Option<ServePeer> {
        Some(ServePeer {
            peer,
            incarnation,
            caller: self.peer_entity_id(peer)?,
            session_binding: self.peer_session_binding(peer),
        })
    }

    /// Flush both org registries' outbound queues onto the event plane.
    /// Every frame rides its channel's publish stream, reliable, exactly
    /// like the unary path — this is what makes browser ↔ native
    /// interop work.
    fn pump_org_frames(&mut self) {
        self.flush_rpc_frames();
        for frame in self.org_calls.take_outbound() {
            self.send_rpc_frame_later(frame.peer, frame.route, &frame.frame);
        }
        for frame in self.org_serves.take_outbound() {
            self.send_rpc_frame_later(frame.peer, frame.route, &frame.frame);
        }
    }

    /// A fresh session carries no channel roster: re-claim every served
    /// service's request carrier on it.
    fn resubscribe_served(&mut self, peer: NodeId) {
        let services: Vec<String> = self.org_serves.services().map(str::to_string).collect();
        for service in services {
            let Ok(request) = request_channel(&service) else {
                continue;
            };
            let channel = Channel::from_name(request);
            let carrier = route_stream_id(channel.canonical());
            if self.stream_kinds.get(&(peer, carrier)) == Some(&StreamKind::Stream) {
                continue;
            }
            if self.subscribe(peer, channel.name()).is_ok() {
                self.served_carriers.insert((peer, carrier), service);
            }
        }
    }

    /// One inbound `Subscribe` / `Unsubscribe` / `Ack` on the
    /// membership subprotocol — the leaf's mirror of the core's
    /// `handle_membership_message` arm: authorize, roster, ack.
    ///
    /// Failing to answer is not a neutral disposition: the requester's
    /// `ensure_reply_subscription` blocks on this Ack and dies at its
    /// membership-ack timeout without it, so every call into a leaf
    /// provider would fail before its first frame.
    fn handle_membership(&mut self, peer: NodeId, msg: MembershipMsg) {
        match msg {
            MembershipMsg::Subscribe {
                channel,
                nonce,
                // A `PermissionToken` is core-only by the codec's own
                // dependency note — the leaf verifies none and admits
                // under [`Self::authorize_subscribe`]'s two rules
                // either way. The queue-group mode is accepted
                // unchanged (mode-agnostic auth, as in core) and makes
                // no difference to a peer-addressed response path.
                token: _token,
                queue_group: _queue_group,
            } => {
                let hash = Channel::from_name(channel.clone()).canonical();
                let (accepted, reason) = self.authorize_subscribe(peer, channel.as_str());
                if accepted {
                    // Core's `roster.add_with_mode` counterpart.
                    self.channel_subscribers.insert((peer, hash));
                }
                self.send_membership_ack(peer, nonce, accepted, reason, hash);
            }
            MembershipMsg::Unsubscribe { channel, nonce } => {
                let hash = Channel::from_name(channel).canonical();
                self.channel_subscribers.remove(&(peer, hash));
                // Unsubscribe is always accepted — idempotent even if
                // the peer was not subscribed (core's arm).
                self.send_membership_ack(peer, nonce, true, None, hash);
            }
            // The answer to a request this leaf sent: correlated by
            // nonce AND from-node (an Ack is only the publisher's to
            // give) in `handle_membership_ack`.
            MembershipMsg::Ack {
                nonce,
                accepted,
                reason,
            } => self.handle_membership_ack(peer, nonce, accepted, reason),
        }
    }

    /// The leaf's `authorize_subscribe`: the two rules the leaf CAN
    /// enforce, at the points core's gate reaches.
    ///
    /// 1. **Known channel** (core's `UnknownChannel`): the request and
    ///    reply channels of a service this leaf SERVES are registered
    ///    here; anything else is refused, not silently accepted.
    /// 2. **Origin binding** (the [`crate::channel::reply_channel`]
    ///    rule): a peer may subscribe only the reply channel carrying
    ///    its OWN origin. Enforced whenever the peer's entity is
    ///    pinned; an unpinned peer is ACCEPTED because the leaf's
    ///    response path is peer-addressed `DirectOnly` — a roster
    ///    entry can never widen delivery here, where core (whose
    ///    publish fan-out roster-fans) needs the `DirectOnly`
    ///    compensation on protected responses instead.
    ///
    /// Core's `PermissionToken` verification, channel policy store and
    /// auth-failure throttle have no leaf analogue; token-bearing
    /// subscribes fall under the same two rules.
    fn authorize_subscribe(&self, peer: NodeId, name: &str) -> (bool, Option<AckReason>) {
        let known = self.org_serves.services().any(|service| {
            name == format!("{service}.requests")
                || name
                    .strip_prefix(&format!("{service}.replies."))
                    .is_some_and(|origin| origin.len() == 16)
        });
        if !known {
            return (false, Some(AckReason::UnknownChannel));
        }
        if let Some(origin_hex) = name.rsplit_once(".replies.").map(|(_, origin)| origin) {
            if let Some(pinned) = self.peer_entity_id(peer) {
                let claimed = u64::from_str_radix(origin_hex, 16).ok();
                if claimed != Some(pinned.origin_hash()) {
                    return (false, Some(AckReason::Unauthorized));
                }
            }
        }
        (true, None)
    }

    /// Core's `send_membership_ack`: echo the nonce back to the
    /// requester on the membership subprotocol (stream id
    /// `SUBPROTOCOL_CHANNEL_MEMBERSHIP`, fire-and-forget — the
    /// requester retries against its own timeout).
    fn send_membership_ack(
        &mut self,
        peer: NodeId,
        nonce: u64,
        accepted: bool,
        reason: Option<AckReason>,
        channel_hash: u64,
    ) {
        let payload = membership::encode(&MembershipMsg::Ack {
            nonce,
            accepted,
            reason,
        });
        let _ = self.send_subprotocol(
            peer,
            u64::from(SUBPROTOCOL_MEMBERSHIP),
            SUBPROTOCOL_MEMBERSHIP,
            channel_hash as u16,
            &payload,
            false,
        );
    }

    /// Whether `peer` holds a live subscription for `channel` — the
    /// roster read.
    pub fn is_channel_subscriber(&self, peer: NodeId, channel: &str) -> bool {
        Channel::new(channel)
            .map(|c| self.channel_subscribers.contains(&(peer, c.canonical())))
            .unwrap_or(false)
    }

    /// The unary `call`'s verbatim provider-binding clause (E2.1,
    /// Kyra #47 tail): the proof binds EXACTLY ONE provider (P), and a
    /// leaf refuses to publish it to a transport target that is not P —
    /// publishing an A-bound proof to provider B would DISCLOSE the
    /// credential to the wrong peer. An unpinned target is refused too.
    fn check_provider_binding(&mut self, peer: NodeId, provider: &EntityId) -> Result<()> {
        match self.peer_entity_id(peer) {
            Some(pinned) if pinned == *provider => Ok(()),
            Some(_) => Err(LeafError::Rpc(RpcError::Malformed(format!(
                "org admission: proof provider does not match the pinned entity of target {peer:#x}"
            )))),
            None => Err(LeafError::Rpc(RpcError::Malformed(format!(
                "org admission: target {peer:#x} has no pinned entity to bind the proof to"
            )))),
        }
    }

    /// An org-protected UNARY call: the existing [`Self::call`] path
    /// plus the shared signed-opening mint. The proof binds the
    /// finalized request and exactly one provider; the call never
    /// retries.
    pub fn call_org_unary(
        &mut self,
        peer: NodeId,
        service: &str,
        payload: &[u8],
        intent: &OrgCallIntent,
        timeout_ms: Option<u64>,
    ) -> Result<CallResult> {
        self.check_provider_binding(peer, &intent.provider)?;
        let request = Channel::from_name(request_channel(service)?);
        let route = request.canonical();
        self.ensure_reply_subscription(peer, service)?;
        let incarnation = self
            .sessions
            .get(peer)
            .ok_or_else(|| LeafError::Session(format!("no session with {peer:#x}")))?
            .incarnation();
        let reply_route =
            Channel::from_name(reply_channel(service, self.identity.origin_hash())?).canonical();
        let carrier_stream_id = route_stream_id(reply_route);
        let timeout_ms = timeout_ms.unwrap_or(DEFAULT_CALL_TIMEOUT_MS);
        let (call_id, receiver) = self
            .calls
            .register(
                CallOwner {
                    peer,
                    incarnation,
                    reply_route,
                    carrier_stream_id,
                },
                route,
                timeout_ms,
            )
            .map_err(LeafError::Rpc)?;
        let deadline_ns =
            clock::now_unix_nanos().saturating_add(timeout_ms.saturating_mul(1_000_000));
        let mut req =
            RpcRequestPayload::unary(service, deadline_ns, Bytes::copy_from_slice(payload));
        if let Err(e) = attach_signed_admission(
            &mut req,
            intent,
            call_id,
            service,
            RpcCallShape::Unary,
            None,
            clock::now_unix_nanos(),
        ) {
            self.calls.take(call_id);
            return Err(LeafError::Rpc(RpcError::Malformed(format!(
                "org admission mint: {e:?}"
            ))));
        }
        let frame =
            rpc_wire::encode_request_frame(self.identity.origin_hash(), call_id, route, &req)?;
        if let Err(e) = self.send_rpc_frame(peer, route, &frame) {
            self.calls.take(call_id);
            return Err(e);
        }
        Ok(receiver)
    }

    /// Open an org-protected SERVER-STREAMING call (eager: the signed
    /// `REQUEST` is on the wire before this returns).
    pub fn call_org_server_stream(
        &mut self,
        peer: NodeId,
        service: &str,
        open: StreamOpen,
        intent: OrgCallIntent,
    ) -> Result<CallHandle> {
        self.open_org_stream_call(peer, service, open, intent, RpcCallShape::ServerStreaming)
    }

    /// Open an org-protected CLIENT-STREAMING call (lazy: nothing is
    /// sent until the first `org_call_send` / `org_call_finish_sending`).
    pub fn call_org_client_stream(
        &mut self,
        peer: NodeId,
        service: &str,
        open: StreamOpen,
        intent: OrgCallIntent,
    ) -> Result<CallHandle> {
        self.open_org_stream_call(peer, service, open, intent, RpcCallShape::ClientStreaming)
    }

    /// Open an org-protected DUPLEX call (lazy, independent halves).
    pub fn call_org_duplex(
        &mut self,
        peer: NodeId,
        service: &str,
        open: StreamOpen,
        intent: OrgCallIntent,
    ) -> Result<CallHandle> {
        self.open_org_stream_call(peer, service, open, intent, RpcCallShape::Duplex)
    }

    fn open_org_stream_call(
        &mut self,
        peer: NodeId,
        service: &str,
        open: StreamOpen,
        intent: OrgCallIntent,
        shape: RpcCallShape,
    ) -> Result<CallHandle> {
        self.check_provider_binding(peer, &intent.provider)?;
        let request = Channel::from_name(request_channel(service)?);
        let route = request.canonical();
        self.ensure_reply_subscription(peer, service)?;
        let incarnation = self
            .sessions
            .get(peer)
            .ok_or_else(|| LeafError::Session(format!("no session with {peer:#x}")))?
            .incarnation();
        let reply_route =
            Channel::from_name(reply_channel(service, self.identity.origin_hash())?).canonical();
        let pin = CallPin {
            peer,
            incarnation,
            provider: intent.provider.clone(),
            request_route: route,
            reply_route,
            carrier_stream_id: route_stream_id(reply_route),
        };
        // §1.3: the proof binds the RECEIVING session's handshake hash;
        // a hand-built session (`None`) fails the mint locally.
        let session_binding = self.sessions.get(peer).map(|s| *s.handshake_hash());
        let now = clock::now_unix_nanos();
        let opened = match shape {
            RpcCallShape::ServerStreaming => self.org_calls.open_server_streaming(
                pin,
                service,
                open,
                intent,
                session_binding,
                now,
            ),
            RpcCallShape::ClientStreaming => self.org_calls.open_client_streaming(
                pin,
                service,
                open,
                intent,
                session_binding,
                now,
            ),
            RpcCallShape::Duplex => {
                self.org_calls
                    .open_duplex(pin, service, open, intent, session_binding, now)
            }
            RpcCallShape::Unary => unreachable!("unary rides call_org_unary"),
        };
        let handle = opened.map_err(map_open_error)?;
        self.pump_org_frames();
        Ok(handle)
    }

    /// Push one upload item (CS/DX).
    pub fn org_call_send(
        &mut self,
        call_id: u64,
        item: &[u8],
    ) -> core::result::Result<(), SinkError> {
        let outcome = self.org_calls.send(call_id, item, clock::now_unix_nanos());
        self.pump_org_frames();
        outcome
    }

    /// Half-close the upload (DX) / finish it (CS).
    pub fn org_call_finish_sending(&mut self, call_id: u64) -> core::result::Result<(), SinkError> {
        let outcome = self
            .org_calls
            .finish_sending(call_id, clock::now_unix_nanos());
        self.pump_org_frames();
        outcome
    }

    /// Pull the next response item (consuming auto-grants one credit on
    /// window-issuing calls).
    pub fn org_call_next(&mut self, call_id: u64) -> Option<Bytes> {
        let item = self.org_calls.next_item(call_id);
        self.pump_org_frames();
        item
    }

    /// Explicitly grant response-direction credit.
    pub fn org_call_grant(&mut self, call_id: u64, credits: u32) {
        self.org_calls.grant(call_id, credits);
        self.pump_org_frames();
    }

    /// Explicitly cancel a call: exactly one `CANCEL` (shared guard
    /// with handle drop) and a latched `Cancelled` terminal.
    pub fn org_call_cancel(&mut self, call_id: u64) -> bool {
        let fired = self.org_calls.cancel(call_id);
        self.pump_org_frames();
        fired
    }

    /// The latched terminal, if any (exactly one is ever produced).
    pub fn org_call_terminal(&self, call_id: u64) -> Option<StreamTerminal> {
        self.org_calls.terminal(call_id).cloned()
    }

    /// Release a finished call's state.
    pub fn org_call_forget(&mut self, call_id: u64) -> bool {
        self.org_calls.forget(call_id)
    }

    /// Serve one service org-protected (all four shapes). Reserves the
    /// `<service>.requests` carrier per session — exactly one plane
    /// owner per carrier — and subscribes so an anchor forwards the
    /// service's requests here.
    pub fn org_serve(
        &mut self,
        service: &str,
        opts: ServeOptions,
        handler: ServeHandler,
    ) -> Result<()> {
        let request = Channel::from_name(request_channel(service)?);
        let carrier = route_stream_id(request.canonical());
        let peers: Vec<NodeId> = self.sessions.peers().collect();
        for peer in &peers {
            if self.stream_kinds.get(&(*peer, carrier)) == Some(&StreamKind::Stream)
                || self.rpc_reply_carriers.contains(&(*peer, carrier))
            {
                return Err(LeafError::Session(format!(
                    "the request carrier for {service:?} on the session with {peer:#x} is already \
                     owned by another plane; close it or serve a service whose request channel \
                     does not collide"
                )));
            }
        }
        self.org_serves
            .serve(service, opts, handler)
            .map_err(|e| LeafError::Session(format!("serve {service:?}: {e:?}")))?;
        for peer in peers {
            self.subscribe(peer, request.name())?;
            self.served_carriers
                .insert((peer, carrier), service.to_string());
        }
        Ok(())
    }

    /// Stop serving a service; its live calls retire typed, exactly
    /// one terminal each.
    pub fn org_unserve(&mut self, service: &str) -> usize {
        let retired = self.org_serves.unserve(service);
        self.served_carriers.retain(|_, s| s != service);
        self.pump_org_frames();
        retired
    }

    /// Node close: every org-scoped call fails typed (no CANCELs — the
    /// transport is gone), and the drop guards are disarmed.
    pub fn org_fail_all(&mut self, reason: RetireReason) -> usize {
        let a = self.org_calls.fail_all(reason);
        let b = self.org_serves.fail_all(reason);
        self.pump_org_frames();
        a + b
    }

    /// The grant half of the revocation feed: decode and STRICTLY
    /// verify a signed `OrgGrantRevocationBundle`, merge its entries
    /// into the node's view (each keyed by the bundle's org, so an org
    /// revokes only grants it issued; entries already expired at
    /// `now_unix_secs` are skipped), and retire every live protected
    /// call that rode on a revoked grant, with the same `Revoked`
    /// terminal a floor raise produces. Returns the number of newly
    /// revoked grants.
    pub fn ingest_org_grant_revocation_bundle(
        &mut self,
        bundle_bytes: &[u8],
        now_unix_secs: u64,
    ) -> Result<usize> {
        let bundle =
            crate::org::grant_revocation::OrgGrantRevocationBundle::from_bytes(bundle_bytes)
                .map_err(|e| LeafError::Wire(format!("grant revocation bundle: {e}")))?;
        bundle
            .verify()
            .map_err(|e| LeafError::Wire(format!("grant revocation bundle: {e}")))?;
        let added = self
            .org_revocation
            .merge_grant_revocations(&bundle, now_unix_secs);
        if added > 0 {
            self.org_serves.raise_floors(&self.org_revocation);
            self.pump_org_frames();
        }
        Ok(added)
    }

    /// The revocation feed: decode and STRICTLY verify a signed
    /// `OrgRevocationBundle` (org-root signature), merge its floors
    /// into the node's raise-only view (a lower floor never rolls back
    /// a higher one) with an epoch bump, and retire every live
    /// protected call whose membership generation is now below its
    /// floor — each with its exact terminal (`Revoked` → the frozen
    /// `AdmissionDenied(Denied)` + `&[0]` byte), first-writer-wins
    /// latching respected. A compliant sibling call is untouched.
    /// Returns the number of floors actually raised.
    pub fn ingest_org_revocation_bundle(&mut self, bundle_bytes: &[u8]) -> Result<usize> {
        let bundle = OrgRevocationBundle::from_bytes(bundle_bytes)
            .map_err(|e| LeafError::Wire(format!("revocation bundle: {e}")))?;
        bundle
            .verify()
            .map_err(|e| LeafError::Wire(format!("revocation bundle: {e}")))?;
        let raised = self
            .org_revocation
            .merge_floors(bundle.org_id, bundle.floors());
        if raised > 0 {
            self.org_serves.raise_floors(&self.org_revocation);
            self.pump_org_frames();
        }
        Ok(raised)
    }

    /// A frame on a carrier the SERVED plane owns: an opening REQUEST
    /// or one of its control frames. Attribution is the AEAD-
    /// authenticated `(peer, incarnation)` plus the call id — a frame
    /// from another peer or session with the same call id neither
    /// delivers nor completes anything — and the call id comes from
    /// `EventMeta.seq_or_ts` (a REQUEST carries no in-payload one).
    fn handle_served_plane(
        &mut self,
        peer: NodeId,
        incarnation: u64,
        record: &StreamRecord,
        payload: Bytes,
    ) {
        let Some((payload, began)) =
            self.assemble_rpc_frame(peer, incarnation, record.stream_id, false, payload)
        else {
            return;
        };
        let Some(meta) = EventMeta::from_bytes(&payload) else {
            self.drop_counted(DropReason::Unparsable);
            return;
        };
        // Route discipline, as on the caller plane: the frame must name
        // its own carrier.
        if rpc_wire::decode_route(&payload)
            .filter(|route| route_stream_id(*route) == record.stream_id)
            .is_none()
        {
            self.drop_counted(DropReason::UnknownCall);
            return;
        }
        let Ok(Some(frame)) = rpc_wire::decode_frame(payload) else {
            self.drop_counted(DropReason::UnknownCall);
            return;
        };
        let Some(from) = self.serve_peer(peer, incarnation) else {
            self.drop_counted(DropReason::UnknownCall);
            return;
        };
        let Some(service) = self.served_carriers.get(&(peer, record.stream_id)).cloned() else {
            self.drop_counted(DropReason::UnknownCall);
            return;
        };
        match frame {
            RpcFrame::Request(req) => {
                let now = clock::now_unix_nanos();
                let _outcome = self.org_serves.on_request_that_began(
                    &from,
                    &service,
                    meta.seq_or_ts,
                    req,
                    now,
                    began.map(|began| unix_nanos_of(began, now)),
                    &ServeAdmission {
                        provider: &self.org_entity,
                        facts: &self.org_revocation,
                        replay: &self.org_replay,
                    },
                );
            }
            RpcFrame::RequestChunk(chunk) => {
                if chunk.call_id != meta.seq_or_ts {
                    self.drop_counted(DropReason::UnknownCall);
                    return;
                }
                if !self.org_serves.on_chunk(&from, chunk) {
                    self.drop_counted(DropReason::UnknownCall);
                }
            }
            RpcFrame::StreamGrant { call_id, credits } => {
                let _ = self.org_serves.on_stream_grant(&from, call_id, credits);
            }
            RpcFrame::Cancel { call_id } => {
                let _ = self.org_serves.on_cancel(&from, call_id);
            }
            // Provider-bound planes never carry these.
            RpcFrame::Response { .. }
            | RpcFrame::RequestGrant(_)
            | RpcFrame::DeadlineExceeded { .. } => {
                self.drop_counted(DropReason::UnknownCall);
                return;
            }
        }
        self.pump_org_frames();
    }

    /// **The enrollment exchange** — the nRPC client's first caller,
    /// and the step that promotes the session out of provisional.
    ///
    /// Two packets, in this order, both reliable on the same
    /// DataChannel so the anchor sees them in order:
    ///
    /// 1. a `0x0A00` Subscribe to `net.mesh.enroll.replies.<our
    ///    origin>` — §12 permits exactly this one channel, with no
    ///    token and no queue group, and the anchor cannot publish
    ///    the reply until our roster entry exists;
    /// 2. the nRPC REQUEST to `net.mesh.enroll` carrying a signed
    ///    [`JoinRequest`](crate::enroll::build_join_request).
    ///
    /// Returns the call's receiver. Feed the reply body to
    /// [`Self::finish_enrollment`].
    ///
    /// Nothing here retries. The invite is single-use, so a silent
    /// retry would burn it and turn a legible refusal into an
    /// illegible `REPLAY`.
    pub fn begin_enrollment(
        &mut self,
        peer: NodeId,
        invite: &crate::enroll::Invite,
        device_name: &str,
        tags: &[String],
        timeout_ms: Option<u64>,
    ) -> Result<CallResult> {
        invite.validate_at(clock::now_unix_secs())?;
        let body = crate::enroll::build_join_request(&self.identity, device_name, tags, invite)?;

        // `call` subscribes to the reply channel itself — the
        // enrollment special case turned out to BE the general case
        // (MergedRunner's defect 1). The reply channel is
        // origin-bound: `authorize_subscribe` admits a subscriber
        // only to the name carrying its own origin, and §12's
        // allow-list checks the same equality, so the name is
        // derived and never taken from a caller.
        let outcome = self.call(peer, crate::enroll::ENROLL_SERVICE, &body, timeout_ms);
        if outcome.is_ok() {
            // The chain this exchange earns certifies THIS session's
            // admission ("the session is no longer provisional"), so
            // `drop_session` releases the claim with the session.
            self.enrolled_peer = Some(peer);
        }
        outcome
    }

    /// Parse an enrollment reply and record the delegation chain.
    ///
    /// `Ok(chain)` means the anchor admitted this leaf and the
    /// session is no longer provisional. A refusal comes back as a
    /// typed [`LeafError::Identity`] naming the stable reject code
    /// and the operator's message — never as a timeout, and never
    /// swallowed into a "connected anyway".
    pub fn finish_enrollment(&mut self, reply: &[u8]) -> Result<Vec<u8>> {
        let chain = crate::enroll::JoinOutcome::decode(reply)?.into_chain()?;
        self.delegation_chain = Some(chain.clone());
        Ok(chain)
    }

    /// Whether this leaf holds an admitted delegation chain.
    ///
    /// `false` means the session is still provisional, which is the
    /// single fact that explains a `call` dying on its deadline with
    /// the service's handler never having run.
    pub fn is_enrolled(&self) -> bool {
        self.delegation_chain.is_some()
    }

    /// The delegation chain the anchor issued, if any.
    pub fn delegation_chain(&self) -> Option<&[u8]> {
        self.delegation_chain.as_deref()
    }

    /// Build and sign this leaf's announcement, bumping its version.
    ///
    /// The bytes are for
    /// [`ControlPlane::publish_announcement`](crate::control_plane::ControlPlane::publish_announcement);
    /// [`Self::announce_to_peer`] additionally sends them to one peer
    /// over the session, which is the route-learning path §7 reuses.
    ///
    /// A refusal ([`LeafError::AnnouncementTooLarge`] for a set that
    /// does not fit one packet) consumes no version.
    pub fn build_announcement(&mut self, capabilities: &[String]) -> Result<Vec<u8>> {
        let version = self.announcement_version;
        let signed = announce::build_announcement(
            &self.identity,
            capabilities,
            version,
            clock::now_unix_nanos(),
            announce::DEFAULT_TTL_SECS,
        )?;
        self.announcement_version = self.announcement_version.saturating_add(1);
        Ok(signed)
    }

    /// Send an already-signed announcement to one peer as a
    /// `0x0C00` capability-announcement frame.
    ///
    /// **Not a fold frame.** It used to ride `0x1000`, and the
    /// receiving anchor dropped every one of them: `0x1000` is routed
    /// to the fold router, which expects a fold envelope and refuses
    /// a bare announcement document at `debug` level — so the leaf
    /// announced, the anchor logged nothing an operator would see,
    /// and `find_best_node` never resolved the browser node.
    /// `0x0C00` is the subprotocol whose handler
    /// (`handle_capability_announcement`) verifies the signature,
    /// pins the entity and feeds the capability index that
    /// `find_best_node` reads. The stream id is the subprotocol id,
    /// which is what the core's own `build_subprotocol_packet` uses
    /// for control frames.
    ///
    /// Refused with [`LeafError::AnnouncementTooLarge`], sending
    /// nothing, when `announcement` is over
    /// [`announce::MAX_ANNOUNCEMENT_WIRE_BYTES`]: the reliable send
    /// below would fragment it and the anchor would fold it, but no
    /// native peer beyond the anchor could receive it.
    pub fn announce_to_peer(&mut self, peer: NodeId, announcement: &[u8]) -> Result<()> {
        announce::check_announcement_size(announcement.len())?;
        self.send_subprotocol(
            peer,
            u64::from(SUBPROTOCOL_CAPABILITY_ANN),
            SUBPROTOCOL_CAPABILITY_ANN,
            0,
            announcement,
            true,
        )
    }

    /// Announce this leaf's capabilities to `peer` — as signed
    /// capability parts (slice 7 of the parts design), then, during the
    /// transition release, the whole-set `0x0C00` copy **only when it
    /// fits one packet** (decision 11, the native order: parts first, so
    /// a receiver that speaks parts ignores the copy instead of folding
    /// it first).
    ///
    /// The first call for a peer (per session: a reconnect, or another
    /// anchor, starts over) sends it the whole era; each later one sends
    /// it only what changed since — a diff of the changed entries and
    /// tombstones (a follower joining a leader tab changes one `tags`
    /// entry: one part), or one 121-byte refresh part when nothing
    /// changed. The emitter keeps the era to answer `Want`s with, so a
    /// peer that missed a part asks for exactly that part.
    ///
    /// Refused with [`LeafError::AnnouncementTooLarge`], sending
    /// nothing and consuming no version, when an entry is over what a
    /// native receiver buffers or the bodies are over its per-origin
    /// budget ([`cap_parts::check_announceable`]). A set over one
    /// packet is no longer refused: it goes out as parts alone.
    pub fn announce_capabilities(
        &mut self,
        peer: NodeId,
        capabilities: &[String],
    ) -> Result<AnnounceReport> {
        self.announce_capabilities_at(peer, capabilities, clock::now_unix_nanos())
    }

    /// [`Self::announce_capabilities`] as of wall-clock `now_ns` (unix
    /// nanoseconds): the announcement's timestamp and the parts' expiry.
    /// The tests' handle on the part TTL; production passes the clock.
    fn announce_capabilities_at(
        &mut self,
        peer: NodeId,
        capabilities: &[String],
        now_ns: u64,
    ) -> Result<AnnounceReport> {
        let tags = announce::announced_tags(capabilities);
        let entries = cap_parts::entries_for_tags(&tags, Some(*self.identity.noise().public_key()));
        cap_parts::check_announceable(&entries)?;
        if self.sessions.get(peer).is_none() {
            return Err(LeafError::Session(format!("no session with {peer:#x}")));
        }
        let version = self.announcement_version;
        let ttl = announce::DEFAULT_TTL_SECS;
        let legacy = match announce::build_announcement(
            &self.identity,
            capabilities,
            version,
            now_ns,
            ttl,
        ) {
            Ok(bytes) => Some(bytes),
            Err(LeafError::AnnouncementTooLarge { .. }) => None,
            Err(e) => return Err(e),
        };
        let expiry = u32::try_from(now_ns / 1_000_000_000 + u64::from(ttl)).unwrap_or(u32::MAX);
        let identity = &self.identity;
        let sign = |message: &[u8]| identity.entity().sign(message);
        let emitted = self
            .part_emitter
            .sync(
                *identity.entity().entity_id(),
                identity.node_id(),
                version,
                &entries,
                b"",
                expiry,
                ttl,
                now_ns / 1_000_000,
                &sign,
            )
            .map_err(|e| LeafError::Wire(format!("capability parts: {e}")))?;
        self.announcement_version = self.announcement_version.saturating_add(1);
        if matches!(emitted, Emitted::Era { .. }) {
            // A new era supersedes whatever of the last one is unsent.
            self.pending_parts.clear();
        }
        // What THIS peer lacks of the era (review of #1615): the emitter's
        // broadcast cursor is shared by every peer, so a second anchor, or
        // a new session after a reconnect, got only a diff or nothing.
        let given = self.part_marks.get(&peer).copied();
        if given.map(|mark| (mark.era, mark.revision)) != self.part_emitter.current() {
            // It is given parts of the era: renew them first.
            self.part_emitter
                .renew_held(&sign)
                .map_err(|e| LeafError::Wire(format!("capability parts: {e}")))?;
        }
        let (parts, mark) = self.part_emitter.catch_up(given);
        match mark {
            Some(mark) => {
                self.part_marks.insert(peer, mark);
            }
            None => {
                self.part_marks.remove(&peer);
            }
        }
        self.pending_parts
            .extend(parts.iter().map(|part| (peer, part.clone())));
        let parts_sent = self.flush_pending_parts();
        let legacy_sent = match &legacy {
            Some(bytes) => {
                self.send_subprotocol(
                    peer,
                    u64::from(SUBPROTOCOL_CAPABILITY_ANN),
                    SUBPROTOCOL_CAPABILITY_ANN,
                    0,
                    bytes,
                    true,
                )?;
                true
            }
            None => false,
        };
        Ok(AnnounceReport {
            emitted,
            parts_sent,
            parts_pending: self.pending_parts.len(),
            part_bytes: parts.iter().map(Bytes::len).sum(),
            legacy_sent,
        })
    }

    /// Send queued own parts, in order, until one does not fit the
    /// peer's stream credit (it stays at the head for the next try).
    /// Returns how many went out.
    fn flush_pending_parts(&mut self) -> usize {
        let mut sent = 0;
        while let Some((peer, part)) = self.pending_parts.front().cloned() {
            match self.send_capability_part(peer, &part) {
                Ok(()) => {
                    sent += 1;
                    self.pending_parts.pop_front();
                }
                Err(LeafError::Backpressure { .. }) => break,
                // No session (it went between the announce and now):
                // nothing to send it on, so it is dropped — the next
                // session's announce resends the whole era (its going
                // cleared the peer's mark, and so does this).
                Err(_) => {
                    self.pending_parts.pop_front();
                    self.part_marks.remove(&peer);
                }
            }
        }
        sent
    }

    /// One capability part to `peer`: its own datagram on `0x0C05`,
    /// unreliable — a lost part is repaired by `Want` (rule 6), not by
    /// retransmit.
    fn send_capability_part(&mut self, peer: NodeId, part: &[u8]) -> Result<()> {
        self.send_subprotocol(
            peer,
            u64::from(SUBPROTOCOL_CAPABILITY_PART),
            SUBPROTOCOL_CAPABILITY_PART,
            0,
            part,
            false,
        )
    }

    /// This leaf's own `(era, revision)` as parts, once it announced.
    pub fn own_parts_era(&self) -> Option<(u64, u32)> {
        self.part_emitter.current()
    }

    /// The emitter's counters (parts signed, eras, revisions,
    /// refreshes).
    pub fn own_parts_counters(&self) -> net_wire::cap_part::EmitCounters {
        self.part_emitter.counters()
    }

    /// The per-entry announcement store's counters and receiver.
    pub fn capability_parts(&self) -> &cap_parts::PartsStore {
        self.announcements.parts()
    }

    /// One inbound capability part (`0x0C05`) from session peer `peer`.
    ///
    /// In order: decode; the origin derived from the signing key (this
    /// leaf's own parts are never stored); a DIRECT part (hop 0) must
    /// come from its origin's own session; a part already held is
    /// dropped before verifying (§3's dedup — the held copy verified);
    /// the per-peer verification budget (decision 12) before the
    /// signature; the signature; then the store. The leaf never
    /// forwards a part.
    fn ingest_capability_part(&mut self, peer: NodeId, bytes: &[u8], now: Instant) {
        let Ok(part) = Part::decode(bytes) else {
            self.refuse_part();
            return;
        };
        // Slice 11: a bare part of any scope but the public one is ignored
        // BEFORE its signature is checked or a budget token spent.
        // Org-scoped parts travel only sealed inside `0x0C04` envelopes, and
        // a leaf holds no org credentials to open them.
        if part.header.scope != net_wire::cap_part::SCOPE_PUBLIC {
            self.announcements.parts_mut().note_scope_ignored();
            return;
        }
        let origin = crate::identity::node_id_for_entity(&part.header.entity_id);
        if origin == self.node_id() {
            return;
        }
        if part.header.hop_count == 0 && origin != peer {
            self.refuse_part();
            return;
        }
        if self.announcements.parts().is_duplicate(origin, &part) {
            return;
        }
        let at = self.parts_now(now);
        let budget = self
            .part_verify_budget
            .entry(peer)
            .or_insert_with(|| TokenBucket::new(PART_VERIFY_BUDGET_PER_SEC, at.mono_ms));
        if !budget.take(at.mono_ms) {
            self.counters.drop_for(DropReason::CapabilityPartOverBudget);
            return;
        }
        if cap_parts::verify_decoded(&part).is_err() {
            self.refuse_part();
            return;
        }
        let mut changes = Vec::new();
        self.announcements
            .ingest_part(peer, origin, &part, at, &mut changes);
        self.push_parts_changes(changes);
    }

    fn refuse_part(&mut self) {
        self.counters.drop_for(DropReason::CapabilityPartRefused);
        self.events.push(LeafEvent::Dropped {
            reason: DropReason::CapabilityPartRefused,
        });
    }

    /// One inbound repair message (`0x0C06`). A `Want` for this leaf's
    /// own parts is answered from its emitter — the parts verbatim at
    /// hop 0, or `NotHeld` with what it holds — under the per-peer
    /// serve budget ([`REPAIR_SERVE_BUDGET_PER_SEC`]). A `Want` for any
    /// other origin is not answered: the leaf holds no one else's parts
    /// to serve (it never forwards), and an honest asker asks only the
    /// peers that delivered parts of that origin. A `NotHeld` needs no
    /// answer: the repair client asks again next round.
    fn handle_capability_repair(&mut self, peer: NodeId, message: RepairMessage, now: Instant) {
        let RepairMessage::Want(want) = message else {
            return;
        };
        if want.target.origin != self.node_id() {
            return;
        }
        let at = self.parts_now(now);
        if self.part_emitter.current().map(|(era, _)| era) == Some(want.target.era) {
            let identity = &self.identity;
            let sign = |message: &[u8]| identity.entity().sign(message);
            if self.part_emitter.renew_held(&sign).is_err() {
                return;
            }
        }
        let answer = self.part_emitter.lookup(&want);
        let budget = self
            .part_serve_budget
            .entry(peer)
            .or_insert_with(|| TokenBucket::new(REPAIR_SERVE_BUDGET_PER_SEC, at.mono_ms));
        match answer {
            Ok(parts) => {
                let allowed = parts.iter().take_while(|_| budget.take(at.mono_ms)).count();
                for part in parts.iter().take(allowed) {
                    let _ = self.send_capability_part(peer, part);
                }
            }
            Err((held_era, held_revision)) => {
                let message = RepairMessage::NotHeld(NotHeld {
                    target: want.target,
                    held_era,
                    held_revision,
                })
                .encode();
                if let (true, Ok(message)) = (budget.take(at.mono_ms), message) {
                    let _ = self.send_subprotocol(
                        peer,
                        u64::from(SUBPROTOCOL_CAPABILITY_REPAIR),
                        SUBPROTOCOL_CAPABILITY_REPAIR,
                        0,
                        &message,
                        false,
                    );
                }
            }
        }
    }

    /// Ingest an announcement the control plane returned, verifying
    /// it first.
    ///
    /// `false` means it was refused or superseded — and a refusal
    /// moves [`DropReason::AnnouncementUnverified`].
    pub fn ingest_announcement(&mut self, bytes: &[u8]) -> bool {
        match announce::verify_announcement(bytes) {
            Ok(verified) => {
                let changed = self.announcements.ingest(verified.clone());
                if changed {
                    self.events.push(LeafEvent::Announcement(verified));
                }
                changed
            }
            Err(_) => {
                self.counters.drop_for(DropReason::AnnouncementUnverified);
                self.events.push(LeafEvent::Dropped {
                    reason: DropReason::AnnouncementUnverified,
                });
                false
            }
        }
    }

    /// Answer a capability query from verified state.
    pub fn query(&self, capability: &str) -> String {
        self.announcements.query_json(capability)
    }

    /// The announcement held for `node`, if this leaf verified one.
    pub fn announcement_for(&self, node: NodeId) -> Option<&VerifiedAnnouncement> {
        self.announcements.get(node)
    }

    // ───────────────────────────── inbound ──────────────────────────

    /// Feed one datagram from the transport.
    ///
    /// The whole receive path: routing-envelope discrimination,
    /// session lookup, AEAD open, receive-credit accounting,
    /// reassembly, per-stream reorder, subprotocol dispatch. Every
    /// refusal moves a counter.
    pub fn on_datagram(&mut self, peer: NodeId, bytes: Bytes, now: Instant) {
        self.counters.packet_in();
        // **The deadline is evaluated before anything this reading
        // admits or acknowledges.** A reassembly group past its TTL
        // is not an open group, and the receive path used to learn
        // that only *after* it had acknowledged the arriving piece:
        // `admits` answered `true` for the group because the map
        // still held it, the sequence was cumulatively
        // acknowledged — retiring the sender's last copy of the
        // head — and the reap then happened inside the very next
        // call, leaving the tail to open an orphan group nothing
        // could complete. Sweeping here, against this call's own
        // clock reading, means the stream's terminal disposition is
        // latched in `recv_failed` before the acknowledgement
        // decision is taken, so a tail can never be acknowledged
        // into a group that no longer has its head.
        self.sweep_reassemblies(now);
        let self_node = self.identity.node_id();
        let Some(inner) = dispatch::unwrap_routing(bytes, self_node, &self.counters) else {
            return;
        };

        // **A provisional establishment gets exactly one thing
        // through: its own establishment proof.** Tried first,
        // because an unproven attempt's keys are not the peer's
        // session keys and nothing sealed under them may reach the
        // application. `false` means the packet did not open under
        // them at all, so it belongs to a session this leaf already
        // proved — the §9 step 4 case, where a direct attempt is
        // provisional while the relayed session it will replace goes
        // on delivering.
        if self.admit_establishment_proof(peer, &inner, now) {
            return;
        }

        let Some(session) = self.sessions.get(peer) else {
            self.counters.drop_for(DropReason::NoSession);
            return;
        };
        let opened = match session.open_owned_packet(inner) {
            Ok(opened) => opened,
            Err(LeafError::Replay) => {
                self.counters.drop_for(DropReason::Replay);
                return;
            }
            Err(_) => {
                self.counters.drop_for(DropReason::Unparsable);
                return;
            }
        };
        let incarnation = session.incarnation();
        let subprotocol_id = opened.subprotocol_id;

        // A stream whose receive half this leaf gave up on takes
        // nothing further: not a new reorder cursor (the hole that
        // ended it does not refill), not a partial reassembly
        // nothing will complete, and not credit or an ack — those
        // would tell the sender its bytes became progress. The
        // sender's own retransmit loop is already stuck on the
        // sequence this leaf never got, and that is what ends its
        // half. Dropped and counted, never silent.
        if !crate::session::is_stream_control(subprotocol_id)
            && self.recv_failed.contains(&(incarnation, opened.stream_id))
        {
            // Unless its sender is fire-and-forget by now, and so has no
            // such loop. See `NetSession::refuses_packet`: this is the same
            // for a leaf, whose wire half stays open and says how far it came.
            let (stream_id, seq) = (opened.stream_id, opened.sequence);
            let goes_on = !opened.reliable
                && subprotocol_id == SUBPROTOCOL_EVENT_PLANE
                && !opened.events.is_empty()
                && (session.wire().rx_end(stream_id)..ReliableStream::SEQUENCE_END).contains(&seq);
            if !goes_on {
                self.counters.drop_for(DropReason::StreamFailed);
                return;
            }
            session.wire().receive_from(stream_id, seq);
            self.recv_failed.remove(&(incarnation, stream_id));
            let mut stream = RxStream::new(Reliability::FireAndForget);
            stream.resume_at(seq, &self.counters);
            self.rx_streams.insert((incarnation, stream_id), stream);
            self.reassembler
                .retire_stream(incarnation, stream_id, seq, &self.counters);
        }

        // **Admission before acknowledgement.** A fragment the
        // reassembler will not retain must stay the peer's to send
        // again: acknowledging it cumulatively takes that freedom
        // away, and the group's bytes are then lost with nothing
        // left to rebuild them from. Refusing here leaves the
        // sequence outstanding, so the ordinary retransmit brings
        // the piece back once a slot frees — capacity pressure
        // becomes backpressure instead of silent loss. Counted by
        // `admits`, which owns the reason.
        if !self.reassembler.admits(
            incarnation,
            opened.fragment_id,
            opened.frag_flags,
            now,
            &self.counters,
        ) {
            return;
        }

        // **Feed the credit and acknowledgement loop.** Sharing a
        // `NetSession` does not advance its receive state; a leaf
        // that never did this let a native sender's window drain to
        // nothing on a loss-free DataChannel. The stream-control
        // subprotocols are exempt: crediting the credit loop would
        // be circular.
        if !crate::session::is_stream_control(subprotocol_id) {
            let owed = match session.note_received(
                opened.stream_id,
                opened.reliable,
                opened.mode_boundary,
                opened.sequence,
                event_frame_bytes(&opened.events),
            ) {
                Some(grant) => Some((grant, false)),
                // The reliability layer refused the sequence, so
                // this is a retransmit — the peer telling us our
                // ack never reached it. Repeat it unconditionally:
                // the cadence that was throttling it is exactly
                // what is not working.
                None if opened.reliable => {
                    session.repeat_ack(opened.stream_id).map(|ack| (ack, true))
                }
                None => None,
            };
            // **The ack says what arrived; the NACK says what is
            // missing, and only one of them a sender can act on.**
            // This arrival already mints a window frame carrying
            // `ack_seq` — "everything below N is mine" — which is
            // exactly the fact a sender holding descriptors for
            // N..M cannot use: a frontier that has not moved is
            // equally consistent with a lost packet and with
            // packets still in flight. When the arrival REVEALED a
            // hole, the receiver knows which sequence, and that is
            // the moment to say so; deferring it to the periodic
            // sweep costs a whole tick of recovery latency for
            // nothing, and on a promoted stream it costs more than
            // latency — the reliable region cannot be conceded, so
            // until the retransmit arrives every later record is
            // held.
            //
            // Bounded by the gap, not by the traffic: the flag is
            // taken, so eight arrivals stacked behind one loss
            // report that loss once, and only a new disjoint hole
            // reports again.
            let gap_nack = session
                .opened_gap_nack(opened.stream_id)
                .and_then(|nack| {
                    session
                        .build_packets(
                            net_wire::session::CONTROL_STREAM_ID,
                            SUBPROTOCOL_STREAM_NACK,
                            0,
                            self.identity.origin_hash(),
                            false,
                            &nack.encode(),
                        )
                        .ok()
                })
                .unwrap_or_default();
            match owed {
                Some((frame, true)) => self.send_stream_window(peer, incarnation, frame),
                Some((frame, false)) => self.maybe_grant(peer, incarnation, frame),
                None => {}
            }
            for packet in gap_nack {
                self.counters.packet_out();
                self.outbound.push_back(Outbound { peer, packet });
            }
        }

        // **The consumer's mode is decided at ADMISSION of the
        // packet, not at emission of a completed record.** A
        // reliable message can span fragments, and its head's
        // arrival is where its receive obligation begins: until the
        // group completes there is no record to carry the mode, so
        // a promotion deferred to completion left the consumer
        // fire-and-forget while the group assembled. A small
        // fire-and-forget message arriving between head and tail
        // then skipped the cursor past the reliable head's
        // sequence, and the assembled message — every fragment
        // present, nothing lost anywhere — was refused as a
        // duplicate of sequences the cursor had already walked
        // over.
        //
        // So the packet promotes the stream, and the same call
        // applies the sender's signalled boundary, which may
        // concede a fire-and-forget prefix and release what was
        // held behind it. Stream-control traffic is exempt for the
        // same reason it is exempt from the credit loop and from
        // reordering.
        let mut delivered: Vec<StreamRecord> = Vec::new();
        if opened.reliable && !crate::session::is_stream_control(subprotocol_id) {
            let stream = self
                .rx_streams
                .entry((incarnation, opened.stream_id))
                .or_insert_with(|| RxStream::new(Reliability::Reliable));
            delivered.extend(stream.promote(opened.mode_boundary, &self.counters));
        }

        // Reassembly is per (incarnation, fragment group): a
        // replaced session restarts its fragment ids at 1, so
        // keying on the peer would let a predecessor's partial
        // group absorb a successor's first fragment.
        let mut records: Vec<StreamRecord> = Vec::with_capacity(opened.events.len().max(1));
        // A packet with NO events still owns its sequence: it is what a
        // sender puts on the wire to settle a sequence its cancelled send
        // can no longer reclaim (a filler). It is a record that delivers
        // nothing, so the cursor moves past it — dropped here, every later
        // record on a reliable stream was held behind it for good.
        if opened.events.is_empty()
            && opened.fragment_id == 0
            && !crate::session::is_stream_control(subprotocol_id)
        {
            records.push(StreamRecord {
                seq: opened.sequence,
                span: 1,
                stream_id: opened.stream_id,
                subprotocol_id,
                reliable: opened.reliable,
                origin_hash: opened.origin_hash,
                channel_hash: opened.channel_hash,
                payloads: Vec::new(),
            });
        }
        for event in opened.events {
            let meta = PieceMeta {
                sequence: opened.sequence,
                stream_id: opened.stream_id,
                origin_hash: opened.origin_hash,
                channel_hash: opened.channel_hash,
                subprotocol_id,
                reliable: opened.reliable,
            };
            let Some(assembled) = self.reassembler.accept_piece(
                incarnation,
                meta,
                opened.fragment_id,
                opened.fragment_offset,
                opened.frag_flags,
                event,
                now,
                &self.counters,
            ) else {
                continue;
            };
            // Events that completed under the same sequence span
            // are one delivery record; a fragment group carries the
            // sequence, header, plane and mode of its FIRST
            // fragment, never of whichever packet happened to
            // complete it. Two payloads only share a record when
            // their whole provenance agrees.
            match records.iter_mut().find(|r| {
                r.seq == assembled.meta.sequence
                    && r.span == assembled.span
                    && r.subprotocol_id == assembled.meta.subprotocol_id
            }) {
                Some(record) => record.payloads.push(assembled.data),
                None => records.push(StreamRecord {
                    seq: assembled.meta.sequence,
                    span: assembled.span,
                    stream_id: assembled.meta.stream_id,
                    subprotocol_id: assembled.meta.subprotocol_id,
                    reliable: assembled.meta.reliable,
                    origin_hash: assembled.meta.origin_hash,
                    channel_hash: assembled.meta.channel_hash,
                    payloads: vec![assembled.data],
                }),
            }
        }
        // `delivered` may already hold what the promotion above
        // released — a boundary that conceded a fire-and-forget
        // prefix unblocks records held behind it whether or not
        // this packet also completed one.
        if records.is_empty() && delivered.is_empty() {
            self.dispose_abandoned_groups();
            return;
        }

        // **One sequence-disposition model.** A stream's sequence
        // space is shared by every subprotocol that rides real
        // stream ids, and `subscribe` puts a reliable `0x0A00`
        // membership frame on the *channel's publisher stream* —
        // sequence zero of exactly the stream the following
        // publication uses. Reordering only the event plane left
        // that zero consumed on the wire and unconsumed by the
        // consumer, so the publication at sequence one was held
        // against a hole nothing could ever fill: a subscribe
        // followed by a publish on one channel never delivered,
        // with no loss anywhere. So every non-feedback subprotocol
        // advances the cursor when it is consumed.
        //
        // The exemption is **feedback**, not "control": the four
        // stream-control messages (window/ack/nack/reset) are the
        // credit and reliability loop itself, ride
        // `CONTROL_STREAM_ID`, and holding one behind a gap would
        // deadlock the stream it exists to unblock. That is the
        // same set `is_stream_control` exempts from receive
        // accounting, and the same distinction the native side
        // makes.
        //
        // Dispatch is therefore deferred per record, not per
        // packet: each record carries the subprotocol that put it
        // on the stream, so a publication released by a later
        // membership frame is still decoded as a publication — and
        // a reassembled group carries its first fragment's plane
        // and mode, so the packet that completes it cannot move it
        // to another plane or change how its stream treats a gap.
        self.deliver_records(peer, incarnation, now, records, delivered);
        // Whatever this arrival's reassembly gave up on is disposed
        // of after what did assemble is delivered: records released
        // in order stay in order, and the stream then ends typed.
        self.dispose_abandoned_groups();
    }

    /// Offer `records` to their streams' reorder buffers and deliver
    /// whatever comes out, in order.
    ///
    /// **A terminal overflow counts what its break leaves behind.**
    /// The records were assembled from this packet's events and are
    /// already acknowledged (`note_received` ran before the batch was
    /// built), so dropping them silently loses acknowledged payloads
    /// the sender will never resend — the same class the delivery
    /// loop's closed-consumer arm counts payload for payload. The
    /// overflowing stream ends typed in `fail_receive_half`; every
    /// record not yet iterated is suppressed **and counted**, never
    /// vanished.
    fn deliver_records(
        &mut self,
        peer: NodeId,
        incarnation: u64,
        now: Instant,
        records: Vec<StreamRecord>,
        mut delivered: Vec<StreamRecord>,
    ) {
        let mut records = records.into_iter();
        while let Some(record) = records.next() {
            if crate::session::is_stream_control(record.subprotocol_id) {
                delivered.push(record);
                continue;
            }
            let reliability = if record.reliable {
                Reliability::Reliable
            } else {
                Reliability::FireAndForget
            };
            let outcome = {
                let stream = self
                    .rx_streams
                    .entry((incarnation, record.stream_id))
                    .or_insert_with(|| RxStream::new(reliability));
                stream.accept(record, &self.counters)
            };
            match outcome {
                Ok(released) => delivered.extend(released),
                // Terminal. Everything released before it is
                // still in order and is still delivered; the
                // stream takes nothing more.
                Err(overflow) => {
                    self.fail_receive_half(peer, incarnation, overflow);
                    for skipped in records.by_ref() {
                        self.counters
                            .drop_n(DropReason::StreamFailed, skipped.payloads.len() as u64);
                    }
                    break;
                }
            }
        }
        for record in delivered {
            // A stream this leaf closed is delivered exactly like one
            // it never opened (`close_stream`).
            for payload in record.payloads.clone() {
                self.handle_event(peer, incarnation, &record, payload, now);
            }
        }
    }

    /// Apply the reassembly deadline, and dispose of what it took.
    ///
    /// One place, so the sweep and the ownership it surrenders can
    /// never be separated by an acknowledgement.
    fn sweep_reassemblies(&mut self, now: Instant) {
        self.reassembler.expire(now, &self.counters);
        self.dispose_abandoned_groups();
    }

    /// Disposition every group the reassembler gave up on — by its
    /// own mode's contract.
    ///
    /// **An acknowledged RELIABLE group is owned.** The receive path
    /// acknowledges a fragment's sequence before the group is
    /// complete — it has to, or the sender's window never opens —
    /// and that acknowledgement retires the sender's only copy.
    /// When a bound then ends the group, there is nothing left to
    /// rebuild from and no wire gap left to NACK, because the
    /// sequences were consumed. Counting the loss and returning
    /// leaves the consumer waiting forever on a stream that has
    /// stopped delivering with no event at all. So the stream ends
    /// here, named and typed, exactly as a reorder overflow does.
    ///
    /// **A fire-and-forget group is a permitted loss.** Its
    /// sequences were never retransmittable, so no acknowledgement
    /// took anything away, and an incomplete group is precisely the
    /// outcome its mode's contract allows. Applying
    /// complete-or-terminal to it made one expected fragment loss
    /// permanently fatal to every later message on that stream id —
    /// a policy strictly worse than the loss it was reacting to, and
    /// one nobody asked for. It is counted where it is reaped
    /// ([`DropReason::ReassemblyExpired`] and the other reassembly
    /// reasons) and the stream carries on.
    fn dispose_abandoned_groups(&mut self) {
        let abandoned = self.reassembler.take_abandoned();
        if abandoned.iter().all(|group| !group.reliable) {
            return;
        }
        // A group's scope is its session's incarnation, which is
        // process-unique, so this names one peer or none.
        let owners: Vec<(u64, NodeId)> = self
            .sessions
            .peers()
            .filter_map(|peer| self.sessions.get(peer).map(|s| (s.incarnation(), peer)))
            .collect();
        for group in abandoned {
            if !group.reliable {
                continue;
            }
            // The session that owned the scope is gone. Its whole
            // receive lifetime was retired with it and the
            // consumer was told about that, so there is no live
            // stream left to end.
            let Some((_, peer)) = owners.iter().find(|(inc, _)| *inc == group.scope) else {
                continue;
            };
            self.end_receive_half(
                *peer,
                group.scope,
                group.stream_id,
                StreamFailure::ReassemblyAbandoned,
            );
        }
    }

    /// End the receive half of one reliable stream, typed.
    ///
    /// The reorder bound was reached with the head gap still open.
    /// The cursor is dropped, the id is marked so nothing rebuilds
    /// one, and the consumer is told which stream ended — the whole
    /// point of [`LeafEvent::StreamFailed`] over a drop counter.
    fn fail_receive_half(
        &mut self,
        peer: NodeId,
        incarnation: u64,
        overflow: crate::stream::ReorderOverflow,
    ) {
        self.end_receive_half(
            peer,
            incarnation,
            overflow.stream_id,
            StreamFailure::ReorderOverflow,
        );
    }

    /// The one terminal receive-half transition, whatever reached
    /// it: cursor dropped, id latched against a rebuild, consumer
    /// told once.
    ///
    /// Once, because the latch is the guard: a stream that has
    /// already ended does not end again, so a burst of groups
    /// reaped together on one clock reading produces one event per
    /// stream rather than one per group.
    fn end_receive_half(
        &mut self,
        peer: NodeId,
        incarnation: u64,
        stream_id: u64,
        reason: StreamFailure,
    ) {
        if !self.recv_failed.insert((incarnation, stream_id)) {
            return;
        }
        self.rx_streams.remove(&(incarnation, stream_id));
        self.counters.drop_for(DropReason::StreamFailed);
        self.events.push(LeafEvent::StreamFailed {
            peer_node: peer,
            stream_id,
            reason,
        });
    }

    /// Queue the stream-window frame `peer` is owed for what just
    /// arrived, when either half of it has something new to say.
    ///
    /// One frame carries two independent facts, and they do **not**
    /// share a cadence.
    ///
    /// * `total_consumed` is **credit**. Credit is a volume, and one
    ///   grant per inbound packet — what the wire's receive
    ///   accounting offers — would double this leaf's packet count
    ///   for no gain. Half a window is the cadence: the sender still
    ///   has the other half in hand when the grant is minted, so
    ///   sustained traffic never stalls, and grants are
    ///   authoritative, so a skipped one is subsumed by the next.
    ///
    /// * `ack_seq` is the **cumulative acknowledgement**, and it is
    ///   not a volume. The peer's retransmit window prunes against
    ///   it and its congestion window is capped by what is still
    ///   unacked: a native sender cuts that window, which all
    ///   its streams share, when a packet's RTO elapses unacked
    ///   and retires the packet after `DEFAULT_MAX_RETRIES`
    ///   elapses, resetting the stream. nRPC bodies are ~100 bytes,
    ///   so a leaf that only spoke every half window (32 KiB) never
    ///   acknowledged at all — the anchor's reply stream stalled one
    ///   RTO into a conversation and its `serve_rpc` publish began
    ///   failing with backpressure. An advance of the ack position
    ///   therefore goes out at once.
    ///
    /// A fire-and-forget stream has no cumulative ack (`ack_seq` only
    /// names what was seen), so its frames keep the volume cadence.
    fn maybe_grant(&mut self, peer: NodeId, incarnation: u64, grant: StreamWindow) {
        let key = (incarnation, grant.stream_id);
        let acknowledged = self.acks_sent.get(&key).copied().unwrap_or(0);
        let named = NamedSeq::decode(grant.ack_seq);
        if !named.acknowledged || named.seq <= acknowledged {
            let last = self.grants_sent.get(&key).copied().unwrap_or(0);
            let threshold = self
                .sessions
                .get(peer)
                .and_then(|s| s.wire().try_stream(grant.stream_id))
                .map(|s| u64::from(s.rx_credit().window_bytes()) / 2)
                .unwrap_or(0)
                // A sender that opened the stream again sends no more than was
                // reported before, until it hears from this one.
                .min(if last > 0 { last / 2 } else { u64::MAX })
                .max(1);
            if grant.total_consumed.saturating_sub(last) < threshold {
                return;
            }
        }
        self.send_stream_window(peer, incarnation, grant);
    }

    /// Put one stream-window frame on the wire and record both
    /// watermarks it just made the peer's knowledge.
    ///
    /// The frame rides the control stream unreliably: it is
    /// authoritative (it carries the receiver's whole picture, not a
    /// delta), so the next one repairs a lost one, and retaining a
    /// retransmit descriptor for an ack would put the credit loop
    /// inside the machinery it exists to unblock.
    fn send_stream_window(&mut self, peer: NodeId, incarnation: u64, frame: StreamWindow) {
        let payload = frame.encode();
        if self
            .send_subprotocol(
                peer,
                net_wire::session::CONTROL_STREAM_ID,
                SUBPROTOCOL_STREAM_WINDOW,
                0,
                &payload,
                false,
            )
            .is_ok()
        {
            self.counters.credit_grant_sent();
            let key = (incarnation, frame.stream_id);
            self.grants_sent.insert(key, frame.total_consumed);
            let named = NamedSeq::decode(frame.ack_seq);
            let acknowledged = if named.acknowledged { named.seq } else { 0 };
            self.acks_sent.insert(key, acknowledged);
        }
    }

    /// One decoded event, dispatched under **the record's own**
    /// subprotocol rather than the arriving packet's: a record
    /// released from the reorder buffer was put there by a
    /// different frame than the one that unblocked it.
    fn handle_event(
        &mut self,
        peer: NodeId,
        incarnation: u64,
        record: &StreamRecord,
        payload: Bytes,
        now: Instant,
    ) {
        // The refusal NAMES the classification the dispatcher made: an
        // unknown subprotocol and an undecodable payload are different
        // degradations, and one event name for both contradicts the
        // counter that was just moved — a field report could not be
        // reconciled with a snapshot.
        let decoded = match dispatch::dispatch_event(record.subprotocol_id, payload, &self.counters)
        {
            Ok(decoded) => decoded,
            Err(reason) => {
                self.events.push(LeafEvent::Dropped { reason });
                return;
            }
        };
        match decoded {
            Decoded::Event(payload) => {
                self.handle_event_plane(peer, incarnation, record, payload);
            }
            Decoded::Announcement(bytes) | Decoded::Fold(bytes) => {
                self.ingest_announcement(&bytes);
            }
            Decoded::Part(bytes) => {
                self.ingest_capability_part(peer, &bytes, now);
            }
            Decoded::Repair(message) => {
                self.handle_capability_repair(peer, message, now);
            }
            Decoded::Signal(envelope) => {
                self.accept_signal(envelope, now);
            }
            // The wire crate owns the credit arithmetic and the
            // retransmit window; the leaf is the driver that feeds
            // them what arrives and puts what they produce on the
            // wire.
            Decoded::StreamWindow(grant) => {
                self.counters.credit_grant_received();
                let Some(session) = self.sessions.get(peer) else {
                    return;
                };
                if let Some(stream) = session.wire().try_stream(grant.stream_id) {
                    // Including the clamp against our own
                    // `tx_bytes_sent` watermark that stops a hostile
                    // grant underflowing it.
                    stream.apply_grant(grant.total_consumed, grant.ack_seq);
                } else {
                    session.wire().note_late_grant(&grant);
                }
                session.apply_ack(grant.stream_id, grant.ack_seq);
                self.flush_rpc_frames();
            }
            Decoded::StreamAck(ack) => {
                if let Some(session) = self.sessions.get(peer) {
                    session.apply_ack_ranges(&ack);
                }
            }
            Decoded::StreamNack(nack) => {
                let Some(session) = self.sessions.get(peer) else {
                    return;
                };
                let packets = session.nack_retransmits(&nack);
                for packet in packets {
                    self.counters.packet_out();
                    self.outbound.push_back(Outbound { peer, packet });
                }
            }
            Decoded::StreamResetAck(ack) => {
                if let Some(session) = self.sessions.get(peer) {
                    session.wire().on_stream_reset_ack(ack);
                }
            }
            Decoded::StreamReset(reset) => {
                // The peer's send half gave up on what is below
                // `resume_at` and may go on there. The wire's cursor
                // moves there (`NetSession::apply_stream_reset`), and
                // the consumer's has to move with it: one that started
                // over at zero held whatever came next behind a gap
                // that nothing fills.
                //
                // The stream's retained fragments go with it, and
                // that is not the same table: a reset starts a new
                // **receive lifetime** inside one session, while
                // reassembly is keyed only by incarnation, so a
                // head held from before the reset would otherwise
                // wait for an old delayed tail and complete after
                // it — delivering a payload from the lifetime that
                // just ended, against the fresh cursor, behind the
                // `PeerReset` the consumer was already given. Only
                // this stream's groups: another stream's are its
                // own lifetime, and the sequence-less control
                // groups belong to no stream at all.
                let mut released = None;
                if let Some(session) = self.sessions.get(peer) {
                    let incarnation = session.incarnation();
                    if !session.wire().apply_stream_reset(reset) {
                        // A repeat: acknowledged again, and nothing else.
                        return;
                    }
                    let stream = self
                        .rx_streams
                        .entry((incarnation, reset.stream_id))
                        .or_insert_with(|| RxStream::new(Reliability::FireAndForget));
                    let records = stream.resume_at(reset.resume_at, &self.counters);
                    released = Some((incarnation, records));
                    self.reassembler.retire_stream(
                        incarnation,
                        reset.stream_id,
                        reset.resume_at,
                        &self.counters,
                    );
                    // A fresh receive half is exactly what an
                    // overflow-terminated one needed, so this
                    // clears that verdict. The send half's is a
                    // different direction and is untouched.
                    self.recv_failed.remove(&(incarnation, reset.stream_id));
                }
                self.counters.drop_for(DropReason::StreamFailed);
                self.events.push(LeafEvent::StreamFailed {
                    peer_node: peer,
                    stream_id: reset.stream_id,
                    reason: StreamFailure::PeerReset,
                });
                if let Some((incarnation, records)) = released {
                    self.deliver_records(peer, incarnation, now, Vec::new(), records);
                }
            }
            // A leaf serves few membership requests — but it serves
            // them truthfully. A caller's `ensure_reply_subscription`
            // AWAITS the Ack for its `<service>.replies.<origin>`
            // Subscribe (3 attempts, 5 s apart) before it will send a
            // REQUEST, so dropping the frame here (the pre-fix
            // `Decoded::Membership(_) => {}`) killed every org call
            // whose provider is a leaf at the caller's
            // membership-ack timeout. The core's
            // `handle_membership_message` arm is the contract:
            // authorize, roster, ack.
            Decoded::Membership(msg) => self.handle_membership(peer, msg),
        }
    }

    /// The membership plane's Ack side: the `Ack` answering a
    /// `0x0A00` request this leaf sent.
    ///
    /// **Correlated by the nonce `subscribe`/`unsubscribe` returned,
    /// and surfaced distinctly.** The Ack is the protocol's own
    /// "admitted or refused" — the correlation was designed into the
    /// wire (`Channel::subscribe_payload`'s echoed nonce) and until
    /// now discarded here, which made an anchor-side refusal
    /// indistinguishable from success: the local registration claimed
    /// a membership the anchor never granted, `call()` proceeded, and
    /// the reply stranded to a bare deadline with no event and no
    /// counter. So an admission moves `membership_admitted`, a
    /// refusal moves [`DropReason::MembershipRefused`] **and** a
    /// [`LeafEvent::Dropped`] — and a refused **Subscribe** takes the
    /// claim back: `stream_kinds` gives up the channel registration
    /// exactly as `unsubscribe` would, and the nRPC plane's claim
    /// (`reply_subscriptions` / `rpc_reply_carriers`) goes too, so
    /// the next call re-subscribes instead of stranding its reply on
    /// a membership the anchor refused.
    ///
    /// A refusal that can no longer be correlated is still surfaced
    /// (a refusal is always news); an uncorrelated admission is stale
    /// good news and is ignored.
    fn handle_membership_ack(
        &mut self,
        from: NodeId,
        nonce: u64,
        accepted: bool,
        reason: Option<AckReason>,
    ) {
        // The Ack must answer a request this leaf made TO THIS PEER:
        // nonces are node-global, and honouring one echoed by another
        // peer would let that peer move a membership it has nothing
        // to do with.
        let ours = self
            .pending_memberships
            .get(&nonce)
            .copied()
            .filter(|pending| pending.peer == from);
        let Some(pending) = ours else {
            if !accepted {
                self.counters.drop_for(DropReason::MembershipRefused);
                self.events.push(LeafEvent::Dropped {
                    reason: DropReason::MembershipRefused,
                });
            }
            return;
        };
        self.pending_memberships.remove(&nonce);
        if accepted {
            self.counters.membership_admitted();
            return;
        }
        self.counters.drop_for(DropReason::MembershipRefused);
        self.events.push(LeafEvent::Dropped {
            reason: DropReason::MembershipRefused,
        });
        if pending.kind == MembershipKind::Subscribe {
            // The anchor refused the membership, so the claim is not
            // one this leaf holds — but only the claim THIS request
            // created. The registration is stamped with the nonce of
            // the request that created it
            // (`LeafNode::channel_claims`), so when two registrations
            // of one channel id overlap and the earlier request's Ack
            // is the refusal, the earlier refusal finds a newer stamp
            // and takes back nothing: rolling back by key alone
            // removed the LATER registration's claim — and could
            // retire an nRPC reply-carrier reservation re-established
            // after an earlier refusal — while the anchor admitted
            // the surviving Subscribe, leaving the channel's later
            // payloads to dispatch `Dropped { UnknownCall }`.
            let key = (from, pending.stream_id);
            if self.channel_claims.get(&key).copied() == Some(nonce) {
                self.channel_claims.remove(&key);
                if self.stream_kinds.get(&key) == Some(&StreamKind::Channel) {
                    self.stream_kinds.remove(&key);
                }
                if self.rpc_reply_carriers.remove(&key) {
                    self.reply_subscriptions.remove(&(from, pending.canonical));
                    // The calls already waiting on this carrier can no
                    // longer be answered: their reply plane was just
                    // refused. Fail them typed NOW (§23 audit) — pre-
                    // audit they waited out their full deadline and
                    // ended `Timeout`, which blames the provider's
                    // latency for what was a refusal.
                    let status = match reason {
                        Some(AckReason::Unauthorized) => RpcStatus::Unauthorized,
                        _ => RpcStatus::NotFound,
                    };
                    let message = format!(
                        "the provider refused this caller's reply subscription ({reason:?})"
                    );
                    self.calls.fail_carrier(
                        from,
                        pending.stream_id,
                        RpcError::Refused {
                            status: status.to_wire(),
                            message: message.clone(),
                        },
                    );
                    self.org_calls.fail_carrier(
                        from,
                        pending.stream_id,
                        StreamTerminal::Refused {
                            status,
                            body: Bytes::from(message),
                        },
                    );
                }
            }
        }
    }

    /// An event-plane frame: an nRPC reply for one of our calls, or
    /// an application message.
    ///
    /// **Which of the two is decided by PLANE OWNERSHIP, never by
    /// the payload.** One event-plane subprotocol carries both, and
    /// the two earlier attempts to tell them apart both read the
    /// bytes:
    ///
    /// 1. *Parse it as a reply first.* That is not a discrimination,
    ///    it is a guess against application-chosen bytes, and it
    ///    lost data: `DISPATCH_RPC_DEADLINE_EXCEEDED` is the single
    ///    byte `0x13` at offset 0 of a frame with **no body at
    ///    all**, so every application payload of 24 B or more whose
    ///    first byte happened to be `0x13` decoded as a complete
    ///    deadline reply, went to the call table, matched no call,
    ///    and was counted away — acknowledged on the wire and never
    ///    delivered. The browser matrix showed it as one payload in
    ///    twelve missing from a reliable stream with
    ///    `unknown_call: 1` and every other counter at zero, at the
    ///    12-in-256 rate a burst of twelve consecutive first bytes
    ///    predicts; a subscribed channel was losing 1 message in
    ///    256 the same way, with the same single counter to show
    ///    for it.
    /// 2. *Also require the frame to name its own carrier* — the
    ///    route at offset 24..32 having `route_stream_id` equal to
    ///    the arrival stream. Narrower, and still the payload
    ///    deciding: bytes that are self-consistent are not an
    ///    identity. Opaque application bytes that begin `0x13` and
    ///    carry their own channel's canonical route — a forwarder
    ///    relaying RPC-shaped records, a log frame, a fixture —
    ///    satisfy it deterministically, with no hash collision and
    ///    nothing forged, and were refused as `UnknownCall`.
    ///
    /// So the question is not *what do these bytes look like* but
    /// **whose plane sent them**, and that is answered before the
    /// payload is touched. The nRPC plane's receive-side identity is
    /// the set of reply carriers it subscribed to for its own calls
    /// ([`LeafNode::rpc_reply_carriers`], written only by
    /// [`LeafNode::ensure_reply_subscription`]). A frame on one of
    /// those carriers is RPC-plane traffic; a frame on anything else
    /// is application bytes, delivered byte-exact whatever they look
    /// like. Nothing deliverable is turned away, because
    /// [`LeafNode::call`] registers the carrier **before** it
    /// registers the call, and
    /// [`CallTable::deliver`](crate::rpc::CallTable::deliver)
    /// accepts only a pending entry whose `carrier_stream_id` is
    /// that same derivation — so every reply the call table can
    /// accept arrives on a carrier this set holds.
    ///
    /// The route and carrier checks below are **kept**, unchanged,
    /// for the frames that genuinely are RPC: plane ownership says
    /// which plane a frame belongs to, those checks say which *call*
    /// within it. This replaces the sniffing; it relaxes no fencing.
    fn handle_event_plane(
        &mut self,
        peer: NodeId,
        incarnation: u64,
        record: &StreamRecord,
        payload: Bytes,
    ) {
        // Which plane owns this carrier is settled BEFORE the payload
        // is read (`dispatch::plane_for`): application bytes, the
        // caller's nRPC replies, or the nRPC traffic of a service this
        // leaf SERVES. Exactly one owner per carrier, registered at
        // subscription time.
        match dispatch::plane_for(
            self.rpc_reply_carriers.contains(&(peer, record.stream_id)),
            self.served_carriers.contains_key(&(peer, record.stream_id)),
        ) {
            dispatch::Plane::ServedRpc => {
                self.handle_served_plane(peer, incarnation, record, payload);
                return;
            }
            dispatch::Plane::Application => {
                match self.classify(peer, record.stream_id) {
                    StreamKind::Stream => self.events.push(LeafEvent::StreamData {
                        peer_node: peer,
                        incarnation,
                        stream_id: record.stream_id,
                        seq: record.seq,
                        payload,
                    }),
                    StreamKind::Channel => self.events.push(LeafEvent::ChannelMessage {
                        channel_hash: record.channel_hash,
                        origin_hash: record.origin_hash,
                        payload,
                    }),
                }
                return;
            }
            dispatch::Plane::CallerRpc => {}
        }
        let Some((payload, _)) =
            self.assemble_rpc_frame(peer, incarnation, record.stream_id, true, payload)
        else {
            return;
        };
        let reply = match rpc_wire::decode_reply_frame(payload.clone()) {
            Ok(Some(frame)) => rpc_wire::decode_route(&payload)
                .filter(|route| route_stream_id(*route) == record.stream_id)
                .map(|route| (frame, route)),
            // Well-formed but not the client half, or not an nRPC
            // frame at all.
            Ok(None) | Err(_) => None,
        };
        let Some((frame, reply_route)) = reply else {
            // A reply carrier is not an application surface: this
            // leaf subscribed to it to be answered, and an answer is
            // the only thing that rides it. A frame here that is not
            // one is refused out loud rather than handed to a
            // consumer as a channel message it cannot interpret.
            self.drop_counted(DropReason::UnknownCall);
            return;
        };
        // What a reply must present to be *this* call's reply: the
        // authenticated peer it arrived from, the incarnation of
        // that session, the canonical reply route the frame
        // declares, **and the channel that actually carried it**.
        // The route field alone is a self-declared claim — a
        // contacted peer can stamp the expected reply route inside
        // a RESPONSE it publishes on any channel at all, and
        // before this the pending call completed on that unrelated
        // carrier. Four facts now, all checked before the entry is
        // removed.
        //
        // **Forwarded logical origin, stated rather than
        // assumed.** The carrier is bound by the *stream id* the
        // reply channel derives, not by the publisher: an anchor
        // forwarding a service's RESPONSE is the transport anchor,
        // and the service's own `origin_hash` travels inside the
        // frame. So the transport peer proves who handed the frame
        // over, the carrier stream proves which channel it was
        // published on, and neither is treated as proof of who
        // *produced* it. Equating the transport anchor with the
        // logical publisher would break every routed call;
        // equating an inner claim with the carrier is what let the
        // wrong channel answer.
        //
        // **A reply nothing can be done with is refused out
        // loud.** Both arms below consume a payload that was
        // already acknowledged to its sender, so both count and
        // raise [`LeafEvent::Dropped`]: a counter alone is a rate
        // nobody is watching, and a post-acknowledgement discard
        // the consumer cannot observe is precisely how the loss
        // above stayed invisible for three rounds.
        // The incarnation is the arriving packet's own, handed in by
        // the caller: it is the session the packet was opened on,
        // which is the only session this frame can be a reply
        // within. Re-reading the table here would answer the same
        // question twice and give the wrong answer if it ever
        // stopped agreeing.
        let presented = CallOwner {
            peer,
            incarnation,
            reply_route,
            carrier_stream_id: record.stream_id,
        };
        // The streaming caller's per-shape tables first — a routing
        // peek, then the matched-before-removal re-check inside
        // `on_*` — and the unary table second. The two tables draw
        // from opposite half-spaces of the id space
        // (`StreamCallRegistry::new`), so the peek cannot misroute a
        // sibling table's call.
        let streaming_call_id = match &frame {
            RpcFrame::Response { call_id, .. } | RpcFrame::DeadlineExceeded { call_id } => {
                Some(*call_id)
            }
            RpcFrame::RequestGrant(grant) => Some(grant.call_id),
            RpcFrame::Request(_)
            | RpcFrame::Cancel { .. }
            | RpcFrame::StreamGrant { .. }
            | RpcFrame::RequestChunk(_) => None,
        };
        if let Some(call_id) = streaming_call_id {
            if self.org_calls.owns(presented, call_id) {
                let delivered = match frame {
                    RpcFrame::Response { payload, .. } => {
                        self.org_calls.on_response(presented, call_id, payload)
                    }
                    RpcFrame::DeadlineExceeded { .. } => {
                        self.org_calls.on_deadline_frame(presented, call_id)
                    }
                    RpcFrame::RequestGrant(grant) => {
                        self.org_calls
                            .on_grant(presented, grant.call_id, grant.credits)
                    }
                    RpcFrame::Request(_)
                    | RpcFrame::Cancel { .. }
                    | RpcFrame::StreamGrant { .. }
                    | RpcFrame::RequestChunk(_) => false,
                };
                if delivered {
                    self.pump_org_frames();
                } else {
                    self.drop_counted(DropReason::UnknownCall);
                }
                return;
            }
        }
        if !self.calls.deliver(frame, presented, &self.counters) {
            // `deliver` owns the counter; this is the event half
            // of the same refusal.
            self.events.push(LeafEvent::Dropped {
                reason: DropReason::UnknownCall,
            });
        }
    }

    /// What `stream_id` is, for `peer`.
    ///
    /// The registry answers first: an id this leaf opened as a
    /// stream, or subscribed to / published on as a channel, is what
    /// it registered. For an id the leaf has never named — a stream
    /// or channel the peer originated — the derivation decides, and
    /// the discriminating fact is **bit 48**, not bit 49:
    /// `MeshNode::publish_stream_id` sets bit 48 on every channel
    /// publication, while `stream_id_from_label` masks bits 48 and
    /// above out of its hash before setting bit 49. Bit 49 alone is
    /// not a namespace — roughly half of all channel hashes already
    /// carry it, which is exactly how an ordinary subscribed channel
    /// came out as `StreamData`.
    fn classify(&self, peer: NodeId, stream_id: u64) -> StreamKind {
        if let Some(kind) = self.stream_kinds.get(&(peer, stream_id)) {
            return *kind;
        }
        if stream_id & crate::channel::PUBLISH_STREAM_DISCRIMINATOR != 0 {
            StreamKind::Channel
        } else if stream_id & crate::stream::LEAF_STREAM_DISCRIMINATOR != 0 {
            StreamKind::Stream
        } else {
            StreamKind::Channel
        }
    }

    /// A `0x0D02` envelope: verify against the announcement we hold
    /// for the sender, then admit it once.
    ///
    /// `true` means admitted and [`LeafEvent::Signal`] was pushed;
    /// `false` means refused, with [`LeafEvent::Dropped`] pushed and
    /// either [`DropReason::SignalRejected`] or, under replay-set
    /// capacity pressure, [`DropReason::SignalCapacityRefused`]
    /// counted.
    ///
    /// **Public because the control plane is the other carrier.**
    /// §9 routes signalling through
    /// [`ControlPlane::signal`](crate::control_plane::ControlPlane::signal),
    /// not the data path, so an envelope can arrive without ever
    /// passing through the dispatcher. One implementation serves
    /// both carriers: a parallel one behind the control plane would
    /// be weaker than this one the first time a step was forgotten,
    /// and the four steps are the whole security argument —
    ///
    /// 1. an announcement must exist for `envelope.from`, or there
    ///    is nothing to verify against and accepting would make the
    ///    carrier trusted (§5 Layer 1: key discovery precedes
    ///    signalling in both the native and the serverless world);
    /// 2. [`signal::verify`] — the signature, `to == self_node`,
    ///    and both ends of the `not_after` window;
    /// 3. [`SeenSignals::admit_checked`] — one
    ///    `(from, dialog, kind, payload)` per window, so an observer
    ///    cannot re-offer a still-valid envelope and restart an
    ///    abandoned dialog, and a full replay set refuses **new**
    ///    work rather than forgetting a record it still needs;
    /// 4. any failure counts and surfaces, never silently drops.
    ///
    /// `now` is accepted and unused: the window is wall-clock
    /// (`not_after` is unix seconds) while the caller's reading is
    /// monotonic. Keeping the parameter means the signature does
    /// not change when a caller starts threading one clock read
    /// through a batch.
    pub fn accept_signal(&mut self, envelope: SignalEnvelope, _now: Instant) -> bool {
        let now_secs = clock::now_unix_secs();
        let Some(announcement) = self.announcements.get(envelope.from) else {
            // Step 1.
            self.reject_signal();
            return false;
        };
        let Ok(entity_bytes) = unhex(&announcement.entity_id) else {
            self.reject_signal();
            return false;
        };
        let Ok(entity_id) = <[u8; 32]>::try_from(entity_bytes.as_slice()) else {
            self.reject_signal();
            return false;
        };
        // Step 2.
        if signal::verify(&envelope, &entity_id, self.identity.node_id(), now_secs).is_err() {
            self.reject_signal();
            return false;
        }
        // Step 3. The two refusals are different facts and are
        // counted apart: a replay is a thing this leaf has already
        // acted on, while a capacity refusal is an envelope nothing
        // is wrong with, refused because admitting it would mean
        // forgetting a replay record that is still inside its own
        // validity window.
        match self.seen_signals.admit_checked(&envelope, now_secs) {
            signal::SignalAdmission::Fresh => {}
            signal::SignalAdmission::Replay => {
                self.reject_signal();
                return false;
            }
            signal::SignalAdmission::AtCapacity => {
                self.drop_counted(DropReason::SignalCapacityRefused);
                return false;
            }
        }
        self.events.push(LeafEvent::Signal(envelope));
        true
    }

    fn reject_signal(&mut self) {
        self.drop_counted(DropReason::SignalRejected);
    }

    /// Refuse one arrival: count it **and** tell the consumer.
    ///
    /// Both halves, always, because they answer different
    /// questions — the counter is the rate, the event is the
    /// occurrence — and a refusal with only one of them is how a
    /// dropped payload goes unnoticed.
    fn drop_counted(&mut self, reason: DropReason) {
        self.counters.drop_for(reason);
        self.events.push(LeafEvent::Dropped { reason });
    }

    /// Sign an outbound signalling envelope for `peer`.
    ///
    /// The control plane carries it; no session with `peer` is
    /// needed, which is the whole point of the envelope.
    pub fn sign_signal(
        &self,
        peer: NodeId,
        dialog: u64,
        kind: crate::control_plane::SignalKind,
        payload: Vec<u8>,
    ) -> SignalEnvelope {
        signal::sign(
            &self.identity,
            peer,
            dialog,
            kind,
            payload,
            clock::now_unix_secs() + signal::MAX_SIGNAL_LIFETIME_SECS / 2,
        )
    }
}

/// What the wall clock showed at `at`, given what it shows now.
fn unix_nanos_of(at: Instant, now_unix_ns: u64) -> u64 {
    let ago = clock::now().saturating_duration_since(at).as_nanos();
    now_unix_ns.saturating_sub(u64::try_from(ago).unwrap_or(u64::MAX))
}

/// The stream id an nRPC frame for `route` rides.
fn route_stream_id(route: u64) -> u64 {
    crate::channel::publish_stream_id(route)
}

/// Map a streaming-open refusal to the leaf's typed errors, keeping
/// the core's verbatim guard messages where they exist.
fn map_open_error(e: CallOpenError) -> LeafError {
    match e {
        CallOpenError::ZeroWindow => LeafError::Rpc(RpcError::Malformed(
            "stream_window_initial/request_window_initial must be None or >= 1; Some(0) deadlocks \
             the pump"
                .to_string(),
        )),
        CallOpenError::TooManyCalls => LeafError::Rpc(RpcError::Refused {
            status: RpcStatus::Backpressure.to_wire(),
            message: "this leaf already holds its streaming calls in flight".to_string(),
        }),
        CallOpenError::Mint(err) => {
            LeafError::Rpc(RpcError::Malformed(format!("org admission mint: {err:?}")))
        }
    }
}

/// Standard padded base64, which is what the TS wrapper decodes.
fn base64(bytes: &[u8]) -> String {
    use base64::Engine as _;
    base64::engine::general_purpose::STANDARD.encode(bytes)
}

fn json_string(s: &str) -> String {
    serde_json::Value::String(s.to_string()).to_string()
}

fn json_string_or_null(s: Option<&str>) -> String {
    match s {
        Some(s) => json_string(s),
        None => "null".to_string(),
    }
}

#[cfg(test)]
#[path = "node_parts_tests.rs"]
mod parts_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::control_plane::SignalKind;
    use crate::identity::EntityKeypair;
    use crate::rpc_wire::{EventMeta, RpcStatus, DISPATCH_RPC_RESPONSE};
    use net_wire::crypto::{handshake_prologue, NoiseHandshake, StaticKeypair};
    use net_wire::parsed_packet::ParsedPacket;
    use net_wire::pool::PacketBuilder;
    use net_wire::protocol::{EventFrame, PacketFlags};
    use net_wire::session::NetSession;

    const ANCHOR: NodeId = 0xAAAA_BBBB_CCCC_DDDD;
    const PSK: [u8; 32] = [0x4B; 32];

    fn identity(seed: u8) -> LeafIdentity {
        LeafIdentity::from_secrets(EntityKeypair::from_secret([seed; 32]), [seed ^ 0xFF; 32])
    }

    fn anchor_static() -> StaticKeypair {
        let secret = x25519_dalek::StaticSecret::from([7u8; 32]);
        let public = x25519_dalek::PublicKey::from(&secret);
        StaticKeypair::from_keys([7u8; 32], *public.as_bytes())
    }

    /// A node with a live session against a real responder session,
    /// which is what lets the whole receive path run natively.
    fn connected() -> (LeafNode, NetSession) {
        let mut node = LeafNode::new(identity(0x11), 0x1000);
        let anchor_key = anchor_static();
        let prologue = handshake_prologue(
            crate::session::routing_id(node.node_id()),
            crate::session::routing_id(ANCHOR),
        );
        let mut responder = NoiseHandshake::responder_with_prologue(&PSK, &anchor_key, &prologue)
            .expect("responder");

        let msg1 = node
            .begin_handshake(ANCHOR, &PSK, anchor_key.public_key(), 0)
            .expect("msg1");
        let parsed = ParsedPacket::parse(msg1, rtc_addr(0, 1)).expect("parses");
        responder.read_message(&parsed.payload).expect("reads msg1");
        let msg2 = responder.write_message(&[]).expect("msg2");
        let msg2_packet = PacketBuilder::new(&[0u8; 32], 0).build_handshake(&msg2);

        node.set_peer_rtc_addr(ANCHOR, Some("198.51.100.7:4433".into()));
        node.complete_handshake(ANCHOR, &msg2_packet)
            .expect("install");
        let keys = responder.into_session_keys().expect("keys");
        (node, NetSession::new(keys, rtc_addr(1, 1), 2, false))
    }

    /// Build a packet the anchor would send, so the node's whole
    /// inbound path is exercised.
    fn anchor_packet(
        anchor: &NetSession,
        stream_id: u64,
        subprotocol_id: u16,
        channel_hash: u16,
        reliable: bool,
        payload: &[u8],
    ) -> Bytes {
        anchor.open_stream_with(stream_id, reliable, 1);
        let seq = anchor.get_or_create_stream(stream_id).next_tx_seq();
        let events = [Bytes::copy_from_slice(payload)];
        let mut builder = anchor.thread_local_pool().get();
        builder.set_channel_hash(channel_hash);
        builder.set_origin_hash(0xFEED_FACE_0000_0001);
        builder.build_subprotocol(
            stream_id,
            seq,
            &events,
            if reliable {
                PacketFlags::RELIABLE
            } else {
                PacketFlags::NONE
            },
            subprotocol_id,
        )
    }

    /// Decrypt one packet the leaf built, as the anchor would.
    fn decrypt(anchor: &NetSession, parsed: &ParsedPacket) -> Bytes {
        let aad = parsed.header.aad();
        let counter = u64::from_le_bytes(parsed.header.nonce[4..12].try_into().expect("nonce"));
        anchor
            .rx_cipher()
            .decrypt_to_bytes(counter, &aad, parsed.payload.clone())
            .expect("the anchor decrypts")
    }

    #[test]
    fn the_handshake_emits_a_connected_event_carrying_the_published_rtc_addr() {
        let (mut node, _anchor) = connected();
        assert!(node.has_session(ANCHOR));
        let events = node.drain_events();
        assert_eq!(
            events,
            vec![LeafEvent::Connected {
                node_id: node.node_id(),
                peer_node: ANCHOR,
                rtc_addr: Some("198.51.100.7:4433".into()),
                rtc_addrs: Vec::new(),
            }],
            "the rtc_addr is the datum the UdpBlocked correction needs"
        );
        assert!(
            !events[0].to_json().contains("rtc_addrs"),
            "a single-stack anchor's event is unchanged: no rtc_addrs key"
        );
        let json = events[0].to_json();
        assert!(json.contains("\"type\":\"connected\""), "{json}");
        assert!(
            json.contains(&format!("\"node_id\":\"{}\"", node.node_id())),
            "u64s must cross as decimal strings: {json}"
        );
        assert!(
            json.contains("\"rtc_addr\":\"198.51.100.7:4433\""),
            "{json}"
        );
    }

    /// A dual-stack anchor's `connected` event carries every published
    /// endpoint, primary first, so the STUN probe can aim at all of
    /// them; `rtc_addr` stays the primary.
    #[test]
    fn a_dual_stack_anchors_connected_event_lists_every_endpoint() {
        let event = LeafEvent::Connected {
            node_id: 7,
            peer_node: ANCHOR,
            rtc_addr: Some("203.0.113.7:7101".into()),
            rtc_addrs: vec!["203.0.113.7:7101".into(), "[2001:db8::7]:7101".into()],
        };
        let json: serde_json::Value = serde_json::from_str(&event.to_json()).expect("valid JSON");
        assert_eq!(json["rtc_addr"], "203.0.113.7:7101");
        assert_eq!(
            json["rtc_addrs"],
            serde_json::json!(["203.0.113.7:7101", "[2001:db8::7]:7101"])
        );
    }

    /// The full outbound path: a publish is one packet whose header
    /// carries the derived stream id and channel hint, and whose
    /// payload is the caller's bytes verbatim.
    #[test]
    fn a_publish_rides_the_derived_stream_and_carries_the_payload_verbatim() {
        let (mut node, anchor) = connected();
        node.publish(ANCHOR, "sensors/lidar", b"frame bytes")
            .expect("publish");
        let out = node.take_outbound();
        assert_eq!(out.len(), 1, "one Batch per packet");
        assert_eq!(out[0].peer, ANCHOR);

        let parsed = ParsedPacket::parse(out[0].packet.clone(), rtc_addr(0, 1)).expect("parses");
        let channel = Channel::new("sensors/lidar").expect("valid");
        assert_eq!(parsed.header.stream_id, channel.publish_stream_id());
        assert_eq!(parsed.header.channel_hash, channel.wire_hash());
        assert_eq!(parsed.header.subprotocol_id, 0, "the event plane");
        assert_eq!(
            parsed.header.origin_hash,
            node.identity().origin_hash(),
            "the receiver maps this back to our node id"
        );

        let aad = parsed.header.aad();
        let counter = u64::from_le_bytes(parsed.header.nonce[4..12].try_into().expect("nonce"));
        let plain = anchor
            .rx_cipher()
            .decrypt_to_bytes(counter, &aad, parsed.payload.clone())
            .expect("the anchor decrypts");
        let events = EventFrame::read_events(plain, parsed.header.event_count);
        assert_eq!(&events[0][..], b"frame bytes", "no added framing");
    }

    #[test]
    fn a_subscribe_goes_out_under_the_membership_subprotocol() {
        let (mut node, _anchor) = connected();
        let nonce = node
            .subscribe(ANCHOR, "net.mesh.enroll.replies.0000000000000001")
            .expect("subscribe");
        assert_eq!(nonce, 1);
        let out = node.take_outbound();
        let parsed = ParsedPacket::parse(out[0].packet.clone(), rtc_addr(0, 1)).expect("parses");
        assert_eq!(parsed.header.subprotocol_id, 0x0A00);
    }

    /// A release rides the same `0x0A00` plane as the subscribe and
    /// carries a real `Unsubscribe`.
    ///
    /// The payload is **decrypted and decoded**, not merely counted.
    /// Asserting the subprotocol id and the nonce would pass just as
    /// happily if this sent a `Subscribe` on the release path — which
    /// is the one mistake a release is likely to make — so the oracle
    /// has to name the message it expects.
    #[test]
    fn an_unsubscribe_goes_out_as_a_membership_release_not_a_subscribe() {
        let (mut node, anchor) = connected();
        let channel = "net.mesh.enroll.replies.0000000000000001";
        node.subscribe(ANCHOR, channel).expect("subscribe");
        let _ = node.take_outbound();

        let nonce = node.unsubscribe(ANCHOR, channel).expect("unsubscribe");
        assert_eq!(nonce, 2, "the release takes the next nonce, not the first");
        let out = node.take_outbound();
        assert_eq!(out.len(), 1, "one release frame");

        let parsed = ParsedPacket::parse(out[0].packet.clone(), rtc_addr(0, 1)).expect("parses");
        assert_eq!(parsed.header.subprotocol_id, 0x0A00, "the membership plane");
        let wire = Channel::new(channel).expect("valid");
        assert_eq!(parsed.header.stream_id, wire.publish_stream_id());

        let aad = parsed.header.aad();
        let counter = u64::from_le_bytes(parsed.header.nonce[4..12].try_into().expect("nonce"));
        let plain = anchor
            .rx_cipher()
            .decrypt_to_bytes(counter, &aad, parsed.payload.clone())
            .expect("the anchor decrypts");
        let frames = EventFrame::read_events(plain, parsed.header.event_count);
        let membership =
            net_wire::channel::membership::decode(&frames[0]).expect("a membership message");
        match membership {
            net_wire::channel::membership::MembershipMsg::Unsubscribe {
                channel: named,
                nonce: echoed,
            } => {
                assert_eq!(
                    named.as_str(),
                    channel,
                    "it names the channel being released"
                );
                assert_eq!(echoed, nonce, "and the nonce the Ack will echo");
            }
            other => panic!("a release must encode Unsubscribe, got {other:?}"),
        }
    }

    /// The release is what stops the channel being claimed, and the
    /// observable is the classification the receive path uses — not
    /// the frame going out, which a broken implementation would also
    /// produce.
    #[test]
    fn a_released_channel_is_no_longer_claimed_as_channel_traffic() {
        let (mut node, _anchor) = connected();
        let channel = "net.mesh.enroll.replies.0000000000000001";
        let stream_id = Channel::new(channel).expect("valid").publish_stream_id();

        node.subscribe(ANCHOR, channel).expect("subscribe");
        assert_eq!(
            node.stream_kinds.get(&(ANCHOR, stream_id)),
            Some(&StreamKind::Channel),
            "a subscribe claims the channel's id"
        );

        node.unsubscribe(ANCHOR, channel).expect("unsubscribe");
        assert_eq!(
            node.stream_kinds.get(&(ANCHOR, stream_id)),
            None,
            "a release gives the claim up, so a later frame there is not \
             dispatched to a consumer that asked to stop"
        );
    }

    /// A call goes out as `EventMeta ‖ route ‖ payload` and its reply
    /// resolves the caller's future.
    #[test]
    fn a_call_round_trips_and_resolves_the_callers_future() {
        let (mut node, anchor) = connected();
        let mut rx = node
            .call(ANCHOR, "net.mesh.enroll", b"join request", Some(5_000))
            .expect("call");
        let out = node.take_outbound();
        // TWO packets: the reply-channel Subscribe, then the
        // REQUEST. MergedRunner's defect 1 was this first packet
        // missing — the anchor forwards a RESPONSE only to
        // subscribers, so the handler ran and the reply stranded,
        // and the caller saw a bare deadline.
        assert_eq!(out.len(), 2, "a first call must subscribe before it asks");
        let subscribe = ParsedPacket::parse(out[0].packet.clone(), rtc_addr(0, 1)).expect("parses");
        assert_eq!(
            subscribe.header.subprotocol_id, 0x0A00,
            "the membership frame must be ordered ahead of the REQUEST"
        );

        // Read the call_id off the wire, exactly as the anchor would.
        let parsed = ParsedPacket::parse(out[1].packet.clone(), rtc_addr(0, 1)).expect("parses");
        let aad = parsed.header.aad();
        let counter = u64::from_le_bytes(parsed.header.nonce[4..12].try_into().expect("nonce"));
        let plain = anchor
            .rx_cipher()
            .decrypt_to_bytes(counter, &aad, parsed.payload.clone())
            .expect("decrypts");
        let frames = EventFrame::read_events(plain, parsed.header.event_count);
        let meta = EventMeta::from_bytes(&frames[0]).expect("meta");
        assert_eq!(meta.dispatch, crate::rpc_wire::DISPATCH_RPC_REQUEST);
        let request_channel = Channel::new("net.mesh.enroll.requests").expect("valid");
        assert_eq!(
            rpc_wire::decode_route(&frames[0]),
            Some(request_channel.canonical()),
            "the route discriminator selects exactly one dispatcher"
        );
        assert_eq!(parsed.header.stream_id, request_channel.publish_stream_id());

        // The anchor answers on the reply channel.
        let reply_name = node.reply_channel_for("net.mesh.enroll").expect("name");
        let reply = Channel::new(&reply_name).expect("valid");
        let mut response = Vec::new();
        response.extend_from_slice(
            &EventMeta::new(DISPATCH_RPC_RESPONSE, 0, 1, meta.seq_or_ts, 0).to_bytes(),
        );
        response.extend_from_slice(&reply.canonical().to_le_bytes());
        response.extend_from_slice(&RpcStatus::Ok.to_wire().to_le_bytes());
        response.push(0);
        response.extend_from_slice(&4u32.to_le_bytes());
        response.extend_from_slice(b"NMO1");

        let packet = anchor_packet(
            &anchor,
            reply.publish_stream_id(),
            0,
            reply.wire_hash(),
            true,
            &response,
        );
        node.on_datagram(ANCHOR, packet, clock::now());

        let outcome = rx
            .try_recv()
            .expect("the sender is alive")
            .expect("resolved");
        assert_eq!(outcome.expect("Ok"), Bytes::from_static(b"NMO1"));
        assert_eq!(node.counters().total_drops(), 0);
    }

    /// **The cadence, which is the other half of defect 1's fix.**
    ///
    /// Subscribing per call would be correct and unusable: a
    /// membership frame per call is traffic §2's admission should
    /// refuse under load. Subscribing once and never again after a
    /// reconnect would be the original bug with extra steps, because
    /// the anchor's roster entry dies with the session. Both
    /// properties in one test.
    #[test]
    fn the_reply_channel_is_subscribed_once_per_service_and_again_after_a_reconnect() {
        let (mut node, _anchor) = connected();
        node.drain_events();

        let _first = node
            .call(ANCHOR, "app.orders", b"a", Some(60_000))
            .expect("call");
        assert_eq!(
            node.take_outbound().len(),
            2,
            "the first call subscribes then asks"
        );

        let _second = node
            .call(ANCHOR, "app.orders", b"b", Some(60_000))
            .expect("call");
        assert_eq!(
            node.take_outbound().len(),
            1,
            "a second call on the same service must NOT re-subscribe"
        );

        // A different service is a different reply channel.
        let _other = node
            .call(ANCHOR, "app.invoices", b"c", Some(60_000))
            .expect("call");
        assert_eq!(
            node.take_outbound().len(),
            2,
            "each service has its own reply channel"
        );

        // The session dies: the anchor's roster entry died with it,
        // so a reconnect must re-subscribe or every later reply
        // strands silently.
        node.drop_session(ANCHOR, "channel closed");
        node.drain_events();
        let (mut node, _anchor) = connected();
        node.drain_events();
        let _after = node
            .call(ANCHOR, "app.orders", b"d", Some(60_000))
            .expect("call");
        assert_eq!(
            node.take_outbound().len(),
            2,
            "a reconnected session must subscribe again"
        );
    }

    /// The §8 rule end to end: losing the session fails the call
    /// typed, and does not re-issue it.
    #[test]
    fn losing_the_session_fails_an_in_flight_call_typed() {
        let (mut node, _anchor) = connected();
        let mut rx = node
            .call(ANCHOR, "net.mesh.enroll", b"join", Some(60_000))
            .expect("call");
        node.take_outbound();

        node.drop_session(ANCHOR, "the DataChannel closed");
        assert_eq!(
            rx.try_recv().expect("alive").expect("resolved"),
            Err(RpcError::SessionLost)
        );
        assert!(!node.has_session(ANCHOR));
        assert!(
            node.take_outbound().is_empty(),
            "a lost session must never re-issue the request"
        );
    }

    /// §23 audit: a refused REPLY subscription fails the calls waiting
    /// on that carrier typed, at once. Pre-audit the refusal took the
    /// carrier back and the call then waited out its whole deadline to
    /// end `Timeout` — blaming latency for a refusal.
    #[test]
    fn a_refused_reply_subscription_fails_its_waiting_calls_typed() {
        use net_wire::channel::membership::{encode, AckReason};

        let (mut node, anchor) = connected();
        let mut rx = node
            .call(ANCHOR, "app.orders", b"a", Some(60_000))
            .expect("call");
        node.take_outbound();
        let nonce = *node
            .pending_memberships
            .keys()
            .next()
            .expect("the call subscribed its reply channel");
        let channel =
            Channel::new(&node.reply_channel_for("app.orders").expect("name")).expect("valid");

        let refusal = encode(&MembershipMsg::Ack {
            nonce,
            accepted: false,
            reason: Some(AckReason::UnknownChannel),
        });
        node.on_datagram(
            ANCHOR,
            anchor_packet(
                &anchor,
                channel.publish_stream_id(),
                SUBPROTOCOL_MEMBERSHIP,
                channel.wire_hash(),
                true,
                &refusal,
            ),
            clock::now(),
        );
        match rx.try_recv().expect("alive") {
            Some(Err(RpcError::Refused { status, .. })) => {
                assert_eq!(status, RpcStatus::NotFound.to_wire())
            }
            other => panic!("the waiting call fails typed at the refusal, got {other:?}"),
        }
    }

    #[test]
    fn a_deadline_sweep_times_out_the_call_and_emits_a_cancel() {
        let (mut node, _anchor) = connected();
        let mut rx = node
            .call(ANCHOR, "net.mesh.enroll", b"join", Some(10))
            .expect("call");
        node.take_outbound();

        let later = clock::now() + core::time::Duration::from_millis(50);
        assert_eq!(node.tick(later), 1);
        assert_eq!(
            rx.try_recv().expect("alive").expect("resolved"),
            Err(RpcError::Timeout)
        );
        let cancels = node.take_outbound();
        assert_eq!(
            cancels.len(),
            1,
            "the server must be told, not left running work nobody awaits"
        );
    }

    /// An over-cap payload fragments on the way out and reassembles
    /// on the way in — the S0c decision, end to end through a real
    /// session pair.
    #[test]
    fn an_over_cap_payload_survives_fragmentation_and_reassembly() {
        let (mut node, anchor) = connected();
        let big: Vec<u8> = (0..crate::frame::MAX_FRAGMENT_PAYLOAD * 2 + 7)
            .map(|i| (i % 251) as u8)
            .collect();
        node.publish(ANCHOR, "bulk/frames", &big).expect("publish");
        let out = node.take_outbound();
        assert_eq!(out.len(), 3, "three packets, none over the cap");
        assert_eq!(node.counters().drops(DropReason::Unparsable), 0);

        // Decrypt each and reassemble on the anchor side using the
        // leaf's own reassembler, which is the receiving half a
        // native node still lacks (named in the report).
        let c = LeafCounters::new();
        let mut reassembler = Reassembler::new();
        let mut whole = None;
        for packet in out {
            let parsed = ParsedPacket::parse(packet.packet, rtc_addr(0, 1)).expect("parses");
            assert!(parsed.header.validate(), "no packet may fail validate()");
            let aad = parsed.header.aad();
            let counter = u64::from_le_bytes(parsed.header.nonce[4..12].try_into().expect("nonce"));
            let plain = anchor
                .rx_cipher()
                .decrypt_to_bytes(counter, &aad, parsed.payload.clone())
                .expect("decrypts");
            let events = EventFrame::read_events(plain, parsed.header.event_count);
            whole = reassembler.accept(
                ANCHOR,
                parsed.header.fragment_id,
                parsed.header.fragment_offset,
                parsed.header.frag_flags,
                events[0].clone(),
                clock::now(),
                &c,
            );
        }
        assert_eq!(whole.expect("completes").as_ref(), &big[..]);
    }

    /// The non-forwarding role, observed on the node rather than in
    /// the dispatcher unit test.
    #[test]
    fn a_routed_envelope_for_someone_else_is_dropped_with_a_counter() {
        use net_wire::route_codec::{RoutingHeader, _MAX_TTL};
        let (mut node, anchor) = connected();
        node.drain_events(); // the Connected event
        let inner = anchor_packet(&anchor, 1, 0, 0, true, b"not for us");
        let header = RoutingHeader::new(0x1234_5678, node.node_id() as u32, _MAX_TTL);
        let mut wire = header.to_bytes().to_vec();
        wire.extend_from_slice(&inner);

        node.on_datagram(ANCHOR, Bytes::from(wire), clock::now());
        assert_eq!(node.counters().drops(DropReason::NotAddressedToUs), 1);
        assert!(
            node.drain_events().is_empty(),
            "a forwarded packet produces no application event"
        );
    }

    // ──────── the relayed leaf ↔ leaf path (plan §9 steps 2–3) ──────

    /// The peer that forwards for a pair with no channel of their
    /// own. Not a party to either session, which is the point.
    const RELAY: NodeId = 0x9999_8888_7777_6666;

    /// Two leaves that have **discovered** each other and nothing
    /// more: each holds the other's verified announcement, neither
    /// holds a session, and neither has been told anything by a
    /// carrier.
    fn discovered() -> (LeafNode, LeafNode) {
        let mut a = LeafNode::new(identity(0x71), 11);
        let mut b = LeafNode::new(identity(0x72), 12);
        let from_a = a
            .build_announcement(&["chat".to_string()])
            .expect("a signs its own announcement");
        let from_b = b
            .build_announcement(&["chat".to_string()])
            .expect("b signs its own announcement");
        assert!(b.ingest_announcement(&from_a), "b verifies a's");
        assert!(a.ingest_announcement(&from_b), "a verifies b's");
        a.drain_events();
        b.drain_events();
        (a, b)
    }

    /// Move everything `from` queued for `peer` to `to`, exactly as a
    /// blind relay would: the bytes are forwarded verbatim, and the
    /// relay is told nothing and asked nothing.
    ///
    /// Returns how many packets crossed.
    fn forward(from: &mut LeafNode, to: &mut LeafNode) -> usize {
        let out = from.take_outbound();
        let n = out.len();
        for packet in out {
            assert_eq!(
                packet.peer, RELAY,
                "a relayed packet leaves addressed to the relay, not to its destination"
            );
            match to.classify_datagram(RELAY, packet.packet) {
                Inbound::Session {
                    from: src,
                    packet,
                    relayed,
                } => {
                    assert!(relayed, "it arrived through the relay");
                    to.on_datagram(src, packet, clock::now());
                }
                other => panic!("expected a session packet, got {other:?}"),
            }
        }
        n
    }

    /// §9 step 2: the routed A↔B session, over a relay that never
    /// sees inside it.
    ///
    /// Everything the pair needs comes from discovery: B's Noise
    /// static from its signed announcement, and A's full node id
    /// resolved from B's copy of A's announcement — the routing
    /// header carries only a 32-bit projection, so this is the step
    /// that would be impossible if either side had skipped Layer 1.
    #[test]
    fn a_relayed_handshake_installs_a_session_on_both_sides_from_discovery_alone() {
        let (mut a, mut b) = discovered();
        let (aid, bid) = (a.node_id(), b.node_id());
        // From discovery, and from nowhere else: this is the datum
        // first contact genuinely requires, and it is read out of the
        // announcement A verified itself.
        let b_noise = a
            .announcement_for(bid)
            .expect("a discovered b")
            .noise_pubkey
            .expect("a leaf's announcement carries its noise_pubkey");

        a.set_peer_relay(bid, RELAY);
        let msg1 = a.begin_handshake(bid, &PSK, &b_noise, 0).expect("msg1");
        let out = a.route_outbound(bid, msg1);
        assert_eq!(out.peer, RELAY);

        // A leaf that is merely carrying this refuses it: not
        // addressed to us, not forwarded, counted.
        let carrier = LeafNode::new(identity(0x73), 13);
        assert_eq!(
            carrier.classify_datagram(aid, out.packet.clone()),
            Inbound::Refused,
            "the relay is not the destination, and a leaf never forwards"
        );
        assert_eq!(carrier.counters().drops(DropReason::NotAddressedToUs), 1);

        let msg2 = match b.classify_datagram(RELAY, out.packet) {
            Inbound::Handshake {
                from,
                packet,
                relayed,
            } => {
                assert_eq!(
                    from, aid,
                    "the sender is resolved from the announcement b verified, \
                     never from the carrier"
                );
                assert!(relayed);
                b.set_peer_relay(from, RELAY);
                b.accept_handshake(from, &PSK, &packet, 0)
                    .expect("the responder half completes on message 1")
            }
            other => panic!("expected message 1, got {other:?}"),
        };

        let back = b.route_outbound(aid, msg2);
        assert_eq!(back.peer, RELAY);
        match a.classify_datagram(RELAY, back.packet) {
            Inbound::Handshake {
                from,
                packet,
                relayed,
            } => {
                assert_eq!(from, bid);
                assert!(relayed);
                a.complete_handshake(from, &packet)
                    .expect("the initiator installs from message 2");
            }
            other => panic!("expected message 2, got {other:?}"),
        }

        // **The responder is not done yet, and that is the repair.**
        // Message 1 proved the domain PSK and B's own static key; it
        // proved nothing about who built the handshake. So B holds a
        // bounded provisional establishment, keyed by the attempt's
        // incarnation, and `has_session` is false.
        assert!(
            a.has_session(bid),
            "the initiator authenticated b's static key"
        );
        assert!(
            !b.has_session(aid),
            "a claimed id plus the domain PSK is not an identity"
        );
        assert!(b.provisional_attempt(aid).is_some());

        // A's establishment proof, over this handshake's transcript,
        // is what promotes it — and it crosses the same blind relay.
        assert_eq!(forward(&mut a, &mut b), 1);
        assert_eq!(b.take_verified_admissions(), vec![aid]);
        assert!(a.has_session(bid) && b.has_session(aid));
        assert_eq!(b.provisional_attempt(aid), None);
        assert_eq!(b.counters().drops(DropReason::EstablishmentUnproven), 0);
        assert_eq!(a.peer_relay(bid), Some(RELAY));
        assert_eq!(b.peer_relay(aid), Some(RELAY));
    }

    /// §9 step 3: the signed `0x0D02` envelope rides that session,
    /// and the receiver verifies it on its own.
    #[test]
    fn a_signed_offer_rides_the_relayed_session_and_the_receiver_verifies_it() {
        let (mut a, mut b) = relayed_pair();
        let (aid, bid) = (a.node_id(), b.node_id());

        let envelope = a.sign_signal(
            bid,
            0x5109,
            SignalKind::Offer,
            b"v=0\r\no=- 1 1 IN".to_vec(),
        );
        a.send_signal_frame(bid, &envelope)
            .expect("the offer goes out on the relayed session");
        assert_eq!(forward(&mut a, &mut b), 1);

        assert_eq!(
            b.drain_events(),
            vec![LeafEvent::Signal(envelope)],
            "the envelope arrives verified: signature against a's announcement, \
             inside its window, unreplayed"
        );
        assert_eq!(b.counters().drops(DropReason::SignalRejected), 0);
        assert_eq!(a.node_id(), aid);
    }

    /// Application data takes the same relayed path — which is what
    /// §10 part 1 measures on the anchor, and what part 2 then
    /// expects to go flat.
    #[test]
    fn application_data_rides_the_relayed_session_and_stops_when_the_pair_goes_direct() {
        let (mut a, mut b) = relayed_pair();
        let bid = b.node_id();

        let handle = a
            .open_stream(bid, "positions", Reliability::FireAndForget, None, None)
            .expect("stream");
        a.stream_send(handle, b"frame one").expect("send");
        assert_eq!(forward(&mut a, &mut b), 1, "it went through the relay");

        // §9 step 4's addressing half: the pair now has its own
        // channel, so nothing more is wrapped.
        assert!(a.clear_peer_relay(bid));
        a.stream_send(handle, b"frame two").expect("send");
        let out = a.take_outbound();
        assert_eq!(out.len(), 1);
        assert_eq!(
            out[0].peer, bid,
            "a direct packet is addressed to the peer, with no routing envelope"
        );
        assert_eq!(
            u16::from_le_bytes([out[0].packet[0], out[0].packet[1]]),
            net_wire::protocol::MAGIC,
            "and it carries the Net magic, not the routing magic"
        );
    }

    /// A stream opened `lossy` stamps its packets for the lossy carrier —
    /// relayed or direct, the classifier every transport uses says so —
    /// and they are still delivered; an ordinary fire-and-forget stream's
    /// are not lossy, and a reliable stream cannot be.
    #[test]
    fn a_lossy_stream_rides_the_lossy_carrier_and_still_delivers() {
        use net_wire::carrier::rides_lossy_carrier;
        let (mut a, mut b) = relayed_pair();
        let bid = b.node_id();
        let lossy = a
            .open_stream_carried(
                bid,
                "positions",
                Reliability::FireAndForget,
                None,
                None,
                true,
            )
            .expect("lossy stream");
        let plain = a
            .open_stream(bid, "chat", Reliability::FireAndForget, None, None)
            .expect("plain stream");

        a.stream_send(lossy, b"relayed").expect("send");
        let out = a.take_outbound();
        assert_eq!(out.len(), 1);
        assert!(
            rides_lossy_carrier(&out[0].packet),
            "a relayed lossy packet is read past its routing header"
        );
        for o in out {
            a.outbound.push_back(o);
        }
        assert_eq!(forward(&mut a, &mut b), 1, "and it is delivered");

        assert!(a.clear_peer_relay(bid));
        a.stream_send(lossy, b"direct").expect("send");
        a.stream_send(plain, b"not lossy").expect("send");
        let out = a.take_outbound();
        assert_eq!(out.len(), 2);
        assert!(rides_lossy_carrier(&out[0].packet));
        assert!(
            !rides_lossy_carrier(&out[1].packet),
            "fire-and-forget alone is not lossy"
        );

        assert!(
            a.open_stream_carried(bid, "state", Reliability::Reliable, None, None, true)
                .is_err(),
            "a reliable stream cannot ride the lossy carrier"
        );
    }

    /// A relayed source this leaf cannot resolve is refused, not
    /// guessed at.
    ///
    /// The fail-closed half of "keys from discovery only": with no
    /// verified announcement for the projection a packet claims,
    /// there is no key to try and no identity to key a session
    /// under, so the frame is dropped and counted.
    #[test]
    fn a_relayed_packet_from_an_undiscovered_source_is_refused() {
        let (mut a, _b) = discovered();
        let stranger = LeafNode::new(identity(0x7E), 14);
        let aid = a.node_id();

        let header = RoutingHeader::new(aid, stranger.node_id() as u32, RELAY_TTL);
        let mut wire = header.to_bytes().to_vec();
        wire.extend_from_slice(&[0u8; net_wire::protocol::HEADER_SIZE]);
        assert_eq!(
            a.classify_datagram(RELAY, Bytes::from(wire)),
            Inbound::Refused
        );
        assert_eq!(a.counters().drops(DropReason::NoSession), 1);
        assert!(
            a.drain_events().is_empty(),
            "an unresolvable relayed packet produces no application event"
        );
    }

    /// Two leaves with a live relayed session, the state §9 step 3
    /// starts from.
    fn relayed_pair() -> (LeafNode, LeafNode) {
        let (mut a, mut b) = discovered();
        let (aid, bid) = (a.node_id(), b.node_id());
        let b_noise = a
            .announcement_for(bid)
            .expect("discovered")
            .noise_pubkey
            .expect("noise key");
        a.set_peer_relay(bid, RELAY);
        b.set_peer_relay(aid, RELAY);
        let msg1 = a.begin_handshake(bid, &PSK, &b_noise, 0).expect("msg1");
        let wrapped = a.route_outbound(bid, msg1);
        let msg2 = match b.classify_datagram(RELAY, wrapped.packet) {
            Inbound::Handshake { from, packet, .. } => b
                .accept_handshake(from, &PSK, &packet, 0)
                .expect("responder"),
            other => panic!("{other:?}"),
        };
        let wrapped = b.route_outbound(aid, msg2);
        match a.classify_datagram(RELAY, wrapped.packet) {
            Inbound::Handshake { from, packet, .. } => {
                a.complete_handshake(from, &packet).expect("initiator");
            }
            other => panic!("{other:?}"),
        }
        // The routed establishment is provisional on b until a's
        // establishment proof crosses the same relay.
        assert!(!b.has_session(aid));
        assert_eq!(forward(&mut a, &mut b), 1, "the proof rode the relay");
        assert_eq!(b.take_verified_admissions(), vec![aid]);
        a.drain_events();
        b.drain_events();
        (a, b)
    }

    #[test]
    fn an_unknown_subprotocol_from_a_live_session_is_dropped_and_surfaced() {
        let (mut node, anchor) = connected();
        node.drain_events(); // the Connected event
        let packet = anchor_packet(&anchor, 1, 0x0F00, 0, true, b"meshdb frame");
        node.on_datagram(ANCHOR, packet, clock::now());
        assert_eq!(node.counters().drops(DropReason::UnknownSubprotocol), 1);
        assert_eq!(
            node.drain_events(),
            vec![LeafEvent::Dropped {
                reason: DropReason::UnknownSubprotocol
            }]
        );
    }

    #[test]
    fn a_packet_from_a_peer_with_no_session_is_dropped() {
        let (mut node, anchor) = connected();
        let packet = anchor_packet(&anchor, 1, 0, 0, true, b"hello");
        node.on_datagram(0xDEAD, packet, clock::now());
        assert_eq!(node.counters().drops(DropReason::NoSession), 1);
    }

    /// An announcement must verify before it can answer a query.
    #[test]
    fn query_answers_only_from_verified_announcements() {
        let (mut node, anchor) = connected();
        let peer = identity(0x22);
        let signed = announce::build_announcement(
            &peer,
            &["gpu".to_string()],
            1,
            clock::now_unix_nanos(),
            300,
        )
        .expect("build");

        // Tampered: refused, counted, and invisible to query.
        let mut tampered = signed.clone();
        let at = tampered.len() / 2;
        tampered[at] ^= 0x01;
        let packet = anchor_packet(&anchor, 0x1000, 0x1000, 0, true, &tampered);
        node.on_datagram(ANCHOR, packet, clock::now());
        assert_eq!(node.counters().drops(DropReason::AnnouncementUnverified), 1);
        assert_eq!(node.query("gpu"), "[]");

        // Genuine: ingested and queryable.
        let packet = anchor_packet(&anchor, 0x1000, 0x1000, 0, true, &signed);
        node.on_datagram(ANCHOR, packet, clock::now());
        assert!(
            node.query("gpu").contains(&peer.node_id().to_string()),
            "a verified announcement must answer its capability"
        );
        assert!(node.announcement_for(peer.node_id()).is_some());
    }

    /// A leaf's own announcement carries the role tags and no
    /// `reflex_addr`, and its version advances.
    #[test]
    fn the_leafs_announcement_is_versioned_and_role_tagged() {
        let (mut node, _anchor) = connected();
        let first = node
            .build_announcement(&["stage5.browser".into()])
            .expect("build");
        let verified = announce::verify_announcement(&first).expect("verifies");
        assert_eq!(verified.version, 1, "the fold rejects generation 0");
        assert!(verified.capabilities.contains(&"leaf".to_string()));
        assert!(verified.capabilities.contains(&"transport:rtc".to_string()));
        assert_eq!(verified.rtc_addr, None);

        let second = node.build_announcement(&[]).expect("build");
        assert_eq!(
            announce::verify_announcement(&second)
                .expect("verifies")
                .version,
            2,
            "each announcement must supersede the last"
        );

        node.announce_to_peer(ANCHOR, &first).expect("send");
        let out = node.take_outbound();
        let parsed = ParsedPacket::parse(out[0].packet.clone(), rtc_addr(0, 1)).expect("parses");
        assert_eq!(
            parsed.header.subprotocol_id, SUBPROTOCOL_CAPABILITY_ANN,
            "an announcement must ride 0x0C00: that is the subprotocol whose handler \
             verifies it and feeds the receiver's capability index. 0x1000 reaches the \
             fold router instead, which refuses a bare announcement document — the \
             anchor then resolves nothing for this node and says so only at debug level"
        );
    }

    /// Signalling: verified against the sender's announcement, and
    /// admitted once.
    #[test]
    fn a_signal_envelope_needs_a_verified_announcement_and_is_admitted_once() {
        let (mut node, anchor) = connected();
        let peer = identity(0x33);
        let envelope = signal::sign(
            &peer,
            node.node_id(),
            0x99,
            SignalKind::Offer,
            b"v=0".to_vec(),
            clock::now_unix_secs() + 10,
        );
        let bytes = signal::encode(&envelope).expect("encode");

        // No announcement for the sender: refused.
        let packet = anchor_packet(&anchor, 0x0D02, 0x0D02, 0, true, &bytes);
        node.on_datagram(ANCHOR, packet, clock::now());
        assert_eq!(node.counters().drops(DropReason::SignalRejected), 1);

        // With its announcement ingested, the same envelope lands.
        let signed = announce::build_announcement(&peer, &[], 1, clock::now_unix_nanos(), 300)
            .expect("build");
        assert!(node.ingest_announcement(&signed));
        node.drain_events();
        let packet = anchor_packet(&anchor, 0x0D02, 0x0D02, 0, true, &bytes);
        node.on_datagram(ANCHOR, packet, clock::now());
        assert_eq!(
            node.drain_events(),
            vec![LeafEvent::Signal(envelope.clone())],
            "a verified envelope reaches the application"
        );

        // Replayed: refused by the seen-set.
        let packet = anchor_packet(&anchor, 0x0D02, 0x0D02, 0, true, &bytes);
        node.on_datagram(ANCHOR, packet, clock::now());
        assert_eq!(node.counters().drops(DropReason::SignalRejected), 2);
    }

    /// **The production witness for the owner's 2026-09-16 expiry
    /// ruling.** An expired announcement is neither discoverable nor
    /// a signal authority, observed through the two real lookups a
    /// page actually calls — [`LeafNode::query`] (what the wasm
    /// surface's `query` resolves to) and [`LeafNode::accept_signal`]
    /// reached via [`LeafNode::on_datagram`] — not through
    /// `AnnouncementStore::get_at_nanos` or any other test seam.
    /// Both announcements arrive as real `0x0C00` frames on the
    /// anchor session and both envelopes as real `0x0D02` frames, so
    /// verification, ingest, the store and the freshness filter are
    /// all the production ones reading the production clock.
    ///
    /// **Why the expired peer is stamped exactly `DEFAULT_TTL_SECS`
    /// ago, on a whole second.** That instant is precisely where the
    /// two rules disagreed: the leaf's old rule truncated the stamp
    /// to its second and expired *inclusively*, so `age == ttl` was
    /// still fresh and this peer answered `query` and authorised
    /// signals; the native rule
    /// (`behavior/capability.rs::is_expired`) expires at
    /// `age >= ttl`, so it is gone. The forward direction here cannot
    /// race the clock — age only grows between the stamp and the
    /// lookup, so `age >= ttl` stays true however long the test takes.
    ///
    /// The fresh control peer is not decoration: without it, every
    /// assertion below would also pass if ingest, discovery or signal
    /// admission were simply broken.
    #[test]
    fn an_expired_announcement_is_not_discoverable_and_not_a_signal_authority() {
        const CAP: &str = "expiry.witness";
        let (mut node, anchor) = connected();
        node.drain_events();

        let ttl = announce::DEFAULT_TTL_SECS;
        let stale_peer = identity(0x41);
        let live_peer = identity(0x42);
        let stale_stamp = (clock::now_unix_secs() - u64::from(ttl)) * 1_000_000_000;

        for (who, stamp) in [
            (&stale_peer, stale_stamp),
            (&live_peer, clock::now_unix_nanos()),
        ] {
            let signed = announce::build_announcement(who, &[CAP.to_string()], 1, stamp, ttl)
                .expect("build");
            let packet = anchor_packet(
                &anchor,
                u64::from(SUBPROTOCOL_CAPABILITY_ANN),
                SUBPROTOCOL_CAPABILITY_ANN,
                0,
                true,
                &signed,
            );
            node.on_datagram(ANCHOR, packet, clock::now());
        }
        node.drain_events();

        // Both verified and both are held — expiry is a read-time
        // filter, so this is a discovery question, not an ingest one.
        let discovery = node.query(CAP);
        assert!(
            !discovery.contains(&stale_peer.node_id().to_string()),
            "a peer whose announcement is {ttl}s old with a {ttl}s ttl \
             is past its declared lifetime and must not answer a \
             capability query — got {discovery}"
        );
        assert!(
            discovery.contains(&live_peer.node_id().to_string()),
            "the fresh control peer must still answer, or this test \
             proves nothing about expiry — got {discovery}"
        );
        assert!(
            node.announcement_for(stale_peer.node_id()).is_none(),
            "the authority lookup must not hand out an expired \
             announcement's key"
        );
        assert!(node.announcement_for(live_peer.node_id()).is_some());

        // And the same expiry costs it the right to authorise a
        // signal. Two envelopes of identical shape, differing only in
        // who signed them.
        let refused_before = node.counters().drops(DropReason::SignalRejected);
        let mut accepted = Vec::new();
        for who in [&stale_peer, &live_peer] {
            let envelope = signal::sign(
                who,
                node.node_id(),
                0xA5,
                SignalKind::Offer,
                b"v=0".to_vec(),
                clock::now_unix_secs() + 10,
            );
            let bytes = signal::encode(&envelope).expect("encode");
            let packet = anchor_packet(&anchor, 0x0D02, 0x0D02, 0, true, &bytes);
            node.on_datagram(ANCHOR, packet, clock::now());
            if node.drain_events().contains(&LeafEvent::Signal(envelope)) {
                accepted.push(who.node_id());
            }
        }
        assert_eq!(
            accepted,
            vec![live_peer.node_id()],
            "only the fresh peer may authorise a signal: the expired \
             one has no announcement for the verifier to read a key \
             from"
        );
        assert_eq!(
            node.counters().drops(DropReason::SignalRejected) - refused_before,
            1,
            "the expired peer's envelope is refused and counted, not \
             silently dropped"
        );
    }

    /// **The bug MergedRunner found, as a regression test.**
    ///
    /// Before this, `connect()` completed the handshake and stopped,
    /// so the anchor left the peer PROVISIONAL and §12 refused every
    /// call, publish and announcement above the transport — which
    /// reached the caller as nothing at all and then a deadline.
    /// This asserts the exchange that promotes the session: exactly
    /// two packets, in order, with the shapes §12's allow-list
    /// admits.
    #[test]
    fn enrollment_emits_the_subscribe_then_the_request_and_promotes_on_admission() {
        let (mut node, anchor) = connected();
        node.drain_events();
        assert!(
            !node.is_enrolled(),
            "a freshly handshaken session is provisional"
        );

        let invite = crate::enroll::Invite {
            root: [0x77; 32],
            nonce: [0x5A; 16],
            expires_at: clock::now_unix_secs() + 600,
            rendezvous: "https://anchor.example/rtc".into(),
        };
        let mut rx = node
            .begin_enrollment(ANCHOR, &invite, "chrome-tab", &[], Some(5_000))
            .expect("begin enrollment");

        let out = node.take_outbound();
        assert_eq!(
            out.len(),
            2,
            "enrollment is a Subscribe then a REQUEST — the anchor cannot \
             publish the reply before our roster entry exists"
        );

        // Packet 1: the 0x0A00 Subscribe, on OUR origin-bound reply
        // channel, with no token and no queue group. Anything else
        // and §12 refuses it.
        let first = ParsedPacket::parse(out[0].packet.clone(), rtc_addr(0, 1)).expect("parses");
        assert_eq!(first.header.subprotocol_id, 0x0A00);
        let expected_reply = format!(
            "net.mesh.enroll.replies.{:016x}",
            node.identity().origin_hash()
        );
        let reply = Channel::new(&expected_reply).expect("valid");
        assert_eq!(first.header.channel_hash, reply.wire_hash());
        let plain = decrypt(&anchor, &first);
        let events = EventFrame::read_events(plain, first.header.event_count);
        match net_wire::channel::membership::decode(&events[0]).expect("decodes") {
            net_wire::channel::membership::MembershipMsg::Subscribe {
                channel,
                token,
                queue_group,
                ..
            } => {
                assert_eq!(channel.as_str(), expected_reply);
                assert!(token.is_none(), "§12 refuses a Subscribe carrying a token");
                assert!(
                    queue_group.is_none(),
                    "§12 refuses a Subscribe carrying a queue group"
                );
            }
            other => panic!("expected a Subscribe, got {other:?}"),
        }

        // Packet 2: the nRPC REQUEST for net.mesh.enroll, whose body
        // is a signed JoinRequest under the 16 KiB bound.
        let second = ParsedPacket::parse(out[1].packet.clone(), rtc_addr(0, 1)).expect("parses");
        assert_eq!(second.header.subprotocol_id, 0, "the event plane");
        let plain = decrypt(&anchor, &second);
        let frames = EventFrame::read_events(plain, second.header.event_count);
        let meta = EventMeta::from_bytes(&frames[0]).expect("meta");
        assert_eq!(meta.dispatch, crate::rpc_wire::DISPATCH_RPC_REQUEST);
        assert_eq!(
            meta.origin_hash,
            node.identity().origin_hash(),
            "§12 derives the permitted reply channel from THIS field"
        );
        let body = &frames[0][crate::rpc_wire::RPC_FRAME_BODY_OFFSET..];
        let service_len = body[0] as usize;
        assert_eq!(
            &body[1..1 + service_len],
            crate::enroll::ENROLL_SERVICE.as_bytes(),
            "the one service a provisional session may call"
        );

        // The anchor admits, on the reply channel.
        let mut outcome = Vec::new();
        outcome.extend_from_slice(b"NMO1");
        outcome.push(0);
        outcome.extend_from_slice(&(11u32).to_le_bytes());
        outcome.extend_from_slice(b"chain-bytes");

        let mut response = Vec::new();
        response.extend_from_slice(
            &EventMeta::new(DISPATCH_RPC_RESPONSE, 0, 1, meta.seq_or_ts, 0).to_bytes(),
        );
        response.extend_from_slice(&reply.canonical().to_le_bytes());
        response.extend_from_slice(&RpcStatus::Ok.to_wire().to_le_bytes());
        response.push(0);
        response.extend_from_slice(&(outcome.len() as u32).to_le_bytes());
        response.extend_from_slice(&outcome);

        let packet = anchor_packet(
            &anchor,
            reply.publish_stream_id(),
            0,
            reply.wire_hash(),
            true,
            &response,
        );
        node.on_datagram(ANCHOR, packet, clock::now());

        let body = rx
            .try_recv()
            .expect("alive")
            .expect("resolved")
            .expect("admitted");
        let chain = node.finish_enrollment(&body).expect("admitted");
        assert_eq!(chain, b"chain-bytes".to_vec());
        assert!(
            node.is_enrolled(),
            "an admitted outcome must promote the session out of provisional"
        );
    }

    /// A refusal is typed and does not promote. The four witnesses
    /// this bug reddened all read as deadlines; a rejection must
    /// read as a rejection.
    #[test]
    fn a_rejected_enrollment_is_typed_and_does_not_promote() {
        let (mut node, _anchor) = connected();
        node.drain_events();
        let mut outcome = Vec::new();
        outcome.extend_from_slice(b"NMO1");
        outcome.push(1);
        outcome.extend_from_slice(&5u16.to_le_bytes()); // REPLAY
        outcome.extend_from_slice(&(6u32).to_le_bytes());
        outcome.extend_from_slice(b"redone");

        let err = node
            .finish_enrollment(&outcome)
            .expect_err("a rejection is an error, not a silent continue");
        let text = format!("{err}");
        assert!(text.contains("replay"), "{text}");
        assert!(text.contains("redone"), "{text}");
        assert!(!node.is_enrolled());
    }

    /// An expired invite is refused before anything hits the wire,
    /// so the failure names the invite instead of arriving as a
    /// rejection minutes later.
    #[test]
    fn an_expired_invite_is_refused_before_a_packet_is_built() {
        let (mut node, _anchor) = connected();
        node.drain_events();
        let invite = crate::enroll::Invite {
            root: [0x77; 32],
            nonce: [0x5A; 16],
            expires_at: 1,
            rendezvous: String::new(),
        };
        let err = node
            .begin_enrollment(ANCHOR, &invite, "tab", &[], None)
            .expect_err("an expired invite must be refused");
        assert!(format!("{err}").contains("expired"), "{err}");
        assert!(
            node.take_outbound().is_empty(),
            "nothing may reach the wire for an invite that cannot be redeemed"
        );
    }

    /// **A far-end test, added because the rule earned it.**
    ///
    /// `open_stream`'s `stream_id` / `channel_hash` overrides exist
    /// for one reason: without them a fire-and-forget stream's
    /// payload never reaches a native node's real handler, because
    /// the anchor dispatches on the stream id and channel hint the
    /// publish contract derives — so the witness would observe a
    /// counter instead of a handler. Asserting the returned
    /// `StreamHandle` would be a NEAR-end test and would pass even
    /// if the values were dropped on the way to the header. This
    /// asserts them where they have to arrive: on the wire.
    #[test]
    fn stream_overrides_arrive_on_the_packet_header_not_just_on_the_handle() {
        let (mut node, anchor) = connected();
        node.drain_events();

        let handle = node
            .open_stream(
                ANCHOR,
                "ignored-when-overridden",
                Reliability::FireAndForget,
                Some(0x0001_0000_DEAD_BEEF),
                Some(0xC0DE),
            )
            .expect("open");
        node.stream_send(handle, b"loss-witness payload")
            .expect("send");

        let out = node.take_outbound();
        assert_eq!(out.len(), 1);
        let parsed = ParsedPacket::parse(out[0].packet.clone(), rtc_addr(0, 1)).expect("parses");
        assert_eq!(
            parsed.header.stream_id, 0x0001_0000_DEAD_BEEF,
            "the caller's stream id must ride verbatim, or the anchor never \
             dispatches the frame"
        );
        assert_eq!(
            parsed.header.channel_hash, 0xC0DE,
            "the caller's channel hint must ride verbatim"
        );
        assert!(
            !parsed.header.flags.is_reliable(),
            "fire-and-forget must clear the wire RELIABLE flag, or injected \
             loss is retransmitted away and the witness passes for the \
             wrong reason"
        );
        let plain = decrypt(&anchor, &parsed);
        let events = EventFrame::read_events(plain, parsed.header.event_count);
        assert_eq!(
            &events[0][..],
            b"loss-witness payload",
            "the payload rides as one event with no leaf-added framing"
        );

        // And with no overrides, the derivation applies instead —
        // the bit-49 space that cannot alias a publish stream.
        let derived = node
            .open_stream(ANCHOR, "app/telemetry", Reliability::Reliable, None, None)
            .expect("open");
        node.stream_send(derived, b"x").expect("send");
        let out = node.take_outbound();
        let parsed = ParsedPacket::parse(out[0].packet.clone(), rtc_addr(0, 1)).expect("parses");
        assert_eq!(
            parsed.header.stream_id,
            crate::stream::stream_id_from_label("app/telemetry")
        );
        assert!(parsed.header.flags.is_reliable());
    }

    /// The key a session routes `stream_data` by is read back from
    /// the serializer's own output — both halves, at the extremes —
    /// and no other event has one, not even `stream_failed`, which
    /// carries the same two fields.
    #[test]
    fn a_stream_data_key_reads_back_from_the_event_json() {
        let event = LeafEvent::StreamData {
            peer_node: u64::MAX - 1,
            incarnation: 7,
            stream_id: u64::MAX,
            seq: 3,
            payload: Bytes::from_static(b"\"stream_id\":\"1\""),
        };
        assert_eq!(
            LeafEvent::stream_data_key(&event.to_json()),
            Some((u64::MAX - 1, u64::MAX))
        );
        let failed = LeafEvent::StreamFailed {
            peer_node: 5,
            stream_id: 6,
            reason: StreamFailure::PeerReset,
        };
        assert_eq!(LeafEvent::stream_data_key(&failed.to_json()), None);
        assert_eq!(
            LeafEvent::stream_data_key("{\"type\":\"stream_data\"}"),
            None
        );
    }

    #[test]
    fn the_event_json_keeps_every_u64_as_a_decimal_string() {
        let event = LeafEvent::StreamData {
            peer_node: u64::MAX - 1,
            incarnation: 9_007_199_254_740_995,
            stream_id: u64::MAX,
            seq: 9_007_199_254_740_993,
            payload: Bytes::from_static(b"\x00\xFF"),
        };
        let json = event.to_json();
        assert!(
            json.contains(&format!("\"peer_node\":\"{}\"", u64::MAX - 1)),
            "{json}"
        );
        assert!(
            json.contains("\"incarnation\":\"9007199254740995\""),
            "{json}"
        );
        assert!(
            json.contains(&format!("\"stream_id\":\"{}\"", u64::MAX)),
            "{json}"
        );
        assert!(json.contains("\"seq\":\"9007199254740993\""), "{json}");
        assert!(json.contains("\"payload\":\"AP8=\""), "base64: {json}");
    }

    /// Two real leaves with a session installed on both sides.
    ///
    /// Discovery comes first, and not as decoration: the responder
    /// verifies the initiator's establishment proof against the
    /// entity key in its announcement, so a pair that skipped Layer
    /// 1 cannot reach an application-capable session at all.
    fn pair() -> (LeafNode, LeafNode) {
        let mut a = LeafNode::new(identity(0x61), 1);
        let mut b = LeafNode::new(identity(0x62), 2);
        let (aid, bid) = (a.node_id(), b.node_id());
        let from_a = a.build_announcement(&["pair".to_string()]).expect("a");
        let from_b = b.build_announcement(&["pair".to_string()]).expect("b");
        assert!(b.ingest_announcement(&from_a));
        assert!(a.ingest_announcement(&from_b));
        let msg1 = a
            .begin_handshake(bid, &PSK, b.identity().noise().public_key(), 10)
            .expect("msg1");
        let msg2 = b.accept_handshake(aid, &PSK, &msg1, 10).expect("msg2");
        a.complete_handshake(bid, &msg2).expect("install");
        assert!(
            !b.has_session(aid),
            "message 1 buys keys, not an identity: b is provisional until the proof"
        );
        assert_eq!(pump(&mut a, &mut b), 1, "the establishment proof crossed");
        assert_eq!(
            b.take_verified_admissions(),
            vec![aid],
            "the proof is what makes the session real on b"
        );
        a.drain_events();
        b.drain_events();
        (a, b)
    }

    /// Move everything `from` has queued into `to`.
    /// An idle node still speaks before its peers call it failed (90 s at an
    /// anchor), and only as often as that needs.
    #[test]
    fn an_idle_node_sends_heartbeats() {
        let (mut a, mut b) = pair();
        let (aid, start) = (a.node_id(), clock::now());
        a.take_outbound();
        a.tick(start);
        assert!(a.take_outbound().is_empty(), "not due yet");

        let due = start + KEEPALIVE_INTERVAL + core::time::Duration::from_secs(1);
        a.tick(due);
        let beats: Vec<_> = a
            .take_outbound()
            .into_iter()
            .filter(|out| {
                net_wire::protocol::NetHeader::from_bytes(&out.packet)
                    .is_some_and(|h| h.flags.is_heartbeat())
            })
            .collect();
        assert_eq!(beats.len(), 1, "one for the one session");
        b.on_datagram(aid, beats[0].packet.clone(), due);
        assert!(delivered(&mut b).is_empty(), "nothing for the application");

        a.tick(due);
        assert!(a.take_outbound().is_empty(), "and not again until due");
    }

    fn pump(from: &mut LeafNode, to: &mut LeafNode) -> usize {
        let id = from.node_id();
        let out = from.take_outbound();
        let n = out.len();
        for packet in out {
            to.on_datagram(id, packet.packet, clock::now());
        }
        n
    }

    /// A call of 1 MB, far over one window, goes out as credit allows, with a
    /// later small one behind it.
    #[test]
    fn a_large_call_crosses_as_the_window_allows() {
        let (mut a, mut b) = pair();
        let (aid, bid) = (a.node_id(), b.node_id());
        let body: Vec<u8> = (0..1_000_000u32).map(|i| i as u8).collect();
        let _large = a.call(bid, "app.big", &body, Some(5_000)).expect("large");
        let _small = a.call(bid, "app.big", b"x", Some(5_000)).expect("small");
        let route = Channel::new("app.big.requests").expect("name").canonical();
        let mut arriving = Arriving::default();
        let mut got = Vec::new();
        for _ in 0..1_000 {
            if pump(&mut a, &mut b) + pump(&mut b, &mut a) == 0 {
                break;
            }
            for event in b.drain_events() {
                let LeafEvent::ChannelMessage { payload, .. } = event else {
                    continue;
                };
                if payload[0] != net_wire::rpc_fragment::DISPATCH_RPC_FRAGMENT {
                    got.push(payload);
                } else if let Arrival::Whole(frame, _) =
                    arriving.accept(aid, (1, 1, 1), false, &payload, clock::now())
                {
                    got.push(frame);
                }
            }
        }
        assert_eq!(got.len(), 2, "both requests, in order");
        assert_eq!(rpc_wire::decode_route(&got[0]), Some(route));
        for (frame, body) in got.into_iter().zip([body.as_slice(), b"x"]) {
            match rpc_wire::decode_frame(frame) {
                Ok(Some(RpcFrame::Request(request))) => assert!(request.body == body),
                other => panic!("{other:?}"),
            }
        }
        assert!(!a.rpc_outgoing.is_waiting(bid, route_stream_id(route)));
    }

    /// A reply of that size resolves its call, and one for a call that is not
    /// there takes no memory.
    #[test]
    fn a_large_reply_resolves_its_call() {
        let (mut a, mut b) = pair();
        let (aid, bid) = (a.node_id(), b.node_id());
        let body: Vec<u8> = (0..1_000_000u32).map(|i| i as u8).collect();
        let mut large = a.call(bid, "app.big", b"x", Some(5_000)).expect("call");
        let call_id = a.calls.only_call_for_test();
        // `b` serves nothing and would refuse the subscription.
        a.take_outbound();
        let reply = Channel::new(&a.reply_channel_for("app.big").expect("name")).expect("valid");
        let response = RpcResponsePayload {
            status: RpcStatus::Ok,
            headers: Vec::new(),
            body: Bytes::from(body.clone()),
        };
        let route = reply.canonical();
        let frame = rpc_wire::encode_response_frame(1, call_id, route, &response).expect("frame");
        let stray = rpc_wire::encode_response_frame(1, !call_id, route, &response).expect("frame");
        b.send_rpc_frame(aid, route, &stray).expect("queued");
        pump(&mut b, &mut a);
        assert_eq!(a.rpc_arriving.len(), 0);
        b.send_rpc_frame(aid, route, &frame).expect("queued");
        while pump(&mut b, &mut a) + pump(&mut a, &mut b) != 0 {}
        let outcome = large.try_recv().expect("alive").expect("resolved");
        assert!(outcome.expect("Ok") == body);
        assert_eq!(a.rpc_arriving.len(), 0);
    }

    /// A reply that lost a piece ends its call.
    #[test]
    fn a_reply_with_a_missing_piece_fails_its_call() {
        let (mut a, mut b) = pair();
        let (aid, bid) = (a.node_id(), b.node_id());
        let mut call = a.call(bid, "app.big", b"x", Some(5_000)).expect("call");
        let call_id = a.calls.only_call_for_test();
        let reply = Channel::new(&a.reply_channel_for("app.big").expect("name")).expect("valid");
        let response = RpcResponsePayload {
            status: RpcStatus::Ok,
            headers: Vec::new(),
            body: Bytes::from(vec![7; 30_000]),
        };
        let route = reply.canonical();
        let frame = rpc_wire::encode_response_frame(1, call_id, route, &response).expect("frame");
        let pieces = net_wire::rpc_fragment::split(Bytes::from(frame), 1).expect("splits");
        for piece in [&pieces[0], &pieces[2]] {
            b.send_rpc_frame(aid, route, piece).expect("sent");
        }
        pump(&mut b, &mut a);
        let outcome = call.try_recv().expect("alive").expect("resolved");
        assert!(
            matches!(outcome, Err(RpcError::Refused { .. })),
            "{outcome:?}"
        );
        assert_eq!(a.rpc_arriving.len(), 0);
    }

    /// Announcement-parts slice 0, gap 1
    /// (`CAPABILITY_ANNOUNCEMENT_FRAGMENTATION_DESIGN.md`): a leader tab
    /// announces the union of its followers' capabilities, and a union
    /// over one packet used to be fragmented by the reliable `0x0C00`
    /// send, folded by the anchor and then lost on every native link
    /// beyond it. It is refused, typed, before anything is sent — at
    /// the builder and at the send.
    ///
    /// **Since slice 7** this pins the whole-set (`0x0C00`) API only:
    /// `announce_capabilities` — what a leader's union now goes through
    /// — sends such a union as capability parts and leaves the
    /// whole-set copy out (`parts_tests::a_union_over_one_packet_goes_out_as_parts_alone`).
    ///
    /// Inverse: drop `check_announcement_size` from
    /// `announce::build_announcement` — the union builds and the send
    /// fragments it (`take_outbound` is non-empty); drop it from
    /// `announce_to_peer` — the hand-built oversize document is sent.
    #[test]
    fn a_leader_union_over_one_packet_is_refused_and_nothing_is_sent() {
        use crate::leader::FollowerRegistry;

        let (mut a, b) = pair();
        let bid = b.node_id();
        let mut registry = FollowerRegistry::new();
        for follower in 0..40u64 {
            let capabilities: Vec<String> = (0..4)
                .map(|i| format!("follower-{follower:02}.capability-{i}.{}", "x".repeat(40)))
                .collect();
            registry.attach(follower, Vec::<String>::new(), capabilities);
        }
        let union = registry.capability_union();
        assert!(
            union.iter().map(String::len).sum::<usize>() > announce::MAX_ANNOUNCEMENT_WIRE_BYTES,
            "the premise: a union no single packet can carry"
        );
        let version = a.announcement_version;

        match a.build_announcement(&union) {
            Err(LeafError::AnnouncementTooLarge { bytes, limit }) => {
                assert_eq!(limit, announce::MAX_ANNOUNCEMENT_WIRE_BYTES);
                assert!(bytes > limit, "{bytes} > {limit}");
            }
            other => panic!("expected the typed refusal, got {other:?}"),
        }
        assert_eq!(
            a.announcement_version, version,
            "a refusal consumes no version"
        );
        assert!(a.take_outbound().is_empty(), "nothing was sent");

        // A document built elsewhere is refused at the send as well.
        let oversized = vec![b' '; announce::MAX_ANNOUNCEMENT_WIRE_BYTES + 1];
        assert!(matches!(
            a.announce_to_peer(bid, &oversized),
            Err(LeafError::AnnouncementTooLarge { .. })
        ));
        assert!(a.take_outbound().is_empty(), "nothing was sent");

        // The bound, not a ban: a union that fits is built and sent.
        let fits = a
            .build_announcement(&union[..8])
            .expect("a smaller union fits");
        a.announce_to_peer(bid, &fits).expect("sent");
        assert_eq!(a.take_outbound().len(), 1, "one packet, unfragmented");
    }

    fn delivered(node: &mut LeafNode) -> Vec<Vec<u8>> {
        node.drain_events()
            .into_iter()
            .filter_map(|e| match e {
                LeafEvent::StreamData { payload, .. } => Some(payload.to_vec()),
                _ => None,
            })
            .collect()
    }

    /// A reliable packet that carries NO events is accepted, acknowledged
    /// and delivered as nothing: the receive frontier moves past it and the
    /// next packet is delivered. The native sender settles a cancelled send
    /// whose sequence it cannot reclaim with exactly such a packet (WIRE-07,
    /// `RELIABLE_SEND_ADMISSION_DESIGN.md` §2), so every receiver has to
    /// take it.
    #[test]
    fn an_empty_reliable_packet_is_delivered_as_nothing() {
        let (mut a, mut b) = pair();
        let (aid, bid) = (a.node_id(), b.node_id());
        let handle = a
            .open_stream(
                bid,
                "fillers",
                Reliability::Reliable,
                Some(crate::stream::LEAF_STREAM_DISCRIMINATOR | 10),
                Some(10),
            )
            .expect("open");
        a.stream_send(handle, b"one").expect("send");
        let first = a.take_outbound().remove(0).packet;
        let header = ParsedPacket::parse(first.clone(), rtc_addr(0, 1))
            .expect("parses")
            .header;
        let filler = {
            let wire = a.sessions.get(bid).expect("session").wire();
            let seq = wire.get_or_create_stream(header.stream_id).next_tx_seq();
            let mut builder = wire.thread_local_pool().get();
            builder.set_channel_hash(header.channel_hash);
            builder.set_origin_hash(header.origin_hash);
            builder.build_subprotocol(
                header.stream_id,
                seq,
                &[],
                PacketFlags::RELIABLE,
                header.subprotocol_id,
            )
        };
        a.stream_send(handle, b"two").expect("send");
        let third = a.take_outbound().remove(0).packet;

        for packet in [first, filler, third] {
            b.on_datagram(aid, packet, clock::now());
        }
        assert_eq!(delivered(&mut b), vec![b"one".to_vec(), b"two".to_vec()]);
        let stream = b.sessions.get(aid).expect("session").wire();
        assert_eq!(
            stream
                .try_stream(header.stream_id)
                .expect("stream")
                .with_reliability(|r| r.rx_ack_seq()),
            3,
            "all three sequences are acknowledged"
        );
    }

    /// **R3's recovery witness.** One reliable packet is deliberately
    /// lost and the two that follow it arrive out of order. The wire
    /// machinery has to do all of it: the sender must have retained a
    /// retransmit descriptor, the receiver must notice the gap and
    /// ask for it, and the sender must rebuild the packet with a
    /// fresh AEAD counter — a replayed ciphertext is refused by the
    /// replay window, so a "retransmit" that resent the bytes would
    /// prove nothing.
    #[test]
    fn a_lost_reliable_packet_is_nacked_retransmitted_and_delivered_in_order() {
        let (mut a, mut b) = pair();
        let bid = b.node_id();
        let handle = a
            .open_stream(
                bid,
                "recovery",
                Reliability::Reliable,
                Some(crate::stream::LEAF_STREAM_DISCRIMINATOR | 9),
                Some(9),
            )
            .expect("open");
        for body in [b"one".as_slice(), b"two".as_slice(), b"three".as_slice()] {
            a.stream_send(handle, body).expect("send");
        }
        let packets = a.take_outbound();
        assert_eq!(packets.len(), 3);
        assert!(
            a.sessions.get(bid).expect("session").wire().has_unacked(),
            "a reliable send must leave a retransmit owner behind"
        );

        // Loss and reorder: 2 arrives first, 0 second, 1 never.
        let aid = a.node_id();
        b.on_datagram(aid, packets[2].packet.clone(), clock::now());
        b.on_datagram(aid, packets[0].packet.clone(), clock::now());
        assert_eq!(
            delivered(&mut b),
            vec![b"one".to_vec()],
            "the reorder buffer must hold 2 behind the missing 1"
        );

        // The receiver asks for the hole; the sender rebuilds it.
        b.tick(clock::now());
        assert!(pump(&mut b, &mut a) > 0, "the gap must produce a NACK");
        assert!(
            pump(&mut a, &mut b) > 0,
            "the NACK must produce a retransmit"
        );

        assert_eq!(
            delivered(&mut b),
            vec![b"two".to_vec(), b"three".to_vec()],
            "recovery must release the held sequence too, in order"
        );
        assert!(
            !b.drain_events()
                .iter()
                .any(|e| matches!(e, LeafEvent::StreamFailed { .. })),
            "the hole was recovered, so the stream must not have been failed"
        );
    }

    /// **Admission before acknowledgement.** A fragment the
    /// reassembler has no slot for must stay the sender's to send
    /// again. Fill the reassembly table with partial groups, offer a
    /// ninth message's head into the refusal, and require that the
    /// ordinary retransmit still delivers it once the slots free —
    /// which it can only do if the refused sequence was never
    /// acknowledged.
    #[test]
    fn a_fragment_refused_for_capacity_is_recovered_by_the_ordinary_retransmit() {
        let (mut a, mut b) = pair();
        let (aid, bid) = (a.node_id(), b.node_id());
        let filler = vec![0x11u8; crate::frame::MAX_FRAGMENT_PAYLOAD + 1];
        let wanted = vec![0x22u8; crate::frame::MAX_FRAGMENT_PAYLOAD + 1];

        // Every group the table holds, opened by a head whose tail is
        // withheld. One stream each so no single stream's send
        // credit, rather than the reassembly bound, is what refuses.
        for n in 0..crate::frame::MAX_OUTSTANDING_REASSEMBLIES {
            let hold = a
                .open_stream(bid, &format!("hold/{n}"), Reliability::Reliable, None, None)
                .expect("open");
            a.stream_send(hold, &filler).expect("send");
            let out = a.take_outbound();
            assert_eq!(out.len(), 2, "two fragments per message");
            b.on_datagram(aid, out[0].packet.clone(), clock::now());
        }
        assert!(delivered(&mut b).is_empty(), "no group is complete yet");
        assert_eq!(b.counters().drops(DropReason::ReassemblyRefused), 0);

        let ninth = a
            .open_stream(bid, "ninth", Reliability::Reliable, None, None)
            .expect("open");
        a.stream_send(ninth, &wanted).expect("send");
        let offered = a.take_outbound();
        assert_eq!(offered.len(), 2);
        b.on_datagram(aid, offered[0].packet.clone(), clock::now());
        assert_eq!(
            b.counters().drops(DropReason::ReassemblyRefused),
            1,
            "the ninth group must be refused and counted"
        );

        // Everything the receive side has to say goes back, which is
        // what makes this discriminating: an acknowledgement that
        // covered the refused sequence would retire the sender's
        // only copy of it.
        pump(&mut b, &mut a);

        // The sender's own timer rebuilds what it was never told
        // arrived. The receive side is given a reading past the
        // reassembly TTL, so the slots the filler heads hold are
        // reaped as those rebuilt pieces arrive.
        let timeout = net_wire::reliability::ReliableStream::UNKNOWN_PATH_RTO;
        std::thread::sleep(timeout + core::time::Duration::from_millis(30));
        a.tick(clock::now());
        let later =
            clock::now() + core::time::Duration::from_millis(crate::frame::REASSEMBLY_TTL_MS + 1);
        let rebuilt = a.take_outbound();
        assert!(
            !rebuilt.is_empty(),
            "the retransmit timer must have rebuilt the unacknowledged pieces"
        );
        for packet in rebuilt {
            b.on_datagram(aid, packet.packet, later);
        }
        assert!(
            delivered(&mut b).contains(&wanted),
            "a fragment refused for capacity was acknowledged and lost instead of resent"
        );
    }

    /// The browser runner's `gen_bytes`, byte for byte.
    ///
    /// Its first byte is `seed & 0xFF` — which is the whole reason
    /// the witness below is a *deterministic* reproduction of a
    /// flake: a burst of `n` payloads from consecutive seeds covers
    /// `n` consecutive first bytes.
    fn gen_bytes(seed: u64, len: usize) -> Vec<u8> {
        (0..len as u64)
            .map(|i| (seed.wrapping_add(i * 167).wrapping_add((i >> 8) * 13) & 0xFF) as u8)
            .collect()
    }

    /// **The flake that outlived R3's retransmit-budget fix.**
    /// `stage5_direct_stream_carries_native_bytes_to_callback_and_iterator`
    /// pushes 12 × 512 B of generated bytes down one reliable
    /// application stream; about once in twenty runs it delivered
    /// **11**, with the sender's ledger reading `tx_seq=12
    /// pending=false ack_frontier=Some(12) abandoned=None
    /// outstanding_gap=None` — every sequence acknowledged, nothing
    /// outstanding — and every drop counter on the receiving leaf
    /// at zero except `unknown_call: 1`. So a payload was
    /// acknowledged and then consumed *inside* the leaf.
    ///
    /// It was consumed by **content sniffing on the event plane**.
    /// One stream id carries application bytes and nRPC replies,
    /// and `handle_event_plane` decided which by parsing the
    /// payload: `DISPATCH_RPC_DEADLINE_EXCEEDED` is a single byte,
    /// `0x13`, at offset 0 of a frame that carries **no body at
    /// all**, so any application blob of 24 B or more whose first
    /// byte is `0x13` decoded as a complete deadline reply, went to
    /// the call table, matched no call, and was counted away. The
    /// burst covers twelve consecutive first bytes, so 12 seeds in
    /// 256 lose exactly one payload — the rate the matrix showed.
    ///
    /// The plane is decided by **ownership** now: the RPC plane owns
    /// exactly the reply carriers it subscribed to for its own
    /// calls, and this leaf makes no call here — so every id in this
    /// test is application-owned and its bytes are delivered opaque,
    /// whatever dispatch byte they open on.
    ///
    /// `0x2108` is the harness's own seed form with the low byte
    /// that puts `0x11` (RESPONSE) at payload 9 and `0x13` at
    /// payload 11.
    #[test]
    fn an_application_stream_payload_is_never_decoded_as_an_nrpc_reply() {
        let (mut a, mut b) = pair();
        let (aid, bid) = (a.node_id(), b.node_id());
        let id = crate::stream::LEAF_STREAM_DISCRIMINATOR | 0x5a01;
        let handle = a
            .open_stream(bid, "abi-direct", Reliability::Reliable, Some(id), None)
            .expect("open");
        let sent: Vec<Vec<u8>> = (0..12u64).map(|n| gen_bytes(0x2108 + n, 512)).collect();
        assert_eq!(
            (sent[9][0], sent[11][0]),
            (
                crate::rpc_wire::DISPATCH_RPC_RESPONSE,
                crate::rpc_wire::DISPATCH_RPC_DEADLINE_EXCEEDED
            ),
            "the seed must put both server-to-caller dispatch bytes in the \
             burst, or this witness proves nothing"
        );
        for payload in &sent {
            a.stream_send(handle, payload).expect("send");
        }
        assert_eq!(pump(&mut a, &mut b), 12, "one packet per payload");

        let incarnation = b.sessions.get(aid).expect("session").incarnation();
        let rx = b
            .rx_streams
            .get(&(incarnation, id))
            .expect("the arrivals built a receive cursor");
        let (next_expected, held, mode) = (rx.next_expected(), rx.held(), rx.reliability());
        let unknown_call = b.counters().drops(DropReason::UnknownCall);
        let got = delivered(&mut b);
        assert_eq!(
            got.len(),
            sent.len(),
            "every acknowledged payload must reach the consumer: the receive \
             cursor is at {next_expected} in {mode:?} with {held} held (so \
             nothing is waiting on a gap and no mode upgrade is mid-flight), \
             unknown_call={unknown_call}, duplicate_sequence={}, \
             stream_closed={}, unparsable={}",
            b.counters().drops(DropReason::DuplicateSequence),
            b.counters().drops(DropReason::StreamClosed),
            b.counters().drops(DropReason::Unparsable),
        );
        assert_eq!(got, sent, "byte-exact and in order");
        assert_eq!(
            unknown_call, 0,
            "application bytes must never be routed to the call table"
        );
    }

    /// The same root cause on the surface with the bigger blast
    /// radius: **pub/sub**. A subscribed channel's publications
    /// ride the event plane too, so before the carrier check one
    /// channel message in 256 — every payload whose first byte was
    /// `0x13` — was parsed as a deadline reply and counted away
    /// instead of delivered. This is the byte that used to do it,
    /// on the real `subscribe`/`publish` pair.
    #[test]
    fn a_channel_message_that_begins_with_a_reply_dispatch_byte_is_still_delivered() {
        let (mut a, mut b) = pair();
        let (aid, bid) = (a.node_id(), b.node_id());
        b.subscribe(aid, "app.sink").expect("subscribe");
        b.take_outbound();

        let mut payload = vec![crate::rpc_wire::DISPATCH_RPC_DEADLINE_EXCEEDED];
        payload.extend_from_slice(&[0x5Au8; 63]);
        a.publish(bid, "app.sink", &payload).expect("publish");
        assert_eq!(pump(&mut a, &mut b), 1);

        let events = b.drain_events();
        let got: Vec<Vec<u8>> = events
            .iter()
            .filter_map(|e| match e {
                LeafEvent::ChannelMessage { payload, .. } => Some(payload.to_vec()),
                _ => None,
            })
            .collect();
        assert_eq!(
            got,
            vec![payload],
            "a subscribed channel's message must be delivered whatever byte \
             it opens on; events were {events:?}"
        );
        assert_eq!(b.counters().drops(DropReason::UnknownCall), 0);
    }

    /// **The other half of the defect.** A payload consumed after
    /// this leaf acknowledged it must be observable by the
    /// consumer, not just by a counter nobody polls — a frame on a
    /// carrier the RPC plane **owns** that matches no pending call
    /// is the one remaining way an acknowledged payload is
    /// discarded, and it raises [`LeafEvent::Dropped`] as well as
    /// moving `unknown_call`.
    ///
    /// The ownership is established the only way it can be: this
    /// leaf calls a service, which subscribes it to that service's
    /// reply carrier, and the call then ends on its own deadline.
    /// The carrier stays RPC-owned; the reply that lands on it
    /// belongs to no pending call. That is a late reply — the exact
    /// case `unknown_call` names — and it is refused out loud
    /// instead of being handed to a consumer that never asked for
    /// bytes on a reply channel.
    #[test]
    fn a_reply_that_matches_no_call_is_surfaced_as_well_as_counted() {
        let (mut a, mut b) = pair();
        let (aid, bid) = (a.node_id(), b.node_id());
        // One real call, so the RPC plane owns its reply carrier —
        // a frame on a carrier no plane owns is application bytes by
        // contract, and this witness is about the other case.
        let service = "late.reply.svc";
        let _pending = b.call(aid, service, b"q", Some(1)).expect("call");
        let later = clock::now() + std::time::Duration::from_millis(2);
        assert_eq!(
            b.tick(later),
            1,
            "the call must end on its deadline, so the reply below \
             matches nothing while its carrier stays RPC-owned"
        );
        b.take_outbound();
        b.drain_events();

        // The carrier that call subscribed to, and the route a reply
        // on it declares.
        let route = Channel::new(&b.reply_channel_for(service).expect("reply channel"))
            .expect("valid channel name")
            .canonical();
        let carrier = route_stream_id(route);
        let mut frame = crate::rpc_wire::EventMeta::new(
            crate::rpc_wire::DISPATCH_RPC_DEADLINE_EXCEEDED,
            0,
            7,
            9,
            0,
        )
        .to_bytes()
        .to_vec();
        frame.extend_from_slice(&route.to_le_bytes());
        let handle = a
            .open_stream(
                bid,
                "reply-carrier",
                Reliability::Reliable,
                Some(carrier),
                None,
            )
            .expect("open");
        a.stream_send(handle, &frame).expect("send");
        assert_eq!(pump(&mut a, &mut b), 1);

        assert_eq!(
            b.counters().drops(DropReason::UnknownCall),
            1,
            "no call is pending, so the reply is refused"
        );
        assert!(
            b.drain_events().iter().any(|e| matches!(
                e,
                LeafEvent::Dropped {
                    reason: DropReason::UnknownCall
                }
            )),
            "an acknowledged payload this leaf consumed must reach the \
             consumer as a typed refusal, or the next silent loss takes \
             another three rounds to find"
        );
    }

    /// **P4's recovery witness: one stream id, two modes.** A leaf
    /// publishing nRPC requests derives the stream id from the
    /// channel, so a fire-and-forget leg and a reliable leg on the
    /// same service ride ONE id — which is exactly what the browser
    /// matrix does with `app.stage5.sink`.
    ///
    /// `NetSession::open_stream_full` was first-open-wins for the
    /// reliability mode as well as for the window, so the reliable
    /// leg was admitted onto the fire-and-forget machinery:
    /// `FireAndForget::on_send` retains nothing, so the sender had
    /// no descriptor to rebuild from, the receiver kept no gap state
    /// to NACK against, and a lost packet was silent loss — no
    /// retransmit, and no terminal failure to report it either.
    /// RELIABLE is now authoritative and monotonic on both halves.
    #[test]
    fn a_reliable_send_recovers_on_an_id_that_first_carried_fire_and_forget() {
        let (mut a, mut b) = pair();
        let (aid, bid) = (a.node_id(), b.node_id());
        let id = crate::stream::LEAF_STREAM_DISCRIMINATOR | 0x5b;

        // The fire-and-forget leg. It opens the id on both halves.
        let faf = a
            .open_stream(bid, "shared", Reliability::FireAndForget, Some(id), Some(9))
            .expect("open");
        a.stream_send(faf, b"faf").expect("send");
        assert_eq!(pump(&mut a, &mut b), 1);
        assert_eq!(delivered(&mut b), vec![b"faf".to_vec()]);
        assert!(
            !a.sessions.get(bid).expect("session").wire().has_unacked(),
            "fire-and-forget retains no retransmit owner"
        );

        // The same id, now RELIABLE. Three packets, the middle one
        // lost and the last one arriving early.
        let rel = a
            .open_stream(bid, "shared", Reliability::Reliable, Some(id), Some(9))
            .expect("open");
        for body in [b"one".as_slice(), b"two".as_slice(), b"three".as_slice()] {
            a.stream_send(rel, body).expect("send");
        }
        let packets = a.take_outbound();
        assert_eq!(packets.len(), 3);
        assert!(
            a.sessions.get(bid).expect("session").wire().has_unacked(),
            "a reliable send must leave a retransmit owner behind whatever \
             mode opened the id first"
        );

        b.on_datagram(aid, packets[2].packet.clone(), clock::now());
        b.on_datagram(aid, packets[0].packet.clone(), clock::now());
        assert_eq!(
            delivered(&mut b),
            vec![b"one".to_vec()],
            "the reorder buffer must hold 'three' behind the missing 'two'"
        );

        b.tick(clock::now());
        assert!(pump(&mut b, &mut a) > 0, "the gap must produce a NACK");
        assert!(
            pump(&mut a, &mut b) > 0,
            "the NACK must produce a retransmit"
        );
        assert_eq!(
            delivered(&mut b),
            vec![b"two".to_vec(), b"three".to_vec()],
            "recovery must release the held sequence too, in order"
        );
    }

    /// **R3's replenishment witness, leaf to leaf.** More bytes than
    /// one send window, through the ordinary send path. Without the
    /// receiver returning grants the sender's credit reaches zero and
    /// the send is refused; with them it completes and every message
    /// arrives.
    #[test]
    fn sustained_traffic_past_the_send_window_is_replenished_by_receiver_grants() {
        let (mut a, mut b) = pair();
        let bid = b.node_id();
        let handle = a
            .open_stream(
                bid,
                "bulk",
                Reliability::Reliable,
                Some(crate::stream::LEAF_STREAM_DISCRIMINATOR | 11),
                Some(11),
            )
            .expect("open");

        // Three windows' worth, in chunks that each cost a packet.
        let window = u64::from(net_wire::stream::DEFAULT_STREAM_WINDOW_BYTES);
        let body = vec![0x7Eu8; 4_000];
        let messages = (3 * window / 4_000) as usize + 1;
        let mut sent = 0usize;
        for _ in 0..messages {
            a.stream_send(handle, &body)
                .expect("the window must be replenished, not exhausted");
            sent += 1;
            pump(&mut a, &mut b);
            // The grants the receiver minted go back the other way.
            pump(&mut b, &mut a);
        }

        assert!(
            u64::from(sent as u32) * 4_000 > window,
            "the witness must exceed one window"
        );
        assert_eq!(delivered(&mut b).len(), sent, "every message must arrive");
        let grants = a
            .sessions
            .get(bid)
            .expect("session")
            .wire()
            .try_stream(crate::stream::LEAF_STREAM_DISCRIMINATOR | 11)
            .expect("stream")
            .credit_grants_received();
        assert!(
            grants > 0,
            "the sender must have observed replenishment, not merely not stalled"
        );
    }

    /// The inverse of the witness above, stated as the property that
    /// makes it discriminating: with no grants coming back, the
    /// window runs out and the refusal is typed and synchronous
    /// rather than a queue that grows.
    #[test]
    fn an_unreplenished_window_refuses_the_send_synchronously() {
        let (mut a, b) = pair();
        let bid = b.node_id();
        let handle = a
            .open_stream(
                bid,
                "bulk",
                Reliability::Reliable,
                Some(crate::stream::LEAF_STREAM_DISCRIMINATOR | 13),
                Some(13),
            )
            .expect("open");
        let body = vec![0x7Eu8; 4_000];
        let mut refusal = None;
        for _ in 0..64 {
            if let Err(e) = a.stream_send(handle, &body) {
                refusal = Some(e);
                break;
            }
        }
        match refusal {
            Some(LeafError::Backpressure {
                stream_id,
                remaining,
                ..
            }) => {
                assert_eq!(stream_id, crate::stream::LEAF_STREAM_DISCRIMINATOR | 13);
                assert!(remaining < 4_100, "the window is what ran out: {remaining}");
            }
            other => panic!("expected a typed bounded refusal, got {other:?}"),
        }
    }

    /// **Every tiny reliable message that is admitted stays owned.**
    ///
    /// One-byte sends cost ~89 on-wire bytes each, so ~736 of them
    /// fit inside the 64 KiB window. The retransmit window once
    /// tracked 128 descriptors: `ReliableStream::on_send` evicted the
    /// oldest unacknowledged one to make room, the packet stayed on
    /// the wire, and nothing could rebuild it afterwards.
    /// `has_unacked()` still reported `true` throughout — it says
    /// *something* is tracked, not that everything accepted is.
    ///
    /// It tracks more than the bytes allow now, so the bytes refuse. The
    /// ownership is asserted where it has to hold: the FIRST packet of
    /// the burst is withheld, the receiver's real NACK asks for it,
    /// and the sender must still be able to rebuild it.
    #[test]
    fn a_tiny_reliable_burst_is_refused_with_every_packet_still_owned() {
        const STREAM: u64 = crate::stream::LEAF_STREAM_DISCRIMINATOR | 15;
        let (mut a, mut b) = pair();
        let bid = b.node_id();
        let handle = a
            .open_stream(bid, "tiny", Reliability::Reliable, Some(STREAM), Some(15))
            .expect("open");

        let mut admitted = 0usize;
        let mut refusal = None;
        for _ in 0..1_000 {
            match a.stream_send(handle, b"x") {
                Ok(()) => admitted += 1,
                Err(e) => {
                    refusal = Some(e);
                    break;
                }
            }
        }

        match refusal {
            Some(LeafError::Backpressure {
                stream_id,
                needed,
                remaining,
            }) => {
                assert_eq!(stream_id, STREAM);
                assert!(remaining < needed, "{remaining} of {needed}");
                let window = net_wire::stream::DEFAULT_STREAM_WINDOW_BYTES;
                assert_eq!(admitted, (window / needed) as usize);
            }
            other => panic!("expected a typed refusal for want of credit, got {other:?}"),
        }
        let slots = net_wire::reliability::ReliableStream::max_pending_for_window(
            net_wire::stream::DEFAULT_STREAM_WINDOW_BYTES,
        );
        assert!(admitted < slots, "each has a descriptor");

        // Every admitted packet is still owned. Withhold the first
        // and deliver a reorder-bounded run behind it, so the
        // receiver's own gap detection asks for sequence 0.
        let packets = a.take_outbound();
        assert_eq!(packets.len(), admitted);
        let run = 50;
        let aid = a.node_id();
        for packet in &packets[1..=run] {
            b.on_datagram(aid, packet.packet.clone(), clock::now());
        }
        assert!(
            delivered(&mut b).is_empty(),
            "everything must be held behind the withheld sequence 0"
        );
        b.tick(clock::now());
        pump(&mut b, &mut a);
        pump(&mut a, &mut b);
        assert_eq!(
            delivered(&mut b).len(),
            run + 1,
            "sequence 0 must have survived {admitted} sends, been rebuilt on the \
             real NACK, and released the whole held run in order"
        );
    }

    /// Build one piece of a fragment group the anchor would send,
    /// with every header field the group binds under the caller's
    /// control. The production builder emits one plane and one mode
    /// per group by construction, so a witness for *inconsistent*
    /// pieces has to set the fields itself — from a real
    /// session-authenticated builder, with real AEAD.
    #[expect(
        clippy::too_many_arguments,
        reason = "the six header fields a group binds plus the three \
                  fragment-position fields; a struct would only move the list"
    )]
    fn anchor_fragment(
        anchor: &NetSession,
        stream_id: u64,
        subprotocol_id: u16,
        channel_hash: u16,
        reliable: bool,
        fragment_id: u16,
        offset: u16,
        frag_flags: u8,
        payload: &[u8],
    ) -> Bytes {
        anchor.open_stream_with(stream_id, reliable, 1);
        let seq = anchor.get_or_create_stream(stream_id).next_tx_seq();
        let events = [Bytes::copy_from_slice(payload)];
        let mut builder = anchor.thread_local_pool().get();
        builder.set_channel_hash(channel_hash);
        builder.set_origin_hash(0xFEED_FACE_0000_0001);
        builder.set_fragment(fragment_id, offset, frag_flags);
        builder.build_subprotocol(
            stream_id,
            seq,
            &events,
            if reliable {
                PacketFlags::RELIABLE
            } else {
                PacketFlags::NONE
            },
            subprotocol_id,
        )
    }

    /// Both stream dispositions of **one** drain: what was
    /// delivered, and what ended.
    ///
    /// One drain, because `drain_events` empties the queue: asking
    /// for the data and then for the failures discards whichever
    /// answer came second, which turns "no stream failed" into a
    /// tautology.
    fn drained(node: &mut LeafNode) -> (Vec<Vec<u8>>, Vec<(u64, StreamFailure)>) {
        let mut data = Vec::new();
        let mut failed = Vec::new();
        for event in node.drain_events() {
            match event {
                LeafEvent::StreamData { payload, .. } => data.push(payload.to_vec()),
                LeafEvent::StreamFailed {
                    stream_id, reason, ..
                } => failed.push((stream_id, reason)),
                _ => {}
            }
        }
        (data, failed)
    }

    /// **An acknowledged group is owned.** The receive path has to
    /// acknowledge a fragment's sequence before its group is
    /// complete, or the sender's window never opens — and that
    /// acknowledgement retires the sender's only copy. So when the
    /// TTL then reaps the group there is nothing left to rebuild
    /// from and no wire gap left to NACK, and counting the loss
    /// leaves a consumer waiting forever on a stream that simply
    /// stopped delivering.
    ///
    /// Two halves, and both are the repair: the stream ends typed
    /// and named, **and** the delayed tail is no longer acknowledged
    /// into a group that no longer has its head — which is what
    /// used to let the sender retire its last descriptor too.
    #[test]
    fn an_acknowledged_group_reaped_at_the_ttl_ends_its_stream_and_stops_acknowledging() {
        const STREAM: u64 = crate::stream::LEAF_STREAM_DISCRIMINATOR | 21;
        let (mut a, mut b) = pair();
        let (aid, bid) = (a.node_id(), b.node_id());
        let handle = a
            .open_stream(bid, "ttl", Reliability::Reliable, Some(STREAM), Some(21))
            .expect("open");
        let body = vec![0x5Au8; crate::frame::MAX_FRAGMENT_PAYLOAD + 1];
        a.stream_send(handle, &body).expect("send");
        let packets = a.take_outbound();
        assert_eq!(packets.len(), 2, "two fragments");

        // The head arrives and is positively acknowledged: the
        // feedback is real and it reaches the sender.
        let t0 = clock::now();
        b.on_datagram(aid, packets[0].packet.clone(), t0);
        assert!(
            delivered(&mut b).is_empty(),
            "one fragment is not a message"
        );
        let feedback = b.take_outbound();
        assert!(!feedback.is_empty(), "the head must be acknowledged");
        for packet in feedback {
            a.on_datagram(bid, packet.packet, t0);
        }

        // The deadline passes on the receiver's own clock reading.
        let late = t0 + core::time::Duration::from_millis(crate::frame::REASSEMBLY_TTL_MS + 1);
        b.tick(late);
        let (data, failed) = drained(&mut b);
        assert!(data.is_empty(), "nothing was ever complete");
        assert_eq!(
            failed,
            vec![(STREAM, StreamFailure::ReassemblyAbandoned)],
            "the reap must name the stream whose acknowledged bytes it took"
        );
        assert_eq!(
            StreamFailure::ReassemblyAbandoned.as_str(),
            "reassembly_abandoned"
        );

        // The tail now finds no head. It must not be acknowledged:
        // an ack here retires the sender's last descriptor for a
        // message that can never be delivered.
        b.on_datagram(aid, packets[1].packet.clone(), late);
        assert!(
            b.take_outbound().is_empty(),
            "a tail whose group was reaped must not be acknowledged"
        );
        assert!(
            drained(&mut b).0.is_empty(),
            "and it must not assemble anything either"
        );
    }

    /// The same ownership question with **no tick at all**, which is
    /// where the ordering matters. A late piece used to be
    /// acknowledged and then find its own group reaped inside the
    /// very next call: the open-group shortcut answered "admitted"
    /// because the map still held the expired group, the sequence
    /// was acknowledged — retiring the sender's last descriptor for
    /// the whole message — and the reap happened afterwards. So the
    /// deadline is evaluated against this arrival's own clock
    /// reading, before its admission decision.
    #[test]
    fn a_late_tail_is_not_acknowledged_into_a_group_reaped_on_its_own_arrival() {
        const STREAM: u64 = crate::stream::LEAF_STREAM_DISCRIMINATOR | 28;
        let (mut a, mut b) = pair();
        let (aid, bid) = (a.node_id(), b.node_id());
        let handle = a
            .open_stream(
                bid,
                "no-tick",
                Reliability::Reliable,
                Some(STREAM),
                Some(28),
            )
            .expect("open");
        let body = vec![0x3Cu8; crate::frame::MAX_FRAGMENT_PAYLOAD + 1];
        a.stream_send(handle, &body).expect("send");
        let packets = a.take_outbound();
        assert_eq!(packets.len(), 2, "two fragments");

        let t0 = clock::now();
        b.on_datagram(aid, packets[0].packet.clone(), t0);
        let feedback = b.take_outbound();
        assert!(!feedback.is_empty(), "the head must be acknowledged");
        for packet in feedback {
            a.on_datagram(bid, packet.packet, t0);
        }
        assert_eq!(drained(&mut b), (Vec::new(), Vec::new()));

        // No `tick`. The tail's own arrival is what carries the
        // clock reading past the deadline.
        let late = t0 + core::time::Duration::from_millis(crate::frame::REASSEMBLY_TTL_MS + 1);
        b.on_datagram(aid, packets[1].packet.clone(), late);
        assert!(
            b.take_outbound().is_empty(),
            "the tail's sequence must stay outstanding: acknowledging it here \
             retires the sender's last copy of a message that can never arrive"
        );
        assert_eq!(
            drained(&mut b),
            (
                Vec::new(),
                vec![(STREAM, StreamFailure::ReassemblyAbandoned)]
            ),
            "and the acknowledged head it lost is named, not counted"
        );
    }

    /// The other half of the same bound: inside the TTL the group
    /// completes and nothing is ended. Without this the repair above
    /// could be "fail every fragmented message".
    #[test]
    fn an_unreaped_group_completes_and_ends_no_stream() {
        const STREAM: u64 = crate::stream::LEAF_STREAM_DISCRIMINATOR | 22;
        let (mut a, mut b) = pair();
        let (aid, bid) = (a.node_id(), b.node_id());
        let handle = a
            .open_stream(bid, "ttl-ok", Reliability::Reliable, Some(STREAM), Some(22))
            .expect("open");
        let body = vec![0x5Au8; crate::frame::MAX_FRAGMENT_PAYLOAD + 1];
        a.stream_send(handle, &body).expect("send");
        let packets = a.take_outbound();
        let t0 = clock::now();
        b.on_datagram(aid, packets[0].packet.clone(), t0);
        for packet in b.take_outbound() {
            a.on_datagram(bid, packet.packet, t0);
        }
        let inside = t0 + core::time::Duration::from_millis(crate::frame::REASSEMBLY_TTL_MS - 1);
        b.tick(inside);
        b.on_datagram(aid, packets[1].packet.clone(), inside);
        assert_eq!(drained(&mut b), (vec![body], Vec::new()));
    }

    /// **Close is local: it ends this consumer, not the peer's
    /// traffic, and it does not rewind the peer's sequence.**
    ///
    /// Two regressions are pinned here. Deleting the receive cursor
    /// made a reopen of the same id wait for sequence zero while the
    /// peer sent sequence one: the record was accepted and
    /// acknowledged on the wire and then held against a gap nothing
    /// could fill. And dropping a closed stream's arrivals made
    /// closing worse than never opening: the netcode host closes a
    /// timed-out player's stream on the label the player sends on,
    /// then never heard the player again and could never re-admit it
    /// (net-fps report against 0.45.0).
    ///
    /// So the cursor survives close, a closed stream's arrivals are
    /// delivered as a never-opened stream's are, and a reopen resumes
    /// where the peer actually is. The send half is asserted
    /// separately, because the wrong repair here is to retire the
    /// whole bidirectional stream.
    #[test]
    fn a_closed_stream_still_delivers_and_a_reopen_resumes_at_the_peers_next_sequence() {
        const STREAM: u64 = crate::stream::LEAF_STREAM_DISCRIMINATOR | 23;
        let (mut a, mut b) = pair();
        let (aid, bid) = (a.node_id(), b.node_id());
        let receive = a
            .open_stream(bid, "reopen", Reliability::Reliable, Some(STREAM), Some(23))
            .expect("open");
        let send = b
            .open_stream(aid, "reopen", Reliability::Reliable, Some(STREAM), Some(23))
            .expect("open");

        b.stream_send(send, b"before").expect("send");
        pump(&mut b, &mut a);
        assert_eq!(delivered(&mut a), vec![b"before".to_vec()]);
        pump(&mut a, &mut b);

        a.close_stream(receive).expect("close");
        b.stream_send(send, b"while-closed").expect("send");
        pump(&mut b, &mut a);
        assert_eq!(
            delivered(&mut a),
            vec![b"while-closed".to_vec()],
            "a closed stream's arrivals still reach the node, as a never-opened stream's do"
        );
        assert_eq!(
            a.counters().drops(DropReason::StreamClosed),
            0,
            "nothing is dropped for having closed"
        );
        pump(&mut a, &mut b);

        let reopened = a
            .open_stream(bid, "reopen", Reliability::Reliable, Some(STREAM), Some(23))
            .expect("reopen");
        b.stream_send(send, b"after").expect("send");
        pump(&mut b, &mut a);
        assert_eq!(
            drained(&mut a),
            (vec![b"after".to_vec()], Vec::new()),
            "the reopened consumer must resume at the peer's next sequence, \
             not wait for a zero the peer sent long ago, and nothing failed"
        );

        // The send half was never the receive half's to retire.
        a.stream_send(reopened, b"reply").expect("send");
        pump(&mut a, &mut b);
        assert_eq!(delivered(&mut b), vec![b"reply".to_vec()]);
    }

    /// A fire-and-forget stream closed just after its first grant and opened
    /// again sends on, though nothing reports each packet of it.
    #[test]
    fn a_fire_and_forget_stream_opened_again_does_not_wait_for_a_grant() {
        const STREAM: u64 = crate::stream::LEAF_STREAM_DISCRIMINATOR | 27;
        let (mut a, mut b) = pair();
        let bid = b.node_id();
        let window = net_wire::stream::DEFAULT_STREAM_WINDOW_BYTES as usize;
        for messages in [window / 2 / 4_096, 3 * window / 4_096] {
            let mode = Reliability::FireAndForget;
            let send = a
                .open_stream(bid, "again", mode, Some(STREAM), Some(27))
                .expect("open");
            for n in 0..messages {
                a.stream_send(send, &[0x7E; 4_096])
                    .unwrap_or_else(|e| panic!("{n} of {messages}: {e:?}"));
                pump(&mut a, &mut b);
                pump(&mut b, &mut a);
            }
            assert_eq!(delivered(&mut b).len(), messages);
            let wire = a.sessions.get(bid).expect("session").wire();
            let grants = wire.try_stream(STREAM).expect("open");
            assert!(grants.credit_grants_received() > 0);
            drop(grants);
            wire.close_stream(STREAM); // As a node does.
        }
    }

    /// The field report's own shape, on the fire-and-forget mode
    /// netcode rides: after the receiver opens and closes its half,
    /// small and fragmented payloads still arrive, exactly as before
    /// it ever opened. Before 0.45.1 every one of them was counted
    /// `StreamClosed` and none was delivered.
    #[test]
    fn a_closed_fire_and_forget_stream_delivers_like_one_never_opened() {
        const STREAM: u64 = crate::stream::LEAF_STREAM_DISCRIMINATOR | 25;
        let (mut a, mut b) = pair();
        let (aid, bid) = (a.node_id(), b.node_id());
        let send = b
            .open_stream(
                aid,
                "repro",
                Reliability::FireAndForget,
                Some(STREAM),
                Some(25),
            )
            .expect("open");
        let small = vec![0x41u8; 200];
        let big = vec![0x42u8; crate::frame::MAX_FRAGMENT_PAYLOAD * 2 + 7];
        let round = |a: &mut LeafNode, b: &mut LeafNode| -> Vec<Vec<u8>> {
            b.stream_send(send, &small).expect("send small");
            b.stream_send(send, &big).expect("send big");
            pump(b, a);
            let got = delivered(a);
            pump(a, b);
            got
        };

        assert_eq!(
            round(&mut a, &mut b),
            vec![small.clone(), big.clone()],
            "never opened: delivered"
        );
        let mine = a
            .open_stream(
                bid,
                "repro",
                Reliability::FireAndForget,
                Some(STREAM),
                Some(25),
            )
            .expect("open");
        assert_eq!(
            round(&mut a, &mut b),
            vec![small.clone(), big.clone()],
            "open: delivered"
        );
        a.close_stream(mine).expect("close");
        for n in 0..3 {
            assert_eq!(
                round(&mut a, &mut b),
                vec![small.clone(), big.clone()],
                "closed, round {n}: delivered exactly as before it was opened"
            );
        }
        assert_eq!(a.counters().drops(DropReason::StreamClosed), 0);
    }

    /// **A RESET starts a new receive lifetime inside one session.**
    /// Reassembly is keyed only by incarnation, so a head retained
    /// from before the reset used to wait for its old delayed tail
    /// and complete afterwards — delivering a payload from the
    /// lifetime that just ended, against the fresh cursor, behind the
    /// `PeerReset` the consumer had already been given.
    #[test]
    fn a_reset_retires_the_streams_partial_groups_and_leaves_the_send_half() {
        const STREAM: u64 = crate::stream::LEAF_STREAM_DISCRIMINATOR | 24;
        let (mut node, anchor) = connected();
        node.drain_events();

        let head = anchor_fragment(
            &anchor,
            STREAM,
            SUBPROTOCOL_EVENT_PLANE,
            24,
            true,
            9,
            0,
            crate::frame::FRAG_FRAGMENTED,
            b"head-",
        );
        let tail = anchor_fragment(
            &anchor,
            STREAM,
            SUBPROTOCOL_EVENT_PLANE,
            24,
            true,
            9,
            5,
            crate::frame::FRAG_FRAGMENTED | crate::frame::FRAG_LAST,
            b"tail",
        );
        node.on_datagram(ANCHOR, head, clock::now());
        assert_eq!(drained(&mut node), (Vec::new(), Vec::new()));

        let reset = anchor_packet(
            &anchor,
            net_wire::session::CONTROL_STREAM_ID,
            SUBPROTOCOL_STREAM_RESET,
            0,
            false,
            &net_wire::stream_window::StreamReset {
                stream_id: STREAM,
                resume_at: 1,
            }
            .encode(),
        );
        node.on_datagram(ANCHOR, reset, clock::now());
        assert_eq!(
            drained(&mut node),
            (Vec::new(), vec![(STREAM, StreamFailure::PeerReset)]),
            "the reset is the disposition, and it is the only one"
        );

        node.on_datagram(ANCHOR, tail, clock::now());
        assert_eq!(
            drained(&mut node),
            (Vec::new(), Vec::new()),
            "a payload from the retired receive lifetime must not be delivered \
             after the reset that ended it, and nothing new ends either"
        );

        // The send half is a different direction: the id stays
        // usable and the reset did not rewind this leaf's own
        // sequence space. The feedback the three arrivals queued is
        // cleared first, so what is counted is this send.
        node.take_outbound();
        let handle = node
            .open_stream(
                ANCHOR,
                "after-reset",
                Reliability::Reliable,
                Some(STREAM),
                Some(24),
            )
            .expect("the send half survives the peer's reset");
        node.stream_send(handle, b"mine").expect("send");
        assert_eq!(node.take_outbound().len(), 1);
    }

    /// After a reset the peer goes on where the reset says. What it sent from
    /// there on may have overtaken the reset: it was acknowledged, so it is
    /// delivered, and so is a message of which only the head had arrived.
    #[test]
    fn a_stream_goes_on_after_a_reset_with_what_overtook_it() {
        const STREAM: u64 = crate::stream::LEAF_STREAM_DISCRIMINATOR | 27;
        let reset = |anchor: &NetSession, resume_at| {
            anchor_packet(
                anchor,
                net_wire::session::CONTROL_STREAM_ID,
                SUBPROTOCOL_STREAM_RESET,
                0,
                false,
                &net_wire::stream_window::StreamReset {
                    stream_id: STREAM,
                    resume_at,
                }
                .encode(),
            )
        };
        let failed = vec![(STREAM, StreamFailure::PeerReset)];
        let (mut node, anchor) = connected();
        node.drain_events();
        let send = |payload: &[u8]| {
            anchor_packet(&anchor, STREAM, SUBPROTOCOL_EVENT_PLANE, 27, true, payload)
        };
        let part = |offset, flags, payload: &[u8]| {
            let plane = SUBPROTOCOL_EVENT_PLANE;
            anchor_fragment(&anchor, STREAM, plane, 27, true, 9, offset, flags, payload)
        };
        let first = send(b"first");
        let _lost = send(b"lost");
        let old_head = send(b"old");
        let held = send(b"held");
        let head = part(0, crate::frame::FRAG_FRAGMENTED, b"head-");
        let tail = part(
            5,
            crate::frame::FRAG_FRAGMENTED | crate::frame::FRAG_LAST,
            b"tail",
        );
        for packet in [first, old_head, held, head] {
            node.on_datagram(ANCHOR, packet, clock::now());
        }
        assert_eq!(drained(&mut node), (vec![b"first".to_vec()], vec![]));

        node.on_datagram(ANCHOR, reset(&anchor, 3), clock::now());
        assert_eq!(
            drained(&mut node),
            (vec![b"held".to_vec()], failed.clone()),
            "what was given up on is told, and what came after is delivered"
        );
        node.on_datagram(ANCHOR, tail, clock::now());
        node.on_datagram(ANCHOR, send(b"next"), clock::now());
        assert_eq!(
            drained(&mut node),
            (vec![b"head-tail".to_vec(), b"next".to_vec()], vec![])
        );

        // The usual case: nothing overtook it.
        let _lost = send(b"lost");
        node.on_datagram(ANCHOR, reset(&anchor, 8), clock::now());
        assert_eq!(drained(&mut node), (vec![], failed));
        node.on_datagram(ANCHOR, send(b"on"), clock::now());
        assert_eq!(drained(&mut node), (vec![b"on".to_vec()], vec![]));
    }

    /// The receive half of a stream ended, and its sender has opened it again as
    /// fire-and-forget: it has nothing to reset. Its next message is delivered,
    /// but none that was sent before the half ended.
    #[test]
    fn a_failed_stream_goes_on_with_a_sender_that_keeps_nothing() {
        const STREAM: u64 = crate::stream::LEAF_STREAM_DISCRIMINATOR | 29;
        let (mut node, anchor) = connected();
        node.drain_events();
        let send = |reliable, payload: &[u8]| {
            anchor_packet(
                &anchor,
                STREAM,
                SUBPROTOCOL_EVENT_PLANE,
                29,
                reliable,
                payload,
            )
        };
        let _lost = send(true, b"lost");
        let late = send(false, b"late");
        for _ in 0..=crate::stream::MAX_REORDER_HELD {
            node.on_datagram(ANCHOR, send(true, b"held"), clock::now());
        }
        let ended = vec![(STREAM, StreamFailure::ReorderOverflow)];
        assert_eq!(drained(&mut node), (vec![], ended));
        for refused in [late, send(true, b"reliable")] {
            node.on_datagram(ANCHOR, refused, clock::now());
        }
        assert_eq!(drained(&mut node), (vec![], vec![]));
        let _lost = send(false, b"lost");
        for payload in [b"new", b"and"] {
            node.on_datagram(ANCHOR, send(false, payload), clock::now());
        }
        let new = vec![b"new".to_vec(), b"and".to_vec()];
        assert_eq!(drained(&mut node), (new, vec![]));
    }

    /// What `net_wire::reliability::StreamMode` promises of a receive half,
    /// held against the whole inbound path: messages of one or more packets,
    /// lost, sent again and arriving in any order, on a stream that becomes
    /// reliable, whose sender gives up and goes on, and closes it and opens it in
    /// either mode. The peer answers the NACKs as `NetSession::answer_nack` does.
    #[test]
    fn what_is_sent_reaches_the_consumer_once_and_in_order() {
        const STREAM: u64 = crate::stream::LEAF_STREAM_DISCRIMINATOR | 28;
        const RESET: u16 = SUBPROTOCOL_STREAM_RESET;
        const PLANE: u16 = SUBPROTOCOL_EVENT_PLANE;
        struct Piece {
            message: u64,
            part: u16,
            parts: u16,
            flags: PacketFlags,
        }
        let build = |anchor: &NetSession, seq: u64, piece: &Piece| {
            let text = format!("{:06}", piece.message);
            let len = 6 / piece.parts;
            let offset = piece.part * len;
            let mut builder = anchor.thread_local_pool().get();
            if piece.parts > 1 {
                let last = piece.part + 1 == piece.parts;
                let last = if last { crate::frame::FRAG_LAST } else { 0 };
                let flags = crate::frame::FRAG_FRAGMENTED | last;
                builder.set_fragment(piece.message as u16 + 1, offset, flags);
            }
            let text = &text.as_bytes()[usize::from(offset)..usize::from(offset + len)];
            let events = [Bytes::copy_from_slice(text)];
            builder.build_subprotocol(STREAM, seq, &events, piece.flags, PLANE)
        };
        let mut arrived = 0;
        for seed in 0..1_500u64 {
            let (mut node, anchor) = connected();
            node.drain_events();
            let mut random = seed;
            let mut below = move |n: usize| {
                random = random
                    .wrapping_mul(6_364_136_223_846_793_005)
                    .wrapping_add(1_442_695_040_888_963_407);
                (random >> 33) as usize % n
            };
            let mut reliable = seed % 3 > 0;
            let mut boundary = reliable;
            let mut pieces: Vec<Piece> = vec![];
            // Those on their way, those that have to arrive, and the resets.
            let mut packets: Vec<u64> = vec![];
            let mut owed = std::collections::BTreeSet::new();
            let mut resets: Vec<u64> = vec![];
            let mut given_up = 0;
            let mut messages = 0;
            let mut got: Vec<u64> = vec![];
            let steps = below(60);
            for step in 0..steps + 200 {
                let last = step + 1 == steps + 200;
                let settles = step >= steps && !last;
                match if settles { 4 + below(5) } else { below(12) } {
                    choice if choice < 4 || last => {
                        let parts = [1, 1, 2, 3][below(4)];
                        let parts = if reliable && owed.len() < 8 { parts } else { 1 };
                        for part in 0..parts {
                            let flags = match (reliable, std::mem::take(&mut boundary)) {
                                (true, true) => {
                                    PacketFlags::RELIABLE.with(PacketFlags::MODE_BOUNDARY)
                                }
                                (true, false) => PacketFlags::RELIABLE,
                                _ => PacketFlags::NONE,
                            };
                            let seq = pieces.len() as u64;
                            if reliable {
                                owed.insert(seq);
                            }
                            if last || below(4) > 0 {
                                packets.push(seq);
                            }
                            pieces.push(Piece {
                                message: messages,
                                part,
                                parts,
                                flags,
                            });
                        }
                        messages += 1;
                    }
                    4..=7 if !packets.is_empty() => {
                        let seq = packets.swap_remove(below(packets.len()));
                        node.on_datagram(
                            ANCHOR,
                            build(&anchor, seq, &pieces[seq as usize]),
                            clock::now(),
                        );
                        // Its acknowledgement may be lost.
                        if below(4) > 0 {
                            owed.remove(&seq);
                        }
                    }
                    4..=8 if !owed.is_empty() => {
                        let again = owed.iter().nth(below(owed.len()));
                        packets.extend(again);
                    }
                    9 if !resets.is_empty() => {
                        // One of the last ones, again too.
                        let resume_at = resets[below(resets.len())];
                        let stream_id = STREAM;
                        let frame = net_wire::stream_window::StreamReset {
                            stream_id,
                            resume_at,
                        }
                        .encode();
                        let control = net_wire::session::CONTROL_STREAM_ID;
                        let packet = anchor_packet(&anchor, control, RESET, 0, false, &frame);
                        node.on_datagram(ANCHOR, packet, clock::now());
                    }
                    10 => {
                        // The sender gives up, and may open the stream anew.
                        if below(3) == 0 && !pieces.is_empty() {
                            given_up = pieces.len() as u64;
                            resets.push(given_up);
                            owed.clear();
                            boundary = reliable && below(2) == 0;
                        }
                    }
                    11 if !reliable && below(4) == 0 => (reliable, boundary) = (true, true),
                    // Closed and opened again with nothing outstanding.
                    11 if owed.is_empty() => {
                        reliable = below(2) == 0;
                        boundary = reliable;
                    }
                    _ => {}
                }
                if step + 2 == steps + 200 || last {
                    // Whatever is still on its way arrives, the reset first.
                    if let Some(&resume_at) = resets.last() {
                        let stream_id = STREAM;
                        let frame = net_wire::stream_window::StreamReset {
                            stream_id,
                            resume_at,
                        }
                        .encode();
                        let control = net_wire::session::CONTROL_STREAM_ID;
                        let packet = anchor_packet(&anchor, control, RESET, 0, false, &frame);
                        node.on_datagram(ANCHOR, packet, clock::now());
                    }
                    packets.extend(std::mem::take(&mut owed));
                    for seq in packets.drain(..) {
                        let packet = build(&anchor, seq, &pieces[seq as usize]);
                        node.on_datagram(ANCHOR, packet, clock::now());
                    }
                }
                if last || below(6) == 0 {
                    // A NACK names 65 at most.
                    for _ in 0..=pieces.len() / 65 {
                        let session = node.sessions.get(ANCHOR).expect("session");
                        let Some(nack) = session.gap_nacks().pop() else {
                            break;
                        };
                        let behind = (0..64).filter(|bit| nack.missing_bitmap >> bit & 1 > 0);
                        let named = behind.map(|bit| nack.next_expected + 1 + bit);
                        for seq in std::iter::once(nack.next_expected).chain(named) {
                            if pieces[seq as usize].flags.is_reliable() {
                                assert!(!last, "seed {seed}: {seq} has arrived");
                                continue;
                            }
                            let mut builder = anchor.thread_local_pool().get();
                            let filler = builder.build(STREAM, seq, &[], PacketFlags::NONE);
                            drop(builder);
                            node.on_datagram(ANCHOR, filler, clock::now());
                        }
                    }
                }
                let (data, failed) = drained(&mut node);
                assert!(
                    failed
                        .iter()
                        .all(|(_, why)| *why == StreamFailure::PeerReset),
                    "seed {seed}: {failed:?}"
                );
                got.extend(
                    data.iter()
                        .map(|text| String::from_utf8_lossy(text).parse::<u64>().expect("whole")),
                );
            }
            // Each as sent, once and in order.
            assert!(
                got.is_sorted_by(|a, b| a < b),
                "seed {seed}: once and in order: {got:?}"
            );
            for (seq, piece) in pieces.iter().enumerate() {
                let must_arrive = piece.flags.is_reliable() && seq as u64 >= given_up;
                assert!(
                    !must_arrive || got.contains(&piece.message),
                    "seed {seed}: message {} at {seq} is missing",
                    piece.message
                );
            }
            assert_eq!(got.last(), Some(&(messages - 1)), "seed {seed}: the last");
            let incarnation = node.sessions.get(ANCHOR).expect("session").incarnation();
            let stream = &node.rx_streams[&(incarnation, STREAM)];
            assert_eq!(
                (stream.held(), stream.next_expected()),
                (0, pieces.len() as u64),
                "seed {seed}: it waits for what is sent next"
            );
            arrived += got.len();
        }
        assert!(arrived > 10_000, "{arrived}");
    }

    /// **A group's plane belongs to its first fragment.** Same
    /// stream, origin, channel and contiguous sequences, changing
    /// only the completing piece's subprotocol: the payload used to
    /// be assembled and dispatched under that last arrival's plane,
    /// so an event body could be decoded as channel membership after
    /// both planes' sequences were acknowledged.
    #[test]
    fn a_fragment_group_cannot_be_completed_under_another_plane() {
        const STREAM: u64 = crate::stream::LEAF_STREAM_DISCRIMINATOR | 25;
        let (mut node, anchor) = connected();
        node.drain_events();

        let head = anchor_fragment(
            &anchor,
            STREAM,
            SUBPROTOCOL_EVENT_PLANE,
            25,
            true,
            11,
            0,
            crate::frame::FRAG_FRAGMENTED,
            b"head-",
        );
        // Everything the group binds is identical except the plane.
        let tail = anchor_fragment(
            &anchor,
            STREAM,
            SUBPROTOCOL_MEMBERSHIP,
            25,
            true,
            11,
            5,
            crate::frame::FRAG_FRAGMENTED | crate::frame::FRAG_LAST,
            b"tail",
        );
        node.on_datagram(ANCHOR, head, clock::now());
        node.on_datagram(ANCHOR, tail, clock::now());
        assert_eq!(
            node.counters().drops(DropReason::ReassemblyInconsistent),
            1,
            "the contradicting piece is refused and counted"
        );
        assert_eq!(
            drained(&mut node),
            (
                Vec::new(),
                vec![(STREAM, StreamFailure::ReassemblyAbandoned)]
            ),
            "a mixed-plane group must not be dispatched at all, and the head it \
             destroyed was already acknowledged, so the stream ends typed \
             rather than stopping silently"
        );
    }

    /// The control the plane witness needs: one plane throughout,
    /// arriving out of order, still assembles and still delivers.
    /// Without it "refuse every fragmented group" would pass above.
    #[test]
    fn a_consistent_group_arriving_out_of_order_still_assembles() {
        const STREAM: u64 = crate::stream::LEAF_STREAM_DISCRIMINATOR | 26;
        let (mut node, anchor) = connected();
        node.drain_events();

        let head = anchor_fragment(
            &anchor,
            STREAM,
            SUBPROTOCOL_EVENT_PLANE,
            26,
            true,
            13,
            0,
            crate::frame::FRAG_FRAGMENTED,
            b"head-",
        );
        let tail = anchor_fragment(
            &anchor,
            STREAM,
            SUBPROTOCOL_EVENT_PLANE,
            26,
            true,
            13,
            5,
            crate::frame::FRAG_FRAGMENTED | crate::frame::FRAG_LAST,
            b"tail",
        );
        node.on_datagram(ANCHOR, tail, clock::now());
        node.on_datagram(ANCHOR, head, clock::now());
        assert_eq!(node.counters().drops(DropReason::ReassemblyInconsistent), 0);
        assert_eq!(
            drained(&mut node),
            (vec![b"head-tail".to_vec()], Vec::new()),
            "one plane throughout still assembles, whatever order it arrives in"
        );
    }

    /// The mode is bound the same way, and it is not cosmetic: it is
    /// what the consumer cursor's gap disposition is chosen from, so
    /// a group whose pieces disagree about it has no single answer.
    #[test]
    fn a_fragment_group_cannot_change_its_mode_between_pieces() {
        const STREAM: u64 = crate::stream::LEAF_STREAM_DISCRIMINATOR | 27;
        let (mut node, anchor) = connected();
        node.drain_events();

        let head = anchor_fragment(
            &anchor,
            STREAM,
            SUBPROTOCOL_EVENT_PLANE,
            27,
            true,
            15,
            0,
            crate::frame::FRAG_FRAGMENTED,
            b"head-",
        );
        let tail = anchor_fragment(
            &anchor,
            STREAM,
            SUBPROTOCOL_EVENT_PLANE,
            27,
            false,
            15,
            5,
            crate::frame::FRAG_FRAGMENTED | crate::frame::FRAG_LAST,
            b"tail",
        );
        node.on_datagram(ANCHOR, head, clock::now());
        node.on_datagram(ANCHOR, tail, clock::now());
        assert_eq!(
            node.counters().drops(DropReason::ReassemblyInconsistent),
            1,
            "a piece claiming another mode is not a piece of this group"
        );
        assert_eq!(
            drained(&mut node),
            (
                Vec::new(),
                vec![(STREAM, StreamFailure::ReassemblyAbandoned)]
            ),
        );
    }

    /// **X2: the terminal disposition belongs to the shared admission
    /// path.** `open_stream` and `check_handle` refused a stream whose
    /// send half had failed, but `publish` never looks at a handle —
    /// it derives its own stream id and went straight to
    /// `build_packets`, so a channel could keep queueing publications
    /// onto a sequence space the peer had already been told to reset.
    ///
    /// Driven by real exhaustion, not an injected `send_failed` entry:
    /// the publication is queued, never delivered and therefore never
    /// acknowledged, and the wire's own RTO/retry machinery
    /// (`ReliableStream::UNKNOWN_PATH_RTO`, `DEFAULT_MAX_RETRIES`) gives up
    /// on it. What is asserted is the refusal a caller sees, that
    /// nothing new was queued, and that another channel on the same
    /// session is untouched — a per-stream verdict, not a session one.
    #[test]
    fn an_exhausted_channel_refuses_publish_while_another_channel_still_sends() {
        let (mut a, b) = pair();
        let bid = b.node_id();
        let alpha = crate::channel::Channel::new("alpha").expect("channel");

        a.publish(bid, "alpha", b"one").expect("first publish");
        assert!(
            !a.take_outbound().is_empty(),
            "precondition: the publication reached the transport queue"
        );

        // Nothing is ever delivered to `b`, so nothing is ever
        // acknowledged. Retransmits are driven by the wire clock, so
        // this waits on it rather than reaching into the window — and
        // it waits the wire's OWN give-up horizon (the doubling RTO
        // ladder, `DEFAULT_MAX_RETRIES` attempts) rather than a magic
        // iteration count, so a change to that pacing moves this test
        // with it instead of breaking it.
        let horizon = net_wire::reliability::ReliableStream::give_up_horizon(
            net_wire::reliability::ReliableStream::UNKNOWN_PATH_RTO,
            net_wire::reliability::ReliableStream::DEFAULT_MAX_RETRIES,
        );
        // Through the seam, not `std::time::Instant`: the boundary
        // test denies a direct clock read anywhere in this file,
        // including test code, because a `#[cfg(test)]` exception
        // would be one grep away from becoming a production one.
        let started = clock::now();
        let mut failure = None;
        while started.elapsed() < horizon * 2 {
            std::thread::sleep(std::time::Duration::from_millis(30));
            a.tick(clock::now());
            a.take_outbound();
            let (_, failed) = drained(&mut a);
            if let Some(hit) = failed
                .iter()
                .find(|(stream_id, _)| *stream_id == alpha.publish_stream_id())
            {
                failure = Some(*hit);
                break;
            }
        }
        assert_eq!(
            failure,
            Some((
                alpha.publish_stream_id(),
                StreamFailure::RetransmitsExhausted
            )),
            "precondition: the channel's send half must fail terminally on its own"
        );

        let refused = a.publish(bid, "alpha", b"two");
        assert!(
            matches!(refused, Err(LeafError::Session(_))),
            "a publication on an exhausted channel must be refused, got {refused:?}"
        );
        assert!(
            a.take_outbound().is_empty(),
            "and nothing may be queued for a sequence space the peer has reset"
        );

        a.publish(bid, "beta", b"three")
            .expect("another channel on the same session must remain usable");
        assert!(
            !a.take_outbound().is_empty(),
            "the verdict is per stream, not per session"
        );
    }

    /// **L5: a terminal send half must give its stamp reservation
    /// back.** Every retained reliable descriptor also needs a header
    /// stamp, and the stamps live in ONE session-wide table whose cap
    /// X4 made deliberately non-evicting: `build_packets` refuses a
    /// message it cannot stamp rather than deleting another stream's
    /// ownership. The only paths that released a slot were a
    /// cumulative ack and destroying the session — and a stream whose
    /// retransmits ran out will never be acked. So streams that had
    /// already ended terminally kept their slots forever while owning
    /// no descriptor at all, and enough of them closed the session's
    /// reliable admission permanently, refusing exactly the "use
    /// another stream id" recovery `ReliableWindowFull` offers.
    ///
    /// Driven end-to-end on the real mechanisms: the table is filled
    /// through the public handle-send path until the session itself
    /// refuses (the stream count is discovered, not assumed), the
    /// terminal verdict comes from the wire's own RTO/retry ladder
    /// with nothing ever delivered or acknowledged, and what is
    /// asserted is what a caller can observe — a fresh id admitted
    /// again after the owners ended.
    ///
    /// The cap itself is untouched, and
    /// `LeafSession::retire_stream_stamps` is bounded to the one
    /// `stream_id` that died; that nothing live is ever evicted is
    /// X4's `a_full_stamp_table_refuses_a_new_stream_rather_than_evicting_an_owned_one`.
    #[test]
    fn an_exhausted_stream_returns_its_stamps_so_a_fresh_id_is_admitted() {
        let (mut a, b) = pair();
        let bid = b.node_id();
        let base = 0x0002_0000_0000_0020u64;
        // Less than the default window holds, by its bytes and its descriptors.
        let per_stream = 512;

        // Fill the shared table: successive ids, each kept inside its
        // own per-stream descriptor window so no per-stream check is
        // what refuses, until the session-wide stamp budget is what
        // does.
        let mut owners: Vec<u64> = Vec::new();
        let refusal = loop {
            let id = base + owners.len() as u64;
            let handle = a
                .open_stream(bid, "", Reliability::Reliable, Some(id), None)
                .expect("the session is established");
            let mut refusal = None;
            for _ in 0..per_stream {
                if let Err(e) = a.stream_send(handle, b"x") {
                    refusal = Some(e);
                    break;
                }
            }
            a.take_outbound();
            match refusal {
                Some(e) => break e,
                None => owners.push(id),
            }
            assert!(
                owners.len() < 64,
                "the session-wide stamp cap must be reachable this way"
            );
        };
        assert!(
            matches!(refusal, LeafError::ReliableWindowFull { .. }),
            "precondition: the stamp table must be full, got {refusal:?}"
        );
        assert!(
            owners.len() > 1,
            "precondition: the defect needs more than one stream in the table"
        );

        // Nothing is ever delivered to `b`, so nothing is ever
        // acknowledged, and the wire's own doubling-RTO ladder gives
        // up. Waited against `give_up_horizon` rather than an
        // iteration count, and read through the clock seam — the
        // dependency-boundary test denies a direct `Instant` anywhere
        // in this file, test code included.
        let horizon = net_wire::reliability::ReliableStream::give_up_horizon(
            net_wire::reliability::ReliableStream::UNKNOWN_PATH_RTO,
            net_wire::reliability::ReliableStream::DEFAULT_MAX_RETRIES,
        );
        let started = clock::now();
        let mut dead: Vec<u64> = Vec::new();
        while started.elapsed() < horizon * 3 && dead.len() < owners.len() {
            std::thread::sleep(std::time::Duration::from_millis(30));
            a.tick(clock::now());
            a.take_outbound();
            let (_, failed) = drained(&mut a);
            for (stream_id, reason) in failed {
                if owners.contains(&stream_id) && reason == StreamFailure::RetransmitsExhausted {
                    dead.push(stream_id);
                }
            }
        }
        assert_eq!(
            dead.len(),
            owners.len(),
            "precondition: every owner's send half must fail terminally on its own"
        );

        // The recovery the refusal advertises. A fresh id needs a
        // stamp, and the whole budget was held by streams that can
        // never rebuild anything again.
        let fresh = base + owners.len() as u64 + 1;
        let handle = a
            .open_stream(bid, "", Reliability::Reliable, Some(fresh), None)
            .expect("a fresh id is not a failed one");
        a.stream_send(handle, b"x")
            .expect("ended streams must not hold the session's stamp budget forever");
        assert!(
            !a.take_outbound().is_empty(),
            "and the admitted message must actually be queued"
        );
    }

    /// **A send half's terminal is reported ONCE**, however its
    /// retry ladder ends.
    ///
    /// `end_receive_half`'s doctrine — "the consumer is told once" —
    /// held only for the receive half. The wire's give-up flag is
    /// take-and-clear and re-set by **every** later give-up pass, and
    /// a stream whose descriptors are born over a span wider than one
    /// sweep cadence splits its ladder: one wave exhausts while the
    /// next wave runs a sweep behind it for its whole life, so the
    /// wire gives up on the one stream in TWO passes. Each later wave
    /// was a second `StreamFailed`, a second `StreamReset` at a peer
    /// that had already reset — and may have reopened — the id, a
    /// second `DropReason::StreamFailed` count, and a second
    /// `retire_stream_stamps` against stamps the terminal already
    /// gave back.
    ///
    /// The split is constructed, not waited for: two sends, a gap far
    /// wider than one sweep cadence, two more sends. The collection
    /// window outlives BOTH give-ups (`give_up_horizon` per wave, the
    /// second born late), so "once" is observed against the whole
    /// death and not just its first half. The positive control is the
    /// terminal itself: the handle's send is refused typed
    /// afterwards, so one report is "one of at least one", not
    /// silence.
    #[test]
    fn a_send_half_that_gives_up_in_two_waves_is_reported_once() {
        let (mut a, b) = pair();
        let bid = b.node_id();
        let stream = crate::stream::LEAF_STREAM_DISCRIMINATOR | 0x27;
        let handle = a
            .open_stream(bid, "", Reliability::Reliable, Some(stream), None)
            .expect("open");

        // Wave one.
        a.stream_send(handle, b"w1").expect("send");
        a.stream_send(handle, b"w2").expect("send");
        a.take_outbound();
        // Far wider than one sweep cadence (the 30 ms tick below), so
        // the two waves' ladders never share a sweep.
        std::thread::sleep(std::time::Duration::from_millis(500));
        // Wave two.
        a.stream_send(handle, b"w3").expect("send");
        a.stream_send(handle, b"w4").expect("send");
        a.take_outbound();

        let horizon = net_wire::reliability::ReliableStream::give_up_horizon(
            net_wire::reliability::ReliableStream::UNKNOWN_PATH_RTO,
            net_wire::reliability::ReliableStream::DEFAULT_MAX_RETRIES,
        );
        let started = clock::now();
        let mut terminals = 0u64;
        // Outliving BOTH waves: wave two is born 500 ms late and
        // gives up `give_up_horizon` after that.
        while started.elapsed() < horizon + std::time::Duration::from_millis(1_500) {
            std::thread::sleep(std::time::Duration::from_millis(30));
            a.tick(clock::now());
            a.take_outbound();
            for (stream_id, reason) in drained(&mut a).1 {
                if stream_id == stream && reason == StreamFailure::RetransmitsExhausted {
                    terminals += 1;
                }
            }
        }
        assert_eq!(
            terminals, 1,
            "the consumer is told the send half died ONCE, however many waves its retry \
             ladder ended in"
        );
        assert!(
            matches!(a.stream_send(handle, b"after"), Err(LeafError::Session(_))),
            "the one report names a real terminal: the handle's send is refused typed"
        );
    }

    /// **After promotion, a still-open fire-and-forget handle's
    /// send is delivered under the reliable contract.** Kyra's R3-3
    /// closure is disjunctive — older producers inherit the stream's
    /// mode, *or* a fire-and-forget send on a promoted stream is
    /// refused typed — and this leaf inherits. The observable
    /// consequence, and the whole reason the choice matters, is what
    /// happens to that send when an earlier reliable sequence is
    /// lost: it is HELD behind the gap and retained for retransmit,
    /// so both messages arrive in sequence order. Left
    /// fire-and-forget it would have been released immediately, past
    /// a hole its own stream still owed, and the reliable message
    /// behind it would then have been refused as a duplicate of a
    /// sequence the cursor had already walked over.
    ///
    /// Nothing here inspects a flag: the recovery runs entirely
    /// through production paths — the receiver's gap report, the
    /// sender's retained descriptor, a rebuild with a fresh AEAD
    /// counter — and the assertion is the application's own byte
    /// stream, in order.
    #[test]
    fn a_fire_and_forget_send_after_promotion_is_held_and_recovered_in_order() {
        const STREAM: u64 = crate::stream::LEAF_STREAM_DISCRIMINATOR | 0x5B;
        let (mut a, mut b) = pair();
        let bid = b.node_id();
        let faf = a
            .open_stream(bid, "", Reliability::FireAndForget, Some(STREAM), None)
            .expect("fire-and-forget handle");
        let reliable = a
            .open_stream(bid, "", Reliability::Reliable, Some(STREAM), None)
            .expect("a reliable handle promotes the stream");

        // The promoting send, lost on the wire.
        a.stream_send(reliable, b"reliable-head").expect("send");
        assert_eq!(a.take_outbound().len(), 1, "one packet, and it is lost");

        // The older handle is still valid and still asks for
        // fire-and-forget. The stream's mode is the contract.
        a.stream_send(faf, b"through-the-old-handle").expect("send");
        assert_eq!(pump(&mut a, &mut b), 1);
        assert!(
            delivered(&mut b).is_empty(),
            "a send on a promoted stream must not be released past a \
             reliable hole the stream still owes"
        );

        // Production recovery: b's gap report reaches a, a rebuilds
        // the descriptor it retained, and b releases both in order.
        assert!(pump(&mut b, &mut a) > 0, "the receiver must ask");
        assert!(pump(&mut a, &mut b) > 0, "the sender must answer");
        assert_eq!(
            delivered(&mut b),
            vec![
                b"reliable-head".to_vec(),
                b"through-the-old-handle".to_vec()
            ],
            "both messages, in sequence order, after recovery"
        );
    }

    /// **The boundary signal is applied at admission of the head,
    /// not at emission of the completed message.** A reliable
    /// fragment head produces no delivery record — the group is not
    /// yet complete — so a receive path that learns the mode
    /// boundary from records never learns it from a fragmented
    /// message's first packet. Here the prefix the boundary
    /// concedes is a genuinely lost fire-and-forget sequence: no
    /// retransmit can ever produce it, so a consumer that has not
    /// been told where the reliable region starts holds the
    /// assembled message forever behind a hole nothing can fill.
    #[test]
    fn a_boundary_on_a_fragment_head_concedes_the_lost_prefix_before_the_group_completes() {
        const STREAM: u64 = crate::stream::LEAF_STREAM_DISCRIMINATOR | 0x5C;
        let (mut a, mut b) = pair();
        let bid = b.node_id();
        let faf = a
            .open_stream(bid, "", Reliability::FireAndForget, Some(STREAM), None)
            .expect("fire-and-forget handle");
        a.stream_send(faf, b"faf-0").expect("send");
        assert_eq!(pump(&mut a, &mut b), 1);
        assert_eq!(delivered(&mut b), vec![b"faf-0".to_vec()]);

        // Sequence 1, fire-and-forget and genuinely lost: its sender
        // retained nothing, so it is unrecoverable by construction.
        a.stream_send(faf, b"faf-1").expect("send");
        assert_eq!(a.take_outbound().len(), 1, "dropped, never rebuilt");

        // The promotion arrives as a two-fragment reliable message,
        // so the boundary rides a packet that completes nothing.
        let reliable = a
            .open_stream(bid, "", Reliability::Reliable, Some(STREAM), None)
            .expect("reliable handle");
        let body = vec![0x5a; 9000];
        a.stream_send(reliable, &body).expect("send");
        let pieces = a.take_outbound();
        assert_eq!(pieces.len(), 2, "the boundary is on a fragment head");
        for piece in pieces {
            b.on_datagram(a.node_id(), piece.packet, clock::now());
        }
        assert_eq!(
            delivered(&mut b),
            vec![body],
            "the head's boundary concedes the lost fire-and-forget \
             prefix, so the completed reliable message is delivered"
        );
    }

    /// **R4-10, the owner's ruling (b).** A stream record names the
    /// peer whose session delivered it.
    ///
    /// One label opened to two peers is **one stream id on two
    /// sessions**: `stream_id_from_label` hashes the label and
    /// nothing else, and an explicit id matches a publish contract,
    /// so neither derivation involves the peer. That composition is
    /// supported. What was missing was the attribution — the event
    /// carried `stream_id`, `seq` and `payload` and no peer at all,
    /// so every consumer that filters the node-wide event stream by
    /// id had no way to tell one session's payload from another's,
    /// and two wrappers under one label both accepted whichever
    /// peer's record arrived.
    ///
    /// The assertion is **nonce correlation, not counts**: each
    /// peer's own payload must be attributed to that peer and the
    /// other's must not. A count-based check passes in exactly the
    /// broken case, where one peer's payload is delivered twice.
    #[test]
    fn stream_records_name_the_peer_whose_session_delivered_them() {
        let (mut a, mut b) = pair();
        let (aid, bid) = (a.node_id(), b.node_id());

        // A third leaf, established with b through the same real
        // discovery-then-proof sequence `pair` uses.
        let mut c = LeafNode::new(identity(0x63), 3);
        let cid = c.node_id();
        let from_b = b.build_announcement(&["pair".to_string()]).expect("b");
        let from_c = c.build_announcement(&["pair".to_string()]).expect("c");
        assert!(c.ingest_announcement(&from_b));
        assert!(b.ingest_announcement(&from_c));
        let msg1 = c
            .begin_handshake(bid, &PSK, b.identity().noise().public_key(), 11)
            .expect("msg1");
        let msg2 = b.accept_handshake(cid, &PSK, &msg1, 11).expect("msg2");
        c.complete_handshake(bid, &msg2).expect("install");
        assert_eq!(pump(&mut c, &mut b), 1, "c's establishment proof crossed");
        assert_eq!(b.take_verified_admissions(), vec![cid]);
        b.drain_events();

        // ONE label. b holds a stream to each peer under it, and the
        // two ids are the same number — that is the premise, not an
        // accident, and it is asserted rather than assumed.
        let label = "inbox";
        let to_a = b
            .open_stream(aid, label, Reliability::Reliable, None, None)
            .expect("b opens its stream to a");
        let to_c = b
            .open_stream(cid, label, Reliability::Reliable, None, None)
            .expect("b opens its stream to c");
        assert_eq!(
            to_a.stream_id, to_c.stream_id,
            "one label is one id: the derivation does not involve the peer"
        );
        assert_eq!(to_a.stream_id, crate::stream::stream_id_from_label(label));

        // Each peer sends its own nonce on that id.
        let nonce_a = b"nonce-from-a";
        let nonce_c = b"nonce-from-c";
        let from_a_stream = a
            .open_stream(bid, label, Reliability::Reliable, None, None)
            .expect("a opens its half");
        let from_c_stream = c
            .open_stream(bid, label, Reliability::Reliable, None, None)
            .expect("c opens its half");
        a.stream_send(from_a_stream, nonce_a).expect("a sends");
        c.stream_send(from_c_stream, nonce_c).expect("c sends");
        assert_eq!(pump(&mut a, &mut b), 1);
        assert_eq!(pump(&mut c, &mut b), 1);

        let attributed: Vec<(NodeId, u64, Vec<u8>)> = b
            .drain_events()
            .into_iter()
            .filter_map(|e| match e {
                LeafEvent::StreamData {
                    peer_node,
                    stream_id,
                    payload,
                    ..
                } => Some((peer_node, stream_id, payload.to_vec())),
                _ => None,
            })
            .collect();

        assert_eq!(
            attributed,
            vec![
                (aid, to_a.stream_id, nonce_a.to_vec()),
                (cid, to_c.stream_id, nonce_c.to_vec()),
            ],
            "each peer's nonce must be attributed to that peer on the shared id"
        );
    }

    /// The same `StreamData` carries the incarnation of the session
    /// that delivered it, so a consumer can attribute a payload to
    /// an exact establishment rather than to a peer id that may have
    /// been re-handshaked since.
    #[test]
    fn a_stream_record_carries_its_session_incarnation() {
        let (mut a, mut b) = pair();
        let bid = b.node_id();
        let incarnation = b
            .sessions
            .get(a.node_id())
            .expect("the session b admitted")
            .incarnation();
        let handle = a
            .open_stream(bid, "provenance", Reliability::Reliable, None, None)
            .expect("open");
        a.stream_send(handle, b"x").expect("send");
        pump(&mut a, &mut b);
        let seen: Vec<u64> = b
            .drain_events()
            .into_iter()
            .filter_map(|e| match e {
                LeafEvent::StreamData {
                    incarnation: seen, ..
                } => Some(seen),
                _ => None,
            })
            .collect();
        assert_eq!(seen, vec![incarnation]);
    }

    /// **R4-4, the other order.** A call whose reply carrier the
    /// application already owns is refused before anything is
    /// queued.
    ///
    /// Her probe drives the order that reaches `open_stream` second.
    /// Fixing only that one would have left the conflict intact
    /// under the reverse schedule: open the application stream
    /// first, call afterwards, and the RPC plane would take a
    /// carrier whose application owner had already been admitted and
    /// was already receiving on it — that owner's next payload
    /// becoming `Dropped { UnknownCall }` with no refusal anywhere.
    /// A carrier has exactly one owner, and registration is where
    /// that is settled, in both directions.
    #[test]
    fn a_call_cannot_take_a_carrier_an_application_stream_already_owns() {
        let (mut a, mut b) = pair();
        let aid = a.node_id();
        let service = "reverse.ownership";
        let name = b.reply_channel_for(service).expect("a reply channel");
        let route = crate::Channel::new(&name).expect("canonical").canonical();
        let carrier = crate::channel::publish_stream_id(route);

        // The application registers first, and succeeds.
        b.open_stream(
            aid,
            "application",
            Reliability::Reliable,
            Some(carrier),
            Some(route as u16),
        )
        .expect("an unreserved carrier admits an application stream");

        let refused = b
            .call(aid, service, b"q", Some(1))
            .expect_err("the call must be refused, not silently shadow the admitted owner");
        match &refused {
            LeafError::Session(message) => {
                assert!(
                    message.contains("already opened as an application stream"),
                    "the refusal must name the conflict: {message}"
                );
            }
            other => panic!("expected a typed session refusal, got {other:?}"),
        }
        assert!(
            b.take_outbound().is_empty(),
            "a refused call queues nothing: no membership frame, no request"
        );

        // And the application's ownership survived the refusal: its
        // payload is delivered, not classified as an nRPC reply.
        let send = a
            .open_stream(
                b.node_id(),
                "application",
                Reliability::Reliable,
                Some(carrier),
                Some(route as u16),
            )
            .expect("a's half");
        a.stream_send(send, b"opaque").expect("send");
        pump(&mut a, &mut b);
        assert_eq!(delivered(&mut b), vec![b"opaque".to_vec()]);
    }

    /// Install a session with `peer` on `node`, the way `connected()`
    /// does for the anchor — no announcement, so no establishment
    /// proof is owed and `complete_handshake` installs directly.
    ///
    /// Returns the peer's own [`NetSession`], like `connected()` —
    /// so a witness can have the peer SEND. A control that must
    /// arrive "from the wrong peer" needs a real second session to
    /// arrive on; a packet naming a peer with no session is refused
    /// `NoSession` before anything above the transport sees it.
    fn connect_peer(node: &mut LeafNode, peer: NodeId, slot: u32) -> NetSession {
        let anchor_key = anchor_static();
        let prologue = handshake_prologue(
            crate::session::routing_id(node.node_id()),
            crate::session::routing_id(peer),
        );
        let mut responder = NoiseHandshake::responder_with_prologue(&PSK, &anchor_key, &prologue)
            .expect("responder");
        let msg1 = node
            .begin_handshake(peer, &PSK, anchor_key.public_key(), slot)
            .expect("msg1");
        let parsed = ParsedPacket::parse(msg1, rtc_addr(slot, 1)).expect("parses");
        responder.read_message(&parsed.payload).expect("reads msg1");
        let msg2 = responder.write_message(&[]).expect("msg2");
        let msg2_packet = PacketBuilder::new(&[0u8; 32], 0).build_handshake(&msg2);
        node.complete_handshake(peer, &msg2_packet)
            .expect("install");
        let keys = responder.into_session_keys().expect("keys");
        NetSession::new(keys, rtc_addr(slot, 1), 2, false)
    }

    /// **#8.** A message 2 that fails to validate must not destroy
    /// the pending it failed to complete — `CallTable::deliver`'s
    /// rule ("a wrong-owner frame neither completes the call nor
    /// takes its slot") applied to the handshake. The positive
    /// control is decisive: after garbage AND a superseded attempt's
    /// delayed message 2, the live attempt's real message 2 must
    /// still complete. The remove-then-validate shape fails exactly
    /// there — and worse, mis-routes the real message 2 into
    /// `accept_handshake` as a message 1.
    #[test]
    fn a_bad_or_stale_message_2_leaves_the_live_handshake_in_flight() {
        let mut node = LeafNode::new(identity(0x11), 0x1000);
        let anchor_key = anchor_static();
        let prologue = handshake_prologue(
            crate::session::routing_id(node.node_id()),
            crate::session::routing_id(ANCHOR),
        );

        // Attempt one: answered by the peer, but its message 2 is
        // delayed in flight.
        let mut responder_one =
            NoiseHandshake::responder_with_prologue(&PSK, &anchor_key, &prologue)
                .expect("responder");
        let msg1 = node
            .begin_handshake(ANCHOR, &PSK, anchor_key.public_key(), 0)
            .expect("msg1");
        let parsed = ParsedPacket::parse(msg1, rtc_addr(0, 1)).expect("parses");
        responder_one
            .read_message(&parsed.payload)
            .expect("reads msg1");
        let stale_msg2 = PacketBuilder::new(&[0u8; 32], 0)
            .build_handshake(&responder_one.write_message(&[]).expect("msg2"));

        // Attempt two supersedes it.
        let mut responder_two =
            NoiseHandshake::responder_with_prologue(&PSK, &anchor_key, &prologue)
                .expect("responder");
        let msg1 = node
            .begin_handshake(ANCHOR, &PSK, anchor_key.public_key(), 0)
            .expect("msg1");
        let parsed = ParsedPacket::parse(msg1, rtc_addr(0, 1)).expect("parses");
        responder_two
            .read_message(&parsed.payload)
            .expect("reads msg1");
        let live_msg2 = PacketBuilder::new(&[0u8; 32], 0)
            .build_handshake(&responder_two.write_message(&[]).expect("msg2"));

        // Garbage: refused, and the handshake is still in flight.
        assert!(node.complete_handshake(ANCHOR, b"not a packet").is_err());
        assert!(
            node.is_handshaking(ANCHOR),
            "a failed read must take neither the pending nor the entry"
        );

        // The superseded attempt's delayed message 2: refused as
        // STALE — nothing installs and the live pending is untouched.
        assert!(node.complete_handshake(ANCHOR, &stale_msg2).is_err());
        assert!(
            node.is_handshaking(ANCHOR),
            "a stale message 2 must not take the live attempt's pending"
        );
        assert!(
            !node.has_session(ANCHOR),
            "and a retired attempt's message 2 installs nothing"
        );

        // The positive control: the live attempt still completes.
        node.complete_handshake(ANCHOR, &live_msg2)
            .expect("the real message 2 completes the handshake it belongs to");
        assert!(node.has_session(ANCHOR));
    }

    /// **#9.** A pending handshake is bounded twice: the owning
    /// attempt's retirement releases it, and `tick` reaps one whose
    /// owner never did. Without either, `is_handshaking` sticks
    /// `true` and the peer can never initiate again.
    #[test]
    fn a_pending_handshake_is_reaped_at_its_deadline_and_released_by_retirement() {
        let mut node = LeafNode::new(identity(0x11), 0x1000);
        let anchor_key = anchor_static();

        let _msg1 = node
            .begin_handshake(ANCHOR, &PSK, anchor_key.public_key(), 0)
            .expect("msg1");
        assert!(node.is_handshaking(ANCHOR));
        assert!(
            node.release_handshake(ANCHOR),
            "the attempt's terminal transition releases the entry"
        );
        assert!(!node.is_handshaking(ANCHOR));
        assert!(!node.release_handshake(ANCHOR), "released exactly once");

        let _msg1 = node
            .begin_handshake(ANCHOR, &PSK, anchor_key.public_key(), 0)
            .expect("msg1");
        assert!(node.is_handshaking(ANCHOR));
        // The pre-deadline control: one tick BEFORE the deadline must
        // leave the handshake in flight. A single post-deadline tick
        // cannot tell a deadline sweep from an unconditional reaper —
        // which would kill every in-flight handshake on unrelated
        // traffic — so the sweep is driven on both sides of the
        // deadline and only the far side reaps.
        node.tick(clock::now());
        assert!(
            node.is_handshaking(ANCHOR),
            "a tick before the deadline must not reap an in-flight handshake"
        );
        let later = clock::now() + core::time::Duration::from_millis(HANDSHAKE_DEADLINE_MS + 1_000);
        node.tick(later);
        assert!(
            !node.is_handshaking(ANCHOR),
            "a pending that ends only on a message a dead peer will never send must not wedge \
             every future handshake from that peer"
        );
    }

    /// **#10.** The call slot is released on BOTH error paths of the
    /// request build — the encode refusal took the slot and leaked it
    /// until its deadline, `Backpressure`-refusing every later call
    /// behind one oversized body.
    #[test]
    fn a_refused_request_encode_releases_its_call_slot() {
        let (mut node, _anchor) = connected();
        let oversized = vec![0u8; crate::rpc_wire::MAX_RPC_BODY_LEN + 1];
        node.call(ANCHOR, "app.orders", &oversized, Some(5_000))
            .expect_err("an over-cap body is refused at encode");
        assert_eq!(
            node.calls.in_flight(),
            0,
            "the registration must be released exactly as the send-failure path releases it"
        );
    }

    /// **#11.** `unsubscribe` must not release a membership the nRPC
    /// plane owns: the wire Unsubscribe would destroy the anchor's
    /// roster entry while the plane still reports the channel
    /// subscribed, and `ensure_reply_subscription` would then never
    /// re-subscribe — every later call strands its reply to a bare
    /// deadline. The observable: no frame reaches the wire, and the
    /// plane's membership keeps working (a later call does not
    /// re-subscribe).
    #[test]
    fn an_unsubscribe_cannot_release_a_reply_carrier_the_rpc_plane_owns() {
        let (mut node, _anchor) = connected();
        node.drain_events();
        let _call = node
            .call(ANCHOR, "app.orders", b"a", Some(60_000))
            .expect("call");
        assert_eq!(node.take_outbound().len(), 2, "subscribe + request");
        let name = node.reply_channel_for("app.orders").expect("name");

        node.unsubscribe(ANCHOR, &name)
            .expect_err("the nRPC plane's membership is not the application's to release");
        assert!(
            node.take_outbound().is_empty(),
            "no Unsubscribe may reach the wire: it would destroy the anchor roster entry the \
             plane still reports subscribed"
        );

        let _call = node
            .call(ANCHOR, "app.orders", b"b", Some(60_000))
            .expect("call");
        assert_eq!(
            node.take_outbound().len(),
            1,
            "the membership is intact: one request and no new Subscribe"
        );
    }

    /// **#12.** The reply-carrier fence covers Channel owners in both
    /// directions — an application `subscribe`/`publish` on an id
    /// that is (or becomes) a reply carrier used to be silently taken
    /// over, after which the application's own payloads came back
    /// `Dropped { UnknownCall }`.
    #[test]
    fn the_reply_carrier_fence_covers_channel_owners_in_both_directions() {
        // Application first: the call is refused at registration, and
        // nothing is queued.
        let (mut node, _anchor) = connected();
        let name = node.reply_channel_for("app.orders").expect("name");
        node.subscribe(ANCHOR, &name)
            .expect("application subscribe");
        node.take_outbound();
        node.call(ANCHOR, "app.orders", b"a", Some(60_000))
            .expect_err("a call cannot take a carrier an application channel already owns");
        assert!(
            node.take_outbound().is_empty(),
            "a refused call queues nothing: no membership frame, no request"
        );

        // Reply plane first: the application is refused at
        // registration, in both verbs.
        let (mut node, _anchor) = connected();
        let _call = node
            .call(ANCHOR, "app.orders", b"a", Some(60_000))
            .expect("call");
        node.take_outbound();
        let name = node.reply_channel_for("app.orders").expect("name");
        node.subscribe(ANCHOR, &name)
            .expect_err("subscribe on a live reply carrier is refused");
        node.publish(ANCHOR, &name, b"x")
            .expect_err("publish on a live reply carrier is refused");
        assert!(node.take_outbound().is_empty(), "and nothing is queued");
    }

    /// **#13 / #57.** The transport-loss path releases the session
    /// fenced by the incarnation the dying channel carried: a
    /// predecessor channel's late close is a no-op against its
    /// successor, and the close naming the live establishment
    /// releases it with in-flight calls failing `SessionLost` — the
    /// disposition §8 promises — rather than burning their deadline
    /// into `Timeout`.
    #[test]
    fn a_transport_loss_naming_its_incarnation_releases_the_session_and_fails_calls_typed() {
        const PEER: NodeId = 0x3333_4444_5555_6666;
        let (mut node, _anchor) = connected();
        connect_peer(&mut node, PEER, 10);
        let incarnation = node.session_incarnation(PEER).expect("session");

        // A predecessor channel's late close names an incarnation
        // this session is not.
        assert!(
            !node.drop_session_if_incarnation(
                PEER,
                incarnation.wrapping_add(1),
                "the DataChannel closed"
            ),
            "a late close naming a different establishment is refused"
        );
        assert!(node.has_session(PEER), "the successor is untouched");

        let mut rx = node
            .call(PEER, "app.orders", b"a", Some(60_000))
            .expect("call");
        node.take_outbound();
        assert!(node.drop_session_if_incarnation(PEER, incarnation, "the DataChannel closed"));
        assert!(!node.has_session(PEER));
        assert_eq!(
            rx.try_recv().expect("alive").expect("resolved"),
            Err(RpcError::SessionLost),
            "in-flight calls fail SessionLost, not a bare Timeout"
        );
    }

    /// BUG_AUDIT_2026_11_14 LEAF-02: closing the node fails the calls
    /// on EVERY session, a directly reached peer's included. Before the
    /// fix the close dropped only the anchor's session, so the peer's
    /// call stayed pending with nothing left to settle it.
    #[test]
    fn closing_the_node_fails_calls_to_a_directly_reached_peer() {
        const PEER: NodeId = 0x3333_4444_5555_6666;
        let (mut node, _anchor) = connected();
        connect_peer(&mut node, PEER, 10);
        let mut to_anchor = node
            .call(ANCHOR, "app.orders", b"a", Some(60_000))
            .expect("anchor call");
        let mut to_peer = node
            .call(PEER, "app.orders", b"b", Some(60_000))
            .expect("peer call");
        node.take_outbound();
        node.drain_events();

        assert_eq!(
            node.close_all_sessions("the node was closed"),
            2,
            "the count covers every call the close failed"
        );

        assert_eq!(
            to_anchor.try_recv().expect("alive").expect("resolved"),
            Err(RpcError::SessionLost)
        );
        assert_eq!(
            to_peer.try_recv().expect("alive").expect("resolved"),
            Err(RpcError::SessionLost),
            "the directly reached peer's call must not be left pending"
        );
        assert!(!node.has_session(ANCHOR));
        assert!(!node.has_session(PEER), "the peer's session goes too");
        let disconnected: Vec<NodeId> = node
            .drain_events()
            .into_iter()
            .filter_map(|e| match e {
                LeafEvent::Disconnected { peer_node, .. } => Some(peer_node),
                _ => None,
            })
            .collect();
        assert_eq!(disconnected.len(), 2, "one Disconnected per session");
        assert!(
            node.take_outbound().is_empty(),
            "a close never re-issues a request"
        );
    }

    /// **#14.** The membership Ack is correlated by the nonce
    /// `subscribe` returned and surfaced **distinctly**: a refusal
    /// moves a counter AND an event and takes the local claim back
    /// (so a retry can be re-admitted), an admission is counted and
    /// raises no alarm. The pre-fix arm decoded the Ack and dropped
    /// it on the floor, making an anchor-side refusal
    /// indistinguishable from success.
    ///
    /// **Correlation controls.** The injected controls below make
    /// CORRELATION observable rather than assumed: each phase here
    /// used to carry the only live nonce, so a nonce-blind
    /// implementation passed. An Ack with a foreign nonce (right
    /// peer) fails peer-only matching; the live nonce from the WRONG
    /// peer fails nonce-only matching. Both are admissions — "an
    /// uncorrelated admission is stale good news and is ignored" — so
    /// any movement at all is a matcher answering a request the Ack
    /// does not belong to: both must leave the pending's claim, the
    /// counters and the event stream unmoved, and the real refusal
    /// below then still correlates and rolls back, so a control that
    /// consumed the pending is caught twice over.
    #[test]
    fn a_membership_ack_is_correlated_and_surfaces_admission_and_refusal_distinctly() {
        use net_wire::channel::membership::{encode, AckReason};

        let (mut node, anchor) = connected();
        node.drain_events();
        let refused_channel = Channel::new("app.telemetry").expect("valid");

        // The anchor refuses a Subscribe.
        let nonce = node.subscribe(ANCHOR, "app.telemetry").expect("subscribe");
        node.take_outbound();

        // A foreign nonce, from the peer the request went to.
        const FOREIGN_NONCE: u64 = 0x0000_DEAD_BEEF;
        let foreign = encode(&MembershipMsg::Ack {
            nonce: FOREIGN_NONCE,
            accepted: true,
            reason: None,
        });
        let drops_before = node.counters().total_drops();
        node.on_datagram(
            ANCHOR,
            anchor_packet(
                &anchor,
                refused_channel.publish_stream_id(),
                SUBPROTOCOL_MEMBERSHIP,
                refused_channel.wire_hash(),
                true,
                &foreign,
            ),
            clock::now(),
        );
        assert_eq!(
            node.counters().membership_admissions(),
            0,
            "a foreign nonce is nobody's answer: it must not admit this pending"
        );
        assert_eq!(
            node.counters().total_drops(),
            drops_before,
            "and it moves no drop counter"
        );
        assert!(node.drain_events().is_empty(), "and raises no event");
        assert_eq!(
            node.stream_kinds
                .get(&(ANCHOR, refused_channel.publish_stream_id())),
            Some(&StreamKind::Channel),
            "and leaves the pending's claim unmoved"
        );

        // The live nonce, from a peer the request never went to.
        const STRANGER: NodeId = 0x1111_2222_3333_4444;
        let stranger = connect_peer(&mut node, STRANGER, 7);
        node.drain_events();
        let wrong_peer = encode(&MembershipMsg::Ack {
            nonce,
            accepted: true,
            reason: None,
        });
        let drops_before = node.counters().total_drops();
        node.on_datagram(
            STRANGER,
            anchor_packet(
                &stranger,
                refused_channel.publish_stream_id(),
                SUBPROTOCOL_MEMBERSHIP,
                refused_channel.wire_hash(),
                true,
                &wrong_peer,
            ),
            clock::now(),
        );
        assert_eq!(
            node.counters().membership_admissions(),
            0,
            "an Ack from the wrong peer answers nothing: a request is answered by the peer \
             it was made TO"
        );
        assert_eq!(
            node.counters().total_drops(),
            drops_before,
            "and it moves no drop counter"
        );
        assert!(node.drain_events().is_empty(), "and raises no event");
        assert_eq!(
            node.stream_kinds
                .get(&(ANCHOR, refused_channel.publish_stream_id())),
            Some(&StreamKind::Channel),
            "and leaves the pending's claim unmoved"
        );

        // The real refusal: correlated, and the pending survived both
        // controls — its claim is still the one taken back below.
        let ack = encode(&MembershipMsg::Ack {
            nonce,
            accepted: false,
            reason: Some(AckReason::Unauthorized),
        });
        node.on_datagram(
            ANCHOR,
            anchor_packet(
                &anchor,
                refused_channel.publish_stream_id(),
                SUBPROTOCOL_MEMBERSHIP,
                refused_channel.wire_hash(),
                true,
                &ack,
            ),
            clock::now(),
        );
        assert_eq!(
            node.counters().drops(DropReason::MembershipRefused),
            1,
            "a refusal is counted, not discarded"
        );
        assert_eq!(
            node.counters().membership_admissions(),
            0,
            "not an admission"
        );
        assert!(
            matches!(
                node.drain_events().as_slice(),
                [LeafEvent::Dropped {
                    reason: DropReason::MembershipRefused
                }]
            ),
            "and is surfaced to the application"
        );
        assert_eq!(
            node.stream_kinds
                .get(&(ANCHOR, refused_channel.publish_stream_id())),
            None,
            "the claim the refused Subscribe recorded is taken back"
        );

        // The anchor admits a different channel's Subscribe.
        let admitted_channel = Channel::new("app.metrics").expect("valid");
        let nonce = node.subscribe(ANCHOR, "app.metrics").expect("subscribe");
        node.take_outbound();
        let ack = encode(&MembershipMsg::Ack {
            nonce,
            accepted: true,
            reason: None,
        });
        node.on_datagram(
            ANCHOR,
            anchor_packet(
                &anchor,
                admitted_channel.publish_stream_id(),
                SUBPROTOCOL_MEMBERSHIP,
                admitted_channel.wire_hash(),
                true,
                &ack,
            ),
            clock::now(),
        );
        assert_eq!(
            node.counters().membership_admissions(),
            1,
            "admission is counted"
        );
        assert_eq!(
            node.counters().drops(DropReason::MembershipRefused),
            1,
            "and stays distinguishable from refusal"
        );
        assert!(
            node.drain_events().is_empty(),
            "an admission is not an alarm"
        );
        assert_eq!(
            node.stream_kinds
                .get(&(ANCHOR, admitted_channel.publish_stream_id())),
            Some(&StreamKind::Channel),
            "and the admitted claim stands"
        );
    }

    /// A refusal rolls back only the registration **its own request**
    /// created.
    ///
    /// Two registrations of one channel id may overlap — `subscribe`
    /// called twice for one name (it does not dedup), or a `publish`
    /// re-registering the id between a subscribe and its Ack — and
    /// the EARLIER request's Ack may be the refusal. Rollback keyed
    /// by `(peer, stream id)` then removed the LATER registration's
    /// claim: the anchor admitted the surviving Subscribe while the
    /// local claim was gone, so a later `call` whose reply channel is
    /// this id took the carrier out from under the channel and its
    /// payloads came back `Dropped { UnknownCall }`. The gate is the
    /// registration stamp (`LeafNode::channel_claims`): a refusal
    /// takes a registration back only when that registration still
    /// carries its own nonce — a newer request's claim or an
    /// admission survives.
    #[test]
    fn a_refusal_rolls_back_only_the_registration_its_own_request_created() {
        use net_wire::channel::membership::{encode, AckReason};

        // Overlapping registrations of one channel id, the later one
        // ADMITTED and the earlier one refused afterwards: the
        // admitted claim survives the stale refusal in every
        // observable the consumer has.
        let (mut node, anchor) = connected();
        node.drain_events();
        let name = node.reply_channel_for("app.orders").expect("name");
        let channel = Channel::new(&name).expect("valid");
        let stale = node.subscribe(ANCHOR, &name).expect("first subscribe");
        let admitted = node.subscribe(ANCHOR, &name).expect("second subscribe");
        assert_ne!(stale, admitted, "two requests, two nonces");
        node.take_outbound();

        let ok = encode(&MembershipMsg::Ack {
            nonce: admitted,
            accepted: true,
            reason: None,
        });
        node.on_datagram(
            ANCHOR,
            anchor_packet(
                &anchor,
                channel.publish_stream_id(),
                SUBPROTOCOL_MEMBERSHIP,
                channel.wire_hash(),
                true,
                &ok,
            ),
            clock::now(),
        );
        assert_eq!(
            node.counters().membership_admissions(),
            1,
            "the later request is admitted"
        );

        let refusal = encode(&MembershipMsg::Ack {
            nonce: stale,
            accepted: false,
            reason: Some(AckReason::Unauthorized),
        });
        node.on_datagram(
            ANCHOR,
            anchor_packet(
                &anchor,
                channel.publish_stream_id(),
                SUBPROTOCOL_MEMBERSHIP,
                channel.wire_hash(),
                true,
                &refusal,
            ),
            clock::now(),
        );
        assert_eq!(
            node.counters().drops(DropReason::MembershipRefused),
            1,
            "the stale refusal is still news"
        );
        assert!(
            matches!(
                node.drain_events().as_slice(),
                [LeafEvent::Dropped {
                    reason: DropReason::MembershipRefused
                }]
            ),
            "and is still surfaced"
        );
        assert_eq!(
            node.stream_kinds
                .get(&(ANCHOR, channel.publish_stream_id())),
            Some(&StreamKind::Channel),
            "the ADMITTED claim must survive the earlier request's refusal"
        );
        // The claim keeps working for the consumer …
        node.on_datagram(
            ANCHOR,
            anchor_packet(
                &anchor,
                channel.publish_stream_id(),
                0,
                channel.wire_hash(),
                true,
                b"payload",
            ),
            clock::now(),
        );
        assert!(
            matches!(
                node.drain_events().as_slice(),
                [LeafEvent::ChannelMessage { .. }]
            ),
            "and the channel's payloads still reach the consumer"
        );
        // The delivery's own ack/window frames, cleared so the
        // "queues nothing" below is the CALL's disposition alone.
        node.take_outbound();
        // … and keeps fencing the reply plane off the id: a call
        // whose replies would ride this channel is refused BECAUSE
        // the application's claim stands. Claim gone — the pre-gate
        // rollback — the call is admitted, steals the carrier, and
        // the channel's later payloads dispatch `Dropped {
        // UnknownCall }`.
        node.call(ANCHOR, "app.orders", b"a", Some(60_000))
            .expect_err("a call cannot take a carrier the surviving claim still owns");
        assert!(
            node.take_outbound().is_empty(),
            "a refused call queues nothing: no membership frame, no request"
        );

        // A `publish` re-registering the id is a newer registration
        // all the same: the earlier request's refusal must not reach
        // it either.
        let (mut node, anchor) = connected();
        node.drain_events();
        let channel = Channel::new("app.telemetry").expect("valid");
        let stale = node.subscribe(ANCHOR, "app.telemetry").expect("subscribe");
        node.publish(ANCHOR, "app.telemetry", b"x")
            .expect("publish");
        node.take_outbound();
        let refusal = encode(&MembershipMsg::Ack {
            nonce: stale,
            accepted: false,
            reason: Some(AckReason::Unauthorized),
        });
        node.on_datagram(
            ANCHOR,
            anchor_packet(
                &anchor,
                channel.publish_stream_id(),
                SUBPROTOCOL_MEMBERSHIP,
                channel.wire_hash(),
                true,
                &refusal,
            ),
            clock::now(),
        );
        assert_eq!(
            node.stream_kinds
                .get(&(ANCHOR, channel.publish_stream_id())),
            Some(&StreamKind::Channel),
            "the publish's re-registration must survive the earlier request's refusal"
        );

        // The positive control: a refusal that names the registration
        // its OWN request created still rolls it back — the gate is
        // "only mine", not "never".
        let (mut node, anchor) = connected();
        node.drain_events();
        let channel = Channel::new("app.telemetry").expect("valid");
        let current = node.subscribe(ANCHOR, "app.telemetry").expect("subscribe");
        node.take_outbound();
        let refusal = encode(&MembershipMsg::Ack {
            nonce: current,
            accepted: false,
            reason: Some(AckReason::Unauthorized),
        });
        node.on_datagram(
            ANCHOR,
            anchor_packet(
                &anchor,
                channel.publish_stream_id(),
                SUBPROTOCOL_MEMBERSHIP,
                channel.wire_hash(),
                true,
                &refusal,
            ),
            clock::now(),
        );
        assert_eq!(
            node.stream_kinds
                .get(&(ANCHOR, channel.publish_stream_id())),
            None,
            "the claim its own request created is taken back"
        );
    }

    /// **#58.** The `Dropped` event must name the classification the
    /// dispatcher actually made — one event name for both an unknown
    /// subprotocol and an undecodable payload contradicts the counter
    /// that was just moved, and mixed-version degradation becomes
    /// indistinguishable from corruption.
    #[test]
    fn a_dropped_event_names_the_classification_the_dispatcher_made() {
        let (mut node, anchor) = connected();
        node.drain_events();
        // 0x0B00 is a KNOWN subprotocol whose payload cannot decode.
        let packet = anchor_packet(&anchor, 7, 0x0B00, 0, true, b"short");
        node.on_datagram(ANCHOR, packet, clock::now());
        assert_eq!(node.counters().drops(DropReason::Unparsable), 1);
        assert_eq!(node.counters().drops(DropReason::UnknownSubprotocol), 0);
        assert!(
            matches!(
                node.drain_events().as_slice(),
                [LeafEvent::Dropped {
                    reason: DropReason::Unparsable
                }]
            ),
            "the event must name the classification that was made"
        );
    }

    /// **#59.** A batched packet whose later record trips the reorder
    /// bound loses the not-yet-iterated records — assembled from this
    /// packet's events and already acknowledged — so they must be
    /// counted exactly as the delivery loop counts its suppressed
    /// payloads, not vanish.
    #[test]
    fn records_left_behind_a_reorder_overflow_are_counted_not_vanished() {
        fn rec(stream_id: u64, seq: u64, payload: &'static [u8]) -> StreamRecord {
            StreamRecord {
                seq,
                span: 1,
                stream_id,
                subprotocol_id: 0,
                reliable: true,
                origin_hash: 0xFEED_FACE_0000_0001,
                channel_hash: 0,
                payloads: vec![Bytes::from_static(payload)],
            }
        }

        let (mut node, _anchor) = connected();
        let incarnation = node.session_incarnation(ANCHOR).expect("session");
        const FAILED: u64 = crate::stream::LEAF_STREAM_DISCRIMINATOR | 0x77;
        const SURVIVOR: u64 = crate::stream::LEAF_STREAM_DISCRIMINATOR | 0x78;

        // Prime one reliable stream to the bound with its head gap at
        // sequence 0 still open: one more record ends it.
        {
            let stream = node
                .rx_streams
                .entry((incarnation, FAILED))
                .or_insert_with(|| RxStream::new(Reliability::Reliable));
            for seq in 1..=crate::stream::MAX_REORDER_HELD as u64 {
                assert!(stream
                    .accept(rec(FAILED, seq, b"x"), &node.counters)
                    .is_ok());
            }
        }

        let before = node.counters().drops(DropReason::StreamFailed);
        let mut survivor = rec(SURVIVOR, 1, b"y");
        survivor.payloads.push(Bytes::from_static(b"z"));
        node.deliver_records(
            ANCHOR,
            incarnation,
            clock::now(),
            vec![
                rec(FAILED, crate::stream::MAX_REORDER_HELD as u64 + 1, b"x"),
                survivor,
            ],
            Vec::new(),
        );
        assert_eq!(
            node.counters().drops(DropReason::StreamFailed) - before,
            1 + 2,
            "the terminal verdict is one drop for the ended stream, and every acknowledged \
             PAYLOAD (2 in the skipped record) the break left un-iterated is counted beside \
             it — not vanished"
        );
    }

    /// **#108 / #109.** `drop_session` releases what the departed
    /// establishment owned: the delegation chain that certified ITS
    /// session's admission (an unrelated session's loss must not
    /// release it, and its own loss must — `is_enrolled` masking §12
    /// refusals is the one diagnostic that explains a call dying on
    /// its deadline), and the published RTC socket that establishment
    /// reported (a reconnect must not re-report it and aim the STUN
    /// probe at a stale address).
    #[test]
    fn losing_a_session_releases_its_enrollment_claim_and_its_published_rtc_addr() {
        const PEER: NodeId = 0x4444_5555_6666_7777;
        const BYSTANDER: NodeId = 0x5555_6666_7777_8888;
        let admitted = || {
            let mut outcome = Vec::new();
            outcome.extend_from_slice(b"NMO1");
            outcome.push(0);
            outcome.extend_from_slice(&(11u32).to_le_bytes());
            outcome.extend_from_slice(b"chain-bytes");
            outcome
        };
        let invite = crate::enroll::Invite {
            root: [0x77; 32],
            nonce: [0x5A; 16],
            expires_at: clock::now_unix_secs() + 600,
            rendezvous: "https://anchor.example/rtc".into(),
        };

        let (mut node, _anchor) = connected();
        connect_peer(&mut node, PEER, 10);

        // The chain is issued for PEER's session.
        let _rx = node
            .begin_enrollment(PEER, &invite, "tab", &[], Some(5_000))
            .expect("begin enrollment");
        node.take_outbound();
        node.finish_enrollment(&admitted()).expect("admitted");
        assert!(node.is_enrolled());

        // Its loss releases the claim — while ANCHOR's session is
        // very much alive.
        node.drop_session(PEER, "the DataChannel closed");
        assert!(
            !node.is_enrolled(),
            "the chain certified PEER's session, which is gone; is_enrolled must not mask the \
             one fact that explains a call dying at §12 with its handler never having run"
        );

        // Re-enroll on ANCHOR's session.
        let _rx = node
            .begin_enrollment(ANCHOR, &invite, "tab", &[], Some(5_000))
            .expect("begin enrollment");
        node.take_outbound();
        node.finish_enrollment(&admitted()).expect("admitted");
        assert!(node.is_enrolled());

        // A bystander's loss must NOT release ANCHOR's claim.
        connect_peer(&mut node, BYSTANDER, 11);
        node.drop_session(BYSTANDER, "the DataChannel closed");
        assert!(
            node.is_enrolled(),
            "another session's loss must not release the claim this session earned"
        );

        // And ANCHOR's loss takes its own: the claim and the
        // establishment's published socket.
        assert!(node.peer_rtc_addr.contains_key(&ANCHOR));
        node.drop_session(ANCHOR, "the DataChannel closed");
        assert!(!node.is_enrolled());
        assert!(
            !node.peer_rtc_addr.contains_key(&ANCHOR),
            "the published socket was that establishment's; a reconnect must not re-report it"
        );
    }

    /// A packet nobody else holds is decrypted where it arrived: its events
    /// are slices of the buffer the transport delivered, not of a copy.
    #[test]
    fn an_owned_packet_is_opened_without_copying_it() {
        let (node, anchor) = connected();
        let session = node.sessions.get(ANCHOR).expect("session");
        // As `rtc.rs` delivers one.
        let arrive =
            |seq| Bytes::from(anchor_packet(&anchor, 7, seq, seq, true, b"hello").to_vec());

        let packet = arrive(0);
        let arrived = packet.as_ptr_range();
        let opened = session.open_owned_packet(packet).expect("opens");
        assert_eq!(&opened.events[0][..], b"hello");
        assert!(arrived.contains(&opened.events[0].as_ptr()));

        // One somebody else still holds is left as it was.
        let packet = arrive(1);
        let held = packet.to_vec();
        let opened = session.open_owned_packet(packet.clone()).expect("opens");
        assert_eq!(&opened.events[0][..], b"hello");
        assert_eq!(packet, held);
    }

    /// **#111.** A duplicate AEAD counter is refused by the TYPED
    /// `LeafError::Replay` seam — the only thing that keeps the
    /// operator's replay-attack signal alive when an upstream error
    /// string is reworded — and is counted as a replay, never as
    /// corruption.
    #[test]
    fn a_replayed_packet_is_refused_by_the_typed_replay_seam() {
        let (mut node, anchor) = connected();
        node.drain_events();
        let packet = anchor_packet(&anchor, 7, 0, 0, true, b"hello");
        {
            let session = node.sessions.get(ANCHOR).expect("session");
            assert!(
                session.open_packet(&packet).is_ok(),
                "the first arrival opens"
            );
            assert!(
                matches!(session.open_packet(&packet), Err(LeafError::Replay)),
                "a duplicate counter must be the typed Replay refusal, not error prose"
            );
        }
        node.on_datagram(ANCHOR, packet, clock::now());
        assert_eq!(node.counters().drops(DropReason::Replay), 1);
        assert_eq!(
            node.counters().drops(DropReason::Unparsable),
            0,
            "a replay is an attack signal, not corruption"
        );
    }

    /// The tables a connected peer grows at per-packet cost are keyed by
    /// ids the PEER picks (a stream id, a channel name), so they must stay
    /// hashed under `compact-collections`: as a linear `VecMap` each
    /// packet on a fresh stream id scans every key, O(n²) until the heap
    /// runs out, and every legitimate packet pays the scan. A type
    /// assertion, not a timing one: it stops compiling the moment one
    /// of these goes back to `collections::Map`/`Set`.
    #[test]
    fn peer_growable_tables_stay_hashed() {
        fn hashed_map<K, V>(_: &std::collections::HashMap<K, V>) {}
        fn hashed_set<K>(_: &std::collections::HashSet<K>) {}
        let node = LeafNode::new(identity(0x11), 0x1000);
        hashed_map(&node.rx_streams);
        hashed_map(&node.grants_sent);
        hashed_map(&node.acks_sent);
        hashed_set(&node.recv_failed);
        hashed_set(&node.channel_subscribers);
    }
}
