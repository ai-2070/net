//! The `wasm-bindgen` surface: `LeafNode` and `LeafStream` as
//! JavaScript sees them, and `AnchorControlPlane` behind them.
//!
//! ```text
//! class LeafNode {
//!   static connect(opts): Promise<LeafNode>
//!   node_id_hex(): string
//!   call(service, payload, timeout_ms?): Promise<Uint8Array>
//!   subscribe(channel): Promise<void>
//!   publish(channel, payload): Promise<void>
//!   open_stream(opts): LeafStream
//!   announce(capabilities): Promise<void>
//!   query(capability): Promise<string>
//!   on_event(cb): void
//!   close(): void
//! }
//! ```
//!
//! Errors cross as `JsError` whose message is
//! [`LeafError`]'s `Display`, and the TS
//! wrapper re-types them. Every `u64` crosses as a decimal
//! **string**: `JSON.parse` rounds integers above 2^53, so a numeric
//! `channel_hash` would silently name the wrong channel.
//!
//! # The control-plane boundary
//!
//! Everything that is not a Net packet crosses
//! [`ControlPlane`], whose one
//! v1 implementation is
//! `AnchorControlPlane`:
//! the anchor info and its pinned-key refusal, the offer, the
//! candidate trickle in both directions, and the end of the
//! attempt. This module **drives** that trait and
//! owns no `fetch`, no `WebSocket` and no SDP transport of its own —
//! `tests/control_plane_boundary.rs` asserts that from the outside,
//! because one inlined HTTP call here is how a boundary stops being
//! one.
//!
//! What deliberately stays on this side: the credential (the page's
//! own input), the Noise handshake, and the **enrollment exchange**.
//! Enrollment is an nRPC call on the session that was just
//! installed — the data path — and a control plane that carried it
//! would be forwarding Net packets.

#![cfg(target_arch = "wasm32")]

use std::cell::{Cell, RefCell};
use std::collections::{HashMap, VecDeque};
use std::rc::{Rc, Weak};

use bytes::Bytes;
use js_sys::Uint8Array;
use wasm_bindgen::prelude::*;
use wasm_bindgen::JsCast;

use crate::activity::Activity;
use crate::anchor_control_plane::AnchorControlPlane;
use crate::bootstrap::{
    classify_ice_failure_all, gloo_timer_sleep, stun_probe_outcomes, Credential,
};
use crate::clock;
use crate::control_plane::{
    ControlEvent, ControlPlane, DialogId, IceCandidate, NodeId, Sdp, SignalKind,
};
use crate::error::LeafError;
use crate::identity::{EntityKeypair, LeafIdentity};
use crate::node::{Inbound, LeafEvent, StreamHandle};
use crate::rtc::{IceServer, RtcLeafTransport};
use crate::stream::Reliability;

/// How long `connect` waits for the DataChannel to open.
///
/// Past it, the attempt fails with the corrected typing: an ICE
/// timeout, upgraded to `UdpBlocked` only if the STUN probe against
/// the anchor's published `rtc_addr` also failed.
pub const ICE_DEADLINE_MS: u64 = 10_000;

/// How long a browser ↔ browser attempt waits for ICE.
///
/// The same budget the bootstrap attempt gets. One number, because
/// "how long before ICE is hopeless" is a property of the network
/// and the browser, not of which peer is at the other end — and two
/// numbers would be two answers to it.
pub const PEER_ICE_DEADLINE_MS: u64 = ICE_DEADLINE_MS;

/// How long a relayed session's handshake may take (§9 step 2).
///
/// Two anchor hops and one Noise round trip, nothing gathered and
/// nothing probed, so this is generous rather than tuned. It is
/// separate from the ICE deadline because it measures a different
/// thing: a peer that never answers here is discoverable but not
/// reachable through the anchor, which is not an ICE outcome and
/// must not be counted as one.
const RELAY_SESSION_DEADLINE_MS: u64 = 5_000;

/// The prefix a `peer_offer` refusal carries when the peer has not
/// been discovered.
///
/// Pinned as a constant because `@net-mesh/browser` types
/// `connectPeer`'s `noAnnouncement` outcome off it, which is the
/// same discipline `errors.ts`'s `ICE_TIMEOUT_DISPLAY` already
/// follows for the taxonomy: the wasm boundary carries a `Display`
/// string, so the string is the contract. The browser ↔ browser
/// witnesses drive the outcome end to end, so a drift here is a red
/// test rather than a silently misclassified failure.
pub const NO_ANNOUNCEMENT_PREFIX: &str = "no verified announcement for";

/// The prefix a peer call carries when the attempt it names is gone
/// — superseded by a newer one, or ended. Typed by `connectPeer` as
/// `superseded`.
pub const NO_LIVE_ATTEMPT_PREFIX: &str = "no live attempt with";

/// Poll interval for the connect wait and the periodic tick.
const TICK_MS: i32 = 50;

#[wasm_bindgen]
extern "C" {
    #[wasm_bindgen(js_namespace = console, js_name = error)]
    fn console_error(s: &str);
}

/// Route panics to `console.error`, so a wasm surprise is legible in
/// the browser log instead of an opaque `unreachable`.
#[wasm_bindgen(start)]
pub fn start() {
    std::panic::set_hook(Box::new(|info| {
        console_error(&format!("net-mesh-leaf PANIC: {info}"));
    }));
}

/// Which half of §9 this leaf plays in one attempt.
///
/// Provisioned by the call that started the attempt, never inferred:
/// the offerer is the Noise **initiator** (plan §9 step 4, "a Noise
/// handshake runs over it" in the offerer's role), and a leaf that
/// guessed its role from "do I have a handshake in flight" would
/// report a role confusion as a timeout.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PeerRole {
    /// This leaf created the offer, so it drives ICE and runs the
    /// Noise handshake.
    Offerer,
    /// This leaf answered, so it waits for message 1.
    Answerer,
}

/// One terminal ICE disposition. Exactly one moves per counted
/// attempt, at most once.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum IceTerm {
    /// A direct session was **installed** — not merely a channel
    /// opened.
    Direct,
    /// The attempt's own deadline passed with ICE never connected,
    /// and no UDP-blocked evidence. A relayed session is not a
    /// failed one.
    Relayed,
    /// The attempt ended without installing for a reason other than
    /// its deadline.
    Failed,
    /// The deadline passed **and**
    /// [`crate::error::UdpBlockedEvidence`] was actually
    /// established. Never claimed without it: the `None` arm of that
    /// evidence is an ICE timeout, and a term that claims a
    /// narrower cause than its evidence supports gets read as a
    /// diagnosis.
    UdpBlocked,
}

/// Exactly which attempt a piece of asynchronous work belongs to.
///
/// **A peer is not an owner.** Every step of §9 crosses at least one
/// await — `create_offer`, a STUN probe, the Noise wait — and the
/// page may supersede an attempt or close the node while one is
/// parked. Work that resumed and then looked the peer up by id found
/// whatever attempt held the peer *then*: a rejected `create_offer`
/// charged its successor a terminal term, an expiry settled a
/// successor because the settlement carried no dialog, and a
/// predecessor's `Reject` removed an attempt it was never addressed
/// to. So the dialog is CARRIED, not re-read, and compared before
/// any mutation, settlement, removal, installation or published
/// result.
///
/// Internal, and deliberately so: the four `#[wasm_bindgen]` peer
/// methods still take a peer id and nothing else. They resolve the
/// owner once ([`LeafNode::current_attempt`]) and carry it from
/// there, so this is an ownership requirement rather than a new
/// parameter on the page's surface.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Attempt {
    peer: NodeId,
    dialog: DialogId,
}

/// Who may install the session a pending Noise handshake produces.
///
/// `LeafNode::is_handshaking` is keyed by peer, so message 2 for a
/// handshake whose owner had expired, been superseded or been closed
/// used to install a session anyway: after `iceTimeout`, after
/// `handshakeFailed`, and — in the routed case, whose failure path
/// cleared only the relay addressing — with neither a direct
/// transport nor a relay entry left to reach the peer on. The owner
/// is recorded when the handshake begins, revoked with whatever
/// owned it, and [`Inner::on_handshake`] completes nothing it cannot
/// attribute.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HandshakeOwner {
    /// §9 step 2's routed establishment, numbered so a superseded
    /// call's answer cannot install for a later one.
    Routed(u64),
    /// §9 step 4's direct handshake, owned by exactly one attempt.
    Direct(Attempt),
}

/// How [`LeafNode::ensure_relayed_session`]'s wait ended.
enum RoutedWait {
    Installed,
    Waiting,
    /// The node was closed, or a later establishment took the
    /// handshake over.
    Retired,
}

/// How [`LeafNode::wait_for_direct_session`] ended.
enum DirectWait {
    Installed,
    Expired,
    /// The attempt stopped being the live one, or another terminal
    /// owner settled it first.
    Retired,
}

/// What [`LeafNode::service_peer`] took under the borrow.
enum Serviced {
    /// The attempt has already made its terminal transition: the
    /// state it reports, and nothing to drive.
    Ended(&'static str),
    Live {
        role: PeerRole,
        deadline: crate::clock::Deadline,
        remote_ready: bool,
        outgoing: Vec<IceCandidate>,
        incoming: Vec<(SignalKind, Vec<u8>)>,
        transport: RtcLeafTransport,
    },
}

/// A verified offer waiting for the page to answer it, and what
/// arrived under it in the meantime.
struct PendingOffer {
    /// The dialog the offerer minted and signed the offer with.
    dialog: DialogId,
    /// The offer SDP, exactly as it was signed.
    sdp: Vec<u8>,
    /// The peer's trickled candidates for THIS dialog, held until
    /// `peer_accept_offer` gives them a remote description to be
    /// usable against.
    ///
    /// The offerer starts gathering at `setLocalDescription` and
    /// trickles immediately, so its first candidates — the host ones
    /// a same-network pair actually connects on — routinely arrive
    /// while the page is still deciding whether to accept. There was
    /// no live attempt to file them on, so they were dropped, and the
    /// answerer then had nothing to form a pair with but whatever
    /// arrived after it answered.
    early: VecDeque<Vec<u8>>,
}

/// How many trickled candidates one dialog may hold for want of a
/// usable remote description.
///
/// Retention has to be bounded. The payloads arrive inside verified
/// envelopes, so this is not an attacker's queue, but a peer that
/// gathers a large relay set while a page never answers must not
/// grow it without limit. A browser offers well under this many per
/// connection: the number is a ceiling, not a working size. The
/// EARLIEST arrivals are the ones kept, because host candidates come
/// first and are what the interval this exists for is about.
const HELD_CANDIDATES: usize = 32;

/// One browser ↔ browser attempt, as the page drives it.
///
/// The page names peers; this holds everything else, which is the
/// security property of the surface. The SDP never crosses the
/// boundary, and neither does a Noise key: the peer's static key
/// comes from its signature-verified announcement and nowhere else.
struct PeerDialog {
    /// The dialog both sides number this exchange with. Minted by
    /// the offerer; the answerer reads it off the signed envelope.
    dialog: DialogId,
    /// This leaf's half.
    role: PeerRole,
    /// Verified envelope payloads that arrived and have not been
    /// applied — the answer, and the peer's trickled candidates.
    /// Filed by [`Inner::collect`], which sees every event the node
    /// produces, so verification has already happened: an envelope
    /// only becomes a [`LeafEvent::Signal`] after
    /// [`crate::node::LeafNode::accept_signal`] checked its
    /// signature against the sender's announcement, its `not_after`
    /// and the replay set.
    inbox: VecDeque<(SignalKind, Vec<u8>)>,
    /// Local candidates gathered for this peer, waiting to be signed
    /// and sent.
    local: VecDeque<IceCandidate>,
    /// The peer's candidates that arrived before this attempt had a
    /// usable remote description.
    ///
    /// An `Answer` in poll N+1 cannot help a `Candidate` drained in
    /// poll N: `addIceCandidate` with no remote description is an
    /// `InvalidStateError` in Chromium and the line is gone. Same
    /// batch is handled by applying answers first; ACROSS batches the
    /// candidate has to be held, and it is held here — under the
    /// dialog that authorized it, bounded by [`HELD_CANDIDATES`],
    /// until [`PeerDialog::remote_ready`].
    deferred: VecDeque<Vec<u8>>,
    /// Whether the remote description this attempt needs is in place:
    /// the answerer's when `accept_offer` returned, the offerer's
    /// when its peer's `Answer` was applied.
    remote_ready: bool,
    /// The connection this attempt negotiates on, once it exists.
    ///
    /// Candidate provenance. The transport gathers into ONE queue
    /// keyed by peer, and the lines in it carry no connection or
    /// dialog of their own, so a predecessor's addresses could be
    /// filed under a successor's dialog and trickled as its own. A
    /// candidate is filed only while this is the transport's live
    /// connection for the peer — see [`PeerDialog::gathered`].
    connection: Option<web_sys::RtcPeerConnection>,
    /// When this attempt gives up on ICE.
    deadline: crate::clock::Deadline,
    /// This attempt's ONE terminal transition: the term it counted,
    /// and the state a reading reports for it.
    ///
    /// It spans ICE, Noise AND installation, which is what makes it
    /// terminal. A counter flag was not: it left the attempt's
    /// channel open, its pending handshake installable, and a page
    /// polling an attempt that had already ended.
    terminal: Option<(IceTerm, &'static str)>,
}

impl PeerDialog {
    /// Did THIS attempt's connection gather what the transport just
    /// handed over?
    ///
    /// `None` on this side is the interval between registering the
    /// dialog and `create_offer`/`accept_offer` returning. The
    /// registration is deliberately first — the browser starts
    /// gathering inside those calls, and a candidate with no dialog
    /// to be filed on is lost — and the interval is sound: both calls
    /// install the new `PeerLink` BEFORE their first await, which
    /// drops the predecessor's link and closes its connection in the
    /// same synchronous turn that registered this dialog, and the
    /// registration harvests the queue first. So nothing a
    /// predecessor gathered survives into it.
    fn gathered(&self, live: Option<&web_sys::RtcPeerConnection>) -> bool {
        match (&self.connection, live) {
            (Some(mine), Some(live)) => js_sys::Object::is(mine.as_ref(), live.as_ref()),
            (None, Some(_)) => true,
            // No connection for this peer at all: the line belongs to
            // one that has been closed.
            (_, None) => false,
        }
    }
}

/// One filed re-attempt trigger: where it came from, and which peer
/// it names.
///
/// `None` is an `online` event — the network came back, which
/// belongs to every pair this leaf owns a repair for rather than to
/// one. `Some(peer)` is that peer's ICE giving up.
type RetryTrigger = (crate::retry::TriggerSource, Option<NodeId>);

/// One window listener this node installed: the event it is
/// registered for, and the closure that is registered.
///
/// The event name is held because detaching needs it —
/// `removeEventListener` takes the same pair `addEventListener` was
/// given, and a closure kept alive without it can only be dropped,
/// which does not detach anything.
type RetryListener = (&'static str, Closure<dyn FnMut(JsValue)>);

/// One registered event callback, under the token that cancels it.
///
/// A pair rather than a map: a node has a handful of listeners, the
/// dispatch loop walks them in registration order, and a linear
/// scan over a `Vec` beats hashing at that size while keeping the
/// order the arrival contract promises.
struct Subscription {
    /// The token handed to whoever registered the callback.
    id: u64,
    /// The callback itself.
    callback: js_sys::Function,
    /// The stream this registration is for, when it is a stream's
    /// ([`LeafStream::on_message`]): it is handed that stream's
    /// `stream_data` and nothing else. `None` is a node-wide listener
    /// ([`LeafNode::on_event`]), handed every event.
    ///
    /// **Routed here, by key, not by a filter on the event text.** A
    /// stream used to register a Rust closure that copied every
    /// event's JSON back into wasm and substring-matched its peer and
    /// stream id — so every event crossed the boundary once per open
    /// stream. A host with one stream per player pays that as
    /// players × events: the sharded-match S0b run measured the copy
    /// (`passStringToWasm0`) at 1.2% of a 32-player host's main
    /// thread and 13.3% of a 64-player one's.
    stream: Option<StreamKey>,
}

/// What a `stream_data` event is routed by: the peer whose session
/// delivered it and the stream id. Both halves, because the id alone
/// is one label's id on every peer (R4-10).
type StreamKey = (NodeId, u64);

/// The transport-loss path's fence record: the session one open
/// DataChannel's handshake installed, and the identity of that
/// channel ([`crate::rtc::IceLoss`]).
///
/// Both halves are load-bearing. The incarnation is what
/// [`crate::node::LeafNode::drop_session_if_incarnation`] checks, so
/// a drop can never name a session that replaced the one the channel
/// carried. The channel identity is what makes a report actionable at
/// all: across a re-attempt a peer's PREDECESSOR channel files its
/// own death after the successor's handshake installed, and only the
/// reporting channel's identity distinguishes that report from the
/// successor's own dying words — a peer id cannot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct InstalledChannel {
    /// The channel whose handshake installed the session.
    channel: u64,
    /// The session incarnation that handshake installed.
    incarnation: u64,
}

/// The shared interior. One per node; the transport's inbound
/// closure holds a `Weak` to it, so a closed node's callbacks cannot
/// resurrect it.
pub(crate) struct Inner {
    /// Told about every message from the network and every tick, for the
    /// leader's proxied calls to wait on.
    activity: Rc<Activity>,
    node: crate::node::LeafNode,
    /// The entity keypair shared with every org proof mint.
    ///
    /// The proofs are signed node-side — the secret never crosses
    /// the JS boundary — and each mint needs the keypair by value, so
    /// one `Rc` is built at connect beside the identity's own copy.
    org_keypair: Rc<EntityKeypair>,
    /// Admitted org calls waiting for their JS handler.
    ///
    /// The serve trampoline files here and dispatches with no borrow
    /// held — the [`dispatch_events`] discipline, one queue over. A
    /// callback may re-enter the node, which is the whole reason the
    /// handler is never invoked from inside the pump that admitted
    /// the call.
    serve_queue: Rc<RefCell<VecDeque<PendingServe>>>,
    transport: RtcLeafTransport,
    anchor: NodeId,
    /// The boundary. Every exchange that is not a Net packet goes
    /// through this and nothing else.
    control: AnchorControlPlane,
    /// The bootstrap dialog, as the control plane numbered it.
    dialog: DialogId,
    /// The credential's invite, for the enrollment exchange. Held
    /// because `enroll` is also callable on its own.
    invite: crate::enroll::Invite,
    /// The trust domain's NKpsk0 pre-shared key, from the same
    /// credential the anchor handshake used.
    ///
    /// Held because a browser ↔ browser handshake runs the **same**
    /// NKpsk0 with the same domain key (plan §9: it is the §5
    /// sequence, not a second protocol). The page never supplies it
    /// and never sees it.
    psk: [u8; 32],
    /// The ICE configuration `connect` was handed.
    ///
    /// Held so a peer attempt is configured **identically** to the
    /// bootstrap one: [`crate::rtc::new_connection`]'s own comment
    /// says why two copies of this are two chances to differ, and a
    /// browser ↔ browser attempt where only one side has a STUN
    /// server is a connectivity bug whose only symptom is a
    /// deadline.
    ice_servers: Vec<IceServer>,
    /// The latest **verified** offer each peer sent that this leaf
    /// has not answered yet: `peer` → `(dialog, SDP bytes)`.
    ///
    /// The one envelope that arrives with no attempt to file it on,
    /// because it is the invitation to start one. Kept here rather
    /// than handed to the page so that `peer_accept_offer` answers
    /// the SDP that was *signed*: a page that passed the offer back
    /// in could pass a different one. One entry per peer — a peer
    /// that re-offers supersedes its own previous offer, which is
    /// also what a re-offer means on the wire.
    offers: HashMap<NodeId, PendingOffer>,
    /// Live browser ↔ browser attempts, keyed by peer (§9).
    peers: HashMap<NodeId, PeerDialog>,
    /// Who owns each pending Noise handshake, and may therefore
    /// install what it produces. See [`HandshakeOwner`].
    handshakes: HashMap<NodeId, HandshakeOwner>,
    /// Which attempt admitted the inbound establishment a peer is
    /// currently proving, keyed by that peer.
    ///
    /// The responder's half of [`HandshakeOwner`], and separate from
    /// it because the two are different roles for the same peer: this
    /// leaf can be waiting on its own message 2 and holding an
    /// admission for the peer's message 1 at the same time. Recorded
    /// by [`Inner::on_handshake`] and consumed by [`Inner::pump`]
    /// when `take_verified_admissions` reports the proof verified.
    admissions: HashMap<NodeId, Attempt>,
    /// The relay each pending admission's message 1 displaced, keyed by
    /// peer: what the pair goes back to if the establishment is never
    /// proven.
    ///
    /// Found by the sharded-match S0b run: the offerer's handshake ran
    /// out its attempt deadline before the (slow) answerer's message 2
    /// came back, so it settled `failed` and kept its routed session;
    /// this answerer had already dropped the relay at message 1 and,
    /// with nothing to undo it, reported `open`/`direct:true` and sent
    /// on a channel the offerer had closed. Restored when the admission
    /// expires unproven ([`Inner::pump`]) — §9 step 6, "the routed
    /// session is simply never replaced".
    displaced_relays: HashMap<NodeId, NodeId>,
    /// Sessions an unproven admission's retirement handed back to the
    /// relay, keyed by peer, each with the incarnation it restored.
    ///
    /// **The one session a relayed message 1 may re-establish over.**
    /// The answerer cannot tell whether the offerer received message
    /// 2: if it did not, the offerer still holds the routed session
    /// this side restored and nothing more is needed; if it did, the
    /// offerer installed the direct keys over its routed ones and
    /// holds a session this side never promoted. The retirement closes
    /// the channel, so the offerer's close handler drops that session
    /// and files its repair — and §9 step 5's repair is a ROUTED
    /// reconnection, whose relayed message 1 the ordinary rule refuses
    /// while this side holds any session. Where UDP is blocked that
    /// refusal left the pair with mismatched keys and no way back.
    /// So a relayed message 1 is admitted over exactly this session
    /// ([`Inner::reestablishable`]), and only while it is still the
    /// incarnation restored. Admission parks a provisional
    /// establishment and nothing more: the session is replaced only
    /// by a verified establishment proof, so a replayed message 1
    /// still displaces nothing.
    restored_routed: HashMap<NodeId, u64>,
    /// Which channel's loss has already been filed as a re-attempt
    /// trigger, so a channel close and the same channel's later ICE
    /// `failed` file one trigger, not two.
    loss_reports: crate::retry::LossReports,
    /// The session each open DataChannel's handshake installed, and
    /// the identity of the channel it installed it over, keyed by
    /// peer.
    ///
    /// The transport-loss path's fence. When the channel a session
    /// came up over dies, that session goes with it
    /// ([`crate::node::LeafNode::drop_session_if_incarnation`]) — but
    /// only THAT session: a predecessor channel's late
    /// `disconnected` → `failed` report must not remove a successor's
    /// entry, and a peer id cannot express the difference. What can
    /// is the REPORTING channel's identity, carried by every report
    /// ([`crate::rtc::IceLoss`]) and matched against this record's
    /// `channel` half. Snapshotted at the install
    /// ([`Inner::direct_installed`]), consumed at the loss
    /// ([`Inner::harvest_ice_failures`]). See [`InstalledChannel`].
    channel_installations: HashMap<NodeId, InstalledChannel>,
    /// The number the next routed establishment is identified by.
    next_routed: u64,
    /// Local candidates gathered for the **bootstrap** dialog,
    /// waiting for [`ControlPlane::trickle`].
    ///
    /// The transport gathers for every peer into one queue and
    /// [`RtcLeafTransport::take_local_candidates`] drains it, so the
    /// bootstrap trickle and a peer's signed `Candidate` envelopes
    /// would race for each other's candidates if either drained it
    /// directly. [`Inner::harvest_candidates`] is the single drain
    /// and sorts them into here and into each dialog's own queue.
    anchor_candidates: VecDeque<IceCandidate>,
    /// Whether the bootstrap attempt has already counted one of the
    /// four terminal ICE terms.
    bootstrap_settled: bool,
    /// Inbound bytes the transport delivered but the pump has not
    /// processed. A queue, not direct dispatch: the closure runs
    /// inside a JS callback and must not re-enter a `RefCell` the
    /// pump may already hold.
    ///
    /// Its own cell, `Rc<RefCell<…>>`, shared with the transport's
    /// inbound sink — and that is the fix for the drop-on-borrow: the
    /// sink must be able to QUEUE a datagram while the pump already
    /// holds this node's cell. Queued first, delivered second, so a
    /// datagram arriving mid-pump is left for the pump that is
    /// running rather than discarded with the borrow: one dropped ack
    /// collapses the sender's window and stalls the stream.
    inbox: Rc<RefCell<VecDeque<(NodeId, Bytes)>>>,
    /// Event JSON the node produced and no listener has seen yet.
    ///
    /// The outbound twin of `inbox`, and it exists for the same
    /// reason: a listener must not be called while this cell is
    /// borrowed. It used to be — `flush` emitted straight out of
    /// `&mut self` — so the documented
    /// `stream.onMessage(p => stream.send(p))` re-entered
    /// `borrow_mut` and trapped, and so did closing the node from a
    /// callback. Collected here, handed out by
    /// [`dispatch_events`] with no borrow held.
    ///
    /// Each event carries its [`StreamKey`] when it is `stream_data`,
    /// so [`dispatch_events`] can hand it to its stream's
    /// registrations without reading the text.
    outbox: Vec<(String, Option<StreamKey>)>,
    /// Whether a dispatch is already walking the outbox.
    ///
    /// A callback that sends re-enters [`dispatch_events`] through
    /// the pump it triggers. Without this the events that send
    /// produced would be delivered *inside* the listener that caused
    /// them — a listener seeing its own consequence before returning
    /// — and a chatty callback would recurse as deep as it sent.
    /// The inner call leaves them in the outbox and the outer loop
    /// picks them up, so order is arrival order either way.
    dispatching: bool,
    /// Every callback registered on this node, each under the token
    /// its registrar can cancel it with.
    ///
    /// **A registration is owned, not forgotten.** `LeafStream`'s
    /// `on_message` appends the consumer's callback here (keyed to
    /// its stream, [`Subscription::stream`]), so before the token existed
    /// a page that opened and closed streams for the life of the
    /// node accumulated one permanently-retained closure per open —
    /// each still invoked for every event the node produced, each
    /// still holding its wrapper alive. Closing the stream removed
    /// nothing, because nothing named the registration.
    listeners: Vec<Subscription>,
    /// The next token. Process-monotonic within the node, never
    /// reused: a token is the right to remove exactly one
    /// registration, and a reused one would let a closed stream's
    /// stale token cancel a live stream's callback.
    next_listener_id: u64,
    closed: bool,
    // ───────── the network-change re-attempt owner (slice 3) ─────────
    /// The one owner of the network-change re-attempt.
    ///
    /// Both trigger sources reach it and nothing else decides: see
    /// [`crate::retry::RetryPolicy`].
    retry: crate::retry::RetryPolicy,
    /// The window listeners, kept alive for the node's lifetime:
    /// dropping a closure invalidates the callback the window still
    /// holds. Kept alive is not the same as attached, which is why
    /// each one is stored with the event it was registered for and
    /// detached by [`Inner::unregister_retry_listeners`].
    retry_listeners: Vec<RetryListener>,
    /// Triggers filed and not yet decided.
    ///
    /// **The single funnel.** The `online` listener runs inside a JS
    /// callback and the ICE watcher inside another
    /// ([`crate::rtc::RtcLeafTransport::take_ice_failures`]), so
    /// neither may re-enter the `RefCell` the pump may hold. They
    /// file here; the ticker drains and [`Inner::retry`] decides.
    /// A `None` peer is an `online` event, which belongs to every
    /// peer this leaf owns a re-attempt for rather than to one.
    retry_triggers: Rc<RefCell<VecDeque<RetryTrigger>>>,
    /// The last re-attempt's disposition, for `retryReport()`.
    retry_last: Option<&'static str>,
}

impl Inner {
    /// Refuse an outbound operation on a node that has been closed
    /// or retired.
    ///
    /// The fence at the node's own boundary. A leadership stand-down
    /// closes the node **before** it lets go of the lock, so anything
    /// that still holds a handle to it — a spawned operation whose
    /// barrier fired late, a page that kept its `LeafNode` — is
    /// refused here rather than allowed to put a packet on a
    /// DataChannel this origin's identity has already moved off.
    ///
    /// **The text below is read by a TypeScript probe.**
    /// `browser-ts/tests/abi_real_package.mjs` extracts this
    /// `LeafError::Session` string out of this function's source
    /// and asserts the package re-types it as `SessionError`,
    /// because `BrowserNode.openStream` relies on this fence
    /// instead of adding a second one of its own — a closed node
    /// refusing here is what makes `openStream` after `close()` a
    /// typed refusal for a page. Reword or restructure it and that
    /// probe says so; it must not be made to invent the sentence
    /// itself.
    fn admit(&self) -> Result<(), LeafError> {
        if self.closed {
            return Err(LeafError::Session(
                "the node is closed: it no longer holds this origin's identity".into(),
            ));
        }
        Ok(())
    }

    /// Deliver everything that has arrived: hand each queued
    /// datagram to the node, push everything the node produced to
    /// the transport, and collect its events for dispatch.
    ///
    /// Collect, not dispatch: see [`Inner::outbox`]. The listeners
    /// are called by [`dispatch_events`] once this borrow is gone.
    ///
    /// This is the arrival path, and it runs **without** the
    /// periodic sweep: what an inbound packet owes its sender is an
    /// acknowledgement, and that has to leave now, not on the next
    /// tick (see the inbound sink for the RTO arithmetic). Sweeping
    /// per packet would also make retransmit and deadline work
    /// proportional to inbound traffic rather than to time.
    ///
    /// A closed node delivers nothing. The ticker's own check is not
    /// enough on its own: an operation that resumes after a
    /// stand-down pumps too, and this is the line that stops it.
    fn deliver(&mut self) {
        if self.closed {
            return;
        }
        let now = clock::now();
        loop {
            // The pop's borrow is scoped to this statement: a
            // `while let` over it would hold the queue's cell across
            // the whole body, and the body makes JS calls the sink
            // can re-enter with the next datagram.
            let next = self.inbox.borrow_mut().pop_front();
            let Some((transport_peer, bytes)) = next else {
                break;
            };
            match self.node.classify_datagram(transport_peer, bytes) {
                Inbound::Refused => {}
                Inbound::Session {
                    from,
                    packet,
                    relayed,
                } => {
                    let orphaned = self.orphaned(from, transport_peer, relayed);
                    self.node.on_datagram(from, packet, now);
                    // Re-read after: the packet itself may have been
                    // what installed a session (a promoted proof).
                    if orphaned && !self.node.has_session(from) {
                        self.close_orphaned_link(from);
                    }
                }
                Inbound::Handshake {
                    from,
                    packet,
                    relayed,
                } => self.on_handshake(from, &packet, relayed),
            }
        }
        self.flush();
    }

    /// Run one inbound Noise handshake packet.
    ///
    /// Three cases, and the discriminator is never "do I have a
    /// session", because §9 step 4's whole point is a handshake that
    /// arrives *while* one exists:
    ///
    /// 1. **Message 2 for a handshake this leaf started.** The
    ///    anchor's bootstrap answer and a peer's answer to
    ///    `peer_handshake` both land here, unchanged from Stage 5.
    /// 2. **Message 1 from a peer whose attempt this leaf owns.**
    ///    Either the relayed session being established (§9 step 2)
    ///    or the direct session replacing it (step 4). Answered with
    ///    this leaf's own Noise static key; the initiator's key is
    ///    never needed, which is why NKpsk0's responder half can run
    ///    on nothing but the domain PSK.
    /// 3. **Anything else** is refused and logged, which is Stage
    ///    5's disposition for an unexpected handshake and stays it.
    ///
    /// **The bounds on case 2 are the whole of its safety.** A
    /// *relayed* message 1 may only ESTABLISH — it is refused when a
    /// session already exists — so nothing a relay replays can
    /// displace a live session, let alone downgrade a direct one to
    /// a relayed one. (One exception, and it is not a displacement: a
    /// routed session an unproven admission's retirement restored may
    /// be re-established over, because the peer may no longer hold its
    /// keys — [`Inner::restored_routed`].) A *direct* message 1 may replace, because it
    /// arrived on a DataChannel this leaf negotiated with that peer
    /// inside an attempt it is driving; that is §9 step 4.
    ///
    /// **Neither one installs a session here.** Since S6-01 the
    /// responder half parks the negotiated keys in a bounded
    /// provisional admission and `LeafNode::accept_handshake`
    /// installs nothing: the domain PSK and a claimed id in a
    /// prologue do not authenticate an individual, so the session
    /// appears only when the initiator's signed establishment proof
    /// verifies against the entity key in its verified
    /// announcement. The promotion surfaces in
    /// [`Inner::pump`], and the attempt that admitted the
    /// establishment is recorded here
    /// ([`Inner::admissions`]) so the promotion is attributed to
    /// THAT attempt rather than to whichever one holds the peer by
    /// the time it lands.
    fn on_handshake(&mut self, from: NodeId, packet: &[u8], relayed: bool) {
        if self.node.is_handshaking(from) {
            // **Message 1 and message 2 are indistinguishable by
            // shape** — both are Net handshake packets wrapping one
            // Noise message of the same pattern — so the boundary
            // discriminates by ATTEMPTING, and the safe direction
            // first: `PendingHandshake::respond` runs the whole
            // responder computation and parks NOTHING — its return
            // value is the scratch slot — so its refusal means "not a
            // message 1", the packet falls through to the message-2
            // case below untouched, and its success has changed no
            // state either.
            //
            // `LeafNode::accept_handshake` is NOT usable as that
            // probe: its success path inserts `provisional[peer]`,
            // and the `HashMap::insert` destroys whatever admission
            // is already parked there — the negotiated keys of an
            // establishment whose proof is still on its way. So the
            // probe runs pure, and the node's own admission runs only
            // on the ONE branch that admits the packet (below), where
            // replacing a parked admission would be the documented
            // second-message-1 supersession rather than the wreckage
            // of a packet that ends up refused.
            //
            // The discriminator used to be "do I have a handshake in
            // flight", which cannot tell the two apart: a peer's
            // message 1 — two pages racing `peer_handshake` in both
            // directions — was fed to `complete_handshake`, and the
            // transcript mismatch destroyed THIS leaf's own pending
            // handshake as a side effect of an error return.
            //
            // The anchor is excluded: `connect`'s handshake is the
            // one operation here with no [`Attempt`] behind it, and
            // the anchor is this leaf's responder — it never opens
            // one, so nothing here may abandon anything on its
            // behalf.
            if from != self.anchor {
                let slot = self.transport.next_slot();
                // Whether this branch would refuse a message 1 — and
                // a refused packet may touch nothing, `provisional`
                // least of all. Two refusals live here: ours keeping
                // the initiator role (below), and a provisional
                // admission already parked for the peer (the
                // re-attempt shape: a further message 1 racing a
                // parked establishment must not destroy its keys —
                // the peer is working toward a proof over them).
                let refuses_message_1 =
                    self.node.node_id() < from || self.node.provisional_attempt(from).is_some();
                if refuses_message_1 {
                    if crate::session::PendingHandshake::respond(
                        &self.psk,
                        self.node.identity().noise(),
                        from,
                        self.node.node_id(),
                        crate::session::rtc_addr(slot, 1),
                        packet,
                    )
                    .is_ok()
                    {
                        // It IS a message 1, and this branch refuses
                        // it — case 3's disposition. Our pending is
                        // left exactly as it was, and so is
                        // `provisional`: the probe parked nothing, so
                        // there is nothing to undo and nothing was
                        // destroyed on the way in.
                        if self.node.provisional_attempt(from).is_some() {
                            console_error(&format!(
                                "net-mesh-leaf: refusing a message 1 from {from:#x}: a \
                                 provisional admission already owns this peer's \
                                 establishment window"
                            ));
                        } else {
                            console_error(&format!(
                                "net-mesh-leaf: refusing a message 1 from {from:#x}: this \
                                 leaf's own initiation holds the pair's initiator role"
                            ));
                        }
                        return;
                    }
                    // Not a message 1: the message-2 case below owns
                    // it, untouched.
                } else if let Ok(msg2) = self.node.accept_handshake(from, &self.psk, packet, slot) {
                    // It IS a message 1, racing our own initiation,
                    // and the peer's initiation wins — no admission
                    // is parked (the arm above) and ours is the lower
                    // priority. Both cannot proceed: two completed
                    // NKpsk0 handshakes cross-install — each side
                    // keeps the one it initiated and neither can open
                    // the other's packets — so exactly one initiator
                    // is elected, and the rule (`the lower node id
                    // keeps the initiator role`) computes the same
                    // winner on both sides. The loser's OPERATION is
                    // not lost: it abandons its own pending and
                    // answers, and the winner's establishment lands
                    // on the loser's attempt through the ordinary
                    // admission attribution. `accept_handshake` runs
                    // exactly here — the one branch that ADMITS the
                    // packet — and its supersession is the admission,
                    // not the probe's side effect.
                    self.handshakes.remove(&from);
                    self.node.release_handshake(from);
                    self.answer_message_1(from, relayed, msg2);
                    return;
                }
            }
            // **Whose handshake is this?** `is_handshaking` is keyed
            // by peer, and an answer that arrives after its owner
            // expired, was superseded or was closed must not install
            // a session under the identity it names. The anchor's
            // bootstrap handshake is `connect`'s own, owned by the
            // future running it.
            if from != self.anchor && !self.handshake_may_install(from) {
                console_error(&format!(
                    "net-mesh-leaf: handshake answer from {from:#x} arrived after the \
                     operation that began it was retired"
                ));
                return;
            }
            if let Err(e) = self.node.complete_handshake(from, packet) {
                console_error(&format!("net-mesh-leaf: handshake: {e}"));
            } else if let Some(HandshakeOwner::Direct(attempt)) = self.handshakes.remove(&from) {
                // An OPEN channel to this peer is what makes the
                // session that just installed the DIRECT one:
                // `peer_handshake` refuses to begin unless the
                // channel is open, so nothing else can reach here
                // with one. Deliberately not `!relayed`: which
                // path message 2 happened to arrive on is the
                // answerer's addressing detail, and reading it
                // here made a direct session look relayed to the
                // side that initiated it.
                //
                // Attributed to the attempt that BEGAN this
                // handshake, which is the only attempt whose channel
                // message 2 can have answered. A routed
                // establishment's completion owns no ICE term: it is
                // §9 step 2, and the attempt that follows it settles
                // its own.
                if self.transport.is_open(from) {
                    self.direct_installed(attempt);
                }
            }
            return;
        }
        let admitted = from != self.anchor
            && if relayed {
                // Establish only, and only for a peer whose signed
                // announcement this leaf verified — which
                // `classify_datagram` already required to resolve
                // `from` at all. The one session it may re-establish
                // over is a routed one an unproven admission's
                // retirement restored, whose keys the peer may no
                // longer hold ([`Inner::restored_routed`]).
                !self.node.has_session(from) || self.reestablishable(from)
            } else {
                // Replace, but only inside an attempt this leaf is
                // driving AND that has not already ended. A direct
                // message 1 arriving after the attempt's terminal
                // transition is a late installation into an attempt
                // whose channel is closed and whose term is counted.
                self.peers
                    .get(&from)
                    .is_some_and(|dialog| dialog.terminal.is_none())
            };
        if !admitted {
            console_error(&format!(
                "net-mesh-leaf: unexpected handshake from {from:#x} (relayed: {relayed})"
            ));
            return;
        }
        let slot = self.transport.next_slot();
        let msg2 = match self.node.accept_handshake(from, &self.psk, packet, slot) {
            Ok(msg2) => msg2,
            Err(e) => {
                console_error(&format!("net-mesh-leaf: responder handshake: {e}"));
                if !relayed {
                    if let Some(attempt) = self.attempt_of(from) {
                        self.settle(attempt, IceTerm::Failed, "failed");
                    }
                }
                return;
            }
        };
        self.answer_message_1(from, relayed, msg2);
    }

    /// Put the message-2 answer to `from`'s message 1 on the wire,
    /// and record what answering establishes.
    ///
    /// The tail both message-1 paths share — the ordinary responder
    /// case and the initiation-racing case — so the addressing and
    /// attribution rules have exactly one copy.
    fn answer_message_1(&mut self, from: NodeId, relayed: bool, msg2: Bytes) {
        if relayed {
            // The answer goes back the way message 1 came. Set
            // before the send, because addressing is what makes the
            // send reach a peer with no channel of its own.
            self.node.set_peer_relay(from, self.anchor);
        } else {
            // **Message 2 goes back on the channel message 1 arrived
            // on, and the relay is dropped BEFORE the send.** Both
            // halves of that were a real bug: a relay entry still in
            // place sent this answer back through the anchor — so the
            // initiator completed its handshake on a RELAYED packet,
            // never saw a direct arrival, and sat waiting for its
            // own relay entry to clear until the deadline. The pair's
            // addressing has to say it is direct before anything else
            // leaves.
            //
            // **Addressing only.** No session exists yet (the
            // provisional admission is not one), so there is
            // nothing to attribute and reporting `direct` here is
            // exactly what the establishment ruling forbids. What is
            // recorded instead is the OWNER of the admission: the
            // attempt whose channel this message 1 arrived on, which
            // `pump` settles if and when the proof verifies.
            // The relay this displaces is kept until the proof
            // verifies: if it never does, the pair goes back to it.
            // The FIRST displaced relay is the one the routed session
            // uses; a repeated message 1 has nothing new to record.
            if let Some(relay) = self.node.peer_relay(from) {
                self.displaced_relays.entry(from).or_insert(relay);
            }
            self.node.clear_peer_relay(from);
            if let Some(attempt) = self.attempt_of(from) {
                self.admissions.insert(from, attempt);
            }
        }
        let out = self.node.route_outbound(from, msg2);
        if let Err(e) = self.transport.send(out.peer, out.packet) {
            console_error(&format!("net-mesh-leaf: responder message 2: {e}"));
            if !relayed {
                if let Some(attempt) = self.attempt_of(from) {
                    self.settle(attempt, IceTerm::Failed, "failed");
                }
            }
        }
    }

    /// Record that `peer`'s open channel carried the handshake of its
    /// current session ([`Inner::channel_installations`]).
    fn note_channel_installation(&mut self, peer: NodeId) {
        if let (Some(channel), Some(incarnation)) = (
            self.transport.channel_id(peer),
            self.node.session_incarnation(peer),
        ) {
            self.channel_installations.insert(
                peer,
                InstalledChannel {
                    channel,
                    incarnation,
                },
            );
        }
    }

    /// `attempt`'s direct session is installed: stop relaying for
    /// its peer, and count the attempt.
    ///
    /// §9 step 4 from the addressing side. The session installation
    /// itself is the node's — `LeafNode::install_session` behind the
    /// establishment proof — and this is the part that has to follow
    /// it: a relay entry left behind would keep wrapping packets for
    /// a pair that now has its own channel.
    ///
    /// Takes the attempt rather than the peer. `Direct` is the one
    /// term that reports success, and a success charged to whichever
    /// dialog happens to hold the peer is a success charged to an
    /// attempt that never negotiated the channel it is credited with.
    fn direct_installed(&mut self, attempt: Attempt) {
        let peer = attempt.peer;
        self.node.clear_peer_relay(peer);
        self.displaced_relays.remove(&peer);
        // What this channel's handshake just installed — the one
        // establishment the channel CARRIED — recorded WITH this
        // channel's own identity. When a channel dies, the
        // transport-loss path drops exactly its session and no other.
        // The channel half is what makes that true across a
        // re-attempt: the predecessor channel's ICE
        // `disconnected` → `failed` report still queued after this
        // successor install names the predecessor's channel and
        // therefore cannot touch the entry below (see
        // [`InstalledChannel`]).
        self.note_channel_installation(peer);
        // **The role this leaf installed the pair in, registered in
        // BOTH directions.** The offerer owns the repair (§9 step 4
        // gives it the initiating role); the answerer's install
        // REVOKES that ownership, which is the half that was missing
        // — an insert-only set records history, and history is not a
        // role, so `A→B` then `B→A` left both ends eligible to
        // initiate and per-node coalescing cannot resolve two owners
        // of one pair.
        //
        // The role comes from the dialog this ATTEMPT names, not from
        // a lookup by peer: they are the same dialog here — `settle`
        // below refuses any other — and a bare peer lookup would be
        // the attempt-ownership defect reappearing inside the
        // ownership fix. An attempt with no readable dialog maps to
        // `Answerer` deliberately: an endpoint that cannot show it is
        // the current offerer must not initiate repair, because the
        // failure mode of guessing yes is two endpoints offering.
        let role = match self
            .peers
            .get(&peer)
            .filter(|dialog| dialog.dialog == attempt.dialog)
            .map(|dialog| dialog.role)
        {
            Some(PeerRole::Offerer) => crate::retry::InstalledRole::Offerer,
            _ => crate::retry::InstalledRole::Answerer,
        };
        self.retry.note_installed_role(peer, role);
        self.settle(attempt, IceTerm::Direct, "open");
    }

    /// Is `peer`'s direct path not carrying traffic?
    ///
    /// The only reading that makes a re-attempt meaningful, and the
    /// `interrupted` argument [`crate::retry::RetryPolicy::note`]
    /// takes. Whether this leaf OWNS the repair is the policy's
    /// question now; this stays the caller's, because only this
    /// module can see a session.
    ///
    /// **Three conditions, not two.** The first version read only
    /// the session — a session exists and no relay entry stands for
    /// it, i.e. `peer_candidate`'s `direct` inverted — and that is
    /// wrong in the exact case a repair is for: a DataChannel that
    /// closed leaves the session installed and unrelayed, so the
    /// pair reads DIRECT while no byte can leave. That is the
    /// "silent half-working fallback" §10 excludes, and a trigger
    /// that consulted it would have decided there was nothing to
    /// repair. So the transport is part of the reading: `is_open`
    /// is what says the direct path can carry anything.
    ///
    /// A pair whose channel is open, whose session is installed and
    /// which holds no relay entry is healthy and is not
    /// re-attempted, however many network changes arrive.
    fn direct_interrupted(&self, peer: NodeId) -> bool {
        !(self.node.has_session(peer)
            && self.node.peer_relay(peer).is_none()
            && self.transport.is_open(peer))
    }

    /// The effective ICE server list for a connection with `peer`,
    /// checked against THAT peer's own announced endpoint.
    ///
    /// Every `RTCPeerConnection` this leaf builds after the bootstrap
    /// one reused the list `connect` validated, and validation is
    /// against a PEER: an entry that is a legitimate STUN server for
    /// the anchor connection is a self-referential one for a
    /// connection with the node that serves it. So the check runs
    /// again here, per connection, against the endpoint this
    /// particular peer's verified announcement published.
    ///
    /// A browser peer publishes none, and
    /// [`crate::bootstrap::check_ice_servers_against_peer`] answers
    /// `Ok(())` for that — which is exactly the case that must NOT be
    /// refused: an anchor may serve STUN to a browser ↔ browser pair
    /// it is not a party to. `None` is passed, never a placeholder.
    /// An explicitly empty list has nothing to compare and stays
    /// empty.
    fn ice_servers_for(&self, peer: NodeId) -> Result<Vec<IceServer>, LeafError> {
        crate::bootstrap::check_ice_servers_against_peer(
            self.ice_servers
                .iter()
                .flat_map(|server| server.urls.iter().map(String::as_str)),
            self.node
                .announcement_for(peer)
                .and_then(|announcement| announcement.rtc_addr.as_deref()),
        )?;
        Ok(self.ice_servers.clone())
    }

    /// Drain the transport's ICE `disconnected` → `failed`
    /// observations into the trigger queue.
    ///
    /// One of the two sources; the other is the `online` listener.
    /// Both file into `retry_triggers` and neither decides anything,
    /// which is what makes the owner single.
    fn harvest_ice_failures(&mut self) {
        for (peer, channel) in self.transport.take_ice_failures() {
            // **The transport-loss path: the session goes with its
            // channel.** A DataChannel that dies leaves the session
            // installed and unrelayed — `take_outbound` keeps queueing
            // to a dead transport and in-flight calls burn their full
            // deadline instead of failing `SessionLost` the moment
            // the session carrying them went away. The drop is fenced
            // on BOTH halves of what THAT channel's handshake
            // installed ([`Inner::channel_installations`]): the
            // reporting channel's own identity, and the incarnation
            // it installed. The identity is the half that matters
            // across a re-attempt — a predecessor channel's late ICE
            // `disconnected` → `failed` transition (or its late
            // refusal, below) still queued after a successor's install names
            // the predecessor's channel and must not remove the
            // successor's entry. A report that matches no entry is no
            // loss this table knows; the entry it failed to match is
            // left in place for the channel it actually belongs to.
            self.drop_installed_over(peer, channel);
            // The re-attempt trigger files regardless of the fence:
            // a dying link is a fact about the pair, and whether this
            // leaf OWNS the repair is the policy's question
            // ([`crate::retry`]), not this fence's. Once per channel,
            // though: a channel whose far-end refusal already filed
            // its loss (below, on an earlier drain) is not a second
            // loss when ICE gives up on it too.
            if self.loss_reports.first(peer, channel) {
                self.retry_triggers
                    .borrow_mut()
                    .push_back((crate::retry::TriggerSource::IceFailed, Some(peer)));
            }
        }
        // **The far end refused the channel a session rides.** The
        // second detector, and the only one that fires while the
        // path itself stays healthy: a peer that holds no session
        // for what arrives on a direct channel says so
        // ([`crate::rtc::NO_SESSION_NOTICE`]) and closes it
        // ([`Inner::close_orphaned_link`]). Without it an initiator
        // whose session the responder never installed sent into the
        // void for as long as ICE stayed up: S0b's 1 × 96 run lost 3
        // players that way for its whole 240 s.
        //
        // The notice and not the close: a bare far-end close is a
        // re-offer replacing the link, or a tab going away, and
        // treating it as a loss dropped the session a re-offer
        // signals over and turned §4.5's deadline terminal into a
        // fast `sessionLost`.
        //
        // Narrower than the ICE source on purpose: a refusal is a
        // loss only for the channel a session was installed over. A
        // channel refused before anything installed is an attempt's
        // business, and its deadline settles it.
        //
        // Filed as `ChannelClosed` — the far end closes the channel
        // right after — not as an ICE failure, and only once per
        // channel ([`Inner::loss_reports`]).
        for (peer, channel) in self.transport.take_channel_closes() {
            if self.drop_installed_over(peer, channel) && self.loss_reports.first(peer, channel) {
                self.retry_triggers
                    .borrow_mut()
                    .push_back((crate::retry::TriggerSource::ChannelClosed, Some(peer)));
            }
        }
        // **The anchor's channel is closed.** From an anchor a bare close
        // is a loss: it never re-offers, so nothing replaces the link, and
        // the session cannot move to a relay. The page gets a
        // `disconnected` and calls fail, instead of everything after this
        // waiting out its deadline.
        if let Some(channel) = self.transport.channel_id(self.anchor) {
            if !self.transport.is_open(self.anchor) {
                self.drop_installed_over(self.anchor, channel);
            }
        }
    }

    /// Drop the session `channel` installed for `peer`, when that is
    /// still the session the channel carries; `true` if it dropped.
    ///
    /// The fence all loss detectors share: the reporting channel's
    /// own identity and the incarnation it installed
    /// ([`Inner::channel_installations`]).
    fn drop_installed_over(&mut self, peer: NodeId, channel: u64) -> bool {
        let matched = self
            .channel_installations
            .get(&peer)
            .filter(|installed| installed.channel == channel)
            .copied();
        let Some(installed) = matched else {
            return false;
        };
        self.channel_installations.remove(&peer);
        self.node
            .drop_session_if_incarnation(peer, installed.incarnation, "the DataChannel closed")
    }

    /// Refuse the direct link to `peer`: it delivered a sealed packet
    /// and this leaf holds nothing that could ever open one from it.
    ///
    /// No session, no establishment parked or pending promotion, and
    /// no handshake in flight — so every packet on this link is
    /// refused `no_session` for as long as the link lives, and the
    /// far end, which believes it holds a session, never learns.
    /// That is the S0b ghost: an initiator that installed on message
    /// 2 while this end never promoted (an expired proof, or a
    /// superseded admission), sending at 20 Hz into a link this end
    /// would have kept open indefinitely.
    ///
    /// **The signal is the notice, not the close**
    /// ([`crate::rtc::NO_SESSION_NOTICE`]). A bare far-end close is
    /// also what a re-offer replacing a link and a tab going away
    /// look like, and neither may cost the far end its session — so
    /// the far end acts only on the notice, which names the channel
    /// it arrived on: it drops the session it installed over THAT
    /// channel ([`Inner::harvest_ice_failures`]) and files its
    /// re-attempt.
    ///
    /// **A live attempt is left to itself.** Its channel is this
    /// leaf's fresh re-attempt, waiting for the initiator's message
    /// 1 — and a sealed packet under the far end's OLDER session
    /// (installed over a predecessor channel) is orphaned here too
    /// while that handshake has not started. Settling the attempt
    /// `Failed` killed the very repair that would have fixed the
    /// pair (stage 6 drives the four §9 methods one call at a time,
    /// so that window is wide). The notice still goes — it is fenced
    /// at the far end on the channel it names, so it ends a ghost
    /// installed over this channel and nothing else — and the
    /// attempt's own handshake or deadline settles the link.
    ///
    /// With no live attempt the link is closed after the notice.
    fn close_orphaned_link(&mut self, peer: NodeId) {
        if !self.transport.refuse(peer) {
            // Already refused (one notice per link), or nothing to
            // refuse it on.
            return;
        }
        let live = self
            .peers
            .get(&peer)
            .is_some_and(|dialog| dialog.terminal.is_none());
        if live {
            console_error(&format!(
                "net-mesh-leaf: refused the direct link to {peer:016x} during a live attempt: \
                 it carries traffic for a session this leaf does not hold"
            ));
            return;
        }
        self.transport.close(peer);
        self.channel_installations.remove(&peer);
        console_error(&format!(
            "net-mesh-leaf: closed the direct link to {peer:016x}: it carries traffic \
             for a session this leaf does not hold"
        ));
    }

    /// Whether a sealed packet `from` arriving directly could only
    /// be refused `no_session`, now and later: nothing installed,
    /// parked, promoted or in flight could open it.
    fn orphaned(&self, from: NodeId, transport_peer: NodeId, relayed: bool) -> bool {
        !relayed
            && from == transport_peer
            && from != self.anchor
            && !self.node.has_session(from)
            && self.node.provisional_attempt(from).is_none()
            && !self.node.verified_admission_pending(from)
            && !self.node.is_handshaking(from)
            && self.transport.is_open(from)
    }

    /// Deliver, then run the node's time-driven work: retransmit
    /// timers, call deadlines, reassembly expiry.
    fn pump(&mut self) {
        if self.closed {
            return;
        }
        self.deliver();
        // **A responder attributes an inbound establishment only
        // once the initiator's signed proof verified** (S6-01). An
        // open channel makes it the direct pair; a routed promotion
        // has no channel of its own and keeps its relayed
        // attribution.
        //
        // The peer is what the node hands back, and the peer is not
        // an owner: the attempt credited is the one that ADMITTED
        // this establishment, recorded when its message 1 arrived,
        // and it is credited only if it is still live and not
        // already terminal. A lookup by peer here would charge a
        // successor with a predecessor's establishment, which is the
        // defect this whole ownership pass exists to remove.
        for peer in self.node.take_verified_admissions() {
            let Some(attempt) = self.admissions.remove(&peer) else {
                continue;
            };
            if peer != self.anchor && self.active(attempt) && self.transport.is_open(peer) {
                self.direct_installed(attempt);
            }
        }
        self.node.tick(clock::now());
        self.retire_unproven_admissions();
        self.flush();
    }

    /// Admissions whose establishment expired unproven: the offerer
    /// never completed it (typically it ran out its own deadline and
    /// gave up). The pair goes back to the relay message 1 displaced,
    /// keeping the routed session it never stopped using on the
    /// offerer's side, and the attempt ends `Relayed` — §9 step 6's
    /// supported disposition — never `direct`.
    ///
    /// Non-destructive on purpose, unlike a supersession or a close
    /// ([`Inner::settle`] drops the routed session there): an expiry
    /// leaves both ends holding that routed session, and dropping it
    /// here would leave the offerer sending relayed packets this side
    /// can no longer open. The retired establishment still installs
    /// nothing — [`LeafNode::tick`] already destroyed its keys.
    fn retire_unproven_admissions(&mut self) {
        let expired: Vec<(NodeId, Attempt)> = self
            .admissions
            .iter()
            .filter(|(peer, _)| {
                self.node.provisional_attempt(**peer).is_none()
                    && !self.node.verified_admission_pending(**peer)
            })
            .map(|(peer, attempt)| (*peer, *attempt))
            .collect();
        for (peer, attempt) in expired {
            self.retire_unproven(peer, attempt);
        }
    }

    /// Retire `peer`'s admission, owned by `attempt`, as unproven: the
    /// pair goes back to its routed session over the relay, and the
    /// attempt ends `Relayed`. `true` if the term applied.
    ///
    /// The one non-destructive retirement, shared by the proof
    /// deadline ([`Inner::retire_unproven_admissions`]) and the
    /// attempt deadline when the channel closed under a pending proof
    /// (`service_peer`) — which used to fall through to the STUN probe
    /// and `settle`'s destructive branch, dropping the routed session
    /// the offerer kept and labelling an ICE path that connected
    /// `iceTimeout` / `udpBlocked`.
    ///
    /// **The session is never left without a route.** The relay
    /// message 1 displaced goes back; when none was recorded (the
    /// pair held a session with no relay entry when message 1
    /// arrived), the anchor — the only relay a leaf uses — stands in:
    /// the attempt's channel is closed below, so a session left with
    /// neither would reach nobody while reading as live. And the
    /// restored session is recorded as one the peer may re-establish
    /// over ([`Inner::restored_routed`]).
    fn retire_unproven(&mut self, peer: NodeId, attempt: Attempt) -> bool {
        // Removed BEFORE the settle, so the settle's destructive
        // branch (which keys on a live admission) is not taken.
        self.admissions.remove(&peer);
        let displaced = self.displaced_relays.remove(&peer);
        if let Some(incarnation) = self.node.session_incarnation(peer) {
            if self.node.peer_relay(peer).is_none() {
                self.node
                    .set_peer_relay(peer, displaced.unwrap_or(self.anchor));
            }
            self.restored_routed.insert(peer, incarnation);
        }
        self.settle(attempt, IceTerm::Relayed, "failed")
    }

    /// Whether `peer`'s session is still the one an unproven
    /// admission's retirement restored, so a relayed message 1 may
    /// re-establish over it ([`Inner::restored_routed`]).
    fn reestablishable(&self, peer: NodeId) -> bool {
        self.restored_routed
            .get(&peer)
            .is_some_and(|restored| self.node.session_incarnation(peer) == Some(*restored))
    }

    /// Put everything the node queued on the wire and collect
    /// everything it produced for the application.
    fn flush(&mut self) {
        for out in self.node.take_outbound() {
            if let Err(e) = self.transport.send(out.peer, out.packet) {
                // Admission refusal. Typed, surfaced, and the
                // packet was never enqueued (§2).
                console_error(&format!("net-mesh-leaf: send refused: {e}"));
            }
        }
        let events = self.node.drain_events();
        self.collect(events);
    }

    /// Queue `events` for the listeners, and file what the §9 drive
    /// loop needs out of them.
    ///
    /// Every event the node produces passes through here, which is
    /// why this is where a verified signalling envelope is filed: an
    /// envelope only becomes a [`LeafEvent::Signal`] after
    /// `accept_signal` checked its signature against the sender's
    /// announcement, its `not_after`, and the replay set. The page
    /// still receives the event — that is how it learns an offer
    /// arrived — but the SDP it carries is applied by this module,
    /// never by the page.
    fn collect(&mut self, events: Vec<LeafEvent>) {
        for event in &events {
            if let LeafEvent::Signal(envelope) = event {
                self.file_signal(envelope);
            }
        }
        self.outbox.extend(events.iter().map(|event| {
            let key = match event {
                LeafEvent::StreamData {
                    peer_node,
                    stream_id,
                    ..
                } => Some((*peer_node, *stream_id)),
                _ => None,
            };
            (event.to_json(), key)
        }));
    }

    /// Register `callback`, returning the token that removes it.
    ///
    /// `stream` scopes it to one stream's `stream_data`
    /// ([`Subscription::stream`]); `None` hands it every event.
    fn add_listener(&mut self, callback: js_sys::Function, stream: Option<StreamKey>) -> u64 {
        let id = self.next_listener_id;
        self.next_listener_id = self.next_listener_id.wrapping_add(1);
        self.listeners.push(Subscription {
            id,
            callback,
            stream,
        });
        id
    }

    /// Remove the registration `id` names. `false` when it is
    /// already gone — which is the outcome a second cancellation
    /// wanted, so it is not an error.
    ///
    /// Safe from inside a listener: [`dispatch_events`] walks a
    /// snapshot of the callbacks, so this turn still delivers to the
    /// removed one and the next does not.
    fn remove_listener(&mut self, id: u64) -> bool {
        let Some(index) = self.listeners.iter().position(|s| s.id == id) else {
            return false;
        };
        self.listeners.remove(index);
        true
    }

    /// File one verified envelope where the §9 drive loop will find
    /// it.
    ///
    /// An `Offer` is held per peer, because it is the one envelope
    /// that can arrive with no attempt to file it on — it is the
    /// invitation to start one, and the page decides whether to.
    /// Everything else belongs to a live attempt and to the dialog
    /// that attempt was numbered with: an envelope for a dialog this
    /// leaf is not driving is not silently adopted.
    fn file_signal(&mut self, envelope: &crate::control_plane::SignalEnvelope) {
        if envelope.kind == SignalKind::Offer {
            self.offers.insert(
                envelope.from,
                PendingOffer {
                    dialog: envelope.dialog,
                    sdp: envelope.payload.clone(),
                    early: VecDeque::new(),
                },
            );
            return;
        }
        if let Some(dialog) = self.peers.get_mut(&envelope.from) {
            if envelope.dialog == dialog.dialog {
                dialog
                    .inbox
                    .push_back((envelope.kind, envelope.payload.clone()));
            }
            return;
        }
        // No live attempt — and exactly one verified envelope still
        // belongs somewhere: a `Candidate` for an offer this leaf
        // holds and the page has not answered yet. The offerer
        // trickles from `setLocalDescription`, so its first
        // candidates routinely arrive inside that interval; dropped
        // for want of a `peers[from]`, they were the host addresses
        // the pair would have connected on. Held under the dialog the
        // OFFER was signed with — an envelope naming any other dialog
        // is not adopted — and bounded.
        if envelope.kind != SignalKind::Candidate {
            return;
        }
        let Some(pending) = self.offers.get_mut(&envelope.from) else {
            return;
        };
        if pending.dialog != envelope.dialog {
            return;
        }
        if pending.early.len() >= HELD_CANDIDATES {
            web_sys::console::warn_1(
                &format!(
                    "net-mesh-leaf: {:#x} has trickled {HELD_CANDIDATES} candidates for an \
                     offer this page has not answered; the rest are dropped",
                    envelope.from
                )
                .into(),
            );
            return;
        }
        pending.early.push_back(envelope.payload.clone());
    }

    /// Take the verified offer waiting from `peer`, if any.
    ///
    /// Taken, not read: one answer per offer. A page that calls
    /// `peer_accept_offer` twice for one offer is refused the second
    /// time rather than answering the same SDP on a second
    /// connection.
    fn take_pending_offer(&mut self, peer: NodeId) -> Option<PendingOffer> {
        self.offers.remove(&peer)
    }

    /// Retire the live attempt with `peer`, if there is one, because
    /// a new one is replacing it.
    ///
    /// The retired attempt counts `ice_failed`: it ended without
    /// installing and not at its own deadline, which is exactly that
    /// term. Counted rather than dropped, because an attempt that
    /// vanished from the ledger is what makes
    /// `direct + relayed + failed + udp_blocked == attempted` drift.
    fn supersede(&mut self, peer: NodeId) {
        if let Some(attempt) = self.attempt_of(peer) {
            self.settle(attempt, IceTerm::Failed, "failed");
            self.peers.remove(&peer);
        }
    }

    /// Drain the transport's gathered candidates into the queue each
    /// one belongs to.
    ///
    /// The single drain point. See [`Inner::anchor_candidates`].
    fn harvest_candidates(&mut self) {
        for (peer, candidate) in self.transport.take_local_candidates() {
            if peer == self.anchor {
                self.anchor_candidates.push_back(candidate);
                continue;
            }
            let live = self.transport.peer_connection(peer);
            match self.peers.get_mut(&peer) {
                // Filed only under the attempt whose OWN connection
                // gathered it. The queue is keyed by peer alone, so
                // without this a predecessor's addresses are trickled
                // as a successor's own — and a candidate for an
                // attempt that has ended, or one whose connection has
                // been replaced, belongs to nobody.
                Some(dialog) if dialog.terminal.is_none() && dialog.gathered(live.as_ref()) => {
                    dialog.local.push_back(candidate);
                }
                _ => {}
            }
            // A candidate for a peer whose attempt is over belongs
            // to nobody, and trickling it to the anchor's dialog
            // would be the bootstrap attempt receiving another
            // pair's addresses.
        }
    }

    /// The attempt that is live for `peer`, whatever state it is in.
    fn attempt_of(&self, peer: NodeId) -> Option<Attempt> {
        self.peers.get(&peer).map(|dialog| Attempt {
            peer,
            dialog: dialog.dialog,
        })
    }

    /// Is `attempt` still the live dialog for its peer?
    fn live(&self, attempt: Attempt) -> bool {
        self.peers
            .get(&attempt.peer)
            .is_some_and(|dialog| dialog.dialog == attempt.dialog)
    }

    /// Is `attempt` live AND not yet terminal — may this work still
    /// change it?
    fn active(&self, attempt: Attempt) -> bool {
        self.peers
            .get(&attempt.peer)
            .is_some_and(|dialog| dialog.dialog == attempt.dialog && dialog.terminal.is_none())
    }

    /// Refuse work whose attempt is no longer the live one.
    ///
    /// The refusal carries [`NO_LIVE_ATTEMPT_PREFIX`], which is what
    /// types it `superseded` for the page: the attempt the caller
    /// still believes in is gone, and that is a disposition rather
    /// than an error.
    fn require_live(&self, attempt: Attempt) -> Result<(), LeafError> {
        if self.live(attempt) {
            Ok(())
        } else {
            Err(LeafError::Session(format!(
                "{NO_LIVE_ATTEMPT_PREFIX} {:#x}",
                attempt.peer
            )))
        }
    }

    /// As [`Inner::require_live`], and the attempt must not have
    /// ended either.
    fn require_active(&self, attempt: Attempt) -> Result<(), LeafError> {
        if self.active(attempt) {
            Ok(())
        } else {
            Err(LeafError::Session(format!(
                "{NO_LIVE_ATTEMPT_PREFIX} {:#x}",
                attempt.peer
            )))
        }
    }

    /// Record the connection `attempt` gathers on.
    fn adopt_connection(&mut self, attempt: Attempt) {
        let live = self.transport.peer_connection(attempt.peer);
        if let Some(dialog) = self
            .peers
            .get_mut(&attempt.peer)
            .filter(|dialog| dialog.dialog == attempt.dialog)
        {
            dialog.connection = live;
        }
    }

    /// Take what `attempt` held for want of a remote description,
    /// now that it has one.
    fn promote_deferred(&mut self, attempt: Attempt) -> Vec<Vec<u8>> {
        match self
            .peers
            .get_mut(&attempt.peer)
            .filter(|dialog| dialog.dialog == attempt.dialog)
        {
            Some(dialog) => {
                dialog.remote_ready = true;
                dialog.deferred.drain(..).collect()
            }
            None => Vec::new(),
        }
    }

    /// Hold `payloads` under `attempt` until its remote description
    /// is usable.
    fn defer_candidates(&mut self, attempt: Attempt, payloads: Vec<Vec<u8>>) {
        let Some(dialog) = self
            .peers
            .get_mut(&attempt.peer)
            .filter(|dialog| dialog.dialog == attempt.dialog && dialog.terminal.is_none())
        else {
            return;
        };
        let mut dropped = 0usize;
        for payload in payloads {
            if dialog.deferred.len() >= HELD_CANDIDATES {
                dropped += 1;
                continue;
            }
            dialog.deferred.push_back(payload);
        }
        if dropped > 0 {
            web_sys::console::warn_1(
                &format!(
                    "net-mesh-leaf: {:#x}: {dropped} trickled candidate(s) dropped — a dialog \
                     holds at most {HELD_CANDIDATES} while it has no usable remote description",
                    attempt.peer
                )
                .into(),
            );
        }
    }

    /// Claim the pending Noise handshake with `peer` for one routed
    /// establishment, and answer with its number.
    fn claim_routed_handshake(&mut self, peer: NodeId) -> u64 {
        self.next_routed = self.next_routed.wrapping_add(1);
        let routed = self.next_routed;
        self.handshakes.insert(peer, HandshakeOwner::Routed(routed));
        routed
    }

    /// Does routed establishment `routed` still own `peer`'s pending
    /// handshake?
    fn owns_routed_handshake(&self, peer: NodeId, routed: u64) -> bool {
        self.handshakes.get(&peer) == Some(&HandshakeOwner::Routed(routed))
    }

    /// Revoke routed establishment `routed`'s ability to install.
    fn revoke_routed_handshake(&mut self, peer: NodeId, routed: u64) {
        if self.owns_routed_handshake(peer, routed) {
            self.handshakes.remove(&peer);
            // The node's pending initiator handshake goes with the
            // claim that owned it — the same pairing `run_handshake`
            // makes and [`Inner::settle`] releases — so a superseded
            // routed call cannot leave `is_handshaking` stuck and
            // refuse the peer's every later handshake.
            self.node.release_handshake(peer);
        }
    }

    /// May the pending handshake with `peer` still install a
    /// session?
    ///
    /// Only while the operation that began it still owns it: a live
    /// routed establishment, or an attempt that is live and has not
    /// made its terminal transition.
    fn handshake_may_install(&self, peer: NodeId) -> bool {
        match self.handshakes.get(&peer) {
            None => false,
            Some(HandshakeOwner::Routed(_)) => true,
            Some(HandshakeOwner::Direct(attempt)) => self.active(*attempt),
        }
    }

    /// Take `attempt` through its ONE terminal transition: count the
    /// term, retire what it owns, and record the state a reading
    /// reports for it.
    ///
    /// Terminal means terminal. This used to flip a counter flag and
    /// nothing else: the attempt's DataChannel stayed open, its
    /// pending Noise handshake stayed installable, and a page polling
    /// it read `open` with no session for as long as it cared to ask.
    ///
    /// `IceTerm::Direct` is the one term that retires nothing — it IS
    /// the installation, and closing its channel would close the
    /// session's own transport. Every other term ends the direct
    /// path, so the channel is closed (its retained packets accounted
    /// for by `RtcLeafTransport::close`) and this attempt's Noise
    /// ownership is revoked, while the routed session — a supported
    /// disposition rather than a failure (§9 step 6) — is left
    /// exactly where it is.
    ///
    /// A term for any dialog but the live one, or a second term for
    /// one attempt, is refused: either breaks the partition
    /// `direct + relayed + failed + udp_blocked == attempted` that
    /// the conformance matrix asserts on every row.
    /// Returns whether the term applied: a term for a stale dialog
    /// or a second term for one attempt is refused, and the caller
    /// that would tear something down on the strength of it needs to
    /// know.
    fn settle(&mut self, attempt: Attempt, term: IceTerm, state: &'static str) -> bool {
        match self.peers.get_mut(&attempt.peer) {
            Some(dialog) if dialog.dialog == attempt.dialog && dialog.terminal.is_none() => {
                dialog.terminal = Some((term, state));
            }
            _ => return false,
        }
        self.count(term);
        if self.handshakes.get(&attempt.peer) == Some(&HandshakeOwner::Direct(attempt)) {
            self.handshakes.remove(&attempt.peer);
            // …and the node's own pending handshake with it. The
            // driver's retirement used to revoke only its own
            // ownership and leave `LeafNode`'s entry behind — still
            // installable by a late message 2, and still blocking
            // every later handshake with the peer (`is_handshaking`
            // is keyed by peer alone). Released exactly with the
            // owner, never for a pending some other in-flight
            // operation holds (a concurrent routed establishment
            // names its own owner and retires through
            // [`Inner::revoke_routed_handshake`]).
            self.node.release_handshake(attempt.peer);
        }
        // The inbound establishment this attempt admitted is retired
        // with it, here — in the same borrow that took the terminal
        // term, because a `pump` between the two is a gap in which a
        // relayed proof still lands. `retire_provisional` DESTROYS
        // the unproven attempt: it drops the `LeafSession` holding
        // this establishment's only copy of its keys, so afterwards a
        // proof for it cannot be opened, let alone promoted.
        //
        // **And the session it was replacing goes with it.** A direct
        // message 1 is §9 step 4 beginning: the direct session
        // displaces the routed one ("what step 4 replaces"), and its
        // admission is what makes the pair's session table entry this
        // establishment's to replace or remove. An attempt that dies
        // unproven therefore completes the displacement in the
        // destructive direction: the routed session is gone with the
        // only establishment that was replacing it, and a queued
        // proof installs nothing — the retired establishment's keys
        // are already destroyed and the session table is empty
        // (`a_promotion_whose_attempt_was_superseded_is_credited_to_
        // nobody` reads exactly this off `has_session`). A proven
        // session for the peer is untouched by the PROVISIONAL
        // retirement above, and a `Direct` term is the promotion, not
        // a retirement: `pump` takes the attribution before it
        // settles `Direct`, so this branch never sees a promotion.
        if self.admissions.get(&attempt.peer) == Some(&attempt) {
            self.admissions.remove(&attempt.peer);
            self.displaced_relays.remove(&attempt.peer);
            self.node
                .drop_session(attempt.peer, "the establishment's attempt was retired");
        }
        if term != IceTerm::Direct {
            self.node.retire_provisional(attempt.peer);
            self.transport.close(attempt.peer);
            // Terminal for the re-attempt owner too: the episode is a
            // coalescing window around ONE attempt, and one left open
            // here absorbs the first trigger of a genuinely new
            // attempt against the same peer. `forget` drops the
            // ownership and the episode together, which is what makes
            // it the terminal verb and `note_installed_role` the
            // ownership-only one.
            self.retry.forget(attempt.peer);
        }
        true
    }

    /// Count the BOOTSTRAP attempt's terminal term, at most once.
    ///
    /// It has no [`PeerDialog`] — it is `connect`'s own attempt — so
    /// it is gated on its own flag rather than on a dialog.
    fn settle_bootstrap(&mut self, term: IceTerm) {
        if self.bootstrap_settled {
            return;
        }
        self.bootstrap_settled = true;
        self.count(term);
    }

    /// Move the one counter this term names.
    fn count(&self, term: IceTerm) {
        let counters = self.node.counters();
        match term {
            IceTerm::Direct => counters.ice_direct(),
            IceTerm::Relayed => counters.ice_relayed(),
            IceTerm::Failed => counters.ice_failed(),
            IceTerm::UdpBlocked => counters.udp_blocked(),
        }
    }

    /// Retire everything this node still owns on behalf of an
    /// attempt, exactly once each.
    ///
    /// `close` and `retire` both end the ticker, and the ticker is
    /// what would have settled a pending attempt — so an attempt left
    /// here is an attempt the §10 partition never reconciles, a
    /// channel nobody closes, a pending handshake that can still
    /// install, and a held offer nobody will ever answer. The window
    /// listeners go too: the `online` closure files into a queue
    /// whose only consumer is the ticker that just stopped.
    fn retire_attempts(&mut self) {
        let live: Vec<Attempt> = self
            .peers
            .iter()
            .map(|(peer, dialog)| Attempt {
                peer: *peer,
                dialog: dialog.dialog,
            })
            .collect();
        for attempt in live {
            self.settle(attempt, IceTerm::Failed, "failed");
        }
        self.settle_bootstrap(IceTerm::Failed);
        // Every unproven establishment this node admitted, retired
        // rather than merely forgotten: clearing the map would drop
        // the ATTRIBUTION and leave the keys in the node, and the
        // point of a close is that nothing installs afterwards. The
        // settles above already retired each peer that still had a
        // dialog; this covers an admission whose dialog was removed
        // ahead of it.
        for peer in self.admissions.keys().copied().collect::<Vec<_>>() {
            self.node.retire_provisional(peer);
        }
        self.peers.clear();
        self.offers.clear();
        self.handshakes.clear();
        self.admissions.clear();
        self.displaced_relays.clear();
        self.restored_routed.clear();
        self.loss_reports.clear();
        self.channel_installations.clear();
        self.retry.forget_all();
        self.unregister_retry_listeners();
    }

    /// Detach the window listeners this node installed.
    ///
    /// A `Closure` that is merely kept alive stays ATTACHED: the
    /// `online` listener outlived its consumer and went on appending
    /// to the trigger queue for as long as the page held the node.
    fn unregister_retry_listeners(&mut self) {
        let window = web_sys::window();
        for (event, listener) in self.retry_listeners.drain(..) {
            if let Some(window) = &window {
                let _ = window
                    .remove_event_listener_with_callback(event, listener.as_ref().unchecked_ref());
            }
        }
    }
}

/// Hand every collected event to the listeners, holding no borrow
/// while one runs.
///
/// The whole point of the outbox. A listener is application code and
/// is documented to be able to call back in — `stream.send` from
/// `onMessage` is the shape the TypeScript surface advertises — so
/// the borrow has to be released *between* collecting an event and
/// delivering it, not merely dropped afterwards. Each turn of the
/// loop takes the outbox and the listener list under a short borrow
/// and then lets go, so a callback's own send is admitted, pumps,
/// and leaves its events for the next turn.
fn dispatch_events(inner: &Rc<RefCell<Inner>>) {
    loop {
        let (events, listeners) = {
            // A pump that is already running owns this cell, and its
            // own dispatch will deliver what we would have.
            let Ok(mut guard) = inner.try_borrow_mut() else {
                return;
            };
            if guard.dispatching {
                return;
            }
            if guard.outbox.is_empty() {
                return;
            }
            guard.dispatching = true;
            // The callbacks only: a snapshot is what makes a
            // listener free to cancel its own subscription (or
            // close its stream) from inside the call without
            // mutating the list being walked. This turn still
            // delivers to it; the next one does not.
            (
                core::mem::take(&mut guard.outbox),
                guard
                    .listeners
                    .iter()
                    .map(|s| (s.callback.clone(), s.stream))
                    .collect::<Vec<_>>(),
            )
        };
        for (json, key) in events {
            // Built once, and only when some registration takes it:
            // a stream's data no other stream wants never crosses.
            let mut value: Option<JsValue> = None;
            for (listener, stream) in &listeners {
                if stream.is_some() && *stream != key {
                    continue;
                }
                let value = value.get_or_insert_with(|| JsValue::from_str(&json));
                let _ = listener.call1(&JsValue::NULL, value);
            }
        }
        // Cleared after delivery, so a callback's re-entrant dispatch
        // during the loop above was the one this guard shut out.
        if let Ok(mut guard) = inner.try_borrow_mut() {
            guard.dispatching = false;
        } else {
            return;
        }
    }
}

/// Run `work` under the node's borrow, then deliver whatever it
/// produced with no borrow held.
///
/// Every entry point that pumps goes through here, which is what
/// makes the no-borrow-during-a-callback rule a property of the
/// module rather than a discipline each method has to remember.
fn with_node<T>(inner: &Rc<RefCell<Inner>>, work: impl FnOnce(&mut Inner) -> T) -> T {
    let outcome = work(&mut inner.borrow_mut());
    dispatch_events(inner);
    outcome
}

/// A browser node.
#[wasm_bindgen]
pub struct LeafNode {
    inner: Rc<RefCell<Inner>>,
}

#[wasm_bindgen]
impl LeafNode {
    /// Bootstrap against an anchor and return a connected node.
    ///
    /// `opts`: `{ credentialB64, bootstrapUrl?, origin, iceServers? }`.
    /// `bootstrapUrl` overrides the credential's when present;
    /// everything else Layer 0 needs — the pinned anchor key, the
    /// PSK, the listener URL — comes from the credential itself.
    ///
    /// `iceServers` is optional and **defaults to the anchor's
    /// separately announced STUN endpoint** (the `stun_addr` field
    /// of `GET /rtc/anchor`), so the advertised configuration works
    /// without the page choosing a STUN service. An anchor that
    /// announced none leaves the connection with no ICE servers.
    ///
    /// A supplied `iceServers` is honoured verbatim, with one
    /// refusal: an entry naming this connection's peer RTC endpoint
    /// as its STUN server is
    /// [`LeafError::IceServerConflictsWithPeer`], returned before
    /// any ICE work. Detection is endpoint equality only; see
    /// [`crate::bootstrap::check_ice_servers_against_peer`].
    pub async fn connect(opts: JsValue) -> Result<LeafNode, JsError> {
        let credential_str = require_string(&opts, "credentialB64")?;
        let credential = Credential::decode(&credential_str).map_err(js)?;
        credential.validate_at(clock::now_unix_secs()).map_err(js)?;
        let bootstrap_url = optional_string(&opts, "bootstrapUrl")
            .unwrap_or_else(|| credential.bootstrap_url.clone());
        let caller_ice_servers = parse_ice_servers(&opts)?;
        let (identity, org_keypair) = identity_from(&opts)?;
        let node_id = identity.node_id();

        // Layer 0 step 1 lives inside `attach`: the live anchor info
        // is fetched and COMPARED against the key the credential
        // pins, and a mismatch is refused there — before an offer
        // exists and before any handshake is attempted. That
        // ordering is the whole MITM witness, which is why it is a
        // constructor rather than a step a later edit could move.
        let control = AnchorControlPlane::attach(bootstrap_url, credential.clone(), node_id)
            .await
            .map_err(js)?;
        let anchor = control.anchor_node();
        let anchor_rtc_addr = control.anchor_rtc_addr();

        // Stage 6, the safeguard. A STUN entry that names this
        // connection's own ICE peer gathers no server-reflexive
        // candidate, so configuring it buys an ICE deadline instead
        // of a reason. Refused **here**: after the anchor document
        // that names the peer, and before the offer that would start
        // ICE. Never silently stripped — stripping would turn an
        // explicit NAT-traversal configuration into a
        // host-candidate-only attempt while appearing to have
        // accepted the caller's settings.
        //
        // Connection-specific by construction: the comparison is
        // against *this* connection's peer, so an anchor remains a
        // legitimate STUN server for a browser ↔ browser connection
        // it is not a party to ([`Inner::ice_servers_for`] applies
        // the same check per peer on every later connection).
        let ice_servers = match caller_ice_servers {
            Some(servers) => servers,
            // The working configuration Net supplies, so an
            // integrator does not have to discover which external
            // STUN service avoids its own anchor: the anchor's
            // separately announced endpoint. An anchor that
            // announced none leaves this empty, which is exactly
            // the pre-Stage-6 behaviour, and an explicit empty array
            // stays empty.
            // One entry per announced STUN endpoint: a dual-stack
            // anchor announces one per family, and a browser that
            // cannot enumerate interfaces needs the one of its own.
            None => {
                let urls = crate::bootstrap::default_stun_urls(&control.anchor_stun_addrs());
                if urls.is_empty() {
                    Vec::new()
                } else {
                    vec![IceServer {
                        urls,
                        username: None,
                        credential: None,
                    }]
                }
            }
        };
        // **The EFFECTIVE list, not the caller's half of it.** The
        // check used to run inside the `Some` arm only, so the
        // synthesized default — the anchor's own announced STUN
        // endpoint — bypassed it entirely: an anchor whose announced
        // STUN endpoint IS its RTC endpoint configured this
        // connection to ask its own ICE peer for a reflexive
        // candidate, which is the deliberate misconfiguration
        // fail-fast validation exists to catch. Same check, same
        // equality, now over the list actually handed to the browser.
        // **Every** endpoint the anchor published: a dual-stack anchor
        // has one per family, and a STUN entry naming the IPv6 one
        // eats that family's checks as surely as one naming the IPv4.
        crate::bootstrap::check_ice_servers_against_peers(
            ice_servers
                .iter()
                .flat_map(|server| server.urls.iter().map(String::as_str)),
            &control.anchor_rtc_addrs(),
        )
        .map_err(js)?;

        let seed = u64::from_le_bytes(
            random32().map_err(js)?[..8]
                .try_into()
                .map_err(|_| JsError::new("seed"))?,
        );
        let mut node = crate::node::LeafNode::new(identity, seed);
        node.set_peer_rtc_addr(anchor, anchor_rtc_addr);
        node.set_peer_rtc_addrs(anchor, control.anchor_rtc_addrs());

        // The inbound queue in its own cell, shared with the sink
        // below: see [`Inner::inbox`].
        let inbox = Rc::new(RefCell::new(VecDeque::new()));

        let inner = Rc::new(RefCell::new(Inner {
            node,
            org_keypair,
            serve_queue: Rc::new(RefCell::new(VecDeque::new())),
            activity: Rc::default(),
            transport: RtcLeafTransport::new(Rc::new(|_, _| {})),
            anchor,
            control,
            dialog: 0,
            invite: credential.invite.clone(),
            psk: credential.psk,
            ice_servers: ice_servers.clone(),
            offers: HashMap::new(),
            peers: HashMap::new(),
            handshakes: HashMap::new(),
            admissions: HashMap::new(),
            displaced_relays: HashMap::new(),
            restored_routed: HashMap::new(),
            loss_reports: crate::retry::LossReports::default(),
            channel_installations: HashMap::new(),
            next_routed: 0,
            anchor_candidates: VecDeque::new(),
            bootstrap_settled: false,
            inbox: Rc::clone(&inbox),
            outbox: Vec::new(),
            dispatching: false,
            listeners: Vec::new(),
            next_listener_id: 1,
            closed: false,
            // One window for the episode and for the re-attempt it
            // starts: the same number a peer attempt's own ICE
            // deadline is, because "until this attempt is over" is
            // what an episode lasts.
            retry: crate::retry::RetryPolicy::new(PEER_ICE_DEADLINE_MS),
            retry_listeners: Vec::new(),
            retry_triggers: Rc::new(RefCell::new(VecDeque::new())),
            retry_last: None,
        }));

        // The inbound sink queues **and delivers**. A `Weak` so the
        // closure cannot keep a closed node alive; a `try_borrow_mut`
        // so a datagram that arrives while the pump already holds
        // the node is left for the pump that is running.
        //
        // **Delivery cannot wait for the tick.** Queueing alone put
        // up to `TICK_MS` between a packet arriving and the
        // acknowledgement it owes going out, and a native sender's
        // initial RTO is `ReliableStream::DEFAULT_RTO` — 50 ms, the
        // same order. Every reply then timed out before its ack
        // could physically arrive: the sender took each spurious
        // timeout as congestion, collapsed its window to the least,
        // burned `DEFAULT_MAX_RETRIES` on packets the leaf already
        // held, and stalled the stream. Measured round trip was
        // ~62 ms against a 50 ms RTO. Arrival is the only moment at
        // which the leaf can answer in time.
        let weak: Weak<RefCell<Inner>> = Rc::downgrade(&inner);
        let sink: crate::rtc::InboundSink = Rc::new(move |peer, bytes| {
            let Some(inner) = weak.upgrade() else {
                return;
            };
            // **Queued first — outside the borrowed cell — then
            // delivered.** The queue's own cell is what makes the
            // promise behind this closure true: a datagram that
            // arrives while the pump already holds the node is left
            // for the pump that is running. Returning on a borrow
            // conflict, as this did, discarded an authenticated
            // packet instead of deferring it — a Noise message 2, an
            // ack, lost with no counter and no retransmit below this
            // layer, and per the RTO arithmetic above one lost ack
            // collapses the sender's window and stalls the stream.
            inbox.borrow_mut().push_back((peer, bytes));
            if let Ok(mut guard) = inner.try_borrow_mut() {
                guard.deliver();
                guard.activity.notify();
            }
            // Outside the borrow, deliberately: a `stream_data`
            // listener is where an application answers, and the
            // answer is a synchronous `send` back into this same
            // cell.
            dispatch_events(&inner);
        });
        inner.borrow_mut().transport = RtcLeafTransport::new(sink);

        // Layer 0 step 2: the offer, through the boundary. Both
        // handles are cloned out of the `RefCell` first: holding a
        // borrow across an await would deadlock against the pump on
        // the next tick.
        let (transport, control) = {
            let guard = inner.borrow();
            (guard.transport.clone(), guard.control.clone())
        };
        // The cancellation owner, armed **before the first
        // resource-bearing suspension**. Every branch below that
        // *returns* cleans up after itself; this covers the branch
        // that returns nothing because the future stopped existing.
        // See [`ConnectGuard`].
        let attempt = ConnectGuard::new(&inner, &transport, &control);
        let offer = transport
            .create_offer(anchor, &ice_servers)
            .await
            .map_err(js)?;
        let accepted = control.offer(offer).await.map_err(js)?;
        // Recorded **before** the next await, not after
        // `accept_answer`: from the anchor's answer onwards there is
        // an accepted attempt registered for this node id, and a
        // dialog id living only in a local is a dialog nobody can
        // hand back if the page walks away during
        // `setRemoteDescription`.
        {
            let mut guard = inner.borrow_mut();
            guard.dialog = accepted.dialog;
            // §10 `ice_attempted`, at the point the dialog becomes a
            // thing this leaf owns. Not at the API entry: an offer
            // that never got created is not an attempt, and the
            // denominator of `ice_direct / ice_attempted` has to
            // mean "direct-path attempts" for the ratio to be
            // readable.
            guard.node.counters().ice_attempted();
        }
        attempt.accepted(accepted.dialog);
        transport
            .accept_answer(anchor, &accepted.answer)
            .await
            .map_err(js)?;

        // From here on the anchor has an ACCEPTED ATTEMPT registered
        // for this node id, so every failure below must hand it back:
        // an attempt the page walks away from holds an ICE agent and
        // a signalling reservation on the anchor until its own
        // deadline. A page is told to decide after a typed failure,
        // and deciding to try again must not be charged for the
        // attempt that failed.
        let brought_up = async {
            // Layer 0 step 3: wait for the channel, trickling both
            // ways through the boundary.
            wait_for_channel(&inner, anchor).await?;

            // Layer 1: the NKpsk0 handshake. `accepted.peer_static`
            // is the CREDENTIAL's key — the control plane returns
            // what authenticated the attempt, and `attach` already
            // refused a live key that differed from it. This is the
            // whole MITM property.
            let msg1 = {
                let mut guard = inner.borrow_mut();
                let slot = guard.transport.next_slot();
                let packet = guard
                    .node
                    .begin_handshake(anchor, &credential.psk, &accepted.peer_static, slot)
                    .map_err(js)?;
                guard.transport.send(anchor, packet.clone()).map_err(js)?;
                packet
            };
            debug_assert!(!msg1.is_empty());
            wait_for_session(&inner, anchor).await?;
            Ok::<(), JsError>(())
        }
        .await;
        if let Err(failure) = brought_up {
            // The waits settle their own precise term (a deadline
            // with evidence, a deadline without it, a dialog the
            // anchor ended); this is the backstop for every other
            // way the block above can fail, and `settle` counts at
            // most once per attempt so it cannot double up.
            inner.borrow_mut().settle_bootstrap(IceTerm::Failed);
            abandon_attempt(&inner).await;
            attempt.disarm();
            return Err(failure);
        }
        {
            let mut guard = inner.borrow_mut();
            guard.settle_bootstrap(IceTerm::Direct);
            // From here on the loss of this channel is the loss of the
            // anchor's session, and the page is told.
            guard.note_channel_installation(anchor);
        }

        // Layer 2: enrollment, over the session just installed.
        // §12 admits a browser's session as **provisional** and
        // refuses calls, publishes and subscribes above the
        // transport until the anchor has admitted this leaf, so a
        // connect that skipped this returns a node whose every
        // operation dies on its deadline.
        //
        // The ticker starts first, deliberately: the enrollment
        // request only reaches the wire when something pumps, and
        // the reply only arrives when something drains.
        start_ticker(Rc::downgrade(&inner));
        let node = LeafNode { inner };
        if let Err(failure) = node.enroll().await {
            // Same rule one layer up: the session and the attempt
            // both go back, so the anchor is not left holding either.
            node.close();
            attempt.disarm();
            return Err(failure);
        }
        attempt.disarm();
        Ok(node)
    }

    /// This node's id, as 16 lowercase hex digits.
    pub fn node_id_hex(&self) -> String {
        format!("{:016x}", self.inner.borrow().node.node_id())
    }

    /// The anchor's node id, as 16 lowercase hex digits.
    pub fn anchor_id_hex(&self) -> String {
        format!("{:016x}", self.inner.borrow().anchor)
    }

    /// This node's **origin hash**, as 16 lowercase hex digits.
    ///
    /// Not the node id, and not interchangeable with it: the origin
    /// hash is derived from the entity key and is what rides every
    /// packet header this node seals, what names its nRPC reply
    /// channels (`<service>.replies.<origin>`), and what a receiver
    /// compares an event's `EventMeta.origin_hash` against — a
    /// direct peer whose packet origin and payload origin disagree
    /// has its frame dropped before admission, so anything that
    /// builds an event payload for this node to send MUST name this
    /// value.
    pub fn origin_hash_hex(&self) -> String {
        format!("{:016x}", self.inner.borrow().node.origin_hash())
    }

    /// Every counter, as JSON. u64s are decimal strings.
    pub fn counters_json(&self) -> String {
        self.inner.borrow().node.counters().to_json()
    }

    /// `RtcStats` on the leaf — plan §10's telemetry surface, in the
    /// field names the NATIVE `RtcStats` uses.
    ///
    /// Page-facing as `node.rtcStats()` through
    /// `@net-mesh/browser`. `u64`s are decimal strings, the rule
    /// [`Self::counters_json`] follows.
    ///
    /// Two halves, one reading: the transport's own ledger
    /// (admission, writes, the buffered-amount high water) and the
    /// ICE attempt ledger the conformance matrix asserts on. Plus
    /// `not_applicable`, which names the 24 native fields a leaf has
    /// no meaning for **and says why** — see
    /// [`crate::counters::LeafCounters::rtc_stats_json`] for the
    /// reason that is a list of reasons rather than a wall of
    /// zeros.
    pub fn rtc_stats_json(&self) -> String {
        let guard = self.inner.borrow();
        let link = guard.transport.link_snapshot();
        guard.node.counters().rtc_stats_json(&link)
    }

    /// Arm the network-change re-attempt trigger.
    ///
    /// Installs the window's `online` listener; the ICE
    /// `disconnected` → `failed` watcher is already on every peer
    /// connection this transport owns. From here, either
    /// observation files a trigger and
    /// [`crate::retry::RetryPolicy`] decides — once per network
    /// change, per peer.
    ///
    /// # Why a page has to ask
    ///
    /// Re-dialling is policy, and policy is the application's. A
    /// library that re-offered on its own would take that decision
    /// away from a page that has a reason not to: one that is
    /// deliberately holding a pair on the routed path, one tearing
    /// down, one whose user is on a metered link. §9 step 6 makes
    /// the routed session a supported disposition rather than a
    /// degraded one, so "the pair is relayed" is not a fault this
    /// leaf may assume it should fix.
    ///
    /// **Idempotent.** A second call adds no second listener,
    /// because two listeners for one `online` event are two triggers
    /// for one network change — and while the owner would coalesce
    /// them, a page that armed twice should not be relying on that.
    ///
    /// Only pairs this leaf took direct **as the offerer** are
    /// re-attempted: §9 step 4 gives the offerer the initiating
    /// role, and both sides re-offering one network change is two
    /// attempts per pair plus a supersession race.
    pub fn arm_network_retry(&self) -> Result<(), JsError> {
        let mut guard = self.inner.borrow_mut();
        guard.admit().map_err(js)?;
        // **The owner is what gets armed, not a second flag.** A flag
        // beside the policy is a flag that can disagree with it, and
        // the disagreement is the defect: the public report said
        // unarmed while the owner went on starting attempts. `arm`
        // answers whether THIS call armed it, which is also the
        // idempotence — a second call installs no second listener.
        if !guard.retry.arm() {
            return Ok(());
        }
        let window = web_sys::window()
            .ok_or_else(|| JsError::new("no window: the network-change trigger needs one"))?;
        let triggers = Rc::clone(&guard.retry_triggers);
        // Filed, never acted on here. This runs inside a JS event
        // callback and the owner lives behind the `RefCell` the pump
        // may hold; the ticker drains.
        let online = Closure::wrap(Box::new(move |_event: JsValue| {
            triggers
                .borrow_mut()
                .push_back((crate::retry::TriggerSource::Online, None));
        }) as Box<dyn FnMut(JsValue)>);
        window
            .add_event_listener_with_callback("online", online.as_ref().unchecked_ref())
            .map_err(|e| JsError::new(&format!("online listener: {e:?}")))?;
        // The event name is kept beside the closure: a `Closure`
        // that is merely alive is still ATTACHED, and `close`
        // detaches it ([`Inner::unregister_retry_listeners`]).
        guard.retry_listeners.push(("online", online));

        Ok(())
    }

    /// The re-attempt owner's ledger, as JSON.
    ///
    /// `{"armed":<bool>,"online":"<n>","iceFailed":"<n>",
    /// "channelClosed":"<n>","triggers":"<n>","started":"<n>","coalesced":"<n>",
    /// "notEligible":"<n>","openEpisodes":<n>,"owned":<n>,
    /// "last":"<disposition>"|null}`.
    ///
    /// `started` is the number the witness asserts: one network
    /// change, one re-attempt, however many observations of it
    /// arrived. `triggers` is how many arrived, and `coalesced` is
    /// the difference the owner absorbed — reported rather than
    /// hidden, because "the trigger never fired" and "it fired and
    /// was absorbed" are different facts and only one of them is a
    /// defect.
    ///
    /// `owned` is how many pairs this leaf took direct as the
    /// offerer, i.e. the set a network change is evaluated against.
    pub fn retry_report(&self) -> String {
        let guard = self.inner.borrow();
        let ledger = guard.retry.ledger();
        let now = clock::now();
        let last = guard
            .retry_last
            .map_or_else(|| "null".to_string(), json_string);
        format!(
            "{{\"armed\":{},\"online\":\"{}\",\"iceFailed\":\"{}\",\"channelClosed\":\"{}\",\
             \"triggers\":\"{}\",\"started\":\"{}\",\"coalesced\":\"{}\",\"notEligible\":\"{}\",\
             \"discardedUnarmed\":\"{}\",\"openEpisodes\":{},\"owned\":{},\"last\":{last}}}",
            guard.retry.is_armed(),
            ledger.online,
            ledger.ice_failed,
            ledger.channel_closed,
            ledger.triggers(),
            ledger.started,
            ledger.coalesced,
            ledger.not_eligible,
            ledger.discarded_unarmed,
            guard.retry.open_episodes(now),
            guard.retry.owned_count(),
        )
    }

    /// Call `service` on the anchor.
    ///
    /// Resolves to the reply body, or rejects with the typed
    /// failure — `Timeout`, `SessionLost`, `Refused(status)`. Never
    /// a silent retry.
    pub async fn call(
        &self,
        service: String,
        payload: Uint8Array,
        timeout_ms: Option<f64>,
    ) -> Result<Uint8Array, JsError> {
        let receiver = with_node(&self.inner, |guard| {
            guard.admit()?;
            let peer = guard.anchor;
            let receiver = guard.node.call(
                peer,
                &service,
                &payload.to_vec(),
                #[allow(clippy::cast_sign_loss, clippy::cast_possible_truncation)]
                timeout_ms.map(|ms| ms.max(0.0) as u64),
            )?;
            guard.pump();
            Ok::<_, LeafError>(receiver)
        })
        .map_err(js)?;
        match receiver.await {
            Ok(Ok(body)) => Ok(Uint8Array::from(&body[..])),
            Ok(Err(e)) => Err(js(LeafError::Rpc(e))),
            // The sender was dropped: the call was cancelled
            // locally, which is a cancellation, not a timeout.
            Err(_) => Err(js(LeafError::Rpc(crate::error::RpcError::Malformed(
                "the call was cancelled locally".into(),
            )))),
        }
    }

    /// Subscribe to `channel` on the anchor.
    pub async fn subscribe(&self, channel: String) -> Result<(), JsError> {
        with_node(&self.inner, |guard| {
            guard.admit()?;
            let peer = guard.anchor;
            guard.node.subscribe(peer, &channel)?;
            guard.pump();
            Ok::<_, LeafError>(())
        })
        .map_err(js)
    }

    /// Release membership of `channel` on the anchor.
    ///
    /// The direct surface's release is unconditional — this node is
    /// the only consumer it knows about. The last-consumer arithmetic
    /// belongs to the session surface, where several tabs share one
    /// node and one of them stopping is not all of them stopping.
    pub async fn unsubscribe(&self, channel: String) -> Result<(), JsError> {
        with_node(&self.inner, |guard| {
            guard.admit()?;
            let peer = guard.anchor;
            guard.node.unsubscribe(peer, &channel)?;
            guard.pump();
            Ok::<_, LeafError>(())
        })
        .map_err(js)
    }

    /// Publish `payload` on `channel`.
    pub async fn publish(&self, channel: String, payload: Uint8Array) -> Result<(), JsError> {
        with_node(&self.inner, |guard| {
            guard.admit()?;
            let peer = guard.anchor;
            guard.node.publish(peer, &channel, &payload.to_vec())?;
            guard.pump();
            Ok::<_, LeafError>(())
        })
        .map_err(js)
    }

    /// Open an application stream.
    ///
    /// `opts`: `{ reliability: "reliable" | "fireAndForget",
    /// reliable?: boolean, label?, streamId?, channelHash?, peer? }`.
    /// `streamId` (a decimal or `0x`-hex **string**, because a `u64`
    /// never crosses as a JS number) and `channelHash` (a **number**
    /// in `0..=65535`) are used verbatim when present, so a stream
    /// can match a publish contract a native handler dispatches on.
    ///
    /// `peer` is **16 hex digits** — the spelling `node_id_hex()`
    /// hands out and the four §9 peer methods take — and names the
    /// node the stream addresses; absent, it is the anchor, which is
    /// what every caller before this option got and still gets. It
    /// is the page-facing half of §9: `connectPeer` installs a
    /// direct leaf ↔ leaf session and this is what puts application
    /// bytes on it. Nothing below it changes —
    /// `crate::node::LeafNode::open_stream` has always taken a peer
    /// and `route_outbound` has always decided routed vs direct, so
    /// a stream to a peer whose session is still ROUTED rides the
    /// anchor and needs no second call to start riding the
    /// DataChannel.
    ///
    /// **But the HANDLE does not survive the upgrade.** §9 step 4
    /// installs a *replacement* session, so the peer's incarnation
    /// changes, and a `StreamHandle` is fenced to the incarnation it
    /// was opened on
    /// (`LeafNode::check_handle` — the alias the
    /// native R12 fix closed): a handle opened while the pair was
    /// routed refuses with "stale stream handle … reopen the
    /// stream" once the direct session lands. The addressing is
    /// unchanged — same peer, same `streamId` if one was pinned —
    /// so reopening is one call and the far end sees the same
    /// stream; what is not true is that the old handle keeps
    /// working. A page driving a peer across the upgrade should
    /// reopen on that refusal.
    ///
    /// A peer with no session at all refuses typed from `send`,
    /// unchanged.
    ///
    /// Both are read by `stream_options`, which
    /// [`crate::leader_session::MeshSession::open_stream`] also
    /// calls: the direct and the proxied surface cannot read the
    /// same option object two ways. That surface now **carries**
    /// `peer` in its request rather than refusing it, so a follower
    /// addresses a peer exactly as this surface does.
    pub fn open_stream(&self, opts: JsValue) -> Result<LeafStream, JsError> {
        let options = stream_options(&opts)?;

        let mut guard = self.inner.borrow_mut();
        guard.admit().map_err(js)?;
        // **"Absent means the anchor", and the open is legal.** This
        // is the surface's own rule, read off the RESOLVED peer of a
        // real page-surface handle
        // (`an_unnamed_open_resolves_to_the_anchor_not_peer_zero`):
        // an open that named no peer resolves to the anchor and
        // reports it, never peer 0 — a handle that repeated the
        // request's options back would read zero and its filter would
        // match nothing while looking filled in. The open is legal
        // even where no session exists yet (a page may name its
        // streams before connecting); the handle stamps incarnation
        // zero and addresses no session's stream table, so every send
        // on it is refused typed by `check_handle` exactly as a
        // replaced handle's is. A NAMED open with no session is still
        // `LeafNode::open_stream`'s refusal, which
        // `establishment_identity` pins.
        let peer = options.peer.unwrap_or(guard.anchor);
        let handle = if options.peer.is_none() && !guard.node.has_session(peer) {
            crate::node::StreamHandle {
                peer,
                incarnation: 0,
                stream_id: options
                    .stream_id
                    .unwrap_or_else(|| crate::stream::stream_id_from_label(&options.label)),
                channel_hash: options.channel_hash.unwrap_or(0),
                reliability: options.reliability,
                lossy: options.lossy,
            }
        } else {
            guard
                .node
                .open_stream_carried(
                    peer,
                    &options.label,
                    options.reliability,
                    options.stream_id,
                    options.channel_hash,
                    options.lossy,
                )
                .map_err(js)?
        };
        Ok(LeafStream {
            inner: Rc::clone(&self.inner),
            handle,
            subscriptions: RefCell::new(Vec::new()),
        })
    }

    /// The largest payload one packet carries, as the wire defines
    /// it: `MAX_PAYLOAD_SIZE` minus the event frame's length prefix.
    ///
    /// Published because an application that must keep a message
    /// inside one packet has no other way to learn the number, and
    /// the two wrong ways are both reachable: hardcoding 8 108
    /// treats the packet cap as available data bytes and overruns by
    /// the prefix, and hardcoding any figure freezes a wire constant
    /// into application code.
    ///
    /// A **static**, not a node method: it is a property of the wire,
    /// identical for every node, so reading it must not require a
    /// connection.
    #[wasm_bindgen(js_name = maxEventBytes)]
    pub fn max_event_bytes() -> usize {
        net_wire::protocol::MAX_EVENT_SIZE
    }

    /// The ICE servers a `connect(opts)` with this options object
    /// would configure its `RTCPeerConnection` with, as JSON.
    ///
    /// Not a convenience: it is the only way for a caller — or a
    /// test — to see what the leaf made of the `RTCIceServer[]` it
    /// was handed *before* a connection attempt consumes it. Stage 5
    /// read those objects with `as_string`, so every one of them
    /// dropped and a page's STUN/TURN configuration was silently
    /// absent from the offer. Reads through exactly the parser
    /// [`Self::connect`] uses.
    ///
    /// Shape: `[{"urls":["stun:host:3478"],"username":"u",
    /// "credential":"c"}]`, `username`/`credential` present only
    /// when the entry carried them.
    ///
    /// It reports what the **caller** configured, so an options
    /// object with no `iceServers` reads `[]` here even though
    /// [`Self::connect`] will substitute the anchor's announced
    /// STUN endpoint: the substitute is not knowable without an
    /// anchor to ask, and inventing one would make this method lie
    /// about the only thing it can see.
    pub fn effective_ice_servers(opts: JsValue) -> Result<String, JsError> {
        Ok(ice_servers_json(
            &parse_ice_servers(&opts)?.unwrap_or_default(),
        ))
    }

    /// What an `open_stream(opts)` with this options object would
    /// actually ask the node for, as JSON — the same read, without
    /// the stream.
    ///
    /// Shape: `{"reliability":"reliable","label":"app",
    /// "streamId":"0000000000000009","channelHash":7,
    /// "peer":"00366d403ce19dac"}`, with `streamId` `null` when the
    /// caller did not pin one (the node allocates), `channelHash`
    /// `null` when absent, and `peer` `null` when the stream
    /// addresses the anchor.
    pub fn effective_stream_options(opts: JsValue) -> Result<String, JsError> {
        Ok(stream_options(&opts)?.to_json())
    }

    /// Build, sign and publish this leaf's announcement.
    ///
    /// `capabilities` become tags alongside the mandatory `leaf` and
    /// `transport:rtc`; `reflex_addr` and `rtc_addr` stay absent. The
    /// announcement goes out as signed capability parts, plus the
    /// whole-set `0x0C00` copy while it fits one packet (the transition
    /// release); a later call sends only what changed
    /// ([`crate::node::LeafNode::announce_capabilities`]).
    pub async fn announce(&self, capabilities: Vec<String>) -> Result<(), JsError> {
        with_node(&self.inner, |guard| {
            guard.admit()?;
            let peer = guard.anchor;
            // v1's control plane has no publish endpoint; §7's
            // reachability path is the data one — the anchor floods
            // what it receives.
            guard.node.announce_capabilities(peer, &capabilities)?;
            guard.pump();
            Ok::<_, LeafError>(())
        })
        .map_err(js)
    }

    /// Answer a capability query from the announcements this leaf
    /// verified. A JSON array of
    /// `{ node_id, entity_id, capabilities, rtc_addr, noise_pubkey, version,
    /// complete, tools, metadata }` — `complete` is `false` while an
    /// origin that announces as parts still has parts missing, and
    /// `tools` lists such an origin's tool ids.
    pub async fn query(&self, capability: String) -> Result<String, JsError> {
        Ok(self.inner.borrow().node.query(&capability))
    }

    /// Sign a `0x0D02` signalling envelope for `peer` and hand it to
    /// the control plane — no session with `peer` needed.
    ///
    /// Through the boundary, not the data path. An envelope
    /// authenticates itself, so the carrier is untrusted and can be
    /// anything.
    ///
    /// **The v1 anchor carrier refuses** (R14). `AnchorControlPlane`
    /// does not carry envelopes: the Stage 4b listener reads one
    /// trickle frame type, `candidate`, and forwards nothing to a
    /// third party, so `signal` on a node connected to a real anchor
    /// returns `LeafError::ControlPlane` naming the peer it could not
    /// reach. That is deliberate — the first cut reported the local
    /// send as a delivery the anchor discarded. The carrier that does
    /// deliver today is the anchorless `MockControlPlane`; a
    /// forwarding anchor route is Stage 6's, and the trait's shape
    /// already admits it, which is why this takes a peer id and an
    /// envelope rather than a session.
    pub async fn signal(
        &self,
        peer_hex: String,
        dialog_hex: String,
        kind: String,
        payload: Uint8Array,
    ) -> Result<(), JsError> {
        // **One spelling, and it is the one this boundary hands
        // out.** This read `parse_u64`, which is DECIMAL for a bare
        // string — so `node_id_hex()`'s own output was refused here
        // while the four §9 methods accept it, and a page that got
        // an id from one surface could not use it on the other. The
        // leader-proxied twin
        // ([`crate::leader_session::MeshSession::signal`]) read bare
        // hex of any length, so `"9"` and `"deadbeef"` named nodes
        // there that nothing else would accept. All three now parse
        // the same 16 hex digits (PeerLoop's audit, 2026-09-16).
        let peer = parse_peer_id(&peer_hex)?;
        // **The dialog is 16 hex digits, like every other dialog this
        // boundary hands out** (`peer_offer`'s answer, `peer_candidate_in`
        // and `peer_handshake_in`'s arguments). It used to be an `f64`,
        // and `dialog as u64` ROUNDED: `DialogId` is a `u64` minted
        // from the full CSPRNG range, so ~511 of every 512 minted
        // dialogs came back from `as f64 as u64` as a number that
        // named no attempt — the envelope was signed for nothing, the
        // receiver filed it against nothing, and the attempt died at
        // its ICE deadline. `channelHash` broke the same way twice
        // before this class was named.
        let dialog = parse_dialog_id(&dialog_hex)?;
        let kind = match kind.as_str() {
            "offer" => SignalKind::Offer,
            "answer" => SignalKind::Answer,
            "candidate" => SignalKind::Candidate,
            "reject" => SignalKind::Reject,
            other => return Err(JsError::new(&format!("unknown signal kind {other:?}"))),
        };
        let (control, envelope) = {
            let guard = self.inner.borrow();
            guard.admit().map_err(js)?;
            let envelope = guard.node.sign_signal(peer, dialog, kind, payload.to_vec());
            (guard.control.clone(), envelope)
        };
        control.signal(envelope).await.map_err(js)
    }

    // ───────────── browser ↔ browser, from a page (§9) ─────────────
    //
    // Four methods, and between them the page never touches an SDP
    // blob, a candidate line or a key. It names a peer; this module
    // owns everything else. That is the security property, not a
    // convenience: a surface that accepted a Noise key from the page
    // would accept ANY key, so the peer's static key comes from its
    // signature-verified announcement and from nowhere else, and the
    // domain PSK comes from the credential the page already
    // presented to `connect`.
    //
    // The carrier is plan §9 step 3: the signed `0x0D02` envelope
    // rides the A↔B session and the anchor forwards it **blind**.
    // `ControlPlane::signal` is not used and `AnchorControlPlane`
    // still refuses it (R14): a control plane carries what a leaf
    // needs *instead of* a session, and here there is one.

    /// Offer a direct connection to `peer` — §9 steps 2 and 3.
    ///
    /// Resolves to the dialog id, 16 hex digits, which is what the
    /// page correlates every later call on this attempt against.
    ///
    /// Three things happen, in this order:
    ///
    /// 1. **Discovery is required.** With no verified announcement
    ///    for `peer` this refuses before anything is allocated:
    ///    there is no key to handshake against and no authority to
    ///    verify the peer's envelopes with, and guessing either is
    ///    the failure mode this whole surface exists to prevent.
    /// 2. **The relayed session comes up** if there is not one
    ///    already (§9 step 2): NKpsk0 over the anchor's blind
    ///    forwarding, keys from the announcement. Failing here
    ///    counts nothing — no offer was created, so there is no
    ///    attempt to charge.
    /// 3. **The offer goes out** as a signed `Offer` envelope inside
    ///    that session, and `ice_attempted` moves.
    ///
    /// The deadline the attempt runs under is
    /// [`PEER_ICE_DEADLINE_MS`] from now. The re-attempt owner calls
    /// `offer_peer` directly with the episode's deadline
    /// instead, which is how a repair and the window that absorbs
    /// its duplicate triggers end up being one absolute instant
    /// rather than two that nearly agree.
    pub async fn peer_offer(&self, peer_hex: String) -> Result<String, JsError> {
        let peer = parse_peer_id(&peer_hex)?;
        let dialog = self
            .offer_peer(peer, crate::clock::Deadline::in_ms(PEER_ICE_DEADLINE_MS))
            .await?;
        Ok(format!("{dialog:016x}"))
    }

    /// The live attempt's dialog, 16 hex digits, when `peer` is
    /// **already a healthy direct pair** — session installed, no
    /// relay entry, transport open — and `null` otherwise.
    ///
    /// What makes `connectPeer` idempotent. A second offer to a
    /// healthy pair is not a no-op: its connection replaces the
    /// transport's link, which closes the working one under the other
    /// side, and the answerer never asked for a new attempt — so the
    /// pair ends up reading direct with a closed channel. A page (or a
    /// library, like netcode or a lobby) that calls `connectPeer` "to
    /// be sure" must get the pair it already has.
    pub fn peer_direct_dialog(&self, peer_hex: String) -> Result<Option<String>, JsError> {
        let peer = parse_peer_id(&peer_hex)?;
        let guard = self.inner.borrow();
        guard.admit().map_err(js)?;
        if guard.direct_interrupted(peer) {
            return Ok(None);
        }
        Ok(guard
            .attempt_of(peer)
            .map(|attempt| format!("{:016x}", attempt.dialog)))
    }

    /// [`Self::peer_offer`]'s whole body, with the attempt's
    /// absolute deadline as a parameter.
    ///
    /// Not page-facing: a page names a peer and gets the one
    /// deadline the leaf publishes. The parameter exists so the
    /// network-change re-attempt owner can drive **this** function —
    /// the production offer path, with its supersession, its
    /// counting and its ordering — under the deadline its episode
    /// already committed to, rather than a second offer path that
    /// agreed with this one on the day it was written.
    async fn offer_peer(
        &self,
        peer: NodeId,
        deadline: crate::clock::Deadline,
    ) -> Result<DialogId, JsError> {
        let (anchor, noise, psk, ice_servers) = {
            let guard = self.inner.borrow();
            guard.admit().map_err(js)?;
            if peer == guard.anchor || peer == guard.node.node_id() {
                return Err(JsError::new(
                    "peer_offer needs a peer: the anchor is `connect`'s and a leaf is not its own peer",
                ));
            }
            let noise = peer_noise_key(&guard, peer).map_err(js)?;
            // The effective list, checked against THIS peer's own
            // announced endpoint rather than against the anchor
            // connection the list was validated for (S6-07.4).
            let ice_servers = guard.ice_servers_for(peer).map_err(js)?;
            (guard.anchor, noise, guard.psk, ice_servers)
        };

        // §9 step 2.
        self.ensure_relayed_session(peer, anchor, &psk, &noise)
            .await?;

        // One dialog id per attempt, from the platform CSPRNG: both
        // sides number the exchange with it, the answerer reads it
        // off the signed envelope, and a guessable one would let a
        // third party's envelope land on somebody's live attempt.
        let dialog = u64::from_le_bytes(
            random32().map_err(js)?[..8]
                .try_into()
                .map_err(|_| JsError::new("dialog"))?,
        );
        // **This attempt, carried from here.** Every step below
        // crosses an await, and the page may supersede this dialog or
        // close the node while one is parked; a step that resumed and
        // looked the peer up again would mutate, settle or publish for
        // whatever attempt holds the peer *then*. See [`Attempt`].
        let attempt = Attempt { peer, dialog };
        // **The dialog is registered BEFORE the offer is created**,
        // and the ordering is load-bearing: `create_offer` sets the
        // local description, which is what makes the browser start
        // gathering, and a candidate that arrives before this peer
        // has a dialog has nowhere to be filed
        // ([`Inner::harvest_candidates`] drops it, correctly — a
        // candidate for an attempt that does not exist belongs to
        // nobody). The first host candidates appear within a
        // millisecond or two of `setLocalDescription`, and the
        // periodic tick harvests every 50 ms, so registering
        // afterwards threw away exactly the candidates ICE needs
        // most and left both sides gathering until their deadlines.
        with_node(&self.inner, |guard| {
            // **Re-checked here — after every await above.** This
            // registration runs after `ensure_relayed_session`'s up
            // to 5 s of suspensions, and a page that closed or
            // retired the node during them must not get a
            // `PeerDialog` registered into a closed node:
            // `retire_attempts` has already run and the ticker has
            // exited, so nothing would ever settle it, the §10
            // partition would drift by one for ever, and
            // `create_offer` below would build an orphan ICE agent
            // after `close()` already ran `transport.close_all()`.
            // `admit()` — the same fence `service_peer` opens with.
            guard.admit()?;
            // Whatever the OUTGOING attempt's connection gathered is
            // harvested first, so it is filed on the dialog it was
            // gathered for and dies with it. The transport's queue is
            // keyed by peer alone, so a line left in it here would be
            // trickled as this attempt's own address.
            guard.harvest_candidates();
            // A second offer to the same peer retires the first: one
            // live attempt per peer, and the one it replaces is
            // counted rather than forgotten.
            guard.supersede(peer);
            guard.peers.insert(
                peer,
                PeerDialog {
                    dialog,
                    role: PeerRole::Offerer,
                    inbox: VecDeque::new(),
                    local: VecDeque::new(),
                    deferred: VecDeque::new(),
                    // The offerer's remote description is the peer's
                    // answer, and it has not arrived yet.
                    remote_ready: false,
                    connection: None,
                    deadline,
                    terminal: None,
                },
            );
            guard.node.counters().ice_attempted();
            Ok::<_, LeafError>(())
        })
        .map_err(js)?;

        let transport = self.inner.borrow().transport.clone();
        let offer = match transport.create_offer(peer, &ice_servers).await {
            Ok(offer) => offer,
            Err(e) => {
                // The attempt is registered and counted, so it needs
                // a terminal term: the channel never opened and this
                // is not its deadline. Charged to THIS attempt —
                // `create_offer` parks, and a rejection that resumed
                // after a successor had taken the peer used to settle
                // the successor and charge it a term it never earned.
                with_node(&self.inner, |guard| {
                    guard.settle(attempt, IceTerm::Failed, "failed");
                });
                return Err(js(e));
            }
        };
        // The connection this attempt gathers on, now that it exists:
        // candidate provenance, so a predecessor's addresses cannot
        // be filed under a successor
        // ([`PeerDialog::connection`]).
        //
        // **Re-checked after `create_offer`'s suspensions**, and the
        // link closed on refusal: a `close()` during the park has
        // already run `transport.close_all()`, and the link
        // `create_offer` just built — a fresh `RTCPeerConnection` —
        // would otherwise gather for nobody past `close()`, which is
        // the leak `ConnectGuard::Drop` exists for on the bootstrap
        // path. A node closed here hands nothing back because
        // `retire_attempts` has already settled the registration.
        with_node(&self.inner, |guard| {
            if let Err(e) = guard.admit() {
                guard.transport.close(peer);
                return Err(e);
            }
            guard.adopt_connection(attempt);
            Ok::<_, LeafError>(())
        })
        .map_err(js)?;

        let sent = with_node(&self.inner, |guard| {
            guard.require_active(attempt)?;
            let envelope =
                guard
                    .node
                    .sign_signal(peer, dialog, SignalKind::Offer, offer.0.into_bytes());
            guard.node.send_signal_frame(peer, &envelope)?;
            guard.pump();
            Ok::<_, LeafError>(())
        });
        if let Err(e) = sent {
            with_node(&self.inner, |guard| {
                guard.settle(attempt, IceTerm::Failed, "failed");
            });
            return Err(js(e));
        }
        Ok(dialog)
    }

    /// Answer the offer `peer` sent — the other half of §9 step 3.
    ///
    /// Resolves to the dialog id the offerer minted, which the page
    /// uses exactly as `peer_offer`'s caller does.
    ///
    /// The offer applied here is the one that arrived as a
    /// **verified** envelope: signature checked against the sender's
    /// signed announcement, inside its `not_after`, and unreplayed.
    /// The page passes no SDP, which is why an offer it never
    /// received cannot be answered and an offer it did receive
    /// cannot be altered.
    ///
    /// A second offer from the same peer supersedes the first: the
    /// old dialog is counted `ice_failed` and its id stops being the
    /// live one, which is what the page's next call sees.
    pub async fn peer_accept_offer(&self, peer_hex: String) -> Result<String, JsError> {
        let peer = parse_peer_id(&peer_hex)?;
        let (offer, dialog, early, ice_servers) = with_node(&self.inner, |guard| {
            guard.admit()?;
            // The announcement is what verified the envelope, and it
            // is what this leaf will need again for every candidate
            // the peer trickles.
            let _ = peer_noise_key(guard, peer)?;
            // **Every fallible read runs BEFORE the take below.**
            // `take_pending_offer` consumes the verified offer and
            // the early candidates held under it exactly once, and
            // `ice_servers_for` can refuse (an ICE entry naming THIS
            // peer's own announced endpoint is a typed error): a
            // refusal that had already consumed them destroyed a
            // retryable answer and its host candidates — the very
            // ones `PendingOffer::early` exists to preserve — and
            // the retry was told "no verified offer … is waiting".
            let ice_servers = guard.ice_servers_for(peer)?;
            let Some(pending) = guard.offers.get(&peer) else {
                return Err(LeafError::Session(format!(
                    "no verified offer from {peer:#x} is waiting: an offer is answered from \
                     the envelope that arrived, never from the caller"
                )));
            };
            // The one fallible read that cannot come before the take,
            // because it reads the taken value — and its failure is
            // the offer's own: nothing can ever answer a non-UTF-8
            // SDP, so consuming one costs no retry that could have
            // succeeded. Checked on the stored bytes first so the
            // consumption still happens only after every read that
            // could have refused.
            if std::str::from_utf8(&pending.sdp).is_err() {
                return Err(LeafError::ControlPlane(format!(
                    "the offer {peer:#x} signed is not UTF-8 SDP"
                )));
            }
            let pending = guard.take_pending_offer(peer).ok_or_else(|| {
                LeafError::Session(format!(
                    "no verified offer from {peer:#x} is waiting: an offer is answered from \
                     the envelope that arrived, never from the caller"
                ))
            })?;
            let offer = String::from_utf8(pending.sdp).map_err(|_| {
                LeafError::ControlPlane(format!("the offer {peer:#x} signed is not UTF-8 SDP"))
            })?;
            Ok::<_, LeafError>((offer, pending.dialog, pending.early, ice_servers))
        })
        .map_err(js)?;

        // `accept_offer` below REPLACES this peer's DataChannel, so
        // the answer — which has to reach the peer for that channel
        // ever to open — must go through the relay. Set before the
        // replacement, not after: the session is the same session,
        // only its addressing changes (§9 step 4, read backwards).
        //
        // Set **after the supersession below**, though, and on purpose:
        // the supersession retires the predecessor's admitted
        // establishment, and that teardown removes the displaced
        // session's addressing with it (`LeafNode::drop_session`'s
        // relay half). This entry is the NEW attempt's — "the
        // successor is still answering over the relay" is what says
        // nothing promoted it — so it goes in once the predecessor's
        // teardown has run and cannot be swept away with it.
        let anchor = self.inner.borrow().anchor;
        debug_assert_ne!(anchor, peer);

        let attempt = Attempt { peer, dialog };
        // Registered before `accept_offer`, for the reason
        // [`Self::peer_offer`] spells out: `accept_offer` sets both
        // descriptions and the browser starts gathering, and a
        // candidate that arrives before this peer has a dialog is
        // filed nowhere.
        with_node(&self.inner, |guard| {
            // **Re-checked here**, the same fence [`Self::offer_peer`]
            // opens its registration with: the `with_node` above ends
            // in a dispatch, and a listener is free to close the node
            // before this continuation runs. A registration into a
            // closed node is an attempt the ticker (already exited)
            // will never settle, and `accept_offer` below would build
            // an orphan ICE agent after `transport.close_all()`.
            guard.admit()?;
            guard.harvest_candidates();
            guard.supersede(peer);
            guard.node.set_peer_relay(peer, anchor);
            guard.peers.insert(
                peer,
                PeerDialog {
                    dialog,
                    role: PeerRole::Answerer,
                    // The candidates this peer trickled between its
                    // offer and this answer: verified, authorized by
                    // the dialog the OFFER was signed with, and held
                    // until there is a remote description for them to
                    // be usable against ([`PendingOffer::early`]).
                    inbox: early
                        .into_iter()
                        .map(|payload| (SignalKind::Candidate, payload))
                        .collect(),
                    local: VecDeque::new(),
                    deferred: VecDeque::new(),
                    remote_ready: false,
                    connection: None,
                    deadline: crate::clock::Deadline::in_ms(PEER_ICE_DEADLINE_MS),
                    terminal: None,
                },
            );
            guard.node.counters().ice_attempted();
            Ok::<_, LeafError>(())
        })
        .map_err(js)?;

        let transport = self.inner.borrow().transport.clone();
        let answer = match transport
            .accept_offer(peer, &Sdp(offer), &ice_servers)
            .await
        {
            Ok(answer) => answer,
            Err(e) => {
                with_node(&self.inner, |guard| {
                    guard.settle(attempt, IceTerm::Failed, "failed");
                });
                return Err(js(e));
            }
        };
        // Both descriptions are set now, so two things are true of
        // this attempt that were not before: it has a connection of
        // its own (candidate provenance), and its remote description
        // is usable — which releases what was held under the offer.
        //
        // **`promote_deferred`, not a bare flag.** The candidates the
        // peer trickled between its offer and this answer are the
        // host addresses `PendingOffer::early` exists to preserve,
        // and flipping `remote_ready` without draining `deferred`
        // stranded them for ever: the answerer never runs the
        // `Answer` arm's promote, so `deferred` was write-only from
        // the moment `peer_candidate` parked the early candidates
        // there — and ICE was left with nothing to pair with.
        //
        // **Re-checked after `accept_offer`'s suspensions** for the
        // reason [`Self::offer_peer`] spells out, and the link the
        // call built is closed with the refusal so no ICE agent
        // outlives `close()`.
        let promoted = with_node(&self.inner, |guard| {
            if let Err(e) = guard.admit() {
                guard.transport.close(peer);
                return Err(e);
            }
            guard.adopt_connection(attempt);
            Ok::<_, LeafError>(guard.promote_deferred(attempt))
        })
        .map_err(js)?;

        let sent = with_node(&self.inner, |guard| {
            guard.require_active(attempt)?;
            let envelope =
                guard
                    .node
                    .sign_signal(peer, dialog, SignalKind::Answer, answer.0.into_bytes());
            // **The envelope's carrier has two homes and a floor.**
            // §9 step 3 rides the A↔B session
            // (`send_signal_frame`); a peer with no session is
            // [`crate::control_plane::ControlPlane::signal`]'s job —
            // `send_signal_frame`'s own boundary says so — which is
            // the case this call's own supersession creates: the
            // retired establishment takes the session it was
            // replacing with it, and the answer to the NEXT offer is
            // then a peer-with-no-session envelope. An envelope
            // neither carrier can take is **dropped and logged**,
            // exactly as production drops one when a channel is not
            // there: it never fails the operation it was carrying.
            match guard.node.send_signal_frame(peer, &envelope) {
                Ok(()) => {}
                Err(_) if !guard.node.has_session(peer) => {
                    // Hoisted below the borrow: the control-plane
                    // carrier is async.
                    guard.pump();
                    return Ok(Some(envelope));
                }
                Err(error) => {
                    web_sys::console::warn_1(
                        &format!("net-mesh-leaf: signalling envelope dropped: {error}").into(),
                    );
                }
            }
            guard.pump();
            Ok::<_, LeafError>(None)
        });
        let for_control = match sent {
            Ok(envelope) => envelope,
            Err(e) => {
                with_node(&self.inner, |guard| {
                    guard.settle(attempt, IceTerm::Failed, "failed");
                });
                return Err(js(e));
            }
        };
        if let Some(envelope) = for_control {
            // The borrow must not span the await: a `Ref` held across
            // a yield is re-enterable from the callbacks this future
            // polls. The handle is a cheap `Rc` clone.
            let control = self.inner.borrow().control.clone();
            if let Err(error) = control.signal(envelope).await {
                web_sys::console::warn_1(
                    &format!("net-mesh-leaf: signalling envelope dropped: {error}").into(),
                );
            }
        }
        // What was deferred goes in now — after the answer is sent,
        // so the send is never parked behind a batch of
        // `addIceCandidate` awaits, and fenced before each effect
        // exactly as [`Self::service_peer`]'s apply loop is: the
        // engine takes candidates by peer, so a superseded attempt
        // must stop handing them over or they land in the
        // successor's connection.
        for payload in promoted {
            let Some(candidate) = parse_candidate(&payload) else {
                continue;
            };
            with_node(&self.inner, |guard| guard.require_active(attempt)).map_err(js)?;
            if let Err(e) = transport.add_remote_candidate(peer, &candidate).await {
                let text = e.to_string();
                web_sys::console::warn_1(
                    &format!("net-mesh-leaf: peer candidate refused: {text}").into(),
                );
            }
        }
        Ok(format!("{dialog:016x}"))
    }

    /// Service `peer`'s attempt once, and say where it stands.
    ///
    /// This is the trickle pump the page's drive loop calls. It does
    /// four things, all of them for one attempt:
    ///
    /// - applies the peer's `Answer` if one has arrived (an offerer
    ///   only: an answerer already has the offer's description);
    /// - sends every candidate this browser has gathered for `peer`
    ///   as a signed `Candidate` envelope;
    /// - applies every candidate the peer trickled;
    /// - evaluates the attempt's ICE deadline, and settles
    ///   `udp_blocked` or `ice_relayed` when it has passed.
    ///
    /// Resolves to JSON: `{"dialog":"<16 hex>","state":"gathering"
    /// |"open"|"iceTimeout"|"udpBlocked","sent":<n>,"applied":<n>,
    /// "answered":<bool>,"remainingMs":"<decimal>"}`. `dialog` is
    /// the attempt that is CURRENTLY live for this peer, so a page
    /// whose dialog id no longer matches has been superseded — the
    /// one disposition this call cannot report for itself, because
    /// the attempt it would report about is gone.
    ///
    /// A candidate the browser rejects is not fatal to the attempt —
    /// the channel opening is what matters — but it is no longer
    /// SILENT. The engine's own error text rides back as
    /// `candidateError` (first one only, JSON-escaped) and is warned
    /// to the console. It was previously swallowed entirely: the
    /// success count rose or it did not, and nothing anywhere said
    /// why, which is the difference between "ICE is working on it"
    /// and "ICE has nothing to work with".
    pub async fn peer_candidate(&self, peer_hex: String) -> Result<String, JsError> {
        let peer = parse_peer_id(&peer_hex)?;
        // The public surface is peer-only, so the owner is resolved
        // HERE — once — and carried through every await below.
        let attempt = self.current_attempt(peer).map_err(js)?;
        self.candidate_reading_json(attempt).await
    }

    /// [`Self::peer_candidate`], for a caller that names the dialog
    /// it is driving.
    ///
    /// The proxied form. A follower's request is served by another
    /// tab after crossing a channel, so the attempt it was issued for
    /// may already have been replaced — and servicing a *replacement*
    /// under a stale request is a mutation, not a misclassification.
    /// `attempt_for` refuses first.
    pub async fn peer_candidate_in(
        &self,
        peer_hex: String,
        dialog_hex: String,
    ) -> Result<String, JsError> {
        let peer = parse_peer_id(&peer_hex)?;
        let dialog = parse_dialog_id(&dialog_hex)?;
        let attempt = self.attempt_for(peer, dialog).map_err(js)?;
        self.candidate_reading_json(attempt).await
    }

    /// Service `attempt` and render the reading a page reads.
    ///
    /// Shared by the peer-only and the dialog-named form so the two
    /// cannot drift into two JSON shapes for one reading.
    async fn candidate_reading_json(&self, attempt: Attempt) -> Result<String, JsError> {
        let r = self.service_peer(attempt).await?;
        let candidate_error = match &r.candidate_error {
            Some(text) => format!(",\"candidateError\":{}", json_string(text)),
            None => String::new(),
        };
        Ok(format!(
            "{{\"dialog\":\"{:016x}\",\"state\":\"{}\",\"sent\":{},\
             \"applied\":{},\"answered\":{},\"direct\":{},\
             \"remainingMs\":\"{}\"{}}}",
            r.dialog,
            r.state,
            r.sent,
            r.applied,
            r.answered,
            r.direct,
            r.remaining_ms,
            candidate_error
        ))
    }

    /// [`Self::peer_candidate`]'s whole body, before the JSON.
    ///
    /// Split out for the reason `offer_peer` is: the
    /// re-attempt owner drives the attempt through the SAME service
    /// step a page's drive loop calls, and a private reading is a
    /// struct rather than a string it would have to re-parse.
    async fn service_peer(&self, attempt: Attempt) -> Result<AttemptReading, JsError> {
        let peer = attempt.peer;
        let captured = with_node(&self.inner, |guard| {
            guard.admit()?;
            guard.harvest_candidates();
            let Some(dialog) = guard
                .peers
                .get_mut(&peer)
                .filter(|dialog| dialog.dialog == attempt.dialog)
            else {
                return Err(LeafError::Session(format!(
                    "{NO_LIVE_ATTEMPT_PREFIX} {peer:#x}"
                )));
            };
            // A terminal attempt is READ, never driven: its term is
            // counted, its channel is closed and its Noise ownership
            // is revoked, so there is nothing left to send, apply or
            // settle. Reporting its state is what ends a page's poll
            // promptly instead of leaving it asking an attempt that
            // had already ended.
            if let Some((_, state)) = dialog.terminal {
                return Ok(Serviced::Ended(state));
            }
            let role = dialog.role;
            let deadline = dialog.deadline;
            let remote_ready = dialog.remote_ready;
            let outgoing: Vec<IceCandidate> = dialog.local.drain(..).collect();
            let incoming: Vec<(SignalKind, Vec<u8>)> = dialog.inbox.drain(..).collect();
            Ok(Serviced::Live {
                role,
                deadline,
                remote_ready,
                outgoing,
                incoming,
                transport: guard.transport.clone(),
            })
        })
        .map_err(js)?;
        let (role, deadline, mut remote_ready, outgoing, incoming, transport) = match captured {
            Serviced::Ended(state) => {
                return Ok(AttemptReading {
                    dialog: attempt.dialog,
                    state,
                    sent: 0,
                    applied: 0,
                    answered: false,
                    direct: self.installed(peer),
                    remaining_ms: 0,
                    candidate_error: None,
                })
            }
            Serviced::Live {
                role,
                deadline,
                remote_ready,
                outgoing,
                incoming,
                transport,
            } => (role, deadline, remote_ready, outgoing, incoming, transport),
        };

        let mut sent = 0usize;
        let mut applied = 0usize;
        let mut answered = false;
        let mut candidate_error: Option<String> = None;
        let mut apply: VecDeque<Vec<u8>> = VecDeque::new();
        let mut hold: Vec<Vec<u8>> = Vec::new();
        // **Every item commits only where it is processed.** The
        // capture above drained the dialog's queues, so an error
        // return below used to drop whatever was not yet processed —
        // and a send-queue-full refusal is a documented, expected
        // error under load. The dropped remainder could include the
        // peer's verified Answer, which `file_signal` consumed
        // exactly once and nothing re-files: the attempt then had no
        // remote description and silently died at its deadline. So
        // the steps below report into `failure` instead of returning,
        // and whatever never committed is pushed back where the
        // capture drained it from.
        let mut failure: Option<JsError> = None;
        for candidate in &outgoing {
            let step = with_node(&self.inner, |guard| {
                // Nothing is signed for an attempt that stopped being
                // the live one: the envelope would carry this dialog's
                // id to a peer whose successor attempt owns the pair.
                guard.require_active(attempt)?;
                let envelope = guard.node.sign_signal(
                    peer,
                    attempt.dialog,
                    SignalKind::Candidate,
                    candidate_payload(candidate).into_bytes(),
                );
                guard.node.send_signal_frame(peer, &envelope)?;
                guard.pump();
                Ok::<_, LeafError>(())
            });
            match step {
                Ok(()) => sent += 1,
                Err(e) => {
                    failure = Some(js(e));
                    break;
                }
            }
        }

        // **Answers before candidates, whatever the arrival order.**
        //
        // The answerer's `onicecandidate` fires during
        // `setLocalDescription` — before its answer has even been
        // returned to the page, let alone signalled — so its first
        // candidates routinely reach the offerer AHEAD of the answer.
        // Applied in arrival order, the offerer then calls
        // `addIceCandidate` with no remote description: Chromium
        // throws `InvalidStateError` and the candidate is gone,
        // while Firefox queues it internally and applies it after
        // `setRemoteDescription`. That difference alone is a
        // "Firefox connects, Chromium never does" discriminator, and
        // it presents exactly as this one did — the offerer gathers
        // fine, sends checks forever, and never learns a remote
        // candidate for anything to answer on.
        //
        // The inbox is the Stage 5 dialog's, so this is a REORDER of
        // what is already held, not new state: take the answer first,
        // then the candidates, in their own arrival order.
        //
        // **And a candidate whose answer is in the NEXT poll is held,
        // not spent.** The reorder settles one drained batch and can
        // do nothing for a `Candidate` drained in poll N whose
        // `Answer` arrives in poll N+1 — the same `InvalidStateError`,
        // the same lost line. So until this attempt's remote
        // description is usable its candidates are retained under it
        // ([`PeerDialog::deferred`]) and go in, in arrival order, the
        // moment it is.
        let (answers, rest): (Vec<_>, Vec<_>) = incoming
            .into_iter()
            .partition(|(kind, _)| matches!(kind, SignalKind::Answer));
        let mut queue: VecDeque<(SignalKind, Vec<u8>)> = answers.into_iter().chain(rest).collect();
        while failure.is_none() {
            let Some((kind, payload)) = queue.pop_front() else {
                break;
            };
            match kind {
                SignalKind::Answer if role == PeerRole::Offerer => {
                    let sdp = match String::from_utf8(payload) {
                        Ok(sdp) => sdp,
                        Err(_) => {
                            // Intrinsic: no retry can make this UTF-8
                            // SDP, so this one is consumed exactly as
                            // it always was — but the rest of the
                            // batch is no longer its collateral.
                            failure = Some(JsError::new("an answer payload is not UTF-8 SDP"));
                            break;
                        }
                    };
                    // **Fenced BEFORE the effect, not after.**
                    // `rtc.rs`'s `accept_answer` resolves its
                    // connection by peer ALONE and installs the SDP,
                    // so with two Answer envelopes and a supersession
                    // interleaved at that await, the second
                    // application targeted the successor's fresh
                    // `RTCPeerConnection` and corrupted its
                    // negotiation with a predecessor's answer. The
                    // module's claim is that the dialog is "compared
                    // before any mutation", and this is where that
                    // has to happen.
                    if let Err(e) = with_node(&self.inner, |guard| guard.require_active(attempt)) {
                        queue.push_front((SignalKind::Answer, sdp.into_bytes()));
                        failure = Some(js(e));
                        break;
                    }
                    let answer = Sdp(sdp);
                    if let Err(e) = transport.accept_answer(peer, &answer).await {
                        queue.push_front((SignalKind::Answer, answer.0.into_bytes()));
                        failure = Some(js(e));
                        break;
                    }
                    answered = true;
                    remote_ready = true;
                    // The remote description exists from here, so what
                    // was held for want of one goes in — ahead of this
                    // batch's own candidates, which arrived later than
                    // it did.
                    match with_node(&self.inner, |guard| {
                        guard.require_active(attempt)?;
                        Ok::<_, LeafError>(guard.promote_deferred(attempt))
                    }) {
                        Ok(promoted) => apply.extend(promoted),
                        Err(e) => {
                            failure = Some(js(e));
                            break;
                        }
                    }
                }
                SignalKind::Candidate => {
                    if remote_ready {
                        apply.push_back(payload);
                    } else {
                        hold.push(payload);
                    }
                }
                SignalKind::Reject => {
                    let reason = String::from_utf8_lossy(&payload).to_string();
                    // The Reject belongs to the dialog it was
                    // drained from, and only that dialog is removed:
                    // the inbox crossed an await, and a predecessor's
                    // Reject used to remove whatever attempt held the
                    // peer by then.
                    //
                    // **`active`, and only on a settle that applied.**
                    // `live` compares the dialog but not `terminal`,
                    // so a Reject drained in the same batch as work
                    // that already settled the attempt tore down a
                    // successful one: `pump`'s verified-admission
                    // promotion can settle this very attempt
                    // synchronously, and the kind loop then reached
                    // the Reject with `terminal == Some(Direct)` —
                    // the settle was refused, yet the Direct-terminal
                    // record was removed anyway and the page was told
                    // its attempt was rejected while the direct
                    // session stood installed and open. A stale
                    // Reject changes nothing; the reading reports the
                    // state that actually won.
                    let settled = with_node(&self.inner, |guard| {
                        if guard.active(attempt) && guard.settle(attempt, IceTerm::Failed, "failed")
                        {
                            guard.peers.remove(&peer);
                            true
                        } else {
                            false
                        }
                    });
                    if settled {
                        return Err(js(LeafError::ControlPlane(format!(
                            "{peer:#x} rejected the attempt: {reason}"
                        ))));
                    }
                }
                // An offer on a dialog this leaf already owns, or an
                // answer to an attempt this leaf did not offer.
                // Neither is actionable and neither is invented into
                // one.
                SignalKind::Offer | SignalKind::Answer => {}
            }
        }
        while failure.is_none() {
            let Some(payload) = apply.pop_front() else {
                break;
            };
            let Some(candidate) = parse_candidate(&payload) else {
                // Unparsable — intrinsic to the payload, skipped
                // exactly as it always was.
                continue;
            };
            // The engine takes candidates by peer, so an attempt that
            // has been superseded must stop handing them over: they
            // would go into the successor's connection.
            if let Err(e) = with_node(&self.inner, |guard| guard.require_active(attempt)) {
                apply.push_front(payload);
                failure = Some(js(e));
                break;
            }
            // The engine's refusal was swallowed here: the count of
            // successes rose or it did not, and no log, counter or
            // verdict field said why. A candidate the engine refuses
            // is the difference between "ICE is working on it" and
            // "ICE has nothing to work with", so it is reported —
            // and it is consumed, because the engine's verdict on a
            // candidate line is final for that line.
            match transport.add_remote_candidate(peer, &candidate).await {
                Ok(()) => applied += 1,
                Err(e) => {
                    let text = e.to_string();
                    web_sys::console::warn_1(
                        &format!("net-mesh-leaf: peer candidate refused: {text}").into(),
                    );
                    if candidate_error.is_none() {
                        candidate_error = Some(text);
                    }
                }
            }
        }
        if let Some(error) = failure {
            // The capture's drain, undone for everything that never
            // committed: the unprocessed remainder of the incoming
            // batch (a failed item that is still recoverable included
            // — a full send queue is an expected refusal under load),
            // the candidates still to apply, the ones held for want
            // of a remote description, and the gathered locals this
            // call never signed. The peer's verified Answer is among
            // them by construction: `file_signal` consumes an
            // envelope exactly once and nothing re-files it, so a
            // dropped Answer left the attempt without a remote
            // description to die quietly at its deadline. Relative
            // order among the candidates is immaterial to
            // `addIceCandidate`; what matters is that the Answer is
            // back where the next poll's reorder hoists it first.
            with_node(&self.inner, |guard| {
                if let Some(dialog) = guard
                    .peers
                    .get_mut(&peer)
                    .filter(|dialog| dialog.dialog == attempt.dialog)
                {
                    let backlog = queue
                        .into_iter()
                        .chain(
                            hold.drain(..)
                                .chain(apply.drain(..))
                                .map(|payload| (SignalKind::Candidate, payload)),
                        )
                        .collect::<Vec<_>>();
                    for item in backlog.into_iter().rev() {
                        dialog.inbox.push_front(item);
                    }
                    for candidate in outgoing.into_iter().skip(sent).rev() {
                        dialog.local.push_front(candidate);
                    }
                }
            });
            return Err(error);
        }
        if !hold.is_empty() {
            with_node(&self.inner, |guard| guard.defer_candidates(attempt, hold));
        }

        // **One terminal transition, and it spans ICE, Noise AND
        // installation.**
        //
        // An open channel used to win over expiry unconditionally,
        // because the only question asked here was about ICE. That is
        // the wrong question: what the deadline bounds is the
        // ATTEMPT. With the peer's Noise answer withheld, an answerer
        // read `open`, `direct:false`, `remainingMs:0` for as long as
        // it cared to ask, and `acceptPeer` polled it forever.
        //
        // A channel that came up BEFORE the deadline is still not a
        // timeout, which is the part that was right.
        let installed = self.installed(peer);
        let open = transport.is_open(peer);
        let state = if installed {
            "open"
        } else if !deadline.expired_at(clock::now()) {
            if open {
                "open"
            } else {
                "gathering"
            }
        } else if with_node(&self.inner, |guard| {
            guard.admissions.get(&peer) == Some(&attempt)
        }) {
            // The offerer's message 1 arrived and its proof has not.
            // Never `settle_peer_deadline`: its settle would take the
            // destructive branch and drop the routed session the
            // offerer may still be using, and its STUN probe would
            // label an ICE path that CONNECTED a timeout.
            if open {
                // The proof can still arrive. Its window is bounded
                // ([`crate::establish::PROOF_DEADLINE_MS`]); it ends
                // in a promotion or in
                // [`Inner::retire_unproven_admissions`].
                "open"
            } else {
                // The channel the proof would ride is gone — the
                // offerer gave up and closed it — so nothing can
                // promote this admission: retire it now, the same
                // non-destructive way the proof deadline would.
                with_node(&self.inner, |guard| {
                    if guard.retire_unproven(peer, attempt) {
                        "failed"
                    } else {
                        guard
                            .peers
                            .get(&peer)
                            .filter(|dialog| dialog.dialog == attempt.dialog)
                            .and_then(|dialog| dialog.terminal)
                            .map_or("failed", |(_, state)| state)
                    }
                })
            }
        } else if open {
            // ICE connected and the session did not install inside
            // the attempt's bound. `udp_blocked` is unclaimable — a
            // DataChannel opened — and this is not an ICE timeout
            // either, so the term is the one §9 step 6 makes a
            // supported disposition (the pair keeps its routed
            // session) while the state says what actually failed.
            with_node(&self.inner, |guard| {
                guard.settle(attempt, IceTerm::Relayed, "failed");
            });
            "failed"
        } else {
            self.settle_peer_deadline(attempt).await
        };
        let remaining = deadline.remaining_ms_at(clock::now());
        // Nothing is published for an attempt that stopped being the
        // live one while this call ran: the reading would name this
        // dialog and describe the successor's connection.
        with_node(&self.inner, |guard| guard.require_live(attempt)).map_err(js)?;
        // Re-read AFTER the state machine's awaits. The reading's
        // `direct` is about the SESSION, and the session's install
        // can happen during `settle_peer_deadline`'s STUN probe —
        // publishing the pre-probe `installed` read built
        // `state: iceTimeout, direct: false` over a Direct-installed
        // attempt and told a drive loop its working pair was
        // UDP-blocked.
        let direct = self.installed(peer);
        Ok(AttemptReading {
            dialog: attempt.dialog,
            state,
            sent,
            applied,
            answered,
            direct,
            remaining_ms: remaining,
            candidate_error,
        })
    }

    /// Run the Noise handshake with `peer` over the direct
    /// DataChannel — §9 step 4.
    ///
    /// **Takes a peer id and nothing else.** A page that could
    /// supply a Noise key could supply *any* key, so the responder
    /// static this handshake authenticates comes from `peer`'s
    /// signature-verified announcement and the PSK from the
    /// credential `connect` was given. There is no parameter through
    /// which either can be substituted, which is the point.
    ///
    /// The offerer's role, per §9 step 4: the leaf that created the
    /// offer is the NKpsk0 initiator. The answerer never calls this
    /// — its half runs from the inbound packet, in
    /// `Inner::on_handshake`.
    ///
    /// On success the direct session is installed on this side and
    /// the relay entry for `peer` is gone, so the pair's traffic
    /// leaves on its own channel. The session replacement itself is
    /// the node's — `LeafNode::install_session`, the
    /// Stage 3/4a fence, unchanged and unreached from here.
    pub async fn peer_handshake(&self, peer_hex: String) -> Result<String, JsError> {
        let peer = parse_peer_id(&peer_hex)?;
        let attempt = self.current_attempt(peer).map_err(js)?;
        self.run_handshake(attempt).await?;
        Ok(format!("{:016x}", attempt.dialog))
    }

    /// [`Self::peer_handshake`], for a caller that names the dialog
    /// it is driving.
    ///
    /// The proxied form, and the one where a stale request costs most:
    /// the Noise wait is the longest await on this surface, and the
    /// session it installs must belong to the attempt that negotiated
    /// the channel. A peer-only resolution would run a superseded
    /// request's handshake on the replacement.
    pub async fn peer_handshake_in(
        &self,
        peer_hex: String,
        dialog_hex: String,
    ) -> Result<String, JsError> {
        let peer = parse_peer_id(&peer_hex)?;
        let dialog = parse_dialog_id(&dialog_hex)?;
        let attempt = self.attempt_for(peer, dialog).map_err(js)?;
        self.run_handshake(attempt).await?;
        Ok(format!("{:016x}", attempt.dialog))
    }

    /// [`Self::peer_handshake`]'s whole body. Split out so the
    /// re-attempt owner runs the production step and not a copy of
    /// it, and taking the attempt it belongs to rather than a peer:
    /// the Noise wait is the longest await on this surface, and the
    /// session it installs must be the one THIS attempt negotiated a
    /// channel for.
    async fn run_handshake(&self, attempt: Attempt) -> Result<(), JsError> {
        let peer = attempt.peer;
        let (msg1, deadline) = with_node(&self.inner, |guard| {
            guard.admit()?;
            let Some((role, deadline)) = guard
                .peers
                .get(&peer)
                .filter(|dialog| dialog.dialog == attempt.dialog && dialog.terminal.is_none())
                .map(|dialog| (dialog.role, dialog.deadline))
            else {
                return Err(LeafError::Session(format!(
                    "{NO_LIVE_ATTEMPT_PREFIX} {peer:#x}"
                )));
            };
            if role != PeerRole::Offerer {
                return Err(LeafError::Session(format!(
                    "this leaf answered {peer:#x}'s offer, so the handshake is the offerer's \
                     (§9 step 4); the responder half runs from the inbound packet"
                )));
            }
            if !guard.transport.is_open(peer) {
                return Err(LeafError::Rtc(crate::error::RtcError::ChannelClosed(
                    format!("the DataChannel to {peer:#x} is not open"),
                )));
            }
            let noise = peer_noise_key(guard, peer)?;
            let psk = guard.psk;
            let slot = guard.transport.next_slot();
            let packet = guard.node.begin_handshake(peer, &psk, &noise, slot)?;
            // **This attempt owns the pending handshake.**
            // `is_handshaking` is keyed by peer, so message 2 that
            // arrives after this attempt expired, was superseded or
            // was closed would otherwise install a session under an
            // attempt that had already ended
            // ([`HandshakeOwner`]).
            guard
                .handshakes
                .insert(peer, HandshakeOwner::Direct(attempt));
            // Direct, deliberately: the channel is open, so message
            // 1 does not go through the relay even though the
            // session it replaces still has a relay entry. Sending
            // it relayed would install the direct session over the
            // anchor, which is the thing this step exists to stop
            // doing.
            guard.transport.send(peer, packet.clone())?;
            Ok::<_, LeafError>((packet, deadline))
        })
        .map_err(js)?;
        debug_assert!(!msg1.is_empty());

        match self.wait_for_direct_session(attempt, deadline).await {
            DirectWait::Installed => Ok(()),
            DirectWait::Expired => {
                with_node(&self.inner, |guard| {
                    guard.settle(attempt, IceTerm::Failed, "failed");
                });
                Err(js(LeafError::Session(format!(
                    "{peer:#x} did not complete the Noise handshake over the direct channel \
                     inside the deadline"
                ))))
            }
            // Superseded, closed, or settled by another terminal
            // owner while the wait was parked. Typed as the
            // supersession it is rather than as this attempt's
            // handshake failure, because this attempt no longer holds
            // the peer and a failure reported for it would be a
            // failure attributed to whoever does.
            DirectWait::Retired => Err(js(LeafError::Session(format!(
                "{NO_LIVE_ATTEMPT_PREFIX} {peer:#x}"
            )))),
        }
    }

    /// Register an event listener. Each receives one JSON string per
    /// event.
    ///
    /// Returns the token that cancels it, the same currency
    /// [`LeafStream::on_message`] hands back. A node-wide listener
    /// lives as long as the node by default, which is what a page
    /// registering one at startup wants; a harness or a component
    /// that registers per episode needs to be able to give it back.
    pub fn on_event(&self, callback: js_sys::Function) -> String {
        self.inner
            .borrow_mut()
            .add_listener(callback, None)
            .to_string()
    }

    /// Cancel the registration `token` names.
    ///
    /// `false` when it is already gone, which is the outcome a
    /// second cancellation wanted. An unparseable token is also
    /// `false`: it names no registration, and throwing for it would
    /// make a double-close harder to write than a leak.
    pub fn remove_listener(&self, token: &str) -> bool {
        token
            .parse::<u64>()
            .is_ok_and(|id| self.inner.borrow_mut().remove_listener(id))
    }

    /// How many callbacks are registered on this node right now.
    ///
    /// **Observable so the bound can be asserted rather than
    /// inferred**, exactly as `Reassembler::outstanding` is. The
    /// property that matters is that repeated stream open/close
    /// leaves this flat: a registration that close does not remove
    /// is retained for the life of the node, keeps being invoked
    /// for every event, and keeps its captured consumer wrapper
    /// alive. A number nobody can read is a bound nobody can test.
    pub fn listener_count(&self) -> usize {
        self.inner.borrow().listeners.len()
    }

    /// Run the enrollment exchange against the anchor.
    ///
    /// [`Self::connect`] awaits this already, so a page never needs
    /// it; it is here because "still provisional" and "the anchor
    /// was slow" are the same symptom from the outside — an nRPC
    /// timeout — and a harness needs to be able to drive and
    /// observe the step that distinguishes them.
    ///
    /// A refusal is typed and final: the invite is single-use, so
    /// nothing here retries. Retrying would burn it and turn a
    /// legible refusal into an illegible replay.
    pub async fn enroll(&self) -> Result<(), JsError> {
        let Some(receiver) = with_node(&self.inner, |guard| {
            guard.admit()?;
            if guard.node.is_enrolled() {
                return Ok(None);
            }
            let peer = guard.anchor;
            let invite = guard.invite.clone();
            let receiver =
                guard
                    .node
                    .begin_enrollment(peer, &invite, "net-mesh-leaf", &[], None)?;
            guard.pump();
            Ok::<_, LeafError>(Some(receiver))
        })
        .map_err(js)?
        else {
            return Ok(());
        };
        let reply = match receiver.await {
            Ok(Ok(body)) => body,
            Ok(Err(e)) => return Err(js(LeafError::Rpc(e))),
            Err(_) => {
                return Err(js(LeafError::Rpc(crate::error::RpcError::Malformed(
                    "the enrollment call was cancelled locally".into(),
                ))))
            }
        };
        with_node(&self.inner, |guard| {
            guard.node.finish_enrollment(&reply)?;
            guard.pump();
            Ok::<_, LeafError>(())
        })
        .map_err(js)
    }

    /// Whether the anchor has admitted this leaf.
    ///
    /// `false` after a successful handshake means the session is
    /// still provisional, which is the discriminator a harness needs
    /// when a call times out: §12 refused it, rather than the
    /// service being slow.
    pub fn is_enrolled(&self) -> bool {
        self.inner.borrow().node.is_enrolled()
    }

    /// Close the node: every session, every channel, every pending
    /// call.
    ///
    /// Pending calls fail `RpcError::SessionLost` — typed, and not
    /// re-issued by anybody.
    pub fn close(&self) {
        with_node(&self.inner, |guard| {
            guard.closed = true;
            // Every attempt this node still owns is retired here:
            // each pending term counted exactly once, each channel
            // closed, each pending Noise ownership revoked and the
            // window listeners detached. The ticker stops with the
            // node, so an attempt left pending here is an attempt the
            // §10 partition never reconciles, and a listener left
            // attached keeps filing triggers into a queue whose
            // consumer has exited.
            //
            // Before the sessions go: retiring an admitted attempt
            // drops its peer's session itself, with its one
            // `Disconnected`. Dropping every session first would
            // leave that drop a second event for the same peer.
            guard.retire_attempts();
            // Every session, not only the anchor's: a peer reached
            // directly holds its own, and the calls on it would
            // otherwise wait forever, since the pump and the deadline
            // sweep stop with the node (LEAF-02).
            guard.node.close_all_sessions("the node was closed");
            // The attempt ends through the boundary: closing the
            // carrier's socket is the carrier's business, not this
            // module's.
            let control = guard.control.clone();
            let dialog = guard.dialog;
            wasm_bindgen_futures::spawn_local(async move {
                let _ = control.end_attempt(dialog).await;
            });
            guard.transport.close_all();
            let events = guard.node.drain_events();
            guard.collect(events);
        });
    }

    /// Retire the node because leadership moved off this tab, and say
    /// how many pending calls that failed.
    ///
    /// [`Self::close`] is the page saying "I am done with this node";
    /// this is the lifecycle saying "this node no longer holds the
    /// identity". The difference is the disposition of the pending
    /// calls, and it matters to the caller: a close is a
    /// `SessionLost`, and a stand-down is a `LeaderLost` naming the
    /// generation that owned the call, because "which leader did I
    /// lose" is the question a page asks next and this is the only
    /// place that knows the answer.
    ///
    /// `closed` is set **first**, so the pump the failure path runs
    /// through emits nothing, and everything after it is teardown.
    pub fn retire(&self, generation: u64) -> usize {
        with_node(&self.inner, |guard| {
            if guard.closed {
                return 0;
            }
            guard.closed = true;
            let failed = guard.node.fail_calls_on_leader_loss(generation);
            let anchor = guard.anchor;
            guard.node.drop_session(anchor, "leadership was released");
            guard.retire_attempts();
            let control = guard.control.clone();
            let dialog = guard.dialog;
            wasm_bindgen_futures::spawn_local(async move {
                let _ = control.end_attempt(dialog).await;
            });
            guard.transport.close_all();
            let events = guard.node.drain_events();
            guard.collect(events);
            failed
        })
    }
}

/// One service of a live attempt, as [`LeafNode::service_peer`]
/// reads it.
///
/// `state` is about ICE and `direct` is about the SESSION. Two
/// different facts, and a reader that conflates them would call a
/// pair direct because a channel opened.
struct AttemptReading {
    dialog: DialogId,
    state: &'static str,
    sent: usize,
    applied: usize,
    answered: bool,
    direct: bool,
    remaining_ms: u64,
    /// The engine's own text for the first candidate it refused, if
    /// any. `None` when every trickled candidate was accepted.
    candidate_error: Option<String>,
}

/// The network-change re-attempt owner's execution half.
impl LeafNode {
    /// Run ONE re-attempt for `peer`, bounded by `deadline`.
    ///
    /// **Every step here is the production step**, not a copy of
    /// one: `offer_peer` is `peer_offer`'s body (so the
    /// re-attempt supersedes the stale dialog, counts
    /// `ice_attempted` once, and puts the routed session back before
    /// it replaces the channel), [`Self::service_peer`] is
    /// `peer_candidate`'s, and [`Self::run_handshake`] is
    /// `peer_handshake`'s. What this function adds is the loop
    /// between them and nothing else.
    ///
    /// **Retire before install**, Stage 4a's rule: the retirement is
    /// `offer_peer`'s own `supersede`, which counts the dialog it
    /// replaces rather than dropping it, and it happens before the
    /// new dialog is registered — so the §10 partition holds across
    /// a repair.
    ///
    /// **One absolute deadline**: `deadline` is the episode's, it is
    /// what the new dialog is given, and it is therefore what the
    /// channel wait, the settle and the Noise wait all read. There
    /// is no second clock here.
    async fn re_attempt(&self, peer: NodeId, deadline: crate::clock::Deadline) {
        let outcome = self.re_attempt_once(peer, deadline).await;
        with_node(&self.inner, |guard| {
            guard.retry_last = Some(outcome);
        });
    }

    /// The re-attempt, reporting where it ended.
    ///
    /// The dispositions are the typed outcome union's names, because
    /// a repair ends the same four ways an attempt does and a fifth
    /// vocabulary would be a second taxonomy for one fact.
    async fn re_attempt_once(
        &self,
        peer: NodeId,
        deadline: crate::clock::Deadline,
    ) -> &'static str {
        let dialog = match self.offer_peer(peer, deadline).await {
            Ok(dialog) => dialog,
            // The routed session would not come up, the peer is no
            // longer discoverable, or the offer could not be signed
            // and sent. `offer_peer` counted a term for whatever it
            // allocated.
            Err(_) => return "offerRefused",
        };
        // **The attempt this repair owns**, and not "whatever holds
        // the peer now": the page may start its own attempt at any
        // moment, and a repair that serviced, settled or handshook
        // that one would be driving a dialog it never created. The
        // offer's own return value is the only thing that names it.
        let attempt = Attempt { peer, dialog };
        loop {
            let reading = match self.service_peer(attempt).await {
                Ok(reading) => reading,
                // The peer rejected, or this repair's attempt is gone
                // — superseded by a page that started its own while
                // this ran, which is the page's to own and not this
                // owner's to fight over.
                Err(_) => return "superseded",
            };
            match reading.state {
                "open" => break,
                "iceTimeout" => return "iceTimeout",
                "udpBlocked" => return "udpBlocked",
                // The channel opened and the session did not install
                // inside the episode's bound, or a responder step
                // failed. Either way the repair is over.
                "failed" => return "handshakeFailed",
                _ => {}
            }
            if reading.remaining_ms == 0 {
                // The episode's own deadline, read through the
                // dialog it created. Not a second bound.
                return "iceTimeout";
            }
            gloo_timer_sleep(TICK_MS).await.ok();
        }
        if self.run_handshake(attempt).await.is_err() {
            return "handshakeFailed";
        }
        "direct"
    }
}

/// The §9 drive loop's internals.
///
/// A plain `impl`, deliberately: nothing here is page-facing, and
/// four methods is the whole surface the brief specifies. Putting
/// them in the `#[wasm_bindgen]` block would leave the boundary one
/// careless `pub` away from exporting a step that takes SDP.
impl LeafNode {
    /// Bring up the relayed session with `peer` if there is not one
    /// — plan §9 step 2.
    ///
    /// NKpsk0 over the anchor's blind forwarding: message 1 goes out
    /// wrapped in a routing envelope, the anchor forwards it without
    /// decrypting it (it cannot — the inner packet is not sealed to
    /// the anchor), the peer answers the same way, and both sides
    /// install a session that the anchor carries but cannot read.
    ///
    /// The responder static comes from `peer`'s signed announcement
    /// and the PSK from the credential. Nothing here is negotiable
    /// by the page.
    async fn ensure_relayed_session(
        &self,
        peer: NodeId,
        anchor: NodeId,
        psk: &[u8; 32],
        noise: &[u8; 32],
    ) -> Result<(), JsError> {
        if self.inner.borrow().node.has_session(peer) {
            // A session already exists — a pair that was already
            // direct, or already relayed. Either way the attempt
            // about to start REPLACES this peer's DataChannel
            // ([`RtcLeafTransport::create_offer`] and `accept_offer`
            // both do), so from here until the new channel is open
            // the only way to reach the peer is the relay. Putting it
            // back is not a downgrade of the session: the session is
            // untouched and keyed on identity, and this is purely its
            // addressing (§9 step 4, read backwards). Skipping it is
            // how a re-offer ends up signalling an offer down the
            // very channel it just destroyed.
            with_node(&self.inner, |guard| {
                guard.node.set_peer_relay(peer, anchor);
            });
            return Ok(());
        }
        let routed = with_node(&self.inner, |guard| {
            // Addressing first: `route_outbound` is what turns the
            // handshake packet into something a peer with no channel
            // can be reached at.
            guard.node.set_peer_relay(peer, anchor);
            let slot = guard.transport.next_slot();
            let msg1 = guard.node.begin_handshake(peer, psk, noise, slot)?;
            // This call owns the pending handshake it just began, so
            // a message 2 that arrives after this call gave up cannot
            // install a session — which it used to, leaving a session
            // with neither a direct transport nor a relay entry to
            // reach the peer on ([`HandshakeOwner`]).
            let routed = guard.claim_routed_handshake(peer);
            let out = guard.node.route_outbound(peer, msg1);
            guard.transport.send(out.peer, out.packet)?;
            guard.pump();
            Ok::<_, LeafError>(routed)
        })
        .map_err(js)?;

        let deadline = clock::Deadline::in_ms(RELAY_SESSION_DEADLINE_MS);
        while !deadline.expired_at(clock::now()) {
            gloo_timer_sleep(TICK_MS).await.ok();
            let outcome = with_node(&self.inner, |guard| {
                guard.pump();
                if guard.node.has_session(peer) {
                    RoutedWait::Installed
                } else if guard.owns_routed_handshake(peer, routed) {
                    RoutedWait::Waiting
                } else {
                    RoutedWait::Retired
                }
            });
            match outcome {
                RoutedWait::Installed => return Ok(()),
                RoutedWait::Waiting => {}
                // The node was closed, or a later establishment took
                // the handshake over. Neither is this call's to
                // report as the peer's unreachability.
                RoutedWait::Retired => {
                    return Err(js(LeafError::Session(format!(
                        "the routed handshake with {peer:#x} was retired before it completed"
                    ))))
                }
            }
        }
        // Nothing was allocated on the peer's behalf that outlives
        // this: no dialog, no ICE agent, no attempt. The relay entry
        // goes, so a later attempt starts clean — and so does this
        // call's Noise ownership, because the pending handshake is
        // exactly what a late message 2 would have installed against
        // an operation that had already failed.
        with_node(&self.inner, |guard| {
            guard.revoke_routed_handshake(peer, routed);
            guard.node.clear_peer_relay(peer);
        });
        Err(js(LeafError::Session(format!(
            "{peer:#x} did not complete the relayed Noise handshake inside \
             {RELAY_SESSION_DEADLINE_MS} ms: it is discoverable but not reachable through \
             the anchor"
        ))))
    }

    /// The attempt that is CURRENTLY live for `peer`.
    ///
    /// The peer-only public methods resolve their owner here, once,
    /// and carry it from there. That is what keeps both properties
    /// true at the same time: the page still names nothing but a
    /// peer, and the asynchronous work its call starts is
    /// nonetheless bound to one dialog rather than to whichever one
    /// holds the peer when each await resumes.
    fn current_attempt(&self, peer: NodeId) -> Result<Attempt, LeafError> {
        let guard = self.inner.borrow();
        guard.admit()?;
        guard
            .attempt_of(peer)
            .ok_or_else(|| LeafError::Session(format!("{NO_LIVE_ATTEMPT_PREFIX} {peer:#x}")))
    }

    /// The attempt live for `peer`, **only if** it is the one the
    /// caller names.
    ///
    /// [`Self::current_attempt`] is right for the direct surface: one
    /// tab, naming a peer, resolving the owner once and carrying it.
    /// It is wrong for a proxied caller. A follower's request crosses
    /// a channel and is served later, so between the page calling and
    /// the leader acting the attempt can have been superseded by a
    /// replacement — and a peer-only resolution would then apply the
    /// stale request to the **new** dialog. That is not a
    /// classification problem to sort out afterwards; the mutation has
    /// already happened.
    ///
    /// So a proxied caller names the dialog it believes it is driving
    /// and is refused here, before anything is touched, when that is
    /// not the dialog now live. The refusal is typed and says both
    /// numbers, because "your attempt was replaced" and "there is no
    /// attempt" send an operator to different places.
    fn attempt_for(&self, peer: NodeId, dialog: DialogId) -> Result<Attempt, LeafError> {
        let live = self.current_attempt(peer)?;
        if live.dialog != dialog {
            return Err(LeafError::Session(format!(
                "dialog {dialog:016x} on {peer:#x} is not the live attempt \
                 (dialog {:016x} is); the attempt this request was issued for \
                 has been replaced",
                live.dialog
            )));
        }
        Ok(live)
    }

    /// Is a direct session with `peer` installed — which is a
    /// different fact from an open channel?
    ///
    /// **Not while an establishment proof is pending.** An answerer
    /// drops the relay at message 1, while the routed session is still
    /// in the table; reading "session, no relay" as installed reported
    /// `direct` before anything was proven — and, when the offerer gave
    /// up, kept reporting it (S0b). Direct means PROVEN.
    fn installed(&self, peer: NodeId) -> bool {
        let guard = self.inner.borrow();
        guard.node.has_session(peer)
            && guard.node.peer_relay(peer).is_none()
            && !guard.admissions.contains_key(&peer)
    }

    /// Settle `attempt` because its deadline passed with no session
    /// installed and no channel open, and say which state a reading
    /// reports for it.
    ///
    /// The STUN probe runs here and only here: `udp_blocked` may be
    /// claimed **only** where
    /// [`crate::error::UdpBlockedEvidence`] is actually established,
    /// and the `None` arm of that evidence is an ICE timeout, which
    /// counts `ice_relayed`. The probe's target is the address the
    /// anchor published — the only address this leaf is entitled to
    /// aim one at — and the observation it establishes is about this
    /// browser's UDP, not about the peer, which is why a peer
    /// attempt reads it from the same place the bootstrap one does.
    ///
    /// **Bound to the exact attempt.** The probe is a network round
    /// trip; the attempt that opened it can be superseded or closed
    /// while it is in flight, and the term it settles used to be
    /// charged to whatever attempt held the peer when it came back.
    /// [`Inner::settle`] refuses a term for any dialog but this one.
    async fn settle_peer_deadline(&self, attempt: Attempt) -> &'static str {
        // Every endpoint the anchor published, under one deadline: a
        // dual-stack anchor is `udp-blocked` only if BOTH families
        // went unanswered.
        let endpoints = self.inner.borrow().control.anchor_rtc_addrs();
        let outcomes = stun_probe_outcomes(&endpoints).await;
        let failure = classify_ice_failure_all(true, &outcomes);
        let blocked = matches!(failure, crate::error::RtcError::UdpBlocked { .. });
        let (term, state) = if blocked {
            (IceTerm::UdpBlocked, "udpBlocked")
        } else {
            (IceTerm::Relayed, "iceTimeout")
        };
        // **The probe is a network round trip**, and the reading this
        // feeds must say what WON across it, not what was read before
        // it: the ticker's `pump` can promote a verified admission
        // and settle `Direct` while the probe is in flight. The
        // fenced `settle` correctly refuses the second term, but
        // returning `state` unconditionally still published
        // `iceTimeout` over an installed attempt — `re_attempt_once`
        // then read `"iceTimeout"` and aborted a repair that had
        // actually connected. So the reading reflects whether the
        // settle applied, and otherwise the terminal the dialog
        // really holds.
        if with_node(&self.inner, |guard| guard.settle(attempt, term, state)) {
            return state;
        }
        with_node(&self.inner, |guard| {
            // Refused, and two causes with two answers. A terminal on
            // the named dialog is what won across the probe and what
            // the reading must report. A named dialog that is gone
            // was superseded while the probe was in flight: nothing
            // won across it, nothing is charged, and **the probe's
            // own disposition is unchanged** by the supersession —
            // `failed` here once reported a plain failure for a
            // settlement whose evidence said `iceTimeout`.
            guard
                .peers
                .get(&attempt.peer)
                .filter(|dialog| dialog.dialog == attempt.dialog)
                .and_then(|dialog| dialog.terminal)
                .map_or(state, |(_, state)| state)
        })
    }

    /// Poll until `attempt`'s own direct session installs, its own
    /// deadline passes, or it stops being the attempt that holds the
    /// peer.
    ///
    /// Bounded by the attempt's captured deadline rather than a fresh
    /// one, and rather than by whatever deadline the peer's current
    /// dialog carries: the page has been waiting since `peer_offer`,
    /// a second full deadline here would let one `connectPeer`
    /// outlive two, and reading a successor's deadline let a
    /// predecessor's wait run on the successor's budget.
    ///
    /// The install it waits for is this attempt's `Direct` terminal,
    /// not "the peer has a session": a session that arrived by
    /// another route, or under another attempt, is not what this
    /// handshake did.
    async fn wait_for_direct_session(
        &self,
        attempt: Attempt,
        deadline: crate::clock::Deadline,
    ) -> DirectWait {
        loop {
            let outcome = with_node(&self.inner, |guard| {
                guard.pump();
                match guard.peers.get(&attempt.peer) {
                    Some(dialog) if dialog.dialog == attempt.dialog => match dialog.terminal {
                        Some((IceTerm::Direct, _)) => Some(DirectWait::Installed),
                        // Another terminal owner got there first.
                        Some(_) => Some(DirectWait::Retired),
                        None => None,
                    },
                    _ => Some(DirectWait::Retired),
                }
            });
            if let Some(outcome) = outcome {
                return outcome;
            }
            if deadline.expired_at(clock::now()) {
                return DirectWait::Expired;
            }
            gloo_timer_sleep(TICK_MS).await.ok();
        }
    }
}

/// One application stream.
#[wasm_bindgen]
pub struct LeafStream {
    inner: Rc<RefCell<Inner>>,
    handle: StreamHandle,
    /// The node-wide registrations this stream owns.
    ///
    /// Interior mutability because `on_message` and `close` are both
    /// `&self` across the `wasm_bindgen` boundary, and because the
    /// ownership is the point: the registrations are on the *node*,
    /// so without a list naming them the stream has nothing to give
    /// back when it closes.
    subscriptions: RefCell<Vec<u64>>,
}

/// A clone of a stream handle is an ALIAS of the same open, not a
/// second one: the interior, the node handle and the registration
/// list are shared or copied over one wire stream.
///
/// This exists so
/// [`crate::stream_ownership::StreamOwnership::with`] can act on a
/// stream with no map borrow held — its action is application code
/// (`answer_stream_request`'s send arm runs `dispatch_events` into
/// listeners documented to call straight back in), and the clone is
/// transient to that call. A close through an alias closes the one
/// open, and gives back the registrations that open took.
impl Clone for LeafStream {
    fn clone(&self) -> Self {
        Self {
            inner: Rc::clone(&self.inner),
            handle: self.handle,
            subscriptions: self.subscriptions.clone(),
        }
    }
}

#[wasm_bindgen]
impl LeafStream {
    /// The stream id, 16 lowercase hex digits.
    pub fn stream_id_hex(&self) -> String {
        format!("{:016x}", self.handle.stream_id)
    }

    /// The peer this stream is with, 16 lowercase hex digits.
    ///
    /// **Spelled exactly like [`Self::stream_id_hex`], deliberately.**
    /// A stream is addressed by `(peer, stream_id)` and both halves
    /// of that key are read through the same accessor shape and
    /// reconciled against the event's decimal field by the same
    /// `BigInt` conversion, so a consumer has one idiom to get right
    /// rather than two. A peer-blind filter is the R4-10 defect: one
    /// label opened to two peers is one id on two sessions, and
    /// filtering the node-wide event stream by the id alone hands
    /// each wrapper whichever peer's payload arrived.
    pub fn peer_node_hex(&self) -> String {
        format!("{:016x}", self.handle.peer)
    }

    /// The incarnation of the session this stream was opened on,
    /// decimal — the spelling the event carries, so there is no
    /// conversion to get wrong.
    ///
    /// Provenance, not part of the filter key: see
    /// [`crate::node::LeafEvent::StreamData`].
    pub fn incarnation(&self) -> String {
        self.handle.incarnation.to_string()
    }

    /// Whether this stream retransmits.
    pub fn is_reliable(&self) -> bool {
        self.handle.reliability.is_reliable()
    }

    /// Send one payload. The bytes ride verbatim as one event in one
    /// packet — no leaf-added framing.
    ///
    /// Callable from [`Self::on_message`]: the borrow this takes is
    /// released before any listener runs, which is what makes
    /// `stream.onMessage(p => stream.send(p))` — the echo shape the
    /// TypeScript surface advertises — a supported operation rather
    /// than a `RefCell` trap.
    pub fn send(&self, payload: Uint8Array) -> Result<(), JsError> {
        with_node(&self.inner, |guard| {
            guard.admit()?;
            guard.node.stream_send(self.handle, &payload.to_vec())?;
            guard.pump();
            Ok::<_, LeafError>(())
        })
        .map_err(js)
    }

    /// Listen for this stream's inbound payloads.
    ///
    /// **The callback receives the node's `stream_data` event JSON
    /// string**, not bytes — the same string
    /// [`LeafNode::on_event`] delivers, filtered to this stream's
    /// **peer and** id:
    ///
    /// ```text
    /// {"type":"stream_data","peer_node":"200","incarnation":"1","stream_id":"9","seq":"1","payload":"AQI="}
    /// ```
    ///
    /// Every `u64` is a decimal string and `payload` is standard
    /// padded base64. One contract, one direction: the leaf emits
    /// its canonical event JSON and the consumer decodes it.
    /// Emitting bytes here instead would mean a second encoding of
    /// an event that already exists, and would throw away `seq` and
    /// the rest of the event's provenance at the boundary.
    /// `@net-mesh/browser`'s `LeafStream` does that decode, which is
    /// why its `onMessage` and its async iterator yield
    /// `Uint8Array`; a host wiring this callback itself must parse
    /// the same way.
    ///
    /// **The peer is half of the key, not decoration.** A stream id
    /// comes from a label or from a publish contract and neither
    /// involves the peer, so one label opened to two peers is one id
    /// on two sessions — a supported composition. Filtering the
    /// node's events by the id alone made both wrappers
    /// accept whichever peer's payload arrived, delivering one
    /// peer's bytes into the other peer's inbox; a page that echoes
    /// then amplifies it. The incarnation rides the event as
    /// provenance and is deliberately **not** part of this key: see
    /// [`crate::node::LeafEvent::StreamData`].
    ///
    /// The callback runs with **no** borrow of the node held, so it
    /// may call straight back in: [`Self::send`], [`LeafNode::close`]
    /// and the rest are all reachable from here. That was not true
    /// before — the event was emitted from inside `flush`'s `&mut
    /// self` — so the advertised echo trapped instead of sending.
    ///
    /// **Returns the token that cancels the registration**, decimal.
    /// The callback is registered on the node, so a registration
    /// nothing names is retained for the node's whole life and keeps
    /// being invoked for its stream's data — which is what repeated
    /// open/close accumulated before the token existed.
    /// [`Self::close`] gives back every token this stream took, so
    /// an ordinary consumer never has to; [`Self::remove_listener`]
    /// is for one that wants to stop listening without closing.
    pub fn on_message(&self, callback: js_sys::Function) -> String {
        // Both halves of the key ([`StreamKey`]): routed by
        // [`dispatch_events`], so the callback is handed exactly
        // this stream's `stream_data` and never reads anything else.
        let key = (self.handle.peer, self.handle.stream_id);
        let id = self.inner.borrow_mut().add_listener(callback, Some(key));
        self.subscriptions.borrow_mut().push(id);
        id.to_string()
    }

    /// Cancel one registration [`Self::on_message`] returned.
    ///
    /// `false` when the token names no live registration of this
    /// stream — already cancelled, already closed, or never ours.
    /// Scoped to this stream on purpose: a token is the right to
    /// remove one subscription, and one stream must not be able to
    /// silence another's consumer by guessing a number.
    pub fn remove_listener(&self, token: &str) -> bool {
        let Ok(id) = token.parse::<u64>() else {
            return false;
        };
        let mut owned = self.subscriptions.borrow_mut();
        let before = owned.len();
        owned.retain(|held| *held != id);
        if owned.len() == before {
            return false;
        }
        drop(owned);
        self.inner.borrow_mut().remove_listener(id)
    }

    /// Stop using the stream. The session stays; a stream is
    /// per-stream state, not a connection.
    ///
    /// Nothing leaves the wire: one DataChannel carries every stream
    /// and there is no per-stream teardown frame. What it does do is
    /// release the node's own per-stream state — the receive cursor
    /// and the stream's classification — through the same fenced
    /// entry point a stale handle is refused by. It used to do
    /// literally nothing, which meant a proxied `StreamClose`
    /// removed the leader's handle and left the node holding the
    /// stream: a page that closed and reopened the same id got the
    /// old cursor.
    ///
    /// **Every registration this stream took is given back**, so
    /// repeated open/close leaves [`LeafNode::listener_count`] flat.
    /// A callback registered through [`Self::on_message`] lives on
    /// the node, not on this object — so a close that removed only
    /// the node's stream state left it attached, still invoked and
    /// still holding its consumer alive, for as long as the node
    /// lived.
    ///
    /// A refusal here is reported rather than returned: the handle is
    /// being discarded either way, and `close` is the one operation
    /// for which "it was already gone" is the outcome the caller
    /// wanted.
    pub fn close(&self) {
        // The subscriptions first, and unconditionally: they are
        // this object's own bookkeeping, and a stale handle whose
        // `close_stream` is refused must still stop listening.
        let owned = core::mem::take(&mut *self.subscriptions.borrow_mut());
        {
            let mut guard = self.inner.borrow_mut();
            for id in owned {
                guard.remove_listener(id);
            }
        }
        with_node(&self.inner, |guard| {
            if let Err(e) = guard.node.close_stream(self.handle) {
                console_error(&format!("net-mesh-leaf: stream close: {e}"));
            }
        });
    }
}

// ───────────────────────────── plumbing ─────────────────────────────

/// The peer's Noise static public key, from its **signed
/// announcement** and from nowhere else.
///
/// §5 Layer 1: key discovery precedes signalling. This is the one
/// datum first contact genuinely requires, and the announcement is
/// the only thing that can supply it honestly — the carrier holds no
/// keys and could not be believed if it offered one, and a page that
/// could pass a key could pass any key. `NoAnnouncement` is
/// therefore a typed, page-visible outcome rather than an internal
/// error: "I have not discovered that peer yet" is a state a drive
/// loop acts on.
fn peer_noise_key(inner: &Inner, peer: NodeId) -> Result<[u8; 32], LeafError> {
    let announcement = inner.node.announcement_for(peer).ok_or_else(|| {
        LeafError::Session(format!(
            "{NO_ANNOUNCEMENT_PREFIX} {peer:#x}: discover the peer by capability query \
             first — a peer's Noise key comes from its signed announcement, never from a caller"
        ))
    })?;
    announcement.noise_pubkey.ok_or_else(|| {
        LeafError::Session(format!(
            "{peer:#x}'s announcement carries no noise_pubkey, so it cannot be handshaked with"
        ))
    })
}

/// One candidate as the envelope payload both halves agree on.
///
/// The same two fields the anchorless witness carries, because it is
/// the same exchange: the candidate line verbatim and the media id
/// it belongs to.
fn candidate_payload(candidate: &IceCandidate) -> String {
    format!(
        "{{\"candidate\":{},\"mid\":{}}}",
        json_string(&candidate.candidate),
        json_string(&candidate.mid)
    )
}

/// Read a candidate payload back, or `None` if it is not one.
///
/// A malformed payload is skipped rather than failing the attempt: it
/// arrived inside a *verified* envelope, so the sender is who it says
/// it is, and one unusable candidate line is a liveness detail — the
/// channel opening is the assertion.
fn parse_candidate(payload: &[u8]) -> Option<IceCandidate> {
    let document: serde_json::Value = serde_json::from_slice(payload).ok()?;
    Some(IceCandidate {
        candidate: document["candidate"].as_str()?.to_string(),
        mid: document["mid"].as_str().unwrap_or("0").to_string(),
    })
}

/// Pump the control plane, both directions.
///
/// Out: the candidates the browser gathered **for the bootstrap
/// dialog**. In: the peer's candidates, the announcements a control
/// plane delivered, and the signalling envelopes — which the
/// **leaf** verifies, never the transport. One function, called from
/// the connect wait and from the ticker, so the two cannot drift
/// apart.
///
/// A browser ↔ browser attempt's candidates do **not** go out here:
/// they are signed `Candidate` envelopes on the A↔B session (§9 step
/// 3), sent by `peer_candidate`. Both used to drain the transport
/// directly, which made them race for each other's candidates;
/// [`Inner::harvest_candidates`] is now the single drain and sorts
/// them, so the bootstrap dialog can never be trickled another
/// pair's addresses.
async fn service_control_plane(inner: &Rc<RefCell<Inner>>) -> Result<(), LeafError> {
    let (control, transport, dialog, anchor, outgoing) = {
        let mut guard = inner.borrow_mut();
        guard.harvest_candidates();
        let outgoing: Vec<IceCandidate> = guard.anchor_candidates.drain(..).collect();
        (
            guard.control.clone(),
            guard.transport.clone(),
            guard.dialog,
            guard.anchor,
            outgoing,
        )
    };
    for candidate in outgoing {
        if let Err(e) = control.trickle(dialog, candidate).await {
            console_error(&format!("net-mesh-leaf: trickle: {e}"));
        }
    }

    let mut ended = None;
    for event in control.drain_events() {
        match event {
            ControlEvent::Candidate {
                dialog: for_dialog,
                candidate,
            } => {
                if for_dialog != dialog {
                    continue;
                }
                if let Err(e) = transport.add_remote_candidate(anchor, &candidate).await {
                    console_error(&format!("net-mesh-leaf: remote candidate: {e}"));
                }
            }
            ControlEvent::AttemptEnded {
                dialog: for_dialog,
                reason,
            } => {
                if for_dialog == dialog {
                    ended = Some(reason);
                }
            }
            ControlEvent::Announcement(announcement) => {
                inner.borrow_mut().node.ingest_announcement(&announcement.0);
            }
            ControlEvent::Signal(envelope) => {
                let now = clock::now();
                inner.borrow_mut().node.accept_signal(envelope, now);
            }
        }
    }

    // The revocation feed (S4): signed bundles a carrier delivered
    // are applied here, one at a time. The node verifies each bundle
    // in-leaf (issuer signature, canonical floors) before any floor
    // moves, and the merge is raise-only — so this is a feed of
    // signed facts, never a trust-the-carrier setter. The trait's
    // default is empty, so a carrier that delivers none changes
    // nothing. Application failures are logged and skipped: one bad
    // bundle must not stop the pump from delivering the good ones,
    // and a refused bundle raises no floor to undo.
    {
        let mut guard = inner.borrow_mut();
        for bundle in guard.control.take_revocation_bundles() {
            if let Err(e) = guard.node.ingest_org_revocation_bundle(&bundle.0) {
                console_error(&format!("net-mesh-leaf: revocation bundle refused: {e}"));
            }
        }
        // The grant half of the feed, under the same rules.
        let now_secs = clock::now_unix_secs();
        for bundle in guard.control.take_grant_revocation_bundles() {
            if let Err(e) = guard
                .node
                .ingest_org_grant_revocation_bundle(&bundle.0, now_secs)
            {
                console_error(&format!(
                    "net-mesh-leaf: grant revocation bundle refused: {e}"
                ));
            }
        }
    }

    match ended {
        Some(reason) => Err(LeafError::ControlPlane(reason)),
        None => Ok(()),
    }
}

/// Poll until the DataChannel opens, servicing the control plane,
/// or fail with the corrected ICE typing.
async fn wait_for_channel(inner: &Rc<RefCell<Inner>>, peer: NodeId) -> Result<(), JsError> {
    let deadline = clock::Deadline::in_ms(ICE_DEADLINE_MS);
    loop {
        // Serviced before the first sleep: the listener sends its
        // own candidate as the trickle socket's first frame, and
        // applying it immediately is the head start S0b measured
        // (6.6× gather-complete at the floor).
        //
        // **Openness is decided before the dialog's end is.** The
        // bootstrap dialog exists to carry SDP and candidates; once
        // the channel is up it has done its job, and the anchor
        // retires it as a matter of course. Failing the connect on
        // its close regardless of whether the channel had already
        // opened turned the anchor's own completion into
        // `the anchor closed the bootstrap dialog: 1006` — a socket
        // whose handshake merely lost a race with ICE.
        let ended = service_control_plane(inner).await.err();
        if inner.borrow().transport.is_open(peer) {
            return Ok(());
        }
        if let Some(ended) = ended {
            return Err(js(ended));
        }
        // By the clock: a background tab's timers fire once a second, or
        // once a minute. Read after the channel, which may have opened
        // during a sleep that outlasted the deadline.
        if deadline.expired_at(clock::now()) {
            break;
        }
        gloo_timer_sleep(TICK_MS).await.ok();
    }

    // The deadline passed. The HTTPS bootstrap demonstrably
    // succeeded (we have an answer), so the probe is the one thing
    // that can turn the classification.
    // Every published endpoint, under one deadline (dual-stack plan,
    // slice 3): one answered family keeps this an ICE timeout.
    let endpoints = inner.borrow().control.anchor_rtc_addrs();
    let outcomes = stun_probe_outcomes(&endpoints).await;
    Err(js(LeafError::Rtc(classify_ice_failure_all(
        true, &outcomes,
    ))))
}

/// Poll until the handshake installs a session.
///
/// The channel is already open here, so the bootstrap dialog has
/// nothing left to carry: `msg1` and `msg2` ride the DataChannel,
/// not the control plane. Its end is therefore not this wait's
/// failure — but it IS the best diagnosis available if the session
/// never arrives, so it is kept and reported then.
async fn wait_for_session(inner: &Rc<RefCell<Inner>>, peer: NodeId) -> Result<(), JsError> {
    let deadline = clock::Deadline::in_ms(ICE_DEADLINE_MS);
    let mut dialog_ended: Option<LeafError> = None;
    loop {
        if let Err(e) = service_control_plane(inner).await {
            dialog_ended = Some(e);
        }
        let installed = with_node(inner, |guard| {
            guard.pump();
            guard.node.has_session(peer)
        });
        if installed {
            return Ok(());
        }
        if deadline.expired_at(clock::now()) {
            break;
        }
        gloo_timer_sleep(TICK_MS).await.ok();
    }
    Err(js(match dialog_ended {
        Some(ended) => LeafError::Session(format!(
            "the anchor did not complete the Noise handshake inside the deadline ({ended})"
        )),
        None => LeafError::Session(
            "the anchor did not complete the Noise handshake inside the deadline".into(),
        ),
    }))
}

/// Hand a failed attempt back to the anchor.
///
/// A `connect()` that rejects must leave NOTHING behind: the anchor
/// registers an accepted attempt the moment it answers the offer,
/// and an attempt nobody retires holds an ICE agent, a dialog row
/// and a signalling reservation until its `ice_deadline` — which on
/// a real anchor is tens of seconds and is charged against the
/// bound the next offer is measured against. Handing it back is the
/// page saying "I am done with this one", and it is the only thing
/// that can say so: the anchor cannot distinguish a browser that
/// gave up from one that is still gathering.
///
/// Awaited rather than spawned, so the caller's rejection is the
/// last thing that happens.
async fn abandon_attempt(inner: &Rc<RefCell<Inner>>) {
    let (control, dialog, transport) = {
        let guard = inner.borrow();
        (guard.control.clone(), guard.dialog, guard.transport.clone())
    };
    inner.borrow_mut().closed = true;
    if dialog != 0 {
        let _ = control.end_attempt(dialog).await;
    }
    transport.close_all();
}

/// The cleanup owner of a `connect` that never returns a node.
///
/// # Why a guard rather than one more error branch
///
/// Every failure `connect` *returns* hands its resources back on the
/// way out. A future can also simply stop existing, and nothing in
/// the function body observes that: no `?`, no `if let Err`, no
/// `match`. §8's promotion is exactly that case — the origin's Web
/// Lock is held across this call, and `close()` on a tab whose
/// promotion is still bootstrapping cancels it by **dropping** this
/// future. By then the attempt owns a real `RTCPeerConnection` and
/// its DataChannel ([`crate::rtc::RtcLeafTransport::create_offer`]
/// installs the link before its first await) and, past the anchor's
/// answer, a dialog on the anchor.
///
/// So the cleanup belongs to a value that dies with the future.
/// Closing the RTC resources is **synchronous**, deliberately: the
/// frame that dropped the future goes on to release the bootstrap's
/// lock, and a successor granted that lock must not find its
/// predecessor's ICE agent still gathering and its channel still
/// open. Handing the accepted attempt back is a network round trip
/// and cannot be awaited from `Drop`, so it is spawned — the anchor
/// learns a moment later, which is the same ordering
/// [`LeafNode::close`] already uses.
///
/// Disarmed on the two paths that have already cleaned up
/// ([`abandon_attempt`] and [`LeafNode::close`]) and on success,
/// where the node — and its transport — belong to the caller.
struct ConnectGuard {
    inner: Rc<RefCell<Inner>>,
    transport: RtcLeafTransport,
    control: AnchorControlPlane,
    /// `0` until the anchor has accepted the attempt; there is
    /// nothing to hand back before that.
    dialog: Cell<u64>,
    armed: Cell<bool>,
}

impl ConnectGuard {
    fn new(
        inner: &Rc<RefCell<Inner>>,
        transport: &RtcLeafTransport,
        control: &AnchorControlPlane,
    ) -> Self {
        Self {
            inner: Rc::clone(inner),
            transport: transport.clone(),
            control: control.clone(),
            dialog: Cell::new(0),
            armed: Cell::new(true),
        }
    }

    /// The anchor accepted the attempt: a cancellation from here on
    /// owes it an `end_attempt`.
    fn accepted(&self, dialog: DialogId) {
        self.dialog.set(dialog);
    }

    /// The node reached its caller, or the failing branch has
    /// already handed everything back.
    fn disarm(&self) {
        self.armed.set(false);
    }
}

impl Drop for ConnectGuard {
    fn drop(&mut self) {
        if !self.armed.get() {
            return;
        }
        // The ticker and the inbound sink both hold `Weak`s, so they
        // stop on their own once this frame's strong references go.
        // `closed` is for anything that got a handle in between: a
        // cancelled attempt's node refuses rather than pumps.
        if let Ok(mut guard) = self.inner.try_borrow_mut() {
            guard.closed = true;
        }
        // Before this function returns, and therefore before the
        // lock: this is the whole ordering claim.
        self.transport.close_all();
        let dialog = self.dialog.get();
        if dialog != 0 {
            let control = self.control.clone();
            wasm_bindgen_futures::spawn_local(async move {
                let _ = control.end_attempt(dialog).await;
            });
        }
    }
}

/// The periodic tick: the control plane is serviced, deadlines and
/// reassembly expiry keep moving on an otherwise silent connection.
fn start_ticker(inner: Weak<RefCell<Inner>>) {
    wasm_bindgen_futures::spawn_local(async move {
        loop {
            gloo_timer_sleep(TICK_MS).await.ok();
            let Some(inner) = inner.upgrade() else {
                return;
            };
            if inner.try_borrow().is_ok_and(|guard| guard.closed) {
                return;
            }
            // A control-plane failure after connect is not fatal to
            // the node: the session outlives the bootstrap dialog,
            // and the anchor closing it is normal.
            let _ = service_control_plane(&inner).await;
            let stopped = {
                let Ok(mut guard) = inner.try_borrow_mut() else {
                    continue;
                };
                if guard.closed {
                    true
                } else {
                    guard
                        .node
                        .note_carriers(|peer| guard.transport.is_reliable(peer));
                    guard.pump();
                    guard.activity.notify();
                    false
                }
            };
            if stopped {
                return;
            }
            // After the borrow, so a listener that sends or closes
            // from here is doing so on an unborrowed node.
            dispatch_events(&inner);
            // And the re-attempt owner, for the same reason: it
            // spawns, and what it spawns takes the node.
            drive_retries(&inner);
        }
    });
}

/// Drain the trigger queue, decide once per peer, and start at most
/// one re-attempt each.
///
/// **This is the single owner.** Both sources file into
/// `retry_triggers` — the window's `online` listener and the
/// transport's ICE `disconnected` → `failed` watcher — and neither
/// acts; this drains, asks [`crate::retry::RetryPolicy`], and
/// spawns. Two callbacks that each started a re-attempt would be
/// two owners of one retry, and both firing for one network change
/// is the defect this row exists to catch.
///
/// Called from the ticker rather than from the callbacks so the
/// decision is never taken while the node is borrowed. The cost is
/// up to one tick of latency on a repair that is already waiting on
/// ICE.
fn drive_retries(inner: &Rc<RefCell<Inner>>) {
    let starts = {
        let Ok(mut guard) = inner.try_borrow_mut() else {
            return;
        };
        if guard.closed {
            return;
        }
        guard.harvest_ice_failures();
        let triggers: Vec<RetryTrigger> = guard.retry_triggers.borrow_mut().drain(..).collect();
        let now = clock::now();
        let mut starts: Vec<(NodeId, crate::clock::Deadline)> = Vec::new();
        for (source, peer) in triggers {
            // An `online` event belongs to every peer this leaf owns
            // a re-attempt for, not to one: the network came back,
            // and which pairs that repairs is a question about the
            // pairs. A peer-scoped ICE failure belongs to its peer.
            let peers: Vec<NodeId> = match peer {
                Some(peer) => vec![peer],
                None => guard.retry.owned_peers(),
            };
            for peer in peers {
                let interrupted = guard.direct_interrupted(peer);
                if let crate::retry::RetryDecision::Start(deadline) =
                    guard.retry.note(peer, source, now, interrupted)
                {
                    starts.push((peer, deadline));
                }
            }
        }
        starts
    };
    for (peer, deadline) in starts {
        let node = LeafNode {
            inner: Rc::clone(inner),
        };
        wasm_bindgen_futures::spawn_local(async move {
            node.re_attempt(peer, deadline).await;
        });
    }
}

/// The identity `connect` runs under.
///
/// Custodial when the host supplies one — the same shape as
/// `MeshNodeConfig::entity_keypair` — generated from the platform
/// CSPRNG otherwise. Both spellings are accepted because the page
/// and the TS wrapper disagree about casing elsewhere in this wave.
///
/// **A key that is present but unusable is a hard failure.** Falling
/// through to `generate()` is what made a dropped option look like a
/// leaf ignoring custody, and "two tabs sharing one identity" is an
/// exit criterion nobody can check if the fallback is silent.
fn identity_from(opts: &JsValue) -> Result<(LeafIdentity, Rc<EntityKeypair>), JsError> {
    let entity_hex = optional_string(opts, "entitySecretHex")
        .or_else(|| optional_string(opts, "entity_secret_hex"));
    let noise_hex = optional_string(opts, "noiseSecretHex")
        .or_else(|| optional_string(opts, "noise_secret_hex"));
    match (entity_hex, noise_hex) {
        (None, None) => {
            // The same two CSPRNG draws `LeafIdentity::generate`
            // makes, taken here because the org proof mint needs the
            // entity keypair SHARED (`Rc`) across every call while
            // `LeafIdentity` owns its own and offers no way to read a
            // scalar back out. One extra keypair per connect; never a
            // second secret.
            let entity = random32().map_err(js)?;
            let noise = random32().map_err(js)?;
            Ok((
                LeafIdentity::from_secrets(EntityKeypair::from_secret(entity), noise),
                Rc::new(EntityKeypair::from_secret(entity)),
            ))
        }
        (None, Some(_)) => Err(JsError::new(
            "noiseSecretHex was supplied without entitySecretHex: the Noise static \
             is not an identity, and generating the entity half beside an injected \
             Noise half would produce a node id the host did not choose",
        )),
        (Some(entity), noise) => {
            let entity = secret32(&entity, "entitySecretHex")?;
            let noise = match noise {
                Some(hex) => secret32(&hex, "noiseSecretHex")?,
                None => random32().map_err(js)?,
            };
            Ok((
                LeafIdentity::from_secrets(EntityKeypair::from_secret(entity), noise),
                Rc::new(EntityKeypair::from_secret(entity)),
            ))
        }
    }
}

/// A 32-byte secret from hex, or a failure naming the option.
fn secret32(hex: &str, key: &str) -> Result<[u8; 32], JsError> {
    crate::identity::unhex(hex)
        .map_err(|e| JsError::new(&format!("{key} is not hex: {e}")))?
        .try_into()
        .map_err(|_| JsError::new(&format!("{key} must be 32 bytes")))
}

fn random32() -> crate::error::Result<[u8; 32]> {
    let mut out = [0u8; 32];
    getrandom::fill(&mut out)
        .map_err(|e| LeafError::Identity(format!("no CSPRNG available: {e}")))?;
    Ok(out)
}

fn js(error: LeafError) -> JsError {
    JsError::new(&error.to_string())
}

fn require_string(opts: &JsValue, key: &str) -> Result<String, JsError> {
    optional_string(opts, key).ok_or_else(|| JsError::new(&format!("{key} is required")))
}

fn optional_string(opts: &JsValue, key: &str) -> Option<String> {
    js_sys::Reflect::get(opts, &JsValue::from_str(key))
        .ok()
        .and_then(|v| v.as_string())
}

fn optional_bool(opts: &JsValue, key: &str) -> Option<bool> {
    js_sys::Reflect::get(opts, &JsValue::from_str(key))
        .ok()
        .and_then(|v| v.as_bool())
}

/// A string option that refuses a present value of another type.
///
/// [`optional_string`] answers `None` for anything that is not a
/// string, which is the right reading for an absent option and the
/// wrong one for a *supplied* option of the wrong type: a caller
/// who wrote `streamId: 9` — the exact mistake the `u64`-as-string
/// rule exists to prevent — would silently get an allocated id
/// instead of the one their native handler dispatches on.
fn typed_string(opts: &JsValue, key: &str, expected: &str) -> Result<Option<String>, JsError> {
    let value = js_sys::Reflect::get(opts, &JsValue::from_str(key))
        .map_err(|_| JsError::new(&format!("{key} could not be read")))?;
    if value.is_undefined() || value.is_null() {
        return Ok(None);
    }
    value.as_string().map(Some).ok_or_else(|| {
        let actual = value.js_typeof().as_string().unwrap_or_default();
        JsError::new(&format!("{key} must be {expected}, not a {actual}"))
    })
}

/// A `u16` option, or a loud refusal.
///
/// `channelHash` used to be read with `as_f64()` and cast. Two
/// silent failures came out of that: the **string** the published
/// TypeScript type asked callers for read as `None` and became hash
/// 0 — a different channel — and `70_000` saturated to `65_535`
/// instead of being rejected. A hash the caller did not ask for is
/// worse than an error, so this is the only reader for it.
fn optional_u16(opts: &JsValue, key: &str) -> Result<Option<u16>, JsError> {
    let value = js_sys::Reflect::get(opts, &JsValue::from_str(key))
        .map_err(|_| JsError::new(&format!("{key} could not be read")))?;
    if value.is_undefined() || value.is_null() {
        return Ok(None);
    }
    let Some(number) = value.as_f64() else {
        let actual = value.js_typeof().as_string().unwrap_or_default();
        return Err(JsError::new(&format!(
            "{key} must be a number in 0..=65535, not a {actual}"
        )));
    };
    if !number.is_finite() || number.fract() != 0.0 || number < 0.0 || number > 65_535.0 {
        return Err(JsError::new(&format!(
            "{key} must be a whole number in 0..=65535, got {number}"
        )));
    }
    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
    Ok(Some(number as u16))
}

/// Everything `open_stream` reads from its options object.
///
/// One struct rather than four reads at each of the two call sites,
/// because the direct surface and the proxied one
/// ([`crate::leader_session::MeshSession::open_stream`]) reading the
/// same object two different ways is exactly the defect this
/// replaces.
pub(crate) struct StreamOptions {
    pub(crate) reliability: Reliability,
    pub(crate) label: String,
    /// The id the caller pinned, or `None` to let the node allocate.
    pub(crate) stream_id: Option<u64>,
    pub(crate) channel_hash: Option<u16>,
    /// The peer this stream addresses, or `None` for the anchor.
    ///
    /// The node's own `open_stream` has always been peer-addressed
    /// (`crate::node::LeafNode::open_stream` takes a `NodeId` and
    /// `route_outbound` decides routed vs direct); this boundary
    /// pinned it to the anchor, so a page could establish a direct
    /// leaf ↔ leaf session under §9 and then had nothing that could
    /// send a byte over it. The only leaf → peer traffic a page
    /// could cause was signalling, which the anchor's per-pair
    /// application-data counter excludes — so §10's first two parts
    /// were unreachable from a page as well.
    ///
    /// 16 hex digits, read through [`parse_peer_id`]: the same
    /// spelling `node_id_hex()` hands out and the four peer methods
    /// take. A decimal id is refused rather than accepted as a
    /// second spelling.
    pub(crate) peer: Option<u64>,
    /// `lossy: true` — fire-and-forget packets ride the session's
    /// unordered, zero-retransmit DataChannel ([`net_wire::carrier`]).
    pub(crate) lossy: bool,
}

impl StreamOptions {
    /// The options as JSON, `streamId` spelled the way
    /// [`LeafStream::stream_id_hex`] will report it.
    pub(crate) fn to_json(&self) -> String {
        let reliability = if self.reliability.is_reliable() {
            "reliable"
        } else {
            "fireAndForget"
        };
        let stream_id = self
            .stream_id
            .map_or_else(|| "null".to_string(), |id| format!("\"{id:016x}\""));
        let channel_hash = self
            .channel_hash
            .map_or_else(|| "null".to_string(), |hash| hash.to_string());
        // `peer` is spelled the way the boundary HANDS OUT node ids —
        // 16 lowercase hex digits — and is `null` for the anchor.
        // Reported rather than left implicit because this reader is
        // the only way a page can confirm the leaf read its peer id
        // at all, which is exactly what `effective_ice_servers` was
        // added for after Stage 5 dropped every `RTCIceServer`
        // silently.
        let peer = self
            .peer
            .map_or_else(|| "null".to_string(), |peer| format!("\"{peer:016x}\""));
        format!(
            "{{\"reliability\":\"{reliability}\",\"label\":{},\"streamId\":{stream_id},\
             \"channelHash\":{channel_hash},\"peer\":{peer},\"lossy\":{}}}",
            json_string(&self.label),
            self.lossy
        )
    }
}

/// Read `{ reliability?, reliable?, label?, streamId?, channelHash?,
/// peer? }`.
pub(crate) fn stream_options(opts: &JsValue) -> Result<StreamOptions, JsError> {
    let reliability = match typed_string(opts, "reliability", "\"reliable\" or \"fireAndForget\"")?
    {
        Some(spelling) => Reliability::parse(&spelling)
            .ok_or_else(|| JsError::new("reliability must be \"reliable\" or \"fireAndForget\""))?,
        None => match optional_bool(opts, "reliable") {
            Some(true) | None => Reliability::Reliable,
            Some(false) => Reliability::FireAndForget,
        },
    };
    let lossy = optional_bool(opts, "lossy").unwrap_or(false);
    if lossy && reliability.is_reliable() {
        return Err(JsError::new(
            "lossy: true needs reliability: \"fireAndForget\" — a reliable stream cannot ride \
             the lossy carrier",
        ));
    }
    Ok(StreamOptions {
        lossy,
        reliability,
        label: typed_string(opts, "label", "a string")?.unwrap_or_else(|| "app".to_string()),
        stream_id: match typed_string(opts, "streamId", "a decimal or 0x-hex string")? {
            Some(raw) => Some(parse_u64(&raw)?),
            None => None,
        },
        channel_hash: optional_u16(opts, "channelHash")?,
        peer: match typed_string(opts, "peer", "16 hex digits")? {
            Some(raw) => Some(parse_peer_id(&raw)?),
            None => None,
        },
    })
}

/// Read `iceServers` as what the web platform calls it: an array of
/// `RTCIceServer`, whose `urls` is a string or an array of them and
/// which carries `username`/`credential` for TURN.
///
/// `None` means the caller supplied **no** `iceServers` key at all,
/// which is what lets [`LeafNode::connect`] substitute the anchor's
/// announced STUN endpoint. `Some(vec![])` is an explicit empty
/// array — a caller saying "no ICE servers" — and is honoured as
/// given. The distinction is the whole of the Stage 6 default:
/// collapsing the two would either ignore an explicit choice or
/// deny a silent one.
///
/// Stage 5 read this with `as_string` on each element, so every
/// object a page passed — the only shape `RTCIceServer` has —
/// evaluated to nothing and the page's ICE configuration was
/// silently absent from the offer. A bare URL string is refused
/// rather than quietly accepted as a second spelling: one contract.
fn parse_ice_servers(opts: &JsValue) -> Result<Option<Vec<IceServer>>, JsError> {
    let value = js_sys::Reflect::get(opts, &JsValue::from_str("iceServers"))
        .map_err(|_| JsError::new("iceServers could not be read"))?;
    if value.is_undefined() || value.is_null() {
        return Ok(None);
    }
    let array = value
        .dyn_into::<js_sys::Array>()
        .map_err(|_| JsError::new("iceServers must be an array of RTCIceServer objects"))?;
    array
        .iter()
        .enumerate()
        .map(|(index, entry)| parse_ice_server(&entry, index))
        .collect::<Result<Vec<IceServer>, JsError>>()
        .map(Some)
}

fn parse_ice_server(entry: &JsValue, index: usize) -> Result<IceServer, JsError> {
    let urls_value = js_sys::Reflect::get(entry, &JsValue::from_str("urls"))
        .map_err(|_| JsError::new(&format!("iceServers[{index}] could not be read")))?;
    let urls = match urls_value.as_string() {
        Some(single) => vec![single],
        None => match urls_value.dyn_into::<js_sys::Array>() {
            Ok(list) => list
                .iter()
                .map(|url| {
                    url.as_string().ok_or_else(|| {
                        JsError::new(&format!(
                            "iceServers[{index}].urls must contain only strings"
                        ))
                    })
                })
                .collect::<Result<Vec<String>, JsError>>()?,
            Err(_) => {
                return Err(JsError::new(&format!(
                    "iceServers[{index}] must be an RTCIceServer object whose `urls` is a \
                     string or an array of strings"
                )))
            }
        },
    };
    if urls.is_empty() {
        return Err(JsError::new(&format!(
            "iceServers[{index}].urls is empty, which configures nothing"
        )));
    }
    Ok(IceServer {
        urls,
        username: optional_string(entry, "username"),
        credential: optional_string(entry, "credential"),
    })
}

/// The parsed ICE servers as JSON, for
/// [`LeafNode::effective_ice_servers`].
fn ice_servers_json(servers: &[IceServer]) -> String {
    let mut out = String::from("[");
    for (index, server) in servers.iter().enumerate() {
        if index > 0 {
            out.push(',');
        }
        out.push_str("{\"urls\":[");
        for (position, url) in server.urls.iter().enumerate() {
            if position > 0 {
                out.push(',');
            }
            out.push_str(&json_string(url));
        }
        out.push(']');
        if let Some(username) = &server.username {
            out.push_str(",\"username\":");
            out.push_str(&json_string(username));
        }
        if let Some(credential) = &server.credential {
            out.push_str(",\"credential\":");
            out.push_str(&json_string(credential));
        }
        out.push('}');
    }
    out.push(']');
    out
}

/// One JSON string literal, escaped — the same one-liner
/// `node.rs` and `leader_session.rs` use for the same job.
fn json_string(raw: &str) -> String {
    serde_json::Value::String(raw.to_string()).to_string()
}

/// A peer id in the spelling every surface here HANDS OUT: 16
/// lowercase hex digits, no prefix.
///
/// [`parse_u64`] reads a bare string as DECIMAL, which is right for
/// `streamId` and wrong for a node id — and the mismatch was not
/// theoretical: `node_id_hex()` emits `00366d403ce19dac`, a page
/// passed exactly that back, and the decimal reading refused it. So
/// the four peer methods parse the spelling their own callers were
/// given: 16 hex digits, or a `0x`-prefixed hex string, and nothing
/// else. A decimal node id is refused rather than accepted as a
/// second spelling — one contract, and `0009` meaning two different
/// nodes depending on which method read it is exactly the class of
/// defect the `u64`-as-string rule exists to prevent.
pub(crate) fn parse_peer_id(raw: &str) -> Result<u64, JsError> {
    let trimmed = raw.trim();
    let hex = trimmed
        .strip_prefix("0x")
        .or_else(|| trimmed.strip_prefix("0X"))
        .unwrap_or(trimmed);
    if hex.len() != 16 || !hex.chars().all(|c| c.is_ascii_hexdigit()) {
        return Err(JsError::new(&format!(
            "{raw:?} is not a peer id: a node id crosses this boundary as 16 hex digits, \
             the spelling `node_id_hex()` produces. A query descriptor's `nodeId` is an \
             exact DECIMAL string and has to be converted, not passed through"
        )));
    }
    u64::from_str_radix(hex, 16).map_err(|_| JsError::new(&format!("{raw:?} is not a peer id")))
}

/// A dialog id in the spelling every surface here HANDS OUT: 16
/// lowercase hex digits, the form `peer_offer`, `peer_accept_offer`
/// and `peer_candidate` put in their `dialog` field.
///
/// Separate from [`parse_peer_id`] for its message, not its rules. A
/// caller that passed a node id where a dialog belongs — the two are
/// the same shape — needs to be told which of the two was wrong, and
/// "is not a peer id" for a dialog argument is the kind of error text
/// that costs an afternoon.
pub(crate) fn parse_dialog_id(raw: &str) -> Result<u64, JsError> {
    let trimmed = raw.trim();
    let hex = trimmed
        .strip_prefix("0x")
        .or_else(|| trimmed.strip_prefix("0X"))
        .unwrap_or(trimmed);
    if hex.len() != 16 || !hex.chars().all(|c| c.is_ascii_hexdigit()) {
        return Err(JsError::new(&format!(
            "{raw:?} is not a dialog id: a dialog crosses this boundary as 16 hex digits, \
             the spelling the `dialog` field of `peerOffer` / `peerAcceptOffer` / \
             `peerCandidate` produces"
        )));
    }
    u64::from_str_radix(hex, 16).map_err(|_| JsError::new(&format!("{raw:?} is not a dialog id")))
}

/// A `u64` from a decimal or `0x`-prefixed hex string. The boundary
/// never takes a JS number for a `u64`.
fn parse_u64(raw: &str) -> Result<u64, JsError> {
    crate::bootstrap::parse_node_id(raw)
        .ok_or_else(|| JsError::new(&format!("{raw:?} is not a u64 (decimal or 0x-hex)")))
}

// ───────────── org-scoped calls and serves (Stage 4) ─────────────────

/// The default protected call lifetime, in nanoseconds (Owner Q1).
///
/// Used when the caller supplies no deadline — and a protected call's
/// lifetime is finite by contract: `deadlineMs` absent means THIS,
/// never "no deadline".
pub(crate) const ORG_DEFAULT_LIVE_NS: u64 = 300 * 1_000_000_000;

/// The provider's maximum protected call lifetime, in nanoseconds
/// (Owner Q1). An explicit request beyond it is refused at opening,
/// never clamped.
pub(crate) const ORG_MAX_LIVE_NS: u64 = 3600 * 1_000_000_000;

/// The credential clock-skew ceiling, in seconds — the same 300 s
/// `MAX_TOKEN_CLOCK_SKEW_SECS` the org authority enforces.
pub(crate) const ORG_SKEW_SECS: u64 = 300;

/// The eight org verbs, at the boundary.
///
/// `callOrg` / `callOrgStreaming` / `callOrgClientStream` /
/// `callOrgDuplex` and `serveOrg` / `serveOrgStreaming` /
/// `serveOrgClientStream` / `serveOrgDuplex` on [`LeafNode`] and
/// [`crate::leader_session::MeshSession`], identical names on both.
/// Every call shape runs the same admission (the streaming proof
/// kinds and the session fence included) and every handle surfaces
/// the same frozen error vocabulary item by item: an opening refusal
/// is `admission-denied` with its coarse reason, a midstream
/// revocation is the stream's final `admission-denied` (`denied`),
/// and deadline/cancel retirement is `timeout` / `cancelled`.
///
/// ## The suspension and closure contract
///
/// Deadlines are **absolute** (`deadline_ns` is stamped at opening):
/// a frozen tab gets no lease extension, and on wake an overdue call
/// retires with its deadline terminal. There is **no automatic
/// resume** — a retired call is never transparently re-opened;
/// re-opening is a fresh call with a fresh proof and MAY repeat
/// effects. Node or tab close retires ownership: pending calls fail
/// typed, and dropping one caller handle emits exactly one CANCEL.
///
/// ## Errors across this boundary
///
/// Rejections carry [`crate::error::LeafError`]'s `Display` text; an
/// admission denial is `rpc: refused (9): <coarse>` where `<coarse>`
/// is exactly `denied`, `not-supported` or `unavailable`. Stream
/// terminals cross as a final **item** (`done` with an `error`
/// object: `kind`, `message`, and `coarse` on `admission-denied`),
/// and the TypeScript wrapper throws that typed error at the
/// terminal item — idiomatic `for await`.
///
/// One credential set, two readers: the four call verbs read it from
/// their options object, and a leader mints for a proxied follower
/// from the credential wire bytes the follower sent over the proxy
/// channel.
pub(crate) struct OrgCallCredentials {
    /// The caller's membership certificate wire bytes (156).
    pub(crate) membership: Bytes,
    /// The dispatcher grant wire bytes (185).
    pub(crate) dispatcher: Bytes,
    /// The capability grant wire bytes (318), when the call is
    /// granted rather than same-org.
    pub(crate) capability_grant: Option<Bytes>,
    /// The org the caller acts for, 64 hex.
    pub(crate) acting_org: String,
    /// The provider's owner org, 64 hex.
    pub(crate) provider_owner_org: String,
    /// The provider's **entity id**, 64 hex.
    ///
    /// The provider is pinned by entity, and the transport peer is
    /// the R1 derivation [`crate::org::EntityId::node_id`] of it —
    /// never a separately-supplied node id, which would unpin the
    /// provider the call binding signs for.
    pub(crate) provider: String,
    /// The proof's own validity, seconds from now. The credential
    /// windows may shorten the call further.
    pub(crate) proof_ttl_secs: Option<u64>,
}

/// Everything the four call verbs read from their options object.
///
/// One struct and one reader for all four verbs and both surfaces,
/// the [`StreamOptions`] discipline: a supplied option of the wrong
/// type is refused loudly, never defaulted past.
pub(crate) struct OrgCallOptions {
    /// The proofs and the provider pin.
    pub(crate) credentials: OrgCallCredentials,
    /// The caller's deadline in milliseconds from now. Absent is
    /// [`ORG_DEFAULT_LIVE_NS`], never "none"; an explicit request
    /// beyond [`ORG_MAX_LIVE_NS`] is refused at opening.
    pub(crate) deadline_ms: Option<u64>,
    /// The response-direction flow-control window (SS/DX).
    /// `Some(0)` is refused — it deadlocks the response pump.
    pub(crate) stream_window_initial: Option<u32>,
    /// The upload-direction flow-control window (CS/DX). `Some(0)`
    /// is refused — it deadlocks `send`.
    pub(crate) request_window_initial: Option<u32>,
}

impl OrgCallOptions {
    /// The absolute deadline these options resolve to.
    ///
    /// Absolute unix nanoseconds, stamped ONCE here: a frozen tab's
    /// call keeps this deadline through the whole suspension — the
    /// suspension/closure contract above, at the one place it can be
    /// honoured.
    pub(crate) fn deadline_ns(&self) -> u64 {
        let span_ns = self
            .deadline_ms
            .map(|ms| ms.saturating_mul(1_000_000))
            .unwrap_or(ORG_DEFAULT_LIVE_NS);
        clock::now_unix_nanos().saturating_add(span_ns)
    }

    /// Whether the requested lifetime is inside the provider's cap.
    ///
    /// Refused, never clamped: a caller that asked for a year gets an
    /// error, not a silently shorter call.
    pub(crate) fn within_provider_cap(&self) -> Result<(), JsError> {
        let span_ns = self
            .deadline_ms
            .map(|ms| ms.saturating_mul(1_000_000))
            .unwrap_or(ORG_DEFAULT_LIVE_NS);
        if span_ns > ORG_MAX_LIVE_NS {
            return Err(JsError::new(&format!(
                "deadlineMs asks for {span_ns}ns of protected call lifetime; the provider cap \
                 is {ORG_MAX_LIVE_NS}ns and an explicit request beyond it is refused, not clamped"
            )));
        }
        Ok(())
    }
}

/// Everything the four serve verbs read from their options object.
pub(crate) struct OrgServeOptions {
    /// This node's owner org, 64 hex — the org whose members are
    /// `same-org` callers.
    pub(crate) owner_org: String,
}

/// Read `{ credentials: {...}, deadlineMs?, streamWindowInitial?,
/// requestWindowInitial? }`.
pub(crate) fn org_call_options(opts: &JsValue) -> Result<OrgCallOptions, JsError> {
    let credentials = js_sys::Reflect::get(opts, &JsValue::from_str("credentials"))
        .map_err(|_| JsError::new("credentials could not be read"))?;
    if !credentials.is_object() {
        return Err(JsError::new(
            "credentials is required and must be an object",
        ));
    }
    let credentials = OrgCallCredentials {
        membership: Bytes::from(byte_field(&credentials, "membership", true)?.unwrap_or_default()),
        dispatcher: Bytes::from(byte_field(&credentials, "dispatcher", true)?.unwrap_or_default()),
        capability_grant: byte_field(&credentials, "capabilityGrant", false)?.map(Bytes::from),
        acting_org: require_string(&credentials, "actingOrg")?,
        provider_owner_org: require_string(&credentials, "providerOwnerOrg")?,
        provider: require_string(&credentials, "provider")?,
        proof_ttl_secs: optional_u64_ms(&credentials, "proofTtlSecs", "seconds")?,
    };
    Ok(OrgCallOptions {
        credentials,
        deadline_ms: optional_u64_ms(opts, "deadlineMs", "milliseconds")?,
        stream_window_initial: optional_window(opts, "streamWindowInitial")?,
        request_window_initial: optional_window(opts, "requestWindowInitial")?,
    })
}

/// Read `{ ownerOrg }`.
pub(crate) fn org_serve_options(opts: &JsValue) -> Result<OrgServeOptions, JsError> {
    Ok(OrgServeOptions {
        owner_org: require_string(opts, "ownerOrg")?,
    })
}

/// A `Uint8Array` option — or a loud refusal.
///
/// Byte fields are the proofs themselves: a string here is a
/// different wire object, and the [`parse_ice_servers`] lesson says
/// a silently-ignored caller input is worse than an error.
fn byte_field(opts: &JsValue, key: &str, required: bool) -> Result<Option<Vec<u8>>, JsError> {
    let value = js_sys::Reflect::get(opts, &JsValue::from_str(key))
        .map_err(|_| JsError::new(&format!("{key} could not be read")))?;
    if value.is_undefined() || value.is_null() {
        return if required {
            Err(JsError::new(&format!(
                "{key} is required and must be a Uint8Array"
            )))
        } else {
            Ok(None)
        };
    }
    let actual = value.js_typeof().as_string().unwrap_or_default();
    let array = value
        .dyn_into::<js_sys::Uint8Array>()
        .map_err(|_| JsError::new(&format!("{key} must be a Uint8Array, not a {actual}")))?;
    Ok(Some(array.to_vec()))
}

/// A whole-number option in `0..`, or a loud refusal — the
/// [`optional_u16`] discipline at a wider bound.
fn optional_u64_ms(opts: &JsValue, key: &str, unit: &str) -> Result<Option<u64>, JsError> {
    let value = js_sys::Reflect::get(opts, &JsValue::from_str(key))
        .map_err(|_| JsError::new(&format!("{key} could not be read")))?;
    if value.is_undefined() || value.is_null() {
        return Ok(None);
    }
    let Some(number) = value.as_f64() else {
        let actual = value.js_typeof().as_string().unwrap_or_default();
        return Err(JsError::new(&format!(
            "{key} must be a whole number of {unit}, not a {actual}"
        )));
    };
    if !number.is_finite() || number.fract() != 0.0 || number < 0.0 {
        return Err(JsError::new(&format!(
            "{key} must be a whole number of {unit}, got {number}"
        )));
    }
    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
    Ok(Some(number as u64))
}

/// A flow-control window option — `None` absent, `Some(n >= 1)`, and
/// `Some(0)` refused exactly as the native seams refuse it: "send
/// must await a credit that can never arrive".
///
/// Both exact spellings the boundary sees are read — the TS type's
/// whole NUMBER and the boundary's u64-style decimal STRING — and
/// nothing else. (A string read as `as_f64()` would silently become
/// absent/zero and turn every windowed open into a `ZeroWindow`
/// failure, which is exactly the defect this dual read closes.) `0`
/// is refused loudly in either spelling.
fn optional_window(opts: &JsValue, key: &str) -> Result<Option<u32>, JsError> {
    let value = js_sys::Reflect::get(opts, &JsValue::from_str(key))
        .map_err(|_| JsError::new(&format!("{key} could not be read")))?;
    if value.is_undefined() || value.is_null() {
        return Ok(None);
    }
    let number = match value.as_f64() {
        Some(number) => number,
        None => match value.as_string() {
            // The decimal-string spelling.
            Some(raw) => raw.trim().parse::<f64>().map_err(|_| {
                JsError::new(&format!(
                    "{key} must be a whole number in 1..=4294967295 (or its decimal string), \
                     got {raw:?}"
                ))
            })?,
            None => {
                let actual = value.js_typeof().as_string().unwrap_or_default();
                return Err(JsError::new(&format!(
                    "{key} must be a whole number in 1..=4294967295 (or its decimal string), \
                     not a {actual}"
                )));
            }
        },
    };
    if !number.is_finite() || number.fract() != 0.0 || number < 1.0 || number > 4_294_967_295.0 {
        return Err(JsError::new(&format!(
            "{key} must be a whole number in 1..=4294967295, got {number}; absent means \
             unbounded and 0 would deadlock the peer awaiting a credit"
        )));
    }
    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
    Ok(Some(number as u32))
}

/// A 32-byte identity or org id from 64 hex — or a loud refusal.
fn hex32(raw: &str, what: &str) -> Result<[u8; 32], JsError> {
    let bytes = crate::identity::unhex(raw)
        .map_err(|e| JsError::new(&format!("{what} is not hex: {e}")))?;
    bytes.try_into().map_err(|bytes: Vec<u8>| {
        JsError::new(&format!(
            "{what} must be 32 bytes (64 hex digits), got {} bytes",
            bytes.len()
        ))
    })
}

/// The `same-org` | `granted` access selector, or a loud refusal.
fn org_access(raw: &str) -> Result<crate::rpc_serve::ServeAccess, JsError> {
    match raw {
        "same-org" => Ok(crate::rpc_serve::ServeAccess::SameOrg),
        "granted" => Ok(crate::rpc_serve::ServeAccess::Granted),
        other => Err(JsError::new(&format!(
            "access must be \"same-org\" or \"granted\", got {other:?}"
        ))),
    }
}

/// The coarse reason an `admission-denied` terminal carries, spelled
/// exactly as the TypeScript `OrgAdmissionDeniedError.coarse` type.
///
/// The wire body is the one-byte [`crate::org::CoarseAdmissionReason`]
/// (0 denied, 1 not-supported, 2 unavailable) — "denial is not a
/// credential oracle", so nothing finer crosses. An undecodable byte
/// fails to `denied`, the restrictive reading.
pub(crate) fn coarse_text(body: &[u8]) -> &'static str {
    match body.first() {
        Some(1) => "not-supported",
        Some(2) => "unavailable",
        _ => "denied",
    }
}

/// The error object of a terminal **item**, or `None` for a
/// completion.
///
/// Frozen `kind` vocabulary: `admission-denied` (with `coarse`),
/// `timeout`, `cancelled`, `revoked`, `leader-lost`, `session-lost`,
/// `indeterminate`, `refused` (with `status`), `internal`,
/// `malformed`. `message` is always the [`LeafError`] `Display`
/// spelling the TS wrapper's `parseRpcFailure` already knows.
pub(crate) fn terminal_error_json(terminal: &crate::rpc_stream::StreamTerminal) -> Option<String> {
    use crate::rpc_stream::{RetireReason, StreamTerminal};
    use crate::rpc_wire::RpcStatus;
    use serde_json::Value;
    let mut map = serde_json::Map::new();
    match terminal {
        StreamTerminal::Completed { .. } => return None,
        StreamTerminal::Refused { status, body } => {
            let status = *status;
            let coarse = status == RpcStatus::AdmissionDenied;
            let message = if coarse {
                format!("rpc: refused ({}): {}", status.to_wire(), coarse_text(body))
            } else {
                format!(
                    "rpc: refused ({}): {}",
                    status.to_wire(),
                    String::from_utf8_lossy(body)
                )
            };
            let kind = match status {
                RpcStatus::AdmissionDenied => "admission-denied",
                RpcStatus::Timeout => "timeout",
                RpcStatus::Cancelled => "cancelled",
                RpcStatus::Internal => "internal",
                RpcStatus::UnknownVersion => "malformed",
                _ => "refused",
            };
            // The follower-armed deadline's one spelling (the
            // `errors.ts` indeterminate class pins this text): the
            // work may already have executed and was not retried.
            let mut kind = kind;
            let mut message = message;
            let mut deadline_ms = None;
            if kind == "timeout" {
                let text = String::from_utf8_lossy(body);
                if let Some(rest) = text.strip_prefix("the local deadline of ") {
                    if let Some((millis, _)) = rest.split_once("ms elapsed") {
                        if let Ok(millis) = millis.parse::<u64>() {
                            kind = "indeterminate";
                            message = format!("rpc: {text}");
                            deadline_ms = Some(millis);
                        }
                    }
                }
            }
            map.insert("kind".into(), Value::from(kind));
            map.insert("message".into(), Value::from(message));
            if coarse {
                map.insert("coarse".into(), Value::from(coarse_text(body)));
            }
            if kind == "refused" {
                map.insert("status".into(), Value::from(status.to_wire()));
            }
            if let Some(millis) = deadline_ms {
                map.insert("deadlineMs".into(), Value::from(millis));
            }
        }
        StreamTerminal::Retired { reason } => {
            let reason = *reason;
            // §4.3 governs the wire; this arm is the LOCAL retirement
            // observable. `NodeClosed` and `Replaced` retire as
            // `cancelled` (their wire mapping); `ResourceExhausted`
            // is the byte-budget retirement whose precise observable
            // is `admission-denied` / `unavailable`.
            let (kind, message) = match reason {
                RetireReason::Timeout => {
                    ("timeout", "rpc: the call's deadline elapsed".to_string())
                }
                RetireReason::Cancelled => ("cancelled", "rpc: the call was cancelled".to_string()),
                RetireReason::Revoked => (
                    "revoked",
                    "org: the call's credentials were revoked".to_string(),
                ),
                RetireReason::SessionLost => (
                    "session-lost",
                    "rpc: the session carrying the call went away".to_string(),
                ),
                RetireReason::LeaderLost => (
                    "leader-lost",
                    "rpc: the leader holding the call was replaced".to_string(),
                ),
                RetireReason::NodeClosed => (
                    "cancelled",
                    "rpc: the node running the call was closed".to_string(),
                ),
                RetireReason::Replaced => (
                    "cancelled",
                    "rpc: the peer session was replaced".to_string(),
                ),
                RetireReason::ResourceExhausted => (
                    "admission-denied",
                    "rpc: refused (9): unavailable".to_string(),
                ),
            };
            map.insert("kind".into(), Value::from(kind));
            map.insert("message".into(), Value::from(message));
            if reason == RetireReason::ResourceExhausted {
                map.insert("coarse".into(), Value::from("unavailable"));
            }
        }
    }
    Some(Value::Object(map).to_string())
}

/// The `retired` promise's resolution: one of the frozen
/// [`OrgRetireReason`] strings, exactly.
///
/// `timeout` | `cancelled` | `revoked` | `session-lost` |
/// `leader-lost` | `node-closed` | `replaced`. A byte-budget
/// retirement (`resource-exhausted`) delivers `cancelled`; its
/// precise observable is the terminal item (`admission-denied`,
/// coarse `unavailable`).
pub(crate) fn retire_reason_text(reason: crate::rpc_stream::RetireReason) -> &'static str {
    use crate::rpc_stream::RetireReason;
    match reason {
        RetireReason::Timeout => "timeout",
        RetireReason::Cancelled => "cancelled",
        RetireReason::Revoked => "revoked",
        RetireReason::SessionLost => "session-lost",
        RetireReason::LeaderLost => "leader-lost",
        RetireReason::NodeClosed => "node-closed",
        RetireReason::Replaced => "replaced",
        RetireReason::ResourceExhausted => "cancelled",
    }
}

// ──────────── org handles, verbs, and handler trampolines ────────────

/// One admitted call parked for its JS handler.
struct PendingServe {
    /// Which JS handler this call's service registered.
    handler: js_sys::Function,
    /// How many arguments the handler takes and what it resolves.
    shape: HandlerShape,
    /// The admitted call, shared with the sink/stream handles the
    /// handler receives.
    call: Rc<ServeCallState>,
}

/// How one serve verb's JS handler is invoked.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HandlerShape {
    /// `(caller, request) -> Promise<Uint8Array>`.
    Unary,
    /// `(caller, request, sink) -> Promise<void>`.
    Streaming,
    /// `(caller, requests) -> Promise<Uint8Array>`.
    ClientStream,
    /// `(caller, requests, sink) -> Promise<void>`.
    Duplex,
}

/// One admitted serve call plus its once-only completion flag.
///
/// The flag exists because two parties may complete the same call —
/// the handler's returned promise and the sink's `close()` — and the
/// terminal frame is sent exactly once.
pub(crate) struct ServeCallState {
    /// The lifecycle's handle: zero node-state borrows, so it is safe
    /// to hold across the JS callbacks this side schedules.
    call: Rc<dyn OrgServeCall>,
    /// Whether a `finish` has been issued.
    finished: Cell<bool>,
}

impl ServeCallState {
    /// Complete the call once; the second completion is dropped.
    fn finish_once(&self, result: crate::rpc_wire::StreamHandlerResult) {
        if !self.finished.replace(true) {
            self.call.finish(result);
        }
    }
}

/// Where a caller-side org call's bytes flow.
pub(crate) enum OrgWhere {
    /// The node in this tab.
    Node {
        /// The node's shared interior.
        inner: Rc<RefCell<Inner>>,
        /// The sans-IO call guard. Its `Drop` emits exactly one
        /// CANCEL unless the exactly-once flag already fired (an
        /// explicit `cancel`, or a typed retirement at node close).
        call: crate::rpc_stream::CallHandle,
    },
    /// A call proxied through the tab that holds the lock.
    Proxy(crate::leader_session::ProxyOrgCall),
}

/// One org call's JS-side state: its drive target, its latched
/// terminal and its settled flag.
pub(crate) struct OrgCall {
    /// Where the bytes flow.
    pub(crate) where_: OrgWhere,
    /// The terminal, latched at the source exactly once and held so
    /// `finish`, `next`, and every handle [`OrgDuplexCallHandle::stream`]
    /// mints over this call agree on it.
    terminal: RefCell<Option<crate::rpc_stream::StreamTerminal>>,
    /// Whether a terminal has been delivered to a consumer. Pushes
    /// and half-closes refuse from here on — the terminal itself
    /// stays latched above and is re-delivered on every later poll.
    settled: Cell<bool>,
}

/// What one poll of an org call produced.
pub(crate) enum OrgPoll {
    /// One response item.
    Item(Bytes),
    /// The call's terminal. Latched at the source on first sight and
    /// re-delivered to every consumer: one call can be read by
    /// `finish` and by every handle `stream()` mints over the same
    /// `OrgCall`, and they all observe this same typed terminal.
    Terminal(crate::rpc_stream::StreamTerminal),
    /// Nothing yet — poll again after the next pump.
    Pending,
}

impl OrgCall {
    /// Wrap a direct node call.
    pub(crate) fn direct(inner: Rc<RefCell<Inner>>, call: crate::rpc_stream::CallHandle) -> Self {
        Self {
            where_: OrgWhere::Node { inner, call },
            terminal: RefCell::new(None),
            settled: Cell::new(false),
        }
    }

    /// Wrap a proxied call.
    pub(crate) fn proxied(call: crate::leader_session::ProxyOrgCall) -> Self {
        Self {
            where_: OrgWhere::Proxy(call),
            terminal: RefCell::new(None),
            settled: Cell::new(false),
        }
    }

    /// The wire call id, where one is minted locally.
    #[allow(dead_code)]
    pub(crate) fn call_id(&self) -> Option<u64> {
        match &self.where_ {
            OrgWhere::Node { call, .. } => Some(call.call_id),
            OrgWhere::Proxy(_) => None,
        }
    }

    /// Poll for the next item or the terminal.
    ///
    /// The pull discipline the sans-IO lifecycle is built on: polled
    /// right after each pump and on the ticker as the backstop. The
    /// terminal is latched here on first sight and re-delivered from
    /// the latch on every later poll — an over-poll, or a second
    /// consumer on a shared duplex handle, observes the SAME typed
    /// terminal. An earlier `settled` short-circuit answered those
    /// polls with a fabricated `Completed { body: [] }`, which
    /// presented a `Retired { Revoked }`, an `AdmissionDenied` or any
    /// refusal as a clean end-of-stream at the JS boundary.
    pub(crate) async fn next_outcome(&self) -> Result<OrgPoll, JsError> {
        if let Some(t) = self.terminal.borrow().clone() {
            return Ok(OrgPoll::Terminal(t));
        }
        let got = match &self.where_ {
            OrgWhere::Node { inner, call } => {
                let call_id = call.call_id;
                with_node(inner, |guard| {
                    if let Some(body) = guard.node.org_call_next(call_id) {
                        OrgPoll::Item(body)
                    } else if let Some(terminal) = guard.node.org_call_terminal(call_id) {
                        OrgPoll::Terminal(terminal)
                    } else {
                        OrgPoll::Pending
                    }
                })
            }
            OrgWhere::Proxy(proxy) => {
                let polled = proxy.poll().await;
                // LEAF-1, concurrent half (§23 audit): another consumer
                // may have latched the terminal while this poll was in
                // flight. The relay releases a call with its terminal
                // (LEAF-13), so this poll's answer is then `no_such_call`
                // — which must not surface as a DIFFERENT terminal. Items
                // were ordered before the terminal and still deliver.
                let latched = self.terminal.borrow().clone();
                match (polled, latched) {
                    (Ok(OrgPoll::Item(body)), _) => OrgPoll::Item(body),
                    (_, Some(terminal)) => return Ok(OrgPoll::Terminal(terminal)),
                    (polled, None) => polled?,
                }
            }
        };
        if let OrgPoll::Terminal(terminal) = &got {
            self.latch(terminal.clone());
        }
        Ok(got)
    }

    /// Push one upload item.
    ///
    /// **Backpressure (core's `send().await` permit semantics in
    /// pull form):** one credit per item frame. With
    /// `requestWindowInitial` set and no credit the push TAKES
    /// NOTHING and this promise stays **pending**, retrying on the
    /// pump cadence as `REQUEST_GRANT`s arrive — it resolves only as
    /// grants arrive, exactly like the native sink's await.
    pub(crate) async fn send(&self, payload: &[u8], what: &str) -> Result<(), JsError> {
        loop {
            if self.settled.get() {
                return Err(sink_error(crate::rpc_stream::SinkError::Closed, what));
            }
            let outcome = match &self.where_ {
                OrgWhere::Node { inner, call } => {
                    let call_id = call.call_id;
                    with_node(inner, |guard| guard.node.org_call_send(call_id, payload))
                }
                OrgWhere::Proxy(proxy) => {
                    // The leader's `OrgSend` arm holds its reply
                    // under the same rule, so this await is the
                    // pending promise.
                    return proxy.send(payload, what).await;
                }
            };
            match outcome {
                Ok(()) => return Ok(()),
                Err(crate::rpc_stream::SinkError::WouldBlock) => {
                    gloo_timer_sleep(TICK_MS).await.ok();
                }
                Err(error) => return Err(sink_error(error, what)),
            }
        }
    }

    /// Half-close the upload direction (CS finish, DX `finishSending`).
    ///
    /// The end frame is one more item frame: it pays the same credit
    /// and parks the same way [`Self::send`] does.
    pub(crate) async fn finish_sending(&self, what: &str) -> Result<(), JsError> {
        loop {
            if self.settled.get() {
                return Err(sink_error(crate::rpc_stream::SinkError::Closed, what));
            }
            let outcome = match &self.where_ {
                OrgWhere::Node { inner, call } => {
                    let call_id = call.call_id;
                    with_node(inner, |guard| guard.node.org_call_finish_sending(call_id))
                }
                OrgWhere::Proxy(proxy) => return proxy.finish_sending(what).await,
            };
            match outcome {
                Ok(()) => return Ok(()),
                Err(crate::rpc_stream::SinkError::WouldBlock) => {
                    gloo_timer_sleep(TICK_MS).await.ok();
                }
                Err(error) => return Err(sink_error(error, what)),
            }
        }
    }

    /// Cancel the call: exactly one CANCEL on the wire, a terminal
    /// `Retired { Cancelled }` latched locally.
    ///
    /// The latch is written HERE, not left to the source poll: a
    /// consumer that polls after a cancel must observe the typed
    /// `Cancelled` terminal, never a completion. The node latches the
    /// same terminal on its side (`org_call_cancel`), so the two
    /// halves agree.
    pub(crate) fn cancel(&self) {
        self.settled.set(true);
        self.latch(crate::rpc_stream::StreamTerminal::Retired {
            reason: crate::rpc_stream::RetireReason::Cancelled,
        });
        match &self.where_ {
            OrgWhere::Node { inner, call } => {
                let call_id = call.call_id;
                with_node(inner, |guard| {
                    guard.node.org_call_cancel(call_id);
                });
            }
            OrgWhere::Proxy(proxy) => proxy.cancel(),
        }
    }

    /// Latch the call's terminal. First writer wins: the source's own
    /// terminal is never overwritten by a later local event, and a
    /// `cancel` after the fact cannot rename it.
    fn latch(&self, terminal: crate::rpc_stream::StreamTerminal) {
        let mut held = self.terminal.borrow_mut();
        if held.is_none() {
            *held = Some(terminal);
        }
    }

    /// Mark the terminal delivered — pushes and half-closes refuse
    /// from here on. The terminal itself stays latched and readable:
    /// `next`/`finish` over-polls are answered from the latch.
    pub(crate) fn settle(&self) {
        self.settled.set(true);
    }
}

/// The typed rejection for a call-level nRPC failure.
///
/// The admission coarse is rendered as the pinned token
/// (`denied` / `not-supported` / `unavailable`) whether it arrived
/// as the wire's one-byte body or already as text, so the direct and
/// proxied surfaces reject **byte-identically** and the TS parser
/// classifies one spelling.
pub(crate) fn rpc_error_rejection(error: crate::error::RpcError) -> JsError {
    if let crate::error::RpcError::Refused { status, message } = &error {
        if *status == crate::rpc_wire::RpcStatus::AdmissionDenied.to_wire() {
            return JsError::new(&format!(
                "rpc: refused (9): {}",
                coarse_text(message.as_bytes())
            ));
        }
    }
    js(LeafError::Rpc(error))
}

/// The `SinkError` refusals, as the boundary spells them.
///
/// `Closed` is "the sink's typed closed refusal" of the handler-drop
/// contract: after retirement every push refuses here rather than
/// landing on a call that is already terminal.
pub(crate) fn sink_error(error: crate::rpc_stream::SinkError, what: &str) -> JsError {
    match error {
        crate::rpc_stream::SinkError::Closed => {
            JsError::new(&format!("org: {what} is closed: the call was retired"))
        }
        crate::rpc_stream::SinkError::ResourceExhausted => JsError::new(&format!(
            "org: {what} is closed: the call's byte budget refused the item and retired the call"
        )),
        crate::rpc_stream::SinkError::Mint(mint) => JsError::new(&format!(
            "org: {what} cannot open: the signed opening was not minted: {mint:?}"
        )),
        crate::rpc_stream::SinkError::WouldBlock => JsError::new(&format!(
            "org: {what} is parked awaiting request credit (requestWindowInitial); the send \
             retries as REQUEST_GRANTs arrive and this refusal is only for callers outside the \
             retry loop"
        )),
    }
}

/// The `next()`/`finish()` item objects, as plain JS objects.
fn org_stream_item(value: Uint8Array) -> Result<JsValue, JsError> {
    let object = js_sys::Object::new();
    js_sys::Reflect::set(
        &object,
        &JsValue::from_str("done"),
        &JsValue::from_bool(false),
    )
    .map_err(|_| JsError::new("done could not be set"))?;
    js_sys::Reflect::set(&object, &JsValue::from_str("value"), &value)
        .map_err(|_| JsError::new("value could not be set"))?;
    Ok(object.into())
}

/// `{ done: true }` — a clean end-of-stream.
fn org_stream_end() -> Result<JsValue, JsError> {
    let object = js_sys::Object::new();
    js_sys::Reflect::set(
        &object,
        &JsValue::from_str("done"),
        &JsValue::from_bool(true),
    )
    .map_err(|_| JsError::new("done could not be set"))?;
    Ok(object.into())
}

/// `{ done: true, value }` — a terminal that carries a final body.
fn org_stream_end_value(value: &[u8]) -> Result<JsValue, JsError> {
    let object = js_sys::Object::new();
    js_sys::Reflect::set(
        &object,
        &JsValue::from_str("done"),
        &JsValue::from_bool(true),
    )
    .map_err(|_| JsError::new("done could not be set"))?;
    js_sys::Reflect::set(
        &object,
        &JsValue::from_str("value"),
        &Uint8Array::from(value),
    )
    .map_err(|_| JsError::new("value could not be set"))?;
    Ok(object.into())
}

/// `{ done: true, error: {...} }` — the typed terminal error item.
fn org_stream_end_error(error_json: &str) -> Result<JsValue, JsError> {
    let object = js_sys::Object::new();
    js_sys::Reflect::set(
        &object,
        &JsValue::from_str("done"),
        &JsValue::from_bool(true),
    )
    .map_err(|_| JsError::new("done could not be set"))?;
    let error = js_sys::JSON::parse(error_json)
        .map_err(|_| JsError::new("the terminal error did not encode"))?;
    js_sys::Reflect::set(&object, &JsValue::from_str("error"), &error)
        .map_err(|_| JsError::new("error could not be set"))?;
    Ok(object.into())
}

/// Turn a terminal into the `next()` item — or `None` for the body
/// carriers (`finish`, and a stream's final value).
fn terminal_stream_item(
    terminal: &crate::rpc_stream::StreamTerminal,
) -> Option<Result<JsValue, JsError>> {
    use crate::rpc_stream::StreamTerminal;
    match terminal {
        StreamTerminal::Completed { .. } => None,
        other => {
            let json = terminal_error_json(other).unwrap_or_else(|| {
                r#"{"kind":"internal","message":"rpc: the call ended without a terminal"}"#
                    .to_string()
            });
            Some(org_stream_end_error(&json))
        }
    }
}

/// The typed rejection a terminal produces for `finish()`.
pub(crate) fn terminal_js_error(terminal: &crate::rpc_stream::StreamTerminal) -> JsError {
    let json = terminal_error_json(terminal).unwrap_or_default();
    let message = serde_json::from_str::<serde_json::Value>(&json)
        .ok()
        .and_then(|value| {
            value
                .get("message")
                .and_then(|m| m.as_str())
                .map(str::to_string)
        })
        .unwrap_or_else(|| "rpc: the call ended without a terminal".to_string());
    JsError::new(&message)
}

/// The result of a JS handler's promise, mapped to the wire's
/// handler-result vocabulary.
fn handler_refusal(message: &str) -> crate::rpc_wire::StreamHandlerResult {
    use crate::rpc_wire::{RpcStatus, StreamHandlerResult};
    // `refused (<status>): <message>` is the leaf taxonomy's own
    // `Display` spelling for a typed refusal — the handler may refuse
    // in those words and the caller sees exactly that status.
    if let Some(rest) = message.strip_prefix("refused (") {
        if let Some((status, text)) = rest.split_once("): ") {
            if let Ok(status) = status.parse::<u16>() {
                return StreamHandlerResult::Err(RpcStatus::from_wire(status), text.to_string());
            }
        }
    }
    StreamHandlerResult::Err(RpcStatus::Internal, message.to_string())
}

/// File admitted calls and schedule their dispatch.
///
/// The trampoline **defers**: this closure runs inside the pump that
/// admitted the call, and the [`with_node`] rule says a JS callback
/// runs with no borrow held. The spawned drain is that gap.
fn serve_trampoline(
    handler: js_sys::Function,
    shape: HandlerShape,
    queue: Rc<RefCell<VecDeque<PendingServe>>>,
) -> Rc<dyn Fn(crate::rpc_serve::ServeCall)> {
    Rc::new(move |call| {
        let state = Rc::new(ServeCallState {
            call: {
                let shared: Rc<dyn OrgServeCall> = Rc::new(call);
                shared
            },
            finished: Cell::new(false),
        });
        queue.borrow_mut().push_back(PendingServe {
            handler: handler.clone(),
            shape,
            call: state,
        });
        let queue = queue.clone();
        wasm_bindgen_futures::spawn_local(async move {
            drain_serve_queue(queue);
        });
    })
}

/// Invoke every parked handler with no borrow held.
fn drain_serve_queue(queue: Rc<RefCell<VecDeque<PendingServe>>>) {
    let pending: Vec<PendingServe> = queue.borrow_mut().drain(..).collect();
    for pending in pending {
        wasm_bindgen_futures::spawn_local(async move {
            run_handler(pending).await;
        });
    }
}

/// The text of a thrown `JsError`.
///
/// `JsError` exposes no `message` accessor (wasm-bindgen 0.2.128),
/// so the text comes back off the thrown value.
fn error_text(error: JsError) -> String {
    let value = JsValue::from(error);
    js_sys::Reflect::get(&value, &JsValue::from_str("message"))
        .ok()
        .and_then(|value| value.as_string())
        .unwrap_or_else(|| "the handler could not be prepared".to_string())
}

/// The `OrgCaller` projection, as the to_json string the boundary
/// hands to JS: `{ entity, actingOrg, providerOrg, provider,
/// capability, isSameOrg }`, every id 64 lowercase hex.
pub(crate) fn caller_json(call: &crate::rpc_serve::ServeCall) -> Result<String, JsError> {
    let admitted = call.caller();
    let mut map = serde_json::Map::new();
    map.insert(
        "entity".into(),
        serde_json::Value::from(crate::identity::hex_lower(admitted.caller.as_bytes())),
    );
    map.insert(
        "actingOrg".into(),
        serde_json::Value::from(crate::identity::hex_lower(admitted.acting_org.as_bytes())),
    );
    map.insert(
        "providerOrg".into(),
        serde_json::Value::from(crate::identity::hex_lower(admitted.provider_org.as_bytes())),
    );
    map.insert(
        "provider".into(),
        serde_json::Value::from(crate::identity::hex_lower(admitted.provider.as_bytes())),
    );
    map.insert(
        "capability".into(),
        serde_json::Value::from(crate::identity::hex_lower(admitted.capability.as_bytes())),
    );
    map.insert(
        "isSameOrg".into(),
        serde_json::Value::from(admitted.acting_org == admitted.provider_org),
    );
    Ok(serde_json::Value::Object(map).to_string())
}

/// Pull the one request body a unary/streaming handler takes. A
/// retired call settles the pull (empty) rather than hanging the
/// handler — the F-S3.1-2 level.
async fn first_request(call: &ServeCallState) -> Result<Vec<u8>, JsError> {
    loop {
        if let Some(body) = call.call.poll_request() {
            return Ok(body.to_vec());
        }
        if call.call.request_ended() || call.call.retired().is_some() {
            return Ok(Vec::new());
        }
        call_activity(&call.call).await;
    }
}

/// Run one JS handler to its terminal.
///
/// # The handler-drop contract (F-S3.1-2)
///
/// The retire supervisor may drop the handler future without a final
/// poll — cancellation is observed through the retirement
/// observables (the terminal item, the sink's typed closed refusal,
/// and `retired`), never assumed as a handler-side event; a detached
/// observer holding `retired` observes the signal. After retirement
/// the handler sees typed refusals and its return value is discarded:
/// the terminal was already sent.
async fn run_handler(pending: PendingServe) {
    let PendingServe {
        handler,
        shape,
        call,
    } = pending;
    let caller = match call.call.caller_json() {
        Ok(json) => JsValue::from_str(&json),
        Err(error) => {
            call.finish_once(handler_refusal(&error_text(error)));
            return;
        }
    };
    let invoked = match shape {
        HandlerShape::Unary => {
            let request = match first_request(&call).await {
                Ok(request) => request,
                Err(error) => {
                    call.finish_once(handler_refusal(&error_text(error)));
                    return;
                }
            };
            handler.call2(
                &JsValue::NULL,
                &caller,
                &Uint8Array::from(request.as_slice()),
            )
        }
        HandlerShape::Streaming => {
            let request = match first_request(&call).await {
                Ok(request) => request,
                Err(error) => {
                    call.finish_once(handler_refusal(&error_text(error)));
                    return;
                }
            };
            let sink = OrgResponseSinkHandle::for_call(call.clone());
            handler.call3(
                &JsValue::NULL,
                &caller,
                &Uint8Array::from(request.as_slice()),
                &sink.into(),
            )
        }
        HandlerShape::ClientStream => {
            let requests = OrgRequestStreamHandle::for_call(call.clone());
            handler.call2(&JsValue::NULL, &caller, &requests.into())
        }
        HandlerShape::Duplex => {
            let requests = OrgRequestStreamHandle::for_call(call.clone());
            let sink = OrgResponseSinkHandle::for_call(call.clone());
            handler.call3(&JsValue::NULL, &caller, &requests.into(), &sink.into())
        }
    };
    let settled = match invoked {
        Ok(value) => wasm_bindgen_futures::JsFuture::from(js_sys::Promise::from(value)).await,
        Err(threw) => Err(threw),
    };
    match settled {
        Ok(resolved) => match shape {
            HandlerShape::Unary | HandlerShape::ClientStream => {
                // The handler's response body rides `send` + the
                // terminal — the one RESPONSE a unary/CS call emits.
                match resolved.dyn_into::<Uint8Array>() {
                    Ok(body) => {
                        if call.call.send(&body.to_vec()).is_err() {
                            call.finish_once(handler_refusal(
                                "org: the response sink is closed: the call was retired",
                            ));
                            return;
                        }
                        call.finish_once(crate::rpc_wire::StreamHandlerResult::Ok);
                    }
                    Err(_) => call.finish_once(handler_refusal(
                        "the handler must resolve with a Uint8Array response body",
                    )),
                }
            }
            HandlerShape::Streaming | HandlerShape::Duplex => {
                call.finish_once(crate::rpc_wire::StreamHandlerResult::Ok);
            }
        },
        Err(rejected) => {
            // A rejected handler promise is the handler's typed
            // refusal: `refused (<status>): <text>` carries its
            // status, anything else is an internal handler failure.
            let message = rejected.as_string().unwrap_or_else(|| {
                js_sys::Reflect::get(&rejected, &JsValue::from_str("message"))
                    .ok()
                    .and_then(|value| value.as_string())
                    .unwrap_or_else(|| "the handler rejected".to_string())
            });
            call.finish_once(handler_refusal(&message));
        }
    }
}

/// One org-scoped response stream as JavaScript sees it.
///
/// `next()` resolves `{ done: false, value }`, `{ done: true }` (or
/// `{ done: true, value }` when the terminal carries a final body),
/// or `{ done: true, error }` with the typed terminal error — which
/// the TypeScript wrapper throws at the terminal item, so `for
/// await` sees a typed rejection. `cancel()` emits exactly one
/// CANCEL. Deadlines are absolute: a frozen tab gets no lease
/// extension and an overdue call retires with its deadline terminal;
/// nothing here ever resumes a retired call.
#[wasm_bindgen]
pub struct OrgByteStreamHandle {
    call: Rc<OrgCall>,
}

#[wasm_bindgen]
impl OrgByteStreamHandle {
    /// Wrap a direct or proxied call.
    pub(crate) fn from_call(call: Rc<OrgCall>) -> Self {
        Self { call }
    }

    /// The next item, the end of the stream, or the typed terminal
    /// error item.
    pub async fn next(&self) -> Result<JsValue, JsError> {
        loop {
            match self.call.next_outcome().await? {
                OrgPoll::Item(body) => return org_stream_item(Uint8Array::from(&body[..])),
                OrgPoll::Terminal(terminal) => {
                    self.call.settle();
                    return match &terminal {
                        crate::rpc_stream::StreamTerminal::Completed { body } => {
                            if body.is_empty() {
                                org_stream_end()
                            } else {
                                org_stream_end_value(body)
                            }
                        }
                        other => match terminal_stream_item(other) {
                            Some(item) => item,
                            None => org_stream_end(),
                        },
                    };
                }
                OrgPoll::Pending => {
                    gloo_timer_sleep(TICK_MS).await.ok();
                }
            }
        }
    }

    /// Cancel the call. Exactly one CANCEL reaches the provider, and
    /// the terminal is latched locally — dropping this handle later
    /// emits nothing (the exactly-once guard already fired).
    pub fn cancel(&self) {
        self.call.cancel();
    }
}

/// One org-scoped client-streaming call as JavaScript sees it.
#[wasm_bindgen]
pub struct OrgUploadCallHandle {
    call: Rc<OrgCall>,
}

#[wasm_bindgen]
impl OrgUploadCallHandle {
    /// Wrap a direct or proxied call.
    pub(crate) fn from_call(call: Rc<OrgCall>) -> Self {
        Self { call }
    }

    /// Push one upload item.
    pub async fn send(&self, payload: Uint8Array) -> Result<(), JsError> {
        self.call.send(&payload.to_vec(), "the upload sink").await
    }

    /// Half-close the upload and await the response body.
    ///
    /// Resolves the terminal body; rejects with the typed terminal
    /// error's `Display` text (an admission denial is
    /// `rpc: refused (9): <coarse>`).
    pub async fn finish(&self) -> Result<Uint8Array, JsError> {
        self.call.finish_sending("the upload sink").await?;
        loop {
            match self.call.next_outcome().await? {
                OrgPoll::Item(body) => return Ok(Uint8Array::from(&body[..])),
                OrgPoll::Terminal(terminal) => {
                    self.call.settle();
                    return match terminal {
                        crate::rpc_stream::StreamTerminal::Completed { body } => {
                            Ok(Uint8Array::from(&body[..]))
                        }
                        other => Err(terminal_js_error(&other)),
                    };
                }
                OrgPoll::Pending => {
                    gloo_timer_sleep(TICK_MS).await.ok();
                }
            }
        }
    }

    /// Cancel the call (one CANCEL, terminal latched).
    pub fn cancel(&self) {
        self.call.cancel();
    }
}

/// One org-scoped duplex call as JavaScript sees it: an inline
/// upload sink and a response stream over the same call.
#[wasm_bindgen]
pub struct OrgDuplexCallHandle {
    call: Rc<OrgCall>,
}

#[wasm_bindgen]
impl OrgDuplexCallHandle {
    /// Wrap a direct or proxied call.
    pub(crate) fn from_call(call: Rc<OrgCall>) -> Self {
        Self { call }
    }

    /// Push one upload item.
    pub async fn send(&self, payload: Uint8Array) -> Result<(), JsError> {
        self.call.send(&payload.to_vec(), "the upload sink").await
    }

    /// Half-close the upload direction. The response side stays
    /// open — this is `finishSending`, not a completion.
    pub async fn finish_sending(&self) -> Result<(), JsError> {
        self.call.finish_sending("the upload sink").await
    }

    /// Cancel the call (one CANCEL, terminal latched).
    pub fn cancel(&self) {
        self.call.cancel();
    }

    /// The response half of this call.
    ///
    /// Every handle this mints shares the call's latched terminal:
    /// each consumer observes the real typed terminal (a
    /// `Retired { Revoked }`, an `AdmissionDenied`, a refusal), never
    /// a fabricated clean completion left for whoever polls second.
    pub fn stream(&self) -> OrgByteStreamHandle {
        OrgByteStreamHandle::from_call(self.call.clone())
    }
}

/// The handler-facing response sink of a streaming or duplex serve.
///
/// # The handler-drop contract (F-S3.1-2)
///
/// The retire supervisor may drop the handler future without a final
/// poll — cancellation is observed through the retirement
/// observables (the terminal item, the sink's typed closed refusal
/// below, and `retired`), never assumed as a handler-side event; a
/// detached observer holding `retired` observes the signal. After
/// retirement `send` and `close` refuse with the typed closed text
/// and the handler's return value is discarded — the terminal was
/// already sent.
#[wasm_bindgen]
pub struct OrgResponseSinkHandle {
    state: Rc<ServeCallState>,
}

#[wasm_bindgen]
impl OrgResponseSinkHandle {
    /// Wrap one admitted call's response sink.
    pub(crate) fn for_call(state: Rc<ServeCallState>) -> Self {
        Self { state }
    }

    /// Push one response item. Refuses (typed) after retirement, and
    /// parks (retries) while the response window has no credit — the
    /// same permit semantics as the caller-side sinks.
    ///
    /// # Settling (the F-S3.1-2 level)
    ///
    /// Once `retired` resolves this promise SETTLES with the typed
    /// closed refusal — a post-retirement `send` never hangs the
    /// handler: it refuses, the handler resolves (or rejects), and
    /// its return value is discarded because the terminal was
    /// already sent.
    pub async fn send(&self, payload: Uint8Array) -> Result<(), JsError> {
        loop {
            if self.state.call.retired().is_some() {
                return Err(sink_error(
                    crate::rpc_stream::SinkError::Closed,
                    "the response sink",
                ));
            }
            match self.state.call.send(&payload.to_vec()) {
                Ok(()) => return Ok(()),
                Err(crate::rpc_stream::SinkError::WouldBlock) => {
                    call_activity(&self.state.call).await;
                }
                Err(error) => return Err(sink_error(error, "the response sink")),
            }
        }
    }

    /// End the response side successfully. Idempotent: the terminal
    /// frame is sent exactly once whether the handler closed the sink
    /// or simply returned. After retirement this SETTLES with the
    /// typed closed refusal (the F-S3.1-2 level: the promise never
    /// hangs the handler — the terminal was already sent and the
    /// handler's return is discarded).
    pub async fn close(&self) -> Result<(), JsError> {
        if self.state.call.retired().is_some() {
            return Err(sink_error(
                crate::rpc_stream::SinkError::Closed,
                "the response sink",
            ));
        }
        self.state
            .finish_once(crate::rpc_wire::StreamHandlerResult::Ok);
        Ok(())
    }

    /// The retirement signal: resolves with one of `timeout`,
    /// `cancelled`, `revoked`, `session-lost`, `leader-lost`,
    /// `node-closed`, `replaced` exactly when the call retires. A
    /// call that completes normally never retires, so this promise
    /// stays pending — it is the retirement observable, not a
    /// completion signal.
    pub async fn retired(&self) -> Result<JsValue, JsError> {
        loop {
            if let Some(reason) = self.state.call.retired() {
                return Ok(JsValue::from_str(retire_reason_text(reason)));
            }
            call_activity(&self.state.call).await;
        }
    }
}

/// The handler-facing request stream of a client-streaming or duplex
/// serve.
///
/// # The handler-drop contract (F-S3.1-2)
///
/// The retire supervisor may drop the handler future without a final
/// poll — cancellation is observed through the retirement
/// observables (the terminal item, the sink's typed closed refusal,
/// and `retired`), never assumed as a handler-side event; a detached
/// observer holding `retired` observes the signal. After retirement
/// `next` yields nothing more and the handler's return value is
/// discarded — the terminal was already sent.
#[wasm_bindgen]
pub struct OrgRequestStreamHandle {
    state: Rc<ServeCallState>,
}

#[wasm_bindgen]
impl OrgRequestStreamHandle {
    /// Wrap one admitted call's request stream.
    pub(crate) fn for_call(state: Rc<ServeCallState>) -> Self {
        Self { state }
    }

    /// The next request item, or `{ done: true }` at the end of the
    /// upload. There is no error arm: a terminated call is observed
    /// through `retired`, and an ended upload is a clean `done`. A
    /// retired call reports `done` — the pull never hangs the
    /// handler (the F-S3.1-2 level).
    pub async fn next(&self) -> Result<JsValue, JsError> {
        loop {
            if let Some(body) = self.state.call.poll_request() {
                return org_stream_item(Uint8Array::from(&body[..]));
            }
            if self.state.call.request_ended() || self.state.call.retired().is_some() {
                return org_stream_end();
            }
            call_activity(&self.state.call).await;
        }
    }

    /// The retirement signal — same contract and vocabulary as
    /// [`OrgResponseSinkHandle::retired`].
    pub async fn retired(&self) -> Result<JsValue, JsError> {
        loop {
            if let Some(reason) = self.state.call.retired() {
                return Ok(JsValue::from_str(retire_reason_text(reason)));
            }
            call_activity(&self.state.call).await;
        }
    }
}

/// A registration of one org service.
#[wasm_bindgen]
pub struct OrgServeHandle {
    /// The service name this handle registered.
    service: String,
    /// Where unregistration goes.
    where_: OrgServeWhere,
}

/// Where a serve registration lives.
pub(crate) enum OrgServeWhere {
    /// The node in this tab.
    Node {
        /// The node's shared interior.
        inner: Rc<RefCell<Inner>>,
    },
    /// A registration proxied through the tab that holds the lock.
    Proxy(crate::leader_session::ProxyOrgServe),
}

#[wasm_bindgen]
impl OrgServeHandle {
    /// Wrap a serve registration that lives behind the proxy.
    pub(crate) fn proxied(service: String, proxy: crate::leader_session::ProxyOrgServe) -> Self {
        Self {
            service,
            where_: OrgServeWhere::Proxy(proxy),
        }
    }

    /// The service name.
    pub fn service(&self) -> String {
        self.service.clone()
    }

    /// Close the registration.
    ///
    /// **The protected-path split (C9):** closing an ORG serve
    /// handle retires its live protected calls — each with its exact
    /// retirement terminal — and refuses new openings. This is NOT
    /// the public-path "let existing calls finish" behaviour.
    pub fn close(&self) {
        match &self.where_ {
            OrgServeWhere::Node { inner } => {
                let service = self.service.clone();
                with_node(inner, |guard| {
                    guard.node.org_unserve(&service);
                });
            }
            OrgServeWhere::Proxy(proxy) => proxy.close(),
        }
    }
}

impl LeafNode {
    /// Build the proof intent from one credential set.
    ///
    /// Proofs are minted node-side — the entity key never crosses
    /// the JS boundary — from the decoded credential wire objects.
    /// Shared by both surfaces: a direct verb reads its options
    /// object into [`OrgCallCredentials`], and a leader mints for a
    /// proxied follower from the credential wire bytes that follower
    /// sent over the proxy channel.
    pub(crate) fn org_intent(
        &self,
        service: &str,
        credentials: &OrgCallCredentials,
    ) -> Result<crate::rpc_stream::OrgCallIntent, JsError> {
        let membership = crate::org::cert::OrgMembershipCert::from_bytes(&credentials.membership)
            .map_err(|e| JsError::new(&format!("membership did not decode: {e}")))?;
        let dispatcher_grant =
            crate::org::grant::OrgDispatcherGrant::from_bytes(&credentials.dispatcher)
                .map_err(|e| JsError::new(&format!("dispatcher did not decode: {e}")))?;
        let capability_grant = credentials
            .capability_grant
            .as_deref()
            .map(|bytes| {
                crate::org::grant::OrgCapabilityGrant::from_bytes(bytes)
                    .map_err(|e| JsError::new(&format!("capabilityGrant did not decode: {e}")))
            })
            .transpose()?;
        let acting_org =
            crate::org::cert::OrgId::from_bytes(hex32(&credentials.acting_org, "actingOrg")?);
        let provider_org = crate::org::cert::OrgId::from_bytes(hex32(
            &credentials.provider_owner_org,
            "providerOwnerOrg",
        )?);
        let provider =
            crate::org::entity::EntityId::from_bytes(hex32(&credentials.provider, "provider")?);
        let ttl_secs = credentials.proof_ttl_secs.unwrap_or(30);
        if !(1..=30).contains(&ttl_secs) {
            return Err(JsError::new(&format!(
                "proofTtlSecs must be in 1..=30, got {ttl_secs}"
            )));
        }
        Ok(crate::rpc_stream::OrgCallIntent {
            keypair: self.inner.borrow().org_keypair.clone(),
            membership,
            dispatcher_grant,
            capability_grant,
            acting_org,
            provider_org,
            provider,
            // The capability is the service's canonical tag — the
            // mint refuses any other spelling (`CapabilityMismatch`).
            capability: crate::org::grant::CapabilityAuthorityId::for_tag(&format!(
                "nrpc:{service}"
            )),
            ttl_secs,
        })
    }

    /// The peer an org call addresses: the R1 derivation of the
    /// pinned provider entity, never a separately-supplied node id.
    fn org_peer(options: &OrgCallOptions) -> Result<u64, JsError> {
        let entity = hex32(&options.credentials.provider, "provider")?;
        Ok(crate::identity::node_id_for_entity(&entity))
    }

    /// Register one serve verb and wrap its handle.
    fn org_serve_with(
        &self,
        service: &str,
        access: &str,
        handler: js_sys::Function,
        opts: JsValue,
        shape: HandlerShape,
        wire_shape: crate::org::proof::RpcCallShape,
    ) -> Result<OrgServeHandle, JsError> {
        let access = org_access(access)?;
        let serve = org_serve_options(&opts)?;
        let provider_owner_org =
            crate::org::cert::OrgId::from_bytes(hex32(&serve.owner_org, "ownerOrg")?);
        with_node(&self.inner, |guard| {
            guard.admit()?;
            let queue = guard.serve_queue.clone();
            guard.node.org_serve(
                service,
                crate::rpc_serve::ServeOptions {
                    shape: wire_shape,
                    access,
                    provider_owner_org,
                    skew_secs: ORG_SKEW_SECS,
                    default_live_ns: ORG_DEFAULT_LIVE_NS,
                    max_live_ns: ORG_MAX_LIVE_NS,
                    // No provider policy hook crosses the JS
                    // boundary: admit on the merits.
                    policy: None,
                },
                serve_trampoline(handler, shape, queue),
            )?;
            guard.pump();
            Ok::<_, LeafError>(())
        })
        .map_err(js)?;
        Ok(OrgServeHandle {
            service: service.to_string(),
            where_: OrgServeWhere::Node {
                inner: self.inner.clone(),
            },
        })
    }
}

#[wasm_bindgen]
impl LeafNode {
    /// One org-scoped unary call.
    ///
    /// The call runs the full admission (the org proof kinds and the
    /// session fence included) and resolves the response body.
    /// Opening refusal rejects `admission-denied` with its coarse
    /// reason (`rpc: refused (9): <coarse>`); a midstream revocation
    /// is the same denial as the terminal.
    ///
    /// The deadline is **absolute** and defaults to 300 s (`deadlineMs`
    /// absent is never "no deadline"); a frozen tab gets no lease
    /// extension and on wake an overdue call retires with its
    /// deadline terminal. Nothing here ever resumes a retired call —
    /// re-opening is a fresh call with a fresh proof and MAY repeat
    /// effects. Node or tab close retires ownership: pending calls
    /// fail typed.
    pub async fn call_org(
        &self,
        service: String,
        payload: Uint8Array,
        opts: JsValue,
    ) -> Result<Uint8Array, JsError> {
        let options = org_call_options(&opts)?;
        options.within_provider_cap()?;
        let intent = self.org_intent(&service, &options.credentials)?;
        let peer = Self::org_peer(&options)?;
        let timeout_ms = Some(
            options
                .deadline_ms
                .unwrap_or(ORG_DEFAULT_LIVE_NS / 1_000_000),
        );
        let receiver = with_node(&self.inner, |guard| {
            guard.admit()?;
            let receiver = guard.node.call_org_unary(
                peer,
                &service,
                &payload.to_vec(),
                &intent,
                timeout_ms,
            )?;
            guard.pump();
            Ok::<_, LeafError>(receiver)
        })
        .map_err(js)?;
        match receiver.await {
            Ok(Ok(body)) => Ok(Uint8Array::from(&body[..])),
            Ok(Err(e)) => Err(rpc_error_rejection(e)),
            Err(_) => Err(js(LeafError::Rpc(crate::error::RpcError::Malformed(
                "the call was cancelled locally".into(),
            )))),
        }
    }

    /// One org-scoped server-streaming call. See [`Self::call_org`]
    /// for the deadline, suspension and closure contract — it holds
    /// for every shape. The typed terminal error arrives as the
    /// stream's final `next()` item, and dropping/cancelling the
    /// handle emits exactly one CANCEL.
    pub async fn call_org_streaming(
        &self,
        service: String,
        payload: Uint8Array,
        opts: JsValue,
    ) -> Result<OrgByteStreamHandle, JsError> {
        let options = org_call_options(&opts)?;
        options.within_provider_cap()?;
        let intent = self.org_intent(&service, &options.credentials)?;
        let peer = Self::org_peer(&options)?;
        let open = crate::rpc_stream::StreamOpen {
            body: Bytes::copy_from_slice(&payload.to_vec()),
            deadline_ns: options.deadline_ns(),
            stream_window_initial: options.stream_window_initial,
            request_window_initial: options.request_window_initial,
        };
        let call = with_node(&self.inner, |guard| {
            guard.admit()?;
            let call = guard
                .node
                .call_org_server_stream(peer, &service, open, intent)?;
            guard.pump();
            Ok::<_, LeafError>(call)
        })
        .map_err(js)?;
        Ok(OrgByteStreamHandle::from_call(Rc::new(OrgCall::direct(
            self.inner.clone(),
            call,
        ))))
    }

    /// One org-scoped client-streaming call. `send` pushes items,
    /// `finish` half-closes and resolves the response body. See
    /// [`Self::call_org`] for the deadline, suspension and closure
    /// contract.
    pub async fn call_org_client_stream(
        &self,
        service: String,
        opts: JsValue,
    ) -> Result<OrgUploadCallHandle, JsError> {
        let options = org_call_options(&opts)?;
        options.within_provider_cap()?;
        let intent = self.org_intent(&service, &options.credentials)?;
        let peer = Self::org_peer(&options)?;
        let open = crate::rpc_stream::StreamOpen {
            body: Bytes::new(),
            deadline_ns: options.deadline_ns(),
            stream_window_initial: options.stream_window_initial,
            request_window_initial: options.request_window_initial,
        };
        let call = with_node(&self.inner, |guard| {
            guard.admit()?;
            let call = guard
                .node
                .call_org_client_stream(peer, &service, open, intent)?;
            guard.pump();
            Ok::<_, LeafError>(call)
        })
        .map_err(js)?;
        Ok(OrgUploadCallHandle::from_call(Rc::new(OrgCall::direct(
            self.inner.clone(),
            call,
        ))))
    }

    /// One org-scoped duplex call. See [`Self::call_org`] for the
    /// deadline, suspension and closure contract.
    pub async fn call_org_duplex(
        &self,
        service: String,
        opts: JsValue,
    ) -> Result<OrgDuplexCallHandle, JsError> {
        let options = org_call_options(&opts)?;
        options.within_provider_cap()?;
        let intent = self.org_intent(&service, &options.credentials)?;
        let peer = Self::org_peer(&options)?;
        let open = crate::rpc_stream::StreamOpen {
            body: Bytes::new(),
            deadline_ns: options.deadline_ns(),
            stream_window_initial: options.stream_window_initial,
            request_window_initial: options.request_window_initial,
        };
        let call = with_node(&self.inner, |guard| {
            guard.admit()?;
            let call = guard.node.call_org_duplex(peer, &service, open, intent)?;
            guard.pump();
            Ok::<_, LeafError>(call)
        })
        .map_err(js)?;
        Ok(OrgDuplexCallHandle::from_call(Rc::new(OrgCall::direct(
            self.inner.clone(),
            call,
        ))))
    }

    /// Serve one org-scoped unary service: `handler(caller, request)`
    /// resolves the response body.
    ///
    /// # The handler-drop contract (F-S3.1-2)
    ///
    /// The retire supervisor may drop the handler future without a
    /// final poll — cancellation is observed through the retirement
    /// observables (the terminal item, the sink's typed closed
    /// refusal, and `retired`), never assumed as a handler-side
    /// event; a detached observer holding `retired` observes the
    /// signal. After retirement the handler sees typed refusals and
    /// its return value is discarded — the terminal was already
    /// sent.
    ///
    /// Closing the returned handle retires this registration's live
    /// protected calls with their exact terminals and refuses new
    /// openings (C9's protected split).
    pub fn serve_org(
        &self,
        service: String,
        access: String,
        handler: js_sys::Function,
        opts: JsValue,
    ) -> Result<OrgServeHandle, JsError> {
        self.org_serve_with(
            &service,
            &access,
            handler,
            opts,
            HandlerShape::Unary,
            crate::org::proof::RpcCallShape::Unary,
        )
    }

    /// Serve one org-scoped server-streaming service:
    /// `handler(caller, request, sink)` pushes through `sink` and
    /// ends with `sink.close()` or by returning. See
    /// [`Self::serve_org`] for the handler-drop contract and the
    /// close semantics.
    pub fn serve_org_streaming(
        &self,
        service: String,
        access: String,
        handler: js_sys::Function,
        opts: JsValue,
    ) -> Result<OrgServeHandle, JsError> {
        self.org_serve_with(
            &service,
            &access,
            handler,
            opts,
            HandlerShape::Streaming,
            crate::org::proof::RpcCallShape::ServerStreaming,
        )
    }

    /// Serve one org-scoped client-streaming service:
    /// `handler(caller, requests)` resolves the response body. See
    /// [`Self::serve_org`] for the handler-drop contract and the
    /// close semantics.
    pub fn serve_org_client_stream(
        &self,
        service: String,
        access: String,
        handler: js_sys::Function,
        opts: JsValue,
    ) -> Result<OrgServeHandle, JsError> {
        self.org_serve_with(
            &service,
            &access,
            handler,
            opts,
            HandlerShape::ClientStream,
            crate::org::proof::RpcCallShape::ClientStreaming,
        )
    }

    /// Serve one org-scoped duplex service:
    /// `handler(caller, requests, sink)` pulls requests and pushes
    /// responses. See [`Self::serve_org`] for the handler-drop
    /// contract and the close semantics.
    pub fn serve_org_duplex(
        &self,
        service: String,
        access: String,
        handler: js_sys::Function,
        opts: JsValue,
    ) -> Result<OrgServeHandle, JsError> {
        self.org_serve_with(
            &service,
            &access,
            handler,
            opts,
            HandlerShape::Duplex,
            crate::org::proof::RpcCallShape::Duplex,
        )
    }

    /// Apply one signed revocation bundle from the control-plane
    /// feed, and say how many floors it raised.
    ///
    /// The landing point of the revocation feed: signed
    /// `OrgRevocationBundle` wire bytes, verified **in-leaf** by the
    /// node's own org authority before any floor moves. This is
    /// never a trust-the-JS setter — a forged bundle is refused here
    /// exactly as it is refused on the carrier's other paths — and
    /// the raise-only merge means an old but validly signed bundle
    /// can never roll floors back.
    pub fn apply_org_revocation_bundle(&self, bundle_hex: &str) -> Result<u32, JsError> {
        let bytes = crate::identity::unhex(bundle_hex)
            .map_err(|e| JsError::new(&format!("the bundle is not hex: {e}")))?;
        with_node(&self.inner, |guard| {
            guard.admit()?;
            let raised = guard
                .node
                .ingest_org_revocation_bundle(&bytes)
                .map_err(js)?;
            guard.pump();
            Ok::<_, JsError>(u32::try_from(raised).unwrap_or(u32::MAX))
        })
    }

    /// Apply one signed grant-revocation bundle, and say how many grants
    /// it newly revoked.
    ///
    /// The grant twin of [`Self::apply_org_revocation_bundle`]: the
    /// bundle is verified in-leaf before anything moves, an org can
    /// revoke only grants it issued, and every live served call that
    /// rode on a revoked grant retires with the `Revoked` terminal.
    pub fn apply_org_grant_revocation_bundle(&self, bundle_hex: &str) -> Result<u32, JsError> {
        let bytes = crate::identity::unhex(bundle_hex)
            .map_err(|e| JsError::new(&format!("the bundle is not hex: {e}")))?;
        with_node(&self.inner, |guard| {
            guard.admit()?;
            let revoked = guard
                .node
                .ingest_org_grant_revocation_bundle(&bytes, clock::now_unix_secs())
                .map_err(js)?;
            guard.pump();
            Ok::<_, JsError>(u32::try_from(revoked).unwrap_or(u32::MAX))
        })
    }
}

// ─────────── org: the shared serve-call surface + backend ───────────

/// One served call's driving surface — direct or proxied.
///
/// The JS trampoline ([`run_handler`]) is identical on both
/// surfaces: the direct arm wraps [`crate::rpc_serve::ServeCall`],
/// and the leader-proxy arm wraps the follower-side mirror that
/// drives the registering tab's handle through the proxy. Same
/// handler-drop contract either way (F-S3.1-2, quoted at
/// [`run_handler`]).
pub(crate) trait OrgServeCall {
    /// The `OrgCaller` projection as the to_json string JS parses.
    fn caller_json(&self) -> Result<String, JsError>;
    /// The next request item, if one is queued.
    fn poll_request(&self) -> Option<Bytes>;
    /// Whether the upload half has ended (EOF once the queue drains).
    fn request_ended(&self) -> bool;
    /// Push one response item.
    fn send(&self, payload: &[u8]) -> core::result::Result<(), crate::rpc_stream::SinkError>;
    /// Complete the call (first completion wins).
    fn finish(&self, result: crate::rpc_wire::StreamHandlerResult);
    /// The retirement signal, once the call retires.
    fn retired(&self) -> Option<crate::rpc_stream::RetireReason>;
    /// Notified whenever one of the readings above changes, if anything is.
    fn activity(&self) -> Option<Rc<Activity>> {
        None
    }
}

/// Wait until it is worth reading `call` again.
async fn call_activity(call: &Rc<dyn OrgServeCall>) {
    match call.activity() {
        Some(activity) => activity.changed().await,
        None => {
            gloo_timer_sleep(TICK_MS).await.ok();
        }
    }
}

impl OrgServeCall for crate::rpc_serve::ServeCall {
    fn caller_json(&self) -> Result<String, JsError> {
        caller_json(self)
    }
    fn poll_request(&self) -> Option<Bytes> {
        crate::rpc_serve::ServeCall::poll_request(self)
    }
    fn request_ended(&self) -> bool {
        crate::rpc_serve::ServeCall::request_ended(self)
    }
    fn send(&self, payload: &[u8]) -> core::result::Result<(), crate::rpc_stream::SinkError> {
        crate::rpc_serve::ServeCall::send(self, payload)
    }
    fn finish(&self, result: crate::rpc_wire::StreamHandlerResult) {
        crate::rpc_serve::ServeCall::finish(self, result);
    }
    fn retired(&self) -> Option<crate::rpc_stream::RetireReason> {
        crate::rpc_serve::ServeCall::retired(self)
    }
}

/// Dispatch one admitted call to a JS handler on the **proxied**
/// surface. The call is a follower-side mirror; the trampoline,
/// handler shapes and drop contract are the direct surface's, verbatim.
pub(crate) fn dispatch_proxied_handler(
    handler: js_sys::Function,
    shape: HandlerShape,
    call: Rc<dyn OrgServeCall>,
) {
    let state = Rc::new(ServeCallState {
        call,
        finished: Cell::new(false),
    });
    wasm_bindgen_futures::spawn_local(async move {
        run_handler(PendingServe {
            handler,
            shape,
            call: state,
        })
        .await;
    });
}

/// One backend-driven org call — the leader proxy's server side,
/// running the same node machinery the direct verbs drive.
pub(crate) enum OrgBackendCall {
    /// A unary call's completion receiver.
    Unary(crate::rpc::CallResult),
    /// A streaming call's guard. Held by the backend's relay table:
    /// dropping it emits exactly one CANCEL.
    Streaming(crate::rpc_stream::CallHandle),
}

impl LeafNode {
    /// Open one org call on behalf of a proxied follower. The shape
    /// string is the `LeaderRequest::OrgCall` spelling.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn backend_org_open(
        &self,
        service: &str,
        shape: &str,
        body: &[u8],
        intent: crate::rpc_stream::OrgCallIntent,
        peer: u64,
        deadline_ns: u64,
        timeout_ms: Option<u64>,
        stream_window_initial: Option<u32>,
        request_window_initial: Option<u32>,
    ) -> Result<(OrgBackendCall, u64), LeafError> {
        with_node(&self.inner, |guard| {
            guard.admit()?;
            let opened = match shape {
                "unary" => {
                    let receiver = guard
                        .node
                        .call_org_unary(peer, service, body, &intent, timeout_ms)?;
                    (OrgBackendCall::Unary(receiver), 0)
                }
                other => {
                    let open = crate::rpc_stream::StreamOpen {
                        body: Bytes::copy_from_slice(body),
                        deadline_ns,
                        stream_window_initial,
                        request_window_initial,
                    };
                    let handle = match other {
                        "server-streaming" => guard
                            .node
                            .call_org_server_stream(peer, service, open, intent)?,
                        "client-streaming" => guard
                            .node
                            .call_org_client_stream(peer, service, open, intent)?,
                        "duplex" => guard.node.call_org_duplex(peer, service, open, intent)?,
                        unknown => {
                            return Err(LeafError::Session(format!(
                                "unknown org call shape {unknown:?}"
                            )))
                        }
                    };
                    let call_id = handle.call_id;
                    (OrgBackendCall::Streaming(handle), call_id)
                }
            };
            guard.pump();
            Ok(opened)
        })
    }

    /// Push one upload item for a backend-driven call.
    pub(crate) fn backend_org_send(
        &self,
        call_id: u64,
        item: &[u8],
    ) -> core::result::Result<(), crate::rpc_stream::SinkError> {
        with_node(&self.inner, |guard| guard.node.org_call_send(call_id, item))
    }

    /// Half-close a backend-driven call's upload.
    pub(crate) fn backend_org_finish_sending(
        &self,
        call_id: u64,
    ) -> core::result::Result<(), crate::rpc_stream::SinkError> {
        with_node(&self.inner, |guard| {
            guard.node.org_call_finish_sending(call_id)
        })
    }

    /// See [`Inner::activity`].
    pub(crate) fn activity(&self) -> Rc<Activity> {
        Rc::clone(&self.inner.borrow().activity)
    }

    /// The next response item of a backend-driven call, if one is queued.
    pub(crate) fn backend_org_next(&self, call_id: u64) -> Option<Bytes> {
        with_node(&self.inner, |guard| guard.node.org_call_next(call_id))
    }

    /// The latched terminal of a backend-driven call.
    pub(crate) fn backend_org_terminal(
        &self,
        call_id: u64,
    ) -> Option<crate::rpc_stream::StreamTerminal> {
        self.inner.borrow().node.org_call_terminal(call_id)
    }

    /// Cancel a backend-driven call (exactly one CANCEL).
    pub(crate) fn backend_org_cancel(&self, call_id: u64) {
        with_node(&self.inner, |guard| {
            guard.node.org_call_cancel(call_id);
        });
    }

    /// Serve one service with a proxied handler hook.
    pub(crate) fn backend_org_serve(
        &self,
        service: &str,
        opts: crate::rpc_serve::ServeOptions,
        handler: crate::rpc_serve::ServeHandler,
    ) -> Result<(), LeafError> {
        with_node(&self.inner, |guard| {
            guard.admit()?;
            guard.node.org_serve(service, opts, handler)?;
            guard.pump();
            Ok(())
        })
    }

    /// Stop serving a service (C9's protected split: live calls
    /// retire with their exact terminals).
    pub(crate) fn backend_org_unserve(&self, service: &str) {
        with_node(&self.inner, |guard| {
            guard.node.org_unserve(service);
        });
    }
}

// ─────────────────────────── witnesses ──────────────────────────────

/// Attempt ownership, terminality and candidate retention, driven
/// on a real leaf in a real browser.
///
/// A separate file, and not a taste decision:
/// `tests/control_plane_boundary.rs` scans THIS file's text for the
/// anchor transport's vocabulary, and a witness that builds a
/// control plane has to name the anchor document to do it. The
/// assertion is right and the harness belongs beside it rather
/// than inside it.
#[cfg(test)]
#[path = "wasm_witnesses.rs"]
mod witnesses;

// ─────────────────── the id-seam parse readers ──────────────────────

/// `parse_peer_id` / `parse_dialog_id` are the seam every page-facing
/// id argument crosses (`LeafNode::signal`, the leader-proxied
/// `MeshSession::signal`, the four §9 methods), and these hold their
/// half of the #52 contract where the wasm runner can execute it: the
/// five node-id spellings read one way — two parse to the same id,
/// three are refused BY NAME — and no input of any shape panics where
/// a named refusal belongs.
///
/// The failure #52 recorded was one layer up: the page passed a JS
/// NUMBER for `dialog_hex`, and `wasm-bindgen`'s `passStringToWasm0`
/// corrupts on a non-string (`assert!(old_size > 0)` panics in
/// `__wbindgen_realloc`), so the call died in the argument marshaling
/// before either reader ran — for every peer spelling alike. That
/// side is the bindings' to hold; this module's contract is that once
/// a string ARRIVES, whatever it is, the reader answers with its
/// named text and never a panic.
#[cfg(test)]
mod id_parse_witnesses {
    use super::{parse_dialog_id, parse_peer_id};
    use wasm_bindgen::{JsError, JsValue};
    use wasm_bindgen_test::wasm_bindgen_test;

    /// The five spellings the browser witness drives
    /// (`stage6_one_node_id_spelling_across_both_signalling_surfaces`):
    /// the 16 hex digits `node_id_hex()` emits, the same id in its
    /// `0x` form, a DECIMAL id, a short hex id and a non-hex string.
    const SPELLINGS: [&str; 5] = ["00366d403ce19dac", "0x00366d403ce19dac", "2", "0x9", "nine"];

    /// The message the page classifies a refusal by — the text must
    /// survive the `JsError` hop or the classifier reads the refusal
    /// as a parse.
    fn message(error: JsError) -> String {
        let value: JsValue = error.into();
        js_sys::Reflect::get(&value, &JsValue::from_str("message"))
            .ok()
            .and_then(|message| message.as_string())
            .unwrap_or_default()
    }

    /// Two spellings parse to the SAME id; three are refused "is not a
    /// peer id" / "is not a dialog id" — by BOTH readers, because one
    /// contract covers every id argument here.
    #[wasm_bindgen_test]
    fn five_node_id_spellings_read_one_way_through_both_id_readers() {
        let peer = parse_peer_id(SPELLINGS[0]).expect("the 16 hex digits parse");
        assert_eq!(
            peer,
            parse_peer_id(SPELLINGS[1]).expect("the 0x form parses to the same id")
        );
        assert_eq!(peer, 0x0036_6d40_3ce1_9dac);
        let dialog = parse_dialog_id(SPELLINGS[0]).expect("the 16 hex digits parse");
        assert_eq!(
            dialog,
            parse_dialog_id(SPELLINGS[1]).expect("the 0x form parses to the same id")
        );

        for spelling in &SPELLINGS[2..] {
            let peer_refusal = message(
                parse_peer_id(spelling)
                    .expect_err("a decimal id, a short hex id and a non-hex string are refused"),
            );
            assert!(
                peer_refusal.contains("is not a peer id"),
                "{spelling:?} refused without the parser's name: {peer_refusal:?}"
            );
            let dialog_refusal = message(
                parse_dialog_id(spelling)
                    .expect_err("a decimal id, a short hex id and a non-hex string are refused"),
            );
            assert!(
                dialog_refusal.contains("is not a dialog id"),
                "{spelling:?} refused without the parser's name: {dialog_refusal:?}"
            );
        }
    }

    /// Panic-bait: every malformed shape answers with the named
    /// refusal. The assertion only runs if the call RETURNS — a
    /// slicing or indexing panic here is the defect, red on its own
    /// stack rather than on an assertion.
    #[wasm_bindgen_test]
    fn a_malformed_id_returns_the_named_refusal_and_never_a_panic() {
        for bait in [
            "",                                                   // empty
            " ",                                                  // blank
            "0x",                                                 // lone prefix
            "0X",                                                 // lone prefix, upper
            "0123456789abcde",                                    // one short
            "0123456789abcdefg",                                  // one overlong
            "0123456789abcdef0123456789abcdef",                   // twice overlong
            "0123456789abcdeZ",                                   // 16 bytes, one non-hex
            "\u{e4}\u{e4}\u{e4}\u{e4}\u{e4}\u{e4}\u{e4}\u{e4}",   // 8 chars = 16 BYTES
            "0x\u{e4}\u{e4}\u{e4}\u{e4}\u{e4}\u{e4}\u{e4}\u{e4}", // prefixed non-ASCII
            "00366d403ce19da\u{e4}",                              // 16 bytes with a 2-byte tail
            " 0x9 ",                                              // padded short hex
        ] {
            let peer_refusal =
                message(parse_peer_id(bait).expect_err("a malformed id is refused, never a panic"));
            assert!(
                peer_refusal.contains("is not a peer id"),
                "{bait:?} refused without the parser's name: {peer_refusal:?}"
            );
            let dialog_refusal = message(
                parse_dialog_id(bait).expect_err("a malformed id is refused, never a panic"),
            );
            assert!(
                dialog_refusal.contains("is not a dialog id"),
                "{bait:?} refused without the parser's name: {dialog_refusal:?}"
            );
        }
    }

    /// The dialog seam is 16 hex strings because a u64 dialog cannot
    /// cross as a JS number (`as f64 as u64` re-spells 511 of every
    /// 512 minted ids) — so the readers keep every bit, including the
    /// reserved dialog 0, which spells as 16 zeros and parses to 0.
    #[wasm_bindgen_test]
    fn a_dialog_id_keeps_every_u64_bit_and_the_reserved_zero() {
        assert_eq!(
            parse_dialog_id("0000000000000000").expect("the reserved dialog 0 spells as 16 zeros"),
            0
        );
        let exact = parse_dialog_id("0123456789abcdef").expect("the 16 hex digits parse");
        assert_eq!(exact, 0x0123_4567_89ab_cdef);
        // …and not the `as f64 as u64` rounding of the same input.
        assert_ne!(exact, 0x0123_4567_89ab_cdf0);
        assert_eq!(
            parse_peer_id("ffffffffffffffff").expect("the 16 hex digits parse"),
            u64::MAX
        );
    }
}
