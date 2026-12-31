//! Multi-peer mesh handle for the SDK.
//!
//! `Mesh` wraps [`MeshNode`] with ergonomic methods for connecting to
//! peers, sending events, and polling received events. Unlike
//! [`crate::Net`], which is backed by an `EventBus` + adapter, `Mesh`
//! manages its own encrypted peer sessions and routing.
//!
//! # Example
//!
//! ```rust,no_run
//! use net_sdk::mesh::{Mesh, MeshBuilder};
//!
//! # async fn example() -> net_sdk::error::Result<()> {
//! let mut node = Mesh::builder("127.0.0.1:9000", b"my-32-byte-preshared-key-here!!!")?
//!     .heartbeat_ms(200)
//!     .session_timeout_ms(5000)
//!     .build()
//!     .await?;
//!
//! // Connect to a peer
//! let peer_pubkey = [0u8; 32]; // get from peer.public_key()
//! node.connect("127.0.0.1:9001", &peer_pubkey, 0x2222).await?;
//! node.start();
//!
//! // Send events
//! node.send(0x2222, &serde_json::json!({"token": "hello"})).await?;
//!
//! // Poll received events
//! let events = node.recv(100).await?;
//!
//! node.shutdown().await?;
//! # Ok(())
//! # }
//! ```

use std::net::SocketAddr;
use std::sync::atomic::{AtomicU16, Ordering as AtomicOrdering};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use serde::Serialize;

use net::adapter::net::{
    AckReason, ChannelConfig, ChannelConfigRegistry, ChannelName, ChannelPublisher, EntityKeypair,
    MeshNode, MeshNodeConfig, MigrationSubprotocolHandler, PublishConfig, PublishReport, Stream,
    StreamConfig, StreamInboundSink, StreamStats,
};
use net::adapter::Adapter;

pub use net::adapter::net::behavior::org_admission_replay::AdmissionReplayConfig;
#[cfg(feature = "cortex")]
pub use net::adapter::net::cortex::rpc::CallLimits as ProtectedCallLimits;
/// The key [`MeshBuilder::noise_static_key`] takes.
pub use net::adapter::net::NoiseStaticKey;
pub use net::adapter::net::SessionMembership;
/// Per-stream inbound types: one event with its authenticated sender,
/// and the pull queue [`Mesh::open_stream_inbox`] returns.
pub use net::adapter::net::{StreamInboundEvent, StreamInbox, StreamTerminal, StreamTerminalCause};

/// A registration made by [`Mesh::on_stream_terminal`]. Dropping it
/// unregisters exactly this registration.
pub struct StreamTerminalSubscription {
    node: std::sync::Weak<MeshNode>,
    stream_id: u64,
    registration_id: u64,
    closed: std::sync::atomic::AtomicBool,
    panics: Arc<std::sync::atomic::AtomicU64>,
}

impl StreamTerminalSubscription {
    /// The stream this subscription watches.
    pub fn stream_id(&self) -> u64 {
        self.stream_id
    }

    /// How many times the handler panicked, each contained (unwinding builds
    /// only; see [`Mesh::on_stream_terminal`]).
    pub fn panics(&self) -> u64 {
        self.panics.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Stop watching. Idempotent; `true` only for the call that removed
    /// this registration.
    pub fn close(&self) -> bool {
        if self.closed.swap(true, std::sync::atomic::Ordering::AcqRel) {
            return false;
        }
        self.node.upgrade().is_some_and(|node| {
            node.unregister_stream_terminal(self.stream_id, self.registration_id)
        })
    }
}

impl Drop for StreamTerminalSubscription {
    fn drop(&mut self) {
        self.close();
    }
}

impl std::fmt::Debug for StreamTerminalSubscription {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StreamTerminalSubscription")
            .field("stream_id", &self.stream_id)
            .field("registration_id", &self.registration_id)
            .finish()
    }
}
use net::event::StoredEvent;

use crate::error::{Result, SdkError};

/// Options passed to [`Mesh::subscribe_channel_with`].
///
/// Today the only knob is a presented
/// [`PermissionToken`](crate::identity::PermissionToken) — the
/// shape is a struct rather than a bare `Option<Token>` so future
/// additions (request-side timeout override, subscribe priority,
/// etc.) don't break callers.
///
/// # Round-trip shape
///
/// ```no_run
/// # use std::time::Duration;
/// # use net_sdk::{ChannelName, Identity, SubscribeOptions, TokenScope};
/// # use net_sdk::mesh::MeshBuilder;
/// # async fn example(
/// #     publisher: &net_sdk::Mesh,
/// #     publisher_identity: &Identity,
/// #     subscriber_entity_id: net::adapter::net::identity::EntityId,
/// # ) -> net_sdk::error::Result<()> {
/// // Publisher issues a SUBSCRIBE-scope token for the subscriber.
/// // The publisher's own `Mesh` is bound to an `Identity`, so the
/// // token lands in its local cache when `issue_token` is called.
/// let channel = ChannelName::new("events/trades").unwrap();
/// let token = publisher_identity.issue_token(
///     subscriber_entity_id,
///     TokenScope::SUBSCRIBE,
///     &channel,
///     Duration::from_secs(600),
///     0, // no further delegation
/// );
///
/// // Subscriber (another `Mesh`) calls `subscribe_channel_with`,
/// // attaching the same token bytes they received from the
/// // publisher out of band. The publisher verifies the signature,
/// // checks `subject == subscriber_entity_id`, installs it in its
/// // cache, then runs `can_subscribe`.
/// let subscriber: &net_sdk::Mesh = unimplemented!();
/// subscriber
///     .subscribe_channel_with(
///         publisher.node_id(),
///         &channel,
///         SubscribeOptions { token: Some(token), ..Default::default() },
///     )
///     .await?;
/// # Ok(())
/// # }
/// ```
#[derive(Default, Debug, Clone)]
pub struct SubscribeOptions {
    /// Token to attach to the subscribe request. The publisher
    /// verifies + installs it before running
    /// `ChannelConfig::can_subscribe`, so a matching token
    /// satisfies `require_token` channels end-to-end.
    pub token: Option<net::adapter::net::PermissionToken>,
    /// A full delegated chain (root → … → this node) to present instead of
    /// a single token. The publisher verifies every link against its
    /// `token_roots`; the chain is never flattened. Set at most one of
    /// `token` and `chain`.
    pub chain: Option<net::adapter::net::identity::TokenChain>,
}

/// Returned by [`Mesh::on_stream_data`]. Closing — or dropping — it
/// stops delivery for every event dispatched afterwards, and the
/// stream's events go back to the shard queue. It does not wait for a
/// callback already in flight: an event the receive path picked up
/// before the close can still reach the handler after `close` returns.
///
/// It owns exactly one registration: teardown removes the sink only if
/// this subscription's registration id still holds the stream, so a
/// stale handle can never evict a later receiver on the same stream id.
/// It holds the node weakly — a live subscription never keeps the node
/// alive — and teardown after the node is gone is a no-op. Deliberately
/// not `Clone`: one handle, one teardown.
pub struct StreamDataSubscription {
    node: std::sync::Weak<MeshNode>,
    stream_id: u64,
    registration_id: u64,
    closed: std::sync::atomic::AtomicBool,
    panics: Arc<std::sync::atomic::AtomicU64>,
}

impl StreamDataSubscription {
    /// The stream this subscription receives.
    pub fn stream_id(&self) -> u64 {
        self.stream_id
    }

    /// Whether [`Self::close`] has run.
    pub fn is_closed(&self) -> bool {
        self.closed.load(std::sync::atomic::Ordering::Acquire)
    }

    /// How many times the handler panicked. Each panic was contained and
    /// that one event dropped (unwinding builds only; see
    /// [`Mesh::on_stream_data`]).
    pub fn panics(&self) -> u64 {
        self.panics.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Stop delivering. Idempotent; `true` only for the call that
    /// removed this subscription's registration. `false` when already
    /// closed, when the node is gone, or when the registration no longer
    /// holds the stream. Does not wait for a callback already in flight.
    pub fn close(&self) -> bool {
        if self.closed.swap(true, std::sync::atomic::Ordering::AcqRel) {
            return false;
        }
        self.node.upgrade().is_some_and(|node| {
            node.unregister_stream_inbound(self.stream_id, self.registration_id)
        })
    }
}

impl Drop for StreamDataSubscription {
    fn drop(&mut self) {
        self.close();
    }
}

impl std::fmt::Debug for StreamDataSubscription {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StreamDataSubscription")
            .field("stream_id", &self.stream_id)
            .field("closed", &self.is_closed())
            .finish_non_exhaustive()
    }
}

/// Builder for configuring a [`Mesh`] node.
pub struct MeshBuilder {
    bind_addr: SocketAddr,
    psk: [u8; 32],
    heartbeat_interval: Duration,
    session_timeout: Duration,
    num_shards: u16,
    identity: Option<crate::identity::Identity>,
    subnet: Option<net::adapter::net::SubnetId>,
    subnet_policy: Option<Arc<net::adapter::net::SubnetPolicy>>,
    subnet_authorities: Vec<crate::subnet::SubnetAuthorityConfig>,
    subnet_attachment: Option<crate::subnet::TopologySubnetId>,
    subnet_control_channel: Option<net::adapter::net::ChannelName>,
    subnet_floor_store: Option<std::path::PathBuf>,
    peer_store: Option<std::path::PathBuf>,
    static_key: Option<net::adapter::net::NoiseStaticKey>,
    subnet_exports: Vec<crate::subnet::NamedSubnetExport>,
    /// RTC transport for this node (R6): a browser-facing anchor
    /// has to be constructible from the SDK, or the SDK's own
    /// enrollment service cannot be exercised on the surface the
    /// core's §12 admission actually gates.
    #[cfg(feature = "webrtc")]
    rtc: Option<net::adapter::net::rtc::RtcConfig>,
    enable_sensing: bool,
    sensing_incarnation: Option<net::adapter::net::behavior::sensing::Incarnation>,
    #[cfg(feature = "nat-traversal")]
    reflex_override: Option<SocketAddr>,
    #[cfg(feature = "port-mapping")]
    try_port_mapping: bool,
    announce_noise_key: bool,
    /// `None` keeps the core's default.
    capability_parts: Option<bool>,
    inbound_queue_bytes: Option<usize>,
    max_datagram_bytes: Option<usize>,
    find_datagram_size: Option<bool>,
    proximity_limits: Option<(usize, usize)>,
    island_voters: Vec<u64>,
    #[cfg(feature = "nat-traversal")]
    auto_direct_upgrade: bool,
    /// `None` keeps the core's default.
    admission_replay: Option<AdmissionReplayConfig>,
    /// `None` keeps the core's default.
    #[cfg(feature = "cortex")]
    protected_call_limits: Option<ProtectedCallLimits>,
    session_membership: SessionMembership,
    public_psk: bool,
    carry: Option<bool>,
    hub_addr: Option<String>,
    sessions_per_source: Option<usize>,
    max_sessions: Option<usize>,
}

impl MeshBuilder {
    /// Create a new builder.
    pub fn new(bind_addr: &str, psk: &[u8; 32]) -> Result<Self> {
        let addr: SocketAddr = bind_addr
            .parse()
            .map_err(|e| SdkError::Config(format!("invalid bind address: {}", e)))?;
        Ok(Self {
            bind_addr: addr,
            psk: *psk,
            heartbeat_interval: Duration::from_secs(5),
            session_timeout: Duration::from_secs(30),
            num_shards: 4,
            identity: None,
            subnet: None,
            subnet_policy: None,
            subnet_authorities: Vec::new(),
            subnet_attachment: None,
            subnet_control_channel: None,
            subnet_floor_store: None,
            peer_store: None,
            static_key: None,
            subnet_exports: Vec::new(),
            #[cfg(feature = "webrtc")]
            rtc: None,
            enable_sensing: false,
            sensing_incarnation: None,
            #[cfg(feature = "nat-traversal")]
            reflex_override: None,
            #[cfg(feature = "port-mapping")]
            try_port_mapping: false,
            announce_noise_key: false,
            capability_parts: None,
            inbound_queue_bytes: None,
            max_datagram_bytes: None,
            find_datagram_size: None,
            proximity_limits: None,
            island_voters: Vec::new(),
            #[cfg(feature = "nat-traversal")]
            auto_direct_upgrade: true,
            admission_replay: None,
            #[cfg(feature = "cortex")]
            protected_call_limits: None,
            session_membership: SessionMembership::default(),
            public_psk: false,
            carry: None,
            hub_addr: None,
            sessions_per_source: None,
            max_sessions: None,
        })
    }

    /// Pin this node to a caller-owned [`Identity`](crate::Identity).
    ///
    /// Without this call, `build()` generates an ephemeral keypair —
    /// fine for one-off sessions, but every restart produces a new
    /// entity id (and therefore a new node id). Provide an identity
    /// loaded from disk / vault / enclave to keep stable addressing.
    ///
    /// The identity's [`TokenCache`](crate::identity::TokenCache) is
    /// also bound to this mesh; tokens installed via
    /// [`Identity::install_token`](crate::identity::Identity::install_token)
    /// become available to the channel auth path at subscribe time.
    /// Serve RTC on this node (R6). `serve_bootstrap` in the
    /// config is what makes it a browser-facing anchor, whose RTC
    /// sessions install provisional under §12.
    #[cfg(feature = "webrtc")]
    pub fn rtc(mut self, config: net::adapter::net::rtc::RtcConfig) -> Self {
        self.rtc = Some(config);
        self
    }

    pub fn identity(mut self, identity: crate::identity::Identity) -> Self {
        self.identity = Some(identity);
        self
    }

    /// Set heartbeat interval in milliseconds.
    pub fn heartbeat_ms(mut self, ms: u64) -> Self {
        self.heartbeat_interval = Duration::from_millis(ms);
        self
    }

    /// Set session timeout in milliseconds.
    pub fn session_timeout_ms(mut self, ms: u64) -> Self {
        self.session_timeout = Duration::from_millis(ms);
        self
    }

    /// Set number of inbound shards.
    pub fn shards(mut self, n: u16) -> Self {
        self.num_shards = n;
        self
    }

    /// Pin this node to a specific subnet. Defaults to
    /// [`SubnetId::GLOBAL`](crate::subnets::SubnetId) — no
    /// restriction. Visibility checks on the publish + subscribe
    /// paths compare against this value.
    pub fn subnet(mut self, id: net::adapter::net::SubnetId) -> Self {
        self.subnet = Some(id);
        self
    }

    /// Install a subnet policy that derives each peer's subnet from
    /// their capability announcement. Mesh-wide policy consistency
    /// is assumed — mismatched policies across nodes lead to
    /// asymmetric views of peer subnets.
    ///
    /// Accepts either an owned `SubnetPolicy` or an `Arc<SubnetPolicy>`
    /// via blanket `Into` support — useful when several builders
    /// share one policy at node construction time.
    pub fn subnet_policy(
        mut self,
        policy: impl Into<Arc<net::adapter::net::SubnetPolicy>>,
    ) -> Self {
        self.subnet_policy = Some(policy.into());
        self
    }

    /// Trust a subnet AUTHORITY (SUBNET_AUTH_SDK_PLAN.md §3.3).
    /// Repeatable — one config per authority; duplicates, empty root
    /// sets, duplicate roots, and zero lifetimes fail at `build()`,
    /// before any node exists. An empty overall set means every
    /// protected subnet assertion fails closed.
    pub fn subnet_authority(mut self, config: crate::subnet::SubnetAuthorityConfig) -> Self {
        self.subnet_authorities.push(config);
        self
    }

    /// This node's own SECURITY attachment point — the local topology
    /// coordinate credentials are checked against. Distinct from
    /// [`subnet`](Self::subnet), which remains unauthenticated routing
    /// state; omitting this preserves the core compatibility fallback
    /// (attachment = topology subnet), which protected deployments
    /// should not rely on.
    pub fn subnet_attachment(mut self, path: crate::subnet::TopologySubnetId) -> Self {
        self.subnet_attachment = Some(path);
        self
    }

    /// Record the peers this node dials in the file at `path`, keep them
    /// attached, and redial all of them when a node is built again on the
    /// same file — a restarted process reconnects to its peers the moment
    /// it starts instead of waiting for them. The file holds node ids,
    /// Noise public keys and addresses, nothing secret. See
    /// [`Mesh::keep_attached`].
    ///
    /// The redial runs when the node starts: register handlers before
    /// starting it, so a restarted process never reaches a peer that still
    /// lists its capabilities before it can serve them.
    pub fn peer_store(mut self, path: impl Into<std::path::PathBuf>) -> Self {
        self.peer_store = Some(path.into());
        self
    }

    /// Persist accepted subnet revocation floors (subtree and subject) in
    /// `dir`, replayed before any admission on restart — so a restarted
    /// verifier can never re-admit a subject it removed.
    pub fn subnet_floor_store(mut self, dir: impl Into<std::path::PathBuf>) -> Self {
        self.subnet_floor_store = Some(dir.into());
        self
    }

    /// Keep this node's Noise static key across restarts: nodes that pinned
    /// it (e.g. from an invite or bundle this node issued) can then reach it
    /// again.
    ///
    /// Without it, a builder given an [`identity`](Self::identity) derives
    /// the key from that identity
    /// ([`NoiseStaticKey::derive_from_identity`](net::adapter::net::NoiseStaticKey::derive_from_identity)),
    /// so it is stable anyway; a builder with no identity generates a
    /// fresh key per build. Set this to keep the Noise key independent of
    /// the identity (rotate one without the other).
    pub fn noise_static_key(mut self, key: net::adapter::net::NoiseStaticKey) -> Self {
        self.static_key = Some(key);
        self
    }

    /// Treat an ordinary configured channel as a subnet control-fact
    /// ARRIVAL PATH. Confers no authority: facts verify by signature
    /// regardless of how they arrive.
    pub fn subnet_control_channel(mut self, channel: net::adapter::net::ChannelName) -> Self {
        self.subnet_control_channel = Some(channel);
        self
    }

    /// Configure a NAMED subnet export (SUBNET_AUTH_SDK_PLAN.md §3.3):
    /// a provider-local label an application later serves against with
    /// [`Mesh::serve_subnet_exported`], resolved once here into a
    /// checked access mode + export binding. The name is neither
    /// announced nor accepted from callers. Repeatable; empty or
    /// duplicate names fail at `build()`.
    pub fn subnet_export(
        mut self,
        name: impl Into<String>,
        access: crate::subnet::SubnetExportAccess,
        subnet: crate::subnet::SubnetRef,
        topology_epoch: u32,
    ) -> Self {
        self.subnet_exports.push(crate::subnet::NamedSubnetExport {
            name: name.into(),
            access,
            subnet,
            topology_epoch,
        });
        self
    }

    /// Turn on the capability-sensing plane
    /// (`docs/internal/plans/CAPABILITY_SENSING_SDK_INTEGRATION_PLAN.md`
    /// §4.5). Off by default — sensing ships dark, and
    /// [`Mesh::sensing`] refuses loudly until this is called.
    ///
    /// This alone makes the node a sensing consumer/relay. SERVING
    /// readiness additionally needs
    /// [`sensing_incarnation`](Self::sensing_incarnation).
    pub fn enable_sensing(mut self) -> Self {
        self.enable_sensing = true;
        self
    }

    /// Supply this node's persisted sensing
    /// [`Incarnation`](crate::sensing::Incarnation) — the provider boot
    /// epoch its signed readiness sequence is ordered under.
    ///
    /// Required to SERVE readiness, and fail-closed without it:
    /// [`SensingClient::provide`](crate::sensing::SensingClient::provide)
    /// refuses rather than installing an evaluator on a node that can
    /// never sign. Derive the value with
    /// [`next_incarnation`](crate::sensing::next_incarnation) over real
    /// durable storage BEFORE building the mesh; a per-boot random
    /// value cannot be ordered and would be poisoned as equivocation
    /// after a restart.
    pub fn sensing_incarnation(
        mut self,
        incarnation: net::adapter::net::behavior::sensing::Incarnation,
    ) -> Self {
        self.sensing_incarnation = Some(incarnation);
        self
    }

    /// Pin this mesh's publicly-advertised reflex `SocketAddr` to
    /// the supplied external address. The classifier's background
    /// sweep is skipped; the node starts in `NatClass::Open` with
    /// `reflex_addr = Some(external)` on outbound capability
    /// announcements.
    ///
    /// Intended for:
    ///
    /// - **Port-forwarded servers.** An operator who has manually
    ///   configured a port forward knows the external address and
    ///   shouldn't wait on peer-probing to discover it.
    /// - **Stage-4 port mapping (UPnP / NAT-PMP / PCP).** A
    ///   successful mapping installation will set this on behalf
    ///   of the caller.
    ///
    /// **Optimization, not correctness.** Nodes without an
    /// override still reach every peer through the routed-
    /// handshake path — the override just cuts the classifier
    /// round-trip when the answer is already known.
    ///
    /// Requires the `nat-traversal` cargo feature.
    #[cfg(feature = "nat-traversal")]
    pub fn reflex_override(mut self, external: SocketAddr) -> Self {
        self.reflex_override = Some(external);
        self
    }

    /// Opt into opportunistic UPnP-IGD / NAT-PMP / PCP port
    /// mapping at startup. When set, the mesh spawns a
    /// [`PortMapperTask`](net::adapter::net::traversal::portmap)
    /// during `start()` that:
    ///
    /// 1. Probes NAT-PMP against the OS-discovered default
    ///    gateway (1 s deadline).
    /// 2. Falls back to UPnP via SSDP discovery (2 s deadline).
    /// 3. On install success, pins the reflex override to the
    ///    mapped external address — the mesh advertises itself
    ///    as `Open` to peers without a classifier round-trip.
    /// 4. Renews every 30 min; revokes on shutdown; falls back
    ///    to the classifier on three consecutive renewal
    ///    failures.
    ///
    /// **Optimization, not correctness.** A node whose router
    /// doesn't speak UPnP / NAT-PMP still reaches every peer
    /// through the routed-handshake path. Off by default
    /// because port mapping modifies state on the operator's
    /// router.
    ///
    /// Requires the `port-mapping` cargo feature. The flag is
    /// silently ignored when the feature is off.
    #[cfg(feature = "port-mapping")]
    pub fn try_port_mapping(mut self, enabled: bool) -> Self {
        self.try_port_mapping = enabled;
        self
    }

    /// Carry this node's Noise static public key in its signed capability
    /// announcements, so a peer that learns of it through a hub can open an
    /// endpoint-authenticated session to it ([`Mesh::ensure_session`]).
    /// Off by default: a peer predating the field would drop the
    /// announcement.
    pub fn announce_noise_key(mut self, announce: bool) -> Self {
        self.announce_noise_key = announce;
        self
    }

    /// Announce this node's capabilities as signed entry parts, so a set
    /// larger than one packet (many tools, inline schemas, hundreds of
    /// services) reaches peers instead of being refused. On by default
    /// (the transition release); the whole-set announcement still goes out
    /// beside the parts while it fits one packet, for peers that predate
    /// parts. `false` restores the one-packet announcement, refused when it
    /// does not fit. See `MeshNodeConfig::capability_parts`.
    pub fn capability_parts(mut self, enable: bool) -> Self {
        self.capability_parts = Some(enable);
        self
    }

    /// The most event bytes held for [`Mesh::recv`] and
    /// [`Mesh::recv_shard`]. Past it, a reliable event waits with its
    /// sender, which sends it again, and a fire-and-forget one is dropped.
    /// Default 64 MiB; `usize::MAX` is no limit. See
    /// `MeshNodeConfig::inbound_queue_bytes`.
    pub fn inbound_queue_bytes(mut self, bytes: usize) -> Self {
        self.inbound_queue_bytes = Some(bytes);
        self
    }

    /// The largest UDP datagram to send. Set it to 1,472 on Ethernet with IPv4, or to 1,232 where the
    /// path is not known, if the network loses packets: a larger datagram is cut
    /// up by IP, and one lost piece loses all of it. The default is about 8 KB.
    /// Events that do not fit are cut for peers that put them together; one from
    /// before 0.52 gets them in a larger datagram. See
    /// `MeshNodeConfig::max_datagram_bytes`.
    pub fn max_datagram_bytes(mut self, bytes: usize) -> Self {
        self.max_datagram_bytes = Some(bytes);
        self
    }

    /// Whether to find out how large a datagram the path to each peer takes, and
    /// send none that is larger. The default is `true`. Turn it off to send
    /// `max_datagram_bytes` to every peer, which costs less processor time for
    /// bulk data over a network that loses nothing. See
    /// `MeshNodeConfig::find_datagram_size`.
    pub fn find_datagram_size(mut self, enable: bool) -> Self {
        self.find_datagram_size = Some(enable);
        self
    }

    /// The most other nodes, and edges between them, that the node keeps track
    /// of to find routes. Raise them on a mesh of more than 10,000 nodes, or
    /// a densely connected one. See `MeshNodeConfig::proximity_max_nodes`.
    pub fn proximity_limits(mut self, nodes: usize, edges: usize) -> Self {
        self.proximity_limits = Some((nodes, edges));
        self
    }

    /// Name the nodes that vote on [`Mesh::claim_island_exclusive`], by node
    /// id. Without this the host of an island decides alone who holds it,
    /// which needs no setting, and a claim ends when the host restarts. With
    /// an odd number of voters, say three, a claim survives the loss of the
    /// smaller half.
    ///
    /// **It has to be the same on every node of the mesh**: two nodes with
    /// different voters can both win one island. To change it, add or remove
    /// one voter on every node, and wait 30 s before the next. Every
    /// claimant has to be connected to the voters. A voter needs a fixed
    /// [`identity`](Self::identity), as its node id comes from that.
    pub fn island_voters(mut self, voters: impl IntoIterator<Item = u64>) -> Self {
        self.island_voters = voters.into_iter().collect();
        self
    }

    /// Enable the background direct-path upgrade: once a session
    /// to a peer is established via a relay, the mesh
    /// opportunistically re-handshakes over a direct path and
    /// migrates the session, cutting relay hops out of the data
    /// plane. The swap is guarded by the migration contract
    /// (lower-id initiator, compare-and-swap install, busy-session
    /// deferral) so in-flight work is never dropped.
    ///
    /// **Optimization, not correctness** — traffic rides the relay
    /// until (and unless) a direct path lands. On by default; pass
    /// `false` to pin traffic to the relay path.
    ///
    /// Requires the `nat-traversal` cargo feature.
    #[cfg(feature = "nat-traversal")]
    pub fn auto_direct_upgrade(mut self, enabled: bool) -> Self {
        self.auto_direct_upgrade = enabled;
        self
    }

    /// Size the replay guard that protected (org-admitted) calls to this node
    /// pass through. A call counts for 30 s, so a cap of N admits about N / 30
    /// calls a second, sustained. It is refused if it comes again for as long
    /// as its proof is good, whatever the cap.
    ///
    /// The defaults allow ~17,000 a second to the node, which takes ~500 MiB.
    /// 3,000 a second take ~60 MiB.
    /// One caller on a quiet node may use half of that (an external
    /// organization, ~6,500 a second); once the guard is that full, each
    /// caller and each external organization is held to ~1,100. Set
    /// `fair_share_from_percent` to 0 to hold them to it always. An invalid
    /// config fails [`Self::build`].
    pub fn admission_replay(mut self, config: AdmissionReplayConfig) -> Self {
        self.admission_replay = Some(config);
        self
    }

    /// Set how many protected (org-admitted) calls to this node may be active
    /// at once: 4,096 in all, 256 per caller and 512 per external organization
    /// by default ([`ProtectedCallLimits::q1_defaults`]).
    ///
    /// A call holds its slot until its handler returns, so a caller with N
    /// slots is served at most N / handler time calls a second: at 256 slots
    /// and a 100 ms handler, 2,560. A call over the limit is refused as
    /// unavailable and may be retried. Invalid limits fail [`Self::build`].
    #[cfg(feature = "cortex")]
    pub fn protected_call_limits(mut self, limits: ProtectedCallLimits) -> Self {
        self.protected_call_limits = Some(limits);
        self
    }

    /// Say that the mesh key is public, as on an open mesh. Anybody can then
    /// connect and claim any node id, so this node sends calls to a node it
    /// knows by id only on a session that authenticates it.
    pub fn public_psk(mut self, public: bool) -> Self {
        self.public_psk = public;
        self
    }

    /// Whether this node carries for others: relays their packets and
    /// announcements, and introduces them to each other. By default it does for
    /// everybody on a private mesh. Where the key is public it does only between
    /// members of its own organization; there `true` makes a hub, which anybody
    /// may run, and `false` carries for nobody.
    pub fn carry(mut self, carry: bool) -> Self {
        self.carry = Some(carry);
        self
    }

    /// Where others reach this hub (`host:port`), announced where the key is
    /// public so that they find it. Only with [`Self::carry`] `true`.
    pub fn hub_addr(mut self, addr: impl Into<String>) -> Self {
        self.hub_addr = Some(addr.into());
        self
    }

    /// Where the key is public, the most sessions others may open to this node
    /// from one IPv4 address or IPv6 /64. Default 64. Raise it for a hub that
    /// serves many people behind one address. See
    /// `MeshNodeConfig::sessions_per_source`.
    pub fn sessions_per_source(mut self, sessions: usize) -> Self {
        self.sessions_per_source = Some(sessions);
        self
    }

    /// Where the key is public, the most sessions others may open to this node:
    /// by default 16,384 for a hub and 1,024 for any other. A full node refuses
    /// newcomers and closes nobody's session. See `MeshNodeConfig::max_sessions`.
    pub fn max_sessions(mut self, sessions: usize) -> Self {
        self.max_sessions = Some(sessions);
        self
    }

    /// Whose sessions this node accepts, and whom it connects to, once it
    /// belongs to an organization. By default only current members of that
    /// organization: list the others it works with in
    /// [`SessionMembership::Members`], on both sides. A node without an
    /// organization accepts anyone who has the mesh key.
    pub fn session_membership(mut self, policy: SessionMembership) -> Self {
        self.session_membership = policy;
        self
    }

    /// Build the mesh node.
    pub async fn build(self) -> Result<Mesh> {
        // Use the caller's identity if one was set, otherwise mint an
        // ephemeral one. `MeshNode::new` takes the keypair by value,
        // so clone it out of the Arc when we have a shared identity.
        let (keypair, sdk_identity) = match self.identity {
            Some(id) => (id.keypair().as_ref().clone(), Some(id)),
            None => (EntityKeypair::generate(), None),
        };

        let mut config = MeshNodeConfig::new(self.bind_addr, self.psk)
            .with_heartbeat_interval(self.heartbeat_interval)
            .with_session_timeout(self.session_timeout)
            .with_num_shards(self.num_shards)
            .with_handshake(3, Duration::from_secs(5));
        // OSDK-L N: record whether the CALLER supplied the identity. The org
        // facade refuses to bind credentials to a generated fallback, and a
        // binding holding only `Arc<MeshNode>` cannot otherwise tell.
        config.configured_identity = sdk_identity.is_some();
        // R6: the RTC transport, if the caller asked for one.
        #[cfg(feature = "webrtc")]
        {
            config.rtc = self.rtc;
        }
        if let Some(id) = self.subnet {
            config = config.with_subnet(id);
        }
        if let Some(policy) = self.subnet_policy {
            config = config.with_subnet_policy(policy);
        }
        // SSDK §3.3 — the authority plane. Every configuration mistake
        // fails HERE, before any node exists; the named-export map is
        // resolved once and frozen beside the handle.
        crate::subnet::validate_subnet_authorities(&self.subnet_authorities)
            .map_err(|e| SdkError::Config(e.to_string()))?;
        for authority in self.subnet_authorities {
            config = config.with_subnet_authority(authority);
        }
        if let Some(attachment) = self.subnet_attachment {
            // Direct field write: the core deliberately has no
            // `with_subnet_attachment` (the `configured_identity`
            // precedent).
            config.subnet_attachment = Some(attachment);
        }
        if let Some(channel) = self.subnet_control_channel {
            config = config.with_subnet_control_channel(channel);
        }
        if let Some(path) = self.peer_store {
            config = config.with_peer_store(path);
        }
        if let Some(dir) = self.subnet_floor_store {
            config = config.with_subnet_floor_store(dir);
        }
        // An explicit Noise key wins. Without one, `MeshNode::new` derives
        // it from the identity (`configured_identity` above), so a node
        // rebuilt from the same identity keeps its rendezvous address.
        if let Some(key) = self.static_key {
            config = config.with_static_key(key);
        }
        // Review-10 P1-6: the checked map is the NODE's, resolved and
        // frozen by `MeshNode::new`. Pushing the entries into the config
        // rather than building a second map here is what keeps Rust,
        // Node, Python, Go, and C resolving one name against one map.
        // Empty and duplicate labels still fail before the node exists —
        // just one layer down.
        for export in self.subnet_exports {
            config = config.with_subnet_export(export);
        }
        // Sensing (§4.5). The incarnation is passed through
        // independently of the master switch: core keeps the origin
        // role fail-closed on the pair, and `Mesh::sensing()` /
        // `SensingClient::provide` report the missing half by name
        // rather than leaving the plane silently dark.
        if self.enable_sensing {
            config = config.with_sensing_coalescing(true);
        }
        if let Some(incarnation) = self.sensing_incarnation {
            config = config.with_sensing_incarnation(incarnation);
        }
        #[cfg(feature = "nat-traversal")]
        if let Some(external) = self.reflex_override {
            config = config.with_reflex_override(external);
        }
        if self.announce_noise_key {
            config = config.with_announce_noise_key(true);
        }
        if let Some(enable) = self.capability_parts {
            config = config.with_capability_parts(enable);
        }
        if let Some(bytes) = self.inbound_queue_bytes {
            config = config.with_inbound_queue_bytes(bytes);
        }
        if let Some(bytes) = self.max_datagram_bytes {
            config = config.with_max_datagram_bytes(bytes);
        }
        if let Some(enable) = self.find_datagram_size {
            config = config.with_find_datagram_size(enable);
        }
        if let Some((nodes, edges)) = self.proximity_limits {
            config = config.with_proximity_limits(nodes, edges);
        }
        config = config.with_island_voters(self.island_voters);
        #[cfg(feature = "port-mapping")]
        if self.try_port_mapping {
            config = config.with_try_port_mapping(true);
        }
        // Unconditional pass-through, not `if self.auto_direct_upgrade`:
        // the flag now defaults on, so an opt-in-only plumbing would make
        // `.auto_direct_upgrade(false)` a silent no-op.
        #[cfg(feature = "nat-traversal")]
        {
            config = config.with_auto_direct_upgrade(self.auto_direct_upgrade);
        }

        if let Some(replay) = self.admission_replay {
            config = config.with_admission_replay_config(replay);
        }
        config = config.with_session_membership(self.session_membership);
        config = config.with_public_psk(self.public_psk);
        if let Some(sessions) = self.sessions_per_source {
            config = config.with_sessions_per_source(sessions);
        }
        if let Some(sessions) = self.max_sessions {
            config = config.with_max_sessions(sessions);
        }
        config.carry = self.carry;
        config.hub_addr = self.hub_addr;
        #[cfg(feature = "cortex")]
        if let Some(limits) = self.protected_call_limits {
            config = config.with_protected_call_limits(limits);
        }

        let mut node = MeshNode::new(keypair, config).await?;
        // Install a shared ChannelConfigRegistry so `register_channel`
        // can add entries without needing `&mut Mesh` — the registry
        // itself uses interior mutability (DashMap).
        let channel_configs = Arc::new(ChannelConfigRegistry::new());
        node.set_channel_configs(channel_configs.clone());
        // Hand the caller's TokenCache to the mesh so channel auth
        // (`require_token` / `can_subscribe` / `can_publish`) has one
        // to consult: it supplies the RevocationRegistry, the
        // clock-skew tolerance, and the local node's own credentials
        // (the PUBLISH token the publish path resolves via
        // `get_for_action`). Incoming subscriber tokens are NOT
        // installed into it — they are verified inline against the
        // channel's `token_roots` and retained as chains.
        //
        // Without an identity a fresh cache is installed, as the Node,
        // Python and C bindings always do: it carries no credentials of
        // its own, but it supplies the revocation and clock-skew policy
        // subscriber chains are verified against. With none, `require_token`
        // channels refused every subscriber at subscribe (the core's M4
        // rule), valid ones included (SDK audit 2026-10-11).
        match sdk_identity.as_ref() {
            Some(id) => node.set_token_cache(id.token_cache().clone()),
            None => node.set_token_cache(Arc::new(net::adapter::net::identity::TokenCache::new())),
        }
        Ok(Mesh {
            node: Arc::new(node),
            channel_configs,
            recv_cursor: Arc::new(AtomicU16::new(0)),
            identity: sdk_identity,
            #[cfg(feature = "tool")]
            tool_metadata_fetch: Arc::new(parking_lot::Mutex::new(None)),
            #[cfg(feature = "tool")]
            tool_watch: Arc::new(parking_lot::Mutex::new(None)),
            #[cfg(all(feature = "net", feature = "cortex"))]
            a2a_org_caller: Arc::new(parking_lot::Mutex::new(None)),
        })
    }
}

/// A multi-peer mesh node.
///
/// Manages encrypted connections to multiple peers over a single UDP
/// socket. Supports direct peer-to-peer sends, routed multi-hop sends,
/// automatic failure detection, and rerouting.
pub struct Mesh {
    /// Shared `MeshNode`. `Arc` rather than by-value so NAPI /
    /// FFI bindings can hand the same live node to multiple
    /// wrappers (e.g. a `DaemonRuntime` alongside the existing
    /// `NetMesh` class) without double-owning the underlying
    /// socket. All public methods go through `.inner()` (Arc
    /// deref), so holding the `Arc` changes no existing call
    /// sites.
    node: Arc<MeshNode>,
    /// Channel config registry shared with the underlying `MeshNode`
    /// so `register_channel` / subscriber ACL checks operate on the
    /// same live data.
    channel_configs: Arc<ChannelConfigRegistry>,
    /// Which shard [`Mesh::recv`] starts its sweep from, advanced once
    /// per call.
    ///
    /// Without it, `recv` always starts at shard 0 and stops once it
    /// has `limit` events — so a continuously-fed shard 0 means shards
    /// 1..n are never reached. That is the same starvation as the
    /// shard-0-only bug this replaced, just needing sustained load to
    /// show up. Rotating the start makes every shard the head of the
    /// sweep within `num_shards` calls.
    ///
    /// `Relaxed`: a fairness hint, not a synchronization point. Two
    /// concurrent `recv`s racing to the same start offset costs one
    /// round of fairness, nothing more.
    recv_cursor: Arc<AtomicU16>,
    /// Held onto so the caller's `TokenCache` (and future capability
    /// announcement state) stays alive for the mesh's lifetime —
    /// `MeshNode` was already handed a clone of the keypair, so this
    /// is purely for the auxiliary state that rides alongside.
    identity: Option<crate::identity::Identity>,
    /// Lazy auto-install state for the `tool.metadata.fetch` nRPC
    /// service. The first `Mesh::serve_tool` call locks this
    /// mutex, sees `None`, installs the handler, and stores
    /// `Some(handle)`. Subsequent `serve_tool` calls see `Some(_)`
    /// and skip the install. The handle lives for the lifetime of
    /// the `Mesh`; the service stays registered even after every
    /// individual tool ServeHandle is dropped (low cost — the
    /// handler just answers `NotFound` for every name once the
    /// registry is empty again).
    ///
    /// `pub(crate)` so the SDK's `tool` module — which lives in a
    /// separate file but the same crate — can reach this slot
    /// without an accessor stub.
    #[cfg(feature = "tool")]
    pub(crate) tool_metadata_fetch: Arc<parking_lot::Mutex<Option<crate::mesh_rpc::ServeHandle>>>,
    /// Lazy auto-install state for the `tool.watch` streaming nRPC
    /// service (RT-6 remote watch). Same lifecycle as
    /// `tool_metadata_fetch`: first installer through the mutex
    /// wins, the handle lives for the lifetime of the `Mesh`, and
    /// the service is harmless while no tools are registered (a
    /// subscriber just sees no `Change` frames until one appears).
    /// Installed by every `serve_tool*` path and by the explicit
    /// [`Mesh::serve_tool_watch`].
    #[cfg(feature = "tool")]
    pub(crate) tool_watch: Arc<parking_lot::Mutex<Option<crate::mesh_rpc::ServeHandle>>>,
    /// The organization identity every A2A verb on this mesh presents
    /// (`A2A_PAID_ADMISSION_PLAN.md` §D5).
    ///
    /// Installed rather than passed per call because the paid A2A caller
    /// is *composed*: `net-payments`' `A2aCallerFlow` drives prepare →
    /// purchase → submit through this mesh's own verbs, so a per-call
    /// argument would have to be threaded through a crate that has no
    /// business holding organization credentials. A serving node
    /// configures its principal once; a calling node configures its
    /// identity once, the same way.
    ///
    /// `Mutex<Option<..>>` matching the lazy-serve slots above: reads
    /// clone the `Arc` under a short lock, so an in-flight call keeps the
    /// client alive even if it is cleared immediately after.
    #[cfg(all(feature = "net", feature = "cortex"))]
    pub(crate) a2a_org_caller: Arc<parking_lot::Mutex<Option<Arc<crate::org::OrgClient>>>>,
}

impl Mesh {
    /// Create a builder.
    pub fn builder(bind_addr: &str, psk: &[u8; 32]) -> Result<MeshBuilder> {
        MeshBuilder::new(bind_addr, psk)
    }

    /// Get this node's Noise public key.
    ///
    /// Share this with peers so they can connect to this node.
    pub fn public_key(&self) -> &[u8; 32] {
        self.node.public_key()
    }

    /// Get this node's ID (derived from ed25519 identity).
    pub fn node_id(&self) -> u64 {
        self.node.node_id()
    }

    /// This node's `origin_hash` — the value the bus stamps on outbound
    /// nRPC calls, which a remote handler reads as
    /// `RpcContext::caller_origin`. Use it to admit *this* node in a
    /// caller-scoped authorization check (it is NOT the same as
    /// [`node_id`](Self::node_id)); e.g. `net wrap`'s owner-only default
    /// admits the wrapping node's own `origin_hash`.
    pub fn origin_hash(&self) -> u64 {
        self.node.origin_hash()
    }

    /// Get the local bind address.
    pub fn local_addr(&self) -> SocketAddr {
        self.node.local_addr()
    }

    /// Install (or clear with `None`) the caller-side nRPC
    /// observer for this `Mesh`. Fires on every `call_typed`
    /// completion (success / server error / timeout / transport
    /// error) with a typed [`crate::mesh_rpc::RpcCallEvent`].
    /// See `DECK_DEMO_HARNESS_PLAN.md` Missing Item D for the
    /// design rationale.
    ///
    /// Replaces any previously-installed observer.
    /// Observers run inline on the dispatch task; implementations
    /// must be cheap (push into a bounded ring / mpsc, not
    /// block).
    ///
    /// v1 fires only `RpcDirection::Outbound`; server-side
    /// (inbound) firing is a follow-up.
    #[cfg(feature = "cortex")]
    pub fn set_rpc_observer(&self, observer: Option<crate::mesh_rpc::RpcObserverHandle>) {
        self.node.set_rpc_observer(observer);
    }

    /// Crate-internal accessor for the underlying `MeshNode`.
    /// Used by `mesh_rpc` to delegate the typed RPC API; not
    /// intended for downstream consumers (the public surface
    /// stays on `Mesh` itself). Gated on the same feature
    /// combination as its sole consumer (`mesh_rpc` /
    /// `mesh_rpc_resilience`) so feature combinations that
    /// exclude either don't trip dead-code lints.
    pub fn node(&self) -> &Arc<MeshNode> {
        &self.node
    }

    /// Connect to a peer as initiator.
    ///
    /// The peer must be listening (call `accept()` on their side).
    /// `peer_pubkey` is the peer's Noise public key from `public_key()`.
    pub async fn connect(
        &self,
        peer_addr: &str,
        peer_pubkey: &[u8; 32],
        peer_node_id: u64,
    ) -> Result<()> {
        let addr: SocketAddr = peer_addr
            .parse()
            .map_err(|e| SdkError::Config(format!("invalid peer address: {}", e)))?;
        self.node.connect(addr, peer_pubkey, peer_node_id).await?;
        Ok(())
    }

    /// Accept an incoming connection as responder.
    ///
    /// Waits for a peer to initiate a Noise handshake.
    /// Returns the peer's address.
    pub async fn accept(&self, peer_node_id: u64) -> Result<SocketAddr> {
        let (addr, _) = self.node.accept(peer_node_id).await?;
        Ok(addr)
    }

    /// Connect to a peer when the responder is already
    /// `start()`ed and hasn't pre-`accept()`'d this initiator's
    /// `node_id` — the standard "remote-attach against a running
    /// daemon" case. Mirror of [`Self::connect`] for that
    /// scenario; the local side must also have `start()` called
    /// before this method (the dispatch loop is what completes
    /// the handshake).
    ///
    /// `relay_addr` is the wire address to send msg1 to. The
    /// degenerate single-hop case (relay == final destination)
    /// is the CLI remote-attach pattern; the multi-hop case
    /// (relay forwards to dest) is the same call signature.
    /// Either way the destination's running dispatch loop
    /// receives msg1 via the routed-handshake protocol and
    /// replies with msg2.
    ///
    /// # Why a separate method from `connect`?
    ///
    /// `connect` uses the direct-handshake protocol, where the
    /// responder must pre-register the initiator's `node_id`
    /// via `accept()` before its `start()`. `connect_via` uses
    /// the routed-handshake protocol — the initiator's full
    /// `node_id` rides inside the Noise msg1 payload, so the
    /// responder learns it on demand. No pre-`accept` needed.
    /// Make sure a live, endpoint-authenticated session with `node_id`
    /// exists before talking to it: an existing one, a direct handshake to
    /// an address it announced, or a routed one through the hop its
    /// forwarded announcement installed — using the Noise key it signed
    /// into its own announcement. See the core `MeshNode::ensure_session`.
    pub async fn ensure_session(
        &self,
        node_id: u64,
        budget: std::time::Duration,
    ) -> Result<net::adapter::net::SessionPath> {
        Ok(self.node.ensure_session(node_id, budget).await?)
    }

    /// Whether the session with `node_id` is known to be that node's own.
    /// Always so for a live session, unless the mesh key is public
    /// ([`MeshBuilder::public_psk`]).
    pub fn peer_session_authenticated(&self, node_id: u64) -> bool {
        self.node.peer_session_authenticated(node_id)
    }

    /// Prove to `node_id`, on the current session, that this node holds its
    /// identity's key. A service that lets in only certain callers can then
    /// recognize this one (`RpcContext::proven_caller`). Cheap when already
    /// done; a new session needs it again.
    pub async fn prove_identity_to(&self, node_id: u64) -> Result<()> {
        Ok(self.node.prove_identity_to(node_id).await?)
    }

    /// Keep `node_id` attached: redial it whenever its session is missing,
    /// goes quiet for three heartbeat intervals (with sensing, about two
    /// seconds), is suspected by the failure detector, or a newer capability era from it shows its process was
    /// replaced and its session no longer answers. Uses the address and key
    /// of the session this node last opened to it; returns `false` when this
    /// node never dialed it (the handshake needs the peer's Noise key — see
    /// [`Self::keep_attached_via`]).
    pub fn keep_attached(&self, node_id: u64) -> bool {
        self.node.keep_attached(node_id)
    }

    /// Change the policy set with [`MeshBuilder::session_membership`]. It
    /// applies to new sessions; open ones stay.
    pub fn set_session_membership(&self, policy: SessionMembership) {
        self.node.set_session_membership(policy);
    }

    /// Show `membership` when connecting, on a node that no organization has
    /// adopted, such as an operator's tool. It has to name this node's
    /// identity.
    pub fn present_membership(
        &self,
        membership: net::adapter::net::behavior::org::OrgMembershipCert,
    ) -> Result<()> {
        Ok(self.node.present_membership(membership)?)
    }

    /// [`Self::keep_attached`], dialing `node_id` at `via` (the peer itself
    /// or a relay toward it) with its Noise public key `pubkey`.
    pub fn keep_attached_via(&self, node_id: u64, via: &str, pubkey: &[u8; 32]) -> Result<()> {
        let addr: SocketAddr = via
            .parse()
            .map_err(|e| SdkError::Config(format!("invalid address: {}", e)))?;
        self.node.keep_attached_via(node_id, addr, *pubkey);
        Ok(())
    }

    /// Stop keeping `node_id` attached; its session, if any, stays.
    /// Returns whether it was kept.
    pub fn release_attached(&self, node_id: u64) -> bool {
        self.node.release_attached(node_id)
    }

    /// The peers this node keeps attached, ascending.
    pub fn attached_peers(&self) -> Vec<u64> {
        self.node.attached_peers()
    }

    pub async fn connect_via(
        &self,
        relay_addr: &str,
        peer_pubkey: &[u8; 32],
        peer_node_id: u64,
    ) -> Result<()> {
        let addr: SocketAddr = relay_addr
            .parse()
            .map_err(|e| SdkError::Config(format!("invalid relay address: {}", e)))?;
        self.node
            .connect_via(addr, peer_pubkey, peer_node_id)
            .await?;
        Ok(())
    }

    /// Make sure there is a working session to `peer_node_id`, dialing it
    /// through `relay_addr` (typically the peer's own address, from a saved
    /// rendezvous) only when needed. The call to make after a restart — on
    /// either side — before talking to a peer again.
    ///
    /// It always dials, because recent traffic on the existing session
    /// does not show the peer still holds it: a peer that has just
    /// restarted lost it, while what it sent before going down still
    /// reads as recent for a few heartbeats. While the dial is pending it
    /// watches the existing session, and whichever answers first settles
    /// it:
    ///
    /// - A peer that restarted (or holds an idle session) accepts the dial
    ///   at once, and this returns on the fresh session.
    /// - A peer still USING the existing session defers the handshake (its
    ///   busy gate will not swap out open streams or unacked data) but keeps
    ///   heartbeating on that session. The first packet it sends there after
    ///   the dial began proves it holds the session, and this returns —
    ///   within about one heartbeat interval — leaving the session in place
    ///   (the deferred dial is dropped).
    /// - Otherwise it keeps re-dialing until a handshake lands or
    ///   [`MeshNode::session_rotation_defer_window`](net::adapter::net::MeshNode::session_rotation_defer_window)
    ///   (plus a margin for one more attempt) has passed. That window is how
    ///   long a peer still holding this node's previous session defers a
    ///   new handshake, so a single `connect_via` (three attempts) can give
    ///   up just before the peer would have accepted.
    ///
    /// Returns the last handshake error if the window runs out.
    pub async fn ensure_attached_via(
        &self,
        relay_addr: &str,
        peer_pubkey: &[u8; 32],
        peer_node_id: u64,
    ) -> Result<()> {
        const MARGIN: Duration = Duration::from_secs(6);
        const WATCH: Duration = Duration::from_millis(50);
        let addr: SocketAddr = relay_addr
            .parse()
            .map_err(|e| SdkError::Config(format!("invalid relay address: {}", e)))?;
        let started = tokio::time::Instant::now();
        let deadline = started + self.node.session_rotation_defer_window() + MARGIN;
        // The peer has spoken on our session since we began: it holds that
        // session (a restarted peer cannot), so the session is the working
        // one. A session the dial itself installed counts too.
        let peer_holds_session = || {
            self.node
                .peer_session_heard_within(peer_node_id, started.elapsed())
        };
        loop {
            // The dial is dropped, not left running, when the watch settles
            // first: nothing may keep the node alive past this call (a
            // binding's `shutdown()` needs sole ownership). Dropping it is
            // safe — it only ever waits inside a handshake attempt, whose
            // pending state cleans itself up on drop, or between attempts;
            // the session install after the handshake does not await.
            let dial = self.node.connect_via(addr, peer_pubkey, peer_node_id);
            tokio::pin!(dial);
            let dialed = loop {
                tokio::select! {
                    result = &mut dial => break result,
                    () = tokio::time::sleep(WATCH) => {
                        if peer_holds_session() {
                            return Ok(());
                        }
                    }
                }
            };
            match dialed {
                Ok(_) => return Ok(()),
                Err(_) if peer_holds_session() => return Ok(()),
                Err(e) if tokio::time::Instant::now() >= deadline => return Err(e.into()),
                // Not accepted yet (deferred, or the peer is still down).
                Err(_) => tokio::time::sleep(Duration::from_millis(250)).await,
            }
        }
    }

    /// Start the receive loop, heartbeat sender, and router.
    ///
    /// Call this after connecting to peers. Events won't be received
    /// until `start()` is called. Idempotent: starting a running node
    /// is `Ok`.
    ///
    /// # Errors
    ///
    /// [`SdkError::StartRefused`] when nothing was started, for example
    /// because an `accept()` is still mid-handshake. The node stays
    /// stopped (its sends would work, but it would process no inbound
    /// packet); retry once the condition clears.
    pub fn start(&self) -> Result<()> {
        // One start: it takes the node's `Arc`, which is what the
        // periodic capability re-announce and the trailing-edge
        // announce flush both need.
        self.node.try_start()?;
        Ok(())
    }

    /// Number of connected peers.
    pub fn peer_count(&self) -> usize {
        self.node.peer_count()
    }

    /// Whether `peer_node_id` has sent this node anything authenticated
    /// within `window`, heartbeats included. `false` when there is no session
    /// with it.
    ///
    /// Cheap, and sends nothing. A peer that just died still counts as heard
    /// until `window` has passed, and an idle one is heard only once per
    /// heartbeat interval (5 s by default).
    pub fn peer_heard_within(&self, peer_node_id: u64, window: Duration) -> bool {
        self.node.peer_session_heard_within(peer_node_id, window)
    }

    /// The largest UDP datagram that this node fills for `peer_node_id` at
    /// present ([`MeshBuilder::find_datagram_size`]). `None` when there is no
    /// session with it, or one that does not go over UDP.
    pub fn datagram_size_towards(&self, peer_node_id: u64) -> Option<usize> {
        self.node.datagram_size_towards(peer_node_id)
    }

    // ---- Sending ----

    /// Send a serializable event to a direct peer.
    pub async fn send_to(&self, peer_addr: &str, event: &impl Serialize) -> Result<()> {
        let addr: SocketAddr = peer_addr
            .parse()
            .map_err(|e| SdkError::Config(format!("invalid address: {}", e)))?;
        let json = serde_json::to_vec(event)?;
        let batch = net::event::Batch {
            shard_id: 0,
            events: vec![net::event::InternalEvent::new(Bytes::from(json), 0, 0)],
            sequence_start: 0,
            process_nonce: net::event::batch_process_nonce(),
        };
        self.node.send_to_peer(addr, &batch).await?;
        Ok(())
    }

    /// Send a serializable event via the routing table.
    ///
    /// The event is encrypted for the destination and forwarded through
    /// intermediate nodes if needed. Requires a route to `dest_node_id`
    /// in the routing table and a session with the destination.
    pub async fn send(&self, dest_node_id: u64, event: &impl Serialize) -> Result<()> {
        let json = serde_json::to_vec(event)?;
        let batch = net::event::Batch {
            shard_id: 0,
            events: vec![net::event::InternalEvent::new(Bytes::from(json), 0, 0)],
            sequence_start: 0,
            process_nonce: net::event::batch_process_nonce(),
        };
        self.node.send_routed(dest_node_id, &batch).await?;
        Ok(())
    }

    /// Send raw bytes to a direct peer.
    pub async fn send_raw_to(&self, peer_addr: &str, data: &[u8]) -> Result<()> {
        let addr: SocketAddr = peer_addr
            .parse()
            .map_err(|e| SdkError::Config(format!("invalid address: {}", e)))?;
        let batch = net::event::Batch {
            shard_id: 0,
            events: vec![net::event::InternalEvent::new(
                Bytes::copy_from_slice(data),
                0,
                0,
            )],
            sequence_start: 0,
            process_nonce: net::event::batch_process_nonce(),
        };
        self.node.send_to_peer(addr, &batch).await?;
        Ok(())
    }

    // ---- Receiving ----

    /// Poll for received events across **every** shard.
    ///
    /// Returns up to `limit` events in total, drawing from each shard
    /// in turn.
    ///
    /// This previously polled shard 0 only, on the reasoning that
    /// "most events land here for single-stream sends". They do not:
    /// inbound traffic is placed on `stream_id % num_shards`, so at
    /// the default of four shards a caller saw only the stream ids
    /// congruent to 0 and silently missed three quarters of them. The
    /// doc comment already claimed all shards; the body now matches
    /// it.
    ///
    /// **The sweep starts from a rotating shard**, advanced once per
    /// call. Starting at 0 every time and stopping at `limit` is the
    /// same starvation in a thinner disguise: a continuously-fed shard
    /// 0 that can fill the limit alone means shards 1..n are never
    /// reached, so a quiet stream on shard 3 stays invisible for as
    /// long as shard 0 keeps up. Rotating bounds that wait at
    /// `num_shards` calls.
    ///
    /// A consequence worth knowing: events are not returned in shard
    /// order, and the shard a sweep starts from changes between calls.
    /// Use [`Self::recv_shard`] with [`Self::shard_for_stream`] when
    /// you want one specific stream and not a merge.
    pub async fn recv(&self, limit: usize) -> Result<Vec<StoredEvent>> {
        let shards = self.node.num_shards().max(1);
        // `fetch_add` wraps at u16::MAX; `start` is reduced modulo
        // `shards` at use, so a wrap costs at most one round of
        // fairness — the same as the concurrent-caller race above.
        let start = self.recv_cursor.fetch_add(1, AtomicOrdering::Relaxed) % shards;
        let mut out = Vec::new();
        for offset in 0..shards {
            if out.len() >= limit {
                break;
            }
            // One definition of the arithmetic, shared with the Node
            // binding's `poll` — see `rotating_shard` for why the
            // obvious `(start + offset) % shards` is wrong in `u16`.
            let shard = ::net::shard::rotating_shard(start, offset, shards);
            let remaining = limit - out.len();
            let result = self.node.poll_shard(shard, None, remaining).await?;
            out.extend(result.events);
        }
        Ok(out)
    }

    /// Poll a specific shard for events.
    ///
    /// Pair with [`Self::shard_for_stream`]: polling an arbitrary
    /// shard for a known stream id is how the shard-0 assumption went
    /// unnoticed.
    pub async fn recv_shard(&self, shard_id: u16, limit: usize) -> Result<Vec<StoredEvent>> {
        let result = self.node.poll_shard(shard_id, None, limit).await?;
        Ok(result.events)
    }

    /// Number of shards inbound stream traffic is spread across.
    pub fn num_shards(&self) -> u16 {
        self.node.num_shards()
    }

    /// The inbound shard `stream_id`'s events land on.
    ///
    /// `mesh.recv_shard(mesh.shard_for_stream(id), limit)` is the
    /// targeted read; [`Self::recv`] is the merge.
    pub fn shard_for_stream(&self, stream_id: u64) -> u16 {
        self.node.shard_for_stream(stream_id)
    }

    // ---- Channels (distributed pub/sub) ----

    /// Register a channel on this publisher. Subscribers who ask to
    /// join are validated against `config` before being added to the
    /// subscriber roster.
    ///
    /// `config.channel_id` must be built from the same canonical name
    /// subscribers pass to `subscribe_channel`. The registry keys on
    /// the canonical name (not the u16 hash) to avoid ACL bypass via
    /// hash collision.
    ///
    /// Idempotent: re-registering the same channel replaces the prior
    /// config.
    pub fn register_channel(&self, config: ChannelConfig) {
        self.channel_configs.insert(config);
    }

    /// Register a **prefix-matched** channel config. Any channel name
    /// starting with `prefix` that has no exact-match entry resolves
    /// to `config`; when several prefixes match, the longest wins.
    ///
    /// Use this to install an ACL over a family of dynamically-named
    /// channels — notably nRPC's per-caller reply channels, where
    /// `<service>.replies.` covers every
    /// `<service>.replies.<caller_origin>` without pre-registering
    /// each one.
    ///
    /// Registering a prefix ACL **before** `serve_rpc*` is the
    /// supported way to override nRPC's permissive defaults: auto-
    /// registration installs its default only when the prefix is
    /// otherwise unclaimed, so an entry made here survives.
    ///
    /// Token gates on a prefix entry are evaluated against the
    /// **requested concrete channel**, not the sentinel
    /// `config.channel_id`. So a grant stays bound per channel: a token
    /// minted for `<prefix><a>` does not authorize `<prefix><b>`, and a
    /// token minted for the sentinel authorizes nothing real. Mint
    /// per-channel tokens; a sentinel-scoped one is not a broader key,
    /// it is a useless one.
    ///
    /// Idempotent: re-registering the same prefix replaces the prior
    /// config.
    pub fn register_channel_prefix(&self, prefix: impl Into<String>, config: ChannelConfig) {
        self.channel_configs.insert_prefix(prefix, config);
    }

    /// Ask `publisher_node_id` to add this node to `channel`'s
    /// subscriber set. Blocks until the publisher's `Ack` arrives or
    /// the mesh's membership-ack timeout elapses.
    ///
    /// Returns `Ok(())` on acceptance; rejection (unauthorized /
    /// unknown channel / rate-limited / too-many-channels) surfaces
    /// as `SdkError::ChannelRejected(reason)`. Network-level failures
    /// surface as `SdkError::Adapter(...)`.
    ///
    /// This bare form presents no credential. On a **token-gated**
    /// channel it is always rejected — the publisher requires a token
    /// chain on *every* subscribe and does not honor a credential
    /// presented on a previous subscribe (e.g. before a reconnect or
    /// roster eviction). Re-subscribe with
    /// [`Self::subscribe_channel_with`] carrying the token each time.
    pub async fn subscribe_channel(
        &self,
        publisher_node_id: u64,
        channel: &ChannelName,
    ) -> Result<()> {
        self.subscribe_channel_with(publisher_node_id, channel, SubscribeOptions::default())
            .await
    }

    /// Subscribe with options — optionally presenting a
    /// [`PermissionToken`](crate::identity::PermissionToken).
    ///
    /// Use this when the publisher registered the channel with
    /// `token_roots` (token enforcement) and/or a `subscribe_caps`
    /// filter that your node's capabilities alone don't satisfy. The
    /// publisher verifies the presented token chain on arrival — it
    /// must root at one of the channel's `token_roots`, bind at its
    /// leaf to the subscribing peer's `EntityId`, and authorize
    /// `SUBSCRIBE` at every link — then retains it to re-check expiry
    /// and revocation while the subscription lives.
    ///
    /// The credential must be presented on **every** subscribe: a
    /// previously-accepted chain is not reused for a later bare
    /// [`Self::subscribe_channel`], so after a reconnect or roster
    /// eviction you must call this again with the token.
    pub async fn subscribe_channel_with(
        &self,
        publisher_node_id: u64,
        channel: &ChannelName,
        opts: SubscribeOptions,
    ) -> Result<()> {
        let result = match (opts.token, opts.chain) {
            (Some(_), Some(_)) => {
                return Err(SdkError::Config(
                    "subscribe with a token or a chain, not both".to_string(),
                ))
            }
            (None, Some(chain)) => {
                self.node
                    .subscribe_channel_with_chain(publisher_node_id, channel.clone(), chain)
                    .await
            }
            (Some(token), None) => {
                self.node
                    .subscribe_channel_with_token(publisher_node_id, channel.clone(), token)
                    .await
            }
            (None, None) => {
                self.node
                    .subscribe_channel(publisher_node_id, channel.clone())
                    .await
            }
        };
        match result {
            Ok(()) => Ok(()),
            Err(e) => Err(adapter_to_channel_error(e)),
        }
    }

    /// Install this node's managed publish chain for `channel` (a delegated
    /// chain whose leaf is this node). One per channel: a different chain
    /// already installed is refused, never overwritten. Returns its
    /// fingerprint, the key for [`Self::remove_publish_chain_if`]. Publishing
    /// still requires this node's own `ChannelConfig` to trust the root.
    pub fn install_publish_chain(
        &self,
        channel: &ChannelName,
        chain: net::adapter::net::identity::TokenChain,
    ) -> std::result::Result<[u8; 32], net::adapter::net::PublishChainConflict> {
        self.node.install_publish_chain(channel, chain)
    }

    /// The fingerprint of the publish chain held for `channel`, if any.
    pub fn publish_chain_fingerprint(&self, channel: &ChannelName) -> Option<[u8; 32]> {
        self.node.publish_chain_fingerprint(channel)
    }

    /// Remove the publish chain for `channel` only if it is exactly the
    /// incarnation `fingerprint` names (never a successor), evicting its
    /// tokens from the token cache so no fallback keeps authorizing it.
    pub fn remove_publish_chain_if(&self, channel: &ChannelName, fingerprint: &[u8; 32]) -> bool {
        self.node.remove_publish_chain_if(channel, fingerprint)
    }

    /// Mirror of [`Self::subscribe_channel`]. Idempotent on the
    /// publisher side — unsubscribing a non-subscriber still returns
    /// `Ok(())`.
    pub async fn unsubscribe_channel(
        &self,
        publisher_node_id: u64,
        channel: &ChannelName,
    ) -> Result<()> {
        match self
            .node
            .unsubscribe_channel(publisher_node_id, channel.clone())
            .await
        {
            Ok(()) => Ok(()),
            Err(e) => Err(adapter_to_channel_error(e)),
        }
    }

    /// Publish one payload to every subscriber of `channel`.
    /// `config.on_failure` controls whether per-peer errors
    /// short-circuit the fan-out. Returns a [`PublishReport`]
    /// describing per-peer outcomes.
    ///
    /// A reliable publish waits for a subscriber whose send window is full,
    /// up to `config.max_wait`, 5 seconds by default.
    pub async fn publish(
        &self,
        channel: &ChannelName,
        payload: Bytes,
        config: PublishConfig,
    ) -> Result<PublishReport> {
        let publisher = ChannelPublisher::new(channel.clone(), config);
        Ok(self.node.publish(&publisher, payload).await?)
    }

    /// Fan multiple payloads to every subscriber of `channel` as one
    /// batch per subscriber. Semantics match [`Self::publish`].
    pub async fn publish_many(
        &self,
        channel: &ChannelName,
        payloads: &[Bytes],
        config: PublishConfig,
    ) -> Result<PublishReport> {
        let publisher = ChannelPublisher::new(channel.clone(), config);
        Ok(self.node.publish_many(&publisher, payloads).await?)
    }

    // ---- Routing ----

    /// Add an ORDINARY route to a destination node.
    ///
    /// This installs a *candidate*, not an override. Each destination
    /// holds at most one ordinary candidate (manual installs like this
    /// one, plus pingwave-learned routes) and at most one protected
    /// candidate (identity-bound, learned from an authenticated
    /// adjacent session). Forwarding selects the lowest-metric live
    /// candidate, and on an equal metric the protected one wins.
    ///
    /// So packets to `dest_node_id` follow `next_hop_addr` only while
    /// no better — or equally good, identity-bound — candidate exists.
    /// A manual route cannot displace an authenticated direct
    /// adjacency, and cannot make protected forwarding resolve at all:
    /// only an authenticated learning path installs a protected
    /// candidate. Calling this with a route the mesh already knows
    /// better is a no-op in effect, not an error.
    ///
    /// Remove it with [`Self::remove_route`], which removes the
    /// ordinary candidate this installed and leaves authenticated
    /// state alone.
    pub fn add_route(&self, dest_node_id: u64, next_hop_addr: &str) -> Result<()> {
        let addr: SocketAddr = next_hop_addr
            .parse()
            .map_err(|e| SdkError::Config(format!("invalid address: {}", e)))?;
        // The SDK takes an operator-typed address; the routing plane
        // keys on the endpoint.
        self.node
            .router()
            .add_route(dest_node_id, net::adapter::net::PeerAddr::Udp(addr));
        Ok(())
    }

    /// Remove the ordinary route added by [`Self::add_route`].
    ///
    /// Removes only the manual/ordinary candidate. Routes the mesh
    /// learned for itself — and any authenticated (protected)
    /// candidate — are unaffected, so this cannot be used to strip a
    /// destination's authenticated state.
    pub fn remove_route(&self, dest_node_id: u64) {
        self.node.router().remove_route(dest_node_id);
    }

    // ---- Mesh topology ----

    /// Block a peer (simulate network partition).
    pub fn block_peer(&self, peer_addr: &str) -> Result<()> {
        let addr: SocketAddr = peer_addr
            .parse()
            .map_err(|e| SdkError::Config(format!("invalid address: {}", e)))?;
        self.node.block_peer(addr);
        Ok(())
    }

    /// Unblock a peer.
    pub fn unblock_peer(&self, peer_addr: &str) -> Result<()> {
        let addr: SocketAddr = peer_addr
            .parse()
            .map_err(|e| SdkError::Config(format!("invalid address: {}", e)))?;
        self.node.unblock_peer(&addr);
        Ok(())
    }

    /// Number of nodes discovered via pingwave propagation.
    pub fn discovered_nodes(&self) -> usize {
        self.node.proximity_graph().node_count()
    }

    // ---- Streams ----

    /// Open (or look up) a logical stream to a peer. See
    /// [`net::adapter::net::MeshNode::open_stream`] for the full contract.
    /// Repeated calls for the same `(peer, stream_id)` are idempotent;
    /// the first open wins and subsequent configs are logged and
    /// ignored.
    pub fn open_stream(
        &self,
        peer_node_id: u64,
        stream_id: u64,
        config: StreamConfig,
    ) -> Result<Stream> {
        // A latched send half is refused typed: retrying the id on this
        // session can never succeed (WIRE-12, RPC-04). Classified only once
        // the core open itself failed, so a successful open — on a
        // replacement session, say — is never second-guessed.
        self.node
            .open_stream(peer_node_id, stream_id, config)
            .map_err(|e| {
                if self.node.is_stream_send_failed(peer_node_id, stream_id) {
                    SdkError::StreamFailed
                } else {
                    SdkError::from(e)
                }
            })
    }

    /// Close the stream this handle owns: drop its `StreamState` and
    /// free the window. Idempotent for the lifetime the handle names.
    ///
    /// Lifetime-fenced. Returns [`SdkError::SessionSuperseded`] when
    /// the peer's session has been replaced since the handle was
    /// opened — the handle is inert, and the stream id it names may be
    /// live on the successor session, which is not this handle's to
    /// tear down. Returns [`SdkError::NotConnected`] when the stream
    /// was closed and reopened on that same session: a different
    /// lifetime holds the id.
    pub fn close_stream_handle(&self, stream: &Stream) -> Result<()> {
        self.node
            .close_stream_handle(stream)
            .map_err(SdkError::from)
    }

    /// [`Self::close_stream_handle`] once the peer has acknowledged everything
    /// sent on a reliable stream, or after `timeout`.
    ///
    /// Closing sooner drops what may still have to be sent again, so the end
    /// of the data can be lost, and refuses the stream's id for the rest of
    /// the session ([`SdkError::StreamFailed`]).
    pub async fn close_stream_gracefully(
        &self,
        stream: &Stream,
        timeout: std::time::Duration,
    ) -> Result<()> {
        self.node
            .close_stream_graceful_handle(stream, timeout)
            .await
            .map_err(SdkError::from)
    }

    /// Close whatever stream is open under `(peer_node_id, stream_id)`:
    /// drop its `StreamState` and free the window. Idempotent.
    ///
    /// **Unfenced by contract** — it addresses an id, not a lifetime.
    /// Prefer [`Self::close_stream_handle`] whenever a handle is in
    /// hand; closing by id with a displaced session's coordinates
    /// tears down whichever lifetime is current, including a
    /// successor session's stream of the same id.
    pub fn close_stream(&self, peer_node_id: u64, stream_id: u64) {
        self.node.close_stream(peer_node_id, stream_id);
    }

    /// Send a batch of events on an explicit stream.
    ///
    /// Returns [`SdkError::Backpressure`] when the stream's per-stream
    /// in-flight window is full (no events were sent — the caller
    /// decides whether to drop, retry, or buffer). [`SdkError::NotConnected`]
    /// when the peer session is gone. [`SdkError::EventTooLarge`] — with
    /// the limit in it — when one event is bigger than a single Net
    /// packet can carry: nothing is sent, and no receiver in the mesh
    /// would have accepted it. Compare against
    /// [`MAX_EVENT_SIZE`](net::adapter::net::MAX_EVENT_SIZE) to split
    /// before sending. All other failures surface as
    /// [`SdkError::Adapter`].
    pub async fn send_on_stream(&self, stream: &Stream, events: &[Bytes]) -> Result<()> {
        self.node
            .send_on_stream(stream, events)
            .await
            .map_err(SdkError::from)
    }

    /// Send events, retrying on `Backpressure` for up to `max_retries`
    /// exponential backoff steps (5 ms → 200 ms, doubling). Credit from the
    /// receiver retries at once and does not use up a step. Transport
    /// errors and `NotConnected` are returned immediately.
    pub async fn send_with_retry(
        &self,
        stream: &Stream,
        events: &[Bytes],
        max_retries: usize,
    ) -> Result<()> {
        self.node
            .send_with_retry(stream, events, max_retries)
            .await
            .map_err(SdkError::from)
    }

    /// Block the calling task until the send succeeds or a transport
    /// error occurs. See [`Mesh::send_with_retry`] for finer control.
    pub async fn send_blocking(&self, stream: &Stream, events: &[Bytes]) -> Result<()> {
        self.node
            .send_blocking(stream, events)
            .await
            .map_err(SdkError::from)
    }

    /// Snapshot of per-stream stats (tx/rx seq, window, in-flight,
    /// backpressure count, activity).
    pub fn stream_stats(&self, peer_node_id: u64, stream_id: u64) -> Option<StreamStats> {
        self.node.stream_stats(peer_node_id, stream_id)
    }

    /// Snapshot stats for every stream in the session to `peer_node_id`.
    pub fn all_stream_stats(&self, peer_node_id: u64) -> Vec<(u64, StreamStats)> {
        self.node.all_stream_stats(peer_node_id)
    }

    // ---- Per-stream inbound (authenticated sender) ----

    /// A pull-based receiver for every event arriving on `stream_id`,
    /// from any peer, WITH the authenticated sender — instead of the
    /// shard queue ([`Self::recv`] / [`Self::recv_shard`]), whose
    /// [`StoredEvent`]s carry none. Each [`StreamInboundEvent::from_node`]
    /// is the peer whose installed session decrypted the packet: the
    /// identity a consumer may authorize on.
    ///
    /// At most `capacity` events wait (at least one: a `capacity` of `0`
    /// is treated as `1`); beyond that an arriving event is dropped and
    /// counted ([`StreamInbox::dropped`]) rather than stalling the
    /// receive loop. One receiver per stream id: `None`
    /// when the stream already has one (an inbox or an
    /// [`Self::on_stream_data`] subscription).
    ///
    /// Closing or dropping the inbox unregisters it, and the stream's
    /// events go back to the shard queue. The inbox holds the node
    /// weakly, so it never keeps the node alive.
    pub fn open_stream_inbox(&self, stream_id: u64, capacity: usize) -> Option<StreamInbox> {
        self.node.open_stream_inbox(stream_id, capacity)
    }

    /// Call `handler` for every event arriving on `stream_id`, from any
    /// peer, WITH the authenticated sender — the push counterpart of
    /// [`Self::open_stream_inbox`].
    ///
    /// `handler` runs **on the mesh's receive path**, once per event, in
    /// delivery order. It must not block: hand the event to a channel and
    /// return. Use [`Self::open_stream_inbox`] for anything that can.
    ///
    /// It must not panic either. In an unwinding build the SDK contains a
    /// panic: that one event is dropped, the receive path carries on, and
    /// [`StreamDataSubscription::panics`] counts it. Under
    /// `panic = "abort"` (this workspace's `release` profile) a panic
    /// aborts the process, and nothing can contain it.
    ///
    /// One receiver per stream id: `None` when the stream already has
    /// one. Closing or dropping the returned [`StreamDataSubscription`]
    /// unregisters exactly this registration — never a later one on the
    /// same stream — and the stream's events go back to the shard queue.
    pub fn on_stream_data<F>(&self, stream_id: u64, handler: F) -> Option<StreamDataSubscription>
    where
        F: Fn(StreamInboundEvent) + Send + Sync + 'static,
    {
        let panics = Arc::new(std::sync::atomic::AtomicU64::new(0));
        // The core calls the sink inline on the receive path, with no
        // unwind guard: an escaping panic would end the receive task for
        // every stream on the node, not just this one.
        let sink: StreamInboundSink = {
            let panics = panics.clone();
            Arc::new(move |event| {
                let call = std::panic::AssertUnwindSafe(|| handler(event));
                if std::panic::catch_unwind(call).is_err() {
                    panics.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
            })
        };
        let registration_id = self.node.register_stream_inbound(stream_id, sink)?;
        Some(StreamDataSubscription {
            node: Arc::downgrade(&self.node),
            stream_id,
            registration_id,
            closed: std::sync::atomic::AtomicBool::new(false),
            panics,
        })
    }

    /// Call `handler` once when `stream_id` ends terminally on this node:
    /// its send half failed — retransmits exhausted, abandoned, or closed
    /// with reliable data unacknowledged — or its receive half abandoned a
    /// message it had already acknowledged. A failed send half then
    /// refuses sends and reopens on this session
    /// (`SdkError::StreamFailed`); an abandoned receive half refuses
    /// further data until the peer resets its send half.
    ///
    /// `handler` runs on the mesh's retransmit tick: it must not block. It
    /// must not panic either: in an unwinding build a panic is contained and
    /// counted ([`StreamTerminalSubscription::panics`]), but under
    /// `panic = "abort"` (this workspace's `release` profile) it aborts the
    /// process, as for [`Self::on_stream_data`]. One sink per stream id: `None` when the
    /// stream already has one. Dropping the returned subscription
    /// unregisters exactly this registration.
    pub fn on_stream_terminal<F>(
        &self,
        stream_id: u64,
        handler: F,
    ) -> Option<StreamTerminalSubscription>
    where
        F: Fn(StreamTerminal) + Send + Sync + 'static,
    {
        let panics = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let sink: net::adapter::net::StreamTerminalSink = {
            let panics = panics.clone();
            Arc::new(move |terminal| {
                let call = std::panic::AssertUnwindSafe(|| handler(terminal));
                if std::panic::catch_unwind(call).is_err() {
                    panics.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
            })
        };
        let registration_id = self.node.register_stream_terminal(stream_id, sink)?;
        Some(StreamTerminalSubscription {
            node: Arc::downgrade(&self.node),
            stream_id,
            registration_id,
            closed: std::sync::atomic::AtomicBool::new(false),
            panics,
        })
    }

    // ---- Capability announcements ----

    /// Announce this node's capabilities to every directly-connected
    /// peer. Self-indexes too, so `find_nodes` called from this same
    /// node matches on the announcement. Multi-hop propagation is
    /// deferred — peers more than one hop away will not see the
    /// announcement.
    ///
    /// Default TTL is 5 minutes; use
    /// [`Self::announce_capabilities_with`] to override.
    pub async fn announce_capabilities(
        &self,
        caps: crate::capabilities::CapabilitySet,
    ) -> Result<()> {
        self.node.announce_capabilities(caps).await?;
        Ok(())
    }

    /// Extended announce with explicit TTL and signing opt-in.
    /// `sign = true` is accepted but currently a no-op; signatures
    /// tie in with Stage E (channel auth), once `node_id` →
    /// `EntityId` binding is wired.
    pub async fn announce_capabilities_with(
        &self,
        caps: crate::capabilities::CapabilitySet,
        ttl: std::time::Duration,
        sign: bool,
    ) -> Result<()> {
        self.node
            .announce_capabilities_with(caps, ttl, sign)
            .await?;
        Ok(())
    }

    /// Query the capability index. Returns node ids whose latest
    /// announcement matches `filter`; includes our own `node_id` if
    /// our own announcement matches.
    pub fn find_nodes(&self, filter: &crate::capabilities::CapabilityFilter) -> Vec<u64> {
        self.node.find_nodes_by_filter(filter)
    }

    /// `node_id`'s capability set as this node has discovered it, with
    /// its `complete` flag, or `None` when nothing is known of it.
    ///
    /// `complete` is `false` only for a peer announcing as capability
    /// parts ([`crate::MeshBuilder::capability_parts`]) whose current
    /// era has not fully arrived: the set holds what has landed, and an
    /// absence in it is not yet evidence. A whole-set announcement, and
    /// this node's own set, is always complete. Evaluate predicates over
    /// it with
    /// [`Predicate::evaluate_partial`](crate::capabilities::predicate::Predicate::evaluate_partial),
    /// passing the flag, so a negated predicate waits for completeness.
    pub fn capabilities_of(&self, node_id: u64) -> Option<crate::capabilities::CapabilitySnapshot> {
        self.node.capability_snapshot(node_id)
    }

    /// [`Self::find_nodes`], each match with its
    /// [`Self::capabilities_of`] snapshot and `complete` flag.
    pub fn find_capabilities(
        &self,
        filter: &crate::capabilities::CapabilityFilter,
    ) -> Vec<crate::capabilities::CapabilitySnapshot> {
        self.node.find_capability_snapshots(filter)
    }

    // ---- Gang-claim resource-island scheduler ------------------------
    //
    // The peer-aware Thunderdome surface; value types live in
    // [`crate::gang`]. A reservation is optimistic/AP. Only
    // `claim_island_exclusive` goes through the CP `→ Active` commit.

    /// Publish this node's island-topology record — the host
    /// self-announcing one island's unit set, resident capabilities, and
    /// live load / p50-latency axes. `record.host` is forced to this node.
    /// Self-indexed locally so this node's own scheduler sees it, then
    /// broadcast to peers; returns the peer fan-out count. Re-publish
    /// each heartbeat to refresh the live axes.
    pub async fn publish_island_topology(
        &self,
        record: crate::gang::IslandRecord,
    ) -> Result<usize> {
        Ok(self.node.publish_island_topology(record).await?)
    }

    /// Match islands against `criteria` over this node's capability +
    /// island folds (read-only; no claim). Best island first per the
    /// selection policy. Empty when nothing matched.
    pub fn match_islands(
        &self,
        criteria: &crate::gang::MatchCriteria,
    ) -> Vec<crate::gang::IslandId> {
        self.node.match_islands(criteria)
    }

    /// Reserve `island` (optimistic AP CAS on the reservation fold)
    /// until `until_unix_us` (wall-clock micros). [`ClaimOutcome::Won`]
    /// if this node had heard of no other holder, [`ClaimOutcome::Lost`]
    /// if it knows of someone with a live reservation.
    ///
    /// **Winning is not exclusive.** Another node that reserved the island
    /// before it heard of this one holds it too, in its own view. Neither
    /// is told, and reserving again in time returns `Won` to both. For work
    /// that must not run twice use [`Self::claim_island_exclusive`].
    ///
    /// Peers keep a reservation for a day at most, however far ahead the
    /// deadline is. Reserve again before that to hold it for longer.
    ///
    /// [`ClaimOutcome::Won`]: crate::gang::ClaimOutcome::Won
    /// [`ClaimOutcome::Lost`]: crate::gang::ClaimOutcome::Lost
    pub async fn reserve_island(
        &self,
        island: crate::gang::IslandId,
        until_unix_us: u64,
    ) -> Result<crate::gang::ClaimOutcome> {
        Ok(self.node.reserve_island(island, until_unix_us).await?)
    }

    /// Release `island` this node holds back to `Free`.
    /// [`ClaimOutcome::Lost`](crate::gang::ClaimOutcome::Lost) if this
    /// node wasn't the holder.
    pub async fn release_island(
        &self,
        island: crate::gang::IslandId,
    ) -> Result<crate::gang::ClaimOutcome> {
        Ok(self.node.release_island(island).await?)
    }

    /// Match and reserve the first available island in one call — the
    /// node-level "schedule a single-island gang against my own folds"
    /// loop. Returns the claimed island, or `None` when nothing matched
    /// or every match was contended in this node's view. Another node can
    /// hold the island too: see [`Self::reserve_island`].
    pub async fn claim_island(
        &self,
        criteria: &crate::gang::MatchCriteria,
        until_unix_us: u64,
    ) -> Result<Option<crate::gang::IslandId>> {
        Ok(self.node.claim_island(criteria, until_unix_us).await?)
    }

    /// Match islands and hold the first one that nobody else holds, for this
    /// node alone. Returns `None` when nothing matched or all of it is
    /// taken: try again later.
    ///
    /// The claim renews itself. [`run`](crate::gang::ExclusiveIsland::run)
    /// the work with it, which stops the work if the claim is lost: at the
    /// latest 20 s after the node was cut off, and at least 10 s before
    /// another node can have the island. Release or drop it to give the
    /// island back. After a crash the island is free within 30 s.
    ///
    /// ```no_run
    /// # async fn train(gpus: u64, token: u64) -> u32 { 0 }
    /// # async fn example(
    /// #     mesh: &net_sdk::Mesh,
    /// #     criteria: &net_sdk::gang::MatchCriteria,
    /// # ) -> Result<(), Box<dyn std::error::Error>> {
    /// let Some(claim) = mesh.claim_island_exclusive(criteria).await? else {
    ///     return Ok(()); // all taken: try again later
    /// };
    /// let job = train(claim.island(), claim.fencing_token());
    /// match claim.run(job).await {
    ///     Ok(result) => println!("trained: {result}"),
    ///     Err(lost) => eprintln!("the job was stopped: {lost}"),
    /// }
    /// claim.release().await?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// Who decides is the host of the island, or the nodes named with
    /// [`MeshBuilder::island_voters`]. If too few of them answer, this fails
    /// with [`TooFewVoters`](crate::gang::ExclusiveClaimError::TooFewVoters);
    /// a voter that has just started answers nobody for 30 s. Read
    /// [`ExclusiveIsland`](crate::gang::ExclusiveIsland) for what is not
    /// guaranteed.
    ///
    /// [`Self::reserve_island`] on another node does not see an exclusive
    /// claim: use one or the other for an island. This node's own
    /// reservation of an island is used up by the attempt. The claim lives on the
    /// Tokio runtime that this is called on. Release it before
    /// [`Self::shutdown`], or the island stays taken for 30 s.
    pub async fn claim_island_exclusive(
        &self,
        criteria: &crate::gang::MatchCriteria,
    ) -> std::result::Result<Option<crate::gang::ExclusiveIsland>, crate::gang::ExclusiveClaimError>
    {
        self.node.claim_island_exclusive(criteria).await
    }

    /// [`Self::match_islands`] reordered by an exact-provider readiness
    /// capture. Islands of [`readiness`](crate::sensing::SensingSnapshot)'s
    /// viable providers lead, in its rank order. Islands of hosts it has no
    /// verdict for keep the selection policy's order. Islands of hosts it saw
    /// not-ready come last.
    ///
    /// **Nothing is removed.** The result is always a permutation of what
    /// [`Self::match_islands`] returns for the same `criteria`, including
    /// when every host is not-ready. A readiness observation describes one
    /// instant. It is an ordering input here, never a filter. That is the
    /// rule `OrgClient::call` applies to the same snapshots (organization
    /// exact-sensing design D7.2).
    ///
    /// The snapshot is the caller's: take it from a
    /// [`SensingWatch`](crate::sensing::SensingWatch) whose capability is the
    /// one these islands serve. This derives no interest from `criteria` and
    /// opens no observation. **The snapshot's capability is not checked**:
    /// gang criteria carry a capability QUERY, not one capability, so there is
    /// nothing exact to compare it with. A snapshot of an unrelated capability
    /// therefore still orders any host that serves both, by readiness for the
    /// wrong thing. Pass a snapshot of the capability the islands are being
    /// claimed for.
    pub fn match_islands_sensed(
        &self,
        criteria: &crate::gang::MatchCriteria,
        readiness: &crate::sensing::SensingSnapshot,
    ) -> Vec<crate::gang::IslandId> {
        let (viable, not_ready) = readiness.exact_order_inputs();
        self.node
            .match_islands_exact_sensed(criteria, viable, &not_ready)
    }

    /// Match with [`Self::match_islands_sensed`] and reserve the first island
    /// whose reservation this node wins. Returns `None` when nothing matched
    /// or every match was contended in this node's view.
    ///
    /// **Readiness is not a reservation.** A provider sensed ready can still
    /// lose the claim: its island may already be held, and the next island in
    /// the sensed order is tried exactly as [`Self::claim_island`] would try
    /// it. Another node can hold the island too: see
    /// [`Self::reserve_island`].
    pub async fn claim_island_sensed(
        &self,
        criteria: &crate::gang::MatchCriteria,
        readiness: &crate::sensing::SensingSnapshot,
        until_unix_us: u64,
    ) -> Result<Option<crate::gang::IslandId>> {
        for island in self.match_islands_sensed(criteria, readiness) {
            if self.reserve_island(island, until_unix_us).await? == crate::gang::ClaimOutcome::Won {
                return Ok(Some(island));
            }
        }
        Ok(None)
    }

    /// Scoped variant of [`Self::find_nodes`]. Filters candidates
    /// through a [`crate::capabilities::ScopeFilter`] derived from
    /// each node's `scope:*` reserved tags. Untagged nodes resolve
    /// to `Global` and remain visible under most filters by design;
    /// nodes tagged `scope:subnet-local` only show up under
    /// [`crate::capabilities::ScopeFilter::SameSubnet`]. See
    /// `docs/internal/plans/SCOPED_CAPABILITIES_PLAN.md` for the full table.
    pub fn find_nodes_scoped(
        &self,
        filter: &crate::capabilities::CapabilityFilter,
        scope: &crate::capabilities::ScopeFilter<'_>,
    ) -> Vec<u64> {
        self.node.find_nodes_by_filter_scoped(filter, scope)
    }

    /// Pick the single best-scoring node for a placement
    /// requirement. Returns the winning node's id, or `None` if no
    /// node matches.
    pub fn find_best_node(&self, req: &crate::capabilities::CapabilityRequirement) -> Option<u64> {
        self.node.find_best_node(req)
    }

    /// Scoped variant of [`Self::find_best_node`]. Picks the highest-
    /// scoring node within the scope-filtered candidate set.
    pub fn find_best_node_scoped(
        &self,
        req: &crate::capabilities::CapabilityRequirement,
        scope: &crate::capabilities::ScopeFilter<'_>,
    ) -> Option<u64> {
        self.node.find_best_node_scoped(req, scope)
    }

    /// Bucketed aggregation over the local capability fold. Composes
    /// [`TagMatcher`](crate::capabilities::TagMatcher) ×
    /// [`GroupBy`](crate::capabilities::GroupBy) ×
    /// [`Aggregation`](crate::capabilities::Aggregation) into a
    /// `Vec<(bucket, value)>` sorted lex by bucket key. Phase 6c-A
    /// of `MULTIFOLD_PHASE_6C_CAPACITY_AGGREGATION.md`.
    ///
    /// `matcher = None` walks every entry. Returns an empty vec when
    /// no entries match.
    pub fn capability_aggregate(
        &self,
        matcher: Option<crate::capabilities::TagMatcher>,
        group_by: crate::capabilities::GroupBy,
        agg: crate::capabilities::Aggregation,
    ) -> Vec<(String, u64)> {
        self.node
            .capability_fold()
            .aggregate(matcher, group_by, agg)
    }

    /// Capacity-ranked materialized view. Wraps
    /// [`Self::capability_aggregate`] with per-bucket state
    /// breakdown (`idle` / `busy` / `reserved`), an RTT gate, and
    /// optional summed numeric capacity. Phase 6c-B of
    /// `MULTIFOLD_PHASE_6C_CAPACITY_AGGREGATION.md`.
    ///
    /// `rtt_lookup` maps a publisher's `node_id` to current RTT in
    /// milliseconds. When `query.max_rtt_ms` is `None`, the closure
    /// is never invoked; when set, publishers whose lookup returns
    /// `None` are dropped (fail-closed — never-pinged nodes don't
    /// ride a "fastest available" filter as zero).
    ///
    /// Faulty entries are always excluded. Rows return sorted by
    /// `available` descending; ties broken by bucket key ascending.
    /// Truncated to `query.limit` (0 = no truncation).
    ///
    /// # Example
    ///
    /// ```
    /// # async fn doc() -> net_sdk::error::Result<()> {
    /// use net_sdk::capabilities::{
    ///     CapabilitySet, CapacityQuery, GroupBy, TagMatcher,
    /// };
    /// use net_sdk::mesh::MeshBuilder;
    ///
    /// let node = MeshBuilder::new("127.0.0.1:0", &[0x42u8; 32])?
    ///     .build()
    ///     .await?;
    /// node.announce_capabilities(
    ///     CapabilitySet::new()
    ///         .add_tag("hardware.gpu")
    ///         .add_tag("hardware.gpu.h100")
    ///         .add_tag("hardware.gpu.count=8"),
    /// )
    /// .await?;
    ///
    /// // Top GPU types by available capacity, no RTT filter,
    /// // summed count column populated.
    /// let view = node.capability_capacity_ranking(
    ///     CapacityQuery {
    ///         matcher: Some(TagMatcher::Prefix { value: "hardware.gpu".into() }),
    ///         group_by: GroupBy::TagStem { prefix: "hardware.gpu".into() },
    ///         max_rtt_ms: None,
    ///         sum_axis_key: Some("hardware.gpu.count".into()),
    ///         limit: 5,
    ///     },
    ///     |_node_id| None,
    /// );
    /// // Self-match: one bucket per stem this node carries.
    /// assert!(view.iter().any(|row| row.bucket == "h100"));
    /// # Ok(())
    /// # }
    /// ```
    pub fn capability_capacity_ranking<R>(
        &self,
        query: crate::capabilities::CapacityQuery,
        rtt_lookup: R,
    ) -> Vec<crate::capabilities::CapacityRow>
    where
        R: Fn(u64) -> Option<u32>,
    {
        self.node
            .capability_fold()
            .capacity_ranking(query, rtt_lookup)
    }

    // ---- Lifecycle ----

    /// Set a migration handler (for Mikoshi daemon migration).
    pub fn set_migration_handler(&mut self, handler: Arc<MigrationSubprotocolHandler>) {
        self.node.set_migration_handler(handler);
    }

    /// Gracefully shut down.
    pub async fn shutdown(self) -> Result<()> {
        self.node.shutdown().await?;
        Ok(())
    }

    /// Get a reference to the underlying `MeshNode`.
    pub fn inner(&self) -> &MeshNode {
        &self.node
    }

    /// Clone the `Arc`-shared `MeshNode` handle out of the mesh.
    ///
    /// Used by FFI bindings (currently: NAPI) that need to hand
    /// the same live node to the `net-sdk::compute::DaemonRuntime`
    /// **and** to their own wrapper class without constructing a
    /// second UDP socket. All public `MeshNode` operations go
    /// through `&MeshNode`, so two Arc holders observe exactly
    /// the same state.
    pub fn node_arc(&self) -> Arc<MeshNode> {
        self.node.clone()
    }

    /// The channel registry that the node of [`Self::node_arc`] uses, for the
    /// same bindings.
    pub fn channel_configs_arc(&self) -> Arc<ChannelConfigRegistry> {
        self.channel_configs.clone()
    }

    /// Construct a `Mesh` that shares an existing `MeshNode` with
    /// another owner. Used by FFI bindings that already hold an
    /// `Arc<MeshNode>` (e.g. NAPI's `NetMesh`) and need a `Mesh`
    /// wrapper so the SDK's `DaemonRuntime` can be built against
    /// the same live node.
    ///
    /// Does not re-install `channel_configs` or a `TokenCache` —
    /// the owner of the original `MeshNode` is responsible for
    /// that wiring. Supplied `channel_configs` / `identity`
    /// arguments are held onto here purely so the `Mesh`'s own
    /// helpers (channel registration lookup, identity getter)
    /// have data to return.
    pub fn from_node_arc(
        node: Arc<MeshNode>,
        channel_configs: Arc<ChannelConfigRegistry>,
        identity: Option<crate::identity::Identity>,
    ) -> Self {
        Self {
            node,
            channel_configs,
            recv_cursor: Arc::new(AtomicU16::new(0)),
            identity,
            #[cfg(feature = "tool")]
            tool_metadata_fetch: Arc::new(parking_lot::Mutex::new(None)),
            #[cfg(feature = "tool")]
            tool_watch: Arc::new(parking_lot::Mutex::new(None)),
            #[cfg(all(feature = "net", feature = "cortex"))]
            a2a_org_caller: Arc::new(parking_lot::Mutex::new(None)),
        }
    }

    /// Install (or clear with `None`) the organization identity every
    /// A2A verb on this mesh presents (`A2A_PAID_ADMISSION_PLAN.md`
    /// §D5).
    ///
    /// A node serving `A2aPrincipal::OrgAdmitted` registers its five A2A
    /// services as PROTECTED, so a caller must present an
    /// exact-provider organization admission proof or it cannot reach the
    /// service at all. This is where a caller supplies the credentials to
    /// mint one: describe, prepare, submit, status and cancel all mint a
    /// fresh proof per call, bound to the exact target node.
    ///
    /// Installed rather than passed per call because the paid caller is
    /// composed — `net-payments` drives the same verbs — so the identity
    /// belongs to the mesh, beside its keypair, not to one call site.
    ///
    /// **Fail-loud, never a silent downgrade.** With an identity
    /// installed, a verb that cannot mint a proof for its target returns
    /// `A2aFlowError::OrgAdmission` and sends nothing; it does not fall
    /// back to an ordinary session-peer call. A PROTECTED provider would
    /// refuse that anyway, and turning a local credential problem into a
    /// remote admission denial hides which side is broken. A node that
    /// must reach both protected and public A2A providers clears the
    /// identity around the public calls.
    ///
    /// Replaces any previously-installed client.
    #[cfg(all(feature = "net", feature = "cortex"))]
    pub fn set_a2a_org_caller(&self, org: Option<Arc<crate::org::OrgClient>>) {
        *self.a2a_org_caller.lock() = org;
    }

    /// The organization identity installed by
    /// [`set_a2a_org_caller`](Self::set_a2a_org_caller), if any.
    #[cfg(all(feature = "net", feature = "cortex"))]
    pub fn a2a_org_caller(&self) -> Option<Arc<crate::org::OrgClient>> {
        self.a2a_org_caller.lock().clone()
    }

    /// The named subnet exports this mesh was built with
    /// (SUBNET_AUTH_SDK_PLAN.md §3.3). Immutable after construction.
    ///
    /// Delegates to the NODE's map (review-10 P1-6). The SDK used to
    /// keep a second one, which meant a mesh built through
    /// [`Mesh::from_node_arc`] reported an empty map while the node it
    /// wrapped held a full one.
    pub fn subnet_exports(&self) -> &crate::subnet::NamedSubnetExports {
        self.node.subnet_exports()
    }

    /// Caller-owned identity bound to this mesh, if any. Returns
    /// `None` for meshes built without `.identity(...)` (ephemeral
    /// keypair).
    pub fn identity(&self) -> Option<&crate::identity::Identity> {
        self.identity.as_ref()
    }

    /// This node's ed25519 identity keypair — always present (the
    /// node minted an ephemeral one if `.identity(...)` was never
    /// called). For in-process surfaces that sign *as the node*,
    /// e.g. the payments caller flow binding quotes and invocation
    /// proofs to the same identity peers see on the mesh. The
    /// keypair stays in Rust; bindings never surface it.
    pub fn entity_keypair(&self) -> &EntityKeypair {
        self.node.entity_keypair()
    }

    // ── NAT traversal ──────────────────────────────────────────
    //
    // Framing (load-bearing — see `docs/internal/plans/NAT_TRAVERSAL_PLAN.md`
    // stage 5): every user-visible docstring here must position
    // NAT traversal as **optimization, not correctness**. Nodes
    // behind NAT can always talk through the mesh's routed-
    // handshake path. These APIs let the mesh upgrade to a
    // *direct* path when the underlying NATs allow it, cutting
    // relay hops out of the data plane. A `nat_type` of
    // `symmetric` or a `PunchFailed` error is not a
    // connectivity failure — it just means traffic keeps
    // riding the relay.
    //
    // Anti-phrasings to avoid: "required for NATed peers",
    // "enables cross-NAT connectivity", "fixes NAT issues."
    // Each of these implies the mesh otherwise can't reach
    // NATed peers, which is false.

    /// Current NAT classification for this mesh's public face,
    /// as observed against other peers during the classification
    /// sweep. One of `Open`, `Cone`, `Symmetric`, or `Unknown`
    /// (pre-sweep or insufficient data).
    ///
    /// **Optimization, not correctness.** A `Symmetric`
    /// classification doesn't prevent this mesh from
    /// communicating with any peer — it just means the direct-
    /// punch optimization is unlikely to succeed against some
    /// peers, and traffic will keep riding the routed path.
    ///
    /// Requires the `nat-traversal` cargo feature.
    #[cfg(feature = "nat-traversal")]
    pub fn nat_type(&self) -> net::adapter::net::traversal::classify::NatClass {
        self.node.nat_class()
    }

    /// This mesh's public-facing `SocketAddr` as observed by a
    /// remote peer, or `None` before the first classification
    /// sweep has produced an observation.
    ///
    /// Piggybacks on outbound `CapabilityAnnouncement`s so peers
    /// can attempt a direct-connect without a separate
    /// discovery round-trip. Read by peers implementing the
    /// `connect_direct` rendezvous path.
    ///
    /// Requires the `nat-traversal` cargo feature.
    #[cfg(feature = "nat-traversal")]
    pub fn reflex_addr(&self) -> Option<SocketAddr> {
        self.node.reflex_addr()
    }

    /// The NAT classification most recently advertised by
    /// `peer_node_id` (parsed from the `nat:*` tag on their
    /// capability announcement). Returns `NatClass::Unknown`
    /// when the peer hasn't announced or was compiled without
    /// NAT traversal — the pair-type matrix treats Unknown as
    /// "attempt direct, fall back on failure," not as
    /// "don't attempt."
    ///
    /// Requires the `nat-traversal` cargo feature.
    #[cfg(feature = "nat-traversal")]
    pub fn peer_nat_type(
        &self,
        peer_node_id: u64,
    ) -> net::adapter::net::traversal::classify::NatClass {
        self.node.peer_nat_class(peer_node_id)
    }

    /// Send one reflex probe to `peer_node_id` and return the
    /// public `SocketAddr` the peer observed on the probe's UDP
    /// envelope. Useful for tests and for operators diagnosing a
    /// NAT-type classification that seems off.
    ///
    /// Times out after `TraversalConfig::reflex_timeout` (3 s
    /// default) on network delays, and fast-fails with
    /// `peer-not-reachable` on an unknown peer.
    ///
    /// Requires the `nat-traversal` cargo feature.
    #[cfg(feature = "nat-traversal")]
    pub async fn probe_reflex(&self, peer_node_id: u64) -> Result<SocketAddr> {
        Ok(self.node.probe_reflex(peer_node_id).await?)
    }

    /// Explicitly re-run the NAT classification sweep against
    /// this node's currently-connected peers. Normally the
    /// background loop (spawned by `start()`) takes care of
    /// this; call this after a suspected NAT rebind (e.g. a
    /// gateway reboot) to accelerate the re-classification.
    ///
    /// No-op when fewer than 2 peers are connected — the
    /// two-probe rule needs two distinct targets to produce a
    /// classification. Never returns an error; a failed sweep
    /// leaves the previous classification intact.
    ///
    /// Requires the `nat-traversal` cargo feature.
    #[cfg(feature = "nat-traversal")]
    pub async fn reclassify_nat(&self) {
        self.node.reclassify_nat().await
    }

    /// Establish a session to `peer_node_id` via the rendezvous
    /// path, using the pair-type matrix to decide between a
    /// direct handshake and a relay-coordinated punch. The
    /// returned session is equivalent in correctness to
    /// `connect()` — the *only* difference is that a
    /// `connect_direct` that lands on the punched path cuts
    /// relay hops out of the data plane.
    ///
    /// **Optimization, not correctness.** `connect_direct`
    /// always resolves: on a punch-failed outcome, the session
    /// is established via the routed-handshake fallback.
    /// Inspect `traversal_stats()` afterward to distinguish a
    /// successful punch from a relay fallback.
    ///
    /// `coordinator` names a peer we already have a session
    /// with — typically a stable relay-capable node. The
    /// coordinator mediates the introduction; it doesn't carry
    /// user-plane traffic once the punch succeeds.
    ///
    /// Fails with an `SdkError::Traversal` variant whose `kind`
    /// is `peer-not-reachable` (no cached reflex for `peer`),
    /// `transport` (socket-level error on the final handshake),
    /// or (internal, retried on fallback) `punch-failed`.
    ///
    /// Requires the `nat-traversal` cargo feature.
    #[cfg(feature = "nat-traversal")]
    pub async fn connect_direct(
        &self,
        peer_node_id: u64,
        peer_pubkey: &[u8; 32],
        coordinator: u64,
    ) -> Result<()> {
        self.node
            .connect_direct(peer_node_id, peer_pubkey, coordinator)
            .await?;
        Ok(())
    }

    /// Like [`Self::connect_direct`], but auto-selects the rendezvous
    /// coordinator instead of taking one — the ergonomic entry point.
    /// Prefers the relay currently forwarding to `peer_node_id`, then a
    /// `relay-capable` mutual peer, then any mutual peer.
    ///
    /// **Optimization, not correctness.** If no coordinator is
    /// available for a pair that needs a punch, fails with an
    /// `SdkError::Traversal` whose `kind` is `rendezvous-no-relay` —
    /// the caller simply stays on the routed-handshake path, which is
    /// always available. `Direct` pairs need no coordinator and always
    /// proceed.
    ///
    /// Requires the `nat-traversal` cargo feature.
    #[cfg(feature = "nat-traversal")]
    pub async fn connect_direct_auto(
        &self,
        peer_node_id: u64,
        peer_pubkey: &[u8; 32],
    ) -> Result<()> {
        self.node
            .connect_direct_auto(peer_node_id, peer_pubkey)
            .await?;
        Ok(())
    }

    /// Cumulative counters for this mesh's NAT-traversal
    /// activity: punch attempts, successful punches, and relay
    /// fallbacks. Base counters are monotonic and never reset
    /// (`punches_failed` is derived and can decrease while a punch
    /// is in flight; `port_mapping_renewals` resets on each fresh
    /// install — difference only the base counters). Useful for
    /// diagnostics + telemetry (success rate, relay load
    /// trends).
    ///
    /// Requires the `nat-traversal` cargo feature.
    #[cfg(feature = "nat-traversal")]
    pub fn traversal_stats(&self) -> net::adapter::net::traversal::TraversalStatsSnapshot {
        self.node.traversal_stats()
    }

    /// Install a runtime reflex override. Forces `nat_type() =
    /// "open"` and `reflex_addr() = Some(external)` immediately,
    /// short-circuiting any further classifier sweeps.
    ///
    /// Intended for operator-driven updates — a port-forward
    /// that went live mid-session, or a stage-4 port-mapping
    /// task that just installed a UPnP / NAT-PMP mapping.
    /// Builder-level [`MeshBuilder::reflex_override`] covers the
    /// startup-time case; this is the runtime equivalent.
    ///
    /// **Optimization, not correctness.** Nodes without an
    /// override still reach every peer via the routed-handshake
    /// path. The override pins the publicly-advertised address
    /// when it's already known.
    ///
    /// Requires the `nat-traversal` cargo feature.
    #[cfg(feature = "nat-traversal")]
    pub fn set_reflex_override(&self, external: SocketAddr) {
        self.node.set_reflex_override(external);
    }

    /// Drop a previously-installed reflex override. The
    /// classifier resumes on its normal cadence; the next sweep
    /// repopulates `reflex_addr` and `nat_type` from real probe
    /// observations. `reflex_addr` clears to `None` immediately
    /// so a between-sweep read doesn't return a stale override.
    ///
    /// No-op when no override is active — safe to call
    /// unconditionally during shutdown or a port-mapper revoke
    /// path.
    ///
    /// Requires the `nat-traversal` cargo feature.
    #[cfg(feature = "nat-traversal")]
    pub fn clear_reflex_override(&self) {
        self.node.clear_reflex_override();
    }
}

/// Map an `AdapterError` from a subscribe / unsubscribe / publish
/// call into the channel-aware `SdkError` variant. Rejection acks
/// come through as `AdapterError::Connection("membership request
/// rejected: Some(<reason>)")`; parse that into
/// [`SdkError::ChannelRejected`].
fn adapter_to_channel_error(err: net::error::AdapterError) -> SdkError {
    use net::error::AdapterError;
    if let AdapterError::Connection(ref msg) = err {
        let prefix = "membership request rejected: ";
        if let Some(tail) = msg.strip_prefix(prefix) {
            let reason = parse_ack_reason(tail);
            return SdkError::ChannelRejected(reason);
        }
    }
    SdkError::from(err)
}

fn parse_ack_reason(s: &str) -> Option<AckReason> {
    // `{:?}` of `Option<AckReason>` produces `Some(Unauthorized)` etc.
    let inside = s.trim().strip_prefix("Some(")?.strip_suffix(')')?;
    match inside {
        "Unauthorized" => Some(AckReason::Unauthorized),
        "UnknownChannel" => Some(AckReason::UnknownChannel),
        "RateLimited" => Some(AckReason::RateLimited),
        "TooManyChannels" => Some(AckReason::TooManyChannels),
        "IdentityNotEstablished" => Some(AckReason::IdentityNotEstablished),
        _ => None,
    }
}

#[cfg(all(test, feature = "net"))]
mod rpc_service_channel_registration_tests {
    //! H2 and H3, as seen through a real `Mesh`.
    //!
    //! The aggregator module used to carry a hand-copied version of the
    //! auto-registration helper. The copy drifted: it kept replacing
    //! inserts (so it discarded operator ACLs, H2) and never gained the
    //! reply-channel origin binding (so aggregator reply channels stayed
    //! world-subscribable, H3) — both long after those were fixed for
    //! `serve_rpc`.
    //!
    //! The implementation now lives on `ChannelConfigRegistry` in the
    //! `net` crate and has its own tests there. What these add is the
    //! `Mesh` end of it: that a `MeshBuilder`-built mesh hands its node
    //! the same registry the policy lands in, so a serve through this
    //! mesh is governed by the entries below. Testing that needs a
    //! `Mesh`, which is why they stay here.

    use super::*;
    use net::adapter::net::identity::EntityKeypair;
    use net::adapter::net::{ChannelId, ChannelName};

    async fn mesh() -> Mesh {
        MeshBuilder::new("127.0.0.1:0", &[0x5Au8; 32])
            .unwrap()
            .build()
            .await
            .unwrap()
    }

    /// The registry the mesh installed on its node at build time.
    fn registry(mesh: &Mesh) -> &ChannelConfigRegistry {
        &mesh.channel_configs
    }

    /// An operator ACL registered first must survive auto-registration.
    #[tokio::test]
    async fn shared_registration_preserves_an_operator_acl() {
        let mesh = mesh().await;
        let root = EntityKeypair::generate();
        let channel = ChannelName::new("agg.svc.requests").unwrap();
        mesh.register_channel(
            ChannelConfig::new(ChannelId::new(channel))
                .with_token_roots(vec![root.entity_id().clone()]),
        );

        registry(&mesh)
            .install_rpc_service_defaults("agg.svc")
            .unwrap();

        let cfg = mesh
            .channel_configs
            .get_by_name("agg.svc.requests")
            .expect("request channel must exist")
            .clone();
        assert!(
            cfg.token_required(),
            "shared registration must not clobber an operator ACL (H2)"
        );
        assert_eq!(cfg.token_roots[0], *root.entity_id());
    }

    /// The reply prefix it installs must be origin-bound, or any peer
    /// can subscribe to another caller's reply channel.
    #[tokio::test]
    async fn shared_registration_binds_the_reply_prefix_to_the_caller_origin() {
        let mesh = mesh().await;
        registry(&mesh)
            .install_rpc_service_defaults("agg.svc2")
            .unwrap();

        let resolved = mesh
            .channel_configs
            .resolve_by_name("agg.svc2.replies.00112233445566aa")
            .expect("reply prefix must resolve for a per-caller channel");
        assert!(
            resolved.config.subscriber_origin_binding.is_some(),
            "the shared registration must bind reply channels to the \
             subscriber's own origin (H3)"
        );
        assert_eq!(
            resolved.matched_prefix.as_deref(),
            Some("agg.svc2.replies.")
        );
    }

    /// Defaults still land when the operator configured nothing —
    /// guards against "fix the clobbering by registering nothing", which
    /// would break nRPC's dynamic per-caller reply subscriptions.
    #[tokio::test]
    async fn shared_registration_still_installs_defaults() {
        let mesh = mesh().await;
        registry(&mesh)
            .install_rpc_service_defaults("agg.svc3")
            .unwrap();

        assert!(mesh
            .channel_configs
            .get_by_name("agg.svc3.requests")
            .is_some());
        assert!(mesh
            .channel_configs
            .get_by_name("agg.svc3.replies.00112233445566aa")
            .is_some());
    }
}

#[cfg(test)]
mod sensed_gang_tests {
    //! The SDK end of the exact-lane gang join (SENSING_OLB_COMPLETION_PLAN
    //! C4). The banding itself is witnessed in core
    //! (`behavior::gang::tests::exact_sensed_match_*`, multi-host). What these
    //! add is the snapshot→inputs join and the live `Mesh` contract that the
    //! sensed match is a permutation of the plain one, never a filter.

    use super::*;
    use crate::capabilities::CapabilitySet;
    use crate::gang::{
        CapabilityFilter, CapabilityQuery, IslandRecord, MatchCriteria, NumericFilter,
        SelectionPolicy, UnitSet,
    };
    use crate::sensing::{SensedViability, SensingSnapshot};

    fn now_us() -> u64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_micros() as u64
    }

    fn criteria() -> MatchCriteria {
        MatchCriteria {
            capability: CapabilityQuery::Composite(CapabilityFilter {
                tags_all: vec!["gpu:h100".into()],
                ..Default::default()
            }),
            numeric: NumericFilter {
                min_units: 8,
                ..Default::default()
            },
            selection: SelectionPolicy::LeastLoaded,
            prefer_capability: None,
        }
    }

    /// A single node hosting one matching island.
    async fn island_host() -> (Mesh, u64) {
        let mesh = MeshBuilder::new("127.0.0.1:0", &[0x5Cu8; 32])
            .unwrap()
            .build()
            .await
            .unwrap();
        mesh.announce_capabilities(CapabilitySet::new().add_tag("gpu:h100"))
            .await
            .unwrap();
        mesh.publish_island_topology(IslandRecord {
            id: 0xD0,
            units: UnitSet::new(vec![0, 1, 2, 3, 4, 5, 6, 7]),
            host: 0,
            capabilities: vec![],
            load: 0.1,
            p50_latency_us: 800,
        })
        .await
        .unwrap();
        let id = mesh.node().node_id();
        (mesh, id)
    }

    /// The join reads the snapshot's OWN classes: rank order for viable,
    /// the not-ready set for `NotViable`, and `Potential` in neither. RED
    /// against a join that treats `Potential` as not-ready (absence of
    /// evidence would then demote), or that re-sorts `ranked`.
    #[test]
    fn the_join_takes_rank_order_and_only_not_viable_rows_as_demoted() {
        let snapshot = SensingSnapshot::for_test(
            "gpu.infer",
            &[
                (1, SensedViability::Viable),
                (2, SensedViability::Potential),
                (3, SensedViability::NotViable),
                (4, SensedViability::Viable),
            ],
            &[4, 1],
        );
        let (viable, not_ready) = snapshot.exact_order_inputs();
        assert_eq!(viable, &[4, 1], "the snapshot's rank order, verbatim");
        assert_eq!(
            not_ready,
            [3].into_iter().collect(),
            "only NotViable demotes; Potential is no verdict"
        );
    }

    /// A host sensed not-ready keeps its island in the sensed match and can
    /// still be claimed. RED against an SDK that routes through SI-6's
    /// pruning matcher, which would return nothing here.
    #[tokio::test]
    async fn a_not_ready_host_is_demoted_never_removed() {
        let (mesh, me) = island_host().await;
        let not_ready =
            SensingSnapshot::for_test("gpu.infer", &[(me, SensedViability::NotViable)], &[]);

        assert_eq!(mesh.match_islands(&criteria()), vec![0xD0]);
        assert_eq!(
            mesh.match_islands_sensed(&criteria(), &not_ready),
            vec![0xD0],
            "the sensed match is a permutation of the plain match",
        );
        assert_eq!(
            mesh.claim_island_sensed(&criteria(), &not_ready, now_us() + 60_000_000)
                .await
                .unwrap(),
            Some(0xD0),
        );
    }

    /// An empty capture changes nothing.
    #[tokio::test]
    async fn an_empty_snapshot_is_the_plain_match() {
        let (mesh, _) = island_host().await;
        let empty = SensingSnapshot::for_test("gpu.infer", &[], &[]);
        assert_eq!(
            mesh.match_islands_sensed(&criteria(), &empty),
            mesh.match_islands(&criteria())
        );
    }
}
