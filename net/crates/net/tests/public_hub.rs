// SPDX-License-Identifier: MIT OR Apache-2.0
//! An organization's node on a hub that accepts strangers.
//! Plan: `docs/internal/plans/PUBLIC_MESH_JOIN_PLAN.md`.
//!
//! The hub belongs to an organization of its own and accepts anyone. The
//! organization's nodes keep the default policy (`Members`) and list only the
//! hub's organization as a partner. Everyone holds the mesh key.
#![cfg(all(feature = "cortex", feature = "fixtures"))]

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use net::adapter::net::behavior::capability::CapabilitySet;
use net::adapter::net::behavior::fold::capability_bridge::owner_org_for;
use net::adapter::net::behavior::org::{OrgId, OrgKeypair, OrgMembershipCert};
use net::adapter::net::behavior::org_authority::{NodeAuthority, OwnerAudienceCredential};
use net::adapter::net::behavior::org_grant::{
    CapabilityAuthorityId, DispatcherScope, OrgDispatcherGrant,
};
use net::adapter::net::cortex::{
    RpcContext, RpcHandler, RpcHandlerError, RpcResponsePayload, RpcStatus,
};
use net::adapter::net::mesh_rpc::{CallOptions, OrgProofIntent, ServeHandle};
use net::adapter::net::{EntityKeypair, MeshNode, MeshNodeConfig, SessionMembership, SessionPath};
use net::error::AdapterError;

/// Well known, as the public mesh's would be.
const PSK: [u8; 32] = [0x42; 32];
const VAULT: &str = "vault.open";

struct Node {
    seed: [u8; 32],
    hub: bool,
    mesh: Arc<MeshNode>,
}

impl std::ops::Deref for Node {
    type Target = Arc<MeshNode>;
    fn deref(&self) -> &Arc<MeshNode> {
        &self.mesh
    }
}

async fn node() -> Node {
    node_with(|config| config).await
}

/// Carries for everybody.
async fn hub_node() -> Node {
    node_with(|config| config.with_carry(true)).await
}

async fn node_with(adjust: impl FnOnce(MeshNodeConfig) -> MeshNodeConfig) -> Node {
    let mut config = MeshNodeConfig::new("127.0.0.1:0".parse().unwrap(), PSK)
        .with_heartbeat_interval(Duration::from_millis(200))
        .with_session_timeout(Duration::from_secs(5))
        .with_handshake(2, Duration::from_secs(2))
        .with_announce_noise_key(true)
        .with_public_psk(true);
    config.socket_buffers.send_buffer_size = 256 * 1024;
    config.socket_buffers.recv_buffer_size = 256 * 1024;
    config.min_announce_interval = Duration::from_millis(50);
    let seed: [u8; 32] =
        *blake3::hash(&EntityKeypair::generate().node_id().to_le_bytes()).as_bytes();
    let config = adjust(config);
    let hub = config.carry == Some(true);
    let mesh = MeshNode::new(EntityKeypair::from_bytes(seed), config).await;
    let mesh = Arc::new(mesh.expect("node"));
    mesh.start();
    Node { seed, hub, mesh }
}

struct Org {
    keys: OrgKeypair,
    audience: [u8; OwnerAudienceCredential::ENCODED_SIZE],
}

impl Org {
    fn new() -> Self {
        let keys = OrgKeypair::generate();
        let audience = OwnerAudienceCredential::generate(keys.org_id()).encode_config();
        Self { keys, audience }
    }

    fn id(&self) -> OrgId {
        self.keys.org_id()
    }

    fn cert(&self, node: &MeshNode) -> OrgMembershipCert {
        OrgMembershipCert::try_issue(&self.keys, node.entity_id().clone(), 1, 3_600).expect("cert")
    }

    async fn member(&self, policy: SessionMembership) -> Node {
        self.adopt(node().await, policy)
    }

    fn adopt(&self, node: Node, policy: SessionMembership) -> Node {
        let dir = std::env::temp_dir().join(format!(
            "net-public-hub-{}-{:016x}",
            std::process::id(),
            node.node_id()
        ));
        let mut authority =
            NodeAuthority::adopt(&dir, self.cert(&node), node.entity_id(), 0, None).expect("adopt");
        authority.audience =
            OwnerAudienceCredential::decode_config(&self.audience).expect("audience");
        node.install_node_authority(Arc::new(authority))
            .expect("install");
        node.set_session_membership(policy);
        node.set_owner_cert_emission(true).expect("emission");
        node
    }

    /// Accepts anyone, and can show whose hub it is.
    async fn hub(&self) -> Node {
        self.adopt(hub_node().await, SessionMembership::Anyone)
    }
}

fn partner(org: &Org) -> SessionMembership {
    SessionMembership::Members {
        partners: vec![org.id()],
    }
}

/// Whoever dials a hub has chosen it. Two hubs choose each other.
async fn dial(from: &Node, to: &Node) -> Result<(), AdapterError> {
    if to.hub {
        from.trust_carrier(to.node_id());
        if from.hub {
            to.trust_carrier(from.node_id());
        }
    }
    from.connect_via(to.local_addr(), to.public_key(), to.node_id())
        .await
        .map(|_| ())
}

struct Vault(Arc<AtomicUsize>);

#[async_trait::async_trait]
impl RpcHandler for Vault {
    async fn call(&self, _ctx: RpcContext) -> Result<RpcResponsePayload, RpcHandlerError> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(RpcResponsePayload {
            status: RpcStatus::Ok,
            headers: vec![],
            body: Bytes::from_static(b"opened"),
        })
    }
}

fn serve_vault(fortress: &Node) -> (Arc<AtomicUsize>, ServeHandle) {
    let calls = Arc::new(AtomicUsize::new(0));
    let handler = Arc::new(Vault(Arc::clone(&calls)));
    let handle = fortress
        .serve_rpc_owner_scoped(VAULT, handler, Arc::new(|_| true))
        .expect("serve");
    (calls, handle)
}

fn vault() -> CapabilityAuthorityId {
    CapabilityAuthorityId::for_tag(&format!("nrpc:{VAULT}"))
}

fn finds_vault(node: &MeshNode, fortress: &MeshNode) -> bool {
    node.owner_private_capability_providers(&vault())
        .iter()
        .any(|row| &row.provider == fortress.entity_id())
}

/// Announce from `nodes` until `done`.
async fn announcing(nodes: &[&Node], what: &str, done: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !done() {
        assert!(Instant::now() < deadline, "not in time: {what}");
        for node in nodes {
            let announced = node.announce_capabilities(CapabilitySet::new()).await;
            announced.expect("announce");
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Call the vault with a proof signed by `org` for `caller`.
async fn open_vault(
    caller: &Node,
    org: &Org,
    fortress: &Node,
    owner: OrgId,
) -> Result<Bytes, String> {
    let keypair = EntityKeypair::from_bytes(caller.seed);
    let entity = keypair.entity_id().clone();
    let dispatcher =
        OrgDispatcherGrant::try_issue(&org.keys, entity, DispatcherScope::Exact(vault()), 3_600);
    let options = CallOptions {
        org_proof_intent: Some(OrgProofIntent {
            caller: Arc::new(keypair),
            membership: org.cert(caller),
            dispatcher: dispatcher.expect("dispatcher"),
            capability_grant: None,
            acting_org: org.id(),
            provider_owner_org: owner,
            provider: fortress.entity_id().clone(),
            capability: vault(),
            proof_ttl_secs: 30,
        }),
        deadline: Some(Instant::now() + Duration::from_secs(4)),
        ..Default::default()
    };
    caller
        .call(
            fortress.node_id(),
            VAULT,
            Bytes::from_static(b"open"),
            options,
        )
        .await
        .map(|reply| reply.body)
        .map_err(|e| format!("{e:?}"))
}

/// The same call with no proof at all.
async fn knock(caller: &Node, fortress: &Node) -> Result<Bytes, String> {
    let options = CallOptions {
        deadline: Some(Instant::now() + Duration::from_secs(4)),
        ..Default::default()
    };
    caller
        .call(
            fortress.node_id(),
            VAULT,
            Bytes::from_static(b"open"),
            options,
        )
        .await
        .map(|reply| reply.body)
        .map_err(|e| format!("{e:?}"))
}

#[track_caller]
fn session_refused<T: std::fmt::Debug>(result: Result<T, AdapterError>, why: &str) {
    let Err(AdapterError::SessionRefused(text)) = result else {
        panic!("not refused: {result:?}");
    };
    assert!(text.contains(why), "{text}");
}

const BUDGET: Duration = Duration::from_secs(8);

/// By default the hub is refused, whoever it accepts.
#[tokio::test]
async fn without_the_partner_entry_the_hub_is_refused() {
    let (project, corp) = (Org::new(), Org::new());
    let hub = project.hub().await;
    let fortress = corp.member(SessionMembership::default()).await;
    session_refused(dial(&fortress, &hub).await, "organization");
    // Nor does a hub without a certificate do, to a node that lists one.
    let bare = node().await;
    let fortress = corp.member(partner(&project)).await;
    session_refused(dial(&fortress, &bare).await, "no organization membership");
}

#[tokio::test]
async fn an_org_lives_on_a_public_hub_and_strangers_stay_out() {
    let (project, corp, rival) = (Org::new(), Org::new(), Org::new());
    let hub = project.hub().await;
    let fortress = corp.member(partner(&project)).await;
    let colleague = corp.member(partner(&project)).await;
    let foreign = rival.member(partner(&project)).await;
    let stranger = node().await;
    let (calls, _serving) = serve_vault(&fortress);
    for joiner in [&fortress, &colleague, &foreign, &stranger] {
        dial(joiner, &hub).await.expect("the hub takes everyone");
    }

    // The colleague finds the service and calls it, through the hub.
    announcing(&[&fortress], "the colleague finds the vault", || {
        finds_vault(&colleague, &fortress)
            && colleague
                .peer_announced_noise_pubkey(fortress.node_id())
                .is_some()
    })
    .await;
    let path = colleague.ensure_session(fortress.node_id(), BUDGET).await;
    assert_eq!(path.expect("a colleague"), SessionPath::Relayed);
    let opened = open_vault(&colleague, &corp, &fortress, corp.id()).await;
    assert_eq!(opened.expect("admitted").as_ref(), b"opened");
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    for (who, outsider) in [("stranger", &stranger), ("rival org", &foreign)] {
        announcing(&[&fortress], "the outsider hears of the node", || {
            outsider
                .peer_announced_noise_pubkey(fortress.node_id())
                .is_some()
        })
        .await;
        // What an outsider does learn.
        let seen = outsider
            .capability_snapshot(fortress.node_id())
            .expect("the public announcement");
        let owner = owner_org_for(outsider.capability_fold(), fortress.node_id());
        println!(
            "{who} sees: tags={:?} owner_org_is_corp={}",
            seen.tag_strings(),
            owner == Some(corp.id())
        );
        assert!(!finds_vault(outsider, &fortress));
        assert!(!seen.tag_strings().iter().any(|tag| tag.contains("vault")));

        // Through the hub, straight at its address, and the other way round.
        let through = outsider.ensure_session(fortress.node_id(), BUDGET).await;
        session_refused(through, "organization");
        session_refused(dial(outsider, &fortress).await, "organization");
        session_refused(dial(&fortress, outsider).await, "organization");
        assert!(fortress.peer_session_id(outsider.node_id()).is_none());

        println!("{who} knocks: {:?}", knock(outsider, &fortress).await);
        assert!(knock(outsider, &fortress).await.is_err());
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }
}

/// The hub has a session with the fortress. That is all it has.
#[tokio::test]
async fn a_hostile_hub_opens_nothing() {
    let (project, corp) = (Org::new(), Org::new());
    let hub = project.hub().await;
    let fortress = corp.member(partner(&project)).await;
    let (calls, _serving) = serve_vault(&fortress);
    dial(&fortress, &hub).await.expect("partner");
    announcing(&[&fortress], "the hub hears of the node", || {
        hub.capability_snapshot(fortress.node_id()).is_some()
    })
    .await;
    assert!(!finds_vault(&hub, &fortress));
    println!("hub knocks: {:?}", knock(&hub, &fortress).await);
    assert!(knock(&hub, &fortress).await.is_err());
    let forged = open_vault(&hub, &project, &fortress, corp.id()).await;
    println!("hub with its own org's proof: {forged:?}");
    assert!(forged.is_err());
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(calls.load(Ordering::SeqCst), 0);

    // The price of the partner entry: whoever the hub's organization
    // certifies gets a session too, and still no call.
    let friend_of_the_hub = project.member(SessionMembership::Anyone).await;
    dial(&friend_of_the_hub, &fortress)
        .await
        .expect("a partner's member");
    assert!(knock(&friend_of_the_hub, &fortress).await.is_err());
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

/// Two hubs with one link between them; the endpoints share no hub.
#[tokio::test]
async fn it_works_across_two_hubs() {
    let (project, corp) = (Org::new(), Org::new());
    let (east, west) = (project.hub().await, project.hub().await);
    dial(&east, &west).await.expect("hub to hub");
    let fortress = corp.member(partner(&project)).await;
    let colleague = corp.member(partner(&project)).await;
    let stranger = node().await;
    let (calls, _serving) = serve_vault(&fortress);
    dial(&fortress, &east).await.expect("east");
    dial(&colleague, &west).await.expect("west");
    dial(&stranger, &west).await.expect("west");

    announcing(&[&fortress], "both hear of it across the hubs", || {
        finds_vault(&colleague, &fortress)
            && [&colleague, &stranger]
                .iter()
                .all(|n| n.peer_announced_noise_pubkey(fortress.node_id()).is_some())
    })
    .await;
    let path = colleague.ensure_session(fortress.node_id(), BUDGET).await;
    assert_eq!(path.expect("a colleague"), SessionPath::Relayed);
    let opened = open_vault(&colleague, &corp, &fortress, corp.id()).await;
    assert_eq!(opened.expect("admitted").as_ref(), b"opened");

    // Nobody past its own hub has heard of the stranger: the fortress refuses
    // it, but the far hub has no route to carry the answer back.
    let routed = |to: &Node| east.router().routing_table().lookup(to.node_id()).is_some();
    println!(
        "east has a route to: colleague={} stranger={}",
        routed(&colleague),
        routed(&stranger)
    );
    let unheard = stranger.ensure_session(fortress.node_id(), BUDGET).await;
    println!("before it announces: {unheard:?}");
    assert!(unheard.is_err());
    assert!(fortress.peer_session_id(stranger.node_id()).is_none());

    // Once it has announced itself it is told why.
    announcing(&[&stranger], "the far hub hears of the stranger", || {
        routed(&stranger)
    })
    .await;
    let through = stranger.ensure_session(fortress.node_id(), BUDGET).await;
    session_refused(through, "organization");
    assert!(fortress.peer_session_id(stranger.node_id()).is_none());
    assert!(knock(&stranger, &fortress).await.is_err());
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

/// A hub run by somebody else. Each operator is one more partner entry on
/// every node of the organization, unless the project certifies the hub.
#[tokio::test]
async fn a_community_hub_needs_its_own_entry_or_a_certificate() {
    let (project, volunteer, corp) = (Org::new(), Org::new(), Org::new());
    let community = volunteer.hub().await;
    let fortress = corp.member(partner(&project)).await;
    session_refused(dial(&fortress, &community).await, "organization");
    let certified = project.hub().await;
    dial(&fortress, &certified).await.expect("certified");

    // Listed beside the project, the operator's own hub is accepted too.
    let partners = vec![project.id(), volunteer.id()];
    let both = corp.member(SessionMembership::Members { partners }).await;
    dial(&both, &community).await.expect("listed operator");
    dial(&both, &certified).await.expect("project hub");

    // Neither path needs the other: this node does not trust the project.
    let direct = corp.member(partner(&volunteer)).await;
    dial(&direct, &community).await.expect("listed operator");
    session_refused(dial(&direct, &certified).await, "organization");
}

/// `--accept-non-members` instead of the partner entry: the control that
/// shows the refusals above come from the policy.
#[tokio::test]
async fn accepting_non_members_lets_the_stranger_in() {
    let (project, corp) = (Org::new(), Org::new());
    let hub = project.hub().await;
    let fortress = corp.member(SessionMembership::Anyone).await;
    let stranger = node().await;
    let (calls, _serving) = serve_vault(&fortress);
    dial(&fortress, &hub).await.expect("hub");
    dial(&stranger, &hub).await.expect("hub");
    announcing(&[&fortress], "the stranger hears of the node", || {
        stranger
            .peer_announced_noise_pubkey(fortress.node_id())
            .is_some()
    })
    .await;
    let path = stranger.ensure_session(fortress.node_id(), BUDGET).await;
    assert_eq!(path.expect("anyone"), SessionPath::Relayed);
    // The call is still refused, by admission this time.
    println!(
        "stranger with a session: {:?}",
        knock(&stranger, &fortress).await
    );
    assert!(knock(&stranger, &fortress).await.is_err());
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

/// No organization at either end: a newcomer calls an open service behind
/// another hub. It has to have announced itself, or the answer to its
/// handshake finds no way back.
#[tokio::test]
async fn a_newcomer_must_announce_to_be_answered_across_hubs() {
    let (east, west) = (hub_node().await, hub_node().await);
    dial(&east, &west).await.expect("hub to hub");
    let (provider, newcomer) = (node().await, node().await);
    let calls = Arc::new(AtomicUsize::new(0));
    let _serving = provider
        .serve_rpc("open.demo", Arc::new(Vault(Arc::clone(&calls))))
        .expect("serve");
    dial(&provider, &east).await.expect("east");
    dial(&newcomer, &west).await.expect("west");
    announcing(&[&provider], "the newcomer finds the service", || {
        newcomer
            .peer_announced_noise_pubkey(provider.node_id())
            .is_some()
    })
    .await;

    let silent = newcomer.ensure_session(provider.node_id(), BUDGET).await;
    println!("newcomer before it announces: {silent:?}");
    assert!(silent.is_err());

    let routed = || {
        let table = east.router().routing_table();
        table.lookup(newcomer.node_id()).is_some()
    };
    announcing(&[&newcomer], "the far hub hears of it", routed).await;
    let path = newcomer.ensure_session(provider.node_id(), BUDGET).await;
    assert_eq!(path.expect("announced"), SessionPath::Relayed);
    let reply = newcomer
        .call(
            provider.node_id(),
            "open.demo",
            Bytes::from_static(b"hi"),
            CallOptions::default(),
        )
        .await
        .expect("answered");
    assert_eq!(reply.body.as_ref(), b"opened");
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

async fn attempt(from: &Node, to: &Node, via: &Node) -> bool {
    let dial = from.connect_via(via.local_addr(), to.public_key(), to.node_id());
    let done = tokio::time::timeout(Duration::from_secs(4), dial).await;
    matches!(done, Ok(Ok(_))) && to.peer_session_id(from.node_id()).is_some()
}

/// Without a hub between them, members reach each other through a colleague.
/// It carries for nobody else, in neither direction.
#[tokio::test]
async fn a_member_carries_only_from_one_colleague_to_another() {
    let (corp, rival) = (Org::new(), Org::new());
    let relay = corp.member(SessionMembership::Anyone).await;
    let fortress = corp.member(SessionMembership::Anyone).await;
    let colleague = corp.member(SessionMembership::Anyone).await;
    let foreign = rival.member(SessionMembership::Anyone).await;
    let stranger = node().await;
    let (calls, _serving) = serve_vault(&fortress);
    let everybody = [&fortress, &colleague, &foreign, &stranger];
    for node in everybody {
        dial(node, &relay).await.expect("the relay takes everyone");
    }
    announcing(&everybody, "the colleague finds the vault", || {
        finds_vault(&colleague, &fortress)
            && everybody
                .iter()
                .all(|n| relay.peer_announced_noise_pubkey(n.node_id()).is_some())
    })
    .await;
    // Longer than a route lives without news of the node.
    let silence = Instant::now() + Duration::from_secs(17);
    let path = colleague.ensure_session(fortress.node_id(), BUDGET).await;
    assert_eq!(path.expect("a colleague"), SessionPath::Relayed);

    for outsider in [&foreign, &stranger] {
        for member in [&fortress, &colleague] {
            assert!(outsider.capability_snapshot(member.node_id()).is_none());
            assert!(member.capability_snapshot(outsider.node_id()).is_none());
            // Not even to somebody who was told its key.
            assert!(!attempt(outsider, member, &relay).await);
            assert!(!attempt(member, outsider, &relay).await);
            // Nor is one way carried: whoever is asked would hold a session.
            assert!(member.peer_session_id(outsider.node_id()).is_none());
            assert!(outsider.peer_session_id(member.node_id()).is_none());
        }
    }
    assert!(!attempt(&stranger, &foreign, &relay).await);
    // The control: they are refused by the relay, and not by the fortress.
    dial(&stranger, &fortress).await.expect("anyone");

    tokio::time::sleep_until(silence.into()).await;
    let opened = open_vault(&colleague, &corp, &fortress, corp.id()).await;
    assert_eq!(opened.expect("admitted").as_ref(), b"opened");
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

/// Two colleagues in a row carry too, for members who accept no one else.
#[tokio::test]
async fn it_works_across_two_colleagues() {
    let corp = Org::new();
    let mut members = Vec::new();
    for _ in 0..4 {
        members.push(corp.member(SessionMembership::default()).await);
    }
    let [fortress, near, far, colleague] = &members[..] else {
        unreachable!()
    };
    let (calls, _serving) = serve_vault(fortress);
    dial(fortress, near).await.expect("near");
    dial(near, far).await.expect("between");
    dial(colleague, far).await.expect("far");
    announcing(&[fortress, colleague], "both ends hear", || {
        finds_vault(colleague, fortress)
            && colleague
                .peer_announced_noise_pubkey(fortress.node_id())
                .is_some()
            && fortress.capability_snapshot(colleague.node_id()).is_some()
    })
    .await;
    let path = colleague.ensure_session(fortress.node_id(), BUDGET).await;
    assert_eq!(path.expect("a colleague"), SessionPath::Relayed);
    let opened = open_vault(colleague, &corp, fortress, corp.id()).await;
    assert_eq!(opened.expect("admitted").as_ref(), b"opened");
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

/// A node can also carry for nobody at all.
#[tokio::test]
async fn a_member_can_refuse_to_carry_for_colleagues() {
    let corp = Org::new();
    let relay = node_with(|config| config.with_carry(false)).await;
    let relay = corp.adopt(relay, SessionMembership::default());
    let fortress = corp.member(SessionMembership::default()).await;
    let colleague = corp.member(SessionMembership::default()).await;
    for node in [&fortress, &colleague] {
        dial(node, &relay).await.expect("a colleague");
    }
    announcing(&[&fortress, &colleague], "the relay hears of both", || {
        [&fortress, &colleague]
            .iter()
            .all(|n| relay.peer_announced_noise_pubkey(n.node_id()).is_some())
    })
    .await;
    assert!(!attempt(&colleague, &fortress, &relay).await);
    assert!(colleague.capability_snapshot(fortress.node_id()).is_none());
}

/// Saying that one is a hub changes nothing for a node that did not choose it.
#[tokio::test]
async fn a_node_hears_of_others_only_from_a_hub_it_chose() {
    let hub = hub_node().await;
    let (provider, newcomer) = (node().await, node().await);
    for node in [&provider, &newcomer] {
        let dialed = node
            .connect_via(hub.local_addr(), hub.public_key(), hub.node_id())
            .await;
        dialed.expect("a session");
    }
    announcing(&[&provider, &newcomer], "the hub hears of both", || {
        [&provider, &newcomer]
            .iter()
            .all(|n| hub.peer_announced_noise_pubkey(n.node_id()).is_some())
    })
    .await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    let known = || newcomer.capability_snapshot(provider.node_id()).is_some();
    let routed = || {
        let table = newcomer.router().routing_table();
        table.lookup(provider.node_id()).is_some()
    };
    assert!(!known() && !routed());

    newcomer.trust_carrier(hub.node_id());
    announcing(&[&provider], "it hears now", || known() && routed()).await;
}

/// Hubs of different operators, which did not choose each other, connect their
/// members. A hub is believed about a node only if the node says that it uses
/// that hub, so one that passes on what it heard elsewhere gets nothing.
#[tokio::test]
async fn hubs_of_two_operators_carry_for_the_nodes_that_name_them() {
    let (near, far, meddler) = (hub_node().await, hub_node().await, hub_node().await);
    let (alice, bob) = (node().await, node().await);
    dial(&alice, &near).await.expect("alice's hub");
    dial(&bob, &far).await.expect("bob's hub");
    let link = |a: &Node, b: &Node| {
        a.dial_carrier(b.node_id(), true);
        b.dial_carrier(a.node_id(), true);
    };
    // The meddler hears of alice from her hub, and tells bob's.
    link(&meddler, &far);
    meddler.trust_carrier(near.node_id());
    for hub in [&near, &far] {
        let to = meddler.connect_via(hub.local_addr(), hub.public_key(), hub.node_id());
        to.await.expect("the meddler's session");
    }
    let all = [&alice, &bob, &near, &far, &meddler];
    let hears_of_alice = |n: &Node| n.capability_snapshot(alice.node_id()).is_some();
    announcing(&all, "the meddler hears of alice", || {
        hears_of_alice(&meddler) && far.capability_snapshot(meddler.node_id()).is_some()
    })
    .await;
    for _ in 0..10 {
        alice.announce_capabilities(CapabilitySet::new()).await.ok();
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let table = far.router().routing_table();
    assert!(!hears_of_alice(&far) && table.lookup(alice.node_id()).is_none());
    assert!(!hears_of_alice(&bob));

    link(&near, &far);
    let to = near.connect_via(far.local_addr(), far.public_key(), far.node_id());
    to.await.expect("the hubs' session");
    announcing(&all, "both hear of each other", || {
        hears_of_alice(&bob) && alice.capability_snapshot(bob.node_id()).is_some()
    })
    .await;
    let path = bob.ensure_session(alice.node_id(), BUDGET).await;
    assert_eq!(path.expect("through both hubs"), SessionPath::Relayed);
}

/// A hub that says where it is can be found, on an open mesh only.
#[tokio::test]
async fn a_hub_is_found_by_its_announcement() {
    let known = node().await;
    let hub = node_with(|c| c.with_carry(true).with_hub_addr("hub.example.org:9000")).await;
    let member = node_with(|c| c.with_hub_addr("not.a.hub:1")).await;
    dial(&hub, &known).await.expect("a session");
    dial(&member, &known).await.expect("a session");
    announcing(&[&hub, &member], "it is known", || {
        !known.known_hubs().is_empty() && known.capability_snapshot(member.node_id()).is_some()
    })
    .await;
    let found = known.known_hubs();
    assert_eq!(found.len(), 1, "a node that is no hub does not say it is");
    assert_eq!(found[0].entity, *hub.entity_id());
    assert_eq!(found[0].noise_pubkey, *hub.public_key());
    assert_eq!(found[0].addr, "hub.example.org:9000");
}
