// SPDX-License-Identifier: MIT OR Apache-2.0
//! Who gets a session with a node that belongs to an organization.
//!
//! * members of one organization connect, dialed directly or through the
//!   routed handshake, and each side holds the other's certificate;
//! * everyone else who has the mesh key is told why it gets none: a node
//!   without an organization, a member of an unlisted one, an expelled member,
//!   and an expelled member under a new identity;
//! * a member refuses such a node when it is the one that dials;
//! * a revocation and an expiry end the session that is open;
//! * a new certificate lets an expelled member back in;
//! * partners, `Anyone` and `present_membership` do what they say.

#![cfg(feature = "net")]

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use net::adapter::net::behavior::org::{OrgKeypair, OrgMembershipCert, OrgRevocationBundle};
use net::adapter::net::behavior::org_authority::NodeAuthority;
use net::adapter::net::{EntityKeypair, MeshNode, MeshNodeConfig, SessionMembership};
use net::error::AdapterError;

const PSK: [u8; 32] = [0x42; 32];
const HOUR: u64 = 3_600;

fn config() -> MeshNodeConfig {
    let mut config = MeshNodeConfig::new("127.0.0.1:0".parse().unwrap(), PSK)
        .with_heartbeat_interval(Duration::from_millis(200))
        .with_session_timeout(Duration::from_secs(5))
        .with_handshake(2, Duration::from_secs(2));
    config.socket_buffers.send_buffer_size = 256 * 1024;
    config.socket_buffers.recv_buffer_size = 256 * 1024;
    config
}

async fn outsider() -> Arc<MeshNode> {
    let node = MeshNode::new(EntityKeypair::generate(), config()).await;
    let node = Arc::new(node.expect("node"));
    node.start();
    node
}

fn adopt(node: &MeshNode, cert: OrgMembershipCert) {
    // Left behind on purpose: see `org_ownership.rs`.
    let dir = std::env::temp_dir().join(format!(
        "net-session-membership-{}-{:016x}-{}",
        std::process::id(),
        node.node_id(),
        cert.generation
    ));
    let authority = NodeAuthority::adopt(&dir, cert, node.entity_id(), 0, None).expect("adopt");
    node.install_node_authority(Arc::new(authority))
        .expect("install");
}

fn cert(org: &OrgKeypair, node: &MeshNode, generation: u32, ttl: u64) -> OrgMembershipCert {
    OrgMembershipCert::try_issue(org, node.entity_id().clone(), generation, ttl).expect("cert")
}

async fn member(org: &OrgKeypair) -> Arc<MeshNode> {
    let node = outsider().await;
    adopt(&node, cert(org, &node, 1, HOUR));
    node
}

/// The routed handshake, which a node that runs answers to anyone.
async fn dial(from: &MeshNode, to: &MeshNode) -> Result<(), AdapterError> {
    from.connect_via(to.local_addr(), to.public_key(), to.node_id())
        .await
        .map(|_| ())
}

fn connected(a: &MeshNode, b: &MeshNode) -> bool {
    a.peer_session_id(b.node_id()).is_some()
}

/// By the handshake alone: no node here announces anything, and a protected
/// call from a peer whose entity is unknown is refused.
#[track_caller]
fn knows(node: &MeshNode, peer: &MeshNode) {
    let entity = node.peer_entity_id(peer.node_id());
    assert_eq!(entity.as_ref(), Some(peer.entity_id()));
}

#[track_caller]
fn refused(dialed: Result<(), AdapterError>, by: &MeshNode, why: &str) {
    let Err(AdapterError::SessionRefused(text)) = dialed else {
        panic!("not refused: {dialed:?}");
    };
    assert!(text.contains(why), "{text}");
    assert_eq!(by.peer_count(), 0);
}

fn expel(from: &MeshNode, org: &OrgKeypair, member: &MeshNode) {
    let floors = BTreeMap::from([(member.entity_id().clone(), 2)]);
    let bundle = OrgRevocationBundle::try_issue(org, &floors).expect("bundle");
    let store = from.org_revocation_store().expect("adopted");
    store.apply_bundle(&bundle).expect("applied");
}

async fn until(what: &str, done: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !done() {
        assert!(Instant::now() < deadline, "not in time: {what}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test]
async fn members_connect_and_know_each_other() {
    let org = OrgKeypair::generate();
    let (a, b) = (member(&org).await, member(&org).await);
    dial(&a, &b).await.expect("members");
    let held = a.peer_membership(b.node_id()).expect("held");
    assert_eq!(held.member, *b.entity_id());
    let held = b.peer_membership(a.node_id()).expect("held");
    assert_eq!(held.member, *a.entity_id());
    knows(&a, &b);
    knows(&b, &a);
}

/// `connect` and `accept`, before either node runs.
#[tokio::test]
async fn a_direct_handshake_asks_the_same() {
    let org = OrgKeypair::generate();
    let idle = || async {
        let node = MeshNode::new(EntityKeypair::generate(), config()).await;
        Arc::new(node.expect("node"))
    };
    let meet = |a: Arc<MeshNode>, b: Arc<MeshNode>| async move {
        let (to, key, id, from) = (b.local_addr(), *b.public_key(), b.node_id(), a.node_id());
        let accepting = tokio::spawn(async move { b.accept(from).await });
        let dialed = a.connect(to, &key, id).await.map(|_| ());
        (dialed, accepting.await.expect("no panic").map(|_| ()))
    };
    let (a, b, c) = (idle().await, idle().await, idle().await);
    adopt(&a, cert(&org, &a, 1, HOUR));
    adopt(&b, cert(&org, &b, 1, HOUR));
    let (dialed, accepted) = meet(a.clone(), b.clone()).await;
    dialed.expect("member");
    accepted.expect("member");
    assert!(a.peer_membership(b.node_id()).is_some());
    assert!(b.peer_membership(a.node_id()).is_some());
    knows(&a, &b);
    knows(&b, &a);

    let (dialed, accepted) = meet(c.clone(), b.clone()).await;
    refused(dialed, &c, "no organization membership");
    assert!(matches!(accepted, Err(AdapterError::SessionRefused(_))));
    assert!(!connected(&b, &c));
}

#[tokio::test]
async fn the_mesh_key_alone_is_not_enough() {
    let org = OrgKeypair::generate();
    let hub = member(&org).await;
    let stranger = outsider().await;
    refused(
        dial(&stranger, &hub).await,
        &hub,
        "no organization membership",
    );
    // Nor does a member connect to one.
    refused(
        dial(&hub, &stranger).await,
        &hub,
        "no organization membership",
    );

    // Anyone can create an organization.
    let foreign = member(&OrgKeypair::generate()).await;
    refused(
        dial(&foreign, &hub).await,
        &hub,
        "an organization that is not",
    );
}

#[tokio::test]
async fn an_expelled_member_is_cut_off_and_stays_out() {
    let org = OrgKeypair::generate();
    let (hub, gone, other) = (member(&org).await, member(&org).await, member(&org).await);
    dial(&gone, &hub).await.expect("a member until now");
    dial(&other, &hub).await.expect("member");

    expel(&hub, &org, &gone);
    assert!(!connected(&hub, &gone), "the open session ends at once");
    until("the member is told", || !connected(&gone, &hub)).await;
    assert!(connected(&hub, &other));
    let again = dial(&gone, &hub).await;
    let Err(AdapterError::SessionRefused(text)) = &again else {
        panic!("not refused: {again:?}");
    };
    assert!(text.contains("expired or was revoked"), "{text}");

    // It still has the mesh key, and makes up another identity.
    let disguised = outsider().await;
    assert!(matches!(
        dial(&disguised, &hub).await,
        Err(AdapterError::SessionRefused(_))
    ));
    assert!(!connected(&hub, &gone) && !connected(&hub, &disguised));

    // The organization takes it back.
    adopt(&gone, cert(&org, &gone, 2, HOUR));
    dial(&gone, &hub).await.expect("readmitted");
}

#[tokio::test]
async fn an_expired_membership_ends_the_session() {
    let org = OrgKeypair::generate();
    let hub = member(&org).await;
    let brief = outsider().await;
    adopt(&brief, cert(&org, &brief, 1, 3));
    dial(&brief, &hub).await.expect("not expired yet");
    until("the session ends", || !connected(&hub, &brief)).await;
    let again = dial(&brief, &hub).await;
    assert!(matches!(again, Err(AdapterError::SessionRefused(_))));
}

#[tokio::test]
async fn partners_are_listed_on_both_sides() {
    let (ours, theirs) = (OrgKeypair::generate(), OrgKeypair::generate());
    let (a, b) = (member(&ours).await, member(&theirs).await);
    let partner = |org: &OrgKeypair| SessionMembership::Members {
        partners: vec![org.org_id()],
    };
    a.set_session_membership(partner(&theirs));
    let text = dial(&a, &b)
        .await
        .expect_err("b does not list a")
        .to_string();
    assert!(text.contains("does not accept this node"), "{text}");
    b.set_session_membership(partner(&ours));
    dial(&a, &b).await.expect("partners");

    // The partner's own revocations count here too.
    expel(&a, &theirs, &b);
    assert!(!connected(&a, &b));
}

#[tokio::test]
async fn it_can_be_turned_off() {
    let hub = member(&OrgKeypair::generate()).await;
    hub.set_session_membership(SessionMembership::Anyone);
    let stranger = outsider().await;
    dial(&stranger, &hub).await.expect("anyone");
}

#[tokio::test]
async fn a_node_that_was_not_adopted_can_show_a_membership() {
    let org = OrgKeypair::generate();
    let hub = member(&org).await;
    let guest = outsider().await;
    assert!(guest.present_membership(cert(&org, &hub, 1, HOUR)).is_err());
    let own = cert(&org, &guest, 1, HOUR);
    guest.present_membership(own).expect("its own");
    dial(&guest, &hub).await.expect("member");
}

/// Losing its own membership does not open a node to those who were expelled.
#[tokio::test]
async fn a_node_whose_own_membership_ended_still_asks_for_one() {
    let org = OrgKeypair::generate();
    let (current, expelled) = (member(&org).await, member(&org).await);
    let identity = EntityKeypair::generate();
    let entity = identity.entity_id().clone();
    let dir = tempfile::tempdir().expect("dir");
    let path = dir.path().join("authority");
    let own = OrgMembershipCert::try_issue(&org, entity.clone(), 1, HOUR).expect("cert");
    let authority = NodeAuthority::adopt(&path, own, &entity, 0, None).expect("adopt");
    let floors = BTreeMap::from([(entity.clone(), 2), (expelled.entity_id().clone(), 2)]);
    let bundle = OrgRevocationBundle::try_issue(&org, &floors).expect("bundle");
    authority.revocation.apply_bundle(&bundle).expect("applied");
    drop(authority);

    // It starts again, and is no member any more.
    assert!(NodeAuthority::open(&path, &entity).is_err());
    let node = MeshNode::new(identity, config()).await.expect("node");
    let node = Arc::new(node);
    node.keep_ended_membership(NodeAuthority::open_ended(&path).expect("ended"));
    node.start();
    let stranger = outsider().await;
    refused(
        dial(&stranger, &node).await,
        &node,
        "no organization membership",
    );
    refused(
        dial(&expelled, &node).await,
        &node,
        "expired or was revoked",
    );
    // A current member is let in, and refuses it in turn.
    refused(dial(&current, &node).await, &current, "no organization");
    current.set_session_membership(SessionMembership::Anyone);
    dial(&current, &node).await.expect("a current member");

    let foreign = member(&OrgKeypair::generate()).await;
    let text = dial(&foreign, &node)
        .await
        .expect_err("foreign")
        .to_string();
    assert!(text.contains("an organization that is not"), "{text}");
    node.set_session_membership(SessionMembership::Anyone);
    dial(&stranger, &node).await.expect("anyone");
}
