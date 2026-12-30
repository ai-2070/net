//! Session membership where it meets the node's private state. Included from
//! `mesh.rs`; `tests/session_membership.rs` has the behavior over the wire.

use super::*;
use crate::adapter::net::behavior::org::{OrgKeypair, OrgMembershipCert};
use crate::adapter::net::behavior::org_authority::NodeAuthority;
use crate::adapter::net::crypto::StaticKeypair;

const PSK: [u8; 32] = [0x42; 32];

/// A node adopted by `org`.
async fn member(org: &OrgKeypair) -> (MeshNode, tempfile::TempDir) {
    let config = MeshNodeConfig::new("127.0.0.1:0".parse().expect("addr"), PSK);
    let node = MeshNode::new(EntityKeypair::generate(), config).await;
    let node = node.expect("node");
    let dir = tempfile::tempdir().expect("dir");
    let entity = node.entity_id().clone();
    let cert = OrgMembershipCert::try_issue(org, entity.clone(), 1, 3_600).expect("cert");
    let authority = NodeAuthority::adopt(&dir.path().join("a"), cert, &entity, 0, None);
    node.install_node_authority(Arc::new(authority.expect("adopt")))
        .expect("install");
    (node, dir)
}

/// A browser is enrolled over its own session. A node whose handshake it
/// relays was enrolled by nobody, so it shows a membership.
#[cfg(feature = "webrtc")]
#[tokio::test]
async fn a_browsers_exemption_does_not_cover_whom_it_relays() {
    use super::super::handshake_payload::Refusal;
    const BROWSER: u64 = 0xB0;
    const EXPELLED: u64 = 0xE0;
    let (node, _dir) = member(&OrgKeypair::generate()).await;
    let mut ctx = node.dispatch_ctx();
    ctx.enrolls_browsers = true;
    let at = |slot| {
        PeerAddr::Rtc(net_wire::peer_addr::RtcPeerId {
            slot,
            generation: 0,
        })
    };
    ctx.addr_to_node.insert(at(1), BROWSER);
    let check = |source, peer| {
        MeshNode::check_routed_initiator(source, peer, Ok(()), None, b"", &ctx).map(|_| ())
    };
    assert_eq!(check(at(1), BROWSER), Ok(()));
    assert_eq!(check(at(1), EXPELLED), Err(Refusal::NoProof));
    // An endpoint that nobody owns vouches for nobody.
    assert_eq!(check(at(2), BROWSER), Err(Refusal::NoProof));
}

fn session_keys() -> SessionKeys {
    let responder_static = StaticKeypair::generate();
    let mut initiator = NoiseHandshake::initiator(&PSK, &responder_static.public).expect("noise");
    let mut responder = NoiseHandshake::responder(&PSK, &responder_static).expect("noise");
    let msg1 = initiator.write_message(&[]).expect("msg1");
    responder.read_message(&msg1).expect("msg1");
    let msg2 = responder.write_message(&[]).expect("msg2");
    initiator.read_message(&msg2).expect("msg2");
    initiator.into_session_keys().expect("keys")
}

/// Install a session with `peer` and return its id.
fn install(node: &MeshNode, peer: u64) -> u64 {
    let keys = session_keys();
    let session_id = keys.session_id;
    let addr = PeerAddr::Udp("10.2.2.2:9100".parse().expect("addr"));
    assert!(node.install_direct(peer, addr, keys, None, None).owned);
    session_id
}

/// Two handshakes finish together and the replaced one is recorded last. The
/// live session keeps its record, so that a revocation still ends it.
#[tokio::test]
async fn a_replaced_session_does_not_take_the_record_of_the_live_one() {
    let org = OrgKeypair::generate();
    let (node, _dir) = member(&org).await;
    let entity = EntityKeypair::generate().entity_id().clone();
    let peer = entity.node_id();
    let cert = OrgMembershipCert::try_issue(&org, entity, 1, 3_600).expect("cert");

    let replaced = install(&node, peer);
    let live = install(&node, peer);
    node.admit_session(peer, live, Some(cert.clone()))
        .expect("live");
    node.admit_session(peer, replaced, Some(cert.clone()))
        .expect("late");
    assert!(node.membership.certificate(peer, live).is_some());
    // Nor does one that was accepted without a certificate.
    node.admit_session(peer, replaced, None).expect("late");
    assert!(node.membership.certificate(peer, live).is_some());

    let floors = std::collections::BTreeMap::from([(cert.member.clone(), 2)]);
    let bundle = super::super::behavior::org::OrgRevocationBundle::try_issue(&org, &floors);
    let store = node.org_revocation_store().expect("store");
    store.apply_bundle(&bundle.expect("bundle")).expect("apply");
    assert!(node.peer_session_id(peer).is_none(), "revoked, so ended");
}

/// The failure detector does not clean up after a session that ended for its
/// membership, so ending it does.
#[tokio::test]
async fn ending_a_session_clears_what_was_held_about_the_peer() {
    let (node, _dir) = member(&OrgKeypair::generate()).await;
    let channel = ChannelId::new(ChannelName::new("room/one").expect("name"));
    let (gone, stays) = (0xA1, 0xA2);
    let session = install(&node, gone);
    install(&node, stays);
    for peer in [gone, stays] {
        node.roster.add(channel.clone(), peer);
        node.peer_subnets.insert(peer, SubnetId::GLOBAL);
        #[cfg(feature = "cortex")]
        node.rpc_reply_subscriptions.insert(
            (peer, 7),
            ReplySubscription {
                service: "svc".into(),
                written_at_generation: 0,
                last_used: AtomicU64::new(0),
            },
        );
    }

    let enforcer = node.membership_enforcer();
    // One that was replaced meanwhile clears nothing.
    assert!(enforcer.drop_session(gone, session ^ 1).is_none());
    assert_eq!(node.roster.members(&channel).len(), 2);

    assert!(enforcer.drop_session(gone, session).is_some());
    assert_eq!(node.roster.members(&channel), [stays]);
    assert!(!node.peer_subnets.contains_key(&gone));
    assert!(node.peer_subnets.contains_key(&stays));
    #[cfg(feature = "cortex")]
    {
        assert!(!node.rpc_reply_subscriptions.contains_key(&(gone, 7)));
        assert!(node.rpc_reply_subscriptions.contains_key(&(stays, 7)));
    }
}
