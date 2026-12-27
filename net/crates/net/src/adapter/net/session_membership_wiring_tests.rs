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
    let check =
        |source, peer| MeshNode::check_routed_initiator(source, peer, None, b"", &ctx).map(|_| ());
    assert_eq!(check(at(1), BROWSER), Ok(()));
    assert_eq!(check(at(1), EXPELLED), Err(Refusal::NoProof));
    // An endpoint that nobody owns vouches for nobody.
    assert_eq!(check(at(2), BROWSER), Err(Refusal::NoProof));
}
