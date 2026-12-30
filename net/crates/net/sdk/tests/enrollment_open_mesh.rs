// SPDX-License-Identifier: MIT OR Apache-2.0
//! Join an open mesh with nothing but its public descriptor. Real nodes on
//! loopback.
#![cfg(feature = "net")]

use std::path::Path;
use std::time::Duration;

use net::adapter::net::SessionPath;
use net_sdk::bootstrap_credential::Psk;
use net_sdk::enrollment::attach::AttachPath;
use net_sdk::enrollment::descriptor::{
    DescriptorError, DescriptorSpec, HubContact, MeshDescriptor,
};
use net_sdk::enrollment::invite::EnrollmentEndpoint;
use net_sdk::enrollment::local::{LocalMeshError, OpenJoin};
use net_sdk::enrollment::open_mesh::{OpenMeshError, OpenMeshJoin};
use net_sdk::identity::Identity;
use net_sdk::{Mesh, MeshBuilder};

const NOW: u64 = 1_800_000_000;
const KEY: [u8; 32] = [0x0A; 32];
const WAIT: Duration = Duration::from_secs(10);

fn sign(root: &Identity, serial: u64, hubs: Vec<HubContact>) -> MeshDescriptor {
    let spec = DescriptorSpec {
        name: "street".into(),
        psk: Psk::new(KEY),
        hubs,
        hub_org: None,
        serial,
        not_after: NOW + 1_000,
    };
    MeshDescriptor::sign(root, spec).unwrap()
}

fn contact(entity: &Identity, noise_pubkey: [u8; 32], endpoint: &str) -> HubContact {
    HubContact {
        entity: entity.entity_id().clone(),
        noise_pubkey,
        endpoint: Some(EnrollmentEndpoint::parse(endpoint).unwrap()),
        relay: None,
    }
}

fn install(dir: &Path, root: &Identity, descriptor: MeshDescriptor) -> OpenMeshJoin {
    let root = root.entity_id();
    OpenMeshJoin::install(dir, Identity::generate(), descriptor, root, None, NOW).unwrap()
}

async fn hub() -> (Identity, Mesh) {
    let identity = Identity::generate();
    let mesh = MeshBuilder::new("127.0.0.1:0", &KEY)
        .unwrap()
        .identity(identity.clone())
        .build()
        .await
        .unwrap();
    mesh.start().unwrap();
    (identity, mesh)
}

async fn started(join: &OpenMeshJoin) -> Mesh {
    let bind = "127.0.0.1:0".parse().unwrap();
    let mesh = join.mesh_builder(bind).unwrap().build().await.unwrap();
    mesh.start().unwrap();
    mesh
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_strangers_join_by_descriptor_and_reach_each_other() {
    let tmp = tempfile::tempdir().unwrap();
    let root = Identity::generate();
    let (hub_id, hub) = hub().await;
    // The first hub is gone; the second one is found by name.
    let gone = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    let hubs = vec![
        contact(
            &Identity::generate(),
            [3; 32],
            &gone.local_addr().unwrap().to_string(),
        ),
        contact(
            &hub_id,
            *hub.public_key(),
            &format!("localhost:{}", hub.local_addr().port()),
        ),
    ];
    let descriptor = sign(&root, 1, hubs);

    let mut members = Vec::new();
    for name in ["a", "b"] {
        let join = install(&tmp.path().join(name), &root, descriptor.clone());
        let mesh = started(&join).await;
        let at = join.attach(&mesh, WAIT).await.unwrap().unwrap();
        assert_eq!((at.node_id, at.path), (hub.node_id(), AttachPath::Direct));
        members.push(mesh);
    }

    // Neither was told about the other, and neither announced by hand.
    let (a, b) = (&members[0], &members[1]);
    let heard = tokio::time::timeout(Duration::from_secs(20), async {
        while a.node().peer_announced_noise_pubkey(b.node_id()).is_none() {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    });
    heard.await.expect("a hears of b through the hub");
    let path = a.node().ensure_session(b.node_id(), WAIT).await.unwrap();
    assert_eq!(path, SessionPath::Relayed);
}

/// `<descriptor text>#<root key>` of a mesh with `hubs`, valid today.
fn published(root: &Identity, hubs: Vec<HubContact>) -> String {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap();
    let spec = DescriptorSpec {
        name: "street".into(),
        psk: Psk::new(KEY),
        hubs,
        hub_org: None,
        serial: 1,
        not_after: now.as_secs() + 3_600,
    };
    let text = MeshDescriptor::sign(root, spec).unwrap().encode();
    let key: String = root
        .entity_id()
        .as_bytes()
        .map(|b| format!("{b:02x}"))
        .concat();
    format!("{text}#{key}")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_call_puts_a_program_on_the_mesh() {
    let tmp = tempfile::tempdir().unwrap();
    let (hub_id, hub) = hub().await;
    let at = contact(&hub_id, *hub.public_key(), &hub.local_addr().to_string());
    let root = Identity::generate();
    let street = published(&root, vec![at]);
    let program = |app: &str| OpenJoin {
        state_dir: Some(tmp.path().join(app)),
        ..OpenJoin::new(&street, app)
    };
    let a = Mesh::join_open(program("a")).await.unwrap();
    let b = Mesh::join_open(program("b")).await.unwrap();
    assert_eq!(a.link.descriptor().name(), "street");
    assert_eq!(a.link.state().hub.unwrap().node_id, hub.node_id());
    let heard = tokio::time::timeout(Duration::from_secs(20), async {
        let b = b.mesh.node_id();
        while a.mesh.node().peer_announced_noise_pubkey(b).is_none() {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    });
    heard.await.expect("a hears of b through the hub");
    let path = a.mesh.node().ensure_session(b.mesh.node_id(), WAIT).await;
    assert_eq!(path.unwrap(), SessionPath::Relayed);

    // One identity, one running program; the next run gets it back.
    let twice = Mesh::join_open(program("a")).await.err();
    assert!(matches!(twice, Some(LocalMeshError::Busy(_))), "{twice:?}");
    let was = a.mesh.node_id();
    a.mesh.shutdown().await.unwrap();
    drop(a.link);
    let again = Mesh::join_open(program("a")).await.unwrap();
    assert_eq!(again.mesh.node_id(), was);

    // A dead hub is an error, and leaves the identity free to try again.
    let gone = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    let nobody = contact(&hub_id, [3; 32], &gone.local_addr().unwrap().to_string());
    let alone = OpenJoin {
        state_dir: Some(tmp.path().join("c")),
        wait: Duration::from_secs(1),
        ..OpenJoin::new(&published(&root, vec![nobody]), "c")
    };
    for _ in 0..2 {
        let why = Mesh::join_open(alone.clone()).await.err().unwrap();
        assert!(matches!(why, LocalMeshError::Connect(_)), "{why}");
        assert!(why.to_string().contains("no hub of `street`"), "{why}");
    }

    // An address is not fetched, and the reader is told what to do instead.
    let far = OpenJoin::new(&format!("https://example.net/m#{}", "ab".repeat(32)), "d");
    let why = Mesh::join_open(far).await.err().unwrap().to_string();
    assert!(why.contains("give the text"), "{why}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_member_moves_to_the_next_hub_when_its_own_is_lost() {
    let tmp = tempfile::tempdir().unwrap();
    let root = Identity::generate();
    let (first_id, first) = hub().await;
    let (second_id, second) = hub().await;
    let at =
        |id: &Identity, hub: &Mesh| contact(id, *hub.public_key(), &hub.local_addr().to_string());
    let hubs = vec![at(&first_id, &first), at(&second_id, &second)];
    let join = install(&tmp.path().join("join"), &root, sign(&root, 1, hubs));
    let bind = "127.0.0.1:0".parse().unwrap();
    let builder = join.mesh_builder(bind).unwrap().heartbeat_ms(200);
    let mesh = builder.session_timeout_ms(1_000).build().await.unwrap();
    mesh.start().unwrap();
    let link = join.keep_attached(&mesh, Duration::from_secs(4)).await;
    let link = link.unwrap();
    assert_eq!(link.state().hub.unwrap().node_id, first.node_id());

    first.shutdown().await.unwrap();
    let moved = tokio::time::timeout(Duration::from_secs(30), async {
        while link.state().hub.map(|h| h.node_id) != Some(second.node_id()) {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    });
    moved.await.expect("attached to the second hub");
    assert_eq!(link.state().reattaches, 1);
}

/// Two hubs that no descriptor lists hear of each other through the listed one.
/// They connect their members, also to one that comes when that hub is gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unlisted_hubs_find_each_other_and_do_without_the_listed_one() {
    let tmp = tempfile::tempdir().unwrap();
    let root = Identity::generate();
    let bind: std::net::SocketAddr = "127.0.0.1:0".parse().unwrap();
    let (listed_id, listed_key) = (Identity::generate(), [7; 32]);
    let addr = {
        let port = std::net::UdpSocket::bind(bind).unwrap();
        port.local_addr().unwrap()
    };
    let noise = net::adapter::net::NoiseStaticKey::from_private(listed_key);
    let listed = contact(&listed_id, noise.public_key(), &addr.to_string());
    let descriptor = sign(&root, 1, vec![listed]);
    let dir = |name: &str| tmp.path().join(name);
    let entity = root.entity_id();
    let own = OpenMeshJoin::install(
        &dir("listed"),
        listed_id,
        descriptor.clone(),
        entity,
        None,
        NOW,
    );
    let own = own.unwrap();
    // All of them alike: a node that beats more slowly than another waits is
    // taken for gone.
    let brisk = |builder: MeshBuilder| builder.heartbeat_ms(300).session_timeout_ms(3_000);
    let builder = brisk(own.mesh_builder(addr).unwrap()).noise_static_key(noise);
    let first = builder.build().await.unwrap();
    first.start().unwrap();
    let first_link = own.keep_attached(&first, WAIT).await.unwrap();
    assert_eq!(first_link.state().error, None);

    let mut hubs = Vec::new();
    for name in ["one", "two"] {
        let join = install(&dir(name), &root, descriptor.clone());
        let port = std::net::UdpSocket::bind(bind).unwrap();
        let at = port.local_addr().unwrap();
        drop(port);
        let endpoint = EnrollmentEndpoint::parse(&at.to_string()).unwrap();
        let builder = brisk(join.mesh_builder(at).unwrap());
        let builder = join.hub_rules(builder, &endpoint);
        let mesh = builder.build().await.unwrap();
        mesh.start().unwrap();
        let link = join.keep_attached(&mesh, Duration::from_secs(4)).await;
        let contact = contact(join.identity(), *mesh.node().public_key(), &at.to_string());
        hubs.push((mesh, link.unwrap(), contact));
    }
    let enter = async |name: &str, via: &HubContact| {
        let join = install(&dir(name), &root, descriptor.clone());
        join.use_hub(via).unwrap();
        let mesh = brisk(join.mesh_builder(bind).unwrap())
            .build()
            .await
            .unwrap();
        mesh.start().unwrap();
        let link = join.keep_attached(&mesh, WAIT).await.unwrap();
        assert_eq!(link.state().hub.unwrap().node_id, via.node_id(), "{name}");
        (mesh, link)
    };
    let (there, _there) = enter("there", &hubs[1].2).await;
    let linked = tokio::time::timeout(Duration::from_secs(40), async {
        while hubs.iter().any(|(_, link, _)| link.state().peer_hubs == 0) {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    });
    linked.await.expect("the hubs are connected");

    drop(first_link);
    first.shutdown().await.unwrap();
    // Longer than a route lives without news of the node.
    tokio::time::sleep(Duration::from_secs(17)).await;
    let (late, _late) = enter("late", &hubs[0].2).await;
    let heard = tokio::time::timeout(Duration::from_secs(20), async {
        while (late.node().peer_announced_noise_pubkey(there.node_id())).is_none() {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    });
    heard
        .await
        .expect("it hears of the member of the other hub");
    let path = late.node().ensure_session(there.node_id(), WAIT).await;
    assert_eq!(path.unwrap(), SessionPath::Relayed);
}

#[tokio::test]
async fn a_hub_does_not_attach_to_itself() {
    let tmp = tempfile::tempdir().unwrap();
    let (root, me) = (Identity::generate(), Identity::generate());
    let descriptor = sign(&root, 1, vec![contact(&me, [3; 32], "127.0.0.1:9")]);
    let dir = tmp.path().join("hub");
    let join = OpenMeshJoin::install(&dir, me, descriptor, root.entity_id(), None, NOW).unwrap();
    let mesh = started(&join).await;
    assert_eq!(join.attach(&mesh, WAIT).await, Ok(None));
}

#[test]
fn a_descriptor_that_is_not_the_roots_or_has_expired_installs_nothing() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("join");
    let (root, other) = (Identity::generate(), Identity::generate());
    let made = sign(&root, 1, vec![contact(&other, [3; 32], "127.0.0.1:9")]);
    let me = Identity::generate();
    for (root, now) in [(&other, NOW), (&root, NOW + 1_000)] {
        let refused =
            OpenMeshJoin::install(&dir, me.clone(), made.clone(), root.entity_id(), None, now);
        assert!(matches!(refused, Err(OpenMeshError::Descriptor(_))));
        assert!(!dir.exists());
    }
}

#[test]
fn a_join_survives_restart_and_only_moves_forward() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("join");
    let (root, me) = (Identity::generate(), Identity::generate());
    let hub = |port: u16| vec![contact(&root, [3; 32], &format!("127.0.0.1:{port}"))];
    let (first, second) = (sign(&root, 1, hub(1)), sign(&root, 2, hub(2)));
    let source = Some("https://example.net/mesh".to_string());
    let mut join = OpenMeshJoin::install(
        &dir,
        me.clone(),
        first.clone(),
        root.entity_id(),
        source,
        NOW,
    )
    .unwrap();
    // One owner at a time.
    assert!(matches!(
        OpenMeshJoin::open(&dir),
        Err(OpenMeshError::Storage(_))
    ));
    assert!(!join.refresh(first.clone(), NOW).unwrap());
    assert!(join.refresh(second.clone(), NOW).unwrap());
    drop(join);

    let mut join = OpenMeshJoin::open(&dir).unwrap();
    assert_eq!(join.identity().entity_id(), me.entity_id());
    assert_eq!(join.source(), Some("https://example.net/mesh"));
    let rolled_back = join.refresh(first, NOW);
    let (presented, held) = (1, 2);
    assert!(matches!(
        rolled_back,
        Err(OpenMeshError::Descriptor(DescriptorError::Rollback { presented: p, held: h }))
            if (p, h) == (presented, held)
    ));
    let forged = sign(&Identity::generate(), 3, hub(3));
    assert!(join.refresh(forged, NOW).is_err());
    assert_eq!(join.descriptor(), &second);

    // Leaving is remembered, and undone only on request.
    assert!(join.leave(NOW).unwrap() && !join.leave(NOW + 1).unwrap());
    drop(join);
    let mut join = OpenMeshJoin::open(&dir).unwrap();
    assert_eq!(join.left_at(), Some(NOW));
    assert!(join.mesh_builder("127.0.0.1:0".parse().unwrap()).is_err());
    assert!(matches!(
        join.refresh(sign(&root, 3, hub(3)), NOW),
        Err(OpenMeshError::Left { at: NOW })
    ));
    join.rejoin().unwrap();
    assert!(join.mesh_builder("127.0.0.1:0".parse().unwrap()).is_ok());
}
