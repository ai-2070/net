//! Capability parts, slice 6 (`docs/internal/plans/CAPABILITY_ANNOUNCEMENT_FRAGMENTATION_DESIGN.md`):
//! the SDK surfaces a discovered set's `complete` flag
//! ([`Mesh::capabilities_of`], [`Mesh::find_capabilities`]) and the typed
//! announce refusal ([`SdkError::AnnounceRefused`]).
//!
//! The partly known peer is a core `MeshNode` driven by hand: it sends the
//! signed parts of one era of its own set, all but the last, so the
//! receiving `Mesh` holds its `node` entry (the eligibility floor is met)
//! and cannot complete it — the origin keeps no parts to answer a `Want`
//! with. Then it sends the last one.

#![cfg(feature = "net")]

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use net::adapter::net::behavior::broadcast::SUBPROTOCOL_CAPABILITY_PART;
use net::adapter::net::behavior::capability_entry::era_parts;
use net::adapter::net::{EntityKeypair, MeshNode, MeshNodeConfig};
use net_sdk::capabilities::predicate::{EvalContext, Predicate, Truth};
use net_sdk::capabilities::{
    parse_announce_refused_wire, AnnounceRefusal, CapabilityAnnouncement, CapabilityFilter,
    CapabilitySet, Tag,
};
use net_sdk::error::SdkError;
use net_sdk::mesh::MeshBuilder;

const PSK: [u8; 32] = [0x42u8; 32];

fn unix_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

async fn wait_until(deadline: Duration, mut cond: impl FnMut() -> bool) -> bool {
    let until = Instant::now() + deadline;
    while Instant::now() < until {
        if cond() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    cond()
}

#[tokio::test]
async fn a_partly_received_peer_is_discovered_incomplete_until_its_era_is_whole() {
    let receiver = MeshBuilder::new("127.0.0.1:0", &PSK)
        .unwrap()
        .build()
        .await
        .unwrap();
    let origin_kp = EntityKeypair::generate();
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let origin = Arc::new(
        MeshNode::new(
            origin_kp.clone(),
            MeshNodeConfig::new(addr, PSK)
                .with_heartbeat_interval(Duration::from_millis(200))
                .with_capability_parts(false),
        )
        .await
        .unwrap(),
    );
    let (origin_id, receiver_id) = (origin.node_id(), receiver.inner().node_id());
    let receiver_addr = receiver.inner().local_addr();
    let receiver_pub = *receiver.inner().public_key();
    let (accepted, connected) = tokio::join!(
        receiver.inner().accept(origin_id),
        origin.connect(receiver_addr, &receiver_pub, receiver_id),
    );
    accepted.expect("accept");
    connected.expect("connect");
    receiver.start().expect("receiver start");
    origin.start();

    // The node entry, then three one-part metadata entries.
    let mut caps = CapabilitySet::new().add_tag("hardware.gpu");
    for i in 0..3 {
        caps = caps.with_metadata(format!("key{i}"), "v".repeat(980));
    }
    let ann = CapabilityAnnouncement::new(origin_id, origin_kp.entity_id().clone(), 1, caps);
    let expiry = (unix_ms() / 1_000 + 300) as u32;
    let parts = era_parts(&ann, unix_ms(), expiry, &|m| origin_kp.sign(m).to_bytes())
        .expect("one era of parts");
    assert_eq!(parts.len(), 4, "the node entry and three metadata entries");
    let (held_back, sent) = parts.split_last().unwrap();
    for part in sent {
        origin
            .send_subprotocol_to_node(receiver_id, SUBPROTOCOL_CAPABILITY_PART, part)
            .await
            .expect("send part");
    }

    assert!(
        wait_until(Duration::from_secs(10), || receiver
            .capabilities_of(origin_id)
            .is_some_and(|s| s.capabilities.metadata.len() == 2))
        .await,
        "the receiver never discovered the origin's first three parts"
    );
    let snap = receiver.capabilities_of(origin_id).expect("discovered");
    assert!(!snap.complete, "one part is missing: {snap:?}");
    assert!(snap.tag_strings().contains(&"hardware.gpu".to_owned()));
    let found = receiver.find_capabilities(&CapabilityFilter::default());
    let listed = found
        .iter()
        .find(|s| s.node_id == origin_id)
        .expect("a query result for the origin");
    assert!(!listed.complete, "the query result carries the flag too");

    // What the flag is for: a negated predicate about the missing entry
    // is Unknown, a positive one about a landed entry True.
    let tags: Vec<Tag> = snap.capabilities.tags.iter().cloned().collect();
    let ctx = EvalContext::new(&tags, &snap.capabilities.metadata);
    let absent_key2 = Predicate::not(Predicate::MetadataExists { key: "key2".into() });
    assert_eq!(
        absent_key2.evaluate_partial(&ctx, snap.complete),
        Truth::Unknown
    );

    // The last part arrives; the era is whole.
    origin
        .send_subprotocol_to_node(receiver_id, SUBPROTOCOL_CAPABILITY_PART, held_back)
        .await
        .expect("send the last part");
    assert!(
        wait_until(Duration::from_secs(10), || receiver
            .capabilities_of(origin_id)
            .is_some_and(|s| s.complete && s.capabilities.metadata.len() == 3))
        .await,
        "the receiver never completed the origin: {:?}",
        receiver.capabilities_of(origin_id)
    );
    assert!(receiver
        .find_capabilities(&CapabilityFilter::default())
        .iter()
        .any(|s| s.node_id == origin_id && s.complete));

    // The receiver's own set, announced whole, is complete; a node it has
    // never heard of has no snapshot.
    receiver
        .announce_capabilities(CapabilitySet::new().add_tag("role-a"))
        .await
        .unwrap();
    assert!(receiver
        .capabilities_of(receiver_id)
        .is_some_and(|s| s.complete));
    assert!(receiver.capabilities_of(origin_id ^ 0xDEAD).is_none());
}

/// An announce over a budget is the typed `SdkError::AnnounceRefused`,
/// classified by kind, with the `announce_refused:<kind>: …` wire form the
/// bindings surface — not an `Adapter` string.
#[tokio::test]
async fn an_announce_over_a_budget_is_the_typed_refusal() {
    // Parts pinned OFF: this witness checks the one-packet refusal, which
    // only a node with parts off makes (they are on by default since the
    // transition release).
    let mesh = MeshBuilder::new("127.0.0.1:0", &PSK)
        .unwrap()
        .capability_parts(false)
        .build()
        .await
        .unwrap();
    let mut too_many = CapabilitySet::new();
    for i in 0..=8_192 {
        too_many = too_many.add_tag(format!("t{i}"));
    }
    let err = mesh
        .announce_capabilities(too_many)
        .await
        .expect_err("over the tag cap");
    let refusal = err.announce_refusal().expect("typed").clone();
    assert!(
        matches!(refusal, AnnounceRefusal::TooManyTags { .. }),
        "{refusal:?}"
    );
    assert!(matches!(err, SdkError::AnnounceRefused(_)));
    assert_eq!(err.to_string(), refusal.to_wire());
    assert_eq!(
        parse_announce_refused_wire(&err.to_string()),
        Some("too_many_tags")
    );

    // Parts off: one packet is the bound.
    let wide = CapabilitySet::new().with_metadata("blob", "x".repeat(9_000));
    let err = mesh
        .announce_capabilities(wide.clone())
        .await
        .expect_err("over one packet");
    assert_eq!(
        err.announce_refusal().map(AnnounceRefusal::kind),
        Some("over_one_packet")
    );

    // With parts on the same set is announced.
    let parts = MeshBuilder::new("127.0.0.1:0", &PSK)
        .unwrap()
        .capability_parts(true)
        .build()
        .await
        .unwrap();
    parts.announce_capabilities(wide).await.expect("parts on");
}
