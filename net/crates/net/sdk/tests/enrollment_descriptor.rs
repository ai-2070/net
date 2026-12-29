// SPDX-License-Identifier: MIT OR Apache-2.0
//! The signed descriptor of an open mesh: codec, pinned root, expiry and
//! rollback. Offline: no node is started.
#![cfg(feature = "net")]

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use net::adapter::net::behavior::org::OrgId;
use net::adapter::net::traversal::blind_relay::registration_id;
use net_sdk::bootstrap_credential::Psk;
use net_sdk::enrollment::descriptor::{
    DescriptorError, DescriptorSpec, HubContact, MeshDescriptor, DESCRIPTOR_PREFIX, MAX_HUBS,
};
use net_sdk::enrollment::invite::EnrollmentEndpoint;
use net_sdk::identity::Identity;

const NOW: u64 = 1_800_000_000;

fn at(endpoint: &str) -> Option<EnrollmentEndpoint> {
    Some(EnrollmentEndpoint::parse(endpoint).unwrap())
}

fn hub(seed: u8) -> HubContact {
    HubContact {
        entity: Identity::from_seed([seed; 32]).entity_id().clone(),
        noise_pubkey: [seed; 32],
        endpoint: at("hub.example.net:7777"),
        relay: None,
    }
}

fn spec(serial: u64) -> DescriptorSpec {
    DescriptorSpec {
        name: "public".into(),
        psk: Psk::new([7; 32]),
        hubs: vec![hub(1), hub(2)],
        hub_org: Some(OrgId([9; 32])),
        serial,
        not_after: NOW + 1_000,
    }
}

fn signed(root: &Identity, serial: u64) -> MeshDescriptor {
    MeshDescriptor::sign(root, spec(serial)).unwrap()
}

/// The descriptor's bytes with one of them changed, as text again.
fn tampered(text: &str, at: usize) -> String {
    let mut bytes = URL_SAFE_NO_PAD
        .decode(text.strip_prefix(DESCRIPTOR_PREFIX).unwrap())
        .unwrap();
    bytes[at] ^= 1;
    format!("{DESCRIPTOR_PREFIX}{}", URL_SAFE_NO_PAD.encode(bytes))
}

#[test]
fn a_descriptor_round_trips_every_field() {
    let root = Identity::generate();
    let mut relayed = hub(3);
    relayed.endpoint = None;
    relayed.relay = at("relay.example.net:3478");
    let mut spec = spec(4);
    spec.hubs.push(relayed.clone());
    let made = MeshDescriptor::sign(&root, spec).unwrap();

    let read = MeshDescriptor::open(&format!(" {}\n", made.encode()), root.entity_id(), NOW);
    let read = read.unwrap();
    assert_eq!(read, made);
    assert_eq!(read.name(), "public");
    assert_eq!(read.psk(), &Psk::new([7; 32]));
    assert_eq!(read.hubs(), [hub(1), hub(2), relayed.clone()]);
    assert_eq!(read.hub_org(), Some(OrgId([9; 32])));
    assert_eq!((read.serial(), read.not_after()), (4, NOW + 1_000));
    // A hub registers with its relay under an id that follows its identity.
    let locator = read.hubs()[2].relay_locator().unwrap();
    assert_eq!(locator.registration, registration_id(&relayed.entity));
}

#[test]
fn any_changed_byte_is_refused() {
    let root = Identity::generate();
    let text = signed(&root, 1).encode();
    let len = URL_SAFE_NO_PAD
        .decode(text.strip_prefix(DESCRIPTOR_PREFIX).unwrap())
        .unwrap()
        .len();
    for at in 0..len {
        assert!(
            MeshDescriptor::open(&tampered(&text, at), root.entity_id(), NOW).is_err(),
            "byte {at}"
        );
    }
    // In the last byte only the signature can tell.
    let refused = MeshDescriptor::inspect(&tampered(&text, len - 1));
    assert_eq!(refused, Err(DescriptorError::BadSignature));
}

#[test]
fn another_root_is_refused_although_its_signature_is_good() {
    let (ours, theirs) = (Identity::generate(), Identity::generate());
    let text = signed(&theirs, 1).encode();
    MeshDescriptor::inspect(&text).expect("intact");
    let refused = MeshDescriptor::open(&text, ours.entity_id(), NOW);
    assert!(
        matches!(refused, Err(DescriptorError::WrongRoot { .. })),
        "{refused:?}"
    );
}

#[test]
fn an_expired_descriptor_is_refused() {
    let root = Identity::generate();
    let text = signed(&root, 1).encode();
    let end = NOW + 1_000;
    MeshDescriptor::open(&text, root.entity_id(), end - 1).expect("last second");
    assert_eq!(
        MeshDescriptor::open(&text, root.entity_id(), end),
        Err(DescriptorError::Expired { not_after: end })
    );
}

#[test]
fn an_older_or_rewritten_descriptor_cannot_replace_the_one_held() {
    let root = Identity::generate();
    let held = signed(&root, 5);
    held.check_succeeds(&held).expect("the same one");
    signed(&root, 6).check_succeeds(&held).expect("a newer one");
    assert_eq!(
        signed(&root, 4).check_succeeds(&held),
        Err(DescriptorError::Rollback {
            presented: 4,
            held: 5
        })
    );

    let mut other = spec(5);
    other.psk = Psk::new([8; 32]);
    let rewritten = MeshDescriptor::sign(&root, other).unwrap();
    assert_eq!(
        rewritten.check_succeeds(&held),
        Err(DescriptorError::SerialReused(5))
    );

    let mut renamed = spec(6);
    renamed.name = "elsewhere".into();
    let renamed = MeshDescriptor::sign(&root, renamed).unwrap();
    assert_eq!(renamed.check_succeeds(&held), Err(DescriptorError::Name));
    let foreign = signed(&Identity::generate(), 6).check_succeeds(&held);
    assert!(matches!(foreign, Err(DescriptorError::WrongRoot { .. })));
}

#[test]
fn unusable_descriptors_are_not_signed() {
    let root = Identity::generate();
    let refused = |change: fn(&mut DescriptorSpec)| {
        let mut spec = spec(1);
        change(&mut spec);
        MeshDescriptor::sign(&root, spec).expect_err("refused")
    };
    assert_eq!(refused(|s| s.name = "a b".into()), DescriptorError::Name);
    let hubs = |e| matches!(e, DescriptorError::Hubs(_));
    assert!(hubs(refused(|s| s.hubs.clear())));
    assert!(hubs(refused(|s| s.hubs.push(hub(1)))));
    assert!(hubs(refused(|s| s.hubs[0].endpoint = None)));
    assert!(hubs(refused(|s| {
        s.hubs = (0..=MAX_HUBS as u8).map(hub).collect();
    })));
}

/// A private join token and a descriptor are never taken for each other.
#[test]
fn a_join_token_is_not_a_descriptor() {
    let text = signed(&Identity::generate(), 1).encode();
    let as_token = text.replace(DESCRIPTOR_PREFIX, "netmesh-join_");
    assert!(MeshDescriptor::inspect(&as_token).is_err());
    assert!(net_sdk::enrollment::invite::MembershipInvite::decode(&as_token).is_err());
}
