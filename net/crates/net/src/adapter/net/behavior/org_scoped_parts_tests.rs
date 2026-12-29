//! Unit witnesses of slice 11's pure pieces: the part-to-envelope binding,
//! the repair-answer frame and the sealed repair message.

use super::*;
use crate::adapter::net::behavior::org::{current_timestamp, OrgKeypair, OrgRevocationBundle};
use net_wire::cap_part::{encode_refresh_part, PartHeader, SCOPE_PUBLIC};

fn refresh_part(signer: &EntityKeypair, entity: &EntityId, scope: u16) -> Vec<u8> {
    let header = PartHeader {
        hop_count: 0,
        entity_id: entity.0,
        scope,
        era: 1_800_000_000_000,
        revision: 0,
        part_number: 0,
        part_count: 1,
        expiry: 2_000_000_000,
    };
    encode_refresh_part(&header)
        .expect("refresh")
        .sign_with(|m| signer.sign(m).to_bytes())
}

/// A decrypted part is taken from its envelope only if it is a part of the
/// envelope provider's OWNER stream, signed by that provider. Each splice is
/// refused by its own check: a public part sealed into an envelope (scope),
/// another member's part re-wrapped (key), a part whose header names the
/// provider but whose signature is someone else's (signature).
#[test]
fn a_decrypted_part_must_be_its_providers_owner_stream_part() {
    let p = EntityKeypair::generate();
    let q = EntityKeypair::generate();
    let good = refresh_part(&p, p.entity_id(), SCOPE_ORG_OWNER);
    let part = check_org_part(p.entity_id(), &good).expect("P's own owner part");
    assert_eq!(part.header.scope, SCOPE_ORG_OWNER);

    let public = refresh_part(&p, p.entity_id(), SCOPE_PUBLIC);
    assert_eq!(
        check_org_part(p.entity_id(), &public).unwrap_err(),
        OrgPartRefusal::WrongScope,
        "a public part sealed into an envelope is not an owner part"
    );
    let others = refresh_part(&q, q.entity_id(), SCOPE_ORG_OWNER);
    assert_eq!(
        check_org_part(p.entity_id(), &others).unwrap_err(),
        OrgPartRefusal::WrongProvider,
        "another member's part re-wrapped by P is refused"
    );
    let forged = refresh_part(&q, p.entity_id(), SCOPE_ORG_OWNER);
    assert_eq!(
        check_org_part(p.entity_id(), &forged).unwrap_err(),
        OrgPartRefusal::BadSignature,
        "a part naming P but signed by Q is refused"
    );
    let mut relabelled = good.clone();
    // The scope is in the signed bytes: relabelling it breaks the signature
    // (offset 35, §2 of the design; the check above refuses scope first, so
    // relabel to the owner scope from public instead).
    let mut public_to_owner = public.clone();
    public_to_owner[35..37].copy_from_slice(&SCOPE_ORG_OWNER.to_le_bytes());
    assert_eq!(
        check_org_part(p.entity_id(), &public_to_owner).unwrap_err(),
        OrgPartRefusal::BadSignature,
        "a public part relabelled as an owner part fails its signature"
    );
    relabelled.truncate(10);
    assert_eq!(
        check_org_part(p.entity_id(), &relabelled).unwrap_err(),
        OrgPartRefusal::Undecodable
    );
}

#[test]
fn the_repair_answer_frame_round_trips_and_refuses_other_versions() {
    let frame = encode_repair_answer_frame(b"envelope");
    assert_eq!(frame[0], REPAIR_ANSWER_FRAME_VERSION);
    assert_eq!(decode_repair_answer_frame(&frame), Some(&b"envelope"[..]));
    let mut relay = frame.clone();
    relay[0] = 1;
    assert_eq!(decode_repair_answer_frame(&relay), None);
    assert_eq!(
        decode_repair_answer_frame(&[REPAIR_ANSWER_FRAME_VERSION]),
        None
    );
}

struct Member {
    kp: EntityKeypair,
    cert: OrgMembershipCert,
}

fn member(org: &OrgKeypair, generation: u32) -> Member {
    let kp = EntityKeypair::generate();
    let cert =
        OrgMembershipCert::try_issue(org, kp.entity_id().clone(), generation, 3_600).expect("cert");
    Member { kp, cert }
}

/// A sealed repair opens only for a current member of the server's org
/// asking DIRECTLY and recently: every refusal is its own check, and each
/// is silent (the caller sends nothing), so a refusal reads to the asker as
/// a peer that holds nothing.
#[test]
fn a_sealed_repair_opens_only_for_a_current_member_asking_directly() {
    let org = OrgKeypair::generate();
    let other_org = OrgKeypair::generate();
    let key = [0x42u8; 32];
    let wrong_key = [0x43u8; 32];
    let now = current_timestamp();
    let floors = OrgRevocationState::empty();
    let asker = member(&org, 3);
    let message = b"want-bytes";
    let sealed = seal_org_repair(&asker.kp, &asker.cert, &key, now, message).expect("seal");
    let from = asker.kp.node_id();

    // The happy path.
    let parsed = SealedOrgRepair::parse(&sealed).expect("parse");
    parsed
        .check_binding(from, now, 0)
        .expect("direct and fresh");
    let opened = parsed
        .open(&key, &org.org_id(), &floors, now, 0)
        .expect("a current member opens");
    assert_eq!(&opened.asker, asker.kp.entity_id());
    assert_eq!(opened.message, message);

    // The certificate rides inside the ciphertext, not in clear.
    let cert_bytes = asker.cert.to_bytes();
    assert!(
        !sealed
            .windows(cert_bytes.len())
            .any(|w| w == cert_bytes.as_slice()),
        "a non-member does not learn that the asker is a member"
    );

    // Relayed: delivered by someone else.
    assert_eq!(
        parsed.check_binding(from ^ 1, now, 0).unwrap_err(),
        OrgRepairRefusal::NotSessionPeer
    );
    // Stale, either direction.
    assert_eq!(
        parsed
            .check_binding(from, now + ORG_REPAIR_MAX_SKEW_SECS + 1, 0)
            .unwrap_err(),
        OrgRepairRefusal::Stale
    );
    assert_eq!(
        parsed
            .check_binding(from, now - ORG_REPAIR_MAX_SKEW_SECS - 1, 0)
            .unwrap_err(),
        OrgRepairRefusal::Stale
    );
    // Clocks as far apart as the node's authority allows for: repair works
    // wherever admission does, and no further.
    for off in [now - 300, now + 300] {
        assert_eq!(parsed.check_binding(from, off, 300), Ok(()));
    }
    for off in [now - 301, now + 301] {
        assert_eq!(
            parsed.check_binding(from, off, 300),
            Err(OrgRepairRefusal::Stale)
        );
    }
    // A non-member: another audience key.
    assert_eq!(
        parsed
            .open(&wrong_key, &org.org_id(), &floors, now, 0)
            .unwrap_err(),
        OrgRepairRefusal::NotAudience
    );
    // Tampered anywhere under the signature.
    let mut tampered = sealed.clone();
    let mid = tampered.len() / 2;
    tampered[mid] ^= 1;
    assert_eq!(
        SealedOrgRepair::parse(&tampered)
            .expect("parse")
            .open(&key, &org.org_id(), &floors, now, 0)
            .unwrap_err(),
        OrgRepairRefusal::BadSignature
    );
    // A member of another org holding (somehow) this audience's key.
    let foreign = member(&other_org, 1);
    let sealed_foreign =
        seal_org_repair(&foreign.kp, &foreign.cert, &key, now, message).expect("seal");
    assert_eq!(
        SealedOrgRepair::parse(&sealed_foreign)
            .expect("parse")
            .open(&key, &org.org_id(), &floors, now, 0)
            .unwrap_err(),
        OrgRepairRefusal::CertMismatch
    );
    // Someone else's certificate sealed under the asker's key.
    let impostor = EntityKeypair::generate();
    let sealed_impostor =
        seal_org_repair(&impostor, &asker.cert, &key, now, message).expect("seal");
    assert_eq!(
        SealedOrgRepair::parse(&sealed_impostor)
            .expect("parse")
            .open(&key, &org.org_id(), &floors, now, 0)
            .unwrap_err(),
        OrgRepairRefusal::CertMismatch
    );
    // An expired certificate.
    assert_eq!(
        parsed
            .open(&key, &org.org_id(), &floors, now + 7_200, 0)
            .unwrap_err(),
        OrgRepairRefusal::CertInvalid
    );
    // A floored (revoked) member.
    let mut floor_map = std::collections::BTreeMap::new();
    floor_map.insert(asker.kp.entity_id().clone(), 4u32);
    let bundle = OrgRevocationBundle::try_issue(&org, &floor_map).expect("bundle");
    let mut floored = OrgRevocationState::empty();
    floored.merge_bundle(&bundle);
    assert_eq!(
        parsed
            .open(&key, &org.org_id(), &floored, now, 0)
            .unwrap_err(),
        OrgRepairRefusal::CertRevoked
    );
    // Structure.
    assert_eq!(
        SealedOrgRepair::parse(&sealed[..sealed.len() - 1]).unwrap_err(),
        OrgRepairRefusal::Malformed
    );
    assert!(is_sealed_org_repair(&sealed));
    assert!(!is_sealed_org_repair(&[0x01]));
}
