//! Org-scoped capability announcements on parts — slice 11 of
//! `docs/internal/plans/CAPABILITY_ANNOUNCEMENT_FRAGMENTATION_DESIGN.md`,
//! over real loopback UDP.
//!
//! A provider P serves owner-scoped services; its owner set travels as signed
//! parts of the owner stream, each sealed in a version-2 `0x0C04` envelope. A
//! consumer C shares P's org and owner audience; a relay R has no authority
//! at all. The witnesses carry the slice's security and delivery properties:
//!
//! - a non-member relay forwards every envelope and learns nothing;
//! - a non-member cannot obtain an org part by `Want`, cleartext or sealed;
//! - a spliced, relabelled or replayed org part is refused;
//! - an owner set larger than one 6,144-byte envelope lands complete;
//! - one lost part costs one sealed `Want`;
//! - a set goes out as parts only, and with the older form of an older node it
//!   never counts twice;
//! - a revocation floor retracts the provider at once;
//! - past the part TTL (decision 1A), a member attaching to the provider, or
//!   to a member relay, still gets the whole set: the provider re-seals the
//!   parts its keep-alives renew, and a member's cache fetches renewed copies
//!   instead of serving expired ones.
//!
//! Pinned by name in `.github/workflows/ci.yml` and given `retries = 0` in
//! `.config/nextest.toml`: these assert exact counts and refusals, which a
//! retry could only turn from a defect into green.
#![cfg(all(feature = "cortex", feature = "fixtures"))]

use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use net::adapter::net::behavior::broadcast::{
    SUBPROTOCOL_CAPABILITY_REPAIR, SUBPROTOCOL_SCOPED_CAPABILITY_ANN,
};
use net::adapter::net::behavior::capability::CapabilitySet;
use net::adapter::net::behavior::org::{OrgKeypair, OrgMembershipCert, OrgRevocationBundle};
use net::adapter::net::behavior::org_authority::{NodeAuthority, OwnerAudienceCredential};
use net::adapter::net::behavior::org_grant::CapabilityAuthorityId;
use net::adapter::net::behavior::org_revocation::OrgRevocationStore;
use net::adapter::net::behavior::org_scoped_ann::{
    ScopedCapabilityAnnouncement, ORG_PART_PADDED_BYTES, SCOPED_ANN_WIRE_VERSION,
};
use net::adapter::net::behavior::org_scoped_parts::seal_org_repair;
use net::adapter::net::behavior::org_scoped_relay::ScopedCapabilityRelayFrame;
use net::adapter::net::behavior::sensing::Incarnation;
use net::adapter::net::cortex::{
    RpcContext, RpcHandler, RpcHandlerError, RpcResponsePayload, RpcStatus,
};
use net::adapter::net::{EntityKeypair, MeshNode, MeshNodeConfig, SocketBufferConfig};
use net::adapter::Adapter;
use net_wire::cap_part::{
    encode_records_part, EntryKind, EntryRecord, PartHeader, PartRange, RepairMessage, RevisionId,
    Want, SCOPE_ORG_OWNER, SCOPE_PUBLIC,
};

const PSK: [u8; 32] = [0x42u8; 32];
const TEST_BUFFER_SIZE: usize = 256 * 1024;

fn test_config() -> MeshNodeConfig {
    let addr = "127.0.0.1:0".parse().expect("addr");
    let mut cfg = MeshNodeConfig::new(addr, PSK)
        // Not every node here is a member of one organization; who may connect
        // is `session_membership.rs`'s subject.
        .with_session_membership(net::adapter::net::SessionMembership::Anyone)
        .with_heartbeat_interval(Duration::from_millis(200))
        .with_session_timeout(Duration::from_secs(5))
        .with_handshake(4, Duration::from_secs(4))
        .with_capability_gc_interval(Duration::from_millis(250));
    cfg.socket_buffers = SocketBufferConfig {
        send_buffer_size: TEST_BUFFER_SIZE,
        recv_buffer_size: TEST_BUFFER_SIZE,
    };
    // A short coalescing window, so a re-announce inside a test loop ships.
    cfg.min_announce_interval = Duration::from_millis(50);
    cfg
}

async fn node(seed: u8) -> Arc<MeshNode> {
    Arc::new(
        MeshNode::new(EntityKeypair::from_bytes([seed; 32]), test_config())
            .await
            .expect("MeshNode::new"),
    )
}

/// A direct session `initiator → responder`, neither node started.
async fn connect_no_start(initiator: &Arc<MeshNode>, responder: &Arc<MeshNode>) {
    let r_id = responder.node_id();
    let r_pub = *responder.public_key();
    let r_addr = responder.local_addr();
    let i_id = initiator.node_id();
    let responder_c = responder.clone();
    let accept = tokio::spawn(async move { responder_c.accept(i_id).await });
    initiator
        .connect(r_addr, &r_pub, r_id)
        .await
        .expect("connect failed");
    accept
        .await
        .expect("accept task panicked")
        .expect("accept failed");
}

async fn wait_until<F: Fn() -> bool>(limit: Duration, cond: F) -> bool {
    let start = Instant::now();
    while start.elapsed() < limit {
        if cond() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    cond()
}

struct TrivialHandler;

#[async_trait::async_trait]
impl RpcHandler for TrivialHandler {
    async fn call(&self, _ctx: RpcContext) -> Result<RpcResponsePayload, RpcHandlerError> {
        Ok(RpcResponsePayload {
            status: RpcStatus::Ok,
            headers: vec![],
            body: Bytes::from_static(b"ok"),
        })
    }
}

fn now_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_secs()
}

fn service(i: usize) -> String {
    format!("org.private.service-number-{i:04}")
}

fn cap(service: &str) -> CapabilityAuthorityId {
    CapabilityAuthorityId::for_tag(&format!("nrpc:{service}"))
}

/// One org: its key, its owner audience, and a scratch directory.
struct Org {
    keys: OrgKeypair,
    audience: [u8; OwnerAudienceCredential::ENCODED_SIZE],
    base: std::path::PathBuf,
}

impl Org {
    fn new(seed: u8, tag: &str) -> Self {
        let keys = OrgKeypair::from_bytes([seed; 32]);
        let audience = OwnerAudienceCredential::generate(keys.org_id()).encode_config();
        let base = std::env::temp_dir().join(format!("net-s11-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base);
        Self {
            keys,
            audience,
            base,
        }
    }

    fn credential(&self) -> OwnerAudienceCredential {
        OwnerAudienceCredential::decode_config(&self.audience).expect("audience")
    }

    fn cert(&self, node: &MeshNode, generation: u32) -> OrgMembershipCert {
        OrgMembershipCert::try_issue(&self.keys, node.entity_id().clone(), generation, 3_600)
            .expect("cert")
    }

    /// Adopt `node` into this org with the shared owner audience, and return
    /// its revocation store (to raise floors on later).
    fn adopt(&self, node: &MeshNode, name: &str) -> Arc<OrgRevocationStore> {
        let mut authority = NodeAuthority::adopt(
            &self.base.join(name),
            self.cert(node, 1),
            node.entity_id(),
            0,
            None,
        )
        .expect("adopt");
        authority.audience = self.credential();
        let revocation = authority.revocation.clone();
        node.install_node_authority(Arc::new(authority))
            .expect("install authority");
        revocation
    }
}

/// P serves `n` owner-scoped services under `org`, with owner-cert emission on.
fn serve_owner_set(p: &Arc<MeshNode>, n: usize) -> Vec<net::adapter::net::mesh_rpc::ServeHandle> {
    p.set_owner_cert_emission(true).expect("emission");
    (0..n)
        .map(|i| {
            p.serve_rpc_owner_scoped(&service(i), Arc::new(TrivialHandler), Arc::new(|_| true))
                .expect("owner-scoped serve")
        })
        .collect()
}

/// Re-announce P until `done` holds (a coalesced or lost send is retried).
async fn announce_until<F: Fn() -> bool>(p: &MeshNode, limit: Duration, done: F) -> bool {
    let start = Instant::now();
    while start.elapsed() < limit {
        if done() {
            return true;
        }
        p.announce_capabilities(CapabilitySet::new()).await.ok();
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    done()
}

fn resolves(c: &MeshNode, p: &MeshNode, service: &str) -> bool {
    c.owner_private_capability_providers(&cap(service))
        .iter()
        .any(|row| &row.provider == p.entity_id())
}

/// An owner set about twice what one 6,144-byte envelope carries reaches a
/// member two hops away, through a relay with no authority, and every
/// service is discoverable (gap 3 was a silent drop).
#[tokio::test]
async fn an_org_set_over_one_envelope_lands_complete_at_a_member() {
    const N: usize = 300;
    let org = Org::new(0xA1, "over");
    let p = node(0xB1).await;
    let r = node(0xB2).await;
    let c = node(0xB3).await;
    org.adopt(&p, "p");
    org.adopt(&c, "c");
    let _serves = serve_owner_set(&p, N);
    connect_no_start(&p, &r).await;
    connect_no_start(&r, &c).await;
    p.start();
    r.start();
    c.start();

    let landed = announce_until(&p, Duration::from_secs(30), || {
        c.org_capability_entry_count(p.node_id()) == N
            && (0..N).step_by(37).all(|i| resolves(&c, &p, &service(i)))
            && resolves(&c, &p, &service(N - 1))
    })
    .await;
    assert!(
        landed,
        "all {N} owner-scoped services reach C; C holds {}",
        c.org_capability_entry_count(p.node_id())
    );
    for i in 0..N {
        assert!(resolves(&c, &p, &service(i)), "service {i} is discoverable");
    }
    let ps = p.capability_part_stats();
    assert!(ps.org_parts_signed > 1 && ps.org_envelopes_sent > 1);
    let cs = c.capability_part_stats();
    assert!(cs.org_records_published > 0);
}

/// A relay with no authority forwards every parts envelope (its relay gate
/// admitted them, and C — reachable only through it — completes), opens
/// none, and holds nothing of P's org stream: no entry, no cached envelope,
/// no record, and no service name in anything it learned of P.
#[tokio::test]
async fn a_non_member_relay_forwards_but_never_learns_entries() {
    const N: usize = 200;
    let org = Org::new(0xA2, "relay");
    let p = node(0xC1).await;
    let r = node(0xC2).await;
    let c = node(0xC3).await;
    org.adopt(&p, "p");
    org.adopt(&c, "c");
    let _serves = serve_owner_set(&p, N);
    connect_no_start(&p, &r).await;
    connect_no_start(&r, &c).await;
    p.start();
    r.start();
    c.start();

    assert!(
        announce_until(&p, Duration::from_secs(30), || {
            c.org_capability_entry_count(p.node_id()) == N
        })
        .await,
        "C completes through R"
    );
    let rs = r.capability_part_stats();
    assert!(
        rs.org_envelopes_received > 0,
        "R saw the parts envelopes it forwarded"
    );
    assert!(
        r.scoped_relay_gate_len_for_test() > 1,
        "R admitted them through its relay gate"
    );
    assert_eq!(rs.org_parts_accepted, 0, "R opened nothing");
    assert_eq!(r.org_capability_entry_count(p.node_id()), 0);
    assert!(
        !r.holds_org_capability_stream_for_test(p.node_id()),
        "R holds no org stream, view or cached envelope of P"
    );
    assert!(r.scoped_owner_providers_for_test(now_secs()).is_empty());
    if let Some(snapshot) = r.capability_snapshot(p.node_id()) {
        for tag in snapshot.tag_strings() {
            assert!(
                !tag.contains("org.private"),
                "no owner-scoped name reaches R's public view: {tag}"
            );
        }
    }
}

/// A non-member session peer N of a member C — which holds P's whole org
/// stream and its envelopes — asks C and P for an org part: with a cleartext
/// `Want` naming the org scope and the real era, and with sealed `Want`s
/// under a foreign key and a foreign org's certificate. It gets nothing at
/// all: no part, no envelope in a repair answer, no `NotHeld`.
#[tokio::test]
async fn a_non_member_cannot_obtain_an_org_part_by_want() {
    const N: usize = 60;
    let org = Org::new(0xA3, "want");
    let foreign = OrgKeypair::from_bytes([0xA4; 32]);
    let p = node(0xD1).await;
    let c = node(0xD2).await;
    let n = node(0xD3).await;
    org.adopt(&p, "p");
    org.adopt(&c, "c");
    let _serves = serve_owner_set(&p, N);
    connect_no_start(&p, &c).await;
    connect_no_start(&n, &c).await;
    connect_no_start(&n, &p).await;
    p.start();
    c.start();
    n.start();
    assert!(
        announce_until(&p, Duration::from_secs(30), || {
            c.org_capability_entry_count(p.node_id()) == N
        })
        .await,
        "C holds P's org stream"
    );
    let era = c
        .org_capability_stream_era_for_test(p.node_id())
        .expect("C knows P's org era");
    let want = Want::new(
        RevisionId {
            origin: p.node_id(),
            scope: SCOPE_ORG_OWNER,
            era,
            revision: 0,
        },
        vec![PartRange::new(0, 63)],
    )
    .expect("want");
    let want_bytes = RepairMessage::Want(want).encode().expect("encode");
    let n_kp = EntityKeypair::from_bytes([0xD3; 32]);
    let foreign_cert =
        OrgMembershipCert::try_issue(&foreign, n.entity_id().clone(), 1, 3_600).expect("cert");
    let wrong_key =
        seal_org_repair(&n_kp, &foreign_cert, &[0x99; 32], now_secs(), &want_bytes).expect("seal");
    // The real audience key, but a certificate of another org.
    let right_key_foreign_cert = seal_org_repair(
        &n_kp,
        &foreign_cert,
        org.credential().discovery_key(),
        now_secs(),
        &want_bytes,
    )
    .expect("seal");

    let before = n.capability_part_stats();
    let c_before = c.capability_part_stats();
    let p_before = p.capability_part_stats();
    for target in [c.node_id(), p.node_id()] {
        for message in [&want_bytes, &wrong_key, &right_key_foreign_cert] {
            n.send_subprotocol_to_node(target, SUBPROTOCOL_CAPABILITY_REPAIR, message)
                .await
                .expect("send");
        }
    }
    // Long enough for any answer to arrive.
    tokio::time::sleep(Duration::from_secs(2)).await;
    let after = n.capability_part_stats();
    // N receives public parts (P's and C's keep-alives) like any peer; what
    // it must never receive is a part of the org scope, bare or otherwise.
    assert_eq!(
        after.parts_out_of_bounds, before.parts_out_of_bounds,
        "no bare org-scope part reaches N"
    );
    assert_eq!(
        after.not_held_received, before.not_held_received,
        "no NotHeld"
    );
    assert_eq!(
        after.org_repair_answers_received, before.org_repair_answers_received,
        "no repair answer reaches N"
    );
    assert_eq!(after.org_not_held_received, before.org_not_held_received);
    assert_eq!(n.org_capability_entry_count(p.node_id()), 0);
    let c_after = c.capability_part_stats();
    let p_after = p.capability_part_stats();
    assert_eq!(
        c_after.not_held_sent, c_before.not_held_sent,
        "the cleartext Want for an org scope is not even NotHeld-answered"
    );
    assert_eq!(c_after.org_parts_served, c_before.org_parts_served);
    assert_eq!(p_after.org_parts_served, p_before.org_parts_served);
    assert!(
        c_after.org_wants_refused >= c_before.org_wants_refused + 2
            && p_after.org_wants_refused >= p_before.org_wants_refused + 2,
        "both sealed Wants are refused at C and at P"
    );
}

/// Envelopes a member M of the org crafts and sends C directly (hop 0, M as
/// the provider): every one passes the outer checks a relay makes, and each
/// is refused by the part's binding, the version byte's signature or the era
/// rule — nothing it carries is stored.
#[tokio::test]
async fn a_spliced_or_replayed_org_part_is_refused() {
    let org = Org::new(0xA5, "splice");
    let p_kp = EntityKeypair::from_bytes([0xE1; 32]);
    let c = node(0xE2).await;
    let m = node(0xE3).await;
    let m_kp = EntityKeypair::from_bytes([0xE3; 32]);
    org.adopt(&c, "c");
    connect_no_start(&m, &c).await;
    m.start();
    c.start();
    let m_cert = org.cert(&m, 1);
    let credential = org.credential();
    let mut generation = 1u64;
    let mut envelope = |part: &[u8], version_override: Option<u8>| -> Vec<u8> {
        generation += 1;
        let env = ScopedCapabilityAnnouncement::build_owner_part(
            &m_kp,
            org.keys.org_id(),
            m_cert.clone(),
            credential.audience_handle,
            credential.discovery_key(),
            generation,
            now_secs() + 300,
            part,
            ORG_PART_PADDED_BYTES,
        )
        .expect("seal");
        let mut bytes = env.to_bytes();
        if let Some(v) = version_override {
            bytes[0] = v;
        }
        ScopedCapabilityRelayFrame::encode(0, &bytes)
    };
    let part = |signer: &EntityKeypair, scope: u16, era: u64, id: &str| -> Vec<u8> {
        let header = PartHeader {
            hop_count: 0,
            entity_id: signer.entity_id().0,
            scope,
            era,
            revision: 0,
            part_number: 0,
            part_count: 1,
            expiry: (now_secs() + 300) as u32,
        };
        encode_records_part(
            &header,
            &[EntryRecord::upsert(EntryKind::SERVICE, id, b"{}")],
        )
        .expect("part")
        .sign_with(|msg| signer.sign(msg).to_bytes())
    };
    let era = 1_900_000_000_000u64;
    let send = |frame: Vec<u8>| {
        let m = m.clone();
        let c_id = c.node_id();
        async move {
            m.send_subprotocol_to_node(c_id, SUBPROTOCOL_SCOPED_CAPABILITY_ANN, &frame)
                .await
                .expect("send");
        }
    };

    // (1) M's PUBLIC part sealed into a parts envelope: wrong scope.
    send(envelope(
        &part(&m_kp, SCOPE_PUBLIC, era, "spliced-public"),
        None,
    ))
    .await;
    // (2) P's org part re-wrapped by M: wrong provider.
    send(envelope(
        &part(&p_kp, SCOPE_ORG_OWNER, era, "spliced-other"),
        None,
    ))
    .await;
    // (3) A parts envelope relabelled as a descriptor envelope: the outer
    //     signature over the version byte fails; it is not even forwarded.
    send(envelope(
        &part(&m_kp, SCOPE_ORG_OWNER, era, "relabelled"),
        Some(SCOPED_ANN_WIRE_VERSION),
    ))
    .await;
    // (4) The current era, then a validly signed OLDER era: the older is a
    //     replay and is refused.
    send(envelope(
        &part(&m_kp, SCOPE_ORG_OWNER, era + 10, "current"),
        None,
    ))
    .await;
    assert!(
        wait_until(Duration::from_secs(5), || resolves(&c, &m, "current")).await,
        "the well-formed part lands (the control)"
    );
    send(envelope(
        &part(&m_kp, SCOPE_ORG_OWNER, era, "replayed"),
        None,
    ))
    .await;
    tokio::time::sleep(Duration::from_millis(500)).await;

    for refused in ["spliced-public", "spliced-other", "relabelled", "replayed"] {
        assert!(
            c.owner_private_capability_providers(&cap(refused))
                .is_empty(),
            "{refused} is not discoverable"
        );
    }
    let cs = c.capability_part_stats();
    assert!(
        cs.org_parts_refused >= 3,
        "the wrong scope, the wrong provider and the older era are refused: {cs:?}"
    );
    assert_eq!(
        c.org_capability_entry_count(m.node_id()),
        1,
        "only `current`"
    );
}

/// One envelope of P's era is lost on the only link to C. C asks for it with
/// exactly one sealed `Want`, P serves exactly that one envelope, and C
/// completes.
#[tokio::test]
async fn a_lost_org_part_is_repaired_by_one_sealed_want() {
    const N: usize = 300;
    let org = Org::new(0xA6, "repair");
    let p = node(0xF1).await;
    let c = node(0xF2).await;
    org.adopt(&p, "p");
    org.adopt(&c, "c");
    let _serves = serve_owner_set(&p, N);
    // Let P's org era settle before C attaches (P has no peer yet, so these
    // announces only sync its emitters): the first send to C then carries
    // the whole era at once, with one part withheld.
    for _ in 0..4 {
        p.announce_capabilities(CapabilitySet::new()).await.ok();
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    p.drop_org_part_send_for_test(5);
    connect_no_start(&c, &p).await;
    p.start();
    c.start();

    assert!(
        wait_until(Duration::from_secs(20), || {
            c.org_capability_entry_count(p.node_id()) == N
        })
        .await,
        "C completes by repair; holds {}",
        c.org_capability_entry_count(p.node_id())
    );
    let cs = c.capability_part_stats();
    let ps = p.capability_part_stats();
    assert_eq!(cs.org_wants_sent, 1, "exactly one sealed Want");
    assert_eq!(ps.org_wants_received, 1);
    assert_eq!(
        ps.org_parts_served, 1,
        "exactly the lost envelope is served"
    );
    // Repair-answer frames: the one envelope served, and any re-sealed copies
    // of renewed parts P's session push sent unicast (decision 1A).
    assert_eq!(
        cs.org_repair_answers_received,
        1 + ps.org_envelopes_unicast,
        "{cs:?} / {ps:?}"
    );
    assert_eq!(ps.org_wants_refused, 0);
}

/// All P sends C of its org era when C connects is lost, not only a part of
/// it. C still gets it within seconds, not at P's next keep-alive.
///
/// RED against a replay that sends no beacon of the org era.
#[tokio::test]
async fn a_member_that_lost_the_whole_org_era_gets_it_from_the_replay() {
    let org = Org::new(0xA7, "beacon");
    let p = node(0xF3).await;
    let c = node(0xF4).await;
    org.adopt(&p, "p");
    org.adopt(&c, "c");
    let _serves = serve_owner_set(&p, 3);
    // Once: the era is one part, with no refresh that would name it to C.
    p.announce_capabilities(CapabilitySet::new()).await.ok();
    p.drop_org_part_send_for_test(0);
    connect_no_start(&c, &p).await;
    p.start();
    c.start();

    let complete = || c.org_capability_entry_count(p.node_id()) == 3;
    assert!(
        wait_until(Duration::from_secs(5), complete).await,
        "holds {}",
        c.org_capability_entry_count(p.node_id())
    );
}

/// The last change is lost whole, on a session that has been open for a while:
/// nothing the peer holds tells it so. Whichever end opened the session, it has
/// the change within seconds, not at the next keep-alive.
///
/// RED against beacons that only follow a session's start.
#[tokio::test]
async fn a_lost_change_is_noticed_without_another_one() {
    let org = Org::new(0xB7, "change");
    let p = node(0xE3).await;
    let c = node(0xE4).await;
    org.adopt(&p, "p");
    org.adopt(&c, "c");
    p.start();
    c.start();
    let at = p.local_addr();
    c.connect_via(at, p.public_key(), p.node_id())
        .await
        .expect("a session");
    for (from, to) in [(&p, &c), (&c, &p)] {
        let _first = serve_owner_set(from, 3);
        let holds = |n| move || to.org_capability_entry_count(from.node_id()) == n;
        assert!(wait_until(Duration::from_secs(10), holds(3)).await);
        // Past the beacons of the session's start, and of this change.
        tokio::time::sleep(Duration::from_millis(3_000)).await;

        // For a moment nothing arrives, as when a socket's buffer is full.
        to.set_capability_part_loss_for_test(1_000_000);
        let more = from
            .serve_rpc_owner_scoped("one-more", Arc::new(TrivialHandler), Arc::new(|_| true))
            .expect("owner-scoped serve");
        tokio::time::sleep(Duration::from_millis(1_000)).await;
        assert!(to.capability_part_losses_for_test() > 0);
        to.set_capability_part_loss_for_test(0);
        let since = std::time::Instant::now();
        assert!(
            wait_until(Duration::from_secs(5), holds(4)).await,
            "holds {}",
            to.org_capability_entry_count(from.node_id())
        );
        println!("after {:?}", since.elapsed());
        drop(more);
    }
}

/// Two members that reach each other only through R, which is in no
/// organization. `p` is the last to connect, as a node that restarts is.
async fn connect_through(r: &Arc<MeshNode>, c: &Arc<MeshNode>, p: &Arc<MeshNode>) {
    for (from, to) in [(c, r), (p, r), (p, c)] {
        from.connect_via(r.local_addr(), to.public_key(), to.node_id())
            .await
            .expect("a session");
    }
}

/// As [`a_lost_change_is_noticed_without_another_one`], with a relay between
/// the two: what is lost is asked for, and sent again, through it.
///
/// RED against repairs that go to the relay's address without naming the peer.
#[tokio::test]
async fn a_change_lost_behind_a_relay_is_repaired_through_it() {
    let org = Org::new(0xB8, "behind");
    let (r, p, c) = (node(0xE5).await, node(0xE6).await, node(0xE7).await);
    org.adopt(&p, "p");
    org.adopt(&c, "c");
    for node in [&r, &p, &c] {
        node.start();
    }
    connect_through(&r, &c, &p).await;
    let _first = serve_owner_set(&p, 3);
    let (of, at) = (&p, &c);
    let holds = |n| move || at.org_capability_entry_count(of.node_id()) == n;
    assert!(wait_until(Duration::from_secs(10), holds(3)).await);
    tokio::time::sleep(Duration::from_millis(3_000)).await;

    c.set_capability_part_loss_for_test(1_000_000);
    let _more = p
        .serve_rpc_owner_scoped("one-more", Arc::new(TrivialHandler), Arc::new(|_| true))
        .expect("owner-scoped serve");
    tokio::time::sleep(Duration::from_millis(1_000)).await;
    assert!(c.capability_part_losses_for_test() > 0);
    c.set_capability_part_loss_for_test(0);
    assert!(wait_until(Duration::from_secs(5), holds(4)).await);
}

/// A member behind a relay restarts, with other services than before. The one
/// on the other side has them within a second or so, and none of the old.
#[tokio::test]
async fn a_member_that_restarts_behind_a_relay_is_found_again() {
    let org = Org::new(0xB9, "restart");
    let (r, c) = (node(0xE8).await, node(0xE9).await);
    org.adopt(&c, "c");
    r.start();
    c.start();
    let boot = |n: u64| async move {
        let config = test_config().with_sensing_incarnation(Incarnation::new(n));
        let keys = EntityKeypair::from_bytes([0xEA; 32]);
        Arc::new(MeshNode::new(keys, config).await.expect("MeshNode::new"))
    };
    for (n, services) in [(1, 3), (2, 5), (3, 4)] {
        let p = boot(n).await;
        org.adopt(&p, &format!("p{n}"));
        p.start();
        connect_through(&r, &c, &p).await;
        let _serves = serve_owner_set(&p, services);
        p.announce_capabilities(CapabilitySet::new())
            .await
            .expect("announced");
        let since = Instant::now();
        let holds = || c.org_capability_entry_count(p.node_id()) == services;
        let found = wait_until(Duration::from_secs(5), || {
            holds() && resolves(&c, &p, &service(services - 1))
        });
        assert!(
            found.await,
            "start {n}: holds {} of {services}, resolves {}",
            c.org_capability_entry_count(p.node_id()),
            resolves(&c, &p, &service(services - 1)),
        );
        println!("start {n}: found after {:?}", since.elapsed());
        p.shutdown().await.expect("shutdown");
    }
}

/// The other way round: the one that restarts has everything to learn, and
/// those that stayed on have nothing new to say. It dials, or they do.
///
/// RED against leaving it to the relay, which keeps no private announcement.
#[tokio::test]
async fn a_member_that_restarts_behind_a_relay_finds_the_others_again() {
    let org = Org::new(0xBA, "forgets");
    let (r, p) = (node(0xEB).await, node(0xEC).await);
    org.adopt(&p, "p");
    r.start();
    p.start();
    let _serves = serve_owner_set(&p, 3);
    p.connect_via(r.local_addr(), r.public_key(), r.node_id())
        .await
        .expect("a session");
    for n in 1..9 {
        let config = test_config().with_sensing_incarnation(Incarnation::new(n));
        let keys = EntityKeypair::from_bytes([0xED; 32]);
        let c = Arc::new(MeshNode::new(keys, config).await.expect("MeshNode::new"));
        org.adopt(&c, &format!("c{n}"));
        c.start();
        c.connect_via(r.local_addr(), r.public_key(), r.node_id())
            .await
            .expect("a session");
        let (from, to) = if n % 2 == 0 { (&p, &c) } else { (&c, &p) };
        from.connect_via(r.local_addr(), to.public_key(), to.node_id())
            .await
            .expect("a session");
        let since = Instant::now();
        let found = wait_until(Duration::from_secs(1), || resolves(&c, &p, &service(2)));
        assert!(found.await, "start {n}: {:?}", c.capability_part_stats());
        println!("start {n}: found after {:?}", since.elapsed());
        c.shutdown().await.expect("shutdown");
    }
}

/// An owner set goes out as parts only: a member that reads just the older
/// envelope hears nothing of it. That envelope, of a node older than 0.49, is
/// still read, but not for a provider whose parts are here: there is ONE record
/// of it, the parts one.
#[tokio::test]
async fn legacy_and_parts_forms_of_one_set_do_not_double_count() {
    const N: usize = 5;
    let org = Org::new(0xA7, "dual");
    let p = node(0x91).await;
    let c = node(0x92).await;
    let old = node(0x93).await;
    org.adopt(&p, "p");
    org.adopt(&c, "c");
    org.adopt(&old, "old");
    old.ignore_org_capability_parts_for_test();
    let _serves = serve_owner_set(&p, N);
    connect_no_start(&p, &c).await;
    connect_no_start(&p, &old).await;
    connect_no_start(&old, &c).await;
    p.start();
    c.start();
    old.start();

    let found = || resolves(&c, &p, &service(0));
    assert!(announce_until(&p, Duration::from_secs(20), found).await);
    assert!(p.announcement_scoped_for_send_for_test().is_empty());
    assert_eq!(p.org_part_envelopes_for_send_for_test().len(), 1);
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(!resolves(&old, &p, &service(0)));

    let credential = org.credential();
    let descriptor = CapabilitySet::new().add_tag(format!("nrpc:{}", service(0)));
    for (from, seed) in [(&p, 0x91), (&old, 0x93)] {
        let envelope = ScopedCapabilityAnnouncement::build_owner(
            &EntityKeypair::from_bytes([seed; 32]),
            org.keys.org_id(),
            org.cert(from, 1),
            credential.audience_handle,
            credential.discovery_key(),
            1,
            now_secs() + 300,
            &descriptor.to_bytes_compact(),
        )
        .expect("seal");
        let frame = ScopedCapabilityRelayFrame::encode(0, &envelope.to_bytes());
        from.send_subprotocol_to_node(c.node_id(), SUBPROTOCOL_SCOPED_CAPABILITY_ANN, &frame)
            .await
            .expect("send");
    }
    let read =
        || resolves(&c, &old, &service(0)) && c.capability_part_stats().org_legacy_ignored == 1;
    assert!(wait_until(Duration::from_secs(5), read).await);
    let rows = c.owner_private_capability_providers(&cap(&service(0)));
    let of_p: Vec<_> = (rows.iter())
        .filter(|row| &row.provider == p.entity_id())
        .collect();
    assert_eq!(of_p.len(), 1);
    assert_ne!(of_p[0].generation & (1 << 63), 0, "it is the parts record");
}

/// A floor raised above P's certificate at C retracts P at once — no
/// owner-scoped service of P is discoverable — and C's org plane forgets
/// P's stream, so nothing is republished.
#[tokio::test]
async fn revocation_retracts_an_org_set() {
    const N: usize = 40;
    let org = Org::new(0xA8, "revoke");
    let p = node(0x81).await;
    let c = node(0x82).await;
    org.adopt(&p, "p");
    let c_revocation = org.adopt(&c, "c");
    let _serves = serve_owner_set(&p, N);
    connect_no_start(&p, &c).await;
    p.start();
    c.start();
    assert!(
        announce_until(&p, Duration::from_secs(20), || {
            c.org_capability_entry_count(p.node_id()) == N && resolves(&c, &p, &service(0))
        })
        .await,
        "C discovers P"
    );

    let mut floors = std::collections::BTreeMap::new();
    floors.insert(p.entity_id().clone(), 2u32);
    c_revocation
        .apply_bundle(&OrgRevocationBundle::try_issue(&org.keys, &floors).expect("bundle"))
        .expect("raise P's floor");

    for i in 0..N {
        assert!(
            !resolves(&c, &p, &service(i)),
            "service {i} is retracted at once"
        );
    }
    assert!(
        wait_until(Duration::from_secs(5), || {
            c.capability_part_stats().org_streams_retracted >= 1
                && !c.holds_org_capability_stream_for_test(p.node_id())
        })
        .await,
        "C forgets P's org stream"
    );
    // P keeps announcing with its floored certificate: nothing comes back.
    for _ in 0..5 {
        p.announce_capabilities(CapabilitySet::new()).await.ok();
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    assert!(!resolves(&c, &p, &service(0)));
    assert_eq!(c.org_capability_entry_count(p.node_id()), 0);
}

// =========================================================================
// Past the part TTL (decision 1A on the org plane)
// =========================================================================

/// The TTL P's first org era is signed with. Its keep-alives (every
/// [`KEEP_ALIVE`]) stamp twice their cadence, so parts handed out after one
/// are renewed past it.
const PART_TTL: Duration = Duration::from_secs(4);

/// P's keep-alive cadence. Its ticks run from P's start, not the era's, so
/// whatever phase the era starts at, the first extends the era within one
/// cadence (before [`ACT_AT`]) and the fourth — the re-flood (S11-3) — lands
/// at least 12 s into the era, after every witness below has its answer.
const KEEP_ALIVE: Duration = Duration::from_secs(4);

/// How long P runs at least, its owner set registered but no owner
/// certificate in its announcements (so no org era), before the era starts.
const SETTLE: Duration = Duration::from_secs(2);

/// How long P's announcements must have been still before the era starts.
/// Every `serve_rpc` spawns its own re-announce (300 s TTL), so registering
/// the owner set queues one per service; on a loaded runner they are still
/// running past [`SETTLE`]. One landing after the era started counted as a
/// keep-alive (an early re-flood), and the storm could coalesce the era's own
/// announce away (no era when it returned).
const QUIET: Duration = Duration::from_millis(500);

/// When a witness acts: past [`PART_TTL`], with a keep-alive behind it, and the re-flood far ahead.
const ACT_AT: Duration = Duration::from_millis(4_500);

/// By when a witness must have its answer: well before the re-flood, which
/// would otherwise deliver the set by another path.
const ANSWER_BY: Duration = Duration::from_secs(12);

async fn short_ttl_node(seed: u8) -> Arc<MeshNode> {
    Arc::new(
        MeshNode::new(
            EntityKeypair::from_bytes([seed; 32]),
            test_config().with_capability_reannounce_interval(KEEP_ALIVE),
        )
        .await
        .expect("MeshNode::new"),
    )
}

/// P serves `n` owner-scoped services with owner-cert emission still OFF: its
/// announcements carry no certificate, so it has no org era yet.
fn serve_owner_set_dark(
    p: &Arc<MeshNode>,
    n: usize,
) -> Vec<net::adapter::net::mesh_rpc::ServeHandle> {
    (0..n)
        .map(|i| {
            p.serve_rpc_owner_scoped(&service(i), Arc::new(TrivialHandler), Arc::new(|_| true))
                .expect("owner-scoped serve")
        })
        .collect()
}

/// After [`SETTLE`], once P's announcements have gone [`QUIET`], P turns
/// owner-cert emission on and announces with
/// [`PART_TTL`]: its first org era is signed then, expiring one TTL on.
/// Returns when.
async fn start_the_org_era_with_a_short_ttl(p: &MeshNode) -> Instant {
    tokio::time::sleep(SETTLE).await;
    // Until no announce has run for QUIET: the version moves on every one,
    // sent or coalesced.
    let settled_by = Instant::now() + Duration::from_secs(60);
    loop {
        let version = p.capability_announce_version();
        tokio::time::sleep(QUIET).await;
        if p.capability_announce_version() == version {
            break;
        }
        assert!(
            Instant::now() < settled_by,
            "P's serve re-announces never went quiet"
        );
    }
    assert_eq!(
        p.capability_part_stats().org_eras_started,
        0,
        "no org era before owner-cert emission"
    );
    p.set_owner_cert_emission(true).expect("emission");
    let started = Instant::now();
    p.announce_capabilities_with(CapabilitySet::new(), PART_TTL, true)
        .await
        .expect("announce");
    assert_eq!(p.capability_part_stats().org_eras_started, 1);
    started
}

/// Wait until [`ACT_AT`] after `started`, and check that P is still in its
/// first org era and that no re-flood has gone out.
async fn past_the_part_ttl(p: &MeshNode, started: Instant) {
    tokio::time::sleep(ACT_AT.saturating_sub(started.elapsed())).await;
    let stats = p.capability_part_stats();
    assert_eq!(
        stats.org_eras_started, 1,
        "still the first org era: {stats:?}"
    );
    assert_eq!(stats.org_refloods, 0, "no re-flood yet: {stats:?}");
}

/// Decision 1A, the provider's half: a member that attaches to P more than
/// one part TTL into P's org era gets the whole owner set from the session
/// push. P's keep-alives renew the era's parts, and P re-seals each renewed
/// part: its envelopes carry the part verbatim, and were sealed once, so the
/// push handed out the envelopes sealed when the era started, whose parts the
/// member refused as expired, and a sealed `Want` got the same — until the
/// re-flood. The re-sealed copies go to the member unicast, never through a
/// relay gate.
///
/// Red-witness: P keeping its first seals (no re-seal on renewal) leaves the
/// member without a single service until the re-flood.
#[tokio::test]
async fn a_member_attaching_to_the_provider_past_the_part_ttl_gets_the_org_set() {
    const N: usize = 300;
    let org = Org::new(0xAB, "ttl-direct");
    let p = short_ttl_node(0x71).await;
    let c = node(0x72).await;
    org.adopt(&p, "p");
    org.adopt(&c, "c");
    let _serves = serve_owner_set_dark(&p, N);
    p.start();
    let started = start_the_org_era_with_a_short_ttl(&p).await;
    past_the_part_ttl(&p, started).await;

    // The running node dials (a started node does not `accept`).
    connect_no_start(&p, &c).await;
    c.start();
    let landed = wait_until(ANSWER_BY.saturating_sub(started.elapsed()), || {
        c.org_capability_entry_count(p.node_id()) == N
            && resolves(&c, &p, &service(0))
            && resolves(&c, &p, &service(N - 1))
    })
    .await;
    eprintln!("the member answered {:?} into the era", started.elapsed());
    let (ps, cs) = (p.capability_part_stats(), c.capability_part_stats());
    assert!(
        landed,
        "the member attaching past the TTL holds {} of {N}: P {ps:?} / C {cs:?}",
        c.org_capability_entry_count(p.node_id())
    );
    assert_eq!(ps.org_refloods, 0, "not by the re-flood: {ps:?}");
    assert!(
        ps.org_envelopes_resealed > 0 && ps.org_envelopes_unicast > 0,
        "P re-sealed the renewed parts and sent them unicast: {ps:?}"
    );
    assert_eq!(
        cs.org_wants_sent, 0,
        "the session push carried the whole set unexpired: {cs:?}"
    );
}

/// Decision 1A, a member's cache: P — R from the start, R a member. A member
/// C attaches to R only, past the part TTL. R does not replay org envelopes
/// (S11 §3); C hears P's next keep-alive through R and asks R by sealed
/// `Want`. R's cached copies are the ones it was flooded, expired by now: it
/// answers `NotHeld` rather than serve them, fetches renewed copies from P
/// over the sealed repair, and passes them on to C, which completes.
///
/// Red-witnesses: R serving its expired copies, or never fetching, leaves C
/// without the set until the re-flood; P keeping its first seals makes R's
/// fetch return expired parts too.
#[tokio::test]
async fn a_member_attaching_through_a_member_relay_past_the_part_ttl_gets_the_org_set() {
    const N: usize = 300;
    let org = Org::new(0xAC, "ttl-relay");
    let p = short_ttl_node(0x73).await;
    let r = node(0x74).await;
    let c = node(0x75).await;
    org.adopt(&p, "p");
    org.adopt(&r, "r");
    org.adopt(&c, "c");
    let _serves = serve_owner_set_dark(&p, N);
    connect_no_start(&p, &r).await;
    p.start();
    r.start();
    let started = start_the_org_era_with_a_short_ttl(&p).await;
    assert!(
        wait_until(PART_TTL.saturating_sub(started.elapsed()), || {
            r.org_capability_entry_count(p.node_id()) == N
        })
        .await,
        "R holds P's set within the TTL"
    );
    past_the_part_ttl(&p, started).await;

    connect_no_start(&r, &c).await;
    c.start();
    let landed = wait_until(ANSWER_BY.saturating_sub(started.elapsed()), || {
        c.org_capability_entry_count(p.node_id()) == N
            && resolves(&c, &p, &service(0))
            && resolves(&c, &p, &service(N - 1))
    })
    .await;
    eprintln!(
        "the member behind R answered {:?} into the era",
        started.elapsed()
    );
    let (ps, rs, cs) = (
        p.capability_part_stats(),
        r.capability_part_stats(),
        c.capability_part_stats(),
    );
    assert!(
        landed,
        "the member behind R holds {} of {N}: R {rs:?} / C {cs:?}",
        c.org_capability_entry_count(p.node_id())
    );
    assert_eq!(ps.org_refloods, 0, "not by the re-flood: {ps:?}");
    assert!(
        rs.org_cache_parts_expired > 0 && rs.org_cache_pulls_sent > 0,
        "R withheld its expired copies and fetched renewed ones: {rs:?}"
    );
    assert!(
        rs.org_cache_parts_renewed > 0 && rs.org_renewed_parts_passed_on > 0,
        "R took the renewed copies and passed them on to C: {rs:?}"
    );
    assert!(cs.org_wants_sent >= 1, "{cs:?}");
}
