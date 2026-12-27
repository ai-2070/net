//! OA-1 §1.6 exit-gate integration witnesses —
//! `docs/internal/plans/ORG_CAPABILITY_AUTH_PLAN.md` (scaffolded
//! ownership) against real `MeshNode` instances:
//!
//! 1. Wire witness — an owner cert attached under the emission
//!    switch rides the real broadcast and projects `owner_org` at
//!    the RECEIVER's ingest; with emission off, announcement bytes
//!    stay pre-OA-1 and nothing projects.
//! 2. Ingest drops bad certs, not announcements (node level).
//! 3. Floor witness + the restart chain: floors raised through
//!    the persisted store drop below-floor certs at ingest;
//!    replacing the operator bundle with a VALID lower one and
//!    "restarting" (reopening the store from disk) never rolls
//!    the floor back.
//! 4. Authority-dark pin — `may_execute` verdicts are identical
//!    with and without a verified owner cert.

#![cfg(feature = "net")]

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use net::adapter::net::behavior::capability::{CapabilityAnnouncement, CapabilitySet};
use net::adapter::net::behavior::fold::capability_bridge::{may_execute, owner_org_for};
use net::adapter::net::behavior::org::{OrgKeypair, OrgMembershipCert, OrgRevocationBundle};
use net::adapter::net::behavior::org_authority::{
    NodeAuthority, OrgAuthorityError, OwnerAudienceCredential,
};
use net::adapter::net::behavior::org_revocation::{OrgRevocationStore, ProvisioningExpectation};
use net::adapter::net::{EntityKeypair, MeshNode, MeshNodeConfig, SocketBufferConfig};

// A scratch directory holding an authority's revocation `.lock` sidecar is
// deliberately LEFT BEHIND when its test finishes.
//
// `OrgRevocationStore` keys its PROCESS-GLOBAL core registry by that sidecar's
// `(device, inode)`, so two path aliases of one sidecar share one live view
// (AV-9). Deleting the directory frees the inode while this test's core is
// still registered; Linux recycles a freed inode immediately, so the next store
// opened anywhere in this binary can land on it, derive the same `BackingId`,
// and join THIS test's core — inheriting its floors, its poison bit and its
// generation, and writing through a path that no longer exists
// (`state lock: No such file or directory`).
//
// The victims are whichever tests are scheduled next, so it surfaces as
// unrelated failures in varying combinations rather than as one deterministic
// break. Start-of-test resets stay: they run before anything is registered.

const TEST_BUFFER_SIZE: usize = 256 * 1024;
const PSK: [u8; 32] = [0x42u8; 32];

fn test_config() -> MeshNodeConfig {
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let mut cfg = MeshNodeConfig::new(addr, PSK)
        // Not every node here is a member of one organization; who may connect
        // is `session_membership.rs`'s subject.
        .with_session_membership(net::adapter::net::SessionMembership::Anyone)
        .with_heartbeat_interval(Duration::from_millis(200))
        .with_session_timeout(Duration::from_secs(5))
        .with_handshake(3, Duration::from_secs(2))
        .with_capability_gc_interval(Duration::from_millis(250))
        .with_min_announce_interval(Duration::from_millis(10));
    cfg.socket_buffers = SocketBufferConfig {
        send_buffer_size: TEST_BUFFER_SIZE,
        recv_buffer_size: TEST_BUFFER_SIZE,
    };
    cfg
}

async fn build_node() -> Arc<MeshNode> {
    let cfg = test_config();
    let keypair = EntityKeypair::generate();
    Arc::new(MeshNode::new(keypair, cfg).await.expect("MeshNode::new"))
}

async fn handshake(a: &Arc<MeshNode>, b: &Arc<MeshNode>) {
    let a_id = a.node_id();
    let b_id = b.node_id();
    let b_pub = *b.public_key();
    let b_addr = b.local_addr();
    let b_clone = b.clone();
    let accept = tokio::spawn(async move { b_clone.accept(a_id).await });
    a.connect(b_addr, &b_pub, b_id)
        .await
        .expect("connect failed");
    accept
        .await
        .expect("accept task panicked")
        .expect("accept failed");
    a.start();
    b.start();
}

/// Poll `cond` every 25ms for up to 2s (per capability_broadcast.rs
/// — no fixed sleeps on slow CI boxes).
async fn wait_until<F>(node: &Arc<MeshNode>, mut cond: F) -> bool
where
    F: FnMut(&MeshNode) -> bool,
{
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while tokio::time::Instant::now() < deadline {
        if cond(node) {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    cond(node)
}

fn org() -> OrgKeypair {
    OrgKeypair::from_bytes([0x42u8; 32])
}

/// A unique per-run scratch directory.
///
/// §T8: the name mixes a monotonic counter with the pid, and the directory is
/// REMOVED first if it already exists. Keying on the pid alone was a real
/// hazard here — several tests deliberately write corrupt state (the
/// `"startup"` tag writes invalid JSON on purpose) and only clean up on their
/// happy path, so a pid-recycled rerun inherited that residue and failed
/// inside `NodeAuthority::adopt` for a reason unrelated to the test. Starting
/// from a known-empty directory makes a rerun deterministic.
fn scratch_dir(tag: &str) -> PathBuf {
    static SEQ: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    let seq = SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "net-org-ownership-{tag}-{}-{seq}",
        std::process::id()
    ));
    // Inherited residue is never wanted: every caller wants a fresh scaffold.
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("scratch dir");
    dir
}

// ---------------------------------------------------------------------------
// 1. Wire witness — emission on/off across a real broadcast.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn owner_cert_projects_across_the_wire_only_when_emitted() {
    let a = build_node().await;
    let b = build_node().await;
    handshake(&a, &b).await;

    // Adopt A into the org (real ceremony, tempdir authority).
    let dir = scratch_dir("wire");
    let cert =
        OrgMembershipCert::try_issue(&org(), a.entity_id().clone(), 1, 3600).expect("issue cert");
    let authority = NodeAuthority::adopt(&dir, cert, a.entity_id(), 0, None).expect("adopt");

    // §T8: the authority is installed FIRST, before the emission-off phase.
    //
    // This ordering used to be reversed, which made phase 1 vacuous:
    // `owner_cert_for_emission_at` early-returns when no authority is
    // installed and never reaches the emission flag, so "emission off ⇒ no
    // ownership projected" was satisfied by the ABSENT AUTHORITY rather than
    // by the flag. Flipping the flag's default to `true` left it green.
    // With the authority present, phase 1 now constrains the flag itself.
    a.install_node_authority(Arc::new(authority))
        .expect("install authority");

    // Phase 1 — authority INSTALLED, emission OFF (default): announce, verify
    // B folds the caps but projects NO ownership (pre-OA-1 byte shape).
    a.announce_capabilities(CapabilitySet::new().add_tag("nrpc:oa1-echo"))
        .await
        .expect("announce");
    let a_id = a.node_id();
    assert!(
        wait_until(&b, |n| {
            may_execute(n.capability_fold(), a_id, "nrpc:oa1-echo", 0xDEAD)
        })
        .await,
        "B must fold A's announcement"
    );
    assert_eq!(
        owner_org_for(b.capability_fold(), a_id),
        None,
        "emission off ⇒ no ownership projected, even with an authority installed"
    );

    // Phase 2 — flip emission ON (Migration step 3 switch; review-8 §3 — the
    // installed authority is the only certificate source). The next
    // announcement carries exactly the installed cert; B's real ingest
    // verifies + projects.
    a.set_owner_cert_emission(true).expect("enable emission");
    a.announce_capabilities(CapabilitySet::new().add_tag("nrpc:oa1-echo"))
        .await
        .expect("announce with cert");
    assert!(
        wait_until(&b, |n| {
            owner_org_for(n.capability_fold(), a_id) == Some(org().org_id())
        })
        .await,
        "B must project A's verified owner org after emission is enabled"
    );
}

// ---------------------------------------------------------------------------
// Review-8 §2/§3/§4 — production startup + scaffold-sourced emission.
// ---------------------------------------------------------------------------

/// Emission without an installed authority is a loud refusal — an
/// unadopted node cannot claim ownership at runtime.
#[tokio::test]
async fn emission_requires_installed_authority() {
    let node = build_node().await;
    assert!(node.node_authority().is_none());
    assert!(
        node.set_owner_cert_emission(true).is_err(),
        "unadopted node must not enable emission"
    );
    // Disabling is always fine (no-op).
    node.set_owner_cert_emission(false).expect("disable is ok");
}

/// One node, one owner at runtime too: an A-owned node refuses a
/// B-issued authority even when B's cert validly names this node.
#[tokio::test]
async fn install_refuses_foreign_authority() {
    let node = build_node().await;
    let dir_a = scratch_dir("install-a");
    let dir_b = scratch_dir("install-b");

    let cert_a =
        OrgMembershipCert::try_issue(&org(), node.entity_id().clone(), 1, 3600).expect("issue A");
    let authority_a =
        NodeAuthority::adopt(&dir_a, cert_a, node.entity_id(), 0, None).expect("adopt A");
    node.install_node_authority(Arc::new(authority_a))
        .expect("install A");

    let org_b = OrgKeypair::from_bytes([0x99u8; 32]);
    let cert_b =
        OrgMembershipCert::try_issue(&org_b, node.entity_id().clone(), 1, 3600).expect("issue B");
    let authority_b =
        NodeAuthority::adopt(&dir_b, cert_b, node.entity_id(), 0, None).expect("adopt B");
    assert!(
        node.install_node_authority(Arc::new(authority_b)).is_err(),
        "A-owned node must refuse B authority"
    );
    assert_eq!(
        node.node_authority().expect("still owned").owner_org(),
        org().org_id()
    );
}

/// ORG-03: the runtime install boundary refuses an authority whose owner
/// audience names another org. `NodeAuthority`'s fields are public, so an
/// object assembled outside `NodeAuthority::open` reaches the install path
/// with whatever audience it carries; pairing org A's audience with this
/// org's membership would seal the owner-private catalog under A's key.
#[tokio::test]
async fn install_refuses_an_audience_of_another_org() {
    let node = build_node().await;
    let dir = scratch_dir("install-audience");
    let cert =
        OrgMembershipCert::try_issue(&org(), node.entity_id().clone(), 1, 3600).expect("issue");
    let mut authority = NodeAuthority::adopt(&dir, cert, node.entity_id(), 0, None).expect("adopt");
    let foreign_org = OrgKeypair::from_bytes([0x99u8; 32]).org_id();
    authority.audience = OwnerAudienceCredential::generate(foreign_org);
    let err = node
        .install_node_authority(Arc::new(authority))
        .expect_err("a foreign-org audience must not install");
    assert!(
        matches!(
            err,
            OrgAuthorityError::AudienceForeignOrg { audience_org, owner_org }
                if audience_org == foreign_org && owner_org == org().org_id()
        ),
        "expected AudienceForeignOrg, got {err:?}"
    );
    assert!(
        node.node_authority().is_none(),
        "the refused authority must not be published"
    );
}

/// Review-8 §4: an installed revocation store never lowers — a
/// stale independently opened store is refused; the same store is
/// idempotent.
#[tokio::test]
async fn store_replacement_never_lowers_the_live_view() {
    let node = build_node().await;
    let publisher = EntityKeypair::generate();
    let dir_hi = scratch_dir("store-hi");
    let dir_lo = scratch_dir("store-lo");

    let hi = Arc::new(
        OrgRevocationStore::init(
            dir_hi.join("revocation-state.json"),
            ProvisioningExpectation::MayBeFresh,
        )
        .expect("hi"),
    );
    let mut floors = std::collections::BTreeMap::new();
    floors.insert(publisher.entity_id().clone(), 5u32);
    hi.apply_bundle(&OrgRevocationBundle::try_issue(&org(), &floors).expect("issue"))
        .expect("floor 5");
    node.install_org_revocation_store(hi.clone())
        .expect("install hi");
    // Idempotent same-Arc re-install.
    node.install_org_revocation_store(hi)
        .expect("same store is idempotent");

    let mut low_floors = std::collections::BTreeMap::new();
    low_floors.insert(publisher.entity_id().clone(), 3u32);
    let lo = Arc::new(
        OrgRevocationStore::init(
            dir_lo.join("revocation-state.json"),
            ProvisioningExpectation::MayBeFresh,
        )
        .expect("lo"),
    );
    lo.apply_bundle(&OrgRevocationBundle::try_issue(&org(), &low_floors).expect("issue"))
        .expect("floor 3");
    assert!(
        node.install_org_revocation_store(lo).is_err(),
        "stale floor-3 store must not replace floor-5 store"
    );
    assert_eq!(
        node.org_revocation_store()
            .expect("still installed")
            .floor_for(&org().org_id(), publisher.entity_id()),
        5,
        "live floor must remain 5"
    );
}

/// ORG-01: replacement dominance covers GRANT revocations, not only floors.
/// A candidate store with equal floors (here: none at all — an older backup)
/// that lacks an unexpired capability-grant revocation must not replace the
/// installed one, or the withdrawn grant becomes usable again with no new
/// root signature. A candidate holding the revocation for a shorter horizon
/// is refused too; one that holds it at least as long is accepted.
#[tokio::test]
async fn store_replacement_never_drops_a_grant_revocation() {
    use net::adapter::net::behavior::org_grant_revocation::{
        OrgGrantRevocationBundle, RevokedGrant, RevokedGrantKind,
    };
    use net::adapter::net::behavior::org_revocation::OrgRevocationError;

    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_secs();
    let revoked = |not_after: u64| RevokedGrant {
        kind: RevokedGrantKind::Capability,
        grant_id: [0x5Cu8; 32],
        not_after,
    };
    let bundle = |not_after: u64| {
        OrgGrantRevocationBundle::try_issue(&org(), [revoked(not_after)]).expect("issue bundle")
    };
    let open = |tag: &str| {
        Arc::new(
            OrgRevocationStore::init(
                scratch_dir(tag).join("revocation-state.json"),
                ProvisioningExpectation::MayBeFresh,
            )
            .expect("init store"),
        )
    };

    let node = build_node().await;
    let installed = open("grant-rev-installed");
    installed
        .apply_grant_revocations(&bundle(now + 3_600))
        .expect("revoke the grant");
    node.install_org_revocation_store(installed.clone())
        .expect("install");

    // An older backup: no floors to compare, and no grant revocation.
    let backup = open("grant-rev-backup");
    let err = node
        .install_org_revocation_store(backup)
        .expect_err("a store lacking the grant revocation must not replace the installed one");
    assert!(
        matches!(err, OrgRevocationError::GrantRevocationsNotRetained { .. }),
        "expected GrantRevocationsNotRetained, got {err:?}"
    );

    // The same revocation retained for a SHORTER time would re-enable the
    // grant sooner — refused as well.
    let shorter = open("grant-rev-shorter");
    shorter
        .apply_grant_revocations(&bundle(now + 60))
        .expect("revoke with an earlier horizon");
    assert!(
        matches!(
            node.install_org_revocation_store(shorter),
            Err(OrgRevocationError::GrantRevocationsNotRetained { .. })
        ),
        "a shorter retention horizon must be refused"
    );

    assert!(
        Arc::ptr_eq(
            &node.org_revocation_store().expect("still installed"),
            &installed
        ),
        "every refused candidate leaves the installed store live"
    );
    assert!(node
        .org_revocation_store()
        .expect("installed")
        .snapshot()
        .is_grant_revoked(&org().org_id(), RevokedGrantKind::Capability, &[0x5Cu8; 32]));

    // Positive control: a candidate that retains the revocation is accepted.
    let dominating = open("grant-rev-dominating");
    dominating
        .apply_grant_revocations(&bundle(now + 3_600))
        .expect("revoke on the candidate");
    node.install_org_revocation_store(dominating.clone())
        .expect("a dominating candidate installs");
    assert!(Arc::ptr_eq(
        &node.org_revocation_store().expect("installed"),
        &dominating
    ));
}

/// Review-9 red 1: installing a store whose floors ALREADY rose
/// must reconcile existing projections — no floor-change event
/// fires after installation, so the install itself performs the
/// retraction sweep, and the fold change generation advances.
#[tokio::test]
async fn installing_pre_raised_store_reconciles_existing_projections() {
    let node = build_node().await;
    let dir = scratch_dir("pre-raised");

    // With NO store installed, a generation-4 projection lands.
    let publisher = EntityKeypair::generate();
    let publisher_node_id = publisher.node_id();
    let cert4 = OrgMembershipCert::try_issue(&org(), publisher.entity_id().clone(), 4, 3600)
        .expect("issue");
    let mut ann = CapabilityAnnouncement::new(
        publisher_node_id,
        publisher.entity_id().clone(),
        100,
        CapabilitySet::new().add_tag("nrpc:oa1-echo"),
    )
    .with_owner_cert(Some(cert4));
    ann.sign(&publisher);
    node.test_inject_capability_announcement(ann);
    assert_eq!(
        owner_org_for(node.capability_fold(), publisher_node_id),
        Some(org().org_id())
    );

    // An independent store already carries floor 5.
    let store = Arc::new(
        OrgRevocationStore::init(
            dir.join("revocation-state.json"),
            ProvisioningExpectation::MayBeFresh,
        )
        .expect("init"),
    );
    let mut floors = std::collections::BTreeMap::new();
    floors.insert(publisher.entity_id().clone(), 5u32);
    store
        .apply_bundle(&OrgRevocationBundle::try_issue(&org(), &floors).expect("issue"))
        .expect("floor 5");

    // Installing it retracts the stale projection immediately and
    // signals fold subscribers.
    let generation_before = node.capability_fold().change_generation();
    node.install_org_revocation_store(store).expect("install");
    assert_eq!(
        owner_org_for(node.capability_fold(), publisher_node_id),
        None,
        "pre-raised install must reconcile existing projections"
    );
    assert!(
        node.capability_fold().change_generation() > generation_before,
        "reconciliation must advance the fold change generation"
    );
    // Capability entry remains.
    assert!(may_execute(
        node.capability_fold(),
        publisher_node_id,
        "nrpc:oa1-echo",
        0xDEAD
    ));
}

/// Review-9 red 2: a DETACHED (replaced) store's late raises must
/// not mutate the node — its callback is inert once it is no
/// longer the installed store.
#[tokio::test]
async fn detached_store_cannot_mutate_the_node() {
    let node = build_node().await;
    let dir_old = scratch_dir("detached-old");
    let dir_new = scratch_dir("detached-new");

    let old = Arc::new(
        OrgRevocationStore::init(
            dir_old.join("revocation-state.json"),
            ProvisioningExpectation::MayBeFresh,
        )
        .expect("old"),
    );
    node.install_org_revocation_store(old.clone())
        .expect("install old");
    // Replace with an (empty, trivially dominating) current store.
    let current = Arc::new(
        OrgRevocationStore::init(
            dir_new.join("revocation-state.json"),
            ProvisioningExpectation::MayBeFresh,
        )
        .expect("new"),
    );
    node.install_org_revocation_store(current.clone())
        .expect("replace with current");

    // A projection lands under the CURRENT store's floors.
    let publisher = EntityKeypair::generate();
    let publisher_node_id = publisher.node_id();
    let cert4 = OrgMembershipCert::try_issue(&org(), publisher.entity_id().clone(), 4, 3600)
        .expect("issue");
    let mut ann = CapabilityAnnouncement::new(
        publisher_node_id,
        publisher.entity_id().clone(),
        100,
        CapabilitySet::new().add_tag("nrpc:oa1-echo"),
    )
    .with_owner_cert(Some(cert4));
    ann.sign(&publisher);
    node.test_inject_capability_announcement(ann);
    assert_eq!(
        owner_org_for(node.capability_fold(), publisher_node_id),
        Some(org().org_id())
    );

    // Raising floors through the DETACHED store must not touch the
    // node's fold…
    let mut floors = std::collections::BTreeMap::new();
    floors.insert(publisher.entity_id().clone(), 5u32);
    let bundle = OrgRevocationBundle::try_issue(&org(), &floors).expect("issue");
    old.apply_bundle(&bundle)
        .expect("raise through detached store");
    assert_eq!(
        owner_org_for(node.capability_fold(), publisher_node_id),
        Some(org().org_id()),
        "a detached store must be inert"
    );

    // …while the same raise through the INSTALLED store retracts.
    current
        .apply_bundle(&bundle)
        .expect("raise through installed store");
    assert_eq!(
        owner_org_for(node.capability_fold(), publisher_node_id),
        None,
        "the installed store retracts"
    );
}

/// Review-9: concurrent dominating replacements are serialized —
/// the final installed floor never regresses (7 wins whether it
/// installs first, refusing 6, or second, dominating 6).
#[tokio::test]
async fn concurrent_replacements_never_lower_the_installed_floor() {
    let node = build_node().await;
    let publisher = EntityKeypair::generate();
    let dir6 = scratch_dir("repl-6");
    let dir7 = scratch_dir("repl-7");

    let make_store = |dir: &PathBuf, floor: u32| {
        let store = Arc::new(
            OrgRevocationStore::init(
                dir.join("revocation-state.json"),
                ProvisioningExpectation::MayBeFresh,
            )
            .expect("init"),
        );
        let mut floors = std::collections::BTreeMap::new();
        floors.insert(publisher.entity_id().clone(), floor);
        store
            .apply_bundle(&OrgRevocationBundle::try_issue(&org(), &floors).expect("issue"))
            .expect("raise");
        store
    };
    let store6 = make_store(&dir6, 6);
    let store7 = make_store(&dir7, 7);

    let n6 = node.clone();
    let n7 = node.clone();
    let t6 = tokio::task::spawn_blocking(move || n6.install_org_revocation_store(store6));
    let t7 = tokio::task::spawn_blocking(move || n7.install_org_revocation_store(store7));
    let r6 = t6.await.expect("t6");
    let r7 = t7.await.expect("t7");

    assert!(r7.is_ok(), "the floor-7 store always ends up installable");
    // Whether 6 installed first (then 7 replaced it) or was refused
    // after 7, the final floor is 7.
    let final_floor = node
        .org_revocation_store()
        .expect("installed")
        .floor_for(&org().org_id(), publisher.entity_id());
    assert_eq!(
        final_floor, 7,
        "final installed floor never drops (r6: {r6:?})"
    );
}

/// Review-9: `install_node_authority` re-verifies the authority
/// object in full — an authority whose OWN floor rose above its
/// certificate after adoption is refused, and enabled emission
/// goes dark rather than advertising a revoked certificate.
#[tokio::test]
async fn floored_authority_fails_installation_and_emission_goes_dark() {
    let node = build_node().await;
    let dir = scratch_dir("floored-auth");

    let cert1 =
        OrgMembershipCert::try_issue(&org(), node.entity_id().clone(), 1, 3600).expect("issue");
    let authority =
        Arc::new(NodeAuthority::adopt(&dir, cert1, node.entity_id(), 0, None).expect("adopt"));

    // Raise the authority's OWN member floor to 2 after adoption.
    let mut floors = std::collections::BTreeMap::new();
    floors.insert(node.entity_id().clone(), 2u32);
    let bundle = OrgRevocationBundle::try_issue(&org(), &floors).expect("issue");
    authority
        .revocation
        .apply_bundle(&bundle)
        .expect("raise to 2");

    // The reviewer red: installation previously succeeded.
    let err = node
        .install_node_authority(authority.clone())
        .expect_err("floored authority must fail installation");
    assert!(format!("{err}").contains("floor"), "got: {err}");

    // Emission liveness: install a VALID authority, enable
    // emission, then raise the node's own floor — the next
    // announcement goes dark instead of advertising the revoked
    // cert.
    let dir2 = scratch_dir("floored-auth-2");
    let cert1 =
        OrgMembershipCert::try_issue(&org(), node.entity_id().clone(), 1, 3600).expect("issue");
    let authority2 =
        Arc::new(NodeAuthority::adopt(&dir2, cert1, node.entity_id(), 0, None).expect("adopt 2"));
    node.install_node_authority(authority2).expect("install");
    node.set_owner_cert_emission(true).expect("enable");
    node.announce_capabilities(CapabilitySet::new().add_tag("nrpc:oa1-echo"))
        .await
        .expect("announce");
    assert_eq!(
        owner_org_for(node.capability_fold(), node.node_id()),
        Some(org().org_id()),
        "emission live while the cert stands"
    );

    node.org_revocation_store()
        .expect("installed")
        .apply_bundle(&bundle)
        .expect("raise own floor");
    // The raise itself retracted the self-projection…
    assert_eq!(owner_org_for(node.capability_fold(), node.node_id()), None);
    // …and the next announcement carries no cert (emission dark).
    node.announce_capabilities(CapabilitySet::new().add_tag("nrpc:oa1-echo"))
        .await
        .expect("announce dark");
    assert_eq!(
        owner_org_for(node.capability_fold(), node.node_id()),
        None,
        "a self-floored node must stop emitting ownership"
    );
}

/// Review-8 §9 end-to-end: raising a floor through the INSTALLED
/// store retracts an existing ownership projection immediately —
/// no re-announcement — while the capability entry stays present
/// and `may_execute` is unchanged.
#[tokio::test]
async fn floor_raise_retracts_projection_without_reannouncement() {
    let node = build_node().await;
    let dir = scratch_dir("retract");
    let cert =
        OrgMembershipCert::try_issue(&org(), node.entity_id().clone(), 1, 3600).expect("issue");
    let authority = NodeAuthority::adopt(&dir, cert, node.entity_id(), 0, None).expect("adopt");
    node.install_node_authority(Arc::new(authority))
        .expect("install");

    // A publisher projects ownership from a generation-4 cert.
    let publisher = EntityKeypair::generate();
    let publisher_node_id = publisher.node_id();
    let cert4 = OrgMembershipCert::try_issue(&org(), publisher.entity_id().clone(), 4, 3600)
        .expect("issue");
    let mut ann = CapabilityAnnouncement::new(
        publisher_node_id,
        publisher.entity_id().clone(),
        100,
        CapabilitySet::new().add_tag("nrpc:oa1-echo"),
    )
    .with_owner_cert(Some(cert4));
    ann.sign(&publisher);
    node.test_inject_capability_announcement(ann);
    assert_eq!(
        owner_org_for(node.capability_fold(), publisher_node_id),
        Some(org().org_id())
    );

    // Raise the floor to 5 through the installed store: the stale
    // projection retracts with NO further announcement.
    let mut floors = std::collections::BTreeMap::new();
    floors.insert(publisher.entity_id().clone(), 5u32);
    let bundle = OrgRevocationBundle::try_issue(&org(), &floors).expect("issue");
    node.org_revocation_store()
        .expect("installed")
        .apply_bundle(&bundle)
        .expect("apply floor 5");
    assert_eq!(
        owner_org_for(node.capability_fold(), publisher_node_id),
        None,
        "revoked membership must stop projecting immediately"
    );
    // Capability entry present, verdicts unchanged.
    assert!(may_execute(
        node.capability_fold(),
        publisher_node_id,
        "nrpc:oa1-echo",
        0xDEAD
    ));
}

/// Review-9 real-path witness: a certificate acceptable ONLY under
/// the ceremony's skew adopts AND starts — the accepted tolerance
/// is persisted in the membership config, so `MeshNode::new`
/// verifies with exactly what `net node adopt` accepted (no
/// zero-skew startup surprise).
#[tokio::test]
async fn ceremony_skew_carries_into_production_startup() {
    let dir = scratch_dir("skew-startup");
    let keypair = EntityKeypair::from_bytes([0x66u8; 32]);
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_secs();
    // Validly signed, expired 30 s ago: acceptable only with
    // skew ≥ 30.
    let expired = {
        // issue_at is crate-internal; build the same shape through
        // the public issue path is impossible for a past window, so
        // sign a short-lived cert and wait it out — 2 s TTL keeps
        // the test fast while exercising the real expiry.
        let cert = OrgMembershipCert::try_issue(&org(), keypair.entity_id().clone(), 1, 2)
            .expect("issue short-lived");
        let _ = now;
        cert
    };
    tokio::time::sleep(Duration::from_secs(3)).await;

    // Zero-skew ceremony refuses the expired cert…
    assert!(
        NodeAuthority::adopt(&dir, expired.clone(), keypair.entity_id(), 0, None).is_err(),
        "expired cert must refuse a strict ceremony"
    );
    // …a 120 s tolerance accepts it, persisting the tolerance.
    NodeAuthority::adopt(&dir, expired, keypair.entity_id(), 120, None)
        .expect("skewed ceremony accepts");

    // Production startup succeeds with the SAME persisted skew.
    let node = MeshNode::new(keypair.clone(), test_config().with_node_authority_dir(&dir))
        .await
        .expect("startup verifies under the persisted ceremony skew");
    assert!(node.node_authority().is_some());
}

/// Review-8 §2 production-startup witnesses: the four configured
/// cases through the real `MeshNode::new`.
#[tokio::test]
async fn production_startup_honors_configured_authority() {
    // (a) No authority configured: legacy startup, no owner
    // projection, no store.
    let legacy = build_node().await;
    assert!(legacy.node_authority().is_none());
    assert!(legacy.org_revocation_store().is_none());

    // (b) Configured and valid: startup succeeds, store installed,
    // emission default OFF (self-announce projects no ownership).
    let dir = scratch_dir("startup");
    let keypair = EntityKeypair::from_bytes([0x77u8; 32]);
    let cert =
        OrgMembershipCert::try_issue(&org(), keypair.entity_id().clone(), 1, 3600).expect("issue");
    NodeAuthority::adopt(&dir, cert, keypair.entity_id(), 0, None).expect("adopt");
    let cfg = test_config().with_node_authority_dir(&dir);
    let node = Arc::new(
        MeshNode::new(keypair.clone(), cfg)
            .await
            .expect("adopted startup succeeds"),
    );
    assert_eq!(
        node.node_authority()
            .expect("authority installed")
            .owner_org(),
        org().org_id()
    );
    assert!(node.org_revocation_store().is_some());
    node.announce_capabilities(CapabilitySet::new().add_tag("nrpc:oa1-echo"))
        .await
        .expect("announce");
    assert_eq!(
        owner_org_for(node.capability_fold(), node.node_id()),
        None,
        "emission defaults OFF"
    );

    // (c) Explicit emission flag: the self-index projects exactly
    // the loaded certificate's org.
    let node2 = Arc::new(
        MeshNode::new(
            keypair.clone(),
            test_config()
                .with_node_authority_dir(&dir)
                .with_owner_cert_emission(true),
        )
        .await
        .expect("emitting startup succeeds"),
    );
    node2
        .announce_capabilities(CapabilitySet::new().add_tag("nrpc:oa1-echo"))
        .await
        .expect("announce");
    assert_eq!(
        owner_org_for(node2.capability_fold(), node2.node_id()),
        Some(org().org_id()),
        "explicit emission emits the loaded authority's cert"
    );

    // (d) Configured but missing/corrupt/floored: startup refuses.
    let missing = scratch_dir("startup-missing");
    assert!(
        MeshNode::new(
            keypair.clone(),
            test_config().with_node_authority_dir(&missing)
        )
        .await
        .is_err(),
        "configured-but-missing authority must refuse startup"
    );
    std::fs::write(dir.join("owner-membership.json"), b"{ nope").expect("corrupt");
    assert!(
        MeshNode::new(keypair.clone(), test_config().with_node_authority_dir(&dir))
            .await
            .is_err(),
        "corrupt authority must refuse startup"
    );

    // (e) Emission flag without a configured authority: refused.
    assert!(
        MeshNode::new(
            EntityKeypair::generate(),
            test_config().with_owner_cert_emission(true)
        )
        .await
        .is_err(),
        "emit_owner_cert without node_authority_dir must refuse"
    );
}

// ---------------------------------------------------------------------------
// 2. Ingest drops bad certs, not announcements (node level).
// ---------------------------------------------------------------------------

#[tokio::test]
async fn node_ingest_drops_bad_cert_but_keeps_announcement() {
    let node = build_node().await;
    let publisher = EntityKeypair::generate();
    let publisher_node_id = publisher.node_id();

    // A tampered cert on an otherwise-valid announcement.
    let mut cert = OrgMembershipCert::try_issue(&org(), publisher.entity_id().clone(), 1, 3600)
        .expect("issue");
    cert.signature[0] ^= 1;
    let mut ann = CapabilityAnnouncement::new(
        publisher_node_id,
        publisher.entity_id().clone(),
        100,
        CapabilitySet::new().add_tag("nrpc:oa1-echo"),
    )
    .with_owner_cert(Some(cert));
    ann.sign(&publisher);
    node.test_inject_capability_announcement(ann);

    // Announcement kept: the publisher is discoverable/capable.
    assert!(
        may_execute(
            node.capability_fold(),
            publisher_node_id,
            "nrpc:oa1-echo",
            0xDEAD
        ),
        "announcement must be kept when only the cert is bad"
    );
    // Cert dropped: authority-dark.
    assert_eq!(
        owner_org_for(node.capability_fold(), publisher_node_id),
        None
    );
}

/// §1 — re-running `adopt` against an authority directory whose
/// `revocation-state.json` has gone missing must REFUSE, not silently
/// re-provision it empty.
///
/// This is the end-to-end shape of the unit witnesses in
/// `org_revocation::tests`: it exercises the wiring in `NodeAuthority::adopt`
/// that turns "a membership cert / audience key is already here" into
/// `ProvisioningExpectation::MustExist`, which is the signal that survives an
/// operator deleting the sidecar along with the state file.
///
/// The failure it guards is not subtle: `init` used to read the absence as a
/// first adopt, write an empty state, and continue — resetting every floor and
/// re-admitting every certificate the org had revoked. And because
/// `NodeAuthority::open` (the RESTART path) already refused the identical
/// situation, the existing restart witness below could never catch it. The
/// permissive branch was the one an operator reaches for by hand.
#[tokio::test]
async fn readopt_refuses_a_missing_revocation_state() {
    let node = build_node().await;
    let dir = scratch_dir("readopt-missing-floors");

    // First adopt: real ceremony, then raise a floor so there is something to
    // lose.
    let cert = OrgMembershipCert::try_issue(&org(), node.entity_id().clone(), 1, 3600)
        .expect("issue cert");
    let authority =
        NodeAuthority::adopt(&dir, cert.clone(), node.entity_id(), 0, None).expect("first adopt");
    let victim = EntityKeypair::generate();
    let mut floors = std::collections::BTreeMap::new();
    floors.insert(victim.entity_id().clone(), 5u32);
    let bundle = OrgRevocationBundle::try_issue(&org(), &floors).expect("issue floors");
    authority.revocation.apply_bundle(&bundle).expect("apply");
    assert_eq!(
        authority
            .revocation
            .floor_for(&org().org_id(), victim.entity_id()),
        5,
        "precondition: the floor must actually be persisted",
    );
    drop(authority);

    // The membership certificate and audience key stay; only the revocation
    // state is lost. Remove its sidecar too, so the ONLY signal left is the
    // caller's — proving the `adopt` wiring carries its weight rather than
    // leaning on the store's internal sidecar probe.
    let state_path = dir.join("revocation-state.json");
    std::fs::remove_file(&state_path).expect("remove revocation state");
    let mut sidecar = state_path.as_os_str().to_os_string();
    sidecar.push(".lock");
    let _ = std::fs::remove_file(PathBuf::from(sidecar));
    assert!(
        dir.join("owner-membership.json").exists(),
        "precondition: the membership cert must remain, or the node would \
         genuinely be unprovisioned and a fresh adopt would be correct",
    );

    let err = NodeAuthority::adopt(&dir, cert, node.entity_id(), 0, None)
        .expect_err("re-adopt over a missing revocation state must refuse");
    let msg = format!("{err:?}");
    assert!(
        msg.contains("MissingState"),
        "expected a MissingState refusal, got {msg}",
    );
    assert!(
        !state_path.exists(),
        "the refused adopt wrote an empty state anyway — floors are gone",
    );
}

/// Positive control for the above: a first adopt on a clean directory still
/// works. Without this, a regression that refused every adopt would pass.
#[tokio::test]
async fn first_adopt_on_a_clean_directory_still_succeeds() {
    let node = build_node().await;
    let dir = scratch_dir("readopt-clean");

    let cert = OrgMembershipCert::try_issue(&org(), node.entity_id().clone(), 1, 3600)
        .expect("issue cert");
    let authority =
        NodeAuthority::adopt(&dir, cert, node.entity_id(), 0, None).expect("first adopt");
    assert_eq!(authority.owner_org(), org().org_id());
    assert!(dir.join("revocation-state.json").exists());
}

// ---------------------------------------------------------------------------
// 3. Floor witness + restart chain at the node level.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn floors_gate_ingest_and_survive_restart_with_lower_valid_bundle() {
    let node = build_node().await;
    let publisher = EntityKeypair::generate();
    let publisher_node_id = publisher.node_id();
    let dir = scratch_dir("floors");
    let state_path = dir.join("revocation-state.json");

    // Install a persisted store with floor 5 for the publisher.
    let store = Arc::new(
        OrgRevocationStore::init(&state_path, ProvisioningExpectation::MayBeFresh).expect("init"),
    );
    let mut floors = std::collections::BTreeMap::new();
    floors.insert(publisher.entity_id().clone(), 5u32);
    let bundle5 = OrgRevocationBundle::try_issue(&org(), &floors).expect("issue");
    store.apply_bundle(&bundle5).expect("apply floor 5");
    node.install_org_revocation_store(store).expect("install");

    // Takes the node as a parameter rather than capturing it, so the first
    // node can be DROPPED for the restart below.
    let inject = |node: &Arc<MeshNode>, generation: u32, version: u64| {
        let cert =
            OrgMembershipCert::try_issue(&org(), publisher.entity_id().clone(), generation, 3600)
                .expect("issue");
        let mut ann = CapabilityAnnouncement::new(
            publisher_node_id,
            publisher.entity_id().clone(),
            version,
            CapabilitySet::new().add_tag("nrpc:oa1-echo"),
        )
        .with_owner_cert(Some(cert));
        ann.sign(&publisher);
        node.test_inject_capability_announcement(ann);
    };

    // Below the floor: cert dropped (announcement kept).
    inject(&node, 4, 100);
    assert_eq!(
        owner_org_for(node.capability_fold(), publisher_node_id),
        None
    );
    // At the floor: projects.
    inject(&node, 5, 200);
    assert_eq!(
        owner_org_for(node.capability_fold(), publisher_node_id),
        Some(org().org_id())
    );

    // RESTART — a REAL one (§T5).
    //
    // `join_or_create_core` keys a process-global registry of live
    // `StoreCore`s and hands back the EXISTING core whenever one is still
    // alive for the path, and `StoreCore::publish` then merges incoming disk
    // state UNDER the live view with a per-key max. So reopening while the
    // first store was still held (moved into `install_org_revocation_store`,
    // kept alive by `node`) returned the same in-memory core and the floor
    // came from RAM — the disk round-trip this test is named for never ran.
    // Emptying `to_file_bytes` or skipping the durable write in `apply_bundle`
    // left it green.
    //
    // Drop EVERY strong reference first — the local handle and the node that
    // owns the installed one. `cores` holds `Weak`s and GCs dead entries, so
    // after this the reopen genuinely reads from disk.
    let node_origin = node.origin_hash();
    drop(node);
    // A fresh node stands in for the restarted process.
    let node = build_node().await;
    assert_ne!(
        node.origin_hash(),
        node_origin,
        "the restarted node must be a distinct instance",
    );

    let restarted = Arc::new(OrgRevocationStore::open_existing(&state_path).expect("reopen"));
    assert_eq!(
        restarted.floor_for(&org().org_id(), publisher.entity_id()),
        5,
        "the floor was reconstructed FROM DISK, not inherited from a live core",
    );
    let mut lower = std::collections::BTreeMap::new();
    lower.insert(publisher.entity_id().clone(), 3u32);
    let bundle3 = OrgRevocationBundle::try_issue(&org(), &lower).expect("issue");
    let raised = restarted
        .apply_bundle(&bundle3)
        .expect("lower bundle is a no-op");
    assert!(raised.is_empty(), "lower bundle must not merge");
    assert_eq!(
        restarted.floor_for(&org().org_id(), publisher.entity_id()),
        5,
        "generation 5 remains authoritative across restart"
    );
    node.install_org_revocation_store(restarted)
        .expect("install restarted");
    inject(&node, 4, 300);
    assert_eq!(
        owner_org_for(node.capability_fold(), publisher_node_id),
        None,
        "below-floor cert must stay dropped after the restart chain"
    );
}

// ---------------------------------------------------------------------------
// 4. Authority-dark pin — may_execute ignores ownership.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn may_execute_is_identical_with_and_without_verified_cert() {
    let node = build_node().await;
    let publisher = EntityKeypair::generate();
    let publisher_node_id = publisher.node_id();
    let caller = 0xCA11;

    let build = |with_cert: bool, restrict: bool, version: u64| {
        let mut ann = CapabilityAnnouncement::new(
            publisher_node_id,
            publisher.entity_id().clone(),
            version,
            CapabilitySet::new().add_tag("nrpc:oa1-echo"),
        );
        if with_cert {
            let cert = OrgMembershipCert::try_issue(&org(), publisher.entity_id().clone(), 1, 3600)
                .expect("issue");
            ann = ann.with_owner_cert(Some(cert));
        }
        if restrict {
            ann.allowed_nodes = vec![0xFFFF];
        }
        ann.sign(&publisher);
        ann
    };

    // Permissive: admitted regardless of ownership; and the cert
    // really did project (so the pin isn't vacuous).
    node.test_inject_capability_announcement(build(true, false, 100));
    assert_eq!(
        owner_org_for(node.capability_fold(), publisher_node_id),
        Some(org().org_id())
    );
    let with_cert = may_execute(
        node.capability_fold(),
        publisher_node_id,
        "nrpc:oa1-echo",
        caller,
    );
    node.test_inject_capability_announcement(build(false, false, 200));
    let without_cert = may_execute(
        node.capability_fold(),
        publisher_node_id,
        "nrpc:oa1-echo",
        caller,
    );
    assert_eq!(with_cert, without_cert, "permissive verdict must match");
    assert!(with_cert, "permissive baseline admits");

    // Restricted to another node: denied regardless of ownership.
    node.test_inject_capability_announcement(build(true, true, 300));
    assert!(
        !may_execute(
            node.capability_fold(),
            publisher_node_id,
            "nrpc:oa1-echo",
            caller
        ),
        "restriction must deny with a verified cert present"
    );
}

// ---------------------------------------------------------------------------
// Review-9 addendum — replacement/installation vs. active raises,
// shared same-path views, and cached-announcement re-validation.
// ---------------------------------------------------------------------------

/// Review-9 addendum P1: store replacement pins the CURRENT
/// store's publish transaction across the dominance comparison and
/// the swap. An active raise on the installed store cannot publish
/// mid-replacement: it lands strictly after the swap, where it is
/// a raise through a DETACHED store — inert for this node.
#[tokio::test]
async fn active_raise_and_replacement_serialize_on_the_publish_guard() {
    let node = build_node().await;
    let publisher = EntityKeypair::generate();
    let publisher_node_id = publisher.node_id();
    let dir_a = scratch_dir("guard-a");
    let dir_b = scratch_dir("guard-b");

    let make_store = |dir: &PathBuf, floor: u32| {
        let store = Arc::new(
            OrgRevocationStore::init(
                dir.join("revocation-state.json"),
                ProvisioningExpectation::MayBeFresh,
            )
            .expect("init"),
        );
        let mut floors = std::collections::BTreeMap::new();
        floors.insert(publisher.entity_id().clone(), floor);
        store
            .apply_bundle(&OrgRevocationBundle::try_issue(&org(), &floors).expect("issue"))
            .expect("raise");
        store
    };
    let store_a = make_store(&dir_a, 5);
    let store_b = make_store(&dir_b, 5);
    node.install_org_revocation_store(store_a.clone())
        .expect("install A");

    // A generation-7 projection stands under floor 5.
    let cert7 = OrgMembershipCert::try_issue(&org(), publisher.entity_id().clone(), 7, 3600)
        .expect("issue");
    let mut ann = CapabilityAnnouncement::new(
        publisher_node_id,
        publisher.entity_id().clone(),
        100,
        CapabilitySet::new().add_tag("nrpc:oa1-echo"),
    )
    .with_owner_cert(Some(cert7));
    ann.sign(&publisher);
    node.test_inject_capability_announcement(ann);
    assert_eq!(
        owner_org_for(node.capability_fold(), publisher_node_id),
        Some(org().org_id())
    );

    // Replacement pauses under the CURRENT store's publish guard;
    // an active floor-10 raise on A tries to interleave.
    let mut floors10 = std::collections::BTreeMap::new();
    floors10.insert(publisher.entity_id().clone(), 10u32);
    let bundle10 = OrgRevocationBundle::try_issue(&org(), &floors10).expect("issue 10");

    let raise_done = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let raiser = {
        let store_a = store_a.clone();
        let raise_done = raise_done.clone();
        let node_for_pause = node.clone();
        let publisher_entity = publisher.entity_id().clone();
        let n = node.clone();
        tokio::task::spawn_blocking(move || {
            n.install_org_revocation_store_paused_for_test(store_b, &move || {
                // Under the guard: start the raise, give it real
                // time, and observe that it CANNOT publish — the
                // enforced view is still 5 and the raise thread is
                // still parked on the publish transaction.
                let store_for_raise = store_a.clone();
                let bundle_for_raise = bundle10.clone();
                let done = raise_done.clone();
                // §T8: signal ENTRY so the wait below cannot be satisfied by
                // spawn latency. This previously slept 300 ms and asserted
                // `!raise_done`, which a thread still queued to start
                // satisfies identically — the assertion held whether or not
                // the publish guard was doing anything.
                let started = Arc::new(std::sync::atomic::AtomicBool::new(false));
                let started_in_thread = started.clone();
                let raise = std::thread::spawn(move || {
                    started_in_thread.store(true, std::sync::atomic::Ordering::Release);
                    store_for_raise
                        .apply_bundle(&bundle_for_raise)
                        .expect("raise eventually succeeds");
                    done.store(true, std::sync::atomic::Ordering::Release);
                });
                let spin = std::time::Instant::now() + Duration::from_secs(5);
                while !started.load(std::sync::atomic::Ordering::Acquire)
                    && std::time::Instant::now() < spin
                {
                    std::thread::sleep(Duration::from_millis(5));
                }
                assert!(
                    started.load(std::sync::atomic::Ordering::Acquire),
                    "the raise thread must actually be running before we time it",
                );
                std::thread::sleep(Duration::from_millis(300));
                assert!(
                    !raise_done.load(std::sync::atomic::Ordering::Acquire),
                    "an active raise must not publish mid-replacement"
                );
                assert_eq!(
                    store_a.floor_for(&org().org_id(), &publisher_entity),
                    5,
                    "the guarded store's live view must not move under the comparison"
                );
                assert_eq!(
                    owner_org_for(node_for_pause.capability_fold(), publisher_node_id),
                    Some(org().org_id()),
                    "no retraction can land mid-replacement"
                );
                // Leak the join handle into the closure's scope; the
                // test joins via the `raise_done` flag below.
                drop(raise);
            })
        })
    };
    raiser
        .await
        .expect("install task")
        .expect("replacement succeeds");

    // The raise unblocks only after the swap: it lands on the now
    // DETACHED store A, whose subscription was removed — the fold
    // projection under the NEW regime (floor 5) survives.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while !raise_done.load(std::sync::atomic::Ordering::Acquire)
        && tokio::time::Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        raise_done.load(std::sync::atomic::Ordering::Acquire),
        "the raise completes once the guard releases"
    );
    assert_eq!(
        store_a.floor_for(&org().org_id(), publisher.entity_id()),
        10,
        "the detached store carries its raise"
    );
    assert_eq!(
        owner_org_for(node.capability_fold(), publisher_node_id),
        Some(org().org_id()),
        "a post-swap raise through the detached store is inert for this node"
    );

    // The complementary ordering: once the installed view HAS
    // risen, a weaker candidate is refused outright (the guarded
    // comparison sees the raise).
    node.org_revocation_store()
        .expect("installed")
        .apply_bundle(&OrgRevocationBundle::try_issue(&org(), &floors10).expect("issue 10 again"))
        .expect("raise installed store to 10");
    let weaker = make_store(&scratch_dir("guard-weak"), 5);
    assert!(
        node.install_org_revocation_store(weaker).is_err(),
        "a raise that publishes first must refuse the weaker candidate"
    );
}

/// Review-9 addendum P1: `install_node_authority` pins the
/// CANDIDATE store's publish transaction across verification and
/// publication — a racing self-floor raise cannot land between
/// `self_verify` and the authority store, so the method never
/// returns `Ok` with an authority its own floors had already
/// revoked. The raise lands strictly after publication, where the
/// (already-subscribed) node retracts and emission goes dark.
#[tokio::test]
async fn authority_install_pins_candidate_floors_across_verification() {
    let node = build_node().await;
    let dir = scratch_dir("auth-guard");

    let cert1 =
        OrgMembershipCert::try_issue(&org(), node.entity_id().clone(), 1, 3600).expect("issue");
    let authority =
        Arc::new(NodeAuthority::adopt(&dir, cert1, node.entity_id(), 0, None).expect("adopt"));

    let mut floors = std::collections::BTreeMap::new();
    floors.insert(node.entity_id().clone(), 2u32);
    let bundle2 = OrgRevocationBundle::try_issue(&org(), &floors).expect("issue");

    let raise_done = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let install = {
        let n = node.clone();
        let authority = authority.clone();
        let raise_done = raise_done.clone();
        tokio::task::spawn_blocking(move || {
            let auth_for_pause = authority.clone();
            n.install_node_authority_paused_for_test(authority.clone(), &move || {
                let store = auth_for_pause.revocation.clone();
                let bundle = bundle2.clone();
                let done = raise_done.clone();
                // §T8: see the sibling above — gate on thread ENTRY so spawn
                // latency cannot masquerade as "correctly blocked".
                let started = Arc::new(std::sync::atomic::AtomicBool::new(false));
                let started_in_thread = started.clone();
                let raise = std::thread::spawn(move || {
                    started_in_thread.store(true, std::sync::atomic::Ordering::Release);
                    store.apply_bundle(&bundle).expect("raise eventually lands");
                    done.store(true, std::sync::atomic::Ordering::Release);
                });
                let spin = std::time::Instant::now() + Duration::from_secs(5);
                while !started.load(std::sync::atomic::Ordering::Acquire)
                    && std::time::Instant::now() < spin
                {
                    std::thread::sleep(Duration::from_millis(5));
                }
                assert!(
                    started.load(std::sync::atomic::Ordering::Acquire),
                    "the raise thread must actually be running before we time it",
                );
                std::thread::sleep(Duration::from_millis(300));
                assert!(
                    !raise_done.load(std::sync::atomic::Ordering::Acquire),
                    "a candidate self-floor raise must not publish between \
                     verification and authority publication"
                );
                assert_eq!(
                    auth_for_pause
                        .revocation
                        .floor_for(&org().org_id(), &auth_for_pause.config.owner_cert.member),
                    0,
                    "the verified snapshot is pinned under the guard"
                );
                drop(raise);
            })
        })
    };
    install
        .await
        .expect("install task")
        .expect("installation verified against the pinned snapshot succeeds");

    // The raise lands strictly after publication…
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while !raise_done.load(std::sync::atomic::Ordering::Acquire)
        && tokio::time::Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(raise_done.load(std::sync::atomic::Ordering::Acquire));

    // …where it is an ordinary post-install self-revocation: the
    // node's floor view shows it and emission is dark.
    assert_eq!(
        node.org_revocation_store()
            .expect("installed")
            .floor_for(&org().org_id(), node.entity_id()),
        2
    );
    node.set_owner_cert_emission(true).expect("enable emission");
    node.announce_capabilities(CapabilitySet::new().add_tag("nrpc:oa1-echo"))
        .await
        .expect("announce");
    assert_eq!(
        owner_org_for(node.capability_fold(), node.node_id()),
        None,
        "emission is dark for the post-publication floored certificate"
    );
}

/// Review-9 addendum P1: one backing path is ONE security view. A
/// sibling handle's raise — even one that ends durability-uncertain
/// — advances the INSTALLED store's view immediately, retracts the
/// projection, darkens emission, and the recovered state is
/// observed by every handle before the poison clears.
#[cfg(unix)]
#[tokio::test]
async fn poisoned_sibling_write_gates_the_installed_view_until_recovery() {
    use std::os::unix::fs::PermissionsExt;
    let node = build_node().await;
    let dir = scratch_dir("poison-sibling");

    let cert1 =
        OrgMembershipCert::try_issue(&org(), node.entity_id().clone(), 1, 3600).expect("issue");
    let authority =
        Arc::new(NodeAuthority::adopt(&dir, cert1, node.entity_id(), 0, None).expect("adopt"));
    node.install_node_authority(authority).expect("install");
    node.set_owner_cert_emission(true).expect("enable");
    node.announce_capabilities(CapabilitySet::new().add_tag("nrpc:oa1-echo"))
        .await
        .expect("announce");
    assert_eq!(
        owner_org_for(node.capability_fold(), node.node_id()),
        Some(org().org_id())
    );

    // An independent same-path handle — the review-9 addendum's
    // "store A" — shares the installed store's core.
    let state_path = dir.join("revocation-state.json");
    let sibling = OrgRevocationStore::open_existing(&state_path).expect("sibling");
    let installed = node.org_revocation_store().expect("installed");
    assert!(sibling.shares_core_with(&installed));

    // The sibling lands floor 9 but cannot prove the directory
    // entry durable (0o300: no read on the parent, so the
    // post-rename dir fsync fails).
    let mut floors = std::collections::BTreeMap::new();
    floors.insert(node.entity_id().clone(), 9u32);
    let bundle9 = OrgRevocationBundle::try_issue(&org(), &floors).expect("issue");
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o300)).expect("chmod");
    assert!(
        sibling.apply_bundle(&bundle9).is_err(),
        "the failed dir fsync must surface"
    );

    // The INSTALLED view advanced with the sibling's publish —
    // never a stale independent floor 1 — and the node reacted:
    // projection retracted, emission dark, poison visible.
    assert_eq!(
        installed.floor_for(&org().org_id(), node.entity_id()),
        9,
        "same-path handles share one live view"
    );
    assert_eq!(
        owner_org_for(node.capability_fold(), node.node_id()),
        None,
        "the sibling's raise retracts through the shared core"
    );
    assert!(installed.is_poisoned(), "poison is path-wide");
    node.announce_capabilities(CapabilitySet::new().add_tag("nrpc:oa1-echo"))
        .await
        .expect("announce while poisoned");
    assert!(
        node.local_announcement_for_test()
            .expect("announced")
            .owner_cert
            .is_none(),
        "emission is dark against the shared floor-9 view"
    );

    // Repair the environment: the stronger view is already what
    // every handle observes BEFORE the poison clears…
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).expect("chmod back");
    assert!(installed.is_poisoned());
    assert_eq!(installed.floor_for(&org().org_id(), node.entity_id()), 9);
    // …and the next apply performs recovery (locked reread
    // republished + successful parent fsync) and clears it.
    sibling.apply_bundle(&bundle9).expect("recovery apply");
    assert!(!installed.is_poisoned(), "recovery clears the shared bit");
}

/// Review-9 addendum P1 (cached announcements, send-time seam):
/// the serialization boundary every reusing send path shares
/// re-validates the cached owner certificate — after a self-floor
/// raise the produced bytes carry NO certificate, are re-signed,
/// and supersede the certified version.
#[tokio::test]
async fn cached_announcement_revalidates_at_the_send_boundary() {
    let node = build_node().await;
    let dir = scratch_dir("cache-seam");

    let cert1 =
        OrgMembershipCert::try_issue(&org(), node.entity_id().clone(), 1, 3600).expect("issue");
    let authority =
        Arc::new(NodeAuthority::adopt(&dir, cert1, node.entity_id(), 0, None).expect("adopt"));
    node.install_node_authority(authority).expect("install");
    node.set_owner_cert_emission(true).expect("enable");
    node.announce_capabilities(CapabilitySet::new().add_tag("nrpc:oa1-echo"))
        .await
        .expect("announce");

    // Control: the cached bytes carry the certificate while it
    // stands.
    let bytes = node.announcement_bytes_for_send_for_test().expect("cached");
    let certified = CapabilityAnnouncement::from_bytes(&bytes).expect("decode");
    assert!(certified.owner_cert.is_some());
    assert!(certified.verify().is_ok());

    // Self-floor raise — the cached object is now a lie. The pause
    // between build and send is exactly this seam: every send path
    // (immediate broadcast, deferred flush, session-open push)
    // serializes through it.
    let mut floors = std::collections::BTreeMap::new();
    floors.insert(node.entity_id().clone(), 2u32);
    node.org_revocation_store()
        .expect("installed")
        .apply_bundle(&OrgRevocationBundle::try_issue(&org(), &floors).expect("issue"))
        .expect("raise own floor");

    let bytes = node
        .announcement_bytes_for_send_for_test()
        .expect("rebuilt");
    let rebuilt = CapabilityAnnouncement::from_bytes(&bytes).expect("decode");
    assert!(
        rebuilt.owner_cert.is_none(),
        "a self-floored certificate must not ride any send path"
    );
    assert!(rebuilt.verify().is_ok(), "the rebuild is re-signed");
    assert!(
        rebuilt.version > certified.version,
        "the cert-free replacement supersedes the certified form"
    );
}

/// Review-9 addendum P1 (cached announcements, late-join path):
/// a peer that connects AFTER a self-floor raise receives the
/// node's capabilities but never the invalidated certificate — the
/// session-open push rebuilds before sending.
#[tokio::test]
async fn late_join_push_after_self_floor_carries_no_owner_cert() {
    let a = build_node().await;
    let dir = scratch_dir("late-join");

    let cert1 =
        OrgMembershipCert::try_issue(&org(), a.entity_id().clone(), 1, 3600).expect("issue");
    let authority =
        Arc::new(NodeAuthority::adopt(&dir, cert1, a.entity_id(), 0, None).expect("adopt"));
    a.install_node_authority(authority).expect("install");
    a.set_owner_cert_emission(true).expect("enable");
    a.announce_capabilities(CapabilitySet::new().add_tag("nrpc:oa1-echo"))
        .await
        .expect("announce");
    assert_eq!(
        owner_org_for(a.capability_fold(), a.node_id()),
        Some(org().org_id()),
        "certified announcement cached and self-projected"
    );

    // The self-floor rises AFTER the certified announcement was
    // cached; no re-announce happens.
    let mut floors = std::collections::BTreeMap::new();
    floors.insert(a.entity_id().clone(), 2u32);
    a.org_revocation_store()
        .expect("installed")
        .apply_bundle(&OrgRevocationBundle::try_issue(&org(), &floors).expect("issue"))
        .expect("raise own floor");

    // A late joiner receives the push on session open: caps yes,
    // ownership no.
    let b = build_node().await;
    handshake(&a, &b).await;
    let a_id = a.node_id();
    assert!(
        wait_until(&b, |n| {
            may_execute(n.capability_fold(), a_id, "nrpc:oa1-echo", 0xDEAD)
        })
        .await,
        "the late joiner still receives A's capabilities"
    );
    assert_eq!(
        owner_org_for(b.capability_fold(), a_id),
        None,
        "the session-open push must not carry the floored certificate"
    );
}

/// Review-9 addendum P1 (cached announcements, deferred-flush
/// path): a self-floor raise during the rate-limit deferral window
/// means the trailing-edge flush broadcasts the REBUILT, cert-free
/// announcement — peers that projected the certified version see
/// it superseded.
#[tokio::test]
async fn deferred_flush_after_self_floor_carries_no_owner_cert() {
    // A long announce window so the second announce reliably
    // defers into a trailing-edge flush.
    let cfg = {
        let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
        let mut cfg = MeshNodeConfig::new(addr, PSK)
            .with_heartbeat_interval(Duration::from_millis(200))
            .with_session_timeout(Duration::from_secs(5))
            .with_handshake(3, Duration::from_secs(2))
            .with_min_announce_interval(Duration::from_millis(400))
            // The second announce must defer: no burst allowance
            // (RECONNECTION_LATENCY_PLAN slice 1).
            .with_announce_burst(0);
        cfg.socket_buffers = SocketBufferConfig {
            send_buffer_size: TEST_BUFFER_SIZE,
            recv_buffer_size: TEST_BUFFER_SIZE,
        };
        cfg
    };
    let a = Arc::new(
        MeshNode::new(EntityKeypair::generate(), cfg)
            .await
            .expect("MeshNode::new"),
    );
    let b = build_node().await;
    handshake(&a, &b).await;
    // The trailing-edge flush task holds a `Weak<MeshNode>`; it is
    // only schedulable on `start`-started nodes (idempotent on
    // top of `start`, per capability_broadcast.rs).
    a.start();

    let dir = scratch_dir("deferred-flush");
    let cert1 =
        OrgMembershipCert::try_issue(&org(), a.entity_id().clone(), 1, 3600).expect("issue");
    let authority =
        Arc::new(NodeAuthority::adopt(&dir, cert1, a.entity_id(), 0, None).expect("adopt"));
    a.install_node_authority(authority).expect("install");
    a.set_owner_cert_emission(true).expect("enable");

    // First announce broadcasts immediately: B projects ownership.
    a.announce_capabilities(CapabilitySet::new().add_tag("nrpc:oa1-echo"))
        .await
        .expect("announce 1");
    let a_id = a.node_id();
    assert!(
        wait_until(&b, |n| {
            owner_org_for(n.capability_fold(), a_id) == Some(org().org_id())
        })
        .await,
        "B projects the certified announcement"
    );

    // Second announce lands inside the window → deferred flush.
    a.announce_capabilities(CapabilitySet::new().add_tag("nrpc:oa1-echo"))
        .await
        .expect("announce 2 (deferred)");
    // The self-floor rises during the deferral window.
    let mut floors = std::collections::BTreeMap::new();
    floors.insert(a.entity_id().clone(), 2u32);
    a.org_revocation_store()
        .expect("installed")
        .apply_bundle(&OrgRevocationBundle::try_issue(&org(), &floors).expect("issue"))
        .expect("raise own floor");

    // The flush fires at window end with the REBUILT cert-free,
    // version-bumped announcement — B's projection is superseded.
    assert!(
        wait_until(&b, |n| owner_org_for(n.capability_fold(), a_id).is_none()).await,
        "the trailing-edge flush must not ship the floored certificate"
    );
    assert!(
        may_execute(b.capability_fold(), a_id, "nrpc:oa1-echo", 0xDEAD),
        "capabilities survive; only ownership is withdrawn"
    );
}

/// Review-9 addendum P2 (observer theft): one store `Arc`
/// installed into TWO nodes keeps BOTH subscribed — a raise
/// retracts on both folds. Previously the second installation
/// silently overwrote the first node's callback.
#[tokio::test]
async fn one_store_installed_into_two_nodes_notifies_both() {
    let node1 = build_node().await;
    let node2 = build_node().await;
    let dir = scratch_dir("two-nodes");

    let store = Arc::new(
        OrgRevocationStore::init(
            dir.join("revocation-state.json"),
            ProvisioningExpectation::MayBeFresh,
        )
        .expect("init"),
    );
    node1
        .install_org_revocation_store(store.clone())
        .expect("install into node1");
    node2
        .install_org_revocation_store(store.clone())
        .expect("install into node2");

    // Identical generation-4 projections land on both nodes.
    let publisher = EntityKeypair::generate();
    let publisher_node_id = publisher.node_id();
    let cert4 = OrgMembershipCert::try_issue(&org(), publisher.entity_id().clone(), 4, 3600)
        .expect("issue");
    for node in [&node1, &node2] {
        let mut ann = CapabilityAnnouncement::new(
            publisher_node_id,
            publisher.entity_id().clone(),
            100,
            CapabilitySet::new().add_tag("nrpc:oa1-echo"),
        )
        .with_owner_cert(Some(cert4.clone()));
        ann.sign(&publisher);
        node.test_inject_capability_announcement(ann);
        assert_eq!(
            owner_org_for(node.capability_fold(), publisher_node_id),
            Some(org().org_id())
        );
    }

    // One raise retracts on BOTH nodes.
    let mut floors = std::collections::BTreeMap::new();
    floors.insert(publisher.entity_id().clone(), 5u32);
    store
        .apply_bundle(&OrgRevocationBundle::try_issue(&org(), &floors).expect("issue"))
        .expect("raise");
    for (name, node) in [("node1", &node1), ("node2", &node2)] {
        assert_eq!(
            owner_org_for(node.capability_fold(), publisher_node_id),
            None,
            "{name} must observe the retraction (registry, not a stolen slot)"
        );
    }
}

// ---------------------------------------------------------------------------
// Review-11 P1 — publication serialization vs openers, and canonical
// dual-core locking (no ABBA under opposite cross-core swaps).
// ---------------------------------------------------------------------------

/// Review-11 P1: a store replacement holds the publish pin across
/// its dominance comparison AND swap, so a same-path opener cannot
/// publish (its `open_existing` blocks on the pinned core) inside
/// that interval — the exact review-10 red where an opener lifted
/// the active floor 10→5 mid-swap. Blocking is strictly stronger
/// than "can't lower": the opener cannot publish anything at all
/// while pinned.
#[tokio::test]
async fn opener_cannot_publish_during_store_replacement() {
    let node = build_node().await;
    let dir_a = scratch_dir("r11-openrepl-a");
    let dir_b = scratch_dir("r11-openrepl-b");
    let a_path = dir_a.join("revocation-state.json");

    let a = Arc::new(
        OrgRevocationStore::init(&a_path, ProvisioningExpectation::MayBeFresh).expect("init A"),
    );
    node.install_org_revocation_store(a.clone())
        .expect("install A");
    // Candidate B (different core, empty → dominates empty A).
    let b = Arc::new(
        OrgRevocationStore::init(
            dir_b.join("revocation-state.json"),
            ProvisioningExpectation::MayBeFresh,
        )
        .expect("init B"),
    );

    let opener_blocked = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let ob = opener_blocked.clone();
    let a_path_for_opener = a_path.clone();
    let n = node.clone();
    let install = tokio::task::spawn_blocking(move || {
        n.install_org_revocation_store_paused_for_test(b, &move || {
            // Pin held over A (current) + B (candidate). An opener of
            // A's path must NOT complete while the pin is held.
            let (done_tx, done_rx) = std::sync::mpsc::channel();
            let ap = a_path_for_opener.clone();
            std::thread::spawn(move || {
                let s = OrgRevocationStore::open_existing(&ap).expect("open A");
                let _ = done_tx.send(());
                // Keep the handle alive briefly so its core join
                // actually publishes before the thread exits.
                std::thread::sleep(Duration::from_millis(50));
                drop(s);
            });
            let blocked = done_rx.recv_timeout(Duration::from_millis(400)).is_err();
            ob.store(blocked, std::sync::atomic::Ordering::Release);
        })
    });
    install
        .await
        .expect("join install")
        .expect("replacement ok");
    assert!(
        opener_blocked.load(std::sync::atomic::Ordering::Acquire),
        "a same-path opener published inside the replacement's pinned interval"
    );
    // The node ended up on B (the intended candidate).
    assert!(node
        .org_revocation_store()
        .expect("installed")
        .shares_core_with(&b_marker(&dir_b)));
}

/// Helper: reopen B's path to compare cores (the installed store is
/// B iff it shares B's core).
fn b_marker(dir_b: &std::path::Path) -> OrgRevocationStore {
    OrgRevocationStore::open_existing(dir_b.join("revocation-state.json")).expect("reopen B")
}

/// Review-11 P1: authority installation pins BOTH the candidate and
/// the current store across self-verification and publication, so a
/// same-path opener cannot publish inside that interval either.
#[tokio::test]
async fn opener_cannot_publish_during_authority_installation() {
    let node = build_node().await;
    let dir_a = scratch_dir("r11-openauth-a");
    let dir_b = scratch_dir("r11-openauth-b");

    // Install an initial authority (store A).
    let cert_a =
        OrgMembershipCert::try_issue(&org(), node.entity_id().clone(), 1, 3600).expect("issue A");
    let auth_a =
        Arc::new(NodeAuthority::adopt(&dir_a, cert_a, node.entity_id(), 0, None).expect("adopt A"));
    node.install_node_authority(auth_a).expect("install A");
    let a_path = dir_a.join("revocation-state.json");

    // Candidate authority B (same owner org → same-org renewal).
    let cert_b =
        OrgMembershipCert::try_issue(&org(), node.entity_id().clone(), 2, 3600).expect("issue B");
    let auth_b =
        Arc::new(NodeAuthority::adopt(&dir_b, cert_b, node.entity_id(), 0, None).expect("adopt B"));

    let opener_blocked = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let ob = opener_blocked.clone();
    let n = node.clone();
    let install = tokio::task::spawn_blocking(move || {
        n.install_node_authority_paused_for_test(auth_b, &move || {
            let (done_tx, done_rx) = std::sync::mpsc::channel();
            let ap = a_path.clone();
            std::thread::spawn(move || {
                // §T8: see the sibling above — a panic here would drop the
                // sender and make `recv_timeout` return Disconnected
                // immediately, which `.is_err()` misread as "blocked".
                let opened = OrgRevocationStore::open_existing(&ap);
                let ok = opened.is_ok();
                let _ = done_tx.send(ok);
                if let Ok(s) = opened {
                    std::thread::sleep(Duration::from_millis(50));
                    drop(s);
                }
            });
            let blocked = match done_rx.recv_timeout(Duration::from_millis(400)) {
                Err(std::sync::mpsc::RecvTimeoutError::Timeout) => true,
                Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => panic!(
                    "the opener thread died instead of blocking — a panic here                      used to read as 'correctly blocked'"
                ),
                Ok(opened_ok) => {
                    assert!(opened_ok, "the opener failed rather than blocking");
                    false
                }
            };
            ob.store(blocked, std::sync::atomic::Ordering::Release);
        })
    });
    install.await.expect("join").expect("authority install ok");
    assert!(
        opener_blocked.load(std::sync::atomic::Ordering::Acquire),
        "a same-path opener published inside the authority install's pinned interval"
    );
}

/// Review-11 P1 (canonical dual-core locking): two nodes performing
/// the OPPOSITE cross-core store swap concurrently must both
/// terminate — `publish_guard_pair` locks distinct cores in
/// canonical normalized-path order, so no ABBA cycle forms even
/// though each node's `org_install` mutex is node-local.
#[tokio::test]
async fn two_nodes_opposite_store_swaps_do_not_deadlock() {
    let n1 = build_node().await;
    let n2 = build_node().await;
    let dir_a = scratch_dir("r11-abba-a");
    let dir_b = scratch_dir("r11-abba-b");

    // Empty stores dominate each other, so both swaps are legal.
    let a = Arc::new(
        OrgRevocationStore::init(
            dir_a.join("revocation-state.json"),
            ProvisioningExpectation::MayBeFresh,
        )
        .expect("A"),
    );
    let b = Arc::new(
        OrgRevocationStore::init(
            dir_b.join("revocation-state.json"),
            ProvisioningExpectation::MayBeFresh,
        )
        .expect("B"),
    );
    n1.install_org_revocation_store(a.clone())
        .expect("n1 installs A");
    n2.install_org_revocation_store(b.clone())
        .expect("n2 installs B");

    // n1: A → B, n2: B → A, concurrently. Loop a few rounds to make
    // the interleaving likely to hit any ordering bug.
    let outcome = tokio::time::timeout(Duration::from_secs(10), async {
        for _ in 0..50 {
            let (n1c, n2c) = (n1.clone(), n2.clone());
            let (bc, ac) = (b.clone(), a.clone());
            let t1 = tokio::task::spawn_blocking(move || n1c.install_org_revocation_store(bc));
            let t2 = tokio::task::spawn_blocking(move || n2c.install_org_revocation_store(ac));
            let _ = t1.await.expect("t1");
            let _ = t2.await.expect("t2");
            // Swap back so the next round repeats the opposite pair.
            let (n1c, n2c) = (n1.clone(), n2.clone());
            let (ac, bc) = (a.clone(), b.clone());
            let t1 = tokio::task::spawn_blocking(move || n1c.install_org_revocation_store(ac));
            let t2 = tokio::task::spawn_blocking(move || n2c.install_org_revocation_store(bc));
            let _ = t1.await.expect("t1b");
            let _ = t2.await.expect("t2b");
        }
    })
    .await;
    assert!(
        outcome.is_ok(),
        "opposite cross-core swaps deadlocked (canonical ordering failed)"
    );
}

// ---------------------------------------------------------------------------
// Review-11 P1 — stable send snapshot (seqlock over the SendStamp).
// ---------------------------------------------------------------------------

/// Review-11 P1: a floor that becomes live DURING the send
/// validation window — after the cached bytes are serialized but
/// before they are emitted — must not ship the certified form. The
/// SendStamp's store publish generation moved (bumped inside
/// StoreCore::publish, before any callback), so the stability
/// recheck fails and the seqlock retries, converging to cert-free
/// bytes. This closes the publish-before-notify gap the epoch
/// counter left open.
#[tokio::test]
async fn concurrent_floor_publish_during_send_retries_to_cert_free() {
    let node = build_node().await;
    let dir = scratch_dir("r11-seqlock");

    let cert1 =
        OrgMembershipCert::try_issue(&org(), node.entity_id().clone(), 1, 3600).expect("issue");
    let authority =
        Arc::new(NodeAuthority::adopt(&dir, cert1, node.entity_id(), 0, None).expect("adopt"));
    node.install_node_authority(authority).expect("install");
    node.set_owner_cert_emission(true).expect("enable");
    node.announce_capabilities(CapabilitySet::new().add_tag("nrpc:oa1-echo"))
        .await
        .expect("announce");

    // The probe fires inside the stability window (after the
    // certified bytes are serialized, before they are emitted) and
    // — exactly once — raises this node's own floor above the
    // cert's generation. The seqlock must detect the publish and
    // retry, so the returned bytes carry NO certificate.
    let fired = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let node_for_probe = node.clone();
    let f = fired.clone();
    let probe = move || {
        if f.swap(true, std::sync::atomic::Ordering::AcqRel) {
            return; // one-shot: let the retry converge
        }
        let mut floors = std::collections::BTreeMap::new();
        floors.insert(node_for_probe.entity_id().clone(), 2u32);
        node_for_probe
            .org_revocation_store()
            .expect("installed")
            .apply_bundle(&OrgRevocationBundle::try_issue(&org(), &floors).expect("issue"))
            .expect("raise own floor");
    };
    let bytes = node
        .announcement_bytes_for_send_probed_for_test(&probe)
        .expect("send bytes");
    assert!(
        fired.load(std::sync::atomic::Ordering::Acquire),
        "probe must have fired inside the stability window"
    );
    let sent = CapabilityAnnouncement::from_bytes(&bytes).expect("decode");
    assert!(
        sent.owner_cert.is_none(),
        "a floor published during the send window must not ship the certified form"
    );
    assert!(
        sent.verify().is_ok(),
        "the rebuilt announcement is re-signed"
    );
}

/// NC4 (Kyra Gate-1 audit) — the send seqlock PINS the exact
/// authority/store `Arc`s its stamp fingerprints across the derive →
/// serialize → stability-recheck window, so a replace/drop/realloc
/// cycle cannot reuse their addresses and make the raw `Arc::as_ptr`
/// comparison false-match. Observed by strong-count: the pin adds a
/// reference DURING the send that is gone once it returns.
#[tokio::test]
async fn send_seqlock_pins_authority_and_store_arcs() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let node = build_node().await;
    let dir = scratch_dir("gate1-aba-pin");
    let cert =
        OrgMembershipCert::try_issue(&org(), node.entity_id().clone(), 1, 3600).expect("issue");
    let authority =
        Arc::new(NodeAuthority::adopt(&dir, cert, node.entity_id(), 0, None).expect("adopt"));
    node.install_node_authority(authority).expect("install");
    node.set_owner_cert_emission(true).expect("enable");
    node.announce_capabilities(CapabilitySet::new().add_tag("nrpc:oa1-echo"))
        .await
        .expect("announce");

    let store = node.org_revocation_store().expect("store");
    let auth = node.node_authority().expect("authority");

    // The probe fires INSIDE the send window, while the seqlock holds
    // its pinned snapshot. Record the live strong counts there; it does
    // NOT change any state, so the send emits the certified bytes.
    let during_store = Arc::new(AtomicUsize::new(0));
    let during_auth = Arc::new(AtomicUsize::new(0));
    let (s_probe, a_probe) = (store.clone(), auth.clone());
    let (ds, da) = (during_store.clone(), during_auth.clone());
    let probe = move || {
        ds.store(Arc::strong_count(&s_probe), Ordering::Release);
        da.store(Arc::strong_count(&a_probe), Ordering::Release);
    };
    let bytes = node
        .announcement_bytes_for_send_probed_for_test(&probe)
        .expect("send bytes");
    // The window closed — the pin is released.
    let after_store = Arc::strong_count(&store);
    let after_auth = Arc::strong_count(&auth);

    assert!(
        during_store.load(Ordering::Acquire) > after_store,
        "the send must pin the store Arc during its window (during {} > after {})",
        during_store.load(Ordering::Acquire),
        after_store,
    );
    assert!(
        during_auth.load(Ordering::Acquire) > after_auth,
        "the send must pin the authority Arc during its window (during {} > after {})",
        during_auth.load(Ordering::Acquire),
        after_auth,
    );
    // The undisturbed send still ships the certified form.
    let sent = CapabilityAnnouncement::from_bytes(&bytes).expect("decode");
    assert!(sent.owner_cert.is_some(), "undisturbed send ships the cert");
}

/// NC3 (Kyra Gate-1 audit) — the send stamp reads the store generation
/// through the LIVE-VIEW BARRIER. A floor publish paused after the
/// view swap but BEFORE the generation increment holds the exact
/// "new view installed, old generation still present" window. The
/// barriered stamp blocks on it and re-derives against the raised
/// floor, so the send ships the cert-free form — a bare
/// `publish_generation()` read would observe the stale generation,
/// find the stamp "unchanged", and emit the now-below-floor certified
/// bytes.
///
/// `arm_publish_pause_for_test` is a §19 `fixtures`-gated seam, so this
/// witness only exists under `--features fixtures` (CI enables it).
#[cfg(feature = "fixtures")]
#[tokio::test]
async fn send_seqlock_barrier_catches_a_paused_mid_swap_publish() {
    use parking_lot::Mutex as PlMutex;
    use std::sync::atomic::{AtomicBool, Ordering};

    let node = build_node().await;
    let dir = scratch_dir("gate1-barrier");
    let cert =
        OrgMembershipCert::try_issue(&org(), node.entity_id().clone(), 1, 3600).expect("issue");
    let authority =
        Arc::new(NodeAuthority::adopt(&dir, cert, node.entity_id(), 0, None).expect("adopt"));
    node.install_node_authority(authority).expect("install");
    node.set_owner_cert_emission(true).expect("enable");
    node.announce_capabilities(CapabilitySet::new().add_tag("nrpc:oa1-echo"))
        .await
        .expect("announce");

    let store = node.org_revocation_store().expect("store");
    // The next publish will pause between the view swap and the
    // generation bump, holding `live.write()`.
    let (swapped_rx, resume_tx) = store.arm_publish_pause_for_test();
    let (done_tx, done_rx) = std::sync::mpsc::channel::<()>();

    let fired = Arc::new(AtomicBool::new(false));
    let store_for_probe = store.clone();
    let member = node.entity_id().clone();
    let swapped_holder = PlMutex::new(Some(swapped_rx));
    let done_holder = PlMutex::new(Some(done_tx));
    // Fires inside the send's stability window (after the certified
    // bytes are serialized, before the second stamp). It raises the
    // node's own floor above the cert generation on another thread —
    // which pauses mid-swap — then waits for that swap and signals.
    let probe = move || {
        if fired.swap(true, Ordering::AcqRel) {
            return; // one-shot; let the retry converge
        }
        let s = store_for_probe.clone();
        let m = member.clone();
        std::thread::spawn(move || {
            let mut floors = std::collections::BTreeMap::new();
            floors.insert(m, 2u32);
            let _ =
                s.apply_bundle(&OrgRevocationBundle::try_issue(&org(), &floors).expect("issue"));
        });
        if let Some(rx) = swapped_holder.lock().take() {
            rx.recv()
                .expect("publisher reached the paused mid-swap window");
        }
        if let Some(tx) = done_holder.lock().take() {
            let _ = tx.send(());
        }
    };

    // Run the (sync) send on its own thread; the barriered second
    // stamp will BLOCK on the paused publisher until we release it.
    let node_for_send = node.clone();
    let send_thread = std::thread::spawn(move || {
        node_for_send.announcement_bytes_for_send_probed_for_test(&probe)
    });

    // The publisher is paused mid-swap and the send is blocked at the
    // barriered recheck. Release the publisher: it bumps the
    // generation and drops the write lock, and the send observes the
    // change and retries to cert-free.
    done_rx
        .recv()
        .expect("probe reached the paused mid-swap window");
    std::thread::sleep(Duration::from_millis(100));
    resume_tx.send(()).expect("release publisher");

    let bytes = send_thread
        .join()
        .expect("send thread")
        .expect("send bytes");
    let sent = CapabilityAnnouncement::from_bytes(&bytes).expect("decode");
    assert!(
        sent.owner_cert.is_none(),
        "a floor published mid-swap must be caught by the barriered stamp; \
         the send must NOT ship the now-below-floor certified form",
    );
    assert!(
        sent.verify().is_ok(),
        "the rebuilt announcement is re-signed"
    );
}

/// Review-11 P1: certificate wall-clock expiry is honored on every
/// reuse boundary even with NO authority/store/emission event —
/// expiry bumps no generation, so the epoch mechanism (review-10)
/// would keep taking the fast path. The seqlock re-derives the
/// desired cert every send (which checks temporal validity), so an
/// announcement cached while its short-lived cert was valid ships
/// cert-free, re-signed, and version-bumped once the window closes.
#[tokio::test]
async fn expired_certificate_cache_reuse_is_cert_free_without_authority_event() {
    let node = build_node().await;
    let dir = scratch_dir("r11-expiry");

    // AV-11: a GENEROUS validity window (not a 1-second one that could
    // expire before adopt under parallel suite load), adopted with zero
    // skew. The "while valid" phase is then deterministic, and expiry is
    // driven by an explicit-time seam below rather than a real sleep.
    let cert =
        OrgMembershipCert::try_issue(&org(), node.entity_id().clone(), 1, 3600).expect("issue");
    let authority =
        Arc::new(NodeAuthority::adopt(&dir, cert, node.entity_id(), 0, None).expect("adopt"));
    node.install_node_authority(authority).expect("install");
    node.set_owner_cert_emission(true).expect("enable");
    node.announce_capabilities(CapabilitySet::new().add_tag("nrpc:oa1-echo"))
        .await
        .expect("announce");

    // While valid (real wall clock, well inside the 3600s window): the
    // cached bytes carry the certificate.
    let certified = CapabilityAnnouncement::from_bytes(
        &node.announcement_bytes_for_send_for_test().expect("cached"),
    )
    .expect("decode");
    assert!(certified.owner_cert.is_some());
    assert!(certified.verify().is_ok());

    // Evaluate the SAME cached announcement at an EXPLICIT wall time
    // past the cert's window — no sleep, no race (AV-11). With NO
    // authority event (expiry bumps no generation, so the epoch fast
    // path would keep the certified form), the seqlock re-derives
    // cert-free and version-bumps.
    let far_future_secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("wall clock")
        .as_secs()
        + 4000;
    let bytes = node
        .announcement_bytes_for_send_at_for_test(far_future_secs)
        .expect("post-expiry bytes");
    let sent = CapabilityAnnouncement::from_bytes(&bytes).expect("decode");
    assert!(
        sent.owner_cert.is_none(),
        "an expired certificate must not keep riding the wire"
    );
    assert!(sent.verify().is_ok(), "the cert-free rebuild is re-signed");
    assert!(
        sent.version > certified.version,
        "the cert-free replacement supersedes the certified form"
    );
}

// ---------------------------------------------------------------------------
// Review-11 P2 — subscription lifecycle (no core/callback leak on node drop).
// ---------------------------------------------------------------------------

/// Review-11 P2: dropping a node unsubscribes its raise callback
/// from the installed store's shared core. Without the RAII
/// unsubscription the core retains a callback capturing the node's
/// org_revocation slot (core → callback → slot → store → core), a
/// cycle that outlives the node and leaks the core plus its stale
/// fold. Here the test keeps the store handle alive but drops the
/// node, and the core's subscriber count returns to zero.
#[tokio::test]
async fn dropping_a_node_unsubscribes_its_raise_callback() {
    let dir = scratch_dir("r11-leak");
    let store = Arc::new(
        OrgRevocationStore::init(
            dir.join("revocation-state.json"),
            ProvisioningExpectation::MayBeFresh,
        )
        .expect("init"),
    );
    assert_eq!(store.subscriber_count(), 0);

    let node = build_node().await;
    node.install_org_revocation_store(store.clone())
        .expect("install");
    // Rewritten 2026-09-22 (named, plan §2.3), extended 2026-10-17 for
    // grant revocation, and again for ORG-02: installation registers
    // exactly FOUR subscribers — the node's own raise callback, the node's
    // own grant-revocation callback (scoped-discovery retraction), the
    // protected-call registry's second `subscribe_floors_raised` feed, and
    // the registry's `subscribe_grants_revoked` feed. The teardown property
    // below is unchanged and guards strictly more: ALL of them must be gone
    // after the drop.
    assert_eq!(
        store.subscriber_count(),
        4,
        "installation registers exactly four subscribers: the node's own \
         raise and grant callbacks and the protected-call registry's floor \
         and grant feeds"
    );

    // Drop the node (the test holds the only strong Arc, and an
    // unstarted node has no background task pinning it). Its Drop
    // must remove the callback from the shared core.
    drop(node);
    assert_eq!(
        store.subscriber_count(),
        0,
        "a dropped node must unsubscribe BOTH subscriptions — its own \
         raise callback and the protected-call registry's (§2.3) — else \
         the core/callback leaks"
    );

    // The store still works after the node is gone (a raise simply
    // notifies nobody now).
    let mut floors = std::collections::BTreeMap::new();
    floors.insert(EntityKeypair::generate().entity_id().clone(), 5u32);
    store
        .apply_bundle(&OrgRevocationBundle::try_issue(&org(), &floors).expect("issue"))
        .expect("raise after node drop");
}

/// R3-4: a raise subscription is owned EXTERNALLY through the
/// `RaiseSubscription` guard. Dropping the guard unregisters its callback
/// from the shared core even while a sibling handle keeps the core alive.
/// The removed `set_on_floors_raised` instead stored its guard INSIDE the
/// facade, which a callback capturing `Arc<store>` could keep alive
/// forever (`core → callback → Arc<store> → guard → …`), so the facade's
/// own drop never ran and the callback leaked — the cycle Kyra flagged.
/// The facade now owns no subscription, so dropping a handle removes
/// nothing.
///
/// Red: making `RaiseSubscription::drop` skip `remove_subscriber` leaves
/// the count at 1.
#[test]
fn dropping_the_external_guard_unsubscribes_from_the_shared_core() {
    let dir = scratch_dir("r34-guard-drop");
    let path = dir.join("revocation-state.json");
    let a = OrgRevocationStore::init(&path, ProvisioningExpectation::MayBeFresh).expect("init a");
    let b = OrgRevocationStore::open_existing(&path).expect("open b");
    assert!(a.shares_core_with(&b), "same path shares one core");
    assert_eq!(b.subscriber_count(), 0);

    let sub = a.subscribe_floors_raised(|_raised| {});
    assert_eq!(
        b.subscriber_count(),
        1,
        "the external guard's callback is registered on the shared core"
    );

    drop(sub);
    assert_eq!(
        b.subscriber_count(),
        0,
        "dropping the external guard must unregister the callback from the shared core",
    );

    // The facade owns no subscription: dropping `a` while `b` keeps the
    // core alive changes nothing.
    drop(a);
    assert_eq!(b.subscriber_count(), 0);
}

/// AV-10: a raise callback SNAPSHOTTED before node teardown (exactly as
/// `StoreCore::notify` snapshots callbacks outside the registry lock)
/// is INERT when invoked afterward — the owner-liveness token,
/// invalidated by `MeshNode::drop` BEFORE it unsubscribes, gates it, so
/// it does not retract a fold projection the node no longer owns.
/// Subscriber count also returns to baseline. (Red: without the token
/// invalidation, the snapshotted callback still finds its store
/// "installed" and retracts the projection.)
#[tokio::test]
async fn a_snapshotted_raise_callback_is_inert_after_node_teardown() {
    let dir = scratch_dir("av10-snapshot");
    let store = Arc::new(
        OrgRevocationStore::init(
            dir.join("revocation-state.json"),
            ProvisioningExpectation::MayBeFresh,
        )
        .expect("init"),
    );
    let node = build_node().await;
    node.install_org_revocation_store(store.clone())
        .expect("install");
    // Rewritten 2026-09-22 (named, plan §2.3): the install registers the
    // node's own raise callback plus the protected-call registry's second
    // feed. The inertness property below is unchanged and is now asserted
    // over every snapshotted callback, not just one.
    assert_eq!(
        store.subscriber_count(),
        4,
        "§2.3 + ORG-02: the node's raise and grant callbacks plus the \
         protected-call registry's floor and grant feeds"
    );

    // Project ownership under the installed store (cert generation 4).
    let publisher = EntityKeypair::generate();
    let publisher_node_id = publisher.node_id();
    let cert4 = OrgMembershipCert::try_issue(&org(), publisher.entity_id().clone(), 4, 3600)
        .expect("issue");
    let mut ann = CapabilityAnnouncement::new(
        publisher_node_id,
        publisher.entity_id().clone(),
        100,
        CapabilitySet::new().add_tag("nrpc:oa1-echo"),
    )
    .with_owner_cert(Some(cert4));
    ann.sign(&publisher);
    node.test_inject_capability_announcement(ann);

    // Hold the fold and SNAPSHOT the live raise callbacks (the node's own
    // and the registry's §2.3 feed), both BEFORE teardown — exactly what
    // `notify` captures.
    let fold = node.capability_fold().clone();
    assert_eq!(
        owner_org_for(&fold, publisher_node_id),
        Some(org().org_id())
    );
    let snapshot = store.snapshot_subscribers_for_test();
    assert_eq!(
        snapshot.len(),
        2,
        "the snapshot captures both live callbacks — inertness is asserted \
         below over every one of them"
    );
    // ORG-02: the grant-revocation callbacks (the node's own and the
    // registry's feed) are snapshotted the same way.
    let grant_snapshot = store.snapshot_grant_subscribers_for_test();
    assert_eq!(
        grant_snapshot.len(),
        2,
        "the node's grant callback and the registry's grant feed"
    );
    // Sentinels for what the grant callbacks actually do: the node's
    // callback advances its routing-authority epoch (the probe holds the
    // authority past teardown), and the registry's feed bumps the
    // protected-call registry's authority epoch. The registry is held only
    // WEAKLY — a strong handle would keep its subscriptions alive past the
    // node's teardown and change what this test is about. A grant key that
    // matches no record or scoped row changes nothing else.
    let routing_epoch = node.org_routing_epoch_probe_for_test();
    let registry = Arc::downgrade(
        &net::adapter::net::cortex::rpc::protected_call_registry_for(
            node.protected_call_registry_key(),
        ),
    );
    let registry_epoch = || registry.upgrade().map(|r| r.authority_epoch());
    let revoked_grant = [(
        org().org_id(),
        net::adapter::net::behavior::org_grant_revocation::RevokedGrantKind::Capability,
        [0x5au8; 32],
    )];
    // Positive control: invoked while the node is live, the snapshotted
    // grant callbacks move both sentinels, so an inert result below is
    // inertness, not a sentinel that never moves.
    let (routing_live, registry_live) = (routing_epoch(), registry_epoch());
    for callback in &grant_snapshot {
        callback(&revoked_grant);
    }
    assert!(
        routing_epoch() > routing_live,
        "a live grant callback advances the routing authority"
    );
    assert!(
        registry_epoch() > registry_live && registry_live.is_some(),
        "a live grant feed bumps the protected-call registry"
    );

    // Tear the node down: MeshNode::drop invalidates the owner token
    // BEFORE unsubscribing, so the count returns to baseline…
    drop(node);
    assert_eq!(store.subscriber_count(), 0, "teardown unsubscribes");

    // …and the callback snapshotted before teardown, invoked afterward
    // with a floor raise above the projection's generation, is INERT:
    // the projection SURVIVES (no fold mutation after owner teardown).
    for callback in &snapshot {
        callback(&[(org().org_id(), publisher.entity_id().clone(), 5u32)]);
    }
    assert_eq!(
        owner_org_for(&fold, publisher_node_id),
        Some(org().org_id()),
        "a callback snapshotted before teardown must not retract the fold afterward",
    );
    // The grant callbacks snapshotted before teardown are inert too (their
    // guards' leases are dead): invoked afterwards, the node's callback does
    // not move the torn-down node's routing authority, the registry's feed
    // has no registry left to reach, and the fold the test still holds is
    // untouched. (The lease mechanism itself is witnessed in
    // `org_revocation`, `a_snapshotted_grant_callback_is_inert_after_its_guard_drops`.)
    assert_eq!(
        registry_epoch(),
        None,
        "teardown releases the protected-call registry the feed would reach"
    );
    let routing_before = routing_epoch();
    for callback in &grant_snapshot {
        callback(&revoked_grant);
    }
    assert_eq!(
        routing_epoch(),
        routing_before,
        "a grant callback snapshotted before teardown must not move the routing authority"
    );
    assert_eq!(
        owner_org_for(&fold, publisher_node_id),
        Some(org().org_id())
    );
}
