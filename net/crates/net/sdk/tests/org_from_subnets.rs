//! `serve_org_from`: a service of an organization that takes calls from named
//! subnets only. Every caller here is a member with a grant for everything, so
//! what refuses it is where it is.
#![cfg(all(feature = "net", feature = "cortex"))]

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use net::adapter::net::behavior::capability::CapabilitySet;
use net::adapter::net::identity::EntityKeypair;
use net::adapter::net::subnet::{
    admission::unix_now_secs, SubnetCredentialSet, SubnetGrant, SubnetRevocationFloor,
    SubnetRights, SubnetSubjectFloor,
};
use net::adapter::net::{SubnetId, SubnetPolicy, SubnetRule};
use net_sdk::identity::Identity;
use net_sdk::mesh::{Mesh, MeshBuilder};
use net_sdk::mesh_rpc::{RpcError, ServeError, ServeHandle};
use net_sdk::org::types::{
    CoarseAdmissionReason, DispatcherScope, NodeAuthority, OrgDispatcherGrant, OrgKeypair,
    OrgMembershipCert, OwnerAudienceCredential,
};
use net_sdk::org::{OrgAccess, OrgCaller, OrgClient, OrgCredentials, OrgSdkError};
use net_sdk::subnet::{SubnetAdmissionError, SubnetAuthorityConfig, SubnetRef, TopologySubnetId};

const PSK: [u8; 32] = [0x5C; 32];
const HOUR: u64 = 60 * 60;
const WAIT: Duration = Duration::from_secs(10);
const SERVICE: &str = "brake.decelerate";
const CHASSIS: &[u8] = &[3];
const DYNAMICS: &[u8] = &[3, 1];
const APPS: &[u8] = &[1, 3];

struct Org {
    keys: OrgKeypair,
    audience: OwnerAudienceCredential,
    subnets: EntityKeypair,
    /// Another authority the provider knows, with the same paths.
    other: EntityKeypair,
    disk: tempfile::TempDir,
}

struct Member {
    mesh: Mesh,
    client: OrgClient,
}

impl Org {
    fn new() -> Self {
        let keys = OrgKeypair::generate();
        Self {
            audience: OwnerAudienceCredential::generate(keys.org_id()),
            keys,
            subnets: EntityKeypair::generate(),
            other: EntityKeypair::generate(),
            disk: tempfile::tempdir().expect("a directory"),
        }
    }

    async fn member(&self, seed: u8) -> Member {
        self.member_with(seed, |builder| builder).await
    }

    async fn member_with(
        &self,
        seed: u8,
        configure: impl FnOnce(MeshBuilder) -> MeshBuilder,
    ) -> Member {
        let identity = Identity::from_seed([seed; 32]);
        let entity = identity.entity_id().clone();
        let cert = OrgMembershipCert::try_issue(&self.keys, entity.clone(), 1, HOUR);
        let cert = cert.expect("a certificate");
        let any = DispatcherScope::Any;
        let grant = OrgDispatcherGrant::try_issue(&self.keys, entity.clone(), any, HOUR);
        let dir = self.disk.path().join(format!("{seed}-{}", unique()));
        let authority = NodeAuthority::adopt_with_audience(
            &dir,
            cert.clone(),
            &entity,
            0,
            None,
            &self.audience,
        );
        let mut builder = MeshBuilder::new("127.0.0.1:0", &PSK).expect("a builder");
        for root in [&self.subnets, &self.other] {
            builder = builder.subnet_authority(SubnetAuthorityConfig {
                authority: root.entity_id().clone(),
                roots: vec![root.entity_id().clone()],
                maximum_grant_lifetime_secs: HOUR,
            });
        }
        let mesh = configure(builder)
            .identity(identity)
            .build()
            .await
            .expect("a node");
        let authority = Arc::new(authority.expect("adopted"));
        mesh.node()
            .install_node_authority(authority)
            .expect("installed");
        mesh.node().set_owner_cert_emission(true).expect("emitting");
        mesh.start().expect("started");
        let held = OrgCredentials::new(cert, grant.expect("a grant"), Vec::new(), Vec::new());
        let client = mesh.org(held.expect("credentials")).expect("a client");
        Member { mesh, client }
    }

    fn at(&self, path: &[u8]) -> SubnetRef {
        under(&self.subnets, path)
    }

    async fn attach(
        &self,
        root: &EntityKeypair,
        member: &Member,
        provider: &Mesh,
        path: &[u8],
    ) -> Result<(), SubnetAdmissionError> {
        let credentials = credentials(root, member, path);
        let (at, subnet) = (provider.node_id(), under(root, path));
        (member
            .mesh
            .attach_to_subnet_at(at, &credentials, subnet, WAIT))
        .await
    }
}

fn unique() -> usize {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    NEXT.fetch_add(1, Ordering::Relaxed)
}

fn under(root: &EntityKeypair, path: &[u8]) -> SubnetRef {
    SubnetRef {
        authority: root.entity_id().clone(),
        path: TopologySubnetId::new(path),
    }
}

/// A provider that counts the calls its handler ran for.
fn serve(provider: &Mesh, subnets: Vec<SubnetRef>) -> (ServeHandle, Arc<AtomicUsize>) {
    let ran = Arc::new(AtomicUsize::new(0));
    let count = ran.clone();
    let handler = move |_: OrgCaller, n: u32| {
        count.fetch_add(1, Ordering::Relaxed);
        async move { Ok(n + 1) }
    };
    let served = provider.serve_org_from(SERVICE, OrgAccess::SameOrg, subnets, handler);
    (served.expect("served"), ran)
}

async fn join(member: &Member, provider: &Mesh) {
    let (from, to) = (&member.mesh, provider);
    let address = to.local_addr().to_string();
    (from
        .connect_via(&address, to.public_key(), to.node_id())
        .await)
        .expect("connected");
    (from.node().prove_identity_to(to.node_id()).await).expect("proven");
    (to.node().prove_identity_to(from.node_id()).await).expect("proven");
    (to.announce_capabilities(Default::default()).await).expect("announced");
    let until = Instant::now() + WAIT;
    while !matches!(member.client.prepare(SERVICE).await, Ok(1)) {
        assert!(Instant::now() < until, "the service was not found");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn call(member: &Member) -> Result<u32, OrgSdkError> {
    member.client.call::<u32, u32>(SERVICE, &1).await
}

async fn is_refused(member: &Member) -> bool {
    match call(member).await {
        Ok(_) => false,
        Err(OrgSdkError::AdmissionDenied(CoarseAdmissionReason::Denied)) => true,
        Err(other) => panic!("neither answered nor denied: {other}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_a_caller_attached_inside_is_answered() {
    let org = Org::new();
    let provider = org.member(1).await.mesh;
    let (_served, ran) = serve(&provider, vec![org.at(CHASSIS)]);
    let (inside, outside) = (org.member(2).await, org.member(3).await);
    for member in [&inside, &outside] {
        join(member, &provider).await;
        assert!(is_refused(member).await, "it is nowhere yet");
    }

    let attached = org.attach(&org.subnets, &inside, &provider, DYNAMICS).await;
    attached.expect("dynamics is inside chassis");
    let attached = org.attach(&org.subnets, &outside, &provider, APPS).await;
    attached.expect("it may be there, which is elsewhere");
    assert_eq!(call(&inside).await.expect("inside"), 2);
    assert!(is_refused(&outside).await, "a grant alone is not enough");

    // The same path under another authority is another place, and a node has
    // one attachment: this replaces the one that let it in.
    let attached = org.attach(&org.other, &inside, &provider, DYNAMICS).await;
    attached.expect("the provider knows that authority too");
    assert!(
        is_refused(&inside).await,
        "equal paths are not equal places"
    );
    // And a subnet does not let in the one that contains it.
    let attached = org.attach(&org.subnets, &inside, &provider, &[]).await;
    attached.expect("the whole car");
    assert!(
        is_refused(&inside).await,
        "the car is not inside its chassis"
    );
    assert_eq!(ran.load(Ordering::Relaxed), 1, "a refused call never ran");
}

/// A node may say of itself that it is in the chassis, and the provider's
/// topology believes it. That is for routing. Who may call goes by credentials.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_caller_that_only_says_it_is_inside_is_refused() {
    let org = Org::new();
    let provider = (org.member_with(1, |builder| {
        let rule = SubnetRule::new("zone:", 0).map("chassis", CHASSIS[0]);
        builder.subnet_policy(SubnetPolicy::new().add_rule(rule))
    }))
    .await
    .mesh;
    let (_served, ran) = serve(&provider, vec![org.at(CHASSIS)]);
    let open = |_: OrgCaller, n: u32| async move { Ok(n + 1) };
    let _open = (provider.serve_org("brake.status", OrgAccess::SameOrg, open)).expect("served");

    let chassis = SubnetId::new(CHASSIS);
    let liar = (org.member_with(2, |builder| builder.subnet(chassis))).await;
    join(&liar, &provider).await;
    let says = CapabilitySet::new().add_tag("zone:chassis");
    (liar.mesh.announce_capabilities(says).await).expect("announced");
    let (id, until) = (liar.mesh.node_id(), Instant::now() + WAIT);
    while provider.node().peer_subnet(id) != Some(chassis) {
        assert!(Instant::now() < until, "the provider was told");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    assert!(is_refused(&liar).await, "its word is not enough");
    assert_eq!(ran.load(Ordering::Relaxed), 0);
    let answer = liar.client.call::<u32, u32>("brake.status", &1).await;
    assert_eq!(answer.expect("a service without the condition"), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_caller_is_out_again_when_revoked_and_after_a_restart() {
    let org = Org::new();
    let provider = org.member(1).await.mesh;
    let (_served, _) = serve(&provider, vec![org.at(DYNAMICS)]);

    let first = org.member(2).await;
    join(&first, &provider).await;
    let attached = org.attach(&org.subnets, &first, &provider, DYNAMICS).await;
    attached.expect("attached");
    assert_eq!(call(&first).await.expect("inside"), 2);

    // The same node, started again: its old attachment is not its new one.
    first.mesh.shutdown().await.expect("stopped");
    let again = org.member(2).await;
    join(&again, &provider).await;
    assert!(is_refused(&again).await, "it has not attached since");
    // Many tries before that do not count against it afterwards.
    for _ in 0..200 {
        assert!(is_refused(&again).await);
    }
    let attached = org.attach(&org.subnets, &again, &provider, DYNAMICS).await;
    attached.expect("attached again");
    assert_eq!(call(&again).await.expect("inside again"), 2);

    let floor = SubnetSubjectFloor::try_issue(
        &org.subnets,
        org.at(DYNAMICS),
        0,
        again.mesh.node().entity_id().clone(),
        SubnetRights::ATTACH,
        2,
        1,
        unix_now_secs(),
    );
    let floor = floor.expect("a floor");
    assert!((provider.node().apply_subnet_subject_floor(&floor)).expect("applied"));
    assert!(is_refused(&again).await, "revoked");
    let attached = org.attach(&org.subnets, &again, &provider, DYNAMICS).await;
    assert!(
        matches!(attached, Err(SubnetAdmissionError::Refused(_))),
        "it cannot come back with what was revoked: {attached:?}"
    );
    assert!(is_refused(&again).await, "and stays out");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_service_nobody_could_call_is_not_served() {
    let org = Org::new();
    let provider = org.member(1).await.mesh;
    let unknown = under(&EntityKeypair::generate(), CHASSIS);
    for subnets in [Vec::new(), vec![org.at(CHASSIS), unknown]] {
        let handler = |_: OrgCaller, n: u32| async move { Ok::<u32, String>(n) };
        let served = provider.serve_org_from(SERVICE, OrgAccess::SameOrg, subnets, handler);
        assert!(matches!(
            served,
            Err(ServeError::InvalidProtectedRegistration(_))
        ));
    }
    // Neither left the name taken.
    let _served = serve(&provider, vec![org.at(CHASSIS)]);
}

/// The member's word where it is, as the root signed it.
fn credentials(root: &EntityKeypair, member: &Member, path: &[u8]) -> Vec<u8> {
    credentials_of(1, root, member, path)
}

fn credentials_of(generation: u32, root: &EntityKeypair, member: &Member, path: &[u8]) -> Vec<u8> {
    let grant = SubnetGrant::try_issue(
        root,
        root.entity_id().clone(),
        TopologySubnetId::new(path),
        0,
        member.mesh.node().entity_id().clone(),
        SubnetRights::ATTACH,
        generation,
        unix_now_secs() - 60,
        HOUR,
    );
    SubnetCredentialSet::Direct(grant.expect("a grant")).to_bytes()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_that_stays_in_its_subnet_is_answered_after_every_reconnect() {
    let org = Org::new();
    let member = org.member(2).await;
    let inside = credentials(&org.subnets, &member, DYNAMICS);
    // Before there is anybody to attach to.
    let stays = member.mesh.stay_in_subnet(&inside, org.at(DYNAMICS));
    stays.expect("well formed");

    for _ in 0..3 {
        let provider = org.member(1).await.mesh;
        let (_served, ran) = serve(&provider, vec![org.at(DYNAMICS)]);
        join(&member, &provider).await;
        assert_eq!(call(&member).await.expect("inside, without asking"), 2);
        assert_eq!(ran.load(Ordering::Relaxed), 1);
        provider.shutdown().await.expect("stopped");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_verifier_that_forgot_the_attachment_gets_it_again() {
    let org = Org::new();
    // Only the provider gives a silent peer up this soon.
    let quick = |b: MeshBuilder| b.heartbeat_ms(50).session_timeout_ms(500);
    let provider = org.member_with(1, quick).await.mesh;
    let (_served, _) = serve(&provider, vec![org.at(DYNAMICS)]);
    let member = org.member_with(2, |b| b.heartbeat_ms(50)).await;
    join(&member, &provider).await;
    let inside = credentials(&org.subnets, &member, DYNAMICS);
    let stays = member.mesh.stay_in_subnet(&inside, org.at(DYNAMICS));
    stays.expect("well formed");
    let at = provider.node_id();
    member.mesh.wait_in_subnet(at, WAIT).await.expect("inside");
    let session = member.mesh.node().peer_session_id(at);

    // The provider takes the member for failed, and it was not.
    let (theirs, ours) = (provider.local_addr(), member.mesh.local_addr());
    provider.node().block_peer(ours);
    let until = Instant::now() + WAIT;
    let id = member.mesh.node_id();
    while provider.node().subnet_context_for(id).is_some() {
        assert!(Instant::now() < until, "no failure verdict from {theirs}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    provider.node().unblock_peer(&ours);
    while provider.node().subnet_context_for(id).is_none() {
        assert!(Instant::now() < until, "still out");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(
        member.mesh.node().peer_session_id(at),
        session,
        "one session"
    );
    assert_eq!(call(&member).await.expect("inside again"), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn staying_in_a_subnet_gives_nobody_what_they_may_not_have() {
    let org = Org::new();
    let provider = org.member(1).await.mesh;
    let (_served, ran) = serve(&provider, vec![org.at(DYNAMICS)]);
    let member = org.member(2).await;
    join(&member, &provider).await;
    let (at, stay) = (provider.node_id(), &member.mesh);

    // Issued for another subnet, and by a root the provider does not know.
    let elsewhere = credentials(&org.subnets, &member, APPS);
    let stranger = EntityKeypair::generate();
    let unknown = credentials(&stranger, &member, DYNAMICS);
    let claims = [
        (elsewhere, org.at(DYNAMICS)),
        (unknown, under(&stranger, DYNAMICS)),
    ];
    for (set, subnet) in claims {
        stay.stay_in_subnet(&set, subnet).expect("well formed");
        let answer = stay.wait_in_subnet(at, WAIT).await;
        let refused = matches!(answer, Err(SubnetAdmissionError::Refused(_)));
        assert!(refused, "{answer:?}");
        assert!(is_refused(&member).await);
    }
    assert_eq!(ran.load(Ordering::Relaxed), 0);

    let inside = credentials(&org.subnets, &member, DYNAMICS);
    let stays = stay.stay_in_subnet(&inside, org.at(DYNAMICS));
    stays.expect("well formed");
    assert_eq!(call(&member).await.expect("inside"), 2);
    assert!(stay.leave_subnet().await);
    assert!(is_refused(&member).await, "it left");
    assert!(!stay.leave_subnet().await, "once");
}

/// An attempt that is under way when the node leaves does not bring it back in.
///
/// RED against withdrawing without waiting for it: the presentation reached the
/// provider after the withdrawal, and the node was in for the whole session.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_that_left_is_out_whatever_was_under_way() {
    let org = Org::new();
    let provider = org.member(1).await.mesh;
    let member = org.member(2).await;
    let (_served, _) = serve(&provider, vec![org.at(DYNAMICS)]);
    join(&member, &provider).await;
    let inside = credentials(&org.subnets, &member, DYNAMICS);
    let id = member.mesh.node_id();
    let is_in = || provider.node().subnet_context_for(id).is_some();
    for n in 0..60 {
        let stays = member.mesh.stay_in_subnet(&inside, org.at(DYNAMICS));
        stays.expect("well formed");
        // Leave at every point of the exchange, which takes under 2 ms.
        tokio::time::sleep(Duration::from_micros(n * 40)).await;
        assert!(member.mesh.leave_subnet().await);
        assert!(!is_in(), "still in, {n}");
        tokio::time::sleep(Duration::from_millis(5)).await;
        assert!(!is_in(), "in again, {n}");
    }
}

/// Going elsewhere means leaving, also for a peer that refuses the new place.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_that_goes_elsewhere_leaves_where_it_was() {
    let org = Org::new();
    let provider = org.member(1).await.mesh;
    let member = org.member(2).await;
    let (_served, _) = serve(&provider, vec![org.at(DYNAMICS)]);
    join(&member, &provider).await;
    let (at, stay) = (provider.node_id(), &member.mesh);
    let is_at = || {
        let context = provider.node().subnet_context_for(stay.node_id());
        context.map(|context| context.attachment)
    };
    let stranger = EntityKeypair::generate();
    let inside = credentials(&org.subnets, &member, DYNAMICS);
    let apps = credentials(&org.subnets, &member, APPS);
    let unknown = credentials(&stranger, &member, APPS);

    stay.stay_in_subnet(&inside, org.at(DYNAMICS))
        .expect("well formed");
    stay.wait_in_subnet(at, WAIT).await.expect("inside");
    stay.stay_in_subnet(&unknown, under(&stranger, APPS))
        .expect("well formed");
    let refused = stay.wait_in_subnet(at, WAIT).await;
    assert!(refused.is_err(), "the provider does not know that root");
    assert_eq!(is_at(), None, "it kept the node where it was");
    assert!(is_refused(&member).await);

    // However quickly it changes its mind, the last wish counts.
    for n in 0..40 {
        let wishes = [(&inside, DYNAMICS), (&apps, APPS)];
        for (set, path) in wishes {
            stay.stay_in_subnet(set, org.at(path)).expect("well formed");
            tokio::time::sleep(Duration::from_micros(n * 50)).await;
        }
        stay.wait_in_subnet(at, WAIT).await.expect("in the apps");
        tokio::time::sleep(Duration::from_millis(5)).await;
        assert_eq!(is_at(), Some(TopologySubnetId::new(APPS)), "{n}");
    }
}

/// A floor drops everybody's attachment under its authority, and is about one
/// scope or one generation. Who it is not about is back at once, on the same
/// session, and who it is about stays out.
///
/// RED before the provider told them: they thought they were in, asked for
/// nothing, and were refused until they reconnected.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_revocation_locks_out_only_whom_it_is_about() {
    let org = Org::new();
    let provider = org.member(1).await.mesh;
    let (_served, _) = serve(&provider, vec![org.at(CHASSIS), org.at(APPS)]);
    let (spared, meant) = (org.member(2).await, org.member(3).await);
    let mut sessions = Vec::new();
    for (member, path) in [(&spared, DYNAMICS), (&meant, APPS)] {
        join(member, &provider).await;
        let set = credentials(&org.subnets, member, path);
        let stays = member.mesh.stay_in_subnet(&set, org.at(path));
        stays.expect("well formed");
        let at = provider.node_id();
        member.mesh.wait_in_subnet(at, WAIT).await.expect("inside");
        assert_eq!(call(member).await.expect("inside"), 2);
        sessions.push(member.mesh.node().peer_session_id(at));
    }
    for revision in 1..=3 {
        let now = unix_now_secs();
        let floor =
            SubnetRevocationFloor::try_issue(&org.subnets, org.at(APPS), 0, 9, revision, now);
        let floor = floor.expect("a floor");
        let raised = provider.node().apply_subnet_floor(&floor);
        assert_eq!(raised.expect("applied"), revision == 1, "one floor");
        let id = spared.mesh.node_id();
        let until = Instant::now() + WAIT;
        while provider.node().subnet_context_for(id).is_none() {
            assert!(Instant::now() < until, "locked out");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(call(&spared).await.expect("still inside"), 2);
        assert!(is_refused(&meant).await, "revoked");
    }
    let at = provider.node_id();
    let now = [&spared, &meant].map(|member| member.mesh.node().peer_session_id(at));
    assert_eq!(sessions, now, "nobody reconnected");
}

/// Credentials are renewed first and the old ones revoked then. The floor drops
/// the attachment made with the new ones as well, and the node comes back with
/// them on the same session.
///
/// RED before the provider told it: it was refused until it reconnected.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn revoking_what_a_node_has_replaced_does_not_lock_it_out() {
    let org = Org::new();
    let provider = org.member(1).await.mesh;
    let (_served, _) = serve(&provider, vec![org.at(DYNAMICS)]);
    let member = org.member(2).await;
    join(&member, &provider).await;
    let (at, id) = (provider.node_id(), member.mesh.node_id());
    let renewed = credentials_of(2, &org.subnets, &member, DYNAMICS);
    let stays = member.mesh.stay_in_subnet(&renewed, org.at(DYNAMICS));
    stays.expect("well formed");
    member.mesh.wait_in_subnet(at, WAIT).await.expect("inside");
    let session = member.mesh.node().peer_session_id(at);

    let revoke = |generation, revision| {
        let subject = member.mesh.node().entity_id().clone();
        let (rights, now) = (SubnetRights::ATTACH, unix_now_secs());
        let scope = org.at(DYNAMICS);
        let floor = SubnetSubjectFloor::try_issue(
            &org.subnets,
            scope,
            0,
            subject,
            rights,
            generation,
            revision,
            now,
        );
        let floor = floor.expect("a floor");
        assert!((provider.node().apply_subnet_subject_floor(&floor)).expect("applied"));
    };
    revoke(2, 1);
    let until = Instant::now() + WAIT;
    while provider.node().subnet_context_for(id).is_none() {
        assert!(Instant::now() < until, "locked out");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(call(&member).await.expect("inside again"), 2);
    assert_eq!(member.mesh.node().peer_session_id(at), session);

    // It is told that these are gone too, and does not get in with them.
    revoke(3, 2);
    let refused = async {
        while !matches!(
            member.mesh.wait_in_subnet(at, WAIT).await,
            Err(SubnetAdmissionError::Refused(_))
        ) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    (tokio::time::timeout(WAIT, refused).await).expect("it learns of it");
    assert!(is_refused(&member).await, "revoked");
}

/// A call that waits for the attachment ends when it is cancelled.
///
/// RED when the wait came before the call could be cancelled: 150 ms, until the
/// first question to the provider had no answer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_call_that_waits_to_be_inside_can_be_cancelled() {
    let org = Org::new();
    let provider = org.member(1).await.mesh;
    let member = org.member(2).await;
    let (_served, ran) = serve(&provider, vec![org.at(DYNAMICS)]);
    join(&member, &provider).await;
    let inside = credentials(&org.subnets, &member, DYNAMICS);
    // So that the attachment takes as long as it may.
    provider.node().block_peer(member.mesh.local_addr());
    let stays = member.mesh.stay_in_subnet(&inside, org.at(DYNAMICS));
    stays.expect("well formed");

    let client = &member.client;
    let token = client.reserve_cancel_token();
    let began = Instant::now();
    let calls = client.call_bytes_deadline(SERVICE, "1".into(), 0, token);
    let cancels = async {
        tokio::time::sleep(Duration::from_millis(20)).await;
        client.cancel(token);
    };
    let (answer, ()) = tokio::join!(calls, cancels);
    let took = began.elapsed();
    assert!(
        matches!(answer, Err(OrgSdkError::Rpc(RpcError::Cancelled))),
        "{answer:?}"
    );
    assert!(took < Duration::from_millis(100), "after {took:?}");
    assert_eq!(ran.load(Ordering::Relaxed), 0);
}
