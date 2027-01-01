//! OSDK S1 witnesses — the authority decision behind `org.call`.
//!
//! Tier note: these exercise the REAL private-discovery store (envelopes are
//! built by the canonical builders and admitted through the real
//! `verify_scoped_ingest` path), the real credential predicates, and the real
//! intent construction — everything `call` does before the network. The live
//! two-node traversal of `verify_org_admission` is S3.

use std::sync::Arc;

use net::adapter::net::behavior::capability::{CapabilityAnnouncement, CapabilitySet};
use net::adapter::net::behavior::org_scoped_ann::ScopedCapabilityAnnouncement;
use net::adapter::net::identity::EntityKeypair;

use super::call::Mode;
use super::credentials::OrgCredentials;
use super::error::{OrgCredentialError, OrgDiscoveryError};
use super::tests::{belonging, cap, discover_grant, mesh_with_authority, org_a, org_b};
use super::types::*;
use super::{OrgClient, OrgSdkError};
use crate::identity::Identity;
use crate::mesh::Mesh;

// ---------------------------------------------------------------------------
// Fixtures
// ---------------------------------------------------------------------------

/// A compact capability descriptor. An owner envelope legitimately carries
/// several tags; a granted envelope carries exactly one (bound to its grant).
fn descriptor(tags: &[&str]) -> Vec<u8> {
    let mut caps = CapabilitySet::new();
    for t in tags {
        caps = caps.add_tag(*t);
    }
    caps.to_bytes_compact()
}

fn far_future() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_secs()
        + 3600
}

/// Duplicate an audience secret the way a second holder would obtain it: by
/// loading the same 0600 config file.
fn copy_secret(s: &OrgAudienceSecret) -> OrgAudienceSecret {
    OrgAudienceSecret::decode_config(&s.encode_config()).expect("decode config")
}

/// Model a live direct session to `provider`: its identity pin AND a session.
/// The pin alone is not reachability (OLB-01): it outlives an evicted session.
fn make_direct(mesh: &Mesh, provider: &net::adapter::net::identity::EntityId) {
    mesh.node()
        .test_pin_peer_entity(provider.node_id(), provider.clone());
    mesh.node().test_install_session(provider.node_id(), 1);
}

/// Inject an OWNER-scoped announcement from a same-org provider, through the
/// real ingest path (outer signature, owner cert, audience selection, AEAD,
/// descriptor validation all run).
fn inject_owner_envelope(mesh: &Mesh, owner: &OrgKeypair, provider: &EntityKeypair, tags: &[&str]) {
    let authority = mesh.node().node_authority().expect("authority");
    let cert = OrgMembershipCert::try_issue(owner, provider.entity_id().clone(), 1, 3600)
        .expect("provider cert");
    let env = ScopedCapabilityAnnouncement::build_owner(
        provider,
        owner.org_id(),
        cert,
        authority.audience.audience_handle,
        authority.audience.discovery_key(),
        1,
        far_future(),
        &descriptor(tags),
    )
    .expect("owner envelope");
    mesh.node()
        .ingest_scoped_announcement_for_test(&env.to_bytes());
}

/// Inject a GRANTED envelope from a provider owned by the issuing org.
fn inject_granted_envelope(
    mesh: &Mesh,
    issuer: &OrgKeypair,
    provider: &EntityKeypair,
    grant: &OrgCapabilityGrant,
    secret: &OrgAudienceSecret,
    tag: &str,
) {
    let cert = OrgMembershipCert::try_issue(issuer, provider.entity_id().clone(), 1, 3600)
        .expect("provider cert");
    let env = ScopedCapabilityAnnouncement::build_granted(
        provider,
        issuer.org_id(),
        cert,
        grant.grant_id,
        secret.audience_handle,
        secret.discovery_key(),
        1,
        far_future(),
        &descriptor(&[tag]),
    )
    .expect("granted envelope");
    mesh.node()
        .ingest_scoped_announcement_for_test(&env.to_bytes());
}

fn bind(
    mesh: &Mesh,
    a: &OrgKeypair,
    identity: &Identity,
    held: Vec<(OrgCapabilityGrant, Option<OrgAudienceSecret>)>,
) -> OrgClient {
    let (cert, dg) = belonging(a, identity.entity_id());
    let mut grants = Vec::new();
    let mut secrets = Vec::new();
    for (g, s) in held {
        grants.push(g);
        if let Some(s) = s {
            secrets.push(s);
        }
    }
    let creds = OrgCredentials::new(cert, dg, grants, secrets).expect("assembles");
    mesh.org(creds).expect("binds")
}

// ---------------------------------------------------------------------------
// Intent equality — the facade builds exactly the proof a hand-written caller
// would, for both modes.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn plan_builds_the_canonical_same_org_intent() {
    let a = org_a();
    let (mesh, identity, dir) = mesh_with_authority("plan-same-org", Some(&a)).await;
    let provider = EntityKeypair::generate();
    inject_owner_envelope(
        &mesh,
        &a,
        &provider,
        &["nrpc:internal.reindex", "nrpc:other"],
    );

    let client = bind(&mesh, &a, &identity, vec![]);
    let capability = cap("nrpc:internal.reindex");
    let (candidates, considered) = client
        .authorized_candidates(&capability)
        .expect("authority decision");

    assert_eq!(considered, 1, "one owner-private candidate");
    assert_eq!(candidates.len(), 1);
    assert_eq!(&candidates[0].provider, provider.entity_id());
    assert_eq!(candidates[0].mode, Mode::SameOrg);

    let intent = client.intent_for(&candidates[0]);
    // All nine fields.
    assert_eq!(intent.caller.entity_id(), identity.entity_id());
    assert_eq!(&intent.membership, client.membership());
    assert_eq!(&intent.dispatcher, client.dispatcher());
    assert!(
        intent.capability_grant.is_none(),
        "OwnerDelegated admission refuses an unexpected capability grant"
    );
    assert_eq!(intent.acting_org, a.org_id());
    assert_eq!(intent.provider_owner_org, a.org_id());
    assert_eq!(&intent.provider, provider.entity_id());
    assert_eq!(intent.capability, capability);
    assert_eq!(intent.proof_ttl_secs, 15, "half of what a provider accepts");
    let _ = std::fs::remove_dir_all(&dir);
}

/// The clocks of a caller and a provider that allows for no difference may be
/// seconds apart, either way.
///
/// RED against a proof that is good for the longest a provider accepts: a caller
/// 20 ms ahead was refused.
#[tokio::test]
async fn a_call_allows_for_clocks_that_differ() {
    const SECOND: u64 = 1_000_000_000;
    let at = 1_700_000_000 * SECOND;
    let org = org_a();
    let caller = EntityKeypair::generate();
    let member = caller.entity_id().clone();
    let capability = CapabilityAuthorityId::for_tag("nrpc:svc");
    let proof = net::adapter::net::behavior::org_call::OrgCallProof::sign_for_call(
        &caller,
        OrgMembershipCert::try_issue(&org, member.clone(), 1, 3_600).expect("membership"),
        OrgDispatcherGrant::try_issue(&org, member, DispatcherScope::Exact(capability), 3_600)
            .expect("dispatcher"),
        None,
        org.org_id(),
        org.org_id(),
        EntityKeypair::generate().entity_id().clone(),
        1,
        capability,
        at + super::call::DEFAULT_PROOF_TTL_SECS * SECOND,
        [0; 32],
    );
    for ahead in [SECOND / 50, SECOND, 14 * SECOND] {
        assert_eq!(proof.check_expiry_at(at - ahead, 0), Ok(()));
        assert_eq!(proof.check_expiry_at(at + ahead, 0), Ok(()));
    }
}

#[tokio::test]
async fn plan_builds_the_canonical_cross_org_intent() {
    let (a, b) = (org_a(), org_b());
    let (mesh, identity, dir) = mesh_with_authority("plan-cross-org", Some(&a)).await;
    let provider = EntityKeypair::generate();
    let (grant, secret) = discover_grant(&b, a.org_id(), cap("nrpc:customer.read"), 3600);
    let secret_copy = copy_secret(&secret);

    let client = bind(&mesh, &a, &identity, vec![(grant.clone(), Some(secret))]);
    inject_granted_envelope(
        &mesh,
        &b,
        &provider,
        &grant,
        &secret_copy,
        "nrpc:customer.read",
    );

    let capability = cap("nrpc:customer.read");
    let (candidates, considered) = client
        .authorized_candidates(&capability)
        .expect("authority decision");
    assert_eq!(considered, 1);
    assert_eq!(candidates.len(), 1, "one authorized cross-org target");
    assert_eq!(candidates[0].mode, Mode::Granted(Box::new(grant.clone())));

    let intent = client.intent_for(&candidates[0]);
    assert_eq!(
        intent.capability_grant.as_ref(),
        Some(&grant),
        "the matched grant rides the proof"
    );
    assert_eq!(intent.acting_org, a.org_id());
    assert_eq!(
        intent.provider_owner_org,
        b.org_id(),
        "the provider's owner org is the grant's ISSUER"
    );
    assert_eq!(&intent.provider, provider.entity_id());
    let _ = std::fs::remove_dir_all(&dir);
}

// ---------------------------------------------------------------------------
// Private-only discovery
// ---------------------------------------------------------------------------

/// A capability present ONLY on the plaintext plane is invisible to the facade:
/// no public ownership projection, no plaintext fallback.
#[tokio::test]
async fn the_public_plane_is_never_consulted() {
    let a = org_a();
    let (mesh, identity, dir) = mesh_with_authority("plan-private-only", Some(&a)).await;
    let provider = EntityKeypair::generate();

    let caps = CapabilitySet::new().add_tag("nrpc:public.svc");
    let ann = CapabilityAnnouncement::new(
        provider.entity_id().node_id(),
        provider.entity_id().clone(),
        1,
        caps,
    );
    mesh.node().test_inject_capability_announcement(ann);
    assert!(
        !mesh.node().find_service_nodes("public.svc").is_empty(),
        "the public plane really does carry it"
    );

    let client = bind(&mesh, &a, &identity, vec![]);
    let (candidates, considered) = client
        .authorized_candidates(&cap("nrpc:public.svc"))
        .expect("authority decision");
    assert_eq!(considered, 0, "a public announcement is not a candidate");
    assert!(candidates.is_empty());
    let _ = std::fs::remove_dir_all(&dir);
}

/// The owner plane announces every owner-scoped tag a provider serves, so a
/// record is not by itself an answer about one capability.
#[tokio::test]
async fn an_owner_record_matches_only_the_capability_it_declares() {
    let a = org_a();
    let (mesh, identity, dir) = mesh_with_authority("plan-owner-tag", Some(&a)).await;
    let provider = EntityKeypair::generate();
    inject_owner_envelope(&mesh, &a, &provider, &["nrpc:internal.reindex"]);

    let client = bind(&mesh, &a, &identity, vec![]);
    assert_eq!(
        client
            .authorized_candidates(&cap("nrpc:internal.reindex"))
            .expect("decision")
            .1,
        1
    );
    assert_eq!(
        client
            .authorized_candidates(&cap("nrpc:not.declared"))
            .expect("decision")
            .1,
        0,
        "a different tag on the same provider is not a candidate"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

// ---------------------------------------------------------------------------
// Authority relation
// ---------------------------------------------------------------------------

/// DISCOVER resolves the provider; invoking still needs INVOKE. Refused
/// LOCALLY, without spending a provider round trip.
#[tokio::test]
async fn a_discover_only_grant_resolves_but_cannot_invoke() {
    let (a, b) = (org_a(), org_b());
    let (mesh, identity, dir) = mesh_with_authority("plan-discover-only", Some(&a)).await;
    let provider = EntityKeypair::generate();
    let (grant, secret) = OrgCapabilityGrant::try_issue(
        &b,
        a.org_id(),
        cap("nrpc:customer.read"),
        GrantRights::DISCOVER,
        GrantTargetScope::AnyNodeOwnedBy(b.org_id()),
        3600,
    )
    .expect("discover-only grant");
    let secret = secret.expect("discover mints a secret");
    let secret_copy = copy_secret(&secret);

    let client = bind(&mesh, &a, &identity, vec![(grant.clone(), Some(secret))]);
    inject_granted_envelope(
        &mesh,
        &b,
        &provider,
        &grant,
        &secret_copy,
        "nrpc:customer.read",
    );

    let (candidates, considered) = client
        .authorized_candidates(&cap("nrpc:customer.read"))
        .expect("authority decision");
    assert_eq!(considered, 1, "discovery DID resolve the provider");
    assert!(
        candidates.is_empty(),
        "but DISCOVER alone is never invocation authority"
    );

    let err = client
        .plan("customer.read", 0)
        .expect_err("no invoke authority");
    assert!(
        matches!(
            err,
            OrgSdkError::Discovery(OrgDiscoveryError::NoAuthorizedProvider { considered: 1, .. })
        ),
        "got {err:?}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// A client with a partner's grant reaches both organizations, and `toward` keeps
/// it to the one that is named, also where that leaves nobody.
#[tokio::test]
async fn toward_keeps_a_call_to_the_named_organization() {
    let (a, b) = (org_a(), org_b());
    let (mesh, identity, dir) = mesh_with_authority("plan-toward", Some(&a)).await;
    let (ours, theirs) = (EntityKeypair::generate(), EntityKeypair::generate());
    let (grant, secret) = OrgCapabilityGrant::try_issue(
        &b,
        a.org_id(),
        cap("nrpc:customer.read"),
        GrantRights::DISCOVER.union(GrantRights::INVOKE),
        GrantTargetScope::AnyNodeOwnedBy(b.org_id()),
        3600,
    )
    .expect("grant");
    let secret = secret.expect("discover mints a secret");
    let copy = copy_secret(&secret);
    let client = bind(&mesh, &a, &identity, vec![(grant.clone(), Some(secret))]);
    let (to_a, to_b) = (client.toward(a.org_id()), client.toward(b.org_id()));
    let reach = |client: &OrgClient| {
        let r = client.reach("customer.read").expect("reach");
        (r.found, r.callable, r.connected)
    };

    inject_owner_envelope(&mesh, &a, &ours, &["nrpc:customer.read"]);
    make_direct(&mesh, ours.entity_id());
    assert_eq!((reach(&to_a), reach(&to_b)), ((1, 1, 1), (0, 0, 0)));
    // Ours is ready, and still no answer to a call for theirs.
    let nobody = to_b.plan("customer.read", 0).expect_err("nobody there");
    assert!(
        matches!(
            nobody,
            OrgSdkError::Discovery(OrgDiscoveryError::NoAuthorizedProvider { considered: 0, .. })
        ),
        "got {nobody:?}"
    );

    inject_granted_envelope(&mesh, &b, &theirs, &grant, &copy, "nrpc:customer.read");
    assert_eq!(reach(&to_b), (1, 1, 0), "found, and not connected");
    make_direct(&mesh, theirs.entity_id());
    assert_eq!(
        (reach(&client), reach(&to_a), reach(&to_b)),
        ((2, 2, 2), (1, 1, 1), (1, 1, 1))
    );
    for _ in 0..8 {
        let planned = |client: &OrgClient| client.plan("customer.read", 0).expect("plan");
        let (own, granted) = (planned(&to_a), planned(&to_b));
        assert_eq!(&own.provider, ours.entity_id());
        assert!(own.capability_grant.is_none());
        assert_eq!(&granted.provider, theirs.entity_id());
        assert_eq!(granted.provider_owner_org, b.org_id());
        assert!(granted.capability_grant.is_some());
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// Two grants that both satisfy the relation are an error, never a silent pick.
#[tokio::test]
async fn overlapping_grants_are_an_ambiguity_error() {
    let (a, b) = (org_a(), org_b());
    let (mesh, identity, dir) = mesh_with_authority("plan-ambiguous", Some(&a)).await;
    let provider = EntityKeypair::generate();
    let capability = cap("nrpc:customer.read");

    // A wide AnyNodeOwnedBy grant (which also carries the discovery audience)
    // and an ExactNode grant for the same capability: both cover this provider.
    let (wide, wide_secret) = discover_grant(&b, a.org_id(), capability, 3600);
    let (exact, none) = OrgCapabilityGrant::try_issue(
        &b,
        a.org_id(),
        capability,
        GrantRights::INVOKE,
        GrantTargetScope::ExactNode(provider.entity_id().clone()),
        3600,
    )
    .expect("exact grant");
    assert!(none.is_none(), "INVOKE-only mints no audience material");
    let wide_copy = copy_secret(&wide_secret);

    let client = bind(
        &mesh,
        &a,
        &identity,
        vec![(wide.clone(), Some(wide_secret)), (exact, None)],
    );
    inject_granted_envelope(
        &mesh,
        &b,
        &provider,
        &wide,
        &wide_copy,
        "nrpc:customer.read",
    );

    let err = client
        .authorized_candidates(&capability)
        .expect_err("must refuse");
    match err {
        OrgSdkError::Credentials(OrgCredentialError::AmbiguousCapabilityGrant {
            grant_ids,
            ..
        }) => assert_eq!(grant_ids.len(), 2),
        other => panic!("got {other:?}"),
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// A grant that does not cover this exact provider does not authorize it.
#[tokio::test]
async fn a_grant_whose_target_scope_excludes_the_provider_does_not_authorize() {
    let (a, b) = (org_a(), org_b());
    let (mesh, identity, dir) = mesh_with_authority("plan-target-scope", Some(&a)).await;
    let provider = EntityKeypair::generate();
    let elsewhere = EntityKeypair::generate();
    let capability = cap("nrpc:customer.read");

    // Discovery audience covers any B node; the INVOKE grant names a DIFFERENT
    // exact node, so this provider resolves but is not invocable.
    let (wide, wide_secret) = OrgCapabilityGrant::try_issue(
        &b,
        a.org_id(),
        capability,
        GrantRights::DISCOVER,
        GrantTargetScope::AnyNodeOwnedBy(b.org_id()),
        3600,
    )
    .expect("discover grant");
    let wide_secret = wide_secret.expect("secret");
    let (exact_other, _) = OrgCapabilityGrant::try_issue(
        &b,
        a.org_id(),
        capability,
        GrantRights::INVOKE,
        GrantTargetScope::ExactNode(elsewhere.entity_id().clone()),
        3600,
    )
    .expect("exact grant elsewhere");
    let wide_copy = copy_secret(&wide_secret);

    let client = bind(
        &mesh,
        &a,
        &identity,
        vec![(wide.clone(), Some(wide_secret)), (exact_other, None)],
    );
    inject_granted_envelope(
        &mesh,
        &b,
        &provider,
        &wide,
        &wide_copy,
        "nrpc:customer.read",
    );

    let (candidates, considered) = client
        .authorized_candidates(&capability)
        .expect("authority decision");
    assert_eq!(considered, 1, "resolved");
    assert!(candidates.is_empty(), "but not covered by any INVOKE grant");
    let _ = std::fs::remove_dir_all(&dir);
}

// ---------------------------------------------------------------------------
// Selection, reachability, and the stage-3 recheck
// ---------------------------------------------------------------------------

#[tokio::test]
async fn selection_is_deterministic_lowest_provider_id() {
    let a = org_a();
    let (mesh, identity, dir) = mesh_with_authority("plan-determinism", Some(&a)).await;
    let p1 = EntityKeypair::generate();
    let p2 = EntityKeypair::generate();
    inject_owner_envelope(&mesh, &a, &p1, &["nrpc:internal.reindex"]);
    inject_owner_envelope(&mesh, &a, &p2, &["nrpc:internal.reindex"]);

    let client = bind(&mesh, &a, &identity, vec![]);
    let capability = cap("nrpc:internal.reindex");
    let expected = std::cmp::min(p1.entity_id().clone(), p2.entity_id().clone());

    for _ in 0..5 {
        let (candidates, considered) = client
            .authorized_candidates(&capability)
            .expect("authority decision");
        assert_eq!(considered, 2);
        assert_eq!(candidates.len(), 2);
        assert_eq!(
            candidates[0].provider, expected,
            "lowest entity id wins, every time"
        );
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// OLB-1 selection surface: direct reachability now rides each
/// `AuthorizedOrgCandidate`, and `plan` selects the first *directly reachable*
/// authorized provider in deterministic order — not merely the first authorized
/// one. Here the reachable provider sorts LATER, so a selector that ignored
/// reachability (or dropped the flag in the factoring) would pick the wrong
/// provider or wrongly report `ProviderNotDirect`.
#[tokio::test]
async fn selection_prefers_a_direct_provider_over_an_earlier_indirect_one() {
    let a = org_a();
    let (mesh, identity, dir) = mesh_with_authority("plan-direct-pref", Some(&a)).await;
    let p1 = EntityKeypair::generate();
    let p2 = EntityKeypair::generate();
    inject_owner_envelope(&mesh, &a, &p1, &["nrpc:internal.reindex"]);
    inject_owner_envelope(&mesh, &a, &p2, &["nrpc:internal.reindex"]);

    // Pin a live direct session to whichever provider sorts LATER, leaving the
    // lower-EntityId provider authorized but indirect.
    let (lower, higher) = if p1.entity_id() < p2.entity_id() {
        (&p1, &p2)
    } else {
        (&p2, &p1)
    };
    make_direct(&mesh, higher.entity_id());

    let client = bind(&mesh, &a, &identity, vec![]);
    let capability = cap("nrpc:internal.reindex");

    // Both authorized, deterministic order, exactly one direct — the later one.
    let (candidates, _) = client
        .authorized_candidates(&capability)
        .expect("authority decision");
    assert_eq!(candidates.len(), 2);
    assert_eq!(
        &candidates[0].provider,
        lower.entity_id(),
        "sorted lowest-first"
    );
    assert!(!candidates[0].direct, "the lower provider has no session");
    assert!(candidates[1].direct, "the higher provider is pinned direct");

    // plan selects the direct provider even though it sorts later.
    let intent = client
        .plan("internal.reindex", 0)
        .expect("a directly reachable provider exists");
    assert_eq!(
        &intent.provider,
        higher.entity_id(),
        "direct reachability beats sort order"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// OLB-01: an RTC endpoint closing evicts the peer's session while its
/// unexpired discovery and identity pin remain. Selection read the pin as
/// direct reachability and chose that provider, first in order, over a still
/// connected one: calls failed until cleanup or a reconnect. A pin without a
/// live session is not direct.
#[tokio::test]
async fn a_retained_pin_without_a_live_session_is_not_direct() {
    let a = org_a();
    let (mesh, identity, dir) = mesh_with_authority("plan-pin-no-session", Some(&a)).await;
    let p1 = EntityKeypair::generate();
    let p2 = EntityKeypair::generate();
    inject_owner_envelope(&mesh, &a, &p1, &["nrpc:internal.reindex"]);
    inject_owner_envelope(&mesh, &a, &p2, &["nrpc:internal.reindex"]);
    let (lower, higher) = if p1.entity_id() < p2.entity_id() {
        (&p1, &p2)
    } else {
        (&p2, &p1)
    };
    // The lower provider's session is gone; its pin is retained.
    mesh.node()
        .test_pin_peer_entity(lower.entity_id().node_id(), lower.entity_id().clone());
    make_direct(&mesh, higher.entity_id());

    let client = bind(&mesh, &a, &identity, vec![]);
    let (candidates, _) = client
        .authorized_candidates(&cap("nrpc:internal.reindex"))
        .expect("authority decision");
    assert_eq!(&candidates[0].provider, lower.entity_id());
    assert!(
        !candidates[0].direct,
        "a retained pin without a session is not reachability"
    );
    assert!(candidates[1].direct);
    let intent = client
        .plan("internal.reindex", 0)
        .expect("the connected provider is reachable");
    assert_eq!(&intent.provider, higher.entity_id());
    let _ = std::fs::remove_dir_all(&dir);
}

/// A live end-to-end session routed through a relay is direct in OA2-E0.3's
/// sense: the provider authenticates the session peer, and that is this node.
/// The OLB-01 review fix read it as not direct (`peer_is_direct`, an
/// authenticated UDP adjacency), so a provider reachable only by a
/// `connect_via` session was reported `ProviderNotDirect` and protected calls
/// to it never left (the CLI's protected-workflow tests).
#[tokio::test]
async fn a_routed_end_to_end_session_is_direct() {
    let a = org_a();
    let (mesh, identity, dir) = mesh_with_authority("plan-relayed", Some(&a)).await;
    let p1 = EntityKeypair::generate();
    let p2 = EntityKeypair::generate();
    inject_owner_envelope(&mesh, &a, &p1, &["nrpc:internal.reindex"]);
    inject_owner_envelope(&mesh, &a, &p2, &["nrpc:internal.reindex"]);
    let (lower, higher) = if p1.entity_id() < p2.entity_id() {
        (&p1, &p2)
    } else {
        (&p2, &p1)
    };
    // The lower provider is pinned and live through a routed session only.
    mesh.node()
        .test_pin_peer_entity(lower.entity_id().node_id(), lower.entity_id().clone());
    mesh.node()
        .test_install_routed_session(lower.entity_id().node_id(), 1);
    make_direct(&mesh, higher.entity_id());

    let client = bind(&mesh, &a, &identity, vec![]);
    let (candidates, _) = client
        .authorized_candidates(&cap("nrpc:internal.reindex"))
        .expect("authority decision");
    assert_eq!(&candidates[0].provider, lower.entity_id());
    assert!(
        candidates[0].direct,
        "a routed end-to-end session is a session with the provider"
    );
    assert!(candidates[1].direct);
    let intent = client
        .plan("internal.reindex", 0)
        .expect("the routed provider is reachable");
    assert_eq!(
        &intent.provider,
        lower.entity_id(),
        "first in order, as before the review fix"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// Authorized but unreachable is distinct from nothing authorized: protected
/// RPC is direct-session-only (OA2-E0.3), so the facade does not send a request
/// the provider would deny for relaying.
#[tokio::test]
async fn an_authorized_but_unreachable_provider_is_reported_as_not_direct() {
    let a = org_a();
    let (mesh, identity, dir) = mesh_with_authority("plan-indirect", Some(&a)).await;
    let provider = EntityKeypair::generate();
    inject_owner_envelope(&mesh, &a, &provider, &["nrpc:internal.reindex"]);

    let client = bind(&mesh, &a, &identity, vec![]);
    let err = client.plan("internal.reindex", 0).expect_err("unreachable");
    assert!(
        matches!(
            err,
            OrgSdkError::Discovery(OrgDiscoveryError::ProviderNotDirect { .. })
        ),
        "got {err:?}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn nothing_discovered_reports_zero_considered() {
    let a = org_a();
    let (mesh, identity, dir) = mesh_with_authority("plan-empty", Some(&a)).await;
    let client = bind(&mesh, &a, &identity, vec![]);

    let err = client
        .plan("internal.reindex", 0)
        .expect_err("nothing to call");
    assert!(
        matches!(
            err,
            OrgSdkError::Discovery(OrgDiscoveryError::NoAuthorizedProvider { considered: 0, .. })
        ),
        "got {err:?}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_dispatcher_scope_that_excludes_the_capability_refuses_locally() {
    let a = org_a();
    let (mesh, identity, dir) = mesh_with_authority("plan-scope", Some(&a)).await;
    let provider = EntityKeypair::generate();
    inject_owner_envelope(&mesh, &a, &provider, &["nrpc:internal.reindex"]);

    let cert =
        OrgMembershipCert::try_issue(&a, identity.entity_id().clone(), 1, 3600).expect("cert");
    let dg = OrgDispatcherGrant::try_issue(
        &a,
        identity.entity_id().clone(),
        DispatcherScope::Exact(cap("nrpc:something.else")),
        3600,
    )
    .expect("dg");
    let client = mesh
        .org(OrgCredentials::new(cert, dg, vec![], vec![]).expect("assembles"))
        .expect("binds");

    let err = client
        .plan("internal.reindex", 0)
        .expect_err("out of scope");
    assert!(
        matches!(
            err,
            OrgSdkError::Credentials(OrgCredentialError::DispatcherScopeExcludesCapability { .. })
        ),
        "got {err:?}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// Stage 3: an expired membership refuses at CALL time.
///
/// It also pins the stage boundary: binding does NOT check membership or
/// dispatcher windows (only the installability of DISCOVER audiences), so an
/// already-expired membership binds fine and fails on the first call. Waiting
/// out the window BEFORE binding keeps the witness deterministic — extra delay
/// under load can only strengthen it, never make the credential valid again.
#[tokio::test]
async fn an_expired_membership_refuses_at_call_time() {
    let a = org_a();
    let (mesh, identity, dir) = mesh_with_authority("plan-expired", Some(&a)).await;
    let cert = OrgMembershipCert::try_issue(&a, identity.entity_id().clone(), 1, 1).expect("cert");
    let dg =
        OrgDispatcherGrant::try_issue(&a, identity.entity_id().clone(), DispatcherScope::Any, 3600)
            .expect("dg");
    std::thread::sleep(std::time::Duration::from_millis(1100));

    let client = mesh
        .org(OrgCredentials::new(cert, dg, vec![], vec![]).expect("assembles"))
        .expect("an expired membership still BINDS — windows are a call-time check");

    client
        .check_current()
        .expect_err("but the credentials are not current");
    let err = client.plan("internal.reindex", 0).expect_err("expired");
    assert!(
        matches!(
            err,
            OrgSdkError::Credentials(OrgCredentialError::NotCurrentlyValid { .. })
        ),
        "got {err:?}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// OLB-2A.2: ingesting an owner capability through the real path advances the
/// private-discovery change generations — the read-only poll a reconciler uses to
/// learn that discovery moved, wired end-to-end through the MeshNode accessors.
/// (The destructive delta drain is crate-internal per the OLB-2A closure, so the
/// delta CONTENT is witnessed at the `ScopedDiscoveryState` level in the core.)
#[tokio::test]
async fn ingest_advances_the_private_discovery_generation() {
    let a = org_a();
    let (mesh, _identity, dir) = mesh_with_authority("pd-generation", Some(&a)).await;
    let provider = EntityKeypair::generate();

    assert_eq!(mesh.node().private_discovery_generation(), 0);
    assert_eq!(mesh.node().private_discovery_owner_generation(), 0);

    inject_owner_envelope(&mesh, &a, &provider, &["nrpc:internal.reindex"]);

    assert!(
        mesh.node().private_discovery_generation() >= 1,
        "global generation advanced"
    );
    assert!(
        mesh.node().private_discovery_owner_generation() >= 1,
        "owner generation advanced"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// OLB-2A.3: a scoped-store mutation that changes the visible set WAKES the
/// private-discovery change watch (the push signal a consumer awaits instead of
/// polling), and a no-op (a stale re-ingest) does NOT — the centralized helper
/// only publishes when the generation actually advanced.
#[tokio::test]
async fn a_visible_mutation_wakes_the_watch_and_a_noop_does_not() {
    let a = org_a();
    let (mesh, _identity, dir) = mesh_with_authority("pd-watch", Some(&a)).await;
    let provider = EntityKeypair::generate();

    let mut rx = mesh.node().subscribe_private_discovery_changes();
    assert_eq!(*rx.borrow_and_update(), 0);

    inject_owner_envelope(&mesh, &a, &provider, &["nrpc:internal.reindex"]);
    assert!(
        rx.has_changed().expect("sender alive"),
        "a visible-set change wakes the watch"
    );
    assert!(*rx.borrow_and_update() >= 1);

    // The same envelope again is a stale re-ingest — no visible change, no wake.
    inject_owner_envelope(&mesh, &a, &provider, &["nrpc:internal.reindex"]);
    assert!(
        !rx.has_changed().expect("sender alive"),
        "a no-op mutation must not wake the watch"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// review-pass-3 §17 — candidate order is GLOBAL, not per-plane.
///
/// The OLB-1 sort was red-coupled to nothing: the discovery source
/// (`owner_by_capability: BTreeMap<_, BTreeSet<ScopedKey>>`) already yields
/// ascending-EntityId order WITHIN one scope, and both determinism witnesses put
/// both providers in the SAME owner scope — so deleting the sort left every test
/// passing deterministically. It is load-bearing only ACROSS planes or scopes,
/// which no test constructed; the phase-3 sorted-order reachability sampling was
/// likewise unobservable in any single-threaded test.
///
/// Both relative orderings are driven, so the assertion cannot pass vacuously
/// whichever plane discovery happens to enumerate first: with the sort removed,
/// one of the two arrangements must come back out of order.
#[tokio::test]
async fn candidate_order_is_global_across_the_owner_and_grant_planes() {
    for grant_provider_sorts_lower in [true, false] {
        let (a, b) = (org_a(), org_b());
        let label = if grant_provider_sorts_lower {
            "plan-cross-plane-grant-lo"
        } else {
            "plan-cross-plane-owner-lo"
        };
        let (mesh, identity, dir) = mesh_with_authority(label, Some(&a)).await;
        let tag = "nrpc:customer.read";

        // Pick the pair so the required plane holds the LOWER EntityId.
        let (owner_provider, grant_provider) = loop {
            let owner = EntityKeypair::generate();
            let granted = EntityKeypair::generate();
            if (granted.entity_id() < owner.entity_id()) == grant_provider_sorts_lower {
                break (owner, granted);
            }
        };

        let (grant, secret) = discover_grant(&b, a.org_id(), cap(tag), 3600);
        let secret_copy = copy_secret(&secret);
        let client = bind(&mesh, &a, &identity, vec![(grant.clone(), Some(secret))]);
        inject_owner_envelope(&mesh, &a, &owner_provider, &[tag]);
        inject_granted_envelope(&mesh, &b, &grant_provider, &grant, &secret_copy, tag);

        let (candidates, _) = client
            .authorized_candidates(&cap(tag))
            .expect("authority decision");
        assert_eq!(
            candidates.len(),
            2,
            "{label}: one candidate from each plane"
        );
        assert!(
            candidates.iter().any(|c| matches!(c.mode, Mode::SameOrg)),
            "{label}: the owner plane really is represented"
        );
        assert!(
            candidates
                .iter()
                .any(|c| matches!(c.mode, Mode::Granted(_))),
            "{label}: and so is the grant plane"
        );
        assert!(
            candidates[0].provider.as_bytes() < candidates[1].provider.as_bytes(),
            "{label}: candidates must be in GLOBAL ascending EntityId order — \
             per-plane discovery order is not a total order",
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}

// ---------------------------------------------------------------------------
// OLB-2B.3d-pre — the coherent cold plan
//
// The capture's structural properties (one store section, the epoch re-check,
// the two fail-closed refusals) are witnessed on the node in
// `org_routing_wiring_tests`. These four are the ones that need REAL rows and a
// REAL bound client: that the capture serves exactly what the live plane seams
// serve, that each component of the captured authority identity is actually
// compared, and that a moved authority mints nothing.
// ---------------------------------------------------------------------------

/// The capture is a COHERENCE change, not a discovery change: for the same
/// capability and the same held grant it serves exactly the rows the live
/// per-plane seams serve.
///
/// This is the drift guard for having two entry shapes over one store. A capture
/// that skipped the revocation floors, or applied a weaker grant-row predicate,
/// would be MORE permissive than the seam it replaced — and every candidate
/// count in the suite would still look right.
#[tokio::test]
async fn the_cold_capture_serves_exactly_what_the_live_plane_seams_serve() {
    let a = org_a();
    let b = org_b();
    let (mesh, identity, dir) = mesh_with_authority("cold-capture-planes", Some(&a)).await;
    let own = EntityKeypair::generate();
    let foreign = EntityKeypair::generate();
    let tag = "nrpc:customer.read";
    let capability = cap(tag);

    inject_owner_envelope(&mesh, &a, &own, &[tag]);
    let (grant, secret) = discover_grant(&b, a.org_id(), capability, 3600);
    let grant_id = grant.grant_id;
    let secret_copy = copy_secret(&secret);
    // Bind FIRST: a granted envelope is only admissible while the consumer
    // audience is installed, which is what the bind's lease does.
    let client = bind(&mesh, &a, &identity, vec![(grant.clone(), Some(secret))]);
    inject_granted_envelope(&mesh, &b, &foreign, &grant, &secret_copy, tag);

    let capture = client.capture_private(&capability).expect("capture");
    let owner_live: Vec<_> = mesh
        .node()
        .owner_private_capability_providers(&capability)
        .into_iter()
        .map(|p| p.provider)
        .collect();
    let granted_live: Vec<_> = mesh
        .node()
        .granted_capability_providers(&grant_id)
        .into_iter()
        .map(|p| p.provider)
        .collect();
    assert_eq!(owner_live.len(), 1, "precondition: one owner-plane row");
    assert_eq!(granted_live.len(), 1, "precondition: one grant-plane row");
    assert_eq!(
        capture
            .owner_providers()
            .iter()
            .map(|p| p.provider.clone())
            .collect::<Vec<_>>(),
        owner_live,
        "the capture's owner plane must be exactly the live seam's"
    );
    assert_eq!(
        capture
            .granted_providers(&grant_id)
            .iter()
            .map(|p| p.provider.clone())
            .collect::<Vec<_>>(),
        granted_live,
        "the capture's grant plane must be exactly the live seam's — same store \
         query, same floors, same installed-grant predicate"
    );
    assert!(
        capture.granted_providers(&[0x77u8; 32]).is_empty(),
        "a grant the capture was not asked about contributes nothing"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// A real revocation floor raise supersedes the capture it preceded, so the plan
/// will not mint under it.
///
/// End-to-end and honest about its coupling: on this path the raise advances the
/// routing epoch as well as the floor generation, so this witness proves the
/// TRANSITION is caught, not which component caught it. The floor generation is
/// witnessed on its own by
/// `org_routing_wiring_tests::a_captured_stamp_compares_the_revocation_floor_generation`,
/// which is where the epoch can be held equal.
///
/// Carries the adjacent control: before the raise the same stamp compares
/// CURRENT, so this cannot be satisfied by a stamp that never matches.
#[tokio::test]
async fn a_raised_revocation_floor_supersedes_the_capture_it_preceded() {
    let a = org_a();
    let (mesh, identity, dir) = mesh_with_authority("cold-floor", Some(&a)).await;
    let provider = EntityKeypair::generate();
    let tag = "nrpc:internal.reindex";
    inject_owner_envelope(&mesh, &a, &provider, &[tag]);
    let client = bind(&mesh, &a, &identity, vec![]);
    let capability = cap(tag);

    let capture = client.capture_private(&capability).expect("capture");
    assert!(
        mesh.node()
            .org_cold_authority_is_current(capture.authority()),
        "control: an untouched authority view compares CURRENT"
    );

    let mut floors = std::collections::BTreeMap::new();
    floors.insert(provider.entity_id().clone(), 2u32);
    let bundle = OrgRevocationBundle::try_issue(&a, &floors).expect("floors");
    mesh.node()
        .node_authority()
        .expect("authority")
        .revocation
        .apply_bundle(&bundle)
        .expect("the org raises a floor");

    assert!(
        !mesh
            .node()
            .org_cold_authority_is_current(capture.authority()),
        "a raised floor must supersede the authority identity captured before it"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// A same-id consumer-grant replacement moves the captured authority identity.
///
/// Comparing `grant_id` alone would pass a remove-then-reinstall and a different
/// signed grant reusing the id, which is exactly how a withdrawn discovery
/// authority keeps serving. With the adjacent control: the untouched
/// installation compares CURRENT.
#[tokio::test]
async fn a_captured_stamp_notices_a_consumer_grant_replacement() {
    let a = org_a();
    let b = org_b();
    let (mesh, identity, dir) = mesh_with_authority("cold-grant-move", Some(&a)).await;
    let foreign = EntityKeypair::generate();
    let tag = "nrpc:customer.read";
    let capability = cap(tag);
    let (grant, secret) = discover_grant(&b, a.org_id(), capability, 3600);
    let grant_id = grant.grant_id;
    let secret_copy = copy_secret(&secret);
    let reinstall_secret = copy_secret(&secret);
    let client = bind(&mesh, &a, &identity, vec![(grant.clone(), Some(secret))]);
    inject_granted_envelope(&mesh, &b, &foreign, &grant, &secret_copy, tag);

    let capture = client.capture_private(&capability).expect("capture");
    assert_eq!(
        capture.granted_providers(&grant_id).len(),
        1,
        "precondition: the grant plane carries the provider"
    );
    assert!(
        mesh.node()
            .org_cold_authority_is_current(capture.authority()),
        "control: the untouched installation compares CURRENT"
    );

    // Remove and reinstall the SAME signed grant: a new installation of the same
    // authority, which is the weakest movement the comparison must still see.
    assert!(
        mesh.node().remove_consumer_grant_audience(&grant_id),
        "precondition: the grant was installed"
    );
    mesh.node()
        .install_consumer_grant_audience(grant, reinstall_secret)
        .expect("reinstall the same grant");

    assert!(
        !mesh
            .node()
            .org_cold_authority_is_current(capture.authority()),
        "a reinstallation is a DIFFERENT installation, so the captured identity \
         is superseded"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// A derivation whose authority moved before the mint produces NO proof intent.
///
/// The security property of the final coherent comparison, driven through the
/// exact code `plan` runs: capture, move the node's authority, derive. The
/// control derives over an unmoved capture and mints the canonical intent, so
/// "never mints" cannot satisfy this witness.
#[tokio::test]
async fn a_plan_attempt_under_a_moved_authority_mints_nothing() {
    use super::call::PlanAttempt;
    let a = org_a();
    let (mesh, identity, dir) = mesh_with_authority("cold-superseded", Some(&a)).await;
    let provider = EntityKeypair::generate();
    let tag = "nrpc:internal.reindex";
    inject_owner_envelope(&mesh, &a, &provider, &[tag]);
    // Protected RPC is direct-session-only, so the control has to be reachable
    // or selection refuses before the comparison this witness is about.
    make_direct(&mesh, provider.entity_id());
    let client = bind(&mesh, &a, &identity, vec![]);
    let capability = cap(tag);

    let control = client.capture_private(&capability).expect("capture");
    match client
        .plan_attempt(&capability, &control, &unsensed())
        .expect("the control derivation succeeds")
    {
        PlanAttempt::Minted(intent) => assert_eq!(
            intent.capability, capability,
            "control: an unmoved capture mints exactly one intent for the \
             capability asked about"
        ),
        PlanAttempt::Superseded { .. } => {
            panic!("control: an unmoved capture must not report itself superseded")
        }
    }

    let capture = client.capture_private(&capability).expect("capture");
    // A same-org renewal is accepted and advances the routing epoch, so the
    // captured identity is genuinely superseded — no test seam involved.
    let entity = identity.entity_id().clone();
    let cert = OrgMembershipCert::try_issue(&a, entity.clone(), 1, 3600).expect("cert");
    let next_dir = dir.join("successor");
    let _ = std::fs::remove_dir_all(&next_dir);
    let successor =
        NodeAuthority::adopt(&next_dir, cert, &entity, 0, None).expect("adopt successor");
    mesh.node()
        .install_node_authority(Arc::new(successor))
        .expect("same-org renewal is accepted");
    assert!(
        !mesh
            .node()
            .org_cold_authority_is_current(capture.authority()),
        "precondition: the renewal superseded the captured identity"
    );

    match client
        .plan_attempt(&capability, &capture, &unsensed())
        .expect("a superseded derivation is not an error")
    {
        PlanAttempt::Superseded { considered } => assert_eq!(
            considered, 1,
            "the superseded arm still reports the candidates it examined, so the \
             eventual refusal carries a real number"
        ),
        PlanAttempt::Minted(_) => {
            panic!("a proof intent was minted under an authority identity that had moved")
        }
    }
    let _ = std::fs::remove_dir_all(&dir);
}

// ---------------------------------------------------------------------------
// HOLD-3 (independent review, 2026-08-29) — a superseded view speaks about
// nothing, including its own refusals.
// ---------------------------------------------------------------------------

/// Move the node's authority within its own org: a renewal is accepted and
/// advances the routing epoch, so every capture taken before it is superseded.
/// A planning input with no request-relative budget: these unit witnesses are
/// about authority and candidate derivation, not about sensed ORDER, so they
/// pass the same neutral selection every `call_bytes` does.
fn unsensed() -> super::call::SensedSelection<'static> {
    super::call::SensedSelection::new("net.unit.test", 0)
}

fn renew_authority(mesh: &Mesh, org: &OrgKeypair, identity: &Identity, dir: &std::path::Path) {
    renew_authority_at(mesh, org, identity, dir, "successor");
}

/// [`renew_authority`] into a NAMED successor directory.
///
/// A second renewal needs its own directory: the backing-identity registry
/// keeps the previous store's identity for a path, so re-adopting the same one
/// refuses with `BackingIdentityConflict`.
fn renew_authority_at(
    mesh: &Mesh,
    org: &OrgKeypair,
    identity: &Identity,
    dir: &std::path::Path,
    name: &str,
) {
    let entity = identity.entity_id().clone();
    let cert = OrgMembershipCert::try_issue(org, entity.clone(), 1, 3600).expect("cert");
    let next = dir.join(name);
    let _ = std::fs::remove_dir_all(&next);
    let authority = NodeAuthority::adopt(&next, cert, &entity, 0, None).expect("adopt successor");
    mesh.node()
        .install_node_authority(Arc::new(authority))
        .expect("same-org renewal is accepted");
}

/// A `NoAuthorizedProvider` derived under a superseded capture never escapes.
///
/// Movement causes this class: a removed consumer grant or a raised floor empties
/// a plane, so "nothing authorized" is exactly what a stale view reports. Dies to
/// applying `?` to the derivation before the comparison — the stale refusal then
/// escapes with authority and outside the bounded budget.
#[tokio::test]
async fn a_superseded_no_provider_derivation_does_not_escape() {
    let a = org_a();
    let (mesh, identity, dir) = mesh_with_authority("cold-superseded-none", Some(&a)).await;
    let client = bind(&mesh, &a, &identity, vec![]);
    let capability = cap("nrpc:internal.reindex");

    let capture = client.capture_private(&capability).expect("capture");
    // Control: still current, so the exact refusal is preserved verbatim.
    match client.plan_attempt(&capability, &capture, &unsensed()) {
        Err(OrgSdkError::Discovery(OrgDiscoveryError::NoAuthorizedProvider {
            considered, ..
        })) => assert_eq!(considered, 0, "control: nothing discovered, nothing hidden"),
        other => panic!("control: expected NoAuthorizedProvider, got {other:?}"),
    }

    renew_authority(&mesh, &a, &identity, &dir);
    match client
        .plan_attempt(&capability, &capture, &unsensed())
        .expect("a superseded derivation is not an error")
    {
        super::call::PlanAttempt::Superseded { considered } => assert_eq!(considered, 0),
        super::call::PlanAttempt::Minted(_) => panic!("nothing was mintable"),
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// An `AmbiguousCapabilityGrant` derived under a superseded capture never
/// escapes either — the authority-bearing class movement can CREATE, by
/// installing a second overlapping grant.
#[tokio::test]
async fn a_superseded_ambiguity_derivation_does_not_escape() {
    let (a, b) = (org_a(), org_b());
    let (mesh, identity, dir) = mesh_with_authority("cold-superseded-ambig", Some(&a)).await;
    let provider = EntityKeypair::generate();
    let tag = "nrpc:customer.read";
    let capability = cap(tag);
    let (g1, s1) = discover_grant(&b, a.org_id(), capability, 3600);
    let (g2, s2) = discover_grant(&b, a.org_id(), capability, 3600);
    let s1_copy = copy_secret(&s1);
    let client = bind(
        &mesh,
        &a,
        &identity,
        vec![(g1.clone(), Some(s1)), (g2.clone(), Some(s2))],
    );
    inject_granted_envelope(&mesh, &b, &provider, &g1, &s1_copy, tag);

    let capture = client.capture_private(&capability).expect("capture");
    match client.plan_attempt(&capability, &capture, &unsensed()) {
        Err(OrgSdkError::Credentials(OrgCredentialError::AmbiguousCapabilityGrant {
            grant_ids,
            ..
        })) => assert_eq!(
            grant_ids.len(),
            2,
            "control: the exact ambiguity is reported"
        ),
        other => panic!("control: expected AmbiguousCapabilityGrant, got {other:?}"),
    }

    renew_authority(&mesh, &a, &identity, &dir);
    match client
        .plan_attempt(&capability, &capture, &unsensed())
        .expect("a superseded derivation is not an error")
    {
        super::call::PlanAttempt::Superseded { considered } => assert_eq!(
            considered, 1,
            "the superseded arm reports the candidates it examined"
        ),
        super::call::PlanAttempt::Minted(_) => panic!("an ambiguous plan is never mintable"),
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// The exported path gates its negative outcomes the same way.
#[tokio::test]
async fn a_superseded_exported_derivation_does_not_escape() {
    let a = org_a();
    let (mesh, identity, dir) = mesh_with_authority("cold-superseded-exported", Some(&a)).await;
    let client = bind(&mesh, &a, &identity, vec![]);
    let capability = cap("nrpc:public.svc");
    let authority = mesh.node().org_cold_authority().expect("authority capture");

    match client.plan_exported_attempt(&capability, "public.svc", &authority) {
        Err(OrgSdkError::Discovery(OrgDiscoveryError::NoAuthorizedProvider {
            considered, ..
        })) => assert_eq!(considered, 0, "control: the public plane is empty"),
        other => panic!("control: expected NoAuthorizedProvider, got {other:?}"),
    }

    renew_authority(&mesh, &a, &identity, &dir);
    match client
        .plan_exported_attempt(&capability, "public.svc", &authority)
        .expect("a superseded derivation is not an error")
    {
        super::call::PlanAttempt::Superseded { considered } => assert_eq!(considered, 0),
        super::call::PlanAttempt::Minted(_) => panic!("nothing was mintable"),
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// Three superseded attempts exhaust the bounded budget and refuse LOCALLY with
/// the capability asked about and the count the last derivation examined.
///
/// Drives the production loop with a capture that is already superseded, so the
/// budget is observable without racing authority movement three times. Dies to an
/// unbounded loop (the witness would hang) and to a budget that reports a
/// different capability or count.
#[tokio::test]
async fn three_superseded_attempts_refuse_locally_with_the_last_count() {
    let a = org_a();
    let (mesh, identity, dir) = mesh_with_authority("cold-exhaustion", Some(&a)).await;
    let provider = EntityKeypair::generate();
    let tag = "nrpc:internal.reindex";
    inject_owner_envelope(&mesh, &a, &provider, &[tag]);
    make_direct(&mesh, provider.entity_id());
    let client = bind(&mesh, &a, &identity, vec![]);
    let capability = cap(tag);

    let stale = client.capture_private(&capability).expect("capture");
    renew_authority(&mesh, &a, &identity, &dir);
    assert!(
        !mesh.node().org_cold_authority_is_current(stale.authority()),
        "precondition: every attempt below derives under a superseded capture"
    );

    let attempts = std::cell::Cell::new(0usize);
    let err = client
        .plan_over(&capability, &unsensed(), || {
            attempts.set(attempts.get() + 1);
            Ok(stale.clone())
        })
        .expect_err("a superseded plan never mints");
    assert_eq!(
        attempts.get(),
        3,
        "the re-derivation budget is bounded at 3"
    );
    match err {
        OrgSdkError::Discovery(OrgDiscoveryError::NoAuthorizedProvider {
            capability: reported,
            considered,
        }) => {
            assert_eq!(
                reported,
                super::error::hex_capability(&capability),
                "the refusal names the capability the caller asked about"
            );
            assert_eq!(
                considered, 1,
                "and carries the count the last derivation examined"
            );
        }
        other => panic!("expected a local NoAuthorizedProvider, got {other:?}"),
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// Both capture refusals map onto the EXISTING local vocabulary through the
/// production loop — no new error kind, and no silent widening.
#[tokio::test]
async fn cold_capture_refusals_map_onto_the_existing_vocabulary() {
    use net::adapter::net::behavior::org_cold_plan::OrgColdRefusal;
    let a = org_a();
    let (mesh, identity, dir) = mesh_with_authority("cold-refusal-map", Some(&a)).await;
    let client = bind(&mesh, &a, &identity, vec![]);
    let capability = cap("nrpc:internal.reindex");

    match client.plan_over(&capability, &unsensed(), || {
        Err(OrgColdRefusal::NoNodeAuthority)
    }) {
        Err(OrgSdkError::Credentials(OrgCredentialError::NodeAuthorityRequired)) => {}
        other => panic!("expected NodeAuthorityRequired, got {other:?}"),
    }
    match client.plan_over(&capability, &unsensed(), || {
        Err(OrgColdRefusal::IncoherentAuthority)
    }) {
        Err(OrgSdkError::Discovery(OrgDiscoveryError::NoAuthorizedProvider {
            considered, ..
        })) => assert_eq!(considered, 0, "nothing was coherently discovered"),
        other => panic!("expected NoAuthorizedProvider, got {other:?}"),
    }
    match client.plan_exported_over(&capability, "public.svc", || {
        Err(OrgColdRefusal::NoNodeAuthority)
    }) {
        Err(OrgSdkError::Credentials(OrgCredentialError::NodeAuthorityRequired)) => {}
        other => panic!("expected NodeAuthorityRequired on the exported path, got {other:?}"),
    }
    let _ = std::fs::remove_dir_all(&dir);
}

// ---------------------------------------------------------------------------
// F2 (independent review, 2026-08-29) — the proof intent is constructed only
// AFTER the final currentness comparison, on both paths.
//
// The first repair satisfied every behavioural assertion while minting BEFORE
// the comparison: `Superseded` was returned, no intent escaped, and no test
// could tell. These witnesses close that by counting CONSTRUCTIONS, so the
// sequence itself is observable.
// ---------------------------------------------------------------------------

/// A superseded PRIVATE attempt constructs no proof intent at all, and the
/// positive control constructs exactly one.
///
/// Dies to moving `intent_for` back before the comparison: the superseded arm
/// would then construct an intent it throws away, and the count would rise.
#[tokio::test]
async fn a_superseded_private_attempt_constructs_no_intent() {
    let a = org_a();
    let (mesh, identity, dir) = mesh_with_authority("cold-mint-order", Some(&a)).await;
    let provider = EntityKeypair::generate();
    let tag = "nrpc:internal.reindex";
    inject_owner_envelope(&mesh, &a, &provider, &[tag]);
    make_direct(&mesh, provider.entity_id());
    let client = bind(&mesh, &a, &identity, vec![]);
    let capability = cap(tag);

    // Positive control FIRST, so a zero delta below cannot come from a plan that
    // never selects anything.
    let current = client.capture_private(&capability).expect("capture");
    let before = super::call::intents_constructed_on_this_thread();
    match client
        .plan_attempt(&capability, &current, &unsensed())
        .expect("the control derivation succeeds")
    {
        super::call::PlanAttempt::Minted(intent) => {
            assert_eq!(
                intent.capability, capability,
                "control: the canonical intent"
            )
        }
        super::call::PlanAttempt::Superseded { .. } => {
            panic!("control: an unmoved capture must mint")
        }
    }
    assert_eq!(
        super::call::intents_constructed_on_this_thread() - before,
        1,
        "control: a current attempt constructs EXACTLY one intent"
    );

    let stale = client.capture_private(&capability).expect("capture");
    renew_authority(&mesh, &a, &identity, &dir);
    let before = super::call::intents_constructed_on_this_thread();
    match client
        .plan_attempt(&capability, &stale, &unsensed())
        .expect("a superseded derivation is not an error")
    {
        super::call::PlanAttempt::Superseded { considered } => assert_eq!(considered, 1),
        super::call::PlanAttempt::Minted(_) => panic!("a superseded capture must not mint"),
    }
    assert_eq!(
        super::call::intents_constructed_on_this_thread(),
        before,
        "a superseded attempt must construct NO proof intent — not even one it \
         discards: §10 puts the comparison BETWEEN selection and the mint"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// The exported attempt has the same sequence: select, compare, then mint.
///
/// This needs a REACHABLE exported candidate to say anything. An empty public
/// plane refuses before selection, so both legs construct nothing no matter
/// where the mint sits — a witness built on it passes with the construction
/// moved ahead of the comparison (PR #933 F2, reproduced by the reviewer in an
/// isolated build). So the provider here is a signed owner-cert announcement
/// on the plaintext plane, pinned to its own entity: exactly what
/// `public_owned_service_providers` requires, and the same candidate on both
/// legs.
///
/// Dies to moving `intent_for` back before the comparison: the superseded arm
/// selects that candidate and would construct an intent it throws away.
#[tokio::test]
async fn a_superseded_exported_attempt_constructs_no_intent() {
    let a = org_a();
    let (mesh, identity, dir) = mesh_with_authority("cold-mint-order-exported", Some(&a)).await;
    let service = "public.svc";
    let capability = cap("nrpc:public.svc");

    // A verified owner projection on the PUBLIC plane: signed, carrying this
    // organization's membership cert, and pinned so the exported query's
    // entity-identity check holds.
    let provider = EntityKeypair::generate();
    let cert = OrgMembershipCert::try_issue(&a, provider.entity_id().clone(), 1, 3600)
        .expect("provider cert");
    let mut announcement = CapabilityAnnouncement::new(
        provider.entity_id().node_id(),
        provider.entity_id().clone(),
        1,
        CapabilitySet::new().add_tag("nrpc:public.svc"),
    )
    .with_ttl(300)
    .with_owner_cert(Some(cert));
    announcement.sign(&provider);
    mesh.node()
        .test_inject_capability_announcement(announcement);
    make_direct(&mesh, provider.entity_id());
    assert_eq!(
        mesh.node().public_owned_service_providers(service).len(),
        1,
        "precondition: the exported plane really carries one verified, pinned \
         candidate - an empty plane would make both legs vacuous"
    );

    let client = bind(&mesh, &a, &identity, vec![]);

    // Positive control FIRST, so a zero delta below cannot come from a plan
    // that never selects anything.
    let current = mesh.node().org_cold_authority().expect("authority capture");
    let before = super::call::intents_constructed_on_this_thread();
    match client
        .plan_exported_attempt(&capability, service, &current)
        .expect("the control derivation succeeds")
    {
        super::call::PlanAttempt::Minted(intent) => {
            assert_eq!(
                intent.provider,
                *provider.entity_id(),
                "control: the exported candidate is the one selected"
            );
            assert_eq!(intent.capability, capability);
        }
        super::call::PlanAttempt::Superseded { .. } => {
            panic!("control: an unmoved capture must mint")
        }
    }
    assert_eq!(
        super::call::intents_constructed_on_this_thread() - before,
        1,
        "control: a current exported attempt constructs EXACTLY one intent"
    );

    // Same candidate, same derivation - only the captured authority has moved.
    let stale = mesh.node().org_cold_authority().expect("authority capture");
    renew_authority(&mesh, &a, &identity, &dir);
    let before = super::call::intents_constructed_on_this_thread();
    match client
        .plan_exported_attempt(&capability, service, &stale)
        .expect("a superseded derivation is not an error")
    {
        super::call::PlanAttempt::Superseded { considered } => assert_eq!(
            considered, 1,
            "the superseded leg examined the SAME reachable candidate"
        ),
        super::call::PlanAttempt::Minted(_) => panic!("a superseded capture must not mint"),
    }
    assert_eq!(
        super::call::intents_constructed_on_this_thread(),
        before,
        "a superseded exported attempt must construct NO proof intent - not \
         even one it discards: the comparison sits BETWEEN selection and the mint"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

// ---------------------------------------------------------------------------
// OA-6 — the sensed step inside the authority window, and around the
// deferred candidate semantics
// ---------------------------------------------------------------------------

/// Authority movement DURING nonempty sensed planning is still caught by the
/// FINAL currentness comparison, and mints nothing.
///
/// The older superseded-attempt witnesses move the authority BEFORE
/// `plan_attempt` and carry one candidate, so the sensed step returns
/// immediately for them: a comparison moved earlier would still satisfy them.
/// Here the movement happens INSIDE the sensed step, over two candidates,
/// through a `#[cfg(test)]` seam that fires after reconciliation and before
/// the projection — which is exactly the window a fence-before-sensing
/// ordering would leave open.
#[tokio::test]
async fn authority_movement_inside_sensed_planning_is_still_fenced() {
    let a = org_a();
    let (mesh, identity, dir) =
        super::tests::mesh_with_authority_sensing("plan-sensed-fence", Some(&a), true).await;
    let p1 = EntityKeypair::generate();
    let p2 = EntityKeypair::generate();
    for provider in [&p1, &p2] {
        inject_owner_envelope(&mesh, &a, provider, &["nrpc:internal.reindex"]);
        make_direct(&mesh, provider.entity_id());
    }
    let client = bind(&mesh, &a, &identity, vec![]);
    let capability = cap("nrpc:internal.reindex");
    let sensed = super::call::SensedSelection::new("nrpc:internal.reindex", 0);

    // Precondition: TWO pinned same-organization candidates, so the sensed
    // step really runs rather than returning on a single candidate.
    let (candidates, _) = client
        .authorized_candidates(&capability)
        .expect("authority decision");
    assert_eq!(candidates.len(), 2, "the sensed window must be nonempty");
    assert!(candidates.iter().all(|c| c.direct));

    // A capture that is CURRENT when the attempt starts.
    let capture = client.capture_private(&capability).expect("capture");
    let before = super::call::intents_constructed_on_this_thread();

    // The movement lands inside the sensed step.
    // The successor authority is prepared UP FRONT, so the seam itself only
    // installs it: the movement is what must land inside the sensed step, and
    // the ceremony around it is irrelevant to that.
    let successor = {
        let entity = identity.entity_id().clone();
        let cert = OrgMembershipCert::try_issue(&a, entity.clone(), 1, 3600).expect("cert");
        let next = dir.join("successor");
        let _ = std::fs::remove_dir_all(&next);
        Arc::new(NodeAuthority::adopt(&next, cert, &entity, 0, None).expect("adopt successor"))
    };
    let moved = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    {
        let node = mesh.node().clone();
        let moved = moved.clone();
        super::call::set_sensing_planning_seam(Some(std::sync::Arc::new(move || {
            // Once: a seam that renewed on every projection would prove
            // nothing about ordering.
            if moved.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
                node.install_node_authority(successor.clone())
                    .expect("same-org renewal is accepted");
            }
        })));
    }
    let attempt = client.plan_attempt(&capability, &capture, &sensed);
    super::call::set_sensing_planning_seam(None);

    assert_eq!(
        moved.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "the seam must have fired inside the sensed step"
    );
    match attempt {
        Ok(super::call::PlanAttempt::Superseded { .. }) => {}
        other => panic!("a capture superseded inside sensed planning must not mint: {other:?}"),
    }
    assert_eq!(
        super::call::intents_constructed_on_this_thread(),
        before,
        "and NOTHING may be constructed for it"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// A provider on BOTH planes is one `SameOrg` candidate, a `Granted`-only
/// provider is never ranked and never pruned, and the permutation keeps the
/// complete list.
///
/// The granted-only provider sits in the MIDDLE of the globally sorted list
/// deliberately. That position is what makes the mask load-bearing: a mapping
/// that treated `Granted` as same-organization would move it to the FRONT when
/// ranked and to the BACK when pruned, whereas at the head of the list both
/// mistakes are invisible. Ranking and pruning are covered as separate cases
/// for the same reason.
#[tokio::test]
async fn the_sensed_adapter_never_ranks_or_prunes_a_granted_candidate() {
    let (a, b) = (org_a(), org_b());
    let (mesh, identity, dir) = mesh_with_authority("plan-sensed-modes", Some(&a)).await;

    // Three providers, ordered the way the candidate list is: by provider
    // entity bytes. The MIDDLE one is the granted-only stranger.
    let mut keys = vec![
        EntityKeypair::generate(),
        EntityKeypair::generate(),
        EntityKeypair::generate(),
    ];
    keys.sort_by(|x, y| x.entity_id().as_bytes().cmp(y.entity_id().as_bytes()));
    let dual = keys.remove(0);
    let granted_only = keys.remove(0);
    let owner_only = keys.remove(0);

    inject_owner_envelope(&mesh, &a, &dual, &["nrpc:internal.reindex"]);
    inject_owner_envelope(&mesh, &a, &owner_only, &["nrpc:internal.reindex"]);
    let (grant, secret) = discover_grant(&b, a.org_id(), cap("nrpc:internal.reindex"), 3600);
    let client = bind(
        &mesh,
        &a,
        &identity,
        vec![(grant.clone(), Some(copy_secret(&secret)))],
    );
    for provider in [&granted_only, &dual] {
        inject_granted_envelope(
            &mesh,
            &b,
            provider,
            &grant,
            &secret,
            "nrpc:internal.reindex",
        );
    }
    for provider in [&owner_only, &dual, &granted_only] {
        make_direct(&mesh, provider.entity_id());
    }

    let capability = cap("nrpc:internal.reindex");
    let (candidates, considered) = client
        .authorized_candidates(&capability)
        .expect("authority decision");
    assert_eq!(
        candidates.len(),
        3,
        "three distinct providers, the dual-plane one exactly ONCE: {candidates:?}"
    );
    assert_eq!(considered, 3, "considered is the discovery count");
    assert_eq!(
        &candidates[0].provider,
        dual.entity_id(),
        "precondition: the sorted list is dual, granted-only, owner-only"
    );
    assert_eq!(&candidates[1].provider, granted_only.entity_id());
    assert_eq!(&candidates[2].provider, owner_only.entity_id());
    assert!(
        matches!(candidates[0].mode, Mode::SameOrg),
        "owner-first dedup: a provider on both planes is SameOrg"
    );
    assert!(
        matches!(candidates[1].mode, Mode::Granted(_)),
        "and a stranger stays on the granted plane"
    );
    assert!(matches!(candidates[2].mode, Mode::SameOrg));

    let granted_id = granted_only.entity_id().node_id();
    let identity_permutation: Vec<usize> = (0..candidates.len()).collect();

    // CASE 1 - RANKED. Sensing is owner-plane only, so ranking the granted id
    // moves nothing. A mapping that called it same-organization would emit it
    // FIRST.
    assert_eq!(
        super::call::org_sensed_candidate_permutation(&candidates, &[granted_id], &[], &[]),
        identity_permutation,
        "a Granted id cannot be ranked: the input order is kept"
    );

    // CASE 2 - PRUNED. Same reasoning in the other direction: a mapping that
    // called it same-organization would emit it LAST.
    assert_eq!(
        super::call::org_sensed_candidate_permutation(&candidates, &[], &[granted_id], &[]),
        identity_permutation,
        "a Granted id cannot be pruned either"
    );

    // CASE 3 - both at once, which is what the granted plane looks like to a
    // projection that has no row for it at all.
    assert_eq!(
        super::call::org_sensed_candidate_permutation(
            &candidates,
            &[granted_id],
            &[granted_id],
            &[]
        ),
        identity_permutation,
    );

    // And a real SameOrg provider IS rankable: the last one leads, the granted
    // candidate keeps its relative place, nothing is dropped.
    let owner_id = owner_only.entity_id().node_id();
    let mut reordered = candidates.clone();
    let permutation =
        super::call::org_sensed_candidate_permutation(&reordered, &[owner_id], &[], &[]);
    assert_eq!(
        permutation,
        vec![2, 0, 1],
        "the sensed SameOrg provider leads"
    );
    super::call::apply_permutation(&mut reordered, permutation);
    assert_eq!(&reordered[0].provider, owner_only.entity_id());
    assert_eq!(reordered.len(), 3, "and nothing was dropped");
    assert!(
        reordered
            .iter()
            .any(|c| &c.provider == granted_only.entity_id()),
        "including the granted candidate, unsensed and unpruned"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

/// Selection still decides AFTER the order: `direct` beats rank, and the
/// not-direct error names the reordered leader rather than the sorted one.
#[tokio::test]
async fn selection_and_its_errors_follow_the_reordered_list() {
    let a = org_a();
    let (mesh, identity, dir) = mesh_with_authority("plan-sensed-select", Some(&a)).await;
    let p1 = EntityKeypair::generate();
    let p2 = EntityKeypair::generate();
    for provider in [&p1, &p2] {
        inject_owner_envelope(&mesh, &a, provider, &["nrpc:internal.reindex"]);
    }
    let (lower, higher) = if p1.entity_id() < p2.entity_id() {
        (&p1, &p2)
    } else {
        (&p2, &p1)
    };
    let client = bind(&mesh, &a, &identity, vec![]);
    let capability = cap("nrpc:internal.reindex");

    // NEITHER is pinned: the error must name the leader of the order actually
    // in force, which is the reordered one.
    let (candidates, considered) = client
        .authorized_candidates(&capability)
        .expect("authority decision");
    let mut reordered = candidates.clone();
    let permutation = super::call::org_sensed_candidate_permutation(
        &reordered,
        &[higher.entity_id().node_id()],
        &[],
        &[],
    );
    super::call::apply_permutation(&mut reordered, permutation);
    assert_eq!(&reordered[0].provider, higher.entity_id());
    match client.select_candidate(&capability, &reordered, considered) {
        Err(OrgSdkError::Discovery(OrgDiscoveryError::ProviderNotDirect { provider })) => {
            assert_eq!(
                &provider,
                higher.entity_id(),
                "the not-direct error names the order's leader, not the sorted first"
            );
        }
        other => panic!("expected ProviderNotDirect, got {other:?}"),
    }
    // The unreordered list names the OTHER provider, which is what makes the
    // assertion above about the order rather than about the fixture.
    match client.select_candidate(&capability, &candidates, considered) {
        Err(OrgSdkError::Discovery(OrgDiscoveryError::ProviderNotDirect { provider })) => {
            assert_eq!(&provider, lower.entity_id());
        }
        other => panic!("expected ProviderNotDirect, got {other:?}"),
    }

    // Now PIN only the lower provider and rank the higher one first: the
    // live-session annotation still decides, so selection takes the reachable
    // one despite the rank. (`direct` is a live session whose pin is this
    // provider: OLB-01.)
    make_direct(&mesh, lower.entity_id());
    let (candidates, considered) = client
        .authorized_candidates(&capability)
        .expect("authority decision");
    let mut reordered = candidates.clone();
    let permutation = super::call::org_sensed_candidate_permutation(
        &reordered,
        &[higher.entity_id().node_id()],
        &[],
        &[],
    );
    super::call::apply_permutation(&mut reordered, permutation);
    assert_eq!(&reordered[0].provider, higher.entity_id());
    let chosen = client
        .select_candidate(&capability, &reordered, considered)
        .expect("a direct candidate exists");
    assert_eq!(
        &chosen.provider,
        lower.entity_id(),
        "an unpinned sensed leader must not be selected over a pinned one"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// A refused wave paces itself, and a RESTORED authority does not wait for it.
///
/// Both halves through the caller: `plan_attempt` on a sensing-enabled node,
/// with a real acquisition, the real `retain` path, and a real refusal recorded
/// by the section itself. No synthetic `record_refusal` and no synthetic record
/// table.
///
/// The refusal is driven by POISONING the revocation store, which is the
/// production shape: the authority stays installed, so the caller keeps
/// capturing and the sensed step keeps running, but `retain` can no longer
/// capture a usable sensing authority and refuses. That is what makes both
/// halves observable through the same path:
///
/// * **the wave.** A second caller derives the same expectation, sees the same
///   stale demand, and runs under the same poisoned observation. It must NOT
///   attempt again - that is the queued wave, where every caller behind one
///   refusal re-derives the same corpse.
/// * **the recovery.** Authority is then reinstalled through the real
///   installer. The expectation is UNCHANGED and the old demand's own booleans
///   are unchanged too - it is still stale - so a rule that paced on those
///   booleans alone would make this call wait out the floor. It must converge
///   at once, because the observation the refusal was recorded under is no
///   longer the one in force.
#[tokio::test]
async fn a_refused_wave_paces_but_a_restored_authority_does_not_wait() {
    let a = org_a();
    let (mesh, identity, dir) =
        super::tests::mesh_with_authority_sensing("plan-refusal-context", Some(&a), true).await;
    let provider = EntityKeypair::generate();
    let tag = "nrpc:internal.reindex";
    inject_owner_envelope(&mesh, &a, &provider, &[tag]);
    make_direct(&mesh, provider.entity_id());
    let client = bind(&mesh, &a, &identity, vec![]);
    let capability = cap(tag);
    let sensed = super::call::SensedSelection::new(tag, 0);

    let converged = || {
        client
            .sensing_section_counters()
            .expect("an active binding")
            .2
    };
    let attempt = || {
        let capture = client
            .capture_private(&capability)
            .expect("the authority stays installed, so the caller keeps capturing");
        let _ = client.plan_attempt(&capability, &capture, &sensed);
    };

    // WARM: one real convergence under live authority.
    attempt();
    assert_eq!(converged(), 1, "the warm call converged once");
    let expectation = client
        .sensing_last_expectation()
        .expect("an active binding");
    assert!(
        !expectation.is_empty(),
        "precondition: the sensed step had a nonempty expectation"
    );

    // POISON: the store this node's sensing authority is qualified against.
    mesh.node()
        .org_revocation_store()
        .expect("an installed store")
        .mark_poisoned_for_test();

    // THE REFUSED ATTEMPT: a real `retain` refusal, recorded with its context.
    attempt();
    assert_eq!(
        converged(),
        2,
        "the poisoned attempt is an attempt: it decided to converge and `retain` \
         refused"
    );
    assert_eq!(
        client.sensing_last_expectation(),
        Some(expectation.clone()),
        "precondition: it derived the same expectation"
    );

    // THE WAVE: same expectation, same stale demand, same poisoned view.
    attempt();
    assert_eq!(
        converged(),
        2,
        "a second caller in the same refused context must be paced by that \
         refusal, not refused again"
    );

    // THE RECOVERY: a real same-organization reinstall. Nothing else moves.
    renew_authority_at(&mesh, &a, &identity, &dir, "restored");
    attempt();
    assert_eq!(
        client.sensing_last_expectation(),
        Some(expectation),
        "precondition: the recovery call's expectation is UNCHANGED - only the \
         authority observation moved"
    );
    assert_eq!(
        converged(),
        3,
        "a restored authority is a NEW context: reconciliation must resume at \
         once rather than wait out the refusal floor"
    );
    // C2 control: with ONE candidate there is no order to lose, so neither the
    // refused attempt nor the paced wave is a fallback. RED against a counter
    // that ignores `could_order`.
    assert_eq!(
        mesh.org_sensing_routing_counters().fallback_total,
        0,
        "a single-candidate call never counts as an order fallback"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// C2 (OLB §14 `org_sensing_fallback_total`): a sensed call that WANTED
/// sensing and left on the unsensed order is counted once, under its reason.
/// A converged call is not counted.
///
/// Two providers, so every attempt has an order to lose. The node is poisoned
/// BEFORE the first attempt, so no demand is ever installed until recovery:
///
/// 1. the first attempt converges, `retain` refuses → `Refused`;
/// 2. the next attempt is paced by that refusal and finds no demand →
///    `Unretained`;
/// 3. after the authority is restored, the attempt converges and applies the
///    projection → no new fallback.
#[tokio::test]
async fn sensed_order_fallbacks_are_counted_once_by_reason() {
    let a = org_a();
    let (mesh, identity, dir) =
        super::tests::mesh_with_authority_sensing("plan-fallback-reasons", Some(&a), true).await;
    let tag = "nrpc:internal.reindex";
    for _ in 0..2 {
        let provider = EntityKeypair::generate();
        inject_owner_envelope(&mesh, &a, &provider, &[tag]);
        make_direct(&mesh, provider.entity_id());
    }
    let client = bind(&mesh, &a, &identity, vec![]);
    let capability = cap(tag);
    let sensed = super::call::SensedSelection::new(tag, 0);
    let attempt = || {
        let capture = client
            .capture_private(&capability)
            .expect("the authority stays installed, so the caller keeps capturing");
        let _ = client.plan_attempt(&capability, &capture, &sensed);
    };
    let counters = || mesh.org_sensing_routing_counters();

    mesh.node()
        .org_revocation_store()
        .expect("an installed store")
        .mark_poisoned_for_test();

    attempt();
    assert_eq!(
        client.sensing_last_expectation().map(|e| e.len()),
        Some(2),
        "precondition: both providers are in the sensed expectation"
    );
    let after_refusal = counters();
    assert_eq!(after_refusal.fallback_refused, 1, "{after_refusal:?}");
    assert_eq!(after_refusal.fallback_total, 1, "{after_refusal:?}");

    attempt();
    let after_wave = counters();
    assert_eq!(after_wave.fallback_unretained, 1, "{after_wave:?}");
    assert_eq!(
        after_wave.fallback_refused, 1,
        "the paced wave is not a second refusal"
    );
    assert_eq!(after_wave.fallback_total, 2, "{after_wave:?}");

    renew_authority_at(&mesh, &a, &identity, &dir, "restored");
    attempt();
    assert_eq!(
        counters().fallback_total,
        2,
        "a converged call applied the sensed order and is not a fallback"
    );
    assert_eq!(counters().fallback_contended, 0, "no caller ever contended");
    let _ = std::fs::remove_dir_all(&dir);
}

/// All clones of a client share what is sensed. One that is kept to a partner has
/// none of our providers among its candidates, and that is not their departure.
#[tokio::test]
async fn a_call_for_a_partner_leaves_what_is_sensed_of_ours_alone() {
    let (a, b) = (org_a(), org_b());
    let (mesh, identity, dir) =
        super::tests::mesh_with_authority_sensing("plan-toward-sensed", Some(&a), true).await;
    let tag = "nrpc:internal.reindex";
    for _ in 0..2 {
        let provider = EntityKeypair::generate();
        inject_owner_envelope(&mesh, &a, &provider, &[tag]);
        make_direct(&mesh, provider.entity_id());
    }
    let client = bind(&mesh, &a, &identity, vec![]);
    let (ours, partner) = (client.toward(a.org_id()), client.toward(b.org_id()));
    let capability = cap(tag);
    let sensed = super::call::SensedSelection::new(tag, 0);
    let attempt = |client: &OrgClient| {
        let capture = client.capture_private(&capability).expect("capture");
        let _ = client.plan_attempt(&capability, &capture, &sensed);
    };
    let demand = || {
        let acquisition = client._sensing.acquisition().expect("sensing is on");
        acquisition.family().demand(&capability).is_some()
    };
    attempt(&ours);
    assert!(demand(), "precondition: ours are sensed");
    attempt(&partner);
    assert!(demand(), "a call for a partner ended the demand for ours");
    let _ = std::fs::remove_dir_all(&dir);
}

/// The reconciliation trigger, as a decision table over REAL demands.
///
/// Two things are paced independently here and neither may cancel the other:
/// a certified demand is reusable only while it AGREES with the expectation it
/// was asked for and still describes what is installed, and a REFUSED attempt
/// paces the next attempt even when no demand is installed at all. Repetition
/// is not agreement.
#[tokio::test]
async fn the_reconciliation_trigger_certifies_the_installed_demand() {
    use net::adapter::net::behavior::org_sensing_demand::OrgSensingFamily;
    use std::time::{Duration, Instant};

    let a = org_a();
    let (mesh, identity, dir) = mesh_with_authority("plan-trigger", Some(&a)).await;
    let family = OrgSensingFamily::mint(mesh.node()).expect("mint");
    let capability = cap("nrpc:internal.reindex");
    let schedule = super::client::ConvergenceSchedule::default();
    let floor = Duration::from_secs(2);
    let t0 = Instant::now();
    // The authority context a decision runs under, RE-CAPTURED per group
    // exactly as the call path does it: every attempt derives under its own
    // capture. A refusal records the capture it happened under, and a later
    // decision asks the node whether that capture is still in force.
    macro_rules! authority {
        () => {
            mesh.node().org_cold_authority().expect("authority capture")
        };
    }
    let auth = authority!();
    let ctx = super::client::RefusalContext::new(mesh.node(), &auth);

    // No demand and no record: converge.
    assert!(schedule.needs_convergence(&capability, &[1, 2], None, t0, floor, &ctx));

    // ---- a certified demand that DISAGREES ---------------------------------
    // Nothing is discovered here, so core publishes an EMPTY population: the
    // narrowing shape, where a row expired between the caller's capture and
    // core's query.
    let demand = family.retain("nrpc:internal.reindex").expect("retain");
    assert!(demand.population().is_empty());
    schedule.certify(capability, vec![1, 2], &demand, t0);
    assert!(
        !schedule.needs_convergence(&capability, &[1, 2], Some(&demand), t0, floor, &ctx),
        "the disagreement is floored, not retried on the very next call"
    );
    assert!(
        schedule.needs_convergence(&capability, &[1, 2], Some(&demand), t0 + floor, floor, &ctx),
        "and it IS retried once the floor has passed"
    );

    // REPETITION IS NOT AGREEMENT. Certifying the identical mismatch again
    // must not settle it - that is the defect this replaced: a provider that
    // came back would otherwise never be reacquired.
    schedule.certify(capability, vec![1, 2], &demand, t0 + floor);
    assert!(
        schedule.needs_convergence(
            &capability,
            &[1, 2],
            Some(&demand),
            t0 + Duration::from_secs(600),
            floor,
            &ctx
        ),
        "a repeated identical mismatch stays retryable"
    );

    // ---- a certified demand that AGREES ------------------------------------
    // The expectation that matches what core published settles, permanently.
    schedule.certify(capability, Vec::new(), &demand, t0);
    assert!(
        !schedule.needs_convergence(
            &capability,
            &[],
            Some(&demand),
            t0 + Duration::from_secs(600),
            floor,
            &ctx
        ),
        "an agreed population is not re-run by the passage of time"
    );

    // (The CANONICAL-PREFIX clause - agreement is the expectation's leading
    // `MAX_SENSED_POPULATION` members, which is what core's sort-then-truncate
    // publishes - needs 32 acquired HOLDERS to reach the bound at all, so it
    // cannot be exercised on this sensing-disabled unit node. Both of its
    // sides have witnesses on a real sensing-enabled consumer: the legitimate
    // cap in `a_capped_population_agrees_with_a_wider_expectation`, and the
    // full-sized NON-prefix population - the case "cap-sized and contained"
    // cannot see - in
    // `a_missing_canonical_member_is_recovered_under_an_unchanged_expectation`.)

    // ---- a REPLACED demand invalidates the record --------------------------
    let replaced = family.retain("nrpc:internal.reindex").expect("re-retain");
    schedule.certify(capability, Vec::new(), &replaced, t0);
    assert!(
        !schedule.needs_convergence(&capability, &[], Some(&replaced), t0, floor, &ctx),
        "precondition: this record agrees about the replacement"
    );
    let third = family.retain("nrpc:internal.reindex").expect("re-retain");
    assert!(
        !std::sync::Arc::ptr_eq(&replaced, &third),
        "precondition: a new demand was published"
    );
    assert!(
        schedule.needs_convergence(
            &capability,
            &[],
            Some(&third),
            t0 + Duration::from_secs(600),
            floor,
            &ctx
        ),
        "a record must never certify a demand it was not taken from"
    );

    // ---- a REFUSAL paces itself, installed demand or not -------------------
    let refused_capability = cap("nrpc:refused.capability");
    schedule.record_refusal(refused_capability, vec![1, 2], None, &ctx, t0);
    assert!(
        !schedule.needs_convergence(&refused_capability, &[1, 2], None, t0, floor, &ctx),
        "a refused attempt with NO demand installed must still be paced - this \
         is the FamilyAtCapacity shape"
    );
    assert!(
        !schedule.needs_convergence(
            &refused_capability,
            &[1, 2],
            None,
            t0 + Duration::from_millis(500),
            floor,
            &ctx
        ),
        "and stays paced within the floor"
    );
    assert!(
        schedule.needs_convergence(&refused_capability, &[1, 2], None, t0 + floor, floor, &ctx),
        "then retries once"
    );
    assert!(
        schedule.needs_convergence(&refused_capability, &[1, 2, 3], None, t0, floor, &ctx),
        "a CHANGED expectation bypasses the pacing entirely"
    );

    // ---- a REFUSED CONTEXT paces; a new one does not ------------------------
    // A demand staled by authority movement is something no certificate can
    // vouch for, so it converges immediately. But a wave of callers queued
    // behind one refusal would each re-derive the SAME dead demand under the
    // SAME dead authority and be refused again, per call. A refusal therefore
    // paces its own context - and only its own: the demand state AND the
    // authority observation it happened under.
    let dead_capability = cap("nrpc:dead.demand");
    let dead = family.retain("nrpc:dead.demand").expect("retain");
    renew_authority(&mesh, &a, &identity, &dir);
    assert!(
        !dead.authority_is_current(),
        "precondition: the installed demand's authority really moved"
    );
    // The context the wave runs in: captured AFTER that movement, so it is the
    // one actually in force while the wave is refused.
    let dead_auth = authority!();
    let dead_ctx = super::client::RefusalContext::new(mesh.node(), &dead_auth);
    assert!(
        schedule.needs_convergence(&dead_capability, &[1, 2], Some(&dead), t0, floor, &dead_ctx),
        "a demand whose authority moved converges IMMEDIATELY - no record \
         vouches for state it cannot see"
    );
    schedule.record_refusal(dead_capability, vec![1, 2], Some(&dead), &dead_ctx, t0);
    assert!(
        !schedule.needs_convergence(&dead_capability, &[1, 2], Some(&dead), t0, floor, &dead_ctx),
        "and the next caller in the same wave - same dead demand, same \
         authority still in force - is paced by that refusal instead of being \
         refused again"
    );
    assert!(
        schedule.needs_convergence(
            &dead_capability,
            &[1, 2],
            Some(&dead),
            t0 + floor,
            floor,
            &dead_ctx
        ),
        "the floor still expires"
    );
    assert!(
        schedule.needs_convergence(
            &dead_capability,
            &[1, 2, 3],
            Some(&dead),
            t0,
            floor,
            &dead_ctx
        ),
        "and a changed expectation still bypasses it"
    );

    // A REPLACED demand is a different fact: its own first attempt is never
    // paced by the refusal its predecessor earned.
    let replacement = family.retain("nrpc:dead.demand").expect("re-retain");
    assert!(
        !std::sync::Arc::ptr_eq(&dead, &replacement),
        "precondition: a different demand"
    );
    assert!(
        schedule.needs_convergence(
            &dead_capability,
            &[1, 2],
            Some(&replacement),
            t0,
            floor,
            &dead_ctx
        ),
        "a replaced demand is not the state that was refused"
    );

    // ...and NEITHER IS A RESTORED AUTHORITY. Same capability, same
    // expectation, same still-stale demand - the booleans a record could
    // sample have not moved - but the authority observation the refusal was
    // recorded under is no longer the one in force. This is the recovery case
    // that must not wait out the floor.
    renew_authority_at(&mesh, &a, &identity, &dir, "restored-unit");
    let restored_auth = authority!();
    let restored_ctx = super::client::RefusalContext::new(mesh.node(), &restored_auth);
    assert!(
        !mesh.node().org_cold_authority_is_current(&dead_auth),
        "precondition: the refused capture is no longer in force"
    );
    assert!(
        schedule.needs_convergence(
            &dead_capability,
            &[1, 2],
            Some(&dead),
            t0,
            floor,
            &restored_ctx
        ),
        "a restored authority is a NEW context: pacing a refusal from the old \
         one would delay legitimate reconciliation until the floor expired"
    );

    // ---- and the record set is BOUNDED -------------------------------------
    for index in 0..200u32 {
        let other = cap(&format!("nrpc:svc.{index}"));
        schedule.record_refusal(
            other,
            vec![1],
            None,
            &restored_ctx,
            t0 + Duration::from_millis(index as u64),
        );
    }
    assert!(
        schedule.len() <= 64,
        "the convergence record set must stay bounded, got {}",
        schedule.len()
    );

    drop(demand);
    drop(replaced);
    drop(third);
    drop(family);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A degradation the record has NOT seen converges at once; the SAME one
/// repeated is paced.
///
/// Both halves matter and pull opposite ways. Unpaced, a degradation that
/// RE-CONVERGED SUCCESSFULLY never formed a `Refused` record, so every later
/// call re-derived the identical dead state on the call path forever. Paced
/// unconditionally, an authority that had just moved would sit out the floor
/// before anything responded to it - and a poisoned store is exactly that case.
///
/// So the question is the one the refusal arm already asks: is this the context
/// the record was made under?
#[tokio::test]
async fn a_repeated_degradation_is_paced_and_a_new_one_is_not() {
    use net::adapter::net::behavior::org_sensing_demand::OrgSensingFamily;
    use std::time::{Duration, Instant};

    let a = org_a();
    let (mesh, identity, dir) = mesh_with_authority("degraded-pacing", Some(&a)).await;
    let family = OrgSensingFamily::mint(mesh.node()).expect("mint");
    let capability = cap("nrpc:degraded.certified");
    let schedule = super::client::ConvergenceSchedule::default();
    let floor = Duration::from_secs(2);
    let t0 = Instant::now();

    // A demand that AGREES with its expectation: nothing is discovered here, so
    // core publishes an empty population and an empty expectation matches it.
    let demand = family.retain("nrpc:degraded.certified").expect("retain");
    assert!(demand.population().is_empty());
    schedule.certify(capability, Vec::new(), &demand, t0);

    let auth = mesh.node().org_cold_authority().expect("authority capture");
    let ctx = super::client::RefusalContext::new(mesh.node(), &auth);
    assert!(
        !schedule.needs_convergence(&capability, &[], Some(&demand), t0, floor, &ctx),
        "precondition: an agreed, undegraded demand is simply reused"
    );

    // DEGRADE it: move the authority the demand recorded its epoch against.
    renew_authority(&mesh, &a, &identity, &dir);
    assert!(
        !demand.authority_is_current(),
        "precondition: the installed demand really is degraded now"
    );
    let moved = mesh.node().org_cold_authority().expect("authority capture");
    let moved_ctx = super::client::RefusalContext::new(mesh.node(), &moved);

    // A degradation the record has not seen - acted on IMMEDIATELY, floor or
    // no floor. Making this wait is what would leave a moved authority
    // unnoticed for a whole floor.
    assert!(
        schedule.needs_convergence(&capability, &[], Some(&demand), t0, floor, &moved_ctx),
        "a degradation the certified record was not made under is new \
         information and must converge at once"
    );

    // Now certify UNDER that degraded state - the successful-reconvergence
    // shape, which forms no refusal record and therefore had nothing pacing it.
    schedule.certify(capability, Vec::new(), &demand, t0);
    assert!(
        !schedule.needs_convergence(&capability, &[], Some(&demand), t0, floor, &moved_ctx),
        "the SAME degraded observation is a repeat: unpaced, every call \
         re-derived the identical dead state - capture, population, \
         acquisitions, republication - on the call path forever"
    );
    assert!(
        schedule.needs_convergence(
            &capability,
            &[],
            Some(&demand),
            t0 + floor,
            floor,
            &moved_ctx
        ),
        "and the floor still expires, so the degradation is acted on again"
    );

    // A REPLACED demand is a different fact, and its first decision is never
    // paced by its predecessor's record.
    let replaced = family.retain("nrpc:degraded.certified").expect("re-retain");
    assert_ne!(
        demand.id(),
        replaced.id(),
        "precondition: core minted a fresh identity for the replacement"
    );
    assert!(
        schedule.needs_convergence(&capability, &[], Some(&replaced), t0, floor, &moved_ctx),
        "a replaced demand bypasses the floor outright, degraded or not"
    );

    drop(demand);
    drop(replaced);
    drop(family);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A demand's identity is core's own monotone id, never its address.
///
/// `DemandState` and `Outcome::Certified` hold NO `Arc` to the demand they
/// describe. Identifying it by `Arc::as_ptr` was therefore an ABA hazard: once
/// a demand is dropped, a new one can be allocated exactly where it lived, and
/// with the same capability and population it compared equal to the record
/// describing its predecessor - so a needed convergence was skipped, or a
/// degraded state wrongly paced. A monotone counter cannot alias, whatever the
/// allocator does.
#[tokio::test]
async fn a_demand_identity_is_never_reused() {
    use net::adapter::net::behavior::org_sensing_demand::OrgSensingFamily;

    let a = org_a();
    let (mesh, _identity, dir) = mesh_with_authority("demand-identity", Some(&a)).await;
    let family = OrgSensingFamily::mint(mesh.node()).expect("mint");

    let mut seen = Vec::new();
    for _ in 0..8 {
        let demand = family.retain("nrpc:identity.churn").expect("retain");
        seen.push(demand.id());
        drop(demand);
        // RETIRE, so the `Arc` is really released and its allocation is free to
        // be handed straight back for the next one - which is the whole shape
        // the address-based identity could not survive.
        family.retire("nrpc:identity.churn");
    }

    let mut unique = seen.clone();
    unique.sort_unstable();
    unique.dedup();
    assert_eq!(
        unique.len(),
        seen.len(),
        "every demand must carry its own identity across retire/re-retain: {seen:?}"
    );
    assert!(
        seen.windows(2).all(|w| w[1] > w[0]),
        "and the identities must be monotone, so a later demand can never be \
         mistaken for an earlier one: {seen:?}"
    );

    drop(family);
    let _ = std::fs::remove_dir_all(&dir);
}

// ---------------------------------------------------------------------------
// Phase 4: unsensed load spreading beneath org.call (SENSING_OLB_COMPLETION_PLAN)
// ---------------------------------------------------------------------------

/// A flat signal (every load equal, an idle node included) keeps the
/// deterministic first choice. A skewed signal picks the lower-loaded of the
/// sampled pair, and an exact tie goes to the earlier index. RED against a
/// sampler that ignores the loads, that spreads even when the signal is flat,
/// or that breaks ties by draw order.
#[test]
fn p2c_spread_choice_keeps_the_flat_default_and_follows_a_skewed_signal() {
    use super::call::p2c_spread_choice;
    let cap = [7u8; 32];
    for nonce in 0..200u64 {
        assert_eq!(
            p2c_spread_choice(&[0, 0, 0], 11, nonce, &cap),
            0,
            "flat: idle"
        );
        assert_eq!(
            p2c_spread_choice(&[4, 4], 11, nonce, &cap),
            0,
            "flat: equal load"
        );
        assert_eq!(
            p2c_spread_choice(&[3, 0], 11, nonce, &cap),
            1,
            "the only pair: lower wins"
        );
        assert_eq!(p2c_spread_choice(&[0, 3], 11, nonce, &cap), 0);
        assert_eq!(
            p2c_spread_choice(&[5], 11, nonce, &cap),
            0,
            "a single candidate"
        );
    }
    // Three candidates, the first loaded: every sampled pair avoids index 0,
    // and the two idle ones tie towards the earlier index, so both still get
    // chosen across nonces (the pair {0,2} picks 2).
    let picks: Vec<usize> = (0..400u64)
        .map(|nonce| p2c_spread_choice(&[2, 0, 0], 11, nonce, &cap))
        .collect();
    assert!(
        !picks.contains(&0),
        "the loaded candidate is never chosen over an idle one"
    );
    assert!(
        picks.contains(&1) && picks.contains(&2),
        "load spreads across the idle pair"
    );
    // The exact-tie rule, isolated: find a nonce whose sampled pair is (0, 1),
    // both idle, with index 2 loaded so the signal is not flat. The EARLIER
    // index must win. RED against a tie broken toward the later index.
    let tie_nonce = (0..10_000u64)
        .find(|nonce| super::call::p2c_pair(3, 11, *nonce, &cap) == (0, 1))
        .expect("some nonce samples the pair (0, 1)");
    assert_eq!(
        p2c_spread_choice(&[0, 0, 9], 11, tie_nonce, &cap),
        0,
        "a tie goes to the earlier index"
    );
    // And every sampled pair is distinct and ordered.
    for nonce in 0..500u64 {
        let (low, high) = super::call::p2c_pair(5, 3, nonce, &cap);
        assert!(low < high && high < 5, "pair ({low}, {high})");
    }
    // Pure: the same inputs give the same answer.
    assert_eq!(
        p2c_spread_choice(&[2, 0, 1, 0], 99, 7, &cap),
        p2c_spread_choice(&[2, 0, 1, 0], 99, 7, &cap)
    );
}

/// The live planning path: with two authorized, directly reachable providers
/// and nothing outstanding, `plan` keeps the deterministic choice. While THIS
/// node holds an outstanding org call to that provider, `plan` chooses the
/// other one. When the call ends, the deterministic choice returns.
#[tokio::test]
async fn unsensed_planning_spreads_by_this_nodes_outstanding_calls() {
    let a = org_a();
    let (mesh, identity, dir) = mesh_with_authority("plan-spread", Some(&a)).await;
    let p1 = EntityKeypair::generate();
    let p2 = EntityKeypair::generate();
    for provider in [&p1, &p2] {
        inject_owner_envelope(&mesh, &a, provider, &["nrpc:internal.reindex"]);
        make_direct(&mesh, provider.entity_id());
    }
    let (first, second) = if p1.entity_id() < p2.entity_id() {
        (&p1, &p2)
    } else {
        (&p2, &p1)
    };
    let client = bind(&mesh, &a, &identity, vec![]);

    for _ in 0..20 {
        let intent = client.plan("internal.reindex", 0).expect("plan");
        assert_eq!(
            &intent.provider,
            first.entity_id(),
            "idle: the deterministic choice"
        );
    }

    let held = mesh.node().begin_org_call(first.entity_id().node_id());
    assert_eq!(
        mesh.node().org_call_in_flight(first.entity_id().node_id()),
        1
    );
    for _ in 0..20 {
        let intent = client.plan("internal.reindex", 0).expect("plan");
        assert_eq!(
            &intent.provider,
            second.entity_id(),
            "an outstanding call to the first provider steers new calls to the second"
        );
    }

    drop(held);
    assert_eq!(
        mesh.node().org_call_in_flight(first.entity_id().node_id()),
        0
    );
    let intent = client.plan("internal.reindex", 0).expect("plan");
    assert_eq!(
        &intent.provider,
        first.entity_id(),
        "the signal is flat again"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// A charge with nothing known of anyone's readiness: the least charged
/// provider is called, load spreads only among equals, and a charge can
/// neither exclude the last provider nor outvote `preferring`.
#[tokio::test]
async fn unsensed_planning_takes_the_least_charged_provider() {
    let a = org_a();
    let (mesh, identity, dir) = mesh_with_authority("plan-charge", Some(&a)).await;
    let mut providers = [
        EntityKeypair::generate(),
        EntityKeypair::generate(),
        EntityKeypair::generate(),
    ];
    providers.sort_by(|x, y| x.entity_id().cmp(y.entity_id()));
    for provider in &providers {
        inject_owner_envelope(&mesh, &a, provider, &["nrpc:internal.reindex"]);
        make_direct(&mesh, provider.entity_id());
    }
    let id = |index: usize| providers[index].entity_id().node_id();
    let dearest = id(0);
    let ours = a.org_id();
    let client = bind(&mesh, &a, &identity, vec![]);
    let charged = client.charging(move |provider| {
        assert_eq!(provider.organization, ours);
        std::time::Duration::from_secs(u64::from(provider.node_id == dearest))
    });
    let planned = |client: &OrgClient| {
        let intent = client.plan("internal.reindex", 0).expect("plan");
        intent.provider.node_id()
    };
    assert_eq!(planned(&client), id(0), "uncharged: the first");
    assert_eq!(planned(&charged), id(1), "the first of the cheap ones");
    let held = [mesh.node().begin_org_call(id(1))];
    for _ in 0..20 {
        assert_eq!(planned(&charged), id(2), "spread, but not to the dear one");
    }
    drop(held);
    let endless = client.charging(|_| std::time::Duration::MAX);
    assert_eq!(planned(&endless), id(0), "a charge excludes nobody");
    let preferring = charged.preferring(id(0), std::time::Duration::from_secs(5));
    assert_eq!(planned(&preferring), id(0));
    let _ = std::fs::remove_dir_all(&dir);
}
