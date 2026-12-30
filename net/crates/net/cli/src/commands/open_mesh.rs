//! The meshes of this machine beside a profile's own: open ones, and private
//! ones (`--private`).
//!
//! Being a member of an open mesh: what `--mesh` names, where its state lives
//! and how a node on it starts. Shared by `join`, `up`, `wrap` and `mcp serve`.
//!
//! `--mesh` takes the name of a mesh already joined on this machine, or
//! `<descriptor>#<root key>`, where the descriptor is a file, an `https://`
//! address or the `netmesh-open_` text. The root key is always given with it,
//! so whoever serves the descriptor is not trusted and there is nothing to
//! confirm.
//!
//! Where the state of a mesh lives, and how one is found, is in
//! [`net_sdk::enrollment::local`], which programs use too: the state directory
//! of `up` on a mesh, and one each under `roles/` in it for `wrap`,
//! `mcp serve` and every program.

use std::path::{Path, PathBuf};
use std::time::Duration;

use net_sdk::enrollment::attach::HubLink;
use net_sdk::enrollment::descriptor::{
    DescriptorError, HubContact, MeshDescriptor, DESCRIPTOR_PREFIX,
};
use net_sdk::enrollment::invite::EnrollmentEndpoint;
use net_sdk::enrollment::local::{self, Place, PUBLIC};
pub(crate) use net_sdk::enrollment::local::{
    find_private, is_private, meshes, LocalMeshError, MeshRef, Selected, ATTACH_WAIT, OPEN_SUBDIR,
};
use net_sdk::enrollment::open_mesh::{OpenMeshError, OpenMeshJoin};
use net_sdk::identity::Identity;
use net_sdk::mesh::SessionMembership;
use serde::{Deserialize, Serialize};
use serde_json::json;

use super::lifecycle::{now_unix, state_dir};
use crate::error::{connection_failure, generic, invalid_args, CliError};

const FETCH_WAIT: Duration = Duration::from_secs(10);
/// Base64 of the largest descriptor, and its prefix.
const MAX_TEXT: usize = 16 * 1024;

impl From<LocalMeshError> for CliError {
    fn from(e: LocalMeshError) -> Self {
        match e {
            LocalMeshError::Refused(_) | LocalMeshError::Busy(_) => {
                let text = e.to_string();
                let more = if text.contains("state directory") {
                    " (--state-dir)"
                } else {
                    ""
                };
                invalid_args(text + more)
            }
            LocalMeshError::State(_) => generic(e.to_string()),
            LocalMeshError::Connect(_) => connection_failure(e.to_string()),
        }
    }
}

/// The open mesh that `join`'s argument names, or `None` for a join token.
pub(crate) fn join_target(raw: &str, profile: &str) -> Result<Option<MeshRef>, CliError> {
    let open = raw.contains('#') || raw.starts_with(DESCRIPTOR_PREFIX) || raw == PUBLIC;
    if open || local::find(profile, |d| d.name() == raw).is_ok_and(|found| found.is_some()) {
        return Ok(Some(MeshRef::parse(raw)?));
    }
    Ok(None)
}

/// Resolve `mesh`. `explicit` is `--state-dir`; without it the directory
/// follows from the profile, the mesh and `role` (`None` for `up`).
pub(crate) async fn select(
    mesh: &MeshRef,
    explicit: Option<PathBuf>,
    profile: &str,
    role: Option<&str>,
) -> Result<Selected, CliError> {
    let place = Place {
        profile,
        role,
        state_dir: explicit.as_deref(),
    };
    let (source, root) = match mesh {
        MeshRef::Named(name) => return Ok(Selected::named(name, place)?),
        MeshRef::Descriptor { source, root } => (source, root),
    };
    if !(source.starts_with("https://") || source.starts_with("http://")) {
        let text = super::mesh::read_descriptor(source)?;
        return Ok(Selected::described(&text, root, None, place)?);
    }
    // A server that answers with something else is as good as one that is down.
    let fetched =
        fetch(source)
            .await
            .and_then(|text| match MeshDescriptor::open(&text, root, now_unix()) {
                Ok(_) | Err(DescriptorError::Expired { .. }) => Ok(text),
                Err(e) => Err(invalid_args(format!("{source}: mesh descriptor: {e}"))),
            });
    match fetched {
        Ok(text) => Ok(Selected::described(
            &text,
            root,
            Some(source.clone()),
            place,
        )?),
        // Already a member: the hubs it knows will do.
        Err(e) => {
            let Some(known) = Selected::known(root, source, place)? else {
                return Err(e);
            };
            let name = known.name().map(|name| format!(" of `{name}`"));
            let name = name.unwrap_or_default();
            eprintln!("note: {e}; using the descriptor{name} from the last time");
            Ok(known)
        }
    }
}

/// The name of the private mesh in `dir`, which follows the `@`.
pub(crate) fn private_name(dir: &Path) -> String {
    let dir = dir.file_name().unwrap_or_default().to_string_lossy();
    dir.split_once('@').map_or("", |(_, name)| name).to_string()
}

/// The state of the private mesh `name`, marked as one before anything else is
/// written there. An existing directory of another kind is refused.
pub(crate) fn private_state(
    name: &str,
    explicit: Option<PathBuf>,
    profile: &str,
) -> Result<PathBuf, CliError> {
    if !local::usable_private_name(name) {
        return Err(invalid_args(
            "a private mesh is named with 1-64 characters of [A-Za-z0-9._-], and not `public`",
        ));
    }
    let state = match explicit {
        Some(state) => state,
        None if local::find(profile, |d| d.name() == name)?.is_some() => {
            return Err(invalid_args(format!(
                "an open mesh called `{name}` was joined here; choose another name"
            )))
        }
        None => local::private_dir(profile, name)?,
    };
    if is_private(&state) {
        return Ok(state);
    }
    let failed = |e: std::io::Error| generic(format!("{}: {e}", state.display()));
    std::fs::create_dir_all(&state).map_err(failed)?;
    if std::fs::read_dir(&state).map_err(failed)?.next().is_some() {
        return Err(invalid_args(format!(
            "{} is already used by a node that is not a private mesh",
            state.display()
        )));
    }
    local::mark_private(&state).map_err(failed)?;
    Ok(state)
}

/// Refuse a private node the key of an open mesh known here, by the id of its
/// trust domain: it is public.
pub(crate) fn refuse_public_key(
    domain: &net_sdk::bootstrap_credential::TrustDomainId,
    profile: &str,
) -> Result<(), CliError> {
    let open = meshes(profile)?.into_iter().filter_map(|(_, d)| d);
    for descriptor in open {
        if descriptor.trust_domain() == *domain {
            return Err(invalid_args(format!(
                "this is the public key of the open mesh `{}`; run on it with --mesh",
                descriptor.name()
            )));
        }
    }
    Ok(())
}

/// The state directory of `up` for `--mesh` / `--state-dir`, for the commands
/// that talk to a node or its state.
pub(crate) fn node_state(
    mesh: Option<&str>,
    explicit: Option<PathBuf>,
    profile: &str,
) -> Result<PathBuf, CliError> {
    let (Some(name), None) = (mesh, &explicit) else {
        return state_dir(explicit, profile);
    };
    let open = local::find(profile, |d| d.name() == name)?.map(|(dir, _)| dir);
    match (open, find_private(profile, name)?) {
        (Some(dir), None) | (None, Some(dir)) => Ok(dir),
        (None, None) => Err(invalid_args(format!(
            "no mesh called `{name}` is known here"
        ))),
        (Some(_), Some(_)) => Err(invalid_args(format!(
            "`{name}` is both an open and a private mesh here; name one with --state-dir"
        ))),
    }
}

/// [`Selected::join_as`] for a node whose state this process already holds.
pub(crate) fn open(selected: &Selected, identity: Identity) -> Result<OpenMeshJoin, CliError> {
    Ok(note_expired(selected.join_as(identity, false)?))
}

fn note_expired(join: OpenMeshJoin) -> OpenMeshJoin {
    if now_unix() >= join.descriptor().not_after() {
        eprintln!(
            "note: the descriptor of `{}` has expired; the hubs it names are still tried",
            join.descriptor().name()
        );
    }
    join
}

fn in_state(state: &Path, e: OpenMeshError) -> CliError {
    use net::adapter::net::behavior::enrollment_storage::StorageError;
    match e {
        OpenMeshError::Storage(StorageError::Busy) => {
            LocalMeshError::Busy(state.to_path_buf()).into()
        }
        other => generic(format!("{}: {other}", state.display())),
    }
}

/// The sessions a member accepts: `asked`, and with `hub_org` the organization
/// that certifies the hubs. A node without an organization accepts anyone.
pub(crate) fn membership(
    join: &OpenMeshJoin,
    asked: SessionMembership,
    hub_org: bool,
) -> SessionMembership {
    match asked {
        SessionMembership::Members { mut partners } => {
            let hubs = join.descriptor().hub_org().filter(|_| hub_org);
            partners.extend(hubs.filter(|org| !partners.contains(org)));
            SessionMembership::Members { partners }
        }
        SessionMembership::Anyone => SessionMembership::Anyone,
    }
}

/// Say that strangers can see which organization `node` belongs to, if its
/// state is that of an open mesh. Its announcement carries that, and private
/// discovery among the members depends on it.
pub(crate) fn note_public_org(state: &Path, node: &net::adapter::net::MeshNode) {
    let Some(authority) = node.node_authority() else {
        return;
    };
    if state.join(OPEN_SUBDIR).exists() {
        eprintln!(
            "note: anyone on this open mesh can see that this node belongs to organization {}. \
             To keep that to yourselves, use a private mesh: `net-mesh up --mesh <name> --private`",
            hex::encode(authority.owner_org().0)
        );
    }
}

/// `--mesh` finds its hubs in the descriptor and its key too.
pub(crate) fn refuse_peer(args: &super::aggregator::RemoteAttachArgs) -> Result<(), CliError> {
    let named = args.node_addr.is_some()
        || args.node_pubkey.is_some()
        || args.remote_node_id.is_some()
        || args.psk_hex.is_some()
        || args.membership.is_some()
        || args.inspect_target;
    if named {
        return Err(invalid_args(
            "--mesh finds its own peers; of the peer flags only --bind applies",
        ));
    }
    Ok(())
}

/// The hubs that `--via` names.
pub(crate) fn hubs(via: &[String]) -> Result<Vec<HubContact>, CliError> {
    via.iter().map(|hub| super::mesh::parse_hub(hub)).collect()
}

/// Have `join` try `hubs` first, in this order.
pub(crate) fn use_hubs(join: &OpenMeshJoin, hubs: &[HubContact]) -> Result<(), CliError> {
    for hub in hubs.iter().rev() {
        join.use_hub(hub)
            .map_err(|e| generic(format!("remember the hub: {e}")))?;
    }
    Ok(())
}

/// Start `wrap` or `mcp serve` as a member of `mesh`, in its own state.
/// Refuses when no hub answers.
pub(crate) async fn attach_role(
    mesh: &str,
    explicit: Option<PathBuf>,
    profile: &str,
    role: &str,
    bind: Option<&str>,
    policy: &super::joined::JoinedPolicyArgs,
) -> Result<(net_sdk::Mesh, String, super::joined::JoinedGuard), CliError> {
    let accepts = policy.session_membership()?;
    let via = hubs(&policy.via)?;
    let selected = select(&MeshRef::parse(mesh)?, explicit, profile, Some(role)).await?;
    let join = tokio::task::spawn_blocking(move || {
        let join = note_expired(selected.join(false)?);
        use_hubs(&join, &via)?;
        Ok::<_, CliError>((join, selected.state))
    });
    let (join, state) = join
        .await
        .map_err(|e| generic(format!("node state task failed: {e}")))??;
    let bind = match bind {
        Some(bind) => crate::context::parse_bind_literal(bind)?,
        None => join.outbound_bind(),
    };
    let failed =
        |e: net_sdk::error::SdkError| connection_failure(format!("mesh start on {bind}: {e}"));
    let accepts = membership(&join, accepts, !policy.no_hub_org);
    let builder = join.mesh_builder(bind).map_err(failed)?;
    // `wrap` and `mcp serve` read no events: strangers could only fill the queue.
    let mesh = builder.session_membership(accepts).inbound_queue_bytes(0);
    let mesh = mesh.build().await.map_err(failed)?;
    super::joined::install_membership(&mesh, &state)?;
    mesh.start().map_err(failed)?;
    let link = join
        .keep_attached(&mesh, ATTACH_WAIT)
        .await
        .map_err(|e| connection_failure(e.to_string()))?;
    let state = link.state();
    if let Some(e) = state.error {
        return Err(connection_failure(format!(
            "no hub of `{}` answered: {e}",
            join.descriptor().name()
        )));
    }
    let path = state
        .hub
        .map_or_else(|| "none".to_string(), |h| h.path.to_string());
    let guard = super::joined::JoinedGuard::new((join, link));
    Ok((mesh, path, guard))
}

/// `net-mesh join <descriptor>#<root key>`: install the join and prove that a
/// hub answers. Nobody is asked and nothing is confirmed.
pub(crate) async fn run_join(
    args: super::enrollment::JoinArgs,
    mesh: MeshRef,
    profile: &str,
) -> Result<serde_json::Value, CliError> {
    let selected = select(&mesh, args.state_dir, profile, None).await?;
    let state = selected.state.clone();
    let rejoin = args.rejoin;
    let via = hubs(&args.via)?;
    let join = tokio::task::spawn_blocking(move || {
        let join = note_expired(selected.join(rejoin)?);
        use_hubs(&join, &via)?;
        Ok::<_, CliError>(join)
    });
    let join = join
        .await
        .map_err(|e| generic(format!("node state task failed: {e}")))??;
    let entity = join.identity().entity_id().clone();
    let descriptor = join.descriptor();
    let failed = |e: String| {
        connection_failure(format!(
            "joined `{}`, but no hub answered ({e}); `net-mesh up` goes on trying",
            descriptor.name()
        ))
    };
    let builder = join
        .mesh_builder(join.outbound_bind())
        .map_err(|e| failed(e.to_string()))?;
    let node = builder.build().await.map_err(|e| failed(e.to_string()))?;
    super::joined::install_membership(&node, &state)?;
    node.start().map_err(|e| failed(e.to_string()))?;
    let hub = join.attach(&node, args.wait).await;
    let origin = node.origin_hash();
    let _ = node.shutdown().await;
    let hub = hub.map_err(|e| failed(e.to_string()))?;
    Ok(json!({
        "state": "joined",
        "mesh": descriptor.name(),
        "root": hex::encode(descriptor.root().as_bytes()),
        "trust_domain": descriptor.trust_domain().to_string(),
        "serial": descriptor.serial(),
        "device": hex::encode(entity.as_bytes()),
        // What a provider's `wrap --allow` takes.
        "origin_hash": format!("{origin:#x}"),
        "installed": true,
        "attached": hub.is_some(),
        "hub": hub.map(|h| format!("{:#018x}", h.node_id)),
        "attach_path": hub.map(|h| h.path.as_str()),
        "state_dir": state.display().to_string(),
    }))
}

/// Record that the node of `state` left its open mesh. A running one has to be
/// stopped first: it holds the join.
pub(crate) async fn leave(state: &Path) -> Result<serde_json::Value, CliError> {
    let selected = Selected::held(state.to_path_buf());
    let left = tokio::task::spawn_blocking(move || {
        let mut join = OpenMeshJoin::open(&selected.state.join(OPEN_SUBDIR))?;
        let newly = join.leave(now_unix())?;
        Ok::<_, OpenMeshError>((newly, join.left_at(), join.descriptor().name().to_string()))
    });
    let left = left
        .await
        .map_err(|e| generic(format!("leave task failed: {e}")))?;
    let (newly, left_at, name) = left.map_err(|e| in_state(state, e))?;
    Ok(json!({
        "state": "left",
        "mesh": name,
        "newly_left": newly,
        "left_at": left_at,
        "detail": "recorded on this machine only; `net-mesh join <descriptor> --rejoin` undoes it",
    }))
}

/// A running node's links on its open mesh: to a hub, and to its relay when the
/// descriptor lists this node as a hub that has one.
pub(crate) struct NodeLink {
    descriptor: MeshDescriptor,
    /// How others reach this node, if it is a hub that announces itself.
    contact: Option<String>,
    hub: HubLink,
    _relay: Option<super::enrollment::RelayLink>,
}

impl NodeLink {
    /// `at` is the address of a hub that the descriptor does not list.
    pub(crate) async fn start(
        join: &OpenMeshJoin,
        mesh: &net_sdk::Mesh,
        at: Option<EnrollmentEndpoint>,
    ) -> Result<Self, String> {
        let contact = at.map(|at| {
            super::mesh::format_hub(&HubContact {
                entity: join.identity().entity_id().clone(),
                noise_pubkey: *mesh.node().public_key(),
                endpoint: Some(at),
                relay: None,
            })
        });
        let descriptor = join.descriptor().clone();
        let me = join.identity().entity_id();
        let relay = descriptor.hubs().iter().find(|hub| hub.entity == *me);
        let relay = match relay.and_then(|hub| hub.relay.clone()) {
            Some(relay) => {
                let node = mesh.node().clone();
                Some(super::enrollment::RelayLink::start(node, relay, None).await)
            }
            None => None,
        };
        let hub = join.keep_attached(mesh, ATTACH_WAIT).await;
        Ok(Self {
            descriptor,
            contact,
            hub: hub.map_err(|e| e.to_string())?,
            _relay: relay,
        })
    }

    pub(crate) fn report(&self) -> OpenMeshReport {
        let mut report = OpenMeshReport::of(&self.descriptor, &self.hub);
        report.contact = self.contact.clone();
        report
    }
}

/// How a running node stands on its open mesh.
#[derive(Serialize, Deserialize, Clone, Debug)]
pub(crate) struct OpenMeshReport {
    name: String,
    root: String,
    serial: u64,
    not_after: u64,
    /// The hub it is attached to. `null` when it is a hub itself and has no
    /// other, or while none answers.
    hub: Option<String>,
    path: Option<String>,
    attached: bool,
    detail: Option<String>,
    reattaches: u64,
    /// Hubs it remembers beside the listed ones.
    #[serde(default)]
    known_hubs: usize,
    /// On a hub, the other hubs it is connected to.
    #[serde(default)]
    peer_hubs: usize,
    /// What others give to `--via` to use this node as their hub.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    contact: Option<String>,
}

impl OpenMeshReport {
    pub(crate) fn of(descriptor: &MeshDescriptor, link: &HubLink) -> Self {
        let link = link.state();
        Self {
            name: descriptor.name().to_string(),
            root: hex::encode(descriptor.root().as_bytes()),
            serial: descriptor.serial(),
            not_after: descriptor.not_after(),
            hub: link.hub.map(|h| format!("{:#018x}", h.node_id)),
            path: link.hub.map(|h| h.path.to_string()),
            attached: link.hub.is_some(),
            detail: link.error,
            reattaches: link.reattaches,
            known_hubs: link.known_hubs,
            peer_hubs: link.peer_hubs,
            contact: None,
        }
    }
}

/// Fetch a descriptor. The signature decides whether it is used, so the server
/// is trusted with nothing; HTTPS keeps others from seeing what is asked for.
/// Plain HTTP is for a server on this machine.
async fn fetch(url: &str) -> Result<String, CliError> {
    let failed = |e: String| connection_failure(format!("fetch {url}: {e}"));
    let parsed = reqwest::Url::parse(url).map_err(|e| invalid_args(format!("{url}: {e}")))?;
    let local = match parsed.host_str() {
        Some("localhost") => true,
        Some(host) => host
            .trim_matches(['[', ']'])
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback()),
        None => false,
    };
    if parsed.scheme() != "https" && !local {
        return Err(invalid_args(format!("{url}: use https://")));
    }
    let client = reqwest::Client::builder()
        .use_preconfigured_tls(tls_config().map_err(|e| failed(e.to_string()))?)
        .https_only(!local)
        .timeout(FETCH_WAIT)
        .build()
        .map_err(|e| failed(e.to_string()))?;
    let answer = client.get(parsed).send().await;
    let mut answer = answer
        .and_then(reqwest::Response::error_for_status)
        .map_err(|e| failed(with_causes(&e.without_url())))?;
    let mut text = Vec::new();
    while let Some(chunk) = answer
        .chunk()
        .await
        .map_err(|e| failed(with_causes(&e.without_url())))?
    {
        text.extend_from_slice(&chunk);
        if text.len() > MAX_TEXT {
            return Err(failed("too large for a mesh descriptor".to_string()));
        }
    }
    String::from_utf8(text).map_err(|_| failed("not a mesh descriptor".to_string()))
}

/// `e` and what caused it; reqwest's own text leaves the reason out.
fn with_causes(e: &dyn std::error::Error) -> String {
    let mut text = e.to_string();
    let mut cause = e.source();
    while let Some(e) = cause {
        text = format!("{text}: {e}");
        cause = e.source();
    }
    text
}

/// The ring provider and the bundled Mozilla roots, without a process-global
/// provider, as `net-payments` has it.
fn tls_config() -> Result<rustls::ClientConfig, rustls::Error> {
    let mut roots = rustls::RootCertStore::empty();
    roots.add_parsable_certificates(webpki_root_certs::TLS_SERVER_ROOT_CERTS.iter().cloned());
    // Deprecated for its lack of post-quantum key exchange, with no
    // replacement for a build without aws-lc-rs.
    #[allow(deprecated)]
    let provider = rustls::crypto::ring::default_provider();
    let mut config = rustls::ClientConfig::builder_with_provider(std::sync::Arc::new(provider))
        .with_safe_default_protocol_versions()?
        .with_root_certificates(roots)
        .with_no_client_auth();
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    Ok(config)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_descriptor_is_not_fetched_in_the_clear() {
        for url in ["http://example.net/mesh", "http://10.0.0.1/mesh"] {
            let refused = fetch(url).await.unwrap_err().to_string();
            assert!(refused.contains("use https://"), "{refused}");
        }
    }
}
