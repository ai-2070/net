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
//! Each mesh has its own directory, `nodes/<profile>@<name>.<root prefix>`. It
//! is the state directory of `up` on that mesh; `wrap` and `mcp serve` have
//! theirs, with their own identities, under `roles/` in it, because the state
//! of one node has one owner.

use std::path::{Path, PathBuf};
use std::time::Duration;

use net_sdk::enrollment::attach::HubLink;
use net_sdk::enrollment::descriptor::{DescriptorError, MeshDescriptor, DESCRIPTOR_PREFIX};
use net_sdk::enrollment::open_mesh::{OpenMeshError, OpenMeshJoin};
use net_sdk::identity::{EntityId, Identity};
use net_sdk::mesh::SessionMembership;
use serde::{Deserialize, Serialize};
use serde_json::json;

use super::lifecycle::{now_unix, state_dir};
use crate::error::{connection_failure, generic, invalid_args, CliError};

/// The join of an open mesh, under a node's state directory.
pub(crate) const OPEN_SUBDIR: &str = "open-mesh";
/// The descriptor last seen, in the directory of a mesh. Public, and read by
/// name without taking the join's lock.
const DESCRIPTOR_FILE: &str = "descriptor";
const ROLES_SUBDIR: &str = "roles";
/// Marks the state of a mesh started with `--private`, so that it stays one
/// however it is started later.
const PRIVATE_FILE: &str = "private-mesh";
/// The mesh name kept for the project's own.
const PUBLIC: &str = "public";
/// How long the first attach may take.
pub(crate) const ATTACH_WAIT: Duration = Duration::from_secs(20);
const FETCH_WAIT: Duration = Duration::from_secs(10);
/// Base64 of the largest descriptor, and its prefix.
const MAX_TEXT: usize = 16 * 1024;

/// What `--mesh` (or `join`) names.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum MeshRef {
    Named(String),
    Descriptor { source: String, root: EntityId },
}

impl MeshRef {
    pub(crate) fn parse(raw: &str) -> Result<Self, CliError> {
        let no_root = || {
            invalid_args(
                "a mesh descriptor is named with the root key it must be signed by: \
                 <FILE or https:// address>#<64 hex characters>",
            )
        };
        if let Some((source, root)) = raw.rsplit_once('#') {
            let root = crate::parsers::hex_decode_32(root).map_err(|_| no_root())?;
            return Ok(Self::Descriptor {
                source: source.to_string(),
                root: EntityId::from_bytes(root),
            });
        }
        if raw.starts_with(DESCRIPTOR_PREFIX) || raw.contains(['/', '\\']) {
            return Err(no_root());
        }
        Ok(Self::Named(raw.to_string()))
    }
}

/// The open mesh that `join`'s argument names, or `None` for a join token.
pub(crate) fn join_target(raw: &str, profile: &str) -> Result<Option<MeshRef>, CliError> {
    let open = raw.contains('#') || raw.starts_with(DESCRIPTOR_PREFIX) || raw == PUBLIC;
    if open || find(profile, |d| d.name() == raw).is_ok_and(|found| found.is_some()) {
        return MeshRef::parse(raw).map(Some);
    }
    Ok(None)
}

/// A mesh found by `--mesh`, and the state directory to use for it.
pub(crate) struct Selected {
    pub(crate) state: PathBuf,
    /// The descriptor given or on record; `None` when only the state
    /// directory has it.
    descriptor: Option<MeshDescriptor>,
    source: Option<String>,
}

impl Selected {
    /// The mesh that `state` already belongs to.
    pub(crate) fn held(state: PathBuf) -> Self {
        Self {
            state,
            descriptor: None,
            source: None,
        }
    }
}

/// Resolve `mesh`. `explicit` is `--state-dir`; without it the directory
/// follows from the profile, the mesh and `role` (`None` for `up`).
pub(crate) async fn select(
    mesh: &MeshRef,
    explicit: Option<PathBuf>,
    profile: &str,
    role: Option<&str>,
) -> Result<Selected, CliError> {
    let place = |dir: PathBuf| match role {
        Some(role) => dir.join(ROLES_SUBDIR).join(role),
        None => dir,
    };
    let (source, root) = match mesh {
        MeshRef::Named(name) => {
            if let Some(state) = explicit.clone().filter(|s| s.join(OPEN_SUBDIR).exists()) {
                return Ok(Selected::held(state));
            }
            let private = find_private(profile, name)?.is_some();
            let (dir, descriptor) = find(profile, |d| d.name() == name)?.ok_or_else(|| {
                invalid_args(if private {
                    format!(
                        "`{name}` is a private mesh; only `up` takes it by name. A device \
                         that joined it runs `wrap` and `mcp serve` with --joined"
                    )
                } else if name == PUBLIC {
                    "this build does not know a public mesh yet".to_string()
                } else {
                    format!(
                        "no mesh called `{name}` was joined here; give its descriptor as \
                         <FILE or https:// address>#<root key>"
                    )
                })
            })?;
            return Ok(Selected {
                state: explicit.unwrap_or_else(|| place(dir)),
                descriptor: Some(descriptor),
                source: None,
            });
        }
        MeshRef::Descriptor { source, root } => (source, root),
    };
    let is_url = source.starts_with("https://") || source.starts_with("http://");
    let read = if is_url {
        fetch(source).await
    } else {
        super::mesh::read_descriptor(source)
    };
    let text = match read {
        Ok(text) => text,
        // Already a member: the hubs it knows will do.
        Err(e) if is_url => match find(profile, |d| d.root() == root)? {
            Some((dir, held)) => {
                eprintln!("note: {e}; using the descriptor from the last time");
                return Ok(Selected {
                    state: explicit.unwrap_or_else(|| place(dir)),
                    descriptor: Some(held),
                    source: Some(source.clone()),
                });
            }
            None => return Err(e),
        },
        Err(e) => return Err(e),
    };
    let descriptor = MeshDescriptor::open(&text, root, now_unix())
        .map_err(|e| invalid_args(format!("{source}: {e}")))?;
    if descriptor.name() == PUBLIC {
        return Err(invalid_args(
            "a mesh called `public` can only be the project's own; ask for another name",
        ));
    }
    let state = match explicit {
        Some(state) => state,
        None if find_private(profile, descriptor.name())?.is_some() => {
            return Err(invalid_args(format!(
                "a private mesh called `{}` exists here; give this open one a --state-dir",
                descriptor.name()
            )))
        }
        None => {
            let dir = mesh_dir(profile, &descriptor)?;
            remember(&dir, &descriptor)?;
            place(dir)
        }
    };
    Ok(Selected {
        state,
        descriptor: Some(descriptor),
        source: is_url.then(|| source.clone()),
    })
}

/// Whether `state` was started with `--private`.
pub(crate) fn is_private(state: &Path) -> bool {
    state.join(PRIVATE_FILE).exists()
}

fn private_dir(profile: &str, name: &str) -> Result<PathBuf, CliError> {
    Ok(state_dir(None, profile)?.with_file_name(format!("{profile}@{name}")))
}

/// The name of the private mesh in `dir`, which follows the `@`.
pub(crate) fn private_name(dir: &Path) -> String {
    let dir = dir.file_name().unwrap_or_default().to_string_lossy();
    dir.split_once('@').map_or("", |(_, name)| name).to_string()
}

/// The state directory of the private mesh `name`, if there is one.
pub(crate) fn find_private(profile: &str, name: &str) -> Result<Option<PathBuf>, CliError> {
    if !usable_private_name(name) {
        return Ok(None);
    }
    Ok(Some(private_dir(profile, name)?).filter(|dir| is_private(dir)))
}

/// A directory name that cannot be taken for that of an open mesh, which ends
/// in a part of its root key.
fn usable_private_name(name: &str) -> bool {
    let like_open = name
        .rsplit_once('.')
        .is_some_and(|(_, end)| end.len() == 16 && end.bytes().all(|b| b.is_ascii_hexdigit()));
    let allowed = |b: u8| b.is_ascii_alphanumeric() || b"._-".contains(&b);
    (1..=64).contains(&name.len()) && name.bytes().all(allowed) && !like_open && name != PUBLIC
}

/// The state of the private mesh `name`, marked as one before anything else is
/// written there. An existing directory of another kind is refused.
pub(crate) fn private_state(
    name: &str,
    explicit: Option<PathBuf>,
    profile: &str,
) -> Result<PathBuf, CliError> {
    if !usable_private_name(name) {
        return Err(invalid_args(
            "a private mesh is named with 1-64 characters of [A-Za-z0-9._-], and not `public`",
        ));
    }
    let state = match explicit {
        Some(state) => state,
        None if find(profile, |d| d.name() == name)?.is_some() => {
            return Err(invalid_args(format!(
                "an open mesh called `{name}` was joined here; choose another name"
            )))
        }
        None => private_dir(profile, name)?,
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
    std::fs::write(state.join(PRIVATE_FILE), b"").map_err(failed)?;
    Ok(state)
}

/// Refuse a private node the key of an open mesh known here: it is public.
pub(crate) fn refuse_public_key(
    key: &net_sdk::bootstrap_credential::Psk,
    profile: &str,
) -> Result<(), CliError> {
    let domain = key.trust_domain();
    let open = meshes(profile)?.into_iter().filter_map(|(_, d)| d);
    for descriptor in open {
        if descriptor.trust_domain() == domain {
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
    let open = find(profile, |d| d.name() == name)?.map(|(dir, _)| dir);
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

fn mesh_dir(profile: &str, descriptor: &MeshDescriptor) -> Result<PathBuf, CliError> {
    let base = state_dir(None, profile)?;
    let root = hex::encode(&descriptor.root().as_bytes()[..8]);
    Ok(base.with_file_name(format!("{profile}@{}.{root}", descriptor.name())))
}

/// The one mesh of `profile` whose descriptor `wanted` picks.
fn find(
    profile: &str,
    wanted: impl Fn(&MeshDescriptor) -> bool,
) -> Result<Option<(PathBuf, MeshDescriptor)>, CliError> {
    let mut found = None;
    for (dir, descriptor) in meshes(profile)? {
        let Some(descriptor) = descriptor.filter(|d| wanted(d)) else {
            continue;
        };
        if found.is_some() {
            return Err(invalid_args(format!(
                "two meshes called `{}` were joined here, with different roots; \
                 name the one you mean with --state-dir",
                descriptor.name()
            )));
        }
        found = Some((dir, descriptor));
    }
    Ok(found)
}

/// Every mesh of `profile` beside its own, with the descriptor of an open one.
pub(crate) fn meshes(profile: &str) -> Result<Vec<(PathBuf, Option<MeshDescriptor>)>, CliError> {
    let base = state_dir(None, profile)?;
    let Some(nodes) = base.parent() else {
        return Ok(Vec::new());
    };
    let entries = match std::fs::read_dir(nodes) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(generic(format!("{}: {e}", nodes.display()))),
    };
    let prefix = format!("{profile}@");
    let mut found = Vec::new();
    for entry in entries.flatten() {
        let dir = entry.path();
        if !entry.file_name().to_string_lossy().starts_with(&prefix) {
            continue;
        }
        if let Ok(text) = std::fs::read_to_string(dir.join(DESCRIPTOR_FILE)) {
            let descriptor = MeshDescriptor::inspect(&text)
                .map_err(|e| generic(format!("{}: {e}", dir.display())))?;
            found.push((dir, Some(descriptor)));
        } else if is_private(&dir) {
            found.push((dir, None));
        }
    }
    found.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(found)
}

/// Keep the newest descriptor of a mesh where it is found by name.
fn remember(dir: &Path, descriptor: &MeshDescriptor) -> Result<(), CliError> {
    let failed = |e: std::io::Error| generic(format!("{}: {e}", dir.display()));
    let path = dir.join(DESCRIPTOR_FILE);
    if let Ok(text) = std::fs::read_to_string(&path) {
        let held = MeshDescriptor::inspect(&text)
            .map_err(|e| generic(format!("{}: {e}", path.display())))?;
        if held.serial() >= descriptor.serial() {
            return Ok(());
        }
    }
    std::fs::create_dir_all(dir).map_err(failed)?;
    let staged = dir.join(format!("{DESCRIPTOR_FILE}.{}.tmp", std::process::id()));
    std::fs::write(&staged, descriptor.encode()).map_err(failed)?;
    std::fs::rename(&staged, &path).map_err(failed)
}

/// Open the join in the selected state, or install it as `identity`. Brings it
/// up to the descriptor that was given, unless what it holds is newer.
/// `rejoin` undoes an earlier `leave`.
pub(crate) fn open(
    selected: &Selected,
    identity: Identity,
    rejoin: bool,
) -> Result<OpenMeshJoin, CliError> {
    let state = &selected.state;
    let dir = state.join(OPEN_SUBDIR);
    let failed = |e: OpenMeshError| in_state(state, e);
    if state.join(super::enrollment::JOIN_SUBDIR).exists() || is_private(state) {
        return Err(invalid_args(format!(
            "{} belongs to a private mesh; an open mesh needs its own --state-dir",
            state.display()
        )));
    }
    if !dir.exists() {
        let Some(descriptor) = selected.descriptor.clone() else {
            return Err(invalid_args(format!(
                "{} has not joined an open mesh",
                state.display()
            )));
        };
        let root = descriptor.root().clone();
        let source = selected.source.clone();
        return OpenMeshJoin::install(&dir, identity, descriptor, &root, source, now_unix())
            .map_err(failed);
    }
    let mut join = OpenMeshJoin::open(&dir).map_err(failed)?;
    if let Some(at) = join.left_at() {
        if !rejoin {
            return Err(invalid_args(format!(
                "this node left the mesh at unix {at}; `net-mesh join <descriptor> --rejoin` \
                 joins it again"
            )));
        }
        join.rejoin().map_err(failed)?;
    }
    if let Some(given) = &selected.descriptor {
        match join.refresh(given.clone(), now_unix()) {
            Ok(_)
            | Err(OpenMeshError::Descriptor(
                DescriptorError::Rollback { .. } | DescriptorError::Expired { .. },
            )) => {}
            Err(e @ OpenMeshError::Descriptor(_)) => {
                return Err(invalid_args(format!(
                    "{} belongs to another mesh: {e}",
                    state.display()
                )))
            }
            Err(e) => return Err(failed(e)),
        }
    }
    if now_unix() >= join.descriptor().not_after() {
        eprintln!(
            "note: the descriptor of `{}` has expired; the hubs it names are still tried",
            join.descriptor().name()
        );
    }
    Ok(join)
}

fn in_state(state: &Path, e: OpenMeshError) -> CliError {
    use net::adapter::net::behavior::enrollment_storage::StorageError;
    match e {
        OpenMeshError::Storage(StorageError::Busy) => invalid_args(format!(
            "{} is in use by another process; stop it first, or use another --state-dir",
            state.display()
        )),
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
    let selected = select(&MeshRef::parse(mesh)?, explicit, profile, Some(role)).await?;
    let join = tokio::task::spawn_blocking(move || {
        let identity = super::lifecycle::member_identity(&selected.state)?;
        Ok::<_, CliError>((open(&selected, identity, false)?, selected.state))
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
    let mesh = builder.session_membership(accepts);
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
    let join = tokio::task::spawn_blocking(move || {
        let identity = super::lifecycle::member_identity(&selected.state)?;
        open(&selected, identity, rejoin)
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
    hub: HubLink,
    _relay: Option<super::enrollment::RelayLink>,
}

impl NodeLink {
    pub(crate) async fn start(join: &OpenMeshJoin, mesh: &net_sdk::Mesh) -> Result<Self, String> {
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
            hub: hub.map_err(|e| e.to_string())?,
            _relay: relay,
        })
    }

    pub(crate) fn report(&self) -> OpenMeshReport {
        OpenMeshReport::of(&self.descriptor, &self.hub)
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

    #[test]
    fn a_descriptor_is_only_named_with_its_root() {
        let root = "ab".repeat(32);
        for source in [
            "./street.mesh",
            "https://example.net/mesh",
            "netmesh-open_AA",
        ] {
            let named = MeshRef::parse(&format!("{source}#{root}")).unwrap();
            let expected = MeshRef::Descriptor {
                source: source.to_string(),
                root: EntityId::from_bytes([0xab; 32]),
            };
            assert_eq!(named, expected);
        }
        for bare in [
            "./street.mesh",
            "https://example.net/mesh",
            "netmesh-open_AA",
        ] {
            assert!(MeshRef::parse(bare).is_err(), "{bare}");
        }
        assert!(MeshRef::parse("street.mesh#abcd").is_err());
        assert_eq!(
            MeshRef::parse("street").unwrap(),
            MeshRef::Named("street".into())
        );
    }

    #[test]
    fn a_private_mesh_is_not_named_like_an_open_one() {
        for name in ["home", "home.lab", "a-b_c", "x.0123"] {
            assert!(usable_private_name(name), "{name}");
        }
        let long = "a".repeat(65);
        for name in ["", "public", "a/b", "a@b", "x.0123456789abcdef", &long] {
            assert!(!usable_private_name(name), "{name}");
        }
    }

    #[tokio::test]
    async fn a_descriptor_is_not_fetched_in_the_clear() {
        for url in ["http://example.net/mesh", "http://10.0.0.1/mesh"] {
            let refused = fetch(url).await.unwrap_err().to_string();
            assert!(refused.contains("use https://"), "{refused}");
        }
    }
}
