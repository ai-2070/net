// SPDX-License-Identifier: MIT OR Apache-2.0
//! The meshes of this machine beside a profile's own node, and
//! [`Mesh::join_open`], which puts a program on an open one.
//!
//! Each mesh has a directory beside the profile's: `<profile>@<name>.<part of
//! the root key>` for an open mesh, `<profile>@<name>` for a private one. It
//! is the state directory of `net-mesh up` on that mesh. Everything else that
//! runs on it (`wrap`, `mcp serve`, a program) has a directory and an identity
//! of its own under `roles/` in it, because one node has one owner. The CLI
//! uses this module too, so a mesh joined by one is known to the other.
//!
//! ```no_run
//! # async fn f() -> Result<(), Box<dyn std::error::Error>> {
//! use net_sdk::enrollment::local::OpenJoin;
//! let root = "7f…"; // the 64 hex characters its operators publish
//! let node = net_sdk::Mesh::join_open(OpenJoin::new(&format!("street.mesh#{root}"), "my-app")).await?;
//! println!("on {} through {:?}", node.link.descriptor().name(), node.link.state().hub);
//! node.mesh.shutdown().await?;
//! # Ok(()) }
//! ```

use std::io::Read as _;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use net::adapter::net::behavior::enrollment_storage::StorageError;
#[cfg(feature = "cortex")]
use net::adapter::net::behavior::org_authority::OrgAuthorityError;

use super::attach::{HubLink, HubLinkState};
use super::descriptor::{DescriptorError, MeshDescriptor, DESCRIPTOR_PREFIX, MAX_DESCRIPTOR_BYTES};
use super::node_state::{self, NodeStateError};
#[cfg(feature = "cortex")]
use super::node_state::{org_left_marker, AUTHORITY_SUBDIR};
use super::open_mesh::{OpenMeshError, OpenMeshJoin};
use crate::identity::{EntityId, Identity};
use crate::mesh::Mesh;
#[cfg(feature = "cortex")]
use crate::org::OrgProvisionError;

/// The join of an open mesh, under a node's state directory.
pub const OPEN_SUBDIR: &str = "open-mesh";
/// The join of a private mesh made with an invite, under the same.
pub const DEVICE_SUBDIR: &str = "join";
/// The descriptor last seen, in the directory of a mesh. Public, and read by
/// name without taking the join's lock.
const DESCRIPTOR_FILE: &str = "descriptor";
/// The address it was last had from, beside it.
const SOURCE_FILE: &str = "descriptor.source";
const ROLES_SUBDIR: &str = "roles";
/// Marks the state of a mesh started as a private one, so that it stays one
/// however it is started later.
const PRIVATE_FILE: &str = "private-mesh";
/// The mesh name kept for the project's own.
pub const PUBLIC: &str = "public";
/// How long the first attach may take, unless said otherwise.
pub const ATTACH_WAIT: Duration = Duration::from_secs(20);

/// Why a mesh could not be found, joined or started.
#[derive(Debug, thiserror::Error)]
pub enum LocalMeshError {
    /// What was asked for cannot be done as asked; the text says what can.
    #[error("{0}")]
    Refused(String),
    /// Another process runs the node of this state directory.
    #[error("{} is in use by another process; stop it first, or use another state directory", .0.display())]
    Busy(PathBuf),
    /// State on disk could not be read or written.
    #[error("{0}")]
    State(String),
    /// The node could not start, or no hub answered.
    #[error("{0}")]
    Connect(String),
}

type Result<T> = std::result::Result<T, LocalMeshError>;

fn refused(why: impl Into<String>) -> LocalMeshError {
    LocalMeshError::Refused(why.into())
}

fn failed(path: &Path, e: impl core::fmt::Display) -> LocalMeshError {
    LocalMeshError::State(format!("{}: {e}", path.display()))
}

fn now_unix() -> u64 {
    let now = SystemTime::now().duration_since(UNIX_EPOCH);
    now.map_or(0, |d| d.as_secs())
}

/// What names an open mesh.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MeshRef {
    /// One already joined on this machine.
    Named(String),
    /// One by its descriptor, and the root key it must be signed by. Whoever
    /// serves the descriptor is therefore not trusted.
    Descriptor {
        /// A file, an address or the text itself.
        source: String,
        /// The pinned root key.
        root: EntityId,
    },
}

impl MeshRef {
    /// Read `<name>` or `<descriptor>#<root key>`.
    pub fn parse(raw: &str) -> Result<Self> {
        let no_root = || {
            refused(
                "a mesh descriptor is named with the root key it must be signed by: \
                 <descriptor>#<64 hex characters>",
            )
        };
        if let Some((source, root)) = raw.rsplit_once('#') {
            return Ok(Self::Descriptor {
                source: source.to_string(),
                root: EntityId::from_bytes(from_hex(root).ok_or_else(no_root)?),
            });
        }
        if raw.starts_with(DESCRIPTOR_PREFIX) || raw.contains(['/', '\\']) {
            return Err(no_root());
        }
        Ok(Self::Named(raw.to_string()))
    }
}

fn from_hex(text: &str) -> Option<[u8; 32]> {
    let text = text.trim();
    let text = text.strip_prefix("0x").unwrap_or(text).as_bytes();
    let mut out = [0u8; 32];
    if text.len() != 2 * out.len() {
        return None;
    }
    for (byte, pair) in out.iter_mut().zip(text.as_chunks::<2>().0) {
        let digit = |c: u8| char::from(c).to_digit(16);
        *byte = u8::try_from(digit(pair[0])? * 16 + digit(pair[1])?).ok()?;
    }
    Some(out)
}

/// Whose state on a mesh is meant.
#[derive(Clone, Copy, Debug)]
pub struct Place<'a> {
    /// The profile the mesh belongs to.
    pub profile: &'a str,
    /// What runs, for its directory under the mesh; `None` for the mesh's own
    /// node, the one `net-mesh up` runs.
    pub role: Option<&'a str>,
    /// The state directory to use in place of the one that follows from these.
    pub state_dir: Option<&'a Path>,
}

impl Place<'_> {
    fn on(&self, mesh: PathBuf) -> PathBuf {
        match (self.state_dir, self.role) {
            (Some(dir), _) => dir.to_path_buf(),
            (None, Some(role)) => mesh.join(ROLES_SUBDIR).join(role),
            (None, None) => mesh,
        }
    }
}

/// A mesh that was found, and the state directory to use for it.
#[derive(Clone, Debug)]
pub struct Selected {
    /// The node's state directory.
    pub state: PathBuf,
    /// The descriptor given or on record; `None` when only the state
    /// directory has it.
    descriptor: Option<MeshDescriptor>,
    source: Option<String>,
    wanted: Wanted,
}

/// What a join that is already in the state directory has to be. A directory
/// that was named by hand may hold that of another mesh.
#[derive(Clone, Debug, Default)]
struct Wanted {
    name: Option<String>,
    root: Option<EntityId>,
    source: Option<String>,
}

impl Wanted {
    fn check(&self, join: &OpenMeshJoin, state: &Path) -> Result<()> {
        let held = join.descriptor();
        let other = |asked: &str| {
            refused(format!(
                "{} is on the mesh `{}`, not on {asked}, which needs its own state directory",
                state.display(),
                held.name(),
            ))
        };
        if let Some(name) = self.name.as_deref().filter(|name| *name != held.name()) {
            return Err(other(&format!("`{name}`")));
        }
        if self.root.as_ref().is_some_and(|root| root != held.root()) {
            return Err(other("one of that root key"));
        }
        match self.source.as_deref() {
            Some(source) if join.source() != Some(source) => Err(refused(format!(
                "{} did not join the mesh `{}` from {source}, so that may be another one",
                state.display(),
                held.name(),
            ))),
            _ => Ok(()),
        }
    }
}

impl Selected {
    /// The mesh that `state` already belongs to.
    pub fn held(state: PathBuf) -> Self {
        Self {
            state,
            descriptor: None,
            source: None,
            wanted: Wanted::default(),
        }
    }

    /// The name of the mesh, unless only the state directory has it.
    pub fn name(&self) -> Option<&str> {
        self.descriptor.as_ref().map(MeshDescriptor::name)
    }

    /// The mesh called `name` that was joined on this machine.
    pub fn named(name: &str, place: Place<'_>) -> Result<Self> {
        let wanted = Wanted {
            name: Some(name.to_string()),
            ..Wanted::default()
        };
        if let Some(state) = place.state_dir.filter(|s| s.join(OPEN_SUBDIR).exists()) {
            return Ok(Self {
                wanted,
                ..Self::held(state.to_path_buf())
            });
        }
        let private = find_private(place.profile, name)?.is_some();
        let (dir, descriptor) = find(place.profile, |d| d.name() == name)?.ok_or_else(|| {
            refused(if private {
                format!("`{name}` is a private mesh, and this takes an open one")
            } else if name == PUBLIC {
                "this build does not know a public mesh yet".to_string()
            } else {
                format!(
                    "no mesh called `{name}` was joined here; give its descriptor as \
                     <descriptor>#<root key>"
                )
            })
        })?;
        Ok(Self {
            state: place.on(dir),
            descriptor: Some(descriptor),
            source: None,
            wanted,
        })
    }

    /// The mesh that was joined here from `source` under the root key `root`,
    /// for when that has no usable descriptor now. The key alone does not tell:
    /// one root may sign several meshes.
    pub fn known(root: &EntityId, source: &str, place: Place<'_>) -> Result<Option<Self>> {
        let wanted = Wanted {
            name: None,
            root: Some(root.clone()),
            source: Some(source.to_string()),
        };
        if let Some(state) = place.state_dir.filter(|s| s.join(OPEN_SUBDIR).exists()) {
            return Ok(Some(Self {
                wanted,
                ..Self::held(state.to_path_buf())
            }));
        }
        let mut found = None;
        for (dir, descriptor) in meshes(place.profile)? {
            let came_from = std::fs::read_to_string(dir.join(SOURCE_FILE));
            let Some(descriptor) = descriptor
                .filter(|d| d.root() == root && came_from.is_ok_and(|from| from == source))
            else {
                continue;
            };
            if let Some(Self { descriptor, .. }) = &found {
                let other = descriptor.as_ref().map_or("", MeshDescriptor::name);
                return Err(refused(format!(
                    "`{other}` and another mesh were joined here from {source}; use the name of \
                     the one you mean"
                )));
            }
            found = Some(Self {
                state: place.on(dir),
                descriptor: Some(descriptor),
                source: Some(source.to_string()),
                wanted: Wanted::default(),
            });
        }
        Ok(found)
    }

    /// The mesh of the descriptor `text`, which must be signed by `root`. It is
    /// remembered here by its name. `source` is where a newer one can be had.
    /// One that has expired is refused, except to a node that joined with it.
    pub fn described(
        text: &str,
        root: &EntityId,
        source: Option<String>,
        place: Place<'_>,
    ) -> Result<Self> {
        let unusable = |e: DescriptorError| refused(format!("mesh descriptor: {e}"));
        let (descriptor, expired) = match MeshDescriptor::open(text, root, now_unix()) {
            Ok(descriptor) => (descriptor, None),
            // The root key was right.
            Err(e @ DescriptorError::Expired { .. }) => {
                (MeshDescriptor::inspect(text).map_err(unusable)?, Some(e))
            }
            Err(e) => return Err(unusable(e)),
        };
        let name = descriptor.name();
        if name == PUBLIC {
            return Err(refused(
                "a mesh called `public` can only be the project's own; ask for another name",
            ));
        }
        let state = if place.state_dir.is_some() {
            place.on(PathBuf::new())
        } else if find_private(place.profile, name)?.is_some() {
            return Err(refused(format!(
                "a private mesh called `{name}` exists here; name a state directory for this \
                 open one"
            )));
        } else {
            let dir = mesh_dir(place.profile, &descriptor)?;
            if expired.is_none() {
                remember(&dir, &descriptor, source.as_deref())?;
            }
            place.on(dir)
        };
        if let Some(e) = expired.filter(|_| !state.join(OPEN_SUBDIR).exists()) {
            return Err(unusable(e));
        }
        let wanted = Wanted {
            name: Some(name.to_string()),
            root: Some(root.clone()),
            source: None,
        };
        Ok(Self {
            state,
            descriptor: Some(descriptor),
            source,
            wanted,
        })
    }

    /// [`Self::join_as`] with the identity of the state, made on first use.
    pub fn join(&self, rejoin: bool) -> Result<OpenMeshJoin> {
        self.refuse_private()?;
        let (identity, has_key) =
            node_state::identity(&self.state).map_err(|e| in_node_state(&self.state, e))?;
        if has_key {
            return Err(self.private());
        }
        self.join_as(identity, rejoin)
    }

    /// Open the join in the selected state, or install it there as `identity`.
    /// Brings it up to the descriptor that was given, unless what it holds is
    /// newer. `rejoin` undoes an earlier leave.
    pub fn join_as(&self, identity: Identity, rejoin: bool) -> Result<OpenMeshJoin> {
        self.refuse_private()?;
        let state = &self.state;
        let dir = state.join(OPEN_SUBDIR);
        if !dir.exists() {
            let Some(descriptor) = self.descriptor.clone() else {
                return Err(refused(format!(
                    "{} has not joined an open mesh",
                    state.display()
                )));
            };
            let (root, source) = (descriptor.root().clone(), self.source.clone());
            return OpenMeshJoin::install(&dir, identity, descriptor, &root, source, now_unix())
                .map_err(|e| in_join(state, e));
        }
        let mut join = OpenMeshJoin::open(&dir).map_err(|e| in_join(state, e))?;
        self.wanted.check(&join, state)?;
        if let Some(at) = join.left_at() {
            if !rejoin {
                return Err(refused(format!(
                    "this node left the mesh at unix {at}; `net-mesh join <descriptor> \
                     --rejoin` joins it again"
                )));
            }
            join.rejoin().map_err(|e| in_join(state, e))?;
        }
        let Some(given) = &self.descriptor else {
            return Ok(join);
        };
        match join.refresh(given.clone(), now_unix()) {
            Ok(_)
            | Err(OpenMeshError::Descriptor(
                DescriptorError::Rollback { .. } | DescriptorError::Expired { .. },
            )) => {
                // A later start asks for it by this address when it does not
                // answer.
                if let Some(source) = &self.source {
                    join.set_source(source).map_err(|e| in_join(state, e))?;
                }
                Ok(join)
            }
            Err(e @ OpenMeshError::Descriptor(_)) => Err(refused(format!(
                "{} belongs to another mesh: {e}",
                state.display()
            ))),
            Err(e) => Err(in_join(state, e)),
        }
    }

    fn refuse_private(&self) -> Result<()> {
        if self.state.join(DEVICE_SUBDIR).exists() || is_private(&self.state) {
            return Err(self.private());
        }
        Ok(())
    }

    fn private(&self) -> LocalMeshError {
        refused(format!(
            "{} belongs to a private mesh; an open mesh needs its own state directory",
            self.state.display()
        ))
    }
}

fn in_join(state: &Path, e: OpenMeshError) -> LocalMeshError {
    match e {
        OpenMeshError::Storage(StorageError::Busy) => LocalMeshError::Busy(state.to_path_buf()),
        e => failed(state, e),
    }
}

fn in_node_state(state: &Path, e: NodeStateError) -> LocalMeshError {
    match e {
        NodeStateError::Storage(StorageError::Busy) => LocalMeshError::Busy(state.to_path_buf()),
        NodeStateError::Profile | NodeStateError::NoDataDir => refused(e.to_string()),
        e => failed(state, e),
    }
}

/// Whether `state` was started as a private mesh.
pub fn is_private(state: &Path) -> bool {
    state.join(PRIVATE_FILE).exists()
}

/// Mark the empty directory `state` as that of a private mesh.
pub fn mark_private(state: &Path) -> std::io::Result<()> {
    std::fs::write(state.join(PRIVATE_FILE), b"")
}

/// Where the private mesh `name` is kept.
pub fn private_dir(profile: &str, name: &str) -> Result<PathBuf> {
    beside(profile, name)
}

fn beside(profile: &str, mesh: &str) -> Result<PathBuf> {
    let own = node_state::state_dir(profile).map_err(|e| refused(e.to_string()))?;
    Ok(own.with_file_name(format!("{profile}@{mesh}")))
}

/// The state directory of the private mesh `name`, if there is one.
pub fn find_private(profile: &str, name: &str) -> Result<Option<PathBuf>> {
    if !usable_private_name(name) {
        return Ok(None);
    }
    Ok(Some(private_dir(profile, name)?).filter(|dir| is_private(dir)))
}

/// Whether `name` can be that of a private mesh: a directory name that cannot
/// be taken for that of an open mesh, which ends in a part of its root key.
pub fn usable_private_name(name: &str) -> bool {
    let like_open = name
        .rsplit_once('.')
        .is_some_and(|(_, end)| end.len() == 16 && end.bytes().all(|b| b.is_ascii_hexdigit()));
    usable_name(name) && !like_open && name != PUBLIC
}

fn usable_name(name: &str) -> bool {
    let allowed = |b: u8| b.is_ascii_alphanumeric() || b"._-".contains(&b);
    (1..=64).contains(&name.len()) && name.bytes().all(allowed)
}

fn mesh_dir(profile: &str, descriptor: &MeshDescriptor) -> Result<PathBuf> {
    let root = descriptor.root().as_bytes()[..8].iter();
    let root: String = root.map(|b| format!("{b:02x}")).collect();
    beside(profile, &format!("{}.{root}", descriptor.name()))
}

/// The one open mesh of `profile` whose descriptor `wanted` picks.
pub fn find(
    profile: &str,
    wanted: impl Fn(&MeshDescriptor) -> bool,
) -> Result<Option<(PathBuf, MeshDescriptor)>> {
    let mut found = None;
    for (dir, descriptor) in meshes(profile)? {
        let Some(descriptor) = descriptor.filter(|d| wanted(d)) else {
            continue;
        };
        if found.is_some() {
            return Err(refused(format!(
                "two meshes called `{}` were joined here, with different roots; \
                 name the state directory of the one you mean",
                descriptor.name()
            )));
        }
        found = Some((dir, descriptor));
    }
    Ok(found)
}

/// Every mesh of `profile` beside its own, with the descriptor of an open one.
/// One whose descriptor cannot be read is left out, with a warning.
pub fn meshes(profile: &str) -> Result<Vec<(PathBuf, Option<MeshDescriptor>)>> {
    let own = node_state::state_dir(profile).map_err(|e| refused(e.to_string()))?;
    let Some(nodes) = own.parent() else {
        return Ok(Vec::new());
    };
    let entries = match std::fs::read_dir(nodes) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(failed(nodes, e)),
    };
    let prefix = format!("{profile}@");
    let mut found = Vec::new();
    for entry in entries.flatten() {
        let dir = entry.path();
        if !entry.file_name().to_string_lossy().starts_with(&prefix) {
            continue;
        }
        if let Ok(text) = std::fs::read_to_string(dir.join(DESCRIPTOR_FILE)) {
            match MeshDescriptor::inspect(&text) {
                Ok(descriptor) => found.push((dir, Some(descriptor))),
                // It is no reason to refuse work on the others.
                Err(e) => tracing::warn!(
                    "passing over {}, which has an unusable mesh descriptor: {e}",
                    dir.display()
                ),
            }
        } else if is_private(&dir) {
            found.push((dir, None));
        }
    }
    found.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(found)
}

/// Keep the newest descriptor of a mesh where it is found by name, and where it
/// came from.
fn remember(dir: &Path, descriptor: &MeshDescriptor, source: Option<&str>) -> Result<()> {
    if let Some(source) = source {
        std::fs::create_dir_all(dir)
            .and_then(|()| std::fs::write(dir.join(SOURCE_FILE), source))
            .map_err(|e| failed(dir, e))?;
    }
    let path = dir.join(DESCRIPTOR_FILE);
    if let Ok(text) = std::fs::read_to_string(&path) {
        let held = MeshDescriptor::inspect(&text).map_err(|e| failed(&path, e))?;
        if held.serial() >= descriptor.serial() {
            return Ok(());
        }
    }
    // Two programs of one process may join at once.
    static STAGED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let n = STAGED.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let staged = dir.join(format!("{DESCRIPTOR_FILE}.{}.{n}.tmp", std::process::id()));
    std::fs::create_dir_all(dir)
        .and_then(|()| std::fs::write(&staged, descriptor.encode()))
        .and_then(|()| std::fs::rename(&staged, &path))
        .map_err(|e| failed(dir, e))
}

/// Read a descriptor from a file, or take `source` as one if it is the text.
/// Nothing is fetched: an address is refused.
pub fn read_descriptor(source: &str) -> Result<String> {
    if source.starts_with(DESCRIPTOR_PREFIX) {
        return Ok(source.to_string());
    }
    if source.starts_with("https://") || source.starts_with("http://") {
        return Err(refused(format!(
            "{source} is not fetched here; fetch it and give the text in its place. The root \
             key decides whether it is used, so the server need not be trusted"
        )));
    }
    let file = std::fs::File::open(source).map_err(|e| refused(format!("{source}: {e}")))?;
    let mut text = String::new();
    // Base64 of the largest descriptor, with room for the prefix.
    file.take(2 * MAX_DESCRIPTOR_BYTES as u64)
        .read_to_string(&mut text)
        .map_err(|e| refused(format!("{source}: {e}")))?;
    Ok(text)
}

/// Install the organization membership adopted in `state`, if there is one that
/// has not ended and was not left. Returns whether the node then belongs to an
/// organization, which anyone on an open mesh can see.
#[cfg(feature = "cortex")]
pub fn install_membership(
    mesh: &Mesh,
    state: &Path,
) -> std::result::Result<bool, OrgProvisionError> {
    let authority = state.join(AUTHORITY_SUBDIR);
    if !authority.exists() || org_left_marker(&authority).exists() {
        return Ok(false);
    }
    match mesh.install_org_authority(&authority) {
        Ok(()) => Ok(true),
        // A membership that ended leaves the node on the mesh without it.
        Err(OrgProvisionError::Authority(
            OrgAuthorityError::CertBelowFloor { .. } | OrgAuthorityError::CertInvalid(_),
        )) => Ok(false),
        Err(e) => Err(e),
    }
}

/// How a program joins an open mesh; see [`Mesh::join_open`].
#[derive(Clone, Debug)]
pub struct OpenJoin {
    /// The name of a mesh joined on this machine, or `<descriptor>#<root key>`
    /// with the descriptor's file or text.
    pub mesh: String,
    /// Names this program on the mesh, in 1-64 characters of `[A-Za-z0-9._-]`.
    /// The identity it gets is kept under this name and used the next time.
    /// Two copies running at once need two names.
    pub app: String,
    /// The profile whose meshes are looked at; the CLI's `--profile`.
    pub profile: String,
    /// Where to keep the identity instead of beside the CLI's state.
    pub state_dir: Option<PathBuf>,
    /// Where to bind. By default any free port of the address family that the
    /// hubs have.
    pub bind: Option<SocketAddr>,
    /// How long the hubs have to answer.
    pub wait: Duration,
}

impl OpenJoin {
    /// Join `mesh` as `app`, with the defaults of everything else.
    pub fn new(mesh: &str, app: &str) -> Self {
        Self {
            mesh: mesh.to_string(),
            app: app.to_string(),
            profile: "default".to_string(),
            state_dir: None,
            bind: None,
            wait: ATTACH_WAIT,
        }
    }

    fn select(&self) -> Result<Selected> {
        if !usable_name(&self.app) {
            return Err(refused(
                "a program is named with 1-64 characters of [A-Za-z0-9._-]",
            ));
        }
        // `app-` keeps it apart from the roles of the CLI.
        let role = format!("app-{}", self.app);
        let place = Place {
            profile: &self.profile,
            role: Some(&role),
            state_dir: self.state_dir.as_deref(),
        };
        match MeshRef::parse(&self.mesh)? {
            MeshRef::Named(name) => Selected::named(&name, place),
            MeshRef::Descriptor { source, root } => {
                Selected::described(&read_descriptor(&source)?, &root, None, place)
            }
        }
    }
}

/// A started node on an open mesh.
#[must_use = "dropping `link` stops looking for a hub and frees the identity"]
pub struct OpenMeshNode {
    /// The node.
    pub mesh: Mesh,
    /// What keeps it on the mesh. Keep it for as long as the node runs.
    pub link: OpenMeshLink,
}

/// Keeps a node attached to a hub of its open mesh, and its identity from being
/// used by a second process, until dropped.
#[derive(Debug)]
pub struct OpenMeshLink {
    // Dropped in this order: nothing attaches once the identity is free.
    hub: HubLink,
    join: OpenMeshJoin,
}

impl OpenMeshLink {
    /// The link to a hub as it is now.
    pub fn state(&self) -> HubLinkState {
        self.hub.state()
    }

    /// The descriptor the node runs on.
    pub fn descriptor(&self) -> &MeshDescriptor {
        self.join.descriptor()
    }

    /// See [`HubLink::pause`]. The identity stays taken.
    pub fn pause(&self) {
        self.hub.pause();
    }

    /// See [`HubLink::resume`].
    pub fn resume(&self, node: std::sync::Arc<net::adapter::net::MeshNode>) {
        self.hub.resume(node);
    }
}

impl Mesh {
    /// Put this program on an open mesh: find or install its identity there,
    /// start its node and attach it to a hub. Refuses when no hub answers.
    ///
    /// The mesh key is public, so anyone may be on the other end. Whatever the
    /// node serves can be called by strangers, unless its handler checks
    /// `RpcContext::proven_caller`; and if the program's state holds an
    /// organization membership, everyone on the mesh can see which.
    pub async fn join_open(join: OpenJoin) -> Result<OpenMeshNode> {
        let (bind, wait) = (join.bind, join.wait);
        let opened = tokio::task::spawn_blocking(move || {
            let selected = join.select()?;
            Ok((selected.join(false)?, selected.state))
        });
        let (join, state) = opened
            .await
            .map_err(|e| LocalMeshError::State(format!("node state task failed: {e}")))??;
        let bind = bind.unwrap_or_else(|| join.outbound_bind());
        let connect = |e: String| LocalMeshError::Connect(format!("mesh start on {bind}: {e}"));
        let mesh = join
            .mesh_builder(bind)
            .map_err(|e| connect(e.to_string()))?;
        let mesh = mesh.build().await.map_err(|e| connect(e.to_string()))?;
        // Without `cortex` the SDK has no organizations: the node joins as
        // anybody does.
        #[cfg(not(feature = "cortex"))]
        let _ = state;
        #[cfg(feature = "cortex")]
        install_membership(&mesh, &state)
            .map_err(|e| LocalMeshError::State(format!("org authority: {e}")))?;
        mesh.start().map_err(|e| connect(e.to_string()))?;
        let hub = join.keep_attached(&mesh, wait).await;
        let error = match &hub {
            Ok(hub) => hub.state().error,
            Err(e) => Some(e.to_string()),
        };
        match (hub, error) {
            (Ok(hub), None) => Ok(OpenMeshNode {
                mesh,
                link: OpenMeshLink { hub, join },
            }),
            (hub, error) => {
                drop(hub);
                let _ = mesh.shutdown().await;
                Err(LocalMeshError::Connect(format!(
                    "no hub of `{}` answered: {}",
                    join.descriptor().name(),
                    error.unwrap_or_default()
                )))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_descriptor_is_only_named_with_its_root() {
        let sources = [
            "./street.mesh",
            "https://example.net/mesh",
            "netmesh-open_AA",
        ];
        for source in sources {
            for root in ["ab".repeat(32), format!("0x{}", "AB".repeat(32))] {
                let named = MeshRef::parse(&format!("{source}#{root}")).unwrap();
                let expected = MeshRef::Descriptor {
                    source: source.to_string(),
                    root: EntityId::from_bytes([0xab; 32]),
                };
                assert_eq!(named, expected);
            }
            assert!(MeshRef::parse(source).is_err(), "{source}");
        }
        for root in ["abcd".to_string(), "xy".repeat(32), "é".repeat(32)] {
            assert!(MeshRef::parse(&format!("street.mesh#{root}")).is_err());
        }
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
}
