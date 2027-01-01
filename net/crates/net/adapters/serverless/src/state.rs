// SPDX-License-Identifier: MIT OR Apache-2.0
//! The state directory. Everything in it is for its owner only, and a file is
//! replaced as a whole: written next to it, flushed, and renamed.
//!
//! On Windows the first is for whoever sets it up to see to. Files take the
//! permissions of their directory there, and [`State::warn_if_open`] says so.

use std::io::Write as _;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};

use ed25519_dalek::SigningKey;
use serde::{de::DeserializeOwned, Deserialize, Serialize};

use crate::contract::{self, DEFAULT_PAYLOAD_BYTES, MAX_PAYLOAD_BYTES};
use crate::endpoint::HostPolicy;
use crate::scope::ScopeDoc;

/// Something about the state directory or what is in it.
#[derive(Debug, thiserror::Error)]
#[error("{}: {why}", path.display())]
pub struct StateError {
    /// Which file.
    pub path: PathBuf,
    /// What is wrong with it.
    pub why: String,
}

/// A node that every hosted identity connects to.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Peer {
    /// Its identity.
    pub entity: String,
    /// Where it listens.
    pub addr: SocketAddr,
    /// Its Noise key.
    pub noise_key: String,
}

/// The most deployments in one forward. Measured with `examples/capacity.rs`; each
/// has a node, and a session with every other.
pub const MAX_DEPLOYMENTS: usize = 32;

fn default_deployments() -> usize {
    16
}
fn default_payload() -> usize {
    DEFAULT_PAYLOAD_BYTES
}

/// `forward.json`: what the operator decides.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// The one organization that this forward belongs to.
    pub organization: String,
    /// Where clients reach it, over the proxy that ends their TLS. It has to be a
    /// loopback address, because what arrives here has no TLS any more.
    pub listen: SocketAddr,
    /// Nodes to connect every hosted identity to.
    #[serde(default)]
    pub peers: Vec<Peer>,
    /// Organizations whose members may connect, besides our own.
    #[serde(default)]
    pub partners: Vec<String>,
    /// Where endpoints may be, whatever a credential's scope says.
    #[serde(default)]
    pub hosts: HostPolicy,
    /// How many deployments it hosts at most. Each costs a mesh node.
    #[serde(default = "default_deployments")]
    pub max_deployments: usize,
    /// The bound on a payload.
    #[serde(default = "default_payload")]
    pub max_payload_bytes: usize,
}

impl Config {
    fn check(&self) -> Result<(), String> {
        contract::key(&self.organization).map_err(|_| "`organization` is not an id")?;
        if !self.listen.ip().is_loopback() {
            return Err("`listen` has to be a loopback address: put a TLS proxy in front".into());
        }
        if self.max_payload_bytes > MAX_PAYLOAD_BYTES {
            return Err(format!(
                "`max_payload_bytes` is at most {MAX_PAYLOAD_BYTES}"
            ));
        }
        if self.max_deployments > MAX_DEPLOYMENTS {
            return Err(format!("`max_deployments` is at most {MAX_DEPLOYMENTS}"));
        }
        for partner in &self.partners {
            contract::key(partner).map_err(|_| "a partner is not an id")?;
        }
        for peer in &self.peers {
            contract::key(&peer.entity).map_err(|_| "a peer's `entity` is not an id")?;
            contract::key(&peer.noise_key).map_err(|_| "a peer's `noise_key` is not a key")?;
        }
        self.hosts.check()
    }
}

/// `deployment.json` of one identity.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Deployment {
    /// Where its node listens.
    pub bind: SocketAddr,
    /// The function's public key. None for the shared identity.
    pub workload_key: Option<String>,
    /// What the function may do. None for the shared identity.
    pub scope: Option<ScopeDoc>,
    /// Its key was disabled.
    #[serde(default)]
    pub disabled: bool,
}

/// The envelope that `net-mesh org grant-dispatcher` and `grant-capability` write.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct GrantFile<T> {
    pub(crate) version: u32,
    pub(crate) grant: T,
}

/// A state directory.
#[derive(Clone, Debug)]
pub struct State {
    dir: PathBuf,
}

/// What is in the name of a file that is not complete yet.
const STAGED: &str = ".tmp.";

impl State {
    /// The state directory at `dir`. It is not looked at yet.
    pub fn at(dir: impl Into<PathBuf>) -> Self {
        Self { dir: dir.into() }
    }

    /// A path in it.
    pub fn path(&self, name: &str) -> PathBuf {
        self.dir.join(name)
    }

    /// The directory of an identity.
    pub fn identity_dir(&self, label: &str, shared: bool) -> PathBuf {
        if shared {
            self.dir.join("shared")
        } else {
            self.dir.join("deployments").join(label)
        }
    }

    /// Make a directory that only we can read, or make it so if it is there.
    pub fn create_dir(path: &Path) -> Result<(), StateError> {
        let mut builder = std::fs::DirBuilder::new();
        builder.recursive(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt as _;
            builder.mode(0o700);
        }
        builder.create(path).map_err(|e| fail(path, e))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700))
                .map_err(|e| fail(path, e))?;
        }
        Ok(())
    }

    /// Say so where this cannot keep the secrets to their owner.
    pub fn warn_if_open(&self) {
        #[cfg(not(unix))]
        tracing::warn!(
            state = %self.dir.display(),
            "this directory holds the keys of every hosted identity, and on this system its files \
             can be read by whoever may read the directory: let only the forward's own account"
        );
    }

    /// Whether [`Self::stage`] gave a file this name. Operators name their grants as
    /// they like, so it takes more than [`STAGED`] somewhere in it.
    fn is_staged(name: &str) -> bool {
        name.rsplit_once(STAGED)
            .is_some_and(|(_, random)| contract::hex_bytes::<8>(random).is_ok())
    }

    /// Remove what a process that was killed in the middle of a write has left. Only
    /// for whoever holds the lock.
    pub(crate) fn clean(&self) {
        let mut all = vec![self.dir.clone(), self.identity_dir("", true)];
        for label in self.labels().unwrap_or_default() {
            all.push(self.identity_dir(&label, false));
        }
        for dir in all {
            for entry in std::fs::read_dir(dir).into_iter().flatten().flatten() {
                if entry.file_name().to_str().is_some_and(Self::is_staged) {
                    let _ = std::fs::remove_file(entry.path());
                }
            }
        }
    }

    fn create_new(path: &Path) -> std::io::Result<std::fs::File> {
        let mut options = std::fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt as _;
            options.mode(0o600);
        }
        options.open(path)
    }

    /// Replace a file, or create it.
    pub fn write(path: &Path, bytes: &[u8]) -> Result<(), StateError> {
        Self::put(path, bytes).map_err(|e| fail(path, e))
    }

    /// Write `bytes` next to `path`, whole and on disk, for [`Self::put`] and
    /// [`Self::claim`] to give it its name.
    fn stage(path: &Path, bytes: &[u8]) -> std::io::Result<PathBuf> {
        // Not the process id, which is the same at every start in a container.
        let mut random = [0u8; 8];
        getrandom::fill(&mut random).map_err(std::io::Error::other)?;
        let mut staged = path.as_os_str().to_os_string();
        staged.push(format!("{STAGED}{}", hex::encode(random)));
        let staged = PathBuf::from(staged);
        let mut file = Self::create_new(&staged)?;
        let written = file.write_all(bytes).and_then(|()| file.sync_all());
        if written.is_err() {
            let _ = std::fs::remove_file(&staged);
        }
        written.map(|()| staged)
    }

    fn put(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
        let staged = Self::stage(path, bytes)?;
        std::fs::rename(&staged, path).inspect_err(|_| {
            let _ = std::fs::remove_file(&staged);
        })?;
        Self::sync_parent(path)
    }

    /// [`Self::put`], unless there is such a file. A second name for a file is never
    /// given in place of another, and the file is whole when it gets it.
    fn claim(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
        let staged = Self::stage(path, bytes)?;
        let claimed = std::fs::hard_link(&staged, path);
        let _ = std::fs::remove_file(&staged);
        match claimed {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => return Err(e),
            // Not every file system has second names. Without them a kill at this very
            // moment leaves a file that is not whole, which is refused when it is read.
            Err(_) => {
                let mut file = Self::create_new(path)?;
                let written = file.write_all(bytes).and_then(|()| file.sync_all());
                written.inspect_err(|_| {
                    let _ = std::fs::remove_file(path);
                })?;
            }
        }
        Self::sync_parent(path)
    }

    /// A new name is on disk once its directory is.
    fn sync_parent(_path: &Path) -> std::io::Result<()> {
        #[cfg(unix)]
        if let Some(parent) = _path.parent() {
            std::fs::File::open(parent)?.sync_all()?;
        }
        Ok(())
    }

    /// Replace a JSON file.
    pub fn write_json(path: &Path, value: &impl Serialize) -> Result<(), StateError> {
        let mut bytes = serde_json::to_vec_pretty(value).map_err(|e| fail(path, e))?;
        bytes.push(b'\n');
        Self::write(path, &bytes)
    }

    /// Read a JSON file.
    pub fn read_json<T: DeserializeOwned>(path: &Path) -> Result<T, StateError> {
        let bytes = std::fs::read(path).map_err(|e| fail(path, e))?;
        serde_json::from_slice(&bytes).map_err(|e| fail(path, e))
    }

    /// [`Self::read_json`], or nothing if there is no such file.
    pub fn read_json_if_there<T: DeserializeOwned>(path: &Path) -> Result<Option<T>, StateError> {
        match std::fs::read(path) {
            Ok(bytes) => serde_json::from_slice(&bytes)
                .map(Some)
                .map_err(|e| fail(path, e)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(fail(path, e)),
        }
    }

    /// Read 32 secret bytes, 64 hex digits. Refused if others can read the file.
    pub fn read_secret(path: &Path) -> Result<[u8; 32], StateError> {
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            let mode = std::fs::metadata(path)
                .map_err(|e| fail(path, e))?
                .permissions()
                .mode();
            if mode & 0o077 != 0 {
                return Err(fail(path, "others can read this secret: chmod 600"));
            }
        }
        let text = std::fs::read_to_string(path).map_err(|e| fail(path, e))?;
        // Not what it says instead: it may be a secret all the same.
        contract::key(text.trim_end()).map_err(|_| fail(path, "not 64 lower-case hex digits"))
    }

    /// Write 32 secret bytes to a file that is not there yet. Of two that try this at
    /// once, one is refused.
    pub fn write_secret(path: &Path, secret: &[u8; 32]) -> Result<(), StateError> {
        Self::claim(path, format!("{}\n", hex::encode(secret)).as_bytes()).map_err(|e| {
            match e.kind() {
                std::io::ErrorKind::AlreadyExists => fail(path, "already there"),
                _ => fail(path, e),
            }
        })
    }

    /// `forward.json`.
    pub fn config(&self) -> Result<Config, StateError> {
        let path = self.path("forward.json");
        let config: Config = Self::read_json(&path)?;
        config.check().map_err(|why| fail(&path, why))?;
        Ok(config)
    }

    /// The forward's delivery key.
    pub fn forward_key(&self) -> Result<SigningKey, StateError> {
        let seed = Self::read_secret(&self.path("forward.key"))?;
        Ok(SigningKey::from_bytes(&seed))
    }

    /// The labels of all directories under `deployments`.
    pub fn labels(&self) -> Result<Vec<String>, StateError> {
        let path = self.dir.join("deployments");
        let entries = match std::fs::read_dir(&path) {
            Ok(entries) => entries,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) => return Err(fail(&path, e)),
        };
        let mut labels = Vec::new();
        for entry in entries {
            let entry = entry.map_err(|e| fail(&path, e))?;
            let name = entry.file_name();
            // Anything else, such as a desktop's index file, is not a deployment.
            if let Some(name) = name
                .to_str()
                .filter(|n| contract::is_label(n) && entry.path().is_dir())
            {
                labels.push(name.to_string());
            }
        }
        labels.sort();
        Ok(labels)
    }

    /// Every `<start>*<end>` in `dir`, in order.
    pub(crate) fn files(dir: &Path, start: &str, end: &str) -> Result<Vec<PathBuf>, StateError> {
        let mut files = Vec::new();
        for entry in std::fs::read_dir(dir).map_err(|e| fail(dir, e))? {
            let entry = entry.map_err(|e| fail(dir, e))?;
            let name = entry.file_name();
            if name
                .to_str()
                .is_some_and(|n| n.starts_with(start) && n.ends_with(end))
            {
                files.push(entry.path());
            }
        }
        files.sort();
        Ok(files)
    }
}

pub(crate) fn fail(path: &Path, why: impl std::fmt::Display) -> StateError {
    StateError {
        path: path.to_path_buf(),
        why: why.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_file_is_replaced_whole_and_is_ours() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("a.json");
        State::write_json(&path, &[1, 2, 3]).unwrap();
        State::write_json(&path, &[4]).unwrap();
        assert_eq!(State::read_json::<Vec<u8>>(&path).unwrap(), [4]);
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            let mode = std::fs::metadata(&path).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o600);
        }
    }

    #[test]
    fn a_secret_is_not_overwritten_and_not_read_from_an_open_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("k");
        State::write_secret(&path, &[7; 32]).unwrap();
        assert_eq!(State::read_secret(&path).unwrap(), [7; 32]);
        assert!(State::write_secret(&path, &[8; 32]).is_err());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o640)).unwrap();
            assert!(State::read_secret(&path).is_err());
        }
    }

    #[test]
    fn of_all_that_write_a_secret_at_once_one_has() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("k");
        let wrote: Vec<u8> = std::thread::scope(|scope| {
            let path = &path;
            let all: Vec<_> = (0..16u8)
                .map(|i| scope.spawn(move || State::write_secret(path, &[i; 32]).ok().map(|()| i)))
                .collect();
            all.into_iter().filter_map(|t| t.join().unwrap()).collect()
        });
        assert_eq!(wrote.len(), 1);
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
        assert_eq!(State::read_secret(&path).unwrap(), [wrote[0]; 32]);
    }

    #[test]
    fn what_a_killed_process_left_is_removed_and_in_nobodys_way() {
        let dir = tempfile::tempdir().unwrap();
        let state = State::at(dir.path());
        let orders = state.identity_dir("orders", false);
        State::create_dir(&orders).unwrap();
        for path in [
            state.path("seen.json.tmp.0011223344556677"),
            orders.join("deployment.json.tmp.0011223344556677"),
        ] {
            std::fs::write(path, "{").unwrap();
        }
        State::write_json(&state.path("seen.json"), &1).unwrap();
        // Somebody's own files, whatever they call them.
        let own = [
            "grant-a.tmp.json",
            "grant-b.tmp.0011223344556677.json",
            "x.tmp.1",
        ];
        for name in own {
            std::fs::write(orders.join(name), "{").unwrap();
        }
        state.clean();
        let files = |dir: &Path| -> Vec<_> {
            let all = std::fs::read_dir(dir).unwrap().map(|e| e.unwrap());
            all.filter(|e| e.path().is_file())
                .map(|e| e.file_name())
                .collect()
        };
        assert_eq!(files(dir.path()), ["seen.json"]);
        let mut left = files(&orders);
        left.sort();
        assert_eq!(left, own);
    }

    #[test]
    fn only_a_directory_is_a_deployment() {
        let dir = tempfile::tempdir().unwrap();
        let state = State::at(dir.path());
        let made = state.identity_dir("orders", false);
        #[cfg(unix)]
        {
            use std::os::unix::fs::{DirBuilderExt as _, PermissionsExt as _};
            std::fs::DirBuilder::new()
                .recursive(true)
                .mode(0o755)
                .create(&made)
                .unwrap();
            State::create_dir(&made).unwrap();
            let mode = std::fs::metadata(&made).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o700);
        }
        State::create_dir(&made).unwrap();
        std::fs::write(state.identity_dir("notes", false), "x").unwrap();
        assert_eq!(state.labels().unwrap(), ["orders"]);
    }

    #[test]
    fn plain_http_stays_on_this_machine() {
        let config = |listen: &str| -> Result<(), String> {
            let text = format!(
                r#"{{"organization":"{}","listen":"{listen}"}}"#,
                "ab".repeat(32)
            );
            serde_json::from_str::<Config>(&text).unwrap().check()
        };
        config("127.0.0.1:8080").unwrap();
        config("[::1]:8080").unwrap();
        assert!(config("0.0.0.0:8080").is_err());
        assert!(config("192.168.1.2:8080").is_err());
    }
}
