// SPDX-License-Identifier: MIT OR Apache-2.0
//! The state directory. Everything in it is for its owner only, and a file is
//! replaced as a whole: written next to it, flushed, and renamed.

use std::io::Write as _;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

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

static STAGED: AtomicU64 = AtomicU64::new(0);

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

    /// Make a directory that only we can read.
    pub fn create_dir(path: &Path) -> Result<(), StateError> {
        let mut builder = std::fs::DirBuilder::new();
        builder.recursive(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt as _;
            builder.mode(0o700);
        }
        builder.create(path).map_err(|e| fail(path, e))
    }

    /// Replace a file, or create it.
    pub fn write(path: &Path, bytes: &[u8]) -> Result<(), StateError> {
        Self::put(path, bytes).map_err(|e| fail(path, e))
    }

    fn put(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
        let n = STAGED.fetch_add(1, Ordering::Relaxed);
        let mut staged = path.as_os_str().to_os_string();
        staged.push(format!(".tmp.{}.{n}", std::process::id()));
        let staged = PathBuf::from(staged);
        let mut options = std::fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt as _;
            options.mode(0o600);
        }
        let mut file = options.open(&staged)?;
        let written = file
            .write_all(bytes)
            .and_then(|()| file.sync_all())
            .and_then(|()| std::fs::rename(&staged, path));
        if written.is_err() {
            let _ = std::fs::remove_file(&staged);
        }
        written?;
        // The rename is on disk once the directory is.
        #[cfg(unix)]
        if let Some(parent) = path.parent() {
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

    /// Write 32 secret bytes to a file that is not there yet.
    pub fn write_secret(path: &Path, secret: &[u8; 32]) -> Result<(), StateError> {
        if path.exists() {
            return Err(fail(path, "already there"));
        }
        Self::write(path, format!("{}\n", hex::encode(secret)).as_bytes())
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
            let name = entry.map_err(|e| fail(&path, e))?.file_name();
            // Anything else, such as a desktop's index file, is not a deployment.
            if let Some(name) = name.to_str().filter(|n| contract::is_label(n)) {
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
