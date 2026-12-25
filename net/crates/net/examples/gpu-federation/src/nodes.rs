// SPDX-License-Identifier: MIT OR Apache-2.0
//! The files that put each node of a federation on its own machine.
//!
//! [`init`] creates the organization and writes one file per machine. Each is
//! a secret: whoever holds it is that node. The organization's own key is not
//! kept, so a new site means running it again.

use std::io::Write;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::federation::{Error, Ingress, Org, Pass, Site, SiteAddress, SiteSpec};
use crate::server::Server;

/// How long the files are good for: the longest a grant may last.
const TTL_SECS: u64 = 30 * 24 * 3600;

/// The name of the ingress's file, so no site can have it.
const INGRESS: &str = "ingress";

#[derive(Serialize, Deserialize)]
pub struct SiteFile {
    pub name: String,
    /// The UDP port it listens on.
    port: u16,
    pass: Pass,
}

#[derive(Serialize, Deserialize)]
pub struct IngressFile {
    /// Edit an address here when a machine gets a new one.
    sites: Vec<Entry>,
    pass: Pass,
}

#[derive(Serialize, Deserialize)]
struct Entry {
    name: String,
    /// `host:port`.
    address: String,
    node_id: u64,
    public_key: [u8; 32],
}

fn port(address: &str) -> Result<u16, Error> {
    let port = address.rsplit_once(':').and_then(|(host, port)| {
        let port = port.parse().ok()?;
        (!host.is_empty() && port != 0).then_some(port)
    });
    port.ok_or_else(|| format!("{address}: expected HOST:PORT").into())
}

/// Create an organization with a site for each name and `host:port`, and
/// write a file for each and one for the ingress into `dir`. Returns their
/// paths. Refuses if one of them is already there.
pub fn init(dir: &Path, sites: &[(String, String)]) -> Result<Vec<PathBuf>, Error> {
    if sites.is_empty() {
        return Err("name at least one site".into());
    }
    let org = Org::new()?;
    let mut files = Vec::new();
    let mut listed = Vec::new();
    for (name, address) in sites {
        let plain = |c: char| c.is_ascii_alphanumeric() || c == '-' || c == '_';
        if name.is_empty() || !name.chars().all(plain) {
            return Err(format!("{name}: a name is letters, digits, - and _").into());
        }
        // Case does not tell files apart on Windows.
        let taken = |other: &str| other.eq_ignore_ascii_case(name);
        if taken(INGRESS) || listed.iter().any(|l: &Entry| taken(&l.name)) {
            return Err(format!("{name}: the name is taken").into());
        }
        let pass = org.admit(TTL_SECS)?;
        listed.push(Entry {
            name: name.clone(),
            address: address.clone(),
            node_id: pass.node_id()?,
            public_key: pass.public_key()?,
        });
        let site = SiteFile {
            name: name.clone(),
            port: port(address)?,
            pass,
        };
        files.push((name.clone(), serde_json::to_string_pretty(&site)?));
    }
    let ingress = IngressFile {
        sites: listed,
        pass: org.admit(TTL_SECS)?,
    };
    files.push((INGRESS.into(), serde_json::to_string_pretty(&ingress)?));

    std::fs::create_dir_all(dir)?;
    let files: Vec<(PathBuf, String)> = files
        .into_iter()
        .map(|(name, text)| (dir.join(format!("{name}.json")), text))
        .collect();
    if let Some((path, _)) = files.iter().find(|(path, _)| path.exists()) {
        return Err(format!("{} is already there", path.display()).into());
    }
    for (path, text) in &files {
        write_secret(path, text)?;
    }
    Ok(files.into_iter().map(|(path, _)| path).collect())
}

/// Readable by its owner alone. Windows gives it the folder's permissions.
fn write_secret(path: &Path, text: &str) -> Result<(), Error> {
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    let mut file = options.open(path)?;
    file.write_all(text.as_bytes())?;
    Ok(())
}

fn read<T: for<'de> Deserialize<'de>>(path: &Path) -> Result<T, Error> {
    let text = std::fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))?;
    serde_json::from_str(&text).map_err(|e| format!("{}: {e}", path.display()).into())
}

/// Where the node of the file at `path` keeps its state: beside it. It is this
/// process's from here on. Two that are the same node would cut each other off.
fn state(path: &Path) -> Result<PathBuf, Error> {
    let dir = std::path::absolute(path)?.with_extension("state");
    std::fs::create_dir_all(&dir)?;
    let lock = std::fs::File::create(dir.join("lock"))?;
    if lock.try_lock().is_err() {
        return Err(format!(
            "{} is already in use: stop that program first",
            path.display()
        )
        .into());
    }
    // Released when the process ends, however it does.
    std::mem::forget(lock);
    Ok(dir)
}

/// When the file of `pass` runs out, or why it is no good now.
fn good_for(pass: &Pass) -> Result<String, Error> {
    let valid = pass.valid()?;
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)?;
    let now = now.as_secs();
    if now < valid.start {
        let early = valid.start - now;
        return Err(
            format!("this machine's clock is {early} s behind the one that ran init").into(),
        );
    }
    if now >= valid.end {
        return Err("it has expired: run init again and replace every machine's file".into());
    }
    let days = (valid.end - now).div_ceil(86_400);
    Ok(format!("good for {days} more days"))
}

impl SiteFile {
    pub fn read(path: &Path) -> Result<Self, Error> {
        read(path)
    }

    pub fn port(&self) -> u16 {
        self.port
    }

    pub fn good_for(&self) -> Result<String, Error> {
        good_for(&self.pass)
    }

    /// Serve `server`'s model from this machine.
    pub async fn join(&self, path: &Path, spec: SiteSpec, server: Server) -> Result<Site, Error> {
        let bind = format!("0.0.0.0:{}", self.port);
        let server = std::sync::Arc::new(server);
        Site::join(&self.pass, &state(path)?, &bind, spec, Some(server)).await
    }
}

impl IngressFile {
    pub fn read(path: &Path) -> Result<Self, Error> {
        read(path)
    }

    pub fn good_for(&self) -> Result<String, Error> {
        good_for(&self.pass)
    }

    /// The name, address and node of each site.
    pub fn sites(&self) -> impl Iterator<Item = (&str, &str, u64)> {
        let sites = self.sites.iter();
        sites.map(|site| (site.name.as_str(), site.address.as_str(), site.node_id))
    }

    /// Stand up the ingress. Sites that are not up yet are used once they are.
    pub async fn join(&self, path: &Path, models: &[String]) -> Result<Ingress, Error> {
        let mut sites = Vec::new();
        for site in &self.sites {
            let found = tokio::net::lookup_host(&site.address).await;
            let found = found.map_err(|e| format!("{} at {}: {e}", site.name, site.address))?;
            // The nodes listen on IPv4.
            let address = found.into_iter().find(|a| a.is_ipv4());
            sites.push(SiteAddress {
                node_id: site.node_id,
                public_key: site.public_key,
                address: address.ok_or_else(|| format!("{} has no IPv4 address", site.address))?,
            });
        }
        Ingress::join(&self.pass, &state(path)?, &sites, models).await
    }
}
