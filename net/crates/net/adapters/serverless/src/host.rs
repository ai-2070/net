// SPDX-License-Identifier: MIT OR Apache-2.0
//! The identities that the forward hosts. Each is a member of the organization
//! with a mesh node of its own, because admission takes a call only from the node
//! that signed it.

use std::net::SocketAddr;
use std::path::{Path, PathBuf};

use net_sdk::identity::{EntityId, Identity};
use net_sdk::mesh_rpc::ServeHandle;
use net_sdk::org::roster::{ForwardRole, ForwardRoster};
use net_sdk::org::{
    DispatcherScope, NodeAuthorityConfig, OrgAccess, OrgCapabilityGrant, OrgClient, OrgCredentials,
    OrgDispatcherGrant, OrgId, OWNER_MEMBERSHIP_FILE,
};
use net_sdk::{CapabilitySet, Mesh, SessionMembership};
use serde::{Deserialize, Serialize};

use crate::contract;
use crate::state::{Config, Deployment, GrantFile, State};

/// Something of a hosted identity that runs out. Somebody has to renew it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Warning {
    /// Whose it is.
    pub deployment: String,
    /// What it is.
    pub what: String,
    /// When it ends, Unix milliseconds.
    pub expires_at: u64,
    /// What renews it.
    pub renew_with: String,
}

/// A file of a hosted identity that was left out when it started. The identity does
/// without it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Unusable {
    /// Whose it is.
    pub deployment: String,
    /// Which file.
    pub file: String,
    /// What is wrong with it.
    pub why: String,
}

struct Window {
    what: String,
    renew_with: String,
    from: u64,
    until: u64,
}

/// One identity and its node.
pub struct Hosted {
    /// Its label.
    pub label: String,
    /// Its entity id, hex.
    pub entity: String,
    /// Its node.
    pub mesh: Mesh,
    /// One for each dispatcher grant it holds, exact ones first.
    pub clients: Vec<(DispatcherScope, OrgClient)>,
    /// What it has to do without.
    pub unusable: Vec<Unusable>,
    windows: Vec<Window>,
    _marker: Option<ServeHandle>,
}

/// Served by every deployment's node, to members of its organization, and does nothing. An
/// announcement of private capabilities replaces the previous one, but there is none
/// if there is nothing to announce. Without this, a deployment that withdraws its
/// last capability would be found, and called in vain, until the last announcement
/// expires.
pub const MARKER_SERVICE: &str = "net-serverless.deployment";

fn text(e: impl std::fmt::Display) -> String {
    e.to_string()
}

impl Hosted {
    /// Start the identity in `dir`, if the roster lets this forward host it.
    pub async fn start(
        label: &str,
        dir: &Path,
        deployment: &Deployment,
        roster: &ForwardRoster,
        psk: &[u8; 32],
        config: &Config,
    ) -> Result<Self, String> {
        let identity =
            Identity::from_seed(State::read_secret(&dir.join("identity.key")).map_err(text)?);
        let authority = dir.join("authority");

        // Before anything is opened under its name.
        let owner: NodeAuthorityConfig =
            State::read_json(&authority.join(OWNER_MEMBERSHIP_FILE)).map_err(text)?;
        let certificate = owner.owner_cert;
        let listed = roster.check_certificate(&certificate).map_err(text)?;
        if listed.label != label {
            return Err(format!("the roster calls this identity '{}'", listed.label));
        }
        // A function is told these, too, and has no business to know where we keep
        // things. So they name what is in the state directory, and not where that is.
        let place = match listed.role {
            ForwardRole::Deployment => format!("deployments/{label}"),
            ForwardRole::Shared => "shared".into(),
        };
        let mut windows = vec![Window {
            what: "certificate".into(),
            renew_with: format!(
                "net-mesh org issue-cert, then net-mesh node adopt --authority-dir {place}/authority"
            ),
            from: certificate.not_before,
            until: certificate.not_after,
        }];
        if let Some(scope) = &deployment.scope {
            // It does not say since when it is good. Whoever renews it writes the file.
            let written = std::fs::metadata(dir.join("deployment.json"))
                .and_then(|m| m.modified())
                .ok()
                .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok());
            windows.push(Window {
                what: "scope".into(),
                renew_with: format!("a later `expires_at` in {place}/deployment.json"),
                from: written.map_or(0, |t| t.as_secs()),
                until: scope.expires_at / 1000,
            });
        }

        let partners = config
            .partners
            .iter()
            .filter_map(|p| contract::key(p).ok().map(OrgId::from_bytes))
            .collect();
        let mesh = Mesh::builder(&deployment.bind.to_string(), psk)
            .map_err(text)?
            .identity(identity.clone())
            // It is there for its own calls, and not to carry those of others.
            .carry(false)
            .session_membership(SessionMembership::Members { partners })
            .build()
            .await
            .map_err(text)?;
        mesh.install_org_authority(&authority).map_err(text)?;

        // One grant that has run out, or that cannot be read, ends what it was for and
        // nothing else. So each is left out by itself, and said to be.
        let mut unusable = Vec::new();
        let mut leave_out = |file: &str, why: String| {
            tracing::error!(deployment = %label, %file, %why, "left out");
            unusable.push(Unusable {
                deployment: label.to_string(),
                file: file.to_string(),
                why,
            });
        };

        // A grant that we issued lets a partner find us. One that we were given is
        // for our own calls.
        let mut held: Vec<Held> = Vec::new();
        for path in State::files(dir, "grant-", ".json").map_err(text)? {
            let name = file_name(&path);
            let grant: OrgCapabilityGrant = match read_grant(&path) {
                Ok(grant) => grant,
                Err(why) => {
                    leave_out(&name, why);
                    continue;
                }
            };
            windows.push(Window {
                what: format!("capability grant {name}"),
                renew_with: "net-mesh org grant-capability".into(),
                from: grant.not_before,
                until: grant.not_after,
            });
            let stem = name
                .strip_prefix("grant-")
                .and_then(|n| n.strip_suffix(".json"))
                .unwrap_or(&name);
            let audience = format!("audience-{stem}.key");
            let secret = Some(dir.join(&audience)).filter(|path| path.exists());
            if secret.is_none() && grant.permits_discover() {
                // Without it nobody finds anybody by this grant.
                leave_out(&name, format!("there is no {audience}"));
            }
            if grant.issuer_org != certificate.org_id {
                held.push(Held {
                    name,
                    grant: grant.to_bytes(),
                    secret,
                });
            } else if let Some(secret) = secret {
                if let Err(e) = mesh.install_provider_grant_audience(&grant.to_bytes(), &secret) {
                    leave_out(&name, e.to_string());
                }
            }
        }

        let bind = |dispatcher: &OrgDispatcherGrant, held: &[&Held]| -> Result<_, String> {
            let grants: Vec<_> = held.iter().map(|h| h.grant.clone()).collect();
            let secrets: Vec<_> = held.iter().filter_map(|h| h.secret.clone()).collect();
            let credentials = OrgCredentials::from_parts(
                &certificate.to_bytes(),
                &dispatcher.to_bytes(),
                &grants,
                &secrets,
            )
            .map_err(text)?;
            mesh.org(credentials).map_err(text)
        };
        let mut clients = Vec::new();
        for path in State::files(dir, "dispatcher-", ".json").map_err(text)? {
            let name = file_name(&path);
            let grant: OrgDispatcherGrant = match read_grant(&path) {
                Ok(grant) => grant,
                Err(why) => {
                    leave_out(&name, why);
                    continue;
                }
            };
            windows.push(Window {
                what: format!("dispatcher grant {name}"),
                renew_with: "net-mesh org grant-dispatcher".into(),
                from: grant.not_before,
                until: grant.not_after,
            });
            let mut bound = bind(&grant, &held.iter().collect::<Vec<_>>());
            if bound.is_err() {
                // Either this grant is bad, or one of those that go with it is.
                bound = bind(&grant, &[]);
                if bound.is_ok() {
                    held.retain(|h| match bind(&grant, &[h]) {
                        Ok(_) => true,
                        Err(why) => {
                            leave_out(&h.name, why);
                            false
                        }
                    });
                    match bind(&grant, &held.iter().collect::<Vec<_>>()) {
                        Ok(client) => bound = Ok(client),
                        Err(why) => {
                            leave_out(&name, format!("only without partners' grants: {why}"));
                        }
                    }
                }
            }
            match bound {
                Ok(client) => clients.push((grant.capability_scope, client)),
                Err(why) => leave_out(&name, why),
            }
        }
        clients.sort_by_key(|(scope, _)| matches!(scope, DispatcherScope::Any));

        // The shared identity serves nothing at all.
        let marker = match listed.role {
            ForwardRole::Shared => None,
            ForwardRole::Deployment => Some(
                mesh.serve_org_bytes(MARKER_SERVICE, OrgAccess::SameOrg, |_, _| async {
                    Ok(bytes::Bytes::new())
                })
                .map_err(text)?,
            ),
        };
        mesh.start().map_err(text)?;
        for peer in &config.peers {
            let (Ok(entity), Ok(key)) =
                (contract::key(&peer.entity), contract::key(&peer.noise_key))
            else {
                continue;
            };
            let node = EntityId::from_bytes(entity).node_id();
            mesh.keep_attached_via(node, &peer.addr.to_string(), &key)
                .map_err(text)?;
        }
        Ok(Self {
            label: label.to_string(),
            entity: hex::encode(identity.entity_id().as_bytes()),
            mesh,
            clients,
            unusable,
            windows,
            _marker: marker,
        })
    }

    /// Keep a session between two identities of this forward.
    pub fn attach(&self, other: &Hosted) -> Result<(), String> {
        let addr: SocketAddr = other.mesh.local_addr();
        // One that listens everywhere is reached from here over loopback.
        let addr = match addr.ip() {
            ip if !ip.is_unspecified() => addr,
            ip if ip.is_ipv4() => SocketAddr::from(([127, 0, 0, 1], addr.port())),
            _ => SocketAddr::from(([0, 0, 0, 0, 0, 0, 0, 1], addr.port())),
        };
        self.mesh
            .keep_attached_via(
                other.mesh.node_id(),
                &addr.to_string(),
                other.mesh.public_key(),
            )
            .map_err(text)
    }

    /// Tell the mesh what this identity offers now.
    pub async fn announce(&self) {
        if let Err(e) = self.mesh.announce_capabilities(CapabilitySet::new()).await {
            // The node announces again by itself.
            tracing::warn!(deployment = %self.label, error = %e, "announcement failed");
        }
    }

    /// What runs out soon: everything of which two thirds of the time are over.
    pub fn warnings(&self, now_ms: u64) -> Vec<Warning> {
        let now = now_ms / 1000;
        self.windows
            .iter()
            .filter(|w| is_late(w.from, w.until, now))
            .map(|w| Warning {
                deployment: self.label.clone(),
                what: w.what.clone(),
                expires_at: w.until.saturating_mul(1000),
                renew_with: w.renew_with.clone(),
            })
            .collect()
    }

    /// When its certificate ends, Unix milliseconds.
    pub fn certificate_expires_at(&self) -> u64 {
        self.windows
            .first()
            .map_or(0, |w| w.until.saturating_mul(1000))
    }
}

/// A grant that another organization gave us, as it is on disk.
struct Held {
    name: String,
    grant: Vec<u8>,
    secret: Option<PathBuf>,
}

/// Whether two thirds of the time from `from` until `until` are over.
fn is_late(from: u64, until: u64, now: u64) -> bool {
    let whole = u128::from(until.saturating_sub(from));
    u128::from(now.saturating_sub(from)) * 3 >= whole * 2
}

fn file_name(path: &Path) -> String {
    path.file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default()
}

fn read_grant<T: serde::de::DeserializeOwned>(path: &Path) -> Result<T, String> {
    let file: GrantFile<T> = State::read_json(path).map_err(text)?;
    if file.version != 1 {
        return Err(format!("{}: unsupported version", path.display()));
    }
    Ok(file.grant)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_warning_starts_at_two_thirds_of_any_lifetime() {
        const DAY: u64 = 86_400;
        for (days, first) in [(30, 20), (90, 60), (7, 5)] {
            let (from, until) = (1_000, 1_000 + days * DAY);
            assert!(is_late(from, until, from + first * DAY), "{days}");
            assert!(!is_late(from, until, from + first * DAY - DAY), "{days}");
        }
        let edge = 1_000 + 20 * DAY;
        assert!(!is_late(1_000, 1_000 + 30 * DAY, edge - 1));
        assert!(is_late(0, 0, 0) && is_late(0, 10, u64::MAX));
    }
}
