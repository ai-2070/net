// SPDX-License-Identifier: MIT OR Apache-2.0
//! The identities that the forward hosts. Each is a member of the organization
//! with a mesh node of its own, because admission takes a call only from the node
//! that signed it.

use std::net::SocketAddr;
use std::path::Path;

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
        let mut windows = vec![Window {
            what: "certificate".into(),
            renew_with: format!(
                "net-mesh org issue-cert, then net-mesh node adopt --authority-dir {}",
                authority.display()
            ),
            from: certificate.not_before,
            until: certificate.not_after,
        }];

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

        // A grant that we issued lets a partner find us. One that we were given is
        // for our own calls.
        let (mut held, mut secrets) = (Vec::new(), Vec::new());
        for path in State::files(dir, "grant-", ".json").map_err(text)? {
            let grant: OrgCapabilityGrant = read_grant(&path)?;
            windows.push(Window {
                what: format!("capability grant {}", file_name(&path)),
                renew_with: "net-mesh org grant-capability".into(),
                from: grant.not_before,
                until: grant.not_after,
            });
            let name = file_name(&path);
            let stem = name.trim_start_matches("grant-").trim_end_matches(".json");
            let audience = dir.join(format!("audience-{stem}.key"));
            let has_audience = audience.exists();
            if grant.issuer_org == certificate.org_id {
                if has_audience {
                    mesh.install_provider_grant_audience(&grant.to_bytes(), &audience)
                        .map_err(|e| format!("{name}: {e}"))?;
                }
            } else {
                held.push(grant.to_bytes());
                if has_audience {
                    secrets.push(audience);
                }
            }
        }

        let mut clients = Vec::new();
        for path in State::files(dir, "dispatcher-", ".json").map_err(text)? {
            let grant: OrgDispatcherGrant = read_grant(&path)?;
            let name = file_name(&path);
            windows.push(Window {
                what: format!("dispatcher grant {name}"),
                renew_with: "net-mesh org grant-dispatcher".into(),
                from: grant.not_before,
                until: grant.not_after,
            });
            let credentials = OrgCredentials::from_parts(
                &certificate.to_bytes(),
                &grant.to_bytes(),
                &held,
                &secrets,
            )
            .map_err(|e| format!("{name}: {e}"))?;
            let client = mesh.org(credentials).map_err(|e| format!("{name}: {e}"))?;
            clients.push((grant.capability_scope, client));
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
