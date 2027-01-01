// SPDX-License-Identifier: MIT OR Apache-2.0
//! The forward: one organization, its hosted identities, and what may be asked of
//! them over HTTPS.

use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::{Arc, Weak};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::http::HeaderMap;
use bytes::Bytes;
use ed25519_dalek::SigningKey;
use net_sdk::mesh_rpc::ServeHandle;
use net_sdk::org::roster::{ForwardRole, ForwardRoster};
use net_sdk::org::{OrgAccess, OrgCall, OrgHandlerError};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::sync::Semaphore;
use tokio::time::Instant;

use crate::contract::{
    self, Access, Caller, Code, Delegate, Invoke, Outcome, Put, Query, Renew, Withdraw,
    STATUS_ENDED, STATUS_PLATFORM_REJECTED, STATUS_UNKNOWN,
};
use crate::deliver::{Courier, Delivered, Parcel};
use crate::endpoint::Endpoint;
use crate::gate::{Gate, Headers, Sender};
use crate::host::{Hosted, Unusable, Warning, MARKER_SERVICE};
use crate::ledger::{ActsAs, CredentialId, Ledger, Need, Permit, Secret, TokenRecord};
use crate::registry::{Live, Refused, Registration, Registry};
use crate::scope::{ScopeDoc, Verb};
use crate::state::{Config, Deployment, State};

/// The most requests of one deployment at once, whatever its scope says.
pub const MAX_ACTIVE_PER_DEPLOYMENT: u32 = 64;

/// The most deliveries at once, whoever calls whom.
pub const MAX_DELIVERIES: usize = 256;

/// The time, Unix milliseconds.
pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

/// An answer, ready to be sent.
#[derive(Debug)]
pub struct Reply {
    /// The HTTP status.
    pub status: u16,
    /// The JSON body.
    pub body: Vec<u8>,
    /// The forward's signature. None if the request had no nonce to bind it to.
    pub signature: Option<String>,
}

#[derive(Default)]
struct Offers {
    registry: Registry,
    /// To whom each is offered, and what offers it. Dropping that ends the calls that
    /// run through it, so it stays for as long as it can.
    serving: HashMap<(String, String), (Access, ServeHandle)>,
}

#[derive(Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Seen {
    roster_serial: u64,
}

struct Inner {
    state: State,
    config: Config,
    key: SigningKey,
    public: [u8; 32],
    organization: [u8; 32],
    roster: ForwardRoster,
    gate: Gate,
    ledger: Ledger,
    hosts: BTreeMap<String, Hosted>,
    shared: Option<Hosted>,
    /// Identities that were not started, and why.
    refused: BTreeMap<String, String>,
    workloads: HashMap<String, CredentialId>,
    /// Every delivery looks in here, so it is never held while a file is written.
    offers: Mutex<Offers>,
    /// Held for the whole of a change to the registrations. The file and [`Offers`]
    /// have them in the same order that way.
    changes: Mutex<()>,
    courier: Courier,
    deliveries: Semaphore,
    deliveries_of: HashMap<String, Semaphore>,
    /// Held while the tokens are written, so that an older list does not overwrite
    /// a newer one.
    tokens: Mutex<()>,
    /// Keeps a second forward out of this state directory.
    _lock: std::fs::File,
}

/// One deployment, as the status shows it.
#[derive(Debug, Serialize)]
pub struct DeploymentStatus {
    /// Its label.
    pub label: String,
    /// Its identity.
    pub entity: String,
    /// Where its node listens.
    pub addr: String,
    /// The node's Noise key.
    pub noise_key: String,
    /// When its certificate ends.
    pub certificate_expires_at: u64,
    /// When what its function may do ends. None for the shared identity.
    pub scope_expires_at: Option<u64>,
    /// Nodes it has a session with.
    pub peers: usize,
}

/// What the operator sees.
#[derive(Debug, Serialize)]
pub struct Status {
    /// What runs out soon. It is first on purpose.
    pub warnings: Vec<Warning>,
    /// Identities that are not hosted, and why.
    pub refused: BTreeMap<String, String>,
    /// Files that a hosted identity has to do without, and why.
    pub unusable: Vec<Unusable>,
    /// Registrations that stand and could not be offered to the mesh, each as
    /// `LABEL CAPABILITY`. The log has the reason.
    pub not_served: Vec<String>,
    /// The forward's public key.
    pub forward: String,
    /// Its organization.
    pub organization: String,
    /// Which roster it follows.
    pub roster_serial: u64,
    /// What it hosts.
    pub deployments: Vec<DeploymentStatus>,
    /// What is or was offered.
    pub registrations: Vec<Registration>,
    /// How many tokens there are.
    pub tokens: usize,
}

/// A running forward.
#[derive(Clone)]
pub struct Forward(Arc<Inner>);

fn text(e: impl std::fmt::Display) -> String {
    e.to_string()
}

impl Forward {
    /// Start the forward whose state is in `dir`.
    pub async fn open(dir: impl Into<PathBuf>) -> Result<Self, String> {
        let state = State::at(dir);
        let config = state.config().map_err(text)?;
        let lock = std::fs::File::create(state.path("lock")).map_err(text)?;
        lock.try_lock()
            .map_err(|_| "another forward is running on this state directory")?;
        state.clean();
        state.warn_if_open();
        let key = state.forward_key().map_err(text)?;
        let public = key.verifying_key().to_bytes();
        let organization = contract::key(&config.organization).map_err(text)?;
        let roster = Self::roster(&state, &public, &organization)?;
        let psk = State::read_secret(&state.path("mesh.psk")).map_err(text)?;

        let now = now_ms();
        let gate = Gate::new(public, now);
        let ledger = Ledger::new(public, organization);
        let labels = state.labels().map_err(text)?;
        if labels.len() > config.max_deployments {
            return Err(format!(
                "{} deployments, and `max_deployments` is {}",
                labels.len(),
                config.max_deployments
            ));
        }
        let (mut hosts, mut refused) = (BTreeMap::new(), BTreeMap::new());
        let mut workloads = HashMap::new();
        for label in labels {
            let dir = state.identity_dir(&label, false);
            let started = async {
                let deployment: Deployment =
                    State::read_json(&dir.join("deployment.json")).map_err(text)?;
                let workload = deployment
                    .workload_key
                    .as_deref()
                    .and_then(|k| contract::key(k).ok());
                let (Some(workload), Some(scope)) = (workload, &deployment.scope) else {
                    return Err("deployment.json has no workload key or no scope".to_string());
                };
                let mut scope = scope
                    .check()
                    .map_err(|_| "the scope in deployment.json is not valid")?;
                scope.max_active = scope.max_active.min(MAX_ACTIVE_PER_DEPLOYMENT);
                let hosted =
                    Hosted::start(&label, &dir, &deployment, &roster, &psk, &config).await?;
                let id = ledger
                    .add_deployment(&label, &workload, scope)
                    .map_err(|_| "another deployment has the same workload key")?;
                if deployment.disabled {
                    ledger.revoke(&id);
                }
                gate.add(&label, workload);
                Ok((hosted, id))
            };
            match started.await {
                Ok((hosted, id)) => {
                    connect(&hosted, &hosts).await?;
                    workloads.insert(label.clone(), id);
                    hosts.insert(label, hosted);
                }
                Err(why) => {
                    tracing::error!(deployment = %label, %why, "not hosted");
                    refused.insert(label, why);
                }
            }
        }
        let shared_dir = state.identity_dir("", true);
        let mut shared = None;
        if let Some(listed) = roster
            .identities()
            .iter()
            .find(|i| i.role == ForwardRole::Shared)
            .filter(|_| shared_dir.exists())
        {
            let started = async {
                let deployment: Deployment =
                    State::read_json(&shared_dir.join("deployment.json")).map_err(text)?;
                Hosted::start(
                    &listed.label,
                    &shared_dir,
                    &deployment,
                    &roster,
                    &psk,
                    &config,
                )
                .await
            };
            match started.await {
                Ok(hosted) => {
                    connect(&hosted, &hosts).await?;
                    shared = Some(hosted);
                }
                Err(why) => {
                    tracing::error!(%why, "the shared identity is not hosted");
                    refused.insert(listed.label.clone(), why);
                }
            }
        }
        let tokens: Option<Vec<TokenRecord>> =
            State::read_json_if_there(&state.path("tokens.json")).map_err(text)?;
        ledger
            .restore(&tokens.unwrap_or_default(), now)
            .map_err(|e| format!("tokens.json: {e}"))?;
        let list: Option<Vec<Registration>> =
            State::read_json_if_there(&state.path("registrations.json")).map_err(text)?;
        let courier = Courier::new(key.clone(), &config.hosts, config.max_payload_bytes)?;
        let room = || Semaphore::new(MAX_ACTIVE_PER_DEPLOYMENT as usize);
        let forward = Self(Arc::new(Inner {
            courier,
            deliveries: Semaphore::new(MAX_DELIVERIES),
            deliveries_of: hosts.keys().map(|l| (l.clone(), room())).collect(),
            state,
            config,
            key,
            public,
            organization,
            roster,
            gate,
            ledger,
            hosts,
            shared,
            refused,
            workloads,
            offers: Mutex::new(Offers {
                registry: Registry::restore(list.unwrap_or_default()),
                serving: HashMap::new(),
            }),
            changes: Mutex::new(()),
            tokens: Mutex::new(()),
            _lock: lock,
        }));
        forward.resume(now).await;
        Ok(forward)
    }

    fn roster(
        state: &State,
        public: &[u8; 32],
        organization: &[u8; 32],
    ) -> Result<ForwardRoster, String> {
        let roster: ForwardRoster = State::read_json(&state.path("roster.json")).map_err(text)?;
        roster.verify().map_err(text)?;
        if roster.organization().as_bytes() != organization {
            return Err("roster.json is from another organization".into());
        }
        if roster.forward() != public {
            return Err("roster.json is for another forward".into());
        }
        let path = state.path("seen.json");
        let seen: Seen = State::read_json_if_there(&path)
            .map_err(text)?
            .unwrap_or_default();
        if roster.serial() < seen.roster_serial {
            return Err(format!(
                "roster.json has serial {}, and this forward has seen {}",
                roster.serial(),
                seen.roster_serial
            ));
        }
        State::write_json(
            &path,
            &Seen {
                roster_serial: roster.serial(),
            },
        )
        .map_err(text)?;
        Ok(roster)
    }

    /// Serve again what was registered before the restart.
    async fn resume(&self, now: u64) {
        let inner = &self.0;
        {
            let mut offers = inner.offers.lock();
            let standing: Vec<Registration> = offers.registry.list();
            for r in standing {
                let Some(live) = r.live.filter(|l| now < l.lease_until) else {
                    continue;
                };
                if inner.refused.contains_key(&r.deployment) {
                    // Nobody took it back. It stands again when its deployment does, if
                    // that is before its lease ends.
                    tracing::warn!(deployment = %r.deployment, capability = %r.capability, "not offered: its deployment is not hosted");
                    continue;
                }
                if inner
                    .endpoint(&r.deployment, &r.capability, &live, now)
                    .is_err()
                {
                    // The operator or the scope has changed. Written down with the next
                    // change, and found out again until then.
                    tracing::warn!(deployment = %r.deployment, capability = %r.capability, "its host is not allowed any more");
                    let _ =
                        offers
                            .registry
                            .withdraw(&r.deployment, &r.capability, r.generation, now);
                }
            }
            // What cannot be served is found out, and logged, one by one.
            let _ = self.align(&mut offers, now);
        }
        self.sweep(now).await;
        for host in inner.hosts.values().chain(&inner.shared) {
            host.announce().await;
        }
    }

    /// The forward's public key, which clients and endpoints pin.
    pub fn public_key(&self) -> [u8; 32] {
        self.0.public
    }

    /// What the operator configured.
    pub fn config(&self) -> &Config {
        &self.0.config
    }

    /// The state directory.
    pub fn state(&self) -> &State {
        &self.0.state
    }

    /// Who claims to send a request with these headers, to be asked before its body is
    /// read. It proves nothing yet.
    pub fn claimed_sender(&self, headers: &HeaderMap) -> Result<String, Code> {
        let inner = &self.0;
        inner.gate.claimed(&read_headers(headers)?, &inner.ledger)
    }

    /// Answer a request whose headers were there at `received`. `body` is an error if
    /// it could not be read within its bound.
    pub async fn answer(
        &self,
        method: &str,
        path: &str,
        headers: &HeaderMap,
        body: Result<Bytes, Code>,
        received: Instant,
    ) -> Reply {
        let now = now_ms();
        // By itself, since a refusal for anything else is signed, too.
        let nonce = one_header(headers, contract::H_NONCE)
            .ok()
            .flatten()
            .and_then(|nonce| contract::hex_bytes(nonce).ok());
        let result = match (read_headers(headers), body) {
            (Err(code), _) | (_, Err(code)) => Err(code.into()),
            (Ok(headers), Ok(body)) => {
                self.operate(method, path, &headers, &body, now, received)
                    .await
            }
        };
        let (status, body) = match result {
            Ok(answer) => answer,
            Err(Refused { code, current }) => {
                let mut value = json!({ "outcome": "refused", "code": code });
                if let Some(current) = current {
                    value["current_generation"] = current.into();
                }
                (code.http_status(), value)
            }
        };
        let body = body.to_string().into_bytes();
        let signature = nonce.map(|nonce| {
            let signed = contract::reply_transcript(&self.0.public, &nonce, status, &body);
            contract::sign(&self.0.key, &signed)
        });
        Reply {
            status,
            body,
            signature,
        }
    }

    async fn operate(
        &self,
        method: &str,
        path: &str,
        headers: &Headers<'_>,
        body: &[u8],
        now: u64,
        received: Instant,
    ) -> Result<(u16, Value), Refused> {
        let inner = &self.0;
        let sender = inner
            .gate
            .check(headers, method, path, body, &inner.ledger, now)?;
        if method != "POST" {
            return Err(Code::NotFound.into());
        }
        let done = match path {
            "/v1/invoke" => {
                let outcome = self
                    .invoke(&sender, contract::parse(body)?, now, received)
                    .await?;
                let value = serde_json::to_value(&outcome).map_err(|_| Code::Busy)?;
                return Ok((outcome.http_status(), value));
            }
            "/v1/query" => self.query(&sender, contract::parse(body)?, now),
            "/v1/registrations/put" => self.put(&sender, contract::parse(body)?, now).await,
            "/v1/registrations/renew" => self.renew(&sender, contract::parse(body)?, now).await,
            "/v1/registrations/withdraw" => {
                self.withdraw(&sender, contract::parse(body)?, now).await
            }
            "/v1/tokens/delegate" => self.delegate(&sender, contract::parse(body)?, now).await,
            _ => Err(Code::NotFound.into()),
        };
        done.map(|value| (200, value))
    }

    /// The identity that the sender acts as, if it may do `verb`.
    fn acting(
        &self,
        sender: &Sender,
        verb: Verb,
        organization: &[u8; 32],
        capability: &str,
        now: u64,
    ) -> Result<(&Hosted, Permit), Refused> {
        let inner = &self.0;
        let need = Need::On {
            verb,
            organization,
            capability,
        };
        let permit = inner.ledger.admit(&sender.credential, need, now)?;
        let hosted = match &permit.acts_as {
            ActsAs::Deployment(label) => inner.hosts.get(label),
            ActsAs::Shared => {
                // What a deployment passes on is no wider than what the organization
                // signed for it, although another identity makes the call.
                if let Some(label) = inner.ledger.deployment(&permit.root) {
                    let from = inner.hosts.get(&label).ok_or(Code::Credentials)?;
                    // Of a grant that covers it and is good now.
                    from.reach(organization, capability)?;
                }
                inner.shared.as_ref()
            }
        };
        Ok((hosted.ok_or(Code::Credentials)?, permit))
    }

    async fn invoke(
        &self,
        sender: &Sender,
        ask: Invoke,
        now: u64,
        received: Instant,
    ) -> Result<Outcome, Refused> {
        let payload_bytes = self.0.config.max_payload_bytes;
        let ask = ask.check(payload_bytes)?;
        let (hosted, permit) =
            self.acting(sender, Verb::Call, &ask.organization, &ask.capability, now)?;
        let organization = hex::encode(ask.organization);
        let capability = ask.capability.clone();
        let (credential, root, identity) = (permit.credential, permit.root, &hosted.label);
        // Also before it, since a caller that hangs up ends this here.
        tracing::info!(%credential, %root, %identity, %organization, %capability, "invoking");
        let deadline = received + Duration::from_millis(ask.deadline_ms);
        let outcome = hosted.invoke(ask, deadline, payload_bytes).await;
        let http = outcome.http_status();
        tracing::info!(%credential, %root, %identity, %organization, %capability, http, "invoked");
        Ok(outcome)
    }

    fn query(&self, sender: &Sender, ask: Query, now: u64) -> Result<Value, Refused> {
        let organization = contract::key(&ask.organization)?;
        let capability = contract::capability(ask.capability)?;
        let (hosted, permit) = self.acting(sender, Verb::Query, &organization, &capability, now)?;
        let reach = hosted.reach(&organization, &capability)?;
        tracing::info!(
            credential = %permit.credential, root = %permit.root, identity = %hosted.label,
            organization = %ask.organization, %capability, "queried"
        );
        Ok(json!({
            "outcome": "ok", "found": reach.found, "callable": reach.callable,
            "connected": reach.connected,
        }))
    }

    /// The deployment that may offer `capability`, and its place in the quotas.
    fn offering(
        &self,
        sender: &Sender,
        capability: &str,
        now: u64,
    ) -> Result<(&Hosted, Permit), Refused> {
        // No token has the verb, so this is a deployment.
        self.acting(sender, Verb::Offer, &self.0.organization, capability, now)
    }

    async fn put(&self, sender: &Sender, ask: Put, now: u64) -> Result<Value, Refused> {
        let capability = contract::capability(ask.capability)?;
        let replaces = contract::generation(ask.replaces_generation)?;
        let lease = contract::lease(ask.lease_seconds)?;
        if capability == MARKER_SERVICE {
            // The deployment's node serves that one for us.
            return Err(Code::Malformed.into());
        }
        let (hosted, permit) = self.offering(sender, &capability, now)?;
        let inner = &self.0;
        let live = Live {
            endpoint: ask.endpoint,
            access: ask.access,
            lease_until: inner.lease_until(&permit.credential, now, lease),
        };
        inner.endpoint(&hosted.label, &capability, &live, now)?;
        let until = live.lease_until;
        let name = (hosted.label.clone(), capability.clone());
        let generation = self
            .settle("registered", permit, capability, hosted, true, move |r| {
                r.put(&name.0, &name.1, replaces, live)
            })
            .await?;
        Ok(registered(generation, until, hosted.warnings(now)))
    }

    async fn renew(&self, sender: &Sender, ask: Renew, now: u64) -> Result<Value, Refused> {
        let capability = contract::capability(ask.capability)?;
        let generation = contract::generation(ask.generation)?;
        let lease = contract::lease(ask.lease_seconds)?;
        let (hosted, permit) = self.offering(sender, &capability, now)?;
        let until = self.0.lease_until(&permit.credential, now, lease);
        let name = (hosted.label.clone(), capability.clone());
        self.settle("renewed", permit, capability, hosted, false, move |r| {
            r.renew(&name.0, &name.1, generation, until, now)
                .map(|()| generation)
        })
        .await?;
        Ok(registered(generation, until, hosted.warnings(now)))
    }

    async fn withdraw(&self, sender: &Sender, ask: Withdraw, now: u64) -> Result<Value, Refused> {
        let capability = contract::capability(ask.capability)?;
        let generation = contract::generation(ask.generation)?;
        let (hosted, permit) = self.offering(sender, &capability, now)?;
        let name = (hosted.label.clone(), capability.clone());
        self.settle("withdrawn", permit, capability, hosted, true, move |r| {
            r.withdraw(&name.0, &name.1, generation, now)
                .map(|()| generation)
        })
        .await?;
        Ok(json!({ "outcome": "ok" }))
    }

    /// Change one registration, log it, and tell the mesh if it has to know. All of
    /// that happens even if whoever asked hangs up in the middle.
    async fn settle(
        &self,
        what: &'static str,
        permit: Permit,
        capability: String,
        hosted: &Hosted,
        announce: bool,
        change: impl FnOnce(&mut Registry) -> Result<u64, Refused> + Send + 'static,
    ) -> Result<u64, Refused> {
        let (forward, label) = (self.clone(), hosted.label.clone());
        let done = tokio::spawn(async move {
            // It counts until it is done, and not until its client has gone.
            let Permit {
                credential, root, ..
            } = &permit;
            let generation = forward.change(change).await?;
            tracing::info!(%credential, %root, %capability, generation, "{what}");
            if let Some(host) = forward.0.hosts.get(&label).filter(|_| announce) {
                host.announce().await;
            }
            Ok(generation)
        });
        done.await.unwrap_or_else(|_| Err(Code::Busy.into()))
    }

    async fn delegate(&self, sender: &Sender, ask: Delegate, now: u64) -> Result<Value, Refused> {
        let inner = &self.0;
        let scope = ask.scope.check()?;
        let permit = inner
            .ledger
            .admit(&sender.credential, Need::Delegate, now)?;
        if inner.shared.is_none() {
            return Err(Code::Credentials.into());
        }
        let (secret, id) = inner.ledger.delegate(&permit.credential, scope, now)?;
        self.keep_tokens(&id).await?;
        tracing::info!(credential = %permit.credential, root = %permit.root, token = %id, "delegated");
        Ok(json!({ "outcome": "ok", "token": secret.reveal() }))
    }

    /// Write the tokens down. If that fails, the new one is not good.
    async fn keep_tokens(&self, new: &CredentialId) -> Result<(), Code> {
        let (forward, id) = (self.clone(), *new);
        let kept = tokio::task::spawn_blocking(move || {
            let inner = &forward.0;
            let _one_at_a_time = inner.tokens.lock();
            let path = inner.state.path("tokens.json");
            State::write_json(&path, &inner.ledger.tokens()).inspect_err(|e| {
                tracing::error!(error = %e, "tokens not written");
                inner.ledger.revoke(&id);
            })
        });
        match kept.await {
            Ok(Ok(())) => Ok(()),
            _ => Err(Code::Busy),
        }
    }

    /// Change the registrations: all of it and on disk, or nothing.
    async fn change<T: Send + 'static>(
        &self,
        change: impl FnOnce(&mut Registry) -> Result<T, Refused> + Send + 'static,
    ) -> Result<T, Refused> {
        let forward = self.clone();
        let done = tokio::task::spawn_blocking(move || {
            let inner = &forward.0;
            let _one_at_a_time = inner.changes.lock();
            let before = inner.offers.lock().registry.clone();
            let mut after = before.clone();
            let result = change(&mut after)?;
            if after == before {
                return Ok(result);
            }
            let write = |registry: &Registry| {
                let path = inner.state.path("registrations.json");
                State::write_json(&path, &registry.list()).map_err(|e| {
                    tracing::error!(error = %e, "registrations not written");
                    Refused::from(Code::Busy)
                })
            };
            write(&after)?;
            let now = now_ms();
            let mut offers = inner.offers.lock();
            offers.registry = after;
            if forward.align(&mut offers, now).is_ok() {
                return Ok(result);
            }
            offers.registry = before.clone();
            let _ = forward.align(&mut offers, now);
            drop(offers);
            write(&before)?;
            Err(Code::Busy.into())
        });
        done.await.unwrap_or_else(|_| Err(Code::Busy.into()))
    }

    /// Serve what stands, to whom it is for, and nothing else. What is served already
    /// stays as it is, with the calls that run through it.
    fn align(&self, offers: &mut Offers, now: u64) -> Result<(), ()> {
        let mut standing = HashMap::new();
        for r in offers.registry.list() {
            if let Some(live) = r.live.filter(|l| now < l.lease_until) {
                if self.0.hosts.contains_key(&r.deployment) {
                    standing.insert((r.deployment, r.capability), live.access);
                }
            }
        }
        offers
            .serving
            .retain(|key, (access, _)| standing.get(key) == Some(access));
        let mut all = Ok(());
        for (key, access) in standing {
            if offers.serving.contains_key(&key) {
                continue;
            }
            match self.serve(&key.0, &key.1, access) {
                Ok(handle) => {
                    offers.serving.insert(key, (access, handle));
                }
                Err(e) => {
                    tracing::error!(deployment = %key.0, capability = %key.1, error = %e, "cannot serve");
                    all = Err(());
                }
            }
        }
        all
    }

    /// Offer a capability to the mesh under the deployment's own identity.
    fn serve(
        &self,
        deployment: &str,
        capability: &str,
        access: Access,
    ) -> Result<ServeHandle, String> {
        let hosted = self.0.hosts.get(deployment).ok_or("not hosted")?;
        let access = match access {
            Access::SameOrg => OrgAccess::SameOrg,
            Access::Granted => OrgAccess::Granted,
            Access::SameOrgOrGranted => OrgAccess::SameOrgOrGranted,
        };
        // Weak: the node holds this, and the forward holds the node.
        let inner = Arc::downgrade(&self.0);
        let (label, name) = (deployment.to_string(), capability.to_string());
        hosted
            .mesh
            .serve_org_calls(capability, access, move |call| {
                deliver(inner.clone(), label.clone(), name.clone(), call)
            })
            .map_err(text)
    }

    /// End what has run out. To be called about once a second.
    pub async fn sweep(&self, now: u64) {
        let inner = &self.0;
        // Look before anything is copied or written: mostly there is nothing.
        if inner
            .offers
            .lock()
            .registry
            .clone()
            .end(now, |label| inner.is_gone(label, now))
            .is_empty()
        {
            return;
        }
        let forward = self.clone();
        let ended = self
            .change(move |registry| Ok(registry.end(now, |label| forward.0.is_gone(label, now))))
            .await
            .unwrap_or_default();
        self.after_end(&ended).await;
    }

    async fn after_end(&self, ended: &[(String, String)]) {
        for (label, capability) in ended {
            tracing::info!(deployment = %label, %capability, "registration ended");
        }
        for (label, host) in &self.0.hosts {
            if ended.iter().any(|(l, _)| l == label) {
                host.announce().await;
            }
        }
    }

    /// Issue a root token. For the operator.
    pub async fn issue(&self, scope: &ScopeDoc) -> Result<(Secret, CredentialId), Code> {
        if self.0.shared.is_none() {
            return Err(Code::Credentials);
        }
        let (secret, id) = self.0.ledger.issue(scope.check()?, now_ms())?;
        self.keep_tokens(&id).await?;
        tracing::info!(token = %id, "issued");
        Ok((secret, id))
    }

    /// Revoke a token, with everything made from it. For the operator.
    pub async fn revoke(&self, id: &CredentialId) -> Result<(), String> {
        // The log names these next to tokens. Revoked here, one would be good again
        // after a restart, and what it registered would stand.
        if let Some(label) = self.0.ledger.deployment(id) {
            return Err(format!(
                "that is no token but the key of '{label}': use `disable {label}`"
            ));
        }
        if !self.0.ledger.revoke(id) {
            return Err(text(Code::NotFound));
        }
        tracing::info!(token = %id, "revoked");
        self.keep_tokens(id).await.map_err(|_| {
            "revoked, but not on disk: it is good again after a restart unless this is repeated"
                .to_string()
        })
    }

    /// Disable a deployment's workload key, and end what it offers. For the operator.
    pub async fn disable(&self, label: &str) -> Result<(), String> {
        let inner = &self.0;
        let id = inner
            .workloads
            .get(label)
            .ok_or_else(|| text(Code::NotFound))?;
        inner.ledger.revoke(id);
        // Before anything that can fail for another reason, as this is what keeps it
        // disabled after a restart.
        let path = inner
            .state
            .identity_dir(label, false)
            .join("deployment.json");
        let marked = State::read_json(&path).and_then(|mut deployment: Deployment| {
            deployment.disabled = true;
            State::write_json(&path, &deployment)
        });
        let name = label.to_string();
        let ended = self
            .change(move |registry| Ok(registry.end(0, |l| l == name)))
            .await;
        if let Ok(ended) = &ended {
            self.after_end(ended).await;
        }
        tracing::info!(deployment = %label, "disabled");
        marked.map_err(|e| {
            format!("disabled, but not on disk: it is good again after a restart unless this is repeated ({e})")
        })?;
        match ended {
            Ok(_) => Ok(()),
            Err(r) => Err(format!(
                "disabled, but what it offers was not ended on disk: {}",
                r.code
            )),
        }
    }

    /// Everything that runs out soon.
    pub fn warnings(&self, now: u64) -> Vec<Warning> {
        let mut warnings: Vec<Warning> = self
            .0
            .hosts
            .values()
            .chain(&self.0.shared)
            .flat_map(|h| h.warnings(now))
            .collect();
        warnings.sort_by_key(|w| w.expires_at);
        warnings
    }

    fn unusable(&self) -> impl Iterator<Item = &Unusable> {
        let hosts = self.0.hosts.values().chain(&self.0.shared);
        hosts.flat_map(|h| &h.unusable)
    }

    fn not_served(&self, now: u64) -> Vec<String> {
        let offers = self.0.offers.lock();
        let all = offers.registry.list().into_iter();
        all.filter(|r| r.live.as_ref().is_some_and(|l| now < l.lease_until))
            .filter(|r| self.0.hosts.contains_key(&r.deployment))
            .map(|r| (r.deployment, r.capability))
            .filter(|key| !offers.serving.contains_key(key))
            .map(|(label, capability)| format!("{label} {capability}"))
            .collect()
    }

    /// What monitoring may know. It names nobody, because it is not asked who wants
    /// to know.
    pub fn health(&self, now: u64) -> Value {
        let warnings = self.warnings(now);
        let (unusable, not_served) = (self.unusable().count(), self.not_served(now).len());
        let good =
            warnings.is_empty() && self.0.refused.is_empty() && unusable == 0 && not_served == 0;
        json!({
            "status": if good { "ok" } else { "warning" },
            "warnings": warnings.len(),
            "first_expiry": warnings.first().map(|w| w.expires_at),
            "not_hosted": self.0.refused.len(),
            "unusable": unusable,
            "not_served": not_served,
        })
    }

    /// Everything that the operator may know.
    pub fn status(&self, now: u64) -> Status {
        let inner = &self.0;
        Status {
            warnings: self.warnings(now),
            refused: inner.refused.clone(),
            unusable: self.unusable().cloned().collect(),
            not_served: self.not_served(now),
            forward: hex::encode(inner.public),
            organization: hex::encode(inner.organization),
            roster_serial: inner.roster.serial(),
            deployments: inner
                .hosts
                .values()
                .chain(&inner.shared)
                .map(|h| DeploymentStatus {
                    label: h.label.clone(),
                    entity: h.entity.clone(),
                    addr: h.mesh.local_addr().to_string(),
                    noise_key: hex::encode(h.mesh.public_key()),
                    certificate_expires_at: h.certificate_expires_at(),
                    scope_expires_at: inner
                        .workloads
                        .get(&h.label)
                        .and_then(|id| inner.ledger.expires_at(id)),
                    peers: h.mesh.peer_count(),
                })
                .collect(),
            registrations: inner.offers.lock().registry.list(),
            tokens: inner.ledger.tokens().len(),
        }
    }
}

impl Inner {
    /// Whether what this deployment registered has nobody behind it any more. One that
    /// could not be hosted this time is not gone.
    fn is_gone(&self, label: &str, now: u64) -> bool {
        match self.workloads.get(label) {
            Some(id) => self.ledger.expires_at(id).is_none_or(|end| now >= end),
            None => !self.refused.contains_key(label),
        }
    }

    fn lease_until(&self, credential: &CredentialId, now: u64, seconds: u64) -> u64 {
        // Nothing that was registered with a credential outlives it.
        let end = self.ledger.expires_at(credential).unwrap_or(now);
        now.saturating_add(seconds * 1000).min(end)
    }

    /// The endpoint of an offer, if the operator and the deployment's scope still
    /// allow it.
    fn endpoint(
        &self,
        deployment: &str,
        capability: &str,
        live: &Live,
        now: u64,
    ) -> Result<Endpoint, Code> {
        let endpoint = Endpoint::read(&live.endpoint, &self.config.hosts)?;
        let id = self.workloads.get(deployment).ok_or(Code::Credentials)?;
        if !self
            .ledger
            .allows_endpoint(id, capability, &endpoint.host, now)
        {
            return Err(Code::HostNotAllowed);
        }
        Ok(endpoint)
    }
}

/// Connect an identity to those before it: a protected call needs a direct session,
/// also between two of ours. Each waits for its own, because when all dial all at
/// once replies get lost, and a peer that has half a session refuses to start over
/// until that one times out.
async fn connect(new: &Hosted, others: &BTreeMap<String, Hosted>) -> Result<(), String> {
    const HEARD: Duration = Duration::from_secs(60);
    for other in others.values() {
        new.attach(other)?;
    }
    for _ in 0..100 {
        let missing = |o: &&Hosted| !new.mesh.peer_heard_within(o.mesh.node_id(), HEARD);
        if others.values().find(missing).is_none() {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    // It goes on trying by itself.
    tracing::warn!(deployment = %new.label, "not yet connected to all others");
    Ok(())
}

/// Bring an admitted call to the function.
async fn deliver(
    inner: Weak<Inner>,
    deployment: String,
    capability: String,
    call: OrgCall,
) -> Result<Bytes, OrgHandlerError> {
    let status = |code: u16, message: String| OrgHandlerError::Application { code, message };
    let not_run = |why: &str| status(STATUS_PLATFORM_REJECTED, why.into());
    let ended = || status(STATUS_ENDED, "the registration has ended".into());
    let inner = inner.upgrade().ok_or_else(ended)?;
    let (Ok(_one), Ok(_one_of_these)) = (
        inner.deliveries.try_acquire(),
        inner.deliveries_of[&deployment].try_acquire(),
    ) else {
        return Err(not_run("busy"));
    };
    if call.body.len() > inner.config.max_payload_bytes {
        return Err(not_run("too_large"));
    }
    // After the waiting, so that what ended meanwhile is not delivered.
    let now = now_ms();
    let (generation, live) = inner
        .offers
        .lock()
        .registry
        .live(&deployment, &capability, now)
        .map(|(generation, live)| (generation, live.clone()))
        .ok_or_else(ended)?;
    let endpoint = inner
        .endpoint(&deployment, &capability, &live, now)
        .map_err(|_| ended())?;
    let parcel = Parcel {
        deployment: &deployment,
        capability: &capability,
        generation,
        deadline_at: wait_until(call.deadline_unix_ms, now),
        caller: Caller {
            entity: hex::encode(call.caller.entity.as_bytes()),
            acting_org: hex::encode(call.caller.acting_org.as_bytes()),
            provider_org: hex::encode(call.caller.provider_org.as_bytes()),
            provider: hex::encode(call.caller.provider.as_bytes()),
        },
        payload: &call.body,
    };
    let caller = parcel.caller.entity.clone();
    let delivered = tokio::select! {
        delivered = inner.courier.deliver(&endpoint, parcel, now) => delivered,
        // The request ends with its connection. The function may still run.
        () = call.cancelled() => Delivered::Unknown("the call was ended".into()),
    };
    let (outcome, result) = match delivered {
        Delivered::Ok(body) => ("ok", Ok(body)),
        Delivered::AppError { code, message } => ("app_error", Err(status(code, message))),
        Delivered::NotRun(why) => ("not_run", Err(not_run(&why))),
        Delivered::Unknown(why) => ("unknown", Err(status(STATUS_UNKNOWN, why))),
    };
    tracing::info!(%deployment, %capability, generation, %caller, outcome, "delivered");
    result
}

/// How long to wait for the function, for a caller that waits until `deadline`.
///
/// That is a time of the caller's clock, which may be behind ours, and then it looks as
/// if it were sooner, or over. The mesh has let the call in, so it is not for us to
/// refuse it. A caller that stops waiting says so, and that ends the request in time.
fn wait_until(deadline: Option<u64>, now: u64) -> u64 {
    deadline
        .map_or(now + contract::DEFAULT_DEADLINE_MS, |at| {
            at.saturating_add(contract::CLOCK_TOLERANCE_MS)
        })
        .min(now + contract::MAX_DEADLINE_MS)
}

fn registered(generation: u64, lease_until: u64, warnings: Vec<Warning>) -> Value {
    json!({
        "outcome": "ok",
        "generation": generation,
        "lease_until": lease_until,
        "warnings": warnings,
    })
}

fn one_header<'a>(headers: &'a HeaderMap, name: &str) -> Result<Option<&'a str>, Code> {
    let mut values = headers.get_all(name).iter();
    match (values.next(), values.next()) {
        (None, _) => Ok(None),
        (Some(value), None) => value.to_str().map(Some).map_err(|_| Code::Malformed),
        _ => Err(Code::Malformed),
    }
}

/// The headers that say who sent a request, if none is there twice.
fn read_headers(headers: &HeaderMap) -> Result<Headers<'_>, Code> {
    let one = |name: &str| one_header(headers, name);
    Ok(Headers {
        forward: one(contract::H_FORWARD)?,
        nonce: one(contract::H_NONCE)?,
        deployment: one(contract::H_DEPLOYMENT)?,
        timestamp: one(contract::H_TIMESTAMP)?,
        signature: one(contract::H_SIGNATURE)?,
        authorization: one("authorization")?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_caller_whose_clock_is_behind_gets_the_time_it_asked_for() {
        const NOW: u64 = 1_000_000_000;
        // It asked for 5 s, by a clock that is this much behind.
        for behind in [0, 3_000, 6_000, 10_000] {
            let left = wait_until(Some(NOW - behind + 5_000), NOW) - NOW;
            assert!((5_000..=15_000).contains(&left), "{behind}: {left}");
        }
        assert_eq!(wait_until(None, NOW), NOW + 30_000);
        // One that is ahead, or that asks for too much, does not get more than anybody.
        assert_eq!(wait_until(Some(NOW + 999_999), NOW), NOW + 300_000);
        assert_eq!(wait_until(Some(u64::MAX), NOW), NOW + 300_000);
    }
}
