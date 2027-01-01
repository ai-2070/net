// SPDX-License-Identifier: MIT OR Apache-2.0
//! An organization, its native nodes, and a forward on a state directory, as an
//! operator would set them up.
#![allow(dead_code)]

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

use ed25519_dalek::SigningKey;
use net_sdk::identity::{EntityId, Identity};
use net_sdk::org::roster::{ForwardIdentity, ForwardRole, ForwardRoster};
use net_sdk::org::{
    CapabilityAuthorityId, DispatcherScope, GrantRights, GrantTargetScope, NodeAuthority,
    OrgCapabilityGrant, OrgClient, OrgCredentials, OrgDispatcherGrant, OrgId, OrgKeypair,
    OrgMembershipCert, OrgRevocationBundle, OrgSdkError, OwnerAudienceCredential,
};
use net_sdk::{Mesh, SessionMembership};
use net_serverless::contract::{self, SignedRequest, CONTRACT};
use net_serverless::endpoint::{HostPolicy, PrivateHost};
use net_serverless::forward::{now_ms, Forward};
use net_serverless::scope::{CapabilityDoc, ScopeDoc, TargetDoc, Verb};
use net_serverless::server::Server;
use net_serverless::state::{Config, Deployment, Peer, State};
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

pub const PSK: [u8; 32] = [0x51; 32];
pub const DAY: u64 = 86_400;

pub fn any_port() -> SocketAddr {
    "127.0.0.1:0".parse().unwrap()
}

/// Try for 30 s.
pub async fn until<T, F: std::future::Future<Output = Option<T>>>(
    what: &str,
    mut try_it: impl FnMut() -> F,
) -> T {
    let end = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        if let Some(done) = try_it().await {
            return done;
        }
        assert!(tokio::time::Instant::now() < end, "never: {what}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

pub struct Org {
    pub key: OrgKeypair,
    pub audience: OwnerAudienceCredential,
}

impl Org {
    pub fn new() -> Self {
        let key = OrgKeypair::generate();
        let audience = OwnerAudienceCredential::generate(key.org_id());
        Self { key, audience }
    }

    pub fn id(&self) -> OrgId {
        self.key.org_id()
    }

    pub fn hex(&self) -> String {
        hex::encode(self.id().as_bytes())
    }

    pub fn adopt(&self, dir: &Path, entity: &EntityId, generation: u32, secs: u64) {
        let cert =
            OrgMembershipCert::try_issue(&self.key, entity.clone(), generation, secs).unwrap();
        NodeAuthority::adopt_with_audience(dir, cert, entity, 0, None, &self.audience).unwrap();
    }

    pub fn dispatcher(
        &self,
        entity: &EntityId,
        scope: DispatcherScope,
        secs: u64,
    ) -> OrgDispatcherGrant {
        OrgDispatcherGrant::try_issue(&self.key, entity.clone(), scope, secs).unwrap()
    }

    /// A grant for `grantee` to find and call `service` at any node of ours, and its
    /// audience secret.
    pub fn grant(&self, grantee: &Org, service: &str) -> (OrgCapabilityGrant, Vec<u8>) {
        self.grant_for(grantee, service, DAY)
    }

    pub fn grant_for(
        &self,
        grantee: &Org,
        service: &str,
        secs: u64,
    ) -> (OrgCapabilityGrant, Vec<u8>) {
        let (grant, secret) = OrgCapabilityGrant::try_issue(
            &self.key,
            grantee.id(),
            CapabilityAuthorityId::for_tag(&format!("nrpc:{service}")),
            GrantRights::DISCOVER.union(GrantRights::INVOKE),
            GrantTargetScope::AnyNodeOwnedBy(self.id()),
            secs,
        )
        .unwrap();
        (grant, secret.unwrap().encode_config().to_vec())
    }
}

/// A member that runs its own node.
pub struct Native {
    pub mesh: Mesh,
    pub identity: Identity,
    pub dir: tempfile::TempDir,
}

impl Native {
    pub async fn start(org: &Org, partners: &[&Org]) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let identity = Identity::generate();
        let authority = dir.path().join("authority");
        org.adopt(&authority, identity.entity_id(), 1, DAY);
        let mesh = Mesh::builder("127.0.0.1:0", &PSK)
            .unwrap()
            .identity(identity.clone())
            .session_membership(SessionMembership::Members {
                partners: partners.iter().map(|p| p.id()).collect(),
            })
            .build()
            .await
            .unwrap();
        mesh.install_org_authority(&authority).unwrap();
        mesh.start().unwrap();
        Self {
            mesh,
            identity,
            dir,
        }
    }

    pub fn client(&self, org: &Org) -> OrgClient {
        self.client_with(org, &[], &[])
    }

    pub fn client_with(
        &self,
        org: &Org,
        grants: &[OrgCapabilityGrant],
        secrets: &[PathBuf],
    ) -> OrgClient {
        let entity = self.identity.entity_id();
        let cert = OrgMembershipCert::try_issue(&org.key, entity.clone(), 1, DAY).unwrap();
        let grants: Vec<_> = grants.iter().map(|g| g.to_bytes()).collect();
        let credentials = OrgCredentials::from_parts(
            &cert.to_bytes(),
            &org.dispatcher(entity, DispatcherScope::Any, DAY).to_bytes(),
            &grants,
            secrets,
        )
        .unwrap();
        self.mesh.org(credentials).unwrap()
    }

    pub fn peer(&self) -> Peer {
        Peer {
            entity: hex::encode(self.identity.entity_id().as_bytes()),
            addr: self.mesh.local_addr(),
            noise_key: hex::encode(self.mesh.public_key()),
        }
    }
}

/// What a call came to, in short.
pub async fn outcome(client: &OrgClient, service: &str) -> String {
    match client
        .call_bytes_deadline(service, bytes::Bytes::from_static(b"{}"), 5_000, 0)
        .await
    {
        Ok(bytes) => format!("ok {}", String::from_utf8_lossy(&bytes)),
        Err(OrgSdkError::Rpc(net_sdk::mesh_rpc::RpcError::ServerError { status, .. })) => {
            format!("status {status:#06x}")
        }
        Err(e) => format!("error {e}"),
    }
}

/// Call until it comes to `expected`.
pub async fn until_outcome(client: &OrgClient, service: &str, expected: &str) {
    let last = parking_lot::Mutex::new(String::new());
    let end = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let got = outcome(client, service).await;
        if got.starts_with(expected) {
            return;
        }
        *last.lock() = got;
        assert!(
            tokio::time::Instant::now() < end,
            "{service}: expected '{expected}', still '{}'",
            last.lock()
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

pub fn write_owned(path: &Path, bytes: &[u8]) {
    State::write(path, bytes).unwrap();
}

pub const HOST: &str = "fn.internal";

/// A state directory in the making.
pub struct Setup {
    pub dir: tempfile::TempDir,
    pub state: State,
    pub config: Config,
    pub forward: SigningKey,
    pub identities: Vec<ForwardIdentity>,
    pub workloads: BTreeMap<String, SigningKey>,
    pub max_cert: u64,
}

impl Setup {
    pub fn new(org: &Org) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let state = State::at(dir.path());
        let seed: [u8; 32] = *Identity::generate().entity_id().as_bytes();
        State::write_secret(&state.path("forward.key"), &seed).unwrap();
        State::write_secret(&state.path("mesh.psk"), &PSK).unwrap();
        let config = Config {
            organization: org.hex(),
            listen: any_port(),
            peers: vec![],
            partners: vec![],
            hosts: HostPolicy {
                public: vec![],
                // Nobody listens there.
                private: vec![PrivateHost {
                    host: HOST.into(),
                    addr: "127.0.0.1:1".parse().unwrap(),
                    root: None,
                }],
            },
            max_deployments: 16,
            max_payload_bytes: contract::DEFAULT_PAYLOAD_BYTES,
        };
        Self {
            dir,
            state,
            config,
            forward: SigningKey::from_bytes(&seed),
            identities: vec![],
            workloads: BTreeMap::new(),
            max_cert: 30 * DAY,
        }
    }

    pub fn scope(&self, org: &Org) -> ScopeDoc {
        ScopeDoc {
            verbs: vec![Verb::Call, Verb::Query, Verb::Offer, Verb::Delegate],
            targets: vec![TargetDoc {
                organization: org.hex(),
                capability: CapabilityDoc::Prefix("fn.".into()),
            }],
            hosts: vec![HOST.into()],
            expires_at: now_ms() + 3_600_000,
            calls_per_minute: 1_000,
            max_active: 16,
        }
    }

    /// Add a deployment, certified and listed.
    pub fn add(&mut self, org: &Org, label: &str) -> PathBuf {
        let scope = self.scope(org);
        self.add_with(org, label, Some(scope), 1, DAY)
    }

    pub fn add_shared(&mut self, org: &Org) -> PathBuf {
        self.add_with(org, "shared", None, 1, DAY)
    }

    pub fn add_with(
        &mut self,
        org: &Org,
        label: &str,
        scope: Option<ScopeDoc>,
        generation: u32,
        cert_secs: u64,
    ) -> PathBuf {
        let dir = self.state.identity_dir(label, scope.is_none());
        State::create_dir(&dir).unwrap();
        let identity = Identity::generate();
        let entity = identity.entity_id().clone();
        State::write_secret(&dir.join("identity.key"), identity.keypair().secret_bytes()).unwrap();
        org.adopt(&dir.join("authority"), &entity, generation, cert_secs);
        let role = match scope {
            Some(_) => ForwardRole::Deployment,
            None => ForwardRole::Shared,
        };
        let workload = scope
            .is_some()
            .then(|| SigningKey::from_bytes(Identity::generate().entity_id().as_bytes()));
        let deployment = Deployment {
            bind: any_port(),
            workload_key: workload
                .as_ref()
                .map(|w| hex::encode(w.verifying_key().to_bytes())),
            scope,
            disabled: false,
        };
        State::write_json(&dir.join("deployment.json"), &deployment).unwrap();
        self.grant_dispatcher(org, &dir, &entity, "any", DispatcherScope::Any, DAY);
        if let Some(workload) = workload {
            self.workloads.insert(label.into(), workload);
        }
        self.identities.push(ForwardIdentity {
            label: label.into(),
            entity,
            generation,
            role,
        });
        dir
    }

    pub fn grant_dispatcher(
        &self,
        org: &Org,
        dir: &Path,
        entity: &EntityId,
        name: &str,
        scope: DispatcherScope,
        secs: u64,
    ) {
        let grant = org.dispatcher(entity, scope, secs);
        write_grant(&dir.join(format!("dispatcher-{name}.json")), &grant);
    }

    /// Sign the roster, and write everything. Returns the kill bundle.
    pub fn sign(&self, org: &Org, serial: u64) -> OrgRevocationBundle {
        let (roster, kill) = ForwardRoster::issue(
            &org.key,
            self.forward.verifying_key().to_bytes(),
            serial,
            self.max_cert,
            self.identities.clone(),
            None,
        )
        .unwrap();
        State::write_json(&self.state.path("roster.json"), &roster).unwrap();
        State::write_json(&self.state.path("forward.json"), &self.config).unwrap();
        kill
    }

    pub async fn open(&self) -> Forward {
        Forward::open(self.dir.path()).await.unwrap()
    }

    /// Sign, start, and wait until it takes requests.
    pub async fn run(&self, org: &Org, serial: u64) -> Running {
        self.sign(org, serial);
        self.start().await
    }

    pub async fn start(&self) -> Running {
        let started = std::time::Instant::now();
        let forward = self.open().await;
        let server = Server::start(forward.clone()).await.unwrap();
        // Everything signed before this could be a repeat from before the start.
        tokio::time::sleep(Duration::from_millis(5_100)).await;
        Running {
            public: self.forward.verifying_key().to_bytes(),
            workloads: self.workloads.clone(),
            started,
            forward,
            server,
        }
    }
}

pub fn write_grant(path: &Path, grant: &impl serde::Serialize) {
    State::write_json(path, &json!({ "version": 1, "grant": grant })).unwrap();
}

pub struct Running {
    pub public: [u8; 32],
    pub workloads: BTreeMap<String, SigningKey>,
    /// Just before it started.
    pub started: std::time::Instant,
    pub forward: Forward,
    pub server: Server,
}

impl Running {
    /// Stop it, and wait until its state directory is free.
    pub async fn stop(self) {
        let dir = self.forward.state().path("");
        drop(self.server);
        drop(self.forward);
        until("the lock is free", || async {
            let lock = std::fs::File::create(dir.join("lock")).unwrap();
            lock.try_lock().ok()
        })
        .await;
    }

    /// Send a request that `label` signs, and check the reply's signature.
    pub async fn signed(&self, label: &str, path: &str, body: Value) -> (u16, Value) {
        self.signed_times(1, label, path, body).await.remove(0)
    }

    /// Send the same signed bytes `times` times.
    pub async fn signed_times(
        &self,
        times: usize,
        label: &str,
        path: &str,
        body: Value,
    ) -> Vec<(u16, Value)> {
        let body = body.to_string().into_bytes();
        let (nonce, headers) = self.sign(label, path, &body);
        let mut replies = Vec::new();
        for _ in 0..times {
            replies.push(self.send(path, &nonce, &headers, &body).await);
        }
        replies
    }

    /// Ask as `label`, and be gone as soon as the forward has begun with it.
    pub async fn signed_and_gone(&self, label: &str, path: &str, body: Value) {
        let body = body.to_string().into_bytes();
        let (nonce, signed) = self.sign(label, path, &body);
        let mut headers = axum::http::HeaderMap::new();
        for (name, value) in signed {
            headers.insert(name, value.parse().unwrap());
        }
        let forward = hex::encode(self.public);
        headers.insert(contract::H_FORWARD, forward.parse().unwrap());
        headers.insert(contract::H_NONCE, hex::encode(nonce).parse().unwrap());
        let now = tokio::time::Instant::now();
        let answer = self
            .forward
            .answer("POST", path, &headers, Ok(body.into()), now);
        let mut answer = std::pin::pin!(answer);
        assert!(futures::poll!(&mut answer).is_pending());
    }

    fn sign(
        &self,
        label: &str,
        path: &str,
        body: &[u8],
    ) -> ([u8; 16], [(&'static str, String); 3]) {
        let timestamp = now_ms();
        let nonce: [u8; 16] = Identity::generate().entity_id().as_bytes()[..16]
            .try_into()
            .unwrap();
        let signature = contract::sign(
            &self.workloads[label],
            &SignedRequest {
                forward: &self.public,
                deployment: label,
                method: "POST",
                path,
                timestamp,
                nonce: &nonce,
                body,
            }
            .transcript(),
        );
        let headers = [
            (contract::H_DEPLOYMENT, label.to_string()),
            (contract::H_TIMESTAMP, timestamp.to_string()),
            (contract::H_SIGNATURE, signature),
        ];
        (nonce, headers)
    }

    pub async fn bearer(&self, token: &str, path: &str, body: Value) -> (u16, Value) {
        let nonce: [u8; 16] = Identity::generate().entity_id().as_bytes()[..16]
            .try_into()
            .unwrap();
        let headers = [("authorization", format!("Bearer {token}"))];
        self.send(path, &nonce, &headers, body.to_string().as_bytes())
            .await
    }

    async fn send(
        &self,
        path: &str,
        nonce: &[u8; 16],
        headers: &[(&str, String)],
        body: &[u8],
    ) -> (u16, Value) {
        let mut head = format!(
            "POST {path} HTTP/1.1\r\nhost: f\r\nconnection: close\r\n\
             content-type: application/json\r\ncontent-length: {}\r\n{}: {}\r\n{}: {}\r\n",
            body.len(),
            contract::H_FORWARD,
            hex::encode(self.public),
            contract::H_NONCE,
            hex::encode(nonce),
        );
        for (name, value) in headers {
            head.push_str(&format!("{name}: {value}\r\n"));
        }
        let (status, signature, body) = http(self.server.addr, &head, body).await;
        let signed = contract::reply_transcript(&self.public, nonce, status, &body);
        assert!(
            contract::verify(&self.public, &signed, &signature),
            "unsigned: {}",
            String::from_utf8_lossy(&body)
        );
        (status, serde_json::from_slice(&body).unwrap())
    }

    /// What an invocation by `label` came to, and its detail.
    pub async fn invoke(&self, label: &str, org: &Org, capability: &str) -> String {
        brief(
            &self
                .signed(label, "/v1/invoke", invocation(org, capability, 5_000))
                .await,
        )
    }

    pub async fn query(&self, label: &str, org: &Org, capability: &str) -> (u64, u64, u64) {
        let body = json!({
            "contract": CONTRACT, "organization": org.hex(), "capability": capability,
        });
        let (status, r) = self.signed(label, "/v1/query", body).await;
        assert_eq!(status, 200, "{r}");
        let n = |name: &str| r[name].as_u64().unwrap();
        (n("found"), n("callable"), n("connected"))
    }

    /// What a query by `label` is refused for, or nothing.
    pub async fn query_code(&self, label: &str, org: &Org) -> String {
        let body = json!({
            "contract": CONTRACT, "organization": org.hex(), "capability": "fn.a",
        });
        let (_, r) = self.signed(label, "/v1/query", body).await;
        r["code"].as_str().unwrap_or("").to_string()
    }

    pub async fn put(&self, label: &str, capability: &str, replaces: u64) -> (u16, Value) {
        self.put_with(label, capability, replaces, "same_org", HOST)
            .await
    }

    pub async fn put_with(
        &self,
        label: &str,
        capability: &str,
        replaces: u64,
        access: &str,
        host: &str,
    ) -> (u16, Value) {
        let body = json!({
            "contract": CONTRACT, "capability": capability, "access": access,
            "endpoint": format!("https://{host}/"), "replaces_generation": replaces,
            "lease_seconds": 600,
        });
        self.signed(label, "/v1/registrations/put", body).await
    }

    pub async fn renew(&self, label: &str, capability: &str, generation: u64) -> (u16, Value) {
        let body = json!({
            "contract": CONTRACT, "capability": capability, "generation": generation,
            "lease_seconds": 600,
        });
        self.signed(label, "/v1/registrations/renew", body).await
    }

    pub async fn withdraw(&self, label: &str, capability: &str, generation: u64) -> (u16, Value) {
        let body = json!({
            "contract": CONTRACT, "capability": capability, "generation": generation,
        });
        self.signed(label, "/v1/registrations/withdraw", body).await
    }
}

pub fn invocation(org: &Org, capability: &str, deadline_ms: u64) -> Value {
    json!({
        "contract": CONTRACT, "call_shape": "unary", "organization": org.hex(),
        "capability": capability, "deadline_ms": deadline_ms, "payload_b64": "aGk=",
    })
}

/// An outcome with its one detail, such as `refused quota`.
pub fn brief((_, reply): &(u16, Value)) -> String {
    let payload = reply["payload_b64"].as_str().map(|p| {
        let bytes = contract::payload(p, usize::MAX / 2).unwrap();
        String::from_utf8_lossy(&bytes).into_owned()
    });
    let detail = [&reply["code"], &reply["reason"]]
        .into_iter()
        .find(|v| !v.is_null())
        .map(|v| v.to_string().replace('"', ""));
    let detail = payload.or(detail).unwrap_or_default();
    format!("{} {detail}", reply["outcome"].as_str().unwrap())
}

/// One exchange: status, reply signature, body.
pub async fn http(addr: SocketAddr, head: &str, body: &[u8]) -> (u16, String, Vec<u8>) {
    let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    stream
        .write_all(format!("{head}\r\n").as_bytes())
        .await
        .unwrap();
    // It may refuse before it has read everything.
    let _ = stream.write_all(body).await;
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await.unwrap();
    let end = raw.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
    let head = String::from_utf8_lossy(&raw[..end]).into_owned();
    let status = head.split(' ').nth(1).unwrap().parse().unwrap();
    let signature = head
        .lines()
        .find_map(|l| l.strip_prefix(&format!("{}: ", contract::H_SIGNATURE)))
        .unwrap_or("")
        .to_string();
    (status, signature, raw[end + 4..].to_vec())
}
