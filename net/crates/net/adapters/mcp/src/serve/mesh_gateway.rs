//! The real [`CapabilityGateway`]: a thin client over a joined [`Mesh`]
//! (`MCP_BRIDGE_PLAN.md` Phase 2, demand side).
//!
//! Discovery and invocation both route over the mesh:
//! - **search** — find bridge providers by the [`BRIDGE_PROVIDER_TAG`] in the
//!   capability fold, then fetch each one's catalog via the describe service
//!   ([`bridge::DESCRIBE_SERVICE`](crate::bridge::DESCRIBE_SERVICE)) and filter
//!   by the query.
//! - **describe** — fetch one tool's full descriptor from its provider.
//! - **invoke** — `Mesh::call` the tool's nRPC service on its provider; decode
//!   the `CallToolResult`.
//!
//! A [`CapabilityId`]'s `provider` is the provider's node id (v0 is
//! node-namespaced; aliases are a Phase 4 display concern and never enter ids).
//!
//! **The reply-channel race.** A cross-node `Mesh::call` to a freshly-served
//! handler can lose its first reply if the handler answers before the caller's
//! per-caller reply subscription has propagated (it surfaces as a timeout /
//! no-route). Every call here is therefore bounded and retried a few times.
//! Owner-scope denials and other application errors are **not** retried — they
//! are deterministic answers, not transient failures.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::{self, FuturesUnordered, Stream, StreamExt};
use net_sdk::capabilities::{CapabilityFilter, CapabilitySet};
use net_sdk::mesh::Mesh;
use net_sdk::mesh_rpc::{CallOptions, RpcError};
use serde_json::Value;
use tokio::sync::Mutex;

use super::backend::{
    CapabilityDetail, CapabilityGateway, CapabilityId, CapabilitySummary, GatewayError,
    InvokeSafety,
};
use super::grouping::{
    descriptor_fingerprint, group_capabilities, is_collapsible, CapabilityGroup,
};
use crate::bridge::{
    BridgedToolInfo, DescribeRequest, DescribeResponse, BRIDGE_PROVIDER_TAG, DESCRIBE_SERVICE,
};
use crate::spec::CallToolResult;
use crate::wrap::descriptor::{
    credential_status_key, schema_hash, schema_hash_key, substitutability_key,
};
use crate::wrap::invoke::{
    ERR_BAD_REQUEST, ERR_BUSY, ERR_DELEGATION, ERR_OWNER_SCOPE, ERR_PAYMENT, ERR_POLICY, ERR_TOOL,
    ERR_UPSTREAM,
};
use crate::wrap::DelegationSigner;

/// The most one provider call spends opening a session to a provider it
/// learned of through a hub (direct first, then relayed).
const ENSURE_SESSION_MAX: Duration = Duration::from_secs(5);
/// How long a proof of our identity is left at that. One that a provider did not
/// take is offered again after this, and one that it took when it refuses us as
/// somebody it does not know.
const PROOF_RETRY: Duration = Duration::from_secs(30);

/// How many times a bounded call is sent before giving up (covers the
/// reply-channel first-reply race).
const MAX_ATTEMPTS: usize = 4;
/// Deadline for a describe (catalog fetch), every attempt included — an
/// idempotent read that should return promptly.
const DESCRIBE_TIMEOUT: Duration = Duration::from_secs(5);
/// How long a describe goes unanswered before it is sent again. The earlier
/// attempt is still listened to, so a slow provider keeps all of
/// [`DESCRIBE_TIMEOUT`] to answer while a lost reply costs only this much.
const DESCRIBE_RESEND: Duration = Duration::from_millis(1_250);
/// Default per-attempt deadline for an invoke. A bridged MCP tool can
/// legitimately run far longer than a describe (a web fetch, image generation,
/// a long shell command), so the invoke deadline is generous and overridable
/// ([`MeshGateway::with_invoke_timeout`]) — not the 5s that made any slower
/// tool time out on every attempt and never return success.
const DEFAULT_INVOKE_TIMEOUT: Duration = Duration::from_secs(120);
/// Backoff between attempts.
const RETRY_BACKOFF: Duration = Duration::from_millis(120);
/// Max provider catalogs fetched concurrently during `search` — bounds the
/// fan-out so a large mesh doesn't open one describe call per provider at once.
const MAX_CONCURRENT_FETCHES: usize = 8;

/// How long a described tool may be reused without describing it again, even
/// if its provider keeps announcing the same. A bound on trusting this node's
/// view of the announcement, which may itself have stopped being updated.
const DESCRIBED_TTL: Duration = Duration::from_secs(60);
/// How recently a provider must have been heard from for an invoke to go out
/// without a describe first. The describe is also what finds a dead provider:
/// it fails in [`DESCRIBE_TIMEOUT`] and runs nothing, where an invoke waits
/// [`DEFAULT_INVOKE_TIMEOUT`] and cannot say whether the tool ran. Shorter
/// than a heartbeat interval, so calls in quick succession save the describe
/// and one after a pause pays for it.
const HEARD_WITHIN: Duration = Duration::from_secs(2);
/// The most described tools remembered.
const MAX_DESCRIBED: usize = 1_024;

/// How long `search` may reuse a provider's catalog while its announcement
/// stays the same. It bounds what an announcement does not say: a tool's
/// title, version and output schema, and which tools the provider shows us.
const CATALOG_TTL: Duration = Duration::from_secs(5 * 60);
/// How recently a provider must have been heard from for `search` to reuse
/// its catalog: three heartbeats at the default interval, so an idle provider
/// qualifies. A dead one is listed for at most this much longer; listing runs
/// nothing, and an invoke has its own check ([`HEARD_WITHIN`]).
const LISTED_WITHIN: Duration = Duration::from_secs(15);

/// A provider's whole catalog, as `search` last fetched it.
struct Catalog {
    tools: Arc<Vec<BridgedToolInfo>>,
    /// What the provider was announcing just before the fetch. Any difference
    /// since means the catalog may have changed too.
    announced: CapabilitySet,
    at: Instant,
}

/// A tool as its provider last described it.
struct Described {
    info: BridgedToolInfo,
    /// [`schema_hash`] of `info.input_schema`, computed here rather than
    /// taken from the provider's answer.
    schema_hash: String,
    at: Instant,
}

impl Described {
    /// Whether a provider announcing `metadata` still offers this tool on the
    /// terms the invoke gate reads: the input schema, the credential status,
    /// substitutability, and no price. An announcement that does not say is
    /// not a yes.
    fn still_announced(&self, metadata: &BTreeMap<String, String>) -> bool {
        let id = &self.info.tool_id;
        let says = |key: String, value: &str| metadata.get(&key).is_some_and(|v| v == value);
        says(schema_hash_key(id), &self.schema_hash)
            && says(credential_status_key(id), &self.info.credential_status)
            && says(substitutability_key(id), &self.info.substitutability)
            && !metadata.contains_key(&net_sdk::tool::pricing_terms_metadata_key(id))
    }
}

/// A [`CapabilityGateway`] backed by a joined mesh node.
pub struct MeshGateway {
    mesh: Arc<Mesh>,
    /// `(capability, provider node) -> descriptor fingerprint`, learned as
    /// providers are described (search + describe). Failover consults it so it
    /// only ever routes to a provider whose contract matches the *primary's*
    /// — the same equivalence `group_capabilities` proved at search time — even
    /// after the primary is down and can't be re-described.
    fingerprints: Mutex<HashMap<(String, u64), u64>>,
    /// `(capability, provider node) -> descriptor`, so that an invoke does not
    /// cost a describe round trip first. See
    /// [`CapabilityGateway::describe_for_invoke`] on this type.
    described: parking_lot::Mutex<HashMap<(String, u64), Described>>,
    /// `provider node -> catalog`, so that a repeated `search` does not cost
    /// a round trip per provider. Holds only providers the last search found.
    catalogs: parking_lot::Mutex<HashMap<u64, Catalog>>,
    /// The providers that this node has proven its identity to, or tried to, so
    /// that not every call does.
    proofs: parking_lot::Mutex<Proofs>,
    /// Catalog requests sent ([`Self::catalog_requests`]).
    catalog_requests: AtomicU64,
    /// Per-attempt deadline for an invoke (default [`DEFAULT_INVOKE_TIMEOUT`]).
    invoke_timeout: Duration,
    /// Whether to collapse equivalent providers into one logical capability and
    /// fail invoke/describe over between them (Phase 4). **Off by default**:
    /// equivalence is proven only from wire-declared attributes a peer controls,
    /// so on a multi-identity mesh a hostile co-tenant could forge a matching
    /// fingerprint and become a group's representative or a failover target —
    /// receiving the operator's arguments. The operator opts in only when the
    /// mesh's peers are trustworthy-equivalent (their own nodes).
    trust_equivalent_providers: bool,
    /// Optional caller-side delegation signer (Phase 3 Slice B2). When set,
    /// every **invoke** carries a `net-delegation` chain + a fresh
    /// per-invoke `net-delegation-sig` so a provider running a `DelegationGate`
    /// admits the call by verified delegation (not the spoofable owner-scope
    /// origin). Describe / search calls never carry it (their visibility is the
    /// provider's owner-scope concern).
    delegation: Option<Arc<DelegationSigner>>,
}

impl MeshGateway {
    /// Build a gateway over an already-joined `mesh`.
    pub fn new(mesh: Arc<Mesh>) -> Self {
        Self {
            mesh,
            fingerprints: Mutex::new(HashMap::new()),
            proofs: parking_lot::Mutex::default(),
            described: parking_lot::Mutex::new(HashMap::new()),
            catalogs: parking_lot::Mutex::new(HashMap::new()),
            catalog_requests: AtomicU64::new(0),
            invoke_timeout: DEFAULT_INVOKE_TIMEOUT,
            trust_equivalent_providers: false,
            delegation: None,
        }
    }

    /// Attach a caller-side [`DelegationSigner`] so every invoke carries a
    /// verified delegation chain + per-invoke signature. The gateway invokes as
    /// the chain's leaf identity; a provider running a `DelegationGate` anchored
    /// at the matching owner root admits the call regardless of the (spoofable)
    /// owner-scope origin, and audits the leaf.
    pub fn with_delegation(mut self, signer: Arc<DelegationSigner>) -> Self {
        self.delegation = Some(signer);
        self
    }

    /// Override the per-attempt invoke deadline (default 120s). Describe keeps a
    /// short fixed deadline — only tool invocation can legitimately run long, so
    /// a host wrapping slow tools can widen just this.
    pub fn with_invoke_timeout(mut self, timeout: Duration) -> Self {
        self.invoke_timeout = timeout;
        self
    }

    /// Opt in to cross-provider collapse + failover (Phase 4). Default off.
    ///
    /// Enable ONLY when every peer on the mesh is trusted to be a genuine
    /// equivalent of the operator's own providers — because equivalence is
    /// decided from forgeable wire attributes (`substitutability`,
    /// `credential_status`, schema), not a verified shared owner identity (that
    /// verification is a later refinement). With it off, each provider's
    /// capability is discovered, pinned, and invoked on its own node id, so a
    /// peer can never silently stand in for another.
    pub fn trust_equivalent_providers(mut self, trust: bool) -> Self {
        self.trust_equivalent_providers = trust;
        self
    }

    /// How many catalog requests (search and describe) this gateway has sent
    /// to providers, for operators and tests.
    pub fn catalog_requests(&self) -> u64 {
        self.catalog_requests.load(Ordering::Relaxed)
    }

    /// Remember what `node` said of a tool, for its next invoke. A priced
    /// tool is not remembered: what a caller agrees to pay is asked each time.
    fn remember_described(&self, node: u64, info: &BridgedToolInfo) {
        let key = (info.tool_id.clone(), node);
        let mut described = self.described.lock();
        if info.pricing_terms.is_some() {
            described.remove(&key);
            return;
        }
        if described.len() >= MAX_DESCRIBED && !described.contains_key(&key) {
            described.clear();
        }
        let entry = Described {
            info: info.clone(),
            schema_hash: schema_hash(&info.input_schema),
            at: Instant::now(),
        };
        described.insert(key, entry);
    }

    /// The remembered descriptor of `capability` on `node`, if it is recent,
    /// the provider was just heard from, and its current announcement still
    /// bears the descriptor out.
    fn recall_described(&self, node: u64, capability: &str) -> Option<BridgedToolInfo> {
        if !self.mesh.peer_heard_within(node, HEARD_WITHIN) {
            return None;
        }
        let key = (capability.to_string(), node);
        {
            let mut described = self.described.lock();
            let entry = described.get(&key)?;
            if entry.at.elapsed() >= DESCRIBED_TTL {
                described.remove(&key);
                return None;
            }
        }
        let announced = self.mesh.capabilities_of(node)?;
        // In an announcement still arriving, a price not seen yet is not "free".
        if !announced.complete {
            return None;
        }
        let mut described = self.described.lock();
        let entry = described.get(&key)?;
        if entry.still_announced(&announced.capabilities.metadata) {
            return Some(entry.info.clone());
        }
        described.remove(&key);
        None
    }

    /// What `node` announces now, once all of it has arrived.
    fn announced_by(&self, node: u64) -> Option<CapabilitySet> {
        let announced = self.mesh.capabilities_of(node)?;
        announced.complete.then_some(announced.capabilities)
    }

    /// `node`'s catalog for `search`: the remembered one while the provider
    /// is being heard from and announces what it did when the catalog was
    /// fetched, else a new one. The flag says whether it was fetched now.
    async fn catalog_for_search(
        &self,
        node: u64,
    ) -> Result<(Arc<Vec<BridgedToolInfo>>, bool), GatewayError> {
        // Read before the fetch: a change that lands during it then shows up
        // as a difference next time.
        let announced = self.announced_by(node);
        if self.mesh.peer_heard_within(node, LISTED_WITHIN) {
            if let (Some(known), Some(now)) = (self.catalogs.lock().get(&node), &announced) {
                if known.at.elapsed() < CATALOG_TTL && known.announced == *now {
                    return Ok((Arc::clone(&known.tools), false));
                }
            }
        }
        let fetched = self.fetch_catalog(node, &DescribeRequest::default()).await;
        let mut catalogs = self.catalogs.lock();
        catalogs.remove(&node);
        let tools = Arc::new(fetched?.tools);
        // An empty catalog is asked for again: the provider announces tools,
        // so it may only just be starting to serve them.
        if let (Some(announced), false) = (announced, tools.is_empty()) {
            let entry = Catalog {
                tools: Arc::clone(&tools),
                announced,
                at: Instant::now(),
            };
            catalogs.insert(node, entry);
        }
        Ok((tools, true))
    }

    /// Record a provider's descriptor fingerprint for later failover matching.
    async fn remember_fingerprint(&self, capability: &str, node: u64, info: &BridgedToolInfo) {
        self.fingerprints
            .lock()
            .await
            .insert((capability.to_string(), node), descriptor_fingerprint(info));
    }

    /// The last-known fingerprint of `capability` on `node`, if we've described
    /// it before (via search or a successful describe).
    async fn known_fingerprint(&self, capability: &str, node: u64) -> Option<u64> {
        self.fingerprints
            .lock()
            .await
            .get(&(capability.to_string(), node))
            .copied()
    }

    /// One bounded `Mesh::call` with a per-attempt `timeout`. An outer timeout
    /// maps to [`RpcError::Timeout`] so the retry logic treats a hung/lost call
    /// uniformly.
    async fn call_once(
        &self,
        node: u64,
        service: &str,
        body: Bytes,
        timeout: Duration,
        headers: Vec<(String, Vec<u8>)>,
    ) -> Result<Bytes, RpcError> {
        let started = tokio::time::Instant::now();
        self.open_session(node, timeout).await?;
        let timeout = timeout.saturating_sub(started.elapsed());
        self.send_once(node, service, body, timeout, headers).await
    }

    /// A provider discovered through a hub has no session with this
    /// node yet: open one (direct first, then relayed) through the SDK,
    /// bounded by the `timeout` of the call it is for. The session is the
    /// provider's own, endpoint-authenticated — never the hub's. Without one,
    /// nothing is sent: somebody else may be answering to the provider's id.
    async fn open_session(&self, node: u64, timeout: Duration) -> Result<(), RpcError> {
        let budget = (timeout / 2).min(ENSURE_SESSION_MAX);
        let started = tokio::time::Instant::now();
        if let Err(e) = self.mesh.ensure_session(node, budget).await {
            if !self.mesh.peer_session_authenticated(node) {
                return Err(RpcError::NoRoute {
                    target: node,
                    reason: e.to_string(),
                });
            }
        }
        // A provider lets in the callers it lists only once they have proven
        // who they are. Whether it asks for that is its own business.
        let Some(session) = self.mesh.node().peer_session_id(node) else {
            return Ok(());
        };
        if (self.proofs.lock()).settled(node, session, tokio::time::Instant::now()) {
            return Ok(());
        }
        let left = budget.saturating_sub(started.elapsed());
        let proof = tokio::time::timeout(left, self.mesh.prove_identity_to(node)).await;
        let taken = matches!(proof, Ok(Ok(())));
        let now = tokio::time::Instant::now();
        self.proofs.lock().note(node, session, taken, now);
        Ok(())
    }

    /// Whether `e` may only mean that the provider forgot who this node is, as
    /// one does that heard nothing from it for a while. The next
    /// [`Self::open_session`] proves it again, so the call is worth repeating. It
    /// was refused before anything was done with it.
    fn may_have_forgotten(&self, node: u64, e: &RpcError) -> bool {
        matches!(e, RpcError::ServerError { status, .. } if *status == ERR_OWNER_SCOPE)
            && (self.proofs.lock()).forget_old(node, tokio::time::Instant::now())
    }

    /// [`Self::call_once`] over whatever session there is.
    async fn send_once(
        &self,
        node: u64,
        service: &str,
        body: Bytes,
        timeout: Duration,
        headers: Vec<(String, Vec<u8>)>,
    ) -> Result<Bytes, RpcError> {
        let opts = CallOptions {
            request_headers: headers,
            ..CallOptions::default()
        };
        match tokio::time::timeout(timeout, self.mesh.call(node, service, body, opts)).await {
            Ok(Ok(reply)) => Ok(reply.body),
            Ok(Err(e)) => Err(e),
            Err(_elapsed) => Err(RpcError::Timeout {
                elapsed_ms: timeout.as_millis() as u64,
            }),
        }
    }

    /// Invoke with a per-attempt `timeout`, retrying while `retriable` says the
    /// error is worth another attempt. Application errors
    /// ([`RpcError::ServerError`]) always return immediately — they are the
    /// answer. `retriable` differs by call idempotency: a duplicate-safe invoke
    /// retries any transient error; any other only retries errors
    /// that prove the call never executed (see [`retriable_send_safe`]).
    async fn call_retry(
        &self,
        node: u64,
        service: &str,
        body: Bytes,
        timeout: Duration,
        retriable: fn(&RpcError) -> bool,
        extra_headers: &[(String, Vec<u8>)],
    ) -> Result<Bytes, RpcError> {
        let mut last: Option<RpcError> = None;
        for attempt in 0..MAX_ATTEMPTS {
            // Mint fresh delegation headers PER ATTEMPT: the provider's replay
            // guard rejects a reused nonce, so a retry after a lost reply must
            // carry a new signature. `extra_headers` (the payment-quote binding) are
            // attempt-stable — the provider's redemption is idempotent per
            // quote, so a retry presents the same one.
            let mut headers = self
                .delegation
                .as_ref()
                .map(|s| s.headers(node, service, &body))
                .unwrap_or_default();
            headers.extend_from_slice(extra_headers);
            match self
                .call_once(node, service, body.clone(), timeout, headers)
                .await
            {
                Ok(bytes) => return Ok(bytes),
                Err(e) if self.may_have_forgotten(node, &e) => last = Some(e),
                Err(e) if retriable(&e) => {
                    last = Some(e);
                    if attempt + 1 < MAX_ATTEMPTS {
                        tokio::time::sleep(RETRY_BACKOFF).await;
                    }
                }
                Err(e) => return Err(e),
            }
        }
        Err(last.unwrap_or(RpcError::Timeout { elapsed_ms: 0 }))
    }

    /// Send a describe until one attempt is answered, all within
    /// [`DESCRIBE_TIMEOUT`]. Attempts overlap (a describe is idempotent), so a
    /// provider that never answers costs one deadline and not one per attempt.
    async fn ask_describe(&self, node: u64, body: Bytes) -> Result<Bytes, RpcError> {
        let started = tokio::time::Instant::now();
        let mut asks = FuturesUnordered::new();
        let mut sent = 0;
        let mut send_at = started;
        let mut last = None;
        loop {
            tokio::select! {
                biased;
                Some(answer) = asks.next() => match answer {
                    Err(e) if is_retriable(&e) => {
                        last = Some(e);
                        if asks.is_empty() {
                            send_at = send_at.min(tokio::time::Instant::now() + RETRY_BACKOFF);
                        }
                    }
                    Err(e) if sent < MAX_ATTEMPTS && self.may_have_forgotten(node, &e) => {
                        last = Some(e);
                        if asks.is_empty() {
                            send_at = tokio::time::Instant::now();
                        }
                    }
                    answer => return answer,
                },
                () = tokio::time::sleep_until(send_at), if sent < MAX_ATTEMPTS => {
                    let left = || DESCRIBE_TIMEOUT.saturating_sub(started.elapsed());
                    // Not beside another attempt: two handshakes with one peer
                    // would undo each other.
                    if asks.is_empty() {
                        if let Err(e) = self.open_session(node, left()).await {
                            sent += 1;
                            send_at = tokio::time::Instant::now() + RETRY_BACKOFF;
                            last = Some(e);
                            continue;
                        }
                    }
                    sent += 1;
                    send_at = tokio::time::Instant::now() + DESCRIBE_RESEND;
                    asks.push(self.send_once(node, DESCRIBE_SERVICE, body.clone(), left(), Vec::new()));
                }
                else => break,
            }
        }
        Err(match last {
            Some(RpcError::Timeout { .. }) | None => RpcError::Timeout {
                elapsed_ms: started.elapsed().as_millis() as u64,
            },
            Some(e) => e,
        })
    }

    /// Fetch a provider's catalog (optionally filtered to one tool).
    async fn fetch_catalog(
        &self,
        node: u64,
        req: &DescribeRequest,
    ) -> Result<DescribeResponse, GatewayError> {
        let body = Bytes::from(
            serde_json::to_vec(req)
                .map_err(|e| GatewayError::Other(format!("encode describe request: {e}")))?,
        );
        self.catalog_requests.fetch_add(1, Ordering::Relaxed);
        match self.ask_describe(node, body).await {
            Ok(bytes) => serde_json::from_slice(&bytes)
                .map_err(|e| GatewayError::Other(format!("decode describe response: {e}"))),
            Err(e) => Err(map_describe_error(e, node)),
        }
    }

    /// Describe `id`'s capability on one specific provider node.
    async fn describe_on(
        &self,
        node: u64,
        id: &CapabilityId,
    ) -> Result<CapabilityDetail, GatewayError> {
        let described = self.fetch_described(node, id).await;
        // The provider just answered for this tool. A remembered catalog that
        // says otherwise is out of date, whatever is announced.
        {
            let mut catalogs = self.catalogs.lock();
            let agrees = catalogs.get(&node).is_none_or(|known| {
                let listed = known.tools.iter().find(|t| t.tool_id == id.capability);
                listed == described.as_ref().ok()
            });
            if !agrees {
                catalogs.remove(&node);
            }
        }
        let info = described?;
        // Learn this provider's contract for later failover matching.
        self.remember_fingerprint(&id.capability, node, &info).await;
        self.remember_described(node, &info);
        Ok(detail_from(id, info))
    }

    /// Ask `node` for its current descriptor of `id`'s tool.
    async fn fetch_described(
        &self,
        node: u64,
        id: &CapabilityId,
    ) -> Result<BridgedToolInfo, GatewayError> {
        let catalog = self
            .fetch_catalog(
                node,
                &DescribeRequest {
                    tool_id: Some(id.capability.clone()),
                },
            )
            .await?;
        catalog
            .tools
            .into_iter()
            .find(|t| t.tool_id == id.capability)
            .ok_or_else(|| GatewayError::NotFound(id.display()))
    }

    /// Reachable providers PROVABLY interchangeable with `id`'s primary,
    /// excluding `primary` — the failover candidates. A candidate qualifies only
    /// if it is collapsible (the operator's `provider_equivalent` assertion) AND
    /// its contract fingerprint matches the primary's — the same equivalence
    /// `group_capabilities` requires at search time, so failover never routes to
    /// a same-name / different-contract provider. Sorted node order, so
    /// `describe` and `invoke` fail over to the same one.
    ///
    /// The primary itself needs no separate collapsibility check: the
    /// fingerprint folds in `substitutability` and `credential_status` (see
    /// [`descriptor_fingerprint`]), so a credentialed or provider-local primary
    /// can never share a fingerprint with a collapsible candidate — the
    /// match below rejects it by construction.
    ///
    /// **Fail safe:** without the primary's known fingerprint (never searched or
    /// described while it was up) no candidate can be proven equivalent, so we
    /// do not fail over — better a transport error than sending
    /// primary-validated arguments to an unverified provider.
    ///
    /// The candidates are asked at the same time and come out of the stream as
    /// soon as those before them have answered, so the wait is one describe at
    /// most and the caller can use the first without waiting for the rest.
    async fn equivalent_providers<'a>(
        &'a self,
        id: &'a CapabilityId,
        primary: u64,
    ) -> impl Stream<Item = (u64, BridgedToolInfo)> + 'a {
        // Failover across providers is the same opt-in as collapse: without it,
        // an invoke stays on its declared provider and never routes the caller's
        // arguments to a peer that merely advertised a matching wire contract.
        let target_fp = if self.trust_equivalent_providers {
            self.known_fingerprint(&id.capability, primary).await
        } else {
            None
        };
        let mut nodes: Vec<u64> = match target_fp {
            Some(_) => self
                .mesh
                .find_nodes(&CapabilityFilter::new().require_tag(&id.capability)),
            None => Vec::new(),
        };
        nodes.retain(|&n| n != primary);
        nodes.sort_unstable();
        stream::iter(nodes)
            .map(move |node| async move { (node, self.fetch_described(node, id).await) })
            .buffered(MAX_CONCURRENT_FETCHES)
            .filter_map(move |(node, described)| {
                let equivalent = described.ok().filter(|info| {
                    is_collapsible(info) && Some(descriptor_fingerprint(info)) == target_fp
                });
                std::future::ready(equivalent.map(|info| (node, info)))
            })
    }

    /// Invoke `capability` on one provider node, mapping the nRPC result:
    /// success / a tool-level error / a malformed-request or upstream error are
    /// all an `Answer(Ok(CallToolResult))` (the provider answered); an
    /// owner-scope rejection is `Answer(Err(Denied))`. An unreachable provider
    /// is `NotDelivered` or `Ambiguous`, keeping whether the failure proves
    /// the tool never ran (MCP-01): the caller fails over only on those.
    async fn attempt_on(
        &self,
        node: u64,
        capability: &str,
        body: Bytes,
        retriable: fn(&RpcError) -> bool,
        payment_headers: &[(String, Vec<u8>)],
    ) -> InvokeAttempt {
        let answer = match self
            .call_retry(
                node,
                capability,
                body,
                self.invoke_timeout,
                retriable,
                payment_headers,
            )
            .await
        {
            // Success: the wrap handler encoded the CallToolResult as the body.
            Ok(bytes) => serde_json::from_slice::<CallToolResult>(&bytes)
                .map_err(|e| GatewayError::Other(format!("decode tool result: {e}"))),
            // A provider application error — classify it (authorization verdict
            // vs tool-level vs in-band) in one place so the demand side and the
            // tests agree on the mapping.
            Err(RpcError::ServerError {
                status,
                message,
                headers,
            }) => map_invoke_server_error(status, message, &headers),
            // A failure that proves non-delivery (see `retriable_send_safe`)
            // is safe to fail over; any other may have executed the tool.
            Err(e) => return classify_transport_failure(&e),
        };
        InvokeAttempt::Answer(answer)
    }
}

/// Classify an invoke's non-answer. A failure that proves the handler never
/// ran is a non-delivery: `NoRoute`, a capability-gate refusal (raised before
/// the request leaves, or by the callee before dispatch) and a request that
/// failed to encode. Anything else (a timeout, a transport error after
/// sending, an undecodable reply) may have executed the tool.
fn classify_transport_failure(e: &RpcError) -> InvokeAttempt {
    let never_ran = retriable_send_safe(e)
        || matches!(
            e,
            RpcError::CapabilityDenied { .. }
                | RpcError::Codec {
                    direction: net_sdk::mesh_rpc::CodecDirection::Encode,
                    ..
                }
        );
    if never_ran {
        InvokeAttempt::NotDelivered(e.to_string())
    } else {
        InvokeAttempt::Ambiguous(e.to_string())
    }
}

/// Whether a failed attempt may move on to another provider (MCP-01). An
/// answer never fails over; a non-delivery always may; an ambiguous outcome
/// only when duplicate execution is harmless.
fn may_fail_over(attempt: &InvokeAttempt, safety: InvokeSafety) -> bool {
    match attempt {
        InvokeAttempt::Answer(_) => false,
        InvokeAttempt::NotDelivered(_) => true,
        InvokeAttempt::Ambiguous(_) => safety.allows_timeout_retry(),
    }
}

/// The outcome of one invoke attempt on one provider.
enum InvokeAttempt {
    /// The provider answered: a result, or a real error another provider
    /// would not change.
    Answer(Result<CallToolResult, GatewayError>),
    /// The call never reached a handler (`NoRoute`): the tool did not run.
    NotDelivered(String),
    /// A timeout or transport failure: the tool may have run and only the
    /// reply was lost.
    Ambiguous(String),
}

/// Map a provider application error (nRPC `ServerError`) from an *invoke* to a
/// gateway result.
///
/// **Authorization verdicts become `Denied`.** An owner-scope rejection
/// ([`ERR_OWNER_SCOPE`], the confused-deputy defense), a delegation-gate
/// rejection ([`ERR_DELEGATION`] — a bad/replayed/stale signature, or the
/// operator case of a chain the provider has since revoked), and an
/// invoke-policy refusal ([`ERR_POLICY`] — the in-root toll booth declined, e.g.
/// an allowlist deny or a dangerous-tool approval that was refused / could not
/// reach the operator) are all authorization answers, not remote tool bugs.
/// Surfacing them as `Denied` (rather
/// than the opaque `is_error` tool result the fall-through would produce) keeps
/// it consistent with its owner-scope sibling, so the demand side reports
/// `denied` and a model doesn't mistake a revoked chain for a tool failure and
/// retry. Failover never applies to either — a peer rooted elsewhere refuses the
/// same chain.
///
/// A tool-level error ([`ERR_TOOL`]) rides back as the structured
/// `CallToolResult`; an upstream / malformed-request error surfaces in-band; any
/// other status is a generic in-band error.
fn map_invoke_server_error(
    status: u16,
    message: String,
    headers: &[(String, Vec<u8>)],
) -> Result<CallToolResult, GatewayError> {
    match status {
        // Payment and policy rejections join the authorization family: an
        // unpaid / already-redeemed / frozen quote, or a policy deny (the
        // in-root toll booth declined), is a verdict, not a tool bug, and no
        // failover peer would answer differently. Payment refusals may carry
        // a failure schematic on the reply headers — decoded tolerantly, so
        // the human message never depends on it.
        ERR_OWNER_SCOPE | ERR_DELEGATION | ERR_PAYMENT | ERR_POLICY => Err(GatewayError::Denied {
            message,
            schematic: schematic_from_error_headers(headers),
        }),
        // The wrap handler put the full CallToolResult JSON in the message;
        // recover it so the model sees the structured error, falling back to a
        // plain text error if it won't decode.
        ERR_TOOL => Ok(serde_json::from_str::<CallToolResult>(&message)
            .unwrap_or_else(|_| CallToolResult::text_error(message))),
        // The bridge couldn't reach the tool, or the request was malformed
        // (should not happen — we pre-validate). Surface in-band.
        // So is a public tool that has had its share of calls: the message says
        // when to try again.
        ERR_UPSTREAM | ERR_BAD_REQUEST | ERR_BUSY => Ok(CallToolResult::text_error(message)),
        _ => Ok(CallToolResult::text_error(format!(
            "provider error {status:#06x}: {message}"
        ))),
    }
}

/// Decode the failure schematic from an error reply's headers, per the
/// discipline rule: exactly one `net-failure-schematic` header, valid
/// JSON, correct object tag — anything else (absent, duplicated,
/// malformed) is `None` and the human error stands alone. Never an
/// error: the schematic is a sidecar, not a dependency.
///
/// The name match is ASCII-case-insensitive: the mesh carries header
/// names verbatim (lowercase, as the producer emits them), but a
/// schematic may also arrive via the outbound HTTP 402 two-way door,
/// where header names are case-insensitive and intermediaries routinely
/// re-case them. Two entries that differ only in case still count as a
/// duplicate here — the fail-safe branch below applies unchanged.
fn schematic_from_error_headers(
    headers: &[(String, Vec<u8>)],
) -> Option<Box<net_sdk::tool_payment::FailureSchematic>> {
    let mut entries = headers.iter().filter(|(name, _)| {
        name.eq_ignore_ascii_case(net_sdk::tool_payment::HDR_FAILURE_SCHEMATIC)
    });
    let first = entries.next()?;
    if entries.next().is_some() {
        return None;
    }
    net_sdk::tool_payment::FailureSchematic::from_header_bytes(&first.1).map(Box::new)
}

#[async_trait]
impl CapabilityGateway for MeshGateway {
    async fn search(&self, query: &str) -> Result<Vec<CapabilitySummary>, GatewayError> {
        let providers = self
            .mesh
            .find_nodes(&CapabilityFilter::new().require_tag(BRIDGE_PROVIDER_TAG));
        let q = query.to_lowercase();
        {
            let found: HashSet<u64> = providers.iter().copied().collect();
            self.catalogs.lock().retain(|node, _| found.contains(node));
        }

        // Fetch provider catalogs concurrently with bounded fan-out, so search
        // completes in ~the slowest provider's time rather than the sum — a
        // single slow/unreachable provider (which can burn the full retry
        // budget) no longer blocks the others. `buffered` (not
        // `buffer_unordered`) preserves the deterministic `find_nodes` order, so
        // results are stable across runs regardless of which provider answers
        // first.
        // A provider whose catalog is still good is not asked at all.
        let catalogs: Vec<_> = stream::iter(providers)
            .map(|node| async move { (node, self.catalog_for_search(node).await) })
            .buffered(MAX_CONCURRENT_FETCHES)
            .collect()
            .await;

        // Flatten every reachable provider's catalog into (provider, tool)
        // pairs. Any per-provider failure makes that provider invisible — never
        // fail the whole search. Concretely: `Denied` (out of owner scope),
        // `Transport` (unreachable, or serving no describe service — a `NoRoute`
        // maps here), or `Other` (a catalog we couldn't decode). One bad or
        // hostile provider must not abort global discovery.
        let mut discovered: Vec<(u64, BridgedToolInfo)> = Vec::new();
        for (node, result) in catalogs {
            let Ok((tools, fetched)) = result else {
                continue;
            };
            for t in tools.iter() {
                // Remember each provider's contract fingerprint so a later
                // invoke can fail over only within the same proven-equivalent
                // group. A reused catalog has been through this already, and
                // a describe since may have learned a newer one.
                if fetched {
                    self.remember_fingerprint(&t.tool_id, node, t).await;
                }
                discovered.push((node, t.clone()));
            }
        }

        // Collapse interchangeable providers into one logical capability each
        // (Phase 4, opt-in — see `trust_equivalent_providers`), then filter by
        // the query — matched against every provider's text in the group, not
        // just the primary's.
        let out = group_capabilities(discovered, self.trust_equivalent_providers)
            .into_iter()
            .filter(|g| q.is_empty() || g.matches_query(&q))
            .map(group_summary)
            .collect();
        Ok(out)
    }

    async fn describe(&self, id: &CapabilityId) -> Result<CapabilityDetail, GatewayError> {
        let primary = parse_node(&id.provider)?;
        // Try the primary provider; if it's unreachable, describe an equivalent
        // provider instead (same contract) — so a pinned/known capability keeps
        // describing after its primary goes down.
        match self.describe_on(primary, id).await {
            Err(GatewayError::Transport(reason)) => {
                let candidates = self.equivalent_providers(id, primary).await;
                match std::pin::pin!(candidates).next().await {
                    Some((_, info)) => Ok(detail_from(id, info)),
                    None => Err(GatewayError::Transport(format!(
                        "no reachable provider for `{}` ({reason})",
                        id.display()
                    ))),
                }
            }
            other => other,
        }
    }

    /// The primary's descriptor without a round trip, while its announcement
    /// still carries the same input-schema hash, credential status and
    /// substitutability, and no price, and it was heard from a moment ago
    /// (`HEARD_WITHIN`). Every invoke used to describe first,
    /// which doubled the latency of a fast tool.
    ///
    /// An announcement can trail a change at the provider by its announce
    /// interval (10 s by default), so the gate may decide on a descriptor that
    /// old. That is not new in kind, since the tool could always change
    /// between the describe and the invoke, and the provider enforces its own
    /// rules on the call either way. Any invoke that does not simply succeed
    /// drops the descriptor, so the next one describes.
    async fn describe_for_invoke(
        &self,
        id: &CapabilityId,
    ) -> Result<CapabilityDetail, GatewayError> {
        let primary = parse_node(&id.provider)?;
        match self.recall_described(primary, &id.capability) {
            Some(info) => Ok(detail_from(id, info)),
            None => self.describe(id).await,
        }
    }

    async fn invoke(
        &self,
        id: &CapabilityId,
        arguments: Value,
        safety: InvokeSafety,
        payment: Option<crate::serve::payment::PaymentProof>,
    ) -> Result<CallToolResult, GatewayError> {
        let result = self.invoke_routed(id, arguments, safety, payment).await;
        if !matches!(&result, Ok(answer) if !answer.is_error) {
            if let Ok(primary) = parse_node(&id.provider) {
                let key = (id.capability.clone(), primary);
                self.described.lock().remove(&key);
                // A tool's own error says nothing about the catalog.
                if result.is_err() {
                    self.catalogs.lock().remove(&primary);
                }
            }
        }
        result
    }
}

impl MeshGateway {
    /// Invoke, with transparent failover to an equivalent provider when the
    /// primary is unreachable.
    ///
    /// **Duplicate-execution safety.** A timeout does not prove the primary
    /// didn't execute the call, so re-running it — via the same-node retry in
    /// `call_retry` *or* failover to another provider — can execute a tool more
    /// than once. Both are gated on [`InvokeSafety`]:
    ///
    /// - **Same-node retry** uses `retriable_send_safe` for
    ///   [`InvokeSafety::AtMostOnce`], so a credentialed / stateful tool is
    ///   never re-sent on a mere timeout; a [`InvokeSafety::DuplicateSafe`] tool
    ///   retries transient timeouts, recovering from the reply-channel
    ///   first-reply race.
    /// - **Failover** happens ONLY between providers `group_capabilities`
    ///   collapsed, which requires the operator's `provider_equivalent` opt-in
    ///   AND `credential_status == none` — the same uncredentialed class that is
    ///   duplicate-safe. A credentialed tool never collapses, so it has no
    ///   failover candidates and stays on its single provider.
    ///
    /// Net: for a credentialed tool the whole path is at-most-once; for an
    /// uncredentialed one the operator has asserted duplicate execution is
    /// harmless (running on any provider yields the same result).
    ///
    /// An [`InvokeSafety::AtMostOnce`] call (a paid one, say) never fails
    /// over from an *ambiguous* failure, a timeout after which the provider may
    /// already have run the tool, whatever the providers' equivalence: only a
    /// failure that proves non-delivery (`NoRoute`) moves it on (MCP-01).
    async fn invoke_routed(
        &self,
        id: &CapabilityId,
        arguments: Value,
        safety: InvokeSafety,
        payment: Option<crate::serve::payment::PaymentProof>,
    ) -> Result<CallToolResult, GatewayError> {
        let primary = parse_node(&id.provider)?;
        let body = Bytes::from(
            serde_json::to_vec(&arguments)
                .map_err(|e| GatewayError::Other(format!("encode arguments: {e}")))?,
        );
        // The paid-invocation binding rides as a header; the provider's
        // gate redeems it before the handler runs. Attempt-stable (the
        // provider's redemption is per-quote idempotent). Note failover:
        // a payment is provider-bound, so an equivalent provider will
        // correctly refuse the quote — paid tools effectively never fail
        // over, which is the right money-path behavior.
        let payment_headers: Vec<(String, Vec<u8>)> = payment
            .map(|p| {
                let mut headers = vec![(
                    crate::serve::payment::HDR_PAYMENT_QUOTE.to_string(),
                    p.quote_id.into_bytes(),
                )];
                if let Some(sig) = p.binding_sig {
                    headers.push((crate::serve::payment::HDR_PAYMENT_BINDING.to_string(), sig));
                }
                headers
            })
            .unwrap_or_default();
        // A duplicate-safe call retries any transient error; an at-most-once
        // invoke only retries errors that prove non-execution.
        let retriable: fn(&RpcError) -> bool = if safety.allows_timeout_retry() {
            is_retriable
        } else {
            retriable_send_safe
        };
        // BUG_AUDIT_2026_11_14 MCP-01: an at-most-once invoke fails over
        // only from a provider that provably never ran it. Before, any
        // transport error failed over, so a paid primary that executed but
        // timed out on the reply was executed again on an equivalent (and,
        // since fingerprints ignored pricing, possibly free) provider.
        let ambiguous_stop = |node: u64, reason: &str| {
            GatewayError::Transport(format!(
                "invoke of `{}` on node {node} has an unknown outcome ({reason}); not retried on another provider because the call is at-most-once",
                id.display()
            ))
        };
        let attempt = self
            .attempt_on(
                primary,
                &id.capability,
                body.clone(),
                retriable,
                &payment_headers,
            )
            .await;
        let fail_over = may_fail_over(&attempt, safety);
        let primary_reason = match attempt {
            InvokeAttempt::Answer(answer) => return answer,
            InvokeAttempt::Ambiguous(reason) if !fail_over => {
                return Err(ambiguous_stop(primary, &reason));
            }
            InvokeAttempt::NotDelivered(reason) | InvokeAttempt::Ambiguous(reason) => reason,
        };
        // Primary unreachable — fail over to an equivalent provider (see the
        // duplicate-execution note above; only uncredentialed, collapsible
        // tools ever have candidates here). Only a transport failure fails
        // over: a `Denied` (authorization) or a tool-level error is a real
        // answer another provider wouldn't change.
        let mut candidates = std::pin::pin!(self.equivalent_providers(id, primary).await);
        while let Some((node, _)) = candidates.next().await {
            let attempt = self
                .attempt_on(
                    node,
                    &id.capability,
                    body.clone(),
                    retriable,
                    &payment_headers,
                )
                .await;
            let fail_over = may_fail_over(&attempt, safety);
            match attempt {
                InvokeAttempt::Answer(answer) => return answer,
                InvokeAttempt::Ambiguous(reason) if !fail_over => {
                    return Err(ambiguous_stop(node, &reason));
                }
                // This one is down too.
                InvokeAttempt::NotDelivered(_) | InvokeAttempt::Ambiguous(_) => continue,
            }
        }
        Err(GatewayError::Transport(format!(
            "all providers for `{}` are unreachable (primary: {primary_reason})",
            id.display()
        )))
    }
}

/// True for errors worth retrying an **idempotent** call (a describe, or an
/// uncredentialed invoke whose duplicate execution is harmless): the
/// reply-channel first-reply race and transient routing all surface as one of
/// these, and re-running the call has no ill effect.
fn is_retriable(e: &RpcError) -> bool {
    matches!(
        e,
        RpcError::NoRoute { .. } | RpcError::Timeout { .. } | RpcError::Transport(_)
    )
}

/// True only for errors that prove a **non-idempotent** call (an invoke of a
/// credentialed / stateful tool) never reached a handler, so retrying cannot
/// execute the tool twice. A `NoRoute` means the router found no handler — the
/// request was never delivered. A `Timeout` or generic `Transport` failure is
/// ambiguous (the handler may have run and only the reply was lost to the
/// first-reply race), so it is NOT retried: better an at-most-once error the
/// caller can act on than a duplicated side effect (a second issue / charge).
fn retriable_send_safe(e: &RpcError) -> bool {
    matches!(e, RpcError::NoRoute { .. })
}

/// The outcome of the last proof of this node's identity to each provider.
#[derive(Default)]
struct Proofs(HashMap<u64, Proof>);

struct Proof {
    session: u64,
    taken: bool,
    at: tokio::time::Instant,
}

impl Proofs {
    /// Outcomes remembered. Past it, old ones go; the next call proves it again.
    const MOST: usize = 1_024;

    /// Whether another proof on `session` would say nothing new.
    fn settled(&self, node: u64, session: u64, now: tokio::time::Instant) -> bool {
        self.0.get(&node).is_some_and(|proof| {
            proof.session == session && (proof.taken || now - proof.at < PROOF_RETRY)
        })
    }

    fn note(&mut self, node: u64, session: u64, taken: bool, at: tokio::time::Instant) {
        if self.0.len() >= Self::MOST {
            self.0.retain(|_, proof| at - proof.at < PROOF_RETRY);
        }
        let proof = Proof { session, taken, at };
        self.0.insert(node, proof);
    }

    /// Forget a proof that `node` took, unless it was just now.
    fn forget_old(&mut self, node: u64, now: tokio::time::Instant) -> bool {
        let old = |proof: &Proof| proof.taken && now - proof.at >= PROOF_RETRY;
        self.0.get(&node).is_some_and(old) && self.0.remove(&node).is_some()
    }
}

/// Map a describe-call error to a gateway error.
fn map_describe_error(e: RpcError, node: u64) -> GatewayError {
    match e {
        RpcError::ServerError {
            status, message, ..
        } if status == ERR_OWNER_SCOPE => GatewayError::denied(message),
        RpcError::NoRoute { .. } => GatewayError::Transport(format!(
            "node {node} does not serve the describe service (not a bridge provider, or withdrawn)"
        )),
        RpcError::Timeout { elapsed_ms } => GatewayError::Transport(format!(
            "describe on node {node} timed out after {elapsed_ms}ms"
        )),
        other => GatewayError::Transport(other.to_string()),
    }
}

/// Build a `CapabilityDetail` from a provider's descriptor, keeping the
/// caller's cap_id (the primary handle) even when a failover provider answered
/// — the providers are interchangeable, so the schema/status are equivalent.
fn detail_from(id: &CapabilityId, info: BridgedToolInfo) -> CapabilityDetail {
    CapabilityDetail {
        id: id.clone(),
        name: info.name,
        description: info.description,
        input_schema: info.input_schema,
        output_schema: info.output_schema,
        compat_tier: info.compat_tier,
        credential_status: info.credential_status,
        substitutability: info.substitutability,
        version: info.version,
        pricing_terms: info.pricing_terms,
    }
}

/// Build a search summary for a grouped logical capability. The id is the
/// primary provider's; `providers` lists all of them so invoke can fail over.
fn group_summary(group: CapabilityGroup) -> CapabilitySummary {
    CapabilitySummary {
        id: CapabilityId::new(group.primary().to_string(), group.capability.clone()),
        name: group.info.name,
        description: group.info.description,
        compat_tier: group.info.compat_tier,
        credential_status: group.info.credential_status,
        providers: group.providers,
    }
}

/// Parse a provider node-id string (decimal or `0x`-hex) back to a `u64`.
fn parse_node(provider: &str) -> Result<u64, GatewayError> {
    let s = provider.trim();
    let parsed = match s.strip_prefix("0x").or_else(|| s.strip_prefix("0X")) {
        Some(hex) => u64::from_str_radix(hex, 16),
        None => s.parse::<u64>(),
    };
    parsed.map_err(|_| GatewayError::NotFound(format!("provider `{provider}` is not a node id")))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A provider that forgot who this node is refuses it, and is told again.
    /// One that knows it and refuses it is not asked twice every time.
    #[test]
    fn an_identity_is_proven_again_to_a_provider_that_forgot() {
        let (mut proofs, now) = (Proofs::default(), tokio::time::Instant::now());
        assert!(!proofs.settled(1, 7, now) && !proofs.forget_old(1, now));
        proofs.note(1, 7, true, now);
        let later = now + PROOF_RETRY;
        assert!(proofs.settled(1, 7, later) && !proofs.settled(1, 8, now));
        assert!(!proofs.forget_old(1, now), "just proven");
        assert!(proofs.forget_old(1, later) && !proofs.settled(1, 7, later));
        proofs.note(1, 7, false, now);
        assert!(proofs.settled(1, 7, now) && !proofs.settled(1, 7, later));
        assert!(!proofs.forget_old(1, later), "it never took one");
    }

    /// A remembered descriptor is reused only while the announcement bears out
    /// every field the gate reads, and an announcement that omits one does not.
    #[test]
    fn a_descriptor_is_reused_only_while_the_announcement_vouches_for_it() {
        let schema = serde_json::json!({ "type": "object", "required": ["a", "b"] });
        let described = Described {
            info: BridgedToolInfo {
                tool_id: "echo".into(),
                name: "Echo".into(),
                description: None,
                input_schema: schema.clone(),
                output_schema: None,
                version: "1".into(),
                compat_tier: "mcp_bridge".into(),
                credential_status: "none".into(),
                substitutability: "provider_local".into(),
                visibility: "owner_only".into(),
                invocation_scope: "same_root_identity".into(),
                // Not consulted: the hash is taken of the schema received.
                schema_hash: "anything".into(),
                pricing_terms: None,
            },
            schema_hash: schema_hash(&schema),
            at: Instant::now(),
        };
        let good = BTreeMap::from([
            (schema_hash_key("echo"), schema_hash(&schema)),
            (credential_status_key("echo"), "none".to_string()),
            (substitutability_key("echo"), "provider_local".to_string()),
        ]);
        assert!(described.still_announced(&good));
        for key in good.keys() {
            let mut changed = good.clone();
            changed.insert(key.clone(), "other".into());
            assert!(!described.still_announced(&changed), "{key} changed");
            changed.remove(key);
            assert!(!described.still_announced(&changed), "{key} missing");
        }
        let mut priced = good.clone();
        let price = net_sdk::tool::pricing_terms_metadata_key("echo");
        priced.insert(price, "{}".into());
        assert!(!described.still_announced(&priced));
        assert!(!described.still_announced(&BTreeMap::new()));
    }

    #[test]
    fn invoke_deadline_is_more_generous_than_describe() {
        // F5: a bridged tool can legitimately run far longer than a catalog
        // fetch, so the invoke deadline must not be pinned to the short describe
        // one — the old single 5s CALL_TIMEOUT made any slower tool time out on
        // every attempt and never return success.
        assert!(
            DEFAULT_INVOKE_TIMEOUT > DESCRIBE_TIMEOUT,
            "invoke must allow longer than describe",
        );
        assert!(
            DEFAULT_INVOKE_TIMEOUT >= Duration::from_secs(60),
            "the invoke deadline should comfortably exceed slow-tool runtimes",
        );
    }

    #[test]
    fn parse_node_accepts_decimal_and_hex() {
        assert_eq!(parse_node("12345").unwrap(), 12345);
        assert_eq!(parse_node("0x2a").unwrap(), 42);
        assert_eq!(parse_node(" 7 ").unwrap(), 7);
        assert!(parse_node("not-a-node").is_err());
    }

    /// BUG_AUDIT_2026_11_14 MCP-01: an at-most-once invoke whose outcome is
    /// unknown (a timeout: the provider may have run it) does not fail over;
    /// only a proven non-delivery does. Before the fix any transport error
    /// failed over, re-executing a paid call on an equivalent provider.
    #[test]
    fn an_ambiguous_at_most_once_invoke_does_not_fail_over() {
        let timeout = classify_transport_failure(&RpcError::Timeout { elapsed_ms: 10 });
        assert!(matches!(timeout, InvokeAttempt::Ambiguous(_)));
        assert!(!may_fail_over(&timeout, InvokeSafety::AtMostOnce));
        assert!(may_fail_over(&timeout, InvokeSafety::DuplicateSafe));

        let no_route = classify_transport_failure(&RpcError::NoRoute {
            target: 1,
            reason: "x".into(),
        });
        assert!(matches!(no_route, InvokeAttempt::NotDelivered(_)));
        assert!(may_fail_over(&no_route, InvokeSafety::AtMostOnce));

        // Refused before any handler ran: also safe to try another provider.
        let denied = classify_transport_failure(&RpcError::CapabilityDenied {
            target: 1,
            capability: "tool".into(),
        });
        assert!(matches!(denied, InvokeAttempt::NotDelivered(_)));
        let unencodable = classify_transport_failure(&RpcError::Codec {
            direction: net_sdk::mesh_rpc::CodecDirection::Encode,
            message: "x".into(),
        });
        assert!(matches!(unencodable, InvokeAttempt::NotDelivered(_)));
        // A reply that arrived but would not decode: the tool ran.
        let undecodable = classify_transport_failure(&RpcError::Codec {
            direction: net_sdk::mesh_rpc::CodecDirection::Decode,
            message: "x".into(),
        });
        assert!(matches!(undecodable, InvokeAttempt::Ambiguous(_)));

        let answered = InvokeAttempt::Answer(Err(GatewayError::denied("no")));
        assert!(!may_fail_over(&answered, InvokeSafety::DuplicateSafe));
    }

    #[test]
    fn retriable_covers_transient_not_application_errors() {
        assert!(is_retriable(&RpcError::Timeout { elapsed_ms: 10 }));
        assert!(is_retriable(&RpcError::NoRoute {
            target: 1,
            reason: "x".into(),
        }));
        assert!(!is_retriable(&RpcError::ServerError {
            status: ERR_OWNER_SCOPE,
            message: "denied".into(),
            headers: vec![],
        }));
    }

    #[test]
    fn send_safe_retriable_only_covers_proven_non_execution() {
        // F1: a non-idempotent invoke may retry ONLY on an error proving the
        // call never reached a handler — a NoRoute — so a credentialed side
        // effect is never duplicated. A Timeout or Transport failure is
        // ambiguous (the tool may have run, only the reply lost), so it is not
        // retried; the describe/idempotent predicate still retries a Timeout.
        assert!(retriable_send_safe(&RpcError::NoRoute {
            target: 1,
            reason: "x".into(),
        }));
        assert!(!retriable_send_safe(&RpcError::Timeout { elapsed_ms: 10 }));
        assert!(!retriable_send_safe(&RpcError::ServerError {
            status: ERR_OWNER_SCOPE,
            message: "denied".into(),
            headers: vec![],
        }));
        assert!(
            is_retriable(&RpcError::Timeout { elapsed_ms: 10 }),
            "the idempotent predicate keeps retrying a timeout",
        );
    }

    #[test]
    fn describe_error_maps_owner_scope_to_denied() {
        let mapped = map_describe_error(
            RpcError::ServerError {
                status: ERR_OWNER_SCOPE,
                message: "caller root identity does not match owner scope".into(),
                headers: vec![],
            },
            9,
        );
        assert!(matches!(mapped, GatewayError::Denied { .. }));
        // A no-route is a transport-level "not a provider", not a denial.
        assert!(matches!(
            map_describe_error(
                RpcError::NoRoute {
                    target: 9,
                    reason: "unknown".into()
                },
                9
            ),
            GatewayError::Transport(_)
        ));
    }

    #[test]
    fn invoke_maps_authorization_errors_to_denied() {
        // Both the owner-scope gate and the delegation gate are authorization
        // verdicts, so both must surface as `Denied` (the demand side reports
        // `denied`) — NOT as an opaque `is_error` tool result a model could
        // mistake for a tool failure and retry.
        assert!(matches!(
            map_invoke_server_error(ERR_OWNER_SCOPE, "no owner match".into(), &[]),
            Err(GatewayError::Denied { .. })
        ));
        assert!(
            matches!(
                map_invoke_server_error(ERR_DELEGATION, "chain revoked".into(), &[]),
                Err(GatewayError::Denied { message, .. }) if message == "chain revoked"
            ),
            "a delegation-gate rejection must be Denied, like its owner-scope sibling",
        );
    }

    #[test]
    fn invoke_maps_tool_and_upstream_errors_in_band() {
        // A tool-level error rides back as the structured CallToolResult...
        let structured = CallToolResult::text_error("boom");
        let encoded = serde_json::to_string(&structured).unwrap();
        match map_invoke_server_error(ERR_TOOL, encoded, &[]) {
            Ok(r) => {
                assert!(r.is_error);
                assert_eq!(r.text(), "boom");
            }
            other => panic!("expected an in-band tool result, got {other:?}"),
        }
        // ...upstream / bad-request surface in-band as a text error...
        assert!(matches!(
            map_invoke_server_error(ERR_UPSTREAM, "unreachable".into(), &[]),
            Ok(r) if r.is_error && r.text() == "unreachable"
        ));
        // ...and an unknown application status is a generic in-band error (never
        // a Denied, so it can't be confused with an authorization verdict).
        match map_invoke_server_error(0x8099, "weird".into(), &[]) {
            Ok(r) => {
                assert!(r.is_error);
                assert!(r.text().contains("0x8099"), "{}", r.text());
            }
            other => panic!("expected a generic in-band error, got {other:?}"),
        }
    }

    #[test]
    fn group_summary_uses_primary_node_and_lists_providers() {
        let info = BridgedToolInfo {
            tool_id: "echo".into(),
            name: "Echo".into(),
            description: None,
            input_schema: serde_json::json!({}),
            output_schema: None,
            pricing_terms: None,
            version: "1".into(),
            compat_tier: "mcp_bridge".into(),
            credential_status: "none".into(),
            substitutability: "provider_equivalent".into(),
            visibility: "owner_only".into(),
            invocation_scope: "same_root_identity".into(),
            schema_hash: String::new(),
        };
        // Build the group through the real path so the primary/provider list
        // come from grouping, not a hand-rolled struct. Collapse enabled: this
        // exercises the two-provider representative selection.
        let group = group_capabilities(vec![(99, info.clone()), (42, info)], true)
            .into_iter()
            .next()
            .expect("one collapsed group");
        let s = group_summary(group);
        assert_eq!(
            s.id.display(),
            "42/echo",
            "id uses the primary (lowest) node"
        );
        assert_eq!(s.providers, vec![42, 99]);
    }

    /// The header-discipline rule at the demand side: exactly one valid
    /// `net-failure-schematic` header decodes; zero, duplicates, or
    /// malformed bytes leave the human error standing alone — never an
    /// error, never a guess.
    #[test]
    fn a_payment_denial_decodes_its_schematic_per_the_discipline_rule() {
        let schematic = net_sdk::tool_payment::FailureSchematic::missing_quote("t");
        let entry = schematic.header_entry().expect("fits");

        // Exactly one valid header -> decoded, riding the denial.
        match map_invoke_server_error(ERR_PAYMENT, "no quote".into(), std::slice::from_ref(&entry))
        {
            Err(GatewayError::Denied {
                schematic: Some(s), ..
            }) => assert_eq!(s.reason, "missing_quote"),
            other => panic!("expected a schematic-carrying denial, got {other:?}"),
        }

        // Duplicates -> the schematic is ignored entirely.
        match map_invoke_server_error(
            ERR_PAYMENT,
            "no quote".into(),
            &[entry.clone(), entry.clone()],
        ) {
            Err(GatewayError::Denied {
                schematic: None,
                message,
            }) => assert_eq!(message, "no quote"),
            other => panic!("duplicates must fall back to the human error, got {other:?}"),
        }

        // Malformed bytes -> ignored.
        let bad = (
            net_sdk::tool_payment::HDR_FAILURE_SCHEMATIC.to_string(),
            b"{ not json".to_vec(),
        );
        match map_invoke_server_error(ERR_PAYMENT, "no quote".into(), &[bad]) {
            Err(GatewayError::Denied {
                schematic: None, ..
            }) => {}
            other => panic!("malformed must fall back to the human error, got {other:?}"),
        }

        // A legacy provider (no header) -> exactly today's behavior.
        match map_invoke_server_error(ERR_PAYMENT, "no quote".into(), &[]) {
            Err(GatewayError::Denied {
                schematic: None,
                message,
            }) => assert_eq!(message, "no quote"),
            other => panic!("expected the plain denial, got {other:?}"),
        }
    }

    /// The name match is ASCII-case-insensitive, so a schematic that
    /// crosses a case-normalizing hop (e.g. the HTTP 402 door) still
    /// decodes — and a case-only duplicate still trips the fail-safe.
    #[test]
    fn a_case_shifted_schematic_header_still_decodes() {
        let schematic = net_sdk::tool_payment::FailureSchematic::missing_quote("t");
        let (_, bytes) = schematic.header_entry().expect("fits");

        // Title-cased name -> decoded.
        let recased = ("Net-Failure-Schematic".to_string(), bytes.clone());
        match map_invoke_server_error(
            ERR_PAYMENT,
            "no quote".into(),
            std::slice::from_ref(&recased),
        ) {
            Err(GatewayError::Denied {
                schematic: Some(s), ..
            }) => assert_eq!(s.reason, "missing_quote"),
            other => panic!("a re-cased header must still decode, got {other:?}"),
        }

        // Same header in two casings is still a duplicate -> fall back.
        let lower = (
            net_sdk::tool_payment::HDR_FAILURE_SCHEMATIC.to_string(),
            bytes,
        );
        match map_invoke_server_error(ERR_PAYMENT, "no quote".into(), &[recased, lower]) {
            Err(GatewayError::Denied {
                schematic: None, ..
            }) => {}
            other => panic!("case-only duplicates must fall back, got {other:?}"),
        }
    }
}
