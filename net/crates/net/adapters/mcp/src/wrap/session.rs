//! Wrap orchestration — publish stdio MCP servers as mesh capabilities
//! (`MCP_BRIDGE_PLAN.md` Phase 1; public surface per `MCP_BRIDGE_SDK_PLAN.md`
//! P0: `publish_server(cmd, opts) -> PublicationHandle`, `handle.withdraw()`).
//!
//! [`ServerPublisher::publish_server`] spawns a stdio MCP server, discovers
//! its tools, lowers them, announces them as capabilities, and serves one
//! [`WrapInvokeHandler`] per tool over nRPC. The returned
//! [`PublicationHandle`] is that publication's lifetime: [`refresh`]
//! reconciles a changed tool set, [`withdraw`] reverses everything
//! immediately, and dropping the handle stops the services and the wrapped
//! process (leaving the announcement to the next registry change — Drop
//! cannot announce).
//!
//! **Why a publisher object.** Capability announcements are whole-node-set
//! replacements, and the describe service is one nRPC service per node — so
//! per-publication state must merge somewhere before it reaches the mesh. The
//! publisher owns that merge: each publication contributes its lowered tools,
//! and every publish / refresh / withdraw re-announces the union and swaps
//! the merged, per-publication-scoped describe catalog. Publications are
//! handle-scoped with **no global withdraw** (plan doctrine): withdrawing one
//! never touches the others. Tool ids must be distinct across a node's
//! publications — the per-tool nRPC registration surfaces a collision as
//! [`WrapError::Serve`] and the publish rolls back.
//!
//! Everything mesh-facing goes through the `net-mesh-sdk` [`Mesh`] surface
//! (doctrine #1). Owner-only enforcement is the handler's [`OwnerScope`];
//! announcement-level allow-list scoping (so non-owners can't even discover
//! the capability) is a later hardening — for v0 the visibility / scope ride
//! as announcement *metadata*, honest even before the full permission system.
//!
//! [`refresh`]: PublicationHandle::refresh
//! [`withdraw`]: PublicationHandle::withdraw

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use net_sdk::capabilities::CapabilitySet;
use net_sdk::mesh::Mesh;
use net_sdk::mesh_rpc::ServeHandle;
use net_sdk::tool::description_metadata_key;
use parking_lot::Mutex;

use super::catalog::{build_catalog, shared_catalog, CatalogPart, DescribeHandler, SharedCatalog};
use super::credentials::{
    check_public, classify, ClassifyError, CredentialOverride, CredentialStatus, WrapEnv,
};
use super::delegation::DelegationGate;
use super::descriptor::{
    invocation_scope_key, lower_tool, schema_hash, schema_hash_key, visibility_key, LoweredTool,
    LoweringContext, Substitutability, INVOCATION_SCOPE_ANYONE, VISIBILITY_PUBLIC,
};
use super::invoke::{OwnerScope, ToolInvoker, WrapInvokeHandler};
use super::policy::InvokePolicy;
use super::stdio::StdioMcpClient;
use super::McpError;
use crate::bridge::{BRIDGE_PROVIDER_TAG, DESCRIBE_SERVICE};
use crate::spec::{Implementation, Tool};

/// A failure setting up or reconciling a publication.
#[derive(Debug, thiserror::Error)]
pub enum WrapError {
    /// Talking to the wrapped MCP server failed (spawn / initialize / list).
    #[error("wrapped MCP server error: {0}")]
    Mcp(#[from] McpError),
    /// Credential classification rejected the operator's flags.
    #[error("credential classification: {0}")]
    Classify(#[from] ClassifyError),
    /// Announcing the capability set on the mesh failed.
    #[error("capability announce failed: {0}")]
    Announce(String),
    /// Serving a tool's nRPC handler failed.
    #[error("serving tool {tool:?} failed: {reason}")]
    Serve {
        /// The tool whose serve failed.
        tool: String,
        /// The underlying serve error, stringified (the SDK error type is
        /// not part of this crate's surface).
        reason: String,
    },
    /// A wrapped tool's stored schema could not be parsed while building the
    /// describe catalog.
    #[error("describe catalog build failed: {0}")]
    Catalog(#[from] super::catalog::CatalogError),
    /// The config prices one or more tools but provides no payment
    /// admission gate. Rejected before anything serves — a priced tool
    /// that can't verify payment must never be reachable.
    #[error(
        "config prices {count} tool(s) but has no payment_admission gate — a priced tool \
         cannot serve without payment verification"
    )]
    PricedWithoutPaymentGate {
        /// How many tools the config prices.
        count: usize,
    },
    /// One or more `pricing` keys did not match any discovered tool name.
    /// Rejected before anything serves — an unmatched key (a typo, a
    /// since-renamed tool, or the sanitized channel id used instead of the
    /// tool's own name) means the tool it was meant to price would publish
    /// for free, silently.
    #[error(
        "pricing keys matched no discovered tool: {keys:?} — price a tool by its \
         wrapped name (not its sanitized channel id), and check for typos/renames"
    )]
    PricingKeyUnmatched {
        /// The pricing keys that matched no discovered tool.
        keys: Vec<String>,
    },
    /// `publish_tools` got two disagreeing pricing maps — the lowering
    /// context's (which feeds the lowering) and the config's. One source
    /// of truth, or none; silently picking either would price tools the
    /// operator didn't intend.
    #[error(
        "pricing maps disagree between LoweringContext.pricing and WrapConfig.pricing — \
         supply one source of truth (or identical maps)"
    )]
    PricingSourceConflict,
    /// The payment-admission gate refused a priced tool's terms as quote
    /// authority (they do not decode, or name another provider). Rejected
    /// before anything announces — a price the provider cannot quote on its
    /// own terms must never reach discovery.
    #[error("payment gate refused the pricing terms of tool {tool:?}: {reason}")]
    PricingRefused {
        /// The tool whose terms were refused.
        tool: String,
        /// The gate's reason.
        reason: String,
    },
    /// A publish/refresh step failed AND the rollback re-announce that would
    /// restore a consistent mesh state also failed — the node may be left
    /// advertising tools with no live handler. Both errors are surfaced so the
    /// inconsistency is diagnosable rather than silent.
    #[error(
        "{original}; ALSO failed to roll back the announcement \
         (the mesh may still advertise stale tools): {rollback}"
    )]
    RollbackFailed {
        /// The original failure that triggered the rollback.
        original: String,
        /// The failure of the rollback re-announce.
        rollback: String,
    },
}

/// The quote authority one publication holds in its payment gate: the terms
/// it published, per tool id.
///
/// Its lifetime is the publication's. Offers are published only once the
/// publication SERVES the tool ids (a colliding publish or refresh fails at
/// `serve_rpc` without ever having replaced a sibling's terms), every
/// failure restores what was published before, a refresh withdraws the ids
/// that vanished or became free, and dropping it (the handle is released or
/// withdrawn) withdraws them all. A publication handle holds it as its FIRST
/// field, so the offers go before the tool handlers are released — no other
/// publication can have claimed those ids and published its own terms yet.
struct PublishedOffers {
    admission: Option<Arc<dyn crate::serve::payment::PaymentAdmission>>,
    terms: std::collections::BTreeMap<String, String>,
}

impl PublishedOffers {
    fn new(admission: Option<Arc<dyn crate::serve::payment::PaymentAdmission>>) -> Self {
        Self {
            admission,
            terms: std::collections::BTreeMap::new(),
        }
    }

    /// Make this publication's offers exactly `lowered`'s priced tools:
    /// publish each one's terms, then withdraw those it published before that
    /// are no longer priced. On a refusal nothing changes: what this call
    /// published is restored (the earlier terms re-published, or withdrawn if
    /// there were none) and the error names the refused tool.
    fn reconcile(&mut self, lowered: &[LoweredTool]) -> Result<(), WrapError> {
        let Some(admission) = self.admission.clone() else {
            return Ok(());
        };
        let next: std::collections::BTreeMap<String, String> = lowered
            .iter()
            .filter_map(|lt| {
                lt.descriptor
                    .pricing_terms
                    .clone()
                    .map(|terms| (lt.descriptor.tool_id.clone(), terms))
            })
            .collect();
        let mut published: Vec<&str> = Vec::with_capacity(next.len());
        for (tool_id, terms) in &next {
            if let Err(reason) = admission.publish_offer(tool_id, terms) {
                for id in published {
                    match self.terms.get(id) {
                        Some(before) => {
                            let _ = admission.publish_offer(id, before);
                        }
                        None => admission.withdraw_offer(id),
                    }
                }
                return Err(WrapError::PricingRefused {
                    tool: tool_id.clone(),
                    reason,
                });
            }
            published.push(tool_id);
        }
        for id in self.terms.keys() {
            if !next.contains_key(id) {
                admission.withdraw_offer(id);
            }
        }
        self.terms = next;
        Ok(())
    }
}

impl Drop for PublishedOffers {
    fn drop(&mut self) {
        if let Some(admission) = &self.admission {
            for id in self.terms.keys() {
                admission.withdraw_offer(id);
            }
        }
    }
}

/// Fold a rollback re-announce result into the error to return: if the
/// rollback succeeded, return the original failure unchanged; if it also
/// failed, surface both as [`WrapError::RollbackFailed`] so a left-inconsistent
/// mesh state is never hidden behind a single error.
fn rollback_result(original: WrapError, rollback: Result<(), WrapError>) -> WrapError {
    match rollback {
        Ok(()) => original,
        Err(rb) => WrapError::RollbackFailed {
            original: original.to_string(),
            rollback: rb.to_string(),
        },
    }
}

/// What a [`PublicationHandle::refresh`] changed.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RefreshDelta {
    /// Tool ids newly served + announced.
    pub added: Vec<String>,
    /// Tool ids withdrawn (the wrapped server dropped them).
    pub removed: Vec<String>,
}

impl RefreshDelta {
    /// True when nothing changed.
    pub fn is_empty(&self) -> bool {
        self.added.is_empty() && self.removed.is_empty()
    }
}

/// Assemble the capability set announced for a set of bridged tools: one tag
/// per tool (so `cap search <tool>` finds it) plus the bridge metadata and
/// description under the `tool::<id>::<field>` convention, and — when there is
/// at least one tool — the [`BRIDGE_PROVIDER_TAG`] so a demand-side gateway can
/// find this node as a bridge provider and fetch its catalog via the describe
/// service.
///
/// One set for the whole node — capability announcements are whole-node-set
/// replacements, so every publication's tags and metadata must ride together
/// in a single announcement (the publisher passes the union here).
pub fn build_capability_set<'a>(
    lowered: impl IntoIterator<Item = &'a LoweredTool>,
) -> CapabilitySet {
    let mut caps = CapabilitySet::new();
    // The bridge-provider tag rides only when there is at least one tool, and
    // ahead of the per-tool tags. `peekable` preserves that ordering without
    // materializing the iterator, so the caller can stream tools borrowed
    // straight from the live contributions instead of cloning them.
    let mut lowered = lowered.into_iter().peekable();
    if lowered.peek().is_some() {
        caps = caps.add_tag(BRIDGE_PROVIDER_TAG.to_string());
    }
    for lt in lowered {
        let d = &lt.descriptor;
        caps = caps.add_tag(d.tool_id.clone());
        for (key, value) in &lt.bridge_metadata {
            caps = caps.with_metadata(key.clone(), value.clone());
        }
        if let Some(description) = &d.description {
            caps = caps.with_metadata(description_metadata_key(&d.tool_id), description.clone());
        }
        // Provider-side schema hash in the announce baseline, so a discovering
        // node reads it straight off the fold (fetch-once / cache / invalidate).
        // Computed here from the tool's input schema rather than in `lower_tool`
        // — its DTO is pinned by the cross-binding golden vectors.
        if let Some(schema_str) = &d.input_schema {
            if let Ok(schema) = serde_json::from_str::<serde_json::Value>(schema_str) {
                caps = caps.with_metadata(schema_hash_key(&d.tool_id), schema_hash(&schema));
            }
        }
    }
    caps
}

/// Configuration for a publication: the credential-classification overrides
/// and the substitutability the operator declared, plus who may invoke.
///
/// `Debug` is hand-written (not derived): [`InvokePolicy`] and
/// [`crate::serve::payment::PaymentAdmission`] impls need not be `Debug` —
/// both may wrap genuinely opaque state (a host callback, a payment engine).
#[derive(Clone)]
pub struct WrapConfig {
    /// How this server identifies itself to the wrapped MCP server.
    pub client_info: Implementation,
    /// Who may invoke the wrapped tools (owner-only by default).
    pub scope: OwnerScope,
    /// Optional delegation gate (Phase 3 Slice B). When set, an invoke that
    /// carries a `net-delegation` chain header is admitted iff the chain + its
    /// per-invoke leaf signature verify against the gate's owner root — a
    /// spoof-proof "same-root delegation" path alongside `scope`. `None`
    /// (default) keeps owner-scope-only behavior.
    pub delegation: Option<Arc<DelegationGate>>,
    /// Credential-status override (`--credentialed` / `--no-credentials`).
    pub credential_override: CredentialOverride,
    /// Confirms a downward credential override (`--force`).
    pub force: bool,
    /// Whether the tools are declared interchangeable across providers.
    pub substitutability: Substitutability,
    /// Optional invoke-path policy (V2 Phase 2 — the in-root toll booth). When
    /// set, every admitted invoke of this publication's tools is run past it
    /// before the tool executes. `None` (default) is the allow-all preset: the
    /// mesh adds reach, not authority. Flipping to an allowlist or a
    /// dangerous-tool approval policy is setting this field, not new plumbing.
    pub policy: Option<Arc<dyn InvokePolicy>>,
    /// Pricing terms per wrapped tool, keyed by MCP tool name. Values
    /// are `net.pricing.terms@1` canonical JSON (author with
    /// `net-payments`; the bridge carries them opaquely). Same publish
    /// option the native `serve_tool` path exposes — a paid capability
    /// is metadata + invocation policy, not a different kind of tool.
    /// Empty (the default) publishes every tool as free.
    pub pricing: std::collections::BTreeMap<String, String>,
    /// The provider's payment admission gate — redeems each paid invoke's
    /// quote against the payment engine before the wrapped tool runs.
    /// Required whenever `pricing` is non-empty: publishing a priced tool
    /// with no gate is rejected at publish time (a priced tool that
    /// can't verify payment must never serve).
    pub payment_admission: Option<Arc<dyn crate::serve::payment::PaymentAdmission>>,
}

impl std::fmt::Debug for WrapConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WrapConfig")
            .field("client_info", &self.client_info)
            .field("scope", &self.scope)
            .field("delegation", &self.delegation)
            .field("credential_override", &self.credential_override)
            .field("force", &self.force)
            .field("substitutability", &self.substitutability)
            // The policy / payment gates are opaque (not `Debug`); show only
            // their presence.
            .field("policy", &self.policy.as_ref().map(|_| "<policy>"))
            .field("pricing", &self.pricing)
            .field(
                "payment_admission",
                &self.payment_admission.as_ref().map(|_| "PaymentAdmission"),
            )
            .finish()
    }
}

impl WrapConfig {
    /// A default config: owner-only to `owner_origin`, detect credentials,
    /// provider-local.
    pub fn owner_only(client_info: Implementation, owner_origin: u64) -> Self {
        Self {
            client_info,
            scope: OwnerScope::owner_only(owner_origin),
            delegation: None,
            credential_override: CredentialOverride::Detect,
            force: false,
            substitutability: Substitutability::ProviderLocal,
            policy: None,
            pricing: std::collections::BTreeMap::new(),
            payment_admission: None,
        }
    }
}

/// One publication's contribution to the node's merged mesh state: its
/// lowered tools (announcement tags/metadata + describe catalog) and the
/// owner scope gating their describe visibility.
#[derive(Clone)]
struct Contribution {
    lowered: Vec<LoweredTool>,
    scope: OwnerScope,
}

impl Contribution {
    /// `lowered`, announced as what `scope` makes of it. Lowering itself says
    /// owner-only: the bindings share its output.
    fn new(mut lowered: Vec<LoweredTool>, scope: OwnerScope) -> Self {
        if scope.is_public() {
            for tool in &mut lowered {
                let id = tool.descriptor.tool_id.clone();
                let meta = &mut tool.bridge_metadata;
                meta.insert(visibility_key(&id), VISIBILITY_PUBLIC.to_string());
                meta.insert(
                    invocation_scope_key(&id),
                    INVOCATION_SCOPE_ANYONE.to_string(),
                );
            }
        }
        Self { lowered, scope }
    }
}

/// The per-mesh state every publication of a [`ServerPublisher`] shares.
struct PublisherShared {
    /// Live contributions keyed by publication id. `BTreeMap` so the merged
    /// announcement and catalog are assembled in a deterministic order.
    contributions: Mutex<BTreeMap<u64, Contribution>>,
    /// The next publication id.
    next_id: AtomicU64,
    /// Serializes every announce + catalog swap: announcements are
    /// whole-node-set replacements, so two interleaved re-announces could
    /// otherwise let a stale union overtake a newer one.
    sync: tokio::sync::Mutex<()>,
    /// The merged, per-publication-scoped catalog the one describe service
    /// reads.
    catalog: SharedCatalog,
    /// The describe-service handle: served when the first publication lands,
    /// dropped (withdrawing the service) when the last one leaves.
    describe: Mutex<Option<ServeHandle>>,
}

impl PublisherShared {
    fn insert(&self, id: u64, contribution: Contribution) {
        self.contributions.lock().insert(id, contribution);
    }

    fn remove(&self, id: u64) {
        self.contributions.lock().remove(&id);
    }

    /// Replace publication `id`'s contribution, returning the prior one (if
    /// any) so a failed reconcile can put it back via [`Self::restore`].
    fn swap(&self, id: u64, contribution: Contribution) -> Option<Contribution> {
        self.contributions.lock().insert(id, contribution)
    }

    /// Restore a contribution captured by [`Self::swap`]: reinstate the prior
    /// one, or remove the entry entirely if there was none.
    fn restore(&self, id: u64, prior: Option<Contribution>) {
        let mut contributions = self.contributions.lock();
        match prior {
            Some(p) => {
                contributions.insert(id, p);
            }
            None => {
                contributions.remove(&id);
            }
        }
    }

    /// Compute the merged mesh state from the live contributions: the union
    /// capability set to announce and the scoped describe-catalog parts.
    fn merged(&self) -> Result<(CapabilitySet, Vec<CatalogPart>), WrapError> {
        let contributions = self.contributions.lock();
        // Announce the union of every publication's lowered tools, borrowing
        // each contribution's tools directly rather than deep-cloning them all
        // into a throwaway Vec on every publish / refresh / withdraw.
        let caps = build_capability_set(contributions.values().flat_map(|c| c.lowered.iter()));
        let parts = contributions
            .values()
            .map(|c| {
                Ok(CatalogPart {
                    scope: c.scope.clone(),
                    catalog: build_catalog(&c.lowered)?,
                })
            })
            .collect::<Result<Vec<_>, WrapError>>()?;
        Ok((caps, parts))
    }

    /// Re-announce the union and swap the merged describe catalog. Callers
    /// hold [`Self::sync`] so a stale union can never overtake a newer one.
    /// Announce comes first — the substrate re-broadcasts the merged
    /// capability set as each service registers, so tool tags only propagate
    /// to peers when they are already in the announced baseline.
    async fn sync_mesh(&self, mesh: &Mesh) -> Result<(), WrapError> {
        let (caps, parts) = self.merged()?;
        mesh.announce_capabilities(caps)
            .await
            .map_err(|e| WrapError::Announce(e.to_string()))?;
        *self.catalog.write().await = Arc::new(parts);
        Ok(())
    }

    /// Serve the describe service if it isn't already — the one
    /// [`DescribeHandler`] reads the merged catalog and gates each part by
    /// its own publication's scope.
    fn ensure_describe(&self, mesh: &Mesh) -> Result<(), WrapError> {
        let mut describe = self.describe.lock();
        if describe.is_none() {
            let handle = mesh
                .serve_rpc(
                    DESCRIBE_SERVICE,
                    Arc::new(DescribeHandler::new(self.catalog.clone())),
                )
                .map_err(|e| WrapError::Serve {
                    tool: DESCRIBE_SERVICE.to_string(),
                    reason: e.to_string(),
                })?;
            *describe = Some(handle);
        }
        Ok(())
    }

    /// Withdraw the describe service when no publication is left (dropping
    /// the handle reverses its `serve_rpc`).
    fn drop_describe_if_idle(&self) {
        // Hold the contributions lock across the describe teardown so the
        // service can't be dropped between the emptiness check and the take —
        // e.g. by a concurrent publish inserting a contribution. (Belt and
        // suspenders: publish/withdraw already serialize through `sync`.)
        let contributions = self.contributions.lock();
        if contributions.is_empty() {
            self.describe.lock().take();
        }
    }
}

/// Publishes stdio MCP servers onto one mesh node. Owns the merge every
/// publication shares (see the module docs for why the merge must exist);
/// cheap to clone — clones publish into the same merged node state.
#[derive(Clone)]
pub struct ServerPublisher {
    mesh: Arc<Mesh>,
    shared: Arc<PublisherShared>,
}

/// The live [`PublisherShared`] of each mesh node, so every
/// [`ServerPublisher`] built over the same node joins ONE merge.
///
/// The merge is per node, not per publisher value: announcements replace the
/// node's whole capability set and the describe service can be served once.
/// Two independent publishers on one node (the bindings built a fresh one per
/// `publish_tools` call, so a free plus a paid publication was enough) made
/// the second announce only its own tools — wiping the first's — and then
/// fail on `serve_rpc(DESCRIBE_SERVICE)` with `AlreadyServing`, rolling back
/// to an EMPTY announcement (SDK audit 2026-10-11).
///
/// Keyed by the node's `Arc` address; the entry also keeps a `Weak` to the
/// node so a reused address is never mistaken for the old node. Holds only
/// weak references: the shared state lives exactly as long as some
/// publisher or publication holds it.
type PublisherRegistry = HashMap<
    usize,
    (
        std::sync::Weak<net_sdk::MeshNode>,
        std::sync::Weak<PublisherShared>,
    ),
>;

fn publisher_registry() -> &'static Mutex<PublisherRegistry> {
    static REGISTRY: std::sync::OnceLock<Mutex<PublisherRegistry>> = std::sync::OnceLock::new();
    REGISTRY.get_or_init(|| Mutex::new(HashMap::new()))
}

impl ServerPublisher {
    /// A publisher for `mesh`. All publications made through it, its clones,
    /// and any other `ServerPublisher` over the same mesh node merge into
    /// the node's single announcement + describe catalog.
    pub fn new(mesh: Arc<Mesh>) -> Self {
        let node = mesh.node();
        let key = Arc::as_ptr(node) as usize;
        let mut registry = publisher_registry().lock();
        // Opportunistic GC: drop entries whose node or state is gone.
        registry.retain(|_, (n, s)| n.strong_count() > 0 && s.strong_count() > 0);
        let live = registry.get(&key).and_then(|(n, s)| {
            let same_node = n.upgrade().is_some_and(|n| Arc::ptr_eq(&n, node));
            same_node.then(|| s.upgrade()).flatten()
        });
        let shared = live.unwrap_or_else(|| {
            let shared = Arc::new(PublisherShared {
                contributions: Mutex::new(BTreeMap::new()),
                next_id: AtomicU64::new(0),
                sync: tokio::sync::Mutex::new(()),
                catalog: shared_catalog(Vec::new()),
                describe: Mutex::new(None),
            });
            registry.insert(key, (Arc::downgrade(node), Arc::downgrade(&shared)));
            shared
        });
        drop(registry);
        Self { mesh, shared }
    }

    /// Publish a stdio MCP server as mesh capabilities: spawn, discover,
    /// lower, announce, and serve every tool. Returns the live
    /// [`PublicationHandle`].
    pub async fn publish_server(
        &self,
        program: &str,
        args: &[String],
        envs: &[(String, String)],
        config: WrapConfig,
    ) -> Result<PublicationHandle, WrapError> {
        // Classify BEFORE spawning: an invalid override (e.g. downward without
        // --force) should fail fast without starting a process.
        // Priced tools demand a payment gate before anything spawns or
        // announces — a config that can't verify payment never serves.
        if !config.pricing.is_empty() && config.payment_admission.is_none() {
            return Err(WrapError::PricedWithoutPaymentGate {
                count: config.pricing.len(),
            });
        }

        let credential_status = classify(
            &WrapEnv {
                program,
                args,
                envs,
            },
            config.credential_override,
            config.force,
        )?;
        let info = config.client_info.clone();

        // Connect and discover. A server that strangers call does not get the
        // secrets this process happens to have in its environment.
        let client = Arc::new(if config.scope.is_public() {
            let env = WrapEnv {
                program,
                args,
                envs,
            };
            check_public(&env, config.credential_override, config.force)?;
            StdioMcpClient::spawn_with_minimal_env(program, args, envs, info).await?
        } else {
            StdioMcpClient::spawn(program, args, envs, info).await?
        });
        let init = client.initialize().await?;

        let ctx = LoweringContext {
            server_version: init.server_info.version,
            credential_status,
            substitutability: config.substitutability,
            pricing: config.pricing.clone(),
        };
        let (lowered, skipped) = discover_and_lower(&client, &ctx).await?;

        // Every pricing key must have matched a discovered+lowered tool.
        // `lower_tool` looks pricing up by the tool's wrapped name and the
        // publish-time guard only checks "pricing non-empty => a gate
        // exists" — nothing catches a key that matched no tool. Left
        // unchecked, such a key is silently ignored and the tool it was
        // meant to price lowers free (`pricing_terms=None`) and serves to
        // every caller. Fail closed before anything announces or serves.
        if !config.pricing.is_empty() {
            let priced: std::collections::BTreeSet<&str> =
                lowered.iter().map(|lt| lt.mcp_name.as_str()).collect();
            let unmatched: Vec<String> = config
                .pricing
                .keys()
                .filter(|k| !priced.contains(k.as_str()))
                .cloned()
                .collect();
            if !unmatched.is_empty() {
                return Err(WrapError::PricingKeyUnmatched { keys: unmatched });
            }
        }
        let id = self.shared.next_id.fetch_add(1, Ordering::Relaxed);

        // One writer at a time to the announced set / merged catalog.
        let _sync = self.shared.sync.lock().await;

        // MCP-02: the cleanup owner exists before the contribution does. If
        // this future is dropped at any await below (a caller's timeout on
        // the announce), its drop withdraws the contribution, so no later
        // sync by a sibling announces a tool set nothing serves.
        let registration = Registration {
            mesh: Arc::clone(&self.mesh),
            shared: Arc::clone(&self.shared),
            id,
        };
        self.shared
            .insert(id, Contribution::new(lowered.clone(), config.scope.clone()));

        // Announce the merged set + swap the catalog, then make sure the
        // describe service is up so demand-side gateways can read the bridged
        // descriptors (schema + credential status). Any failure rolls this
        // contribution back out so a failed publish never leaves stale,
        // uninvocable capabilities discoverable.
        if let Err(e) = self.shared.sync_mesh(&self.mesh).await {
            self.shared.remove(id);
            return Err(e);
        }
        if let Err(e) = self.shared.ensure_describe(&self.mesh) {
            self.shared.remove(id);
            return Err(rollback_result(e, self.shared.sync_mesh(&self.mesh).await));
        }

        // Serve one caller-aware handler per tool. If any serve fails
        // (including a tool-id collision with another publication), roll back:
        // drop the handles served so far (each reverses its `serve_rpc`),
        // remove the contribution, and re-announce the remainder.
        let mut handles: HashMap<String, ServeHandle> = HashMap::with_capacity(lowered.len());
        for lt in &lowered {
            let tool_id = lt.descriptor.tool_id.clone();
            // Serve under the channel-safe `tool_id`, invoke by the original
            // `mcp_name` (they differ only for a sanitized name).
            let handler = WrapInvokeHandler::new(
                Arc::clone(&client) as Arc<dyn ToolInvoker>,
                lt.mcp_name.clone(),
                config.scope.clone(),
            )
            .with_service(tool_id.clone())
            .with_delegation(config.delegation.clone())
            .with_policy(config.policy.clone())
            .with_payment(
                lt.descriptor.pricing_terms.is_some(),
                config.payment_admission.clone(),
            );
            match self.mesh.serve_rpc(&tool_id, Arc::new(handler)) {
                Ok(handle) => {
                    handles.insert(tool_id, handle);
                }
                Err(e) => {
                    drop(handles);
                    self.shared.remove(id);
                    self.shared.drop_describe_if_idle();
                    let serve_err = WrapError::Serve {
                        tool: tool_id,
                        reason: e.to_string(),
                    };
                    return Err(rollback_result(
                        serve_err,
                        self.shared.sync_mesh(&self.mesh).await,
                    ));
                }
            }
        }

        // Every tool id is now served by this publication: publish the priced
        // ones' terms as quote authority. A refusal unwinds the publication
        // like a serve failure (the offers restore themselves).
        let mut offers = PublishedOffers::new(config.payment_admission.clone());
        if let Err(e) = offers.reconcile(&lowered) {
            drop(handles);
            self.shared.remove(id);
            self.shared.drop_describe_if_idle();
            return Err(rollback_result(e, self.shared.sync_mesh(&self.mesh).await));
        }

        let mut tools: Vec<String> = handles.keys().cloned().collect();
        tools.sort();
        Ok(PublicationHandle {
            offers,
            client,
            handles,
            ctx,
            scope: config.scope,
            delegation: config.delegation,
            policy: config.policy,
            payment_admission: config.payment_admission,
            tools,
            skipped,
            registration,
        })
    }

    /// Publish a set of **local, in-process tools** as mesh capabilities — the
    /// inverse of [`publish_server`](Self::publish_server) for tools that are
    /// *not* a wrapped MCP server (a native node announcing its own toolset).
    ///
    /// Each `tool` is lowered exactly as a wrapped tool is, so the same
    /// announce baseline ([`BRIDGE_PROVIDER_TAG`] + a per-tool tag +
    /// `tool::<id>::<field>` metadata) and the same describe service back it —
    /// the **existing** demand-side gateway discovers, describes, and invokes
    /// these with no consume-side change. `invoker` backs every tool of this
    /// publication (a mesh call for tool `id` becomes
    /// `invoker.call_tool(mcp_name, args)`); `ctx` supplies the per-publication
    /// version / credential status / substitutability, and `config` the owner
    /// scope + optional delegation gate. All of it merges into the node's
    /// single announcement + describe catalog alongside any `publish_server`
    /// publications, so a node can host both.
    ///
    /// A tool with an empty (or whitespace-only) name has no usable id and is
    /// skipped — surfaced via [`LocalPublicationHandle::skipped_tools`]; every
    /// other name is bridged, sanitized into a channel-safe id when necessary.
    pub async fn publish_tools(
        &self,
        tools: &[Tool],
        invoker: Arc<dyn ToolInvoker>,
        ctx: LoweringContext,
        config: WrapConfig,
    ) -> Result<LocalPublicationHandle, WrapError> {
        // Pricing on this path lives in `ctx.pricing` (it feeds the
        // lowering); `config.pricing` is `publish_server`'s surface. Accept
        // either — fold a config-only map into the context so both surfaces
        // price uniformly — but refuse a disagreement rather than silently
        // picking one.
        let mut ctx = ctx;
        if !config.pricing.is_empty() {
            if ctx.pricing.is_empty() {
                ctx.pricing = config.pricing.clone();
            } else if ctx.pricing != config.pricing {
                return Err(WrapError::PricingSourceConflict);
            }
        }
        // The same publish-time payment guards as `publish_server`: a priced
        // tool with no admission gate must never serve (it would look priced
        // and serve free), and every pricing key must match a published tool.
        if !ctx.pricing.is_empty() && config.payment_admission.is_none() {
            return Err(WrapError::PricedWithoutPaymentGate {
                count: ctx.pricing.len(),
            });
        }

        if config.scope.is_public() && ctx.credential_status != CredentialStatus::None {
            return Err(ClassifyError::PublicWithUnknownCredentials.into());
        }

        let (lowered, skipped) = lower_local_tools(tools, &ctx);

        if !ctx.pricing.is_empty() {
            let priced: std::collections::BTreeSet<&str> =
                lowered.iter().map(|lt| lt.mcp_name.as_str()).collect();
            let unmatched: Vec<String> = ctx
                .pricing
                .keys()
                .filter(|k| !priced.contains(k.as_str()))
                .cloned()
                .collect();
            if !unmatched.is_empty() {
                return Err(WrapError::PricingKeyUnmatched { keys: unmatched });
            }
        }
        let id = self.shared.next_id.fetch_add(1, Ordering::Relaxed);

        // One writer at a time to the announced set / merged catalog.
        let _sync = self.shared.sync.lock().await;

        // MCP-02: the cleanup owner exists before the contribution does. If
        // this future is dropped at any await below (a caller's timeout on
        // the announce), its drop withdraws the contribution, so no later
        // sync by a sibling announces a tool set nothing serves.
        let registration = Registration {
            mesh: Arc::clone(&self.mesh),
            shared: Arc::clone(&self.shared),
            id,
        };
        self.shared
            .insert(id, Contribution::new(lowered.clone(), config.scope.clone()));

        // Announce the merged set + swap the catalog, then make sure the
        // describe service is up. Any failure rolls this contribution back out
        // so a failed publish never leaves stale, uninvocable capabilities
        // discoverable — same discipline as `publish_server`.
        if let Err(e) = self.shared.sync_mesh(&self.mesh).await {
            self.shared.remove(id);
            return Err(e);
        }
        if let Err(e) = self.shared.ensure_describe(&self.mesh) {
            self.shared.remove(id);
            return Err(rollback_result(e, self.shared.sync_mesh(&self.mesh).await));
        }

        // Serve one handler per tool, all backed by the shared invoker. A
        // priced tool carries the payment gate — an announced price is an
        // enforced price on this path exactly as on `publish_server`.
        let mut handles: HashMap<String, ServeHandle> = HashMap::with_capacity(lowered.len());
        for lt in &lowered {
            let tool_id = lt.descriptor.tool_id.clone();
            let handler = WrapInvokeHandler::new(
                Arc::clone(&invoker),
                lt.mcp_name.clone(),
                config.scope.clone(),
            )
            .with_service(tool_id.clone())
            .with_delegation(config.delegation.clone())
            .with_policy(config.policy.clone())
            .with_payment(
                lt.descriptor.pricing_terms.is_some(),
                config.payment_admission.clone(),
            );
            match self.mesh.serve_rpc(&tool_id, Arc::new(handler)) {
                Ok(handle) => {
                    handles.insert(tool_id, handle);
                }
                Err(e) => {
                    drop(handles);
                    self.shared.remove(id);
                    self.shared.drop_describe_if_idle();
                    let serve_err = WrapError::Serve {
                        tool: tool_id,
                        reason: e.to_string(),
                    };
                    return Err(rollback_result(
                        serve_err,
                        self.shared.sync_mesh(&self.mesh).await,
                    ));
                }
            }
        }

        // As `publish_server`: offers only for ids this publication serves.
        let mut offers = PublishedOffers::new(config.payment_admission.clone());
        if let Err(e) = offers.reconcile(&lowered) {
            drop(handles);
            self.shared.remove(id);
            self.shared.drop_describe_if_idle();
            return Err(rollback_result(e, self.shared.sync_mesh(&self.mesh).await));
        }

        let mut served: Vec<String> = handles.keys().cloned().collect();
        served.sort();
        Ok(LocalPublicationHandle {
            offers,
            invoker,
            handles,
            ctx,
            scope: config.scope,
            delegation: config.delegation,
            policy: config.policy,
            payment_admission: config.payment_admission,
            tools: served,
            skipped,
            registration,
        })
    }
}

/// Lower an explicit local tool set, partitioning off empty-named tools (which
/// have no usable id) as `skipped`. The local analogue of
/// [`discover_and_lower`], which reads the set from a wrapped server instead.
fn lower_local_tools(tools: &[Tool], ctx: &LoweringContext) -> (Vec<LoweredTool>, Vec<String>) {
    let mut lowered = Vec::with_capacity(tools.len());
    let mut skipped = Vec::new();
    for t in tools {
        if t.name.trim().is_empty() {
            skipped.push(t.name.clone());
        } else {
            lowered.push(lower_tool(t, ctx));
        }
    }
    (lowered, skipped)
}

/// De-registers a publication's contribution when its handle goes away, so no
/// later publish / refresh / withdraw re-announces a dead publication's
/// tools. Split from [`PublicationHandle`] so `withdraw(self)` can consume the
/// handle while Drop stays idempotent.
///
/// A publish creates it before inserting the contribution and moves it into
/// the handle on success, so a publish that fails or is dropped mid-way is
/// de-registered by the same drop (MCP-02).
struct Registration {
    mesh: Arc<Mesh>,
    shared: Arc<PublisherShared>,
    id: u64,
}

impl Drop for Registration {
    fn drop(&mut self) {
        // Registry cleanup only — Drop cannot await an announce, so the
        // node's announcement is reconciled at the next registry change (or
        // dies with the node). `withdraw()` is the immediate path.
        self.shared.remove(self.id);
        self.shared.drop_describe_if_idle();
    }
}

/// Puts a publication's prior contribution back unless the refresh that
/// swapped it commits (MCP-02).
///
/// The explicit failures of a refresh restored the prior contribution before
/// re-announcing it, but a refresh future dropped at one of its awaits (the
/// announce, the catalog swap, a rollback re-announce) ran none of that: the
/// shared map kept the new tool set with no handler serving it, and the
/// next sync by any sibling publication announced it again. Like
/// [`Registration`], the drop reconciles the map only; the announcement
/// follows at the next registry change.
struct ContributionRollback<'a> {
    shared: &'a PublisherShared,
    id: u64,
    /// `Some(prior)` while armed.
    prior: Option<Option<Contribution>>,
}

impl<'a> ContributionRollback<'a> {
    fn armed(shared: &'a PublisherShared, id: u64, prior: Option<Contribution>) -> Self {
        Self {
            shared,
            id,
            prior: Some(prior),
        }
    }

    /// Restore the prior contribution now (an explicit failure, before it
    /// re-announces). Later calls, and the drop, do nothing.
    fn restore(&mut self) {
        if let Some(prior) = self.prior.take() {
            self.shared.restore(self.id, prior);
        }
    }

    /// Keep the new contribution.
    fn commit(mut self) {
        self.prior = None;
    }
}

impl Drop for ContributionRollback<'_> {
    fn drop(&mut self) {
        self.restore();
    }
}

/// A live publication: the announced + served tools of one wrapped MCP
/// server. [`withdraw`](Self::withdraw) to reverse everything immediately;
/// dropping the handle stops the nRPC services and the wrapped process but
/// leaves the announcement to the next registry change (Drop cannot
/// announce).
pub struct PublicationHandle {
    /// This publication's quote authority. FIRST, so it is withdrawn before
    /// the handlers below are released (see [`PublishedOffers`]).
    offers: PublishedOffers,
    /// The connected client. Held so the wrapped process lives as long as
    /// the publication; the handle's `Drop` shuts it down (MCP-03).
    client: Arc<StdioMcpClient>,
    /// `tool_id -> serve handle`. Dropping a handle reverses its `serve_rpc`.
    /// Keyed so [`refresh`](Self::refresh) can reconcile against the new set.
    handles: HashMap<String, ServeHandle>,
    /// Lowering context reused when re-lowering on refresh (the wrapped
    /// server's version + the per-publication credential status /
    /// substitutability).
    ctx: LoweringContext,
    /// Owner scope reused when serving tools that appear on refresh.
    scope: OwnerScope,
    /// Delegation gate reused when serving tools that appear on refresh, so a
    /// promoted/refreshed tool enforces the same delegation policy as the
    /// initial publish.
    delegation: Option<Arc<DelegationGate>>,
    /// Invoke-path policy reused when serving tools that appear on refresh, so
    /// a refreshed tool enforces the same policy as the initial publish.
    policy: Option<Arc<dyn InvokePolicy>>,
    /// Payment admission gate reused likewise — a tool that appears priced
    /// on refresh enforces the same payment policy as the initial publish.
    payment_admission: Option<Arc<dyn crate::serve::payment::PaymentAdmission>>,
    /// The tool ids served, sorted, for diagnostics.
    tools: Vec<String>,
    /// MCP tool names skipped because they have no usable id (an empty name).
    /// Non-charset-safe names are sanitized and bridged, not skipped. Surfaced
    /// so the operator sees what wasn't bridged instead of it failing silently.
    skipped: Vec<String>,
    /// The publisher linkage; its Drop de-registers this publication.
    registration: Registration,
}

impl PublicationHandle {
    /// The tool ids this publication serves.
    pub fn tools(&self) -> &[String] {
        &self.tools
    }

    /// MCP tool names that were skipped because they have no usable id (an
    /// empty name). A non-charset-safe name is sanitized and bridged instead.
    pub fn skipped_tools(&self) -> &[String] {
        &self.skipped
    }

    /// The wrapped client (e.g. to subscribe to `tools/list_changed`).
    ///
    /// A clone of it does not keep the wrapped server running: withdrawing
    /// or dropping the publication shuts the client down (see
    /// [`StdioMcpClient::shutdown`]), and calls through a clone then fail.
    pub fn client(&self) -> &Arc<StdioMcpClient> {
        &self.client
    }

    /// Re-read the wrapped server's tools and reconcile the mesh: announce the
    /// merged set, serve tools that appeared, and withdraw tools that
    /// vanished. Call this on a `tools/list_changed` notification (subscribe
    /// via [`client`](Self::client)`().subscribe_list_changed()`) so bridged
    /// descriptors stay current — "always up-to-date types" holds for bridged
    /// tools too.
    pub async fn refresh(&mut self) -> Result<RefreshDelta, WrapError> {
        let (lowered, skipped) = discover_and_lower(&self.client, &self.ctx).await?;
        let desired: HashSet<String> = lowered
            .iter()
            .map(|lt| lt.descriptor.tool_id.clone())
            .collect();

        let shared = &self.registration.shared;
        let mesh = &self.registration.mesh;
        let id = self.registration.id;
        let _sync = shared.sync.lock().await;

        // Swap this publication's contribution, keeping the prior one so any
        // failure past this point can restore it. Without the rollback, a
        // failed re-announce or a tool-id collision would leave the shared map
        // advertising this publication's new tool set with no live handler —
        // and a sibling publication's later re-announce would keep propagating
        // it. `publish_server` already rolls back the same way.
        let prior = shared.swap(id, Contribution::new(lowered.clone(), self.scope.clone()));
        // MCP-02: armed until the refresh commits. A refresh dropped at one
        // of its awaits puts the prior contribution back, as its explicit
        // failures do; it used to stay swapped, advertising tools with no
        // handler served.
        let mut rollback = ContributionRollback::armed(shared, id, prior);

        // Re-announce the union and refresh the merged describe catalog so
        // demand-side describes see the new schemas/status ("always
        // up-to-date types" for describe too). On failure, put the prior
        // contribution back and re-announce the prior union.
        if let Err(e) = shared.sync_mesh(mesh).await {
            rollback.restore();
            return Err(rollback_result(e, shared.sync_mesh(mesh).await));
        }

        // Serve tools that appeared. On a serve failure (e.g. a tool-id
        // collision with a sibling publication), undo this refresh: drop the
        // handles served in this call (each reverses its `serve_rpc`), restore
        // the prior contribution, and re-announce the prior union — so the mesh
        // never keeps advertising a tool this publication can't handle.
        let mut added = Vec::new();
        for lt in &lowered {
            let tool_id = lt.descriptor.tool_id.clone();
            if !self.handles.contains_key(&tool_id) {
                // Serve under the channel-safe `tool_id`, but invoke the wrapped
                // tool by its original `mcp_name` (they differ for a sanitized
                // name).
                let handler = WrapInvokeHandler::new(
                    Arc::clone(&self.client) as Arc<dyn ToolInvoker>,
                    lt.mcp_name.clone(),
                    self.scope.clone(),
                )
                .with_service(tool_id.clone())
                .with_delegation(self.delegation.clone())
                .with_policy(self.policy.clone())
                .with_payment(
                    lt.descriptor.pricing_terms.is_some(),
                    self.payment_admission.clone(),
                );
                match mesh.serve_rpc(&tool_id, Arc::new(handler)) {
                    Ok(handle) => {
                        self.handles.insert(tool_id.clone(), handle);
                        added.push(tool_id);
                    }
                    Err(e) => {
                        for served in &added {
                            self.handles.remove(served);
                        }
                        rollback.restore();
                        let serve_err = WrapError::Serve {
                            tool: tool_id,
                            reason: e.to_string(),
                        };
                        return Err(rollback_result(serve_err, shared.sync_mesh(mesh).await));
                    }
                }
            }
        }
        // Every desired tool is served: reconcile the quote authority — new
        // and repriced terms published, vanished or now-free tools'
        // withdrawn — BEFORE their handlers go. A refusal undoes this
        // refresh like a serve failure (the offers restore themselves).
        if let Err(e) = self.offers.reconcile(&lowered) {
            for served in &added {
                self.handles.remove(served);
            }
            rollback.restore();
            return Err(rollback_result(e, shared.sync_mesh(mesh).await));
        }
        // Withdraw tools that vanished (dropping the handle reverses serve_rpc).
        let removed: Vec<String> = self
            .handles
            .keys()
            .filter(|id| !desired.contains(*id))
            .cloned()
            .collect();
        for tool_id in &removed {
            self.handles.remove(tool_id);
        }

        rollback.commit();
        self.tools = self.handles.keys().cloned().collect();
        self.tools.sort();
        self.skipped = skipped;
        added.sort();
        Ok(RefreshDelta {
            added,
            removed: {
                let mut r = removed;
                r.sort();
                r
            },
        })
    }

    /// Withdraw this publication immediately: re-announce the remaining
    /// publications' union (empty when this was the last) so peers stop
    /// advertising tools whose handlers are about to drop, withdraw the
    /// describe service if idle, then stop the tool services and the wrapped
    /// process (both drop with `self`). Other publications on the node are
    /// untouched — there is no global withdraw.
    pub async fn withdraw(self) -> Result<(), WrapError> {
        let shared = Arc::clone(&self.registration.shared);
        let mesh = Arc::clone(&self.registration.mesh);
        let _sync = shared.sync.lock().await;
        shared.remove(self.registration.id);
        let result = shared.sync_mesh(&mesh).await;
        shared.drop_describe_if_idle();
        // `self` drops here: the client is shut down (the wrapped process
        // killed, its calls failed), tool handles reverse their serve_rpc,
        // and the Registration drop is a no-op (already de-registered).
        result
    }
}

impl Drop for PublicationHandle {
    /// Stop the wrapped server with the publication (MCP-03). Dropping the
    /// handle's own `Arc` is not enough: every served tool handler holds
    /// one, a call hung inside a handler keeps it, and so does any clone of
    /// [`PublicationHandle::client`]. The child, its pending calls and its
    /// credentials outlived the withdrawal for as long as any of those did.
    fn drop(&mut self) {
        self.client.shutdown();
    }
}

/// A live publication of a node's **own** local tools (via
/// [`ServerPublisher::publish_tools`]). Like [`PublicationHandle`] but backed
/// by a [`ToolInvoker`] instead of a wrapped child process: there is no
/// process to keep alive and no server to re-read, so
/// [`refresh`](Self::refresh) reconciles against an **explicitly supplied**
/// new tool set (the node knows its own tools). [`withdraw`](Self::withdraw)
/// reverses everything immediately; dropping the handle stops the tool
/// services and leaves the announcement to the next registry change (Drop
/// cannot announce).
pub struct LocalPublicationHandle {
    /// This publication's quote authority. FIRST, so it is withdrawn before
    /// the handlers below are released (see [`PublishedOffers`]).
    offers: PublishedOffers,
    /// Backs every served tool. Held so a mesh call can reach the invoker for
    /// this publication's lifetime (each handler also holds its own clone).
    invoker: Arc<dyn ToolInvoker>,
    /// `tool_id -> serve handle`. Dropping a handle reverses its `serve_rpc`.
    /// Keyed so [`refresh`](Self::refresh) can reconcile against the new set.
    handles: HashMap<String, ServeHandle>,
    /// Lowering context reused when re-lowering on refresh (per-publication
    /// version / credential status / substitutability).
    ctx: LoweringContext,
    /// Owner scope reused when serving tools that appear on refresh.
    scope: OwnerScope,
    /// Delegation gate reused when serving tools that appear on refresh, so a
    /// refreshed tool enforces the same delegation policy as the initial
    /// publish.
    delegation: Option<Arc<DelegationGate>>,
    /// Invoke-path policy reused when serving tools that appear on refresh, so
    /// a refreshed tool enforces the same policy as the initial publish.
    policy: Option<Arc<dyn InvokePolicy>>,
    /// Payment-admission gate reused when serving priced tools that appear on
    /// refresh, so a re-announced priced tool stays payment-gated — an
    /// announced price is an enforced price on refresh too, exactly as on the
    /// initial publish and on [`PublicationHandle::refresh`]. Without this a
    /// re-appearing priced tool would be discovered as paid while serving free.
    payment_admission: Option<Arc<dyn crate::serve::payment::PaymentAdmission>>,
    /// The tool ids served, sorted, for diagnostics.
    tools: Vec<String>,
    /// Tool names skipped because they have no usable id (an empty name).
    skipped: Vec<String>,
    /// The publisher linkage; its Drop de-registers this publication.
    registration: Registration,
}

impl LocalPublicationHandle {
    /// The tool ids this publication serves.
    pub fn tools(&self) -> &[String] {
        &self.tools
    }

    /// Tool names skipped because they have no usable id (an empty name).
    pub fn skipped_tools(&self) -> &[String] {
        &self.skipped
    }

    /// Reconcile the mesh against a new local tool set: announce the merged
    /// set, serve tools that appeared, and withdraw tools that vanished. The
    /// node calls this when its own tool inventory changes — the local
    /// analogue of [`PublicationHandle::refresh`] (which re-reads a wrapped
    /// server), with the same rollback discipline: a failed re-announce or a
    /// tool-id collision restores the prior contribution and re-announces it.
    pub async fn refresh(&mut self, tools: &[Tool]) -> Result<RefreshDelta, WrapError> {
        let (lowered, skipped) = lower_local_tools(tools, &self.ctx);
        let desired: HashSet<String> = lowered
            .iter()
            .map(|lt| lt.descriptor.tool_id.clone())
            .collect();

        let shared = &self.registration.shared;
        let mesh = &self.registration.mesh;
        let id = self.registration.id;
        let _sync = shared.sync.lock().await;

        // Swap in the new contribution, keeping the prior one so any failure
        // past this point can restore it (mirrors `PublicationHandle::refresh`).
        let prior = shared.swap(id, Contribution::new(lowered.clone(), self.scope.clone()));
        // MCP-02: armed until the refresh commits. A refresh dropped at one
        // of its awaits puts the prior contribution back, as its explicit
        // failures do; it used to stay swapped, advertising tools with no
        // handler served.
        let mut rollback = ContributionRollback::armed(shared, id, prior);

        if let Err(e) = shared.sync_mesh(mesh).await {
            rollback.restore();
            return Err(rollback_result(e, shared.sync_mesh(mesh).await));
        }

        // Serve tools that appeared. On a serve failure, undo this refresh:
        // drop the handles served in this call, restore the prior contribution,
        // and re-announce the prior union.
        let mut added = Vec::new();
        for lt in &lowered {
            let tool_id = lt.descriptor.tool_id.clone();
            if !self.handles.contains_key(&tool_id) {
                let handler = WrapInvokeHandler::new(
                    Arc::clone(&self.invoker),
                    lt.mcp_name.clone(),
                    self.scope.clone(),
                )
                .with_service(tool_id.clone())
                .with_delegation(self.delegation.clone())
                .with_policy(self.policy.clone())
                // A re-appearing priced tool re-announces its price, so it must
                // re-enforce it — mirror the initial publish and
                // `PublicationHandle::refresh`, never serve an announced price free.
                .with_payment(
                    lt.descriptor.pricing_terms.is_some(),
                    self.payment_admission.clone(),
                );
                match mesh.serve_rpc(&tool_id, Arc::new(handler)) {
                    Ok(handle) => {
                        self.handles.insert(tool_id.clone(), handle);
                        added.push(tool_id);
                    }
                    Err(e) => {
                        for served in &added {
                            self.handles.remove(served);
                        }
                        rollback.restore();
                        let serve_err = WrapError::Serve {
                            tool: tool_id,
                            reason: e.to_string(),
                        };
                        return Err(rollback_result(serve_err, shared.sync_mesh(mesh).await));
                    }
                }
            }
        }
        // Every desired tool is served: reconcile the quote authority — new
        // and repriced terms published, vanished or now-free tools'
        // withdrawn — BEFORE their handlers go. A refusal undoes this
        // refresh like a serve failure (the offers restore themselves).
        if let Err(e) = self.offers.reconcile(&lowered) {
            for served in &added {
                self.handles.remove(served);
            }
            rollback.restore();
            return Err(rollback_result(e, shared.sync_mesh(mesh).await));
        }
        // Withdraw tools that vanished (dropping the handle reverses serve_rpc).
        let removed: Vec<String> = self
            .handles
            .keys()
            .filter(|id| !desired.contains(*id))
            .cloned()
            .collect();
        for tool_id in &removed {
            self.handles.remove(tool_id);
        }

        rollback.commit();
        self.tools = self.handles.keys().cloned().collect();
        self.tools.sort();
        self.skipped = skipped;
        added.sort();
        Ok(RefreshDelta {
            added,
            removed: {
                let mut r = removed;
                r.sort();
                r
            },
        })
    }

    /// Withdraw this publication immediately: re-announce the remaining
    /// publications' union so peers stop advertising this publication's tools,
    /// withdraw the describe service if idle, then stop the tool services
    /// (they drop with `self`). Other publications on the node are untouched.
    pub async fn withdraw(self) -> Result<(), WrapError> {
        let shared = Arc::clone(&self.registration.shared);
        let mesh = Arc::clone(&self.registration.mesh);
        let _sync = shared.sync.lock().await;
        shared.remove(self.registration.id);
        let result = shared.sync_mesh(&mesh).await;
        shared.drop_describe_if_idle();
        result
    }
}

/// Discover the wrapped server's tools and lower them, returning
/// `(lowered, skipped_names)`. Shared by [`ServerPublisher::publish_server`]
/// and [`PublicationHandle::refresh`].
///
/// A name that isn't already a valid nRPC service id is *sanitized* into one by
/// [`lower_tool`] (via `channel_safe_tool_id`) rather than dropped, so a tool
/// with an uppercase / spaced / punctuated name is still bridged. Only a tool
/// with an empty name — which has no usable id — is skipped.
async fn discover_and_lower(
    client: &StdioMcpClient,
    ctx: &LoweringContext,
) -> Result<(Vec<LoweredTool>, Vec<String>), WrapError> {
    let tools = client.list_tools().await?;
    let (usable, empty_named): (Vec<_>, Vec<_>) =
        tools.into_iter().partition(|t| !t.name.trim().is_empty());
    let skipped: Vec<String> = empty_named.into_iter().map(|t| t.name).collect();
    let lowered: Vec<LoweredTool> = usable.iter().map(|t| lower_tool(t, ctx)).collect();
    Ok((lowered, skipped))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::spec::Tool;
    use net_sdk::capabilities::CapabilityFilter;
    use serde_json::json;

    fn tool(name: &str, description: &str) -> Tool {
        Tool {
            name: name.to_string(),
            title: None,
            description: Some(description.to_string()),
            input_schema: json!({ "type": "object" }),
            output_schema: None,
        }
    }

    fn lowered(names: &[(&str, &str)]) -> Vec<LoweredTool> {
        let ctx = LoweringContext {
            server_version: "1.0.0".to_string(),
            credential_status: super::super::CredentialStatus::Unknown,
            substitutability: Substitutability::ProviderLocal,
            pricing: std::collections::BTreeMap::new(),
        };
        names
            .iter()
            .map(|(n, d)| lower_tool(&tool(n, d), &ctx))
            .collect()
    }

    fn shared_with(contributions: Vec<(u64, Vec<LoweredTool>)>) -> PublisherShared {
        let shared = PublisherShared {
            contributions: Mutex::new(BTreeMap::new()),
            next_id: AtomicU64::new(0),
            sync: tokio::sync::Mutex::new(()),
            catalog: shared_catalog(Vec::new()),
            describe: Mutex::new(None),
        };
        for (id, lowered) in contributions {
            shared.insert(
                id,
                Contribution {
                    lowered,
                    scope: OwnerScope::owner_only(id),
                },
            );
        }
        shared
    }

    #[test]
    fn capability_set_carries_a_tag_and_metadata_per_tool() {
        let caps = build_capability_set(&lowered(&[("echo", "echo it"), ("add", "sum")]));

        // Each tool's name is a discoverable tag.
        assert!(CapabilityFilter::new().require_tag("echo").matches(&caps));
        assert!(CapabilityFilter::new().require_tag("add").matches(&caps));

        // Bridge metadata + description ride under tool::<id>::<field>.
        assert_eq!(
            caps.metadata
                .get(&super::super::descriptor::compat_tier_key("echo"))
                .map(String::as_str),
            Some("mcp_bridge"),
        );
        assert_eq!(
            caps.metadata
                .get(&super::super::descriptor::credential_status_key("add"))
                .map(String::as_str),
            Some("unknown"),
        );
        assert_eq!(
            caps.metadata
                .get(&description_metadata_key("echo"))
                .map(String::as_str),
            Some("echo it"),
        );
    }

    #[test]
    fn empty_tool_list_yields_an_empty_capability_set() {
        let caps = build_capability_set(&[]);
        assert!(!CapabilityFilter::new().require_tag("echo").matches(&caps));
        // No tools ⇒ not advertised as a bridge provider either.
        assert!(!CapabilityFilter::new()
            .require_tag(BRIDGE_PROVIDER_TAG)
            .matches(&caps));
    }

    #[test]
    fn a_non_empty_set_advertises_the_bridge_provider_tag() {
        // Demand-side gateways find providers via this tag, then fetch each
        // one's catalog through the describe service.
        let caps = build_capability_set(&lowered(&[("echo", "echo it")]));
        assert!(CapabilityFilter::new()
            .require_tag(BRIDGE_PROVIDER_TAG)
            .matches(&caps));
    }

    #[test]
    fn merged_unions_every_live_publication() {
        // Two publications contribute distinct tools; the merged announcement
        // carries both publications' tags and the catalog has one scoped part
        // per publication — the mechanism behind "multiple publications per
        // process" over whole-node-set announcements.
        let shared = shared_with(vec![
            (0, lowered(&[("echo", "echo it")])),
            (1, lowered(&[("add", "sum")])),
        ]);
        let (caps, parts) = shared.merged().expect("merge");
        assert!(CapabilityFilter::new().require_tag("echo").matches(&caps));
        assert!(CapabilityFilter::new().require_tag("add").matches(&caps));
        assert!(CapabilityFilter::new()
            .require_tag(BRIDGE_PROVIDER_TAG)
            .matches(&caps));
        assert_eq!(parts.len(), 2, "one scoped catalog part per publication");
        assert_eq!(parts[0].catalog.tools[0].tool_id, "echo");
        assert_eq!(parts[1].catalog.tools[0].tool_id, "add");
        // Each part keeps its own publication's scope (distinct origins here).
        assert!(parts[0].scope.allows(Some(0)) && !parts[0].scope.allows(Some(1)));
        assert!(parts[1].scope.allows(Some(1)) && !parts[1].scope.allows(Some(0)));
    }

    #[test]
    fn removing_a_publication_removes_exactly_its_contribution() {
        // Withdraw semantics: after one publication de-registers, the merged
        // state is the other's alone — handle-scoped, no global withdraw.
        let shared = shared_with(vec![
            (0, lowered(&[("echo", "echo it")])),
            (1, lowered(&[("add", "sum")])),
        ]);
        shared.remove(0);
        let (caps, parts) = shared.merged().expect("merge");
        assert!(!CapabilityFilter::new().require_tag("echo").matches(&caps));
        assert!(CapabilityFilter::new().require_tag("add").matches(&caps));
        assert!(
            CapabilityFilter::new()
                .require_tag(BRIDGE_PROVIDER_TAG)
                .matches(&caps),
            "still a bridge provider while one publication lives",
        );
        assert_eq!(parts.len(), 1);

        // Removing the last publication empties the announcement entirely.
        shared.remove(1);
        let (caps, parts) = shared.merged().expect("merge");
        assert!(!CapabilityFilter::new()
            .require_tag(BRIDGE_PROVIDER_TAG)
            .matches(&caps));
        assert!(parts.is_empty());
    }

    #[test]
    fn swap_captures_the_prior_contribution_and_restore_reverts_it() {
        // The refresh() rollback primitive. swap() replaces a contribution and
        // hands back the prior one; restore() puts it back, or removes the
        // entry when there was none. This is what lets a failed refresh (a
        // sync_mesh error or a tool-id collision) revert the shared merged
        // state instead of leaving it advertising a tool set with no handler.
        let shared = shared_with(vec![(0, lowered(&[("echo", "echo it")]))]);

        // Swapping in a new tool set returns the prior contribution and the
        // merged view goes live with the new tools.
        let prior = shared.swap(
            0,
            Contribution::new(lowered(&[("write", "writes")]), OwnerScope::owner_only(0)),
        );
        assert!(prior.is_some(), "swap returns the prior contribution");
        let (caps, _) = shared.merged().expect("merge");
        assert!(CapabilityFilter::new().require_tag("write").matches(&caps));
        assert!(!CapabilityFilter::new().require_tag("echo").matches(&caps));

        // Restoring the prior reverts to the pre-swap tool set exactly.
        shared.restore(0, prior);
        let (caps, parts) = shared.merged().expect("merge");
        assert!(CapabilityFilter::new().require_tag("echo").matches(&caps));
        assert!(!CapabilityFilter::new().require_tag("write").matches(&caps));
        assert_eq!(parts.len(), 1);

        // A publication that had no prior: restore(None) removes it entirely,
        // so a first-time refresh that fails leaves nothing advertised.
        let none_prior = shared.swap(
            9,
            Contribution::new(lowered(&[("temp", "temp")]), OwnerScope::owner_only(9)),
        );
        assert!(none_prior.is_none());
        shared.restore(9, none_prior);
        assert!(shared.contributions.lock().get(&9).is_none());
    }

    #[test]
    fn rollback_result_surfaces_both_failures() {
        // A rollback that succeeds returns the original error unchanged.
        let folded = rollback_result(WrapError::Announce("boom".to_string()), Ok(()));
        assert!(matches!(folded, WrapError::Announce(ref m) if m == "boom"));

        // A rollback that ALSO fails is surfaced as RollbackFailed carrying
        // both, so a left-inconsistent mesh state is never hidden behind a
        // single error.
        let folded = rollback_result(
            WrapError::Announce("original boom".to_string()),
            Err(WrapError::Announce("rollback boom".to_string())),
        );
        match folded {
            WrapError::RollbackFailed { original, rollback } => {
                assert!(original.contains("original boom"), "{original}");
                assert!(rollback.contains("rollback boom"), "{rollback}");
            }
            other => panic!("expected RollbackFailed, got {other}"),
        }

        // The rendered message flags the stale-advertisement risk.
        let msg = WrapError::RollbackFailed {
            original: "x".to_string(),
            rollback: "y".to_string(),
        }
        .to_string();
        assert!(msg.contains("may still advertise stale tools"), "{msg}");
    }

    #[test]
    fn announced_metadata_carries_classification_not_secrets() {
        // Structural token-leak guard (doctrine #100). A wrapped server's
        // credentials go to the child process env (StdioMcpClient::spawn),
        // never into lowering/announce — so the announcement can only ever
        // carry the credential *classification* label, never a token.
        let ctx = LoweringContext {
            server_version: "1.0.0".to_string(),
            credential_status: super::super::CredentialStatus::Credentialed,
            substitutability: Substitutability::ProviderLocal,
            pricing: std::collections::BTreeMap::new(),
        };
        let caps = build_capability_set(&[lower_tool(&tool("secretive", "uses a token"), &ctx)]);
        // The credential_status value is a fixed classification label.
        assert_eq!(
            caps.metadata
                .get(&super::super::descriptor::credential_status_key(
                    "secretive"
                ))
                .map(String::as_str),
            Some("credentialed"),
        );
        // No announced metadata value is anything but the small set of
        // classification labels + the human description — never a secret.
        for value in caps.metadata.values() {
            assert!(
                !value.contains("token") || value == "uses a token",
                "announced metadata must not carry secret-shaped values: {value:?}",
            );
        }
    }

    /// The cancellation witnesses below (MCP-02) need a real mesh: the
    /// publication announces through it.
    async fn local_mesh(psk: u8) -> Arc<Mesh> {
        Arc::new(
            net_sdk::mesh::MeshBuilder::new("127.0.0.1:0", &[psk; 32])
                .expect("mesh builder")
                .build()
                .await
                .expect("build mesh"),
        )
    }

    fn test_impl() -> Implementation {
        Implementation {
            name: "session-test".to_string(),
            version: "0.0.0".to_string(),
        }
    }

    struct Answers;

    #[async_trait::async_trait]
    impl ToolInvoker for Answers {
        async fn call_tool(
            &self,
            _name: &str,
            _arguments: serde_json::Value,
        ) -> Result<crate::spec::CallToolResult, McpError> {
            Ok(crate::spec::CallToolResult::text_ok("ok"))
        }
    }

    fn local_ctx() -> LoweringContext {
        LoweringContext {
            server_version: "1.0.0".to_string(),
            credential_status: super::super::CredentialStatus::None,
            substitutability: Substitutability::ProviderLocal,
            pricing: std::collections::BTreeMap::new(),
        }
    }

    fn contributed_tools(shared: &PublisherShared) -> Vec<Vec<String>> {
        shared
            .contributions
            .lock()
            .values()
            .map(|c| {
                c.lowered
                    .iter()
                    .map(|lt| lt.descriptor.tool_id.clone())
                    .collect()
            })
            .collect()
    }

    /// Poll `op` until `reached` holds, failing if `op` completes first: it
    /// is parked behind the catalog read lock the test holds, after the
    /// change `reached` looks for.
    async fn park<F: std::future::Future + Unpin>(op: &mut F, reached: impl Fn() -> bool) {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while !reached() {
            assert!(
                std::time::Instant::now() < deadline,
                "the operation never reached the catalog swap"
            );
            let polled = tokio::time::timeout(std::time::Duration::from_millis(20), &mut *op).await;
            assert!(
                polled.is_err(),
                "the operation finished past a held catalog"
            );
        }
    }

    /// MCP-02: a publication dropped after it inserted its contribution
    /// (here, parked at the catalog swap, after the announce) leaves nothing
    /// in the merged state. The cleanup owner used to be built only on
    /// success, so the contribution stayed, ownerless, and any sibling's
    /// next sync announced it again.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_cancelled_publication_leaves_no_contribution() {
        let mesh = local_mesh(0x51).await;
        let publisher = ServerPublisher::new(Arc::clone(&mesh));
        let shared = Arc::clone(&publisher.shared);
        let held = shared.catalog.read().await;

        let tools = [tool("echo", "echo it")];
        let mut publish = Box::pin(publisher.publish_tools(
            &tools,
            Arc::new(Answers),
            local_ctx(),
            WrapConfig::owner_only(test_impl(), 7),
        ));
        park(&mut publish, || !shared.contributions.lock().is_empty()).await;
        drop(publish);
        drop(held);

        assert!(
            shared.contributions.lock().is_empty(),
            "the cancelled publication left {:?}",
            contributed_tools(&shared)
        );
        assert!(shared.describe.lock().is_none(), "nor its describe service");
    }

    /// MCP-02: a refresh dropped after it swapped in the new tool set puts
    /// the prior one back. It stayed swapped: the merged state advertised
    /// `write`, which nothing served.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_cancelled_refresh_restores_the_prior_contribution() {
        let mesh = local_mesh(0x52).await;
        let publisher = ServerPublisher::new(Arc::clone(&mesh));
        let shared = Arc::clone(&publisher.shared);
        let mut publication = publisher
            .publish_tools(
                &[tool("echo", "echo it")],
                Arc::new(Answers),
                local_ctx(),
                WrapConfig::owner_only(test_impl(), 7),
            )
            .await
            .expect("publish");
        assert_eq!(contributed_tools(&shared), vec![vec!["echo".to_string()]]);

        let held = shared.catalog.read().await;
        let new_tools = [tool("write", "writes")];
        let mut refresh = Box::pin(publication.refresh(&new_tools));
        park(&mut refresh, || {
            contributed_tools(&shared) == vec![vec!["write".to_string()]]
        })
        .await;
        drop(refresh);
        drop(held);

        assert_eq!(
            contributed_tools(&shared),
            vec![vec!["echo".to_string()]],
            "the cancelled refresh left its tool set in place"
        );
        assert_eq!(publication.tools(), ["echo".to_string()]);
    }

    /// The library refuses it too, whoever calls it, before a server starts.
    #[tokio::test]
    async fn a_public_publication_needs_a_server_without_credentials() {
        let mesh = local_mesh(0x6b).await;
        let publisher = ServerPublisher::new(Arc::clone(&mesh));
        let info = Implementation {
            name: "t".into(),
            version: "1".into(),
        };
        let mut config = WrapConfig::owner_only(info, mesh.origin_hash());
        config.scope = OwnerScope::public(Default::default());
        let started = publisher.publish_server("/no/such/server", &[], &[], config.clone());
        assert!(matches!(started.await, Err(WrapError::Classify(_))));

        let echo = [tool("echo", "says it again")];
        let mut ctx = local_ctx();
        ctx.credential_status = CredentialStatus::Unknown;
        let refused = publisher.publish_tools(&echo, Arc::new(Answers), ctx, config.clone());
        assert!(matches!(refused.await, Err(WrapError::Classify(_))));

        let served = publisher.publish_tools(&echo, Arc::new(Answers), local_ctx(), config);
        let served = served.await.expect("a tool without credentials");
        let info = publisher.shared.catalog.read().await[0].catalog.tools[0].clone();
        assert_eq!(
            (&*info.visibility, &*info.invocation_scope),
            ("public", "anyone")
        );
        served.withdraw().await.unwrap();
    }
}
