//! `net-aggregator-daemon` — long-running process that hosts
//! the Net-mesh substrate's [`AggregatorRegistry`] and one or
//! more aggregator groups loaded from a TOML config file.
//!
//! Slice 8 of `docs/internal/plans/AGGREGATOR_LIFECYCLE_DEFERRED_2026_05_23.md`.
//! Closes the AL-6 "needs daemon process" gap: the substrate
//! primitives (`AggregatorRegistry`, `LifecycleGroup`,
//! `HealthMonitor`, `aggregator.registry` RPC) are already in
//! place; this binary is the operator-facing surface that boots
//! them together.
//!
//! # CLI shape
//!
//! ```text
//! net-aggregator-daemon --config /etc/net/aggregator.toml [--listen ADDR] [--peer ADDR]…
//! ```
//!
//! # Config shape
//!
//! See the crate's internal `Config` / `GroupConfig` types
//! (`src/lib.rs`) for the full schema. Minimum
//! example:
//!
//! ```toml
//! listen = "0.0.0.0:7400"
//! psk_hex = "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff"
//!
//! [[group]]
//! name = "primary"
//! fold_kinds = [0x0001]
//! replica_count = 3
//! summary_interval_ms = 1000
//! ```
//!
//! A daemon serves **one source subnet**, `global` unless `subnet` says
//! otherwise. Channel visibility is enforced against the node's own
//! subnet, so every group and template on a daemon summarizes that
//! subnet, and at most one group runs per fold kind. A non-global subnet
//! needs `[[subnet_rule]]` blocks, which classify peers into subnets from
//! their signed capability tags. Rules apply in declaration order, and a
//! later rule wins on a shared level:
//!
//! ```toml
//! subnet = "3.7"
//! summary_visibility = "parent-visible"   # or "subnet-local", "global"
//!
//! [[subnet_rule]]
//! tag_prefix = "region:"
//! level = 0
//! values = { "eu" = 3 }
//!
//! [[subnet_rule]]
//! tag_prefix = "rack:"
//! level = 1
//! values = { "r7" = 7 }
//! ```
//!
//! # Lifecycle
//!
//! 1. Parse CLI + config.
//! 2. Boot `MeshNode`, install `AggregatorRegistry`, expose
//!    `aggregator.registry` RPC via `install_registry_service`.
//! 3. For each `[[group]]` section, spawn a `LifecycleGroup`
//!    and register it under the operator-chosen name.
//! 4. Block on SIGINT (Ctrl-C). On signal: drain the registry
//!    (stop every group, await teardown) then exit.

mod scope;
mod subnet_policy;

pub use subnet_policy::SubnetRuleError;

use net::adapter::net::channel::ChannelConfigRegistry;

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use clap::Parser;
use serde::Deserialize;

use net::adapter::net::behavior::aggregator::{
    install_fold_query_services, snapshot_group, summary_channel_config, AggregatorConfig,
    AggregatorDaemon, AggregatorRegistry, FoldQueryAccess, RegistryAdminPolicy, RegistryRpcError,
    SpawnFn,
};
use net::adapter::net::behavior::fold::capability::CapabilityFold;
use net::adapter::net::behavior::fold::reservation::ReservationFold;
use net::adapter::net::behavior::fold::FoldKind;
use net::adapter::net::behavior::lifecycle::LifecycleGroup;
use net::adapter::net::identity::EntityKeypair;
use net::adapter::net::{MeshNode, MeshNodeConfig, SubnetId};

/// Argv shape. Exposed publicly so the binary entry point in
/// `main.rs` can call `Cli::parse()` against it.
#[derive(Parser, Debug)]
#[command(
    name = "net-aggregator-daemon",
    version,
    about = "Long-running net-mesh aggregator host. Boots a MeshNode, installs an AggregatorRegistry, and spawns aggregator groups from a TOML config."
)]
pub struct Cli {
    /// Path to the TOML config file.
    #[arg(long, short, env = "NET_AGGREGATOR_CONFIG")]
    pub config: PathBuf,
    /// Override the config's `listen` address (e.g.
    /// `0.0.0.0:7400`). Useful when one config file is shared
    /// across nodes that need distinct ports.
    #[arg(long)]
    pub listen: Option<String>,
    /// Print a single JSON line to stdout with the bound
    /// `(node_id, bound_addr, public_key_hex)` triple *before*
    /// entering the signal-wait loop. Binding integration
    /// tests (Node / Python / Go) parse this line to drive
    /// their handshake against the daemon without grepping
    /// tracing output. Has no effect on the daemon's behavior
    /// otherwise.
    #[arg(long, default_value_t = false)]
    pub print_bootstrap: bool,
    /// Increase log verbosity. `-v` = info (default), `-vv` =
    /// debug, `-vvv` = trace.
    #[arg(long, short, action = clap::ArgAction::Count)]
    pub verbose: u8,
    /// Read the config even when it is group/world-accessible or
    /// owned by another user.
    ///
    /// The config holds `psk_hex`, the mesh-membership root secret, so
    /// the daemon refuses such a file by default: another local user
    /// who can read it can join the mesh. Use this only where the
    /// deployment genuinely cannot satisfy owner-only permissions, and
    /// understand that it means the PSK is exposed.
    #[arg(long, default_value_t = false)]
    pub insecure_permissions: bool,
}

/// Top-level TOML config shape.
#[derive(Deserialize, Debug, Clone)]
struct Config {
    /// UDP listen address (e.g. `"0.0.0.0:7400"` or
    /// `"127.0.0.1:0"` for ephemeral-port tests).
    listen: String,
    /// 64-char hex pre-shared key (32 bytes) the rest of the
    /// mesh uses for handshake encryption.
    psk_hex: String,
    /// Aggregator groups to spawn at startup. Order is preserved
    /// — registry duplicates fail-fast, so operators see
    /// duplicate-name errors immediately on startup rather than
    /// at first RPC.
    #[serde(default, rename = "group")]
    groups: Vec<GroupConfig>,
    /// Aggregator templates — referenced by name via the
    /// `aggregator.registry` `Spawn` RPC. Operators preregister
    /// the legal shapes here; remote callers can only deploy
    /// groups matching a configured template, keeping the trust
    /// boundary at the operator's config file.
    #[serde(default, rename = "template")]
    templates: Vec<TemplateConfig>,
    /// Node ids allowed to drive the `aggregator.registry` RPC —
    /// `List`, `Spawn`, `Scale`, `Unregister`.
    ///
    /// Empty (the default) refuses every remote request. The
    /// template list above bounds *what* can be deployed; this
    /// bounds *who* can deploy it, and before it existed the answer
    /// was "anyone holding the PSK". That matters when the PSK admits
    /// nodes that are not aggregation operators: such a peer could
    /// stop summary groups, resize them, spawn more from configured
    /// templates until the host ran out of resources, and read group
    /// status. It could never forge the signed source announcements
    /// the summaries are computed from.
    ///
    /// Accepts decimal or `0x`-prefixed hex, matching the CLI's
    /// `--node-id`.
    ///
    /// ```toml
    /// operators = ["0x1a2b3c4d5e6f7788"]
    /// ```
    ///
    /// Set `operators_any_admitted_peer = true` instead if mesh
    /// membership *is* operator membership in this deployment — a
    /// real model, but one worth stating out loud.
    #[serde(default)]
    operators: Vec<String>,
    /// Accept registry administration from any admitted mesh peer.
    /// The pre-0.35 behaviour; mutually exclusive with a non-empty
    /// `operators` list.
    #[serde(default)]
    operators_any_admitted_peer: bool,
    /// Maximum groups this daemon will host, counting those spawned
    /// from `[[group]]` at startup and those deployed later over RPC.
    ///
    /// `Spawn` takes a caller-chosen `group_name`, so distinct names
    /// never collide and nothing else bounds how many groups a caller
    /// can create. Combined with `max_replica_count` below, this caps
    /// the resources one caller can commit. Defaults to
    /// [`DEFAULT_MAX_GROUPS`].
    #[serde(default = "default_max_groups")]
    max_groups: usize,
    /// Maximum replicas in any one group, for both `Spawn` and
    /// `Scale`.
    ///
    /// `replica_count` is a `u8` validated only as non-zero, so a
    /// single request could ask for 255 replicas. Defaults to
    /// [`DEFAULT_MAX_REPLICA_COUNT`]; raise it deliberately if a
    /// deployment genuinely needs wider groups.
    #[serde(default = "default_max_replica_count")]
    max_replica_count: u8,
    /// Subnet policy: `[[subnet_rule]]` blocks, applied in declaration
    /// order (a later rule wins on a shared level). Empty, the default,
    /// installs no policy, so the mesh records no peer subnets. See
    /// `subnet_policy.rs`.
    #[serde(default, rename = "subnet_rule")]
    subnet_rules: Vec<subnet_policy::SubnetRuleConfig>,
    /// The one source subnet this daemon serves, in dotted form
    /// (`"3.7"`) or `"global"`. Absent means `global`.
    ///
    /// Boot refuses rules that can never classify a peer into the part of
    /// this subnet `summary_visibility` admits, and rules on a global
    /// daemon unless `summary_visibility = "global"` (see `scope.rs`).
    ///
    /// It becomes the daemon node's own subnet, and channel visibility
    /// is enforced against a node's own subnet. So one daemon can give
    /// its summaries only one publication boundary, and every group and
    /// template on it must summarize this subnet. Run other subnets on
    /// other daemons. A non-global subnet needs `[[subnet_rule]]`s,
    /// without which no peer can be classified into it.
    #[serde(default)]
    subnet: Option<String>,
    /// Visibility of this daemon's summary channels: `"subnet-local"`,
    /// `"parent-visible"` (the default) or `"global"`.
    #[serde(default)]
    summary_visibility: Option<String>,
}

/// Default ceiling on hosted groups. Generous for the intended
/// workload — a handful of fold summaries per daemon — while keeping
/// an unattended daemon from being talked into unbounded growth.
pub const DEFAULT_MAX_GROUPS: usize = 64;

/// Default ceiling on replicas per group. Summary reducers are
/// replicated for availability, not throughput, so single digits is
/// the normal range; the wire type allows 255.
pub const DEFAULT_MAX_REPLICA_COUNT: u8 = 16;

fn default_max_groups() -> usize {
    DEFAULT_MAX_GROUPS
}

fn default_max_replica_count() -> u8 {
    DEFAULT_MAX_REPLICA_COUNT
}

/// Per-group config section spawned at startup. Carries the
/// operator-chosen group name + the aggregator's per-replica
/// config.
#[derive(Deserialize, Debug, Clone)]
struct GroupConfig {
    /// Operator-chosen name (the registry key). Must be unique
    /// within the daemon process.
    name: String,
    /// Dotted-notation `SubnetId` (e.g. `"3.7"`) — the subnet this
    /// aggregator summarizes detail from. Optional: absent means the
    /// daemon's `subnet`, and if set it must equal it.
    #[serde(default)]
    source_subnet: String,
    /// `FoldKind::KIND_ID`s to aggregate. Accepts decimal or
    /// `0x`-prefixed hex via [`u16`] deserialization.
    fold_kinds: Vec<u16>,
    /// Number of replicas. `1..=255`.
    replica_count: u8,
    /// Summary interval in milliseconds. `>= 10`.
    summary_interval_ms: u64,
    /// Optional 64-char hex group seed. When absent, derived
    /// deterministically from the group name.
    group_seed: Option<String>,
}

/// Per-template config section. Lookup key for `Spawn` RPC.
/// Same per-replica shape as `[[group]]` but the operator
/// supplies `group_name` + `replica_count` at spawn time
/// rather than in the file.
#[derive(Deserialize, Debug, Clone)]
struct TemplateConfig {
    /// Template name — the `Spawn` RPC's `template_name`
    /// resolves against this. Must be unique within the daemon's
    /// template registry.
    name: String,
    /// Dotted-notation `SubnetId` for the spawned group. Optional:
    /// absent means the daemon's `subnet`, and if set it must equal it.
    #[serde(default)]
    source_subnet: String,
    /// `FoldKind::KIND_ID`s the template aggregates.
    fold_kinds: Vec<u16>,
    /// Summary interval in milliseconds. `>= 10`.
    summary_interval_ms: u64,
}

/// Resolve the config's operator settings into a
/// [`RegistryAdminPolicy`].
///
/// Refuses a config that sets both `operators` and
/// `operators_any_admitted_peer`: picking one silently would leave the
/// operator believing the other applied, and in one direction that is
/// a wide-open registry they thought they had locked down.
fn resolve_admin_policy(config: &Config) -> Result<RegistryAdminPolicy, DaemonError> {
    if config.operators_any_admitted_peer {
        if !config.operators.is_empty() {
            return Err(DaemonError::OperatorPolicyAmbiguous);
        }
        return Ok(RegistryAdminPolicy::AnyAdmittedPeer);
    }
    let mut ids = Vec::with_capacity(config.operators.len());
    for (index, raw) in config.operators.iter().enumerate() {
        let trimmed = raw.trim();
        let parsed = match trimmed
            .strip_prefix("0x")
            .or_else(|| trimmed.strip_prefix("0X"))
        {
            Some(hex) => u64::from_str_radix(hex, 16),
            None => trimmed.parse::<u64>(),
        };
        ids.push(parsed.map_err(|e| DaemonError::OperatorIdInvalid {
            index,
            raw: raw.clone(),
            error: e.to_string(),
        })?);
    }
    Ok(RegistryAdminPolicy::operators(ids))
}

/// Daemon startup errors. Cover config parsing, MeshNode boot,
/// and group registration in one typed surface so the binary's
/// `main` exit code maps cleanly.
#[derive(Debug, thiserror::Error)]
pub enum DaemonError {
    #[error("read config {path:?}: {error}")]
    ConfigRead {
        path: PathBuf,
        error: std::io::Error,
    },
    /// The config file was refused before being read: it is not a
    /// regular file, is owned by another user, or is group/world
    /// accessible. It holds the mesh PSK. Pass
    /// `--insecure-permissions` to override.
    #[error("{0}")]
    ConfigPermissions(net::adapter::net::secret_file::SecretFileError),
    /// The config file is not valid TOML.
    ///
    /// SEC-06 / LINUX-03: deliberately carries no `toml::de::Error`.
    /// That type's `Display` embeds the offending source line, and
    /// this config holds `psk_hex` — the mesh-membership root secret.
    /// `main` logs this error, so a malformed PSK line would land in
    /// journald or a container log stream, read by a far wider set of
    /// people than the config file itself.
    ///
    /// The path is retained; the parser's line/column is the cost.
    #[error("config {path:?} is not valid TOML (kind: parse_error)")]
    ConfigParse { path: PathBuf },
    #[error("psk_hex must decode to 32 bytes: {0}")]
    PskInvalid(String),
    #[error("operators[{index}]: {raw:?} is not a node id ({error})")]
    OperatorIdInvalid {
        index: usize,
        raw: String,
        error: String,
    },
    #[error(
        "config sets both `operators` and `operators_any_admitted_peer = true`; \
         these contradict — remove one"
    )]
    OperatorPolicyAmbiguous,
    #[error("listen address {addr:?} is not a valid SocketAddr: {error}")]
    ListenAddrInvalid {
        addr: String,
        error: std::net::AddrParseError,
    },
    #[error("subnet identifier {raw:?}: {error}")]
    SubnetInvalid { raw: String, error: String },
    /// A `[[subnet_rule]]` block was refused.
    #[error("{0}")]
    SubnetRule(SubnetRuleError),
    /// The daemon serves a non-global subnet but has no rules to
    /// classify peers into it.
    #[error(
        "subnet = {subnet:?} is not global, so the daemon needs [[subnet_rule]] \
         blocks to classify peers into it; without them every peer is GLOBAL \
         and nothing is in this subnet. Add rules, or set subnet = \"global\""
    )]
    MissingSubnetPolicy { subnet: String },
    /// A global daemon has `[[subnet_rule]]`s but non-global summaries. A
    /// global publisher's subnet-local or parent-visible summaries reach
    /// only peers with no subnet, so every peer the rules classify would
    /// get none.
    #[error(
        "this daemon is global (no `subnet`) and its [[subnet_rule]] blocks classify \
         peers into subnets, but summary_visibility = \"{visibility}\" delivers a \
         global daemon's summaries only to peers with no subnet: every peer the rules \
         classify would receive no summaries and be refused by fold.query. Set \
         summary_visibility = \"global\", set `subnet` to the subnet this daemon \
         serves, or remove the rules"
    )]
    GlobalDaemonWithSubnetRules { visibility: &'static str },
    /// No `[[subnet_rule]]` can classify a peer into the part of the
    /// daemon's subnet its summary visibility admits, so summaries and
    /// queries would reach no classified peer.
    #[error(
        "subnet = {subnet:?}, but no [[subnet_rule]] writes {value} at level {level}, \
         so no peer can be classified into this subnet's part that \
         summary_visibility = \"{visibility}\" admits: summaries would reach no \
         classified peer and fold.query would refuse them all. Add a rule that maps a \
         tag to {value} at level {level}, or set summary_visibility = \"global\""
    )]
    SubnetUnreachable {
        subnet: String,
        level: u8,
        value: u8,
        visibility: &'static str,
    },
    /// A group or template names a source subnet other than the
    /// daemon's.
    #[error(
        "{what} {name:?} has source_subnet {source_subnet:?}, but this daemon \
         serves subnet {daemon_subnet:?}. One daemon serves one source subnet: \
         set `subnet = {source_subnet:?}` at the top of the config, or run this \
         {what} on a daemon for that subnet"
    )]
    SourceSubnetMismatch {
        what: &'static str,
        name: String,
        source_subnet: String,
        daemon_subnet: String,
    },
    /// Two `[[group]]`s aggregate the same fold kind. On one subnet
    /// they would read the same fold and publish the same stream.
    #[error(
        "groups {first:?} and {second:?} both aggregate fold kind {kind:#06x}; \
         a daemon runs at most one group per fold kind"
    )]
    FoldKindOccupied {
        kind: u16,
        first: String,
        second: String,
    },
    #[error(
        "summary_visibility {raw:?}: expected \"subnet-local\", \"parent-visible\" \
         or \"global\"{hint}"
    )]
    SummaryVisibilityInvalid { raw: String, hint: &'static str },
    #[error("group seed for {name:?} must be 64 hex chars: {error}")]
    GroupSeedInvalid { name: String, error: String },
    #[error("mesh: {0}")]
    Mesh(String),
    #[error("aggregator config for {name:?}: {error}")]
    AggregatorConfig { name: String, error: String },
    #[error("registry: {0}")]
    Registry(String),
    #[error("serve: {0}")]
    Serve(String),
}

/// Configure the tracing subscriber for the daemon's stderr
/// output. `verbose == 0` → info, `1` → debug, `2+` → trace.
/// `RUST_LOG` env var overrides this if set.
pub fn init_tracing(verbose: u8) {
    use tracing_subscriber::EnvFilter;
    let level = match verbose {
        0 => "info",
        1 => "debug",
        _ => "trace",
    };
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new(level));
    let _ = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .try_init();
}

/// Boot from `cli`, install signal handlers, run until SIGINT
/// (or SIGTERM on Unix), then drain the registry and exit.
/// This is the binary's `main` body.
pub async fn run(cli: Cli) -> Result<(), DaemonError> {
    let print_bootstrap = cli.print_bootstrap;
    let booted = boot(cli).await?;
    let registry = booted.registry.clone();
    // `boot()` deliberately doesn't `start()` the mesh —
    // integration tests need a window between boot and start
    // to perform handshakes. The production path starts
    // immediately.
    booted.mesh.start();
    if print_bootstrap {
        print_bootstrap_line(&booted);
    }
    // Hold `booted` until shutdown so the ServeHandle's Drop
    // fires after we've stopped the groups.
    wait_for_shutdown().await;
    tracing::info!("shutdown signal received; draining registry");
    drain_registry(&registry).await;
    drop(booted);
    tracing::info!("aggregator daemon stopped cleanly");
    Ok(())
}

/// Print a single-line JSON object describing the daemon's
/// bootstrap state to stdout. Format is locked across SDK
/// bindings — see `SDK_AGGREGATOR_SUBNET_PLAN.md` Stage 6:
///
/// ```text
/// {"node_id":12345,"bound_addr":"127.0.0.1:54321","public_key_hex":"<64 hex>"}
/// ```
///
/// `node_id` is a JSON number; `bound_addr` is a JSON string
/// (always IP:port — no special escaping); `public_key_hex` is
/// 64 lowercase hex chars (no escaping). One line, terminated
/// by `\n`, flushed.
fn print_bootstrap_line(booted: &BootedDaemon) {
    let line = serde_json::json!({
        "node_id": booted.mesh.node_id(),
        "bound_addr": booted.bound_addr.to_string(),
        "public_key_hex": hex::encode(booted.public_key),
    });
    println!("{line}");
    // Force a flush so subprocess test fixtures see the line
    // before the daemon enters wait_for_shutdown (where stdout
    // is otherwise quiet for the program's lifetime).
    use std::io::Write as _;
    let _ = std::io::stdout().flush();
}

/// Boot the MeshNode + registry + groups described by `cli`,
/// returning the live handles. Used by both `run()` (production
/// path: hold until shutdown signal) and integration tests
/// (assert against the booted state in-process).
pub struct BootedDaemon {
    pub mesh: Arc<MeshNode>,
    pub registry: Arc<AggregatorRegistry>,
    /// Held to keep the registry RPC service registration alive.
    /// Dropping un-installs the service.
    pub _serve: net::adapter::net::mesh_rpc::ServeHandle,
    /// Held to keep `fold.query` (v1) and `fold.query.v2` served.
    /// Dropping un-serves them.
    pub _fold_query: (
        net::adapter::net::mesh_rpc::ServeHandle,
        net::adapter::net::mesh_rpc::ServeHandle,
    ),
    /// Listen address the mesh bound to (post-`MeshNode::new`
    /// resolution — ephemeral `:0` ports surface as the
    /// concrete bound port here).
    pub bound_addr: std::net::SocketAddr,
    /// Public key the listening node accepts handshakes against.
    /// Test fixtures pass this to `MeshNode::connect`.
    pub public_key: [u8; 32],
    /// Fingerprint of the configured `[[subnet_rule]]` list, in
    /// declaration order, or `None` when no rules are configured (and so
    /// no policy is installed). Two daemons with equal fingerprints
    /// classify every tag set the same way.
    pub subnet_policy_fingerprint: Option<[u8; 32]>,
}

/// Boot the registry + groups without entering the
/// signal-wait loop. Returns the live handles for tests +
/// embedders that need to drive their own shutdown.
pub async fn boot(cli: Cli) -> Result<BootedDaemon, DaemonError> {
    // Parse config.
    //
    // SEC-05 / LINUX-02: the permission check is the *opener*, not an
    // advisory pass afterwards. This file holds `psk_hex` — the
    // mesh-membership root secret — so a mode that lets another local
    // user read it is not a warning-level event: that user can join
    // the mesh, and from there reach every service admission gates on
    // membership alone. The daemon used to warn and boot anyway.
    //
    // Validating the opened descriptor rather than the path also
    // closes the swap-between-check-and-read window the previous
    // `metadata(path)` + `read_to_string(path)` pair left open.
    let config_path = cli.config.clone();
    let insecure = cli.insecure_permissions;
    let raw = tokio::task::spawn_blocking(move || {
        net::adapter::net::secret_file::read_secret_file_to_string(&config_path, insecure)
    })
    .await
    .map_err(|e| DaemonError::ConfigRead {
        path: cli.config.clone(),
        error: std::io::Error::other(e),
    })?
    .map_err(DaemonError::ConfigPermissions)?;

    let mut config: Config = toml::from_str(&raw).map_err(|_| DaemonError::ConfigParse {
        path: cli.config.clone(),
    })?;

    // CLI listen override.
    let listen = cli.listen.unwrap_or(config.listen.clone());
    let listen_addr: std::net::SocketAddr =
        listen.parse().map_err(|e| DaemonError::ListenAddrInvalid {
            addr: listen.clone(),
            error: e,
        })?;
    let psk = decode_psk(&config.psk_hex)?;
    let admin_policy = resolve_admin_policy(&config)?;
    let subnet_policy =
        subnet_policy::build_policy(&config.subnet_rules).map_err(DaemonError::SubnetRule)?;
    let subnet_policy_fingerprint = subnet_policy
        .as_ref()
        .map(|_| subnet_policy::policy_fingerprint(&config.subnet_rules));
    // One source subnet per daemon (D0). Also normalizes every group's
    // and template's `source_subnet` to it.
    let scope = scope::resolve(&mut config)?;
    check_unique_template_names(&config.templates)?;

    // Boot the MeshNode, install the registry, expose the RPC
    // service. Order matters: `set_aggregator_registry` and
    // `set_channel_configs` require `&mut MeshNode`, so install
    // before wrapping in Arc. The node's own subnet is the daemon's
    // source subnet, because channel visibility is enforced against
    // it. The subnet policy rides the node config: the mesh reads it
    // when it classifies a direct peer's announcement.
    let mut mesh_config = MeshNodeConfig::new(listen_addr, psk).with_subnet(scope.subnet);
    if let Some(policy) = subnet_policy {
        mesh_config = mesh_config.with_subnet_policy(Arc::new(policy));
    }
    let mut mesh_node = MeshNode::new(EntityKeypair::generate(), mesh_config)
        .await
        .map_err(|e| DaemonError::Mesh(format!("{e:?}")))?;
    let registry = Arc::new(AggregatorRegistry::new());
    mesh_node.set_aggregator_registry(registry.clone());
    // The channel registry is the ACL summary visibility is enforced
    // by. Installed before any service is served: `serve_rpc` adds its
    // own RPC channels to it, and with a registry present a Subscribe
    // to a channel it does not list is refused.
    let channels = Arc::new(ChannelConfigRegistry::new());
    register_summary_channels(&config, scope, &channels)?;
    mesh_node.set_channel_configs(channels);
    let mesh = Arc::new(mesh_node);

    // Build the SpawnFn + ScaleFn from the operator's template
    // registry, then install the registry service with both
    // handlers. Templates and the mesh handle are captured by
    // each closure for the daemon's lifetime.
    let limits = SpawnLimits {
        max_groups: config.max_groups,
        max_replica_count: config.max_replica_count,
    };
    let spawner = make_spawner(
        config.templates.clone(),
        registry.clone(),
        mesh.clone(),
        limits,
        scope,
    );
    let scaler = make_scaler(
        config.templates.clone(),
        registry.clone(),
        mesh.clone(),
        limits,
        scope,
    );
    // Queries see what the summary channels would deliver, and
    // operators see everything (D0).
    let query_access = FoldQueryAccess {
        visibility: scope.summary_visibility,
        operators: admin_policy.clone(),
    };
    let serve = registry
        .install_registry_service_with_handlers(&mesh, spawner, scaler, admin_policy)
        .map_err(|e| DaemonError::Serve(format!("{e:?}")))?;
    // `fold.query` (v1, frozen shape) and `fold.query.v2`, both
    // answered from every group in the registry.
    let fold_query = install_fold_query_services(&mesh, registry.clone(), query_access)
        .map_err(|e| DaemonError::Serve(format!("{e:?}")))?;

    let bound_addr = mesh.local_addr();
    let public_key = *mesh.public_key();

    tracing::info!(
        listen = %bound_addr,
        node_id = mesh.node_id(),
        groups = config.groups.len(),
        templates = config.templates.len(),
        subnet = %scope.subnet,
        summary_visibility = ?scope.summary_visibility,
        subnet_rules = config.subnet_rules.len(),
        subnet_policy_fingerprint = subnet_policy_fingerprint
            .as_ref()
            .map(subnet_policy::fingerprint_hex)
            .unwrap_or_else(|| "none".to_string()),
        "aggregator daemon booted",
    );

    // Validate templates eagerly — including a dry
    // `AggregatorDaemon::new` against the resolved config — so
    // operator typos surface at boot time, not on the first
    // Spawn RPC. This is what makes the
    // `expect("aggregator config validated")` chains in the
    // per-replica factory closures actually safe: anything
    // `AggregatorDaemon::new` would reject we've already
    // rejected at boot.
    for tpl in &config.templates {
        validate_template(tpl, &mesh)?;
    }

    // Spawn every configured group in parallel — `spawn_group`
    // already parallelizes its replicas via `join_all` (see
    // `LifecycleGroup::spawn`), but groups themselves were
    // sequential. Boot of N groups of M replicas now takes
    // ~max(per-replica start latency) instead of N × max.
    spawn_static_groups(&registry, &mesh, &config.groups, scope).await?;

    // NOTE: the mesh's receive loop is NOT started here.
    // Callers (`run()`, integration tests) call
    // `booted.mesh.start()` themselves — tests want a window
    // between boot + start to perform peer handshakes.

    Ok(BootedDaemon {
        mesh,
        registry,
        _serve: serve,
        _fold_query: fold_query,
        bound_addr,
        public_key,
        subnet_policy_fingerprint,
    })
}

/// Internal: resolved + validated per-replica spec. The two
/// caller paths — static `[[group]]` spawn at boot and the
/// `Spawn` RPC's template-based dynamic deployment — funnel
/// through this shape so [`spawn_and_register`] runs the same
/// LifecycleGroup::spawn + register_with_monitor flow for
/// both.
#[derive(Debug, Clone)]
struct AggregatorSpec {
    name: String,
    source_subnet: SubnetId,
    fold_kinds: Vec<u16>,
    replica_count: u8,
    summary_interval_ms: u64,
    group_seed: [u8; 32],
    summary_visibility: net::adapter::net::Visibility,
}

impl AggregatorSpec {
    /// Resolve a static `[[group]]` config into a spec, doing
    /// the field-wise validation (replica_count, interval floor,
    /// fold_kinds). The source subnet is the daemon's: `scope::resolve`
    /// already refused any group that names another.
    fn from_group(group_cfg: &GroupConfig, scope: scope::Scope) -> Result<Self, DaemonError> {
        if group_cfg.replica_count == 0 {
            return Err(DaemonError::AggregatorConfig {
                name: group_cfg.name.clone(),
                error: "replica_count must be > 0".into(),
            });
        }
        if group_cfg.summary_interval_ms < 10 {
            return Err(DaemonError::AggregatorConfig {
                name: group_cfg.name.clone(),
                error: "summary_interval_ms must be >= 10".into(),
            });
        }
        // BUG_AUDIT_2026_11_14 AGDA-02: an empty list passed here and
        // reached the per-replica factory, whose
        // `AggregatorDaemon::new(..).expect(..)` panicked on
        // `NoFoldKinds` instead of boot returning this typed error.
        // Templates get the same refusal from their dry construction.
        if group_cfg.fold_kinds.is_empty() {
            return Err(DaemonError::AggregatorConfig {
                name: group_cfg.name.clone(),
                error: "fold_kinds must not be empty".into(),
            });
        }
        for kind in &group_cfg.fold_kinds {
            check_known_fold_kind(*kind, &group_cfg.name)?;
        }
        check_no_duplicate_fold_kinds(&group_cfg.fold_kinds, &group_cfg.name)?;
        let group_seed = match &group_cfg.group_seed {
            Some(s) => decode_seed(s).map_err(|e| DaemonError::GroupSeedInvalid {
                name: group_cfg.name.clone(),
                error: e,
            })?,
            None => derive_seed_from_name(&group_cfg.name),
        };
        Ok(Self {
            name: group_cfg.name.clone(),
            source_subnet: scope.subnet,
            fold_kinds: group_cfg.fold_kinds.clone(),
            replica_count: group_cfg.replica_count,
            summary_interval_ms: group_cfg.summary_interval_ms,
            group_seed,
            summary_visibility: scope.summary_visibility,
        })
    }

    /// Build a spec from a `Spawn` RPC request + the matching
    /// template. Returns RegistryRpcError shapes since the
    /// caller is the spawner closure surfaced over the wire. The
    /// source subnet is the daemon's (templates naming another were
    /// refused at boot).
    fn from_template(
        template: &TemplateConfig,
        group_name: String,
        replica_count: u8,
        scope: scope::Scope,
    ) -> Result<Self, RegistryRpcError> {
        if replica_count == 0 {
            return Err(RegistryRpcError::SpawnRejected(
                "replica_count must be > 0".into(),
            ));
        }
        Ok(Self {
            group_seed: derive_seed_from_name(&group_name),
            name: group_name,
            source_subnet: scope.subnet,
            fold_kinds: template.fold_kinds.clone(),
            replica_count,
            summary_interval_ms: template.summary_interval_ms,
            summary_visibility: scope.summary_visibility,
        })
    }

    /// Build the `AggregatorConfig` used per-replica.
    fn aggregator_config(&self) -> AggregatorConfig {
        let mut cfg = AggregatorConfig::new(self.source_subnet)
            .with_visibility(self.summary_visibility)
            .with_interval(Duration::from_millis(self.summary_interval_ms));
        for kind in &self.fold_kinds {
            cfg = cfg.with_fold_kind(*kind);
        }
        cfg
    }
}

/// Single fold-kind check used by both `validate_template` and
/// `AggregatorSpec::from_group`. Returns a typed
/// `DaemonError::AggregatorConfig` so the error path is
/// identical at the source.
fn check_known_fold_kind(kind: u16, name: &str) -> Result<(), DaemonError> {
    match kind {
        k if k == CapabilityFold::KIND_ID => Ok(()),
        k if k == ReservationFold::KIND_ID => Ok(()),
        other => Err(DaemonError::AggregatorConfig {
            name: name.to_string(),
            error: format!(
                "unknown fold_kind 0x{other:04x}; built-in summarizers cover {:#06x} (capability) and {:#06x} (reservation)",
                CapabilityFold::KIND_ID,
                ReservationFold::KIND_ID,
            ),
        }),
    }
}

/// Refuse two `[[template]]` blocks with one name.
///
/// BUG_AUDIT_2026_11_14 AGDA-04: the config contract requires unique
/// names, but each template was validated on its own and the index
/// (`build_template_index`) silently kept the last of a duplicate pair,
/// so the first definition was unreachable by Spawn and Scale with no
/// diagnostic.
fn check_unique_template_names(templates: &[TemplateConfig]) -> Result<(), DaemonError> {
    for (i, tpl) in templates.iter().enumerate() {
        if templates[..i].iter().any(|t| t.name == tpl.name) {
            return Err(DaemonError::AggregatorConfig {
                name: tpl.name.clone(),
                error: "two [[template]] blocks share this name; template names must be unique"
                    .into(),
            });
        }
    }
    Ok(())
}

/// Refuse a fold-kind list that names a kind twice.
///
/// BUG_AUDIT_2026_11_14 AGDA-03: duplicates were accepted, the daemon
/// config deduplicated them (`AggregatorConfig::with_fold_kind`), and
/// Scale compared that deduplicated live list with the template's raw
/// one, so scaling a group spawned from `fold_kinds = [1, 1]` with the
/// same template failed with "fold_kinds differ". Refused at load for
/// templates and static groups alike.
fn check_no_duplicate_fold_kinds(kinds: &[u16], name: &str) -> Result<(), DaemonError> {
    for (i, kind) in kinds.iter().enumerate() {
        if kinds[..i].contains(kind) {
            return Err(DaemonError::AggregatorConfig {
                name: name.to_string(),
                error: format!("fold_kinds lists {kind:#06x} more than once"),
            });
        }
    }
    Ok(())
}

/// Shared lifecycle-spawn + register-with-monitor path used by
/// both the static `[[group]]` boot loop and the Spawn RPC's
/// dynamic deployment. The monitor factory closure rebuilds an
/// `AggregatorDaemon` from the same config the initial spawn
/// used — auto-respawn on unhealthy preserves identity (same
/// `group_seed`) but the daemon instance itself is fresh.
async fn spawn_and_register(
    spec: &AggregatorSpec,
    registry: &Arc<AggregatorRegistry>,
    mesh: &Arc<MeshNode>,
) -> Result<Arc<net::adapter::net::behavior::aggregator::AggregatorGroupEntry>, SpawnAndRegisterError>
{
    let cfg = spec.aggregator_config();
    let group = LifecycleGroup::<AggregatorDaemon>::spawn(spec.replica_count, spec.group_seed, {
        let cfg = cfg.clone();
        let mesh = mesh.clone();
        move |_idx| {
            #[allow(clippy::expect_used)]
            Arc::new(
                AggregatorDaemon::new(cfg.clone(), mesh.clone())
                    .expect("aggregator config validated by AggregatorSpec resolution"),
            )
        }
    })
    .await
    .map_err(|e| SpawnAndRegisterError::SpawnFailed(format!("{e}")))?;
    let monitor_factory = {
        let cfg = cfg.clone();
        let mesh = mesh.clone();
        move |_idx: u8| -> Arc<AggregatorDaemon> {
            #[allow(clippy::expect_used)]
            Arc::new(
                AggregatorDaemon::new(cfg.clone(), mesh.clone())
                    .expect("aggregator config validated by AggregatorSpec resolution"),
            )
        }
    };
    let monitor_interval = Duration::from_millis(spec.summary_interval_ms.saturating_mul(4));
    // A refused registration consumes the group without stopping it;
    // its replicas' background loops would run on with no owner (AGDA-01).
    let replicas = group.replicas();
    match registry.register_with_monitor(
        spec.name.clone(),
        group,
        monitor_factory,
        monitor_interval,
    ) {
        Ok(entry) => Ok(entry),
        Err(e) => {
            for replica in replicas {
                net::adapter::net::behavior::lifecycle::LifecycleDaemon::on_stop(&*replica).await;
            }
            Err(SpawnAndRegisterError::RegisterFailed(format!("{e}")))
        }
    }
}

/// Internal error from [`spawn_and_register`]. Each variant
/// maps trivially to either `DaemonError` (static path) or
/// `RegistryRpcError` (RPC path) at the caller.
#[derive(Debug)]
enum SpawnAndRegisterError {
    SpawnFailed(String),
    RegisterFailed(String),
}

/// Spawn and register every static `[[group]]`, all or none.
///
/// BUG_AUDIT_2026_11_14 AGDA-01: boot started every group with
/// `join_all` and then returned on the first error, leaving the groups
/// that had succeeded registered and running: their monitors, publishers
/// and the mesh (whose socket is bound exclusively) outlived the failed
/// boot, and an embedder that kept its runtime alive could not boot a
/// corrected config on the same address. Every spec is now resolved
/// before anything starts, and a later failure stops and unregisters
/// the groups this call registered before the error is returned.
async fn spawn_static_groups(
    registry: &Arc<AggregatorRegistry>,
    mesh: &Arc<MeshNode>,
    groups: &[GroupConfig],
    scope: scope::Scope,
) -> Result<(), DaemonError> {
    for group_cfg in groups {
        AggregatorSpec::from_group(group_cfg, scope)?;
    }
    let spawn_futures = groups.iter().map(|group_cfg| {
        let registry = registry.clone();
        let mesh = mesh.clone();
        async move {
            let res = spawn_group(&registry, &mesh, group_cfg, scope).await;
            (group_cfg.name.clone(), res)
        }
    });
    let results = futures::future::join_all(spawn_futures).await;
    let mut started = Vec::new();
    let mut first_error = None;
    for (name, res) in results {
        match res {
            Ok(()) => {
                tracing::info!(name, "group spawned + registered");
                started.push(name);
            }
            Err(e) => {
                first_error.get_or_insert(e);
            }
        }
    }
    let Some(error) = first_error else {
        return Ok(());
    };
    for name in started {
        match registry.unregister(&name).await {
            Ok(group) => group.stop().await,
            Err(e) => tracing::warn!(name, error = %e, "rollback could not unregister group"),
        }
    }
    Err(error)
}

async fn spawn_group(
    registry: &Arc<AggregatorRegistry>,
    mesh: &Arc<MeshNode>,
    group_cfg: &GroupConfig,
    scope: scope::Scope,
) -> Result<(), DaemonError> {
    let spec = AggregatorSpec::from_group(group_cfg, scope)?;
    spawn_and_register(&spec, registry, mesh)
        .await
        .map_err(|e| match e {
            SpawnAndRegisterError::SpawnFailed(s) => DaemonError::AggregatorConfig {
                name: spec.name.clone(),
                error: s,
            },
            SpawnAndRegisterError::RegisterFailed(s) => DaemonError::Registry(s),
        })?;
    Ok(())
}

/// Register every summary channel this daemon can publish on in
/// `channels`, with the daemon's summary visibility (D0).
///
/// That is one channel per fold kind used by any `[[group]]` or
/// `[[template]]`; templates are included so groups spawned later over
/// RPC are covered. The name and entry come from core's
/// `summary_channel_config`, the same function a running daemon
/// registers through. Unknown fold kinds are skipped here; group and
/// template validation reports them by name.
fn register_summary_channels(
    config: &Config,
    scope: scope::Scope,
    channels: &ChannelConfigRegistry,
) -> Result<(), DaemonError> {
    let mut kinds: Vec<u16> = config
        .groups
        .iter()
        .flat_map(|g| g.fold_kinds.iter().copied())
        .chain(
            config
                .templates
                .iter()
                .flat_map(|t| t.fold_kinds.iter().copied()),
        )
        .collect();
    kinds.sort_unstable();
    kinds.dedup();
    for kind in kinds {
        if check_known_fold_kind(kind, "").is_err() {
            continue;
        }
        let cfg = summary_channel_config(kind, scope.summary_visibility).map_err(|e| {
            DaemonError::AggregatorConfig {
                name: format!("summary channel for fold kind {kind:#06x}"),
                error: e.to_string(),
            }
        })?;
        channels.insert(cfg);
    }
    Ok(())
}

/// Validate a `[[template]]` block at boot time so operator
/// typos surface immediately, not on first Spawn RPC.
///
/// Field-level checks (subnet parse, interval floor, known
/// fold_kinds) plus a dry `AggregatorDaemon::new` against the
/// resolved config. The dry-new is what guarantees the
/// `expect("aggregator config validated")` chains in the
/// per-replica factory closures are safe: anything `new` would
/// reject we've already rejected here.
fn validate_template(tpl: &TemplateConfig, mesh: &Arc<MeshNode>) -> Result<(), DaemonError> {
    if tpl.summary_interval_ms < 10 {
        return Err(DaemonError::AggregatorConfig {
            name: tpl.name.clone(),
            error: "summary_interval_ms must be >= 10".into(),
        });
    }
    let source_subnet =
        parse_subnet(&tpl.source_subnet).map_err(|e| DaemonError::SubnetInvalid {
            raw: tpl.source_subnet.clone(),
            error: e,
        })?;
    for kind in &tpl.fold_kinds {
        check_known_fold_kind(*kind, &tpl.name)?;
    }
    check_no_duplicate_fold_kinds(&tpl.fold_kinds, &tpl.name)?;
    // Dry-build the AggregatorConfig + AggregatorDaemon::new to
    // catch anything the field-wise checks miss. The throwaway
    // daemon is dropped before returning; `new` doesn't mutate
    // the mesh.
    let mut agg_cfg = AggregatorConfig::new(source_subnet)
        .with_interval(Duration::from_millis(tpl.summary_interval_ms));
    for kind in &tpl.fold_kinds {
        agg_cfg = agg_cfg.with_fold_kind(*kind);
    }
    drop(AggregatorDaemon::new(agg_cfg, mesh.clone()).map_err(|e| {
        DaemonError::AggregatorConfig {
            name: tpl.name.clone(),
            error: format!("{e}"),
        }
    })?);
    Ok(())
}

/// Build a [`SpawnFn`] backed by `templates`. The closure
/// captures `registry` + `mesh` so it can resolve names, build
/// daemons, and register the spawned group all in one place.
/// Build an Arc-shared `HashMap<name, TemplateConfig>` for
/// O(1) lookup at Spawn / Scale dispatch time. Cloning the
/// inputs is fine — templates are small and the operator's
/// config is immutable for the daemon's lifetime. Used by
/// both [`make_spawner`] and [`make_scaler`].
fn build_template_index(
    templates: Vec<TemplateConfig>,
) -> Arc<std::collections::HashMap<String, TemplateConfig>> {
    Arc::new(templates.into_iter().map(|t| (t.name.clone(), t)).collect())
}

/// O(1) lookup against the template index with the typed
/// `UnknownTemplate(name)` error on miss. Both Spawn and Scale
/// dispatch through this so the operator-facing diagnostic stays
/// consistent across the two ops.
fn resolve_template(
    by_name: &std::collections::HashMap<String, TemplateConfig>,
    name: &str,
) -> Result<TemplateConfig, RegistryRpcError> {
    by_name
        .get(name)
        .cloned()
        .ok_or_else(|| RegistryRpcError::UnknownTemplate(name.to_string()))
}

/// Refuse a spawn/scale that would exceed the daemon's configured
/// ceilings.
///
/// `group_name` is caller-chosen, so distinct names never collide and
/// nothing else bounds how many groups one caller can create;
/// `replica_count` is a `u8` validated only as non-zero, so one
/// request could ask for 255. Neither is a privilege-escalation
/// vector — the templates bound *what* runs — but together they are a
/// straightforward way to exhaust a host, which is the surviving
/// concrete impact of the registry being reachable at all.
///
/// `current_groups` is `None` for a scale (which does not add a
/// group).
fn check_spawn_limits(
    limits: SpawnLimits,
    replica_count: u8,
    current_groups: Option<usize>,
) -> Result<(), RegistryRpcError> {
    if replica_count > limits.max_replica_count {
        return Err(RegistryRpcError::SpawnRejected(format!(
            "replica_count {replica_count} exceeds this daemon's max_replica_count \
             ({}); raise it in the daemon config if that is intended",
            limits.max_replica_count
        )));
    }
    if let Some(current) = current_groups {
        if current >= limits.max_groups {
            return Err(RegistryRpcError::SpawnRejected(format!(
                "daemon already hosts {current} groups, at its max_groups limit \
                 ({}); unregister one or raise the limit in the daemon config",
                limits.max_groups
            )));
        }
    }
    Ok(())
}

/// The two spawn/scale ceilings, copied out of the config so the
/// spawn and scale closures can each own one.
#[derive(Debug, Clone, Copy)]
struct SpawnLimits {
    max_groups: usize,
    max_replica_count: u8,
}

fn make_spawner(
    templates: Vec<TemplateConfig>,
    registry: Arc<AggregatorRegistry>,
    mesh: Arc<MeshNode>,
    limits: SpawnLimits,
    scope: scope::Scope,
) -> SpawnFn {
    let by_name = build_template_index(templates);
    // Spawns run one at a time, so the group-count limit and the
    // one-group-per-fold-kind check below see every group a concurrent
    // spawn could add. Without it, two spawns of the same kind could
    // both pass the check.
    let spawn_lock = Arc::new(tokio::sync::Mutex::new(()));
    Box::new(move |req| {
        let registry = registry.clone();
        let mesh = mesh.clone();
        let by_name = by_name.clone();
        let spawn_lock = spawn_lock.clone();
        Box::pin(async move {
            let _serialized = spawn_lock.lock().await;
            // Admitted for the whole spawn, so a drain waits for it (AGG-05).
            let _permit = registry.begin_mutation().await.ok_or_else(|| {
                RegistryRpcError::SpawnRejected("the daemon is shutting down".into())
            })?;
            check_spawn_limits(limits, req.replica_count, Some(registry.entries().len()))?;
            let template = resolve_template(&by_name, &req.template_name)?;
            let spec = AggregatorSpec::from_template(
                &template,
                req.group_name.clone(),
                req.replica_count,
                scope,
            )?;
            // One group per fold kind (D0). Reported as a rejection
            // with a diagnostic, an existing variant, because the v1
            // registry wire shape is frozen (D9).
            if let Some((kind, owner)) = scope::occupied_kind(&registry, &spec.fold_kinds).await {
                return Err(RegistryRpcError::SpawnRejected(format!(
                    "fold kind {kind:#06x} is already aggregated by group {owner:?}; \
                     a daemon runs at most one group per fold kind"
                )));
            }
            let entry = spawn_and_register(&spec, &registry, &mesh)
                .await
                .map_err(|e| match e {
                    SpawnAndRegisterError::SpawnFailed(s)
                    | SpawnAndRegisterError::RegisterFailed(s) => {
                        RegistryRpcError::SpawnRejected(s)
                    }
                })?;
            Ok(snapshot_group(&entry).await)
        })
    })
}

/// Build a [`ScaleFn`] that resolves the supplied template,
/// verifies it matches the existing group's `source_subnet` +
/// `fold_kinds`, and invokes [`AggregatorRegistry::scale_group`]
/// with a factory that constructs fresh `AggregatorDaemon`s
/// from the same spec. The factory closure mirrors the one in
/// [`spawn_and_register`] so grow-added replicas use the exact
/// per-replica config the original spawn used — preserving
/// identity continuity (group_seed-derived) for the lifetime
/// of the group.
fn make_scaler(
    templates: Vec<TemplateConfig>,
    registry: Arc<AggregatorRegistry>,
    mesh: Arc<MeshNode>,
    limits: SpawnLimits,
    scope: scope::Scope,
) -> net::adapter::net::behavior::aggregator::ScaleFn {
    let by_name = build_template_index(templates);
    Box::new(move |req| {
        let registry = registry.clone();
        let mesh = mesh.clone();
        let by_name = by_name.clone();
        Box::pin(async move {
            // Admitted for the whole resize, so a drain waits for it (AGG-05).
            let _permit = registry.begin_mutation().await.ok_or_else(|| {
                RegistryRpcError::ScaleRejected("the daemon is shutting down".into())
            })?;
            // Scale adds no group, so only the per-group ceiling
            // applies — but it applies here too, or Spawn(16) followed
            // by Scale(255) would walk straight around it.
            check_spawn_limits(limits, req.target_replica_count, None).map_err(|e| match e {
                RegistryRpcError::SpawnRejected(m) => RegistryRpcError::ScaleRejected(m),
                other => other,
            })?;
            let template = resolve_template(&by_name, &req.template_name)?;
            // Build the spec from the template + supplied group
            // name. `replica_count` here is the *target* — used
            // only to materialize the spec for factory closure
            // construction; the actual grow/shrink delta lives
            // in scale_group.
            let spec = AggregatorSpec::from_template(
                &template,
                req.group_name.clone(),
                req.target_replica_count,
                scope,
            )
            .map_err(|e| match e {
                RegistryRpcError::SpawnRejected(d) => RegistryRpcError::ScaleRejected(d),
                other => other,
            })?;
            let existing_entry = registry
                .get(&req.group_name)
                .ok_or_else(|| RegistryRpcError::UnknownGroup(req.group_name.clone()))?;
            // Fast path: target == current. The replica_count
            // accessor reads through a brief lock without
            // allocating a per-replica snapshot or polling each
            // replica's health() — skip the (potentially
            // expensive) validation + scale_group invocation and
            // return the current snapshot directly.
            if req.target_replica_count as usize == existing_entry.replica_count().await {
                return Ok(snapshot_group(&existing_entry).await);
            }
            let aggregator_cfg = spec.aggregator_config();
            let factory_mesh = mesh.clone();
            let factory_cfg = aggregator_cfg.clone();
            let factory = move |_idx: u8| -> Arc<AggregatorDaemon> {
                #[allow(clippy::expect_used)]
                Arc::new(
                    AggregatorDaemon::new(factory_cfg.clone(), factory_mesh.clone())
                        .expect("aggregator config validated by AggregatorSpec resolution"),
                )
            };
            // Validate the resolved spec against the live config of the
            // same retained entry that is resized, under its group lock
            // (AGG-04). Read from the first replica's AggregatorConfig —
            // every replica shares the same spec, so any one is
            // representative.
            let template_name = req.template_name.clone();
            let validate = |group: &net::adapter::net::behavior::lifecycle::LifecycleGroup<
                AggregatorDaemon,
            >| {
                use net::adapter::net::behavior::aggregator::AggregatorRegistryError as E;
                if let Some(replica) = group.replica(0) {
                    let cfg = replica.config();
                    if cfg.source_subnet != spec.source_subnet {
                        return Err(E::ScaleFailed(format!(
                            "template `{}` source_subnet {} does not match \
                             existing group's source_subnet {}",
                            template_name, spec.source_subnet, cfg.source_subnet
                        )));
                    }
                    if cfg.fold_kinds != spec.fold_kinds {
                        return Err(E::ScaleFailed(format!(
                            "template `{}` fold_kinds differ from existing \
                             group's fold_kinds",
                            template_name
                        )));
                    }
                }
                Ok(())
            };
            let entry = registry
                .scale_entry(&existing_entry, req.target_replica_count, validate, factory)
                .await
                .map_err(|e| match e {
                    net::adapter::net::behavior::aggregator::AggregatorRegistryError::NotFound(g) => {
                        RegistryRpcError::UnknownGroup(g)
                    }
                    net::adapter::net::behavior::aggregator::AggregatorRegistryError::ScaleFailed(d) => {
                        RegistryRpcError::ScaleRejected(d)
                    }
                    other => RegistryRpcError::ScaleRejected(format!("{other}")),
                })?;
            Ok(snapshot_group(&entry).await)
        })
    })
}

async fn wait_for_shutdown() {
    // SIGINT (Ctrl-C) and (on Unix) SIGTERM both trigger a
    // clean drain. Windows only fires SIGINT.
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut sigterm = match signal(SignalKind::terminate()) {
            Ok(s) => s,
            Err(e) => {
                tracing::warn!(error = %e, "SIGTERM handler install failed; relying on SIGINT only");
                let _ = tokio::signal::ctrl_c().await;
                return;
            }
        };
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = sigterm.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

/// Stop every group in the registry, awaiting each `stop()`
/// before continuing. Used by `run()`'s shutdown path and
/// available for tests that want to drive a clean teardown.
pub async fn drain_registry(registry: &Arc<AggregatorRegistry>) {
    // AGG-05: refuse new Spawn / Scale operations and wait out the ones
    // in flight before taking the inventory, so a group one of them
    // registers is drained too rather than left running.
    registry.close_mutations().await;
    for name in registry.names() {
        match registry.unregister(&name).await {
            Ok(group) => {
                tracing::debug!(name = %name, "stopping group");
                group.stop().await;
            }
            Err(e) => {
                tracing::warn!(name = %name, error = %e, "unregister failed during drain");
            }
        }
    }
}

/// Decode a hex string into 32 bytes. Accepts an optional
/// `0x` prefix. Used by both `psk_hex` and `group_seed`
/// parsing — same shape, same error message.
fn decode_hex_32(s: &str) -> Result<[u8; 32], String> {
    let trimmed = s.trim_start_matches("0x");
    let bytes = hex::decode(trimmed).map_err(|e| format!("{e}"))?;
    bytes
        .try_into()
        .map_err(|v: Vec<u8>| format!("expected 32 bytes, got {}", v.len()))
}

fn decode_psk(s: &str) -> Result<[u8; 32], DaemonError> {
    decode_hex_32(s).map_err(DaemonError::PskInvalid)
}

// SEC-05 / LINUX-02: `warn_if_config_world_readable` lived here and
// warned-then-booted on a group/world-accessible config. It is gone,
// not relocated: `boot` now reads the config through
// `secret_file::read_secret_file_to_string`, which refuses such a file
// outright (and additionally checks owner and file type, on the opened
// descriptor rather than the path). The old comment argued the daemon
// should only warn because the config is operator-authored — but the
// file holds the mesh PSK, and an operator who has not tightened it
// has exposed mesh membership, which is not a warning-level outcome.
// `--insecure-permissions` is the deliberate opt-out.

fn decode_seed(s: &str) -> Result<[u8; 32], String> {
    decode_hex_32(s)
}

/// Derive a deterministic 32-byte seed from a group name via
/// `blake3(label || name)`. The label is repo-pinned so the
/// derivation is stable across:
///
/// - Rust releases — `DefaultHasher` (the prior implementation)
///   is explicitly not stable across releases; an operator
///   upgrading the daemon binary would silently get different
///   derived seeds → different replica identities → fold-state
///   churn on upgrade. The bug-class this prevents.
/// - Daemon binary patch releases — the label string never
///   changes; bumping it constitutes a deliberate identity
///   migration that operators must opt into.
fn derive_seed_from_name(name: &str) -> [u8; 32] {
    const LABEL: &[u8] = b"net-aggregator-daemon-seed-v1";
    let mut hasher = blake3::Hasher::new();
    hasher.update(LABEL);
    // Domain-separate the label from the name to defeat
    // length-extension corner cases (LABEL || name vs
    // LABEL + suffix || name_without_suffix).
    hasher.update(&[0u8]);
    hasher.update(name.as_bytes());
    *hasher.finalize().as_bytes()
}

/// Parse a subnet identifier via the substrate's
/// `SubnetId::FromStr`. Accepts dotted notation (e.g.
/// `"3.7"`, `"1.2.3.4"`) and the literal `"global"`.
fn parse_subnet(raw: &str) -> Result<SubnetId, String> {
    raw.trim().parse::<SubnetId>().map_err(|e| format!("{e:?}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    // `parse_subnet` is now a thin shim over `SubnetId::FromStr`
    // (which has its own tests under
    // `adapter::net::subnet::id::tests`). No daemon-local
    // duplicates here.

    /// SEC-06 / LINUX-03 witness. A malformed `psk_hex` line must not
    /// reach the daemon log.
    ///
    /// `main` logs this error, so on a systemd host it lands in
    /// journald and on a container host in the log stream — read by a
    /// far wider set of people than the `0600` config file is. The
    /// `toml::de::Error` this used to carry embeds the offending
    /// source line, which is the mesh-membership root secret.
    #[tokio::test]
    async fn a_malformed_psk_line_is_not_reproduced_in_the_boot_error() {
        const SENTINEL: &str = "PSK_SENTINEL_0123456789abcdef";

        let dir = std::env::temp_dir().join(format!("net-sec06-agg-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("temp dir");
        let path = dir.join("aggregator.toml");
        std::fs::write(
            &path,
            format!(
                "listen = \"127.0.0.1:0\"
psk_hex = \"{SENTINEL}\" trailing
"
            ),
        )
        .expect("write config");
        // The SEC-05 gate runs before parsing, and `std::fs::write`
        // leaves the umask default (typically 0o644) — which the gate
        // correctly refuses, since this file holds `psk_hex`. This test
        // is about the parse error's redaction, so give it a file the
        // gate accepts. No-op off Unix, where the gate only warns.
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600))
                .expect("chmod 600");
        }

        let cli = Cli {
            config: path.clone(),
            listen: None,
            print_bootstrap: false,
            verbose: 0,
            insecure_permissions: false,
        };
        // Not `expect_err`: `BootedDaemon` is not `Debug`, and it owns
        // a live MeshNode — deriving Debug on it to satisfy a test
        // would be the tail wagging the dog.
        let err = match boot(cli).await {
            Err(e) => e,
            Ok(_) => panic!("malformed TOML must fail boot"),
        };

        // Display and Debug both: `main` may render either, and `{:?}`
        // on a `#[source]`-carrying error walks the whole chain.
        let rendered = format!("{err} | {err:?}");
        assert!(
            !rendered.contains(SENTINEL),
            "the mesh PSK was reproduced in the boot error: {rendered}"
        );
        assert!(
            rendered.contains("parse_error"),
            "the sanitized error dropped its category: {rendered}"
        );
        assert!(
            rendered.contains("aggregator.toml"),
            "the sanitized error dropped the path, leaving nothing to act on: {rendered}"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn operators_default_to_closed() {
        let cfg = parse_config_for_test("listen = \"127.0.0.1:0\"\npsk_hex = \"aa\"\n");
        let policy = resolve_admin_policy(&cfg).expect("policy");
        assert!(
            !policy.permits(0xAAAA),
            "a config that names no operators must refuse everyone — anything else \
             hands registry administration to whoever holds the PSK"
        );
    }

    #[test]
    fn named_operators_are_the_only_ones_permitted() {
        let cfg = parse_config_for_test(
            "listen = \"127.0.0.1:0\"\npsk_hex = \"aa\"\noperators = [\"0x1234\", \"9\"]\n",
        );
        let policy = resolve_admin_policy(&cfg).expect("policy");
        assert!(policy.permits(0x1234), "hex operator id not accepted");
        assert!(policy.permits(9), "decimal operator id not accepted");
        assert!(!policy.permits(0x9999), "an unnamed node was permitted");
    }

    #[test]
    fn an_empty_operators_list_is_not_a_synonym_for_everyone() {
        let cfg =
            parse_config_for_test("listen = \"127.0.0.1:0\"\npsk_hex = \"aa\"\noperators = []\n");
        let policy = resolve_admin_policy(&cfg).expect("policy");
        assert!(
            !policy.permits(0xAAAA),
            "writing the key and leaving it empty must not widen access"
        );
    }

    #[test]
    fn the_open_policy_must_be_asked_for_by_name() {
        let cfg = parse_config_for_test(
            "listen = \"127.0.0.1:0\"\npsk_hex = \"aa\"\noperators_any_admitted_peer = true\n",
        );
        let policy = resolve_admin_policy(&cfg).expect("policy");
        assert!(policy.permits(0xAAAA));
    }

    #[test]
    fn contradictory_operator_config_is_refused_rather_than_guessed() {
        let cfg = parse_config_for_test(
            "listen = \"127.0.0.1:0\"\npsk_hex = \"aa\"\noperators = [\"1\"]\n\
             operators_any_admitted_peer = true\n",
        );
        // Silently picking one would leave the operator believing the
        // other applied — in one direction that is a wide-open
        // registry they thought they had locked down.
        assert!(matches!(
            resolve_admin_policy(&cfg),
            Err(DaemonError::OperatorPolicyAmbiguous)
        ));
    }

    #[test]
    fn a_malformed_operator_id_names_its_index() {
        let cfg = parse_config_for_test(
            "listen = \"127.0.0.1:0\"\npsk_hex = \"aa\"\noperators = [\"1\", \"nope\"]\n",
        );
        match resolve_admin_policy(&cfg) {
            Err(DaemonError::OperatorIdInvalid { index, raw, .. }) => {
                assert_eq!(index, 1);
                assert_eq!(raw, "nope");
            }
            other => panic!("expected OperatorIdInvalid, got {other:?}"),
        }
    }

    fn parse_config_for_test(text: &str) -> Config {
        toml::from_str(text).expect("test config must parse")
    }

    #[test]
    fn decode_psk_accepts_64_char_hex() {
        let psk = decode_psk("00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff")
            .expect("decode");
        assert_eq!(psk[0], 0x00);
        assert_eq!(psk[31], 0xff);
    }

    #[test]
    fn decode_psk_rejects_wrong_length() {
        assert!(decode_psk("0011").is_err());
    }

    #[test]
    fn derive_seed_from_name_is_deterministic_and_per_name() {
        let s1 = derive_seed_from_name("alpha");
        let s2 = derive_seed_from_name("alpha");
        let s3 = derive_seed_from_name("beta");
        assert_eq!(s1, s2);
        assert_ne!(s1, s3);
    }

    #[test]
    fn config_parses_minimum_viable_toml() {
        let raw = r#"
            listen = "127.0.0.1:0"
            psk_hex = "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff"

            [[group]]
            name = "primary"
            source_subnet = "3.7"
            fold_kinds = [1]
            replica_count = 2
            summary_interval_ms = 50
        "#;
        let cfg: Config = toml::from_str(raw).expect("parse");
        assert_eq!(cfg.listen, "127.0.0.1:0");
        assert_eq!(cfg.groups.len(), 1);
        let g = &cfg.groups[0];
        assert_eq!(g.name, "primary");
        assert_eq!(g.replica_count, 2);
        assert_eq!(g.fold_kinds, vec![1]);
        assert!(cfg.templates.is_empty());
    }

    #[test]
    fn config_parses_templates_alongside_groups() {
        let raw = r#"
            listen = "127.0.0.1:0"
            psk_hex = "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff"

            [[group]]
            name = "primary"
            source_subnet = "3.7"
            fold_kinds = [1]
            replica_count = 2
            summary_interval_ms = 50

            [[template]]
            name = "scale-out"
            source_subnet = "3.8"
            fold_kinds = [1]
            summary_interval_ms = 100
        "#;
        let cfg: Config = toml::from_str(raw).expect("parse");
        assert_eq!(cfg.groups.len(), 1);
        assert_eq!(cfg.templates.len(), 1);
        let t = &cfg.templates[0];
        assert_eq!(t.name, "scale-out");
        assert_eq!(t.source_subnet, "3.8");
        assert_eq!(t.fold_kinds, vec![1]);
        assert_eq!(t.summary_interval_ms, 100);
    }

    async fn test_mesh() -> Arc<MeshNode> {
        let addr: std::net::SocketAddr = "127.0.0.1:0".parse().unwrap();
        let cfg = MeshNodeConfig::new(addr, [0u8; 32]);
        Arc::new(
            MeshNode::new(EntityKeypair::generate(), cfg)
                .await
                .expect("MeshNode::new"),
        )
    }

    #[tokio::test]
    async fn validate_template_rejects_unknown_fold_kind() {
        let tpl = TemplateConfig {
            name: "t".into(),
            source_subnet: "3.7".into(),
            fold_kinds: vec![0xDEAD],
            summary_interval_ms: 50,
        };
        let mesh = test_mesh().await;
        match validate_template(&tpl, &mesh) {
            Err(DaemonError::AggregatorConfig { name, error }) => {
                assert_eq!(name, "t");
                assert!(error.contains("unknown fold_kind"), "msg was: {error}");
            }
            other => panic!("expected AggregatorConfig, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn validate_template_rejects_short_interval() {
        let tpl = TemplateConfig {
            name: "t".into(),
            source_subnet: "3.7".into(),
            fold_kinds: vec![1],
            summary_interval_ms: 5,
        };
        let mesh = test_mesh().await;
        match validate_template(&tpl, &mesh) {
            Err(DaemonError::AggregatorConfig { name, error }) => {
                assert_eq!(name, "t");
                assert!(error.contains("interval"), "msg was: {error}");
            }
            other => panic!("expected AggregatorConfig, got {other:?}"),
        }
    }

    fn group(fold_kinds: Vec<u16>) -> GroupConfig {
        GroupConfig {
            name: "g".into(),
            source_subnet: String::new(),
            fold_kinds,
            replica_count: 2,
            summary_interval_ms: 50,
            group_seed: None,
        }
    }

    fn global_scope() -> scope::Scope {
        scope::Scope {
            subnet: net::adapter::net::SubnetId::GLOBAL,
            summary_visibility: net::adapter::net::Visibility::ParentVisible,
        }
    }

    /// BUG_AUDIT_2026_11_14 AGDA-02: a static group with no fold kinds
    /// is a typed configuration error, not a factory panic at boot.
    #[test]
    fn a_static_group_with_no_fold_kinds_is_refused() {
        match AggregatorSpec::from_group(&group(vec![]), global_scope()) {
            Err(DaemonError::AggregatorConfig { name, error }) => {
                assert_eq!(name, "g");
                assert!(error.contains("fold_kinds"), "msg was: {error}");
            }
            other => panic!("expected AggregatorConfig, got {other:?}"),
        }
        assert!(AggregatorSpec::from_group(&group(vec![1]), global_scope()).is_ok());
    }

    /// BUG_AUDIT_2026_11_14 AGDA-03: a fold kind listed twice is refused
    /// at load, for templates and static groups, rather than accepted and
    /// then failing every Scale with "fold_kinds differ".
    #[tokio::test]
    async fn duplicate_fold_kinds_are_refused_at_load() {
        let tpl = TemplateConfig {
            name: "dup".into(),
            source_subnet: "3.7".into(),
            fold_kinds: vec![1, 1],
            summary_interval_ms: 50,
        };
        let mesh = test_mesh().await;
        match validate_template(&tpl, &mesh) {
            Err(DaemonError::AggregatorConfig { name, error }) => {
                assert_eq!(name, "dup");
                assert!(error.contains("more than once"), "msg was: {error}");
            }
            other => panic!("expected AggregatorConfig, got {other:?}"),
        }
        assert!(matches!(
            AggregatorSpec::from_group(&group(vec![1, 1]), global_scope()),
            Err(DaemonError::AggregatorConfig { .. })
        ));
    }

    /// BUG_AUDIT_2026_11_14 AGDA-04: two templates with one name are
    /// refused instead of the last silently replacing the first.
    #[test]
    fn duplicate_template_names_are_refused() {
        let tpl = |kind: u16| TemplateConfig {
            name: "primary".into(),
            source_subnet: String::new(),
            fold_kinds: vec![kind],
            summary_interval_ms: 50,
        };
        match check_unique_template_names(&[tpl(1), tpl(3)]) {
            Err(DaemonError::AggregatorConfig { name, error }) => {
                assert_eq!(name, "primary");
                assert!(error.contains("unique"), "msg was: {error}");
            }
            other => panic!("expected AggregatorConfig, got {other:?}"),
        }
        let mut other = tpl(3);
        other.name = "secondary".into();
        assert!(check_unique_template_names(&[tpl(1), other]).is_ok());
    }

    #[tokio::test]
    async fn validate_template_dry_new_catches_empty_fold_kinds() {
        // No fold_kinds → `AggregatorDaemon::new` returns
        // `NoFoldKinds`. The dry-new path is what catches this;
        // the field-wise checks above don't.
        let tpl = TemplateConfig {
            name: "empty".into(),
            source_subnet: "3.7".into(),
            fold_kinds: vec![],
            summary_interval_ms: 50,
        };
        let mesh = test_mesh().await;
        match validate_template(&tpl, &mesh) {
            Err(DaemonError::AggregatorConfig { name, error }) => {
                assert_eq!(name, "empty");
                assert!(error.contains("fold_kinds"), "msg was: {error}");
            }
            other => panic!("expected AggregatorConfig, got {other:?}"),
        }
    }

    /// BUG_AUDIT_2026_11_14 AGDA-01: when one static group fails, the
    /// groups already registered are stopped and unregistered, and a
    /// group refused by spec validation starts nothing at all.
    #[tokio::test]
    async fn a_failed_static_boot_leaves_no_group_running() {
        let mesh = test_mesh().await;
        let registry = Arc::new(AggregatorRegistry::new());
        // Same name twice: one registers, the other is refused.
        let mut second = group(vec![3]);
        second.replica_count = 1;
        let err = spawn_static_groups(&registry, &mesh, &[group(vec![1]), second], global_scope())
            .await
            .expect_err("the duplicate registration fails boot");
        assert!(matches!(err, DaemonError::Registry(_)), "{err:?}");
        assert!(
            registry.names().is_empty(),
            "the group that registered is rolled back: {:?}",
            registry.names()
        );

        // A spec error starts nothing.
        let mut bad = group(vec![3]);
        bad.name = "bad".into();
        bad.replica_count = 0;
        let err = spawn_static_groups(&registry, &mesh, &[group(vec![1]), bad], global_scope())
            .await
            .expect_err("replica_count 0 fails boot");
        assert!(
            matches!(err, DaemonError::AggregatorConfig { .. }),
            "{err:?}"
        );
        assert!(registry.names().is_empty());
    }

    /// BUG_AUDIT_2026_11_14 AGG-05: a drain waits for an admitted
    /// mutation, and the group it registers is drained too.
    #[tokio::test]
    async fn drain_waits_for_an_admitted_spawn_and_drains_its_group() {
        let mesh = test_mesh().await;
        let registry = Arc::new(AggregatorRegistry::new());
        let permit = registry.begin_mutation().await.expect("admitted");
        let drain = {
            let registry = registry.clone();
            tokio::spawn(async move { drain_registry(&registry).await })
        };
        tokio::time::sleep(Duration::from_millis(50)).await;
        // The in-flight spawn registers its group, then finishes.
        let spec = AggregatorSpec::from_group(&group(vec![1]), global_scope()).expect("spec");
        spawn_and_register(&spec, &registry, &mesh)
            .await
            .unwrap_or_else(|_| panic!("spawn"));
        drop(permit);
        drain.await.expect("join");
        assert!(
            registry.names().is_empty(),
            "the group registered during the drain is drained: {:?}",
            registry.names()
        );
        assert!(
            registry.begin_mutation().await.is_none(),
            "no spawn after a drain"
        );
    }
}

#[cfg(test)]
mod spawn_limit_tests {
    use super::*;

    fn limits() -> SpawnLimits {
        SpawnLimits {
            max_groups: 2,
            max_replica_count: 4,
        }
    }

    /// Kyra's 2026-08-11 note: repeated `Spawn` with distinct group
    /// names, each asking for up to 255 replicas, is the surviving
    /// concrete impact of the registry being reachable. `group_name`
    /// is caller-chosen so names never collide, and `replica_count` is
    /// a `u8` validated only as non-zero.
    ///
    /// This is the deterministic form of that witness: it shows the
    /// arithmetic the caps refuse, without booting 255 replicas.
    #[test]
    fn spawn_is_refused_past_the_group_and_replica_ceilings() {
        // The 255-replica single request.
        let err = check_spawn_limits(limits(), 255, Some(0))
            .expect_err("255 replicas in one request must be refused");
        let msg = format!("{err:?}");
        assert!(
            msg.contains("max_replica_count"),
            "the refusal should name the limit an operator can raise: {msg}"
        );

        // The repeated-distinct-name growth.
        assert!(
            check_spawn_limits(limits(), 1, Some(2)).is_err(),
            "a daemon at its group ceiling accepted another group"
        );

        // Within both ceilings, spawn proceeds.
        check_spawn_limits(limits(), 4, Some(1)).expect("a request inside both limits");
        check_spawn_limits(limits(), 1, Some(0)).expect("the first group");
    }

    /// Scale must carry the per-group ceiling too. Without it,
    /// `Spawn(4)` then `Scale(255)` walks straight around the spawn
    /// check — the limit would bound the front door and leave the
    /// window open.
    #[test]
    fn scale_cannot_exceed_the_replica_ceiling_the_spawn_enforced() {
        assert!(
            check_spawn_limits(limits(), 255, None).is_err(),
            "scale to 255 replicas was permitted past max_replica_count"
        );
        // No group is added by a scale, so the group ceiling must not
        // fire — a daemon sitting at max_groups can still resize what
        // it already hosts.
        check_spawn_limits(limits(), 4, None).expect("resize at the group ceiling");
    }

    /// The defaults have to be finite and sane; a config that omits
    /// them must not read as "unlimited".
    #[test]
    fn omitted_limits_default_to_finite_ceilings() {
        let cfg: Config =
            toml::from_str("listen = \"127.0.0.1:0\"\npsk_hex = \"aa\"\n").expect("config parses");
        assert_eq!(cfg.max_groups, DEFAULT_MAX_GROUPS);
        assert_eq!(cfg.max_replica_count, DEFAULT_MAX_REPLICA_COUNT);
        assert!(cfg.max_groups > 0 && cfg.max_replica_count > 0);
        assert!(
            cfg.max_replica_count < u8::MAX,
            "the default must be below the wire maximum, or it bounds nothing"
        );
    }
}

#[cfg(test)]
mod secret_file_gate_tests {
    use super::*;

    /// SEC-05 / LINUX-02 witness. A group/world-accessible config must
    /// stop the daemon, not merely annoy it.
    ///
    /// The file holds `psk_hex` — the mesh-membership root secret — so
    /// a mode another local user can read is not a warning-level
    /// event: that user can join the mesh, and mesh membership is what
    /// several services admit on. The daemon used to log a warning and
    /// boot anyway.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_world_readable_config_stops_the_daemon() {
        use std::os::unix::fs::PermissionsExt;

        let dir = std::env::temp_dir().join(format!("net-sec05-agg-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("dir");
        let path = dir.join("aggregator.toml");
        std::fs::write(
            &path,
            "listen = \"127.0.0.1:0\"\npsk_hex = \"00112233445566778899aabbccddeeff\
             00112233445566778899aabbccddeeff\"\n",
        )
        .expect("write");
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).expect("chmod");

        let cli = Cli {
            config: path.clone(),
            listen: None,
            print_bootstrap: false,
            verbose: 0,
            insecure_permissions: false,
        };
        match boot(cli).await {
            Err(DaemonError::ConfigPermissions(e)) => {
                assert_eq!(e.kind(), "permissive_mode", "got {e}");
            }
            Err(other) => panic!("expected a permission refusal, got {other:?}"),
            Ok(_) => panic!("the daemon booted from a world-readable config holding the mesh PSK"),
        }

        // The named override still boots it — the point is that an
        // operator has to ask.
        let cli = Cli {
            config: path.clone(),
            listen: None,
            print_bootstrap: false,
            verbose: 0,
            insecure_permissions: true,
        };
        // Booting is the whole assertion; dropping tears the node down
        // (the `ServeHandle`'s Drop un-installs the service, and the
        // node was never `start()`ed). Calling `shutdown()` here would
        // need the `Adapter` trait in scope for no gain.
        drop(
            boot(cli)
                .await
                .expect("--insecure-permissions must still boot"),
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Platform-independent: a config the daemon itself could not open
    /// is a typed refusal naming the path, not a panic or a silent
    /// default.
    #[tokio::test]
    async fn a_missing_config_is_a_typed_error() {
        let cli = Cli {
            config: std::path::PathBuf::from("/nonexistent/net-sec05/aggregator.toml"),
            listen: None,
            print_bootstrap: false,
            verbose: 0,
            insecure_permissions: false,
        };
        // Not `{other:?}`: `BootedDaemon` is not Debug, and deriving
        // it to satisfy a test would mean rendering a live MeshNode.
        match boot(cli).await {
            Err(DaemonError::ConfigPermissions(e)) => assert_eq!(e.kind(), "io"),
            Err(DaemonError::ConfigRead { .. }) => {}
            Err(other) => panic!("expected a typed read failure, got {other:?}"),
            Ok(_) => panic!("booted from a nonexistent config"),
        }
    }
}
