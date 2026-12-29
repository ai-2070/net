//! `net-mesh wrap <name> [flags] -- <command...>` — wrap a local stdio MCP server
//! as owner-only mesh capabilities (`MCP_BRIDGE_PLAN.md` Phase 1, supply side).
//!
//! Builds a mesh node under the operator's identity, joins the mesh via a
//! remote-attach peer (or listens independently with `--listen`), then hands
//! the wrapped server to
//! [`net_mcp::wrap::ServerPublisher::publish_server`] which discovers its
//! tools, announces them, and serves an owner-scoped nRPC handler per tool.
//! The process stays up serving until Ctrl-C; on server exit the publication
//! is withdrawn (announcement cleared, services + child stopped) and the mesh
//! shuts down.
//!
//! Owner-only is keyed on the wrap node's own `origin_hash` (doctrine #3);
//! `--allow <origin>` widens it to specific peer origins. Mapping a whole root
//! identity to the origins of its delegated nodes is a later refinement — for
//! now a remote caller is admitted by listing its origin explicitly.

use std::path::Path;
use std::path::PathBuf;

use clap::Args;
use net_mcp::spec::Implementation;
use net_mcp::wrap::descriptor::{
    INVOCATION_SCOPE_ANYONE, INVOCATION_SCOPE_SAME_ROOT, VISIBILITY_OWNER_ONLY, VISIBILITY_PUBLIC,
};
use net_mcp::wrap::{
    check_public, CredentialOverride, DelegationAudit, DelegationGate, OwnerScope, PublicLimits,
    ServerPublisher, Substitutability, WrapConfig, WrapEnv,
};
use net_sdk::delegation::RevocationRegistry;
use net_sdk::identity::EntityId;
use tokio::sync::broadcast;

use crate::commands::aggregator::RemoteAttachArgs;
use crate::context::{
    build_attached_mesh, load_operator_identity, require_remote_attach_with_bind, resolve_profile,
};
use crate::error::{connection_failure, generic, invalid_args, sdk, CliError};
use crate::output::{emit_stream_row, OutputFormat};
use crate::parsers::parse_u64_flexible;

/// A `net-mesh wrap` output event, emitted through the `--output` pipeline like
/// every other command (`json` / `ndjson` / `yaml` / `table` / `text`). Wrap
/// is long-running, so it emits a stream: one `wrapped` event, then a
/// `tools_changed` / `server_exited` event per lifecycle transition.
#[derive(serde::Serialize)]
#[serde(tag = "event", rename_all = "snake_case")]
enum WrapEvent<'a> {
    /// The initial report: served + skipped tools, the announced
    /// visibility/scope, and any explicitly-widened caller origins.
    Wrapped {
        /// Live UDP bind, identity and Noise key. Never includes the PSK or seed.
        connection: ConnectionInfo,
        name: &'a str,
        tools: &'a [String],
        skipped: &'a [String],
        visibility: &'a str,
        /// The announced invocation-scope label — the baseline (the owning
        /// root identity). `--allow` widens the *local* enforcement beyond
        /// this without changing the announced label, so consumers must read
        /// `allowed_origins` too to know who may actually invoke.
        scope: &'a str,
        /// Peer origins explicitly admitted via `--allow`, on top of the owner
        /// scope. Empty unless the operator widened access — so the structured
        /// output states exactly who beyond same-root may invoke, rather than
        /// implying only same-root through the static `scope`.
        allowed_origins: &'a [u64],
        /// The user-root entity id (`--owner-root`) a delegation gate is
        /// anchored at, when enabled. Present iff delegated callers are admitted
        /// — so the structured output reflects that admission path too, not just
        /// the origin allowlist (`None`/omitted when no gate is configured).
        #[serde(skip_serializing_if = "Option::is_none")]
        delegation_root: Option<&'a str>,
        /// What strangers may use up, with `--public`.
        #[serde(skip_serializing_if = "Option::is_none")]
        limits: Option<Limits>,
    },
    /// The wrapped server changed its tool set; the mesh was reconciled.
    ToolsChanged {
        added: Vec<String>,
        removed: Vec<String>,
    },
    /// The wrapped server exited; capabilities were withdrawn.
    ServerExited,
}

#[derive(serde::Serialize)]
struct Limits {
    calls_per_minute: u32,
    calls_per_minute_per_caller: u32,
}

#[derive(serde::Serialize)]
struct ConnectionInfo {
    bind: String,
    node_id: String,
    node_pubkey: String,
    origin_hash: String,
}

#[derive(Args, Debug)]
pub struct WrapArgs {
    /// A short label for this wrapped server (shown in output; not a tool id).
    pub name: String,

    /// Start a standalone publisher without joining a peer. Requires a PSK;
    /// defaults to loopback bind. Rejects remote peer settings, including profile defaults.
    #[arg(long)]
    pub listen: bool,

    /// Force credential status to `credentialed` (upward — always allowed).
    #[arg(long, conflicts_with = "no_credentials")]
    pub credentialed: bool,

    /// Force credential status to `none` (downward — requires `--force`).
    #[arg(long)]
    pub no_credentials: bool,

    /// Confirm a downward `--no-credentials` override.
    #[arg(long)]
    pub force: bool,

    /// Declare the wrapped tools substitutable across providers (Phase 4).
    #[arg(long)]
    pub substitutable: bool,

    /// Environment variable for the wrapped server (`KEY=VALUE`, repeatable).
    /// Stays in the child process on this machine; never transits the mesh.
    #[arg(long = "env", value_name = "KEY=VALUE")]
    pub env: Vec<String>,

    /// Also admit this caller `origin_hash` (decimal or `0x`-hex, repeatable).
    /// Owner-only by default; widen for specific peers.
    #[arg(long = "allow", value_name = "ORIGIN")]
    pub allow: Vec<String>,

    /// Admit callers that present a valid delegation chain rooted at this user
    /// **root** entity id (32-byte ed25519 pubkey, 64 hex chars, optional `0x`).
    /// Unlike `--allow`, which names callers one by one, a delegated invoke is
    /// admitted only if it carries a chain rooted here AND a per-invoke
    /// signature by the chain's leaf — the admitted leaf (which gateway /
    /// subagent) is logged. Owner-scope still applies to callers with no chain.
    #[arg(long = "owner-root", value_name = "ENTITY_ID_HEX")]
    pub owner_root: Option<String>,

    /// Let anyone on the open mesh call these tools. They run as you, so a
    /// stranger can ask them for whatever they can reach here. Needs
    /// `--no-credentials --force`, and is refused for a server that is seen to
    /// hold a credential. The server gets a minimal environment; pass what
    /// else it needs with `--env`.
    #[arg(long, requires = "mesh", conflicts_with_all = ["allow", "owner_root", "credentialed"])]
    pub public: bool,

    /// Calls a minute that one caller of a `--public` tool gets.
    #[arg(long, value_name = "CALLS", requires = "public",
          default_value_t = PublicLimits::default().per_caller,
          value_parser = clap::value_parser!(u32).range(1..))]
    pub per_caller_limit: u32,

    /// Calls a minute that everybody together gets. Anyone can make another
    /// identity, so this is the limit that holds.
    #[arg(long, value_name = "CALLS", requires = "public",
          default_value_t = PublicLimits::default().total,
          value_parser = clap::value_parser!(u32).range(1..))]
    pub total_limit: u32,

    /// Path to the machine-shared delegation-revocation store the gate honors
    /// (default: the per-user shared file). A revocation written there — of a
    /// delegated gateway's access — takes effect on this running provider
    /// without a restart. Only meaningful with `--owner-root`.
    #[arg(long = "revocation-store", value_name = "PATH")]
    pub revocation_store: Option<PathBuf>,

    /// Operator identity file. Defaults to the profile's `identity`. Owner-only
    /// scoping keys on it, so a stable identity (not an ephemeral key) is
    /// required.
    #[arg(long)]
    pub identity: Option<PathBuf>,

    /// Run as the device enrolled in this state directory (as given to
    /// `join` / `up`): its identity, mesh PSK and the node it enrolled with,
    /// instead of `--identity` and a remote peer. `up` must not be running
    /// on it.
    #[arg(long, value_name = "DIR", group = "membership_state", conflicts_with_all = ["identity", "listen"])]
    pub joined: Option<PathBuf>,

    /// Run on an open mesh, joining it first if needed: the name of one joined
    /// before, or `<FILE or https:// address>#<ROOT_HEX>`. It has an identity
    /// of its own there, so it runs beside `net-mesh up --mesh`.
    #[arg(long, value_name = "MESH", group = "membership_state", conflicts_with_all = ["identity", "listen"])]
    pub mesh: Option<String>,

    /// Where `--mesh` keeps that identity, instead of a directory of its own
    /// for each `<NAME>`.
    #[arg(long, value_name = "DIR", requires = "mesh")]
    pub state_dir: Option<PathBuf>,

    /// Whom that device connects to.
    #[command(flatten)]
    pub joined_policy: crate::commands::joined::JoinedPolicyArgs,

    /// The mesh peer to join.
    #[command(flatten)]
    pub remote: RemoteAttachArgs,

    /// The stdio MCP server command + args, after `--`.
    #[arg(last = true, required = true, value_name = "COMMAND")]
    pub command: Vec<String>,
}

/// `name` as part of a directory name. The digest keeps apart two names that
/// differ only in what is replaced, or in case.
fn role_name(name: &str) -> String {
    let safe = |c: char| if c.is_ascii_alphanumeric() { c } else { '_' };
    let shown: String = name.chars().take(32).map(safe).collect();
    let digest = blake3::hash(name.as_bytes()).to_hex();
    format!("{shown}-{}", &digest[..8])
}

pub async fn run(
    args: WrapArgs,
    output: Option<OutputFormat>,
    config_path: Option<&Path>,
    profile_name: &str,
    deadline: Option<crate::deadline::Deadline>,
) -> Result<(), CliError> {
    let profile =
        crate::deadline::run_optional(deadline, resolve_profile(config_path, profile_name)).await?;

    let accepts = args.joined_policy.session_membership()?;
    let joined_peer = match &args.joined {
        Some(_) => crate::commands::joined::peer_override(&args.remote)?,
        None => None,
    };
    if args.mesh.is_some() {
        crate::commands::open_mesh::refuse_peer(&args.remote)?;
    }
    let listener = if args.listen {
        Some(resolve_listener(&profile, &args.remote)?)
    } else {
        None
    };
    let remote = if args.listen || args.joined.is_some() || args.mesh.is_some() {
        None
    } else {
        Some(require_remote_attach_with_bind(
            &profile,
            &args.remote,
            crate::context::DEFAULT_SERVICE_BIND,
            || {
                invalid_args(
                    "net-mesh wrap needs a mesh peer to join. Pass \
             --node-addr/--node-pubkey/--node-id/--psk-hex (or set them in your \
             profile) pointing at a running mesh node, or use --listen with --psk-hex.",
                )
            },
        )?)
    };

    if args.remote.inspect_target {
        let mut view = crate::target::inspect(
            &profile,
            &args.remote,
            args.identity.as_deref(),
            remote.as_ref(),
            "hosted_service",
        )
        .await?;
        if let Some((bind, _)) = &listener {
            view.listener_bind(
                bind.to_string(),
                if args.remote.bind.is_some() {
                    "flag"
                } else if profile.bind.is_some() {
                    "profile"
                } else {
                    "default"
                },
                if args.remote.psk_hex.is_some() {
                    "flag"
                } else {
                    "profile"
                },
            );
        }
        return view.emit(output);
    }

    let (program, prog_args) = args
        .command
        .split_first()
        .ok_or_else(|| invalid_args("the wrapped command after `--` is empty"))?;
    let envs = parse_env_pairs(&args.env)?;
    let credentials = resolve_credential_override(args.credentialed, args.no_credentials);
    if args.public {
        // Before anything is joined or started.
        let server = WrapEnv {
            program,
            args: prog_args,
            envs: &envs,
        };
        check_public(&server, credentials, args.force).map_err(|e| invalid_args(e.to_string()))?;
    }

    // A delegation gate must start from its revocation floors. Load the
    // configured store once, up front — before any mesh or child exists — and
    // refuse to start when it is unreadable or corrupt: a fresh gate's empty
    // registry would otherwise admit a chain the store revokes (CONSENT-03).
    // An absent store is an empty one (the first-run contract of
    // `RevocationStore::load`) and starts normally. Later reload failures
    // keep last-known floors inside the gate, which also refuses delegated
    // invokes until its own first load succeeds.
    //
    // A delegation gate never runs without a store: when neither
    // `--revocation-store` nor a per-user default path resolves, wrap refuses
    // rather than silently starting a gate with no revocation checking.
    //
    // The load is a blocking read + parse, so it runs on the blocking pool
    // and under the `--timeout` deadline like the rest of startup. The loaded
    // snapshot also seeds the gate (`with_initial_revocations`), so the
    // floors checked here are the floors the first invoke is judged by, even
    // if the file is removed or rolled back before that invoke.
    let revocation_store = match &args.owner_root {
        Some(_) => Some(
            args.revocation_store
                .clone()
                .or_else(net_sdk::revocation::default_revocation_store_path)
                .ok_or_else(|| {
                    invalid_args(
                        "net-mesh wrap: no revocation-store path could be resolved for the \
                         delegation gate (no per-user data directory); pass \
                         --revocation-store <PATH>",
                    )
                })?,
        ),
        None => None,
    };
    let initial_revocations = match &revocation_store {
        Some(p) => {
            let path = p.clone();
            let loaded = crate::deadline::run_optional(deadline, async move {
                tokio::task::spawn_blocking(move || {
                    net_sdk::revocation::RevocationStore::load(&path)
                })
                .await
                .map_err(|e| generic(format!("revocation store load task failed: {e}")))?
                .map_err(|e| {
                    generic(format!(
                        "net-mesh wrap: refusing to start the delegation gate: its revocation \
                         store could not be loaded ({e}). Without it, already-revoked delegation \
                         chains would be admitted. Repair the store, or point --revocation-store \
                         at the intended one."
                    ))
                })
            })
            .await?;
            Some(loaded)
        }
        None => None,
    };

    // Operator identity — owner-only keys on this node's origin. An enrolled
    // device (`--joined`) runs as its enrolled identity instead.
    let identity = match args.joined.is_some() || args.mesh.is_some() {
        true => None,
        false => {
            let identity_path = args
                .identity
                .as_deref()
                .or(profile.identity.as_deref())
                .ok_or_else(|| {
                    invalid_args(
                        "net-mesh wrap needs an operator identity: pass --identity <PATH> or set \
                         `identity = \"...\"` in your profile. Owner-only scoping keys on it, \
                         so an ephemeral key would admit nobody.",
                    )
                })?;
            Some(
                crate::deadline::run_optional(deadline, load_operator_identity(identity_path))
                    .await?,
            )
        }
    };
    let joined_bind = args
        .remote
        .bind
        .clone()
        .or(profile.bind.clone())
        .unwrap_or_else(|| crate::context::DEFAULT_SERVICE_BIND.to_string());

    // Build a mesh under that identity and join via the peer. `Arc` because
    // the publisher (and each publication) holds the mesh alongside us.
    let (mesh, _joined_guard) = crate::deadline::run_optional(deadline, async {
        if let Some(dir) = &args.joined {
            let (mesh, path, guard) =
                crate::commands::joined::attach(dir, &joined_bind, joined_peer.clone(), accepts)
                    .await?;
            eprintln!("net-mesh wrap: running as the enrolled device ({path} attach)");
            return Ok((mesh, Some(guard)));
        }
        if let Some(mesh) = &args.mesh {
            let (mesh, path, guard) = crate::commands::open_mesh::attach_role(
                mesh,
                args.state_dir.clone(),
                profile_name,
                &format!("wrap-{}", role_name(&args.name)),
                args.remote.bind.as_deref(),
                &args.joined_policy,
            )
            .await?;
            let members_only = mesh.node().node_authority().is_some();
            if args.public && members_only && !args.joined_policy.accept_non_members {
                return Err(invalid_args(
                    "this provider belongs to an organization and accepts its members only, so \
                     strangers cannot reach a --public tool; add --accept-non-members, or give \
                     it a --state-dir that no organization has adopted",
                ));
            }
            eprintln!("net-mesh wrap: running on the open mesh ({path} attach)");
            return Ok((mesh, Some(guard)));
        }
        let identity = identity.ok_or_else(|| invalid_args("wrap needs an operator identity"))?;
        if let Some((bind, psk)) = listener {
            let mesh = net_sdk::MeshBuilder::new(&bind.to_string(), &psk)
                .map_err(|e| connection_failure(format!("listener configuration: {e}")))?
                .identity(identity)
                .build()
                .await
                .map_err(|e| connection_failure(format!("listener startup: {e}")))?;
            mesh.start()
                .map_err(|e| connection_failure(format!("listener startup: {e}")))?;
            Ok((mesh, None))
        } else if let Some(remote) = remote.as_ref() {
            Ok((build_attached_mesh(Some(identity), remote).await?, None))
        } else {
            Err(invalid_args("wrap needs --listen or a remote peer"))
        }
    })
    .await?;
    let mesh = std::sync::Arc::new(mesh);

    // Parse the rest of the operator's intent.
    let allow = parse_allow_origins(&args.allow)?;

    let mut config = WrapConfig::owner_only(
        Implementation {
            name: format!("net-wrap/{}", args.name),
            version: env!("CARGO_PKG_VERSION").to_string(),
        },
        mesh.origin_hash(),
    );
    config.credential_override = credentials;
    config.force = args.force;
    config.substitutability = if args.substitutable {
        Substitutability::ProviderEquivalent
    } else {
        Substitutability::ProviderLocal
    };
    if args.public {
        config.scope = OwnerScope::public(PublicLimits {
            per_caller: args.per_caller_limit,
            total: args.total_limit,
            ..PublicLimits::default()
        });
        eprintln!(
            "net-mesh wrap: anyone on this mesh can call these tools, and they run as you \
             ({} calls a minute, {} from one caller)",
            args.total_limit, args.per_caller_limit
        );
    }
    // Widen the local enforcement scope by ref so the origins remain available
    // to report in the output event below.
    for &origin in &allow {
        config.scope.allow(origin);
    }

    // Optional delegation gate (Phase 3): admit callers presenting a chain
    // rooted at the given user root + a per-invoke leaf signature, and log the
    // admitted leaf. A fresh revocation registry — cross-process revocation
    // propagation to the provider is a follow-up (the gate structure supports
    // it via `RevocationRegistry`).
    if let Some(owner_root_hex) = &args.owner_root {
        let owner_root = parse_owner_root(owner_root_hex)?;
        let mut gate = DelegationGate::new(
            owner_root,
            std::sync::Arc::new(RevocationRegistry::new()),
            // The audience a delegated invoke must be signed for
            // (DELEGATION-01).
            mesh.node_id(),
        )
        .with_audit(std::sync::Arc::new(|a: &DelegationAudit| {
            // Diagnostics on stderr, off the structured stdout stream.
            eprintln!(
                "net-mesh wrap: delegated invoke admitted — tool={} leaf={} root={}",
                a.tool,
                hex::encode(a.leaf.as_bytes()),
                hex::encode(a.root.as_bytes()),
            );
        }));
        // Honor a machine-shared revocation store so an operator can revoke a
        // gateway's access without restarting this provider. Falls back to the
        // per-user default path when the flag is omitted.
        let rev_path = revocation_store.clone();
        if let Some(p) = &rev_path {
            gate = gate.with_revocation_store(p.clone());
        }
        if let Some(store) = &initial_revocations {
            gate = gate.with_initial_revocations(store);
        }
        config.delegation = Some(std::sync::Arc::new(gate));
        eprintln!(
            "net-mesh wrap: delegation gate enabled (owner root {owner_root_hex}); \
             chain-rooted callers are verified + audited{}",
            rev_path
                .map(|p| format!("; revocations honored from {}", p.display()))
                .unwrap_or_default()
        );
    }

    let publisher = ServerPublisher::new(std::sync::Arc::clone(&mesh));
    // Expiry drops the in-progress client (kill_on_drop child) and any local
    // serve handles. Do not apply this startup budget to refresh or lifetime.
    let mut publication = crate::deadline::run_optional(deadline, async {
        publisher
            .publish_server(program, prog_args, &envs, config)
            .await
            .map_err(|e| sdk(format!("wrap failed: {e}")))
    })
    .await?;

    // Report what was wrapped through the `--output` pipeline. Wrap streams
    // (report + lifecycle events), so it resolves the stream format.
    let fmt = OutputFormat::resolve_stream(output);
    emit_stream_row(
        fmt,
        &WrapEvent::Wrapped {
            connection: ConnectionInfo {
                bind: mesh.local_addr().to_string(),
                node_id: format!("0x{:016x}", mesh.node_id()),
                node_pubkey: hex::encode(mesh.public_key()),
                origin_hash: format!("0x{:016x}", mesh.origin_hash()),
            },
            name: &args.name,
            tools: publication.tools(),
            skipped: publication.skipped_tools(),
            visibility: match args.public {
                true => VISIBILITY_PUBLIC,
                false => VISIBILITY_OWNER_ONLY,
            },
            scope: match args.public {
                true => INVOCATION_SCOPE_ANYONE,
                false => INVOCATION_SCOPE_SAME_ROOT,
            },
            allowed_origins: &allow,
            delegation_root: args.owner_root.as_deref(),
            limits: args.public.then_some(Limits {
                calls_per_minute: args.total_limit,
                calls_per_minute_per_caller: args.per_caller_limit,
            }),
        },
    )
    .map_err(|e| generic(format!("write output: {e}")))?;

    // Serve until Ctrl-C, refreshing whenever the wrapped server changes its
    // tool set (`tools/list_changed`) so bridged descriptors stay current.
    let mut changed = publication.client().subscribe_list_changed();
    // A separate Arc so the `closed()` select branch doesn't borrow
    // `publication` (which `refresh` borrows mutably in another branch's body).
    let client = std::sync::Arc::clone(publication.client());
    let server_exited = loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => break false,
            // The wrapped server exited (clean or crash) — withdraw and stop.
            _ = client.closed() => break true,
            recv = changed.recv() => match recv {
                // A change (or a lagged signal) — reconcile the mesh.
                Ok(()) | Err(broadcast::error::RecvError::Lagged(_)) => {
                    match publication.refresh().await {
                        Ok(delta) if !delta.is_empty() => {
                            let _ = emit_stream_row(
                                fmt,
                                &WrapEvent::ToolsChanged {
                                    added: delta.added,
                                    removed: delta.removed,
                                },
                            );
                        }
                        Ok(_) => {}
                        // Diagnostics stay on stderr, off the structured stdout stream.
                        Err(e) => eprintln!("refresh failed: {e}"),
                    }
                }
                // Broadcast channel closed (client dropped) — stop.
                Err(broadcast::error::RecvError::Closed) => break false,
            },
        }
    };

    if server_exited {
        // Withdraw the publication so peers stop advertising tools whose
        // handlers are about to drop. Log a failure (stderr, off the
        // structured stdout stream) rather than swallowing it — otherwise a
        // stale announcement could linger with no live backing handler and no
        // diagnostic. Mirrors the refresh path.
        if let Err(e) = publication.withdraw().await {
            eprintln!("withdrawing capabilities on server exit failed: {e}");
        }
        let _ = emit_stream_row(fmt, &WrapEvent::ServerExited);
    } else {
        // Ctrl-C: the whole node is going down, so the announcement dies with
        // it — dropping the publication stops the services and the child.
        drop(publication);
    }
    drop(publisher);
    match std::sync::Arc::try_unwrap(mesh) {
        Ok(mesh) => {
            mesh.shutdown().await.ok();
        }
        Err(_) => {
            // A lingering Arc<Mesh> clone means the graceful shutdown is
            // skipped; say so rather than exit silently (process teardown
            // still reclaims it).
            eprintln!("note: mesh still has other references at exit; skipping graceful shutdown");
        }
    }
    Ok(())
}

// Identity loading and mesh attachment are shared with `net-mesh mcp serve` — see
// `context::load_operator_identity` and `context::build_attached_mesh`.

fn resolve_listener(
    profile: &crate::config::Profile,
    args: &RemoteAttachArgs,
) -> Result<(std::net::SocketAddr, [u8; 32]), CliError> {
    crate::context::validate_endpoint(profile)?;
    if args.node_addr.is_some()
        || args.node_pubkey.is_some()
        || args.remote_node_id.is_some()
        || profile.node_addr.is_some()
        || profile.node_pubkey.is_some()
        || profile.node_id.is_some()
    {
        return Err(invalid_args("--listen conflicts with remote peer settings; use a profile without node_addr/node_pubkey/node_id"));
    }
    // Bind and PSK literals parse through the same helpers as the attach
    // path (`context::parse_bind_literal` / `context::parse_psk_hex`): one
    // malformed literal is one exit-code class on every verb (review
    // finding 7 — these used to be a second copy and had drifted).
    let bind = crate::context::parse_bind_literal(
        args.bind
            .as_deref()
            .or(profile.bind.as_deref())
            .unwrap_or("127.0.0.1:0"),
    )?;
    let psk = crate::context::parse_psk_hex(
        args.psk_hex
            .as_deref()
            .or(profile.psk_hex.as_deref())
            .ok_or_else(|| invalid_args("--listen requires --psk-hex or profile psk_hex"))?,
    )?;
    Ok((bind, psk))
}

/// Parse `KEY=VALUE` env pairs.
fn parse_env_pairs(raw: &[String]) -> Result<Vec<(String, String)>, CliError> {
    raw.iter()
        .map(|kv| {
            kv.split_once('=')
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .ok_or_else(|| invalid_args(format!("--env {kv:?} must be KEY=VALUE")))
        })
        .collect()
}

/// Parse `--allow` origin hashes (decimal or `0x`-hex).
fn parse_allow_origins(raw: &[String]) -> Result<Vec<u64>, CliError> {
    raw.iter()
        .map(|s| parse_u64_flexible(s).map_err(|e| invalid_args(format!("--allow {s:?}: {e}"))))
        .collect()
}

/// Parse `--owner-root` — a 32-byte ed25519 entity id as 64 hex chars (optional
/// `0x` prefix).
fn parse_owner_root(raw: &str) -> Result<EntityId, CliError> {
    let trimmed = raw
        .strip_prefix("0x")
        .or_else(|| raw.strip_prefix("0X"))
        .unwrap_or(raw);
    let bytes = hex::decode(trimmed)
        .map_err(|e| invalid_args(format!("--owner-root: invalid hex: {e}")))?;
    let arr: [u8; 32] = bytes.as_slice().try_into().map_err(|_| {
        invalid_args(format!(
            "--owner-root must be 32 bytes (64 hex chars), got {}",
            bytes.len()
        ))
    })?;
    Ok(EntityId::from_bytes(arr))
}

/// Resolve the credential override from the two flags (upward beats detect;
/// downward is validated later against `--force`).
fn resolve_credential_override(credentialed: bool, no_credentials: bool) -> CredentialOverride {
    if credentialed {
        CredentialOverride::Credentialed
    } else if no_credentials {
        CredentialOverride::NoCredentials
    } else {
        CredentialOverride::Detect
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn env_pairs_parse_and_reject_missing_equals() {
        let ok = parse_env_pairs(&["A=1".to_string(), "B=x=y".to_string()]).unwrap();
        assert_eq!(
            ok,
            vec![("A".into(), "1".into()), ("B".into(), "x=y".into())]
        );
        assert!(parse_env_pairs(&["nope".to_string()]).is_err());
    }

    #[test]
    fn owner_root_parses_64_hex_and_rejects_bad_input() {
        // A valid 32-byte id round-trips (with and without the 0x prefix).
        let id = net_sdk::Identity::generate();
        let hexed = hex::encode(id.entity_id().as_bytes());
        assert_eq!(
            parse_owner_root(&hexed).unwrap().as_bytes(),
            id.entity_id().as_bytes()
        );
        assert_eq!(
            parse_owner_root(&format!("0x{hexed}")).unwrap().as_bytes(),
            id.entity_id().as_bytes()
        );
        assert_eq!(
            parse_owner_root(&format!("0X{hexed}")).unwrap().as_bytes(),
            id.entity_id().as_bytes()
        );
        // Wrong length and non-hex are rejected.
        assert!(parse_owner_root("deadbeef").is_err());
        assert!(parse_owner_root(&"zz".repeat(32)).is_err());
    }

    #[test]
    fn allow_origins_parse_decimal_and_hex() {
        let got = parse_allow_origins(&["7".to_string(), "0x2a".to_string()]).unwrap();
        assert_eq!(got, vec![7, 42]);
        assert!(parse_allow_origins(&["nan".to_string()]).is_err());
    }

    #[test]
    fn credential_override_precedence() {
        assert_eq!(
            resolve_credential_override(true, false),
            CredentialOverride::Credentialed
        );
        assert_eq!(
            resolve_credential_override(false, true),
            CredentialOverride::NoCredentials
        );
        assert_eq!(
            resolve_credential_override(false, false),
            CredentialOverride::Detect
        );
    }

    fn wrapped_event(allow: &[u64]) -> serde_json::Value {
        let tools = vec!["echo".to_string()];
        let skipped: Vec<String> = Vec::new();
        serde_json::to_value(WrapEvent::Wrapped {
            connection: test_connection(),
            name: "gh",
            tools: &tools,
            skipped: &skipped,
            visibility: "owner_only",
            scope: "same_root_identity",
            allowed_origins: allow,
            delegation_root: None,
            limits: None,
        })
        .unwrap()
    }

    #[test]
    fn wrapped_event_reports_the_delegation_root_when_a_gate_is_enabled() {
        let tools = vec!["echo".to_string()];
        let skipped: Vec<String> = Vec::new();
        let root_hex = "aa".repeat(32);
        let v = serde_json::to_value(WrapEvent::Wrapped {
            connection: test_connection(),
            name: "gh",
            tools: &tools,
            skipped: &skipped,
            visibility: "owner_only",
            scope: "same_root_identity",
            allowed_origins: &[],
            delegation_root: Some(&root_hex),
            limits: None,
        })
        .unwrap();
        // The delegation admission path is reported alongside the origin allowlist.
        assert_eq!(v["delegation_root"], root_hex);
        // With no gate, the field is omitted entirely (not serialized as null).
        assert!(wrapped_event(&[]).get("delegation_root").is_none());
    }

    #[test]
    fn wrapped_event_reports_widened_allow_origins() {
        // With `--allow`, the widened origins appear in the structured output,
        // so a consumer isn't misled by the static `scope` into assuming only
        // same-root callers are permitted.
        let v = wrapped_event(&[7, 42]);
        assert_eq!(v["event"], "wrapped");
        assert_eq!(v["scope"], "same_root_identity");
        assert_eq!(v["allowed_origins"], serde_json::json!([7, 42]));
    }

    #[test]
    fn wrapped_event_default_scope_is_same_root_only() {
        // No `--allow`: an empty list is the honest "same-root only" case.
        let v = wrapped_event(&[]);
        assert_eq!(v["allowed_origins"], serde_json::json!([]));
    }

    fn test_connection() -> ConnectionInfo {
        ConnectionInfo {
            bind: "127.0.0.1:1234".into(),
            node_id: "0x01".into(),
            node_pubkey: "ab".repeat(32),
            origin_hash: "0x02".into(),
        }
    }
}
