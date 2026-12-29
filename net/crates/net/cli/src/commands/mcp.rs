//! `net-mesh mcp serve` — expose the mesh's capabilities to a local MCP host as a
//! stdio MCP server (`MCP_BRIDGE_PLAN.md` Phase 2, demand side).
//!
//! The mirror of `net-mesh wrap`: where `wrap` publishes a local MCP server's tools
//! onto the mesh, `serve` runs a stdio MCP **server** that a host (Claude
//! Code, Cursor, …) spawns and speaks JSON-RPC to. It answers with the `net_*`
//! meta-tools that search / describe / invoke capabilities discovered across
//! the mesh, backed by [`net_mcp::serve::MeshGateway`] over a joined node.
//!
//! **stdout is the MCP transport.** The shim owns stdout for JSON-RPC, so this
//! command does *not* emit through the CLI `--output` pipeline — that would
//! corrupt the protocol stream. All operator diagnostics go to stderr (the
//! tracing writer); the meta-tool responses carry the plan's product failure
//! strings back to the host in-band.
//!
//! Owner-scoped wrapped tools admit callers by `origin_hash`, which is derived
//! from the operator *identity*, not the node — so running `net-mesh mcp serve`
//! under the same identity as `net-mesh wrap` makes those tools invocable with no
//! explicit allow. A different identity would need the wrap side to `--allow`
//! this shim's origin.

use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use clap::{Args, Subcommand};
use net_mcp::serve::{MeshGateway, Shim, MSG_NO_DAEMON};
// Consent + pins come from the SDK directly (MCP_BRIDGE_SDK_PLAN.md P0):
// they graduated out of the bridge, and the CLI consuming them here is what
// keeps the SDK surface proven daily. The shim honors the same store.
use net_sdk::consent::{CapabilityId, ConsentPolicy};
use net_sdk::pins::{PinState, PinStore};
use serde::Serialize;
use tokio::io::BufReader;

use crate::commands::aggregator::RemoteAttachArgs;
use crate::context::{
    build_attached_mesh, load_operator_identity, require_remote_attach_with_bind, resolve_profile,
};
use crate::error::{generic, invalid_args, CliError};
use crate::prelude::{emit_value, OutputFormat};

#[derive(Subcommand, Debug)]
pub enum McpCommand {
    /// Run a stdio MCP server exposing the mesh's capabilities as meta-tools.
    Serve(Box<ServeArgs>),
    /// Approve / reject / list capability pins (local client consent).
    #[command(subcommand)]
    Pin(PinCommand),
}

#[derive(Subcommand, Debug)]
pub enum PinCommand {
    /// Approve a pin so the shim may invoke the capability (out-of-band
    /// consent — this is the step the model cannot perform for itself).
    Approve(PinIdArgs),
    /// Reject / remove a pin.
    Reject(PinIdArgs),
    /// List pins and their state (pending / approved).
    List(PinListArgs),
}

#[derive(Args, Debug)]
pub struct PinIdArgs {
    /// Report the pin-store path without reading or changing consent state.
    #[arg(long)]
    pub inspect_target: bool,
    /// The capability id, as `provider/capability` (from a search result).
    pub cap_id: String,

    /// Pin-store file. Defaults to the per-user store `net-mesh mcp serve` reads.
    #[arg(long = "pin-store", value_name = "PATH")]
    pub pin_store: Option<PathBuf>,
}

#[derive(Args, Debug)]
pub struct PinListArgs {
    /// Report the pin-store path without reading its contents.
    #[arg(long)]
    pub inspect_target: bool,
    /// Pin-store file. Defaults to the per-user store `net-mesh mcp serve` reads.
    #[arg(long = "pin-store", value_name = "PATH")]
    pub pin_store: Option<PathBuf>,
}

#[derive(Args, Debug)]
pub struct ServeArgs {
    /// Operator identity file (`seed_hex = "..."`). Owner-scoped wrapped tools
    /// admit callers by origin, so run this under the same identity as your
    /// `net-mesh wrap` side to invoke them without an explicit allow.
    #[arg(long)]
    pub identity: Option<PathBuf>,

    /// Pre-approve a credentialed / external / unknown capability for
    /// invocation (repeatable), as `provider/capability`. Without this a
    /// spicy capability is search/describe-only until pinned.
    #[arg(long = "allow-capability", value_name = "PROVIDER/CAP")]
    pub allow_capability: Vec<String>,

    /// Pin-store file. Defaults to the per-user store the `net-mesh mcp pin` verbs
    /// write; an approved pin there admits its capability.
    #[arg(long = "pin-store", value_name = "PATH")]
    pub pin_store: Option<PathBuf>,

    /// Trust equivalent providers: collapse a capability offered by several
    /// mesh nodes into one and fail invoke/describe over between them (Phase 4).
    /// OFF by default — equivalence is proven only from wire-declared attributes
    /// a peer controls, so on a multi-identity mesh this would let a peer that
    /// forged a matching contract stand in for your provider. Enable only when
    /// every mesh peer is your own / trusted.
    #[arg(long = "trust-equivalent-providers")]
    pub trust_equivalent_providers: bool,

    /// Run as the device enrolled in this state directory (as given to
    /// `join` / `up`): its identity, mesh PSK and the node it enrolled with,
    /// instead of `--identity` and a remote peer. `up` must not be running
    /// on it.
    #[arg(
        long,
        value_name = "DIR",
        group = "membership_state",
        conflicts_with = "identity"
    )]
    pub joined: Option<PathBuf>,

    /// Run on an open mesh, joining it first if needed: the name of one joined
    /// before, or `<FILE or https:// address>#<ROOT_HEX>`. It has an identity
    /// of its own there, so it runs beside `net-mesh up --mesh`.
    #[arg(
        long,
        value_name = "MESH",
        group = "membership_state",
        conflicts_with = "identity"
    )]
    pub mesh: Option<String>,

    /// Where `--mesh` keeps that identity, instead of a directory of its own
    /// for `mcp serve`; a second one at the same time needs it.
    #[arg(long, value_name = "DIR", requires = "mesh")]
    pub state_dir: Option<PathBuf>,

    /// Whom that device connects to.
    #[command(flatten)]
    pub joined_policy: crate::commands::joined::JoinedPolicyArgs,

    /// The mesh peer to join.
    #[command(flatten)]
    pub remote: RemoteAttachArgs,
}

pub async fn run(
    cmd: McpCommand,
    output: Option<OutputFormat>,
    config_path: Option<&Path>,
    profile_name: &str,
    deadline: Option<crate::deadline::Deadline>,
) -> Result<(), CliError> {
    match cmd {
        // Ordinary `serve` ignores `output`: stdout is MCP JSON-RPC traffic.
        // Explicit inspection exits before protocol startup and, like `pin`,
        // uses the ordinary one-shot output pipeline.
        McpCommand::Serve(args) => {
            run_serve(*args, output, config_path, profile_name, deadline).await
        }
        McpCommand::Pin(cmd) => run_pin(cmd, output, config_path, profile_name).await,
    }
}

async fn run_serve(
    args: ServeArgs,
    output: Option<OutputFormat>,
    config_path: Option<&Path>,
    profile_name: &str,
    deadline: Option<crate::deadline::Deadline>,
) -> Result<(), CliError> {
    let profile =
        crate::deadline::run_optional(deadline, resolve_profile(config_path, profile_name)).await?;

    // A mesh peer to join — the running node this shim reads capabilities from
    // and routes invocations through. Without one there is nothing to serve.
    // An enrolled device (`--joined`) takes it, and its identity, from the join.
    if let Some(dir) = &args.joined {
        let peer = crate::commands::joined::peer_override(&args.remote)?;
        let accepts = args.joined_policy.session_membership()?;
        let bind = args
            .remote
            .bind
            .clone()
            .or(profile.bind.clone())
            .unwrap_or_else(|| crate::context::DEFAULT_SERVICE_BIND.to_string());
        let (mesh, _path, guard) = crate::deadline::run_optional(
            deadline,
            crate::commands::joined::attach(dir, &bind, peer, accepts),
        )
        .await?;
        let mesh = Arc::new(mesh);
        let shim = build_shim(&args, &mesh)?;
        return serve_shim(mesh, shim, Some(guard)).await;
    }
    if let Some(mesh) = &args.mesh {
        crate::commands::open_mesh::refuse_peer(&args.remote)?;
        let accepts = args.joined_policy.session_membership()?;
        let (mesh, _path, guard) = crate::deadline::run_optional(
            deadline,
            crate::commands::open_mesh::attach_role(
                mesh,
                args.state_dir.clone(),
                profile_name,
                "mcp",
                args.remote.bind.as_deref(),
                accepts,
            ),
        )
        .await?;
        let mesh = Arc::new(mesh);
        let shim = build_shim(&args, &mesh)?;
        return serve_shim(mesh, shim, Some(guard)).await;
    }
    let remote = require_remote_attach_with_bind(
        &profile,
        &args.remote,
        crate::context::DEFAULT_SERVICE_BIND,
        || generic(MSG_NO_DAEMON),
    )?;
    if args.remote.inspect_target {
        return crate::target::inspect(
            &profile,
            &args.remote,
            args.identity.as_deref(),
            Some(&remote),
            "hosted_service",
        )
        .await?
        .emit(output);
    }

    let (mesh, shim) = crate::deadline::run_optional(deadline, async {
        // Operator identity — the shim's origin (and thus which owner-scoped tools
        // admit it) derives from it.
        let identity_path = args
            .identity
            .as_deref()
            .or(profile.identity.as_deref())
            .ok_or_else(|| {
                invalid_args(
                    "net-mesh mcp serve needs an operator identity: pass --identity <PATH> or set \
                 `identity = \"...\"` in your profile. Wrapped tools admit callers by origin, \
                 so use the same identity as your `net-mesh wrap` side (or have it `--allow` this \
                 shim's origin).",
                )
            })?;
        let identity = load_operator_identity(identity_path).await?;

        let mesh = build_attached_mesh(Some(identity), &remote).await?;
        let mesh = Arc::new(mesh);
        let shim = build_shim(&args, &mesh)?;
        Ok((mesh, shim))
    })
    .await?;
    serve_shim(mesh, shim, None).await
}

/// The shim over `mesh`: consent seeded from `--allow-capability`, the pin
/// store, and the equivalent-provider policy.
fn build_shim(args: &ServeArgs, mesh: &Arc<net_sdk::Mesh>) -> Result<Shim<MeshGateway>, CliError> {
    let mut consent = ConsentPolicy::new();
    for raw in &args.allow_capability {
        let id = CapabilityId::parse(raw)
            .map_err(|e| invalid_args(format!("--allow-capability {raw:?}: {e}")))?;
        consent.allow(id);
    }
    let gateway = MeshGateway::new(Arc::clone(mesh))
        .trust_equivalent_providers(args.trust_equivalent_providers);
    Ok(Shim::new(gateway)
        .with_consent(consent)
        .with_pin_store(resolve_pin_store(args.pin_store.as_deref())?))
}

/// Serve MCP on stdio until EOF or Ctrl-C, then shut the mesh down. An
/// enrolled device's join store (`joined`) is held until the very end.
async fn serve_shim(
    mesh: Arc<net_sdk::Mesh>,
    shim: Shim<MeshGateway>,
    joined: Option<crate::commands::joined::JoinedGuard>,
) -> Result<(), CliError> {
    // Startup budget ends here. Protocol input and service lifetime are not
    // bounded by --timeout; an idle host must not lose its running listener.
    // Serve until the host closes stdin (EOF) or the operator hits Ctrl-C.
    let reader = BufReader::new(tokio::io::stdin());
    let writer = tokio::io::stdout();
    // Capture the outcome, then run cleanup *unconditionally* — a serve-loop
    // error must not skip the graceful mesh shutdown via an early `?`.
    let serve_result = tokio::select! {
        r = shim.serve(reader, writer) => r,
        _ = tokio::signal::ctrl_c() => Ok(()),
    };

    // Reclaim the mesh — the shim + gateway held the other `Arc` and are now
    // dropped — and shut it down. If a stray reference lingers, fall back to a
    // best-effort drop.
    if let Ok(mesh) = Arc::try_unwrap(mesh) {
        mesh.shutdown().await.ok();
    }

    drop(joined);
    serve_result.map_err(|e| generic(format!("mcp serve loop: {e}")))?;
    Ok(())
}

/// Resolve the pin-store path: the explicit `--pin-store`, else the per-user
/// default (`<local data>/net-mesh/mcp-pins.json`). The shim and the pin verbs
/// resolve the same default so they read and write one shared file.
fn resolve_pin_store(override_: Option<&Path>) -> Result<PathBuf, CliError> {
    if let Some(p) = override_ {
        return Ok(p.to_path_buf());
    }
    // The one resolver, in the SDK — so the CLI, the shim, and any SDK client
    // (e.g. a Hermes plugin) converge on the same machine-shared file.
    net_sdk::pins::default_pin_store_path().ok_or_else(|| {
        generic(
            "could not determine a per-user data directory for the pin store; \
             pass --pin-store <PATH>",
        )
    })
}

/// One `pin approve` / `pin reject` result row.
#[derive(Serialize)]
struct PinMutation {
    cap_id: String,
    action: &'static str,
    /// Whether this changed the stored state (an already-approved approve, or a
    /// reject of an absent pin, reports `false`).
    changed: bool,
    store: String,
}

/// One `pin list` row.
#[derive(Serialize)]
struct PinRow {
    cap_id: String,
    state: &'static str,
}

async fn run_pin(
    mut cmd: PinCommand,
    output: Option<OutputFormat>,
    config_path: Option<&Path>,
    profile_name: &str,
) -> Result<(), CliError> {
    let (store, inspect) = match &mut cmd {
        PinCommand::Approve(args) | PinCommand::Reject(args) => {
            (&mut args.pin_store, args.inspect_target)
        }
        PinCommand::List(args) => (&mut args.pin_store, args.inspect_target),
    };
    let source = if store.is_some() { "flag" } else { "default" };
    let path = resolve_pin_store(store.as_deref())?;
    if inspect {
        let profile = crate::context::resolve_profile(config_path, profile_name).await?;
        let mut view = crate::target::TargetInspection::local(&profile, "persistent_store");
        view.store = Some(path);
        view.provenance("store", source);
        return view.emit(output);
    }
    *store = Some(path);
    match cmd {
        PinCommand::Approve(args) => pin_mutate(args, output, "approved").await,
        PinCommand::Reject(args) => pin_mutate(args, output, "rejected").await,
        PinCommand::List(args) => pin_list(args, output).await,
    }
}

/// Approve or reject a pin. Approval is the out-of-band consent step the model
/// cannot perform — it moves a pending request to approved (or pre-approves a
/// capability that has no request yet).
async fn pin_mutate(
    args: PinIdArgs,
    output: Option<OutputFormat>,
    action: &'static str,
) -> Result<(), CliError> {
    let id = CapabilityId::parse(&args.cap_id)
        .map_err(|e| invalid_args(format!("cap id {:?}: {e}", args.cap_id)))?;
    let path = resolve_pin_store(args.pin_store.as_deref())?;
    // Locked load→modify→save so a concurrent shim / pin invocation can't
    // clobber this operator decision.
    let changed = PinStore::mutate(path.clone(), |store| match action {
        "approved" => store.approve(&id),
        _ => store.remove(&id),
    })
    .await
    .map_err(|e| generic(format!("update pin store: {e}")))?;
    let row = PinMutation {
        cap_id: id.display(),
        action,
        changed,
        store: path.display().to_string(),
    };
    emit_value(OutputFormat::resolve_oneshot(output), &row)
        .map_err(|e| generic(format!("write output: {e}")))?;
    Ok(())
}

async fn pin_list(args: PinListArgs, output: Option<OutputFormat>) -> Result<(), CliError> {
    let path = resolve_pin_store(args.pin_store.as_deref())?;
    let store = PinStore::load(&path)
        .await
        .map_err(|e| generic(format!("load pin store: {e}")))?;
    let rows: Vec<PinRow> = store
        .list()
        .into_iter()
        .map(|(id, state)| PinRow {
            cap_id: id.display(),
            state: match state {
                PinState::Approved => "approved",
                PinState::Pending => "pending",
            },
        })
        .collect();
    emit_value(OutputFormat::resolve_oneshot(output), &rows)
        .map_err(|e| generic(format!("write output: {e}")))?;
    Ok(())
}

// Identity loading and mesh attachment are shared with `net-mesh wrap` — see
// `context::load_operator_identity` and `context::build_attached_mesh`.
