//! `net-mesh cap (show|query|nodes|announce)` — capability advertisement
//! and discovery from the local snapshot, plus offline compose-and-sign
//! for v0.4 capability-auth (see `docs/internal/plans/CAPABILITY_AUTH_PLAN.md`).
//!
//! `show` / `query` / `nodes` read `DeckClient::status()` and filter
//! the snapshot's per-peer `capability_set`. `announce` builds a
//! signed [`CapabilityAnnouncement`] with the supplied allow-lists
//! and emits the JSON bytes to stdout (or `--out`); the operator
//! ships those bytes through any pub/sub path that calls
//! `CapabilityIndex::index` on receipt. Direct broadcast through
//! the CLI is deferred until the SDK exposes a mesh handle on the
//! daemon runtime — that's tracked separately and doesn't block
//! the operator from issuing announcements today.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use clap::{Args, Subcommand};
use net_sdk::capabilities::{
    CapabilityAnnouncement, CapabilityGroupId as GroupId, CapabilitySet,
    CapabilitySubnetId as SubnetId, CapabilityTagError, Tag, MAX_ALLOW_LIST_LEN,
    MAX_ANNOUNCEMENT_WIRE_BYTES, RESERVED_PREFIXES,
};
use net_sdk::service_descriptor::AnnouncedService;
use serde::Serialize;

use crate::commands::org::{publish_beside, refuse_aliased_paths, SeedArtifact};
use crate::context::{load_identity_keypair, resolve_profile, CliContext};
use crate::error::{generic, invalid_args, CliError};
use crate::prelude::{emit_value, OutputFormat};

#[derive(Subcommand, Debug)]
pub enum CapCommand {
    /// Show capabilities for the local node (default) or a
    /// specific peer via `--node`.
    Show(ShowArgs),
    /// Find nodes whose advertised capability set contains
    /// every supplied tag.
    Query(QueryArgs),
    /// List every (node, capabilities) tuple known to the local
    /// capability index.
    Nodes(NodesArgs),
    /// Build a signed `CapabilityAnnouncement` with the supplied
    /// allow-lists and emit the JSON bytes to stdout (or `--out`).
    ///
    /// Revocation: re-run with a tighter `--allow-node` /
    /// `--allow-subnet` / `--allow-group` set + a bumped
    /// `--version`; the new bytes supersede the old at any
    /// receiver that folds them. There is no separate `revoke`
    /// verb — that's the locked design (see
    /// `docs/internal/plans/CAPABILITY_AUTH_PLAN.md` §"Locked design points").
    Announce(AnnounceArgs),
}

#[derive(Args, Debug)]
pub struct ShowArgs {
    #[command(flatten)]
    pub scope: super::scope::InspectableLocalScope,

    /// Peer node id. Defaults to the local node configured by
    /// `--node`.
    #[arg(long, value_name = "PEER_NODE")]
    pub peer: Option<u64>,

    #[arg(long)]
    pub identity: Option<PathBuf>,

    #[arg(long, default_value_t = crate::prelude::DEFAULT_SUPERVISOR_NODE)]
    pub node: u64,
}

#[derive(Args, Debug)]
pub struct QueryArgs {
    #[command(flatten)]
    pub scope: super::scope::InspectableLocalScope,

    /// One or more required tags. A node matches when its
    /// advertised capability set contains every tag listed.
    #[arg(long = "tag", required = true, num_args = 1.., value_name = "TAG")]
    pub tags: Vec<String>,

    #[arg(long)]
    pub identity: Option<PathBuf>,

    #[arg(long, default_value_t = crate::prelude::DEFAULT_SUPERVISOR_NODE)]
    pub node: u64,
}

#[derive(Args, Debug)]
pub struct NodesArgs {
    #[command(flatten)]
    pub scope: super::scope::InspectableLocalScope,

    #[arg(long)]
    pub identity: Option<PathBuf>,

    #[arg(long, default_value_t = crate::prelude::DEFAULT_SUPERVISOR_NODE)]
    pub node: u64,
}

#[derive(Args, Debug)]
pub struct AnnounceArgs {
    /// Inspect signer/output selection without signing or emitting an announcement.
    #[arg(long)]
    pub inspect_target: bool,
    /// One or more capability tags to carry on the announcement
    /// (e.g. `nrpc:my-service`, `dataforts.blob.overflow`).
    ///
    /// Reserved-prefix tags ([`RESERVED_PREFIXES`] — `causal:` /
    /// `dataforts:` / `fork-of:` / `heat:` / `scope:`) are REJECTED:
    /// the command fails with an invalid-argument error rather than
    /// emitting an announcement that silently omits them. This differs
    /// from `CapabilitySet::add_tag`, which warns and drops — that path
    /// has a set to return, this one can still refuse to sign.
    ///
    /// Scope in particular cannot be set here. Use the SDK's dedicated
    /// builders (`with_tenant_scope` / `with_region_scope` /
    /// `with_subnet_local_scope`).
    #[arg(long = "tag", required = true, num_args = 1.., value_name = "TAG")]
    pub tags: Vec<String>,

    /// Allow-listed caller node ids. Accept decimal or `0x`-prefixed
    /// hex. Empty = permissive for this axis. Lists capped at 64
    /// entries per axis (`MAX_ALLOW_LIST_LEN`); past that operators
    /// should use a group.
    #[arg(long = "allow-node", num_args = 0.., value_name = "NODE_ID")]
    pub allow_nodes: Vec<String>,

    /// Allow-listed subnet ids — `<hex32>` or `subnet:<hex32>`.
    /// ROUTING ONLY: subnet membership is self-declared and this list
    /// is broadcast mesh-wide, so it narrows candidate selection and
    /// admits nobody. A capability restricted by this axis alone
    /// denies every caller. Use --allow-node for access control.
    #[arg(long = "allow-subnet", num_args = 0.., value_name = "SUBNET")]
    pub allow_subnets: Vec<String>,

    /// Allow-listed group ids — `<hex64>` or `group:<hex64>`.
    /// ADVISORY ONLY: group membership is self-declared and this list
    /// is broadcast mesh-wide. Use --allow-node for access control.
    #[arg(long = "allow-group", num_args = 0.., value_name = "GROUP")]
    pub allow_groups: Vec<String>,

    /// Operator identity TOML containing `seed_hex = "..."` (32
    /// bytes of hex). The keypair's derived `node_id` is used as
    /// the announcement's `node_id` unless `--node-id` overrides it.
    #[arg(long, value_name = "PATH")]
    pub key: PathBuf,

    /// Monotonic version. Receivers honor strictly-increasing
    /// versions per `node_id` — bumps on every revocation /
    /// policy change.
    #[arg(long, default_value_t = 1)]
    pub version: u64,

    /// TTL in seconds. The receiver caps its local lifetime at
    /// `min(local_ttl, origin_remaining)` so a replayed late
    /// announcement doesn't get a fresh local lease.
    #[arg(long = "ttl-secs", default_value_t = 300)]
    pub ttl_secs: u32,

    /// Override the derived `node_id` (decimal or `0x` hex). The
    /// default — `EntityKeypair::node_id()` — is the right
    /// answer for self-issued announcements; the override is for
    /// operator scenarios where the key signs on behalf of a
    /// different node identity.
    #[arg(long = "node-id", value_name = "NODE_ID")]
    pub node_id: Option<String>,

    /// Write the JSON announcement bytes here. Defaults to
    /// stdout.
    #[arg(long, value_name = "PATH", conflicts_with = "parts_dir")]
    pub out: Option<PathBuf>,

    /// Write the announcement as signed capability PARTS instead of the
    /// JSON form: one file per part (`part-00000.bin`, …) in DIR, created
    /// if missing. The parts are one full era (revision 0) whose era is
    /// the current wall-clock millisecond, each valid for `--ttl-secs`,
    /// in the `0x0C05` wire form a node sends. A set over one packet is
    /// not refused in this mode: parts carry any set a receiver holds.
    #[arg(long = "parts-dir", value_name = "DIR")]
    pub parts_dir: Option<PathBuf>,
}

pub async fn run(
    cmd: CapCommand,
    output: Option<OutputFormat>,
    config_path: Option<&std::path::Path>,
    profile_name: &str,
) -> Result<(), CliError> {
    match cmd {
        CapCommand::Show(args) => run_show(args, output, config_path, profile_name).await,
        CapCommand::Query(args) => run_query(args, output, config_path, profile_name).await,
        CapCommand::Nodes(args) => run_nodes(args, output, config_path, profile_name).await,
        CapCommand::Announce(args) => run_announce(args, output, config_path, profile_name).await,
    }
}

async fn run_show(
    args: ShowArgs,
    output: Option<OutputFormat>,
    config_path: Option<&std::path::Path>,
    profile_name: &str,
) -> Result<(), CliError> {
    super::scope::validate_local(args.scope.local, "cap show")?;
    let profile = resolve_profile(config_path, profile_name).await?;
    if args.scope.inspect_target {
        return super::scope::inspect_temporary(
            &profile,
            args.identity.as_deref(),
            args.node,
            output,
        )
        .await;
    }
    super::scope::require_local(args.scope.local, "cap show")?;
    let ctx = CliContext::build(&profile, args.identity.as_deref(), args.node, false).await?;
    let snapshot = ctx.deck().status();
    let target = args.peer.unwrap_or(args.node);
    let caps = snapshot
        .peers
        .get(&target)
        .map(|p| p.capability_set.iter().cloned().collect::<Vec<_>>())
        .unwrap_or_default();
    let info = CapShow {
        node: target,
        services: services_of(&caps),
        capabilities: caps,
    };
    emit_value(OutputFormat::resolve_oneshot(output), &info)
        .map_err(|e| generic(format!("write cap show: {e}")))?;
    Ok(())
}

async fn run_query(
    args: QueryArgs,
    output: Option<OutputFormat>,
    config_path: Option<&std::path::Path>,
    profile_name: &str,
) -> Result<(), CliError> {
    super::scope::validate_local(args.scope.local, "cap query")?;
    let profile = resolve_profile(config_path, profile_name).await?;
    if args.scope.inspect_target {
        return super::scope::inspect_temporary(
            &profile,
            args.identity.as_deref(),
            args.node,
            output,
        )
        .await;
    }
    super::scope::require_local(args.scope.local, "cap query")?;
    let ctx = CliContext::build(&profile, args.identity.as_deref(), args.node, false).await?;
    let snapshot = ctx.deck().status();
    let required: BTreeSet<String> = args.tags.into_iter().collect();
    let matches: Vec<u64> = snapshot
        .peers
        .iter()
        .filter(|(_, p)| required.iter().all(|t| p.capability_set.contains(t)))
        .map(|(id, _)| *id)
        .collect();
    let info = CapQuery {
        required: required.into_iter().collect(),
        matched_nodes: matches,
    };
    emit_value(OutputFormat::resolve_oneshot(output), &info)
        .map_err(|e| generic(format!("write cap query: {e}")))?;
    Ok(())
}

async fn run_nodes(
    args: NodesArgs,
    output: Option<OutputFormat>,
    config_path: Option<&std::path::Path>,
    profile_name: &str,
) -> Result<(), CliError> {
    super::scope::validate_local(args.scope.local, "cap nodes")?;
    let profile = resolve_profile(config_path, profile_name).await?;
    if args.scope.inspect_target {
        return super::scope::inspect_temporary(
            &profile,
            args.identity.as_deref(),
            args.node,
            output,
        )
        .await;
    }
    super::scope::require_local(args.scope.local, "cap nodes")?;
    let ctx = CliContext::build(&profile, args.identity.as_deref(), args.node, false).await?;
    let snapshot = ctx.deck().status();
    let rows: Vec<CapNodesRow> = snapshot
        .peers
        .iter()
        .map(|(id, p)| CapNodesRow {
            node: *id,
            services: services_of(&p.capability_set),
            capabilities: p.capability_set.iter().cloned().collect(),
        })
        .collect();
    emit_value(OutputFormat::resolve_oneshot(output), &rows)
        .map_err(|e| generic(format!("write cap nodes: {e}")))?;
    Ok(())
}

/// Emitted when `--allow-subnet` / `--allow-group` are used, because an
/// operator reaching for them is almost certainly trying to restrict
/// access and those axes do not.
///
/// Every `--flag` named here must be a real long on [`AnnounceArgs`].
/// The first version of this warning named `--allow-subnets` /
/// `--allow-groups` / `--allow-nodes` — all plural, none of which exist —
/// so the one actionable instruction in a security warning was a clap
/// parse error. `advisory_warning_names_only_real_flags` pins it.
const ADVISORY_ALLOW_LIST_WARNING: &str = "\
warning: --allow-subnet / --allow-group do NOT admit anyone; they only narrow
         routing. Membership is self-declared and this announcement publishes
         the admitted values mesh-wide. A capability restricted by these axes
         alone denies every caller. Use --allow-node (or org admission) for
         access control.";

/// Rejection message for a `--tag` value the parser refused.
///
/// Branches on the error, because the remediation differs and only one
/// of them is about reserved prefixes. `--tag ""` used to be reported
/// with the reserved-prefix list and a pointer at the scope builders,
/// neither of which had anything to do with an empty string — the
/// operator was sent to read about `scope:` over a missing value.
///
/// The reserved-prefix arm builds its list from [`RESERVED_PREFIXES`]
/// rather than hand-writing it: the previous hard-coded list omitted
/// `dataforts:`, so a rejected `dataforts:foo` was reported against a
/// list not containing the prefix it tripped.
///
/// The match is exhaustive over [`CapabilityTagError`] so a new parser
/// error cannot silently inherit the reserved-prefix wording.
fn tag_rejected_message(tag: &str, err: &CapabilityTagError) -> String {
    match err {
        CapabilityTagError::ReservedPrefix { .. } => {
            let reserved = RESERVED_PREFIXES.join("` / `");
            format!(
                "tag {tag:?} rejected: {err}. Reserved prefixes \
                 (`{reserved}`) cannot be set here; scope needs the SDK \
                 builders (with_tenant_scope / with_region_scope / \
                 with_subnet_local_scope)."
            )
        }
        CapabilityTagError::Empty => {
            format!("tag {tag:?} rejected: {err}.")
        }
    }
}

/// Build the announcement's [`CapabilitySet`] from `--tag` values,
/// rejecting any the parser refuses.
///
/// Validates via `Tag::parse_user` and returns `Err` on the first
/// rejection, rather than handing the tag to `CapabilitySet::add_tag` —
/// which warns and DROPS, producing a signed announcement quietly
/// missing the tag the operator asked for. This path has the option of
/// refusing to sign, and takes it.
///
/// The parser result is used directly rather than a length delta on
/// `caps.tags.len()`: the pre-fix heuristic could not distinguish
/// "parser rejected the tag" from "tag was a duplicate already in the
/// set", so a legal `--tag nrpc:echo --tag nrpc:echo` errored out with
/// the reserved-prefix message. Duplicates dedupe silently through the
/// underlying `HashSet<Tag>`.
///
/// Extracted from `run_announce` so the contract is testable without a
/// keypair file and a daemon profile — the guard that matters is over
/// this behaviour, not over `Tag::parse_user` itself.
fn capability_set_from_tags(tags: &[String]) -> Result<CapabilitySet, CliError> {
    let mut caps = CapabilitySet::new();
    for tag in tags {
        if let Err(e) = Tag::parse_user(tag) {
            return Err(invalid_args(tag_rejected_message(tag, &e)));
        }
        caps = caps.add_tag(tag.clone());
    }
    Ok(caps)
}

async fn run_announce(
    args: AnnounceArgs,
    output: Option<OutputFormat>,
    config_path: Option<&Path>,
    profile_name: &str,
) -> Result<(), CliError> {
    // 1. Identity. Reuses the same TOML loader the live
    //    `CliContext::build` path uses so an operator can point
    //    `--key` at the same file they already configured for
    //    other write-side subcommands.
    let keypair = load_identity_keypair(&args.key).await?;
    let node_id = resolve_announcement_node_id(keypair.node_id(), args.node_id.as_deref())?;
    if args.inspect_target {
        let profile = resolve_profile(config_path, profile_name).await?;
        let mut view = crate::target::TargetInspection::local(&profile, "offline");
        view.configured_identity(keypair.entity_id().as_bytes());
        view.provenance("identity", "flag");
        view.source = Some(args.key.clone());
        view.destination = args.out.clone();
        view.provenance("source", "flag");
        view.provenance(
            "destination",
            if args.out.is_some() { "flag" } else { "stdout" },
        );
        return view.emit(output);
    }

    // 2. Allow-list parsing — fail loudly on any malformed entry
    //    before signing anything. Operators get a typed error per
    //    flag rather than a silent drop.
    if args.allow_nodes.len() > MAX_ALLOW_LIST_LEN
        || args.allow_subnets.len() > MAX_ALLOW_LIST_LEN
        || args.allow_groups.len() > MAX_ALLOW_LIST_LEN
    {
        return Err(invalid_args(format!(
            "allow-list axes are capped at {MAX_ALLOW_LIST_LEN} entries each; \
             operators above that limit should use a group instead of an \
             inline node enumeration (see CAPABILITY_AUTH_PLAN.md §\"What ships\")"
        )));
    }
    let allowed_nodes = parse_node_ids(&args.allow_nodes)?;
    let allowed_subnets = parse_subnets(&args.allow_subnets)?;
    let allowed_groups = parse_groups(&args.allow_groups)?;

    // The subnet / group axes read tags the CALLER declares about
    // itself, and this announcement publishes the admitted values to
    // every peer and relay within MAX_CAPABILITY_HOPS. Anyone who
    // receives it can claim a listed group or subnet with a one-line
    // `add_tag`. Since S1 (SUBNET_AUTH_PLAN.md) these axes no longer
    // admit at all — they narrow routing — so an announcement
    // restricted by them alone denies every caller. `--allow-node` is
    // the axis that holds.
    if !allowed_subnets.is_empty() || !allowed_groups.is_empty() {
        eprintln!("{ADVISORY_ALLOW_LIST_WARNING}");
    }

    // 3. Resolve target node_id. The keypair's derived `node_id`
    //    is the only value that round-trips through the receiver's
    //    `handle_capability_announcement` — receivers re-derive the
    //    expected NodeId from the signed `entity_id` and reject
    //    announcements where the carried `node_id` doesn't match.
    //    Allow `--node-id` only as an explicit confirmation (must
    //    equal the derived value); a mismatch is an operator error
    //    that would otherwise produce unusable bytes.
    // Already resolved before the inspection branch, without signing.

    // 4. Build the CapabilitySet with the user-supplied tags.
    let caps = capability_set_from_tags(&args.tags)?;

    // 5. Build + sign.
    let mut ann =
        CapabilityAnnouncement::new(node_id, keypair.entity_id().clone(), args.version, caps)
            .with_ttl(args.ttl_secs);
    ann.allowed_nodes = allowed_nodes;
    ann.allowed_subnets = allowed_subnets;
    ann.allowed_groups = allowed_groups;
    ann.sign(&keypair);

    // 6a. Parts mode: one file per signed part.
    if let Some(dir) = args.parts_dir.as_deref() {
        return write_announcement_parts(dir, &args.key, &ann, &keypair).await;
    }

    // 6. Emit JSON bytes. Operators pipe stdout or save via
    //    `--out`; downstream tooling parses with
    //    `CapabilityAnnouncement::from_bytes` and folds via
    //    `CapabilityIndex::index`.
    let bytes = ann.to_bytes();
    // Announcement-parts slice 0 (gap 2): no peer could receive an
    // announcement over one packet — native nodes refuse to announce
    // one, and a forwarder never floods one — so writing it would hand
    // the operator a file that silently goes nowhere.
    if bytes.len() > MAX_ANNOUNCEMENT_WIRE_BYTES {
        return Err(invalid_args(format!(
            "the signed announcement is {} bytes and one packet carries at most \
             {MAX_ANNOUNCEMENT_WIRE_BYTES} (capability announcements are not \
             fragmented; announce fewer or shorter tags). Nothing was written",
            bytes.len()
        )));
    }
    write_announcement_output(args.out.as_deref(), &args.key, &bytes).await?;
    Ok(())
}

fn resolve_announcement_node_id(derived: u64, supplied: Option<&str>) -> Result<u64, CliError> {
    if let Some(s) = supplied {
        let supplied = parse_node_id(s)?;
        if supplied != derived {
            return Err(invalid_args(format!(
                "--node-id {supplied:#x} does not match the signing key's \
                 derived node id {derived:#x}; receivers re-derive the \
                 expected NodeId from the signed entity_id and reject \
                 announcements with mismatched bindings. Drop the flag \
                 to use the derived value, or sign with the keypair that \
                 produces {supplied:#x}."
            )));
        }
    }
    Ok(derived)
}

fn parse_node_ids(values: &[String]) -> Result<Vec<u64>, CliError> {
    values.iter().map(|v| parse_node_id(v)).collect()
}

fn parse_node_id(value: &str) -> Result<u64, CliError> {
    let trimmed = value.trim();
    let parsed = if let Some(hex) = trimmed
        .strip_prefix("0x")
        .or_else(|| trimmed.strip_prefix("0X"))
    {
        u64::from_str_radix(hex, 16)
    } else {
        trimmed.parse::<u64>()
    };
    parsed.map_err(|_| {
        invalid_args(format!(
            "node id {value:?} must be decimal or `0x`-prefixed hex (u64)"
        ))
    })
}

fn parse_subnets(values: &[String]) -> Result<Vec<SubnetId>, CliError> {
    values
        .iter()
        .map(|v| {
            // Trim once at the top so trailing whitespace (e.g.
            // from shell-pasted hex) behaves the same way it does
            // on `--allow-node`, where `parse_node_id` also trims.
            let trimmed = v.trim();
            let tag_form = if trimmed.starts_with("subnet:") {
                trimmed.to_string()
            } else {
                format!("subnet:{trimmed}")
            };
            SubnetId::from_tag(&tag_form).ok_or_else(|| {
                invalid_args(format!(
                    "subnet id {v:?} must be 32 hex characters (16 bytes), \
                     optionally prefixed with `subnet:`"
                ))
            })
        })
        .collect()
}

fn parse_groups(values: &[String]) -> Result<Vec<GroupId>, CliError> {
    values
        .iter()
        .map(|v| {
            // Symmetric with `parse_subnets` and `parse_node_id`.
            let trimmed = v.trim();
            let tag_form = if trimmed.starts_with("group:") {
                trimmed.to_string()
            } else {
                format!("group:{trimmed}")
            };
            GroupId::from_tag(&tag_form).ok_or_else(|| {
                invalid_args(format!(
                    "group id {v:?} must be 64 hex characters (32 bytes), \
                     optionally prefixed with `group:`"
                ))
            })
        })
        .collect()
}

/// `cap announce --parts-dir`: the announcement as one full era of signed
/// capability parts, one file per part, each staged and renamed into
/// place like `--out` (and, like it, never onto `--key`).
async fn write_announcement_parts(
    dir: &Path,
    key: &Path,
    ann: &CapabilityAnnouncement,
    keypair: &net::adapter::net::EntityKeypair,
) -> Result<(), CliError> {
    use net::adapter::net::behavior::capability_entry::era_parts;
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|e| generic(format!("system clock: {e}")))?;
    let era = now.as_millis() as u64;
    let expiry = now
        .as_secs()
        .saturating_add(u64::from(ann.ttl_secs))
        .min(u64::from(u32::MAX)) as u32;
    let sign = |message: &[u8]| keypair.sign(message).to_bytes();
    let parts = era_parts(ann, era, expiry, &sign)
        .map_err(|e| invalid_args(format!("the announcement cannot be written as parts: {e}")))?;
    tokio::fs::create_dir_all(dir)
        .await
        .map_err(|e| generic(format!("create {}: {e}", dir.display())))?;
    for (number, part) in parts.iter().enumerate() {
        let path = dir.join(format!("part-{number:05}.bin"));
        refuse_aliased_paths(&[("--key", key), ("--parts-dir", &path)])?;
        publish_beside(&path, part, false, true, SeedArtifact::None).await?;
    }
    eprintln!(
        "wrote {} capability part(s) of era {era} to {}",
        parts.len(),
        dir.display()
    );
    Ok(())
}

/// Write the announcement to `--out` (or stdout).
///
/// CLI-05: `--out` used to be a bare `tokio::fs::write`, so `--key ID --out
/// ID` — or an `--out` that was a symlink or hard link to the identity —
/// truncated the private signing seed in place and exited 0. `--out` keeps
/// its replace-an-older-announcement semantics (there is no `--force`, and
/// re-announcing with a bumped `--version` to the same file is normal), but
/// now:
///
/// - `--out` may not spell the same path as `--key`;
/// - the bytes are staged in an exclusively created sibling and atomically
///   `rename`d into place, so a leaf symlink is replaced, never written
///   through, and a hard-link alias keeps its other name's content;
/// - the replace refuses to land on ANY seed-bearing file (content-based, so
///   case variants and links of `--key` or of any other key file are caught).
async fn write_announcement_output(
    out: Option<&Path>,
    key: &Path,
    bytes: &[u8],
) -> Result<(), CliError> {
    match out {
        Some(path) => {
            refuse_aliased_paths(&[("--key", key), ("--out", path)])?;
            publish_beside(path, bytes, false, true, SeedArtifact::None).await
        }
        None => {
            use std::io::Write;
            let mut stdout = std::io::stdout().lock();
            stdout
                .write_all(bytes)
                .map_err(|e| generic(format!("write stdout: {e}")))?;
            // Trailing newline so a piped consumer can read a clean
            // line if it wants one; the JSON bytes themselves don't
            // terminate with a newline.
            stdout
                .write_all(b"\n")
                .map_err(|e| generic(format!("write stdout: {e}")))?;
            Ok(())
        }
    }
}

#[derive(Serialize)]
struct CapShow {
    node: u64,
    capabilities: Vec<String>,
    /// The node's nRPC services with what each declares. Omitted when it
    /// announces none.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    services: Vec<CapService>,
}

/// One nRPC service a node announces, with the selectors it declares. A
/// claim by the provider, not a guarantee.
///
/// Schemas are not shown: the snapshot these commands read holds tags, and
/// a schema is metadata. `net-mesh typegen` reads them.
#[derive(Debug, PartialEq, Eq, Serialize)]
struct CapService {
    service: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    contract: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    schema_fingerprint: Option<String>,
}

/// The services a node's tags announce. Only the three `nrpc` tag families
/// are read, so a reserved-prefix tag elsewhere in the set is not re-parsed.
fn services_of<'a>(tags: impl IntoIterator<Item = &'a String>) -> Vec<CapService> {
    let caps = tags
        .into_iter()
        .filter(|tag| {
            ["nrpc:", "nrpc-contract:", "nrpc-schema:"]
                .iter()
                .any(|family| tag.starts_with(family))
        })
        .fold(CapabilitySet::new(), |caps, tag| caps.add_tag(tag.clone()));
    AnnouncedService::read_all(&caps)
        .into_iter()
        .map(|(service, announced)| CapService {
            service,
            contract: announced.contract,
            schema_fingerprint: announced.fingerprint,
        })
        .collect()
}

#[derive(Serialize)]
struct CapQuery {
    required: Vec<String>,
    matched_nodes: Vec<u64>,
}

#[derive(Serialize)]
struct CapNodesRow {
    node: u64,
    capabilities: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    services: Vec<CapService>,
}

#[cfg(test)]
mod service_listing_tests {
    use super::*;

    fn tags(tags: &[&str]) -> Vec<String> {
        tags.iter().map(|t| (*t).to_owned()).collect()
    }

    /// A described service shows its contract and fingerprint; an
    /// undescribed one shows its name alone; a selector for a service the
    /// node does not announce is not a service.
    #[test]
    fn services_are_listed_with_what_they_declare() {
        let fingerprint = "0123456789abcdef0123456789abcdef";
        let listed = services_of(&tags(&[
            "hardware.gpu",
            "scope:tenant:acme",
            "nrpc:plain",
            "nrpc:summarize",
            "nrpc-contract:summarize=2",
            &format!("nrpc-schema:summarize={fingerprint}"),
            "nrpc-contract:absent=9",
        ]));
        assert_eq!(
            listed,
            [
                CapService {
                    service: "plain".into(),
                    contract: None,
                    schema_fingerprint: None,
                },
                CapService {
                    service: "summarize".into(),
                    contract: Some("2".into()),
                    schema_fingerprint: Some(fingerprint.into()),
                },
            ]
        );
    }

    /// A node with no services prints what it did before the field existed.
    #[test]
    fn a_node_without_services_has_no_services_field() {
        let capabilities = tags(&["hardware.gpu"]);
        let shown = CapShow {
            node: 7,
            services: services_of(&capabilities),
            capabilities,
        };
        assert_eq!(
            serde_json::to_string(&shown).unwrap(),
            r#"{"node":7,"capabilities":["hardware.gpu"]}"#
        );
    }
}

#[cfg(test)]
mod tests {
    //! Guards for the two operator-facing contracts on `cap announce`
    //! that had drifted from the code
    //! (CODE_REVIEW_2026_08_01_SCOPED_CAPABILITIES_REMEDIATION.md,
    //! findings 1 and 8).
    use super::*;

    /// Every long flag `AnnounceArgs` actually accepts.
    fn announce_long_flags() -> BTreeSet<String> {
        let cmd = AnnounceArgs::augment_args(clap::Command::new("announce"));
        cmd.get_arguments()
            .filter_map(|a| a.get_long().map(str::to_string))
            .collect()
    }

    /// The load-bearing guard. A security warning whose remediation
    /// advice does not parse is worse than no advice, and prose cannot
    /// be type-checked against `#[arg(long = ...)]` — so check it.
    ///
    /// Pre-fix the warning named `--allow-subnets` / `--allow-groups` /
    /// `--allow-nodes`; the real flags are all singular, so an operator
    /// following the one actionable line got a clap parse error.
    #[test]
    fn advisory_warning_names_only_real_flags() {
        let real = announce_long_flags();
        // Sanity: the parse below is only meaningful if it finds flags.
        assert!(
            real.contains("allow-node"),
            "expected --allow-node on AnnounceArgs; got {real:?}"
        );

        let mentioned: BTreeSet<String> = ADVISORY_ALLOW_LIST_WARNING
            .split_whitespace()
            .filter_map(|w| w.strip_prefix("--"))
            // Trim trailing punctuation (`--allow-node.` at a line end).
            .map(|w| w.trim_end_matches(['.', ',', ';', ':']).to_string())
            .filter(|w| !w.is_empty())
            .collect();
        assert!(
            !mentioned.is_empty(),
            "the warning names no flags at all — did the text change shape?"
        );

        for flag in &mentioned {
            assert!(
                real.contains(flag),
                "the advisory warning tells the operator to use `--{flag}`, \
                 which is not a flag on `cap announce`. Real flags: {real:?}"
            );
        }
    }

    /// The warning must still name the axis that actually holds —
    /// otherwise it diagnoses without remediating.
    #[test]
    fn advisory_warning_points_at_allow_node() {
        assert!(
            ADVISORY_ALLOW_LIST_WARNING.contains("--allow-node "),
            "the warning must direct the operator to --allow-node"
        );
    }

    /// Finding 8: the `--tag` doc promised warn-and-drop; the code
    /// refuses to sign. Pinned against the announce path's own
    /// tag-building step, not against `Tag::parse_user` — testing the
    /// parser would only restate a library guarantee, and would stay
    /// green if this command went back to `add_tag`-and-drop, which is
    /// the exact regression it is here to prevent.
    #[test]
    fn reserved_prefix_tags_are_rejected_not_dropped() {
        for prefix in RESERVED_PREFIXES {
            let tag = format!("{prefix}whatever");
            let err = capability_set_from_tags(std::slice::from_ref(&tag))
                .err()
                .unwrap_or_else(|| {
                    panic!("`{tag}` must fail the announce build, not be dropped from it")
                });
            let msg = err.to_string();
            assert!(
                msg.contains(&tag),
                "the rejection must name the offending tag; got {msg}"
            );
        }
    }

    /// The drop this guards against is silent, so absence-of-tag is the
    /// thing to assert: a rejected tag must not produce a set at all.
    #[test]
    fn a_reserved_tag_never_reaches_the_announcement() {
        let tags = vec![
            "nrpc:echo".to_string(),
            "scope:tenant:acme".to_string(),
            "gpu".to_string(),
        ];
        assert!(
            capability_set_from_tags(&tags).is_err(),
            "one reserved tag must fail the whole announcement rather than \
             signing the other two without it"
        );
    }

    /// The legal cases still work — including the duplicate that the
    /// pre-fix length-delta heuristic mistook for a rejection.
    #[test]
    fn ordinary_and_duplicate_tags_still_build() {
        let caps = capability_set_from_tags(&[
            "nrpc:echo".to_string(),
            "nrpc:echo".to_string(),
            "gpu".to_string(),
        ])
        .expect("legal tags must build");
        let rendered: Vec<String> = caps.tags.iter().map(|t| t.to_string()).collect();
        assert_eq!(
            rendered.len(),
            2,
            "duplicates dedupe through HashSet<Tag> rather than erroring; got {rendered:?}"
        );
    }

    /// The reserved-prefix message is built from `RESERVED_PREFIXES`, so
    /// it cannot omit a prefix the parser enforces. The hand-written
    /// version it replaced omitted `dataforts:`.
    #[test]
    fn tag_rejection_message_lists_every_reserved_prefix() {
        let err = Tag::parse_user("scope:tenant:acme").expect_err("reserved");
        let msg = tag_rejected_message("scope:tenant:acme", &err);
        for prefix in RESERVED_PREFIXES {
            assert!(
                msg.contains(prefix),
                "rejection message omits the reserved prefix `{prefix}`: {msg}"
            );
        }
    }

    /// An empty `--tag` is not a reserved-prefix problem, and must not
    /// be diagnosed as one. It previously inherited the whole
    /// reserved-prefix message, sending an operator who typed
    /// `--tag ""` off to read about `scope:` and the SDK scope builders.
    #[test]
    fn an_empty_tag_is_not_diagnosed_as_a_reserved_prefix() {
        let err = Tag::parse_user("").expect_err("empty tag must be rejected");
        let msg = tag_rejected_message("", &err);

        assert!(
            !msg.contains("Reserved prefixes"),
            "an empty tag must not be blamed on reserved prefixes: {msg}"
        );
        assert!(
            !msg.contains("with_tenant_scope"),
            "and must not point at the scope builders: {msg}"
        );
        assert!(
            msg.contains("non-empty"),
            "it should say what is actually wrong; got {msg}"
        );

        // And it still fails the announce build.
        assert!(capability_set_from_tags(&[String::new()]).is_err());
    }
}
