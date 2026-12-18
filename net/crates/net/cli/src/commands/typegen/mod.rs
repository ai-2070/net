//! `net-mesh transfer`-style command family `net-mesh typegen
//! (generate|snapshot|diff)` — generate typed language bindings
//! (TypeScript, Python) from discovered `ToolDescriptor`s
//! (`TYPEGEN_CLI_PLAN.md`).
//!
//! Descriptors come from one of two sources:
//!
//! - **Live discovery** — remote-attach to a mesh node (same flags as the
//!   `net-mesh aggregator` / `net-mesh transfer` verbs), let the capability fold
//!   populate, then `Mesh::list_tools`. Requires the attach flags.
//! - **Snapshot** — read a [`TypegenSnapshot`] JSON file pinned by an
//!   earlier `typegen snapshot`. Reproducible and offline; the path CI and
//!   golden tests use.
//!
//! A run may also select **described nRPC services** (`--service`,
//! `--all-services`): services whose provider announced a request or
//! response schema (`service.rs`). They are opt-in, so a run that names
//! none generates exactly what it did before services existed.
//!
//! Codegen itself is pure: `ToolDescriptor` → source files
//! (`schema.rs` parses the JSON Schema once into a language-neutral IR;
//! `ts.rs` / `python.rs` render it). The CLI plumbs source → codegen →
//! disk.

mod diff;
mod live;
mod python;
mod schema;
mod service;
mod symbols;
mod ts;

use std::path::{Path, PathBuf};
use std::time::Duration;

use clap::{Args, Subcommand, ValueEnum};
use serde::{Deserialize, Serialize};

use crate::commands::aggregator::RemoteAttachArgs;
use crate::context::{require_remote_attach, resolve_profile, CliContext};
use crate::error::{generic, invalid_args, CliError};
use crate::prelude::{emit_value, OutputFormat};

use net_sdk::tool::ToolDescriptor;

pub use service::ServiceRecord;

/// Snapshot format version. Bump on a non-additive shape change.
const SNAPSHOT_FORMAT_VERSION: u32 = 1;

#[derive(Subcommand, Debug)]
pub enum TypegenCommand {
    /// Generate typed bindings for tools matching a query (or from a snapshot).
    Generate(GenerateArgs),
    /// Pin currently discoverable tools into a snapshot file for
    /// reproducible later regeneration.
    Snapshot(SnapshotArgs),
    /// Show the schema-evolution diff between two snapshots.
    Diff(DiffArgs),
}

/// Target language for `generate`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub enum Language {
    /// TypeScript (`.d.ts` interfaces + `.ts` call helpers).
    Ts,
    /// Python (Pydantic v2 models + `.pyi` stubs).
    Python,
}

#[derive(Args, Debug)]
pub struct GenerateArgs {
    /// Language target.
    #[arg(long, value_enum)]
    pub language: Language,

    /// Tag filter — include a tool if ANY of its tags match. Applied to
    /// both live discovery and snapshot sources.
    #[arg(long = "tag", num_args = 1.., value_name = "TAG")]
    pub tags: Vec<String>,

    /// Explicit tool IDs to generate for (exact match). Applied to both
    /// live discovery and snapshot sources.
    #[arg(long = "tool", num_args = 1.., value_name = "TOOL_ID")]
    pub tools: Vec<String>,

    #[command(flatten)]
    pub services: ServiceArgs,

    /// Read descriptors from a snapshot file instead of live discovery.
    #[arg(long, value_name = "PATH")]
    pub from_snapshot: Option<PathBuf>,

    /// Output directory. Created if missing.
    #[arg(long, default_value = "./generated")]
    pub out: PathBuf,

    #[arg(long)]
    pub identity: Option<PathBuf>,
    #[arg(long, default_value_t = crate::prelude::DEFAULT_SUPERVISOR_NODE)]
    pub node: u64,
    #[command(flatten)]
    pub attach: RemoteAttachArgs,
}

/// Which described nRPC services a run selects, beside its tools.
///
/// Services are opt-in. With no flag here a run selects tools only, as it
/// always has. Naming services without naming tools (`--tag`, `--tool`,
/// `--all-tools`) selects the services alone.
#[derive(Args, Debug, Default, Clone)]
pub struct ServiceArgs {
    /// Described nRPC services to include, by name (exact match). A
    /// service is described when its provider announced a request or
    /// response schema for it.
    #[arg(long = "service", num_args = 1.., value_name = "SERVICE")]
    pub services: Vec<String>,

    /// Include every described nRPC service.
    #[arg(long)]
    pub all_services: bool,

    /// Include every tool as well, when services are selected and no
    /// `--tag` / `--tool` narrows them. Without a service selection every
    /// tool is already included.
    #[arg(long)]
    pub all_tools: bool,
}

impl ServiceArgs {
    fn selection(&self) -> service::Selection<'_> {
        service::Selection {
            names: &self.services,
            all: self.all_services,
        }
    }

    /// Whether this run selects tools at all: it names some, asks for all
    /// of them, or selects no service (the behavior before services).
    fn wants_tools(&self, tags: &[String], tools: &[String]) -> bool {
        self.all_tools || !tags.is_empty() || !tools.is_empty() || self.selection().is_none()
    }
}

#[derive(Args, Debug)]
pub struct SnapshotArgs {
    /// Tag filter — include a tool if ANY of its tags match.
    #[arg(long = "tag", num_args = 1.., value_name = "TAG")]
    pub tags: Vec<String>,
    /// Explicit tool IDs to capture (exact match).
    #[arg(long = "tool", num_args = 1.., value_name = "TOOL_ID")]
    pub tools: Vec<String>,
    #[command(flatten)]
    pub services: ServiceArgs,
    /// Snapshot file to write.
    #[arg(long, value_name = "PATH")]
    pub out: PathBuf,

    #[arg(long)]
    pub identity: Option<PathBuf>,
    #[arg(long, default_value_t = crate::prelude::DEFAULT_SUPERVISOR_NODE)]
    pub node: u64,
    #[command(flatten)]
    pub attach: RemoteAttachArgs,
}

#[derive(Args, Debug)]
pub struct DiffArgs {
    /// Baseline snapshot.
    #[arg(long, value_name = "PATH")]
    pub from: PathBuf,
    /// Updated snapshot to compare against the baseline.
    #[arg(long, value_name = "PATH")]
    pub to: PathBuf,
    /// Exit non-zero (code 14) when any BREAKING change is detected — for
    /// gating CI on schema evolution. The report is still printed.
    #[arg(long)]
    pub exit_code: bool,
}

// ── snapshot format ─────────────────────────────────────────────────

/// Pinned, source-control-friendly capture of a `list_tools` result.
/// Deterministic given the same query against the same mesh state.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TypegenSnapshot {
    /// Snapshot format version (`SNAPSHOT_FORMAT_VERSION`).
    pub format_version: u32,
    /// RFC 3339 UTC capture time. Audit metadata; ignored at regenerate.
    pub captured_at: String,
    /// The query that produced this snapshot.
    pub source_query: SnapshotQuery,
    /// Descriptors in `list_tools` order.
    pub descriptors: Vec<ToolDescriptor>,
    /// Described nRPC services, by name. Additive: absent from a snapshot
    /// that captured none, and from every snapshot older than the field.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub services: Vec<ServiceRecord>,
}

/// The filter a snapshot was captured with (for audit / re-execution).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SnapshotQuery {
    /// `--tag` values (empty = no tag filter).
    pub tags: Vec<String>,
    /// `--tool` values (empty = no id filter).
    pub tools: Vec<String>,
    /// `--service` values.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub services: Vec<String>,
    /// `--all-services`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub all_services: bool,
}

// ── codegen interface ───────────────────────────────────────────────

/// One file a renderer wants written, relative to the output dir.
pub struct GeneratedFile {
    /// Path relative to `--out` (forward slashes; mapped to the OS sep).
    pub rel_path: String,
    /// File contents.
    pub contents: String,
}

/// Generation-time provenance threaded into file headers + `meta.json`.
pub struct GenMeta {
    /// Human label of the source (`"live discovery"` or the snapshot path).
    pub source_label: String,
    /// RFC 3339 capture time carried from the snapshot, or generation time.
    pub captured_at: String,
    /// Snapshot format version, for the emitted metadata file.
    pub format_version: u32,
}

pub async fn run(
    cmd: TypegenCommand,
    output: Option<OutputFormat>,
    config_path: Option<&std::path::Path>,
    profile_name: &str,
    deadline: Option<crate::deadline::Deadline>,
) -> Result<(), CliError> {
    match cmd {
        TypegenCommand::Generate(args) => {
            run_generate(args, output, config_path, profile_name, deadline).await
        }
        TypegenCommand::Snapshot(args) => {
            run_snapshot(args, output, config_path, profile_name, deadline).await
        }
        TypegenCommand::Diff(args) => run_diff(args, output).await,
    }
}

// ── generate ────────────────────────────────────────────────────────

async fn run_generate(
    args: GenerateArgs,
    output: Option<OutputFormat>,
    config_path: Option<&std::path::Path>,
    profile_name: &str,
    deadline: Option<crate::deadline::Deadline>,
) -> Result<(), CliError> {
    let Source {
        tools: descriptors,
        services,
        meta,
    } = match &args.from_snapshot {
        Some(path) => {
            if args.attach.has_target_flags() {
                return Err(invalid_args("remote target/bind flags are for live typegen; remove them when using --from-snapshot"));
            }
            if args.attach.inspect_target {
                let profile = resolve_profile(config_path, profile_name).await?;
                let mut view = crate::target::TargetInspection::local(&profile, "offline");
                view.source = Some(path.clone());
                view.destination = Some(args.out.clone());
                view.provenance("mode", "flag");
                view.provenance("source", "flag");
                view.provenance("destination", "flag");
                return view.emit(output);
            }
            load_snapshot_source(path, &args.tags, &args.tools, &args.services)?
        }
        None => {
            let Some(ctx) = crate::deadline::run_optional(
                deadline,
                prepare_live_context(
                    &args.attach,
                    args.identity.as_deref(),
                    args.node,
                    config_path,
                    profile_name,
                    output,
                    &args.out,
                ),
            )
            .await?
            else {
                return Ok(());
            };
            crate::deadline::run_optional(
                deadline,
                fetch_live_source(&args.tags, &args.tools, &args.services, ctx, deadline),
            )
            .await?
        }
    };

    // Legacy offline snapshots keep their skip behavior. Live acquisition
    // has already required a usable input schema for every selected tool.
    let mut skipped: Vec<String> = Vec::new();
    let usable: Vec<ToolDescriptor> = descriptors
        .into_iter()
        .filter(|d| {
            if d.input_schema.is_none() {
                eprintln!(
                    "warning: tool `{}` has no input schema in the saved snapshot; \
                     binding skipped. Capture a new live snapshot to fetch metadata.",
                    d.tool_id
                );
                skipped.push(d.tool_id.clone());
                false
            } else {
                true
            }
        })
        .collect();

    // Nothing matched (empty mesh, over-narrow --tag/--tool, or every tool
    // skipped): say so, since `generate` otherwise reports success while
    // writing only the index + metadata files.
    if usable.is_empty() && services.is_empty() {
        let what = if args.services.selection().is_none() {
            "tools"
        } else {
            "tools or services"
        };
        eprintln!(
            "warning: no {what} to generate (after filters and schema skips); \
             only index + metadata files will be written."
        );
    }

    // A tool id is an nRPC service name, so one name can be selected as
    // both. They would export the same type names; refuse rather than pick.
    if let Some(both) = services
        .iter()
        .find(|s| usable.iter().any(|t| t.tool_id == s.service))
    {
        return Err(invalid_args(format!(
            "`{}` is selected both as a tool and as a described service, and the two would \
             generate the same names. Narrow the selection with --tool / --service.",
            both.service
        )));
    }

    // Distinct tool ids can sanitize to the same module basename and would
    // silently overwrite each other's files. That's data loss, so refuse the
    // run and tell the operator exactly which ids clash.
    let module_name: fn(&str) -> String = match args.language {
        Language::Ts => module_basename,
        Language::Python => python::py_module_name,
    };
    // Tools and services share one namespace in the output, so they are
    // checked together.
    let named: Vec<ToolDescriptor> = usable
        .iter()
        .cloned()
        .chain(services.iter().map(ServiceRecord::descriptor))
        .collect();
    let mut collisions = basename_collisions(&named, module_name);
    // TypeScript re-exports every module through one barrel, so ids whose
    // type prefix coincides (`a_b` / `a__b` → `AB`) would export the same
    // `ABRequest` twice.
    if args.language == Language::Ts {
        for clash in basename_collisions(&named, pascal_case) {
            if !collisions.iter().any(|(_, ids)| *ids == clash.1) {
                collisions.push(clash);
            }
        }
    }
    if !collisions.is_empty() {
        let detail = collisions
            .iter()
            .map(|(base, ids)| {
                format!(
                    "`{base}` ← {}",
                    ids.iter()
                        .map(|id| format!("`{id}`"))
                        .collect::<Vec<_>>()
                        .join(", ")
                )
            })
            .collect::<Vec<_>>()
            .join("; ");
        if services.is_empty() {
            return Err(invalid_args(format!(
                "tool ids collide after sanitization and would overwrite each other's \
                 generated files or exported names: {detail}. Rename a tool id, or narrow \
                 the set with --tag / --tool."
            )));
        }
        return Err(invalid_args(format!(
            "tool and service ids collide after sanitization and would overwrite each \
             other's generated files or exported names: {detail}. Rename one, or narrow the \
             set with --tag / --tool / --service."
        )));
    }

    let files = match args.language {
        Language::Ts => ts::generate(&usable, &services, &meta, &mut skipped)?,
        Language::Python => python::generate(&usable, &services, &meta, &mut skipped)?,
    };

    if args.from_snapshot.is_none() && !skipped.is_empty() {
        let what = if services.is_empty() {
            "tools"
        } else {
            "tools or services"
        };
        return Err(invalid_args(format!(
            "live typegen cannot render selected {what}: {}; no output was written",
            skipped.join(", ")
        )));
    }

    let written = write_generated(&args.out, &files).await?;

    let view = GenerateView {
        language: format!("{:?}", args.language).to_lowercase(),
        tool_count: usable.len() as u64,
        service_count: services.len() as u64,
        files_written: written,
        skipped,
        out: args.out.display().to_string(),
    };
    emit_value(OutputFormat::resolve_oneshot(output), &view)
        .map_err(|e| generic(format!("write typegen generate result: {e}")))?;
    Ok(())
}

// ── snapshot ────────────────────────────────────────────────────────

async fn run_snapshot(
    args: SnapshotArgs,
    output: Option<OutputFormat>,
    config_path: Option<&std::path::Path>,
    profile_name: &str,
    deadline: Option<crate::deadline::Deadline>,
) -> Result<(), CliError> {
    let Some(ctx) = crate::deadline::run_optional(
        deadline,
        prepare_live_context(
            &args.attach,
            args.identity.as_deref(),
            args.node,
            config_path,
            profile_name,
            output,
            &args.out,
        ),
    )
    .await?
    else {
        return Ok(());
    };
    let Source {
        tools: descriptors,
        services,
        meta: _,
    } = crate::deadline::run_optional(
        deadline,
        fetch_live_source(&args.tags, &args.tools, &args.services, ctx, deadline),
    )
    .await?;

    let schema_bytes: u64 = descriptors
        .iter()
        .map(|d| {
            d.input_schema.as_ref().map(|s| s.len()).unwrap_or(0) as u64
                + d.output_schema.as_ref().map(|s| s.len()).unwrap_or(0) as u64
        })
        .chain(services.iter().map(ServiceRecord::schema_bytes))
        .sum();

    let snapshot = TypegenSnapshot {
        format_version: SNAPSHOT_FORMAT_VERSION,
        captured_at: now_rfc3339(),
        source_query: SnapshotQuery {
            tags: args.tags.clone(),
            tools: args.tools.clone(),
            services: args.services.services.clone(),
            all_services: args.services.all_services,
        },
        descriptors,
        services,
    };

    // Pretty + stable so snapshots diff cleanly in source control.
    let json = serde_json::to_string_pretty(&snapshot)
        .map_err(|e| generic(format!("serialize snapshot: {e}")))?;
    if let Some(parent) = args.out.parent() {
        if !parent.as_os_str().is_empty() {
            tokio::fs::create_dir_all(parent)
                .await
                .map_err(|e| generic(format!("create snapshot dir {}: {e}", parent.display())))?;
        }
    }
    tokio::fs::write(&args.out, json.as_bytes())
        .await
        .map_err(|e| generic(format!("write snapshot {}: {e}", args.out.display())))?;

    let view = SnapshotView {
        tool_count: snapshot.descriptors.len() as u64,
        service_count: snapshot.services.len() as u64,
        schema_bytes,
        out: args.out.display().to_string(),
    };
    emit_value(OutputFormat::resolve_oneshot(output), &view)
        .map_err(|e| generic(format!("write typegen snapshot result: {e}")))?;
    Ok(())
}

// ── diff ────────────────────────────────────────────────────────────

async fn run_diff(args: DiffArgs, output: Option<OutputFormat>) -> Result<(), CliError> {
    let from = read_snapshot(&args.from)?;
    let to = read_snapshot(&args.to)?;
    let report = diff::diff(&from, &to);

    match OutputFormat::resolve_oneshot(output) {
        // Human formats get the operator-facing report; machine formats get
        // the structured tree.
        OutputFormat::Table | OutputFormat::Text => {
            print!("{}", diff::render_text(&report));
        }
        format => {
            emit_value(format, &report).map_err(|e| generic(format!("write typegen diff: {e}")))?;
        }
    }

    if args.exit_code && report.breaking_count > 0 {
        return Err(CliError::new(
            crate::error::ExitCodeKind::TypegenBreakingChanges,
            format!(
                "{} BREAKING schema change(s) detected",
                report.breaking_count
            ),
        ));
    }
    Ok(())
}

// ── descriptor sources ──────────────────────────────────────────────

/// What a run generates from: its tools, its described services, and the
/// provenance for file headers.
struct Source {
    tools: Vec<ToolDescriptor>,
    services: Vec<ServiceRecord>,
    meta: GenMeta,
}

/// Read a snapshot file, narrowing its tools by `--tag` / `--tool` and
/// taking the services the run selects.
fn load_snapshot_source(
    path: &Path,
    tags: &[String],
    tools: &[String],
    services: &ServiceArgs,
) -> Result<Source, CliError> {
    let snapshot = read_snapshot(path)?;
    let meta = GenMeta {
        source_label: format!("snapshot {}", path.display()),
        captured_at: snapshot.captured_at.clone(),
        format_version: snapshot.format_version,
    };
    let descriptors = if services.wants_tools(tags, tools) {
        filter_descriptors(snapshot.descriptors, tags, tools)
    } else {
        Vec::new()
    };
    let services = service::from_snapshot(snapshot.services, services.selection())?;
    Ok(Source {
        tools: descriptors,
        services,
        meta,
    })
}

/// Read + validate a snapshot file into a [`TypegenSnapshot`].
fn read_snapshot(path: &Path) -> Result<TypegenSnapshot, CliError> {
    let bytes = std::fs::read(path)
        .map_err(|e| generic(format!("read snapshot {}: {e}", path.display())))?;
    let snapshot: TypegenSnapshot = serde_json::from_slice(&bytes).map_err(|e| {
        invalid_args(format!(
            "snapshot {} is not a valid TypegenSnapshot: {e}",
            path.display()
        ))
    })?;
    if snapshot.format_version != SNAPSHOT_FORMAT_VERSION {
        return Err(invalid_args(format!(
            "snapshot {} has format_version {} (this build understands {})",
            path.display(),
            snapshot.format_version,
            SNAPSHOT_FORMAT_VERSION
        )));
    }
    Ok(snapshot)
}

/// Resolve once, then either emit inspection or attach for live discovery.
async fn prepare_live_context(
    attach: &RemoteAttachArgs,
    identity: Option<&Path>,
    node: u64,
    config_path: Option<&std::path::Path>,
    profile_name: &str,
    output: Option<OutputFormat>,
    destination: &Path,
) -> Result<Option<CliContext>, CliError> {
    let profile = resolve_profile(config_path, profile_name).await?;
    let remote = require_remote_attach(&profile, attach, || {
        invalid_args(
            "net-mesh typegen live discovery needs a mesh target: pass --node-addr <IP:PORT> \
             --node-pubkey <HEX> --node-id <N> --psk-hex <HEX> (each defaultable in the \
             profile), or use --from-snapshot for offline generation.",
        )
    })?;
    if attach.inspect_target {
        let mut view =
            crate::target::inspect(&profile, attach, identity, Some(&remote), "remote").await?;
        view.destination = Some(destination.to_path_buf());
        view.emit(output)?;
        return Ok(None);
    }
    CliContext::build_with_remote(&profile, identity, node, false, remote)
        .await
        .map(Some)
}

async fn fetch_live_source(
    tags: &[String],
    tools: &[String],
    services: &ServiceArgs,
    ctx: CliContext,
    deadline: Option<crate::deadline::Deadline>,
) -> Result<Source, CliError> {
    let mesh = ctx.require_mesh()?;
    let descriptors = if services.wants_tools(tags, tools) {
        let descriptors = Box::pin(live::acquire(mesh, tags, tools, deadline)).await?;
        // Broad observation may legitimately end empty, but must not imply
        // that the entire mesh has no tools (or that a requested ID was
        // satisfied).
        if descriptors.is_empty() {
            eprintln!(
                "warning: live discovery found no tools within 5s — the capability fold may \
                 still be populating, or this node advertises none; proceeding with an empty \
                 set."
            );
        }
        descriptors
    } else {
        Vec::new()
    };
    let services = Box::pin(service::acquire(mesh, services.selection(), deadline)).await?;

    let meta = GenMeta {
        source_label: "live discovery".to_string(),
        captured_at: now_rfc3339(),
        format_version: SNAPSHOT_FORMAT_VERSION,
    };
    Ok(Source {
        tools: descriptors,
        services,
        meta,
    })
}

/// Await every explicitly requested ID after both filters. Without IDs,
/// observe the whole bounded window; this is not a complete mesh inventory.
/// The caller's absolute CLI deadline can interrupt this observation.
async fn discover_with_timeout(
    mut observe: impl FnMut() -> Vec<ToolDescriptor>,
    tags: &[String],
    requested: &[String],
    budget: Duration,
) -> Result<Vec<ToolDescriptor>, CliError> {
    let end = tokio::time::Instant::now() + budget;
    loop {
        let selected = filter_descriptors(observe(), tags, requested);
        let missing: std::collections::BTreeSet<&str> = requested
            .iter()
            .filter(|id| !selected.iter().any(|d| d.tool_id == **id))
            .map(String::as_str)
            .collect();
        if !requested.is_empty() && missing.is_empty() {
            return Ok(selected);
        }
        if tokio::time::Instant::now() >= end {
            if !missing.is_empty() {
                return Err(CliError::new(
                    crate::error::ExitCodeKind::Timeout,
                    format!(
                        "live discovery budget elapsed; requested tools not observed after filters: {}. This does not prove mesh-wide absence; no output was written.",
                        missing.into_iter().collect::<Vec<_>>().join(", ")
                    ),
                ));
            }
            return Ok(selected);
        }
        tokio::time::sleep_until(
            (tokio::time::Instant::now() + Duration::from_millis(200)).min(end),
        )
        .await;
    }
}

/// Apply `--tag` (ANY-match over `descriptor.tags`) and `--tool` (exact id)
/// filters. Empty filters are no-ops.
fn filter_descriptors(
    descriptors: Vec<ToolDescriptor>,
    tags: &[String],
    tools: &[String],
) -> Vec<ToolDescriptor> {
    let by_tag: Vec<ToolDescriptor> = if tags.is_empty() {
        descriptors
    } else {
        descriptors
            .into_iter()
            .filter(|d| d.tags.iter().any(|t| tags.contains(t)))
            .collect()
    };
    filter_by_tools(by_tag, tools)
}

/// Groups of tool ids that sanitize to the same module name under the
/// target language's `module_name` (only genuine collisions — groups of
/// size ≥ 2 — are returned, sorted by basename for deterministic output).
fn basename_collisions(
    descriptors: &[ToolDescriptor],
    module_name: fn(&str) -> String,
) -> Vec<(String, Vec<String>)> {
    let mut groups: std::collections::BTreeMap<String, Vec<String>> =
        std::collections::BTreeMap::new();
    for d in descriptors {
        groups
            .entry(module_name(&d.tool_id))
            .or_default()
            .push(d.tool_id.clone());
    }
    groups
        .into_iter()
        .filter(|(_, ids)| ids.len() > 1)
        .collect()
}

fn filter_by_tools(descriptors: Vec<ToolDescriptor>, tools: &[String]) -> Vec<ToolDescriptor> {
    if tools.is_empty() {
        descriptors
    } else {
        descriptors
            .into_iter()
            .filter(|d| tools.contains(&d.tool_id))
            .collect()
    }
}

// ── output writer ───────────────────────────────────────────────────

/// Write every generated file under `out`, creating parent dirs. Returns
/// the file count.
async fn write_generated(out: &Path, files: &[GeneratedFile]) -> Result<u64, CliError> {
    for file in files {
        let dest = out.join(rel_to_os_path(&file.rel_path));
        if let Some(parent) = dest.parent() {
            tokio::fs::create_dir_all(parent)
                .await
                .map_err(|e| generic(format!("create dir {}: {e}", parent.display())))?;
        }
        tokio::fs::write(&dest, file.contents.as_bytes())
            .await
            .map_err(|e| generic(format!("write {}: {e}", dest.display())))?;
    }
    Ok(files.len() as u64)
}

/// Map a forward-slash relative path to an OS path.
fn rel_to_os_path(rel: &str) -> PathBuf {
    rel.split('/').collect()
}

// ── shared naming helpers ───────────────────────────────────────────

/// PascalCase a tool id for a type name: `acme/web_search` → `AcmeWebSearch`.
/// Splits on any non-alphanumeric character; a leading digit is prefixed
/// with `_` so the result is a valid identifier.
pub(crate) fn pascal_case(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut new_word = true;
    for ch in s.chars() {
        if ch.is_ascii_alphanumeric() {
            if new_word {
                out.extend(ch.to_uppercase());
            } else {
                out.push(ch);
            }
            new_word = false;
        } else {
            new_word = true;
        }
    }
    if out.chars().next().is_some_and(|c| c.is_ascii_digit()) {
        out.insert(0, '_');
    }
    if out.is_empty() {
        out.push('_');
    }
    out
}

/// Filesystem-safe module base name: every char outside `[A-Za-z0-9_]`
/// becomes `_`. `acme/web_search` → `acme_web_search`.
pub(crate) fn module_basename(tool_id: &str) -> String {
    let mut out: String = tool_id
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect();
    if out.chars().next().is_some_and(|c| c.is_ascii_digit()) {
        out.insert(0, '_');
    }
    if out.is_empty() {
        out.push('_');
    }
    out
}

/// RFC 3339 UTC timestamp for "now". Hand-rolled (no time crate in the CLI
/// deps) via the civil-from-days algorithm.
fn now_rfc3339() -> String {
    let secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let days = (secs / 86_400) as i64;
    let rem = secs % 86_400;
    let (h, mi, s) = (rem / 3600, (rem % 3600) / 60, rem % 60);
    let (y, m, d) = civil_from_days(days);
    format!("{y:04}-{m:02}-{d:02}T{h:02}:{mi:02}:{s:02}Z")
}

/// Days since the Unix epoch → `(year, month, day)` (Howard Hinnant's
/// `civil_from_days`).
fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = (if mp < 10 { mp + 3 } else { mp - 9 }) as u32;
    (if m <= 2 { y + 1 } else { y }, m, d)
}

// ── output views ────────────────────────────────────────────────────

/// Omits a count that is zero, so the output of a run that selects no
/// service is what it was before services existed.
fn is_zero(count: &u64) -> bool {
    *count == 0
}

#[derive(Serialize)]
struct GenerateView {
    language: String,
    tool_count: u64,
    #[serde(skip_serializing_if = "is_zero")]
    service_count: u64,
    files_written: u64,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    skipped: Vec<String>,
    out: String,
}

#[derive(Serialize)]
struct SnapshotView {
    tool_count: u64,
    #[serde(skip_serializing_if = "is_zero")]
    service_count: u64,
    schema_bytes: u64,
    out: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pascal_case_handles_separators_and_digits() {
        assert_eq!(pascal_case("acme/web_search"), "AcmeWebSearch");
        assert_eq!(pascal_case("vendor.tool-name"), "VendorToolName");
        assert_eq!(pascal_case("3d_render"), "_3dRender");
        assert_eq!(pascal_case("already"), "Already");
    }

    #[test]
    fn module_basename_sanitizes() {
        assert_eq!(module_basename("acme/web_search"), "acme_web_search");
        assert_eq!(module_basename("a.b/c"), "a_b_c");
        assert_eq!(module_basename("9lives"), "_9lives");
    }

    #[test]
    fn civil_from_days_known_dates() {
        assert_eq!(civil_from_days(0), (1970, 1, 1));
        assert_eq!(civil_from_days(18_993), (2022, 1, 1));
    }

    /// A snapshot that captured no service is byte for byte what it was
    /// before the field existed, a snapshot from before it still reads,
    /// and one with services round-trips them.
    #[test]
    fn snapshot_services_are_additive() {
        let mut snap = TypegenSnapshot {
            format_version: SNAPSHOT_FORMAT_VERSION,
            captured_at: "2026-12-18T10:00:00Z".into(),
            source_query: SnapshotQuery::default(),
            descriptors: vec![],
            services: vec![],
        };
        let json = serde_json::to_string(&snap).expect("ser");
        assert_eq!(
            json,
            r#"{"format_version":1,"captured_at":"2026-12-18T10:00:00Z","source_query":{"tags":[],"tools":[]},"descriptors":[]}"#
        );
        let old: TypegenSnapshot = serde_json::from_str(&json).expect("an older snapshot");
        assert!(old.services.is_empty());
        assert!(!old.source_query.all_services);

        snap.services = vec![service::tests::record("summarize")];
        snap.source_query.services = vec!["summarize".into()];
        let json = serde_json::to_string(&snap).expect("ser");
        let back: TypegenSnapshot = serde_json::from_str(&json).expect("de");
        assert_eq!(back.services, snap.services);
        assert_eq!(back.source_query.services, ["summarize"]);
    }

    /// Services are opt-in and tools keep their old default: a run that
    /// selects nothing takes every tool, and one that names only services
    /// takes no tool unless it asks for them.
    #[test]
    fn naming_only_services_selects_no_tools() {
        let none = ServiceArgs::default();
        assert!(none.wants_tools(&[], &[]));
        assert!(none.selection().is_none());

        let named = ServiceArgs {
            services: vec!["summarize".into()],
            ..Default::default()
        };
        assert!(!named.wants_tools(&[], &[]));
        assert!(named.wants_tools(&["search".into()], &[]));
        assert!(named.wants_tools(&[], &["web_search".into()]));

        let everything = ServiceArgs {
            all_services: true,
            all_tools: true,
            ..Default::default()
        };
        assert!(everything.wants_tools(&[], &[]));
        assert!(!ServiceArgs {
            all_services: true,
            ..Default::default()
        }
        .wants_tools(&[], &[]));
    }

    pub(super) fn desc(tool_id: &str) -> ToolDescriptor {
        ToolDescriptor {
            tool_id: tool_id.into(),
            name: tool_id.into(),
            version: "1.0.0".into(),
            description: None,
            input_schema: None,
            output_schema: None,
            requires: vec![],
            estimated_time_ms: 0,
            stateless: true,
            streaming: false,
            tags: vec![],
            pricing_terms: None,
            node_count: 1,
        }
    }

    #[tokio::test]
    async fn discovery_waits_for_all_requested_ids_after_tag_filtering() {
        let mut observations = 0;
        let result = discover_with_timeout(
            || {
                observations += 1;
                let mut wanted = desc("wanted");
                if observations > 1 {
                    wanted.tags.push("selected".into());
                }
                vec![desc("unrelated"), wanted, desc("second")]
            },
            &["selected".into()],
            &["wanted".into()],
            Duration::from_millis(20),
        )
        .await
        .unwrap();
        assert_eq!(observations, 2);
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].tool_id, "wanted");
    }

    #[tokio::test]
    async fn discovery_missing_ids_fail_and_broad_selection_observes_full_window() {
        let error = discover_with_timeout(
            || vec![desc("present")],
            &[],
            &["present".into(), "missing".into(), "missing".into()],
            Duration::ZERO,
        )
        .await
        .unwrap_err();
        assert!(error
            .to_string()
            .contains("requested tools not observed after filters: missing."));
        let mut observations = 0;
        let result = discover_with_timeout(
            || {
                observations += 1;
                if observations == 1 {
                    vec![desc("early")]
                } else {
                    vec![desc("early"), desc("late")]
                }
            },
            &[],
            &[],
            Duration::from_millis(20),
        )
        .await
        .unwrap();
        assert_eq!(observations, 2);
        assert_eq!(result.len(), 2);
    }

    #[test]
    fn basename_collisions_detects_only_clashing_ids() {
        // `web-search` and `web_search` both sanitize to `web_search`.
        let descriptors = vec![
            desc("acme/web-search"),
            desc("acme/web_search"),
            desc("acme/maps"),
        ];
        let collisions = basename_collisions(&descriptors, module_basename);
        assert_eq!(collisions.len(), 1, "{collisions:?}");
        assert_eq!(collisions[0].0, "acme_web_search");
        assert_eq!(
            collisions[0].1,
            vec!["acme/web-search".to_string(), "acme/web_search".to_string()]
        );
    }

    #[test]
    fn python_module_collisions_count_the_keyword_suffix() {
        // `from` becomes the Python package `from_`, which a literal
        // `from_` tool id also names.
        let descriptors = vec![desc("from"), desc("from_")];
        assert!(basename_collisions(&descriptors, module_basename).is_empty());
        let collisions = basename_collisions(&descriptors, python::py_module_name);
        assert_eq!(collisions.len(), 1, "{collisions:?}");
        assert_eq!(collisions[0].0, "from_");
    }

    #[test]
    fn snapshot_round_trips() {
        let snap = TypegenSnapshot {
            format_version: SNAPSHOT_FORMAT_VERSION,
            captured_at: "2026-06-04T10:00:00Z".into(),
            source_query: SnapshotQuery {
                tags: vec!["search".into()],
                tools: vec![],
                ..Default::default()
            },
            descriptors: vec![],
            services: vec![],
        };
        let json = serde_json::to_string(&snap).expect("ser");
        let back: TypegenSnapshot = serde_json::from_str(&json).expect("de");
        assert_eq!(back.format_version, SNAPSHOT_FORMAT_VERSION);
        assert_eq!(back.source_query.tags, vec!["search".to_string()]);
    }
}
