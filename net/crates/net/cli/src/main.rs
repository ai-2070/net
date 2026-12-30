//! `net` — unified command-line interface for the Net mesh SDK.
//!
//! Phase 1 of `NET_CLI_PLAN.md`: scaffolding + read-only surface.
//! Subsequent phases bolt admin writes / nRPC / ICE / daemon-run /
//! blob absorption on top of the same routing skeleton.
//!
//! # Entry point shape
//!
//! `tokio::main` builds the multi-thread runtime once, parses the
//! global `Cli` struct via clap, builds a `CliContext` (config +
//! identity + tracing — see `context.rs`), then dispatches to the
//! matched subcommand. Every subcommand returns an `ExitCode` —
//! typed errors flow through `error::ExitCodeKind` which maps
//! onto the documented exit table at `NET_CLI_PLAN.md:§"Exit
//! codes (locked)"`.
//!
//! # Module map
//!
//! - [`commands`] — one module per top-level subcommand.
//! - [`config`] — profile-file parsing + env-var fallback.
//! - [`output`] — `--output (json|yaml|ndjson|table|text)` dispatch.
//! - [`error`] — typed exit-code surface; `main` returns its code.
//! - [`prelude`] — re-exports the SDK types every command imports.

mod commands;
mod config;
mod context;
mod deadline;
mod error;
mod output;
mod parsers;
mod prelude;
mod secret;
mod target;

use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Parser, Subcommand};

use crate::error::CliError;
use crate::output::OutputFormat;

/// Global argv shape — applies to every subcommand.
#[derive(Parser, Debug)]
#[command(
    name = "net-mesh",
    bin_name = "net-mesh",
    version,
    about = "Unified command-line interface for the Net mesh.",
    // Help is the only documentation an installed binary carries, so it has
    // to stand on its own. This used to end with "See NET_CLI_PLAN.md for the
    // full surface" — a repository file that ships in no package, so the one
    // pointer offered to a user who had just run `pip install net-mesh-cli`
    // named something they could not open.
    long_about = "net-mesh is the operational counterpart to net-deck — \
                  a non-interactive command-line tool that wraps \
                  the Rust SDK for one-shot operator commands, CI \
                  scripting, daemon authoring, and ad-hoc cluster \
                  inspection.\n\n\
                  Run `net-mesh help <command>` for any subcommand, or see \
                  https://ai2070.net/docs/reference/cli for the full surface."
)]
struct Cli {
    /// Profile file path. Defaults to `$XDG_CONFIG_HOME/net-mesh/config.toml`.
    #[arg(long, global = true, env = "NET_MESH_CONFIG")]
    config: Option<PathBuf>,

    /// Named profile within the config file (default: default).
    #[arg(long, global = true, env = "NET_MESH_PROFILE")]
    profile: Option<String>,

    /// Read the profile even when it is group/world-accessible or
    /// owned by another user.
    ///
    /// The profile can hold `psk_hex`, the mesh-membership root secret,
    /// so a file another local user can read is refused by default:
    /// that user can join the mesh. Use this only where the deployment
    /// genuinely cannot satisfy owner-only permissions.
    ///
    /// Distinct from the per-command `--insecure-permissions`, which
    /// downgrades the gate on the identity, org or subnet key file that
    /// command names. This one is about the profile.
    //
    // A separate flag rather than making the per-command one global:
    // clap propagates a `global = true` arg into every subcommand, and
    // `identity`, `org`, `subnet` and `node` already define
    // `--insecure-permissions` themselves, so reusing the name is a
    // duplicate-argument panic. Sharing it would also be wrong on the
    // merits — see `config::set_insecure_permissions`.
    #[arg(long, global = true, env = "NET_MESH_INSECURE_CONFIG_PERMISSIONS")]
    insecure_config_permissions: bool,

    /// Output format. Auto-detects `table`/`text` for TTY stdout
    /// and `json`/`ndjson` for non-TTY when omitted.
    #[arg(long, global = true, value_enum)]
    output: Option<OutputFormat>,

    /// Suppress progress diagnostics on stderr.
    #[arg(long, short = 'q', global = true)]
    quiet: bool,

    /// Increase verbosity. `-v` = info, `-vv` = debug, `-vvv` = trace.
    #[arg(long, short = 'v', global = true, action = clap::ArgAction::Count)]
    verbose: u8,

    /// Disable ANSI colour in table / text output and in the diagnostics
    /// written to stderr.
    ///
    /// Setting `NO_COLOR` in the environment to any non-empty value does the
    /// same thing, per the <https://no-color.org> convention.
    //
    // Everything below this line is a plain comment, not a doc comment, and
    // that is the point: clap renders doc comments as long help, so this
    // maintenance history used to print to operators running `--help`. It
    // belongs in the source, not in the shipped binary's user interface.
    //
    // Deliberately NOT `env = "NO_COLOR"`. On a `bool` field clap parses the
    // VARIABLE'S VALUE as a bool literal, so the near-universal `NO_COLOR=1`
    // spelling made EVERY subcommand exit 2 with
    // `error: invalid value '1' for '--no-color'` before the CLI did any work
    // at all. The env var is resolved by hand in `main` instead (see
    // `no_color_from_env`), to the actual convention.
    #[arg(long, global = true)]
    no_color: bool,

    /// Total budget for remote aggregator ls/query/spawn/scale, transfer
    /// ls/status/cancel, recv-blob network acquisition, and live typegen
    /// acquisition (not output writes), plus mcp serve/wrap startup (not lifetime).
    /// Unsupported combinations fail before execution.
    /// Omitting this retains the command's existing limits.
    #[arg(long, global = true, value_parser = humantime::parse_duration)]
    timeout: Option<std::time::Duration>,

    #[command(subcommand)]
    command: Command,
}

/// Top-level subcommand dispatch. Each variant maps onto a module
/// under [`commands`]. New subcommands plug in by adding a variant
/// here + a matching `mod` declaration in `commands/mod.rs`.
#[derive(Subcommand, Debug)]
enum Command {
    /// Print the SDK version + build metadata.
    Version,
    /// Operator identity authoring + inspection.
    #[command(subcommand)]
    Identity(commands::identity::IdentityCommand),

    /// Start one long-lived production node for this profile (foreground).
    Up(commands::lifecycle::UpArgs),

    /// Ask this profile's running node to drain and stop, and verify it did.
    Down(commands::lifecycle::DownArgs),

    /// Enrollment ledger setup for `up --enroll`.
    #[command(subcommand)]
    Enrollment(commands::enrollment::EnrollmentCommand),

    /// Create, inspect and manage join tokens on the running `up --enroll` node.
    #[command(subcommand)]
    Invite(commands::enrollment::InviteCommand),

    /// Join a mesh from a `netmesh-join_` token (confirm, redeem, install, attach).
    Join(commands::enrollment::JoinArgs),

    /// Leave the mesh this state directory joined: stop its running node,
    /// erase the delivered credentials and keep the device identity.
    Leave(commands::lifecycle::LeaveArgs),

    /// Run an open mesh that anybody may join: hub contacts and the signed
    /// descriptor.
    #[command(subcommand)]
    Mesh(commands::mesh::MeshCommand),

    /// Run a blind UDP relay (the fallback path for unreachable devices).
    #[command(subcommand)]
    Relay(commands::relay::RelayCommand),
    /// Offline previews or temporary-supervisor admin commits (--local).
    #[command(subcommand)]
    Admin(commands::admin::AdminCommand),
    /// Temporary-supervisor ICE simulation/commit (--local).
    #[command(subcommand)]
    Ice(commands::ice::IceCommand),
    /// Temporary-supervisor snapshot reads (--local).
    #[command(subcommand)]
    Snapshot(commands::snapshot::SnapshotCommand),
    /// Temporary-supervisor audit reads/streams (--local).
    #[command(subcommand)]
    Audit(commands::audit::AuditCommand),
    /// Temporary-supervisor log stream (--local).
    #[command(subcommand)]
    Log(LogCommand),
    /// Temporary-supervisor failure stream (--local).
    #[command(subcommand)]
    Failures(FailuresCommand),
    /// Temporary capability reads (--local) or offline announcement authoring.
    #[command(subcommand)]
    Cap(commands::cap::CapCommand),
    /// Temporary-supervisor peer listing (--local).
    #[command(subcommand)]
    Peer(PeerCommand),
    /// Temporary-supervisor daemon listing (--local).
    #[command(subcommand)]
    Daemon(DaemonCommand),
    /// NetDB local KV adapters (Cortex-backed tasks + memories).
    #[command(subcommand)]
    Netdb(commands::netdb::NetdbCommand),
    /// Organization authority: offline root tools, org links (invite /
    /// approve / join), removal, leave and member standing.
    #[command(subcommand)]
    Org(commands::org::OrgCommand),
    /// This profile's running node (`status`) and org ownership (`adopt`).
    #[command(subcommand)]
    Node(commands::node::NodeCommand),
    /// Browser-facing anchor surface: bootstrap credentials
    /// (plan §5 Layer 0, Stage 4b).
    #[command(subcommand)]
    Anchor(commands::anchor::AnchorCommand),
    /// Subnet authority: offline issuance, subnet links (invite / join),
    /// removal, leave and members; temporary topology reads (--local).
    #[command(subcommand)]
    Subnet(commands::subnet::SubnetCommand),
    /// Temporary gateway reads (--local); export is unsupported.
    #[command(subcommand)]
    Gateway(commands::gateway::GatewayCommand),
    /// Channel credentials: offline grants, serving, status, publish and
    /// leave on the running node; temporary registry reads (--local).
    #[command(subcommand)]
    Channel(commands::channel::ChannelCommand),
    /// Temporary inspection (--local) or explicitly targeted aggregator RPC.
    #[command(subcommand)]
    Aggregator(commands::aggregator::AggregatorCommand),
    /// Blob + directory transfer (recv/send/ls/status/cancel).
    #[command(subcommand)]
    Transfer(commands::transfer::TransferCommand),
    /// Wrap a local stdio MCP server as owner-only mesh capabilities.
    Wrap(commands::wrap::WrapArgs),
    /// MCP bridge — expose mesh capabilities to a local MCP host (`serve`).
    #[command(subcommand)]
    Mcp(commands::mcp::McpCommand),
    /// Caller-side credential/header forwarding policy + audit (deny-by-default).
    #[command(subcommand)]
    Forwarding(commands::forwarding::ForwardingCommand),
    /// Generate typed language bindings from discovered tool descriptors.
    #[command(subcommand)]
    Typegen(commands::typegen::TypegenCommand),
    /// Emit a shell-completion script (bash/zsh/fish/powershell).
    Completion(commands::completion::CompletionArgs),
    /// Emit the troff(1) man page on stdout.
    Man,
    // `net-mesh db` (MeshDB federated query plane) ships once the SDK
    // exposes a `MeshOsRuntime::chain_reader()` accessor — see
    // `commands/db.rs` for the design stub and
    // `NET_CLI_PLAN.md §8`. `net-mesh port (gateway|probe-peer|
    // try-map)` waits on the same mesh-adapter access.
}

#[derive(Subcommand, Debug)]
enum LogCommand {
    /// Tail the log stream.
    Tail(commands::logs::LogTailArgs),
}

#[derive(Subcommand, Debug)]
enum FailuresCommand {
    /// Tail the failure stream.
    Tail(commands::logs::FailuresTailArgs),
}

#[derive(Subcommand, Debug)]
enum PeerCommand {
    /// List peers known to the local snapshot.
    Ls(commands::peer::LsArgs),
    // reflex / nat / reclassify-nat / set-reflex / clear-reflex
    // land once the SDK exposes a mesh adapter accessor on the
    // runtime — followup within Phase 1.
}

#[derive(Subcommand, Debug)]
enum DaemonCommand {
    /// List daemons known to the local snapshot.
    Ls(commands::daemon::LsArgs),
}

/// `$NO_COLOR` per <https://no-color.org>: colour is disabled when the variable
/// is PRESENT and non-empty, *whatever* the value. `NO_COLOR=1`, `NO_COLOR=x`
/// and `NO_COLOR=false` all disable it; only absent or empty leaves it on.
///
/// That "whatever the value" clause is the whole reason this is hand-rolled
/// rather than `env = "NO_COLOR"` on the clap field — see [`Cli::no_color`].
fn no_color_from_env() -> bool {
    std::env::var_os("NO_COLOR").is_some_and(|v| !v.is_empty())
}

/// The stack the commands run on. Windows gives the main thread 1 MiB, and a
/// debug build needs more than that to write the man page of every command.
const STACK: usize = 8 * 1024 * 1024;

fn main() -> ExitCode {
    let commands = std::thread::Builder::new().stack_size(STACK).spawn(run);
    match commands.map(std::thread::JoinHandle::join) {
        Ok(Ok(code)) => code,
        // It has said why it panicked; this is the code a panic exits with.
        Ok(Err(_)) => ExitCode::from(101),
        Err(e) => {
            eprintln!("net-mesh: cannot start a thread: {e}");
            ExitCode::FAILURE
        }
    }
}

#[tokio::main(flavor = "multi_thread")]
async fn run() -> ExitCode {
    let mut cli = Cli::parse();
    cli.no_color |= no_color_from_env();
    // Before dispatch, and therefore before any subcommand resolves a
    // profile. `ConfigFile::load` reads it from there rather than
    // taking it as an argument — see `config::set_insecure_permissions`.
    config::set_insecure_permissions(cli.insecure_config_permissions);
    install_tracing(cli.verbose, cli.quiet, cli.no_color);

    match dispatch(cli).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            // Print the kind + message to stderr; the exit code
            // carries the discriminator for scripting consumers.
            eprintln!("net-mesh: {}", e);
            ExitCode::from(e.code())
        }
    }
}

async fn dispatch(cli: Cli) -> Result<(), CliError> {
    if let Some(timeout) = cli.timeout {
        use commands::aggregator::AggregatorCommand;
        use commands::transfer::TransferCommand;
        use commands::typegen::TypegenCommand;
        let supported = match &cli.command {
            Command::Aggregator(AggregatorCommand::Query(a)) => !a.attach.inspect_target,
            Command::Aggregator(AggregatorCommand::Spawn(a)) => !a.attach.inspect_target,
            Command::Aggregator(AggregatorCommand::Scale(a)) => !a.attach.inspect_target,
            Command::Aggregator(AggregatorCommand::Ls(a)) => {
                !a.scope.local && !a.attach.inspect_target
            }
            Command::Transfer(TransferCommand::Ls(a)) => !a.attach.inspect_target,
            Command::Transfer(TransferCommand::Status(a)) => !a.attach.inspect_target,
            Command::Transfer(TransferCommand::Cancel(a)) => !a.attach.inspect_target,
            Command::Transfer(TransferCommand::RecvBlob(a)) => !a.attach.inspect_target,
            Command::Typegen(TypegenCommand::Generate(a)) => {
                a.from_snapshot.is_none() && !a.attach.inspect_target
            }
            Command::Typegen(TypegenCommand::Snapshot(a)) => !a.attach.inspect_target,
            Command::Mcp(commands::mcp::McpCommand::Serve(a)) => !a.remote.inspect_target,
            Command::Wrap(a) => !a.remote.inspect_target,
            _ => false,
        };
        if !supported {
            return Err(error::invalid_args("--timeout is not supported for this command/mode; supported for remote aggregator ls/query/spawn/scale, transfer ls/status/cancel/recv-blob, live typegen acquisition and mcp serve/wrap startup. Remove --timeout to use the command's existing limits"));
        }
        let deadline = deadline::Deadline::after(timeout)?;
        // These commands bound acquisition internally without cancelling writes.
        if matches!(
            &cli.command,
            Command::Typegen(_)
                | Command::Transfer(TransferCommand::RecvBlob(_))
                | Command::Mcp(commands::mcp::McpCommand::Serve(_))
                | Command::Wrap(_)
        ) {
            return Box::pin(dispatch_inner(cli, Some(deadline))).await;
        }
        return deadline.run(Box::pin(dispatch_inner(cli, None))).await;
    }
    // Each branch otherwise embeds the entire command tree's future in this
    // frame, overflowing the Windows main stack in optional-feature builds.
    Box::pin(dispatch_inner(cli, None)).await
}

async fn dispatch_inner(cli: Cli, deadline: Option<deadline::Deadline>) -> Result<(), CliError> {
    let output = cli.output;
    let config_path = cli.config.as_deref();
    let profile = cli.profile.as_deref().unwrap_or("default");
    // Explicit selectors (including environment selections and an explicit
    // "default") are never silently ignored by offline/utility commands.
    // Do not load implicit configuration here: commands that do not use it
    // remain independent of unrelated default configuration and credentials.
    if cli.config.is_some() || cli.profile.is_some() {
        deadline::run_optional(deadline, context::resolve_profile(config_path, profile)).await?;
    }
    let quiet = cli.quiet;
    match cli.command {
        Command::Version => commands::version::run(output).await,
        Command::Identity(cmd) => commands::identity::run(cmd, output, config_path, profile).await,
        Command::Up(args) => {
            Box::pin(commands::lifecycle::run_up(
                args,
                output,
                config_path,
                profile,
            ))
            .await
        }
        Command::Down(args) => commands::lifecycle::run_down(args, output, profile).await,
        Command::Enrollment(cmd) => {
            commands::enrollment::run_enrollment(cmd, output, profile).await
        }
        Command::Invite(cmd) => commands::enrollment::run_invite(cmd, output, profile).await,
        Command::Mesh(cmd) => commands::mesh::run(cmd, output, profile).await,
        Command::Relay(cmd) => commands::relay::run(cmd, output).await,
        Command::Join(args) => {
            Box::pin(commands::enrollment::run_join(args, output, profile)).await
        }
        Command::Leave(args) => commands::lifecycle::run_leave(args, output, profile).await,
        Command::Admin(cmd) => commands::admin::run(cmd, output, config_path, profile).await,
        Command::Ice(cmd) => commands::ice::run(cmd, output, config_path, profile).await,
        Command::Snapshot(cmd) => commands::snapshot::run(cmd, output, config_path, profile).await,
        Command::Audit(cmd) => commands::audit::run(cmd, output, config_path, profile).await,
        Command::Log(LogCommand::Tail(args)) => {
            commands::logs::run_log_tail(args, output, config_path, profile).await
        }
        Command::Failures(FailuresCommand::Tail(args)) => {
            commands::logs::run_failures_tail(args, output, config_path, profile).await
        }
        Command::Cap(cmd) => commands::cap::run(cmd, output, config_path, profile).await,
        Command::Peer(PeerCommand::Ls(args)) => {
            commands::peer::run_ls(args, output, config_path, profile).await
        }
        Command::Daemon(DaemonCommand::Ls(args)) => {
            commands::daemon::run_ls(args, output, config_path, profile).await
        }
        Command::Netdb(cmd) => commands::netdb::run(cmd, output, config_path, profile).await,
        Command::Org(cmd) => commands::org::run(cmd, output, config_path, profile).await,
        Command::Node(cmd) => commands::node::run(cmd, output, config_path, profile).await,
        Command::Anchor(cmd) => commands::anchor::run(cmd, output, config_path, profile).await,
        Command::Subnet(cmd) => commands::subnet::run(cmd, output, config_path, profile).await,
        Command::Gateway(cmd) => commands::gateway::run(cmd, output, config_path, profile).await,
        Command::Channel(cmd) => commands::channel::run(cmd, output, config_path, profile).await,
        Command::Aggregator(cmd) => {
            commands::aggregator::run(cmd, output, config_path, profile).await
        }
        Command::Transfer(cmd) => {
            Box::pin(commands::transfer::run(
                cmd,
                output,
                config_path,
                profile,
                quiet,
                deadline,
            ))
            .await
        }
        Command::Wrap(args) => {
            Box::pin(commands::wrap::run(
                args,
                output,
                config_path,
                profile,
                deadline,
            ))
            .await
        }
        Command::Mcp(cmd) => {
            Box::pin(commands::mcp::run(
                cmd,
                output,
                config_path,
                profile,
                deadline,
            ))
            .await
        }
        Command::Forwarding(cmd) => {
            commands::forwarding::run(cmd, output, config_path, profile).await
        }
        Command::Typegen(cmd) => {
            // Keep acquisition's nested timeout futures off the dispatch stack,
            // including for unrelated commands on Windows' smaller main stack.
            Box::pin(commands::typegen::run(
                cmd,
                output,
                config_path,
                profile,
                deadline,
            ))
            .await
        }
        Command::Completion(args) => commands::completion::run::<Cli>(args),
        Command::Man => commands::man::run::<Cli>(),
    }
}

/// Wire tracing-subscriber to the `-v` count. `-q` short-circuits
/// to `error` level so the binary stays silent on the diagnostic
/// channel; explicit `-v` always overrides.
///
/// `no_color` is the resolved `--no-color` / `NO_COLOR` setting (CINF-02).
/// The formatter's own default reads only `NO_COLOR`, so `--no-color`
/// alone still printed coloured warnings.
fn install_tracing(verbose: u8, quiet: bool, no_color: bool) {
    use tracing_subscriber::{fmt, EnvFilter};

    let level = if quiet && verbose == 0 {
        "error"
    } else {
        match verbose {
            0 => "warn",
            1 => "info",
            2 => "debug",
            _ => "trace",
        }
    };

    let filter = EnvFilter::try_from_env("NET_MESH_LOG")
        .unwrap_or_else(|_| EnvFilter::new(format!("net={level},net_sdk={level}")));

    let _ = fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .with_ansi(!no_color)
        .compact()
        .try_init();
}

// Self-contained duration parser for the `--timeout` /
// `--drain-for` / `--ttl` flags. Mirrors the small subset of the
// `humantime` crate's syntax that operator-facing flags need;
// the real `humantime` crate is intentionally not in the dep
// list (the parser is ~50 lines and avoids an extra build edge
// for one value-parser shim).
mod humantime {
    use std::time::Duration;

    /// Parse a human-readable duration string. Accepts:
    ///
    /// - A bare integer (`30`), interpreted as seconds.
    /// - A unit-suffixed value (`500ms`, `2m`, `1h`).
    /// - Composite components separated by an optional single
    ///   space (`1h30m`, `1h 30m`).
    ///
    /// Every component after a bare integer must carry a unit
    /// (`1m5` is rejected, not silently 65s), and whitespace is
    /// only allowed between components (not inside a number).
    /// Overflow on the unit multiplication is a typed error.
    pub(crate) fn parse_duration(s: &str) -> Result<Duration, String> {
        let s = s.trim();
        if s.is_empty() {
            return Err("empty duration".into());
        }
        // Bare-integer fast path — `30` parses as 30s. Anything
        // else requires an explicit unit on every numeric
        // component so `1m5` can't silently mean 65s.
        if s.chars().all(|c| c.is_ascii_digit()) {
            let value: u64 = s.parse().map_err(|_| format!("invalid integer {s:?}"))?;
            return Ok(Duration::from_secs(value));
        }

        let mut total = Duration::ZERO;
        let mut digits = String::new();
        let mut units = String::new();
        let mut between_components = false;
        for c in s.chars() {
            if c.is_ascii_digit() {
                if !units.is_empty() {
                    total = total
                        .checked_add(apply_unit(&digits, &units)?)
                        .ok_or_else(|| format!("duration overflow in {s:?}"))?;
                    digits.clear();
                    units.clear();
                }
                digits.push(c);
                between_components = false;
            } else if c.is_alphabetic() {
                if digits.is_empty() {
                    return Err(format!("unit {c:?} with no preceding number"));
                }
                units.push(c);
                between_components = false;
            } else if c.is_whitespace() {
                // Whitespace is only valid as a component
                // separator (after a complete `<number><unit>`),
                // never inside a number or unit.
                if !units.is_empty() {
                    total = total
                        .checked_add(apply_unit(&digits, &units)?)
                        .ok_or_else(|| format!("duration overflow in {s:?}"))?;
                    digits.clear();
                    units.clear();
                    between_components = true;
                } else if !between_components {
                    return Err(format!("unexpected whitespace inside duration {s:?}"));
                }
            } else {
                return Err(format!("invalid character {c:?} in duration"));
            }
        }
        if units.is_empty() {
            return Err(format!("missing unit on trailing number in duration {s:?}"));
        }
        total
            .checked_add(apply_unit(&digits, &units)?)
            .ok_or_else(|| format!("duration overflow in {s:?}"))
    }

    fn apply_unit(digits: &str, unit: &str) -> Result<Duration, String> {
        let value: u64 = digits
            .parse()
            .map_err(|_| format!("invalid numeric value {digits:?}"))?;
        // Use `checked_mul` on the unit multipliers so a wildly
        // out-of-range value (`999999999999d`) surfaces as a typed
        // error instead of a silent release-mode wrap.
        let secs = match unit {
            "ns" => return Ok(Duration::from_nanos(value)),
            "us" | "µs" => return Ok(Duration::from_micros(value)),
            "ms" => return Ok(Duration::from_millis(value)),
            "s" | "sec" | "secs" => value,
            "m" | "min" | "mins" => value
                .checked_mul(60)
                .ok_or_else(|| format!("duration overflow at {value}{unit}"))?,
            "h" | "hr" | "hrs" => value
                .checked_mul(3600)
                .ok_or_else(|| format!("duration overflow at {value}{unit}"))?,
            "d" | "day" | "days" => value
                .checked_mul(86_400)
                .ok_or_else(|| format!("duration overflow at {value}{unit}"))?,
            other => return Err(format!("unknown duration unit {other:?}")),
        };
        Ok(Duration::from_secs(secs))
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn bare_integer_is_seconds() {
            assert_eq!(parse_duration("30").unwrap(), Duration::from_secs(30));
        }

        #[test]
        fn unit_suffixes() {
            assert_eq!(parse_duration("500ms").unwrap(), Duration::from_millis(500));
            assert_eq!(parse_duration("2m").unwrap(), Duration::from_secs(120));
            assert_eq!(parse_duration("1h").unwrap(), Duration::from_secs(3600));
        }

        #[test]
        fn composite_units() {
            assert_eq!(
                parse_duration("1h30m").unwrap(),
                Duration::from_secs(3600 + 30 * 60)
            );
            // Whitespace between components is fine.
            assert_eq!(
                parse_duration("1h 30m").unwrap(),
                Duration::from_secs(3600 + 30 * 60)
            );
        }

        #[test]
        fn rejects_empty_and_garbage() {
            assert!(parse_duration("").is_err());
            assert!(parse_duration("abc").is_err());
            assert!(parse_duration("10x").is_err());
        }

        #[test]
        fn rejects_trailing_unitless_number() {
            // Previously parsed silently as 65s; now rejected so
            // operators can't typo a duration into a wrong value.
            assert!(parse_duration("1m5").is_err());
        }

        #[test]
        fn rejects_whitespace_inside_a_number() {
            // Previously collapsed across the whitespace and read
            // "10 5s" as 105s; now rejected.
            assert!(parse_duration("10 5s").is_err());
        }

        #[test]
        fn rejects_overflow_on_unit_multiplication() {
            // 2^64 / 86400 ≈ 2.13e14 days; any larger value
            // overflows the u64 multiplier.
            assert!(parse_duration("999999999999999d").is_err());
        }
    }
}
