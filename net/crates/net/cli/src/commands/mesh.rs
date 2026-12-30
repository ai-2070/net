//! `net-mesh mesh (hub-contact | descriptor sign | descriptor inspect)`: run an
//! open mesh, one that anybody may join.
//!
//! The descriptor is the public join material: the mesh key, the hubs and an
//! expiry, signed by the mesh root key. The root key is an ordinary identity
//! file kept offline. A hub names itself with `hub-contact` before the first
//! descriptor exists.

use std::io::Read as _;
use std::path::{Path, PathBuf};
use std::time::Duration;

use clap::{Args, Subcommand};
use net_sdk::bootstrap_credential::Psk;
use net_sdk::enrollment::descriptor::{
    DescriptorSpec, HubContact, MeshDescriptor, DESCRIPTOR_PREFIX, MAX_DESCRIPTOR_BYTES,
};
use net_sdk::enrollment::fingerprint;
use net_sdk::enrollment::invite::EnrollmentEndpoint;
use net_sdk::identity::EntityId;
use serde::Serialize;

use super::identity::parse_entity_hex;
use super::lifecycle::{hub_keys, now_unix, state_dir};
use crate::error::{generic, invalid_args, CliError};
use crate::prelude::{emit_value, OutputFormat};

/// `net-mesh mesh ...`
#[derive(Subcommand, Debug)]
pub enum MeshCommand {
    /// Print how others reach this node as a hub, for `descriptor sign --hub`.
    /// Creates the node's identity on first use, without a mesh key.
    HubContact(HubContactArgs),
    /// The signed, public description that others join an open mesh with.
    #[command(subcommand)]
    Descriptor(DescriptorCommand),
}

/// `net-mesh mesh hub-contact` arguments.
#[derive(Args, Debug)]
pub struct HubContactArgs {
    /// Public UDP address of the hub (`host:port`); a DNS name is fine.
    #[arg(long, value_name = "HOST:PORT", required_unless_present = "relay")]
    pub addr: Option<String>,
    /// Blind relay the hub is registered with (`host:port`).
    #[arg(long, value_name = "HOST:PORT")]
    pub relay: Option<String>,
    /// The hub's state directory (as given to `net-mesh up`).
    #[arg(long, value_name = "DIR")]
    pub state_dir: Option<PathBuf>,
}

/// `net-mesh mesh descriptor ...`
#[derive(Subcommand, Debug)]
pub enum DescriptorCommand {
    /// Sign a descriptor with the mesh root key (offline). The first one makes
    /// a new mesh key; later ones build on `--previous`.
    Sign(SignArgs),
    /// Check a descriptor's signature and show what it says. This does not
    /// show that its root is the right one; `--root` checks that.
    Inspect(InspectArgs),
}

/// `net-mesh mesh descriptor sign` arguments.
#[derive(Args, Debug)]
pub struct SignArgs {
    /// Identity file of the mesh root (from `net-mesh identity generate`).
    /// Keep it offline: whoever holds it decides where joiners connect.
    #[arg(long, value_name = "PATH")]
    pub root_identity: PathBuf,
    /// The descriptor this one replaces. Its name, mesh key and hub
    /// organization are kept, and the serial goes up by one.
    #[arg(long, value_name = "PATH")]
    pub previous: Option<PathBuf>,
    /// Mesh name shown to joiners (`[A-Za-z0-9._-]`, at most 64).
    #[arg(
        long,
        value_name = "NAME",
        required_unless_present = "previous",
        conflicts_with = "previous"
    )]
    pub name: Option<String>,
    /// A hub, as `mesh hub-contact` prints it; repeat in order of preference.
    #[arg(long = "hub", value_name = "CONTACT", required = true)]
    pub hubs: Vec<String>,
    /// Organization that certifies the hubs (64 hex characters). Nodes that
    /// belong to an organization need it to accept them.
    #[arg(long, value_name = "ORG_HEX")]
    pub hub_org: Option<String>,
    /// Replace the mesh key. Every member is cut off until it has the new
    /// descriptor.
    #[arg(long, requires = "previous")]
    pub new_key: bool,
    /// How long joiners accept the descriptor.
    #[arg(long, value_name = "DURATION", default_value = "365d", value_parser = crate::humantime::parse_duration)]
    pub valid_for: Duration,
    /// Where to write the descriptor. An existing file is not replaced.
    #[arg(long, value_name = "PATH")]
    pub out: PathBuf,
}

/// `net-mesh mesh descriptor inspect` arguments.
#[derive(Args, Debug)]
pub struct InspectArgs {
    /// A descriptor file, `-` for stdin, or the `netmesh-open_` text itself.
    pub descriptor: String,
    /// Fail unless this root signed it (64 hex characters) and it is current.
    #[arg(long, value_name = "ROOT_HEX")]
    pub root: Option<String>,
}

#[derive(Serialize)]
struct DescriptorView {
    name: String,
    root: String,
    root_fingerprint: String,
    trust_domain: String,
    serial: u64,
    not_after: u64,
    expired: bool,
    hub_org: Option<String>,
    hubs: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    path: Option<String>,
}

impl DescriptorView {
    fn of(d: &MeshDescriptor) -> Self {
        Self {
            name: d.name().to_string(),
            root: hex::encode(d.root().as_bytes()),
            root_fingerprint: fingerprint(d.root()),
            trust_domain: d.trust_domain().to_string(),
            serial: d.serial(),
            not_after: d.not_after(),
            expired: now_unix() >= d.not_after(),
            hub_org: d.hub_org().map(|o| hex::encode(o.0)),
            hubs: d.hubs().iter().map(format_hub).collect(),
            path: None,
        }
    }
}

/// Dispatch `net-mesh mesh`.
pub async fn run(
    cmd: MeshCommand,
    output: Option<OutputFormat>,
    profile: &str,
) -> Result<(), CliError> {
    let fmt = OutputFormat::resolve_oneshot(output);
    let written = match cmd {
        MeshCommand::HubContact(args) => {
            let (addr, relay) = (endpoint(args.addr)?, endpoint(args.relay)?);
            let state = state_dir(args.state_dir, profile)?;
            let (entity, noise_pubkey) = tokio::task::spawn_blocking(move || hub_keys(&state))
                .await
                .map_err(|e| generic(format!("node state task failed: {e}")))??;
            let hub = format_hub(&HubContact {
                entity,
                noise_pubkey,
                endpoint: addr,
                relay,
            });
            emit_value(fmt, &serde_json::json!({ "hub": hub }))
        }
        MeshCommand::Descriptor(DescriptorCommand::Sign(args)) => {
            emit_value(fmt, &sign(args).await?)
        }
        MeshCommand::Descriptor(DescriptorCommand::Inspect(args)) => {
            let descriptor = MeshDescriptor::inspect(&read_descriptor(&args.descriptor)?)
                .map_err(|e| invalid_args(e.to_string()))?;
            if let Some(root) = &args.root {
                descriptor
                    .check(&parse_entity_hex(root)?, now_unix())
                    .map_err(|e| invalid_args(e.to_string()))?;
            }
            emit_value(fmt, &DescriptorView::of(&descriptor))
        }
    };
    written.map_err(|e| generic(format!("write output: {e}")))
}

async fn sign(args: SignArgs) -> Result<DescriptorView, CliError> {
    let hubs = args
        .hubs
        .iter()
        .map(|h| parse_hub(h))
        .collect::<Result<Vec<_>, _>>()?;
    let hub_org = args
        .hub_org
        .as_deref()
        .map(super::enrollment::parse_org_id)
        .transpose()
        .map_err(invalid_args)?;
    let root = crate::context::load_operator_identity(&args.root_identity).await?;
    let previous = match &args.previous {
        Some(path) => {
            let d = MeshDescriptor::inspect(&read_descriptor_file(path)?)
                .map_err(|e| invalid_args(format!("{}: {e}", path.display())))?;
            Some(d)
        }
        None => None,
    };
    let fresh_key = || {
        let mut key = [0u8; 32];
        getrandom::fill(&mut key).map_err(|e| generic(format!("CSPRNG unavailable: {e}")))?;
        Ok::<_, CliError>(Psk::new(key))
    };
    let spec = DescriptorSpec {
        name: match (&args.name, &previous) {
            (Some(name), _) => name.clone(),
            (None, Some(p)) => p.name().to_string(),
            (None, None) => return Err(invalid_args("--name or --previous is required")),
        },
        psk: match &previous {
            Some(p) if !args.new_key => p.psk().clone(),
            _ => fresh_key()?,
        },
        hubs,
        hub_org: hub_org.or_else(|| previous.as_ref().and_then(|p| p.hub_org())),
        serial: match &previous {
            Some(p) => p
                .serial()
                .checked_add(1)
                .ok_or_else(|| invalid_args("the serial cannot go any higher"))?,
            None => 1,
        },
        not_after: now_unix().saturating_add(args.valid_for.as_secs()),
    };
    let made = MeshDescriptor::sign(&root, spec).map_err(|e| invalid_args(e.to_string()))?;
    if let Some(p) = &previous {
        // Refuses another root's key, which no member would accept.
        made.check_succeeds(p)
            .map_err(|e| invalid_args(format!("--previous: {e}")))?;
    }
    let text = format!("{}\n", made.encode());
    let staged = super::org::stage_beside(&args.out, text.as_bytes(), false).await?;
    super::org::publish_staged(&staged, &args.out).await?;
    let mut view = DescriptorView::of(&made);
    view.path = Some(args.out.display().to_string());
    Ok(view)
}

/// The text of `source`: a descriptor itself, `-` for stdin, or a file.
pub(crate) fn read_descriptor(source: &str) -> Result<String, CliError> {
    if source.starts_with(DESCRIPTOR_PREFIX) {
        return Ok(source.to_string());
    }
    if source == "-" {
        return read_bounded(std::io::stdin().lock(), "stdin");
    }
    read_descriptor_file(Path::new(source))
}

fn read_descriptor_file(path: &Path) -> Result<String, CliError> {
    let shown = path.display().to_string();
    let file = std::fs::File::open(path).map_err(|e| invalid_args(format!("{shown}: {e}")))?;
    read_bounded(file, &shown)
}

fn read_bounded(from: impl std::io::Read, shown: &str) -> Result<String, CliError> {
    // Base64 of the largest descriptor, with room for the prefix.
    let limit = 2 * MAX_DESCRIPTOR_BYTES as u64;
    let mut text = String::new();
    from.take(limit)
        .read_to_string(&mut text)
        .map_err(|e| invalid_args(format!("{shown}: {e}")))?;
    Ok(text)
}

pub(crate) fn endpoint(raw: Option<String>) -> Result<Option<EnrollmentEndpoint>, CliError> {
    raw.map(|r| EnrollmentEndpoint::parse(&r).map_err(|e| invalid_args(format!("`{r}`: {e}"))))
        .transpose()
}

/// `ENTITY_HEX@HOST:PORT#NOISE_PUBKEY_HEX`, then `+relay=HOST:PORT` when it is
/// also on a relay. The address is empty for a hub on a relay only.
pub(crate) fn format_hub(hub: &HubContact) -> String {
    let addr = hub.endpoint.as_ref().map_or("", |e| e.as_str());
    let mut out = format!(
        "{}@{addr}#{}",
        hex::encode(hub.entity.as_bytes()),
        hex::encode(hub.noise_pubkey)
    );
    if let Some(relay) = &hub.relay {
        out.push_str("+relay=");
        out.push_str(relay.as_str());
    }
    out
}

pub(crate) fn parse_hub(raw: &str) -> Result<HubContact, CliError> {
    let bad = || {
        invalid_args(format!(
            "hub `{raw}`: expected ENTITY_HEX@HOST:PORT#NOISE_PUBKEY_HEX, \
             with +relay=HOST:PORT if it has a relay"
        ))
    };
    let (contact, relay) = match raw.split_once("+relay=") {
        Some((contact, relay)) => (contact, Some(relay.to_string())),
        None => (raw, None),
    };
    let (entity, rest) = contact.split_once('@').ok_or_else(bad)?;
    let (addr, noise) = rest.split_once('#').ok_or_else(bad)?;
    let entity: EntityId = parse_entity_hex(entity)?;
    Ok(HubContact {
        entity,
        noise_pubkey: crate::parsers::hex_decode_32(noise).map_err(|_| bad())?,
        endpoint: endpoint((!addr.is_empty()).then(|| addr.to_string()))?,
        relay: endpoint(relay)?,
    })
}
