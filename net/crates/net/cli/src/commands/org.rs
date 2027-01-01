//! `net-mesh org (keygen|issue-cert|issue-floors|grant-dispatcher|
//! grant-capability)` — organization root authority authoring (OA-1
//! belonging + OA-2 grant issuance, `ORG_CAPABILITY_AUTH_PLAN.md`).
//!
//! The org root key is OFFLINE key material: it lives on an
//! operator machine, signs membership certificates and
//! revocation-floor bundles through these verbs, and never touches
//! a mesh node. Key files are TOML at
//! `$XDG_CONFIG_HOME/net-mesh/orgs/` by default, mode 0600 with
//! the same ssh-style permission gate as operator identities:
//!
//! ```toml
//! org_id_hex = "..."                   # 64 hex chars (ed25519 vk)
//! seed_hex   = "..."                   # 64 hex chars (32-byte seed)
//! created_at = "2026-07-16T12:34:56Z"
//! note       = "Payments-fleet owner org"
//! ```
//!
//! Certificates and bundles are NOT secrets (they're signed public
//! statements) and are written as versioned JSON envelopes that
//! `net-mesh node adopt` and config management consume.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use clap::{Args, Subcommand};
use net_sdk::org::{
    CapabilityAuthorityId, DispatcherScope, GrantRights, GrantTargetScope, OrgCapabilityGrant,
    OrgDispatcherGrant, OrgId, OrgKeypair, OrgMembershipCert, OrgRevocationBundle,
    ORG_CERT_TTL_SECS_RECOMMENDED,
};
use serde::{Deserialize, Serialize};

// NB: `write_identity_atomically` is deliberately NOT imported here any more.
// `run_keygen` was its only caller in this file, and its unconditional `rename`
// is exactly why keygen had no race-free clobber boundary (§2). Every publish
// in this module now goes through `stage_beside` + `publish_staged` /
// `publish_staged_replace`.
use crate::commands::identity::{
    enforce_strict_permissions, now_iso8601, parse_entity_hex, read_secret_key_file,
};
use crate::error::{generic, invalid_args, CliError};
use crate::prelude::{emit_value, OutputFormat};
use crate::secret::{zeroize_slice, zeroize_string, ScrubbedBytes, ScrubbedString};

/// Format version of the cert / floors / grant JSON envelopes.
pub(crate) const ORG_FILE_VERSION: u32 = 1;

/// Default dispatcher/capability grant TTL — 7 days. Grant lifetimes are
/// days–weeks (renewal is re-issue + revoke in v1); the primitive hard-caps at
/// 30 days (`MAX_ORG_GRANT_TTL_SECS`), rejected at issue AND at every verifier.
const GRANT_TTL_SECS_DEFAULT: u64 = 7 * 24 * 60 * 60;

#[derive(Subcommand, Debug)]
pub enum OrgCommand {
    /// Generate a fresh org root keypair (offline key material).
    Keygen(KeygenArgs),
    /// Issue a membership certificate: "node `<member>` belongs to
    /// this org". Certificates prove belonging only — never
    /// invocation authority.
    IssueCert(IssueCertArgs),
    /// Issue a signed revocation-floor bundle: every certificate
    /// issued to a listed member below its floor generation is
    /// revoked. Nodes merge bundles monotonically — a lower floor
    /// never rolls back a higher one, including across restart.
    IssueFloors(IssueFloorsArgs),
    /// Issue a dispatcher grant: "entity `<dispatcher>` may act FOR
    /// this org" over a capability (or any). A -> S, org-root-signed;
    /// the caller carries it inside the org-admission proof. Holding
    /// one is never invocation authority — the provider still
    /// verifies the full per-call proof.
    GrantDispatcher(GrantDispatcherArgs),
    /// Issue a capability grant: "org `<grantee>` holds `<rights>` on
    /// `<capability>` over `<target>`", signed by THIS (provider) org.
    /// B -> A cross-org access. With --discover a fresh audience
    /// secret is minted and written owner-only (0600 on Unix; parent
    /// DACL on Windows); only its commitment rides in the signed
    /// grant (the raw key never touches the wire).
    GrantCapability(GrantCapabilityArgs),
    /// Mint the org's shared owner audience once: the key every member uses
    /// to open (and be found in) the org's private announcements. Written
    /// owner-only; keep it with the org root. `org approve --audience` and
    /// `node adopt --audience` hand it to members.
    AudienceKeygen(OrgAudienceKeygenArgs),
    /// Approve a device's pending org invite: sign its membership
    /// certificate here, with the offline org root, for exactly the device
    /// that claimed the invite, and hand it to the running enrolling node,
    /// which delivers it. The root key never reaches a node.
    Approve(OrgApproveArgs),
    /// Create a standalone org link: org membership only, for a device
    /// already on this mesh, redeemed over its session with this node.
    /// Always approval-gated (`org approve`).
    Invite(OrgInviteArgs),
    /// Join an org with a standalone link, through this device's running
    /// `up`. Until the operator approves, the node keeps asking by itself;
    /// once issued it adopts the membership and installs it live.
    Join(OrgJoinArgs),
    /// Remove one member: sign a floor here with the org root (every
    /// membership certificate of that member below `--minimum-generation`
    /// is revoked) and have each named node apply it. Reported per node
    /// from that node's own signed attestation; `complete` only when every
    /// named node attested the floor applied and persisted. Nodes not named
    /// are never assumed.
    Remove(OrgRemoveArgs),
    /// Revoke grants this org issued, before they expire: capability grants
    /// (`grant-capability`) and dispatcher grants (`grant-dispatcher`). Signs
    /// one grant-revocation bundle with the org root, writes it with `--out`
    /// and/or has each `--verifier` apply it, reported from that node's own
    /// signed attestation. A capability grant is enforced by the providers
    /// of the org that issued it, so name those providers; a call or stream
    /// still running there under a revoked grant is retired at once.
    RevokeGrant(OrgRevokeGrantArgs),
    /// Prove the org's revocation state current: sign an empty floor bundle
    /// (it revokes nothing) and have each `--verifier` take it. A provider
    /// that requires recent revocation material from this org
    /// (`up --require-fresh-revocations`) refuses its callers once the newest
    /// it holds is too old; send one to the org's own nodes (they relay it on
    /// their calls) or to the providers directly, inside that age.
    Heartbeat(OrgHeartbeatArgs),
    /// Sign the roster of a serverless forward: the only identities that it
    /// may host, and how long their certificates may be valid. Also writes the
    /// kill bundle that revokes all of them at once. Keep that one away from
    /// the forward: `org kill-forward` applies it later without the org root.
    SignForwardRoster(OrgSignForwardRosterArgs),
    /// Kill a serverless forward: have each named node apply the kill bundle
    /// that came with the forward's roster. Needs no org root key. Final: every
    /// identity on that roster needs a certificate of a higher generation to
    /// come back. Reported per node from its own signed attestation; nodes not
    /// named are never assumed. This does not stop the forward's process: do
    /// that yourself, where it runs.
    KillForward(OrgKillForwardArgs),
    /// Leave this device's org: record it durably, then stop the running
    /// node; its next `up` runs on the mesh without the org. Local only —
    /// the org still accepts this device's certificate until `org remove`.
    /// Rejoining takes a new link approved with the org root.
    Leave(OrgLeaveArgs),
    /// What the node of `--state-dir` issued for this org (when it enrolls)
    /// and each member's standing against its own floors — explicitly not a
    /// claim about other nodes or about activity.
    Members(OrgMembersArgs),
}

/// `org members` arguments.
#[derive(Args, Debug)]
pub struct OrgMembersArgs {
    /// The org (its 64-hex org id).
    pub org: String,
    /// State directory of the node to ask (as given to `net-mesh up`).
    #[arg(long, value_name = "DIR")]
    pub state_dir: Option<PathBuf>,
    /// Also ask these nodes for each issued member's standing there (signed
    /// observations): `self` or `ENTITY_HEX@HOST:PORT#NOISE_PUBKEY_HEX`.
    /// Needs `--org-key`: only the org may read its inventory.
    #[arg(long = "verifier", value_name = "NODE", requires = "org_key")]
    pub verifiers: Vec<String>,
    /// The org root key file that signs the requests (stays here).
    #[arg(long = "org-key", value_name = "PATH")]
    pub org_key: Option<PathBuf>,
    /// How long to wait for each node's answer.
    #[arg(long, value_name = "DURATION", default_value = "10s", value_parser = crate::humantime::parse_duration)]
    pub wait: std::time::Duration,
    /// Accept a group/world-readable org key file (Unix).
    #[arg(long)]
    pub insecure_permissions: bool,
}

/// `org sign-forward-roster` arguments.
#[derive(Args, Debug)]
pub struct OrgSignForwardRosterArgs {
    /// The org root key file (`org keygen`); stays on this machine.
    #[arg(long = "org-key", value_name = "PATH")]
    pub org_key: PathBuf,
    /// The forward's public key (`net-forward init` prints it).
    #[arg(long, value_name = "HEX")]
    pub forward: String,
    /// Higher than that of the last roster of this forward, which refuses a
    /// lower one.
    #[arg(long, value_name = "N")]
    pub serial: u64,
    /// The longest that the certificate of a hosted identity may be valid. A
    /// stolen copy of the forward's state is useful for as long as this at a
    /// node that never applied the kill bundle.
    #[arg(long, value_name = "DURATION", default_value = "30d", value_parser = crate::humantime::parse_duration)]
    pub max_certificate: std::time::Duration,
    /// A deployment, `LABEL=ENTITY_HEX@GENERATION`, with the generation of its
    /// certificate. Repeat for each.
    #[arg(long = "deployment", value_name = "LABEL=ENTITY@GEN")]
    pub deployments: Vec<String>,
    /// The identity that bearer tokens act as, `LABEL=ENTITY_HEX@GENERATION`.
    #[arg(long, value_name = "LABEL=ENTITY@GEN")]
    pub shared: Option<String>,
    /// The kill bundle of this forward's last roster. The new bundle then also
    /// revokes everybody that one does: an identity that is no longer on the
    /// roster is still in every older copy of the forward's state.
    #[arg(long = "previous-kill", value_name = "PATH")]
    pub previous_kill: Option<PathBuf>,
    /// Where to write the roster, for the forward.
    #[arg(long, value_name = "PATH")]
    pub out: PathBuf,
    /// Where to write the kill bundle, for you to keep.
    #[arg(long = "kill-out", value_name = "PATH")]
    pub kill_out: PathBuf,
    /// Accept a group/world-readable org key file (Unix).
    #[arg(long)]
    pub insecure_permissions: bool,
}

/// `org kill-forward` arguments.
#[derive(Args, Debug)]
pub struct OrgKillForwardArgs {
    /// The kill bundle that `org sign-forward-roster` wrote.
    #[arg(long, value_name = "PATH")]
    pub bundle: PathBuf,
    /// A node to apply it at: `self` (the node of `--state-dir`) or
    /// `ENTITY_HEX@HOST:PORT#NOISE_PUBKEY_HEX`. Repeat for each node.
    #[arg(long = "verifier", value_name = "NODE", required = true)]
    pub verifiers: Vec<String>,
    /// The forward's roster. Nothing is sent unless the bundle revokes
    /// everybody on it.
    #[arg(long, value_name = "PATH")]
    pub roster: Option<PathBuf>,
    /// State directory of the operator's running node, which carries the
    /// requests (as given to `net-mesh up`).
    #[arg(long, value_name = "DIR")]
    pub state_dir: Option<PathBuf>,
    /// How long to wait for each node's answer.
    #[arg(long, value_name = "DURATION", default_value = "10s", value_parser = crate::humantime::parse_duration)]
    pub wait: std::time::Duration,
    /// Show what would be revoked and where, without sending.
    #[arg(long)]
    pub dry_run: bool,
}

/// `org leave` arguments.
#[derive(Args, Debug)]
pub struct OrgLeaveArgs {
    /// State directory of this device (as given to `join` and `up`).
    #[arg(long, value_name = "DIR")]
    pub state_dir: Option<PathBuf>,
    /// How long to wait for a running node to stop after recording.
    #[arg(long, value_name = "DURATION", default_value = "15s", value_parser = crate::humantime::parse_duration)]
    pub wait: std::time::Duration,
}

/// `org remove` arguments.
#[derive(Args, Debug)]
pub struct OrgRemoveArgs {
    /// The member's full 64-hex entity id.
    pub member: String,
    /// The org root key file (`org keygen`); stays on this machine.
    #[arg(long = "org-key", value_name = "PATH")]
    pub org_key: PathBuf,
    /// Revoke every certificate of the member below this generation.
    /// Re-admission later needs `org approve --generation` at or above it.
    #[arg(long, value_name = "N")]
    pub minimum_generation: u32,
    /// A node to apply the floor at: `self` (the node of `--state-dir`) or
    /// `ENTITY_HEX@HOST:PORT#NOISE_PUBKEY_HEX`. Repeat for each enforcement
    /// point.
    #[arg(long = "verifier", value_name = "NODE", required = true)]
    pub verifiers: Vec<String>,
    /// State directory of the operator's running node, which carries the
    /// requests (as given to `net-mesh up`).
    #[arg(long, value_name = "DIR")]
    pub state_dir: Option<PathBuf>,
    /// How long to wait for each node's answer.
    #[arg(long, value_name = "DURATION", default_value = "10s", value_parser = crate::humantime::parse_duration)]
    pub wait: std::time::Duration,
    /// Show what would be signed and asked, without signing or sending.
    #[arg(long)]
    pub dry_run: bool,
    /// Accept a group/world-readable org key file (Unix).
    #[arg(long)]
    pub insecure_permissions: bool,
}

/// `org heartbeat` arguments.
#[derive(Args, Debug)]
pub struct OrgHeartbeatArgs {
    /// The org root key file; stays on this machine.
    #[arg(long = "org-key", value_name = "PATH")]
    pub org_key: PathBuf,
    /// A node to take the heartbeat: `self` (the node of `--state-dir`) or
    /// `ENTITY_HEX@HOST:PORT#NOISE_PUBKEY_HEX`. Repeat for each.
    #[arg(long = "verifier", value_name = "NODE")]
    pub verifiers: Vec<String>,
    /// Also write the signed bundle here (refuses an existing file).
    #[arg(long, value_name = "PATH")]
    pub out: Option<PathBuf>,
    /// State directory of the operator's running node, which carries the
    /// requests (as given to `net-mesh up`).
    #[arg(long, value_name = "DIR")]
    pub state_dir: Option<PathBuf>,
    /// How long to wait for each node's answer.
    #[arg(long, value_name = "DURATION", default_value = "10s", value_parser = crate::humantime::parse_duration)]
    pub wait: std::time::Duration,
    /// Accept a group/world-readable org key file (Unix).
    #[arg(long)]
    pub insecure_permissions: bool,
}

/// `org revoke-grant` arguments.
#[derive(Args, Debug)]
pub struct OrgRevokeGrantArgs {
    /// The org root key file of the org that issued the grants; stays on
    /// this machine.
    #[arg(long = "org-key", value_name = "PATH")]
    pub org_key: PathBuf,
    /// A capability grant file to revoke (as written by `grant-capability`).
    /// Repeatable.
    #[arg(long = "grant", value_name = "PATH")]
    pub grants: Vec<PathBuf>,
    /// A dispatcher grant file to revoke (as written by `grant-dispatcher`).
    /// Repeatable.
    #[arg(long = "dispatcher-grant", value_name = "PATH")]
    pub dispatcher_grants: Vec<PathBuf>,
    /// Also write the signed bundle here, for nodes reached another way.
    /// Refuses an existing file.
    #[arg(long, value_name = "PATH")]
    pub out: Option<PathBuf>,
    /// A node to apply the revocation at: `self` (the node of `--state-dir`)
    /// or `ENTITY_HEX@HOST:PORT#NOISE_PUBKEY_HEX`. Repeat for each
    /// enforcement point.
    #[arg(long = "verifier", value_name = "NODE")]
    pub verifiers: Vec<String>,
    /// State directory of the operator's running node, which carries the
    /// requests (as given to `net-mesh up`).
    #[arg(long, value_name = "DIR")]
    pub state_dir: Option<PathBuf>,
    /// How long to wait for each node's answer.
    #[arg(long, value_name = "DURATION", default_value = "10s", value_parser = crate::humantime::parse_duration)]
    pub wait: std::time::Duration,
    /// Show what would be signed and asked, without signing or sending.
    #[arg(long)]
    pub dry_run: bool,
    /// Accept a group/world-readable org key file (Unix).
    #[arg(long)]
    pub insecure_permissions: bool,
}

/// `org audience-keygen` arguments.
#[derive(Args, Debug)]
pub struct OrgAudienceKeygenArgs {
    /// The org root key file (names the org the audience belongs to).
    #[arg(long = "org-key", value_name = "PATH")]
    pub org_key: PathBuf,
    /// Where to write the audience (a new owner-only file).
    #[arg(long, value_name = "PATH")]
    pub out: PathBuf,
    /// Accept a group/world-readable org key file (Unix).
    #[arg(long)]
    pub insecure_permissions: bool,
}

/// `org approve` arguments.
#[derive(Args, Debug)]
pub struct OrgApproveArgs {
    /// Offer id from `invite create` / `invite status`.
    pub offer_id: String,
    /// The full 64-hex device entity you expect to approve; must match the
    /// pending claim.
    #[arg(long, value_name = "ENTITY")]
    pub subject: String,
    /// The org root key file (`org keygen`); stays on this machine.
    #[arg(long = "org-key", value_name = "PATH")]
    pub org_key: PathBuf,
    /// Membership generation (raise it to re-admit after a revocation floor).
    #[arg(long, default_value_t = 0)]
    pub generation: u32,
    /// The org's shared owner audience (`org audience-keygen`), delivered
    /// with the membership so the device can discover other members'
    /// private services. Without it the device's audience is node-local.
    #[arg(long, value_name = "PATH")]
    pub audience: Option<PathBuf>,
    /// Membership certificate lifetime in seconds.
    #[arg(long = "ttl-secs", default_value_t = ORG_CERT_TTL_SECS_RECOMMENDED)]
    pub ttl_secs: u64,
    /// Accept a group/world-readable org key file (Unix).
    #[arg(long)]
    pub insecure_permissions: bool,
    /// State directory of the enrolling node (as given to `net-mesh up`).
    #[arg(long, value_name = "DIR")]
    pub state_dir: Option<PathBuf>,
}

/// `org invite` arguments.
#[derive(Args, Debug)]
pub struct OrgInviteArgs {
    /// The org (its 64-hex org id).
    pub org: String,
    /// State directory of the enrolling node (as given to `net-mesh up`).
    #[arg(long, value_name = "DIR")]
    pub state_dir: Option<PathBuf>,
    /// Lifetime of the unredeemed link (default 24h).
    #[arg(long, value_name = "DURATION", value_parser = crate::humantime::parse_duration)]
    pub ttl: Option<std::time::Duration>,
    /// Bind the link to one device's full 64-hex entity id.
    #[arg(long = "for", value_name = "ENTITY")]
    pub for_subject: Option<String>,
    /// Write the link to this new owner-only file instead of stdout.
    #[arg(long, value_name = "PATH")]
    pub out: Option<PathBuf>,
}

/// `org join` arguments.
#[derive(Args, Debug)]
pub struct OrgJoinArgs {
    /// The standalone org link, or `-` to read it from stdin (then `--yes`).
    pub token: String,
    /// State directory of this device's running `net-mesh up`.
    #[arg(long, value_name = "DIR")]
    pub state_dir: Option<PathBuf>,
    /// Skip the interactive confirmation (scripts and agent tool use).
    #[arg(long)]
    pub yes: bool,
}

#[derive(Args, Debug)]
pub struct KeygenArgs {
    /// Inspect output selection without generating an org key.
    #[arg(long)]
    pub inspect_target: bool,
    /// Output path. Defaults to
    /// `$XDG_CONFIG_HOME/net-mesh/orgs/org-<id>.toml`.
    #[arg(long)]
    pub out: Option<PathBuf>,

    /// Free-form note saved alongside the key.
    #[arg(long)]
    pub note: Option<String>,

    /// Overwrite an existing file. Refuses by default.
    ///
    /// Replaces an org key at this path — that is what it is for. It will
    /// still refuse to replace a DIFFERENT kind of secret (an operator
    /// identity), however the path is spelled.
    #[arg(long)]
    pub force: bool,

    /// Acknowledge that the org key's mode is not enforced on Windows and
    /// suppress the warning.
    ///
    /// Same gate, same reasoning as `net-mesh org grant-capability --discover`:
    /// deliberately SEPARATE from `--insecure-permissions` (§16), which
    /// relaxes a check on an INPUT rather than silencing the only signal that
    /// a freshly written OUTPUT secret may be readable by others.
    #[arg(long = "accept-windows-dacl")]
    pub accept_windows_dacl: bool,
}

#[derive(Args, Debug)]
pub struct IssueCertArgs {
    /// Inspect signer and output selection without signing.
    #[arg(long)]
    pub inspect_target: bool,
    /// Path to the org root key file (from `net-mesh org keygen`).
    #[arg(long = "org-key", value_name = "PATH")]
    pub org_key: PathBuf,

    /// The member node's entity id (32-byte ed25519 pubkey, 64 hex
    /// chars, optional `0x`).
    #[arg(long)]
    pub member: String,

    /// Revocation generation stamped into the certificate. Issue
    /// at a generation ≥ the org's current floor for this member;
    /// bump floors via `issue-floors` to retire outstanding certs.
    #[arg(long, default_value_t = 0)]
    pub generation: u32,

    /// Certificate TTL in seconds. Defaults to the recommended ~1
    /// year; hard-capped at 2 years (rejected at issue AND at
    /// every verifier).
    #[arg(long = "ttl-secs", default_value_t = ORG_CERT_TTL_SECS_RECOMMENDED)]
    pub ttl_secs: u64,

    /// Output path for the certificate JSON.
    #[arg(long)]
    pub out: PathBuf,

    /// Overwrite an existing file. Refuses by default.
    #[arg(long)]
    pub force: bool,

    /// Allow permissive org-key file modes on Unix. See
    /// `net-mesh identity show --insecure-permissions`.
    #[arg(long)]
    pub insecure_permissions: bool,
}

#[derive(Args, Debug)]
pub struct IssueFloorsArgs {
    /// Inspect signer and output selection without signing.
    #[arg(long)]
    pub inspect_target: bool,
    /// Path to the org root key file (from `net-mesh org keygen`).
    #[arg(long = "org-key", value_name = "PATH")]
    pub org_key: PathBuf,

    /// A floor entry `<member-hex>=<generation>`; repeatable.
    /// Certificates for `<member>` with generation below the value
    /// are revoked on every node that merges this bundle.
    #[arg(long = "floor", value_name = "MEMBER=GEN", required = true)]
    pub floors: Vec<String>,

    /// Output path for the bundle JSON.
    #[arg(long)]
    pub out: PathBuf,

    /// Overwrite an existing file. Refuses by default.
    #[arg(long)]
    pub force: bool,

    /// Allow permissive org-key file modes on Unix.
    #[arg(long)]
    pub insecure_permissions: bool,
}

#[derive(Args, Debug)]
pub struct GrantDispatcherArgs {
    /// Inspect signer and output selection without signing.
    #[arg(long)]
    pub inspect_target: bool,
    /// Path to the org root key file for the org the dispatcher acts
    /// FOR — the grant is signed by THIS org.
    #[arg(long = "org-key", value_name = "PATH")]
    pub org_key: PathBuf,

    /// The dispatcher's entity id (32-byte ed25519 pubkey, 64 hex
    /// chars, optional `0x`) empowered to act for the org.
    #[arg(long)]
    pub dispatcher: String,

    /// The capability tag the dispatcher may act on, e.g.
    /// `nrpc:my-service`. Mutually exclusive with `--any-capability`.
    #[arg(long)]
    pub capability: Option<String>,

    /// Grant the dispatcher EVERY capability (`DispatcherScope::Any`).
    /// Mutually exclusive with `--capability`.
    #[arg(long = "any-capability")]
    pub any_capability: bool,

    /// Grant TTL in seconds. Defaults to 7 days; hard-capped at 30
    /// days (rejected at issue AND at every verifier).
    #[arg(long = "ttl-secs", default_value_t = GRANT_TTL_SECS_DEFAULT)]
    pub ttl_secs: u64,

    /// Output path for the grant JSON.
    #[arg(long)]
    pub out: PathBuf,

    /// Refused: grant artifacts are published no-clobber. A forced replace is
    /// not crash-atomic and, on a case-insensitive filesystem, an aliased
    /// `--out` (e.g. `ORG.TOML` vs `org.toml`) could destroy the org key. Write
    /// to a fresh path, or remove the old file explicitly.
    #[arg(long)]
    pub force: bool,

    /// Allow permissive org-key file modes on Unix.
    #[arg(long)]
    pub insecure_permissions: bool,
}

#[derive(Args, Debug)]
pub struct GrantCapabilityArgs {
    /// Inspect signer and output selection without signing or minting secrets.
    #[arg(long)]
    pub inspect_target: bool,
    /// Path to the org root key file for the ISSUING (provider) org B
    /// — the grant is signed by THIS org.
    #[arg(long = "org-key", value_name = "PATH")]
    pub org_key: PathBuf,

    /// The grantee org id (OrgId of org A, 64 hex chars, optional
    /// `0x`).
    #[arg(long = "grantee-org")]
    pub grantee_org: String,

    /// The capability tag being granted, e.g. `nrpc:my-service`.
    #[arg(long)]
    pub capability: String,

    /// Grant INVOKE rights (call the capability).
    #[arg(long)]
    pub invoke: bool,

    /// Grant DISCOVER rights (privately find B-owned providers of the
    /// capability). Requires `--audience-out`: a fresh audience
    /// secret is minted and written owner-only (0600 on Unix; on
    /// Windows it inherits the parent directory's DACL and a warning
    /// is emitted — see `--insecure-permissions`).
    #[arg(long)]
    pub discover: bool,

    /// Grant SENSE rights (register exact-provider sensing interest on the
    /// covered providers, so the grantee's org calls can be ordered by
    /// live readiness). Requires both `--invoke` and `--discover`.
    #[arg(long)]
    pub sense: bool,

    /// Target an EXACT provider node by entity id (64 hex chars).
    /// Mutually exclusive with `--target-any-owned-by`.
    #[arg(long = "target-node")]
    pub target_node: Option<String>,

    /// Target ANY node owned by this org id (64 hex chars). Mutually
    /// exclusive with `--target-node`.
    #[arg(long = "target-any-owned-by")]
    pub target_any_owned_by: Option<String>,

    /// Grant TTL in seconds. Defaults to 7 days; hard-capped at 30
    /// days (rejected at issue AND at every verifier).
    #[arg(long = "ttl-secs", default_value_t = GRANT_TTL_SECS_DEFAULT)]
    pub ttl_secs: u64,

    /// Output path for the grant JSON.
    #[arg(long)]
    pub out: PathBuf,

    /// Output path for the minted audience secret. REQUIRED with
    /// `--discover`; rejected without it. Written owner-only: mode
    /// 0600 on Unix; on Windows it inherits the parent directory's
    /// NTFS DACL (a loud warning is emitted unless
    /// `--insecure-permissions`), so point it at an owner-only parent.
    #[arg(long = "audience-out", value_name = "PATH")]
    pub audience_out: Option<PathBuf>,

    /// Refused: grant artifacts are published no-clobber (the grant +
    /// audience-secret pair is not crash-atomic, and a forced replace could
    /// destroy a case-variant alias of the org key). Write to fresh output
    /// paths, or remove the old files explicitly.
    #[arg(long)]
    pub force: bool,

    /// Allow permissive org-key file modes on Unix.
    #[arg(long)]
    pub insecure_permissions: bool,

    /// Silence the Windows warning that the 0600 audience-secret mode is
    /// unenforceable and the file inherits its parent's NTFS DACL.
    ///
    /// Deliberately SEPARATE from `--insecure-permissions` (§16). The two
    /// gates are unrelated: one relaxes a check on an INPUT the operator
    /// already controls (the org key's own mode), the other suppresses the
    /// only signal that a freshly minted OUTPUT secret may be readable by
    /// others. Sharing a flag meant an operator who added it once on Linux to
    /// get past a 0644 key checked out of git carried it onto Windows, where
    /// it silently suppressed the one warning that platform has.
    #[arg(long = "accept-windows-dacl")]
    pub accept_windows_dacl: bool,
}

pub async fn run(
    cmd: OrgCommand,
    output: Option<OutputFormat>,
    config_path: Option<&Path>,
    profile_name: &str,
) -> Result<(), CliError> {
    let selection = match &cmd {
        OrgCommand::Keygen(args) if args.inspect_target => {
            let profile = crate::context::resolve_profile(config_path, profile_name).await?;
            let mut view = crate::target::TargetInspection::local(&profile, "offline");
            view.unavailable_identity(
                "execution generates a new org root key; its public identity is not yet available",
            );
            view.provenance("identity", "runtime");
            if let Some(path) = &args.out {
                view.destination = Some(path.clone());
                view.provenance("destination", "flag");
            } else {
                view.destination_pattern = Some(
                    default_org_key_dir()
                        .ok_or_else(|| {
                            invalid_args("cannot resolve the platform config directory; pass --out")
                        })?
                        .join("org-<generated-org-id-prefix>.toml"),
                );
                view.provenance("destination", "runtime");
            }
            return view.emit(output);
        }
        OrgCommand::IssueCert(a) if a.inspect_target => {
            Some((&a.org_key, a.insecure_permissions, &a.out, None))
        }
        OrgCommand::IssueFloors(a) if a.inspect_target => {
            Some((&a.org_key, a.insecure_permissions, &a.out, None))
        }
        OrgCommand::GrantDispatcher(a) if a.inspect_target => {
            refuse_force(a.force)?;
            Some((&a.org_key, a.insecure_permissions, &a.out, None))
        }
        OrgCommand::GrantCapability(a) if a.inspect_target => {
            refuse_force(a.force)?;
            validate_audience_output(a.discover, a.audience_out.as_deref())?;
            Some((
                &a.org_key,
                a.insecure_permissions,
                &a.out,
                a.audience_out.as_ref(),
            ))
        }
        _ => None,
    };
    if let Some((key, insecure, destination, audience_destination)) = selection {
        let signer = load_org_key(key, insecure).await?;
        let profile = crate::context::resolve_profile(config_path, profile_name).await?;
        let mut target = crate::target::TargetInspection::local(&profile, "offline");
        target.configured_identity(signer.org_id().as_bytes());
        target.source = Some(key.clone());
        target.destination = Some(destination.clone());
        for field in ["identity", "source", "destination"] {
            target.provenance(field, "flag");
        }
        if audience_destination.is_some() {
            target.provenance("audience_destination", "flag");
        }
        return emit_value(
            OutputFormat::resolve_oneshot(output),
            &OrgInspection {
                target,
                audience_destination,
            },
        )
        .map_err(|e| generic(format!("write inspection: {e}")));
    }
    match cmd {
        OrgCommand::Keygen(args) => run_keygen(args, output).await,
        OrgCommand::IssueCert(args) => run_issue_cert(args, output).await,
        OrgCommand::IssueFloors(args) => run_issue_floors(args, output).await,
        OrgCommand::GrantDispatcher(args) => run_grant_dispatcher(args, output).await,
        OrgCommand::GrantCapability(args) => run_grant_capability(args, output).await,
        OrgCommand::AudienceKeygen(args) => run_audience_keygen(args, output).await,
        OrgCommand::Approve(args) => run_approve(args, output, profile_name).await,
        OrgCommand::Invite(args) => {
            super::enrollment::run_invite(
                super::enrollment::InviteCommand::Create(super::enrollment::CreateArgs {
                    state_dir: args.state_dir,
                    ttl: args.ttl,
                    require_approval: true,
                    for_subject: args.for_subject,
                    out: args.out,
                    addr: None,
                    subnet: None,
                    subnet_rights: None,
                    org: Some(args.org),
                    channel: None,
                    channel_rights: None,
                    standalone: true,
                }),
                output,
                profile_name,
            )
            .await
        }
        OrgCommand::Join(args) => run_org_join(args, output, profile_name).await,
        OrgCommand::Remove(args) => run_remove(args, output, profile_name).await,
        OrgCommand::SignForwardRoster(args) => run_sign_forward_roster(args, output).await,
        OrgCommand::KillForward(args) => run_kill_forward(args, output, profile_name).await,
        OrgCommand::RevokeGrant(args) => run_revoke_grant(args, output, profile_name).await,
        OrgCommand::Heartbeat(args) => run_heartbeat(args, output, profile_name).await,
        OrgCommand::Members(args) => {
            let org = super::enrollment::parse_org_id(&args.org).map_err(invalid_args)?;
            let remote = match (&args.org_key, args.verifiers.is_empty()) {
                (Some(key), false) => {
                    let keypair = load_org_key(key, args.insecure_permissions).await?;
                    if keypair.org_id() != org {
                        return Err(invalid_args("--org-key is the root of a different org"));
                    }
                    // The org root's key, as the signer the nodes verify
                    // against the org id.
                    let root = net::adapter::net::identity::EntityKeypair::from_bytes(
                        *keypair.secret_bytes(),
                    );
                    drop(keypair);
                    Some(super::lifecycle::RemoteMembers {
                        root,
                        authority: None,
                        verifiers: args.verifiers.clone(),
                        wait: args.wait,
                    })
                }
                _ => None,
            };
            super::lifecycle::run_members(
                "org",
                hex::encode(org.0),
                args.state_dir,
                remote,
                output,
                profile_name,
            )
            .await
        }
        OrgCommand::Leave(args) => {
            super::lifecycle::run_org_leave(args.state_dir, args.wait, output, profile_name).await
        }
    }
}

/// `org remove`: sign the floor here, carry it through the operator's node to
/// each named node, and report each node's verified attestation.
async fn run_remove(
    args: OrgRemoveArgs,
    output: Option<OutputFormat>,
    profile_name: &str,
) -> Result<(), CliError> {
    use net_sdk::org::floors::OrgFloorOutcome;
    let member = parse_entity_hex(&args.member)?;
    if args.minimum_generation == 0 {
        return Err(invalid_args(
            "--minimum-generation 0 revokes nothing (a floor n revokes certificates below n)",
        ));
    }
    let node_dir = super::lifecycle::state_dir(args.state_dir.clone(), profile_name)?
        .join(super::lifecycle::NODE_SUBDIR);
    let fmt = OutputFormat::resolve_oneshot(output);
    if args.dry_run {
        return emit_value(
            fmt,
            &serde_json::json!({
                "dry_run": true,
                "member": hex::encode(member.as_bytes()),
                "minimum_generation": args.minimum_generation,
                "verifiers": args.verifiers,
                "effect": "none: nothing was signed or sent",
            }),
        )
        .map_err(|e| generic(format!("write result: {e}")));
    }
    let targets = resolve_verifier_targets(&args.verifiers, &node_dir).await?;
    let keypair = load_org_key(&args.org_key, args.insecure_permissions).await?;
    let mut floors = BTreeMap::new();
    floors.insert(member.clone(), args.minimum_generation);
    let bundle = OrgRevocationBundle::try_issue(&keypair, &floors)
        .map_err(|e| invalid_args(format!("floor: {e}")))?;
    let org = hex::encode(keypair.org_id().as_bytes());
    drop(keypair);

    let (rows, applied) = push_floor_bundle(&bundle, &targets, &node_dir, args.wait, |a| {
        let floor = a.floor_of(&member);
        let done = a.outcome == OrgFloorOutcome::Applied
            && floor.is_some_and(|f| f >= args.minimum_generation);
        (done, serde_json::json!({ "floor": floor }))
    })
    .await?;
    emit_value(
        fmt,
        &serde_json::json!({
            "org": org,
            "member": hex::encode(member.as_bytes()),
            "minimum_generation": args.minimum_generation,
            "verifiers": rows,
            "applied": applied,
            "pending": targets.len() - applied,
            "complete": applied == targets.len(),
            // What removal does not do, stated rather than implied.
            "scope": "membership only: the member's transport (the mesh PSK) and any independently granted access are unaffected; nodes not named here were not asked",
        }),
    )
    .map_err(|e| generic(format!("write result: {e}")))
}

/// `LABEL=ENTITY_HEX@GENERATION`.
fn parse_forward_identity(
    raw: &str,
    role: net_sdk::org::roster::ForwardRole,
) -> Result<net_sdk::org::roster::ForwardIdentity, CliError> {
    let bad = || invalid_args(format!("'{raw}' must be LABEL=ENTITY_HEX@GENERATION"));
    let (label, rest) = raw.split_once('=').ok_or_else(bad)?;
    let (entity, generation) = rest.split_once('@').ok_or_else(bad)?;
    Ok(net_sdk::org::roster::ForwardIdentity {
        label: label.to_string(),
        entity: parse_entity_hex(entity)?,
        generation: generation.parse().map_err(|_| bad())?,
        role,
    })
}

async fn run_sign_forward_roster(
    args: OrgSignForwardRosterArgs,
    output: Option<OutputFormat>,
) -> Result<(), CliError> {
    use net_sdk::org::roster::{ForwardRole, ForwardRoster};
    let forward: [u8; 32] = hex::decode(&args.forward)
        .ok()
        .and_then(|b| b.try_into().ok())
        .ok_or_else(|| invalid_args("--forward must be 64 hex digits"))?;
    let mut identities = Vec::new();
    for raw in &args.deployments {
        identities.push(parse_forward_identity(raw, ForwardRole::Deployment)?);
    }
    if let Some(raw) = &args.shared {
        identities.push(parse_forward_identity(raw, ForwardRole::Shared)?);
    }
    if identities.is_empty() {
        return Err(invalid_args("name at least one --deployment or --shared"));
    }
    // The roster counts in seconds. Cut off, half of one would allow nothing.
    let longest = args.max_certificate;
    if longest.subsec_nanos() != 0 || longest.is_zero() {
        return Err(invalid_args(
            "--max-certificate is a number of whole seconds, and at least one",
        ));
    }
    refuse_aliased_paths(&[
        ("--org-key", &args.org_key),
        ("--out", &args.out),
        ("--kill-out", &args.kill_out),
    ])?;
    for path in [&args.out, &args.kill_out] {
        // There is no `--force` to advise: an old kill bundle may be the only one
        // that ends somebody.
        match tokio::fs::try_exists(path).await {
            Ok(false) => {}
            Ok(true) => {
                return Err(invalid_args(format!(
                    "{} is there already, and this command replaces nothing: name another file",
                    path.display()
                )))
            }
            Err(e) => return Err(generic(format!("failed to stat {}: {e}", path.display()))),
        }
    }
    let previous = match &args.previous_kill {
        Some(path) => Some(read_kill_bundle(path).await?),
        None => None,
    };
    if previous.is_none() && args.serial > 1 {
        eprintln!(
            "note: this is not the first roster, and no --previous-kill is given: whoever was \
             taken off it is not in the new kill bundle. Keep the old one."
        );
    }
    let keypair = load_org_key(&args.org_key, args.insecure_permissions).await?;
    let (roster, kill) = ForwardRoster::issue(
        &keypair,
        forward,
        args.serial,
        longest.as_secs(),
        identities,
        previous.as_ref(),
    )
    .map_err(|e| invalid_args(format!("roster: {e}")))?;
    drop(keypair);

    // The kill bundle first: there is never a roster without one.
    let kill = serialize_json(&OrgFloorsFile {
        version: ORG_FILE_VERSION,
        bundle: kill,
    })?;
    publish_json_artifact(&args.kill_out, &kill, false).await?;
    publish_json_artifact(&args.out, &serialize_json(&roster)?, false).await?;
    emit_value(
        OutputFormat::resolve_oneshot(output),
        &serde_json::json!({
            "roster": args.out.display().to_string(),
            "kill_bundle": args.kill_out.display().to_string(),
            "org": hex::encode(roster.organization().as_bytes()),
            "serial": roster.serial(),
            "max_certificate_seconds": roster.max_certificate_seconds(),
            "identities": roster.identities(),
        }),
    )
    .map_err(|e| generic(format!("write result: {e}")))
}

/// A kill bundle as `org sign-forward-roster` writes it, if its signature is good.
async fn read_kill_bundle(path: &Path) -> Result<OrgRevocationBundle, CliError> {
    let text = tokio::fs::read_to_string(path)
        .await
        .map_err(|e| generic(format!("read {}: {e}", path.display())))?;
    let bad = |e: String| invalid_args(format!("{}: {e}", path.display()));
    let file: OrgFloorsFile = serde_json::from_str(&text).map_err(|e| bad(e.to_string()))?;
    if file.version != ORG_FILE_VERSION {
        return Err(bad(format!("unsupported version {}", file.version)));
    }
    file.bundle.verify().map_err(|e| bad(e.to_string()))?;
    Ok(file.bundle)
}

async fn run_kill_forward(
    args: OrgKillForwardArgs,
    output: Option<OutputFormat>,
    profile_name: &str,
) -> Result<(), CliError> {
    use net_sdk::org::floors::OrgFloorOutcome;
    let bundle = read_kill_bundle(&args.bundle).await?;
    if let Some(path) = &args.roster {
        let text = tokio::fs::read_to_string(path)
            .await
            .map_err(|e| generic(format!("read {}: {e}", path.display())))?;
        let roster: net_sdk::org::roster::ForwardRoster = serde_json::from_str(&text)
            .map_err(|e| invalid_args(format!("{}: {e}", path.display())))?;
        roster
            .verify()
            .map_err(|e| invalid_args(format!("{}: {e}", path.display())))?;
        let left: Vec<_> = roster
            .not_ended_by(&bundle)
            .iter()
            .map(|i| i.label.clone())
            .collect();
        if !left.is_empty() {
            return Err(invalid_args(format!(
                "{} does not revoke {} of {}; nothing was sent",
                args.bundle.display(),
                left.join(", "),
                path.display()
            )));
        }
    }
    let floors: Vec<_> = bundle
        .floors()
        .iter()
        .map(|(member, floor)| {
            serde_json::json!({ "member": hex::encode(member.as_bytes()), "minimum_generation": floor })
        })
        .collect();
    let org = hex::encode(bundle.org_id.as_bytes());
    let fmt = OutputFormat::resolve_oneshot(output);
    if args.dry_run {
        return emit_value(
            fmt,
            &serde_json::json!({
                "dry_run": true, "org": org, "floors": floors, "verifiers": args.verifiers,
                "effect": "none: nothing was sent",
            }),
        )
        .map_err(|e| generic(format!("write result: {e}")));
    }
    let node_dir = super::lifecycle::state_dir(args.state_dir.clone(), profile_name)?
        .join(super::lifecycle::NODE_SUBDIR);
    let targets = resolve_verifier_targets(&args.verifiers, &node_dir).await?;
    let (rows, applied) = push_floor_bundle(&bundle, &targets, &node_dir, args.wait, |a| {
        // All of them, or the forward is not dead there.
        let missing: Vec<_> = bundle
            .floors()
            .iter()
            .filter(|(member, floor)| a.floor_of(member).is_none_or(|f| f < *floor))
            .map(|(member, _)| hex::encode(member.as_bytes()))
            .collect();
        let done = a.outcome == OrgFloorOutcome::Applied && missing.is_empty();
        (done, serde_json::json!({ "still_accepted": missing }))
    })
    .await?;
    emit_value(
        fmt,
        &serde_json::json!({
            "org": org,
            "floors": floors,
            "verifiers": rows,
            "applied": applied,
            "pending": targets.len() - applied,
            "complete": applied == targets.len(),
            "scope": "a node that is not named here was not asked, and accepts these identities until it learns of this or their certificates run out; the forward itself has to be stopped separately",
        }),
    )
    .map_err(|e| generic(format!("write result: {e}")))
}

/// A verifier the operator's node should reach: its entity, and its contact
/// unless it is the operator's own node (`self`).
type VerifierTarget = (
    net::adapter::net::identity::EntityId,
    Option<super::subnet::VerifierContact>,
);

/// Resolve `--verifier` values: `self` is the operator's node, named by its
/// entity from its authenticated status; anything else is a contact.
async fn resolve_verifier_targets(
    verifiers: &[String],
    node_dir: &Path,
) -> Result<Vec<VerifierTarget>, CliError> {
    let mut targets = Vec::new();
    for v in verifiers {
        if v == "self" {
            let (_, status) =
                super::lifecycle::control_call(node_dir, serde_json::json!({ "op": "status" }))
                    .await
                    .map_err(|e| {
                        crate::error::connection_failure(format!("operator node: {e:?}"))
                    })?;
            let entity =
                parse_entity_hex(status["node"]["entity_id"].as_str().unwrap_or_default())?;
            targets.push((entity, None));
        } else {
            let contact = super::subnet::parse_verifier(v)?;
            targets.push((contact.entity.clone(), Some(contact)));
        }
    }
    Ok(targets)
}

/// Read a grant envelope written by `grant-capability` / `grant-dispatcher`.
async fn read_grant_file<T: serde::de::DeserializeOwned>(
    path: &Path,
    what: &str,
) -> Result<T, CliError> {
    let bytes = tokio::fs::read(path)
        .await
        .map_err(|e| invalid_args(format!("read {what} {}: {e}", path.display())))?;
    serde_json::from_slice(&bytes).map_err(|e| {
        invalid_args(format!(
            "{what} {} is not a grant file: {e}",
            path.display()
        ))
    })
}

/// Carry a signed floor bundle through the operator's node to each target and
/// verify each answer. `judge` decides, from a verified attestation, whether
/// that target counts as applied, and adds fields to its row. Returns the
/// rows and how many targets applied it.
async fn push_floor_bundle(
    bundle: &OrgRevocationBundle,
    targets: &[VerifierTarget],
    node_dir: &Path,
    wait: std::time::Duration,
    judge: impl Fn(&net_sdk::org::floors::OrgFloorAttestation) -> (bool, serde_json::Value),
) -> Result<(Vec<serde_json::Value>, usize), CliError> {
    use net_sdk::org::floors::{OrgFloorAttestation, OrgFloorRequest};
    let mut rows = Vec::with_capacity(targets.len());
    let mut applied = 0usize;
    for (verifier, contact) in targets {
        let request = OrgFloorRequest::new(bundle, verifier.clone()).map_err(generic)?;
        let mut call = serde_json::json!({
            "op": "org_floor_forward",
            "request": hex::encode(request.to_bytes()),
            "wait_ms": wait.as_millis() as u64,
        });
        if let Some(c) = contact {
            call["addr"] = serde_json::json!(c.addr.to_string());
            call["noise_pubkey"] = serde_json::json!(hex::encode(c.noise_pubkey));
        }
        let entity = hex::encode(verifier.as_bytes());
        let row = match super::lifecycle::control_call_within(
            node_dir,
            call,
            wait + std::time::Duration::from_secs(5),
        )
        .await
        {
            Err(e) => serde_json::json!({
                "verifier": entity, "state": "no_answer", "detail": format!("operator node: {e:?}"),
            }),
            Ok((_, reply)) => match reply["attestation"].as_str() {
                Some(hex_a) => match hex::decode(hex_a)
                    .map_err(|e| e.to_string())
                    .and_then(|b| OrgFloorAttestation::from_bytes(&b))
                    .and_then(|a| a.verify_for(&request).map(|()| a))
                {
                    Ok(a) => {
                        let (done, extra) = judge(&a);
                        if done {
                            applied += 1;
                        }
                        let mut row = serde_json::json!({
                            "verifier": entity,
                            "state": if done { "applied" } else { a.outcome.as_str() },
                        });
                        if let (Some(row), Some(extra)) = (row.as_object_mut(), extra.as_object()) {
                            row.extend(extra.clone());
                        }
                        row
                    }
                    Err(e) => serde_json::json!({
                        "verifier": entity, "state": "bad_attestation", "detail": e,
                    }),
                },
                None => serde_json::json!({
                    "verifier": entity,
                    "state": if reply["refused"].is_string() { "refused" } else { "no_answer" },
                    "detail": reply["refused"]
                        .as_str()
                        .or_else(|| reply["no_answer"].as_str())
                        .or_else(|| reply["error"].as_str()),
                }),
            },
        };
        rows.push(row);
    }
    Ok((rows, applied))
}

/// `org heartbeat`: sign an empty floor bundle (revokes nothing, proves the
/// org's revocation state current as of now) and have each named node take
/// it. Providers that require fresh material from this org, and every org
/// node that relays it to them, need one inside the providers' max age.
async fn run_heartbeat(
    args: OrgHeartbeatArgs,
    output: Option<OutputFormat>,
    profile_name: &str,
) -> Result<(), CliError> {
    use net_sdk::org::floors::OrgFloorOutcome;
    let fmt = OutputFormat::resolve_oneshot(output);
    if args.verifiers.is_empty() && args.out.is_none() {
        return Err(invalid_args(
            "nothing would receive the heartbeat: pass --verifier, --out, or both",
        ));
    }
    let node_dir = super::lifecycle::state_dir(args.state_dir.clone(), profile_name)?
        .join(super::lifecycle::NODE_SUBDIR);
    let targets = resolve_verifier_targets(&args.verifiers, &node_dir).await?;
    let keypair = load_org_key(&args.org_key, args.insecure_permissions).await?;
    let bundle = OrgRevocationBundle::try_issue(&keypair, &BTreeMap::new())
        .map_err(|e| invalid_args(format!("heartbeat: {e}")))?;
    let org = hex::encode(keypair.org_id().as_bytes());
    drop(keypair);
    if let Some(out) = &args.out {
        refuse_aliased_paths(&[("--org-key", &args.org_key), ("--out", out)])?;
        refuse_existing(out, false).await?;
        let json = serialize_json(&OrgFloorsFile {
            version: ORG_FILE_VERSION,
            bundle: bundle.clone(),
        })?;
        publish_json_artifact(out, &json, false).await?;
    }
    let (rows, applied) = push_floor_bundle(&bundle, &targets, &node_dir, args.wait, |a| {
        (a.outcome == OrgFloorOutcome::Applied, serde_json::json!({}))
    })
    .await?;
    emit_value(
        fmt,
        &serde_json::json!({
            "org": org,
            "issued_at": bundle.issued_at,
            "out": args.out.as_ref().map(|p| p.display().to_string()),
            "verifiers": rows,
            "applied": applied,
            "pending": targets.len() - applied,
            "complete": applied == targets.len(),
        }),
    )
    .map_err(|e| generic(format!("write result: {e}")))
}

/// `org revoke-grant`: sign one grant-revocation bundle here with the org
/// root, optionally write it, and carry it through the operator's node to
/// each named node, reporting each node's verified attestation.
async fn run_revoke_grant(
    args: OrgRevokeGrantArgs,
    output: Option<OutputFormat>,
    profile_name: &str,
) -> Result<(), CliError> {
    use net::adapter::net::behavior::org_grant_revocation::{
        OrgGrantRevocationBundle, RevokedGrant,
    };
    use net_sdk::org::grant_revocation::{
        GrantEntryState, OrgGrantRevocationAttestation, OrgGrantRevocationOutcome,
        OrgGrantRevocationRequest,
    };
    if args.grants.is_empty() && args.dispatcher_grants.is_empty() {
        return Err(invalid_args(
            "name at least one grant to revoke (--grant or --dispatcher-grant)",
        ));
    }
    if args.out.is_none() && args.verifiers.is_empty() && !args.dry_run {
        return Err(invalid_args(
            "nothing would receive the revocation: pass --out, --verifier, or both",
        ));
    }

    // Every entry names a grant this org issued, verified, so a typo'd path
    // or another org's grant is refused rather than signed into a bundle
    // that can never match anything.
    let mut entries = Vec::new();
    let mut issuers = Vec::new();
    for path in &args.grants {
        let file: OrgCapabilityGrantFile = read_grant_file(path, "capability grant").await?;
        file.grant
            .verify()
            .map_err(|e| invalid_args(format!("capability grant {}: {e}", path.display())))?;
        issuers.push((path, file.grant.issuer_org));
        entries.push(RevokedGrant::capability(&file.grant));
    }
    for path in &args.dispatcher_grants {
        let file: OrgDispatcherGrantFile = read_grant_file(path, "dispatcher grant").await?;
        file.grant
            .verify()
            .map_err(|e| invalid_args(format!("dispatcher grant {}: {e}", path.display())))?;
        issuers.push((path, file.grant.org_id));
        entries.push(RevokedGrant::dispatcher(&file.grant));
    }
    let entry_rows: Vec<serde_json::Value> = entries
        .iter()
        .map(|e| {
            serde_json::json!({
                "kind": e.kind.as_str(),
                "grant_id": hex::encode(e.grant_id),
                "not_after": e.not_after,
            })
        })
        .collect();
    let fmt = OutputFormat::resolve_oneshot(output);
    if args.dry_run {
        return emit_value(
            fmt,
            &serde_json::json!({
                "dry_run": true,
                "grants": entry_rows,
                "verifiers": args.verifiers,
                "out": args.out.as_ref().map(|p| p.display().to_string()),
                "effect": "none: nothing was signed, written or sent",
            }),
        )
        .map_err(|e| generic(format!("write result: {e}")));
    }

    let node_dir = super::lifecycle::state_dir(args.state_dir.clone(), profile_name)?
        .join(super::lifecycle::NODE_SUBDIR);
    let targets = resolve_verifier_targets(&args.verifiers, &node_dir).await?;
    let keypair = load_org_key(&args.org_key, args.insecure_permissions).await?;
    if let Some((path, issuer)) = issuers.iter().find(|(_, o)| *o != keypair.org_id()) {
        return Err(invalid_args(format!(
            "{} was issued by org {}, not by the --org-key org {}; only the issuing org can revoke a grant",
            path.display(),
            hex::encode(issuer.as_bytes()),
            hex::encode(keypair.org_id().as_bytes()),
        )));
    }
    let bundle = OrgGrantRevocationBundle::try_issue(&keypair, entries)
        .map_err(|e| invalid_args(format!("grant revocation: {e}")))?;
    let org = hex::encode(keypair.org_id().as_bytes());
    drop(keypair);

    if let Some(out) = &args.out {
        refuse_aliased_paths(&[("--org-key", &args.org_key), ("--out", out)])?;
        refuse_existing(out, false).await?;
        let json = serialize_json(&OrgGrantRevocationFile {
            version: ORG_FILE_VERSION,
            bundle: bundle.clone(),
        })?;
        publish_json_artifact(out, &json, false).await?;
    }

    let mut rows = Vec::with_capacity(targets.len());
    let mut applied = 0usize;
    for (verifier, contact) in &targets {
        let request = OrgGrantRevocationRequest::new(&bundle, verifier.clone()).map_err(generic)?;
        let mut call = serde_json::json!({
            "op": "org_floor_forward",
            "request": hex::encode(request.to_bytes()),
            "wait_ms": args.wait.as_millis() as u64,
        });
        if let Some(c) = contact {
            call["addr"] = serde_json::json!(c.addr.to_string());
            call["noise_pubkey"] = serde_json::json!(hex::encode(c.noise_pubkey));
        }
        let entity = hex::encode(verifier.as_bytes());
        let row = match super::lifecycle::control_call_within(
            &node_dir,
            call,
            args.wait + std::time::Duration::from_secs(5),
        )
        .await
        {
            Err(e) => serde_json::json!({
                "verifier": entity, "state": "no_answer", "detail": format!("operator node: {e:?}"),
            }),
            Ok((_, reply)) => match reply["attestation"].as_str() {
                Some(hex_a) => match hex::decode(hex_a)
                    .map_err(|e| e.to_string())
                    .and_then(|b| OrgGrantRevocationAttestation::from_bytes(&b))
                    .and_then(|a| a.verify_for(&request).map(|()| a))
                {
                    Ok(a) => {
                        // Applied means every named grant is now enforced
                        // as revoked there (or had already expired).
                        let done = a.outcome == OrgGrantRevocationOutcome::Applied
                            && bundle.entries().iter().all(|e| {
                                matches!(
                                    a.state_of(e.kind, &e.grant_id),
                                    Some(GrantEntryState::Revoked | GrantEntryState::Expired)
                                )
                            });
                        if done {
                            applied += 1;
                        }
                        serde_json::json!({
                            "verifier": entity,
                            "state": if done { "applied" } else { a.outcome.as_str() },
                            "grants": a.entries.iter().map(|(kind, id, state)| serde_json::json!({
                                "kind": kind.as_str(),
                                "grant_id": hex::encode(id),
                                "state": state.as_str(),
                            })).collect::<Vec<_>>(),
                        })
                    }
                    Err(e) => serde_json::json!({
                        "verifier": entity, "state": "bad_attestation", "detail": e,
                    }),
                },
                None => serde_json::json!({
                    "verifier": entity,
                    "state": if reply["refused"].is_string() { "refused" } else { "no_answer" },
                    "detail": reply["refused"]
                        .as_str()
                        .or_else(|| reply["no_answer"].as_str())
                        .or_else(|| reply["error"].as_str()),
                }),
            },
        };
        rows.push(row);
    }
    emit_value(
        fmt,
        &serde_json::json!({
            "org": org,
            "grants": entry_rows,
            "out": args.out.as_ref().map(|p| p.display().to_string()),
            "verifiers": rows,
            "applied": applied,
            "pending": targets.len() - applied,
            "complete": applied == targets.len(),
            "scope": "nodes named here were asked; any other node enforcing these grants keeps honouring them until it receives the bundle or the grants expire",
        }),
    )
    .map_err(|e| generic(format!("write result: {e}")))
}

/// `org approve`: fetch the pending claim, sign its membership here with the
/// org root, and hand the certificate to the enrolling node.
async fn run_approve(
    args: OrgApproveArgs,
    output: Option<OutputFormat>,
    profile_name: &str,
) -> Result<(), CliError> {
    let expected = parse_entity_hex(&args.subject)?;
    let pending = super::enrollment::node_request(
        args.state_dir.clone(),
        profile_name,
        serde_json::json!({ "op": "invite_org_pending", "offer_id": args.offer_id }),
    )
    .await?;
    let claimed = parse_entity_hex(pending["subject"].as_str().unwrap_or_default())?;
    if claimed != expected {
        return Err(invalid_args(format!(
            "the pending claim is from {}, not the --subject you named",
            pending["subject"].as_str().unwrap_or_default()
        )));
    }
    let keypair = load_org_key(&args.org_key, args.insecure_permissions).await?;
    let offered = pending["org"].as_str().unwrap_or_default();
    if hex::encode(keypair.org_id().as_bytes()) != offered {
        return Err(invalid_args(format!(
            "--org-key is the root of org {}, but the invite offers org {offered}",
            hex::encode(keypair.org_id().as_bytes())
        )));
    }
    let cert = OrgMembershipCert::try_issue(&keypair, claimed, args.generation, args.ttl_secs)
        .map_err(|e| invalid_args(format!("membership certificate: {e}")))?;
    let audience = match &args.audience {
        Some(path) => {
            let audience = load_org_audience(path, args.insecure_permissions).await?;
            if audience.owner_org != keypair.org_id() {
                return Err(invalid_args(format!(
                    "{} is the audience of another org",
                    path.display()
                )));
            }
            Some(ScrubbedString::new(hex::encode(audience.encode_config())))
        }
        None => None,
    };
    drop(keypair);
    let reply = super::enrollment::node_request(
        args.state_dir,
        profile_name,
        serde_json::json!({
            "op": "invite_org_approve",
            "offer_id": args.offer_id,
            "subject": hex::encode(expected.as_bytes()),
            "cert": hex::encode(cert.to_bytes()),
            "audience": audience.as_ref().map(|a| a.as_str()),
        }),
    )
    .await?;
    emit_value(OutputFormat::resolve_oneshot(output), &reply)
        .map_err(|e| generic(format!("write result: {e}")))
}

/// `org audience-keygen`: mint the org's shared owner audience, owner-only.
async fn run_audience_keygen(
    args: OrgAudienceKeygenArgs,
    output: Option<OutputFormat>,
) -> Result<(), CliError> {
    if args.out.exists() {
        return Err(invalid_args(format!(
            "{} already exists",
            args.out.display()
        )));
    }
    let keypair = load_org_key(&args.org_key, args.insecure_permissions).await?;
    let audience = net::adapter::net::behavior::org_authority::OwnerAudienceCredential::generate(
        keypair.org_id(),
    );
    drop(keypair);
    let encoded = ScrubbedBytes::new(audience.encode_config().to_vec());
    publish_org_audience(&args.out, encoded.as_slice()).await?;
    emit_value(
        OutputFormat::resolve_oneshot(output),
        &serde_json::json!({
            "org": hex::encode(audience.owner_org.as_bytes()),
            "audience_handle": hex::encode(audience.audience_handle),
            "file": args.out.display().to_string(),
        }),
    )
    .map_err(|e| generic(format!("write result: {e}")))
}

/// Publish a freshly minted org owner audience at `audience-keygen --out`
/// (CLI-03 follow-up).
///
/// The audience is a shared owner secret, so it is staged owner-only in an
/// exclusively created, uniquely named sibling and published NO-CLOBBER: the
/// `exists()` pre-check is only the friendly early error, and an audience (or
/// any other file — the org key included) that appears at `--out` after it
/// makes the publish fail closed instead of being replaced by an
/// unconditional rename. The old fixed staging name
/// (`<out>.tmp-netmesh-audience`) is no longer used, so a file there neither
/// wedges the verb nor is touched.
async fn publish_org_audience(out: &Path, encoded: &[u8]) -> Result<(), CliError> {
    publish_beside(out, encoded, true, false, SeedArtifact::None).await
}

/// Read an org owner-audience file (`org audience-keygen`) through the
/// secret-file gate (regular file, owned by this user, owner-only, checked
/// on the opened descriptor), then decode exactly one credential.
pub(crate) async fn load_org_audience(
    path: &Path,
    insecure_permissions: bool,
) -> Result<net::adapter::net::behavior::org_authority::OwnerAudienceCredential, CliError> {
    use net::adapter::net::behavior::org_authority::OwnerAudienceCredential;
    use std::io::Read as _;
    let owned = path.to_path_buf();
    let read = tokio::task::spawn_blocking(move || {
        let mut file =
            net::adapter::net::secret_file::open_secret_file(&owned, insecure_permissions)
                .map_err(|e| e.to_string())?;
        let mut bytes = Vec::with_capacity(OwnerAudienceCredential::ENCODED_SIZE + 1);
        (&mut file)
            .take(OwnerAudienceCredential::ENCODED_SIZE as u64 + 1)
            .read_to_end(&mut bytes)
            .map_err(|e| e.to_string())?;
        Ok::<_, String>(ScrubbedBytes::new(bytes))
    })
    .await
    .map_err(|e| generic(format!("org audience {}: {e}", path.display())))?
    .map_err(|e| {
        invalid_args(format!(
            "org audience {}: {e}; or pass --insecure-permissions to override",
            path.display()
        ))
    })?;
    if read.as_slice().len() != OwnerAudienceCredential::ENCODED_SIZE {
        return Err(invalid_args(format!(
            "org audience {} is not an org audience file",
            path.display()
        )));
    }
    OwnerAudienceCredential::decode_config(read.as_slice())
        .map_err(|e| invalid_args(format!("org audience {}: {e}", path.display())))
}

/// Bound on the `org join` exchange with the running node.
const ORG_JOIN_CONTROL_WAIT: std::time::Duration = std::time::Duration::from_secs(28);

/// `org join`: show what is being joined, confirm, and hand the link to the
/// running node over its authenticated control endpoint.
async fn run_org_join(
    args: OrgJoinArgs,
    output: Option<OutputFormat>,
    profile_name: &str,
) -> Result<(), CliError> {
    use net_sdk::enrollment::standalone::is_standalone_org;
    let from_stdin = args.token == "-";
    if from_stdin && !args.yes {
        return Err(invalid_args(
            "reading the link from stdin needs --yes (stdin cannot also answer the prompt)",
        ));
    }
    let token = if from_stdin {
        use tokio::io::AsyncReadExt as _;
        let mut buf = String::new();
        tokio::io::stdin()
            .take(4096)
            .read_to_string(&mut buf)
            .await
            .map_err(|e| generic(format!("read link from stdin: {e}")))?;
        ScrubbedString::new(buf.trim().to_string())
    } else {
        ScrubbedString::new(args.token)
    };
    let invite = net_sdk::enrollment::invite::MembershipInvite::decode(token.as_str())
        .map_err(|e| invalid_args(format!("not a valid link: {e}")))?;
    let offer = match invite.org() {
        Some(offer) if is_standalone_org(&invite) => *offer,
        _ => {
            return Err(invalid_args(
                "not a standalone org link (a mesh invite is redeemed with `net-mesh join`)",
            ))
        }
    };
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    if now >= invite.policy().expires_at() {
        return Err(invalid_args("this link has expired; ask for a new one"));
    }
    eprintln!(
        "Joining org {} under issuer {}\n  membership only (no dispatcher or capability right); \
         the operator approves it with the org root",
        hex::encode(offer.org.as_bytes()),
        invite.issuer_fingerprint(),
    );
    let tty = {
        use std::io::IsTerminal as _;
        std::io::stdin().is_terminal() && !from_stdin
    };
    let yes = args.yes;
    tokio::task::spawn_blocking(move || {
        super::ice::check_confirm_gate(tty, yes, || {
            use std::io::{BufRead as _, Write as _};
            let mut err = std::io::stderr();
            write!(
                err,
                "Confirm the org and issuer are the ones you expect. Type YES to join: "
            )
            .and_then(|()| err.flush())
            .map_err(|e| generic(format!("prompt: {e}")))?;
            let mut line = String::new();
            std::io::stdin()
                .lock()
                .read_line(&mut line)
                .map_err(|e| generic(format!("prompt: {e}")))?;
            Ok(line.trim() == "YES")
        })
    })
    .await
    .map_err(|e| generic(format!("confirmation task failed: {e}")))??;

    let node_dir = super::lifecycle::state_dir(args.state_dir, profile_name)?
        .join(super::lifecycle::NODE_SUBDIR);
    let (_, reply) = super::lifecycle::control_call_within(
        &node_dir,
        serde_json::json!({ "op": "org_join", "token": token.as_str() }),
        ORG_JOIN_CONTROL_WAIT,
    )
    .await
    .map_err(|e| {
        crate::error::connection_failure(format!(
            "this device's node is not reachable ({e:?}); `org join` runs through a running \
             `net-mesh up`"
        ))
    })?;
    if let Some(e) = reply["error"].as_str() {
        return Err(generic(e.to_string()));
    }
    emit_value(OutputFormat::resolve_oneshot(output), &reply)
        .map_err(|e| generic(format!("write result: {e}")))
}

#[derive(Serialize)]
struct OrgInspection<'a> {
    #[serde(flatten)]
    target: crate::target::TargetInspection,
    #[serde(skip_serializing_if = "Option::is_none")]
    audience_destination: Option<&'a PathBuf>,
}

fn validate_audience_output(discover: bool, output: Option<&Path>) -> Result<(), CliError> {
    match (discover, output) {
        (true, None) => Err(invalid_args(
            "--discover requires --audience-out <PATH> (where to write the minted audience secret)",
        )),
        (false, Some(_)) => Err(invalid_args(
            "--audience-out is only valid with --discover (no secret is minted otherwise)",
        )),
        _ => Ok(()),
    }
}

// =========================================================================
// keygen
// =========================================================================

async fn run_keygen(args: KeygenArgs, output: Option<OutputFormat>) -> Result<(), CliError> {
    let keypair = OrgKeypair::generate();
    let org_id_hex = hex::encode(keypair.org_id().as_bytes());

    let path = match args.out {
        Some(explicit) => explicit,
        None => default_org_key_path(&org_id_hex).ok_or_else(|| {
            invalid_args(
                "cannot resolve the platform config directory, and refusing to fall back to \
                 the working directory — this file holds the ORG ROOT SEED. Pass an explicit \
                 --out."
                    .to_string(),
            )
        })?,
    };
    // UX pre-check only — the real no-clobber boundary is the hard link in
    // `publish_staged` below. Before §2's closure this stat WAS the only
    // boundary keygen had, because it published through the identity helper's
    // unconditional `rename`.
    refuse_existing(&path, args.force).await?;
    if args.force {
        // `--force` here means "replace the org key at this path". It must not
        // mean "replace whatever happens to be at this path" — an operator
        // identity at the destination is a different secret and a different
        // mistake.
        refuse_replacing_foreign_seed(&path, SeedArtifact::OrgKey).await?;
    }

    let file = OrgKeyFile {
        org_id_hex: org_id_hex.clone(),
        seed_hex: hex::encode(keypair.secret_bytes()),
        created_at: now_iso8601(),
        note: args.note.clone(),
    };
    let toml_text = ScrubbedString::new(
        toml::to_string_pretty(&file)
            .map_err(|e| generic(format!("failed to serialize org key TOML: {e}")))?,
    );

    // Stage beside the destination, then publish — the same race-free path every
    // OTHER artifact in this file uses. keygen previously went through the
    // identity helper, whose `create_new` guards only the TEMP and whose
    // unconditional `rename` always replaces: the `try_exists` above was
    // therefore keygen's ONLY clobber protection, contradicting
    // `refuse_existing`'s own docstring, and it lost every race. Staging also
    // gets a `stage_nonce()` temp name, so a stale temp from a killed run no
    // longer wedges the path against `create_new` the way the bare-pid name did.
    //
    // `toml_text` carries the serialized seed and scrubs on EVERY exit via its
    // Drop guard — including a failed stage, publish, or permission-enforcement
    // step, not only the success tail (Kyra OA2-F). `file` scrubs its own
    // `seed_hex` on Drop.
    let tmp = stage_beside(&path, toml_text.as_bytes(), true).await?;
    if args.force {
        publish_staged_replace(&tmp, &path).await?;
    } else {
        publish_staged(&tmp, &path).await?;
    }
    enforce_strict_permissions(&path).await?;
    // The org root seed is the most sensitive file this CLI writes, and on
    // Windows it has no 0600 analog — it inherits the parent directory's DACL.
    // Both LESSER secrets already warn here (the minted audience secret via this
    // same helper, identity reads via `check_strict_permissions`); the key that
    // signs all membership and revocation was the one that stayed silent.
    warn_secret_permissions(&path, args.accept_windows_dacl);

    // Public summary only — never the seed.
    let summary = OrgKeySummary {
        path: path.display().to_string(),
        org_id_hex,
        created_at: file.created_at.clone(),
        note: file.note.clone(),
    };
    emit_value(OutputFormat::resolve_oneshot(output), &summary)
        .map_err(|e| generic(format!("write summary: {e}")))?;
    Ok(())
}

// =========================================================================
// issue-cert
// =========================================================================

/// Read a certificate that `org issue-cert` wrote.
pub(crate) async fn load_membership(path: &Path) -> Result<OrgMembershipCert, CliError> {
    let text = tokio::fs::read_to_string(path).await.map_err(|e| {
        generic(format!(
            "failed to read certificate file {}: {e}",
            path.display()
        ))
    })?;
    let file: OrgCertFile = serde_json::from_str(&text).map_err(|e| {
        invalid_args(format!(
            "certificate file {} failed to parse: {e}",
            path.display()
        ))
    })?;
    if file.version != ORG_FILE_VERSION {
        return Err(invalid_args(format!(
            "certificate file {} has unsupported version {}",
            path.display(),
            file.version
        )));
    }
    Ok(file.cert)
}

async fn run_issue_cert(args: IssueCertArgs, output: Option<OutputFormat>) -> Result<(), CliError> {
    let keypair = load_org_key(&args.org_key, args.insecure_permissions).await?;
    let member = parse_entity_hex(&args.member)?;

    let cert =
        OrgMembershipCert::try_issue(&keypair, member.clone(), args.generation, args.ttl_secs)
            .map_err(|e| invalid_args(format!("issue-cert: {e}")))?;

    // The org root key must never be a publication target — with `--force` the
    // old `refuse_existing` + `tokio::fs::write` pair would truncate it in
    // place, destroying the only key that can issue certs or revocation floors
    // for this org, with every outstanding cert left valid until natural expiry
    // (§2). The alias guard runs REGARDLESS of `--force`.
    refuse_aliased_paths(&[("--org-key", &args.org_key), ("--out", &args.out)])?;
    refuse_existing(&args.out, args.force).await?;
    let json = serialize_json(&OrgCertFile {
        version: ORG_FILE_VERSION,
        cert: cert.clone(),
    })?;
    publish_json_artifact(&args.out, &json, args.force).await?;

    let summary = IssueCertOutput {
        path: args.out.display().to_string(),
        org_id_hex: hex::encode(cert.org_id.as_bytes()),
        member_hex: hex::encode(member.as_bytes()),
        generation: cert.generation,
        not_before: cert.not_before,
        not_after: cert.not_after,
    };
    emit_value(OutputFormat::resolve_oneshot(output), &summary)
        .map_err(|e| generic(format!("write summary: {e}")))?;
    Ok(())
}

// =========================================================================
// issue-floors
// =========================================================================

async fn run_issue_floors(
    args: IssueFloorsArgs,
    output: Option<OutputFormat>,
) -> Result<(), CliError> {
    let keypair = load_org_key(&args.org_key, args.insecure_permissions).await?;

    let mut floors = BTreeMap::new();
    for raw in &args.floors {
        let (member_raw, gen_raw) = raw.split_once('=').ok_or_else(|| {
            invalid_args(format!("--floor '{raw}' must be <member-hex>=<generation>"))
        })?;
        let member = parse_entity_hex(member_raw)?;
        let generation: u32 = gen_raw
            .parse()
            .map_err(|e| invalid_args(format!("--floor '{raw}': generation must be a u32: {e}")))?;
        // Duplicate members: highest wins, silently merging two
        // entries would hide an operator typo — refuse instead.
        if floors.insert(member, generation).is_some() {
            return Err(invalid_args(format!(
                "--floor lists member {member_raw} more than once"
            )));
        }
    }

    let bundle = OrgRevocationBundle::try_issue(&keypair, &floors)
        .map_err(|e| invalid_args(format!("issue-floors: {e}")))?;

    // Same boundary as issue-cert: `--out` must never alias `--org-key`, with
    // or without `--force` (§2).
    refuse_aliased_paths(&[("--org-key", &args.org_key), ("--out", &args.out)])?;
    refuse_existing(&args.out, args.force).await?;
    let json = serialize_json(&OrgFloorsFile {
        version: ORG_FILE_VERSION,
        bundle: bundle.clone(),
    })?;
    publish_json_artifact(&args.out, &json, args.force).await?;

    let summary = IssueFloorsOutput {
        path: args.out.display().to_string(),
        org_id_hex: hex::encode(bundle.org_id.as_bytes()),
        floors: bundle.floors().len(),
        issued_at: bundle.issued_at,
    };
    emit_value(OutputFormat::resolve_oneshot(output), &summary)
        .map_err(|e| generic(format!("write summary: {e}")))?;
    Ok(())
}

// =========================================================================
// grant-dispatcher
// =========================================================================

async fn run_grant_dispatcher(
    args: GrantDispatcherArgs,
    output: Option<OutputFormat>,
) -> Result<(), CliError> {
    refuse_force(args.force)?;
    let keypair = load_org_key(&args.org_key, args.insecure_permissions).await?;
    let dispatcher = parse_entity_hex(&args.dispatcher)?;

    // Exactly one of --capability / --any-capability.
    let (scope, capability_label) = match (&args.capability, args.any_capability) {
        (Some(tag), false) => (
            DispatcherScope::Exact(CapabilityAuthorityId::for_tag(tag)),
            tag.clone(),
        ),
        (None, true) => (DispatcherScope::Any, "any".to_string()),
        (Some(_), true) => {
            return Err(invalid_args(
                "--capability and --any-capability are mutually exclusive",
            ))
        }
        (None, false) => {
            return Err(invalid_args(
                "one of --capability <tag> or --any-capability is required",
            ))
        }
    };

    let grant = OrgDispatcherGrant::try_issue(&keypair, dispatcher.clone(), scope, args.ttl_secs)
        .map_err(|e| invalid_args(format!("grant-dispatcher: {e}")))?;

    // Staged no-clobber publish — never overwrite the org key, never follow /
    // truncate a leaf symlink (Kyra OA2-F). `--force` is refused (see
    // `refuse_force`): a remove-then-link replace is not crash-atomic.
    refuse_aliased_paths(&[("--org-key", &args.org_key), ("--out", &args.out)])?;
    let json = serialize_json(&OrgDispatcherGrantFile {
        version: ORG_FILE_VERSION,
        grant: grant.clone(),
    })?;
    let tmp = stage_beside(&args.out, &json, false).await?;
    publish_staged(&tmp, &args.out).await?;

    let summary = GrantDispatcherOutput {
        path: args.out.display().to_string(),
        org_id_hex: hex::encode(grant.org_id.as_bytes()),
        dispatcher_hex: hex::encode(dispatcher.as_bytes()),
        capability: capability_label,
        not_before: grant.not_before,
        not_after: grant.not_after,
    };
    emit_value(OutputFormat::resolve_oneshot(output), &summary)
        .map_err(|e| generic(format!("write summary: {e}")))?;
    Ok(())
}

// =========================================================================
// grant-capability
// =========================================================================

async fn run_grant_capability(
    args: GrantCapabilityArgs,
    output: Option<OutputFormat>,
) -> Result<(), CliError> {
    refuse_force(args.force)?;
    let issuer = load_org_key(&args.org_key, args.insecure_permissions).await?;
    let grantee_org = parse_org_hex(&args.grantee_org)?;
    let capability = CapabilityAuthorityId::for_tag(&args.capability);

    // Rights: at least one of --invoke / --discover.
    let rights = match (args.invoke, args.discover) {
        (false, false) => {
            return Err(invalid_args(
                "at least one of --invoke or --discover is required",
            ))
        }
        (true, false) => GrantRights::INVOKE,
        (false, true) => GrantRights::DISCOVER,
        (true, true) => GrantRights::INVOKE.union(GrantRights::DISCOVER),
    };
    // SENSE requires INVOKE and DISCOVER (OLB-6 D6.1). Refused here with a
    // flag-level message; the grant layer refuses the same shape again.
    let rights = if args.sense {
        if !(args.invoke && args.discover) {
            return Err(invalid_args(
                "--sense requires both --invoke and --discover",
            ));
        }
        rights.union(GrantRights::SENSE)
    } else {
        rights
    };
    let mut rights_labels = Vec::new();
    if args.invoke {
        rights_labels.push("invoke");
    }
    if args.discover {
        rights_labels.push("discover");
    }
    if args.sense {
        rights_labels.push("sense");
    }

    // Audience-secret discipline: an audience file is minted iff
    // --discover, so require --audience-out exactly then.
    validate_audience_output(args.discover, args.audience_out.as_deref())?;

    // Aliased paths would clobber the org key or collide the two output
    // artifacts (Kyra OA2-F).
    let mut alias_paths: Vec<(&str, &Path)> = vec![
        ("--org-key", args.org_key.as_path()),
        ("--out", args.out.as_path()),
    ];
    if let Some(audience_out) = &args.audience_out {
        alias_paths.push(("--audience-out", audience_out.as_path()));
    }
    refuse_aliased_paths(&alias_paths)?;

    // Target: exactly one of --target-node / --target-any-owned-by.
    let (target_scope, target_label) = match (&args.target_node, &args.target_any_owned_by) {
        (Some(entity_hex), None) => {
            let entity = parse_entity_hex(entity_hex)?;
            let label = format!("node:{}", hex::encode(entity.as_bytes()));
            (GrantTargetScope::ExactNode(entity), label)
        }
        (None, Some(org_hex)) => {
            let org = parse_org_hex(org_hex)?;
            let label = format!("any-owned-by:{}", hex::encode(org.as_bytes()));
            (GrantTargetScope::AnyNodeOwnedBy(org), label)
        }
        (Some(_), Some(_)) => {
            return Err(invalid_args(
                "--target-node and --target-any-owned-by are mutually exclusive",
            ))
        }
        (None, None) => {
            return Err(invalid_args(
                "one of --target-node <entity> or --target-any-owned-by <org> is required",
            ))
        }
    };

    let (grant, secret) = OrgCapabilityGrant::try_issue(
        &issuer,
        grantee_org,
        capability,
        rights,
        target_scope,
        args.ttl_secs,
    )
    .map_err(|e| invalid_args(format!("grant-capability: {e}")))?;

    // Publish as STAGED NO-CLOBBER with error rollback (Kyra OA2-F): stage both
    // artifacts in their destination dirs, then publish each no-clobber; if the
    // second publish fails, roll back the first so a partial run never leaves a
    // grant without its secret (or the reverse). This is NOT crash-atomic across
    // the two files (a crash between them can leave one), so `--force` is refused
    // (`refuse_force`) and operators write to fresh paths. Temps are cleaned up
    // synchronously on failure. The raw discovery key lives ONLY in the in-memory
    // scrub guard and the audience file — never in the grant, never on the wire.
    let grant_json = serialize_json(&OrgCapabilityGrantFile {
        version: ORG_FILE_VERSION,
        grant: grant.clone(),
    })?;
    let audience_out_label = match secret {
        Some(secret) => {
            let audience_out = args
                .audience_out
                .as_ref()
                .expect("--discover requires --audience-out (validated above)");
            // The guard scrubs this in-memory copy of the raw key on EVERY exit —
            // including the `?` on grant staging below (Kyra OA2-F). Scrub the
            // source array too so the `encode_config()` temporary isn't left in
            // freed stack memory.
            let mut raw = secret.encode_config();
            let secret_bytes = ScrubbedBytes::new(raw.to_vec());
            zeroize_slice(&mut raw);
            let grant_tmp = stage_beside(&args.out, &grant_json, false).await?;
            let secret_tmp = match stage_beside(audience_out, secret_bytes.as_slice(), true).await {
                Ok(t) => t,
                Err(e) => {
                    remove_file_or_warn(&grant_tmp, "staging temp").await;
                    return Err(e);
                }
            };
            // The secret is persisted to its staged file now; drop the in-memory
            // copy (scrubs).
            drop(secret_bytes);
            // Grant first (no-clobber).
            if let Err(e) = publish_staged(&grant_tmp, &args.out).await {
                remove_file_or_warn(
                    &secret_tmp,
                    "staging temp (holds a copy of the audience secret)",
                )
                .await;
                return Err(e);
            }
            // Then the secret; roll back the grant if it fails so we never leave
            // a grant without its matching secret.
            if let Err(e) = publish_staged(&secret_tmp, audience_out).await {
                remove_file_or_warn(
                    &args.out,
                    "grant (rollback: its audience secret failed to publish)",
                )
                .await;
                return Err(e);
            }
            warn_secret_permissions(audience_out, args.accept_windows_dacl);
            Some(audience_out.display().to_string())
        }
        None => {
            let tmp = stage_beside(&args.out, &grant_json, false).await?;
            publish_staged(&tmp, &args.out).await?;
            None
        }
    };

    let summary = GrantCapabilityOutput {
        path: args.out.display().to_string(),
        audience_out: audience_out_label,
        grant_id_hex: hex::encode(grant.grant_id),
        issuer_org_hex: hex::encode(grant.issuer_org.as_bytes()),
        grantee_org_hex: hex::encode(grant.grantee_org.as_bytes()),
        capability: args.capability.clone(),
        rights: rights_labels.join(","),
        target: target_label,
        not_before: grant.not_before,
        not_after: grant.not_after,
    };
    emit_value(OutputFormat::resolve_oneshot(output), &summary)
        .map_err(|e| generic(format!("write summary: {e}")))?;
    Ok(())
}

// =========================================================================
// Disk shapes
// =========================================================================

#[derive(Serialize, Deserialize)]
struct OrgKeyFile {
    org_id_hex: String,
    seed_hex: String,
    created_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    note: Option<String>,
}

impl Drop for OrgKeyFile {
    fn drop(&mut self) {
        // The org root seed rides in `seed_hex`; scrub it on drop so a lingering
        // copy isn't left in freed memory (Kyra OA2-F P1). No `Debug` derive:
        // this struct must never render the seed into a log line.
        zeroize_string(&mut self.seed_hex);
    }
}

/// Versioned JSON envelope for a membership certificate (the cert
/// itself renders as hex of its canonical 156-byte wire form).
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct OrgCertFile {
    pub(crate) version: u32,
    pub(crate) cert: OrgMembershipCert,
}

/// Versioned JSON envelope for a revocation-floor bundle.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct OrgFloorsFile {
    pub(crate) version: u32,
    pub(crate) bundle: OrgRevocationBundle,
}

/// Versioned JSON envelope for a grant-revocation bundle.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct OrgGrantRevocationFile {
    pub(crate) version: u32,
    pub(crate) bundle: net::adapter::net::behavior::org_grant_revocation::OrgGrantRevocationBundle,
}

/// Versioned JSON envelope for a dispatcher grant (the grant renders
/// as hex of its canonical 185-byte wire form).
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct OrgDispatcherGrantFile {
    pub(crate) version: u32,
    pub(crate) grant: OrgDispatcherGrant,
}

/// Versioned JSON envelope for a capability grant (the grant renders
/// as hex of its canonical 318-byte wire form). The signed grant
/// carries only the audience-key COMMITMENT — never the raw key.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct OrgCapabilityGrantFile {
    pub(crate) version: u32,
    pub(crate) grant: OrgCapabilityGrant,
}

#[derive(Debug, Serialize)]
struct OrgKeySummary {
    path: String,
    org_id_hex: String,
    created_at: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    note: Option<String>,
}

#[derive(Debug, Serialize)]
struct IssueCertOutput {
    path: String,
    org_id_hex: String,
    member_hex: String,
    generation: u32,
    not_before: u64,
    not_after: u64,
}

#[derive(Debug, Serialize)]
struct IssueFloorsOutput {
    path: String,
    org_id_hex: String,
    floors: usize,
    issued_at: u64,
}

#[derive(Debug, Serialize)]
struct GrantDispatcherOutput {
    path: String,
    org_id_hex: String,
    dispatcher_hex: String,
    capability: String,
    not_before: u64,
    not_after: u64,
}

#[derive(Debug, Serialize)]
struct GrantCapabilityOutput {
    path: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    audience_out: Option<String>,
    grant_id_hex: String,
    issuer_org_hex: String,
    grantee_org_hex: String,
    capability: String,
    rights: String,
    target: String,
    not_before: u64,
    not_after: u64,
}

// =========================================================================
// Helpers
// =========================================================================

/// Grant artifacts are published NO-CLOBBER: `--force` is refused for the grant
/// verbs because a remove-then-link replace is not crash-atomic (a crash between
/// the two loses the old artifact) and, on a case-insensitive filesystem, an
/// aliased `--out` (e.g. `ORG.TOML` vs `org.toml`) could destroy the org key.
/// Write to a fresh path, or remove the old artifact explicitly (Kyra OA2-F).
fn refuse_force(force: bool) -> Result<(), CliError> {
    if force {
        return Err(invalid_args(
            "--force is refused for grant commands: publication is no-clobber (a forced replace \
             is not crash-atomic and, on a case-insensitive filesystem, an aliased output could \
             destroy the org key). Write to a fresh path, or remove the old artifact explicitly.",
        ));
    }
    Ok(())
}

/// Load + parse an org key file, honoring the ssh-style permission
/// gate (the seed is root-of-trust material for the whole org).
async fn load_org_key(path: &Path, insecure_permissions: bool) -> Result<OrgKeypair, CliError> {
    // The file text carries the raw seed. Scrub it on EVERY exit.
    let mut text = read_secret_key_file(path, "org key file", insecure_permissions).await?;
    let outcome = load_org_key_from_text(&text, path);
    zeroize_string(&mut text);
    outcome
}

/// Parse + validate the (secret-bearing) org key text. Kept separate so the
/// caller can scrub the source text unconditionally on return.
fn load_org_key_from_text(text: &str, path: &Path) -> Result<OrgKeypair, CliError> {
    // NEVER interpolate the `toml::de::Error`: its `Display` embeds the
    // offending source LINE, which for this file is the secret `seed_hex`
    // (Kyra OA2-F P1 — a malformed seed line was reproduced verbatim in
    // stderr). Report a sanitized category only. `parsed` scrubs `seed_hex`
    // on its own `Drop` at the end of this function.
    let parsed: OrgKeyFile = toml::from_str(text).map_err(|_| {
        invalid_args(format!(
            "org key file {} is not valid TOML (kind: parse_error)",
            path.display()
        ))
    })?;
    // Decode into an RAII-scrubbed buffer so the seed clears on EVERY return
    // (hex error, length error, mismatch, success, or unwind) — not only a
    // manually placed cleanup statement at the tail (Kyra OA2-F). On error report
    // the category, never the offending value.
    let seed_bytes = ScrubbedBytes::new(hex::decode(parsed.seed_hex.as_bytes()).map_err(|_| {
        invalid_args(format!(
            "org key file {} seed_hex is not valid hex (kind: bad_seed_encoding)",
            path.display()
        ))
    })?);
    if seed_bytes.as_slice().len() != 32 {
        return Err(invalid_args(format!(
            "org key file {} seed must be 32 bytes (64 hex chars), got {} (kind: bad_seed_length)",
            path.display(),
            seed_bytes.as_slice().len()
        )));
    }
    let mut seed = [0u8; 32];
    seed.copy_from_slice(seed_bytes.as_slice());
    let keypair = OrgKeypair::from_bytes(seed);
    zeroize_slice(&mut seed);
    // Consistency check: a hand-edited org_id_hex that disagrees with the seed
    // would otherwise sign as one org while claiming another.
    let derived = hex::encode(keypair.org_id().as_bytes());
    if !parsed.org_id_hex.eq_ignore_ascii_case(&derived) {
        return Err(invalid_args(format!(
            "org key file {}: org_id_hex does not match the key derived from seed_hex",
            path.display()
        )));
    }
    Ok(keypair)
}

/// Parse a 32-byte org id from hex (optional `0x` prefix).
fn parse_org_hex(s: &str) -> Result<OrgId, CliError> {
    let s = s.strip_prefix("0x").unwrap_or(s);
    let bytes =
        hex::decode(s).map_err(|e| invalid_args(format!("org id is not valid hex: {e}")))?;
    let arr: [u8; 32] = bytes.as_slice().try_into().map_err(|_| {
        invalid_args(format!(
            "org id must be 32 bytes (64 hex chars), got {}",
            bytes.len()
        ))
    })?;
    Ok(OrgId::from_bytes(arr))
}

/// Lexically normalize a path (absolute, `.`-collapsed) for alias comparison —
/// enough to catch a path passed as two outputs or aliased onto the input,
/// within the trustworthy-parent boundary (no fs access, so `..` / symlinks are
/// not resolved). This is a best-effort UX guard, case-sensitive; the actual
/// safety comes from no-clobber publication plus the `--force` refusal, not from
/// this comparison (Kyra OA2-F).
fn normalize_for_alias(p: &Path) -> PathBuf {
    std::path::absolute(p)
        .unwrap_or_else(|_| p.to_path_buf())
        .components()
        .collect()
}

/// Refuse aliased input/output paths (Kyra OA2-F): the org key must not be
/// overwritten, and two output artifacts must not collide (which would leave a
/// grant without its secret, or the reverse).
pub(crate) fn refuse_aliased_paths(paths: &[(&str, &Path)]) -> Result<(), CliError> {
    for i in 0..paths.len() {
        for j in (i + 1)..paths.len() {
            if normalize_for_alias(paths[i].1) == normalize_for_alias(paths[j].1) {
                return Err(invalid_args(format!(
                    "{} and {} resolve to the same path; refusing to alias them",
                    paths[i].0, paths[j].0
                )));
            }
        }
    }
    Ok(())
}

fn serialize_json<T: Serialize>(value: &T) -> Result<Vec<u8>, CliError> {
    serde_json::to_vec_pretty(value).map_err(|e| generic(format!("failed to serialize: {e}")))
}

/// A per-run stage nonce (pid + wall-clock nanos + a process-local sequence)
/// so a stale temp left by a crashed prior run never blocks a fresh
/// `create_new`, and two stagings in one process never collide even when the
/// clock's granularity hands them the same nanos.
pub(crate) fn stage_nonce() -> String {
    static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let pid = std::process::id();
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let seq = SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    format!("{pid}.{nanos}.{seq}")
}

/// The longest file-name component the common filesystems accept (255 bytes
/// on ext4/XFS/APFS, 255 UTF-16 units on NTFS).
const MAX_NAME_COMPONENT: usize = 255;

/// A unique staging sibling of `final_path`, named
/// `<prefix><file name>.<infix>.<nonce>` so an operator can tell which output
/// it belongs to. The nonce adds ~40 bytes, so for a destination name already
/// near the component limit that name could not be created at all and a valid
/// long `--out` became unusable; it then falls back to the short
/// `.netmesh-<infix>.<nonce>` in the same directory. Uniqueness comes from the
/// nonce either way, and the caller still creates it `create_new`.
pub(crate) fn staging_sibling(final_path: &Path, prefix: &str, infix: &str) -> PathBuf {
    let nonce = stage_nonce();
    let mut name = std::ffi::OsString::from(prefix);
    name.push(final_path.file_name().unwrap_or_default());
    name.push(format!(".{infix}.{nonce}"));
    if name.len() <= MAX_NAME_COMPONENT {
        final_path.with_file_name(name)
    } else {
        final_path.with_file_name(format!(".netmesh-{infix}.{nonce}"))
    }
}

/// Stage `bytes` as a temp file in the SAME directory as `final_path`
/// (`create_new` + `fsync`; on Unix mode 0600 when `secret`, else 0644; on
/// Windows the file inherits the parent directory's DACL). The temp is
/// hard-linked onto the final path at publish, so a pre-existing leaf (incl. a
/// symlink) is never followed or truncated. Returns the temp path.
pub(crate) async fn stage_beside(
    final_path: &Path,
    bytes: &[u8],
    secret: bool,
) -> Result<PathBuf, CliError> {
    if let Some(parent) = final_path.parent() {
        if !parent.as_os_str().is_empty() {
            tokio::fs::create_dir_all(parent).await.map_err(|e| {
                generic(format!(
                    "failed to create parent directory {}: {e}",
                    parent.display()
                ))
            })?;
        }
    }
    let tmp = staging_sibling(final_path, ".", "stage");
    let tmp_owned = tmp.clone();
    // Wrap the copied payload so it scrubs on EVERY exit of the blocking task
    // (open/write/sync failure, success, or unwind) — not only a success tail
    // reached after all fallible steps (Kyra OA2-F).
    let payload = ScrubbedBytes::new(bytes.to_vec());
    tokio::task::spawn_blocking(move || -> std::io::Result<()> {
        let mut opts = std::fs::OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(if secret { 0o600 } else { 0o644 });
        }
        #[cfg(not(unix))]
        {
            // On Windows the temp inherits the parent directory's NTFS DACL; the
            // 0600 request has no std analog (warned about at publish time).
            let _ = secret;
        }
        // `create_new`: on open failure we created nothing (never remove a file
        // we don't own — the AlreadyExists case is someone else's file). Once
        // open succeeds we own the temp, so remove it SYNCHRONOUSLY on any
        // subsequent write/sync failure — a partial (possibly secret) temp is
        // never left behind (Kyra OA2-F).
        let mut f = opts.open(&tmp_owned)?;
        let written = (|| -> std::io::Result<()> {
            std::io::Write::write_all(&mut f, payload.as_slice())?;
            f.sync_all()
        })();
        if let Err(e) = written {
            drop(f);
            let _ = std::fs::remove_file(&tmp_owned);
            return Err(e);
        }
        Ok(())
        // `payload` drops here (and on every early return above), scrubbing the
        // copied bytes.
    })
    .await
    .map_err(|e| generic(format!("stage-write task panicked: {e}")))?
    .map_err(|e| generic(format!("failed to stage {}: {e}", tmp.display())))?;
    Ok(tmp)
}

/// Publish a staged temp onto `final_path` with NO-CLOBBER semantics: hard-link
/// (fails if `final_path` exists — never follows/truncates a leaf), then unlink
/// the temp and `fsync` the parent dir. There is NO forced-replace path: a
/// remove-then-link is not crash-atomic (a crash between the two loses the old
/// artifact), so `--force` is refused upstream (`refuse_force`). On a hard-link
/// failure the temp is cleaned up SYNCHRONOUSLY, and a failure to remove the
/// temp after a SUCCESSFUL publish is surfaced LOUDLY (a lingering `*.stage.*`
/// may be an extra name for a secret payload) — never silently ignored (Kyra
/// OA2-F).
pub(crate) async fn publish_staged(tmp: &Path, final_path: &Path) -> Result<(), CliError> {
    let tmp_owned = tmp.to_path_buf();
    let final_owned = final_path.to_path_buf();
    let link = tokio::task::spawn_blocking(move || std::fs::hard_link(&tmp_owned, &final_owned))
        .await
        .map_err(|e| generic(format!("publish task panicked: {e}")))?;
    if let Err(e) = link {
        remove_file_or_warn(tmp, "staging temp").await;
        return Err(if e.kind() == std::io::ErrorKind::AlreadyExists {
            invalid_args(format!(
                "file already exists at {}; publication is no-clobber — write to a fresh path \
                 or remove the old artifact explicitly",
                final_path.display()
            ))
        } else {
            generic(format!("failed to publish {}: {e}", final_path.display()))
        });
    }
    // The final path is now an independent name for the inode; drop the temp.
    // A removal failure here is surfaced loudly (never ignored) — a lingering
    // secret stage temp is an extra owner-only name for that secret.
    remove_file_or_warn(tmp, "staging temp").await;
    sync_parent_dir(final_path).await;
    Ok(())
}

/// Remove a transient artifact, warning LOUDLY with the exact path if removal
/// fails (best-effort by nature — the publish already succeeded or is being
/// rolled back — but never silent). A lingering `*.stage.*` for a secret payload
/// is an extra owner-only name for that secret (Kyra OA2-F).
async fn remove_file_or_warn(path: &Path, what: &str) {
    match tokio::fs::remove_file(path).await {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => eprintln!(
            "warning: failed to remove {what} {}: {e}; remove it manually.",
            path.display()
        ),
    }
}

/// On Windows the CLI has no clean 0600 analog from `std::fs`, so a secret file
/// inherits its parent directory's NTFS DACL. Surface the SAME loud warning the
/// org-key read path uses so a permissive ACL is at least observable in operator
/// logs; `--accept-windows-dacl` suppresses it. NOT `--insecure-permissions`:
/// §16 split the two precisely because one relaxes a check on an INPUT the
/// operator already controls, while this silences the only signal that a
/// freshly written OUTPUT secret may be readable by others — and this doc
/// still named the flag that split was designed to steer them away from.
/// No-op on Unix, where the file was already created mode 0600. No new
/// ACL engine — the custom `--audience-out` parent is operator-asserted trusted
/// (Kyra OA2-F).
#[cfg(not(unix))]
pub(crate) fn warn_secret_permissions(path: &Path, accepted: bool) {
    if !accepted {
        eprintln!(
            "warning: the 0600 audience-secret mode is not enforced on Windows; {} inherits its \
             parent directory's NTFS DACL. Ensure the parent is owner-only (or pass \
             --accept-windows-dacl to silence).",
            path.display()
        );
    }
}

#[cfg(unix)]
pub(crate) fn warn_secret_permissions(_path: &Path, _accepted: bool) {}

/// `fsync` the parent directory so a link/rename is durable (Unix; best-effort
/// no-op where the platform doesn't support directory fsync).
async fn sync_parent_dir(path: &Path) {
    #[cfg(unix)]
    {
        let parent = path.parent().unwrap_or_else(|| Path::new("."));
        let parent = if parent.as_os_str().is_empty() {
            Path::new(".")
        } else {
            parent
        };
        if let Ok(dir) = std::fs::File::open(parent) {
            let _ = dir.sync_all();
        }
    }
    #[cfg(not(unix))]
    {
        let _ = path;
    }
}

/// Pre-check for a nicer error than the race-free `create_new`/`hard_link`
/// enforcement in [`stage_beside`] / [`publish_staged`] produces. This is UX,
/// NOT the safety boundary — the publish path fails closed on its own.
pub(crate) async fn refuse_existing(path: &Path, force: bool) -> Result<(), CliError> {
    if force {
        return Ok(());
    }
    match tokio::fs::try_exists(path).await {
        Ok(true) => Err(invalid_args(format!(
            "file already exists at {}; pass --force to overwrite",
            path.display()
        ))),
        Ok(false) => Ok(()),
        // Deliberately NO `--force` advice here. `--force` does not "override"
        // a stat failure — it skips the existence check entirely and publishes
        // over whatever is at the path. Steering the operator toward it on the
        // one path where we cannot see what we are about to replace is exactly
        // backwards (§17).
        Err(e) => Err(generic(format!("failed to stat {}: {e}", path.display()))),
    }
}

/// Publish a non-secret JSON artifact (a membership certificate, a revocation
/// bundle) at `final_path`.
///
/// Both branches stage beside the destination first, so the destination is
/// never truncated in place and a leaf symlink is never followed or written
/// through. They differ only in replace policy:
///
/// - **without `--force`**: hard-link, which fails closed if anything already
///   exists at `final_path`;
/// - **with `--force`**: `rename`, which replaces the destination ATOMICALLY.
///   Unlike the remove-then-link that makes a forced replace unsafe for the
///   grant/secret pair, a rename cannot lose the old artifact on a crash — the
///   destination always names either the old inode or the new one, never
///   nothing.
///
/// Certificates and revocation bundles are renewable by design (≈annual cert
/// renewal, floor bumps), so `--force` stays available here rather than being
/// refused outright as it is for grants ([`refuse_force`]). What it must never
/// do is what `tokio::fs::write` did before this: truncate an arbitrary
/// `--out` in place, following a symlink, with no alias check against
/// `--org-key` (§2).
async fn publish_json_artifact(
    final_path: &Path,
    json: &[u8],
    force: bool,
) -> Result<(), CliError> {
    // A certificate / revocation bundle / grant envelope is not seed-bearing,
    // so on the forced path it may replace nothing seed-bearing.
    publish_beside(final_path, json, false, force, SeedArtifact::None).await
}

/// The ONE stage-then-publish pipeline for a verb that writes a whole file at
/// `final_path`, carrying the verb's overwrite policy all the way to the
/// publish instead of leaving it in a pre-check.
///
/// - The payload is staged in an exclusively created (`create_new`), uniquely
///   named sibling ([`stage_beside`]), so no pre-existing file or symlink at a
///   predictable staging name is ever truncated or followed, and two concurrent
///   invocations never share a staging file.
/// - `replace == false`: no-clobber hard-link ([`publish_staged`]). This is the
///   real "does not exist" boundary — a file that appears after any
///   `try_exists` pre-check still makes the publish fail closed.
/// - `replace == true`: refuse to replace a DIFFERENT kind of seed than
///   `publishing` ([`refuse_replacing_foreign_seed`] — content-based, so it
///   catches a case variant, symlink, hard link or `..` spelling of a seed
///   file), then atomically `rename` ([`publish_staged_replace`]), which
///   replaces a leaf symlink rather than writing through it.
///
/// `secret` selects the staged file's Unix creation mode (0600 vs 0644).
pub(crate) async fn publish_beside(
    final_path: &Path,
    bytes: &[u8],
    secret: bool,
    replace: bool,
    publishing: SeedArtifact,
) -> Result<(), CliError> {
    if replace {
        // Only the replacing path needs this: without it the no-clobber
        // hard-link already refuses anything that exists at the destination,
        // whatever it contains.
        refuse_replacing_foreign_seed(final_path, publishing).await?;
    }
    let tmp = stage_beside(final_path, bytes, secret).await?;
    if replace {
        publish_staged_replace(&tmp, final_path).await
    } else {
        publish_staged(&tmp, final_path).await
    }
}

/// What seed-bearing artifact, if any, currently lives at `path`.
///
/// [`refuse_aliased_paths`] catches the common spelling, but it is a lexical,
/// case-sensitive comparison that resolves neither `..` nor symlinks — so on a
/// case-insensitive filesystem `--out ORG.TOML` against `--org-key org.toml`
/// slips past it. Rather than reach for a platform file-identity API
/// (`st_dev`/`st_ino` vs `GetFileInformationByHandle`), classify on what
/// actually matters: the CONTENT at the destination. One check covers case
/// variants, symlinks, hard links, and `..` traversal alike.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum SeedArtifact {
    /// Absent, binary, or not seed-bearing. (A destination that cannot be
    /// read or is not a regular file is not classified at all — see
    /// [`classify_seed_artifact`].)
    None,
    /// An org ROOT key file (`seed_hex` + `org_id_hex`). Signs every membership
    /// certificate and every revocation floor; unrecoverable if destroyed.
    OrgKey,
    /// An operator identity file (`seed_hex`, no `org_id_hex`).
    Identity,
    /// A subnet authority key file (`seed_hex` + the explicit
    /// `kind = "subnet-authority-key"` marker, SSDK S3). Signs subnet
    /// grants, issuer grants, floors, and control facts; unrecoverable
    /// if destroyed.
    SubnetKey,
}

impl SeedArtifact {
    fn describe(self) -> &'static str {
        match self {
            SeedArtifact::None => "no seed material",
            SeedArtifact::OrgKey => "org root key material",
            SeedArtifact::Identity => "operator identity key material",
            SeedArtifact::SubnetKey => "subnet authority key material",
        }
    }
}

/// Classify the artifact at `path` by content.
///
/// `Err` carries why the destination could NOT be classified, and the caller
/// must then refuse to replace it: an existing file this process cannot read
/// (or cannot even stat) may well be a seed, so treating it as "no seed
/// material" let a forced publish's `rename` replace it unseen. A destination
/// that exists but is not a regular file (directory, FIFO, socket, device) is
/// refused the same way, before any read — reading a FIFO blocks forever.
/// Symlinks are followed: the content they name is what a reader would load.
pub(crate) async fn classify_seed_artifact(path: &Path) -> Result<SeedArtifact, String> {
    match tokio::fs::metadata(path).await {
        Ok(meta) if meta.is_file() => {}
        Ok(_) => return Err("it is not a regular file".into()),
        // Absent (or a dangling symlink): nothing to lose.
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(SeedArtifact::None),
        Err(e) => return Err(format!("it cannot be inspected ({e})")),
    }
    let bytes = tokio::fs::read(path)
        .await
        .map_err(|e| format!("it cannot be read ({e}), so it cannot be shown not to be a key"))?;
    let mut text = match String::from_utf8(bytes) {
        Ok(text) => text,
        // Binary: seed files are TOML text, so this is not key material.
        Err(e) => {
            zeroize_slice(&mut e.into_bytes());
            return Ok(SeedArtifact::None);
        }
    };
    // The text may BE the seed; scrub it before returning on EVERY branch.
    // NEVER interpolate the parse error — its `Display` embeds the offending
    // source line, which for these files is `seed_hex` (same reasoning as
    // `load_org_key_from_text`).
    let parsed = toml::from_str::<toml::Value>(&text).ok();
    let has_seed = parsed
        .as_ref()
        .and_then(|v| v.get("seed_hex"))
        .is_some_and(|v| v.is_str());
    let has_org_id = parsed
        .as_ref()
        .and_then(|v| v.get("org_id_hex"))
        .is_some_and(|v| v.is_str());
    // The subnet key marks its kind EXPLICITLY rather than being inferred
    // from field shape, so it can never be confused with an operator
    // identity (both carry a bare seed).
    let is_subnet_key = parsed
        .as_ref()
        .and_then(|v| v.get("kind"))
        .and_then(|v| v.as_str())
        .is_some_and(|k| k == "subnet-authority-key");
    zeroize_string(&mut text);
    Ok(match (has_seed, has_org_id, is_subnet_key) {
        (true, true, _) => SeedArtifact::OrgKey,
        (true, false, true) => SeedArtifact::SubnetKey,
        (true, false, false) => SeedArtifact::Identity,
        _ => SeedArtifact::None,
    })
}

/// The publish-time rule for every verb that can replace a file:
///
/// > `--force` may replace an artifact of its OWN kind. It must never replace
/// > a DIFFERENT kind of secret.
///
/// `publishing` is what the calling verb is about to write —
/// [`SeedArtifact::None`] for the non-secret JSON artifacts (certificates,
/// revocation bundles, grant envelopes), which may replace nothing seed-bearing
/// at all.
///
/// This generalizes the original §2 fix, which guarded only `issue-cert` /
/// `issue-floors` and keyed on "is there ANY `seed_hex` here". That left the
/// two verbs which themselves WRITE seed files — `net-mesh org keygen` and
/// `net-mesh identity generate` — unguarded on their `--force` path, so
/// `net-mesh identity generate --out "$KEY" --force` with `$KEY` drifted onto the
/// org key path replaced the org root with an operator identity and exited 0.
/// Keying on the KIND rather than on mere presence closes that without
/// refusing the legitimate same-kind replace each verb's `--force` exists for.
///
/// It fails closed: a destination that cannot be read, or is not a regular
/// file, is refused rather than assumed seed-free.
///
/// **Scope.** This is a check made just before the publishing `rename`, not
/// part of it: no portable primitive replaces a path only if it still names
/// the inode that was inspected. It therefore catches the operator mistakes it
/// exists for (an `--out` that names a key file, however spelled), but not a
/// DIFFERENT process writing a seed to the same path in the instant between
/// this check and the rename.
pub(crate) async fn refuse_replacing_foreign_seed(
    path: &Path,
    publishing: SeedArtifact,
) -> Result<(), CliError> {
    let found = classify_seed_artifact(path).await.map_err(|why| {
        invalid_args(format!(
            "refusing to overwrite {}: {why}. A forced publish replaces only a file it can \
             confirm is not a different kind of key; remove or fix the destination first.",
            path.display(),
        ))
    })?;
    if found == SeedArtifact::None || found == publishing {
        return Ok(());
    }
    Err(invalid_args(format!(
        "refusing to overwrite {}: it contains {}. --out must not name that file, however the \
         path is spelled (case variant, symlink, hard link, or relative path). If you really \
         mean to discard it, remove it explicitly first.",
        path.display(),
        found.describe(),
    )))
}

/// Atomic REPLACE publish for renewable artifacts: `rename` the staged temp
/// onto `final_path`. Crash-atomic (the destination names the old or the new
/// inode, never nothing) and it replaces a leaf symlink rather than writing
/// through it. The rename consumes the temp, so there is no post-publish
/// cleanup to leak.
pub(crate) async fn publish_staged_replace(tmp: &Path, final_path: &Path) -> Result<(), CliError> {
    let tmp_owned = tmp.to_path_buf();
    let final_owned = final_path.to_path_buf();
    let renamed = tokio::task::spawn_blocking(move || std::fs::rename(&tmp_owned, &final_owned))
        .await
        .map_err(|e| generic(format!("publish task panicked: {e}")))?;
    if let Err(e) = renamed {
        remove_file_or_warn(tmp, "staging temp").await;
        return Err(generic(format!(
            "failed to publish {}: {e}",
            final_path.display()
        )));
    }
    sync_parent_dir(final_path).await;
    Ok(())
}

// `write_json_envelope` (a `tokio::fs::write` wrapper) was deliberately
// REMOVED rather than left unused. It truncated its target in place and wrote
// THROUGH a leaf symlink, and it was the mechanism by which
// `issue-cert --force` / `issue-floors --force` could destroy the org root key
// (§2). Every artifact publish now goes through `stage_beside` +
// `publish_staged` (no-clobber) or `publish_staged_replace` (atomic replace),
// both of which stage beside the destination first. Do not reintroduce a
// direct-write helper here.

/// The default org key path, or `None` when the platform config directory
/// cannot be resolved (§19).
///
/// Deliberately NOT falling back to `PathBuf::from(".")`. This file holds the
/// ORG ROOT SEED — the key that signs every membership certificate and every
/// revocation floor, and the single most sensitive artifact this CLI writes. A
/// CWD fallback silently writes it wherever the operator happened to be
/// standing: a git checkout, an archived CI workspace, a shared build
/// directory. On Windows it then inherits that directory's DACL and
/// `enforce_strict_permissions` is a no-op, so a world-readable CWD yields a
/// world-readable org root with no warning.
///
/// `node.rs::default_authority_dir` refused this fallback for
/// `owner-audience.key`; the org root is strictly more sensitive and kept it.
fn default_org_key_path(org_id_hex: &str) -> Option<PathBuf> {
    let short = &org_id_hex[..org_id_hex.len().min(16)];
    Some(default_org_key_dir()?.join(format!("org-{short}.toml")))
}

fn default_org_key_dir() -> Option<PathBuf> {
    Some(dirs::config_dir()?.join("net-mesh").join("orgs"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dir_names(dir: &Path) -> Vec<std::ffi::OsString> {
        let mut names: Vec<_> = std::fs::read_dir(dir)
            .expect("readdir")
            .map(|e| e.expect("entry").file_name())
            .collect();
        names.sort();
        names
    }

    /// CLI-03 follow-up: two `org audience-keygen` runs to one absent `--out`
    /// both pass the `exists()` pre-check; the loser's publish must fail
    /// closed and leave the winner's audience — possibly already handed to
    /// members — byte-identical, with no staging residue.
    ///
    /// Red-witness: the old publish (`write_identity_atomically`, an
    /// unconditional `rename`) replaced the winner's audience and returned Ok.
    #[tokio::test]
    async fn audience_publish_never_replaces_an_audience_that_appeared() {
        let dir = tempfile::tempdir().expect("tempdir");
        let out = dir.path().join("org.audience");
        std::fs::write(&out, b"winner-audience").expect("winner publishes");

        let err = publish_org_audience(&out, b"loser-audience")
            .await
            .expect_err("a second audience must never replace the first");
        assert!(
            format!("{err}").contains("already exists"),
            "the refusal must say why; got: {err}"
        );
        assert_eq!(
            std::fs::read(&out).expect("read"),
            b"winner-audience",
            "the first audience was replaced"
        );
        assert_eq!(
            dir_names(dir.path()),
            vec![std::ffi::OsString::from("org.audience")]
        );
    }

    /// CLI-03 follow-up: a file at the old fixed staging name
    /// `<out>.tmp-netmesh-audience` neither wedges the verb nor is touched.
    #[tokio::test]
    async fn audience_publish_ignores_the_old_fixed_staging_name() {
        let dir = tempfile::tempdir().expect("tempdir");
        let out = dir.path().join("org.audience");
        let squatter = out.with_extension("tmp-netmesh-audience");
        std::fs::write(&squatter, b"squatter").expect("plant");

        publish_org_audience(&out, b"audience")
            .await
            .expect("the audience publishes beside an unrelated file");
        assert_eq!(std::fs::read(&out).expect("read"), b"audience");
        assert_eq!(std::fs::read(&squatter).expect("read"), b"squatter");
        assert_eq!(
            dir_names(dir.path()).len(),
            2,
            "staging residue left behind"
        );
    }

    /// A destination name near the 255-byte component limit has no room for
    /// the staging suffix; the stage falls back to a short name in the same
    /// directory instead of making the `--out` unusable.
    #[test]
    fn staging_sibling_stays_within_the_name_limit() {
        let dir = Path::new("some").join("dir");
        let short = staging_sibling(&dir.join("grant.json"), ".", "stage");
        let short_name = short.file_name().unwrap().to_str().unwrap();
        assert!(short_name.starts_with(".grant.json.stage."), "{short_name}");
        assert_eq!(short.parent(), Some(dir.as_path()));

        let long = staging_sibling(&dir.join("g".repeat(250)), ".", "stage");
        let long_name = long.file_name().unwrap().to_str().unwrap();
        assert!(long_name.len() <= MAX_NAME_COMPONENT, "{}", long_name.len());
        assert!(long_name.starts_with(".netmesh-stage."), "{long_name}");
        assert_eq!(long.parent(), Some(dir.as_path()));
    }

    /// Red-witness: with the nonce appended to a 250-byte name, the staging
    /// file could not be created (ENAMETOOLONG / ERROR_FILENAME_EXCED_RANGE),
    /// so both publish modes failed for a valid `--out`.
    #[tokio::test]
    async fn a_long_out_name_publishes_in_both_modes() {
        let dir = tempfile::tempdir().expect("tempdir");
        let out = dir.path().join("n".repeat(250));
        publish_beside(&out, b"first", false, false, SeedArtifact::None)
            .await
            .expect("no-clobber publish of a long name");
        publish_beside(&out, b"second", false, true, SeedArtifact::None)
            .await
            .expect("forced publish of a long name");
        assert_eq!(std::fs::read(&out).expect("read"), b"second");
        assert_eq!(
            dir_names(dir.path()).len(),
            1,
            "staging residue left behind"
        );
    }

    /// A forced publish replaces only what it could classify. A destination
    /// that is not a regular file is refused before it is read.
    #[tokio::test]
    async fn a_forced_publish_refuses_a_destination_that_is_not_a_regular_file() {
        let dir = tempfile::tempdir().expect("tempdir");
        let out = dir.path().join("out");
        std::fs::create_dir(&out).expect("dir at --out");
        let err = publish_beside(&out, b"x", false, true, SeedArtifact::None)
            .await
            .expect_err("a directory is not replaced");
        assert!(format!("{err}").contains("not a regular file"), "{err}");
        assert!(out.is_dir());
        assert_eq!(dir_names(dir.path()), vec![std::ffi::OsString::from("out")]);
    }

    /// A FIFO at `--out` used to hang the forced publish: the seed guard read
    /// it. It is now refused from its metadata, without opening it.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_forced_publish_refuses_a_fifo_without_blocking() {
        let dir = tempfile::tempdir().expect("tempdir");
        let out = dir.path().join("fifo");
        let made = std::process::Command::new("mkfifo")
            .arg(&out)
            .status()
            .expect("run mkfifo");
        assert!(made.success(), "mkfifo failed");
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            publish_beside(&out, b"x", false, true, SeedArtifact::None),
        )
        .await
        .expect("the forced publish blocked on the FIFO");
        let err = result.expect_err("a FIFO is not replaced");
        assert!(format!("{err}").contains("not a regular file"), "{err}");
    }

    /// An existing file the CLI cannot read may be a key: it used to be
    /// classified "no seed material" and replaced by the forced rename. It is
    /// now refused, and left in place.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_forced_publish_refuses_an_unreadable_destination() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().expect("tempdir");
        let out = dir.path().join("key.toml");
        std::fs::write(&out, b"seed_hex = \"00\"\n").expect("plant");
        std::fs::set_permissions(&out, std::fs::Permissions::from_mode(0o000)).expect("chmod");
        if std::fs::read(&out).is_ok() {
            // Running as root: permission bits do not stop the read, so
            // there is no unreadable file to test with.
            return;
        }
        let err = publish_beside(&out, b"x", false, true, SeedArtifact::None)
            .await
            .expect_err("an unreadable destination is not replaced");
        assert!(format!("{err}").contains("cannot be read"), "{err}");
        std::fs::set_permissions(&out, std::fs::Permissions::from_mode(0o600)).expect("chmod");
        assert_eq!(std::fs::read(&out).expect("read"), b"seed_hex = \"00\"\n");
    }
}
