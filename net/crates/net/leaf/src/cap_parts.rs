//! Capability announcements as signed entry **parts**, on the leaf
//! (slice 7 of `docs/internal/plans/CAPABILITY_ANNOUNCEMENT_FRAGMENTATION_DESIGN.md`).
//!
//! The leaf is no longer a second, hand-written implementation of the
//! announcement format for parts: the codec, the receiver and the
//! emitter are `net-mesh-wire`'s ([`net_wire::cap_part`]), shared with
//! the native node. What lives here is what only the leaf needs:
//!
//! - **its local budgets** (rule 7, decision 9), compile-time constants
//!   selected by the `embedded` feature: [`PART_PROFILE`],
//!   [`MAX_PARTIAL_ENTRIES_PER_PEER`], [`LEAF_MAX_ENTRY_BYTES`],
//!   [`MULTIPART_WINDOW_MS`], plus the store caps the plan asks for
//!   (§10): [`MAX_ENTRIES_PER_ORIGIN`] and [`MAX_ORIGINS`];
//! - **per-part verification** ([`verify_part`]): the domain-separated
//!   Ed25519 signature over the part's own bytes, and the origin's node
//!   id derived from the `entity_id` it was signed under — simpler than
//!   the whole-document transcript `announce::verify_announcement`
//!   rebuilds;
//! - **the leaf's own entries** ([`entries_for_tags`]): the same
//!   placement rule the core applies (`capability_entry`'s `classify`),
//!   so a native receiver never refuses an entry the leaf builds;
//! - **the per-entry store** ([`PartsStore`]): the wire receiver under
//!   the leaf's profile, a per-origin view of what its entries say (the
//!   `node` entry's Noise key and RTC fields, the union of tags, tool
//!   ids, metadata, completeness), and a small repair client that asks
//!   the delivering peer for missing parts (rule 6).
//!
//! The leaf never forwards a part (§10, unchanged): it has no relay
//! cache, and answers `Want`s only for its own parts (the node holds
//! the [`net_wire::cap_part::PartEmitter`]).

use std::collections::{BTreeMap, BTreeSet};

use net_wire::cap_part::{
    revision_wants, CapPartReceiver, EmitEntry, Entry, EntryKind, MissingRevision, Now, Part,
    PartRange, PartVerdict, ReceiverEvent, ReceiverProfile, StreamId, Want, MAX_ENTRY_ID_LEN,
};
use serde_json::{Map, Value};

use crate::announce::{VerifiedAnnouncement, DEFAULT_TTL_SECS};
use crate::error::{LeafError, Result};
use crate::identity::{hex_lower, node_id_for_entity, verify_entity_signature};

pub use net_wire::cap_part::{SUBPROTOCOL_CAPABILITY_PART, SUBPROTOCOL_CAPABILITY_REPAIR};

// =============================================================================
// Budgets (rule 7, decision 9) — compile-time, per profile
// =============================================================================

/// The receiver profile this build runs: [`ReceiverProfile::BROWSER`]
/// (8 partial entries per peer, 256 KiB entries, a 5 s window), or
/// [`ReceiverProfile::EMBEDDED`] under the `embedded` feature (4, 16 KiB,
/// 3 s).
#[cfg(not(feature = "embedded"))]
pub const PART_PROFILE: ReceiverProfile = ReceiverProfile::BROWSER;

/// The receiver profile this build runs: [`ReceiverProfile::BROWSER`]
/// (8 partial entries per peer, 256 KiB entries, a 5 s window), or
/// [`ReceiverProfile::EMBEDDED`] under the `embedded` feature (4, 16 KiB,
/// 3 s).
#[cfg(feature = "embedded")]
pub const PART_PROFILE: ReceiverProfile = ReceiverProfile::EMBEDDED;

/// Multi-part entries one peer may have in flight here; past it the
/// peer's oldest is dropped (rule 7).
pub const MAX_PARTIAL_ENTRIES_PER_PEER: usize = PART_PROFILE.max_partials_per_peer;

/// The largest entry this leaf buffers. An entry whose declared size is
/// over it is skipped silently (rule 7).
pub const LEAF_MAX_ENTRY_BYTES: usize = PART_PROFILE.max_entry_bytes;

/// How long a multi-part entry may stay incomplete (rule 10).
pub const MULTIPART_WINDOW_MS: u64 = PART_PROFILE.multipart_window_ms;

/// Entries one origin may hold here (§10's per-origin entry cap); a new
/// entry past it is skipped silently. The profile also caps the bytes
/// of one origin's bodies ([`ReceiverProfile::max_stream_bytes`]).
pub const MAX_ENTRIES_PER_ORIGIN: usize = PART_PROFILE.max_entries_per_stream;

/// Origins the announcement store holds, legacy and parts together
/// (§10's origin cap). A new origin past it is refused until an
/// expired one makes room.
#[cfg(not(feature = "embedded"))]
pub const MAX_ORIGINS: usize = 1_024;

/// Origins the announcement store holds, legacy and parts together
/// (§10's origin cap). A new origin past it is refused until an
/// expired one makes room.
#[cfg(feature = "embedded")]
pub const MAX_ORIGINS: usize = 4;

/// Part signatures verified per second per session peer, before any
/// is dropped unverified (decision 12's budget, scaled to the device:
/// the native 2,000/s in a browser, 64/s on an ESP32, where one
/// Ed25519 verification costs milliseconds).
#[cfg(not(feature = "embedded"))]
pub const PART_VERIFY_BUDGET_PER_SEC: u64 = 2_000;

/// Part signatures verified per second per session peer, before any
/// is dropped unverified (decision 12's budget, scaled to the device:
/// the native 2,000/s in a browser, 64/s on an ESP32, where one
/// Ed25519 verification costs milliseconds).
#[cfg(feature = "embedded")]
pub const PART_VERIFY_BUDGET_PER_SEC: u64 = 64;

/// Own parts served per second per asking peer (§7's bound; the native
/// default). A `NotHeld` costs one token too.
pub const REPAIR_SERVE_BUDGET_PER_SEC: u64 = 256;

/// How long a stream must be quiet, at least, before the repair client
/// asks for what it is missing (§7). A revision missing more than its
/// pace would deliver in that time waits longer, up to
/// [`MULTIPART_WINDOW_MS`] ([`MissingRevision::overdue`]).
pub const REPAIR_QUIET_MS: u64 = 500;

/// The most `Want`s one stream sends per repair round. A round asks
/// for at most this many × 64 parts; the rest are asked for next round.
pub const MAX_WANTS_PER_ROUND: usize = 4;

/// The record size a native receiver buffers at most
/// (`ReceiverProfile::NATIVE`): a leaf entry over it would be skipped
/// by every native peer, so the leaf refuses to announce it.
pub const NATIVE_MAX_ENTRY_BYTES: usize = ReceiverProfile::NATIVE.max_entry_bytes;

/// The bodies one origin may carry at a native receiver (the core's
/// `EntryStoreLimits::DEFAULT`).
pub const NATIVE_MAX_ORIGIN_BYTES: usize = 8 * 1024 * 1024;

// =============================================================================
// A token bucket (verification and serving budgets)
// =============================================================================

/// A per-second token bucket with a one-second burst, in integer
/// milli-tokens so it needs no floating point on a device.
#[derive(Debug, Clone, Copy)]
pub struct TokenBucket {
    rate: u64,
    milli: u64,
    last_ms: u64,
}

impl TokenBucket {
    /// A full bucket of `rate` tokens per second at `now_ms`.
    pub fn new(rate: u64, now_ms: u64) -> Self {
        Self {
            rate,
            milli: rate.saturating_mul(1_000),
            last_ms: now_ms,
        }
    }

    /// Take one token at `now_ms`; `false` when the bucket is empty.
    pub fn take(&mut self, now_ms: u64) -> bool {
        let elapsed = now_ms.saturating_sub(self.last_ms);
        self.last_ms = self.last_ms.max(now_ms);
        let cap = self.rate.saturating_mul(1_000);
        self.milli = self
            .milli
            .saturating_add(elapsed.saturating_mul(self.rate))
            .min(cap);
        if self.milli < 1_000 {
            return false;
        }
        self.milli -= 1_000;
        true
    }

    /// Whole tokens the bucket holds at `now_ms`, without taking any.
    pub fn available(&self, now_ms: u64) -> u64 {
        let elapsed = now_ms.saturating_sub(self.last_ms);
        let cap = self.rate.saturating_mul(1_000);
        self.milli
            .saturating_add(elapsed.saturating_mul(self.rate))
            .min(cap)
            / 1_000
    }
}

// =============================================================================
// Verification
// =============================================================================

/// Decode and verify one part: its domain-separated Ed25519 signature
/// under the `entity_id` it names (§3), and the origin's node id
/// derived from that key. Nothing is trusted from a part that fails.
pub fn verify_part(bytes: &[u8]) -> Result<(u64, Part<'_>)> {
    let part = Part::decode(bytes).map_err(|e| LeafError::Wire(e.to_string()))?;
    let origin = verify_decoded(&part)?;
    Ok((origin, part))
}

/// [`verify_part`] for a part already decoded: its signature, and the
/// origin's node id.
pub fn verify_decoded(part: &Part<'_>) -> Result<u64> {
    let entity = part.header.entity_id;
    verify_entity_signature(&entity, &part.signing_message(), &part.signature())
        .map_err(|_| LeafError::Wire("capability part signature did not verify".into()))?;
    Ok(node_id_for_entity(&entity))
}

// =============================================================================
// Where a tag lives (the core's `capability_entry::classify`)
// =============================================================================

/// The namespace of untyped tags (no `:` or `.`), and the id of the
/// `tags` entry that carries them. The core's `USER_NAMESPACE`.
pub const USER_NAMESPACE: &str = "user";

/// Tag namespaces that belong to the `node` entry. The core's
/// `NODE_NAMESPACES`; part of the entry format — a native receiver
/// refuses a `node` entry with a tag outside it, and a `tags` entry with
/// one inside it.
pub const NODE_NAMESPACES: &[&str] = &[
    "hardware",
    "software",
    "scope",
    "nat",
    "transport",
    "subnet",
    "group",
    "net",
    "subprotocol",
];

/// Whole tags with no namespace that belong to the `node` entry. The
/// core's `NODE_TAGS`.
pub const NODE_TAGS: &[&str] = &["relay-capable", "rtc-anchor", "leaf"];

/// The longest tag a native receiver accepts (`MAX_CAPABILITY_TAG_LEN`).
pub const MAX_TAG_LEN: usize = 256;

/// The longest service name: its `nrpc:<name>` tag must fit
/// [`MAX_TAG_LEN`]. The core's `MAX_SERVICE_ID_LEN`.
pub const MAX_SERVICE_ID_LEN: usize = MAX_TAG_LEN - "nrpc:".len();

/// The entry a tag belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TagHome<'a> {
    /// The `node` entry.
    Node,
    /// The `service` entry of this name (`nrpc:<name>`).
    Service(&'a str),
    /// The `tags` entry of this namespace.
    Tags(&'a str),
}

fn namespace(tag: &str) -> &str {
    match tag.find([':', '.']) {
        Some(0) | None => USER_NAMESPACE,
        Some(end) => &tag[..end],
    }
}

/// Where `tag` lives in the entry model — exactly the core's rule
/// (`capability_entry::classify`). Positional `software.tool.*` /
/// `software.model.*` tags ride `tags`/`software` verbatim (the leaf
/// builds no `tool` or `model` entries), and `ai-tool:<id>` rides
/// `tags`/`ai-tool` (no tool entry to carry it as a flag).
pub fn tag_home(tag: &str) -> TagHome<'_> {
    if tag.starts_with("software.tool.") || tag.starts_with("software.model.") {
        return TagHome::Tags("software");
    }
    if let Some(name) = tag.strip_prefix("nrpc:") {
        if !name.is_empty() && name.len() <= MAX_SERVICE_ID_LEN {
            return TagHome::Service(name);
        }
        return TagHome::Tags("nrpc");
    }
    if NODE_TAGS.contains(&tag) {
        return TagHome::Node;
    }
    let ns = namespace(tag);
    if NODE_NAMESPACES.contains(&ns) {
        TagHome::Node
    } else {
        TagHome::Tags(ns)
    }
}

/// The canonical form of a JSON value — compact, every object's keys
/// sorted — byte for byte the core's `capability_entry::canonical_json`
/// (the emitter compares bodies byte-wise, and a native emitter would
/// produce these bytes for the same entry).
pub fn canonical_json(value: &Value) -> String {
    let mut out = String::new();
    write_canonical(value, &mut out);
    out
}

fn write_canonical(value: &Value, out: &mut String) {
    match value {
        Value::Object(map) => {
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort();
            out.push('{');
            for (i, key) in keys.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                out.push_str(&Value::String((*key).clone()).to_string());
                out.push(':');
                write_canonical(&map[key.as_str()], out);
            }
            out.push('}');
        }
        Value::Array(items) => {
            out.push('[');
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                write_canonical(item, out);
            }
            out.push(']');
        }
        scalar => out.push_str(&scalar.to_string()),
    }
}

fn tags_value(tags: &[&str]) -> Value {
    Value::Array(
        tags.iter()
            .map(|t| Value::String((*t).to_owned()))
            .collect(),
    )
}

/// This leaf's entries for `tags` (already sorted and de-duplicated,
/// the role tags included) and its Noise static key: the `node` entry
/// first — its own tags and `noise_pubkey` — then a `service` entry per
/// `nrpc:<name>` and a `tags` entry per other namespace, in
/// `(kind, id)` order. Empty tags are skipped: a native receiver cannot
/// parse one.
pub fn entries_for_tags(tags: &[String], noise_pubkey: Option<[u8; 32]>) -> Vec<EmitEntry> {
    let mut node: Vec<&str> = Vec::new();
    let mut services: BTreeSet<&str> = BTreeSet::new();
    let mut by_namespace: BTreeMap<&str, BTreeSet<&str>> = BTreeMap::new();
    for tag in tags.iter().map(String::as_str).filter(|t| !t.is_empty()) {
        match tag_home(tag) {
            TagHome::Node => node.push(tag),
            TagHome::Service(name) => {
                services.insert(name);
            }
            TagHome::Tags(ns) => {
                by_namespace.entry(ns).or_default().insert(tag);
            }
        }
    }
    node.sort_unstable();
    node.dedup();

    let mut node_body = Map::new();
    node_body.insert("tags".into(), tags_value(&node));
    if let Some(key) = noise_pubkey {
        node_body.insert(
            "noise_pubkey".into(),
            Value::Array(key.iter().map(|b| Value::from(*b)).collect()),
        );
    }
    let mut out = vec![EmitEntry {
        kind: EntryKind::NODE,
        id: String::new(),
        body: canonical_json(&Value::Object(node_body)).into_bytes(),
    }];
    out.extend(services.into_iter().map(|name| EmitEntry {
        kind: EntryKind::SERVICE,
        id: name.to_owned(),
        body: b"{}".to_vec(),
    }));
    out.extend(by_namespace.into_iter().map(|(ns, tags)| {
        let tags: Vec<&str> = tags.into_iter().collect();
        let mut body = Map::new();
        body.insert("tags".into(), tags_value(&tags));
        EmitEntry {
            kind: EntryKind::TAGS,
            id: ns.to_owned(),
            body: canonical_json(&Value::Object(body)).into_bytes(),
        }
    }));
    out
}

/// Refuse a set of entries no native receiver would hold whole: an id
/// over 255 bytes, a record over [`NATIVE_MAX_ENTRY_BYTES`] (skipped by
/// every native peer), or bodies over [`NATIVE_MAX_ORIGIN_BYTES`].
/// [`LeafError::AnnouncementTooLarge`] names the size and the limit.
pub fn check_announceable(entries: &[EmitEntry]) -> Result<()> {
    let mut total = 0usize;
    for entry in entries {
        if entry.id.len() > MAX_ENTRY_ID_LEN {
            return Err(LeafError::AnnouncementTooLarge {
                bytes: entry.id.len(),
                limit: MAX_ENTRY_ID_LEN,
            });
        }
        let record = net_wire::cap_part::RECORD_FIXED_SIZE + entry.id.len() + entry.body.len();
        if record > NATIVE_MAX_ENTRY_BYTES {
            return Err(LeafError::AnnouncementTooLarge {
                bytes: record,
                limit: NATIVE_MAX_ENTRY_BYTES,
            });
        }
        total += entry.body.len();
    }
    if total > NATIVE_MAX_ORIGIN_BYTES {
        return Err(LeafError::AnnouncementTooLarge {
            bytes: total,
            limit: NATIVE_MAX_ORIGIN_BYTES,
        });
    }
    Ok(())
}

// =============================================================================
// What an origin's entries say
// =============================================================================

/// The `node` entry's fields a leaf uses.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct NodeFields {
    /// The node's own tags.
    pub tags: Vec<String>,
    /// Its Noise static public key (§5 Layer 1).
    pub noise_pubkey: Option<[u8; 32]>,
    /// Its public RTC socket.
    pub rtc_addr: Option<String>,
    /// Its RTC bootstrap URL.
    pub rtc_bootstrap: Option<String>,
}

fn string_array(value: Option<&Value>) -> Option<Vec<String>> {
    value?
        .as_array()?
        .iter()
        .map(|t| t.as_str().map(str::to_owned))
        .collect()
}

/// Decode a `node` entry body: `None` when it is not the format (a tag
/// that is not a node tag included — a native receiver refuses the
/// same entry).
pub fn decode_node_body(body: &[u8]) -> Option<NodeFields> {
    let value: Value = serde_json::from_slice(body).ok()?;
    let tags = string_array(value.get("tags"))?;
    if tags.iter().any(|t| tag_home(t) != TagHome::Node) {
        return None;
    }
    let noise_pubkey = match value.get("noise_pubkey") {
        None | Some(Value::Null) => None,
        Some(Value::Array(bytes)) => {
            let raw: Option<Vec<u8>> = bytes
                .iter()
                .map(|b| b.as_u64().and_then(|v| u8::try_from(v).ok()))
                .collect();
            Some(<[u8; 32]>::try_from(raw?.as_slice()).ok()?)
        }
        Some(_) => return None,
    };
    let text = |key: &str| value.get(key).and_then(Value::as_str).map(str::to_owned);
    Some(NodeFields {
        tags,
        noise_pubkey,
        rtc_addr: text("rtc_addr"),
        rtc_bootstrap: text("rtc_bootstrap"),
    })
}

/// What one entry adds to its origin's view.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Contribution {
    Node(NodeFields),
    Tags(Vec<String>),
    Tool {
        ai_tool: bool,
    },
    Meta(String),
    /// Held but contributing nothing a leaf reads (a `model`, or a kind
    /// this build does not know).
    Opaque,
}

/// Decode `entry` into what it contributes, or `None` when its body is
/// not the format (the entry is then not taken into the view).
fn contribution(entry: &Entry) -> Option<Contribution> {
    match entry.kind {
        EntryKind::NODE => {
            if !entry.id.is_empty() {
                return None;
            }
            decode_node_body(&entry.body).map(Contribution::Node)
        }
        EntryKind::SERVICE => {
            if entry.id.is_empty() || entry.id.len() > MAX_SERVICE_ID_LEN {
                return None;
            }
            let mut tags = vec![format!("nrpc:{}", entry.id)];
            tags.extend(service_selector_tags(&entry.id, &entry.body)?);
            Some(Contribution::Tags(tags))
        }
        EntryKind::TOOL => {
            let value: Value = serde_json::from_slice(&entry.body).ok()?;
            if entry.id.is_empty()
                || value.get("tool_id").and_then(Value::as_str) != Some(&entry.id)
            {
                return None;
            }
            Some(Contribution::Tool {
                ai_tool: value.get("ai_tool").and_then(Value::as_bool) == Some(true),
            })
        }
        EntryKind::TAGS => {
            let value: Value = serde_json::from_slice(&entry.body).ok()?;
            let tags = string_array(value.get("tags"))?;
            let home = TagHome::Tags(entry.id.as_str());
            if entry.id.is_empty() || tags.iter().any(|t| tag_home(t) != home) {
                return None;
            }
            Some(Contribution::Tags(tags))
        }
        EntryKind::META => {
            let value: Value = serde_json::from_slice(&entry.body).ok()?;
            value
                .get("value")
                .and_then(Value::as_str)
                .map(|v| Contribution::Meta(v.to_owned()))
        }
        _ => Some(Contribution::Opaque),
    }
}

/// The longest contract version a service may declare. The core's
/// `MAX_SERVICE_CONTRACT_LEN`.
const MAX_SERVICE_CONTRACT_LEN: usize = 64;

/// The length of a schema fingerprint, in hex digits. The core's
/// `SERVICE_FINGERPRINT_HEX_LEN`.
const SERVICE_FINGERPRINT_HEX_LEN: usize = 32;

/// The selector tags a `service` entry's body declares: the core's
/// `nrpc-contract:<name>=<contract>` and `nrpc-schema:<name>=<fingerprint>`,
/// in that order. A service that declares neither has the body `{}`, and
/// unknown fields are ignored. `None` when the body is not the format or a
/// selector is one a native receiver refuses.
///
/// A service's schemas are not here: they ride `meta` entries, which reach
/// the view's metadata like any other.
fn service_selector_tags(name: &str, body: &[u8]) -> Option<Vec<String>> {
    let value: Value = serde_json::from_slice(body).ok()?;
    let object = value.as_object()?;
    let field = |key: &str| match object.get(key) {
        None | Some(Value::Null) => Some(None),
        Some(Value::String(s)) => Some(Some(s.as_str())),
        Some(_) => None,
    };
    let mut tags = Vec::new();
    if let Some(contract) = field("contract")? {
        let well_formed = !contract.is_empty()
            && contract.len() <= MAX_SERVICE_CONTRACT_LEN
            && contract
                .bytes()
                .all(|b| matches!(b, b'a'..=b'z' | b'0'..=b'9' | b'.' | b'_' | b'-'));
        if !well_formed {
            return None;
        }
        tags.push(format!("nrpc-contract:{name}={contract}"));
    }
    if let Some(fingerprint) = field("fingerprint")? {
        let well_formed = fingerprint.len() == SERVICE_FINGERPRINT_HEX_LEN
            && fingerprint
                .bytes()
                .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'));
        if !well_formed {
            return None;
        }
        tags.push(format!("nrpc-schema:{name}={fingerprint}"));
    }
    if tags.iter().any(|tag| tag.len() > MAX_TAG_LEN) {
        return None;
    }
    Some(tags)
}

/// One origin's view, built from its entries as they land.
#[derive(Debug, Clone)]
struct OriginView {
    entity_id: [u8; 32],
    entries: BTreeMap<(u8, String), Contribution>,
    complete: bool,
    era: u64,
    /// The `node` entry's expiry (unix seconds), refreshes included.
    node_expiry: u32,
    /// The materialized announcement, while the `node` entry is held.
    announcement: Option<VerifiedAnnouncement>,
    dirty: bool,
}

impl OriginView {
    fn new(entity_id: [u8; 32]) -> Self {
        Self {
            entity_id,
            entries: BTreeMap::new(),
            complete: false,
            era: 0,
            node_expiry: 0,
            announcement: None,
            dirty: true,
        }
    }

    fn rebuild(&mut self, origin: u64) {
        self.dirty = false;
        let Some(Contribution::Node(node)) = self.entries.get(&(EntryKind::NODE.0, String::new()))
        else {
            self.announcement = None;
            return;
        };
        let mut tags: BTreeSet<String> = node.tags.iter().cloned().collect();
        let mut tools: Vec<String> = Vec::new();
        let mut metadata: BTreeMap<String, String> = BTreeMap::new();
        for ((kind, id), contribution) in &self.entries {
            match contribution {
                Contribution::Tags(more) => tags.extend(more.iter().cloned()),
                Contribution::Tool { ai_tool } => {
                    if *ai_tool {
                        tags.insert(format!("ai-tool:{id}"));
                    }
                    tools.push(id.clone());
                }
                Contribution::Meta(value) if *kind == EntryKind::META.0 => {
                    metadata.insert(id.clone(), value.clone());
                }
                _ => {}
            }
        }
        // A parts origin's freshness is its `node` entry's signed (and
        // refresh-extended) expiry. Spelled in the legacy fields so the
        // one freshness rule (`is_fresh_at_nanos`) judges both: with
        // `ttl_secs = DEFAULT_TTL_SECS` and `timestamp_ns = expiry − ttl`,
        // the record is fresh exactly while `now < expiry`.
        let ttl = u64::from(DEFAULT_TTL_SECS);
        let stamp = u64::from(self.node_expiry).saturating_sub(ttl);
        self.announcement = Some(VerifiedAnnouncement {
            node_id: origin,
            entity_id: hex_lower(&self.entity_id),
            capabilities: tags.into_iter().collect(),
            noise_pubkey: node.noise_pubkey,
            rtc_addr: node.rtc_addr.clone(),
            rtc_bootstrap: node.rtc_bootstrap.clone(),
            version: self.era,
            timestamp_ns: stamp.saturating_mul(1_000_000_000),
            ttl_secs: DEFAULT_TTL_SECS,
            complete: self.complete,
            tools,
            metadata,
        });
    }
}

/// An entry change, for the `capability_entry` event.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EntryChangeKind {
    /// The entry landed.
    Added,
    /// It replaced an entry held under the same key.
    Changed,
    /// It left.
    Removed,
}

impl EntryChangeKind {
    /// The stable string the JSON event carries.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Added => "added",
            Self::Changed => "changed",
            Self::Removed => "removed",
        }
    }
}

/// What the store tells the node, per part or tick, in order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PartsChange {
    /// One entry of `origin` landed, changed or left (rule 4: each is
    /// usable — or gone — on its own).
    Entry {
        /// The origin.
        origin: u64,
        /// The entry's kind.
        kind: EntryKind,
        /// The entry's id.
        id: String,
        /// What happened.
        change: EntryChangeKind,
    },
    /// The origin became complete, or stopped being (§5).
    Completeness {
        /// The origin.
        origin: u64,
        /// Whether it is now complete.
        complete: bool,
        /// Its era.
        era: u64,
        /// The highest revision of that era seen.
        revision: u32,
    },
}

/// The kind's name for events: the six known kinds by name, any other
/// as its number.
pub fn kind_name(kind: EntryKind) -> String {
    kind.name()
        .map_or_else(|| kind.0.to_string(), str::to_owned)
}

// =============================================================================
// The per-entry store
// =============================================================================

#[derive(Debug, Clone, Copy)]
struct Repair {
    /// The peer that delivered this origin's latest part.
    peer: u64,
    /// When the stream last took a part or refresh (monotonic ms).
    activity_ms: u64,
    /// When this round of asking started, if it did.
    first_ask_ms: Option<u64>,
    /// When the next ask may go.
    next_ask_ms: u64,
    attempts: u32,
    /// The furthest `(revision, part)` overdue when a round of this run
    /// asked: a part past it that becomes overdue later (the tail of a
    /// revision whose flow paused) starts a fresh run of rounds, since no
    /// round has asked for it.
    reach: Option<(u32, u16)>,
}

/// Counters of the parts path, all monotonic.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PartsCounters {
    /// Parts refused because their origin would be past [`MAX_ORIGINS`].
    pub origins_refused: u64,
    /// Bare parts of a scope other than the public one, ignored before
    /// verification. Org-scoped parts (slice 11) travel only sealed inside
    /// `0x0C04` envelopes, which a leaf — holding no org credentials — never
    /// opens.
    pub scopes_ignored: u64,
    /// Entries whose body was not the format, not taken into a view.
    pub entries_undecodable: u64,
    /// `Want`s sent by the repair client.
    pub wants_sent: u64,
}

/// The leaf's per-entry announcement store for parts: the wire receiver
/// under [`PART_PROFILE`] plus one view per origin. See the module docs.
#[derive(Debug)]
pub struct PartsStore {
    receiver: CapPartReceiver,
    views: BTreeMap<u64, OriginView>,
    repair: BTreeMap<u64, Repair>,
    counters: PartsCounters,
}

impl Default for PartsStore {
    fn default() -> Self {
        Self::new()
    }
}

fn stream(origin: u64) -> StreamId {
    StreamId { origin, scope: 0 }
}

/// At most `max_wants` of `wants`, naming at most `max_parts` parts in
/// all (the last range cut short).
fn trim_wants(wants: Vec<Want>, max_wants: usize, max_parts: usize) -> Vec<Want> {
    let mut left = max_parts;
    let mut out = Vec::new();
    for want in wants.into_iter().take(max_wants) {
        if left == 0 {
            break;
        }
        let mut ranges = Vec::new();
        for range in want.ranges {
            if left == 0 {
                break;
            }
            let take = range.len().min(left);
            left -= take;
            ranges.push(PartRange::new(
                range.first,
                range.first.saturating_add((take - 1) as u16),
            ));
        }
        if let Ok(want) = Want::new(want.target, ranges) {
            out.push(want);
        }
    }
    out
}

impl PartsStore {
    /// An empty store under [`PART_PROFILE`].
    pub fn new() -> Self {
        Self::with_profile(PART_PROFILE)
    }

    /// An empty store under `profile` (tests pin a profile explicitly).
    pub fn with_profile(profile: ReceiverProfile) -> Self {
        Self {
            receiver: CapPartReceiver::new(profile),
            views: BTreeMap::new(),
            repair: BTreeMap::new(),
            counters: PartsCounters::default(),
        }
    }

    /// The receiver (its counters, partials, completeness).
    pub fn receiver(&self) -> &CapPartReceiver {
        &self.receiver
    }

    /// Count a bare part of another scope, ignored before verification
    /// (slice 11).
    pub fn note_scope_ignored(&mut self) {
        self.counters.scopes_ignored += 1;
    }

    /// The counters.
    pub fn counters(&self) -> PartsCounters {
        self.counters
    }

    /// Whether `origin` speaks parts here: a public stream of it is
    /// held. Its legacy `0x0C00` announcements are then not applied
    /// (decision 11).
    pub fn speaks_parts(&self, origin: u64) -> bool {
        self.receiver.era(stream(origin)).is_some()
    }

    /// The origins with a public stream held.
    pub fn origins(&self) -> impl Iterator<Item = u64> + '_ {
        self.views.keys().copied()
    }

    /// Whether `part` would be a duplicate of one already held — the
    /// pre-verification dedup (§3). A refresh never is.
    pub fn is_duplicate(&self, origin: u64, part: &Part<'_>) -> bool {
        let h = part.header;
        !part.is_refresh()
            && self
                .receiver
                .holds_part(stream(origin), h.era, h.revision, h.part_number)
    }

    /// Take in one VERIFIED part of `origin`, delivered by `peer`.
    /// `admit_new_origin` says whether an origin not yet held may be
    /// added (the caller's [`MAX_ORIGINS`] check, legacy included).
    pub fn ingest(
        &mut self,
        peer: u64,
        origin: u64,
        part: &Part<'_>,
        now: Now,
        admit_new_origin: bool,
        changes: &mut Vec<PartsChange>,
    ) -> Option<PartVerdict> {
        if part.header.scope != 0 {
            self.counters.scopes_ignored += 1;
            return None;
        }
        if !self.views.contains_key(&origin) && !self.speaks_parts(origin) && !admit_new_origin {
            self.counters.origins_refused += 1;
            return None;
        }
        let verdict = self.receiver.receive(peer, origin, part, now);
        if verdict == PartVerdict::Accepted {
            let view = self
                .views
                .entry(origin)
                .or_insert_with(|| OriginView::new(part.header.entity_id));
            if part.is_refresh() {
                // The receiver emits no event for a refresh: re-read the
                // node entry's extended expiry.
                let key = net_wire::cap_part::EntryKey::derive(0, EntryKind::NODE, "");
                if let Some(node) = self.receiver.entry(stream(origin), key) {
                    if node.expiry != view.node_expiry {
                        view.node_expiry = node.expiry;
                        view.dirty = true;
                    }
                }
            }
            let repair = self.repair.entry(origin).or_insert(Repair {
                peer,
                activity_ms: now.mono_ms,
                first_ask_ms: None,
                next_ask_ms: 0,
                attempts: 0,
                reach: None,
            });
            repair.peer = peer;
            repair.activity_ms = now.mono_ms;
            repair.first_ask_ms = None;
            repair.attempts = 0;
            repair.reach = None;
        }
        self.drain(changes);
        Some(verdict)
    }

    /// Housekeeping at `now`: expired partials and entries leave, and
    /// a stream with nothing left is forgotten.
    pub fn tick(&mut self, now: Now, changes: &mut Vec<PartsChange>) {
        self.receiver.tick(now);
        self.drain(changes);
        let live: BTreeSet<u64> = self.receiver.streams().map(|s| s.origin).collect();
        self.views.retain(|origin, _| live.contains(origin));
        self.repair.retain(|origin, _| live.contains(origin));
    }

    fn drain(&mut self, changes: &mut Vec<PartsChange>) {
        for event in self.receiver.take_events() {
            match event {
                ReceiverEvent::EntryUpserted {
                    stream,
                    entry,
                    replaced,
                    ..
                } => {
                    let origin = stream.origin;
                    let Some(view) = self.views.get_mut(&origin) else {
                        continue;
                    };
                    let key = (entry.kind.0, entry.id.clone());
                    match contribution(&entry) {
                        Some(c) => {
                            if entry.kind == EntryKind::NODE {
                                view.node_expiry = entry.expiry;
                            }
                            view.entries.insert(key, c);
                        }
                        None => {
                            self.counters.entries_undecodable += 1;
                            view.entries.remove(&key);
                        }
                    }
                    view.era = view.era.max(entry.era);
                    view.dirty = true;
                    changes.push(PartsChange::Entry {
                        origin,
                        kind: entry.kind,
                        id: entry.id,
                        change: if replaced {
                            EntryChangeKind::Changed
                        } else {
                            EntryChangeKind::Added
                        },
                    });
                }
                ReceiverEvent::EntryRemoved { stream, entry, .. } => {
                    let origin = stream.origin;
                    if let Some(view) = self.views.get_mut(&origin) {
                        view.entries.remove(&(entry.kind.0, entry.id.clone()));
                        view.dirty = true;
                    }
                    changes.push(PartsChange::Entry {
                        origin,
                        kind: entry.kind,
                        id: entry.id,
                        change: EntryChangeKind::Removed,
                    });
                }
                ReceiverEvent::CompletenessChanged {
                    stream,
                    complete,
                    era,
                    revision,
                } => {
                    if let Some(view) = self.views.get_mut(&stream.origin) {
                        view.complete = complete;
                        view.era = era;
                        view.dirty = true;
                    }
                    changes.push(PartsChange::Completeness {
                        origin: stream.origin,
                        complete,
                        era,
                        revision,
                    });
                }
            }
        }
        for (origin, view) in &mut self.views {
            if view.dirty {
                view.rebuild(*origin);
            }
        }
    }

    /// The announcement `origin`'s entries make, while its `node` entry
    /// is held — whether or not it is still fresh (the caller judges).
    pub fn announcement(&self, origin: u64) -> Option<&VerifiedAnnouncement> {
        self.views.get(&origin)?.announcement.as_ref()
    }

    /// Every origin's announcement, fresh or not.
    pub fn announcements(&self) -> impl Iterator<Item = &VerifiedAnnouncement> + '_ {
        self.views.values().filter_map(|v| v.announcement.as_ref())
    }

    /// Whether `origin` is complete (§5).
    pub fn is_complete(&self, origin: u64) -> bool {
        self.receiver.is_complete(stream(origin))
    }

    /// The repair client (§7): for every stream quiet for
    /// [`REPAIR_QUIET_MS`] with parts overdue, `Want`s for them, to the
    /// peer that delivered its latest part. Rounds back off 1 s, 2 s,
    /// 4 s … and stop once [`MULTIPART_WINDOW_MS`] has passed since the
    /// first; the stream's next part or refresh starts over, and so do
    /// parts no round has asked for becoming overdue.
    ///
    /// A missing part is overdue once the stream has been quiet as long as
    /// the parts missing would take at the pace their revision flowed at
    /// ([`MissingRevision::overdue`], review of PR #1617): a revision whose
    /// flood paused is asked for its holes, not for the tail that may
    /// still be on its way.
    ///
    /// `room(peer)` is how many parts this leaf can verify from `peer`
    /// right now (its verification bucket's tokens): a round asks one
    /// peer for no more than that, over all streams (slice 8). On an
    /// ESP32 (64 verifications a second) a round asking for 4 × 64 parts
    /// drew answers the leaf then dropped unverified, round after round;
    /// asking for what it can take keeps every answered part. A stream
    /// with no room left waits, keeping its round, for the next tick.
    pub fn due_wants(
        &mut self,
        now_ms: u64,
        mut room: impl FnMut(u64) -> usize,
    ) -> Vec<(u64, Want)> {
        let mut out = Vec::new();
        let mut asked: BTreeMap<u64, usize> = BTreeMap::new();
        for (origin, repair) in &mut self.repair {
            if now_ms < repair.activity_ms.saturating_add(REPAIR_QUIET_MS) {
                continue;
            }
            let stream = stream(*origin);
            let overdue: Vec<MissingRevision> = self
                .receiver
                .missing(stream)
                .into_iter()
                .filter_map(|missing| {
                    let from = missing.last_arrival_ms.unwrap_or(0).max(repair.activity_ms);
                    missing.overdue(
                        now_ms.saturating_sub(from),
                        REPAIR_QUIET_MS,
                        MULTIPART_WINDOW_MS,
                    )
                })
                .collect();
            let reach = overdue
                .iter()
                .filter_map(|m| m.ranges.last().map(|r| (m.revision, r.last)))
                .max();
            if reach > repair.reach {
                repair.first_ask_ms = None;
                repair.next_ask_ms = 0;
                repair.attempts = 0;
            }
            if now_ms < repair.next_ask_ms {
                continue;
            }
            if let Some(first) = repair.first_ask_ms {
                if now_ms >= first.saturating_add(MULTIPART_WINDOW_MS) {
                    continue;
                }
            }
            let wants: Vec<Want> = overdue
                .iter()
                .flat_map(|missing| revision_wants(stream, missing))
                .collect();
            if wants.is_empty() {
                continue;
            }
            let used = asked.entry(repair.peer).or_insert(0);
            let left = room(repair.peer).saturating_sub(*used);
            let wants = trim_wants(wants, MAX_WANTS_PER_ROUND, left);
            if wants.is_empty() {
                continue;
            }
            repair.first_ask_ms.get_or_insert(now_ms);
            repair.next_ask_ms = now_ms.saturating_add(1_000u64 << repair.attempts.min(16));
            repair.attempts = repair.attempts.saturating_add(1);
            repair.reach = repair.reach.max(reach);
            for want in wants {
                *used += want.part_total();
                self.counters.wants_sent += 1;
                out.push((repair.peer, want));
            }
        }
        out
    }

    /// Forget `peer`'s partial entries (its session ended).
    pub fn forget_peer(&mut self, peer: u64) {
        self.receiver.forget_peer(peer);
    }
}

#[cfg(test)]
#[path = "cap_parts_tests.rs"]
mod tests;
