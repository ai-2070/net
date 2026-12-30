//! Capability entries: the unit a capability announcement is split into
//! (slice 3 of `docs/internal/plans/CAPABILITY_ANNOUNCEMENT_FRAGMENTATION_DESIGN.md`).
//!
//! An origin's capability set is published as a set of self-contained
//! **entries**, each identified by `(scope, kind, id)` and carried whole
//! in signed parts (`net_wire::cap_part`). This module is the core's
//! half of that model:
//!
//! - **The entry model** — [`CapabilityEntry`] with one typed body per
//!   kind ([`EntryBody`]), its canonical JSON form
//!   ([`CapabilityEntry::encode_body`]) and its decoder
//!   ([`CapabilityEntry::decode`]).
//! - **The mapping** between today's whole [`CapabilitySet`] and entries
//!   ([`entries_from_set`], [`entries_from_announcement`]) and back
//!   ([`union_of`]). Positional `software.tool.<i>.*` and
//!   `software.model.<i>.*` tags are not carried: the receiver derives
//!   them from the tool and model entries, sorted by id (decision 6).
//! - **The per-entry store** ([`EntryStore`]): every entry an origin has
//!   asserted, with last-writer-wins by `(era, revision)`, per-origin
//!   budgets refused per entry, and the per-origin **union** it installs
//!   into the capability fold as the origin's single `(class 0, origin)`
//!   membership — rebuilt at most once per origin per
//!   [`REBUILD_WINDOW_MS`] (decision 7). Every fold consumer (queries,
//!   `may_execute`, scoped queries, ownership, sensing, placement) keeps
//!   seeing one membership per origin, exactly as for a whole-set
//!   announcement.
//! - **The `node`-entry eligibility floor** (decision 2): the union is
//!   installed only while the origin's `node` entry is held. That entry
//!   carries the allow-lists and the scope, subnet and group tags, so an
//!   origin is never a candidate for any fold query path while those
//!   could read as their permissive defaults. The floor is structural:
//!   there is nothing in the fold to match until the `node` entry lands.
//! - **Completeness**: the union of an origin the receiver does not yet
//!   hold every part of carries
//!   [`CapabilityMembership::incomplete`](super::fold::CapabilityMembership::incomplete),
//!   which three-valued predicate evaluation reads
//!   ([`Predicate::evaluate_partial`](super::predicate::Predicate::evaluate_partial)).
//! - **Per-entry change events** ([`EntryChange`]), produced when a
//!   rebuilt union lands, so a watcher sees each entry appear, change or
//!   go exactly when the fold does.
//!
//! Nothing on the wire produces entries yet: slice 4 feeds the store from
//! the part receiver, slice 5 emits entries. The whole-set announcement
//! path (`translate_announcement`) is untouched.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::capability::{
    CapabilityAnnouncement, CapabilitySet, ModelCapability, ToolCapability, MAX_ALLOW_LIST_LEN,
};
use super::fold::capability::VerifiedOwner;
use super::fold::capability_bridge::{project_membership, AnnouncedNodeFields};
use super::fold::{
    ApplyOutcome, CapabilityFold, EnvelopeMeta, Fold, FoldKind, NodeId, SignedAnnouncement,
    MAX_CAPABILITY_TAGS, MAX_CAPABILITY_TAG_LEN,
};
use super::service_descriptor::{selector_of, Selector, ServiceDescriptor};
use super::tag::{Tag, TaxonomyAxis};
use super::tag_codec::{models_from_tags, models_to_tags, tools_from_tags, tools_to_tags};

pub use net_wire::cap_part::{EntryKey, EntryKind, Now, MAX_ENTRY_ID_LEN};

/// The longest a union is left stale after a change: the store rebuilds
/// an origin's union at most once per this many milliseconds, so a full
/// era landing entry by entry costs O(entries) per window instead of
/// O(entries²) (decision 7).
pub const REBUILD_WINDOW_MS: u64 = 50;

/// The namespace of untyped tags — those with no `:` or `.` — and the id
/// of the `tags` entry that carries them.
pub const USER_NAMESPACE: &str = "user";

/// Tag namespaces (the text before the first `:` or `.`) that belong to
/// the `node` entry: the hardware and software axes, scope, NAT and
/// transport, subnet and group membership, and the `net.*` protocol
/// capabilities. Every other namespace rides a `tags` entry of its own.
///
/// This list is part of the entry format: a node entry carrying a tag
/// outside it, or a `tags` entry carrying one inside it, is refused.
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

/// Whole system tags with no namespace that belong to the `node` entry.
pub const NODE_TAGS: &[&str] = &["relay-capable", "rtc-anchor", "leaf"];

/// The longest service name a `service` entry can carry: its derived
/// `nrpc:<name>` tag must fit [`MAX_CAPABILITY_TAG_LEN`].
pub const MAX_SERVICE_ID_LEN: usize = MAX_CAPABILITY_TAG_LEN - "nrpc:".len();

/// Room reserved in a derived positional tag for its index. A tool or
/// model is checked at index `0`; its real index is below
/// [`MAX_CAPABILITY_TAGS`] (every tool and model derives at least one
/// tag), so at most four digits, three more than `0`.
const POSITION_HEADROOM: usize = 3;

// =============================================================================
// Bodies
// =============================================================================

/// The body of the `node` entry: the origin's own tags (see
/// [`NODE_NAMESPACES`]) and every announcement-level field that is not a
/// capability — session-setup addresses and keys, the three allow-lists
/// and the owner certificate (decision 5). Field names and serde shapes
/// are [`CapabilityAnnouncement`]'s.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct NodeBody {
    /// The node's own tags, rendered.
    #[serde(default)]
    pub tags: Vec<String>,
    /// Public reflex address.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reflex_addr: Option<std::net::SocketAddr>,
    /// Capability-auth allow-list: caller node ids.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub allowed_nodes: Vec<u64>,
    /// Capability-auth allow-list: caller subnets.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub allowed_subnets: Vec<super::subnet::SubnetId>,
    /// Capability-auth allow-list: caller groups.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub allowed_groups: Vec<super::group::GroupId>,
    /// The org membership certificate the ownership projection is
    /// verified from.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_cert: Option<super::org::OrgMembershipCert>,
    /// Noise static public key.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub noise_pubkey: Option<[u8; 32]>,
    /// RTC bootstrap listener URL.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rtc_bootstrap: Option<String>,
    /// Public RTC socket.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rtc_addr: Option<std::net::SocketAddr>,
    /// STUN endpoint.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rtc_stun_addr: Option<String>,
}

impl NodeBody {
    /// The announcement-level fields of `ann`, with no tags.
    pub fn from_announcement(ann: &CapabilityAnnouncement) -> Self {
        Self {
            tags: Vec::new(),
            reflex_addr: ann.reflex_addr,
            allowed_nodes: ann.allowed_nodes.clone(),
            allowed_subnets: ann.allowed_subnets.clone(),
            allowed_groups: ann.allowed_groups.clone(),
            owner_cert: ann.owner_cert.clone(),
            noise_pubkey: ann.noise_pubkey,
            rtc_bootstrap: ann.rtc_bootstrap.clone(),
            rtc_addr: ann.rtc_addr,
            rtc_stun_addr: ann.rtc_stun_addr.clone(),
        }
    }

    fn node_fields(&self) -> AnnouncedNodeFields {
        AnnouncedNodeFields {
            reflex_addr: self.reflex_addr,
            noise_pubkey: self.noise_pubkey,
            rtc_bootstrap: self.rtc_bootstrap.clone(),
            rtc_addr: self.rtc_addr,
            rtc_stun_addr: self.rtc_stun_addr.clone(),
            allowed_nodes: self.allowed_nodes.clone(),
            allowed_subnets: self.allowed_subnets.clone(),
            allowed_groups: self.allowed_groups.clone(),
        }
    }
}

/// The body of a `tool` entry: the whole typed [`ToolCapability`]
/// (schemas included, however large — rule 1) and the tool's
/// `tool::<id>::<suffix>` metadata keys other than the two schemas, by
/// suffix.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ToolBody {
    /// The tool.
    #[serde(flatten)]
    pub tool: ToolCapability,
    /// `tool::<id>::<suffix>` metadata, keyed by suffix (description,
    /// streaming, tags, pricing terms, bridge fields …).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub metadata: BTreeMap<String, String>,
    /// Whether the origin advertises the tool to agents: the receiver
    /// derives the `ai-tool:<id>` tag from it.
    #[serde(default, skip_serializing_if = "is_false")]
    pub ai_tool: bool,
}

fn is_false(b: &bool) -> bool {
    !*b
}

/// The body of a `tags` entry: the tags of one namespace, rendered.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TagsBody {
    /// The tags.
    pub tags: Vec<String>,
}

/// The body of a `meta` entry: one metadata value.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct MetaBody {
    /// The value.
    pub value: String,
}

/// The body of a `service` entry: the two selectors a service may declare
/// (`behavior::service_descriptor`). A service that declares neither has
/// the body `{}`, as every service did before the fields existed, and
/// unknown fields are ignored.
///
/// A service's schemas are not here. They ride `meta` entries of their own,
/// so a receiver too small to hold a schema still holds this entry.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ServiceBody {
    /// The contract version; the receiver derives
    /// `nrpc-contract:<name>=<contract>` from it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub contract: Option<String>,
    /// The schema fingerprint; the receiver derives
    /// `nrpc-schema:<name>=<fingerprint>` from it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fingerprint: Option<String>,
}

impl ServiceBody {
    /// The selector tags a service named `name` derives from this body.
    fn selector_tags(&self, name: &str) -> impl Iterator<Item = String> {
        let contract = self
            .contract
            .as_deref()
            .map(|contract| ServiceDescriptor::contract_tag(name, contract));
        let schema = self
            .fingerprint
            .as_deref()
            .map(|fingerprint| ServiceDescriptor::schema_tag(name, fingerprint));
        contract.into_iter().chain(schema)
    }
}

/// An entry's decoded body, one variant per kind.
#[derive(Debug, Clone, PartialEq)]
pub enum EntryBody {
    /// `node` (boxed: it carries the owner cert and allow-lists, and
    /// there is one per origin).
    Node(Box<NodeBody>),
    /// `service`.
    Service(ServiceBody),
    /// `tool`.
    Tool(ToolBody),
    /// `model`.
    Model(ModelCapability),
    /// `tags`.
    Tags(TagsBody),
    /// `meta`.
    Meta(MetaBody),
}

/// Why an entry is not valid.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum EntryError {
    /// A kind this node does not know. Skipping it is legal (rule 7).
    #[error("entry kind {0} is not known to this node")]
    UnknownKind(u8),
    /// An id over [`MAX_ENTRY_ID_LEN`] bytes, or over the kind's own
    /// bound.
    #[error("entry id is {len} bytes; at most {max}")]
    IdTooLong {
        /// Its length.
        len: usize,
        /// The bound.
        max: usize,
    },
    /// An id the kind does not allow (`node`'s is `""`; others are not
    /// empty).
    #[error("entry id {0:?} is not valid for its kind")]
    BadId(String),
    /// The body does not decode as its kind's JSON.
    #[error("entry body does not decode: {0}")]
    Body(String),
    /// The body names another entry than its id (a tool's `tool_id`, a
    /// model's `model_id`).
    #[error("entry id {id:?} does not match its body's {body:?}")]
    IdMismatch {
        /// The record's id.
        id: String,
        /// The id the body carries.
        body: String,
    },
    /// A tag that does not parse, is too long, or belongs to another
    /// entry.
    #[error("tag {tag:?} is not valid here: {reason}")]
    BadTag {
        /// The tag.
        tag: String,
        /// Why.
        reason: &'static str,
    },
    /// An allow-list over [`MAX_ALLOW_LIST_LEN`].
    #[error("allow-list holds {len} entries; at most {max}")]
    AllowListTooLong {
        /// Its length.
        len: usize,
        /// The bound.
        max: usize,
    },
}

/// One capability entry: its kind, its id and its decoded body.
#[derive(Debug, Clone, PartialEq)]
pub struct CapabilityEntry {
    /// The kind.
    pub kind: EntryKind,
    /// The id: a tool id, service name, model id, tag namespace or
    /// metadata key; `""` for `node`.
    pub id: String,
    /// The body.
    pub body: EntryBody,
}

impl CapabilityEntry {
    /// The `node` entry.
    pub fn node(body: NodeBody) -> Self {
        Self {
            kind: EntryKind::NODE,
            id: String::new(),
            body: EntryBody::Node(Box::new(body)),
        }
    }

    /// A `service` entry.
    pub fn service(name: impl Into<String>) -> Self {
        Self {
            kind: EntryKind::SERVICE,
            id: name.into(),
            body: EntryBody::Service(ServiceBody::default()),
        }
    }

    /// A `service` entry that declares selectors.
    pub fn described_service(name: impl Into<String>, body: ServiceBody) -> Self {
        Self {
            kind: EntryKind::SERVICE,
            id: name.into(),
            body: EntryBody::Service(body),
        }
    }

    /// A `tool` entry; its id is the tool's id.
    pub fn tool(body: ToolBody) -> Self {
        Self {
            kind: EntryKind::TOOL,
            id: body.tool.tool_id.clone(),
            body: EntryBody::Tool(body),
        }
    }

    /// A `model` entry; its id is the model's id.
    pub fn model(model: ModelCapability) -> Self {
        Self {
            kind: EntryKind::MODEL,
            id: model.model_id.clone(),
            body: EntryBody::Model(model),
        }
    }

    /// A `tags` entry for `namespace`.
    pub fn tags(namespace: impl Into<String>, tags: Vec<String>) -> Self {
        Self {
            kind: EntryKind::TAGS,
            id: namespace.into(),
            body: EntryBody::Tags(TagsBody { tags }),
        }
    }

    /// A `meta` entry.
    pub fn meta(key: impl Into<String>, value: impl Into<String>) -> Self {
        Self {
            kind: EntryKind::META,
            id: key.into(),
            body: EntryBody::Meta(MetaBody {
                value: value.into(),
            }),
        }
    }

    /// The entry's key in stream `scope` (`net_wire::cap_part::EntryKey`).
    pub fn entry_key(&self, scope: u16) -> EntryKey {
        EntryKey::derive(scope, self.kind, &self.id)
    }

    /// The body in canonical form: compact JSON, every object's keys
    /// sorted, absent optional fields omitted. These are the bytes an
    /// origin signs into its parts, and what the slice-1 golden vectors
    /// pin.
    pub fn encode_body(&self) -> Vec<u8> {
        let value = match &self.body {
            EntryBody::Node(b) => serde_json::to_value(b),
            EntryBody::Service(b) => serde_json::to_value(b),
            EntryBody::Tool(b) => serde_json::to_value(b),
            EntryBody::Model(b) => serde_json::to_value(b),
            EntryBody::Tags(b) => serde_json::to_value(b),
            EntryBody::Meta(b) => serde_json::to_value(b),
        };
        // Every body type is plain data with string keys, so `to_value`
        // cannot fail; an empty object is the inert fallback.
        canonical_json(&value.unwrap_or(Value::Object(serde_json::Map::new()))).into_bytes()
    }

    /// Decode and validate an entry from its record's kind, id and JSON
    /// body. Unknown body fields are ignored (a later release may add
    /// fields); everything [`Self::validate`] checks is enforced.
    pub fn decode(kind: EntryKind, id: &str, body: &[u8]) -> Result<Self, EntryError> {
        fn parse<T: serde::de::DeserializeOwned>(body: &[u8]) -> Result<T, EntryError> {
            serde_json::from_slice(body).map_err(|e| EntryError::Body(e.to_string()))
        }
        let body = match kind {
            EntryKind::NODE => EntryBody::Node(Box::new(parse(body)?)),
            EntryKind::SERVICE => EntryBody::Service(parse(body)?),
            EntryKind::TOOL => EntryBody::Tool(parse(body)?),
            EntryKind::MODEL => EntryBody::Model(parse(body)?),
            EntryKind::TAGS => EntryBody::Tags(parse(body)?),
            EntryKind::META => EntryBody::Meta(parse(body)?),
            other => return Err(EntryError::UnknownKind(other.0)),
        };
        let entry = Self {
            kind,
            id: id.to_owned(),
            body,
        };
        entry.validate()?;
        Ok(entry)
    }

    /// Check the entry against the format: the id fits and agrees with
    /// the kind and body, every tag parses, fits
    /// [`MAX_CAPABILITY_TAG_LEN`] and belongs to this entry (see
    /// [`NODE_NAMESPACES`]), every derived tag fits too, and the
    /// allow-lists fit [`MAX_ALLOW_LIST_LEN`].
    pub fn validate(&self) -> Result<(), EntryError> {
        if self.id.len() > MAX_ENTRY_ID_LEN {
            return Err(EntryError::IdTooLong {
                len: self.id.len(),
                max: MAX_ENTRY_ID_LEN,
            });
        }
        let kind_matches = matches!(
            (self.kind, &self.body),
            (EntryKind::NODE, EntryBody::Node(_))
                | (EntryKind::SERVICE, EntryBody::Service(_))
                | (EntryKind::TOOL, EntryBody::Tool(_))
                | (EntryKind::MODEL, EntryBody::Model(_))
                | (EntryKind::TAGS, EntryBody::Tags(_))
                | (EntryKind::META, EntryBody::Meta(_))
        );
        if !kind_matches {
            return Err(EntryError::Body(format!(
                "a {} body under kind {}",
                body_kind_name(&self.body),
                self.kind.0
            )));
        }
        match &self.body {
            EntryBody::Node(node) => {
                if !self.id.is_empty() {
                    return Err(EntryError::BadId(self.id.clone()));
                }
                for list_len in [
                    node.allowed_nodes.len(),
                    node.allowed_subnets.len(),
                    node.allowed_groups.len(),
                ] {
                    if list_len > MAX_ALLOW_LIST_LEN {
                        return Err(EntryError::AllowListTooLong {
                            len: list_len,
                            max: MAX_ALLOW_LIST_LEN,
                        });
                    }
                }
                for tag in &node.tags {
                    check_tag(tag)?;
                    if classify(tag) != Home::Node {
                        return Err(EntryError::BadTag {
                            tag: tag.clone(),
                            reason: "not a node tag",
                        });
                    }
                }
            }
            EntryBody::Service(service) => {
                if self.id.is_empty() {
                    return Err(EntryError::BadId(self.id.clone()));
                }
                if self.id.len() > MAX_SERVICE_ID_LEN {
                    return Err(EntryError::IdTooLong {
                        len: self.id.len(),
                        max: MAX_SERVICE_ID_LEN,
                    });
                }
                // Each derived tag must be the selector it claims to be,
                // for this service: anything else would put a tag in the
                // union that the set-to-entries mapping gives another home.
                for (selector, value) in [
                    (Selector::Contract, &service.contract),
                    (Selector::Schema, &service.fingerprint),
                ] {
                    let Some(value) = value else { continue };
                    let tag = match selector {
                        Selector::Contract => ServiceDescriptor::contract_tag(&self.id, value),
                        Selector::Schema => ServiceDescriptor::schema_tag(&self.id, value),
                    };
                    check_tag(&tag)?;
                    if selector_of(&tag) != Some((selector, self.id.as_str(), value.as_str())) {
                        return Err(EntryError::BadTag {
                            tag,
                            reason: "not a well-formed selector of this service",
                        });
                    }
                }
            }
            EntryBody::Tool(tool) => {
                if self.id.is_empty() {
                    return Err(EntryError::BadId(self.id.clone()));
                }
                if tool.tool.tool_id != self.id {
                    return Err(EntryError::IdMismatch {
                        id: self.id.clone(),
                        body: tool.tool.tool_id.clone(),
                    });
                }
                for tag in tools_to_tags(std::slice::from_ref(&tool.tool)) {
                    check_derived_len(&tag.to_string())?;
                }
                if tool.ai_tool {
                    check_tag(&format!("ai-tool:{}", self.id))?;
                }
            }
            EntryBody::Model(model) => {
                if self.id.is_empty() {
                    return Err(EntryError::BadId(self.id.clone()));
                }
                if model.model_id != self.id {
                    return Err(EntryError::IdMismatch {
                        id: self.id.clone(),
                        body: model.model_id.clone(),
                    });
                }
                for tag in models_to_tags(std::slice::from_ref(model)) {
                    check_derived_len(&tag.to_string())?;
                }
            }
            EntryBody::Tags(tags) => {
                if self.id.is_empty() {
                    return Err(EntryError::BadId(self.id.clone()));
                }
                for tag in &tags.tags {
                    check_tag(tag)?;
                    if classify(tag) != Home::Tags(self.id.as_str()) {
                        return Err(EntryError::BadTag {
                            tag: tag.clone(),
                            reason: "not in this entry's namespace",
                        });
                    }
                }
            }
            EntryBody::Meta(_) => {}
        }
        Ok(())
    }

    /// How many tags the entry contributes to its origin's union: the
    /// count the per-origin [`MAX_CAPABILITY_TAGS`] budget is charged.
    pub fn tag_count(&self) -> usize {
        match &self.body {
            EntryBody::Node(node) => node.tags.len(),
            EntryBody::Service(service) => 1 + service.selector_tags(&self.id).count(),
            EntryBody::Tool(tool) => {
                tools_to_tags(std::slice::from_ref(&tool.tool)).len() + usize::from(tool.ai_tool)
            }
            EntryBody::Model(model) => models_to_tags(std::slice::from_ref(model)).len(),
            EntryBody::Tags(tags) => tags.tags.len(),
            EntryBody::Meta(_) => 0,
        }
    }
}

fn body_kind_name(body: &EntryBody) -> &'static str {
    match body {
        EntryBody::Node(_) => "node",
        EntryBody::Service(_) => "service",
        EntryBody::Tool(_) => "tool",
        EntryBody::Model(_) => "model",
        EntryBody::Tags(_) => "tags",
        EntryBody::Meta(_) => "meta",
    }
}

fn check_tag(tag: &str) -> Result<(), EntryError> {
    if tag.len() > MAX_CAPABILITY_TAG_LEN {
        return Err(EntryError::BadTag {
            tag: tag.to_owned(),
            reason: "longer than MAX_CAPABILITY_TAG_LEN",
        });
    }
    if Tag::parse(tag).is_err() {
        return Err(EntryError::BadTag {
            tag: tag.to_owned(),
            reason: "does not parse",
        });
    }
    Ok(())
}

fn check_derived_len(rendered: &str) -> Result<(), EntryError> {
    if rendered.len() + POSITION_HEADROOM > MAX_CAPABILITY_TAG_LEN {
        return Err(EntryError::BadTag {
            tag: rendered.to_owned(),
            reason: "a derived tag would be longer than MAX_CAPABILITY_TAG_LEN",
        });
    }
    Ok(())
}

/// The canonical form of a JSON value: compact, every object's keys
/// sorted (independently of whether `serde_json/preserve_order` is on
/// anywhere in the build graph).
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

// =============================================================================
// Where a tag lives
// =============================================================================

/// The entry a rendered tag belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Home<'a> {
    /// The `node` entry.
    Node,
    /// The `service` entry of this name (`nrpc:<name>`).
    Service(&'a str),
    /// The `tags` entry of this namespace.
    Tags(&'a str),
}

/// The namespace of a rendered tag: the text before its first `:` or
/// `.`, or [`USER_NAMESPACE`] for an untyped tag.
fn namespace(rendered: &str) -> &str {
    match rendered.find([':', '.']) {
        Some(0) | None => USER_NAMESPACE,
        Some(end) => &rendered[..end],
    }
}

/// Where `rendered` lives in the entry model (§1 of the plan). Positional
/// tool and model tags are derived, not carried; one that reaches here is
/// a tag that does not decode as a whole tool or model, carried verbatim
/// in `tags`/`software`. An `ai-tool:<id>` tag rides its tool's entry
/// when that tool is announced (see [`entries_from_set`]) and
/// `tags`/`ai-tool` otherwise.
fn classify(rendered: &str) -> Home<'_> {
    if rendered.starts_with("software.tool.") || rendered.starts_with("software.model.") {
        return Home::Tags("software");
    }
    if let Some(name) = rendered.strip_prefix("nrpc:") {
        if !name.is_empty() && name.len() <= MAX_SERVICE_ID_LEN {
            return Home::Service(name);
        }
        return Home::Tags("nrpc");
    }
    if NODE_TAGS.contains(&rendered) {
        return Home::Node;
    }
    let ns = namespace(rendered);
    if NODE_NAMESPACES.contains(&ns) {
        Home::Node
    } else {
        Home::Tags(ns)
    }
}

/// `Some((index, rendered with the index replaced by 0))` for a
/// positional `software.<family>.<i>.*` tag.
fn positional(tag: &Tag, family: &str) -> Option<(u32, String)> {
    let (axis, key) = tag.axis_key_ref()?;
    if axis != TaxonomyAxis::Software {
        return None;
    }
    let rest = key.strip_prefix(family)?;
    let (index_text, _) = rest.split_once('.')?;
    let index: u32 = index_text.parse().ok()?;
    let rendered = tag.to_string();
    let prefix = format!("software.{family}{index_text}.");
    let tail = rendered.strip_prefix(&prefix)?;
    Some((index, format!("software.{family}0.{tail}")))
}

// =============================================================================
// CapabilitySet -> entries
// =============================================================================

/// The entries of `ann`: [`entries_from_set`] of its capability set with
/// its announcement-level fields in the `node` entry.
pub fn entries_from_announcement(
    ann: &CapabilityAnnouncement,
) -> Result<Vec<CapabilityEntry>, EntryError> {
    entries_from_set(&ann.capabilities, NodeBody::from_announcement(ann))
}

/// Split a whole capability set into entries (§1 of the plan).
///
/// - Positional tool and model tags become one `tool` / `model` entry per
///   tool or model, with its schemas and its `tool::<id>::*` metadata;
///   `ai-tool:<id>` becomes the tool's `ai_tool` flag. A positional group
///   that does not decode to exactly one well-formed tool or model (and
///   re-encode to the same tags) is carried verbatim in `tags`/`software`.
/// - `nrpc:<name>` becomes a `service` entry, with the service's selector
///   tags (`nrpc-contract:<name>=…`, `nrpc-schema:<name>=…`) in its body.
/// - The node's own tags ([`NODE_NAMESPACES`], [`NODE_TAGS`]) go into the
///   `node` entry with `node`'s other fields; every other tag goes into a
///   `tags` entry keyed by its namespace ([`USER_NAMESPACE`] for untyped
///   tags).
/// - Every other metadata key becomes a `meta` entry.
///
/// The `node` entry is always emitted, and first. The rest follow in
/// `(kind, id)` order. [`union_of`] inverts this: the union of the result
/// is `caps` exactly when the set's tools and models are numbered in id
/// order, and is `caps` with its tools and models renumbered by id
/// otherwise (decision 6).
///
/// Fails if an id cannot be carried (a metadata key over
/// [`MAX_ENTRY_ID_LEN`] bytes) or an entry would not validate.
pub fn entries_from_set(
    caps: &CapabilitySet,
    node: NodeBody,
) -> Result<Vec<CapabilityEntry>, EntryError> {
    let mut node_tags: BTreeSet<String> = BTreeSet::new();
    let mut by_namespace: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    let mut services: BTreeSet<String> = BTreeSet::new();
    // Selector tags, by the service they name: `(selector, value, tag)`.
    let mut selectors: BTreeMap<String, Vec<(Selector, String, String)>> = BTreeMap::new();
    let mut ai_tool_ids: BTreeSet<String> = BTreeSet::new();
    let mut tool_groups: BTreeMap<u32, Vec<(&Tag, String)>> = BTreeMap::new();
    let mut model_groups: BTreeMap<u32, Vec<(&Tag, String)>> = BTreeMap::new();

    for tag in &caps.tags {
        if let Some((index, normalized)) = positional(tag, "tool.") {
            tool_groups
                .entry(index)
                .or_default()
                .push((tag, normalized));
            continue;
        }
        if let Some((index, normalized)) = positional(tag, "model.") {
            model_groups
                .entry(index)
                .or_default()
                .push((tag, normalized));
            continue;
        }
        let rendered = tag.to_string();
        if let Some(id) = rendered.strip_prefix("ai-tool:") {
            if !id.is_empty() {
                ai_tool_ids.insert(id.to_owned());
                continue;
            }
        }
        if let Some((selector, name, value)) = selector_of(&rendered) {
            selectors.entry(name.to_owned()).or_default().push((
                selector,
                value.to_owned(),
                rendered.clone(),
            ));
            continue;
        }
        match classify(&rendered) {
            Home::Node => {
                node_tags.insert(rendered);
            }
            Home::Service(name) => {
                services.insert(name.to_owned());
            }
            Home::Tags(ns) => {
                by_namespace
                    .entry(ns.to_owned())
                    .or_default()
                    .insert(rendered);
            }
        }
    }

    // A selector rides its service's entry when the set announces that
    // service and names exactly one value for the selector. Any other
    // selector tag (an unannounced service, or two values for one
    // selector) is carried verbatim in the `tags` entry of its namespace,
    // so the union is still the set.
    let mut service_bodies: BTreeMap<String, ServiceBody> = services
        .into_iter()
        .map(|name| (name, ServiceBody::default()))
        .collect();
    for (name, tags) in selectors {
        for selector in [Selector::Contract, Selector::Schema] {
            let mut of_kind = tags.iter().filter(|(found, _, _)| *found == selector);
            let field = match (
                service_bodies.get_mut(&name),
                of_kind.next(),
                of_kind.next(),
            ) {
                (Some(body), Some((_, value, _)), None) => Some((body, value)),
                _ => None,
            };
            match field {
                Some((body, value)) => {
                    let slot = match selector {
                        Selector::Contract => &mut body.contract,
                        Selector::Schema => &mut body.fingerprint,
                    };
                    *slot = Some(value.clone());
                }
                None => {
                    for (_, _, rendered) in tags.iter().filter(|(found, _, _)| *found == selector) {
                        by_namespace
                            .entry(namespace(rendered).to_owned())
                            .or_default()
                            .insert(rendered.clone());
                    }
                }
            }
        }
    }

    // Tools: one entry per positional group that is exactly one tool.
    let mut tools: BTreeMap<String, ToolBody> = BTreeMap::new();
    for group in tool_groups.values() {
        let tags: Vec<Tag> = group.iter().map(|(t, _)| (*t).clone()).collect();
        let decoded = tools_from_tags(&tags);
        let regular = match decoded.as_slice() {
            [tool]
                if !tool.tool_id.is_empty()
                    && tool.tool_id.len() <= MAX_ENTRY_ID_LEN
                    && !tools.contains_key(&tool.tool_id)
                    && same_rendering(group, &tools_to_tags(std::slice::from_ref(tool))) =>
            {
                Some(tool.clone())
            }
            _ => None,
        };
        if let Some(tool) = regular {
            tools.insert(
                tool.tool_id.clone(),
                ToolBody {
                    tool,
                    metadata: BTreeMap::new(),
                    ai_tool: false,
                },
            );
        } else {
            let carried = by_namespace.entry("software".to_owned()).or_default();
            carried.extend(group.iter().map(|(t, _)| t.to_string()));
        }
    }
    let mut models: BTreeMap<String, ModelCapability> = BTreeMap::new();
    for group in model_groups.values() {
        let tags: Vec<Tag> = group.iter().map(|(t, _)| (*t).clone()).collect();
        let decoded = models_from_tags(&tags);
        let regular = match decoded.as_slice() {
            [model]
                if !model.model_id.is_empty()
                    && model.model_id.len() <= MAX_ENTRY_ID_LEN
                    && !models.contains_key(&model.model_id)
                    && same_rendering(group, &models_to_tags(std::slice::from_ref(model))) =>
            {
                Some(model.clone())
            }
            _ => None,
        };
        if let Some(model) = regular {
            models.insert(model.model_id.clone(), model);
        } else {
            let carried = by_namespace.entry("software".to_owned()).or_default();
            carried.extend(group.iter().map(|(t, _)| t.to_string()));
        }
    }
    for id in ai_tool_ids {
        match tools.get_mut(&id) {
            Some(tool) => tool.ai_tool = true,
            None => {
                by_namespace
                    .entry("ai-tool".to_owned())
                    .or_default()
                    .insert(format!("ai-tool:{id}"));
            }
        }
    }

    // Metadata: a present tool's keys ride its entry; the rest are `meta`.
    let mut metas: Vec<CapabilityEntry> = Vec::new();
    for (key, value) in &caps.metadata {
        let tool_key = key
            .strip_prefix("tool::")
            .and_then(|rest| rest.split_once("::"))
            .filter(|(id, _)| tools.contains_key(*id));
        if let Some((id, suffix)) = tool_key {
            if let Some(tool) = tools.get_mut(id) {
                match suffix {
                    "input_schema" => tool.tool.input_schema = Some(value.clone()),
                    "output_schema" => tool.tool.output_schema = Some(value.clone()),
                    _ => {
                        tool.metadata.insert(suffix.to_owned(), value.clone());
                    }
                }
            }
            continue;
        }
        if key.len() > MAX_ENTRY_ID_LEN {
            return Err(EntryError::IdTooLong {
                len: key.len(),
                max: MAX_ENTRY_ID_LEN,
            });
        }
        metas.push(CapabilityEntry::meta(key.clone(), value.clone()));
    }

    let mut out = Vec::new();
    out.push(CapabilityEntry::node(NodeBody {
        tags: node_tags.into_iter().collect(),
        ..node
    }));
    out.extend(
        service_bodies
            .into_iter()
            .map(|(name, body)| CapabilityEntry::described_service(name, body)),
    );
    out.extend(tools.into_values().map(CapabilityEntry::tool));
    out.extend(models.into_values().map(CapabilityEntry::model));
    out.extend(
        by_namespace
            .into_iter()
            .map(|(ns, tags)| CapabilityEntry::tags(ns, tags.into_iter().collect())),
    );
    out.extend(metas);
    for entry in &out {
        entry.validate()?;
    }
    Ok(out)
}

/// Why [`era_parts`] could not build an era.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum EraPartsError {
    /// The announcement does not split into valid entries.
    #[error(transparent)]
    Entry(#[from] EntryError),
    /// The entries do not encode as parts.
    #[error("the entries do not encode as parts: {0}")]
    Part(#[from] net_wire::cap_part::PartError),
}

/// The signed parts of one full era of `ann`'s public stream: its entries
/// ([`entries_from_announcement`], the `node` entry first) as revision 0
/// of `era`, each part valid until `expiry` (unix seconds) and signed by
/// `sign` (the Ed25519 signature of a part's signing message, by the key
/// whose `entity_id` the announcement carries). This is the emission a
/// node with `MeshNodeConfig::capability_parts` on makes when it starts an
/// era, and what `net-mesh cap announce --parts-dir` writes.
pub fn era_parts(
    ann: &CapabilityAnnouncement,
    era: u64,
    expiry: u32,
    sign: &dyn Fn(&[u8]) -> [u8; 64],
) -> Result<Vec<Vec<u8>>, EraPartsError> {
    use net_wire::cap_part::{pack_records, EntryRecord, PartError, PartHeader};
    let entries = entries_from_announcement(ann)?;
    let bodies: Vec<Vec<u8>> = entries.iter().map(CapabilityEntry::encode_body).collect();
    let records: Vec<EntryRecord<'_>> = entries
        .iter()
        .zip(&bodies)
        .map(|(entry, body)| EntryRecord::upsert(entry.kind, &entry.id, body))
        .collect();
    let packed = pack_records(0, &records)?;
    let count = u16::try_from(packed.len()).map_err(|_| PartError::PartNumberOutOfRange)?;
    let mut out = Vec::with_capacity(packed.len());
    for (number, payload) in packed.iter().enumerate() {
        let header = PartHeader {
            hop_count: 0,
            entity_id: ann.entity_id.0,
            scope: 0,
            era,
            revision: 0,
            part_number: number as u16,
            part_count: count,
            expiry,
        };
        out.push(payload.encode(&header)?.sign_with(sign));
    }
    Ok(out)
}

/// `true` when `group` (positional tags with their index normalized to
/// `0`) renders exactly as `reencoded` (the group's decoded tool or model
/// encoded at index `0`).
fn same_rendering(group: &[(&Tag, String)], reencoded: &[Tag]) -> bool {
    let mut original: Vec<&str> = group.iter().map(|(_, n)| n.as_str()).collect();
    let mut again: Vec<String> = reencoded.iter().map(|t| t.to_string()).collect();
    original.sort_unstable();
    again.sort_unstable();
    original.len() == again.len() && original.iter().zip(&again).all(|(a, b)| *a == b.as_str())
}

// =============================================================================
// entries -> union
// =============================================================================

/// One origin's union: the capability set its entries make together and
/// its `node` entry's body, if that entry is among them.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct UnionView {
    /// The union capability set, positional tool and model tags derived
    /// by id order.
    pub caps: CapabilitySet,
    /// The `node` entry's body (its tags are also in `caps`).
    pub node: Option<NodeBody>,
}

/// The union of `entries` (§9 of the plan): every entry's tags and
/// metadata, `nrpc:<name>` and its selector tags for each service, and for the tools and models
/// sorted by id the `software.tool.<i>.*` / `software.model.<i>.*` tags,
/// the schemas and `tool::<id>::*` metadata and the `ai-tool:<id>` tags.
/// The inverse of [`entries_from_set`].
///
/// Tags that fail to parse are skipped; a validated entry has none. Of two
/// entries with the same `(kind, id)` the later wins.
pub fn union_of<'a>(entries: impl IntoIterator<Item = &'a CapabilityEntry>) -> UnionView {
    let mut caps = CapabilitySet::new();
    let mut node: Option<NodeBody> = None;
    let mut tools: BTreeMap<&str, &ToolBody> = BTreeMap::new();
    let mut models: BTreeMap<&str, &ModelCapability> = BTreeMap::new();
    fn insert_tag(caps: &mut CapabilitySet, rendered: &str) {
        if let Ok(tag) = Tag::parse(rendered) {
            caps.tags.insert(tag);
        }
    }
    for entry in entries {
        match &entry.body {
            EntryBody::Node(body) => {
                for tag in &body.tags {
                    insert_tag(&mut caps, tag);
                }
                node = Some((**body).clone());
            }
            EntryBody::Service(body) => {
                insert_tag(&mut caps, &format!("nrpc:{}", entry.id));
                for tag in body.selector_tags(&entry.id) {
                    insert_tag(&mut caps, &tag);
                }
            }
            EntryBody::Tool(body) => {
                tools.insert(entry.id.as_str(), body);
            }
            EntryBody::Model(model) => {
                models.insert(entry.id.as_str(), model);
            }
            EntryBody::Tags(body) => {
                for tag in &body.tags {
                    insert_tag(&mut caps, tag);
                }
            }
            EntryBody::Meta(body) => {
                caps.metadata.insert(entry.id.clone(), body.value.clone());
            }
        }
    }
    let sorted_tools: Vec<ToolCapability> = tools.values().map(|b| b.tool.clone()).collect();
    caps.tags.extend(tools_to_tags(&sorted_tools));
    for (id, body) in &tools {
        if body.ai_tool {
            insert_tag(&mut caps, &format!("ai-tool:{id}"));
        }
        if let Some(schema) = &body.tool.input_schema {
            caps.metadata.insert(
                ToolCapability::input_schema_metadata_key(id),
                schema.clone(),
            );
        }
        if let Some(schema) = &body.tool.output_schema {
            caps.metadata.insert(
                ToolCapability::output_schema_metadata_key(id),
                schema.clone(),
            );
        }
        for (suffix, value) in &body.metadata {
            caps.metadata
                .insert(format!("tool::{id}::{suffix}"), value.clone());
        }
    }
    let sorted_models: Vec<ModelCapability> = models.values().map(|m| (*m).clone()).collect();
    caps.tags.extend(models_to_tags(&sorted_models));
    UnionView { caps, node }
}

/// Drop every chain-heat tag (`heat:<hex>=<rate>`) of `caps` whose chain
/// the same set does not claim to hold with a `causal:<hex>…` tag: a peer
/// may annotate heat only for chains it advertises, or it could steer
/// every other node's gravity decisions for any chain. Blob heat
/// (`heat:blob:<hash>=<rate>`) rides a separate trust model and is kept;
/// its count is bounded where it is received.
///
/// The one implementation of the rule, shared by the whole-set
/// announcement path (`MeshNode::filter_unauthorized_heat_tags`) and the
/// per-entry union ([`EntryStore`]).
pub fn strip_unclaimed_chain_heat(caps: &mut CapabilitySet) {
    let mut claimed: std::collections::HashSet<String> = std::collections::HashSet::new();
    for tag in &caps.tags {
        if let Tag::Reserved { prefix, body } = tag {
            if prefix == "causal:" {
                // The hex is the body up to the first ':' or '['.
                let hex_end = body
                    .bytes()
                    .position(|b| b == b':' || b == b'[')
                    .unwrap_or(body.len());
                claimed.insert(body[..hex_end].to_string());
            }
        }
    }
    caps.tags.retain(|tag| match tag {
        Tag::Reserved { prefix, body } if prefix == "heat:" => {
            if body.starts_with("blob:") {
                return true;
            }
            // Chain heat: `<hex>=<rate>`; the hex is everything before '='.
            let hex_end = body.bytes().position(|b| b == b'=').unwrap_or(body.len());
            claimed.contains(&body[..hex_end])
        }
        _ => true,
    });
}

/// How many blob-heat tags (`heat:blob:…`) `tags` carries — the count a
/// receiver bounds per announcement, and per `tags`/`heat` entry.
pub fn blob_heat_tag_count<'a>(tags: impl IntoIterator<Item = &'a str>) -> usize {
    tags.into_iter()
        .filter(|tag| tag.starts_with("heat:blob:"))
        .count()
}

// =============================================================================
// Ownership
// =============================================================================

/// The ownership projection a `node` entry proves, verified exactly as a
/// whole-set announcement's owner cert is
/// (`capability_bridge::verify_owner_cert`): `part_verified` is the
/// verification of the signed part that carried the entry, and the cert
/// must name `entity`, whose node id must be `origin`.
///
/// `pub(crate)` for the reason `verify_announced_owner_cert` is:
/// `part_verified` is a caller-asserted fact, and a
/// [`VerifiedOwner`] can only be produced in this crate, so the store's
/// public surface cannot be handed an ownership projection it did not
/// verify. Slice 4 (the part receive path) is the production caller.
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) fn verify_node_entry_owner(
    origin: NodeId,
    entity: &crate::adapter::net::identity::EntityId,
    node: &NodeBody,
    part_verified: bool,
    floors: Option<&super::org_revocation::OrgRevocationState>,
    skew_secs: u64,
) -> Option<VerifiedOwner> {
    super::fold::capability_bridge::verify_owner_cert(
        origin,
        entity,
        node.owner_cert.as_ref(),
        part_verified,
        floors,
        skew_secs,
    )
}

// =============================================================================
// The per-entry store
// =============================================================================

/// When and in which revision an entry was last asserted, and until
/// when it lives.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Assertion {
    /// The era (`net_wire::cap_part` §4).
    pub era: u64,
    /// The revision within the era.
    pub revision: u32,
    /// Expiry, unix seconds.
    pub expiry: u64,
}

/// Local budgets of an [`EntryStore`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EntryStoreLimits {
    /// Tags one origin's union may hold, counted per entry
    /// ([`CapabilityEntry::tag_count`]).
    pub max_tags_per_origin: usize,
    /// Canonical body bytes one origin's entries may hold.
    pub max_bytes_per_origin: usize,
    /// The same over all origins. Past it, what is held stays and nothing
    /// larger comes in.
    pub max_bytes: usize,
    /// The union rebuild window ([`REBUILD_WINDOW_MS`]).
    pub rebuild_window_ms: u64,
}

impl EntryStoreLimits {
    /// The defaults: [`MAX_CAPABILITY_TAGS`] tags (the fold's own
    /// per-advertisement cap), 8 MiB of bodies, [`REBUILD_WINDOW_MS`].
    pub const DEFAULT: Self = Self {
        max_tags_per_origin: MAX_CAPABILITY_TAGS,
        max_bytes_per_origin: 8 << 20,
        max_bytes: usize::MAX,
        rebuild_window_ms: REBUILD_WINDOW_MS,
    };
}

impl Default for EntryStoreLimits {
    fn default() -> Self {
        Self::DEFAULT
    }
}

/// Why [`EntryStore::upsert`] refused an entry.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum EntryRefusal {
    /// The entry is not valid ([`CapabilityEntry::validate`]).
    #[error("invalid entry: {0}")]
    Invalid(EntryError),
    /// The entry would take its origin past
    /// [`EntryStoreLimits::max_tags_per_origin`].
    #[error("origin would hold {would_hold} tags; at most {max}")]
    OverTagBudget {
        /// What the origin would hold with the entry.
        would_hold: usize,
        /// The budget.
        max: usize,
    },
    /// The entry would take its origin past
    /// [`EntryStoreLimits::max_bytes_per_origin`].
    #[error("origin would hold {would_hold} body bytes; at most {max}")]
    OverByteBudget {
        /// What the origin would hold with the entry.
        would_hold: usize,
        /// The budget.
        max: usize,
    },
    /// The entry would take the store past [`EntryStoreLimits::max_bytes`].
    #[error("the store holds the {max} body bytes it may")]
    StoreFull {
        /// The budget.
        max: usize,
    },
    /// A newer assertion of the entry is already held (last writer wins
    /// by `(era, revision)`).
    #[error("a newer assertion of this entry is held")]
    Stale,
    /// A `meta` entry for a metadata key the substrate reserves for local
    /// trust decisions (`intent`, `colocate-with`, `priority`, `owner`):
    /// a peer must not steer this node's admission or placement with it
    /// (`CapabilityAnnouncement::strip_reserved_metadata`, per entry).
    #[error("metadata key {0:?} is reserved for local use")]
    ReservedMetadata(String),
}

/// Whether `key` is a metadata key the substrate reserves for local
/// trust use, which no peer's entry may carry — the per-entry form of
/// `CapabilityAnnouncement::strip_reserved_metadata`.
pub fn is_reserved_metadata_key(key: &str) -> bool {
    use super::schema::AXIS_SCHEMA;
    AXIS_SCHEMA.metadata_reserved.contains(&key)
        || AXIS_SCHEMA
            .metadata_reserved_prefixes
            .iter()
            .any(|prefix| key.starts_with(prefix))
}

/// What [`EntryStore::upsert`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UpsertOutcome {
    /// A new entry.
    Added,
    /// A held entry was replaced (its body may be unchanged).
    Replaced,
}

/// What changed about one visible entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EntryChangeKind {
    /// It became visible.
    Added,
    /// Its body changed.
    Changed,
    /// It stopped being visible.
    Removed,
}

/// A per-entry watcher event (§9 "Watchers"). Produced when a rebuilt
/// union lands in the fold, so a consumer that reads the fold on the event
/// sees the change; an entry of an origin whose `node` entry is absent is
/// not visible, so it produces nothing until the `node` entry lands.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct EntryChange {
    /// The origin.
    pub origin: NodeId,
    /// The entry's kind.
    pub kind: EntryKind,
    /// The entry's id.
    pub id: String,
    /// What changed.
    pub change: EntryChangeKind,
}

/// Counters of an [`EntryStore`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct EntryStoreCounters {
    /// Entries added or replaced.
    pub upserts: u64,
    /// Entries removed by [`EntryStore::remove`] or expiry.
    pub removals: u64,
    /// Entries refused as invalid.
    pub refused_invalid: u64,
    /// Entries refused over a per-origin budget.
    pub refused_over_budget: u64,
    /// `meta` entries refused for a reserved key.
    pub refused_reserved: u64,
    /// Upserts older than the held assertion.
    pub stale: u64,
    /// Union rebuilds.
    pub rebuilds: u64,
    /// Unions whose expiry a refresh moved without a rebuild.
    pub renewals: u64,
    /// Unions the fold refused (its tag dictionary budget, or its expiry
    /// index full); the previous union stays.
    pub union_refusals: u64,
    /// Unions evicted from the fold (no `node` entry, or the origin was
    /// forgotten).
    pub evictions: u64,
}

/// What one [`EntryStore::flush`] did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct FlushReport {
    /// Origins whose union was rebuilt (installed, replaced or evicted).
    pub rebuilt: usize,
    /// Changed origins left for a later flush by the rebuild window.
    pub deferred: usize,
    /// Origins whose installed union only had its expiry moved.
    pub renewed: usize,
}

#[derive(Debug, Clone)]
struct HeldEntry {
    entry: CapabilityEntry,
    assertion: Assertion,
    fingerprint: u64,
    tags: usize,
    bytes: usize,
    /// Only on the `node` entry.
    owner: Option<VerifiedOwner>,
}

#[derive(Debug, Default)]
struct OriginEntries {
    entries: BTreeMap<(EntryKind, String), HeldEntry>,
    /// Entries of the origin this node refused (see [`EntryStore::refuse`]):
    /// while any is, the origin reads incomplete.
    refused: HashMap<(EntryKind, String), (u64, u32)>,
    tags: usize,
    bytes: usize,
    complete: bool,
    last_rebuild_ms: Option<u64>,
    /// What the fold shows: entry -> body fingerprint.
    visible: HashMap<(EntryKind, String), u64>,
    /// Whether this store's union is in the fold.
    installed: bool,
    /// The fold generation the union was last installed at: the store
    /// evicts only that entry, never one another path wrote since.
    installed_generation: u64,
}

impl OriginEntries {
    /// Every part of the current era held, and no entry of it refused
    /// here: only then is a miss evidence of absence (decision 2).
    fn is_complete(&self) -> bool {
        self.complete && self.refused.is_empty()
    }

    /// Nothing held, nothing installed and nothing visible.
    fn is_idle(&self) -> bool {
        self.entries.is_empty()
            && self.refused.is_empty()
            && !self.installed
            && self.visible.is_empty()
    }

    /// How long the origin's union lives from `now_secs` on: until the
    /// latest expiry of its entries, and at least a second.
    fn ttl_secs(&self, now_secs: u64) -> u32 {
        self.entries
            .values()
            .map(|held| held.assertion.expiry)
            .max()
            .map_or(1, |latest| {
                latest
                    .saturating_sub(now_secs)
                    .clamp(1, u64::from(u32::MAX)) as u32
            })
    }

    fn has_node(&self) -> bool {
        self.entries.contains_key(&(EntryKind::NODE, String::new()))
    }
}

fn fingerprint(bytes: &[u8]) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut h = std::collections::hash_map::DefaultHasher::new();
    bytes.hash(&mut h);
    h.finish()
}

/// Every entry this node holds for each origin's public stream (scope
/// 0), and the per-origin union it installs into a capability fold.
///
/// Sans-IO and single-threaded: the caller owns the clock (a
/// [`Now`]), the lock, and the order of calls. The intended driver (slice
/// 4) feeds it the part receiver's events — `EntryUpserted` through
/// [`CapabilityEntry::decode`] and [`Self::upsert`], `EntryRemoved`
/// through [`Self::remove`], `CompletenessChanged` through
/// [`Self::set_complete`], refreshes through [`Self::refresh`] — and calls
/// [`Self::flush`] whenever [`Self::next_flush_at`] says work is due.
///
/// # The union in the fold
///
/// An origin's entries reach fold consumers only through its union,
/// installed with [`Fold::apply`] as the `(class 0, origin)` membership —
/// the same key a whole-set announcement uses — at a generation one above
/// the one the fold holds. The union is installed only while the `node`
/// entry is held (the eligibility floor) and evicted when it goes. Its
/// TTL is the latest entry expiry. Its `incomplete` flag is the origin's
/// completeness. Its ownership projection is the `node` entry's verified
/// owner.
///
/// Slice 4 must keep the store and the fold in step on a revocation
/// floor raise: [`Self::retract_floored_ownership`] beside
/// `capability_bridge::retract_floored_ownership`, or the next rebuild
/// reinstalls the retracted projection.
#[derive(Debug, Default)]
pub struct EntryStore {
    limits: EntryStoreLimits,
    origins: HashMap<NodeId, OriginEntries>,
    /// The body bytes of all origins together.
    bytes: usize,
    /// The origins changed since their union was last rebuilt.
    dirty: HashSet<NodeId>,
    /// The origins whose entries a refresh extended since the last flush.
    /// One that is not also in `dirty` has the union it had: its fold
    /// entry is renewed in place.
    extended: HashSet<NodeId>,
    changes: Vec<EntryChange>,
    counters: EntryStoreCounters,
}

impl EntryStore {
    /// An empty store with the default limits.
    pub fn new() -> Self {
        Self::with_limits(EntryStoreLimits::DEFAULT)
    }

    /// An empty store with `limits`.
    pub fn with_limits(limits: EntryStoreLimits) -> Self {
        Self {
            limits,
            origins: HashMap::new(),
            bytes: 0,
            dirty: HashSet::new(),
            extended: HashSet::new(),
            changes: Vec::new(),
            counters: EntryStoreCounters::default(),
        }
    }

    /// The store's limits.
    pub fn limits(&self) -> EntryStoreLimits {
        self.limits
    }

    /// The counters.
    pub fn counters(&self) -> EntryStoreCounters {
        self.counters
    }

    /// The body bytes held, over every origin (what the per-origin budget
    /// [`EntryStoreLimits::max_bytes_per_origin`] charges).
    pub fn total_bytes(&self) -> usize {
        self.bytes
    }

    /// The same for one origin.
    pub fn bytes_of(&self, origin: NodeId) -> usize {
        self.origins.get(&origin).map_or(0, |state| state.bytes)
    }

    /// Add or replace one entry of `origin`, asserted at `assertion`.
    ///
    /// `owner` is the ownership projection of a `node` entry, from
    /// `verify_node_entry_owner`; it is ignored on every other kind.
    ///
    /// Refusals are per entry (rule 8): an invalid entry, one older than
    /// the held assertion, or one that would take the origin past a
    /// budget is refused alone and counted, and the origin's other
    /// entries stay. Every refusal but [`EntryRefusal::Stale`] is
    /// [`Self::refuse`]: the entry's previous assertion, which its origin
    /// has superseded, leaves — the store never shows an assertion the
    /// origin has replaced — and the origin reads incomplete while the
    /// refusal stands.
    ///
    /// The store holds OTHER origins' entries (the local node indexes its
    /// own set directly), so the receive-side metadata filter runs here,
    /// per entry (§9): a `meta` entry for a reserved key
    /// ([`is_reserved_metadata_key`]) is refused, and a tool's reserved
    /// `tool::<id>::*` keys, if any are ever reserved, are dropped.
    pub fn upsert(
        &mut self,
        origin: NodeId,
        entry: CapabilityEntry,
        assertion: Assertion,
        owner: Option<VerifiedOwner>,
    ) -> Result<UpsertOutcome, EntryRefusal> {
        self.upsert_within(origin, entry, assertion, owner, usize::MAX)
    }

    /// [`Self::upsert`] where `origin` may have `most` bytes at present, for
    /// a reason of the caller's. What it holds stays, and nothing larger comes
    /// in, as with [`EntryStoreLimits::max_bytes`].
    pub fn upsert_within(
        &mut self,
        origin: NodeId,
        mut entry: CapabilityEntry,
        assertion: Assertion,
        owner: Option<VerifiedOwner>,
        most: usize,
    ) -> Result<UpsertOutcome, EntryRefusal> {
        let key = (entry.kind, entry.id.clone());
        // Last writer wins first: an older assertion refuses nothing.
        let at = (assertion.era, assertion.revision);
        let held_at = self.origins.get(&origin).and_then(|state| {
            let held = state
                .entries
                .get(&key)
                .map(|held| (held.assertion.era, held.assertion.revision));
            held.max(state.refused.get(&key).copied())
        });
        if held_at.is_some_and(|held| at < held) {
            self.counters.stale += 1;
            return Err(EntryRefusal::Stale);
        }
        if let Err(e) = entry.validate() {
            self.counters.refused_invalid += 1;
            self.refuse(origin, key.0, &key.1, at);
            return Err(EntryRefusal::Invalid(e));
        }
        match &mut entry.body {
            EntryBody::Meta(_) if is_reserved_metadata_key(&entry.id) => {
                self.counters.refused_reserved += 1;
                self.refuse(origin, key.0, &key.1, at);
                return Err(EntryRefusal::ReservedMetadata(entry.id));
            }
            EntryBody::Tool(tool) => {
                let id = &entry.id;
                tool.metadata.retain(|suffix, _| {
                    !is_reserved_metadata_key(&format!("tool::{id}::{suffix}"))
                });
            }
            _ => {}
        }
        let body = entry.encode_body();
        let tags = entry.tag_count();
        let bytes = body.len();
        let limits = self.limits;
        let state = self.origins.entry(origin).or_default();
        let (old_tags, old_bytes) = state
            .entries
            .get(&key)
            .map_or((0, 0), |held| (held.tags, held.bytes));
        let would_tags = state.tags - old_tags + tags;
        let would_bytes = state.bytes - old_bytes + bytes;
        let refusal = if would_tags > limits.max_tags_per_origin {
            Some(EntryRefusal::OverTagBudget {
                would_hold: would_tags,
                max: limits.max_tags_per_origin,
            })
        } else if would_bytes > limits.max_bytes_per_origin {
            Some(EntryRefusal::OverByteBudget {
                would_hold: would_bytes,
                max: limits.max_bytes_per_origin,
            })
        } else if bytes > old_bytes && would_bytes > most {
            Some(EntryRefusal::StoreFull { max: most })
        } else if bytes > old_bytes && self.bytes - old_bytes + bytes > limits.max_bytes {
            Some(EntryRefusal::StoreFull {
                max: limits.max_bytes,
            })
        } else {
            None
        };
        if let Some(refusal) = refusal {
            self.counters.refused_over_budget += 1;
            self.refuse(origin, key.0, &key.1, at);
            return Err(refusal);
        }
        let owner = if entry.kind == EntryKind::NODE {
            owner
        } else {
            None
        };
        let held = HeldEntry {
            entry,
            assertion,
            fingerprint: fingerprint(&body),
            tags,
            bytes,
            owner,
        };
        state.refused.remove(&key);
        let outcome = match state.entries.insert(key, held) {
            Some(_) => UpsertOutcome::Replaced,
            None => UpsertOutcome::Added,
        };
        state.tags = would_tags;
        state.bytes = would_bytes;
        self.bytes = self.bytes - old_bytes + bytes;
        self.dirty.insert(origin);
        self.counters.upserts += 1;
        Ok(outcome)
    }

    /// This node refused the origin's assertion of `(kind, id)` at `at`
    /// (`(era, revision)`)
    /// — the store's own refusals above, or the caller's (a body that
    /// does not decode as its kind, a `tags`/`heat` entry over the
    /// blob-heat cap). The superseded version held, if any, leaves (the
    /// store never shows an assertion the origin replaced), and the
    /// origin reads incomplete (decision 2: what the origin asserts here
    /// is unknown, so a miss is no evidence) until the entry is accepted,
    /// removed ([`Self::remove`]: a tombstone, the era sweep, its
    /// expiry), or the origin forgotten. Returns whether anything
    /// changed.
    pub fn refuse(&mut self, origin: NodeId, kind: EntryKind, id: &str, at: (u64, u32)) -> bool {
        let state = self.origins.entry(origin).or_default();
        let key = (kind, id.to_owned());
        let mut changed = false;
        if let Some(old) = state.entries.remove(&key) {
            state.tags -= old.tags;
            state.bytes -= old.bytes;
            self.bytes -= old.bytes;
            self.counters.removals += 1;
            changed = true;
        }
        changed |= state.refused.insert(key, at) != Some(at);
        if changed {
            self.dirty.insert(origin);
        }
        changed
    }

    /// Remove entry `(kind, id)` of `origin` (a tombstone, an era sweep or
    /// an expiry in the part receiver), and any refusal of it: the origin
    /// no longer asserts it. `true` if it was held or refused.
    pub fn remove(&mut self, origin: NodeId, kind: EntryKind, id: &str) -> bool {
        let Some(state) = self.origins.get_mut(&origin) else {
            return false;
        };
        let key = (kind, id.to_owned());
        let refused = state.refused.remove(&key).is_some();
        if refused {
            self.dirty.insert(origin);
        }
        let Some(old) = state.entries.remove(&key) else {
            return refused;
        };
        state.tags -= old.tags;
        state.bytes -= old.bytes;
        self.bytes -= old.bytes;
        self.dirty.insert(origin);
        self.counters.removals += 1;
        true
    }

    /// Another path removed `origin`'s union from the fold: the failure
    /// detector's verdict on the origin's session evicts every fold entry
    /// of the node. Record that the union is no longer installed and report
    /// its visible entries removed, but keep every entry held: they are the
    /// origin's own signed, unexpired claims, and [`Self::revive`]
    /// reinstalls them when the origin proves itself alive again.
    ///
    /// Returns whether the union had been installed.
    pub fn note_union_evicted(&mut self, origin: NodeId) -> bool {
        let Some(state) = self.origins.get_mut(&origin) else {
            return false;
        };
        let was_installed = state.installed;
        state.installed = false;
        let mut removed: Vec<EntryChange> = state
            .visible
            .keys()
            .map(|key| EntryChange {
                origin,
                kind: key.0,
                id: key.1.clone(),
                change: EntryChangeKind::Removed,
            })
            .collect();
        removed.sort_by(|a, b| (a.kind, &a.id).cmp(&(b.kind, &b.id)));
        state.visible.clear();
        self.changes.extend(removed);
        was_installed
    }

    /// Rebuild and reinstall `origin`'s union from what is held, at the
    /// next [`Self::flush`] its rebuild window allows. Returns whether any
    /// entry of the origin is held.
    pub fn revive(&mut self, origin: NodeId) -> bool {
        match self.origins.get_mut(&origin) {
            Some(state) if !state.entries.is_empty() => {
                self.dirty.insert(origin);
                true
            }
            _ => false,
        }
    }

    /// Record whether the receiver holds every part of `origin`'s current
    /// era and revisions.
    pub fn set_complete(&mut self, origin: NodeId, complete: bool) {
        let state = self.origins.entry(origin).or_default();
        if state.complete != complete {
            state.complete = complete;
            self.dirty.insert(origin);
        }
    }

    /// A refresh (§5): extend to `expiry` every entry of `origin` asserted
    /// in `era` at or below `revision`. Returns how many were extended.
    pub fn refresh(&mut self, origin: NodeId, era: u64, revision: u32, expiry: u64) -> usize {
        let Some(state) = self.origins.get_mut(&origin) else {
            return 0;
        };
        let mut extended = 0;
        for held in state.entries.values_mut() {
            if held.assertion.era == era
                && held.assertion.revision <= revision
                && held.assertion.expiry < expiry
            {
                held.assertion.expiry = expiry;
                extended += 1;
            }
        }
        if extended > 0 {
            self.extended.insert(origin);
        }
        extended
    }

    /// Remove every entry whose expiry is at or before `now_unix_secs`.
    /// Returns how many were removed.
    pub fn expire(&mut self, now_unix_secs: u64) -> usize {
        let mut removed = 0;
        for (&origin, state) in &mut self.origins {
            let before = state.entries.len();
            let mut freed_tags = 0;
            let mut freed_bytes = 0;
            state.entries.retain(|_, held| {
                let live = held.assertion.expiry > now_unix_secs;
                if !live {
                    freed_tags += held.tags;
                    freed_bytes += held.bytes;
                }
                live
            });
            let gone = before - state.entries.len();
            if gone > 0 {
                state.tags -= freed_tags;
                state.bytes -= freed_bytes;
                self.bytes -= freed_bytes;
                self.dirty.insert(origin);
                removed += gone;
            }
        }
        self.counters.removals += removed as u64;
        let dirty = &self.dirty;
        self.origins
            .retain(|origin, state| dirty.contains(origin) || !state.is_idle());
        removed
    }

    /// Drop everything held for `origin`; the next flush evicts its union
    /// and reports every visible entry `Removed`.
    pub fn forget_origin(&mut self, origin: NodeId) {
        if let Some(state) = self.origins.get_mut(&origin) {
            let dropped = state.entries.len() as u64;
            state.entries.clear();
            state.refused.clear();
            state.tags = 0;
            self.bytes -= state.bytes;
            state.bytes = 0;
            state.complete = false;
            self.dirty.insert(origin);
            self.counters.removals += dropped;
        }
    }

    /// Retract the ownership projection of `member`'s `node` entry if it
    /// came from a cert of `org` below `floor` — the store's half of a
    /// revocation floor raise (the fold's half is
    /// `capability_bridge::retract_floored_ownership`). Returns how many
    /// projections were retracted (0 or 1).
    pub fn retract_floored_ownership(
        &mut self,
        org: super::org::OrgId,
        member: &crate::adapter::net::identity::EntityId,
        floor: u32,
    ) -> usize {
        let Some(state) = self.origins.get_mut(&member.node_id()) else {
            return 0;
        };
        let Some(node) = state.entries.get_mut(&(EntryKind::NODE, String::new())) else {
            return 0;
        };
        match node.owner {
            Some(owner) if owner.org() == org && owner.generation() < floor => {
                node.owner = None;
                self.dirty.insert(member.node_id());
                1
            }
            _ => 0,
        }
    }

    /// The held entry `(kind, id)` of `origin`.
    pub fn entry(&self, origin: NodeId, kind: EntryKind, id: &str) -> Option<&CapabilityEntry> {
        self.origins
            .get(&origin)?
            .entries
            .get(&(kind, id.to_owned()))
            .map(|held| &held.entry)
    }

    /// The assertion of the held entry `(kind, id)` of `origin`.
    pub fn assertion(&self, origin: NodeId, kind: EntryKind, id: &str) -> Option<Assertion> {
        self.origins
            .get(&origin)?
            .entries
            .get(&(kind, id.to_owned()))
            .map(|held| held.assertion)
    }

    /// How many entries `origin` holds.
    pub fn entry_count(&self, origin: NodeId) -> usize {
        self.origins.get(&origin).map_or(0, |s| s.entries.len())
    }

    /// Whether `origin` is complete, if anything is known of it.
    pub fn is_complete(&self, origin: NodeId) -> Option<bool> {
        self.origins.get(&origin).map(OriginEntries::is_complete)
    }

    /// The union of `origin`'s held entries, whether or not it is
    /// installed.
    pub fn union(&self, origin: NodeId) -> Option<UnionView> {
        let state = self.origins.get(&origin)?;
        Some(union_of(state.entries.values().map(|held| &held.entry)))
    }

    /// The earliest monotonic millisecond at which [`Self::flush`] has
    /// work: `Some(0)` for a changed origin never rebuilt or one a refresh
    /// extended, the end of its rebuild window otherwise; `None` when
    /// nothing has changed.
    pub fn next_flush_at(&self) -> Option<u64> {
        if !self.extended.is_empty() {
            return Some(0);
        }
        self.dirty
            .iter()
            .filter_map(|origin| self.origins.get(origin))
            .map(|s| {
                s.last_rebuild_ms
                    .map_or(0, |last| last.saturating_add(self.limits.rebuild_window_ms))
            })
            .min()
    }

    /// Drain the per-entry change events.
    pub fn take_changes(&mut self) -> Vec<EntryChange> {
        std::mem::take(&mut self.changes)
    }

    /// Rebuild the union of every changed origin whose rebuild window has
    /// passed, and install it in `fold` (or evict it, when the origin has
    /// no `node` entry). An origin is rebuilt at most once per
    /// [`EntryStoreLimits::rebuild_window_ms`]; the first rebuild of a
    /// changed origin is immediate, so a positive query sees an origin's
    /// first entries without waiting.
    ///
    /// An origin that a refresh extended and nothing else changed is not
    /// rebuilt: its union stays as installed, and only its expiry moves.
    pub fn flush(&mut self, fold: &Fold<CapabilityFold>, now: Now) -> FlushReport {
        self.flush_due(fold, now).0
    }

    /// [`Self::flush`], with the origins whose union it rebuilt.
    pub(crate) fn flush_due(
        &mut self,
        fold: &Fold<CapabilityFold>,
        now: Now,
    ) -> (FlushReport, Vec<NodeId>) {
        let window = self.limits.rebuild_window_ms;
        let mut report = FlushReport::default();
        for origin in std::mem::take(&mut self.extended) {
            // A changed origin's rebuild takes the new expiry itself.
            if self.dirty.contains(&origin) {
                continue;
            }
            if self.renew(fold, origin, now) {
                report.renewed += 1;
            } else {
                self.dirty.insert(origin);
            }
        }
        let mut due: Vec<NodeId> = Vec::new();
        for origin in &self.dirty {
            let last_rebuild_ms = self.origins.get(origin).and_then(|s| s.last_rebuild_ms);
            match last_rebuild_ms {
                Some(last) if now.mono_ms < last.saturating_add(window) => report.deferred += 1,
                _ => due.push(*origin),
            }
        }
        due.sort_unstable();
        for &origin in &due {
            self.rebuild(fold, origin, now);
            report.rebuilt += 1;
            // An origin with nothing held, nothing installed and nothing
            // visible is forgotten. (`expire` forgets one that got there
            // without a rebuild.)
            if self
                .origins
                .get(&origin)
                .is_some_and(OriginEntries::is_idle)
            {
                self.origins.remove(&origin);
            }
        }
        (report, due)
    }

    /// Move the expiry of `origin`'s installed union to what its entries
    /// now assert. `false` when the fold no longer holds the union this
    /// store installed (it lapsed, or a whole-set entry took its place),
    /// which only a rebuild puts back.
    fn renew(&mut self, fold: &Fold<CapabilityFold>, origin: NodeId, now: Now) -> bool {
        let Some(state) = self.origins.get_mut(&origin) else {
            return true;
        };
        if !state.installed {
            return false;
        }
        let ttl = std::time::Duration::from_secs(u64::from(state.ttl_secs(now.unix_ms / 1_000)));
        match fold.renew(&(0, origin), origin, state.installed_generation, ttl) {
            Some(generation) => {
                state.installed_generation = generation;
                self.counters.renewals += 1;
                true
            }
            None => false,
        }
    }

    fn rebuild(&mut self, fold: &Fold<CapabilityFold>, origin: NodeId, now: Now) {
        self.dirty.remove(&origin);
        let Some(state) = self.origins.get_mut(&origin) else {
            return;
        };
        state.last_rebuild_ms = Some(now.mono_ms);
        self.counters.rebuilds += 1;

        let new_visible: HashMap<(EntryKind, String), u64> = if state.has_node() {
            let mut union = union_of(state.entries.values().map(|held| &held.entry));
            // The receive-side heat filter (§9), on the union because the
            // claim it checks (`causal:<hex>`, in `tags`/`causal`) and the
            // heat it gates (`tags`/`heat`) are different entries: applied
            // per entry, the outcome would depend on which landed first.
            strip_unclaimed_chain_heat(&mut union.caps);
            let node = union.node.clone().unwrap_or_default();
            let owner = state
                .entries
                .get(&(EntryKind::NODE, String::new()))
                .and_then(|held| held.owner);
            let membership = project_membership(
                &union.caps.tags,
                union.caps.metadata,
                node.node_fields(),
                owner,
                !state.is_complete(),
            );
            let now_secs = now.unix_ms / 1_000;
            let ttl = state.ttl_secs(now_secs);
            let generation = fold
                .with_state(|s| s.get(&(0, origin)).map(|e| e.generation))
                .map_or(1, |g| g.saturating_add(1));
            let ann = SignedAnnouncement::placeholder(
                CapabilityFold::KIND_ID,
                0,
                origin,
                generation,
                EnvelopeMeta {
                    announced_at: now.unix_ms.saturating_mul(1_000),
                    ttl_secs: Some(ttl),
                    flags: 0,
                },
                membership,
            );
            match fold.apply(ann) {
                Ok(ApplyOutcome::Inserted | ApplyOutcome::Replaced) => {
                    state.installed = true;
                    state.installed_generation = generation;
                    state
                        .entries
                        .iter()
                        .map(|(k, held)| (k.clone(), held.fingerprint))
                        .collect()
                }
                Ok(_) | Err(_) => {
                    // The previous union (if any) stays in the fold, so
                    // what is visible is unchanged.
                    self.counters.union_refusals += 1;
                    return;
                }
            }
        } else {
            if state.installed {
                // Only the union's own key, `(class 0, origin)`, and only
                // the generation this store installed: the origin's other
                // fold entries (class memberships published through the
                // fold subprotocol) are not this store's to remove, and
                // neither is a whole-set entry written over the union
                // since (review of #1615: `evict_node` dropped them all).
                let installed = state.installed_generation;
                fold.evict_key_if(
                    &(0, origin),
                    "capability entries: no node entry held",
                    |entry| entry.node_id == origin && entry.generation == installed,
                );
                state.installed = false;
                self.counters.evictions += 1;
            }
            HashMap::new()
        };

        let mut changes: Vec<EntryChange> = Vec::new();
        for (key, fp) in &new_visible {
            let change = match state.visible.get(key) {
                None => Some(EntryChangeKind::Added),
                Some(old) if old != fp => Some(EntryChangeKind::Changed),
                Some(_) => None,
            };
            if let Some(change) = change {
                changes.push(EntryChange {
                    origin,
                    kind: key.0,
                    id: key.1.clone(),
                    change,
                });
            }
        }
        for key in state.visible.keys() {
            if !new_visible.contains_key(key) {
                changes.push(EntryChange {
                    origin,
                    kind: key.0,
                    id: key.1.clone(),
                    change: EntryChangeKind::Removed,
                });
            }
        }
        changes.sort_by(|a, b| (a.kind, &a.id).cmp(&(b.kind, &b.id)));
        self.changes.extend(changes);
        state.visible = new_visible;
    }
}

#[cfg(test)]
#[path = "capability_entry_tests.rs"]
mod tests;
