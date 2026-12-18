// SPDX-License-Identifier: MIT OR Apache-2.0
//! What an nRPC service says about itself beyond its name
//! (`docs/internal/plans/NRPC_SERVICE_RETURN_TYPES_PLAN.md`).
//!
//! A service announces `nrpc:<service>` and nothing else unless it
//! declares a [`ServiceDescriptor`]. A descriptor is the provider's claim:
//! nothing here checks it against the handler.
//!
//! # On the wire
//!
//! Small, selectable facts are tags, so the existing tag index and filters
//! match them exactly:
//!
//! - `nrpc-contract:<service>=<contract>`, the version the provider chose;
//! - `nrpc-schema:<service>=<fingerprint>`, derived from what is declared
//!   ([`ServiceDescriptor::fingerprint`]).
//!
//! In the parts format both ride the service's own entry
//! (`ServiceBody` in [`super::capability_entry`]), and the receiver derives
//! the tags.
//!
//! Schemas and the codec name are metadata, as a tool's schemas are:
//! `nrpc::<service>::output_schema`, `::input_schema`, `::codec`. In the
//! parts format each is a `meta` entry of its own. A receiver with a small
//! entry budget (an embedded leaf holds 16 KiB) can therefore skip a schema
//! and still learn that the service exists and which contract it is on.
//!
//! A service that declares nothing announces exactly what it did before
//! this module existed.

use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::capability::CapabilitySet;
use super::capability_entry::{canonical_json, MAX_SERVICE_ID_LEN};
use super::fold::MAX_CAPABILITY_TAG_LEN;
use super::tag::Tag;

/// The longest schema a service may declare, in bytes of JSON text. A
/// `meta` entry this size fits every receiver profile that holds metadata
/// at all (a browser leaf takes entries up to 256 KiB).
pub const MAX_SERVICE_SCHEMA_BYTES: usize = 64 * 1024;

/// The longest contract version.
pub const MAX_SERVICE_CONTRACT_LEN: usize = 64;

/// The longest codec name.
pub const MAX_SERVICE_CODEC_LEN: usize = 32;

/// Hex digits in a schema fingerprint (128 bits).
pub const SERVICE_FINGERPRINT_HEX_LEN: usize = 32;

/// `nrpc-contract:<service>=<contract>`.
pub const CONTRACT_TAG_PREFIX: &str = "nrpc-contract:";

/// `nrpc-schema:<service>=<fingerprint>`.
pub const SCHEMA_TAG_PREFIX: &str = "nrpc-schema:";

/// The application status a provider answers with when it checks requests
/// against its description and one does not match. The handler did not run.
///
/// A provider only checks when it was built and registered to
/// (`service_validation`). The status is in the application band, which
/// applications also use, so the reply's body begins with
/// [`SCHEMA_VIOLATION_MARKER`] as well.
pub const NRPC_SCHEMA_REQUEST_REJECTED: u16 = 0x8002;

/// The application status a provider answers with when it checks its own
/// replies against its description and one does not match. The handler
/// ran; its reply was withheld. On a stream, the item was withheld and the
/// stream ended. This is the provider's fault, not the caller's.
pub const NRPC_SCHEMA_REPLY_INVALID: u16 = 0x8003;

/// How the body of a schema-violation reply begins, followed by `request`
/// or `reply`, `": "` and the detail. Together with the status it tells a
/// schema violation from an application's own use of that status.
///
/// It is in the body, not a header, for two reasons: a stream's terminal
/// frame carries a status and a body and no headers, and the body is the
/// part of an error every language binding hands its caller.
pub const SCHEMA_VIOLATION_MARKER: &str = "net-schema-violation:";

/// The request header a caller sets to be routed only to providers of the
/// service on one contract version ([`ServiceSelector::Contract`]).
pub const RPC_CONTRACT_HEADER: &str = "net-service-contract";

/// The request header a caller sets to be routed only to providers of the
/// service with one schema fingerprint
/// ([`ServiceSelector::SchemaFingerprint`]).
pub const RPC_SCHEMA_HEADER: &str = "net-service-schema";

/// How a `NoRoute` reason begins when providers of the service exist and
/// none matches the caller's [`ServiceSelector`]. It tells "nobody on this
/// contract" from "nobody serves this" in every binding, since the reason
/// travels in the error's text.
pub const SELECTOR_MISMATCH_REASON: &str = "no provider matches the selector";

/// The BLAKE3 `derive_key` context of [`ServiceDescriptor::fingerprint`].
const FINGERPRINT_CONTEXT: &str = "net-mesh nrpc service schema fingerprint v1";

/// What a service declares about itself. Every field is optional.
///
/// As JSON (the form the bindings and the shared vectors use) it is an
/// object of the declared fields; an undeclared field is absent.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ServiceDescriptor {
    /// JSON Schema (draft 2020-12) of the request body, as text.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_schema: Option<String>,
    /// JSON Schema (draft 2020-12) of the response body, as text. For a
    /// streaming service it describes one item, not the stream.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_schema: Option<String>,
    /// The codec the bodies travel in (`json`, `postcard`, `raw`, …). A
    /// JSON Schema describes the JSON form of a value, so a caller needs
    /// this to know whether the schema is what it will see on the wire.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub codec: Option<String>,
    /// A version of the service's contract, chosen by the provider. The
    /// selector to use when providers are written in more than one
    /// language: their derived schemas, and so their fingerprints, differ
    /// even when their types agree.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub contract: Option<String>,
}

/// Why a [`ServiceDescriptor`] cannot be announced.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ServiceDescriptorError {
    /// The service name cannot carry a descriptor.
    #[error("service name {0:?} cannot be described: it must be 1 to {MAX_SERVICE_ID_LEN} bytes and hold no '='")]
    BadService(String),
    /// A schema over [`MAX_SERVICE_SCHEMA_BYTES`].
    #[error("the {which} schema is {len} bytes; at most {max}")]
    SchemaTooLarge {
        /// `input` or `output`.
        which: &'static str,
        /// Its length.
        len: usize,
        /// The bound.
        max: usize,
    },
    /// A schema that is not JSON, or not a JSON Schema's shape (an object
    /// or a boolean).
    #[error("the {which} schema is not a JSON Schema: {reason}")]
    SchemaNotJson {
        /// `input` or `output`.
        which: &'static str,
        /// Why.
        reason: String,
    },
    /// A contract that is empty, over [`MAX_SERVICE_CONTRACT_LEN`], or
    /// holds a character other than `a-z`, `0-9`, `.`, `_` and `-`.
    #[error("contract {0:?} is not valid: 1 to {MAX_SERVICE_CONTRACT_LEN} of a-z, 0-9, '.', '_' and '-'")]
    BadContract(String),
    /// A codec name that is empty, over [`MAX_SERVICE_CODEC_LEN`], or holds
    /// a character other than `a-z`, `0-9`, `.`, `_`, `+` and `-`.
    #[error(
        "codec {0:?} is not valid: 1 to {MAX_SERVICE_CODEC_LEN} of a-z, 0-9, '.', '_', '+' and '-'"
    )]
    BadCodec(String),
    /// A selector tag that would not fit a capability tag.
    #[error("service name {service:?} is too long to carry a {what}: its tag would be {len} bytes; at most {max}")]
    TagTooLong {
        /// The service.
        service: String,
        /// `contract` or `schema fingerprint`.
        what: &'static str,
        /// The tag's length.
        len: usize,
        /// The bound.
        max: usize,
    },
}

impl ServiceDescriptor {
    /// An empty descriptor.
    pub fn new() -> Self {
        Self::default()
    }

    /// Declare the request schema.
    pub fn with_input_schema(mut self, schema: impl Into<String>) -> Self {
        self.input_schema = Some(schema.into());
        self
    }

    /// Declare the response schema.
    pub fn with_output_schema(mut self, schema: impl Into<String>) -> Self {
        self.output_schema = Some(schema.into());
        self
    }

    /// Declare the codec.
    pub fn with_codec(mut self, codec: impl Into<String>) -> Self {
        self.codec = Some(codec.into());
        self
    }

    /// Declare the contract version.
    pub fn with_contract(mut self, contract: impl Into<String>) -> Self {
        self.contract = Some(contract.into());
        self
    }

    /// `true` when nothing is declared.
    pub fn is_empty(&self) -> bool {
        self.input_schema.is_none()
            && self.output_schema.is_none()
            && self.codec.is_none()
            && self.contract.is_none()
    }

    /// The metadata key of `service`'s request schema.
    pub fn input_schema_metadata_key(service: &str) -> String {
        format!("nrpc::{service}::input_schema")
    }

    /// The metadata key of `service`'s response schema.
    pub fn output_schema_metadata_key(service: &str) -> String {
        format!("nrpc::{service}::output_schema")
    }

    /// The metadata key of `service`'s codec name.
    pub fn codec_metadata_key(service: &str) -> String {
        format!("nrpc::{service}::codec")
    }

    /// The tag a provider of `service` on `contract` carries.
    pub fn contract_tag(service: &str, contract: &str) -> String {
        format!("{CONTRACT_TAG_PREFIX}{service}={contract}")
    }

    /// The tag a provider of `service` with schema `fingerprint` carries.
    pub fn schema_tag(service: &str, fingerprint: &str) -> String {
        format!("{SCHEMA_TAG_PREFIX}{service}={fingerprint}")
    }

    /// Check that `service` can announce this descriptor: each field is
    /// well formed and in bounds, and the selector tags fit.
    pub fn validate(&self, service: &str) -> Result<(), ServiceDescriptorError> {
        if !is_describable_service(service) {
            return Err(ServiceDescriptorError::BadService(service.to_owned()));
        }
        for (which, schema) in [
            ("input", &self.input_schema),
            ("output", &self.output_schema),
        ] {
            if let Some(schema) = schema {
                parse_schema(which, schema)?;
            }
        }
        if let Some(codec) = &self.codec {
            if !is_valid_codec(codec) {
                return Err(ServiceDescriptorError::BadCodec(codec.clone()));
            }
        }
        let mut tags = Vec::new();
        if let Some(contract) = &self.contract {
            if !is_valid_contract(contract) {
                return Err(ServiceDescriptorError::BadContract(contract.clone()));
            }
            tags.push(("contract", Self::contract_tag(service, contract)));
        }
        if let Some(fingerprint) = self.fingerprint() {
            tags.push((
                "schema fingerprint",
                Self::schema_tag(service, &fingerprint),
            ));
        }
        for (what, tag) in tags {
            if tag.len() > MAX_CAPABILITY_TAG_LEN {
                return Err(ServiceDescriptorError::TagTooLong {
                    service: service.to_owned(),
                    what,
                    len: tag.len(),
                    max: MAX_CAPABILITY_TAG_LEN,
                });
            }
        }
        Ok(())
    }

    /// The fingerprint of what this descriptor says about the bodies: its
    /// schemas and its codec. `None` when it declares none of them (the
    /// contract is not part of it: it is a label, selected on its own).
    ///
    /// Taken over a canonical form, so two descriptors that differ only in
    /// the whitespace or key order of their schema text agree. A schema
    /// that is not JSON is hashed as the text it is; [`Self::validate`]
    /// refuses to announce one.
    pub fn fingerprint(&self) -> Option<String> {
        if self.input_schema.is_none() && self.output_schema.is_none() && self.codec.is_none() {
            return None;
        }
        let as_value = |text: &String| {
            serde_json::from_str::<Value>(text).unwrap_or_else(|_| Value::String(text.clone()))
        };
        let mut form = serde_json::Map::new();
        if let Some(codec) = &self.codec {
            form.insert("codec".into(), Value::String(codec.clone()));
        }
        if let Some(schema) = &self.input_schema {
            form.insert("input_schema".into(), as_value(schema));
        }
        if let Some(schema) = &self.output_schema {
            form.insert("output_schema".into(), as_value(schema));
        }
        let canonical = canonical_json(&Value::Object(form));
        let digest = blake3::derive_key(FINGERPRINT_CONTEXT, canonical.as_bytes());
        Some(hex::encode(&digest[..SERVICE_FINGERPRINT_HEX_LEN / 2]))
    }

    /// `caps` with `service` described: its schemas and codec as metadata,
    /// its contract and fingerprint as tags. Writes over whatever `caps`
    /// already said about `service`, so a registration is authoritative
    /// over anything left in a caller's baseline.
    ///
    /// The descriptor must have passed [`Self::validate`].
    ///
    /// [`Self::clear`] is the inverse.
    pub fn apply(&self, service: &str, mut caps: CapabilitySet) -> CapabilitySet {
        caps = Self::clear(service, caps);
        for (key, value) in [
            (Self::input_schema_metadata_key(service), &self.input_schema),
            (
                Self::output_schema_metadata_key(service),
                &self.output_schema,
            ),
            (Self::codec_metadata_key(service), &self.codec),
        ] {
            if let Some(value) = value {
                caps.metadata.insert(key, value.clone());
            }
        }
        if let Some(contract) = &self.contract {
            caps = caps.add_tag(Self::contract_tag(service, contract));
        }
        if let Some(fingerprint) = self.fingerprint() {
            caps = caps.add_tag(Self::schema_tag(service, &fingerprint));
        }
        caps
    }

    /// `caps` with everything it says about `service`'s descriptor removed:
    /// its three metadata keys and its selector tags. The `nrpc:` tag
    /// itself is left.
    pub fn clear(service: &str, mut caps: CapabilitySet) -> CapabilitySet {
        for key in [
            Self::input_schema_metadata_key(service),
            Self::output_schema_metadata_key(service),
            Self::codec_metadata_key(service),
        ] {
            caps.metadata.remove(&key);
        }
        caps.tags.retain(|tag| {
            let Tag::Legacy(rendered) = tag else {
                return true;
            };
            selector_of(rendered).is_none_or(|(_, named, _)| named != service)
        });
        caps
    }
}

/// Which selector a tag is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Selector {
    /// `nrpc-contract:`.
    Contract,
    /// `nrpc-schema:`.
    Schema,
}

/// `(selector, service, value)` when `rendered` is a well-formed selector
/// tag: a describable service name, and a value valid for its selector.
pub(crate) fn selector_of(rendered: &str) -> Option<(Selector, &str, &str)> {
    let (selector, rest) = if let Some(rest) = rendered.strip_prefix(CONTRACT_TAG_PREFIX) {
        (Selector::Contract, rest)
    } else {
        (Selector::Schema, rendered.strip_prefix(SCHEMA_TAG_PREFIX)?)
    };
    let (service, value) = rest.split_once('=')?;
    let valid = match selector {
        Selector::Contract => is_valid_contract(value),
        Selector::Schema => is_valid_fingerprint(value),
    };
    (is_describable_service(service) && valid).then_some((selector, service, value))
}

/// A service name a selector tag can name: not empty, within the entry
/// format's bound, and with no `=`, which ends the name in the tag.
fn is_describable_service(service: &str) -> bool {
    !service.is_empty() && service.len() <= MAX_SERVICE_ID_LEN && !service.contains('=')
}

/// Which providers of a service a service-name call may be routed to:
/// those that announce one contract version, or one schema fingerprint.
///
/// A selector is an exact match on what a provider announced
/// ([`ServiceDescriptor::contract_tag`], [`ServiceDescriptor::schema_tag`]).
/// Nothing is compared structurally: two providers whose schemas differ by
/// one optional field have different fingerprints.
///
/// A caller sets it as a request header ([`Self::header`]), beside
/// `net-where`. Routing reads it back and keeps only the providers that
/// match; a call with no selector is routed exactly as before. Like all
/// discovery it reflects what this node has heard, not a guarantee about
/// the provider at the moment of the call.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum ServiceSelector {
    /// Providers on this contract version.
    Contract(String),
    /// Providers that announce this schema fingerprint.
    SchemaFingerprint(String),
}

/// A value that cannot be a selector: no provider could announce it.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("`{value}` is not a {what}")]
pub struct BadServiceSelector {
    /// What the value was meant to be.
    pub what: &'static str,
    /// The value.
    pub value: String,
}

impl ServiceSelector {
    /// Providers on `contract`. Refused when no provider could declare it
    /// (1 to 64 of `a-z`, `0-9`, `.`, `_`, `-`).
    pub fn contract(contract: impl Into<String>) -> Result<Self, BadServiceSelector> {
        let contract = contract.into();
        if is_valid_contract(&contract) {
            Ok(Self::Contract(contract))
        } else {
            Err(BadServiceSelector {
                what: "contract version",
                value: contract,
            })
        }
    }

    /// Providers that announce `fingerprint`. Refused when it is not the
    /// shape [`ServiceDescriptor::fingerprint`] produces.
    pub fn schema_fingerprint(fingerprint: impl Into<String>) -> Result<Self, BadServiceSelector> {
        let fingerprint = fingerprint.into();
        if is_valid_fingerprint(&fingerprint) {
            Ok(Self::SchemaFingerprint(fingerprint))
        } else {
            Err(BadServiceSelector {
                what: "schema fingerprint",
                value: fingerprint,
            })
        }
    }

    /// The tag a provider of `service` that matches carries.
    pub fn tag(&self, service: &str) -> String {
        match self {
            Self::Contract(contract) => ServiceDescriptor::contract_tag(service, contract),
            Self::SchemaFingerprint(fingerprint) => {
                ServiceDescriptor::schema_tag(service, fingerprint)
            }
        }
    }

    /// The request header that carries this selector.
    pub fn header(&self) -> (String, Vec<u8>) {
        match self {
            Self::Contract(contract) => (RPC_CONTRACT_HEADER.to_owned(), contract.clone().into()),
            Self::SchemaFingerprint(fingerprint) => {
                (RPC_SCHEMA_HEADER.to_owned(), fingerprint.clone().into())
            }
        }
    }

    /// The selectors a request's headers carry. Every one must match.
    ///
    /// A value no provider could announce is kept as it is, so it matches
    /// nobody: a selector that cannot be read is never treated as absent.
    pub fn from_headers(headers: &[(String, Vec<u8>)]) -> Vec<Self> {
        headers
            .iter()
            .filter_map(|(name, value)| {
                let value = String::from_utf8_lossy(value).into_owned();
                match name.as_str() {
                    RPC_CONTRACT_HEADER => Some(Self::Contract(value)),
                    RPC_SCHEMA_HEADER => Some(Self::SchemaFingerprint(value)),
                    _ => None,
                }
            })
            .collect()
    }
}

impl std::fmt::Display for ServiceSelector {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Contract(contract) => write!(f, "contract `{contract}`"),
            Self::SchemaFingerprint(fingerprint) => write!(f, "schema fingerprint `{fingerprint}`"),
        }
    }
}

/// Whether `contract` is a valid contract version.
pub fn is_valid_contract(contract: &str) -> bool {
    !contract.is_empty()
        && contract.len() <= MAX_SERVICE_CONTRACT_LEN
        && contract
            .bytes()
            .all(|b| matches!(b, b'a'..=b'z' | b'0'..=b'9' | b'.' | b'_' | b'-'))
}

/// Whether `fingerprint` has the shape [`ServiceDescriptor::fingerprint`]
/// produces.
pub fn is_valid_fingerprint(fingerprint: &str) -> bool {
    fingerprint.len() == SERVICE_FINGERPRINT_HEX_LEN
        && fingerprint
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// Whether `codec` is a name a service may declare: 1 to
/// [`MAX_SERVICE_CODEC_LEN`] of `a-z`, `0-9`, `.`, `_`, `+`, `-`.
pub fn is_valid_codec(codec: &str) -> bool {
    !codec.is_empty()
        && codec.len() <= MAX_SERVICE_CODEC_LEN
        && codec
            .bytes()
            .all(|b| matches!(b, b'a'..=b'z' | b'0'..=b'9' | b'.' | b'_' | b'+' | b'-'))
}

fn parse_schema(which: &'static str, schema: &str) -> Result<Value, ServiceDescriptorError> {
    if schema.len() > MAX_SERVICE_SCHEMA_BYTES {
        return Err(ServiceDescriptorError::SchemaTooLarge {
            which,
            len: schema.len(),
            max: MAX_SERVICE_SCHEMA_BYTES,
        });
    }
    let value: Value =
        serde_json::from_str(schema).map_err(|e| ServiceDescriptorError::SchemaNotJson {
            which,
            reason: e.to_string(),
        })?;
    if !matches!(value, Value::Object(_) | Value::Bool(_)) {
        return Err(ServiceDescriptorError::SchemaNotJson {
            which,
            reason: "a JSON Schema is an object or a boolean".into(),
        });
    }
    Ok(value)
}

/// What a provider announced about one of its services, read back from its
/// capability set. A claim: the fields are as the provider sent them.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AnnouncedService {
    /// The request schema.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_schema: Option<String>,
    /// The response schema.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_schema: Option<String>,
    /// The codec name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub codec: Option<String>,
    /// The contract version.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub contract: Option<String>,
    /// The schema fingerprint the provider announced.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fingerprint: Option<String>,
}

impl AnnouncedService {
    /// What `caps` says about `service`, or `None` when it does not
    /// announce the service at all. A service announced with no descriptor
    /// reads back as the default value.
    pub fn read(service: &str, caps: &CapabilitySet) -> Option<Self> {
        if !caps.has_tag(&format!("nrpc:{service}")) {
            return None;
        }
        let meta = |key: String| caps.metadata.get(&key).cloned();
        let mut out = Self {
            input_schema: meta(ServiceDescriptor::input_schema_metadata_key(service)),
            output_schema: meta(ServiceDescriptor::output_schema_metadata_key(service)),
            // The codec is a metadata value, and a provider that does not
            // go through `ServiceDescriptor::validate` can announce any
            // string there. One no provider could declare is not reported:
            // a reader would otherwise hand a peer's arbitrary text to
            // whatever prints, logs or generates code from it. The
            // fingerprint then no longer matches, so the description reads
            // as not whole and nothing is built from it.
            codec: meta(ServiceDescriptor::codec_metadata_key(service))
                .filter(|codec| is_valid_codec(codec)),
            contract: None,
            fingerprint: None,
        };
        // A provider that announces two values for one selector has not
        // said which it means; the smaller is taken so every reader agrees.
        let mut selectors: Vec<(Selector, &str)> = caps
            .tags
            .iter()
            .filter_map(|tag| match tag {
                Tag::Legacy(rendered) => selector_of(rendered),
                _ => None,
            })
            .filter(|(_, named, _)| *named == service)
            .map(|(selector, _, value)| (selector, value))
            .collect();
        selectors.sort_unstable_by(|a, b| b.1.cmp(a.1));
        for (selector, value) in selectors {
            match selector {
                Selector::Contract => out.contract = Some(value.to_owned()),
                Selector::Schema => out.fingerprint = Some(value.to_owned()),
            }
        }
        Some(out)
    }

    /// Every service `caps` announces, by name, with what it declares.
    pub fn read_all(caps: &CapabilitySet) -> Vec<(String, Self)> {
        let mut names: Vec<&str> = caps
            .tags
            .iter()
            .filter_map(|tag| match tag {
                Tag::Legacy(rendered) => rendered.strip_prefix("nrpc:"),
                _ => None,
            })
            .filter(|name| !name.is_empty())
            .collect();
        names.sort_unstable();
        names
            .into_iter()
            .filter_map(|name| Some((name.to_owned(), Self::read(name, caps)?)))
            .collect()
    }

    /// `true` when the provider declared nothing beyond the service's name.
    pub fn is_empty(&self) -> bool {
        *self == Self::default()
    }

    /// Whether the announced fingerprint is the one the announced schemas
    /// and codec produce. `false` means the provider's announcement is
    /// inconsistent, or only part of it has arrived (schemas travel apart
    /// from the service's own entry).
    pub fn fingerprint_matches(&self) -> bool {
        let declared = ServiceDescriptor {
            input_schema: self.input_schema.clone(),
            output_schema: self.output_schema.clone(),
            codec: self.codec.clone(),
            contract: None,
        };
        declared.fingerprint() == self.fingerprint
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const REPLY: &str = r#"{"type":"object","properties":{"summary":{"type":"string"}}}"#;

    fn described() -> ServiceDescriptor {
        ServiceDescriptor::new()
            .with_output_schema(REPLY)
            .with_input_schema(r#"{"type":"string"}"#)
            .with_codec("json")
            .with_contract("2")
    }

    /// Opt-in means opt-in: a service that declares nothing adds nothing.
    #[test]
    fn an_empty_descriptor_changes_nothing() {
        let caps = CapabilitySet::new().add_tag("nrpc:summarize");
        let descriptor = ServiceDescriptor::new();
        assert!(descriptor.is_empty());
        assert_eq!(descriptor.fingerprint(), None);
        descriptor.validate("summarize").expect("valid");
        assert_eq!(descriptor.apply("summarize", caps.clone()), caps);
        assert_eq!(
            AnnouncedService::read("summarize", &caps),
            Some(AnnouncedService::default())
        );
    }

    #[test]
    fn a_descriptor_reads_back_as_announced() {
        let descriptor = described();
        descriptor.validate("summarize").expect("valid");
        let caps = descriptor.apply("summarize", CapabilitySet::new().add_tag("nrpc:summarize"));
        let read = AnnouncedService::read("summarize", &caps).expect("announced");
        assert_eq!(read.output_schema.as_deref(), Some(REPLY));
        assert_eq!(read.codec.as_deref(), Some("json"));
        assert_eq!(read.contract.as_deref(), Some("2"));
        assert_eq!(read.fingerprint, descriptor.fingerprint());
        assert!(read.fingerprint_matches());
        assert!(caps.has_tag("nrpc-contract:summarize=2"));
    }

    #[test]
    fn every_announced_service_is_listed_with_what_it_declares() {
        let caps = CapabilitySet::new()
            .add_tag("nrpc:plain")
            .add_tag("nrpc:summarize")
            .add_tag("hardware.gpu");
        let caps = described().apply("summarize", caps);
        let all = AnnouncedService::read_all(&caps);
        let names: Vec<&str> = all.iter().map(|(name, _)| name.as_str()).collect();
        assert_eq!(names, ["plain", "summarize"]);
        assert!(all[0].1.is_empty());
        assert_eq!(all[1].1.contract.as_deref(), Some("2"));
    }

    /// A service the set does not announce has no descriptor, whatever
    /// metadata is lying around.
    #[test]
    fn an_unannounced_service_reads_as_absent() {
        let caps = described().apply("summarize", CapabilitySet::new());
        assert_eq!(AnnouncedService::read("summarize", &caps), None);
    }

    /// One service's descriptor is not another's: `summarize` must not read
    /// `summarize.v2`'s, though one name is a prefix of the other.
    #[test]
    fn a_descriptor_belongs_to_exactly_its_service() {
        let caps = CapabilitySet::new()
            .add_tag("nrpc:summarize")
            .add_tag("nrpc:summarize.v2");
        let caps = described().apply("summarize.v2", caps);
        assert_eq!(
            AnnouncedService::read("summarize", &caps),
            Some(AnnouncedService::default())
        );
        assert!(!AnnouncedService::read("summarize.v2", &caps)
            .expect("announced")
            .is_empty());
    }

    /// Re-describing replaces: nothing of the old declaration survives.
    #[test]
    fn applying_again_replaces_the_previous_declaration() {
        let caps = described().apply("summarize", CapabilitySet::new().add_tag("nrpc:summarize"));
        let next = ServiceDescriptor::new().with_contract("3");
        let caps = next.apply("summarize", caps);
        let read = AnnouncedService::read("summarize", &caps).expect("announced");
        assert_eq!(
            read,
            AnnouncedService {
                contract: Some("3".into()),
                ..AnnouncedService::default()
            }
        );
        assert!(!caps.has_tag("nrpc-contract:summarize=2"));
    }

    /// The fingerprint is of the schema, not of its text: whitespace and
    /// key order do not move it, and a real difference does.
    #[test]
    fn the_fingerprint_follows_the_schema_not_its_text() {
        let a = ServiceDescriptor::new().with_output_schema(r#"{"type":"object","title":"R"}"#);
        let b = ServiceDescriptor::new()
            .with_output_schema("{ \"title\" : \"R\",\n  \"type\" : \"object\" }");
        let c = ServiceDescriptor::new().with_output_schema(r#"{"type":"array","title":"R"}"#);
        assert_eq!(a.fingerprint(), b.fingerprint());
        assert_ne!(a.fingerprint(), c.fingerprint());
        // Which body a schema describes matters, and so does the codec.
        let as_input =
            ServiceDescriptor::new().with_input_schema(r#"{"type":"object","title":"R"}"#);
        assert_ne!(a.fingerprint(), as_input.fingerprint());
        assert_ne!(a.fingerprint(), a.clone().with_codec("json").fingerprint());
        // The contract is a label, not part of the schema.
        assert_eq!(a.fingerprint(), a.clone().with_contract("9").fingerprint());
        assert!(is_valid_fingerprint(&a.fingerprint().expect("declared")));
    }

    /// Pinned: every binding reaches this through the core, and a caller
    /// may hold a fingerprint across releases.
    #[test]
    fn the_fingerprint_is_stable() {
        assert_eq!(
            described().fingerprint().as_deref(),
            Some("89ae0c161751acf0b92b5fd71733e419")
        );
    }

    #[test]
    fn what_cannot_be_announced_is_refused() {
        let service = "summarize";
        let big = format!(
            r#"{{"description":"{}"}}"#,
            "x".repeat(MAX_SERVICE_SCHEMA_BYTES)
        );
        assert!(matches!(
            ServiceDescriptor::new()
                .with_output_schema(big)
                .validate(service),
            Err(ServiceDescriptorError::SchemaTooLarge {
                which: "output",
                ..
            })
        ));
        for not_a_schema in ["{", "[1]", "\"string\"", "7"] {
            assert!(
                matches!(
                    ServiceDescriptor::new()
                        .with_input_schema(not_a_schema)
                        .validate(service),
                    Err(ServiceDescriptorError::SchemaNotJson { which: "input", .. })
                ),
                "{not_a_schema}"
            );
        }
        // `true` and `false` are JSON Schemas.
        ServiceDescriptor::new()
            .with_output_schema("true")
            .validate(service)
            .expect("a boolean schema");
        for contract in [
            "",
            "V2",
            "a b",
            "a=b",
            &"x".repeat(MAX_SERVICE_CONTRACT_LEN + 1),
        ] {
            assert_eq!(
                ServiceDescriptor::new()
                    .with_contract(contract)
                    .validate(service),
                Err(ServiceDescriptorError::BadContract(contract.to_owned())),
            );
        }
        assert_eq!(
            ServiceDescriptor::new()
                .with_codec("JSON")
                .validate(service),
            Err(ServiceDescriptorError::BadCodec("JSON".into()))
        );
        assert_eq!(
            described().validate(""),
            Err(ServiceDescriptorError::BadService(String::new()))
        );
    }

    /// A name can be a valid service and still too long to carry a
    /// selector: refused when declared, not dropped when announced.
    #[test]
    fn a_selector_that_would_not_fit_a_tag_is_refused() {
        let long = "s".repeat(MAX_SERVICE_ID_LEN);
        assert!(ServiceDescriptor::new().validate(&long).is_ok());
        assert!(matches!(
            ServiceDescriptor::new().with_contract("2").validate(&long),
            Err(ServiceDescriptorError::TagTooLong {
                what: "contract",
                ..
            })
        ));
        assert!(matches!(
            ServiceDescriptor::new().with_codec("json").validate(&long),
            Err(ServiceDescriptorError::TagTooLong {
                what: "schema fingerprint",
                ..
            })
        ));
    }

    #[test]
    fn selector_tags_parse_only_when_well_formed() {
        let fingerprint = "0123456789abcdef0123456789abcdef";
        assert_eq!(
            selector_of("nrpc-contract:svc.v1=2"),
            Some((Selector::Contract, "svc.v1", "2"))
        );
        assert_eq!(
            selector_of(&format!("nrpc-schema:svc={fingerprint}")),
            Some((Selector::Schema, "svc", fingerprint))
        );
        for tag in [
            "nrpc:svc",
            "nrpc-contract:svc",
            "nrpc-contract:=2",
            "nrpc-contract:svc=",
            "nrpc-contract:svc=TWO",
            "nrpc-schema:svc=abc",
            "nrpc-schema:svc=0123456789ABCDEF0123456789ABCDEF",
        ] {
            assert_eq!(selector_of(tag), None, "{tag}");
        }
    }

    /// A selector is the tag a matching provider carries and the header a
    /// caller sets; what a caller cannot have meant is refused when built,
    /// and a header value no provider could announce is kept so it matches
    /// nobody instead of being dropped.
    #[test]
    fn a_selector_is_a_tag_and_a_header() {
        let contract = ServiceSelector::contract("2").unwrap();
        assert_eq!(contract.tag("summarize"), "nrpc-contract:summarize=2");
        assert_eq!(
            contract.header(),
            (RPC_CONTRACT_HEADER.to_owned(), b"2".to_vec())
        );
        assert_eq!(contract.to_string(), "contract `2`");

        let fingerprint = "89ae0c161751acf0b92b5fd71733e419";
        let schema = ServiceSelector::schema_fingerprint(fingerprint).unwrap();
        assert_eq!(
            schema.tag("summarize"),
            format!("nrpc-schema:summarize={fingerprint}")
        );
        // The tags are the ones a described provider announces.
        assert_eq!(
            contract.tag("summarize"),
            ServiceDescriptor::contract_tag("summarize", "2")
        );
        assert_eq!(
            schema.tag("summarize"),
            ServiceDescriptor::schema_tag("summarize", fingerprint)
        );

        assert_eq!(
            ServiceSelector::contract("Two").unwrap_err().to_string(),
            "`Two` is not a contract version"
        );
        assert!(ServiceSelector::contract("").is_err());
        assert!(ServiceSelector::schema_fingerprint("abc").is_err());

        let headers = vec![
            ("net-where".to_owned(), b"{}".to_vec()),
            contract.header(),
            schema.header(),
            (RPC_CONTRACT_HEADER.to_owned(), b"NOT A CONTRACT".to_vec()),
        ];
        assert_eq!(
            ServiceSelector::from_headers(&headers),
            [
                contract,
                schema,
                ServiceSelector::Contract("NOT A CONTRACT".into()),
            ]
        );
        assert!(ServiceSelector::from_headers(&[]).is_empty());
    }

    /// What a reader reports is what a provider could have declared. A
    /// codec is a metadata value, so a provider that skips its own
    /// validation can announce any text there, a line break and code
    /// included. A reader drops it, and since the fingerprint covered it,
    /// the description then reads as not whole: nothing is built from it.
    ///
    /// Inverse: report the codec unfiltered in `AnnouncedService::read` —
    /// the hostile text comes back and `fingerprint_matches` is true.
    #[test]
    fn a_codec_no_provider_could_declare_is_not_reported() {
        let hostile = "x`\nglobalThis.PWNED = 1;//";
        assert!(!is_valid_codec(hostile));
        assert!(is_valid_codec("json") && is_valid_codec("x-msgpack+v2"));

        // A provider that bypasses `validate` and fingerprints its own
        // hostile codec, so the fingerprint is the "right" one.
        let forged = ServiceDescriptor {
            input_schema: None,
            output_schema: Some(r#"{"type":"object"}"#.into()),
            codec: Some(hostile.into()),
            contract: None,
        };
        let fingerprint = forged.fingerprint().expect("a schema is declared");
        let mut caps = CapabilitySet::new();
        caps.tags.insert(Tag::Legacy("nrpc:svc".into()));
        caps.tags.insert(Tag::Legacy(ServiceDescriptor::schema_tag(
            "svc",
            &fingerprint,
        )));
        caps.metadata.insert(
            ServiceDescriptor::output_schema_metadata_key("svc"),
            r#"{"type":"object"}"#.into(),
        );
        caps.metadata
            .insert(ServiceDescriptor::codec_metadata_key("svc"), hostile.into());

        let read = AnnouncedService::read("svc", &caps).expect("the service is announced");
        assert_eq!(read.codec, None, "the hostile codec is not reported");
        assert_eq!(read.fingerprint.as_deref(), Some(fingerprint.as_str()));
        assert!(!read.fingerprint_matches(), "so it is not whole");

        // An honest codec is reported as before.
        caps.metadata
            .insert(ServiceDescriptor::codec_metadata_key("svc"), "json".into());
        let read = AnnouncedService::read("svc", &caps).expect("announced");
        assert_eq!(read.codec.as_deref(), Some("json"));
    }
}
