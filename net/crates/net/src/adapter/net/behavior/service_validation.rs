// SPDX-License-Identifier: MIT OR Apache-2.0
//! Checking a request or a reply against what a service declares.
//!
//! A service description ([`super::service_descriptor`]) is a claim: the
//! mesh carries it and nothing compares a call with it. This module is the
//! opt-in check. A [`ServiceValidator`] compiles a description's JSON
//! Schemas once, and then says whether a JSON body matches.
//!
//! Either side may check, in either direction, and each of the four is
//! chosen separately ([`Checks`]):
//!
//! | Who | Checks | A mismatch means |
//! |---|---|---|
//! | Provider | requests | the caller sent something the service does not accept; the handler does not run |
//! | Provider | its own replies | the provider's handler broke its own contract; the reply is withheld |
//! | Caller | its own requests | the caller is about to send something the service does not accept; nothing is sent |
//! | Caller | replies | the provider answered with something it did not declare |
//!
//! # What the schemas can do
//!
//! A schema checked here was announced by another node, so it is handled
//! as untrusted input:
//!
//! - **It can only refer to itself.** A `$ref` to a URL or a file is not
//!   fetched; a schema that needs one is refused when it is compiled.
//! - **Its patterns run in linear time.** `pattern` is matched with the
//!   `regex` crate, which has no backtracking. A pattern that needs
//!   lookaround or a backreference is refused when the schema is compiled,
//!   not left to run on data the same peer supplies.
//! - **It is small.** A description's schema is at most 64 KiB
//!   ([`super::service_descriptor::MAX_SERVICE_SCHEMA_BYTES`]).
//!
//! # Only JSON
//!
//! A JSON Schema describes the JSON form of a value. A service that
//! declares another codec cannot be checked: compiling a validator for it
//! is an error, so asking for a check is refused instead of ignored.

use serde_json::Value;

use super::service_descriptor::{
    AnnouncedService, ServiceDescriptor, NRPC_SCHEMA_REPLY_INVALID, NRPC_SCHEMA_REQUEST_REJECTED,
    SCHEMA_VIOLATION_MARKER,
};

/// The codec name a checked service must declare, when it declares one.
const JSON_CODEC: &str = "json";

/// The longest violation detail kept. A validator's message quotes the
/// value that failed, which can be as large as the body.
const MAX_DETAIL_LEN: usize = 256;

/// Which bodies to check. Each direction is chosen on its own.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Checks {
    /// Check requests against the request schema.
    pub requests: bool,
    /// Check replies against the response schema.
    pub replies: bool,
}

impl Checks {
    /// Check nothing.
    pub const NONE: Self = Self {
        requests: false,
        replies: false,
    };
    /// Check requests only.
    pub const REQUESTS: Self = Self {
        requests: true,
        replies: false,
    };
    /// Check replies only.
    pub const REPLIES: Self = Self {
        requests: false,
        replies: true,
    };
    /// Check both.
    pub const BOTH: Self = Self {
        requests: true,
        replies: true,
    };
}

/// Which body a check or a violation is about.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Direction {
    /// The request body.
    Request,
    /// The response body.
    Reply,
}

impl Direction {
    /// `request` or `reply`, as a schema-violation reply names it after
    /// [`SCHEMA_VIOLATION_MARKER`].
    pub fn as_str(self) -> &'static str {
        match self {
            Direction::Request => "request",
            Direction::Reply => "reply",
        }
    }

    /// The direction `value` names.
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "request" => Some(Direction::Request),
            "reply" => Some(Direction::Reply),
            _ => None,
        }
    }
}

impl std::fmt::Display for Direction {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Who ran the check that failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Side {
    /// The node serving the call.
    Provider,
    /// The node making the call.
    Caller,
}

impl Side {
    /// `provider` or `caller`.
    pub fn as_str(self) -> &'static str {
        match self {
            Side::Provider => "provider",
            Side::Caller => "caller",
        }
    }
}

impl std::fmt::Display for Side {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A body that does not match the schema declared for it.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error(
    "the {direction} of `{service}` does not match its declared schema ({side} check): {detail}"
)]
pub struct SchemaViolation {
    /// The service called.
    pub service: String,
    /// Who ran the check.
    pub side: Side,
    /// Which body failed.
    pub direction: Direction,
    /// What did not match, and where in the body. From a check run on this
    /// node it quotes the value that failed, so it is as sensitive as the
    /// body; see [`Self::rule`] for the part that is not.
    pub detail: String,
    /// The schema rule that failed, as a JSON pointer into the schema
    /// (`/properties/summary/type`). It names nothing from the body: only
    /// keywords and the property names the schema itself declares. Empty
    /// when the body was not JSON at all, and on a violation read back
    /// from a provider's reply, whose `detail` is already only this.
    pub rule: String,
}

impl SchemaViolation {
    /// The status a provider answers with for this violation.
    pub fn status(&self) -> u16 {
        match self.direction {
            Direction::Request => NRPC_SCHEMA_REQUEST_REJECTED,
            Direction::Reply => NRPC_SCHEMA_REPLY_INVALID,
        }
    }

    /// The text this violation is reported with outside this node: the
    /// marker, the direction, and what failed.
    ///
    /// For a **request** that is the full detail. It quotes the request,
    /// and the only reader is the caller that sent it.
    ///
    /// For a **reply** it is the schema rule alone, never the detail. A
    /// reply that fails its check is withheld, and a message that quoted
    /// the failing value would hand the caller the very text the check
    /// held back, 256 bytes at a time.
    pub fn to_reply_body(&self) -> String {
        let what = match self.direction {
            Direction::Request => self.detail.clone(),
            Direction::Reply if self.rule.is_empty() => "the reply is not JSON".to_owned(),
            Direction::Reply => format!("the reply does not satisfy `{}`", self.rule),
        };
        format!("{SCHEMA_VIOLATION_MARKER}{}: {what}", self.direction)
    }

    /// The violation a provider reported, from the status and body of its
    /// error reply. `None` unless both say so and agree on the direction:
    /// the status alone may be an application's own.
    pub fn from_provider_reply(service: &str, status: u16, body: &str) -> Option<Self> {
        let (direction, detail) = body
            .strip_prefix(SCHEMA_VIOLATION_MARKER)?
            .split_once(": ")?;
        let direction = Direction::parse(direction)?;
        let violation = Self {
            service: service.to_owned(),
            side: Side::Provider,
            direction,
            detail: detail.to_owned(),
            rule: String::new(),
        };
        (violation.status() == status).then_some(violation)
    }
}

/// Why a validator cannot be built, or cannot do what was asked of it.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ValidatorError {
    /// The service declares a codec other than JSON.
    #[error("`{service}` declares the `{codec}` codec; only JSON bodies can be checked against a JSON Schema")]
    NotJson {
        /// The service.
        service: String,
        /// The codec it declares.
        codec: String,
    },
    /// A check was asked for in a direction the description has no schema
    /// for.
    #[error("`{service}` declares no {direction} schema to check against")]
    NoSchema {
        /// The service.
        service: String,
        /// The direction asked for.
        direction: Direction,
    },
    /// A schema is not one this validator will run: it is not a JSON
    /// Schema, it refers outside itself, or it uses a pattern that cannot
    /// be matched in linear time.
    #[error("the {direction} schema of `{service}` cannot be used: {detail}")]
    BadSchema {
        /// The service.
        service: String,
        /// Whose schema.
        direction: Direction,
        /// Why.
        detail: String,
    },
    /// What is held of a provider's description is not whole: its
    /// fingerprint does not match its schemas and codec. A schema travels
    /// apart from the service's own entry and may not have arrived.
    #[error("the description of `{service}` is not whole; its schemas may not have arrived yet")]
    Incomplete {
        /// The service.
        service: String,
    },
}

/// A service's schemas, compiled once, ready to check bodies.
///
/// Build one per service and keep it: compiling is the expensive part and
/// checking is not.
pub struct ServiceValidator {
    service: String,
    request: Option<jsonschema::Validator>,
    reply: Option<jsonschema::Validator>,
}

impl std::fmt::Debug for ServiceValidator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ServiceValidator")
            .field("service", &self.service)
            .field("checks_requests", &self.request.is_some())
            .field("checks_replies", &self.reply.is_some())
            .finish()
    }
}

/// Refuses every reference outside the schema. The schemas compiled here
/// are announced by other nodes: fetching what one names would let a peer
/// direct this node's requests.
struct NoRetrieval;

impl jsonschema::Retrieve for NoRetrieval {
    fn retrieve(
        &self,
        uri: &jsonschema::Uri<String>,
    ) -> Result<Value, Box<dyn std::error::Error + Send + Sync>> {
        Err(format!("a schema may only refer to itself, not to `{uri}`").into())
    }
}

impl ServiceValidator {
    /// Compile the schemas `descriptor` declares for `service`.
    ///
    /// A description with no schema compiles to a validator that checks
    /// nothing; [`Self::require`] says whether it can do what a caller
    /// wants of it.
    pub fn compile(service: &str, descriptor: &ServiceDescriptor) -> Result<Self, ValidatorError> {
        if let Some(codec) = descriptor.codec.as_deref() {
            if codec != JSON_CODEC {
                return Err(ValidatorError::NotJson {
                    service: service.to_owned(),
                    codec: codec.to_owned(),
                });
            }
        }
        let compile = |schema: &Option<String>, direction: Direction| {
            schema
                .as_deref()
                .map(|text| compile_schema(service, direction, text))
                .transpose()
        };
        Ok(Self {
            service: service.to_owned(),
            request: compile(&descriptor.input_schema, Direction::Request)?,
            reply: compile(&descriptor.output_schema, Direction::Reply)?,
        })
    }

    /// Compile the schemas a provider announced for `service`.
    ///
    /// Refused while what is held is not whole
    /// ([`AnnouncedService::fingerprint_matches`]): checking against half a
    /// description would pass bodies the whole one rejects.
    pub fn from_announced(
        service: &str,
        announced: &AnnouncedService,
    ) -> Result<Self, ValidatorError> {
        if !announced.fingerprint_matches() {
            return Err(ValidatorError::Incomplete {
                service: service.to_owned(),
            });
        }
        Self::compile(
            service,
            &ServiceDescriptor {
                input_schema: announced.input_schema.clone(),
                output_schema: announced.output_schema.clone(),
                codec: announced.codec.clone(),
                contract: announced.contract.clone(),
            },
        )
    }

    /// The service these schemas belong to.
    pub fn service(&self) -> &str {
        &self.service
    }

    /// Whether a request schema is held.
    pub fn checks_requests(&self) -> bool {
        self.request.is_some()
    }

    /// Whether a response schema is held.
    pub fn checks_replies(&self) -> bool {
        self.reply.is_some()
    }

    /// Require a schema for every direction `checks` asks for. Call it
    /// where a check is switched on, so a check that cannot run is refused
    /// there instead of silently passing every body.
    pub fn require(&self, checks: Checks) -> Result<(), ValidatorError> {
        for (wanted, held, direction) in [
            (checks.requests, &self.request, Direction::Request),
            (checks.replies, &self.reply, Direction::Reply),
        ] {
            if wanted && held.is_none() {
                return Err(ValidatorError::NoSchema {
                    service: self.service.clone(),
                    direction,
                });
            }
        }
        Ok(())
    }

    /// Check a request body. `side` is who is checking, for the error.
    /// With no request schema held, every body passes.
    pub fn check_request(&self, side: Side, body: &Value) -> Result<(), SchemaViolation> {
        self.check(side, Direction::Request, body)
    }

    /// Check a response body. `side` is who is checking, for the error.
    /// With no response schema held, every body passes.
    pub fn check_reply(&self, side: Side, body: &Value) -> Result<(), SchemaViolation> {
        self.check(side, Direction::Reply, body)
    }

    /// Check a body in `direction`.
    pub fn check(
        &self,
        side: Side,
        direction: Direction,
        body: &Value,
    ) -> Result<(), SchemaViolation> {
        let validator = match direction {
            Direction::Request => &self.request,
            Direction::Reply => &self.reply,
        };
        let Some(validator) = validator else {
            return Ok(());
        };
        match validator.validate(body) {
            Ok(()) => Ok(()),
            Err(error) => {
                let place = error.instance_path().to_string();
                let place = if place.is_empty() {
                    "the body".to_owned()
                } else {
                    place
                };
                let rule = error.schema_path().to_string();
                Err(self.violation(side, direction, format!("{error} (at {place})"), rule))
            }
        }
    }

    /// Check a body given as JSON text, for callers that hold bytes. Text
    /// that is not JSON is a violation: it matches no schema.
    pub fn check_json(
        &self,
        side: Side,
        direction: Direction,
        body: &[u8],
    ) -> Result<(), SchemaViolation> {
        match serde_json::from_slice::<Value>(body) {
            Ok(value) => self.check(side, direction, &value),
            Err(error) => {
                Err(self.violation(side, direction, format!("not JSON: {error}"), String::new()))
            }
        }
    }

    fn violation(
        &self,
        side: Side,
        direction: Direction,
        mut detail: String,
        rule: String,
    ) -> SchemaViolation {
        if detail.len() > MAX_DETAIL_LEN {
            let mut end = MAX_DETAIL_LEN;
            while !detail.is_char_boundary(end) {
                end -= 1;
            }
            detail.truncate(end);
            detail.push('…');
        }
        SchemaViolation {
            service: self.service.clone(),
            side,
            direction,
            detail,
            rule,
        }
    }
}

fn compile_schema(
    service: &str,
    direction: Direction,
    text: &str,
) -> Result<jsonschema::Validator, ValidatorError> {
    let bad = |detail: String| ValidatorError::BadSchema {
        service: service.to_owned(),
        direction,
        detail,
    };
    let schema: Value = serde_json::from_str(text).map_err(|e| bad(format!("not JSON: {e}")))?;
    jsonschema::options()
        .with_retriever(NoRetrieval)
        .with_pattern_options(jsonschema::PatternOptions::regex())
        .build(&schema)
        .map_err(|e| bad(e.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    const REQUEST: &str = r#"{"type":"object","properties":{"text":{"type":"string"},"max_words":{"type":"integer","minimum":1}},"required":["text"],"additionalProperties":false}"#;
    const REPLY: &str =
        r#"{"type":"object","properties":{"summary":{"type":"string"}},"required":["summary"]}"#;

    fn described() -> ServiceDescriptor {
        ServiceDescriptor::new()
            .with_input_schema(REQUEST)
            .with_output_schema(REPLY)
            .with_codec("json")
    }

    fn json(text: &str) -> Value {
        serde_json::from_str(text).unwrap()
    }

    /// A body that matches passes, and one that does not is a violation
    /// that names the service, who checked, which body, and where.
    #[test]
    fn a_body_is_checked_against_its_own_schema() {
        let validator = ServiceValidator::compile("summarize", &described()).unwrap();
        assert!(validator.checks_requests() && validator.checks_replies());
        assert_eq!(validator.service(), "summarize");

        let good = json(r#"{"text":"net","max_words":20}"#);
        assert_eq!(validator.check_request(Side::Provider, &good), Ok(()));
        assert_eq!(
            validator.check_reply(Side::Caller, &json(r#"{"summary":"s"}"#)),
            Ok(())
        );

        let violation = validator
            .check_request(Side::Provider, &json(r#"{"text":"net","max_words":0}"#))
            .unwrap_err();
        assert_eq!(violation.service, "summarize");
        assert_eq!(violation.side, Side::Provider);
        assert_eq!(violation.direction, Direction::Request);
        assert!(violation.detail.contains("/max_words"), "{violation}");
        assert!(
            violation.to_string().contains(
                "the request of `summarize` does not match its declared schema (provider check)"
            ),
            "{violation}"
        );

        // A request is not checked against the reply schema, or the
        // reverse: this body is a valid reply and an invalid request.
        let reply = json(r#"{"summary":"s"}"#);
        assert!(validator.check_reply(Side::Caller, &reply).is_ok());
        let violation = validator.check_request(Side::Caller, &reply).unwrap_err();
        assert_eq!(
            (violation.side, violation.direction),
            (Side::Caller, Direction::Request)
        );
    }

    /// A check that cannot run is refused where it is switched on. With
    /// only a reply schema, asking to check requests is an error; the
    /// check itself, if called anyway, passes rather than inventing a
    /// schema.
    #[test]
    fn a_check_with_no_schema_is_refused_not_ignored() {
        let reply_only = ServiceDescriptor::new().with_output_schema(REPLY);
        let validator = ServiceValidator::compile("summarize", &reply_only).unwrap();
        assert!(!validator.checks_requests() && validator.checks_replies());
        assert_eq!(validator.require(Checks::REPLIES), Ok(()));
        assert_eq!(validator.require(Checks::NONE), Ok(()));
        assert_eq!(
            validator.require(Checks::BOTH),
            Err(ValidatorError::NoSchema {
                service: "summarize".into(),
                direction: Direction::Request,
            })
        );
        assert_eq!(
            validator.check_request(Side::Provider, &json("[1,2,3]")),
            Ok(())
        );
    }

    /// Only JSON bodies can be checked: a service in another codec does
    /// not compile a validator at all. No codec declared is taken as JSON,
    /// the only form a JSON Schema describes.
    #[test]
    fn a_service_in_another_codec_is_refused() {
        let binary = described().with_codec("postcard");
        assert_eq!(
            ServiceValidator::compile("svc", &binary).unwrap_err(),
            ValidatorError::NotJson {
                service: "svc".into(),
                codec: "postcard".into(),
            }
        );
        let mut unsaid = described();
        unsaid.codec = None;
        assert!(ServiceValidator::compile("svc", &unsaid).is_ok());
    }

    /// A schema is untrusted input. One that refers outside itself is
    /// refused when compiled, so checking never fetches anything; one whose
    /// pattern needs backtracking is refused too; a reference within the
    /// schema works.
    #[test]
    fn a_schema_can_only_refer_to_itself_and_match_in_linear_time() {
        for outside in [
            r#"{"$ref":"https://example.com/schema.json"}"#,
            r#"{"$ref":"file:///etc/passwd"}"#,
            r#"{"properties":{"a":{"$ref":"http://127.0.0.1:9/x.json#/defs/a"}}}"#,
        ] {
            let descriptor = ServiceDescriptor::new().with_output_schema(outside);
            let error = ServiceValidator::compile("svc", &descriptor).unwrap_err();
            assert!(
                matches!(
                    &error,
                    ValidatorError::BadSchema {
                        direction: Direction::Reply,
                        ..
                    }
                ),
                "{outside}: {error}"
            );
        }

        // A backreference cannot be matched without backtracking.
        let backtracking = r#"{"type":"string","pattern":"^(a+)\\1$"}"#;
        let descriptor = ServiceDescriptor::new().with_input_schema(backtracking);
        assert!(matches!(
            ServiceValidator::compile("svc", &descriptor).unwrap_err(),
            ValidatorError::BadSchema {
                direction: Direction::Request,
                ..
            }
        ));

        let inside = r##"{"$defs":{"word":{"type":"string","pattern":"^[a-z]+$"}},"type":"array","items":{"$ref":"#/$defs/word"}}"##;
        let descriptor = ServiceDescriptor::new().with_input_schema(inside);
        let validator = ServiceValidator::compile("svc", &descriptor).unwrap();
        assert!(validator
            .check_request(Side::Caller, &json(r#"["net","mesh"]"#))
            .is_ok());
        assert!(validator
            .check_request(Side::Caller, &json(r#"["net","Mesh"]"#))
            .is_err());
    }

    /// A caller checks against what a provider announced only once it
    /// holds all of it. A description whose schema has not arrived would
    /// pass every body, so it is refused.
    #[test]
    fn a_partly_received_description_is_not_checked_against() {
        let descriptor = described();
        let whole = AnnouncedService {
            input_schema: descriptor.input_schema.clone(),
            output_schema: descriptor.output_schema.clone(),
            codec: descriptor.codec.clone(),
            contract: Some("2".into()),
            fingerprint: descriptor.fingerprint(),
        };
        let validator = ServiceValidator::from_announced("summarize", &whole).unwrap();
        assert!(validator.checks_requests() && validator.checks_replies());

        let mut partial = whole;
        partial.output_schema = None;
        assert_eq!(
            ServiceValidator::from_announced("summarize", &partial).unwrap_err(),
            ValidatorError::Incomplete {
                service: "summarize".into()
            }
        );
    }

    /// Bytes are checked as JSON text; bytes that are not JSON match no
    /// schema. A long message is cut, on a character boundary.
    #[test]
    fn bytes_are_checked_as_json_and_details_are_bounded() {
        let validator = ServiceValidator::compile("summarize", &described()).unwrap();
        assert!(validator
            .check_json(Side::Caller, Direction::Reply, br#"{"summary":"s"}"#)
            .is_ok());
        let violation = validator
            .check_json(Side::Caller, Direction::Reply, b"\xff not json")
            .unwrap_err();
        assert!(violation.detail.starts_with("not JSON"), "{violation}");

        // The validator's message quotes the value that failed.
        let long = format!(r#"{{"summary":["{}"]}}"#, "é".repeat(4000));
        let violation = validator
            .check_json(Side::Provider, Direction::Reply, long.as_bytes())
            .unwrap_err();
        assert!(violation.detail.chars().count() <= MAX_DETAIL_LEN + 1);
        assert!(violation.detail.ends_with('…'), "{violation}");
    }

    /// A provider's verdict survives the trip as a status and a body, and
    /// is read back only when both agree: the status alone, the marker on
    /// another status, or a marker naming the other direction is not one.
    #[test]
    fn a_violation_round_trips_through_a_reply() {
        let validator = ServiceValidator::compile("summarize", &described()).unwrap();
        let sent = validator
            .check_reply(Side::Provider, &json(r#"{"digest":"x"}"#))
            .unwrap_err();
        assert_eq!(sent.status(), NRPC_SCHEMA_REPLY_INVALID);
        assert_eq!(sent.rule, "/required");
        let body = sent.to_reply_body();
        assert_eq!(
            body,
            "net-schema-violation:reply: the reply does not satisfy `/required`"
        );
        let read = SchemaViolation::from_provider_reply("summarize", sent.status(), &body)
            .expect("status and marker agree");
        assert_eq!(
            (read.side, read.direction),
            (Side::Provider, Direction::Reply)
        );
        assert_eq!(read.detail, "the reply does not satisfy `/required`");

        // A request's verdict carries the detail: it quotes the request,
        // and its only reader is the caller that sent it.
        let refused = validator
            .check_request(Side::Provider, &json(r#"{"text":7}"#))
            .unwrap_err();
        assert_eq!(refused.status(), NRPC_SCHEMA_REQUEST_REJECTED);
        let body = refused.to_reply_body();
        assert!(
            body.starts_with("net-schema-violation:request: 7 is not"),
            "{body}"
        );

        let read = |status, body: &str| SchemaViolation::from_provider_reply("svc", status, body);
        assert_eq!(
            read(NRPC_SCHEMA_REQUEST_REJECTED, &sent.to_reply_body()),
            None
        );
        assert_eq!(read(0x9000, &sent.to_reply_body()), None);
        assert_eq!(
            read(NRPC_SCHEMA_REPLY_INVALID, "an application's own"),
            None
        );
        assert_eq!(
            read(NRPC_SCHEMA_REPLY_INVALID, "net-schema-violation:both: x"),
            None
        );
    }

    /// A reply that fails its check is withheld, and what is said about it
    /// outside this node names the schema rule and nothing from the reply:
    /// not the value that failed, not a key the reply added, not where in
    /// the reply it was. The local detail still has all of that.
    ///
    /// Inverse: put `self.detail` in `to_reply_body` for a reply — the
    /// secret is in the body the caller receives.
    #[test]
    fn what_is_said_about_a_withheld_reply_quotes_none_of_it() {
        let schema = r#"{"type":"object","properties":{"summary":{"type":"string","maxLength":8}},"additionalProperties":false}"#;
        let validator = ServiceValidator::compile(
            "summarize",
            &ServiceDescriptor::new().with_output_schema(schema),
        )
        .unwrap();
        const SECRET: &str = "s3cr3t-token-do-not-leak";

        for reply in [
            // The value itself fails.
            format!(r#"{{"summary":"{SECRET}"}}"#),
            // The wrong type.
            format!(r#"{{"summary":["{SECRET}"]}}"#),
            // A key the schema does not allow, whose name is the secret.
            format!(r#"{{"{SECRET}":1}}"#),
            // Not JSON at all.
            format!("{SECRET} not json"),
        ] {
            let violation = validator
                .check_json(Side::Provider, Direction::Reply, reply.as_bytes())
                .unwrap_err();
            let said = violation.to_reply_body();
            assert!(!said.contains(SECRET), "{reply} leaked into {said:?}");
            assert!(!violation.rule.contains(SECRET), "{:?}", violation.rule);
            assert!(
                said.starts_with("net-schema-violation:reply: the reply "),
                "{said}"
            );
        }

        // Locally the detail is whole: it is this node's own data.
        let violation = validator
            .check_json(
                Side::Provider,
                Direction::Reply,
                format!(r#"{{"summary":"{SECRET}"}}"#).as_bytes(),
            )
            .unwrap_err();
        assert!(violation.detail.contains(SECRET), "{}", violation.detail);
        assert_eq!(violation.rule, "/properties/summary/maxLength");
    }

    #[test]
    fn a_direction_round_trips_through_its_header_value() {
        for direction in [Direction::Request, Direction::Reply] {
            assert_eq!(Direction::parse(direction.as_str()), Some(direction));
        }
        assert_eq!(Direction::parse("both"), None);
    }
}
