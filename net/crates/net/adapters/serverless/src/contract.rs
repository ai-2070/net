// SPDX-License-Identifier: MIT OR Apache-2.0
//! Contract v1: every message between a client, the forward and an endpoint, the
//! bounds on them, and the bytes that are signed.

use base64::prelude::{Engine as _, BASE64_STANDARD};
use ed25519_dalek::{Signature, Signer, SigningKey, VerifyingKey};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// The contract number in every message.
pub const CONTRACT: u64 = 1;
/// The only call shape of this contract: one request, one answer.
pub const UNARY: &str = "unary";

/// A payload's default bound, decoded.
pub const DEFAULT_PAYLOAD_BYTES: usize = 1024 * 1024;
/// The highest bound a forward may set: what one mesh call can carry.
pub const MAX_PAYLOAD_BYTES: usize = 4 * 1024 * 1024;
/// What a body may have next to its payload.
pub const ENVELOPE_BYTES: usize = 16 * 1024;
/// The deadline when none is asked for.
pub const DEFAULT_DEADLINE_MS: u64 = 30_000;
/// The longest deadline.
pub const MAX_DEADLINE_MS: u64 = 300_000;
/// How old a signed message may be.
pub const MAX_AGE_MS: u64 = 30_000;
/// How far a signed message's clock may be ahead of ours.
pub const MAX_AHEAD_MS: u64 = 5_000;
/// How far the clock of a calling node may be behind, as the mesh allows it
/// (`DEADLINE_SKEW_TOLERANCE_NS`). The deadline of a call is a time of that clock.
pub const CLOCK_TOLERANCE_MS: u64 = 10_000;
/// The shortest and the longest lease.
pub const LEASE_SECONDS: std::ops::RangeInclusive<u64> = 60..=7 * 24 * 60 * 60;
/// The lease when none is asked for.
pub const DEFAULT_LEASE_SECONDS: u64 = 24 * 60 * 60;
/// Integers stay below this, so that JavaScript reads them exactly.
pub const INTEGER_LIMIT: u64 = 1 << 53;

/// The forward's public key, pinned by the client.
pub const H_FORWARD: &str = "x-net-forward";
/// 16 random bytes.
pub const H_NONCE: &str = "x-net-nonce";
/// Which deployment signed.
pub const H_DEPLOYMENT: &str = "x-net-deployment";
/// When it was signed, Unix milliseconds.
pub const H_TIMESTAMP: &str = "x-net-timestamp";
/// An Ed25519 signature.
pub const H_SIGNATURE: &str = "x-net-signature";
/// Marks an answer of the handler wrapper, as opposed to the platform's.
pub const H_WRAPPER: &str = "x-net-serverless";

/// Provider status: the platform answered before the function ran.
pub const STATUS_PLATFORM_REJECTED: u16 = 0xF501;
/// Provider status: the function may or may not have run.
pub const STATUS_UNKNOWN: u16 = 0xF502;
/// Provider status: the registration ended while the call was on its way.
pub const STATUS_ENDED: u16 = 0xF503;
/// The statuses that only a forward may return.
pub const RESERVED_STATUSES: std::ops::RangeInclusive<u16> = 0xF500..=0xF50F;
/// The statuses that belong to applications.
pub const APPLICATION_STATUSES: std::ops::RangeInclusive<u16> = 0x8000..=0xFFFF;

/// Why nothing was dispatched.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize, thiserror::Error)]
#[serde(rename_all = "snake_case")]
#[error("{}", self.as_str())]
pub enum Code {
    /// Not a message of this contract.
    Malformed,
    /// Another contract number.
    UnsupportedContract,
    /// Missing, or not `unary`.
    UnsupportedCallShape,
    /// Over a size bound.
    TooLarge,
    /// No good credential. It does not say which part was wrong.
    Unauthenticated,
    /// Meant for another forward.
    WrongForward,
    /// Signed too long ago, or in the future.
    StaleRequest,
    /// Seen before.
    Replayed,
    /// The forward has just started and cannot tell a replay yet.
    Restarting,
    /// The credential does not allow it.
    Scope,
    /// The credential, or one above it, has used up a limit.
    Quota,
    /// The forward is at a limit of its own.
    Busy,
    /// Nobody in that organization offers it to this caller.
    NoProvider,
    /// There is a provider, but no session with it.
    ProviderNotConnected,
    /// The deployment's own certificate or grants do not allow it.
    Credentials,
    /// The function's platform refused before the function ran.
    PlatformRejected,
    /// No time left to dispatch.
    DeadlineTooShort,
    /// Another generation is current.
    StaleGeneration,
    /// The endpoint is not on an allowed host.
    HostNotAllowed,
    /// A limit on how many there may be.
    TooMany,
    /// No such operation, or nothing by that name.
    NotFound,
}

impl Code {
    /// Its name in a message.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Malformed => "malformed",
            Self::UnsupportedContract => "unsupported_contract",
            Self::UnsupportedCallShape => "unsupported_call_shape",
            Self::TooLarge => "too_large",
            Self::Unauthenticated => "unauthenticated",
            Self::WrongForward => "wrong_forward",
            Self::StaleRequest => "stale_request",
            Self::Replayed => "replayed",
            Self::Restarting => "restarting",
            Self::Scope => "scope",
            Self::Quota => "quota",
            Self::Busy => "busy",
            Self::NoProvider => "no_provider",
            Self::ProviderNotConnected => "provider_not_connected",
            Self::Credentials => "credentials",
            Self::PlatformRejected => "platform_rejected",
            Self::DeadlineTooShort => "deadline_too_short",
            Self::StaleGeneration => "stale_generation",
            Self::HostNotAllowed => "host_not_allowed",
            Self::TooMany => "too_many",
            Self::NotFound => "not_found",
        }
    }

    /// The HTTP status it travels with. Clients read the code, not this.
    pub const fn http_status(self) -> u16 {
        match self {
            Self::Malformed
            | Self::UnsupportedContract
            | Self::UnsupportedCallShape
            | Self::DeadlineTooShort => 400,
            Self::Unauthenticated | Self::StaleRequest | Self::Replayed => 401,
            Self::Scope | Self::HostNotAllowed | Self::Credentials => 403,
            Self::NotFound | Self::NoProvider => 404,
            Self::StaleGeneration => 409,
            Self::TooLarge => 413,
            Self::WrongForward => 421,
            Self::Quota | Self::TooMany => 429,
            Self::Restarting | Self::Busy | Self::ProviderNotConnected | Self::PlatformRejected => {
                503
            }
        }
    }
}

/// Why nobody can say whether the call ran.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Unknown {
    /// No answer in time.
    Timeout,
    /// The connection ended after the request was sent.
    ConnectionLost,
    /// An answer that is not one of this contract.
    BadReply,
}

/// What the provider's admission said. It is coarse on purpose.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Denied {
    /// Not allowed.
    Denied,
    /// Not for this kind of call.
    NotSupported,
    /// Cannot admit now.
    Unavailable,
}

/// Which providers a registration is for.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Access {
    /// Our own organization.
    SameOrg,
    /// Organizations that hold a grant.
    Granted,
    /// Both.
    SameOrgOrGranted,
}

fn default_deadline() -> u64 {
    DEFAULT_DEADLINE_MS
}
fn default_lease() -> u64 {
    DEFAULT_LEASE_SECONDS
}

/// `/v1/invoke`.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Invoke {
    /// [`CONTRACT`].
    pub contract: u64,
    /// [`UNARY`]. Read leniently, so that a missing one gets its own refusal.
    #[serde(default)]
    pub call_shape: serde_json::Value,
    /// Whose provider has to answer.
    pub organization: String,
    /// What to invoke.
    pub capability: String,
    /// All the time there is.
    #[serde(default = "default_deadline")]
    pub deadline_ms: u64,
    /// The request.
    pub payload_b64: String,
}

/// `/v1/query`.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Query {
    /// [`CONTRACT`].
    pub contract: u64,
    /// Whose providers.
    pub organization: String,
    /// Of what.
    pub capability: String,
}

/// `/v1/registrations/put`.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Put {
    /// [`CONTRACT`].
    pub contract: u64,
    /// What the deployment offers.
    pub capability: String,
    /// Where it is delivered.
    pub endpoint: String,
    /// To whom.
    pub access: Access,
    /// The generation this one replaces, `0` if there was none.
    pub replaces_generation: u64,
    /// How long it stands without a renewal.
    #[serde(default = "default_lease")]
    pub lease_seconds: u64,
}

/// `/v1/registrations/renew`.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Renew {
    /// [`CONTRACT`].
    pub contract: u64,
    /// Which registration.
    pub capability: String,
    /// The generation it extends.
    pub generation: u64,
    /// How long from now.
    #[serde(default = "default_lease")]
    pub lease_seconds: u64,
}

/// `/v1/registrations/withdraw`.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Withdraw {
    /// [`CONTRACT`].
    pub contract: u64,
    /// Which registration.
    pub capability: String,
    /// The generation it ends.
    pub generation: u64,
}

/// `/v1/tokens/delegate`.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Delegate {
    /// [`CONTRACT`].
    pub contract: u64,
    /// What the new token allows.
    pub scope: crate::scope::ScopeDoc,
}

/// Who called, as the provider's admission verified it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Caller {
    /// The calling identity.
    pub entity: String,
    /// The organization it acted for.
    pub acting_org: String,
    /// The organization of the deployment that is called.
    pub provider_org: String,
    /// The deployment's identity.
    pub provider: String,
}

/// What the forward posts to an endpoint.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Delivery {
    /// [`CONTRACT`].
    pub contract: u64,
    /// [`UNARY`].
    pub call_shape: String,
    /// The deployment it is for.
    pub deployment: String,
    /// The capability that was called.
    pub capability: String,
    /// The registration it was called under.
    pub generation: u64,
    /// Names this call in both directions.
    pub call_id: String,
    /// When the caller has stopped waiting for sure: [`CLOCK_TOLERANCE_MS`] after the
    /// deadline that it named.
    pub deadline_at: u64,
    /// Who called.
    pub caller: Caller,
    /// The request.
    pub payload_b64: String,
}

/// What the wrapper at an endpoint answers.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case", deny_unknown_fields)]
pub enum DeliveryReply {
    /// It ran.
    Ok {
        /// [`CONTRACT`].
        contract: u64,
        /// The delivery's.
        call_id: String,
        /// The answer.
        payload_b64: String,
    },
    /// It ran and failed.
    AppError {
        /// [`CONTRACT`].
        contract: u64,
        /// The delivery's.
        call_id: String,
        /// An application status.
        code: u16,
        /// For people.
        message: String,
    },
    /// It did not run.
    Refused {
        /// [`CONTRACT`].
        contract: u64,
        /// The delivery's, or empty if it could not be read.
        call_id: String,
        /// Why not.
        code: Code,
    },
}

/// What `/v1/invoke` answers.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case", deny_unknown_fields)]
pub enum Outcome {
    /// It ran.
    Ok {
        /// The answer.
        payload_b64: String,
    },
    /// It was not dispatched to the provider's code.
    Refused {
        /// Why not.
        code: Code,
    },
    /// The provider's admission refused.
    Denied {
        /// As coarse as the mesh says it.
        reason: Denied,
    },
    /// It ran and failed.
    AppError {
        /// An application status.
        code: u16,
        /// For people.
        message: String,
    },
    /// It may have run.
    Unknown {
        /// What happened to the answer.
        reason: Unknown,
    },
}

impl Outcome {
    /// The HTTP status it travels with. Clients read the outcome, not this.
    pub fn http_status(&self) -> u16 {
        match self {
            Self::Ok { .. } | Self::AppError { .. } => 200,
            Self::Refused { code } => code.http_status(),
            Self::Denied { .. } => 403,
            Self::Unknown { .. } => 504,
        }
    }
}

#[derive(Deserialize)]
struct Head {
    #[serde(default)]
    contract: serde_json::Value,
}

/// Read a message. The contract number is looked at first, so that a message of a
/// later contract is refused as that and not for its new fields.
pub fn parse<T: DeserializeOwned>(body: &[u8]) -> Result<T, Code> {
    let head: Head = serde_json::from_slice(body).map_err(|_| Code::Malformed)?;
    if head.contract.as_u64() != Some(CONTRACT) {
        return Err(Code::UnsupportedContract);
    }
    serde_json::from_slice(body).map_err(|_| Code::Malformed)
}

/// An invocation that was read and is within every bound.
#[derive(Clone, Debug)]
pub struct CheckedInvoke {
    /// Whose provider has to answer.
    pub organization: [u8; 32],
    /// What to invoke.
    pub capability: String,
    /// All the time there is.
    pub deadline_ms: u64,
    /// The request.
    pub payload: Vec<u8>,
}

impl Invoke {
    /// Check every field. `payload_bytes` is the bound on the decoded payload.
    pub fn check(self, payload_bytes: usize) -> Result<CheckedInvoke, Code> {
        if self.call_shape != UNARY {
            return Err(Code::UnsupportedCallShape);
        }
        if self.deadline_ms == 0 || self.deadline_ms > MAX_DEADLINE_MS {
            return Err(Code::Malformed);
        }
        Ok(CheckedInvoke {
            organization: key(&self.organization)?,
            capability: capability(self.capability)?,
            deadline_ms: self.deadline_ms,
            payload: payload(&self.payload_b64, payload_bytes)?,
        })
    }
}

/// The most bytes an HTTP body may have when its payload may have `payload_bytes`.
pub const fn body_bytes(payload_bytes: usize) -> usize {
    payload_bytes.div_ceil(3) * 4 + ENVELOPE_BYTES
}

/// Read a payload of at most `limit` bytes.
pub fn payload(text: &str, limit: usize) -> Result<Vec<u8>, Code> {
    if text.len() > limit.div_ceil(3) * 4 {
        return Err(Code::TooLarge);
    }
    let bytes = BASE64_STANDARD.decode(text).map_err(|_| Code::Malformed)?;
    if bytes.len() > limit {
        return Err(Code::TooLarge);
    }
    Ok(bytes)
}

/// Write a payload.
pub fn encode_payload(bytes: &[u8]) -> String {
    BASE64_STANDARD.encode(bytes)
}

/// Read `N` bytes as lower-case hex digits.
pub fn hex_bytes<const N: usize>(text: &str) -> Result<[u8; N], Code> {
    if text.len() != 2 * N || text.bytes().any(|b| b.is_ascii_uppercase()) {
        return Err(Code::Malformed);
    }
    let mut out = [0u8; N];
    hex::decode_to_slice(text, &mut out).map_err(|_| Code::Malformed)?;
    Ok(out)
}

/// Read a key or an id.
pub fn key(text: &str) -> Result<[u8; 32], Code> {
    hex_bytes(text)
}

fn name(text: &str, longest: usize, others: &[u8]) -> bool {
    let plain = |b: u8| b.is_ascii_lowercase() || b.is_ascii_digit();
    let bytes = text.as_bytes();
    bytes.len() <= longest
        && bytes.first().copied().is_some_and(plain)
        && bytes.last().copied().is_some_and(plain)
        && bytes.iter().all(|b| plain(*b) || others.contains(b))
}

/// Check a capability's name.
pub fn capability(text: String) -> Result<String, Code> {
    if name(&text, 128, b"._-") {
        Ok(text)
    } else {
        Err(Code::Malformed)
    }
}

/// Whether `text` can be a deployment's label.
pub fn is_label(text: &str) -> bool {
    name(text, 63, b"-")
}

/// Check a registration's generation.
pub fn generation(number: u64) -> Result<u64, Code> {
    if number < INTEGER_LIMIT {
        Ok(number)
    } else {
        Err(Code::Malformed)
    }
}

/// Check how long a lease is.
pub fn lease(seconds: u64) -> Result<u64, Code> {
    if LEASE_SECONDS.contains(&seconds) {
        Ok(seconds)
    } else {
        Err(Code::Malformed)
    }
}

/// Whether something stamped `timestamp` is current at `now`.
pub fn is_fresh(timestamp: u64, now: u64) -> bool {
    timestamp <= now.saturating_add(MAX_AHEAD_MS) && now <= timestamp.saturating_add(MAX_AGE_MS)
}

struct Transcript(Vec<u8>);

impl Transcript {
    fn new(domain: &str) -> Self {
        Self(domain.as_bytes().to_vec())
    }
    fn field(mut self, bytes: &[u8]) -> Self {
        // No field is near 4 GiB: they are fixed in size or come from headers.
        self.0
            .extend_from_slice(&(bytes.len() as u32).to_le_bytes());
        self.0.extend_from_slice(bytes);
        self
    }
    fn number(self, value: u64) -> Self {
        self.field(&value.to_le_bytes())
    }
    fn digest_of(self, body: &[u8]) -> Self {
        self.field(&Sha256::digest(body))
    }
}

/// What a deployment signs.
#[derive(Clone, Copy, Debug)]
pub struct SignedRequest<'a> {
    /// The forward it is for.
    pub forward: &'a [u8; 32],
    /// The deployment that signs.
    pub deployment: &'a str,
    /// `POST`.
    pub method: &'a str,
    /// The path, without a query.
    pub path: &'a str,
    /// When, Unix milliseconds.
    pub timestamp: u64,
    /// Random.
    pub nonce: &'a [u8; 16],
    /// The HTTP body.
    pub body: &'a [u8],
}

impl SignedRequest<'_> {
    /// The signed bytes.
    pub fn transcript(&self) -> Vec<u8> {
        Transcript::new("net-serverless-request-v1")
            .field(self.forward)
            .field(self.deployment.as_bytes())
            .field(self.method.as_bytes())
            .field(self.path.as_bytes())
            .number(self.timestamp)
            .field(self.nonce)
            .digest_of(self.body)
            .0
    }
}

/// What the forward signs of a reply.
pub fn reply_transcript(
    forward: &[u8; 32],
    nonce: &[u8; 16],
    http_status: u16,
    body: &[u8],
) -> Vec<u8> {
    Transcript::new("net-serverless-reply-v1")
        .field(forward)
        .field(nonce)
        .number(u64::from(http_status))
        .digest_of(body)
        .0
}

/// What the forward signs of a delivery.
pub fn delivery_transcript(
    forward: &[u8; 32],
    deployment: &str,
    timestamp: u64,
    nonce: &[u8; 16],
    body: &[u8],
) -> Vec<u8> {
    Transcript::new("net-serverless-delivery-v1")
        .field(forward)
        .field(deployment.as_bytes())
        .number(timestamp)
        .field(nonce)
        .digest_of(body)
        .0
}

/// Sign, as 128 hex digits.
pub fn sign(key: &SigningKey, transcript: &[u8]) -> String {
    hex::encode(key.sign(transcript).to_bytes())
}

/// Whether `signature` is `key`'s over `transcript`. Anything unreadable is not.
pub fn verify(key: &[u8; 32], transcript: &[u8], signature: &str) -> bool {
    let (Ok(key), Ok(bytes)) = (VerifyingKey::from_bytes(key), hex_bytes::<64>(signature)) else {
        return false;
    };
    key.verify_strict(transcript, &Signature::from_bytes(&bytes))
        .is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn invoke(edit: impl FnOnce(&mut serde_json::Value)) -> Result<CheckedInvoke, Code> {
        let mut doc = serde_json::json!({
            "contract": 1, "call_shape": "unary", "organization": "ab".repeat(32),
            "capability": "orders.read", "deadline_ms": 1000, "payload_b64": "aGk=",
        });
        edit(&mut doc);
        parse::<Invoke>(doc.to_string().as_bytes())?.check(4)
    }

    #[test]
    fn a_good_invocation_is_read() {
        let checked = invoke(|_| {}).unwrap();
        assert_eq!(checked.payload, b"hi");
        assert_eq!(checked.organization, [0xab; 32]);
    }

    #[test]
    fn a_shape_that_is_missing_or_unknown_is_refused_as_that() {
        for shape in [
            serde_json::json!(null),
            serde_json::json!("server_stream"),
            serde_json::json!("UNARY"),
            serde_json::json!(1),
        ] {
            let got = invoke(|d| d["call_shape"] = shape.clone()).unwrap_err();
            assert_eq!(got, Code::UnsupportedCallShape, "{shape}");
        }
        let missing = invoke(|d| {
            d.as_object_mut().unwrap().remove("call_shape");
        });
        assert_eq!(missing.unwrap_err(), Code::UnsupportedCallShape);
    }

    #[test]
    fn another_contract_is_refused_as_that_even_with_new_fields() {
        let got = invoke(|d| {
            d["contract"] = 2.into();
            d["stream_window"] = 8.into();
        });
        assert_eq!(got.unwrap_err(), Code::UnsupportedContract);
        let got = invoke(|d| {
            d.as_object_mut().unwrap().remove("contract");
        });
        assert_eq!(got.unwrap_err(), Code::UnsupportedContract);
    }

    #[test]
    fn unknown_duplicate_and_bad_fields_are_malformed() {
        let bad: [&dyn Fn(&mut serde_json::Value); 8] = [
            &|d| d["extra"] = 1.into(),
            &|d| d["organization"] = "AB".repeat(32).into(),
            &|d| d["organization"] = "ab".into(),
            &|d| d["capability"] = "Orders".into(),
            &|d| d["capability"] = ".orders".into(),
            &|d| d["capability"] = "".into(),
            &|d| d["deadline_ms"] = 0.into(),
            &|d| d["payload_b64"] = "aGk".into(),
        ];
        for (i, edit) in bad.iter().enumerate() {
            assert_eq!(invoke(edit).unwrap_err(), Code::Malformed, "case {i}");
        }
        let twice = br#"{"contract":1,"organization":"","organization":"","capability":"a"}"#;
        assert_eq!(parse::<Query>(twice).unwrap_err(), Code::Malformed);
    }

    #[test]
    fn a_payload_is_bounded_before_and_after_decoding() {
        assert_eq!(
            invoke(|d| d["payload_b64"] = "AAAAAA==".into())
                .unwrap()
                .payload
                .len(),
            4
        );
        for over in ["AAAAAAA=", "AAAAAAAAAAAA"] {
            let got = invoke(|d| d["payload_b64"] = over.into());
            assert_eq!(got.unwrap_err(), Code::TooLarge, "{over}");
        }
    }

    #[test]
    fn freshness_has_exact_edges() {
        let now = 1_000_000;
        assert!(is_fresh(now - MAX_AGE_MS, now));
        assert!(!is_fresh(now - MAX_AGE_MS - 1, now));
        assert!(is_fresh(now + MAX_AHEAD_MS, now));
        assert!(!is_fresh(now + MAX_AHEAD_MS + 1, now));
        assert!(!is_fresh(u64::MAX, now));
    }

    #[test]
    fn every_part_of_a_request_is_signed() {
        let key = SigningKey::from_bytes(&[7; 32]);
        let (forward, nonce) = ([1; 32], [2; 16]);
        let good = SignedRequest {
            forward: &forward,
            deployment: "orders",
            method: "POST",
            path: "/v1/invoke",
            timestamp: 5,
            nonce: &nonce,
            body: b"{}",
        };
        let signature = sign(&key, &good.transcript());
        let public = key.verifying_key().to_bytes();
        assert!(verify(&public, &good.transcript(), &signature));
        let changed = [
            SignedRequest {
                forward: &[9; 32],
                ..good
            },
            SignedRequest {
                deployment: "order",
                ..good
            },
            SignedRequest {
                method: "PUT",
                ..good
            },
            SignedRequest {
                path: "/v1/query",
                ..good
            },
            SignedRequest {
                timestamp: 6,
                ..good
            },
            SignedRequest {
                nonce: &[3; 16],
                ..good
            },
            SignedRequest {
                body: b"{ }",
                ..good
            },
        ];
        for other in changed {
            assert!(
                !verify(&public, &other.transcript(), &signature),
                "{other:?}"
            );
        }
        assert!(!verify(&[0; 32], &good.transcript(), &signature));
        assert!(!verify(
            &public,
            &good.transcript(),
            &signature.to_uppercase()
        ));
    }
}
