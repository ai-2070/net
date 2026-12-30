//! Error types for the Net event bus.

use thiserror::Error;

/// Errors that can occur during event ingestion.
#[derive(Debug, Error)]
pub enum IngestionError {
    /// Ring buffer is full and backpressure policy rejected the event.
    #[error("backpressure: ring buffer full")]
    Backpressure,

    /// Event was dropped due to sampling/decimation policy.
    #[error("event dropped due to sampling")]
    Sampled,

    /// Hashed shard id is not in the routing table (e.g. a concurrent
    /// scale-down removed it, or the shard is still provisioning).
    /// Previously collapsed into `Backpressure`, which made callers
    /// apply the wrong remediation (back-off-and-retry on a routing
    /// miss is futile until the topology stabilizes). Distinct from
    /// `Backpressure` so callers can distinguish "buffer full" from
    /// "no destination".
    #[error("event has no routable shard")]
    Unrouted,

    /// The event bus has been shut down.
    #[error("event bus is shutting down")]
    ShuttingDown,

    /// Serialization failed. Wraps the underlying `serde_json::Error` so
    /// callers can read the category, line, and column via `source()`.
    #[error("serialization error: {0}")]
    Serialization(#[from] serde_json::Error),
}

/// How a node that has no more room for an address refuses a session.
pub(crate) const NO_ROOM: &str = "it has no room for another session from that address";

/// Errors that can occur in adapter operations.
#[derive(Debug, Error)]
pub enum AdapterError {
    /// Transient error - operation can be retried.
    #[error("transient error: {0}")]
    Transient(String),

    /// Fatal error - adapter is in an unrecoverable state.
    #[error("fatal error: {0}")]
    Fatal(String),

    /// Backend cannot accept more data - apply backpressure.
    #[error("backend backpressure")]
    Backpressure,

    /// Connection error.
    #[error("connection error: {0}")]
    Connection(String),

    /// One side of a handshake refused the other: no current membership in an
    /// organization it accepts. Dialing again does not help until that
    /// changes.
    #[error("session refused: {0}")]
    SessionRefused(String),

    /// The adapter has been shut down. Distinct from `Connection`
    /// so callers (and the bus's retry classifier) can tell a "we
    /// asked this adapter to stop" reject from a transport failure;
    /// pre-fix every post-shutdown `on_batch` returned `Connection`,
    /// which classified as non-retryable and silently dropped the
    /// batch instead of either re-routing or surfacing the shutdown
    /// as a distinct state to the caller.
    #[error("adapter is shut down")]
    Shutdown,

    /// Serialization/deserialization error. Wraps the underlying
    /// `serde_json::Error` so callers can read the category, line, and
    /// column via `source()`.
    #[error("serialization error: {0}")]
    Serialization(#[from] serde_json::Error),

    /// An announce, or a service registration that would change what
    /// the next announce publishes, refused the capability set it was
    /// given. Nothing was changed: no version was drawn, nothing was
    /// sent and nothing was self-indexed. Not retryable as is; the set
    /// has to shrink (or, for [`AnnounceRefusal::OverOnePacket`], go out
    /// as capability parts). [`AnnounceRefusal::kind`] is the stable
    /// classification the language bindings surface.
    #[error("announce: capability set refused, nothing was changed: {0}")]
    AnnounceRefused(AnnounceRefusal),
}

/// Why an announce refused the capability set it was given. Carried by
/// [`AdapterError::AnnounceRefused`].
///
/// The classification ([`Self::kind`], [`Self::to_wire`]) lives here, in
/// the crate that defines the enum, so it can be exhaustive: the
/// language bindings wrap the core directly and surface `kind` and the
/// wire string without matching variants, and the shared fixture
/// `tests/cross_lang_capability/announce_refusal_vectors.json`, generated
/// from this type, is what each binding's suite asserts against.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum AnnounceRefusal {
    /// The set carries more tags than one capability set may
    /// (`MAX_CAPABILITY_TAGS`, the fold's per-publisher budget).
    #[error(
        "the {} set carries {count} tags and a capability set holds at most {max}",
        refused_set_name(*self_indexed)
    )]
    TooManyTags {
        /// `true` for the self-indexed set (the published set plus this
        /// node's private services), `false` for the published one.
        self_indexed: bool,
        /// Tags in the refused set.
        count: usize,
        /// The most a set may carry.
        max: usize,
    },
    /// One tag is longer than a tag may be (`MAX_CAPABILITY_TAG_LEN`).
    #[error(
        "tag {index} of the {} set is {len} bytes and a tag holds at most {max}",
        refused_set_name(*self_indexed)
    )]
    TagTooLong {
        /// As for [`Self::TooManyTags`].
        self_indexed: bool,
        /// The tag's position in the set's iteration order.
        index: usize,
        /// The tag's rendered length in bytes.
        len: usize,
        /// The longest tag allowed, in bytes.
        max: usize,
    },
    /// More blob-heat tags than a peer accepts in one announcement; a
    /// peer would refuse the whole announcement.
    #[error("it carries more than {max} blob-heat tags")]
    TooManyBlobHeatTags {
        /// The most blob-heat tags one announcement may carry.
        max: usize,
    },
    /// With capability parts off, the signed announcement does not fit
    /// one packet (DISC-01): announcements are not fragmented.
    #[error(
        "the signed announcement is {bytes} bytes and one packet carries at most {limit} \
         (with capability parts off, capability announcements are not fragmented; shrink \
         its tags or metadata, or turn capability parts on)"
    )]
    OverOnePacket {
        /// The signed announcement's wire length in bytes.
        bytes: usize,
        /// The most one packet carries.
        limit: usize,
    },
    /// With capability parts on, the set cannot be expressed as entries
    /// (for example a metadata key over 255 bytes).
    #[error("it cannot be announced as entries: {reason}")]
    NotEntries {
        /// Why the split into entries failed.
        reason: String,
    },
    /// With capability parts on, one entry's record is larger than a
    /// native receiver buffers, so every native peer would skip it.
    #[error(
        "its {entry_kind} entry {id:?} is {bytes} bytes and a receiver buffers at most {limit}"
    )]
    EntryTooLarge {
        /// The entry kind (`node`, `service`, `tool`, `model`, `tags`, `meta`).
        entry_kind: String,
        /// The entry id.
        id: String,
        /// The entry record's length in bytes.
        bytes: usize,
        /// The largest entry a native receiver buffers, in bytes.
        limit: usize,
    },
    /// With capability parts on, the entries together carry more than a
    /// receiver holds for one origin.
    #[error("its entries carry {bytes} bytes and a receiver holds at most {limit} per origin")]
    OverOriginBudget {
        /// The entry bodies' total length in bytes.
        bytes: usize,
        /// A receiver's per-origin budget, in bytes.
        limit: usize,
    },
}

fn refused_set_name(self_indexed: bool) -> &'static str {
    if self_indexed {
        "self-indexed"
    } else {
        "published"
    }
}

/// The prefix every announce-refusal wire string carries
/// ([`AnnounceRefusal::to_wire`]).
pub const ANNOUNCE_REFUSED_PREFIX: &str = "announce_refused:";

impl AnnounceRefusal {
    /// The stable classification token a caller (or a binding) branches
    /// on: snake_case, never renamed once shipped. Exhaustive by
    /// construction: a new variant does not compile until it has a kind.
    pub fn kind(&self) -> &'static str {
        match self {
            Self::TooManyTags { .. } => "too_many_tags",
            Self::TagTooLong { .. } => "tag_too_long",
            Self::TooManyBlobHeatTags { .. } => "too_many_blob_heat_tags",
            Self::OverOnePacket { .. } => "over_one_packet",
            Self::NotEntries { .. } => "not_entries",
            Self::EntryTooLarge { .. } => "entry_too_large",
            Self::OverOriginBudget { .. } => "over_origin_budget",
        }
    }

    /// The `announce_refused:<kind>: <message>` string a binding
    /// surfaces. `<message>` is the human-facing `Display` text and is
    /// never parsed for meaning.
    pub fn to_wire(&self) -> String {
        format!("{ANNOUNCE_REFUSED_PREFIX}{}: {self}", self.kind())
    }

    /// One canonical instance of every variant, in declaration order:
    /// the population of the shared fixture. Checked against the enum's
    /// own source by this module's tests, so a variant missing here fails.
    #[doc(hidden)]
    pub fn canonical_instances() -> Vec<Self> {
        vec![
            Self::TooManyTags {
                self_indexed: false,
                count: 8_193,
                max: 8_192,
            },
            Self::TagTooLong {
                self_indexed: true,
                index: 3,
                len: 300,
                max: 256,
            },
            Self::TooManyBlobHeatTags { max: 51 },
            Self::OverOnePacket {
                bytes: 9_216,
                limit: 8_088,
            },
            Self::NotEntries {
                reason: "fixture reason".to_owned(),
            },
            Self::EntryTooLarge {
                entry_kind: "tool".to_owned(),
                id: "fixture.tool".to_owned(),
                bytes: 1_048_600,
                limit: 1_048_576,
            },
            Self::OverOriginBudget {
                bytes: 8_388_700,
                limit: 8_388_608,
            },
        ]
    }
}

/// The reference parse every binding mirrors: the kind token of an
/// announce-refusal wire string, or `None` when `wire` is not one.
pub fn parse_announce_refused_wire(wire: &str) -> Option<&str> {
    let rest = wire.strip_prefix(ANNOUNCE_REFUSED_PREFIX)?;
    let (kind, _message) = rest.split_once(": ")?;
    let portable = !kind.is_empty()
        && kind
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_');
    portable.then_some(kind)
}

/// Rust's classification of an announce-refusal wire string: its kind,
/// when `wire` is one and names a kind this build knows; otherwise
/// `None`. What a binding calls instead of keeping its own kind table.
pub fn classify_announce_refused_wire(wire: &str) -> Option<&'static str> {
    let kind = parse_announce_refused_wire(wire)?;
    AnnounceRefusal::canonical_instances()
        .iter()
        .map(AnnounceRefusal::kind)
        .find(|known| *known == kind)
}

impl AdapterError {
    /// Whether the other node refused a session only because it has no room for
    /// another from the address this one came from. Another way there may do.
    pub fn is_refused_for_room(&self) -> bool {
        matches!(self, Self::SessionRefused(why) if why.ends_with(NO_ROOM))
    }

    /// The typed announce refusal this error carries, if it is one.
    pub fn announce_refusal(&self) -> Option<&AnnounceRefusal> {
        match self {
            Self::AnnounceRefused(refusal) => Some(refusal),
            _ => None,
        }
    }
}

impl AdapterError {
    /// Returns true if this error is retryable.
    #[inline]
    pub fn is_retryable(&self) -> bool {
        matches!(self, Self::Transient(_) | Self::Backpressure)
    }

    /// Returns true if this error is fatal.
    #[inline]
    pub fn is_fatal(&self) -> bool {
        matches!(self, Self::Fatal(_))
    }

    /// Returns true if this error means the adapter has been shut
    /// down. Callers can react to this without scraping the
    /// `Connection` message string.
    #[inline]
    pub fn is_shutdown(&self) -> bool {
        matches!(self, Self::Shutdown)
    }
}

/// Errors that can occur during event consumption/polling.
#[derive(Debug, Error)]
pub enum ConsumerError {
    /// Adapter error during polling.
    #[error("adapter error: {0}")]
    Adapter(#[from] AdapterError),

    /// Invalid cursor format.
    #[error("invalid cursor: {0}")]
    InvalidCursor(String),

    /// Invalid filter specification.
    #[error("invalid filter: {0}")]
    InvalidFilter(String),
}

/// Result type alias for ingestion operations.
pub type IngestionResult<T> = Result<T, IngestionError>;

/// Result type alias for adapter operations.
pub type AdapterResult<T> = Result<T, AdapterError>;

/// Result type alias for consumer operations.
pub type ConsumerResult<T> = Result<T, ConsumerError>;

#[cfg(test)]
mod tests {
    use super::*;

    fn make_serde_error() -> serde_json::Error {
        serde_json::from_str::<serde_json::Value>("not json").unwrap_err()
    }

    #[test]
    fn test_adapter_error_is_retryable() {
        assert!(AdapterError::Transient("temp".into()).is_retryable());
        assert!(AdapterError::Backpressure.is_retryable());
        assert!(!AdapterError::Fatal("dead".into()).is_retryable());
        assert!(!AdapterError::Connection("refused".into()).is_retryable());
        assert!(!AdapterError::Shutdown.is_retryable());
        assert!(!AdapterError::Serialization(make_serde_error()).is_retryable());
    }

    /// `Shutdown` is its own filterable category — distinct from
    /// generic `Connection` errors so observability tools can tell
    /// "sending to a stopped adapter" from "transport failure".
    #[test]
    fn test_adapter_error_is_shutdown_only_for_shutdown() {
        assert!(AdapterError::Shutdown.is_shutdown());
        assert!(!AdapterError::Connection("refused".into()).is_shutdown());
        assert!(!AdapterError::Fatal("dead".into()).is_shutdown());
        assert!(!AdapterError::Transient("temp".into()).is_shutdown());
        assert!(!AdapterError::Backpressure.is_shutdown());
    }

    /// Regression: BUG_REPORT.md #18 — `Serialization` previously stored
    /// the rendered error string and broke the `source()` chain. Wrapping
    /// `serde_json::Error` directly preserves the category/line/column.
    #[test]
    fn test_serialization_error_preserves_source() {
        let err = AdapterError::Serialization(make_serde_error());
        // The Display impl still renders the inner error.
        assert!(err.to_string().contains("serialization error"));
        // And the source chain points at the original serde_json::Error.
        let source = std::error::Error::source(&err)
            .expect("Serialization variant should expose its source");
        assert!(source.is::<serde_json::Error>());
    }

    #[test]
    fn test_adapter_error_is_fatal() {
        assert!(AdapterError::Fatal("dead".into()).is_fatal());
        assert!(!AdapterError::Transient("temp".into()).is_fatal());
        assert!(!AdapterError::Backpressure.is_fatal());
        assert!(!AdapterError::Connection("refused".into()).is_fatal());
    }

    #[test]
    fn test_error_display() {
        assert_eq!(
            IngestionError::Backpressure.to_string(),
            "backpressure: ring buffer full"
        );
        assert_eq!(
            IngestionError::Sampled.to_string(),
            "event dropped due to sampling"
        );
        assert_eq!(
            IngestionError::Unrouted.to_string(),
            "event has no routable shard"
        );
        assert_eq!(
            IngestionError::ShuttingDown.to_string(),
            "event bus is shutting down"
        );
        assert_eq!(
            AdapterError::Transient("timeout".into()).to_string(),
            "transient error: timeout"
        );
        assert_eq!(
            AdapterError::Fatal("crash".into()).to_string(),
            "fatal error: crash"
        );
        assert_eq!(
            AdapterError::Backpressure.to_string(),
            "backend backpressure"
        );
    }

    #[test]
    fn test_connection_error_not_retryable() {
        // Connection errors cover both transient failures ("send failed") and
        // permanent ones ("adapter not initialized"). Since we can't distinguish
        // them at the type level, Connection is conservatively non-retryable.
        // `bus::dispatch_batch` honors `is_retryable()` and skips the retry
        // loop when this returns false, so a Connection error drops the
        // batch immediately rather than burning the retry budget.
        assert!(!AdapterError::Connection("refused".into()).is_retryable());
        assert!(!AdapterError::Connection("adapter not initialized".into()).is_retryable());
    }

    #[test]
    fn test_consumer_error_from_adapter() {
        let adapter_err = AdapterError::Connection("refused".into());
        let consumer_err: ConsumerError = adapter_err.into();
        assert!(matches!(consumer_err, ConsumerError::Adapter(_)));
    }

    fn announce_refusal_fixture_path() -> std::path::PathBuf {
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests")
            .join("cross_lang_capability")
            .join("announce_refusal_vectors.json")
    }

    fn render_announce_refusal_vectors() -> String {
        let vectors: Vec<serde_json::Value> = AnnounceRefusal::canonical_instances()
            .iter()
            .map(|refusal| {
                serde_json::json!({
                    "kind": refusal.kind(),
                    "message": refusal.to_string(),
                    "wire": refusal.to_wire(),
                    "error": AdapterError::AnnounceRefused(refusal.clone()).to_string(),
                })
            })
            .collect();
        let doc = serde_json::json!({
            "description": "The canonical announce-refusal vocabulary (capability parts slice 6). Rust owns the classification (net::error::AnnounceRefusal::kind / to_wire; net_sdk::SdkError::AnnounceRefused); every language binding surfaces it verbatim and asserts against these vectors. A binding MUST recover `kind` from `wire` (prefix `announce_refused:`, the kind runs to the first `: `) and MUST NOT derive it from the message. `error` is the core AdapterError's Display. GENERATED - do not hand-edit; regenerate with: NET_REGENERATE_ANNOUNCE_REFUSAL_FIXTURE=1 cargo test --lib error::tests::the_announce_refusal_fixture_matches_the_classifier",
            "version": 1,
            "prefix": ANNOUNCE_REFUSED_PREFIX,
            "vectors": vectors,
        });
        let mut text = serde_json::to_string_pretty(&doc).expect("fixture serializes");
        text.push('\n');
        text
    }

    /// The drift guard of the shared announce-refusal fixture: a new or
    /// reclassified variant changes the render, which fails this until
    /// the fixture is regenerated; the regenerated fixture then fails
    /// every binding suite that has not caught up.
    #[test]
    fn the_announce_refusal_fixture_matches_the_classifier() {
        let path = announce_refusal_fixture_path();
        if std::env::var_os("NET_REGENERATE_ANNOUNCE_REFUSAL_FIXTURE").is_some() {
            std::fs::write(&path, render_announce_refusal_vectors()).expect("write fixture");
        }
        let checked_in = std::fs::read_to_string(&path)
            .unwrap_or_else(|e| panic!("read {}: {e}", path.display()));
        assert_eq!(
            checked_in.replace("\r\n", "\n"),
            render_announce_refusal_vectors(),
            "announce_refusal_vectors.json is stale - regenerate with:\n  \
             NET_REGENERATE_ANNOUNCE_REFUSAL_FIXTURE=1 cargo test --lib \
             error::tests::the_announce_refusal_fixture_matches_the_classifier"
        );
    }

    /// The canonical population names every variant `AnnounceRefusal`
    /// declares (read from this file's own source), once each, and every
    /// wire string parses back to its kind.
    #[test]
    fn the_canonical_announce_refusals_cover_every_variant() {
        let source = include_str!("error.rs");
        let body = source
            .split("pub enum AnnounceRefusal {")
            .nth(1)
            .and_then(|rest| rest.split("\n}\n").next())
            .expect("the enum body");
        let declared: Vec<&str> = body
            .lines()
            .filter_map(|line| {
                let line = line.strip_prefix("    ")?;
                let first = line.chars().next()?;
                if !first.is_ascii_uppercase() {
                    return None;
                }
                line.split([' ', '{', ',', '(']).next()
            })
            .collect();
        let population = AnnounceRefusal::canonical_instances();
        let names: Vec<String> = population
            .iter()
            .map(|r| {
                format!("{r:?}")
                    .split([' ', '{', '('])
                    .next()
                    .unwrap_or_default()
                    .to_owned()
            })
            .collect();
        assert_eq!(
            names, declared,
            "canonical_instances must list every variant in order"
        );
        let mut kinds: Vec<&str> = population.iter().map(AnnounceRefusal::kind).collect();
        for refusal in &population {
            assert_eq!(
                parse_announce_refused_wire(&refusal.to_wire()),
                Some(refusal.kind())
            );
            let err = AdapterError::AnnounceRefused(refusal.clone());
            assert_eq!(err.announce_refusal(), Some(refusal));
            assert!(!err.is_retryable() && !err.is_fatal() && !err.is_shutdown());
        }
        kinds.sort_unstable();
        kinds.dedup();
        assert_eq!(kinds.len(), population.len(), "kinds are distinct");
        for refusal in &population {
            assert_eq!(
                classify_announce_refused_wire(&refusal.to_wire()),
                Some(refusal.kind())
            );
        }
        assert_eq!(
            classify_announce_refused_wire("announce_refused:not_a_kind_yet: x"),
            None
        );
        assert_eq!(parse_announce_refused_wire("announce_refused:Bad: x"), None);
        assert_eq!(parse_announce_refused_wire("sensing:disabled: x"), None);
        assert!(AdapterError::Connection("x".into())
            .announce_refusal()
            .is_none());
    }
}
