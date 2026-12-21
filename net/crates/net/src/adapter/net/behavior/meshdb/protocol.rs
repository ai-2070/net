//! MeshDB wire protocol — request / response envelopes for
//! cross-node query execution.
//!
//! Phase B-3 lands the wire format. Phase B-4 plugs it into the
//! mesh's subprotocol dispatch + a `FederatedMeshQueryExecutor`
//! that fans out atomic operators to remote `target_nodes`.
//!
//! # Subprotocol slot
//!
//! [`SUBPROTOCOL_MESHDB`] (`0x0F00`) is the next slot after the
//! existing 0x0E00 (RedEX) per the subprotocol numbering in
//! `subprotocol/mod.rs`.
//!
//! # Envelope shape
//!
//! The wire is request / streaming-response — mirrors nRPC's
//! streaming pattern (see `cortex/rpc.rs`). One [`MeshDbRequest`]
//! flows caller → executor; zero or more [`MeshDbResponse`]
//! messages flow back. End-of-stream is signalled by either
//! [`MeshDbResponse::End`] or [`MeshDbResponse::Error`]; a
//! [`MeshDbResponse::Batch`] with `r#final = true` is a valid
//! coalesced "last batch + end" optimisation.
//!
//! All envelopes carry a `call_id: u64` so an out-of-band
//! [`MeshDbRequest::Cancel`] can be addressed to the right
//! in-flight call. `call_id` is opaque to the wire — the caller
//! assigns it.
//!
//! # Serialization
//!
//! Postcard is the canonical wire codec (matches the rest of
//! the substrate). The envelopes are also JSON-round-trippable
//! for tooling. Locked decision #1 (AST stability) implies that
//! response payloads riding inside [`ResultBatch::rows`] stay
//! postcard-compatible — the [`ResultRow`] type is `#[derive]`
//! Serialize so the wire format is stable.
//!
//! # Wire version
//!
//! An encoded [`MeshDbFrame`] is one [`MESHDB_WIRE_VERSION`] byte
//! followed by the postcard-encoded frame, with nothing after it.
//! [`MeshDbFrame::decode`] refuses another version and trailing
//! bytes, so a peer on a different wire version fails to decode
//! every frame instead of reading a frame of the other version as
//! one of its own (postcard alone ignores trailing bytes, so a
//! field appended to a variant would be dropped silently).

use serde::{Deserialize, Serialize};

use super::error::MeshError;
use super::executor::ExecuteOptions;
use super::planner::ExecutionPlan;
use super::query::ResultRow;

/// Subprotocol identifier for MeshDB query traffic. Sits in the
/// next free slot after RedEX replication (`0x0E00`).
pub const SUBPROTOCOL_MESHDB: u16 = 0x0F00;

/// The MeshDB wire version this build speaks: the first byte of
/// every encoded [`MeshDbFrame`].
///
/// - Version 1 had no version byte: a frame was the bare postcard
///   encoding, whose first byte is the [`MeshDbFrame`] tag (`0` or
///   `1`), and [`MeshDbRequest::Execute`] carried no options.
/// - Version 2 adds this byte and [`MeshDbRequest::Execute`]'s
///   `options` (BUG_AUDIT_2026_11_14 MDB-09).
///
/// A version-1 peer reads `2` as an unknown frame tag and drops the
/// frame without an answer; the federated executor's response
/// timeout ([`super::federated::DEFAULT_RESPONSE_TIMEOUT`]) ends such
/// a call with an error and moves to the next target. This build
/// refuses a frame that does not start with `2`, and answers a
/// version-1 request with a version-1 `Error` frame, so a version-1
/// caller fails at once; a version-1 response fails the call it
/// names. Versions are not negotiated: both ends must run the same
/// one. Start any future version above 2 for the same reason.
pub const MESHDB_WIRE_VERSION: u8 = 2;

/// Opaque continuation token. Returned by an executor that
/// surfaced [`MeshError::PartialResult`]; the caller hands it
/// back via [`MeshDbRequest::Resume`] to pick up where the
/// previous call left off.
///
/// The bytes are executor-private — callers MUST treat them
/// as opaque. The wrapper exists to keep the wire type
/// distinct from "any old `Vec<u8>`" in API signatures.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ContinuationToken(pub Vec<u8>);

impl ContinuationToken {
    /// Construct from raw bytes.
    pub fn new(bytes: Vec<u8>) -> Self {
        Self(bytes)
    }

    /// Borrow the underlying bytes.
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    /// Whether the token carries any state. An empty
    /// continuation token is conventionally "start from the
    /// beginning" — useful for the initial call.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

/// One chunk of rows from a streaming response.
///
/// `r#final = true` signals that this is the last batch in
/// the stream — the executor may optionally elide the trailing
/// [`MeshDbResponse::End`] when piggybacking is convenient.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ResultBatch {
    /// Rows in this batch. Empty Vec is legal (e.g. a final
    /// batch that just signals end-of-stream).
    pub rows: Vec<ResultRow>,
    /// Whether this is the last batch in the response stream.
    /// `r#` escapes the Rust keyword.
    pub r#final: bool,
}

impl ResultBatch {
    /// Construct a non-terminal batch.
    pub fn chunk(rows: Vec<ResultRow>) -> Self {
        Self {
            rows,
            r#final: false,
        }
    }

    /// Construct a terminal batch (optionally empty).
    pub fn last(rows: Vec<ResultRow>) -> Self {
        Self {
            rows,
            r#final: true,
        }
    }
}

/// Caller → executor request.
///
/// Three shapes:
/// - [`Execute`] — start a new query.
/// - [`Resume`] — continue from a previously-surfaced
///   [`ContinuationToken`].
/// - [`Cancel`] — request cancellation of an in-flight call.
///   Empty payload beyond the `call_id`, matching nRPC's
///   cancellation convention.
///
/// `#[non_exhaustive]` so phases C–F can add variants
/// (e.g. a `Subscribe` for continuous queries) without
/// breaking source-side users.
///
/// [`Execute`]: MeshDbRequest::Execute
/// [`Resume`]: MeshDbRequest::Resume
/// [`Cancel`]: MeshDbRequest::Cancel
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub enum MeshDbRequest {
    /// Start a new query. The executor responds with a stream
    /// of [`MeshDbResponse`] messages all carrying the same
    /// `call_id`.
    Execute {
        /// Caller-assigned id. Must be unique per (caller,
        /// executor) pair while in-flight.
        call_id: u64,
        /// Plan to execute.
        plan: ExecutionPlan,
        /// The caller's execution options. The server runs the
        /// plan with them, so a `bypass_cache` read is not served
        /// from, or written to, the server's result cache either
        /// (BUG_AUDIT_2026_11_14 MDB-09). See [`ExecuteOptions`]
        /// for why every field is safe to take from a peer.
        options: ExecuteOptions,
    },
    /// Resume a previously-paused query. The executor either
    /// continues streaming rows or surfaces a fresh
    /// [`MeshDbResponse::Error`].
    Resume {
        /// Caller-assigned id. May reuse a finished call's id;
        /// the executor disambiguates by the token, not the id.
        call_id: u64,
        /// Continuation token returned by the prior call's
        /// `PartialResult`.
        token: ContinuationToken,
    },
    /// Cancel an in-flight call. Matches nRPC's cooperative
    /// cancellation pattern: the executor flips its handle's
    /// cancel flag; the next row boundary terminates the
    /// stream with [`MeshError::QueryCancelled`] (delivered as
    /// [`MeshDbResponse::Error`]).
    Cancel {
        /// The `call_id` to cancel. No-op if no matching call
        /// is in flight.
        call_id: u64,
    },
    /// The caller has read `batches` more result batches of the call,
    /// so the server may send that many more. Only to a server that
    /// announces `MESHDB_STREAM_TAG`: one from before it fails to
    /// decode the frame.
    Grant {
        /// The call the batches were read from.
        call_id: u64,
        /// How many.
        batches: u32,
    },
}

/// Executor → caller streaming response.
///
/// Per `call_id`, the executor emits zero or more
/// [`Batch`] messages followed by exactly one terminal
/// ([`End`] or [`Error`]) — unless the terminal batch is
/// coalesced via [`ResultBatch::last`].
///
/// `#[non_exhaustive]` so phases C–F can add variants
/// (e.g. a `Progress` heartbeat for long-running queries).
///
/// [`Batch`]: MeshDbResponse::Batch
/// [`End`]: MeshDbResponse::End
/// [`Error`]: MeshDbResponse::Error
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub enum MeshDbResponse {
    /// One chunk of rows. May be the last (see the `final`
    /// field on [`ResultBatch`]).
    Batch {
        /// Matches the originating request's `call_id`.
        call_id: u64,
        /// The chunk.
        batch: ResultBatch,
    },
    /// Clean end of the response stream.
    End {
        /// Matches the originating request's `call_id`.
        call_id: u64,
    },
    /// Terminal error. Carries the full [`MeshError`] so the
    /// caller can decide whether to resume (via the
    /// continuation token in `PartialResult`) or fail.
    Error {
        /// Matches the originating request's `call_id`.
        call_id: u64,
        /// The error.
        error: MeshError,
    },
}

/// Single wire frame for `SUBPROTOCOL_MESHDB`. The subprotocol is
/// bidirectional — both sides can be initiator and responder for
/// different in-flight calls — so the on-wire envelope tags
/// whether the payload is a request or a response. The dispatcher
/// reads the tag to route to the local server (for `Request`s) or
/// to the matching in-flight caller (for `Response`s).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub enum MeshDbFrame {
    /// A request from this peer to us, addressed to our local
    /// `MeshDbInboundRouter` for execution.
    Request(MeshDbRequest),
    /// A response from this peer addressed to one of our
    /// in-flight calls; the transport demuxes by `call_id`.
    Response(MeshDbResponse),
}

impl MeshDbFrame {
    /// Encode to the wire: the [`MESHDB_WIRE_VERSION`] byte, then
    /// the frame (postcard).
    pub fn encode(&self) -> Result<Vec<u8>, postcard::Error> {
        postcard::to_extend(self, vec![MESHDB_WIRE_VERSION])
    }

    /// Decode from the wire. Refuses a frame of another
    /// [`MESHDB_WIRE_VERSION`], and bytes left over after the
    /// frame.
    pub fn decode(bytes: &[u8]) -> Result<Self, MeshDbFrameError> {
        let (&version, body) = bytes.split_first().ok_or(MeshDbFrameError::Empty)?;
        if version != MESHDB_WIRE_VERSION {
            return Err(MeshDbFrameError::WireVersion {
                got: version,
                expected: MESHDB_WIRE_VERSION,
            });
        }
        let (frame, rest) = postcard::take_from_bytes(body)?;
        if !rest.is_empty() {
            return Err(MeshDbFrameError::TrailingBytes(rest.len()));
        }
        Ok(frame)
    }
}

/// What a version-1 frame says, as far as answering it needs. A
/// version-1 frame is the bare postcard encoding: the [`MeshDbFrame`]
/// tag, the request or response tag, then (in every variant of both)
/// the `call_id`, all varints. Nothing past the `call_id` is read, so
/// the parts of the format that changed are never decoded.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LegacyFrame {
    /// A version-1 `Execute` or `Resume`: a caller waiting for an
    /// answer.
    Request {
        /// The request's call id.
        call_id: u64,
    },
    /// A version-1 `Cancel`: nothing to answer.
    Cancel,
    /// A version-1 response to `call_id`.
    Response {
        /// The call it answers.
        call_id: u64,
    },
}

impl LegacyFrame {
    /// Read the head of a version-1 frame, or `None` if `bytes` is
    /// not one.
    pub(crate) fn peek(bytes: &[u8]) -> Option<Self> {
        let (frame_tag, rest): (u32, _) = postcard::take_from_bytes(bytes).ok()?;
        let (inner_tag, rest): (u32, _) = postcard::take_from_bytes(rest).ok()?;
        let (call_id, _): (u64, _) = postcard::take_from_bytes(rest).ok()?;
        match (frame_tag, inner_tag) {
            (0, 0 | 1) => Some(Self::Request { call_id }),
            (0, 2) => Some(Self::Cancel),
            (1, 0..=2) => Some(Self::Response { call_id }),
            _ => None,
        }
    }

    /// A version-1 `Error` response to `call_id`, which a version-1
    /// caller decodes: `MeshDbFrame`, `MeshDbResponse` and
    /// `MeshError` encode as they did, less the version byte.
    pub(crate) fn encode_error(call_id: u64, error: MeshError) -> Result<Vec<u8>, postcard::Error> {
        postcard::to_allocvec(&MeshDbFrame::Response(MeshDbResponse::Error {
            call_id,
            error,
        }))
    }

    /// The error either side reports for a version-1 peer.
    pub(crate) fn mismatch_detail() -> String {
        format!(
            "the peer speaks MeshDB wire version 1 and this node version \
             {MESHDB_WIRE_VERSION}; upgrade both ends together"
        )
    }
}

/// Why [`MeshDbFrame::decode`] refused a frame.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum MeshDbFrameError {
    /// No bytes at all.
    #[error("empty meshdb frame")]
    Empty,
    /// The frame is of another wire version: the peer runs a
    /// different MeshDB wire (see [`MESHDB_WIRE_VERSION`]).
    #[error("meshdb wire version {got}; this node speaks version {expected}")]
    WireVersion {
        /// The version byte the frame carried.
        got: u8,
        /// [`MESHDB_WIRE_VERSION`].
        expected: u8,
    },
    /// The frame body does not decode.
    #[error("meshdb frame body: {0}")]
    Body(#[from] postcard::Error),
    /// The frame decoded with bytes left over, which this version
    /// does not read.
    #[error("{0} trailing bytes after the meshdb frame")]
    TrailingBytes(usize),
}

#[cfg(test)]
mod tests {
    use std::ops::Range;

    use super::super::query::SeqNum;
    use super::*;

    fn sample_row() -> ResultRow {
        ResultRow {
            origin: 0xABCD_EF01_2345_6789,
            seq: SeqNum(42),
            payload: b"hello".to_vec(),
        }
    }

    fn sample_plan() -> ExecutionPlan {
        use super::super::planner::{CostEstimate, OperatorNode, OperatorPlan};
        ExecutionPlan {
            root: OperatorNode {
                operator: OperatorPlan::LatestRead {
                    origin: 0xABCD_EF01_2345_6789,
                },
                target_nodes: vec![0xDEAD, 0xBEEF],
                cost: CostEstimate::default(),
            },
            total_cost: CostEstimate::default(),
        }
    }

    #[test]
    fn subprotocol_slot_is_stable() {
        // Pinned. Bumping this is a wire-incompat change and
        // requires a Phase note in MESHDB_PLAN.md.
        assert_eq!(SUBPROTOCOL_MESHDB, 0x0F00);
        // Pinned too. A version-1 peer must read this byte as an
        // unknown frame tag (its tags are 0 and 1).
        assert_eq!(MESHDB_WIRE_VERSION, 2);
    }

    #[test]
    fn continuation_token_round_trips_through_postcard() {
        let t = ContinuationToken::new(vec![1, 2, 3, 4, 5]);
        let bytes = postcard::to_allocvec(&t).expect("encode");
        let decoded: ContinuationToken = postcard::from_bytes(&bytes).expect("decode");
        assert_eq!(decoded, t);
        assert_eq!(decoded.as_bytes(), &[1, 2, 3, 4, 5]);
        assert!(!decoded.is_empty());
    }

    #[test]
    fn continuation_token_empty_round_trips() {
        let t = ContinuationToken::default();
        assert!(t.is_empty());
        let bytes = postcard::to_allocvec(&t).expect("encode");
        let decoded: ContinuationToken = postcard::from_bytes(&bytes).expect("decode");
        assert!(decoded.is_empty());
    }

    #[test]
    fn result_batch_chunk_vs_last_flags() {
        let chunk = ResultBatch::chunk(vec![sample_row()]);
        assert!(!chunk.r#final);
        let last = ResultBatch::last(vec![sample_row()]);
        assert!(last.r#final);
        // Empty terminal batch is legal.
        let empty_last = ResultBatch::last(vec![]);
        assert!(empty_last.r#final);
        assert!(empty_last.rows.is_empty());
    }

    #[test]
    fn result_batch_round_trips_through_postcard() {
        let b = ResultBatch::chunk(vec![sample_row(), sample_row()]);
        let bytes = postcard::to_allocvec(&b).expect("encode");
        let decoded: ResultBatch = postcard::from_bytes(&bytes).expect("decode");
        assert_eq!(decoded, b);
    }

    #[test]
    fn request_execute_round_trips() {
        let req = MeshDbRequest::Execute {
            call_id: 0x1234_5678_9ABC_DEF0,
            plan: sample_plan(),
            options: ExecuteOptions::default(),
        };
        let bytes = postcard::to_allocvec(&req).expect("encode");
        let decoded: MeshDbRequest = postcard::from_bytes(&bytes).expect("decode");
        assert_eq!(decoded, req);
    }

    #[test]
    fn request_resume_round_trips() {
        let req = MeshDbRequest::Resume {
            call_id: 7,
            token: ContinuationToken::new(b"opaque-cursor-bytes".to_vec()),
        };
        let bytes = postcard::to_allocvec(&req).expect("encode");
        let decoded: MeshDbRequest = postcard::from_bytes(&bytes).expect("decode");
        assert_eq!(decoded, req);
    }

    #[test]
    fn request_cancel_round_trips_with_no_extra_payload() {
        // Cancel mirrors nRPC: empty beyond the call_id.
        let req = MeshDbRequest::Cancel { call_id: 99 };
        let bytes = postcard::to_allocvec(&req).expect("encode");
        let decoded: MeshDbRequest = postcard::from_bytes(&bytes).expect("decode");
        assert_eq!(decoded, req);
    }

    #[test]
    fn request_grant_round_trips() {
        let req = MeshDbRequest::Grant {
            call_id: 5,
            batches: 31,
        };
        let bytes = postcard::to_allocvec(&req).expect("encode");
        let decoded: MeshDbRequest = postcard::from_bytes(&bytes).expect("decode");
        assert_eq!(decoded, req);
    }

    #[test]
    fn response_batch_round_trips() {
        let resp = MeshDbResponse::Batch {
            call_id: 1,
            batch: ResultBatch::chunk(vec![sample_row()]),
        };
        let bytes = postcard::to_allocvec(&resp).expect("encode");
        let decoded: MeshDbResponse = postcard::from_bytes(&bytes).expect("decode");
        assert_eq!(decoded, resp);
    }

    #[test]
    fn response_end_round_trips() {
        let resp = MeshDbResponse::End { call_id: 1 };
        let bytes = postcard::to_allocvec(&resp).expect("encode");
        let decoded: MeshDbResponse = postcard::from_bytes(&bytes).expect("decode");
        assert_eq!(decoded, resp);
    }

    #[test]
    fn response_error_round_trips_all_mesh_error_variants() {
        // Pin the wire-friendliness of every MeshError variant
        // that the executor can surface. If a future variant
        // breaks postcard, this test fails loudly.
        let cases = vec![
            MeshError::HistoricalRangeUnavailable {
                origin: 0xAA,
                requested: SeqNum(10)..SeqNum(20),
                available: vec![SeqNum(0)..SeqNum(5)],
            },
            MeshError::LineageMaxDepthExceeded {
                origin: 0xBB,
                depth: 16,
            },
            MeshError::LineageCycleDetected {
                origin: 0xCC,
                cycle: vec![0xCC, 0xDD, 0xCC],
            },
            MeshError::JoinMemoryExceeded {
                strategy: "broadcast".to_string(),
                threshold_bytes: 1 << 20,
            },
            MeshError::QueryBudgetExceeded {
                metric: super::super::error::BudgetMetric::MaxRows,
                used: 1001,
                limit: 1000,
            },
            MeshError::PartialResult {
                rows: vec![sample_row()],
                continuation: b"cursor".to_vec(),
                reason: "watermark expired".to_string(),
            },
            MeshError::PlannerError {
                detail: "test".to_string(),
            },
            MeshError::ExecutorError {
                node: 0xEE,
                detail: "boom".to_string(),
            },
            MeshError::NoCapableHolder {
                origin: 0xFF,
                requirement: "causal:abc".to_string(),
            },
            MeshError::QueryCancelled,
        ];
        for err in cases {
            let resp = MeshDbResponse::Error {
                call_id: 42,
                error: err,
            };
            let bytes = postcard::to_allocvec(&resp).expect("encode");
            let decoded: MeshDbResponse = postcard::from_bytes(&bytes).expect("decode");
            // Can't assert equality on Range<SeqNum> via
            // PartialEq derive? It does derive PartialEq on
            // MeshError. Smoke-test via Debug equality.
            assert_eq!(format!("{decoded:?}"), format!("{resp:?}"));
        }
    }

    #[test]
    fn full_session_round_trips_through_postcard() {
        // A realistic session: Execute, two Batches, an End.
        let session = vec![MeshDbRequest::Execute {
            call_id: 1,
            plan: sample_plan(),
            options: ExecuteOptions::default(),
        }];
        let responses = vec![
            MeshDbResponse::Batch {
                call_id: 1,
                batch: ResultBatch::chunk(vec![sample_row()]),
            },
            MeshDbResponse::Batch {
                call_id: 1,
                batch: ResultBatch::last(vec![sample_row()]),
            },
            MeshDbResponse::End { call_id: 1 },
        ];
        for r in &session {
            let bytes = postcard::to_allocvec(r).expect("encode");
            let _: MeshDbRequest = postcard::from_bytes(&bytes).expect("decode");
        }
        for r in &responses {
            let bytes = postcard::to_allocvec(r).expect("encode");
            let _: MeshDbResponse = postcard::from_bytes(&bytes).expect("decode");
        }
    }

    #[test]
    fn frame_round_trips_request_and_response_through_postcard() {
        // The unified wire frame the mesh's subprotocol dispatch
        // sees: a tagged enum that demuxes inbound bytes into
        // either a server-side request or a caller-side response.
        let request_frame = MeshDbFrame::Request(MeshDbRequest::Execute {
            call_id: 0xDEAD_BEEF,
            plan: sample_plan(),
            options: ExecuteOptions::default(),
        });
        let bytes = request_frame.encode().expect("encode request frame");
        let decoded = MeshDbFrame::decode(&bytes).expect("decode request frame");
        assert_eq!(decoded, request_frame);

        let response_frame = MeshDbFrame::Response(MeshDbResponse::Batch {
            call_id: 0xDEAD_BEEF,
            batch: ResultBatch::last(vec![sample_row()]),
        });
        let bytes = response_frame.encode().expect("encode response frame");
        let decoded = MeshDbFrame::decode(&bytes).expect("decode response frame");
        assert_eq!(decoded, response_frame);
    }

    /// MDB-09: the caller's options travel in `Execute`, every
    /// field intact, including a TTL no real caller would pick.
    #[test]
    fn request_execute_carries_its_options() {
        use super::super::cache::CachePolicy;
        use std::time::Duration;

        for options in [
            ExecuteOptions {
                bypass_cache: true,
                cache_policy: CachePolicy::default(),
            },
            ExecuteOptions {
                bypass_cache: false,
                cache_policy: CachePolicy::Permanent,
            },
            ExecuteOptions {
                bypass_cache: false,
                cache_policy: CachePolicy::TimeBound {
                    ttl: Duration::new(u64::MAX, 999_999_999),
                },
            },
        ] {
            let frame = MeshDbFrame::Request(MeshDbRequest::Execute {
                call_id: 3,
                plan: sample_plan(),
                options,
            });
            let decoded = MeshDbFrame::decode(&frame.encode().expect("encode")).expect("decode");
            assert_eq!(decoded, frame);
        }
    }

    /// An encoded frame starts with the wire version, and a frame of
    /// version 1 (the bare postcard encoding, no version byte) is
    /// refused by version rather than read as one of this version.
    #[test]
    fn frame_carries_and_checks_the_wire_version() {
        let frame = MeshDbFrame::Response(MeshDbResponse::End { call_id: 5 });
        let bytes = frame.encode().expect("encode");
        assert_eq!(bytes[0], MESHDB_WIRE_VERSION);
        assert_eq!(MeshDbFrame::decode(&bytes).expect("decode"), frame);

        let v1 = postcard::to_allocvec(&frame).expect("v1 encode");
        assert!(matches!(
            MeshDbFrame::decode(&v1),
            Err(MeshDbFrameError::WireVersion {
                got: 1,
                expected: MESHDB_WIRE_VERSION
            })
        ));
        assert!(matches!(
            MeshDbFrame::decode(&[]),
            Err(MeshDbFrameError::Empty)
        ));
    }

    /// A frame with bytes after it is refused. Postcard alone would
    /// ignore them, which is how a field appended to a variant by a
    /// newer peer would be dropped without notice.
    #[test]
    fn frame_decode_refuses_trailing_bytes() {
        let mut bytes = MeshDbFrame::Response(MeshDbResponse::End { call_id: 5 })
            .encode()
            .expect("encode");
        bytes.push(0);
        assert!(matches!(
            MeshDbFrame::decode(&bytes),
            Err(MeshDbFrameError::TrailingBytes(1))
        ));
    }

    #[test]
    fn frame_decode_rejects_garbage() {
        // A handful of garbage byte sequences must not match
        // either variant via postcard's discriminant prefix.
        // Smoke-test that an arbitrary prefix-zero byte leads
        // to a decode error rather than silent acceptance.
        let result = MeshDbFrame::decode(&[0xFF, 0xFF, 0xFF, 0xFF]);
        assert!(result.is_err());
        // The right version byte in front of garbage is still refused.
        let result = MeshDbFrame::decode(&[MESHDB_WIRE_VERSION, 0xFF, 0xFF, 0xFF, 0xFF]);
        assert!(matches!(result, Err(MeshDbFrameError::Body(_))));
    }

    #[test]
    fn envelopes_round_trip_through_json() {
        // JSON is the tooling form per the plan. Just ensure
        // they all encode + decode round-trip without panic.
        let req = MeshDbRequest::Execute {
            call_id: 1,
            plan: sample_plan(),
            options: ExecuteOptions::default(),
        };
        let json = serde_json::to_string(&req).expect("json encode");
        let _: MeshDbRequest = serde_json::from_str(&json).expect("json decode");

        let resp = MeshDbResponse::Batch {
            call_id: 1,
            batch: ResultBatch::chunk(vec![sample_row()]),
        };
        let json = serde_json::to_string(&resp).expect("json encode");
        let _: MeshDbResponse = serde_json::from_str(&json).expect("json decode");
    }

    // Suppress unused-import warning when no error variant
    // actually pulls Range into scope.
    #[allow(dead_code)]
    fn _range_in_scope() -> Range<SeqNum> {
        SeqNum(0)..SeqNum(1)
    }
}
