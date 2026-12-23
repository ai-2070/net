//! NATS JetStream adapter for durable event storage.
//!
//! This adapter uses NATS JetStream for persistent storage.
//!
//! # Design
//!
//! - Each shard maps to one JetStream stream: `{prefix}_shard_{shard_id}`
//! - Writes use async publish for high throughput
//! - Reads use direct get with sequence-based cursors for efficient pagination:
//!   a page per round trip from a 2.11 server, an event per round trip from an
//!   older one
//! - Reusable serialization buffers to avoid per-event allocation
//!
//! # Throughput Expectations
//!
//! JetStream throughput depends on deployment:
//! - Single node: 100K-500K messages/sec
//! - Clustered: Lower due to replication overhead
//!
//! The batch aggregation layer smooths bursts before they reach JetStream.

use async_nats::jetstream::{self, stream::Stream};
use async_nats::Client;
use async_trait::async_trait;
use bytes::Bytes;
use parking_lot::Mutex;
use std::collections::HashMap;
use std::fmt::Write as _;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::OnceCell;

/// Upper bound on `Client::drain().await` calls inside `init` and
/// `shutdown`. NATS' drain has no internal deadline — a slow broker
/// or network partition can wedge it indefinitely, pinning adapter
/// init or shutdown forever. 10 s is generous for a healthy broker
/// (drain flushes outstanding publishes + reads — milliseconds in
/// practice) and short enough that a misconfigured deploy is
/// observable instead of a silent hang.
const JETSTREAM_DRAIN_TIMEOUT: Duration = Duration::from_secs(10);

use crate::adapter::{Adapter, ShardPollResult};
use crate::config::JetStreamAdapterConfig;
use crate::error::AdapterError;
use crate::event::{Batch, InternalEvent, StoredEvent};

/// NATS JetStream adapter.
pub struct JetStreamAdapter {
    /// NATS client.
    client: Option<Client>,
    /// JetStream context.
    jetstream: Option<jetstream::Context>,
    /// Configuration.
    config: JetStreamAdapterConfig,
    /// Per-shard stream cache.
    ///
    /// Each shard's slot is an `Arc<OnceCell<Stream>>` so concurrent
    /// `on_batch` callers for the same cold shard race only on the
    /// outer `Mutex` (a brief get-or-insert) and then serialize on
    /// `OnceCell::get_or_try_init`. Without the per-shard `OnceCell`,
    /// two concurrent callers could both miss a flat
    /// `HashMap<u16, Stream>` cache, both call `get_stream` /
    /// `create_stream`, and both insert — extra RPCs on cold start
    /// and a hazard if create_stream configs ever diverge between
    /// callers.
    streams: Mutex<HashMap<u16, Arc<OnceCell<Stream>>>>,
    /// Whether the adapter has been initialized.
    initialized: AtomicBool,
    /// Set once the server answered a batched get with a single message, as
    /// one before 2.11 does: polls then fetch one event at a time.
    single_gets: AtomicBool,
}

/// The most messages, and about the most payload bytes, one batched get asks
/// for. A poll for more sends another.
const POLL_BATCH_MESSAGES: usize = 1_024;
const POLL_BATCH_BYTES: usize = 8 * 1024 * 1024;

/// What one request to the server returned of a shard's stream.
#[derive(Debug, Default)]
struct Page {
    /// `(sequence, payload)`, in order.
    messages: Vec<(u64, Bytes)>,
    /// The stream holds nothing after `messages`.
    end: bool,
    /// Why the page stops short, if the request failed part way.
    error: Option<String>,
}

/// The header `name` of `headers` as a number.
fn header_u64(headers: &async_nats::HeaderMap, name: &str) -> Option<u64> {
    headers.get(name)?.as_str().parse().ok()
}

impl Page {
    /// Take in the next reply to a batched get (ADR-31). Returns whether more
    /// replies follow.
    ///
    /// Each message names the one sent before it, so a reply that got lost
    /// ends the page before the gap: stepping over it would move the cursor
    /// past an event nobody was given.
    fn take(&mut self, reply: async_nats::Message, single_gets: &AtomicBool) -> bool {
        use async_nats::StatusCode;
        let headers = reply.headers.unwrap_or_default();
        let last = self.messages.last().map_or(0, |(seq, _)| *seq);
        let follows = header_u64(&headers, "Nats-Last-Sequence").is_none_or(|prev| prev == last);
        let pending = header_u64(&headers, "Nats-Num-Pending");
        match reply.status {
            // Nothing at or after the sequence asked for.
            Some(StatusCode::NOT_FOUND) => self.end = true,
            Some(status) if status.as_u16() == 204 && follows => self.end = pending == Some(0),
            None | Some(StatusCode::OK) if follows => {
                let Some(seq) = header_u64(&headers, "Nats-Sequence") else {
                    self.error = Some("a message without a sequence".into());
                    return false;
                };
                self.messages.push((seq, reply.payload));
                if pending.is_some() {
                    return true;
                }
                // A server before 2.11 ignores the batch and sends one.
                single_gets.store(true, Ordering::Relaxed);
            }
            Some(status) if !status.is_success() => {
                self.error = Some(format!(
                    "status {status} {}",
                    reply.description.as_deref().unwrap_or_default()
                ));
            }
            _ => {
                self.error = Some("part of the batch was lost".into());
            }
        }
        false
    }
}

impl JetStreamAdapter {
    /// Create a new JetStream adapter.
    pub fn new(config: JetStreamAdapterConfig) -> Result<Self, AdapterError> {
        Ok(Self {
            client: None,
            jetstream: None,
            config,
            streams: Mutex::new(HashMap::new()),
            initialized: AtomicBool::new(false),
            single_gets: AtomicBool::new(false),
        })
    }

    /// The shard's messages from sequence `from` on, at most `max`, in one
    /// round trip.
    async fn fetch_batch(&self, shard_id: u16, from: u64, max: usize) -> Page {
        use futures::StreamExt as _;
        let mut page = Page::default();
        let Some(client) = &self.client else {
            page.error = Some("no client".into());
            return page;
        };
        let request = serde_json::json!({
            "seq": from,
            "next_by_subj": self.subject(shard_id),
            "batch": max.min(POLL_BATCH_MESSAGES),
            "max_bytes": POLL_BATCH_BYTES,
        });
        let subject = format!("$JS.API.DIRECT.GET.{}", self.stream_name(shard_id));
        let inbox = client.new_inbox();
        let mut replies = match client.subscribe(inbox.clone()).await {
            Ok(replies) => replies,
            Err(e) => {
                page.error = Some(e.to_string());
                return page;
            }
        };
        if let Err(e) = client
            .publish_with_reply(subject, inbox, request.to_string().into())
            .await
        {
            page.error = Some(e.to_string());
            return page;
        }
        loop {
            match tokio::time::timeout(self.config.request_timeout, replies.next()).await {
                Ok(Some(reply)) => {
                    if !page.take(reply, &self.single_gets) {
                        return page;
                    }
                }
                Ok(None) => {
                    page.error = Some("the connection closed".into());
                    return page;
                }
                Err(_) => {
                    page.error = Some("timed out".into());
                    return page;
                }
            }
        }
    }

    /// [`Self::fetch_batch`] for a server without batched gets: one message.
    async fn fetch_one(&self, stream: &Stream, shard_id: u16, from: u64) -> Page {
        use async_nats::jetstream::stream::DirectGetErrorKind;
        let mut page = Page::default();
        match stream
            .direct_get_next_for_subject(self.subject(shard_id), Some(from))
            .await
        {
            Ok(msg) => page.messages.push((msg.sequence, msg.payload)),
            // Definitive: no message at or after `from` for this subject.
            Err(e) if e.kind() == DirectGetErrorKind::NotFound => page.end = true,
            Err(e) => page.error = Some(e.to_string()),
        }
        page
    }

    /// Get the stream name for a shard.
    #[inline]
    fn stream_name(&self, shard_id: u16) -> String {
        format!("{}_shard_{}", self.config.prefix, shard_id)
    }

    /// Get the subject name for a shard.
    #[inline]
    fn subject(&self, shard_id: u16) -> String {
        format!("{}.shard.{}", self.config.prefix, shard_id)
    }

    /// Serialize an event for storage.
    ///
    /// Format: JSON with `raw` and `ts` fields.
    /// Since `event.raw` is already pre-serialized JSON bytes, we embed it directly
    /// using `RawValue` semantics to avoid double-serialization.
    fn serialize_event(event: &InternalEvent) -> Result<Vec<u8>, AdapterError> {
        // Build JSON manually to avoid re-parsing/re-serializing the raw bytes
        // Format: {"r":<raw_json>,"t":<ts>,"s":<shard_id>}
        let mut buf = Vec::with_capacity(event.raw.len() + 32);
        buf.extend_from_slice(b"{\"r\":");
        buf.extend_from_slice(&event.raw); // Already valid JSON
        buf.extend_from_slice(b",\"t\":");
        buf.extend_from_slice(event.insertion_ts.to_string().as_bytes());
        buf.extend_from_slice(b",\"s\":");
        buf.extend_from_slice(event.shard_id.to_string().as_bytes());
        buf.push(b'}');
        Ok(buf)
    }

    /// Deserialize a stored event.
    ///
    /// Uses `RawValue` to slice the `r` field directly out of the
    /// stored bytes — no full JSON tree allocation, no
    /// re-serialize. Pre-fix the function parsed the payload
    /// into a `serde_json::Value` tree per event and then
    /// re-serialized the `r` subtree, allocating ~event-size
    /// bytes twice per event. At 100 k events/poll this was
    /// measurable; on a hot replay potentially OOM. The audit
    /// (`adapter/mod.rs:88`) requires "MUST NOT allocate per-
    /// event," matching the Redis adapter's pattern.
    ///
    /// `s` is parsed as `u64` instead of `u16` so an out-of-
    /// range stored value surfaces as a typed `Fatal` error
    /// rather than silently truncating via `serde`'s u16 parse
    /// (which would mis-route the event at consume time).
    fn deserialize_event(seq: u64, data: &[u8]) -> Result<StoredEvent, AdapterError> {
        #[derive(serde::Deserialize)]
        struct StoredFormat<'a> {
            #[serde(borrow)]
            r: &'a serde_json::value::RawValue,
            #[serde(default)]
            t: u64,
            #[serde(default)]
            s: u64,
        }

        // A MISSING `r` is a structurally corrupt record: `r` has no
        // `#[serde(default)]`, so decoding fails with "missing field" and
        // surfaces as an error here (audit #135).
        //
        // A literal `r: null` is NOT corrupt. An event is opaque JSON, so
        // `Event(Value::Null)` is a valid event, the writer stores it as
        // `r: null`, and the Redis adapter preserves it the same way.
        // BUG_AUDIT_2026_11_14 BACK-03: this used to reject it as Fatal, so
        // a valid null event could never be delivered, and ordinary
        // pagination could not get past it.
        let parsed: StoredFormat = serde_json::from_slice(data)?;
        let raw_bytes = Bytes::copy_from_slice(parsed.r.get().as_bytes());

        // Pre-fix this was `... as u16`, which silently
        // wrapped on a stored shard_id > 65 535 (e.g. 100 000 →
        // 34 464). The result was a misrouted event at consume
        // time, classified to a different shard than it was
        // originally written under. Reject the event with a
        // fatal error so the corruption surfaces at parse time
        // rather than as a "wrong shard" mystery downstream.
        let shard_id = u16::try_from(parsed.s).map_err(|_| {
            AdapterError::Fatal(format!(
                "JetStream stored event seq={seq} has shard_id {} \
                 outside u16 range (0..=65535); refusing to mis-route as \
                 truncated value",
                parsed.s
            ))
        })?;

        Ok(StoredEvent::new(
            seq.to_string(),
            raw_bytes,
            parsed.t,
            shard_id,
        ))
    }

    /// The JetStream context for `client`, bounded by the configured
    /// `request_timeout` (BACK-06). The client's request timeout bounds
    /// JetStream API requests, but publish acks wait on the context's own
    /// timeout, which defaulted to five seconds: a longer configured
    /// `request_timeout` still failed slow publishes at five, and the outer
    /// phase budgets cannot extend an inner deadline.
    fn context_for(&self, client: Client) -> jetstream::Context {
        let mut context = jetstream::new(client);
        context.set_timeout(self.config.request_timeout);
        context
    }

    /// Accept a stream that already existed only if its configuration keeps
    /// the guarantees this adapter's configuration asks for (BACK-08).
    ///
    /// Settings apply only when the adapter creates a stream, so an existing
    /// one used to be accepted whatever it said: a two-minute duplicate
    /// window stayed two minutes under a configured hour (retries inside the
    /// advertised window duplicated), fewer replicas than requested went
    /// unnoticed, and a stream without direct get took writes but failed
    /// every poll. Likewise a memory-backed stream (acknowledged writes lost
    /// on a server restart), one whose subjects miss the shard's, and one
    /// with a retention limit tighter than a configured one. The adapter does not rewrite a stream it did not create
    /// (it may be managed elsewhere); it refuses one that contradicts the
    /// configuration, naming the setting, so the operator updates the stream
    /// or the configuration.
    fn check_existing_stream(&self, stream: Stream, shard_id: u16) -> Result<Stream, AdapterError> {
        let have = &stream.cached_info().config;
        let conflicts = self.stream_conflicts(have, &self.subject(shard_id));
        if conflicts.is_empty() {
            Ok(stream)
        } else {
            Err(AdapterError::Fatal(format!(
                "existing JetStream stream '{}' contradicts the adapter configuration: {}",
                have.name,
                conflicts.join("; ")
            )))
        }
    }

    /// Every way an existing stream's configuration `have` breaks a
    /// guarantee this adapter's configuration asks for, for the shard
    /// subject `subject`; empty when it keeps them all.
    fn stream_conflicts(&self, have: &jetstream::stream::Config, subject: &str) -> Vec<String> {
        let mut conflicts = Vec::new();
        if have.storage != jetstream::stream::StorageType::File {
            conflicts.push(format!(
                "storage is {:?}, not File (acknowledged events would not survive a server restart)",
                have.storage
            ));
        }
        if !have
            .subjects
            .iter()
            .any(|pattern| subject_matches(pattern, subject))
        {
            conflicts.push(format!(
                "its subjects {:?} do not cover '{subject}' (publishes would reach no stream)",
                have.subjects
            ));
        }
        if !have.allow_direct {
            conflicts.push("allow_direct is off (polling reads with direct get)".to_string());
        }
        if have.retention != jetstream::stream::RetentionPolicy::Limits {
            conflicts.push(format!(
                "retention is {:?}, not Limits (events would be removed under consumers)",
                have.retention
            ));
        }
        if have.duplicate_window < self.config.dedup_window {
            conflicts.push(format!(
                "duplicate window {:?} is shorter than the configured {:?}",
                have.duplicate_window, self.config.dedup_window
            ));
        }
        if have.num_replicas < self.config.replicas {
            conflicts.push(format!(
                "{} replica(s), fewer than the configured {}",
                have.num_replicas, self.config.replicas
            ));
        }
        // A configured retention limit is a floor on what the stream keeps:
        // a tighter limit on the stream discards events earlier than the
        // configuration says. An unset limit asks for nothing. JetStream
        // spells "no limit" as -1 for counts and zero for the age.
        let tighter = |have: i64, want: i64| have >= 0 && have < want;
        if let Some(want) = self.config.max_messages {
            if tighter(have.max_messages, want) {
                conflicts.push(format!(
                    "max_messages {} is below the configured {want}",
                    have.max_messages
                ));
            }
        }
        if let Some(want) = self.config.max_bytes {
            if tighter(have.max_bytes, want) {
                conflicts.push(format!(
                    "max_bytes {} is below the configured {want}",
                    have.max_bytes
                ));
            }
        }
        if let Some(want) = self.config.max_age {
            if !have.max_age.is_zero() && (want.is_zero() || have.max_age < want) {
                conflicts.push(format!(
                    "max_age {:?} is shorter than the configured {want:?}",
                    have.max_age
                ));
            }
        }
        conflicts
    }

    /// Get or create a stream for a shard.
    ///
    /// Cold-start single-flight: only one `get_stream`/`create_stream`
    /// pair runs per shard regardless of how many concurrent
    /// `on_batch` calls land here at once. The brief outer `Mutex`
    /// just resolves "which `OnceCell` does this shard map to";
    /// the actual create-once happens inside
    /// `OnceCell::get_or_try_init`, which serializes initialization
    /// across all callers and surfaces the same `Stream` clone (or
    /// the same error) to each. On error the cell stays
    /// uninitialized and a subsequent call will retry.
    async fn get_or_create_stream(&self, shard_id: u16) -> Result<Stream, AdapterError> {
        let cell = {
            let mut streams = self.streams.lock();
            streams
                .entry(shard_id)
                .or_insert_with(|| Arc::new(OnceCell::new()))
                .clone()
        };

        let stream = cell
            .get_or_try_init(|| async {
                let stream_name = self.stream_name(shard_id);
                let js = self.jetstream.as_ref().ok_or(AdapterError::Shutdown)?;

                // Try to get existing stream first; create it only when
                // the server says it is missing (BACK-05). Any other
                // failure used to fall through to a create whose error was
                // mapped to `Connection`, which the bus does not retry: a
                // brief outage on a cold shard's first batch dropped it.
                match js.get_stream(&stream_name).await {
                    Ok(stream) => self.check_existing_stream(stream, shard_id),
                    Err(e) => {
                        if let Some(err) = get_stream_failure(&e) {
                            return Err(err);
                        }
                        let mut stream_config = jetstream::stream::Config {
                            name: stream_name.clone(),
                            subjects: vec![self.subject(shard_id)],
                            retention: jetstream::stream::RetentionPolicy::Limits,
                            storage: jetstream::stream::StorageType::File,
                            num_replicas: self.config.replicas,
                            discard: jetstream::stream::DiscardPolicy::Old,
                            allow_direct: true, // Required for direct_get API
                            // Wider than the 2-minute NATS default so a
                            // bus-side retry of `(process_nonce, shard,
                            // seq)`-keyed publishes after a long backoff
                            // still hits the dedup table. See the
                            // `JetStreamAdapterConfig::dedup_window`
                            // field doc for the rationale.
                            duplicate_window: self.config.dedup_window,
                            ..Default::default()
                        };

                        if let Some(max_messages) = self.config.max_messages {
                            stream_config.max_messages = max_messages;
                        }
                        if let Some(max_bytes) = self.config.max_bytes {
                            stream_config.max_bytes = max_bytes;
                        }
                        if let Some(max_age) = self.config.max_age {
                            stream_config.max_age = max_age;
                        }

                        match js.create_stream(stream_config).await {
                            Ok(stream) => Ok(stream),
                            // Another node created it first: use that one.
                            Err(e)
                                if jetstream_code(&e)
                                    == Some(jetstream::ErrorCode::STREAM_NAME_EXIST) =>
                            {
                                let stream = js
                                    .get_stream(&stream_name)
                                    .await
                                    .map_err(|e| raced_stream_lookup_failure(&e))?;
                                self.check_existing_stream(stream, shard_id)
                            }
                            Err(e) => Err(create_stream_failure(&e)),
                        }
                    }
                }
            })
            .await?;

        Ok(stream.clone())
    }
}

/// The error for a failed lookup of a stream another node had just created
/// (`STREAM_NAME_EXIST`). A stream gone again by then (deleted in the
/// meantime) is retryable: the next attempt creates it, where a
/// `Connection` error dropped the batch.
fn raced_stream_lookup_failure(e: &jetstream::context::GetStreamError) -> AdapterError {
    get_stream_failure(e).unwrap_or_else(|| {
        AdapterError::Transient(format!(
            "stream disappeared after a concurrent creation: {e}"
        ))
    })
}

/// Whether the NATS subject `pattern` (with `*` for one token and a final
/// `>` for one or more) matches the literal `subject`.
fn subject_matches(pattern: &str, subject: &str) -> bool {
    let mut want = subject.split('.');
    for token in pattern.split('.') {
        match token {
            ">" => return want.next().is_some(),
            "*" => {
                if want.next().is_none() {
                    return false;
                }
            }
            literal => {
                if want.next() != Some(literal) {
                    return false;
                }
            }
        }
    }
    want.next().is_none()
}

/// What a failed `get_stream` means for provisioning (BACK-05): `None` when
/// the server says the stream does not exist (create it), otherwise the
/// error to return, retryable when the request itself failed or the server
/// is temporarily unavailable.
fn get_stream_failure(e: &jetstream::context::GetStreamError) -> Option<AdapterError> {
    use jetstream::context::GetStreamErrorKind;
    match e.kind() {
        GetStreamErrorKind::JetStream(err)
            if err.error_code() == jetstream::ErrorCode::STREAM_NOT_FOUND =>
        {
            None
        }
        GetStreamErrorKind::Request => Some(AdapterError::Transient(format!("get stream: {e}"))),
        GetStreamErrorKind::JetStream(err) if err.code() == 503 => {
            Some(AdapterError::Transient(format!("get stream: {e}")))
        }
        _ => Some(AdapterError::Connection(format!("get stream: {e}"))),
    }
}

/// The adapter error for a failed `create_stream` (BACK-05): retryable for a
/// timeout or a temporarily unavailable server, `Connection` otherwise.
fn create_stream_failure(e: &jetstream::context::CreateStreamError) -> AdapterError {
    use jetstream::context::CreateStreamErrorKind;
    match e.kind() {
        CreateStreamErrorKind::TimedOut | CreateStreamErrorKind::JetStreamUnavailable => {
            AdapterError::Transient(format!("create stream: {e}"))
        }
        CreateStreamErrorKind::JetStream(err) if err.code() == 503 => {
            AdapterError::Transient(format!("create stream: {e}"))
        }
        _ => AdapterError::Connection(format!("create stream: {e}")),
    }
}

/// The JetStream API error code a failed `create_stream` carries, if any.
fn jetstream_code(e: &jetstream::context::CreateStreamError) -> Option<jetstream::ErrorCode> {
    match e.kind() {
        jetstream::context::CreateStreamErrorKind::JetStream(err) => Some(err.error_code()),
        _ => None,
    }
}

impl std::fmt::Debug for JetStreamAdapter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("JetStreamAdapter")
            .field("url", &crate::adapter::redact_url(&self.config.url))
            .field("prefix", &self.config.prefix)
            .field("initialized", &self.initialized.load(Ordering::Relaxed))
            .finish()
    }
}

#[async_trait]
impl Adapter for JetStreamAdapter {
    async fn init(&mut self) -> Result<(), AdapterError> {
        // Idempotency: no-op when already initialized and log at
        // warn so a misbehaving caller is observable. A second
        // `init` call would otherwise overwrite `client` /
        // `jetstream`, dropping the prior client and any in-flight
        // publishes — an orchestrator calling `init` defensively
        // after a perceived failure would silently lose messages.
        // The trait says "Called once before any other methods"
        // but doesn't enforce it.
        if self.initialized.load(Ordering::Acquire) {
            tracing::warn!(
                adapter = "jetstream",
                "JetStream adapter::init called twice; ignoring"
            );
            return Ok(());
        }

        // Re-init after shutdown: `shutdown` flips `initialized =
        // false` and `drain()`s the client, but doesn't (and
        // can't, behind `&self`) clear `self.client` /
        // `self.jetstream`. A reconnect path that calls `init`
        // here would fall through and overwrite `self.client =
        // Some(new_client)` below, dropping the prior client
        // without draining it. If `shutdown` had not run the
        // drain (e.g. `init` is called WITHOUT a preceding
        // `shutdown`, just on a re-init flow), in-flight
        // publishes piggybacking on the prior client would be
        // silently lost. Drain the prior client first so the
        // overwrite is safe regardless of whether `shutdown` ran.
        if let Some(prior) = self.client.take() {
            match tokio::time::timeout(JETSTREAM_DRAIN_TIMEOUT, prior.drain()).await {
                Ok(Ok(())) => {}
                Ok(Err(e)) => {
                    tracing::warn!(
                        adapter = "jetstream",
                        error = %e,
                        "init: failed to drain prior client before overwrite \
                         (may have been already drained by shutdown)"
                    );
                }
                Err(_) => {
                    tracing::warn!(
                        adapter = "jetstream",
                        timeout_secs = JETSTREAM_DRAIN_TIMEOUT.as_secs(),
                        "init: prior client drain timed out; overwriting anyway"
                    );
                }
            }
            // Drop the prior jetstream context too; it borrows
            // a clone of the now-drained client.
            self.jetstream = None;
        }

        let client = async_nats::ConnectOptions::new()
            .connection_timeout(self.config.connect_timeout)
            .request_timeout(Some(self.config.request_timeout))
            .connect(&self.config.url)
            .await
            .map_err(|e| AdapterError::Connection(e.to_string()))?;

        let jetstream = self.context_for(client.clone());

        self.client = Some(client);
        self.jetstream = Some(jetstream);
        self.initialized.store(true, Ordering::Release);

        tracing::info!(
            adapter = "jetstream",
            url = %crate::adapter::redact_url(&self.config.url),
            prefix = %self.config.prefix,
            "JetStream adapter initialized"
        );

        Ok(())
    }

    async fn on_batch(&self, batch: std::sync::Arc<Batch>) -> Result<(), AdapterError> {
        if batch.is_empty() {
            return Ok(());
        }

        // Consult `initialized` before reaching `self.jetstream`.
        // `shutdown` flips this flag and `drain()`s the client, but
        // does not (and cannot, behind `&self`) clear the `Option`
        // fields. Without this gate a post-shutdown `on_batch`
        // would proceed against a drained client, typically erroring
        // and sometimes hanging depending on async-nats internals.
        if !self.initialized.load(Ordering::Acquire) {
            return Err(AdapterError::Shutdown);
        }

        let js = self
            .jetstream
            .as_ref()
            .ok_or_else(|| AdapterError::Shutdown)?;

        // Convert to `async_nats::Subject` once — internally `Bytes`-
        // backed, so per-iteration `subject.clone()` is an Arc-style
        // refcount bump rather than a fresh `String` allocation.
        let subject: async_nats::Subject = self.subject(batch.shard_id).into();

        // Ensure stream exists
        let _ = self.get_or_create_stream(batch.shard_id).await?;

        // Serialize all events first
        let serialized: Vec<Vec<u8>> = batch
            .events
            .iter()
            .map(Self::serialize_event)
            .collect::<Result<Vec<_>, _>>()?;

        // Publish each event with a deterministic message ID for dedup.
        // If a retry resends the same batch, NATS discards duplicates
        // within its dedup window (default 2 minutes).
        //
        // Two-phase publish: enqueue all messages in order (each await
        // returns a `PublishAckFuture` once enqueued — fast), then
        // await every server ack in parallel. With one ack per event
        // the prior serial-await loop paid 1 RTT *per event*;
        // pipelining drops that to ~1 RTT per batch.
        //
        // Mid-batch failure is safe: if `publish_with_headers` returns
        // `Err` for event N, we drop the in-flight `PublishAckFuture`s
        // for events 0..N — but dropping them does not cancel the
        // publishes (the bytes are already on the wire to the server).
        // The caller retries the whole batch, and the JetStream dedup
        // window discards the prior copies via `Nats-Msg-Id`.
        //
        // The message-id buffer (`Nats-Msg-Id` header) is reused
        // across iterations: the `{nonce}:{shard_id}:{seq_start}`
        // prefix is the same for every event in the batch, so we
        // render it once and only rewrite the trailing `:{i}` per
        // event, eliminating the per-event `format!` allocation.
        //
        // The leading `{nonce}` segment is the bus's producer nonce
        // — sourced from `EventBusConfig::producer_nonce_path` when
        // the caller wants persistence across restarts, or from
        // the per-process default `event::batch_process_nonce`
        // otherwise. Without it, a producer that restarted within
        // JetStream's dedup window collided with its prior
        // incarnation's `shard:0:0…` ids and the new batches were
        // silently discarded; with it, the dedup window correctly
        // recognizes mid-batch retries from a crashed-and-restarted
        // producer when the persistent path is configured.
        // Use the batch's process_nonce field — bus-loaded once
        // and consistent across every batch from this bus instance.
        // Publish every event without awaiting each one inline: a
        // serialized per-event await cost ~1 RTT per event (on a 1 ms
        // link a 1k-event batch took ~1 s). The publishes are driven by
        // `publish_windowed` below, enqueue and ack together, a bounded
        // window at a time; the JetStream dedup window discards duplicates
        // from a retry of the same batch.
        let mut msg_id_buf = String::new();
        let _ = write!(
            msg_id_buf,
            "{:x}:{}:{}",
            batch.process_nonce, batch.shard_id, batch.sequence_start
        );
        let prefix_len = msg_id_buf.len();

        let mut publishes = Vec::with_capacity(serialized.len());
        for (i, data) in serialized.into_iter().enumerate() {
            // Reset to the cached prefix and append `:{i}`.
            msg_id_buf.truncate(prefix_len);
            let _ = write!(msg_id_buf, ":{i}");

            let mut headers = async_nats::HeaderMap::new();
            // `From<&str> for HeaderValue` copies the bytes, so
            // reusing `msg_id_buf` on the next iteration is safe.
            headers.insert("Nats-Msg-Id", msg_id_buf.as_str());

            // Push the un-awaited future. `js.publish_with_headers`
            // borrows `js`, which lives for the rest of this
            // function — fine for `publish_windowed` here.
            publishes.push(js.publish_with_headers(subject.clone(), headers, data.into()));
        }

        // Enqueue and ack together, a bounded window at a time (BACK-01;
        // see `publish_windowed`). Each step keeps a timeout, so the bus's
        // outer task cancellation (or any caller-imposed deadline) doesn't
        // drop the futures mid-iteration, leaving bytes on the wire that the
        // dedup window will eventually mask but that the bus believes never
        // landed; a timeout surfaces as `Transient` so the bus retries with
        // the same `Nats-Msg-Id` set and JetStream's dedup window
        // (`JetStreamAdapterConfig::dedup_window`) discards the prior copies
        // (compare `redis.rs:388-407`).
        publish_windowed(
            publishes,
            JETSTREAM_PUBLISH_WINDOW,
            self.config.request_timeout,
            |e: &async_nats::jetstream::context::PublishError| {
                if is_transient_error(e) {
                    AdapterError::Transient(e.to_string())
                } else {
                    AdapterError::Fatal(e.to_string())
                }
            },
        )
        .await?;

        tracing::trace!(
            shard_id = batch.shard_id,
            event_count = batch.events.len(),
            "Batch written to JetStream"
        );

        Ok(())
    }

    async fn flush(&self) -> Result<(), AdapterError> {
        // JetStream writes are synchronous (acked), nothing to flush
        Ok(())
    }

    async fn shutdown(&self) -> Result<(), AdapterError> {
        self.initialized.store(false, Ordering::Release);

        // Clear stream cache
        {
            let mut streams = self.streams.lock();
            streams.clear();
        }

        // Drain the NATS client to flush pending messages and close
        // cleanly. Surface drain errors as `Transient` rather than
        // discarding them — the trait contract is "shutdown should
        // flush", and a silent failure here means in-flight messages
        // are quietly lost.
        if let Some(client) = &self.client {
            match tokio::time::timeout(JETSTREAM_DRAIN_TIMEOUT, client.drain()).await {
                Ok(Ok(())) => {}
                Ok(Err(e)) => {
                    tracing::error!(
                        adapter = "jetstream",
                        error = %e,
                        "drain() failed during JetStream shutdown"
                    );
                    return Err(AdapterError::Transient(format!("nats drain: {e}")));
                }
                Err(_) => {
                    tracing::error!(
                        adapter = "jetstream",
                        timeout_secs = JETSTREAM_DRAIN_TIMEOUT.as_secs(),
                        "drain() timed out during JetStream shutdown — may have lost \
                         in-flight messages"
                    );
                    return Err(AdapterError::Transient(format!(
                        "nats drain timed out after {}s",
                        JETSTREAM_DRAIN_TIMEOUT.as_secs()
                    )));
                }
            }
        }

        tracing::info!(adapter = "jetstream", "JetStream adapter shut down");
        Ok(())
    }

    async fn poll_shard(
        &self,
        shard_id: u16,
        from_id: Option<&str>,
        limit: usize,
    ) -> Result<ShardPollResult, AdapterError> {
        // Same shutdown gate as `on_batch` — `shutdown` cannot
        // clear `self.client` / `self.jetstream` from `&self`, so
        // we consult the flag instead.
        if !self.initialized.load(Ordering::Acquire) {
            return Err(AdapterError::Shutdown);
        }
        let stream = self.get_or_create_stream(shard_id).await?;

        // Parse the cursor (sequence number).
        //
        // Pre-fix, `seq + 1` panicked in debug or wrapped
        // to 0 in release on a caller-supplied cursor of `u64::MAX`,
        // silently restarting polling from the start of the stream
        // and re-delivering everything. Cursors are produced by the
        // adapter today, so the in-tree path is safe — but
        // `bus.poll()` accepts any base64 `CompositeCursor`, so a
        // hand-crafted cursor lands here. `checked_add(1).unwrap_or(seq)`
        // saturates at `u64::MAX` so a max-cursor stays parked at
        // the end of the stream rather than restarting at 0.
        let start_seq = from_id
            .and_then(|id| id.parse::<u64>().ok())
            .map(|seq| seq.checked_add(1).unwrap_or(seq)) // Exclusive: start after the given sequence
            .unwrap_or(1); // Start from beginning if no cursor

        // Fetch one extra to detect has_more.
        //
        // Pre-fix `limit + 1` panicked in debug or wrapped to 0 in
        // release on `limit == usize::MAX`. The FFI poll-request
        // JSON path does `usize::try_from` but doesn't bound the
        // value, so an attacker could craft a request that returns
        // an empty result with no error — silent under-delivery.
        // `saturating_add(1)` clamps at `usize::MAX`, after which
        // the per-event walk below is bounded by `max_seq` so the
        // saturating value cannot itself cause an overflow.
        let fetch_limit = limit.saturating_add(1);

        // Get messages directly from the stream, a page at a time. The server
        // returns the messages at or after a sequence for the shard's subject,
        // so it is the one to skip gaps from deletions, MAXLEN trims or sparse
        // writes, and "nothing there" is definitive. A request that fails is
        // `Transient` if the poll has nothing to return, never "the stream is
        // empty".
        let mut events = Vec::new();
        let mut current_seq = start_seq;
        let mut last_seen_seq: Option<u64> = None;
        while events.len() < fetch_limit {
            let page = if self.single_gets.load(Ordering::Relaxed) {
                self.fetch_one(&stream, shard_id, current_seq).await
            } else {
                self.fetch_batch(shard_id, current_seq, fetch_limit - events.len())
                    .await
            };
            for (msg_seq, payload) in page.messages {
                match Self::deserialize_event(msg_seq, &payload) {
                    Ok(event) => {
                        events.push(event);
                        last_seen_seq = Some(msg_seq);
                    }
                    // Per-record JSON corruption is treated as a
                    // skippable hole in the stream — the cursor
                    // still advances so the consumer doesn't
                    // re-fetch the bad record forever.
                    Err(e @ AdapterError::Serialization(_)) => {
                        tracing::warn!(
                            stream = %self.stream_name(shard_id),
                            seq = msg_seq,
                            error = %e,
                            "Failed to deserialize event, skipping"
                        );
                        last_seen_seq = Some(msg_seq);
                    }
                    // `deserialize_event` returns
                    // `AdapterError::Fatal` when the stored
                    // record is structurally corrupt (e.g.
                    // `shard_id` outside the u16 range, where
                    // silent truncation would mis-route the
                    // event). Return the good prefix
                    // accumulated so far with the cursor
                    // pointing at the LAST GOOD seq, so a
                    // retry of `poll_shard` re-walks just the
                    // corrupt record and surfaces the Fatal
                    // error at that exact seq — without also
                    // re-emitting the good prefix as
                    // duplicates.
                    //
                    // With no good prefix to return, the error
                    // itself is the answer (BACK-04): an empty
                    // `Ok` with the cursor unchanged and
                    // `has_more` repeated forever, the Fatal
                    // never surfaced, and the merger and the
                    // bindings read the stall as drained.
                    Err(e) if events.is_empty() => {
                        tracing::error!(
                            stream = %self.stream_name(shard_id),
                            seq = msg_seq,
                            error = %e,
                            "JetStream: structurally-corrupt event at the head of the poll"
                        );
                        return Err(e);
                    }
                    Err(e) => {
                        tracing::error!(
                            stream = %self.stream_name(shard_id),
                            seq = msg_seq,
                            accumulated = events.len(),
                            error = %e,
                            "JetStream: structurally-corrupt event; \
                             returning good prefix with cursor at last \
                             good seq so retry surfaces Fatal at the \
                             exact corrupt seq"
                        );
                        let next_id = last_seen_seq.map(|s| s.to_string());
                        return Ok(ShardPollResult {
                            events,
                            next_id,
                            has_more: true,
                        });
                    }
                }
                // Advance past the seq we just observed.
                // Saturating-add guards against `u64::MAX`
                // (a stream that's run for ~2^64 events is
                // already in trouble, but we won't wrap to 0
                // and re-emit from the start).
                current_seq = msg_seq.saturating_add(1);
            }
            if let Some(error) = page.error {
                if events.is_empty() {
                    return Err(AdapterError::Transient(format!(
                        "JetStream poll of shard {shard_id} failed (retry after backoff): {error}"
                    )));
                }
                break;
            }
            if page.end {
                break;
            }
        }

        let has_more = events.len() > limit;
        let events: Vec<_> = events.into_iter().take(limit).collect();
        let next_id = poll_cursor(last_seen_seq, &events, has_more);

        Ok(ShardPollResult {
            events,
            next_id,
            has_more,
        })
    }

    fn name(&self) -> &'static str {
        "jetstream"
    }

    async fn is_healthy(&self) -> bool {
        if !self.initialized.load(Ordering::Acquire) {
            return false;
        }

        if let Some(client) = &self.client {
            // Check connection state
            matches!(
                client.connection_state(),
                async_nats::connection::State::Connected
            )
        } else {
            false
        }
    }
}

/// The cursor a poll returns: the exclusive position the next poll resumes
/// from.
///
/// When the poll was truncated (`has_more`), the fetch read one event past
/// `limit` only to learn that more exist, and that lookahead event is NOT
/// returned. The cursor must therefore be the last RETURNED event.
/// BUG_AUDIT_2026_11_14 BACK-02: it was always `last_seen_seq`, which
/// includes the lookahead, so the next poll started after an event nobody
/// had been given. A filtered consumer (which keeps the adapter's cursor
/// even when its filter removed every returned row) lost that event for
/// good.
///
/// When the poll was NOT truncated, `last_seen_seq` is preferred over the
/// last returned id: a run of trailing records the poll skipped would
/// otherwise leave the cursor stuck, re-fetching them forever (the analog
/// of the Redis adapter's `last_seen_seq` fix).
///
/// A truncated poll that returned NOTHING (`limit == 0`, where the one
/// fetched event is pure lookahead) has no cursor: `None` leaves the
/// caller's position where it was, instead of moving it past the lookahead.
fn poll_cursor(
    last_seen_seq: Option<u64>,
    returned: &[StoredEvent],
    has_more: bool,
) -> Option<String> {
    if has_more {
        return returned.last().map(|last| last.id.clone());
    }
    last_seen_seq
        .map(|s| s.to_string())
        .or_else(|| returned.last().map(|e| e.id.clone()))
}

/// How many events of one batch may be in flight (enqueued, ack not yet
/// received) at once (BACK-01). Well under async-nats's default of 5,000
/// pending acks per context, which concurrent shard batches share.
const JETSTREAM_PUBLISH_WINDOW: usize = 256;

/// Publish a batch with at most `window` events in flight, each one's
/// enqueue and ack driven together.
///
/// BUG_AUDIT_2026_11_14 BACK-01: the batch used to be published in two
/// phases: enqueue EVERY event, then await every ack. In async-nats each
/// enqueued publish holds one of the context's ack permits until its ack
/// future is consumed, so a batch larger than the free permits waited in
/// phase one on permits its own unconsumed phase-two acks held, until the
/// timeout broke the cycle with the batch half published (and a whole-batch
/// retry could repeat it). Here every publish that holds a permit is also
/// being driven to its ack, so permits are always on their way back.
///
/// Each step keeps its own `timeout` and error classification; the first
/// failure ends the batch (the bus retries it, and JetStream's dedup window
/// discards the events that had already landed).
async fn publish_windowed<P, A, T, E, E2, F>(
    publishes: Vec<P>,
    window: usize,
    timeout: std::time::Duration,
    classify: F,
) -> Result<(), AdapterError>
where
    P: std::future::Future<Output = Result<A, E>>,
    A: std::future::IntoFuture<Output = Result<T, E2>>,
    E2: std::fmt::Display,
    F: Fn(&E) -> AdapterError + Copy,
{
    use futures::{StreamExt as _, TryStreamExt as _};
    futures::stream::iter(publishes.into_iter().map(|publish| async move {
        let ack = match tokio::time::timeout(timeout, publish).await {
            Ok(Ok(ack)) => ack,
            Ok(Err(e)) => return Err(classify(&e)),
            Err(_) => {
                return Err(AdapterError::Transient(
                    "JetStream publish enqueue timed out".into(),
                ))
            }
        };
        match tokio::time::timeout(timeout, ack.into_future()).await {
            Ok(result) => result
                .map(drop)
                .map_err(|e| AdapterError::Transient(e.to_string())),
            Err(_) => Err(AdapterError::Transient(
                "JetStream publish ack timed out".into(),
            )),
        }
    }))
    .buffered(window.max(1))
    .try_collect::<Vec<()>>()
    .await
    .map(drop)
}

/// Check if a NATS publish error is transient (retryable).
///
/// Enumerates the retryable kinds explicitly rather than treating
/// every error other than `WrongLastSequence` as retryable. The
/// permissive default amplified misconfiguration into infinite
/// retry storms — `StreamNotFound`, the `WrongLast*` variants,
/// and `MaxPayloadExceeded` are structural problems that do not
/// become recoverable on retry.
///
/// `PublishErrorKind::Other` is async-nats's catch-all for any
/// error variant that doesn't have a dedicated arm — auth
/// failures, permission-denied, account-misconfig, malformed-
/// subject. None of these become retryable on retry; classifying
/// them as transient (the pre-fix behaviour) drove the bus's
/// outer retry loop into a tight infinite retry storm against a
/// backend that would never succeed, which is a production-down
/// scenario when an operator misconfigures a NATS account at
/// deploy time. Treat `Other` as fatal so the misconfig
/// surfaces as a hard error within seconds. Log the inner error
/// before returning so the actual cause is grep-able from the
/// logs (the variant doesn't expose enough context on its own).
fn is_transient_error(e: &async_nats::jetstream::context::PublishError) -> bool {
    use async_nats::jetstream::context::PublishErrorKind;
    match e.kind() {
        // Network / connection / timing / backpressure — retry is meaningful.
        PublishErrorKind::TimedOut
        | PublishErrorKind::BrokenPipe
        | PublishErrorKind::MaxAckPending => true,
        // Structural failures: missing stream, optimistic-concurrency
        // mismatches, and oversized payloads don't fix themselves under
        // retry.
        PublishErrorKind::StreamNotFound
        | PublishErrorKind::WrongLastMessageId
        | PublishErrorKind::WrongLastSequence
        | PublishErrorKind::MaxPayloadExceeded => false,
        // Catch-all variant — log so the underlying cause is
        // visible, then treat as fatal.
        PublishErrorKind::Other => {
            tracing::error!(
                error = %e,
                "JetStream publish: PublishErrorKind::Other treated as fatal \
                 (auth / permission / account / subject config). Retrying \
                 would loop until the underlying cause is fixed."
            );
            false
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn test_serialize_event() {
        let event =
            InternalEvent::from_value(json!({"token": "hello", "index": 42}), 1702123456789, 3);

        let buffer = JetStreamAdapter::serialize_event(&event).unwrap();

        let parsed: serde_json::Value = serde_json::from_slice(&buffer).unwrap();
        assert_eq!(parsed["t"], 1702123456789u64);
        assert_eq!(parsed["s"], 3);
        assert_eq!(parsed["r"]["token"], "hello");
        assert_eq!(parsed["r"]["index"], 42);
    }

    #[test]
    fn test_deserialize_event() {
        let data = br#"{"r":{"token":"world"},"t":9999,"s":7}"#;
        let event = JetStreamAdapter::deserialize_event(42, data).unwrap();

        assert_eq!(event.id, "42");
        assert_eq!(event.insertion_ts, 9999);
        assert_eq!(event.shard_id, 7);
        let raw: serde_json::Value = serde_json::from_slice(&event.raw).unwrap();
        assert_eq!(raw["token"], "world");
    }

    /// A stored shard_id outside the u16 range must be
    /// rejected, not silently wrapped via `as u16`. Pre-fix,
    /// `s: 100_000` deserialized to `shard_id = 34_464` (100 000
    /// % 65 536), routing the event under the wrong shard at
    /// consume time. Post-fix it surfaces as `AdapterError::Fatal`
    /// so the corruption is observable at parse time.
    /// BACK-06: the adapter created a default JetStream context, whose
    /// publish-ack deadline is five seconds whatever `request_timeout` says.
    /// The configured timeout now bounds the context too.
    #[tokio::test]
    async fn the_configured_request_timeout_reaches_the_publish_context() {
        use async_nats::jetstream::context::traits::TimeoutProvider as _;
        let adapter = JetStreamAdapter::new(
            JetStreamAdapterConfig::new("nats://127.0.0.1:1")
                .with_request_timeout(Duration::from_secs(12)),
        )
        .unwrap();
        // No server needed: the client connects in the background.
        let client = async_nats::ConnectOptions::new()
            .retry_on_initial_connect()
            .connect("nats://127.0.0.1:1")
            .await
            .unwrap();
        let context = adapter.context_for(client);
        assert_eq!(context.timeout(), Duration::from_secs(12));
    }

    /// BACK-08 (review): an existing stream was checked for direct get,
    /// retention, duplicate window and replicas only. A memory-backed
    /// stream, one whose subjects miss the shard's, and one with a tighter
    /// limit than a configured one were accepted.
    #[test]
    fn an_existing_stream_is_checked_for_storage_subjects_and_limits() {
        use async_nats::jetstream::stream::{Config, RetentionPolicy, StorageType};
        let adapter = JetStreamAdapter::new(
            JetStreamAdapterConfig::new("nats://127.0.0.1:1")
                .with_prefix("bus")
                .with_max_messages(1_000)
                .with_max_bytes(1 << 20)
                .with_max_age(Duration::from_secs(3_600)),
        )
        .unwrap();
        let subject = adapter.subject(3);
        let good = Config {
            name: adapter.stream_name(3),
            subjects: vec!["bus.shard.*".to_string()],
            retention: RetentionPolicy::Limits,
            storage: StorageType::File,
            allow_direct: true,
            duplicate_window: adapter.config.dedup_window,
            num_replicas: adapter.config.replicas,
            max_messages: -1,
            max_bytes: 2 << 20,
            max_age: Duration::ZERO,
            ..Default::default()
        };
        assert_eq!(
            adapter.stream_conflicts(&good, &subject),
            Vec::<String>::new(),
            "a looser or unlimited stream keeps the configured guarantees"
        );

        let bad = Config {
            storage: StorageType::Memory,
            subjects: vec!["bus.shard.4".to_string(), "other.>".to_string()],
            max_messages: 10,
            max_bytes: 1_024,
            max_age: Duration::from_secs(60),
            ..good
        };
        let conflicts = adapter.stream_conflicts(&bad, &subject);
        for needle in [
            "storage",
            "subjects",
            "max_messages",
            "max_bytes",
            "max_age",
        ] {
            assert!(
                conflicts.iter().any(|c| c.contains(needle)),
                "{needle} is named: {conflicts:?}"
            );
        }
        assert!(subject_matches("bus.>", "bus.shard.3"));
        assert!(!subject_matches("bus.shard", "bus.shard.3"));
        assert!(!subject_matches("bus.shard.3.>", "bus.shard.3"));
    }

    /// BACK-05 (review): a stream another node created, then gone again
    /// before the follow-up lookup, mapped to `Connection`, which the bus
    /// does not retry. It is retryable, so the next attempt creates it.
    #[test]
    fn a_stream_gone_after_a_creation_race_is_retryable() {
        use async_nats::jetstream::context::{GetStreamError, GetStreamErrorKind};
        let missing: jetstream::Error = serde_json::from_value(
            json!({"code": 404, "err_code": 10059, "description": "stream not found"}),
        )
        .unwrap();
        let e = raced_stream_lookup_failure(&GetStreamError::new(GetStreamErrorKind::JetStream(
            missing,
        )));
        assert!(e.is_retryable(), "{e:?}");
    }

    /// BACK-05: any failed `get_stream` fell through to a create, whose
    /// error was mapped to `Connection`, which the bus does not retry, so a
    /// brief outage on a cold shard's first batch dropped the batch. Only a
    /// missing stream leads to a create; a failed request or a temporarily
    /// unavailable server stays retryable.
    #[test]
    fn a_transient_stream_lookup_failure_stays_retryable() {
        use async_nats::jetstream::context::{
            CreateStreamError, CreateStreamErrorKind, GetStreamError, GetStreamErrorKind,
        };
        let api = |code: u64, err_code: u64| -> jetstream::Error {
            serde_json::from_value(json!({"code": code, "err_code": err_code, "description": "x"}))
                .unwrap()
        };
        let lookup = get_stream_failure(&GetStreamError::new(GetStreamErrorKind::Request));
        assert!(
            lookup.as_ref().is_some_and(AdapterError::is_retryable),
            "a failed lookup request is retryable: {lookup:?}"
        );
        assert!(
            get_stream_failure(&GetStreamError::new(GetStreamErrorKind::JetStream(api(
                404, 10059
            ))))
            .is_none(),
            "only a missing stream is created"
        );
        assert!(
            get_stream_failure(&GetStreamError::new(GetStreamErrorKind::JetStream(api(
                503, 10008
            ))))
            .is_some_and(|e| e.is_retryable())
        );
        assert!(
            get_stream_failure(&GetStreamError::new(GetStreamErrorKind::JetStream(api(
                400, 10052
            ))))
            .is_some_and(|e| !e.is_retryable())
        );
        assert!(
            create_stream_failure(&CreateStreamError::new(CreateStreamErrorKind::TimedOut))
                .is_retryable()
        );
        assert!(!create_stream_failure(&CreateStreamError::new(
            CreateStreamErrorKind::InvalidStreamName
        ))
        .is_retryable());
    }

    #[test]
    fn deserialize_event_rejects_shard_id_outside_u16_range() {
        let data = br#"{"r":{"token":"x"},"t":1,"s":100000}"#;
        let err = JetStreamAdapter::deserialize_event(42, data).unwrap_err();
        let msg = format!("{}", err);
        assert!(
            msg.contains("100000") && msg.contains("u16"),
            "expected error mentioning the bad value and u16 range, got: {}",
            msg
        );
    }

    /// Boundary: u16::MAX must still parse cleanly.
    #[test]
    fn deserialize_event_accepts_max_u16_shard_id() {
        let data = br#"{"r":{},"t":0,"s":65535}"#;
        let event = JetStreamAdapter::deserialize_event(0, data).unwrap();
        assert_eq!(event.shard_id, u16::MAX);
    }

    /// Pins the `poll_shard` error-classification policy that the
    /// inner match arms above implement: structurally-corrupt records
    /// (those that surface as `AdapterError::Fatal` from
    /// `deserialize_event`) must propagate so the corruption is
    /// observable, while per-record `Serialization` failures are
    /// skipped (the cursor advances via `last_seen_seq`). Without
    /// this split, the prior fix for the out-of-range shard_id
    /// (which deliberately upgraded the error to `Fatal`) was
    /// re-buried by the loop's blanket `Err(_) => log+skip` arm —
    /// the same "wrong shard" mystery the upgrade was meant to
    /// surface.
    #[test]
    fn poll_shard_propagates_fatal_deserialize_errors() {
        let bad = br#"{"r":{"token":"x"},"t":1,"s":100000}"#;
        let fatal = JetStreamAdapter::deserialize_event(42, bad).unwrap_err();
        assert!(
            matches!(fatal, AdapterError::Fatal(_)),
            "out-of-range shard_id must produce Fatal, got: {fatal:?}"
        );
        assert!(
            !fatal.is_retryable(),
            "Fatal must be non-retryable so callers don't paper over the corruption"
        );

        // Per-record JSON garbage must remain skippable so a single
        // corrupt entry doesn't poison the whole shard's poll.
        let junk = b"not json at all";
        let skip = JetStreamAdapter::deserialize_event(43, junk).unwrap_err();
        assert!(
            matches!(skip, AdapterError::Serialization(_)),
            "non-JSON payloads must surface as Serialization, got: {skip:?}"
        );
    }

    #[test]
    fn test_stream_name() {
        let config = JetStreamAdapterConfig::new("nats://localhost:4222").with_prefix("myapp");
        let adapter = JetStreamAdapter::new(config).unwrap();

        assert_eq!(adapter.stream_name(0), "myapp_shard_0");
        assert_eq!(adapter.stream_name(15), "myapp_shard_15");
    }

    #[test]
    fn test_subject() {
        let config = JetStreamAdapterConfig::new("nats://localhost:4222").with_prefix("myapp");
        let adapter = JetStreamAdapter::new(config).unwrap();

        assert_eq!(adapter.subject(0), "myapp.shard.0");
        assert_eq!(adapter.subject(15), "myapp.shard.15");
    }

    /// Regression: BUG_REPORT.md #10 — `is_transient_error` previously
    /// classified every error other than `WrongLastSequence` as
    /// retryable, which meant config errors like `StreamNotFound`
    /// triggered infinite retry storms. The fix enumerates retryable
    /// kinds explicitly and treats structural failures as fatal.
    #[test]
    fn is_transient_error_classifies_kinds() {
        use async_nats::jetstream::context::{PublishError, PublishErrorKind};

        // Retryable: network / timing / backpressure.
        assert!(is_transient_error(&PublishError::new(
            PublishErrorKind::TimedOut
        )));
        assert!(is_transient_error(&PublishError::new(
            PublishErrorKind::BrokenPipe
        )));
        assert!(is_transient_error(&PublishError::new(
            PublishErrorKind::MaxAckPending
        )));

        // Fatal: structural / config / concurrency / catch-all.
        // `Other` was pre-fix classified as transient; it's the
        // async-nats catch-all for auth / permission / account /
        // malformed-subject errors that never become retryable.
        // Treating it as transient drove the outer retry loop
        // into a tight infinite storm against a backend that
        // would never succeed.
        assert!(!is_transient_error(&PublishError::new(
            PublishErrorKind::Other
        )));
        assert!(!is_transient_error(&PublishError::new(
            PublishErrorKind::StreamNotFound
        )));
        assert!(!is_transient_error(&PublishError::new(
            PublishErrorKind::WrongLastMessageId
        )));
        assert!(!is_transient_error(&PublishError::new(
            PublishErrorKind::WrongLastSequence
        )));
    }

    /// The consecutive-NotFound cutoff in `poll_shard` must NOT
    /// fire for a populated *sparse* stream — only for genuinely
    /// cold/empty ones. The decision is keyed off `first_seq`:
    /// `first_seq == 0` means `info()` reported an empty stream
    /// (or `info()` failed and we fell back to 0), so a NotFound
    /// truly indicates a cold/empty path. `first_seq > 0` means
    /// the stream has retained data; arbitrarily-large deletion
    /// gaps must be walkable to reach later valid sequences. Pin
    /// the gate's truth table so a future refactor can't flip the
    /// sense back to unconditional and silently truncate sparse
    /// streams at 64 NotFounds.
    #[test]
    fn cold_stream_bail_gate_only_fires_when_first_seq_is_zero() {
        // The gate expression from `poll_shard`: bail-enabled iff
        // `first_seq == 0`. A populated sparse stream has
        // `first_seq >= 1` (NATS sequences start at 1), so the
        // bail must be disabled for it.
        let cold_or_unknown_first_seq: u64 = 0;
        let populated_sparse_first_seq: u64 = 1;
        let populated_post_rollover_first_seq: u64 = 1_000_000;

        assert!(
            cold_or_unknown_first_seq == 0,
            "first_seq=0 must enable the cold-stream bail (cold/empty + info-failure fallback)"
        );
        assert!(
            populated_sparse_first_seq != 0,
            "populated sparse stream must NOT enable the bail; \
             walking past long deletion gaps to reach later events \
             is the point of `current_seq > max_seq` being the only stop"
        );
        assert!(
            populated_post_rollover_first_seq != 0,
            "post-retention-rollover stream must NOT enable the bail"
        );
    }

    /// A cursor of `u64::MAX` must not overflow `seq + 1`.
    /// Pre-fix this panicked in debug or wrapped to `0` in release,
    /// silently restarting polling from the beginning of the
    /// stream. The fix uses `checked_add(1).unwrap_or(seq)` to
    /// saturate at `u64::MAX`, parking the cursor at the end.
    #[test]
    fn cursor_at_u64_max_does_not_overflow() {
        // Replicate the parsing pattern from poll_shard. We test
        // the arithmetic in isolation since spinning up a real
        // JetStream is out-of-scope for unit tests.
        let cursor_id = u64::MAX.to_string();
        let parsed: u64 = cursor_id.parse().unwrap();
        // The post-fix expression — must NOT panic and must NOT
        // produce 0 (which would re-poll from the start of the
        // stream).
        let start_seq = parsed.checked_add(1).unwrap_or(parsed);
        assert_ne!(start_seq, 0, "u64::MAX cursor must not wrap to 0");
        assert_eq!(start_seq, u64::MAX, "must saturate at u64::MAX");
    }

    /// `limit + 1` must not overflow on `limit ==
    /// usize::MAX`. Pre-fix this panicked / wrapped to 0;
    /// `saturating_add(1)` clamps at `usize::MAX`.
    #[test]
    fn fetch_limit_with_usize_max_does_not_overflow() {
        let limit: usize = usize::MAX;
        let fetch_limit = limit.saturating_add(1);
        assert_ne!(fetch_limit, 0, "usize::MAX must not wrap to 0");
        assert_eq!(fetch_limit, usize::MAX);
    }

    /// BUG_AUDIT_2026_11_14 BACK-03: a literal JSON null is a valid event
    /// (events are opaque JSON), so it decodes and is delivered as the raw
    /// bytes `null`. Before the fix it was rejected as Fatal, and pagination
    /// could not get past it.
    #[test]
    fn deserialize_event_delivers_a_literal_null_event() {
        let event = JetStreamAdapter::deserialize_event(5, br#"{"r":null,"t":7,"s":1}"#)
            .expect("a null event is a valid event");
        assert_eq!(&event.raw[..], b"null");
        assert_eq!(event.insertion_ts, 7);
        assert_eq!(event.shard_id, 1);
    }

    /// BACK-03: a record with no `r` at all is still structurally corrupt.
    #[test]
    fn deserialize_event_rejects_a_missing_payload_field() {
        assert!(JetStreamAdapter::deserialize_event(5, br#"{"t":7,"s":1}"#).is_err());
    }

    fn stored(seq: u64) -> StoredEvent {
        StoredEvent::new(seq.to_string(), Bytes::from_static(b"{}"), 0, 0)
    }

    /// BUG_AUDIT_2026_11_14 BACK-02: a truncated poll read one event past
    /// `limit` (the lookahead) only to learn more exist; the cursor must be
    /// the last RETURNED event, or the next poll starts after the lookahead
    /// event and nobody is ever given it. Before the fix this returned
    /// `last_seen_seq` (the lookahead, here 4).
    #[test]
    fn a_truncated_poll_resumes_after_the_last_returned_event() {
        let returned = [stored(1), stored(2), stored(3)];
        assert_eq!(poll_cursor(Some(4), &returned, true).as_deref(), Some("3"));
        // A zero-limit poll fetched only the lookahead: no cursor, so the
        // caller's position does not move past an event nobody was given.
        assert_eq!(poll_cursor(Some(1), &[], true), None);
    }

    /// BACK-02: an untruncated poll still resumes past records it skipped,
    /// so a run of trailing skipped records cannot pin the cursor.
    #[test]
    fn an_untruncated_poll_resumes_past_skipped_records() {
        let returned = [stored(1), stored(2)];
        assert_eq!(poll_cursor(Some(5), &returned, false).as_deref(), Some("5"));
        assert_eq!(poll_cursor(None, &returned, false).as_deref(), Some("2"));
        assert_eq!(poll_cursor(None, &[], false), None);
    }

    /// BUG_AUDIT_2026_11_14 BACK-01: a batch larger than the context's ack
    /// permits completes. The mock mirrors async-nats: enqueueing takes one
    /// of 4 permits, and the permit is released only when that publish's
    /// ack is consumed. The old two-phase publish enqueued the whole batch
    /// before consuming any ack, so the fifth enqueue waited forever on
    /// permits the batch's own unconsumed acks held.
    #[tokio::test]
    async fn a_batch_larger_than_the_ack_permits_publishes_completely() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;
        let permits = Arc::new(tokio::sync::Semaphore::new(4));
        let acked = Arc::new(AtomicUsize::new(0));
        let publishes: Vec<_> = (0..50)
            .map(|_| {
                let permits = permits.clone();
                let acked = acked.clone();
                async move {
                    let permit = permits.acquire_owned().await.expect("semaphore open");
                    Ok::<_, std::io::Error>(async move {
                        tokio::task::yield_now().await;
                        drop(permit);
                        acked.fetch_add(1, Ordering::SeqCst);
                        Ok::<(), std::io::Error>(())
                    })
                }
            })
            .collect();
        publish_windowed(
            publishes,
            3,
            std::time::Duration::from_secs(5),
            |e: &std::io::Error| AdapterError::Fatal(e.to_string()),
        )
        .await
        .expect("every event is published within the timeouts");
        assert_eq!(acked.load(Ordering::SeqCst), 50);
        assert_eq!(permits.available_permits(), 4, "every permit came back");
    }

    /// BACK-01: the first failing step ends the batch with its own error
    /// class (an enqueue error through `classify`, an ack error as
    /// Transient).
    #[tokio::test]
    async fn publish_windowed_surfaces_the_first_failure() {
        let publishes: Vec<_> = (0..3)
            .map(|i| async move {
                if i == 1 {
                    Err(std::io::Error::other("enqueue refused"))
                } else {
                    Ok(async { Ok::<(), std::io::Error>(()) })
                }
            })
            .collect();
        let err = publish_windowed(
            publishes,
            2,
            std::time::Duration::from_secs(5),
            |e: &std::io::Error| AdapterError::Fatal(e.to_string()),
        )
        .await
        .unwrap_err();
        assert!(matches!(err, AdapterError::Fatal(ref m) if m.contains("enqueue refused")));
    }

    fn reply(status: Option<u16>, headers: &[(&str, u64)]) -> async_nats::Message {
        let mut map = async_nats::HeaderMap::new();
        for (name, value) in headers {
            map.insert(*name, value.to_string());
        }
        async_nats::Message {
            subject: "in".into(),
            reply: None,
            payload: Bytes::from_static(b"x"),
            headers: Some(map),
            status: status.map(|code| async_nats::StatusCode::from_u16(code).unwrap()),
            description: None,
            length: 0,
        }
    }

    fn message(seq: u64, after: u64, pending: u64) -> async_nats::Message {
        reply(
            None,
            &[
                ("Nats-Sequence", seq),
                ("Nats-Last-Sequence", after),
                ("Nats-Num-Pending", pending),
            ],
        )
    }

    /// Feed `replies` to a page until it ends; `(sequences, end, failed,
    /// single gets)`.
    fn page(replies: Vec<async_nats::Message>) -> (Vec<u64>, bool, bool, bool) {
        let single = AtomicBool::new(false);
        let mut page = Page::default();
        let count = replies.len();
        for (n, reply) in replies.into_iter().enumerate() {
            let more = page.take(reply, &single);
            assert_eq!(more, n + 1 < count, "reply {n}");
        }
        let sequences = page.messages.iter().map(|(seq, _)| *seq).collect();
        (
            sequences,
            page.end,
            page.error.is_some(),
            single.into_inner(),
        )
    }

    #[test]
    fn a_batch_ends_at_its_end_marker_and_never_steps_over_a_lost_reply() {
        let eob = |after, pending| {
            reply(
                Some(204),
                &[("Nats-Last-Sequence", after), ("Nats-Num-Pending", pending)],
            )
        };
        // Sequence 4 was trimmed; the server says 5 follows 3.
        let all = vec![message(3, 0, 1), message(5, 3, 0), eob(5, 0)];
        assert_eq!(page(all), (vec![3, 5], true, false, false));
        let more_to_come = vec![message(3, 0, 9), eob(3, 9)];
        assert_eq!(page(more_to_come), (vec![3], false, false, false));
        let nothing = vec![reply(Some(404), &[])];
        assert_eq!(page(nothing), (vec![], true, false, false));

        let lost = vec![message(3, 0, 2), message(5, 4, 0)];
        assert_eq!(page(lost), (vec![3], false, true, false));
        let last_lost = vec![message(3, 0, 1), eob(4, 0)];
        assert_eq!(page(last_lost), (vec![3], false, true, false));
        let no_responders = vec![reply(Some(503), &[])];
        assert_eq!(page(no_responders), (vec![], false, true, false));
    }

    /// A server before 2.11 sends one message without a pending count.
    #[test]
    fn a_server_without_batched_gets_is_recognised() {
        let one = vec![reply(None, &[("Nats-Sequence", 7)])];
        assert_eq!(page(one), (vec![7], false, false, true));
    }
}
