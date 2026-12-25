//! Adapter trait and implementations for durable event storage.
//!
//! Adapters provide the persistence layer for the event bus. They receive
//! batches of events from the ingestion core and store them durably.
//!
//! # Adapter Contract
//!
//! Adapters must:
//! - Append batches in received order
//! - Never block ingestion indefinitely
//! - Fail fast on internal errors
//! - Be idempotent under retry
//! - Preserve per-shard FIFO order
//! - NOT allocate memory per-event (only per-batch or static)
//!
//! # Available Adapters
//!
//! - `NoopAdapter`: Discards events (for testing/benchmarking)
//! - `RedisAdapter`: Redis Streams backend (requires `redis` feature)
//! - `JetStreamAdapter`: NATS JetStream backend (requires `jetstream` feature)
//! - `NetAdapter`: High-performance UDP transport (requires `net` feature)

mod dedup_state;
mod noop;
#[cfg(feature = "redis")]
mod redis_dedup;

pub use dedup_state::PersistentProducerNonce;
#[cfg(feature = "redis")]
pub use redis_dedup::RedisStreamDedup;

#[cfg(feature = "redis")]
mod redis;

#[cfg(feature = "jetstream")]
mod jetstream;

#[cfg(feature = "net")]
pub mod net;

pub use noop::NoopAdapter;

#[cfg(feature = "redis")]
pub use self::redis::RedisAdapter;

#[cfg(feature = "jetstream")]
pub use self::jetstream::JetStreamAdapter;

#[cfg(feature = "net")]
pub use self::net::{NetAdapter, NetAdapterConfig};

use std::sync::Arc;

use async_trait::async_trait;

use crate::error::AdapterError;
use crate::event::{Batch, StoredEvent};

/// Strip `user:password@` from a connection URL for safe logging /
/// `Debug` output. Returns an `Cow::Borrowed` when no redaction is
/// needed so the common no-credentials path is allocation-free.
///
/// Both adapter init logs and `Debug` impls previously emitted
/// `config.url` verbatim. A misconfigured operator who put the
/// password in the URL (the canonical Redis / NATS shape) would
/// leak it into every log sink the application uses. Redaction is
/// based on the URI spec: userinfo is the substring between
/// `"://"` and the first `'@'`, scoped to the authority component.
#[must_use]
#[cfg(any(feature = "redis", feature = "jetstream"))]
pub(crate) fn redact_url(url: &str) -> std::borrow::Cow<'_, str> {
    let Some(scheme_end) = url.find("://") else {
        return std::borrow::Cow::Borrowed(url);
    };
    let after_scheme = scheme_end + 3;
    // Only scan within the authority component — anything past the
    // first '/' (path) or '?' (query) terminates it.
    let authority_end = url[after_scheme..]
        .find(['/', '?', '#'])
        .map_or(url.len(), |i| after_scheme + i);
    let authority = &url[after_scheme..authority_end];
    // Find the LAST `@` in the authority. The URI spec says
    // userinfo terminates at the rightmost `@` in the authority,
    // not the first — an unencoded `@` inside the password (a
    // common operator mistake the redactor is here to catch)
    // splits the userinfo only at the trailing delimiter.
    // Pre-fix `find('@')` left the password tail visible: e.g.
    // `nats://admin:p@ss@nats.svc:4222` redacted to
    // `nats://[REDACTED]@ss@nats.svc:4222`, leaking `ss`.
    let Some(at_pos) = authority.rfind('@') else {
        return std::borrow::Cow::Borrowed(url);
    };
    let mut redacted = String::with_capacity(url.len());
    redacted.push_str(&url[..after_scheme]);
    redacted.push_str("[REDACTED]");
    redacted.push_str(&authority[at_pos..]);
    redacted.push_str(&url[authority_end..]);
    std::borrow::Cow::Owned(redacted)
}

/// Result of polling a single shard.
#[derive(Debug, Clone)]
pub struct ShardPollResult {
    /// Events retrieved from the shard.
    pub events: Vec<StoredEvent>,
    /// Cursor for the next poll (backend-specific).
    /// None if no events were returned.
    pub next_id: Option<String>,
    /// True if there are more events available.
    pub has_more: bool,
}

impl ShardPollResult {
    /// Create an empty poll result.
    pub fn empty() -> Self {
        Self {
            events: Vec::new(),
            next_id: None,
            has_more: false,
        }
    }
}

/// Counts the events an adapter has made available to
/// [`Adapter::poll_shard`], and wakes whoever waits for the next ones
/// (perf audit 86).
///
/// A subscriber reads [`Self::generation`] before a poll; if the poll comes
/// back empty it waits on [`Self::changed_since`] with that value, alongside
/// its own backoff. [`Self::signal`] takes the wake-up's lock only while
/// someone is waiting, so a busy receive path pays one atomic increment.
#[derive(Debug, Default)]
pub struct ArrivalSignal {
    generation: std::sync::atomic::AtomicU64,
    waiting: std::sync::atomic::AtomicUsize,
    notify: tokio::sync::Notify,
}

impl ArrivalSignal {
    /// A signal nothing has raised yet.
    pub fn new() -> Self {
        Self::default()
    }

    /// Record that new events are available to poll.
    #[inline]
    pub fn signal(&self) {
        use std::sync::atomic::Ordering::SeqCst;
        // SeqCst on both sides: either this sees the waiter, or the waiter
        // sees the new generation.
        self.generation.fetch_add(1, SeqCst);
        if self.waiting.load(SeqCst) > 0 {
            self.notify.notify_waiters();
        }
    }

    /// How many times [`Self::signal`] has been raised.
    pub fn generation(&self) -> u64 {
        self.generation.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Resolves once the generation is no longer `seen` — at once if it
    /// already is not.
    pub async fn changed_since(&self, seen: u64) {
        use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
        struct Waiting<'a>(&'a AtomicUsize);
        impl Drop for Waiting<'_> {
            fn drop(&mut self) {
                self.0.fetch_sub(1, SeqCst);
            }
        }
        self.waiting.fetch_add(1, SeqCst);
        let _waiting = Waiting(&self.waiting);
        loop {
            // Registered before the generation is read, so a signal between
            // the read and the wait still wakes it.
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.generation() != seen {
                return;
            }
            notified.await;
        }
    }
}

/// Adapter trait for durable event storage.
///
/// # Memory Allocation Constraint
///
/// Adapters **MUST NOT** allocate memory per-event. Allowed allocations:
/// - Per-batch buffer allocation (reusable)
/// - Static/pooled buffers
/// - Connection resources
///
/// Forbidden:
/// - `Vec::push` per event in hot path
/// - String allocation per event
/// - Any heap allocation scaling with event count
#[async_trait]
pub trait Adapter: Send + Sync {
    /// Initialize the adapter.
    ///
    /// Called once before any other methods. Use this to establish
    /// connections, validate configuration, etc.
    async fn init(&mut self) -> Result<(), AdapterError>;

    /// Process a batch of events.
    ///
    /// The adapter must persist all events in the batch atomically
    /// (all or nothing). Events must be stored in order within the batch.
    ///
    /// `batch` is passed as `Arc<Batch>` so the dispatch retry loop
    /// can clone cheaply (refcount bump) instead of deep-cloning the
    /// events `Vec` on every attempt — the common path is `retries
    /// == 0` so the prior `batch.clone()` was almost always wasted.
    /// Implementations that only read events (the overwhelming
    /// majority) pay nothing for the wrap; the one that genuinely
    /// consumes can `Arc::try_unwrap` and fall back to clone on
    /// contention.
    ///
    /// # Errors
    ///
    /// - `AdapterError::Transient`: Temporary failure, retry is safe
    /// - `AdapterError::Fatal`: Unrecoverable error, adapter is broken
    /// - `AdapterError::Backpressure`: Backend overloaded, slow down
    async fn on_batch(&self, batch: Arc<Batch>) -> Result<(), AdapterError>;

    /// Force flush any buffered data.
    ///
    /// Some adapters may buffer writes for efficiency. This method
    /// forces all buffered data to be persisted.
    async fn flush(&self) -> Result<(), AdapterError>;

    /// Gracefully shut down the adapter.
    ///
    /// This should flush any pending data and close connections.
    async fn shutdown(&self) -> Result<(), AdapterError>;

    /// Poll events from a single shard.
    ///
    /// # Parameters
    ///
    /// - `shard_id`: The shard to poll
    /// - `from_id`: Start cursor (exclusive). None means from the beginning.
    /// - `limit`: Maximum number of events to return
    ///
    /// # Returns
    ///
    /// A `ShardPollResult` containing the events and pagination info.
    async fn poll_shard(
        &self,
        shard_id: u16,
        from_id: Option<&str>,
        limit: usize,
    ) -> Result<ShardPollResult, AdapterError>;

    /// Get the adapter name (for logging/metrics).
    fn name(&self) -> &'static str;

    /// Check if the adapter is healthy.
    ///
    /// Returns true if the adapter can accept batches.
    async fn is_healthy(&self) -> bool {
        true
    }

    /// Whether [`poll_shard`](Adapter::poll_shard) removes what it returns.
    ///
    /// A consume-once adapter (an in-memory inbound queue) hands each
    /// event over exactly once and ignores `from_id`, so a caller cannot
    /// fetch an event again by rolling its cursor back. The poll merger
    /// reads this to never fetch more than it returns: it neither
    /// over-fetches nor cuts a page short for such an adapter. The
    /// default, `false`, is a log a cursor can re-read.
    fn consumes_on_poll(&self) -> bool {
        false
    }

    /// How many shards this adapter sorts what it receives into, if it does
    /// so itself.
    ///
    /// An adapter fed by a peer numbers its shards `0..n` whatever this
    /// side's bus does with its own, which come and go as the bus scales.
    /// A poll that names no shards asks all of these. The default, `None`,
    /// is right for a backend that keeps the shards [`Self::on_batch`]
    /// wrote: the bus's own are the ones to ask.
    fn received_shards(&self) -> Option<u16> {
        None
    }

    /// The signal this adapter raises when new events become available to
    /// [`poll_shard`](Adapter::poll_shard), if it has one (perf audit 86).
    ///
    /// An adapter that receives events itself, such as the in-memory
    /// inbound queues of the mesh adapters, can wake a waiting subscriber
    /// the moment they arrive. The default, `None`, is right for a backend
    /// other writers also write to (Redis, JetStream): a subscriber there
    /// keeps its poll interval.
    fn arrivals(&self) -> Option<Arc<ArrivalSignal>> {
        None
    }
}

/// Wrapper to make `Box<dyn Adapter>` implement Adapter.
#[async_trait]
impl Adapter for Box<dyn Adapter> {
    async fn init(&mut self) -> Result<(), AdapterError> {
        (**self).init().await
    }

    async fn on_batch(&self, batch: Arc<Batch>) -> Result<(), AdapterError> {
        (**self).on_batch(batch).await
    }

    async fn flush(&self) -> Result<(), AdapterError> {
        (**self).flush().await
    }

    async fn shutdown(&self) -> Result<(), AdapterError> {
        (**self).shutdown().await
    }

    async fn poll_shard(
        &self,
        shard_id: u16,
        from_id: Option<&str>,
        limit: usize,
    ) -> Result<ShardPollResult, AdapterError> {
        (**self).poll_shard(shard_id, from_id, limit).await
    }

    fn name(&self) -> &'static str {
        (**self).name()
    }

    fn arrivals(&self) -> Option<Arc<ArrivalSignal>> {
        (**self).arrivals()
    }

    async fn is_healthy(&self) -> bool {
        (**self).is_healthy().await
    }

    fn consumes_on_poll(&self) -> bool {
        (**self).consumes_on_poll()
    }

    fn received_shards(&self) -> Option<u16> {
        (**self).received_shards()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event::InternalEvent;
    use serde_json::json;
    use std::sync::Arc;

    #[tokio::test]
    async fn test_noop_adapter() {
        let mut adapter = NoopAdapter::new();
        adapter.init().await.unwrap();

        let events = vec![
            InternalEvent::from_value(json!({"test": 1}), 1, 0),
            InternalEvent::from_value(json!({"test": 2}), 2, 0),
        ];
        let batch = Batch::new(0, events, 0);

        adapter.on_batch(Arc::new(batch)).await.unwrap();
        adapter.flush().await.unwrap();

        // Noop adapter doesn't store anything
        let result = adapter.poll_shard(0, None, 10).await.unwrap();
        assert!(result.events.is_empty());

        adapter.shutdown().await.unwrap();
    }

    #[test]
    fn test_shard_poll_result_empty() {
        let result = ShardPollResult::empty();
        assert!(result.events.is_empty());
        assert!(result.next_id.is_none());
        assert!(!result.has_more);
    }

    #[test]
    fn test_shard_poll_result_debug() {
        let result = ShardPollResult::empty();
        let debug = format!("{:?}", result);
        assert!(debug.contains("ShardPollResult"));
    }

    #[test]
    fn test_shard_poll_result_clone() {
        let mut result = ShardPollResult::empty();
        result.next_id = Some("cursor".to_string());
        result.has_more = true;

        let cloned = result.clone();
        assert_eq!(cloned.next_id, Some("cursor".to_string()));
        assert!(cloned.has_more);
    }

    #[tokio::test]
    async fn test_noop_adapter_name() {
        let adapter = NoopAdapter::new();
        assert_eq!(adapter.name(), "noop");
    }

    #[tokio::test]
    async fn test_noop_adapter_is_healthy() {
        let mut adapter = NoopAdapter::new();
        // Not healthy before init
        assert!(!adapter.is_healthy().await);
        // Healthy after init
        adapter.init().await.unwrap();
        assert!(adapter.is_healthy().await);
    }

    #[tokio::test]
    async fn test_boxed_adapter() {
        let mut adapter: Box<dyn Adapter> = Box::new(NoopAdapter::new());

        // Test all trait methods through Box
        adapter.init().await.unwrap();
        assert_eq!(adapter.name(), "noop");
        assert!(adapter.is_healthy().await);

        let events = vec![InternalEvent::from_value(json!({"test": 1}), 1, 0)];
        let batch = Batch::new(0, events, 0);
        adapter.on_batch(Arc::new(batch)).await.unwrap();

        adapter.flush().await.unwrap();

        let result = adapter.poll_shard(0, None, 10).await.unwrap();
        assert!(result.events.is_empty());

        adapter.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn test_arc_adapter() {
        let mut adapter = NoopAdapter::new();
        adapter.init().await.unwrap();

        let adapter: Arc<dyn Adapter> = Arc::new(adapter);

        // Test methods through Arc
        assert_eq!(adapter.name(), "noop");
        assert!(adapter.is_healthy().await);

        let events = vec![InternalEvent::from_value(json!({"test": 1}), 1, 0)];
        let batch = Batch::new(0, events, 0);
        adapter.on_batch(Arc::new(batch)).await.unwrap();

        adapter.flush().await.unwrap();
        adapter.shutdown().await.unwrap();
    }

    #[cfg(any(feature = "redis", feature = "jetstream"))]
    #[test]
    fn redact_url_strips_userinfo() {
        assert_eq!(
            redact_url("redis://user:secret@redis.example.com:6379"),
            "redis://[REDACTED]@redis.example.com:6379"
        );
        assert_eq!(
            redact_url("nats://admin:p@ss@nats.svc:4222/path?foo=1"),
            // Password contains an unencoded '@' — URI spec says
            // userinfo terminates at the LAST `@` in the
            // authority, so the full `admin:p@ss` redacts.
            // Pre-fix used `find('@')` and emitted
            // `nats://[REDACTED]@ss@nats.svc:4222/...`, leaking
            // the password tail `ss`.
            "nats://[REDACTED]@nats.svc:4222/path?foo=1"
        );
        assert_eq!(
            redact_url("rediss://:tokenonly@host:6379"),
            "rediss://[REDACTED]@host:6379"
        );
    }

    /// Regression: `redact_url` must split on the LAST `@` in the
    /// authority, not the first. Pre-fix `find('@')` left any
    /// password suffix after an unencoded inner `@` visible in
    /// every log line — exactly the leak the redactor is here to
    /// prevent.
    #[cfg(any(feature = "redis", feature = "jetstream"))]
    #[test]
    fn redact_url_splits_on_last_at_in_authority() {
        // Password with an unencoded `@` mid-string.
        assert_eq!(
            redact_url("redis://user:p@ss:word@redis.svc:6379"),
            "redis://[REDACTED]@redis.svc:6379",
            "the entire userinfo `user:p@ss:word` must redact, not just the first segment",
        );
        // Username + multi-`@` password.
        assert_eq!(
            redact_url("nats://op:a@b@c@nats.svc:4222"),
            "nats://[REDACTED]@nats.svc:4222",
        );
        // Authority terminator (first `/` after `://`) bounds the
        // search — a `@` inside the path must NOT be the split
        // point. Without scoping to the authority, the path's `@`
        // would steal the rfind result and the userinfo would
        // leak through.
        assert_eq!(
            redact_url("https://user:p@ss@host.example/foo@bar"),
            "https://[REDACTED]@host.example/foo@bar",
        );
    }

    #[cfg(any(feature = "redis", feature = "jetstream"))]
    #[test]
    fn redact_url_passthrough_when_no_userinfo() {
        assert_eq!(
            redact_url("redis://redis.svc:6379"),
            "redis://redis.svc:6379"
        );
        assert_eq!(redact_url("nats://nats.svc:4222"), "nats://nats.svc:4222");
        // '@' in the path / query is not userinfo — must not redact.
        assert_eq!(
            redact_url("https://example.com/path/@handle"),
            "https://example.com/path/@handle"
        );
    }
}

#[cfg(test)]
mod arrival_signal_tests {
    use super::ArrivalSignal;
    use std::time::Duration;

    /// Perf audit 86: a signal raised before the wait, during it, or not at
    /// all — and the waiter count back at zero after each.
    #[tokio::test]
    async fn a_wait_ends_on_the_next_signal_and_not_before() {
        let signal = std::sync::Arc::new(ArrivalSignal::new());
        let seen = signal.generation();

        // Raised before the wait: it returns at once.
        signal.signal();
        tokio::time::timeout(Duration::from_secs(1), signal.changed_since(seen))
            .await
            .expect("already changed");

        // Nothing raised: it waits.
        let seen = signal.generation();
        assert!(
            tokio::time::timeout(Duration::from_millis(50), signal.changed_since(seen))
                .await
                .is_err()
        );

        // Raised while it waits: it wakes.
        let waiter = {
            let signal = signal.clone();
            tokio::spawn(async move { signal.changed_since(seen).await })
        };
        tokio::time::sleep(Duration::from_millis(20)).await;
        signal.signal();
        tokio::time::timeout(Duration::from_secs(1), waiter)
            .await
            .expect("woken")
            .unwrap();
        assert_eq!(
            signal.waiting.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "every waiter, finished or dropped, deregistered"
        );
    }
}
