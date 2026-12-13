//! `ViewAdapter` — a `CortexAdapter<ViewState>` driven by a
//! [`ViewConfig`], with JSON ingest and row queries.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use futures::{Stream, StreamExt};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio_stream::wrappers::WatchStream;

use super::super::super::channel::ChannelName;
use super::super::super::redex::{Redex, RedexError, RedexFileConfig, WriteToken};
use super::super::adapter::{CortexAdapter, WaitForTokenError};
use super::super::config::CortexAdapterConfig;
use super::super::error::CortexAdapterError;
use super::super::meta::{compute_checksum_with_meta, EventMeta, EVENT_META_SIZE};
use super::config::{ViewConfig, ViewEnvelope, VIEW_SEMANTICS_VERSION};
use super::fold::ViewFold;
use super::state::{ViewState, ViewStats};

/// Dispatch byte [`ViewAdapter::ingest`] stamps on its events: the
/// first value of the application range.
pub const DISPATCH_VIEW_EVENT: u8 = 0x80;

/// Layout version of the snapshot wrapper below.
const SNAPSHOT_FORMAT: u8 = 1;

/// Wire format of [`ViewAdapter::snapshot`]. The state means nothing
/// without the config that built it, so the config's identity and the
/// reducer semantics version travel with it and are checked on
/// restore.
#[derive(Serialize, Deserialize)]
struct ViewSnapshotPayload {
    format: u8,
    semantics: u32,
    config_hash: u64,
    /// The origin `app_seq` counts for. A restore under another origin
    /// is refused: its own earlier events may sit in the prefix the
    /// restore skips, so the counter could not be trusted.
    origin_hash: u64,
    /// Next per-origin event counter at snapshot time.
    app_seq: u64,
    /// The `CortexAdapter::snapshot` blob (postcard of `ViewState`).
    inner: Vec<u8>,
}

/// Which rows [`ViewAdapter::list`] returns.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ViewListOptions {
    /// Only rows whose key starts with these components. Empty lists
    /// every row.
    pub prefix: Vec<String>,
    /// Start strictly after this key: pass the last key of the
    /// previous page.
    pub after: Option<Vec<String>>,
    /// At most this many rows. `None` is no limit.
    pub limit: Option<usize>,
}

/// One row of a view, with its key.
#[derive(Debug, Clone, PartialEq)]
pub struct ViewRow {
    /// The row's key, one string per key component.
    pub key: Vec<String>,
    /// The row as a JSON object: one member per field that has been
    /// written.
    pub row: Value,
}

/// A keyed view over a log of JSON events, described as data and
/// folded in Rust.
///
/// The caller supplies a [`ViewConfig`]; the adapter tails the
/// channel, maintains one row per key, and answers [`Self::get`],
/// [`Self::list`] and [`Self::watch`]. Nothing the caller writes runs
/// inside the fold.
pub struct ViewAdapter {
    inner: CortexAdapter<ViewState>,
    config: Arc<ViewConfig>,
    origin_hash: u64,
    app_seq: Arc<AtomicU64>,
}

fn key_vec<S: AsRef<str>>(key: &[S]) -> Vec<String> {
    key.iter().map(|s| s.as_ref().to_string()).collect()
}

impl ViewAdapter {
    /// Open a view on `channel`, replaying its whole history.
    ///
    /// Returns once the fold has caught up with everything already in
    /// the log, so a query straight after `open` sees it all.
    pub async fn open(
        redex: &Redex,
        channel: &ChannelName,
        origin_hash: u64,
        config: ViewConfig,
    ) -> Result<Self, CortexAdapterError> {
        Self::open_with_config(
            redex,
            channel,
            origin_hash,
            config,
            RedexFileConfig::default(),
        )
        .await
    }

    /// Like [`Self::open`] with a caller-supplied `RedexFileConfig`.
    pub async fn open_with_config(
        redex: &Redex,
        channel: &ChannelName,
        origin_hash: u64,
        config: ViewConfig,
        redex_config: RedexFileConfig,
    ) -> Result<Self, CortexAdapterError> {
        let config = Arc::new(config);
        let app_seq = Arc::new(AtomicU64::new(0));
        let inner = CortexAdapter::open(
            redex,
            channel,
            redex_config.clone(),
            CortexAdapterConfig::default(),
            ViewFold::new(config.clone(), app_seq.clone(), origin_hash),
            ViewState::new(),
        )?;
        Self::ready(
            redex,
            channel,
            redex_config,
            inner,
            config,
            origin_hash,
            app_seq,
        )
        .await
    }

    /// Open a view from a [`Self::snapshot`] of the **same log**,
    /// replaying only what was appended after it.
    ///
    /// `config` must be the config the snapshot was taken under. A
    /// different one — or a build whose reducers mean something
    /// different — is refused, because the saved rows would be
    /// misread.
    pub async fn open_from_snapshot(
        redex: &Redex,
        channel: &ChannelName,
        origin_hash: u64,
        config: ViewConfig,
        redex_config: RedexFileConfig,
        state_bytes: &[u8],
        last_seq: Option<u64>,
    ) -> Result<Self, CortexAdapterError> {
        let payload: ViewSnapshotPayload = postcard::from_bytes(state_bytes)
            .map_err(|e| RedexError::Decode(format!("view snapshot unwrap: {e}")))?;
        if payload.format != SNAPSHOT_FORMAT {
            return Err(RedexError::Decode(format!(
                "view snapshot format {} is not supported (expected {SNAPSHOT_FORMAT})",
                payload.format
            ))
            .into());
        }
        if payload.semantics != VIEW_SEMANTICS_VERSION {
            return Err(RedexError::Decode(format!(
                "view snapshot was taken under reducer semantics {} (this build is {})",
                payload.semantics, VIEW_SEMANTICS_VERSION
            ))
            .into());
        }
        if payload.config_hash != config.config_hash() {
            return Err(RedexError::Decode(
                "view snapshot was taken under a different view config".into(),
            )
            .into());
        }
        if payload.origin_hash != origin_hash {
            return Err(RedexError::Decode(format!(
                "view snapshot was taken by origin {:#x}; restore it under that origin \
                 (opening with {origin_hash:#x} could reuse that origin's event numbers)",
                payload.origin_hash
            ))
            .into());
        }
        let config = Arc::new(config);
        let app_seq = Arc::new(AtomicU64::new(payload.app_seq));
        let inner = CortexAdapter::open_from_snapshot(
            redex,
            channel,
            redex_config.clone(),
            CortexAdapterConfig::default(),
            ViewFold::new(config.clone(), app_seq.clone(), origin_hash),
            &payload.inner,
            last_seq,
        )?;
        Self::ready(
            redex,
            channel,
            redex_config,
            inner,
            config,
            origin_hash,
            app_seq,
        )
        .await
    }

    /// Wait for the fold to reach the end of the log as it stands, so
    /// the caller gets a caught-up view and a correct event counter.
    async fn ready(
        redex: &Redex,
        channel: &ChannelName,
        redex_config: RedexFileConfig,
        inner: CortexAdapter<ViewState>,
        config: Arc<ViewConfig>,
        origin_hash: u64,
        app_seq: Arc<AtomicU64>,
    ) -> Result<Self, CortexAdapterError> {
        // `open_file` is idempotent: this is the handle the inner
        // adapter already holds.
        let next_seq = redex.open_file(channel, redex_config)?.next_seq();
        if next_seq > 0 {
            inner
                .wait_for_seq(next_seq - 1)
                .await
                .map_err(|folded_through| CortexAdapterError::FoldStoppedBeforeSeq {
                    wanted: next_seq - 1,
                    folded_through,
                })?;
        }
        Ok(Self {
            inner,
            config,
            origin_hash,
            app_seq,
        })
    }

    /// Append one event. Returns its RedEX sequence.
    pub fn ingest(&self, payload: &Value) -> Result<u64, CortexAdapterError> {
        self.append(DISPATCH_VIEW_EVENT, payload.to_string().as_bytes())
    }

    /// Append one event given as JSON text. Text that is not JSON is
    /// refused here, before it reaches the log.
    pub fn ingest_json(&self, payload: &str) -> Result<u64, CortexAdapterError> {
        self.ingest_json_with_dispatch(DISPATCH_VIEW_EVENT, payload)
    }

    /// [`Self::ingest_json`] with a caller-chosen dispatch byte, which
    /// a view can read back as `$dispatch`. Ignored under a raw
    /// envelope, which has no header to carry it.
    pub fn ingest_json_with_dispatch(
        &self,
        dispatch: u8,
        payload: &str,
    ) -> Result<u64, CortexAdapterError> {
        serde_json::from_str::<serde::de::IgnoredAny>(payload)
            .map_err(|e| RedexError::Encode(format!("view ingest: payload is not JSON: {e}")))?;
        self.append(dispatch, payload.as_bytes())
    }

    fn append(&self, dispatch: u8, json: &[u8]) -> Result<u64, CortexAdapterError> {
        if self.config.envelope() == ViewEnvelope::Raw {
            return self.inner.ingest_prebuilt(json);
        }
        let app_seq = self.app_seq.fetch_add(1, Ordering::AcqRel);
        let mut meta = EventMeta::new(dispatch, 0, self.origin_hash, app_seq, 0);
        meta.checksum = compute_checksum_with_meta(&meta, json);
        let mut buf = Vec::with_capacity(EVENT_META_SIZE + json.len());
        buf.extend_from_slice(&meta.to_bytes());
        buf.extend_from_slice(json);
        self.inner.ingest_prebuilt(&buf)
    }

    /// The row at `key`, as a JSON object. `key` has one string per
    /// key component; pass an empty slice for a view without a key.
    pub fn get<S: AsRef<str>>(&self, key: &[S]) -> Option<Value> {
        self.inner.state().read().get(&self.config, &key_vec(key))
    }

    /// Rows in key order. See [`ViewListOptions`].
    pub fn list(&self, options: &ViewListOptions) -> Vec<ViewRow> {
        self.inner
            .state()
            .read()
            .list(
                &self.config,
                &options.prefix,
                options.after.as_deref(),
                options.limit,
            )
            .into_iter()
            .map(|(key, row)| ViewRow { key, row })
            .collect()
    }

    /// Number of rows.
    pub fn count(&self) -> usize {
        self.inner.state().read().len()
    }

    /// The view's error counters.
    pub fn stats(&self) -> ViewStats {
        self.inner.state().read().stats()
    }

    /// The config this view was opened with.
    pub fn config(&self) -> &ViewConfig {
        &self.config
    }

    /// Follow one row. The stream yields the row as it is now
    /// (`None` if absent), then again each time it changes; a delete
    /// yields `None`.
    ///
    /// The backing channel holds one value: a slow consumer misses
    /// intermediate rows but always ends on the latest. The stream
    /// ends once the fold stops: after [`Self::close`], or after
    /// `"on_error": "stop"` halted it.
    pub fn watch<S: AsRef<str>>(
        &self,
        key: &[S],
    ) -> impl Stream<Item = Option<Value>> + Send + 'static {
        let key = key_vec(key);
        let state = self.inner.state();
        let config = self.config.clone();
        let mut changes = self.inner.changes().boxed();
        let stopped = self.inner.stopped();
        let read = move || state.read().get(&config, &key);

        let initial = read();
        let (tx, rx) = tokio::sync::watch::channel(initial.clone());
        tokio::spawn(async move {
            use futures::future::FutureExt;
            let mut last = initial;
            tokio::pin!(stopped);
            loop {
                tokio::select! {
                    _ = tx.closed() => return,
                    // The change stream outlives the fold (it ends only
                    // when every adapter handle is dropped), so the stop
                    // is watched separately. Deliver the final row, then
                    // drop the sender, which ends the stream.
                    () = &mut stopped => {
                        let current = read();
                        if current != last {
                            let _ = tx.send(current);
                        }
                        return;
                    }
                    tick = changes.next() => {
                        if tick.is_none() {
                            return;
                        }
                        // Coalesce a burst, but still deliver the
                        // final row if the stream ends mid-drain.
                        let mut ended = false;
                        while let Some(more) = changes.next().now_or_never() {
                            if more.is_none() {
                                ended = true;
                                break;
                            }
                        }
                        let current = read();
                        if current != last {
                            if tx.send(current.clone()).is_err() {
                                return;
                            }
                            last = current;
                        }
                        if ended {
                            return;
                        }
                    }
                }
            }
        });
        WatchStream::new(rx)
    }

    /// Read-only access to the materialized state.
    pub fn state(&self) -> Arc<RwLock<ViewState>> {
        self.inner.state()
    }

    /// Wait until every event through `seq` has been folded.
    /// `Err(folded)` if the fold stopped first.
    pub async fn wait_for_seq(&self, seq: u64) -> Result<(), Option<u64>> {
        self.inner.wait_for_seq(seq).await
    }

    /// The token naming the write that returned `seq` on this view.
    pub fn token(&self, seq: u64) -> WriteToken {
        WriteToken::new(self.origin_hash, self.inner.channel_hash(), seq)
    }

    /// Read-your-writes: wait until the write `token` names is
    /// visible to queries, or `deadline` passes. A token from another
    /// origin or channel is refused.
    pub async fn wait_for_token(
        &self,
        token: WriteToken,
        deadline: Duration,
    ) -> Result<(), WaitForTokenError> {
        if token.origin_hash != self.origin_hash {
            self.inner.note_wrong_origin();
            return Err(WaitForTokenError::WrongOrigin {
                token_origin: token.origin_hash,
                adapter_origin: self.origin_hash,
            });
        }
        self.inner.wait_for_token(token, deadline).await
    }

    /// Non-blocking form of [`Self::wait_for_token`]: `Ok` if the
    /// write is already visible, `Timeout` if not yet, and the same
    /// refusals for a token from another origin or channel.
    pub fn poll_for_token(&self, token: WriteToken) -> Result<(), WaitForTokenError> {
        if token.origin_hash != self.origin_hash {
            self.inner.note_wrong_origin();
            return Err(WaitForTokenError::WrongOrigin {
                token_origin: token.origin_hash,
                adapter_origin: self.origin_hash,
            });
        }
        self.inner.check_token_channel(&token)?;
        match self.inner.applied_through_seq() {
            Some(applied) if applied >= token.seq => Ok(()),
            _ if !self.inner.is_running() => Err(WaitForTokenError::FoldStopped {
                applied_through_seq: self.inner.applied_through_seq(),
            }),
            _ => Err(WaitForTokenError::Timeout),
        }
    }

    /// Serialize the view's state and the log position it reflects.
    /// The two are captured together, so [`Self::open_from_snapshot`]
    /// resumes without re-applying or missing an event.
    pub fn snapshot(&self) -> Result<(Vec<u8>, Option<u64>), CortexAdapterError> {
        // The counter is read after the state. It only ever rises,
        // so a later read can only be higher, and too high is safe
        // where too low could stamp a duplicate after a restore.
        let (inner, last_seq) = self.inner.snapshot()?;
        let payload = ViewSnapshotPayload {
            format: SNAPSHOT_FORMAT,
            semantics: VIEW_SEMANTICS_VERSION,
            config_hash: self.config.config_hash(),
            origin_hash: self.origin_hash,
            app_seq: self.app_seq.load(Ordering::Acquire),
            inner,
        };
        let bytes = postcard::to_allocvec(&payload)
            .map_err(|e| RedexError::Encode(format!("view snapshot wrap: {e}")))?;
        Ok((bytes, last_seq))
    }

    /// Close the view. See [`CortexAdapter::close`].
    pub fn close(&self) -> Result<(), CortexAdapterError> {
        self.inner.close()
    }

    /// True while the fold task is running. False after
    /// [`Self::close`], or after `"on_error": "stop"` halted it.
    pub fn is_running(&self) -> bool {
        self.inner.is_running()
    }

    /// Origin hash stamped on this view's events and tokens.
    pub fn origin_hash(&self) -> u64 {
        self.origin_hash
    }

    /// Canonical hash of this view's channel.
    pub fn channel_hash(&self) -> u64 {
        self.inner.channel_hash()
    }

    /// The wrapped [`CortexAdapter`], for the lower-level surface.
    pub fn as_cortex(&self) -> &CortexAdapter<ViewState> {
        &self.inner
    }
}

impl std::fmt::Debug for ViewAdapter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ViewAdapter")
            .field("origin_hash", &self.origin_hash)
            .field("config", &self.config.canonical_json())
            .field("inner", &self.inner)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const ORIGIN: u64 = 0x1111_2222_3333_4444;

    const ORDERS: &str = r#"{
        "key": ["/tenant", "/order"],
        "fields": {
            "status": { "op": "last", "path": "/status" },
            "events": { "op": "count" },
            "total":  { "op": "sum", "path": "/amount" }
        },
        "delete_when": { "path": "/status", "equals": "deleted" }
    }"#;

    fn channel(name: &str) -> ChannelName {
        ChannelName::new(name).unwrap()
    }

    fn orders() -> ViewConfig {
        ViewConfig::from_json(ORDERS).unwrap()
    }

    async fn settle(view: &ViewAdapter, seq: u64) {
        view.wait_for_token(view.token(seq), Duration::from_secs(5))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn ingest_then_query() {
        let redex = Redex::new();
        let view = ViewAdapter::open(&redex, &channel("view/orders"), ORIGIN, orders())
            .await
            .unwrap();
        view.ingest(&json!({"tenant":"a","order":1,"status":"placed","amount":10}))
            .unwrap();
        view.ingest(&json!({"tenant":"a","order":2,"status":"placed","amount":5}))
            .unwrap();
        view.ingest(&json!({"tenant":"b","order":1,"status":"placed","amount":7}))
            .unwrap();
        let seq = view
            .ingest_json(r#"{"tenant":"a","order":1,"status":"paid","amount":3}"#)
            .unwrap();
        settle(&view, seq).await;

        assert_eq!(view.count(), 3);
        assert_eq!(
            view.get(&["a", "1"]),
            Some(json!({"status":"paid","events":2,"total":13}))
        );
        assert_eq!(view.get(&["a", "9"]), None);

        let a = view.list(&ViewListOptions {
            prefix: vec!["a".into()],
            ..Default::default()
        });
        let keys: Vec<_> = a.iter().map(|r| r.key.join("/")).collect();
        assert_eq!(keys, ["a/1", "a/2"]);

        // Paging: one row at a time, resuming after the last key.
        let first = view.list(&ViewListOptions {
            limit: Some(1),
            ..Default::default()
        });
        let rest = view.list(&ViewListOptions {
            after: Some(first[0].key.clone()),
            ..Default::default()
        });
        let keys: Vec<_> = rest.iter().map(|r| r.key.join("/")).collect();
        assert_eq!(keys, ["a/2", "b/1"]);

        assert!(view.ingest_json("{not json").is_err());
        assert_eq!(view.stats().applied, 4);
        view.close().unwrap();
    }

    #[tokio::test]
    async fn open_replays_what_is_already_in_the_log() {
        let redex = Redex::new();
        let name = channel("view/replay");
        let first = ViewAdapter::open(&redex, &name, ORIGIN, orders())
            .await
            .unwrap();
        let mut seq = 0;
        for i in 0..5 {
            seq = first
                .ingest(&json!({"tenant":"a","order":1,"status":"s","amount":i}))
                .unwrap();
        }
        settle(&first, seq).await;
        first.close().unwrap();

        let again = ViewAdapter::open(&redex, &name, ORIGIN, orders())
            .await
            .unwrap();
        // No wait: `open` returns caught up.
        assert_eq!(
            again.get(&["a", "1"]),
            Some(json!({"status":"s","events":5,"total":10}))
        );
        // And its event counter resumed past the replayed events.
        again
            .ingest(&json!({"tenant":"a","order":1,"status":"s","amount":0}))
            .unwrap();
        assert_eq!(again.app_seq.load(Ordering::Acquire), 6);
        again.close().unwrap();
    }

    /// The property the whole error design exists for: an event the
    /// view skipped must not move the snapshot position off the end
    /// of the log, or a restore would re-apply what followed it and
    /// double every count and sum.
    #[tokio::test]
    async fn a_restore_after_a_skipped_event_does_not_double_count() {
        let redex = Redex::new();
        let name = channel("view/restore");
        let view = ViewAdapter::open(&redex, &name, ORIGIN, orders())
            .await
            .unwrap();
        view.ingest(&json!({"tenant":"a","order":1,"status":"x","amount":1}))
            .unwrap();
        // Three kinds of bad event, early in the log.
        view.ingest(&json!({"order":1,"amount":1})).unwrap(); // no key
        view.ingest(&json!({"tenant":"a","order":1,"amount":"NaN"}))
            .unwrap(); // type error
        view.as_cortex().ingest_prebuilt(b"short").unwrap(); // no header
        let mut seq = 0;
        for _ in 0..4 {
            seq = view
                .ingest(&json!({"tenant":"a","order":1,"status":"y","amount":2}))
                .unwrap();
        }
        settle(&view, seq).await;
        let expected = json!({"status":"y","events":6,"total":9});
        assert_eq!(view.get(&["a", "1"]), Some(expected.clone()));
        let stats = view.stats();
        assert_eq!(
            (stats.key_errors, stats.type_errors, stats.payload_errors),
            (1, 1, 1)
        );

        let (bytes, last_seq) = view.snapshot().unwrap();
        assert_eq!(
            last_seq,
            Some(seq),
            "the snapshot position reaches the end of the log despite the skips"
        );
        // One more event after the snapshot, so the restore has a tail
        // to replay.
        let tail = view
            .ingest(&json!({"tenant":"a","order":1,"status":"z","amount":100}))
            .unwrap();
        settle(&view, tail).await;
        view.close().unwrap();

        let restored = ViewAdapter::open_from_snapshot(
            &redex,
            &name,
            ORIGIN,
            orders(),
            RedexFileConfig::default(),
            &bytes,
            last_seq,
        )
        .await
        .unwrap();
        assert_eq!(
            restored.get(&["a", "1"]),
            Some(json!({"status":"z","events":7,"total":109}))
        );
        // The counters came back with the state and were not re-run.
        assert_eq!(restored.stats().errors(), stats.errors());
        restored.close().unwrap();
    }

    #[tokio::test]
    async fn a_snapshot_is_refused_under_a_different_config() {
        let redex = Redex::new();
        let name = channel("view/mismatch");
        let view = ViewAdapter::open(&redex, &name, ORIGIN, orders())
            .await
            .unwrap();
        let seq = view
            .ingest(&json!({"tenant":"a","order":1,"status":"x","amount":1}))
            .unwrap();
        settle(&view, seq).await;
        let (bytes, last_seq) = view.snapshot().unwrap();
        view.close().unwrap();

        let other = ViewConfig::from_json(
            r#"{"key":["/tenant","/order"],"fields":{"events":{"op":"count"}}}"#,
        )
        .unwrap();
        let err = ViewAdapter::open_from_snapshot(
            &redex,
            &name,
            ORIGIN,
            other,
            RedexFileConfig::default(),
            &bytes,
            last_seq,
        )
        .await
        .unwrap_err();
        assert!(err.to_string().contains("different view config"), "{err}");

        // Reformatting the same config is not a different config.
        let reformatted: Value = serde_json::from_str(ORDERS).unwrap();
        let same = ViewConfig::from_json(&reformatted.to_string()).unwrap();
        let ok = ViewAdapter::open_from_snapshot(
            &redex,
            &name,
            ORIGIN,
            same,
            RedexFileConfig::default(),
            &bytes,
            last_seq,
        )
        .await
        .unwrap();
        assert_eq!(ok.count(), 1);
        ok.close().unwrap();

        assert!(ViewAdapter::open_from_snapshot(
            &redex,
            &name,
            ORIGIN,
            orders(),
            RedexFileConfig::default(),
            b"\xff\xff\xff",
            None,
        )
        .await
        .is_err());
    }

    #[tokio::test]
    async fn stop_halts_the_fold_and_waiters_learn_of_it() {
        let redex = Redex::new();
        let cfg = ViewConfig::from_json(
            r#"{"on_error":"stop","key":"/id","fields":{"t":{"op":"sum","path":"/x"}}}"#,
        )
        .unwrap();
        let view = ViewAdapter::open(&redex, &channel("view/stop"), ORIGIN, cfg)
            .await
            .unwrap();
        let ok = view.ingest(&json!({"id":"a","x":1})).unwrap();
        settle(&view, ok).await;
        let bad = view.ingest(&json!({"id":"a","x":"oops"})).unwrap();
        let after = view.ingest(&json!({"id":"a","x":1})).unwrap();

        assert_eq!(view.wait_for_seq(after).await, Err(Some(ok)));
        assert!(!view.is_running());
        assert_eq!(view.get(&["a"]), Some(json!({"t":1})));
        assert!(matches!(
            view.wait_for_token(view.token(bad), Duration::from_secs(1))
                .await,
            Err(WaitForTokenError::FoldStopped { .. })
        ));
    }

    #[tokio::test]
    async fn watch_follows_one_row_through_a_delete() {
        let redex = Redex::new();
        let view = ViewAdapter::open(&redex, &channel("view/watch"), ORIGIN, orders())
            .await
            .unwrap();
        let mut rows = Box::pin(view.watch(&["a", "1"]));
        assert_eq!(rows.next().await, Some(None), "absent to begin with");

        let seq = view
            .ingest(&json!({"tenant":"a","order":1,"status":"placed","amount":4}))
            .unwrap();
        settle(&view, seq).await;
        assert_eq!(
            rows.next().await,
            Some(Some(json!({"status":"placed","events":1,"total":4})))
        );

        // A change to another row is not delivered here.
        let other = view
            .ingest(&json!({"tenant":"b","order":1,"status":"placed","amount":1}))
            .unwrap();
        settle(&view, other).await;

        let gone = view
            .ingest(&json!({"tenant":"a","order":1,"status":"deleted"}))
            .unwrap();
        settle(&view, gone).await;
        assert_eq!(rows.next().await, Some(None), "the delete is reported");

        view.close().unwrap();
    }

    #[tokio::test]
    async fn watch_ends_when_the_view_closes_or_stops() {
        let redex = Redex::new();
        let view = ViewAdapter::open(&redex, &channel("view/watch-close"), ORIGIN, orders())
            .await
            .unwrap();
        let mut rows = Box::pin(view.watch(&["a", "1"]));
        assert_eq!(rows.next().await, Some(None));
        view.close().unwrap();
        let end = tokio::time::timeout(Duration::from_secs(5), rows.next())
            .await
            .expect("the watch stream must end after close, not hang");
        assert_eq!(end, None);
        // A watch opened after the stop ends straight away too.
        let mut late = Box::pin(view.watch(&["a", "1"]));
        assert_eq!(late.next().await, Some(None));
        let end = tokio::time::timeout(Duration::from_secs(5), late.next())
            .await
            .expect("a watch on a stopped view must end");
        assert_eq!(end, None);

        // A view halted by "on_error": "stop" ends its watchers as well.
        let cfg = ViewConfig::from_json(
            r#"{"on_error":"stop","key":"/id","fields":{"t":{"op":"sum","path":"/x"}}}"#,
        )
        .unwrap();
        let halted = ViewAdapter::open(&redex, &channel("view/watch-stop"), ORIGIN, cfg)
            .await
            .unwrap();
        let mut rows = Box::pin(halted.watch(&["a"]));
        assert_eq!(rows.next().await, Some(None));
        halted.ingest(&json!({"id":"a","x":"oops"})).unwrap();
        let end = tokio::time::timeout(Duration::from_secs(5), rows.next())
            .await
            .expect("the watch stream must end once the fold halts");
        assert_eq!(end, None);
    }

    #[tokio::test]
    async fn a_snapshot_is_refused_under_another_origin() {
        let redex = Redex::new();
        let name = channel("view/origin");
        let view = ViewAdapter::open(&redex, &name, ORIGIN, orders())
            .await
            .unwrap();
        let seq = view
            .ingest(&json!({"tenant":"a","order":1,"status":"x","amount":1}))
            .unwrap();
        settle(&view, seq).await;
        let (bytes, last_seq) = view.snapshot().unwrap();
        view.close().unwrap();

        let err = ViewAdapter::open_from_snapshot(
            &redex,
            &name,
            ORIGIN + 1,
            orders(),
            RedexFileConfig::default(),
            &bytes,
            last_seq,
        )
        .await
        .unwrap_err();
        assert!(err.to_string().contains("taken by origin"), "{err}");

        let same = ViewAdapter::open_from_snapshot(
            &redex,
            &name,
            ORIGIN,
            orders(),
            RedexFileConfig::default(),
            &bytes,
            last_seq,
        )
        .await
        .unwrap();
        assert_eq!(same.count(), 1);
        same.close().unwrap();
    }

    #[tokio::test]
    async fn a_raw_view_folds_a_plain_redex_log() {
        let redex = Redex::new();
        let name = channel("view/raw");
        // Written by a plain RedEX append, with no CortEX header.
        let file = redex.open_file(&name, RedexFileConfig::default()).unwrap();
        file.append(br#"{"id":"a","n":2}"#).unwrap();
        file.append(br#"{"id":"a","n":3}"#).unwrap();

        let cfg = ViewConfig::from_json(
            r#"{"envelope":"raw","key":"/id","fields":{"t":{"op":"sum","path":"/n"}}}"#,
        )
        .unwrap();
        let view = ViewAdapter::open(&redex, &name, ORIGIN, cfg).await.unwrap();
        assert_eq!(view.get(&["a"]), Some(json!({"t":5})));

        let seq = view.ingest(&json!({"id":"a","n":10})).unwrap();
        settle(&view, seq).await;
        assert_eq!(view.get(&["a"]), Some(json!({"t":15})));
        view.close().unwrap();
    }

    #[tokio::test]
    async fn a_token_from_another_origin_is_refused() {
        let redex = Redex::new();
        let view = ViewAdapter::open(&redex, &channel("view/token"), ORIGIN, orders())
            .await
            .unwrap();
        let foreign = WriteToken::new(ORIGIN + 1, view.channel_hash(), 0);
        assert!(matches!(
            view.wait_for_token(foreign, Duration::from_millis(10))
                .await,
            Err(WaitForTokenError::WrongOrigin { .. })
        ));
        assert!(matches!(
            view.poll_for_token(foreign),
            Err(WaitForTokenError::WrongOrigin { .. })
        ));
        // A poll never waits: not yet written is a timeout, and the
        // same token is fine once the write has been folded.
        assert_eq!(
            view.poll_for_token(view.token(0)),
            Err(WaitForTokenError::Timeout)
        );
        let seq = view.ingest(&json!({"tenant":"a","order":1})).unwrap();
        view.wait_for_seq(seq).await.unwrap();
        assert_eq!(view.poll_for_token(view.token(seq)), Ok(()));
        let elsewhere = WriteToken::new(ORIGIN, view.channel_hash() ^ 1, seq);
        assert!(matches!(
            view.poll_for_token(elsewhere),
            Err(WaitForTokenError::WrongChannel { .. })
        ));
        view.close().unwrap();
    }
}
