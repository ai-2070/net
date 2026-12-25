//! `ViewFold` — applies one event to a [`ViewState`] as its
//! [`ViewConfig`] directs.
//!
//! # Why a skipped event returns `Ok`
//!
//! Under `"on_error": "skip"` the fold counts a bad event in
//! [`super::ViewStats`] and returns `Ok(())`. It never returns the
//! recoverable `Decode` error the built-in folds use for a bad event.
//!
//! The adapter's snapshot position (`applied_through_seq`) is a strict
//! prefix: it stops advancing at the first event the fold reports as
//! skipped. After that, a restore replays from the gap and re-applies
//! every later event, which doubles `count` and `sum`. Absorbing the
//! skip here keeps the prefix whole, so a restore is exact.

use std::cmp::Ordering as CmpOrdering;
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use parking_lot::Mutex;
use serde_json::Value;
use tokio::sync::watch;

use super::super::super::redex::{RedexError, RedexEvent, RedexFold};
use super::super::meta::{
    compute_checksum, compute_checksum_with_meta, EventMeta, EVENT_META_SIZE,
};
use super::config::{
    canonical_json, cmp_num, EventCtx, Num, ViewConfig, ViewEnvelope, ViewField, ViewOnError,
    ViewOp,
};
use super::state::{Cell, Scalar, ViewState};

/// Why an event, or one field of it, could not be applied.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fault {
    Payload,
    Key,
    Type,
    Overflow,
    Cap,
}

/// A fault plus the words for it, used only when the fold stops.
struct Failure {
    fault: Fault,
    detail: String,
}

fn fail<T>(fault: Fault, detail: impl Into<String>) -> Result<T, Failure> {
    Err(Failure {
        fault,
        detail: detail.into(),
    })
}

/// A validated change to one cell, computed before anything is
/// written so `"on_error": "stop"` can refuse the whole event.
enum Update {
    Replace(Cell),
    Push { text: String, cap: usize },
    Insert(String),
}

/// The rows somebody follows. The fold signals the row an event changed, so
/// its followers wake and those of every other row do not.
#[derive(Default)]
pub(super) struct RowWatchers(Mutex<HashMap<Vec<String>, watch::Sender<()>>>);

/// One follower of the row at `key`.
pub(super) struct RowWatch {
    watchers: Arc<RowWatchers>,
    key: Vec<String>,
    /// `None` only while this is dropped.
    changes: Option<watch::Receiver<()>>,
}

impl RowWatchers {
    pub(super) fn follow(self: &Arc<Self>, key: Vec<String>) -> RowWatch {
        let changes = self
            .0
            .lock()
            .entry(key.clone())
            .or_insert_with(|| watch::Sender::new(()))
            .subscribe();
        RowWatch {
            watchers: Arc::clone(self),
            key,
            changes: Some(changes),
        }
    }

    fn changed(&self, key: &[String]) {
        if let Some(row) = self.0.lock().get(key) {
            row.send_replace(());
        }
    }
}

impl RowWatch {
    pub(super) fn key(&self) -> &[String] {
        &self.key
    }

    /// Resolves when the row has changed since the last time this did, or
    /// since the watch began. Several changes count as one.
    pub(super) async fn changed(&mut self) {
        // The sender stays in the map for as long as this watch does.
        if let Some(changes) = self.changes.as_mut() {
            if changes.changed().await.is_ok() {
                return;
            }
        }
        std::future::pending().await
    }
}

impl Drop for RowWatch {
    fn drop(&mut self) {
        let mut rows = self.watchers.0.lock();
        self.changes = None;
        if rows
            .get(&self.key)
            .is_some_and(|row| row.receiver_count() == 0)
        {
            rows.remove(&self.key);
        }
    }
}

/// The fold behind [`super::ViewAdapter`].
pub struct ViewFold {
    config: Arc<ViewConfig>,
    watchers: Arc<RowWatchers>,
    /// Shared with the adapter: advanced past every same-origin
    /// `seq_or_ts` seen in the log, so the next ingest cannot reuse
    /// one.
    app_seq: Arc<AtomicU64>,
    origin_hash: u64,
}

impl ViewFold {
    /// A fold for `config`. `app_seq` and `origin_hash` let it keep
    /// the adapter's per-origin event counter ahead of the log.
    pub fn new(config: Arc<ViewConfig>, app_seq: Arc<AtomicU64>, origin_hash: u64) -> Self {
        Self {
            config,
            app_seq,
            origin_hash,
            watchers: Arc::default(),
        }
    }

    /// Signal `watchers` as rows change.
    pub(super) fn with_watchers(mut self, watchers: Arc<RowWatchers>) -> Self {
        self.watchers = watchers;
        self
    }

    fn record(state: &mut ViewState, fault: Fault, seq: u64) {
        let s = &mut state.stats;
        let counter = match fault {
            Fault::Payload => &mut s.payload_errors,
            Fault::Key => &mut s.key_errors,
            Fault::Type => &mut s.type_errors,
            Fault::Overflow => &mut s.overflow_errors,
            Fault::Cap => &mut s.cap_drops,
        };
        *counter = counter.saturating_add(1);
        s.last_error_seq = Some(seq);
    }

    /// Either count the failure and carry on, or turn it into the
    /// error that halts the fold.
    fn absorb(&self, state: &mut ViewState, f: Failure, seq: u64) -> Result<(), RedexError> {
        match self.config.on_error {
            ViewOnError::Skip => {
                Self::record(state, f.fault, seq);
                Ok(())
            }
            // Deliberately not `Decode`: the adapter skips a `Decode`
            // even under `FoldErrorPolicy::Stop`.
            ViewOnError::Stop => Err(RedexError::Encode(format!(
                "view fold stopped at seq {seq}: {}",
                f.detail
            ))),
        }
    }

    /// Split the entry into its header fields and JSON tail.
    fn open_envelope<'a>(
        &self,
        ev: &'a RedexEvent,
    ) -> Result<(Option<EventMeta>, &'a [u8]), Failure> {
        if self.config.envelope == ViewEnvelope::Raw {
            return Ok((None, &ev.payload[..]));
        }
        if ev.payload.len() < EVENT_META_SIZE {
            return fail(Fault::Payload, "entry is shorter than its event header");
        }
        let Some(meta) = EventMeta::from_bytes(&ev.payload[..EVENT_META_SIZE]) else {
            return fail(Fault::Payload, "bad event header");
        };
        // The slot is claimed whether or not the body turns out to be
        // usable, so the counter advances before any further check.
        if meta.origin_hash == self.origin_hash {
            self.app_seq
                .fetch_max(meta.seq_or_ts.saturating_add(1), Ordering::AcqRel);
        }
        let tail = &ev.payload[EVENT_META_SIZE..];
        // A producer that goes through the generic CortEX ingest may
        // leave the checksum at zero; that means "unchecked". Anything
        // else has to match, in either the current or the legacy form.
        if meta.checksum != 0
            && meta.checksum != compute_checksum_with_meta(&meta, tail)
            && meta.checksum != compute_checksum(tail)
        {
            return fail(Fault::Payload, "event checksum mismatch");
        }
        Ok((Some(meta), tail))
    }

    fn key(&self, ctx: &EventCtx<'_>) -> Result<Vec<String>, Failure> {
        self.config
            .key
            .iter()
            .map(|path| match path.resolve(ctx).as_deref() {
                Some(Value::String(s)) => Ok(s.clone()),
                Some(Value::Number(n)) if n.is_i64() || n.is_u64() => Ok(n.to_string()),
                Some(_) => fail(Fault::Key, "key component is not a string or an integer"),
                None => fail(Fault::Key, "key path did not resolve"),
            })
            .collect()
    }
}

fn number(v: &Value) -> Option<Scalar> {
    let n = v.as_number()?;
    match n.as_i64() {
        Some(i) => Some(Scalar::Int(i)),
        None => n.as_f64().map(Scalar::Float),
    }
}

fn compare(a: &Scalar, b: &Scalar) -> Option<CmpOrdering> {
    match (a, b) {
        (Scalar::Str(x), Scalar::Str(y)) => Some(x.as_bytes().cmp(y.as_bytes())),
        (Scalar::Str(_), _) | (_, Scalar::Str(_)) => None,
        (x, y) => {
            // Exact, including an integer above 2^53 against a float.
            let num = |s: &Scalar| match s {
                Scalar::Int(i) => Num::Int(i128::from(*i)),
                Scalar::Float(f) => Num::Float(*f),
                Scalar::Str(_) => Num::Float(f64::NAN),
            };
            cmp_num(num(x), num(y))
        }
    }
}

/// Work out what `field` does with this event, without writing.
/// `Ok(None)` is "nothing to do", which is not an error.
fn prepare(
    field: &ViewField,
    old: Option<&Cell>,
    ctx: &EventCtx<'_>,
) -> Result<Option<Update>, Failure> {
    let name = &field.name;
    match &field.op {
        ViewOp::Last(path) => Ok(path
            .resolve(ctx)
            .map(|v| Update::Replace(Cell::Json(canonical_json(&v))))),
        ViewOp::First(path) => Ok(match old {
            Some(_) => None,
            None => path
                .resolve(ctx)
                .map(|v| Update::Replace(Cell::Json(canonical_json(&v)))),
        }),
        ViewOp::Count => {
            let n = match old {
                Some(Cell::Count(n)) => *n,
                _ => 0,
            };
            match n.checked_add(1) {
                Some(n) => Ok(Some(Update::Replace(Cell::Count(n)))),
                None => fail(Fault::Overflow, format!("field \"{name}\": count overflow")),
            }
        }
        ViewOp::Sum { path, float } => {
            let Some(v) = path.resolve(ctx).filter(|v| !v.is_null()) else {
                return Ok(None);
            };
            if *float {
                let Some(x) = v.as_f64() else {
                    return fail(Fault::Type, format!("field \"{name}\": sum needs a number"));
                };
                let total = match old {
                    Some(Cell::Float(t)) => *t,
                    _ => 0.0,
                } + x;
                if !total.is_finite() {
                    return fail(Fault::Overflow, format!("field \"{name}\": sum overflow"));
                }
                return Ok(Some(Update::Replace(Cell::Float(total))));
            }
            let Some(x) = v.as_i64() else {
                return fail(
                    Fault::Type,
                    format!("field \"{name}\": sum needs an integer (use \"as\": \"float\")"),
                );
            };
            let total = match old {
                Some(Cell::Int(t)) => *t,
                _ => 0,
            };
            match total.checked_add(x) {
                Some(t) => Ok(Some(Update::Replace(Cell::Int(t)))),
                None => fail(Fault::Overflow, format!("field \"{name}\": sum overflow")),
            }
        }
        ViewOp::Min(path) | ViewOp::Max(path) => {
            let Some(v) = path.resolve(ctx).filter(|v| !v.is_null()) else {
                return Ok(None);
            };
            let candidate = match &*v {
                Value::String(s) => Scalar::Str(s.clone()),
                other => match number(other) {
                    Some(n) => n,
                    None => {
                        return fail(
                            Fault::Type,
                            format!("field \"{name}\": needs a number or a string"),
                        )
                    }
                },
            };
            let Some(Cell::Extreme(current)) = old else {
                return Ok(Some(Update::Replace(Cell::Extreme(candidate))));
            };
            let Some(order) = compare(&candidate, current) else {
                return fail(
                    Fault::Type,
                    format!("field \"{name}\": cannot compare a number with a string"),
                );
            };
            let wanted = if matches!(field.op, ViewOp::Min(_)) {
                CmpOrdering::Less
            } else {
                CmpOrdering::Greater
            };
            Ok((order == wanted).then_some(Update::Replace(Cell::Extreme(candidate))))
        }
        ViewOp::Append { path, cap } => Ok(path.resolve(ctx).map(|v| Update::Push {
            text: canonical_json(&v),
            cap: *cap,
        })),
        ViewOp::Set { path, cap } => {
            let Some(v) = path.resolve(ctx) else {
                return Ok(None);
            };
            let text = canonical_json(&v);
            let held: &[String] = match old {
                Some(Cell::Set(items)) => items,
                _ => &[],
            };
            if held.contains(&text) {
                Ok(None)
            } else if held.len() >= *cap {
                fail(Fault::Cap, format!("field \"{name}\": set is full"))
            } else {
                Ok(Some(Update::Insert(text)))
            }
        }
    }
}

fn write(cell: &mut Option<Cell>, update: Update) {
    match update {
        Update::Replace(c) => *cell = Some(c),
        Update::Push { text, cap } => {
            if !matches!(cell, Some(Cell::List(_))) {
                *cell = Some(Cell::List(VecDeque::new()));
            }
            if let Some(Cell::List(items)) = cell {
                items.push_back(text);
                while items.len() > cap {
                    items.pop_front();
                }
            }
        }
        Update::Insert(text) => {
            if !matches!(cell, Some(Cell::Set(_))) {
                *cell = Some(Cell::Set(Vec::new()));
            }
            if let Some(Cell::Set(items)) = cell {
                items.push(text);
            }
        }
    }
}

impl RedexFold<ViewState> for ViewFold {
    fn apply(&mut self, ev: &RedexEvent, state: &mut ViewState) -> Result<(), RedexError> {
        let seq = ev.entry.seq;
        let cfg = Arc::clone(&self.config);

        // 1. Envelope and JSON.
        let (meta, tail) = match self.open_envelope(ev) {
            Ok(parts) => parts,
            Err(f) => return self.absorb(state, f, seq),
        };
        let payload: Value = match serde_json::from_slice(tail) {
            Ok(v) => v,
            Err(e) => {
                let f = Failure {
                    fault: Fault::Payload,
                    detail: format!("payload is not JSON: {e}"),
                };
                return self.absorb(state, f, seq);
            }
        };
        let ctx = EventCtx {
            payload: &payload,
            seq,
            origin: meta.map(|m| m.origin_hash),
            dispatch: meta.map(|m| m.dispatch),
        };

        // 2. The view's own filter. A non-match is not an error.
        if cfg.when.as_ref().is_some_and(|p| !p.eval(&ctx)) {
            return Ok(());
        }

        // 3. Key.
        let key = match self.key(&ctx) {
            Ok(k) => k,
            Err(f) => return self.absorb(state, f, seq),
        };

        // 4. Delete wins: no reducer runs, and no tombstone is kept.
        if cfg.delete_when.as_ref().is_some_and(|p| p.eval(&ctx)) {
            if state.rows.remove(&key).is_some() {
                self.watchers.changed(&key);
            }
            state.stats.applied = state.stats.applied.saturating_add(1);
            return Ok(());
        }

        // 5. Fields: work everything out first, then write.
        let existing = state.rows.get(&key);
        let mut updates: Vec<(usize, Update)> = Vec::new();
        let mut faults: Vec<Fault> = Vec::new();
        for (i, field) in cfg.fields.iter().enumerate() {
            if field.when.as_ref().is_some_and(|p| !p.eval(&ctx)) {
                continue;
            }
            let old = existing.and_then(|row| row.cells.get(i)?.as_ref());
            match prepare(field, old, &ctx) {
                Ok(Some(u)) => updates.push((i, u)),
                Ok(None) => {}
                // A full `set` drops the value and counts it; that is
                // the reducer's documented behaviour, not a fault, so it
                // does not halt a view under `"on_error": "stop"`. A
                // drop queued before a field that does halt is NOT
                // recorded: the halting event is not applied at all, so
                // nothing was dropped by the cap, and counting it would
                // depend on whether the set field sorts before the bad one.
                Err(f) if cfg.on_error == ViewOnError::Stop && f.fault != Fault::Cap => {
                    return self.absorb(state, f, seq);
                }
                Err(f) => faults.push(f.fault),
            }
        }
        for fault in faults {
            Self::record(state, fault, seq);
        }
        if !updates.is_empty() {
            // A follower that wakes now waits for the state lock this fold
            // is called under, and then reads the new row.
            self.watchers.changed(&key);
            let row = state.rows.entry(key).or_default();
            row.cells.resize(cfg.fields.len(), None);
            for (i, update) in updates {
                write(&mut row.cells[i], update);
            }
        }
        state.stats.applied = state.stats.applied.saturating_add(1);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::super::super::super::redex::RedexEntry;
    use super::*;
    use bytes::Bytes;
    use serde_json::json;

    const ORIGIN: u64 = 0xABCD;

    /// A changed row wakes its own followers and no others, and a row nobody
    /// follows any more is forgotten. Failure-mode audit issue 162.
    #[test]
    fn a_changed_row_wakes_only_its_followers() {
        use futures::FutureExt;
        let row = |name: &str| vec![name.to_string()];
        let watchers = Arc::<RowWatchers>::default();
        let mut a = watchers.follow(row("a"));
        let mut a_too = watchers.follow(row("a"));
        let mut b = watchers.follow(row("b"));
        watchers.changed(&row("a"));
        watchers.changed(&row("a"));
        watchers.changed(&row("c"));
        assert!(a.changed().now_or_never().is_some());
        assert!(a.changed().now_or_never().is_none(), "two count as one");
        assert!(a_too.changed().now_or_never().is_some());
        assert!(b.changed().now_or_never().is_none());

        drop(a);
        watchers.changed(&row("a"));
        assert!(a_too.changed().now_or_never().is_some());
        drop((a_too, b));
        assert!(watchers.0.lock().is_empty());
    }

    struct Harness {
        fold: ViewFold,
        config: Arc<ViewConfig>,
        state: ViewState,
        app_seq: Arc<AtomicU64>,
        next: u64,
    }

    impl Harness {
        fn new(config: &str) -> Self {
            let config = Arc::new(ViewConfig::from_json(config).unwrap());
            let app_seq = Arc::new(AtomicU64::new(0));
            Self {
                fold: ViewFold::new(config.clone(), app_seq.clone(), ORIGIN),
                config,
                state: ViewState::new(),
                app_seq,
                next: 0,
            }
        }

        fn raw(&mut self, bytes: Vec<u8>) -> Result<(), RedexError> {
            let ev = RedexEvent {
                entry: RedexEntry::new_heap(self.next, 0, bytes.len() as u32, 0, 0),
                payload: Bytes::from(bytes),
            };
            self.next += 1;
            self.fold.apply(&ev, &mut self.state)
        }

        fn framed(&mut self, meta: EventMeta, tail: &[u8]) -> Result<(), RedexError> {
            let mut buf = meta.to_bytes().to_vec();
            buf.extend_from_slice(tail);
            self.raw(buf)
        }

        /// One event in the default envelope, from `ORIGIN`.
        fn ev(&mut self, payload: Value) -> Result<(), RedexError> {
            let meta = EventMeta::new(0x80, 0, ORIGIN, self.next, 0);
            self.framed(meta, payload.to_string().as_bytes())
        }

        fn row(&self, key: &[&str]) -> Option<Value> {
            let key: Vec<String> = key.iter().map(|s| s.to_string()).collect();
            self.state.get(&self.config, &key)
        }
    }

    #[test]
    fn last_first_and_count() {
        let mut h = Harness::new(
            r#"{"key":"/id","fields":{
                "status":{"op":"last","path":"/status"},
                "opened":{"op":"first","path":"/status"},
                "n":{"op":"count"}}}"#,
        );
        h.ev(json!({"id":"a","status":"new"})).unwrap();
        h.ev(json!({"id":"a","status":"paid"})).unwrap();
        h.ev(json!({"id":"a"})).unwrap();
        h.ev(json!({"id":"b","status":null})).unwrap();
        assert_eq!(
            h.row(&["a"]),
            Some(json!({"status":"paid","opened":"new","n":3}))
        );
        // An explicit null is a value for last / first.
        assert_eq!(
            h.row(&["b"]),
            Some(json!({"status":null,"opened":null,"n":1}))
        );
        assert_eq!(h.state.stats().applied, 4);
        assert_eq!(h.state.stats().errors(), 0);
    }

    #[test]
    fn integer_sum_is_exact_and_rejects_floats_and_strings() {
        let mut h = Harness::new(
            r#"{"key":"/id","fields":{"total":{"op":"sum","path":"/amount"},
                                      "seen":{"op":"last","path":"/amount"}}}"#,
        );
        h.ev(json!({"id":"a","amount":9007199254740993i64}))
            .unwrap();
        h.ev(json!({"id":"a","amount":2})).unwrap();
        h.ev(json!({"id":"a","amount":1.5})).unwrap();
        h.ev(json!({"id":"a","amount":"7"})).unwrap();
        h.ev(json!({"id":"a","amount":null})).unwrap();
        h.ev(json!({"id":"a"})).unwrap();
        let row = h.row(&["a"]).unwrap();
        assert_eq!(row["total"], json!(9007199254740995i64));
        // The failing field is skipped on its own: `last` on the same
        // events still applied.
        assert_eq!(row["seen"], json!(null));
        let s = h.state.stats();
        assert_eq!((s.type_errors, s.applied), (2, 6));
        assert_eq!(s.last_error_seq, Some(3));
    }

    #[test]
    fn integer_sum_overflow_is_counted_and_the_total_kept() {
        let mut h =
            Harness::new(r#"{"key":"/id","fields":{"total":{"op":"sum","path":"/amount"}}}"#);
        h.ev(json!({"id":"a","amount":i64::MAX})).unwrap();
        h.ev(json!({"id":"a","amount":1})).unwrap();
        h.ev(json!({"id":"a","amount":-5})).unwrap();
        assert_eq!(h.row(&["a"]).unwrap()["total"], json!(i64::MAX - 5));
        assert_eq!(h.state.stats().overflow_errors, 1);
    }

    #[test]
    fn float_sum_is_opt_in() {
        let mut h = Harness::new(
            r#"{"key":"/id","fields":{"total":{"op":"sum","path":"/x","as":"float"}}}"#,
        );
        h.ev(json!({"id":"a","x":1})).unwrap();
        h.ev(json!({"id":"a","x":0.5})).unwrap();
        h.ev(json!({"id":"a","x":true})).unwrap();
        assert_eq!(h.row(&["a"]).unwrap()["total"], json!(1.5));
        assert_eq!(h.state.stats().type_errors, 1);
    }

    #[test]
    fn min_and_max_over_numbers_and_strings() {
        let mut h = Harness::new(
            r#"{"key":"/id","fields":{"lo":{"op":"min","path":"/v"},
                                      "hi":{"op":"max","path":"/v"}}}"#,
        );
        for v in [json!(5), json!(2.5), json!(9), json!(null)] {
            h.ev(json!({"id":"n","v":v})).unwrap();
        }
        assert_eq!(h.row(&["n"]), Some(json!({"lo":2.5,"hi":9})));
        for v in ["m", "b", "z"] {
            h.ev(json!({"id":"s","v":v})).unwrap();
        }
        assert_eq!(h.row(&["s"]), Some(json!({"lo":"b","hi":"z"})));
        assert_eq!(h.state.stats().errors(), 0);

        // Mixing is a type error on both fields; an object is too.
        h.ev(json!({"id":"n","v":"text"})).unwrap();
        h.ev(json!({"id":"n","v":{"a":1}})).unwrap();
        assert_eq!(h.state.stats().type_errors, 4);
        assert_eq!(h.row(&["n"]), Some(json!({"lo":2.5,"hi":9})));
    }

    #[test]
    fn append_keeps_the_newest_and_set_keeps_the_first() {
        let mut h = Harness::new(
            r#"{"key":"/id","fields":{"hist":{"op":"append","path":"/v","cap":3},
                                      "uniq":{"op":"set","path":"/v","cap":2}}}"#,
        );
        for v in [json!(1), json!(1), json!({"b":1,"a":2}), json!(4), json!(1)] {
            h.ev(json!({"id":"a","v":v})).unwrap();
        }
        assert_eq!(
            h.row(&["a"]),
            Some(json!({"hist":[{"a":2,"b":1},4,1],"uniq":[1,{"a":2,"b":1}]}))
        );
        // Only the value the full set had no room for (4) is a drop.
        assert_eq!(h.state.stats().cap_drops, 1);
    }

    #[test]
    fn predicates_gate_the_view_and_single_fields() {
        let mut h = Harness::new(
            r#"{"key":"/id",
                "when":{"any":[{"path":"/type","in":["placed","paid"]},
                               {"path":"/force","exists":true}]},
                "fields":{
                  "paid":{"op":"count","when":{"path":"/type","equals":"paid"}},
                  "other":{"op":"count",
                           "when":{"not":{"path":"/type","equals":"paid"}}},
                  "big":{"op":"count","when":{"all":[
                           {"path":"/type","equals":"paid"},
                           {"path":"/vip","exists":true}]}}}}"#,
        );
        h.ev(json!({"id":"a","type":"placed"})).unwrap();
        h.ev(json!({"id":"a","type":"paid"})).unwrap();
        h.ev(json!({"id":"a","type":"paid","vip":null})).unwrap();
        h.ev(json!({"id":"a","type":"noise"})).unwrap();
        h.ev(json!({"id":"a","type":"noise","force":1})).unwrap();
        assert_eq!(h.row(&["a"]), Some(json!({"paid":2,"other":2,"big":1})));
        // The event the view's `when` rejected is not applied and not
        // an error.
        assert_eq!(h.state.stats().applied, 4);
        assert_eq!(h.state.stats().errors(), 0);
    }

    #[test]
    fn delete_wins_and_a_later_event_starts_a_fresh_row() {
        let mut h = Harness::new(
            r#"{"key":"/id","delete_when":{"path":"/type","equals":"deleted"},
                "fields":{"n":{"op":"count"},"last":{"op":"last","path":"/type"}}}"#,
        );
        h.ev(json!({"id":"a","type":"x"})).unwrap();
        h.ev(json!({"id":"a","type":"y"})).unwrap();
        h.ev(json!({"id":"a","type":"deleted"})).unwrap();
        assert_eq!(
            h.row(&["a"]),
            None,
            "the deleting event's reducers do not run"
        );
        assert_eq!(h.state.len(), 0);
        h.ev(json!({"id":"a","type":"z"})).unwrap();
        assert_eq!(h.row(&["a"]), Some(json!({"n":1,"last":"z"})));
        // Deleting a row that is not there is fine.
        h.ev(json!({"id":"nobody","type":"deleted"})).unwrap();
        assert_eq!(h.state.stats().errors(), 0);
    }

    #[test]
    fn keys_are_canonical_strings_and_may_be_composite() {
        let mut h = Harness::new(r#"{"key":["/tenant","/id"],"fields":{"n":{"op":"count"}}}"#);
        h.ev(json!({"tenant":"t","id":1})).unwrap();
        h.ev(json!({"tenant":"t","id":"1"})).unwrap();
        h.ev(json!({"tenant":"t","id":2})).unwrap();
        assert_eq!(h.row(&["t", "1"]), Some(json!({"n":2})));
        assert_eq!(h.row(&["t", "2"]), Some(json!({"n":1})));

        for bad in [
            json!({"tenant":"t"}),
            json!({"tenant":"t","id":1.5}),
            json!({"tenant":"t","id":null}),
            json!({"tenant":"t","id":true}),
            json!({"tenant":["t"],"id":1}),
        ] {
            h.ev(bad).unwrap();
        }
        assert_eq!(h.state.stats().key_errors, 5);
        assert_eq!(h.state.len(), 2);
    }

    #[test]
    fn a_view_without_a_key_has_one_row() {
        let mut h = Harness::new(r#"{"fields":{"n":{"op":"count"}}}"#);
        h.ev(json!({"a":1})).unwrap();
        h.ev(json!([1, 2])).unwrap();
        assert_eq!(h.row(&[]), Some(json!({"n":2})));
    }

    #[test]
    fn a_row_is_not_created_by_an_event_that_writes_nothing() {
        let mut h = Harness::new(r#"{"key":"/id","fields":{"s":{"op":"last","path":"/s"}}}"#);
        h.ev(json!({"id":"a"})).unwrap();
        assert_eq!(h.state.len(), 0);
        assert_eq!(h.state.stats().applied, 1);
    }

    #[test]
    fn reserved_paths_read_the_event_itself() {
        let mut h = Harness::new(
            r#"{"key":"$origin","when":{"path":"$dispatch","equals":129},
                "fields":{"seq":{"op":"last","path":"$seq"},
                          "d":{"op":"last","path":"$dispatch"},
                          "o":{"op":"last","path":"$origin"}}}"#,
        );
        h.framed(EventMeta::new(0x80, 0, 7, 0, 0), b"{}").unwrap();
        h.framed(EventMeta::new(0x81, 0, u64::MAX, 0, 0), b"{}")
            .unwrap();
        assert_eq!(h.state.len(), 1);
        // The origin is a decimal string: a u64 does not survive a
        // JSON number in every language.
        assert_eq!(
            h.row(&["18446744073709551615"]),
            Some(json!({"seq":1,"d":129,"o":"18446744073709551615"}))
        );
    }

    #[test]
    fn bad_payloads_are_counted_not_reported_as_skips() {
        let mut h = Harness::new(r#"{"fields":{"n":{"op":"count"}}}"#);
        // Too short for the header, not JSON, and a checksum that
        // does not match: each returns Ok so the adapter's snapshot
        // prefix is never broken.
        h.raw(vec![1, 2, 3]).unwrap();
        h.framed(EventMeta::new(0x80, 0, ORIGIN, 0, 0), b"not json")
            .unwrap();
        h.framed(EventMeta::new(0x80, 0, ORIGIN, 1, 0xDEAD_BEEF), b"{}")
            .unwrap();
        assert_eq!(h.state.stats().payload_errors, 3);
        assert_eq!(h.state.stats().last_error_seq, Some(2));
        assert_eq!(h.state.len(), 0);

        // A correct checksum, current or legacy form, is accepted.
        let mut meta = EventMeta::new(0x80, 0, ORIGIN, 2, 0);
        meta.checksum = compute_checksum_with_meta(&meta, b"{}");
        h.framed(meta, b"{}").unwrap();
        let legacy = EventMeta::new(0x80, 0, ORIGIN, 3, compute_checksum(b"{}"));
        h.framed(legacy, b"{}").unwrap();
        assert_eq!(h.row(&[]), Some(json!({"n":2})));
        assert_eq!(h.state.stats().payload_errors, 3);
    }

    #[test]
    fn the_event_counter_stays_ahead_of_same_origin_events() {
        let mut h = Harness::new(r#"{"fields":{"n":{"op":"count"}}}"#);
        h.framed(EventMeta::new(0x80, 0, ORIGIN, 41, 0), b"{}")
            .unwrap();
        h.framed(EventMeta::new(0x80, 0, 999, 500, 0), b"{}")
            .unwrap();
        // Even a same-origin event with an unusable body claims its slot.
        h.framed(EventMeta::new(0x80, 0, ORIGIN, 60, 0), b"nope")
            .unwrap();
        assert_eq!(h.app_seq.load(Ordering::Acquire), 61);
    }

    #[test]
    fn a_raw_envelope_reads_the_whole_entry() {
        let mut h = Harness::new(
            r#"{"envelope":"raw","key":"/id","fields":{"n":{"op":"count"},
                "seq":{"op":"last","path":"$seq"}}}"#,
        );
        h.raw(br#"{"id":"a"}"#.to_vec()).unwrap();
        h.raw(br#"{"id":"a"}"#.to_vec()).unwrap();
        h.raw(b"\x00\x01garbage".to_vec()).unwrap();
        assert_eq!(h.row(&["a"]), Some(json!({"n":2,"seq":1})));
        assert_eq!(h.state.stats().payload_errors, 1);
        assert_eq!(h.app_seq.load(Ordering::Acquire), 0);
    }

    #[test]
    fn stop_halts_on_the_first_error_and_leaves_state_untouched() {
        let mut h = Harness::new(
            r#"{"on_error":"stop","key":"/id","fields":{
                "n":{"op":"count"},"total":{"op":"sum","path":"/x"}}}"#,
        );
        h.ev(json!({"id":"a","x":1})).unwrap();
        let before = h.state.clone();

        let err = h.ev(json!({"id":"a","x":"oops"})).unwrap_err();
        assert!(
            !err.is_recoverable_decode(),
            "a recoverable error would be skipped by the adapter instead of halting it"
        );
        assert!(err.to_string().contains("view fold stopped at seq 1"));
        // Not even the `count` on the same event was written.
        assert_eq!(h.state, before);

        assert!(h.ev(json!({"x":1})).is_err(), "key error");
        assert!(h
            .framed(EventMeta::new(0x80, 0, ORIGIN, 9, 0), b"nope")
            .is_err());
        assert_eq!(h.state, before);
    }

    #[test]
    fn predicates_compare_numbers_by_value() {
        let mut h = Harness::new(
            r#"{"key":"/id","when":{"path":"/v","in":[1,2]},
                "fields":{"n":{"op":"count"},
                          "ones":{"op":"count","when":{"path":"/v","equals":1.0}}}}"#,
        );
        h.ev(json!({"id":"a","v":1.0})).unwrap();
        h.ev(json!({"id":"a","v":1})).unwrap();
        h.ev(json!({"id":"a","v":2.0})).unwrap();
        h.ev(json!({"id":"a","v":"1"})).unwrap();
        assert_eq!(h.row(&["a"]), Some(json!({"n":3,"ones":2})));
    }

    #[test]
    fn min_and_max_are_exact_for_big_integers_against_floats() {
        let mut h = Harness::new(
            r#"{"key":"/id","fields":{"lo":{"op":"min","path":"/v"},
                                      "hi":{"op":"max","path":"/v"}}}"#,
        );
        // As f64 both of these are 2^53; exactly, the integer is larger.
        h.ev(json!({"id":"a","v":9007199254740993i64})).unwrap();
        h.ev(json!({"id":"a","v":9007199254740992.0})).unwrap();
        assert_eq!(
            h.row(&["a"]),
            Some(json!({"lo":9007199254740992.0,"hi":9007199254740993i64}))
        );
    }

    #[test]
    fn a_full_set_does_not_halt_a_stop_view() {
        let mut h = Harness::new(
            r#"{"on_error":"stop","key":"/id",
                "fields":{"s":{"op":"set","path":"/v","cap":1},"n":{"op":"count"}}}"#,
        );
        h.ev(json!({"id":"a","v":1})).unwrap();
        h.ev(json!({"id":"a","v":2})).unwrap();
        assert_eq!(h.row(&["a"]), Some(json!({"s":[1],"n":2})));
        assert_eq!(h.state.stats().cap_drops, 1);
        assert_eq!(h.state.stats().last_error_seq, Some(1));
    }

    #[test]
    fn a_halting_event_records_nothing_even_after_a_queued_cap_drop() {
        // Fields sort as "a" then "b": the set's drop is queued before
        // the sum halts the view.
        let mut h = Harness::new(
            r#"{"on_error":"stop","key":"/id",
                "fields":{"a":{"op":"set","path":"/v","cap":1},
                          "b":{"op":"sum","path":"/x"}}}"#,
        );
        h.ev(json!({"id":"k","v":1,"x":1})).unwrap();
        let before = h.state.clone();
        assert!(h.ev(json!({"id":"k","v":2,"x":"oops"})).is_err());
        assert_eq!(
            h.state, before,
            "no state and no stats from the halting event"
        );
        assert_eq!(h.state.stats().cap_drops, 0);
    }

    #[test]
    fn state_round_trips_through_postcard() {
        let mut h = Harness::new(
            r#"{"key":"/id","fields":{
                "a":{"op":"last","path":"/v"},"b":{"op":"count"},
                "c":{"op":"sum","path":"/n"},"d":{"op":"sum","path":"/n","as":"float"},
                "e":{"op":"min","path":"/v"},"f":{"op":"append","path":"/v","cap":4},
                "g":{"op":"set","path":"/v","cap":4}}}"#,
        );
        h.ev(json!({"id":"a","v":"x","n":3})).unwrap();
        h.ev(json!({"id":"b","v":2,"n":4})).unwrap();
        h.ev(json!({"id":"b","v":2.5,"n":"bad"})).unwrap();
        let bytes = postcard::to_allocvec(&h.state).unwrap();
        let back: ViewState = postcard::from_bytes(&bytes).unwrap();
        assert_eq!(back, h.state);
        assert_eq!(back.stats().type_errors, 2);
    }
}
