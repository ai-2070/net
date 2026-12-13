//! `ViewState` — the rows a view has built, plus its error counters.

use std::collections::{BTreeMap, VecDeque};

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use super::config::ViewConfig;

/// A number or string held by a `min` / `max` field.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(super) enum Scalar {
    Int(i64),
    Float(f64),
    Str(String),
}

/// One field's accumulated value.
///
/// JSON values are held as canonical JSON text: `serde_json::Value`
/// cannot round-trip through postcard, and the text is what a query
/// returns anyway.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(super) enum Cell {
    Json(String),
    Count(u64),
    Int(i64),
    Float(f64),
    Extreme(Scalar),
    List(VecDeque<String>),
    Set(Vec<String>),
}

/// One row. `cells[i]` belongs to `ViewConfig::fields()[i]`; `None`
/// means the field has not been written yet.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub(super) struct Row {
    pub cells: Vec<Option<Cell>>,
}

/// What a view has counted about the events it could not apply.
///
/// Under the default `"on_error": "skip"` these are the only trace a
/// bad event leaves, so a monitor should watch them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct ViewStats {
    /// Events that matched the view's `when` and resolved a key. A
    /// delete counts, and so does an event that changed no field (a
    /// `first` already set, a path that did not resolve).
    pub applied: u64,
    /// Events whose payload was not JSON, was too short for its
    /// header, or failed its checksum.
    pub payload_errors: u64,
    /// Events whose key did not resolve, or resolved to something
    /// that is not a string or an integer.
    pub key_errors: u64,
    /// Field updates skipped because the value had the wrong type.
    pub type_errors: u64,
    /// Field updates skipped because a `count` or `sum` would
    /// overflow.
    pub overflow_errors: u64,
    /// Values a full `set` had no room for.
    pub cap_drops: u64,
    /// RedEX sequence of the most recent event counted above.
    pub last_error_seq: Option<u64>,
}

impl ViewStats {
    /// Total events and field updates the view could not apply.
    pub fn errors(&self) -> u64 {
        self.payload_errors
            + self.key_errors
            + self.type_errors
            + self.overflow_errors
            + self.cap_drops
    }
}

/// The materialized state of a view: its rows, ordered by key, and
/// its counters.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct ViewState {
    pub(super) rows: BTreeMap<Vec<String>, Row>,
    pub(super) stats: ViewStats,
}

impl ViewState {
    /// An empty view.
    pub fn new() -> Self {
        Self::default()
    }

    /// Number of rows.
    pub fn len(&self) -> usize {
        self.rows.len()
    }

    /// True when the view has no rows.
    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    /// The view's counters.
    pub fn stats(&self) -> ViewStats {
        self.stats
    }

    /// The row at `key` as a JSON object, or `None`.
    pub fn get(&self, config: &ViewConfig, key: &[String]) -> Option<Value> {
        self.rows.get(key).map(|row| row_value(config, row))
    }

    /// Rows whose key starts with `prefix`, in key order, starting
    /// strictly after `after` when given, at most `limit` of them.
    pub fn list(
        &self,
        config: &ViewConfig,
        prefix: &[String],
        after: Option<&[String]>,
        limit: Option<usize>,
    ) -> Vec<(Vec<String>, Value)> {
        use std::ops::Bound;
        let lower = match after {
            Some(a) if a >= prefix => Bound::Excluded(a),
            _ => Bound::Included(prefix),
        };
        self.rows
            .range::<[String], _>((lower, Bound::Unbounded))
            .take_while(|(k, _)| k.starts_with(prefix))
            .take(limit.unwrap_or(usize::MAX))
            .map(|(k, row)| (k.clone(), row_value(config, row)))
            .collect()
    }
}

fn json_text(text: &str) -> Value {
    // The text was produced by `canonical_json` at fold time, so it
    // parses; `Null` is the answer for a corrupted snapshot rather
    // than a panic.
    serde_json::from_str(text).unwrap_or(Value::Null)
}

fn row_value(config: &ViewConfig, row: &Row) -> Value {
    let mut out = Map::new();
    for (field, cell) in config.fields().iter().zip(&row.cells) {
        let Some(cell) = cell else { continue };
        let v = match cell {
            Cell::Json(text) => json_text(text),
            Cell::Count(n) => Value::from(*n),
            Cell::Int(n) => Value::from(*n),
            Cell::Float(f) => Value::from(*f),
            Cell::Extreme(Scalar::Int(n)) => Value::from(*n),
            Cell::Extreme(Scalar::Float(f)) => Value::from(*f),
            Cell::Extreme(Scalar::Str(s)) => Value::from(s.as_str()),
            Cell::List(items) => items
                .iter()
                .map(|t| json_text(t))
                .collect::<Vec<_>>()
                .into(),
            Cell::Set(items) => items
                .iter()
                .map(|t| json_text(t))
                .collect::<Vec<_>>()
                .into(),
        };
        out.insert(field.name.clone(), v);
    }
    Value::Object(out)
}
