//! `ViewConfig` — the declarative description of a view, parsed
//! strictly from JSON.
//!
//! Everything that can be wrong with a config is found here, at open.
//! Nothing is discovered at fold time: an unknown key, an unknown
//! `op`, a missing `cap` or a malformed path fails
//! [`ViewConfig::from_json`].

use std::borrow::Cow;
use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::fmt;

use serde_json::{Map, Value};
use thiserror::Error;

/// Most fields one view may declare.
pub const MAX_VIEW_FIELDS: usize = 64;
/// Most components in a composite key.
pub const MAX_VIEW_KEY_PARTS: usize = 8;
/// Largest `cap` an `append` or `set` reducer may ask for.
pub const MAX_VIEW_CAP: usize = 10_000;
/// Deepest nesting of `not` / `all` / `any` in one predicate.
pub const MAX_VIEW_PREDICATE_DEPTH: usize = 8;
/// Most values in one `in` list, and most children of one `all` / `any`.
pub const MAX_VIEW_PREDICATE_WIDTH: usize = 256;

/// Version of the reducer semantics. Bumped whenever a reducer's
/// meaning changes, so a snapshot taken under the old meaning is
/// refused instead of being reinterpreted.
pub const VIEW_SEMANTICS_VERSION: u32 = 1;

/// A view config that could not be accepted.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("invalid view config: {0}")]
pub struct ViewConfigError(pub String);

fn bad<T>(msg: impl Into<String>) -> Result<T, ViewConfigError> {
    Err(ViewConfigError(msg.into()))
}

/// How the bytes of one log entry are laid out.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ViewEnvelope {
    /// A 24-byte CortEX `EventMeta` header followed by the JSON
    /// payload. This is what [`super::ViewAdapter::ingest`] and every
    /// other CortEX ingest writes. The default.
    Cortex,
    /// The whole entry is the JSON payload, with no header. This is
    /// what a plain RedEX `append` writes. `$origin` and `$dispatch`
    /// are not available.
    Raw,
}

/// What the view does with an event it cannot apply.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ViewOnError {
    /// Skip the event (or just the failing field) and count it in
    /// [`super::ViewStats`]. The default.
    Skip,
    /// Halt the fold on the first error.
    Stop,
}

/// Where a value is read from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ViewPath {
    /// An RFC 6901 JSON Pointer into the payload. Empty is the whole
    /// payload.
    Pointer(String),
    /// `$seq` — the RedEX sequence of the event, as an integer.
    Seq,
    /// `$origin` — the producer's origin hash from the event header,
    /// as a decimal string (a `u64` does not survive a JSON number in
    /// every language).
    Origin,
    /// `$dispatch` — the header's dispatch byte, as an integer.
    Dispatch,
}

/// The parts of one event a path can read.
pub(super) struct EventCtx<'a> {
    pub payload: &'a Value,
    pub seq: u64,
    pub origin: Option<u64>,
    pub dispatch: Option<u8>,
}

impl ViewPath {
    fn parse(raw: &str, envelope: ViewEnvelope, at: &str) -> Result<Self, ViewConfigError> {
        if let Some(name) = raw.strip_prefix('$') {
            let path = match name {
                "seq" => Self::Seq,
                "origin" => Self::Origin,
                "dispatch" => Self::Dispatch,
                _ => {
                    return bad(format!(
                    "{at}: unknown reserved path \"{raw}\" (expected $seq, $origin or $dispatch)"
                ))
                }
            };
            if envelope == ViewEnvelope::Raw && path != Self::Seq {
                return bad(format!(
                    "{at}: \"{raw}\" needs the event header, which a raw envelope does not have"
                ));
            }
            return Ok(path);
        }
        if !raw.is_empty() && !raw.starts_with('/') {
            return bad(format!(
                "{at}: path \"{raw}\" must be a JSON Pointer (start with '/') or a reserved $name"
            ));
        }
        let mut chars = raw.chars();
        while let Some(c) = chars.next() {
            if c == '~' && !matches!(chars.next(), Some('0') | Some('1')) {
                return bad(format!(
                    "{at}: path \"{raw}\" has a '~' not followed by 0 or 1"
                ));
            }
        }
        Ok(Self::Pointer(raw.to_string()))
    }

    fn as_config_str(&self) -> &str {
        match self {
            Self::Pointer(p) => p,
            Self::Seq => "$seq",
            Self::Origin => "$origin",
            Self::Dispatch => "$dispatch",
        }
    }

    /// The value at this path, or `None` when it does not resolve.
    pub(super) fn resolve<'a>(&self, ctx: &EventCtx<'a>) -> Option<Cow<'a, Value>> {
        match self {
            Self::Pointer(p) => ctx.payload.pointer(p).map(Cow::Borrowed),
            Self::Seq => Some(Cow::Owned(Value::from(ctx.seq))),
            Self::Origin => ctx.origin.map(|o| Cow::Owned(Value::from(o.to_string()))),
            Self::Dispatch => ctx.dispatch.map(|d| Cow::Owned(Value::from(d))),
        }
    }
}

/// A condition on one event.
#[derive(Debug, Clone, PartialEq)]
pub enum ViewPredicate {
    /// The value at `path` equals `value`. False when the path does
    /// not resolve.
    Equals {
        /// Where to read.
        path: ViewPath,
        /// What to compare against, by JSON equality.
        value: Value,
    },
    /// The value at `path` equals one of `values`.
    In {
        /// Where to read.
        path: ViewPath,
        /// The accepted values.
        values: Vec<Value>,
    },
    /// The path resolves (`expect == true`) or does not (`false`). A
    /// `null` at the path counts as resolving.
    Exists {
        /// Where to read.
        path: ViewPath,
        /// Whether the path is required to resolve or required not to.
        expect: bool,
    },
    /// The inner predicate is false.
    Not(Box<ViewPredicate>),
    /// Every inner predicate is true.
    All(Vec<ViewPredicate>),
    /// At least one inner predicate is true.
    Any(Vec<ViewPredicate>),
}

impl ViewPredicate {
    fn parse(
        v: &Value,
        envelope: ViewEnvelope,
        at: &str,
        depth: usize,
    ) -> Result<Self, ViewConfigError> {
        if depth > MAX_VIEW_PREDICATE_DEPTH {
            return bad(format!(
                "{at}: predicate nests deeper than {MAX_VIEW_PREDICATE_DEPTH}"
            ));
        }
        let Some(obj) = v.as_object() else {
            return bad(format!("{at}: a predicate must be an object"));
        };
        if let Some(inner) = obj.get("not") {
            only_keys(obj, &["not"], at)?;
            return Ok(Self::Not(Box::new(Self::parse(
                inner,
                envelope,
                &format!("{at}.not"),
                depth + 1,
            )?)));
        }
        for (name, all) in [("all", true), ("any", false)] {
            let Some(inner) = obj.get(name) else { continue };
            only_keys(obj, &[name], at)?;
            let Some(items) = inner.as_array() else {
                return bad(format!("{at}.{name}: must be an array of predicates"));
            };
            if items.is_empty() || items.len() > MAX_VIEW_PREDICATE_WIDTH {
                return bad(format!(
                    "{at}.{name}: needs 1 to {MAX_VIEW_PREDICATE_WIDTH} predicates"
                ));
            }
            let parsed = items
                .iter()
                .enumerate()
                .map(|(i, p)| Self::parse(p, envelope, &format!("{at}.{name}[{i}]"), depth + 1))
                .collect::<Result<Vec<_>, _>>()?;
            return Ok(if all {
                Self::All(parsed)
            } else {
                Self::Any(parsed)
            });
        }
        let Some(path) = obj.get("path").and_then(Value::as_str) else {
            return bad(format!(
                "{at}: a predicate needs \"path\", or one of \"not\", \"all\", \"any\""
            ));
        };
        let path = ViewPath::parse(path, envelope, at)?;
        let tests: Vec<&str> = ["equals", "in", "exists"]
            .into_iter()
            .filter(|k| obj.contains_key(*k))
            .collect();
        let [test] = tests[..] else {
            return bad(format!(
                "{at}: a path predicate needs exactly one of \"equals\", \"in\", \"exists\""
            ));
        };
        only_keys(obj, &["path", test], at)?;
        let arg = &obj[test];
        match test {
            "equals" => Ok(Self::Equals {
                path,
                value: arg.clone(),
            }),
            "in" => {
                let Some(values) = arg.as_array() else {
                    return bad(format!("{at}.in: must be an array"));
                };
                if values.is_empty() || values.len() > MAX_VIEW_PREDICATE_WIDTH {
                    return bad(format!(
                        "{at}.in: needs 1 to {MAX_VIEW_PREDICATE_WIDTH} values"
                    ));
                }
                Ok(Self::In {
                    path,
                    values: values.clone(),
                })
            }
            _ => match arg.as_bool() {
                Some(expect) => Ok(Self::Exists { path, expect }),
                None => bad(format!("{at}.exists: must be true or false")),
            },
        }
    }

    pub(super) fn eval(&self, ctx: &EventCtx<'_>) -> bool {
        match self {
            Self::Equals { path, value } => path.resolve(ctx).is_some_and(|v| json_eq(&v, value)),
            Self::In { path, values } => path
                .resolve(ctx)
                .is_some_and(|v| values.iter().any(|c| json_eq(&v, c))),
            Self::Exists { path, expect } => path.resolve(ctx).is_some() == *expect,
            Self::Not(inner) => !inner.eval(ctx),
            Self::All(items) => items.iter().all(|p| p.eval(ctx)),
            Self::Any(items) => items.iter().any(|p| p.eval(ctx)),
        }
    }

    fn to_value(&self) -> Value {
        let mut m = Map::new();
        match self {
            Self::Equals { path, value } => {
                m.insert("path".into(), path.as_config_str().into());
                m.insert("equals".into(), value.clone());
            }
            Self::In { path, values } => {
                m.insert("path".into(), path.as_config_str().into());
                m.insert("in".into(), Value::Array(values.clone()));
            }
            Self::Exists { path, expect } => {
                m.insert("path".into(), path.as_config_str().into());
                m.insert("exists".into(), Value::Bool(*expect));
            }
            Self::Not(inner) => {
                m.insert("not".into(), inner.to_value());
            }
            Self::All(items) => {
                m.insert(
                    "all".into(),
                    items.iter().map(Self::to_value).collect::<Vec<_>>().into(),
                );
            }
            Self::Any(items) => {
                m.insert(
                    "any".into(),
                    items.iter().map(Self::to_value).collect::<Vec<_>>().into(),
                );
            }
        }
        Value::Object(m)
    }
}

/// What one field of a row accumulates.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ViewOp {
    /// The most recent value at the path. Any JSON value, `null`
    /// included.
    Last(ViewPath),
    /// The first value seen at the path. Never overwritten.
    First(ViewPath),
    /// How many events matched.
    Count,
    /// A running total. Integer (`i64`) unless `float`; a
    /// non-integer is then a type error. Overflow is an error.
    Sum {
        /// Where to read.
        path: ViewPath,
        /// `"as": "float"` — total in `f64` and accept any number.
        float: bool,
    },
    /// The smallest value seen: all numbers, or all strings.
    Min(ViewPath),
    /// The largest value seen: all numbers, or all strings.
    Max(ViewPath),
    /// The last `cap` values, oldest first.
    Append {
        /// Where to read.
        path: ViewPath,
        /// How many values are kept.
        cap: usize,
    },
    /// The distinct values seen, in first-seen order, up to `cap`.
    Set {
        /// Where to read.
        path: ViewPath,
        /// How many distinct values are kept.
        cap: usize,
    },
}

/// One named field of a row.
#[derive(Debug, Clone, PartialEq)]
pub struct ViewField {
    /// The field's name in the row object.
    pub name: String,
    /// What it accumulates.
    pub op: ViewOp,
    /// Applied only to events matching this, when present.
    pub when: Option<ViewPredicate>,
}

/// A parsed, validated view description.
///
/// Build one with [`Self::from_json`]. Fields are held sorted by name;
/// that order is the row layout, and it is fixed by the config.
#[derive(Debug, Clone, PartialEq)]
pub struct ViewConfig {
    pub(super) key: Vec<ViewPath>,
    pub(super) when: Option<ViewPredicate>,
    pub(super) fields: Vec<ViewField>,
    pub(super) delete_when: Option<ViewPredicate>,
    pub(super) on_error: ViewOnError,
    pub(super) envelope: ViewEnvelope,
}

fn only_keys(obj: &Map<String, Value>, allowed: &[&str], at: &str) -> Result<(), ViewConfigError> {
    match obj.keys().find(|k| !allowed.contains(&k.as_str())) {
        Some(k) => bad(format!("{at}: unknown key \"{k}\"")),
        None => Ok(()),
    }
}

impl ViewConfig {
    /// Parse a config from its JSON text.
    ///
    /// A key repeated inside one JSON object is rejected: a plain JSON
    /// parse keeps the last one, which would silently drop a field.
    pub fn from_json(text: &str) -> Result<Self, ViewConfigError> {
        let NoDuplicateKeys(v) = serde_json::from_str(text)
            .map_err(|e| ViewConfigError(format!("not valid JSON: {e}")))?;
        Self::from_value(&v)
    }

    /// Parse a config from an already-decoded JSON value.
    pub fn from_value(v: &Value) -> Result<Self, ViewConfigError> {
        let Some(obj) = v.as_object() else {
            return bad("the config must be a JSON object");
        };
        only_keys(
            obj,
            &[
                "key",
                "when",
                "fields",
                "delete_when",
                "on_error",
                "envelope",
            ],
            "config",
        )?;

        let envelope = match obj.get("envelope").map(Value::as_str) {
            None | Some(Some("cortex")) => ViewEnvelope::Cortex,
            Some(Some("raw")) => ViewEnvelope::Raw,
            Some(_) => return bad("envelope: must be \"cortex\" or \"raw\""),
        };
        let on_error = match obj.get("on_error").map(Value::as_str) {
            None | Some(Some("skip")) => ViewOnError::Skip,
            Some(Some("stop")) => ViewOnError::Stop,
            Some(_) => return bad("on_error: must be \"skip\" or \"stop\""),
        };

        let key = match obj.get("key") {
            None => Vec::new(),
            Some(Value::String(s)) => vec![ViewPath::parse(s, envelope, "key")?],
            Some(Value::Array(parts)) => {
                if parts.is_empty() || parts.len() > MAX_VIEW_KEY_PARTS {
                    return bad(format!(
                        "key: an array key needs 1 to {MAX_VIEW_KEY_PARTS} paths"
                    ));
                }
                parts
                    .iter()
                    .enumerate()
                    .map(|(i, p)| match p.as_str() {
                        Some(s) => ViewPath::parse(s, envelope, &format!("key[{i}]")),
                        None => bad(format!("key[{i}]: must be a path string")),
                    })
                    .collect::<Result<Vec<_>, _>>()?
            }
            Some(_) => return bad("key: must be a path string or an array of them"),
        };

        let predicate = |name: &str| {
            obj.get(name)
                .map(|p| ViewPredicate::parse(p, envelope, name, 0))
                .transpose()
        };
        let when = predicate("when")?;
        let delete_when = predicate("delete_when")?;

        let Some(raw_fields) = obj.get("fields").and_then(Value::as_object) else {
            return bad("fields: required, an object of name -> reducer");
        };
        if raw_fields.is_empty() || raw_fields.len() > MAX_VIEW_FIELDS {
            return bad(format!("fields: needs 1 to {MAX_VIEW_FIELDS} fields"));
        }
        // A BTreeMap fixes the row layout regardless of how serde_json
        // happens to order object keys in this build.
        let mut fields = BTreeMap::new();
        for (name, spec) in raw_fields {
            if name.is_empty() {
                return bad("fields: a field name cannot be empty");
            }
            fields.insert(name.clone(), parse_field(name, spec, envelope)?);
        }

        Ok(Self {
            key,
            when,
            fields: fields.into_values().collect(),
            delete_when,
            on_error,
            envelope,
        })
    }

    /// The fields, sorted by name. A row's layout follows this order.
    pub fn fields(&self) -> &[ViewField] {
        &self.fields
    }

    /// How many components a row key has. Zero for a single-row view.
    pub fn key_len(&self) -> usize {
        self.key.len()
    }

    /// What the view does with an event it cannot apply.
    pub fn on_error(&self) -> ViewOnError {
        self.on_error
    }

    /// How log entries are laid out.
    pub fn envelope(&self) -> ViewEnvelope {
        self.envelope
    }

    /// The config in canonical form: defaults filled in, object keys
    /// sorted, no insignificant whitespace. Two configs that mean the
    /// same thing produce the same text.
    pub fn canonical_json(&self) -> String {
        let mut m = Map::new();
        m.insert(
            "envelope".into(),
            match self.envelope {
                ViewEnvelope::Cortex => "cortex",
                ViewEnvelope::Raw => "raw",
            }
            .into(),
        );
        m.insert(
            "on_error".into(),
            match self.on_error {
                ViewOnError::Skip => "skip",
                ViewOnError::Stop => "stop",
            }
            .into(),
        );
        // A view without a key omits it: `[]` is not a valid key, and
        // the canonical form must parse back.
        if !self.key.is_empty() {
            m.insert(
                "key".into(),
                self.key
                    .iter()
                    .map(|p| Value::from(p.as_config_str()))
                    .collect::<Vec<_>>()
                    .into(),
            );
        }
        if let Some(p) = &self.when {
            m.insert("when".into(), p.to_value());
        }
        if let Some(p) = &self.delete_when {
            m.insert("delete_when".into(), p.to_value());
        }
        let mut fields = Map::new();
        for f in &self.fields {
            fields.insert(f.name.clone(), field_to_value(f));
        }
        m.insert("fields".into(), Value::Object(fields));
        canonical_json(&Value::Object(m))
    }

    /// Identity of this config for snapshots: a hash of
    /// [`Self::canonical_json`].
    pub fn config_hash(&self) -> u64 {
        xxhash_rust::xxh3::xxh3_64(self.canonical_json().as_bytes())
    }
}

fn parse_field(
    name: &str,
    spec: &Value,
    envelope: ViewEnvelope,
) -> Result<ViewField, ViewConfigError> {
    let at = format!("fields.{name}");
    let Some(obj) = spec.as_object() else {
        return bad(format!("{at}: must be an object with an \"op\""));
    };
    let Some(op) = obj.get("op").and_then(Value::as_str) else {
        return bad(format!("{at}: needs an \"op\""));
    };
    let allowed: &[&str] = match op {
        "count" => &["op", "when"],
        "sum" => &["op", "path", "as", "when"],
        "append" | "set" => &["op", "path", "cap", "when"],
        "last" | "first" | "min" | "max" => &["op", "path", "when"],
        _ => {
            return bad(format!(
            "{at}: unknown op \"{op}\" (expected last, first, count, sum, min, max, append or set)"
        ))
        }
    };
    only_keys(obj, allowed, &at)?;

    let path = || match obj.get("path").and_then(Value::as_str) {
        Some(p) => ViewPath::parse(p, envelope, &at),
        None => bad(format!("{at}: op \"{op}\" needs a \"path\"")),
    };
    let cap = || match obj.get("cap").and_then(Value::as_u64) {
        Some(n) if (1..=MAX_VIEW_CAP as u64).contains(&n) => Ok(n as usize),
        _ => bad(format!(
            "{at}: op \"{op}\" needs a \"cap\" from 1 to {MAX_VIEW_CAP}"
        )),
    };
    let op = match op {
        "last" => ViewOp::Last(path()?),
        "first" => ViewOp::First(path()?),
        "count" => ViewOp::Count,
        "sum" => ViewOp::Sum {
            path: path()?,
            float: match obj.get("as").map(Value::as_str) {
                None | Some(Some("int")) => false,
                Some(Some("float")) => true,
                Some(_) => return bad(format!("{at}.as: must be \"int\" or \"float\"")),
            },
        },
        "min" => ViewOp::Min(path()?),
        "max" => ViewOp::Max(path()?),
        "append" => ViewOp::Append {
            path: path()?,
            cap: cap()?,
        },
        _ => ViewOp::Set {
            path: path()?,
            cap: cap()?,
        },
    };
    let when = obj
        .get("when")
        .map(|p| ViewPredicate::parse(p, envelope, &format!("{at}.when"), 0))
        .transpose()?;
    Ok(ViewField {
        name: name.to_string(),
        op,
        when,
    })
}

fn field_to_value(f: &ViewField) -> Value {
    let mut m = Map::new();
    let (op, path) = match &f.op {
        ViewOp::Last(p) => ("last", Some(p)),
        ViewOp::First(p) => ("first", Some(p)),
        ViewOp::Count => ("count", None),
        ViewOp::Sum { path, float } => {
            m.insert("as".into(), if *float { "float" } else { "int" }.into());
            ("sum", Some(path))
        }
        ViewOp::Min(p) => ("min", Some(p)),
        ViewOp::Max(p) => ("max", Some(p)),
        ViewOp::Append { path, cap } => {
            m.insert("cap".into(), (*cap).into());
            ("append", Some(path))
        }
        ViewOp::Set { path, cap } => {
            m.insert("cap".into(), (*cap).into());
            ("set", Some(path))
        }
    };
    m.insert("op".into(), op.into());
    if let Some(p) = path {
        m.insert("path".into(), p.as_config_str().into());
    }
    if let Some(p) = &f.when {
        m.insert("when".into(), p.to_value());
    }
    Value::Object(m)
}

/// JSON equality with numbers compared by value: `1`, `1.0` and
/// `1e0` are equal, as they are in every language that reads them
/// as a number. `serde_json`'s own equality compares the parsed
/// representation, so an integer never equals a float.
pub(super) fn json_eq(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Number(x), Value::Number(y)) => cmp_numbers(x, y) == Some(Ordering::Equal),
        (Value::Array(x), Value::Array(y)) => {
            x.len() == y.len() && x.iter().zip(y).all(|(p, q)| json_eq(p, q))
        }
        (Value::Object(x), Value::Object(y)) => {
            x.len() == y.len()
                && x.iter()
                    .all(|(k, p)| y.get(k).is_some_and(|q| json_eq(p, q)))
        }
        _ => a == b,
    }
}

/// An exact number: integers keep every bit, floats stay floats.
#[derive(Clone, Copy)]
pub(super) enum Num {
    Int(i128),
    Float(f64),
}

impl Num {
    pub(super) fn of(n: &serde_json::Number) -> Option<Self> {
        if let Some(i) = n.as_i64() {
            Some(Self::Int(i128::from(i)))
        } else if let Some(u) = n.as_u64() {
            Some(Self::Int(i128::from(u)))
        } else {
            n.as_f64().map(Self::Float)
        }
    }
}

fn cmp_numbers(a: &serde_json::Number, b: &serde_json::Number) -> Option<Ordering> {
    cmp_num(Num::of(a)?, Num::of(b)?)
}

/// Exact ordering of two numbers. An integer and a float are compared
/// without converting the integer to `f64`, which would round any
/// integer above 2^53.
pub(super) fn cmp_num(a: Num, b: Num) -> Option<Ordering> {
    match (a, b) {
        (Num::Int(x), Num::Int(y)) => Some(x.cmp(&y)),
        (Num::Float(x), Num::Float(y)) => x.partial_cmp(&y),
        (Num::Int(i), Num::Float(f)) => cmp_int_float(i, f),
        (Num::Float(f), Num::Int(i)) => cmp_int_float(i, f).map(Ordering::reverse),
    }
}

/// How the integer `i` (at most 64 bits) orders against `f`.
fn cmp_int_float(i: i128, f: f64) -> Option<Ordering> {
    // 2^64: beyond every u64 and every i64 in magnitude.
    const LIMIT: f64 = 18_446_744_073_709_551_616.0;
    if f.is_nan() {
        return None;
    }
    if f >= LIMIT {
        return Some(Ordering::Less);
    }
    if f <= -LIMIT {
        return Some(Ordering::Greater);
    }
    let whole = f.trunc();
    // Exact: `whole` is an integer of magnitude below 2^64.
    match i.cmp(&(whole as i128)) {
        Ordering::Equal if f > whole => Some(Ordering::Less),
        Ordering::Equal if f < whole => Some(Ordering::Greater),
        other => Some(other),
    }
}

/// A JSON value parsed with every object's keys required to be
/// distinct.
struct NoDuplicateKeys(Value);

impl<'de> serde::Deserialize<'de> for NoDuplicateKeys {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        d.deserialize_any(NoDuplicateKeysVisitor)
            .map(NoDuplicateKeys)
    }
}

struct NoDuplicateKeysVisitor;

impl<'de> serde::de::Visitor<'de> for NoDuplicateKeysVisitor {
    type Value = Value;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a JSON value")
    }
    fn visit_bool<E>(self, v: bool) -> Result<Value, E> {
        Ok(Value::Bool(v))
    }
    fn visit_i64<E>(self, v: i64) -> Result<Value, E> {
        Ok(Value::from(v))
    }
    fn visit_u64<E>(self, v: u64) -> Result<Value, E> {
        Ok(Value::from(v))
    }
    fn visit_f64<E>(self, v: f64) -> Result<Value, E> {
        Ok(Value::from(v))
    }
    fn visit_str<E>(self, v: &str) -> Result<Value, E> {
        Ok(Value::String(v.to_owned()))
    }
    fn visit_string<E>(self, v: String) -> Result<Value, E> {
        Ok(Value::String(v))
    }
    fn visit_unit<E>(self) -> Result<Value, E> {
        Ok(Value::Null)
    }
    fn visit_none<E>(self) -> Result<Value, E> {
        Ok(Value::Null)
    }
    fn visit_some<D: serde::Deserializer<'de>>(self, d: D) -> Result<Value, D::Error> {
        serde::Deserialize::deserialize(d).map(|NoDuplicateKeys(v)| v)
    }
    fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut seq: A) -> Result<Value, A::Error> {
        let mut items = Vec::new();
        while let Some(NoDuplicateKeys(v)) = seq.next_element()? {
            items.push(v);
        }
        Ok(Value::Array(items))
    }
    fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<Value, A::Error> {
        let mut out = Map::new();
        while let Some(key) = map.next_key::<String>()? {
            if out.contains_key(&key) {
                return Err(serde::de::Error::custom(format!("duplicate key \"{key}\"")));
            }
            let NoDuplicateKeys(v) = map.next_value()?;
            out.insert(key, v);
        }
        Ok(Value::Object(out))
    }
}

/// Compact JSON with object keys sorted, independent of how
/// `serde_json` orders a map in this build.
pub(super) fn canonical_json(v: &Value) -> String {
    let mut out = String::new();
    write_canonical(v, &mut out);
    out
}

fn write_canonical(v: &Value, out: &mut String) {
    match v {
        Value::Array(items) => {
            out.push('[');
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                write_canonical(item, out);
            }
            out.push(']');
        }
        Value::Object(map) => {
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort_unstable();
            out.push('{');
            for (i, k) in keys.into_iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                out.push_str(&Value::String(k.clone()).to_string());
                out.push(':');
                write_canonical(&map[k], out);
            }
            out.push('}');
        }
        scalar => out.push_str(&scalar.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn err(text: &str) -> String {
        ViewConfig::from_json(text).unwrap_err().0
    }

    #[test]
    fn a_full_config_parses() {
        let cfg = ViewConfig::from_json(
            r#"{
              "key": ["/tenant", "/order_id"],
              "when": { "path": "/type", "in": ["placed", "paid"] },
              "fields": {
                "status":  { "op": "last", "path": "/status" },
                "events":  { "op": "count" },
                "total":   { "op": "sum", "path": "/amount" },
                "history": { "op": "append", "path": "/status", "cap": 50 },
                "seen":    { "op": "set", "path": "/who", "cap": 8,
                             "when": { "not": { "path": "/who", "exists": false } } },
                "at":      { "op": "last", "path": "$seq" }
              },
              "delete_when": { "all": [
                 { "path": "/type", "equals": "deleted" },
                 { "any": [ { "path": "$dispatch", "equals": 128 } ] } ] }
            }"#,
        )
        .unwrap();
        assert_eq!(cfg.key_len(), 2);
        let names: Vec<&str> = cfg.fields().iter().map(|f| f.name.as_str()).collect();
        assert_eq!(
            names,
            ["at", "events", "history", "seen", "status", "total"]
        );
        assert_eq!(cfg.on_error(), ViewOnError::Skip);
        assert_eq!(cfg.envelope(), ViewEnvelope::Cortex);
    }

    #[test]
    fn unknown_keys_are_rejected_everywhere() {
        assert!(
            err(r#"{"fields":{"n":{"op":"count"}},"extra":1}"#).contains("unknown key \"extra\"")
        );
        assert!(err(r#"{"fields":{"n":{"op":"count","path":"/x"}}}"#).contains("unknown key"));
        assert!(err(r#"{"fields":{"n":{"op":"last","path":"/x","cap":3}}}"#)
            .contains("unknown key \"cap\""));
        assert!(
            err(r#"{"fields":{"n":{"op":"count"}},"when":{"path":"/a","equals":1,"in":[1]}}"#)
                .contains("exactly one")
        );
        assert!(err(
            r#"{"fields":{"n":{"op":"count"}},"when":{"not":{"path":"/a","exists":true},"x":1}}"#
        )
        .contains("unknown key"));
    }

    #[test]
    fn the_old_terse_reducer_form_is_rejected() {
        assert!(err(r#"{"fields":{"status":{"last":"/status"}}}"#).contains("needs an \"op\""));
        assert!(err(r#"{"fields":{"n":{"count":true}}}"#).contains("needs an \"op\""));
    }

    #[test]
    fn ops_are_validated() {
        assert!(err(r#"{"fields":{"n":{"op":"avg","path":"/x"}}}"#).contains("unknown op"));
        assert!(err(r#"{"fields":{"n":{"op":"last"}}}"#).contains("needs a \"path\""));
        assert!(err(r#"{"fields":{"n":{"op":"append","path":"/x"}}}"#).contains("needs a \"cap\""));
        assert!(
            err(r#"{"fields":{"n":{"op":"set","path":"/x","cap":0}}}"#).contains("needs a \"cap\"")
        );
        assert!(err(r#"{"fields":{"n":{"op":"sum","path":"/x","as":"decimal"}}}"#).contains("as"));
        assert!(err(r#"{"fields":{}}"#).contains("needs 1 to"));
        assert!(err(r#"{}"#).contains("fields: required"));
    }

    #[test]
    fn paths_are_validated() {
        assert!(err(r#"{"fields":{"n":{"op":"last","path":"status"}}}"#).contains("JSON Pointer"));
        assert!(
            err(r#"{"fields":{"n":{"op":"last","path":"$time"}}}"#).contains("unknown reserved")
        );
        assert!(err(r#"{"fields":{"n":{"op":"last","path":"/a~2"}}}"#).contains("'~'"));
        assert!(err(r#"{"key":7,"fields":{"n":{"op":"count"}}}"#).contains("key:"));
        assert!(err(r#"{"key":[],"fields":{"n":{"op":"count"}}}"#).contains("key:"));
    }

    #[test]
    fn a_raw_envelope_has_no_header_paths() {
        let ok = ViewConfig::from_json(
            r#"{"envelope":"raw","fields":{"n":{"op":"last","path":"$seq"}}}"#,
        );
        assert!(ok.is_ok());
        assert!(
            err(r#"{"envelope":"raw","fields":{"n":{"op":"last","path":"$origin"}}}"#)
                .contains("raw envelope")
        );
        assert!(
            err(r#"{"envelope":"raw","key":"$dispatch","fields":{"n":{"op":"count"}}}"#)
                .contains("raw envelope")
        );
    }

    #[test]
    fn predicate_depth_is_capped() {
        let mut p = String::from(r#"{"path":"/a","exists":true}"#);
        for _ in 0..=MAX_VIEW_PREDICATE_DEPTH {
            p = format!(r#"{{"not":{p}}}"#);
        }
        let text = format!(r#"{{"fields":{{"n":{{"op":"count"}}}},"when":{p}}}"#);
        assert!(err(&text).contains("nests deeper"));
    }

    #[test]
    fn the_hash_ignores_formatting_and_defaults_but_not_meaning() {
        let a = ViewConfig::from_json(
            r#"{"key":"/id","fields":{"b":{"op":"count"},"a":{"op":"sum","path":"/x"}}}"#,
        )
        .unwrap();
        let b = ViewConfig::from_json(
            r#"{
                "fields": { "a": { "path": "/x", "op": "sum", "as": "int" },
                            "b": { "op": "count" } },
                "on_error": "skip", "envelope": "cortex", "key": ["/id"] }"#,
        )
        .unwrap();
        assert_eq!(a.config_hash(), b.config_hash());
        assert_eq!(a.canonical_json(), b.canonical_json());

        let c = ViewConfig::from_json(
            r#"{"key":"/id","fields":{"b":{"op":"count"},"a":{"op":"sum","path":"/y"}}}"#,
        )
        .unwrap();
        assert_ne!(a.config_hash(), c.config_hash());
    }

    #[test]
    fn a_duplicate_key_is_rejected_at_any_depth() {
        assert!(
            err(r#"{"fields":{"n":{"op":"count"}},"fields":{"m":{"op":"count"}}}"#)
                .contains("duplicate key \"fields\"")
        );
        assert!(
            err(r#"{"fields":{"n":{"op":"count"},"n":{"op":"last","path":"/x"}}}"#)
                .contains("duplicate key \"n\"")
        );
        assert!(
            err(r#"{"fields":{"n":{"op":"sum","path":"/a","path":"/b"}}}"#)
                .contains("duplicate key \"path\"")
        );
        assert!(err(r#"{"fields":{"n":{"op":"count"}},
                        "when":{"all":[{"path":"/a","equals":1,"equals":2}]}}"#)
        .contains("duplicate key \"equals\""));
    }

    #[test]
    fn the_canonical_form_parses_back_to_the_same_config() {
        for text in [
            r#"{"fields":{"n":{"op":"count"}}}"#,
            r#"{"key":["/t","/id"],"envelope":"raw","on_error":"stop",
                "when":{"not":{"path":"/x","in":[1,"a",null]}},
                "delete_when":{"any":[{"path":"/gone","exists":true}]},
                "fields":{"a":{"op":"append","path":"/v","cap":3,
                               "when":{"path":"$seq","exists":true}},
                          "s":{"op":"sum","path":"/n","as":"float"}}}"#,
        ] {
            let cfg = ViewConfig::from_json(text).unwrap();
            let canonical = cfg.canonical_json();
            let again = ViewConfig::from_json(&canonical)
                .unwrap_or_else(|e| panic!("canonical form {canonical} rejected: {e}"));
            assert_eq!(again, cfg);
            assert_eq!(again.canonical_json(), canonical);
        }
        let keyless = ViewConfig::from_json(r#"{"fields":{"n":{"op":"count"}}}"#).unwrap();
        assert!(!keyless.canonical_json().contains("\"key\""));
    }

    #[test]
    fn numbers_are_equal_by_value_and_ordered_exactly() {
        let eq = |a: &str, b: &str| {
            json_eq(
                &serde_json::from_str(a).unwrap(),
                &serde_json::from_str(b).unwrap(),
            )
        };
        assert!(eq("1", "1.0"));
        assert!(eq("1e2", "100"));
        assert!(eq("-0.0", "0"));
        assert!(eq("[1, {\"a\": 2.0}]", "[1.0, {\"a\": 2}]"));
        assert!(!eq("1", "1.5"));
        assert!(!eq("1", "\"1\""));
        assert!(!eq("{\"a\":1}", "{\"a\":1,\"b\":2}"));

        // 2^53 + 1 has no f64; it must not compare equal to 2^53 as a float.
        let big = Num::Int(9_007_199_254_740_993);
        assert_eq!(
            cmp_num(big, Num::Float(9_007_199_254_740_992.0)),
            Some(Ordering::Greater)
        );
        assert_eq!(
            cmp_num(Num::Int(-2), Num::Float(-1.5)),
            Some(Ordering::Less)
        );
        assert_eq!(
            cmp_num(Num::Float(-1.5), Num::Int(-1)),
            Some(Ordering::Less)
        );
        assert_eq!(
            cmp_num(Num::Int(i128::from(u64::MAX)), Num::Float(1e30)),
            Some(Ordering::Less)
        );
        assert_eq!(
            cmp_num(Num::Int(i128::from(i64::MIN)), Num::Float(-1e30)),
            Some(Ordering::Greater)
        );
        assert_eq!(cmp_num(Num::Int(3), Num::Float(f64::NAN)), None);
    }

    #[test]
    fn canonical_json_sorts_keys() {
        let v: Value = serde_json::from_str(r#"{"b":[{"z":1,"a":"x\"y"}],"a":null}"#).unwrap();
        assert_eq!(canonical_json(&v), r#"{"a":null,"b":[{"a":"x\"y","z":1}]}"#);
    }
}
