//! Shared JSON Schema (draft 2020-12) → intermediate representation used
//! by every language renderer. Parsing happens once here; `ts.rs` /
//! `python.rs` walk the [`Schema`] tree rather than re-parsing the raw
//! `serde_json::Value`, so the supported-construct surface is defined in a
//! single place.
//!
//! Scope is the common subset tool schemas actually use (objects with
//! primitive/array/enum/union properties, local `$ref`s). Constructs
//! outside that subset surface as a [`SchemaError`] naming the construct,
//! rather than silently producing wrong output.

use serde_json::Value;
use std::collections::BTreeSet;

/// Parsed JSON Schema node — the language-neutral shape both renderers
/// consume.
#[derive(Debug, Clone, PartialEq)]
pub enum Schema {
    /// A scalar JSON type.
    Primitive(Primitive),
    /// `type: array` with homogeneous `items`.
    Array(Box<Schema>),
    /// `type: array` with positional `prefixItems` (a tuple).
    Tuple(Vec<Schema>),
    /// `type: object` with `properties` / `required` / `additionalProperties`.
    Object(ObjectSchema),
    /// `enum: [...]` — a closed set of literal values.
    Enum(Vec<Value>),
    /// `const: x` — a single literal value.
    Const(Value),
    /// `oneOf` / `anyOf` — a union of alternatives.
    Union(Vec<Schema>),
    /// `allOf` — an intersection of components.
    Intersection(Vec<Schema>),
    /// Local `$ref` to `#/$defs/<name>` (or `#/definitions/<name>`),
    /// carried as the bare definition name.
    Ref(String),
    /// No type information (`{}` / true schema) — "anything".
    Unknown,
}

/// Scalar JSON types.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Primitive {
    String,
    Integer,
    Number,
    Boolean,
    Null,
}

/// An object schema's shape. Property order is preserved from the source
/// schema so generated fields are stable.
#[derive(Debug, Clone, PartialEq)]
pub struct ObjectSchema {
    /// `(name, schema)` in source order.
    pub properties: Vec<(String, Schema)>,
    /// Names listed in the schema's `required` array.
    pub required: BTreeSet<String>,
    /// How `additionalProperties` was specified.
    pub additional: Additional,
}

impl ObjectSchema {
    /// The object as the generators render it. `required` may name a key
    /// no `properties` entry declares: JSON Schema then requires the key
    /// with any value (the value a schema-valued `additionalProperties`
    /// allows), and inside an `allOf` another member may declare it. Such
    /// a name is appended here as a property of that type, so a generated
    /// type still requires the key instead of losing the constraint.
    ///
    /// An object that declares no properties and leaves
    /// `additionalProperties` absent is open. The strict reading of an
    /// absent `additionalProperties` ("no keys beyond the declared ones")
    /// would leave it no keys at all: a Python model ignoring extras then
    /// discards every key it is given (`{"oneOf":[{"required":["url"]},…]}`
    /// branches, a bare `type: object`), and a schema that declares nothing
    /// constrains nothing.
    pub fn for_codegen(&self) -> ObjectSchema {
        let mut out = self.clone();
        if self.properties.is_empty() && self.additional == Additional::Unspecified {
            out.additional = Additional::Allowed;
        }
        for name in &self.required {
            if !self.properties.iter().any(|(p, _)| p == name) {
                let ty = match &self.additional {
                    Additional::Typed(t) => (**t).clone(),
                    _ => Schema::Unknown,
                };
                out.properties.push((name.clone(), ty));
            }
        }
        out
    }
}

/// `additionalProperties` handling.
#[derive(Debug, Clone, PartialEq)]
pub enum Additional {
    /// `additionalProperties` absent. JSON Schema's default is "open", but
    /// for codegen we treat it as "don't add extras" so generated types
    /// stay strict — most tool schemas omit the keyword without intending
    /// an open object.
    Unspecified,
    /// `additionalProperties: false` — closed object.
    Denied,
    /// `additionalProperties: true` — explicitly open, untyped extras.
    Allowed,
    /// `additionalProperties: <schema>` — open object, typed extras.
    Typed(Box<Schema>),
}

/// A parse failure naming the unsupported / malformed construct. Carries
/// no tool id — the caller wraps it with the tool context.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SchemaError {
    /// The schema string did not parse as JSON.
    #[error("schema is not valid JSON: {0}")]
    NotJson(String),
    /// A construct outside the supported subset (named).
    #[error("unsupported JSON Schema construct: {0}")]
    Unsupported(String),
    /// An external `$ref` (anything not `#/$defs/...` or `#/definitions/...`).
    #[error("external $ref not supported (needs network fetch): {0}")]
    ExternalRef(String),
}

/// A fully-parsed tool schema: the root plus any `$defs` it references,
/// each parsed into a named [`Schema`]. `$defs` preserve source order.
#[derive(Debug, Clone, PartialEq)]
pub struct ParsedSchema {
    /// The root schema.
    pub root: Schema,
    /// `(name, schema)` for every `$defs` / `definitions` entry.
    pub defs: Vec<(String, Schema)>,
    /// `description` or `title` on the root, for a doc comment.
    pub doc: Option<String>,
}

/// How strictly a schema is parsed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mode {
    /// For code generation: every `$ref` must name a definition the schema
    /// carries, as a well-formed pointer to the definition itself, so no
    /// generated symbol is undefined.
    Generate,
    /// For `typegen diff`, which compares structure rather than emitting
    /// symbols: a reference that generation refuses (dangling, into a
    /// definition's subschema, malformed escape) is kept as an opaque name,
    /// and a node's own `type` that does not parse beside a composition is
    /// left out, as it was before siblings were combined. A snapshot that
    /// diffed structurally before still does.
    Compare,
}

/// Parse a JSON Schema string into a [`ParsedSchema`] for code generation.
/// Every `$ref` must resolve to a definition the schema carries.
pub fn parse(schema_json: &str) -> Result<ParsedSchema, SchemaError> {
    parse_with(schema_json, Mode::Generate)
}

/// Parse a JSON Schema string for structural comparison (`typegen diff`).
/// References are not resolved, so a schema generation refuses for a
/// dangling or nested `$ref` still parses (see [`Mode`]'s `Compare`).
pub fn parse_for_diff(schema_json: &str) -> Result<ParsedSchema, SchemaError> {
    parse_with(schema_json, Mode::Compare)
}

fn parse_with(schema_json: &str, mode: Mode) -> Result<ParsedSchema, SchemaError> {
    let value: Value =
        serde_json::from_str(schema_json).map_err(|e| SchemaError::NotJson(e.to_string()))?;
    let root = node(&value, mode)?;
    let doc = string_field(&value, "description").or_else(|| string_field(&value, "title"));
    let mut defs = Vec::new();
    for key in ["$defs", "definitions"] {
        if let Some(Value::Object(map)) = value.get(key) {
            for (name, def) in map {
                defs.push((name.clone(), node(def, mode)?));
            }
        }
    }
    let parsed = ParsedSchema { root, defs, doc };
    if mode == Mode::Generate {
        check_refs(&parsed)?;
    }
    Ok(parsed)
}

/// Every `$ref` must name a definition this schema carries. A dangling
/// reference would otherwise be rendered as an undefined symbol.
fn check_refs(parsed: &ParsedSchema) -> Result<(), SchemaError> {
    fn walk<'a>(schema: &'a Schema, out: &mut Vec<&'a str>) {
        match schema {
            Schema::Ref(name) => out.push(name),
            Schema::Array(inner) => walk(inner, out),
            Schema::Tuple(items) | Schema::Union(items) | Schema::Intersection(items) => {
                items.iter().for_each(|s| walk(s, out))
            }
            Schema::Object(obj) => {
                obj.properties.iter().for_each(|(_, s)| walk(s, out));
                if let Additional::Typed(t) = &obj.additional {
                    walk(t, out);
                }
            }
            Schema::Primitive(_) | Schema::Enum(_) | Schema::Const(_) | Schema::Unknown => {}
        }
    }
    let mut refs = Vec::new();
    walk(&parsed.root, &mut refs);
    parsed.defs.iter().for_each(|(_, s)| walk(s, &mut refs));
    match refs
        .into_iter()
        .find(|r| !parsed.defs.iter().any(|(name, _)| name == r))
    {
        Some(missing) => Err(SchemaError::Unsupported(format!(
            "$ref to undefined definition `{missing}`"
        ))),
        None => Ok(()),
    }
}

/// Parse a single schema node (recursively), as for code generation.
#[cfg(test)]
pub fn parse_node(value: &Value) -> Result<Schema, SchemaError> {
    node(value, Mode::Generate)
}

fn node(value: &Value, mode: Mode) -> Result<Schema, SchemaError> {
    // Booleans are valid schemas in 2020-12: `true` = anything, `false` =
    // nothing. Treat both as "unknown" (no useful type to emit).
    let obj = match value {
        Value::Bool(_) => return Ok(Schema::Unknown),
        Value::Object(map) => map,
        other => {
            return Err(SchemaError::Unsupported(format!(
                "schema node must be an object or boolean, got {other}"
            )))
        }
    };

    // Reject constructs we don't translate, with a clear name.
    for unsupported in [
        "not",
        "if",
        "then",
        "else",
        "dependentSchemas",
        "dependentRequired",
        "unevaluatedProperties",
    ] {
        if obj.contains_key(unsupported) {
            return Err(SchemaError::Unsupported(unsupported.to_string()));
        }
    }

    // Every applicable keyword constrains the value, so they are combined
    // rather than the first one found winning: a node with its own
    // `properties` / `required` beside an `allOf`, or a 2020-12 `$ref`
    // with siblings, is the intersection of all of them.
    let mut parts: Vec<Schema> = Vec::new();

    // The node's own type constraints. `const` / `enum` subsume a `type`
    // beside them (the value set is the narrower constraint).
    if let Some(c) = obj.get("const") {
        parts.push(Schema::Const(c.clone()));
    } else if let Some(Value::Array(values)) = obj.get("enum") {
        parts.push(Schema::Enum(values.clone()));
    } else {
        match parse_typed(obj, mode) {
            Ok(own) => parts.push(own),
            Err(_) if mode == Mode::Compare && has_composition(obj) => {}
            Err(e) => return Err(e),
        }
    }
    if let Some(Value::String(r)) = obj.get("$ref") {
        parts.push(parse_ref(r, mode)?);
    }
    for key in ["oneOf", "anyOf"] {
        if let Some(Value::Array(branches)) = obj.get(key) {
            let parsed = branches
                .iter()
                .map(|b| node(b, mode))
                .collect::<Result<_, _>>()?;
            parts.push(Schema::Union(parsed));
        }
    }
    if let Some(Value::Array(all)) = obj.get("allOf") {
        for part in all {
            parts.push(node(part, mode)?);
        }
    }
    // A bare `type: object` (no properties, `required` or
    // `additionalProperties`) beside a composition adds nothing: the
    // members carry the shape.
    if parts.len() > 1 && is_bare_object(&parts[0]) {
        parts.remove(0);
    }
    let base = combine(parts);

    // `nullable: true` (OpenAPI dialect) wraps the type in a null union.
    if matches!(obj.get("nullable"), Some(Value::Bool(true))) {
        return Ok(union_with_null(base));
    }
    Ok(base)
}

/// The intersection of a node's constraints. A part that admits anything
/// adds nothing and is dropped — `{}`, or a union with an unconstrained
/// branch. One remaining part is the node itself.
fn combine(parts: Vec<Schema>) -> Schema {
    if parts.len() == 1 {
        return parts.into_iter().next().unwrap_or(Schema::Unknown);
    }
    let mut kept: Vec<Schema> = parts.into_iter().filter(|p| !admits_anything(p)).collect();
    match kept.len() {
        0 => Schema::Unknown,
        1 => kept.remove(0),
        _ => Schema::Intersection(kept),
    }
}

fn has_composition(obj: &serde_json::Map<String, Value>) -> bool {
    ["$ref", "oneOf", "anyOf", "allOf"]
        .iter()
        .any(|k| obj.contains_key(*k))
}

fn admits_anything(schema: &Schema) -> bool {
    match schema {
        Schema::Unknown => true,
        Schema::Union(branches) => branches.iter().any(admits_anything),
        _ => false,
    }
}

fn is_bare_object(schema: &Schema) -> bool {
    matches!(schema, Schema::Object(o)
        if o.properties.is_empty() && o.required.is_empty()
            && o.additional == Additional::Unspecified)
}

/// Parse a node that carries an explicit (or array-of) `type`.
fn parse_typed(obj: &serde_json::Map<String, Value>, mode: Mode) -> Result<Schema, SchemaError> {
    match obj.get("type") {
        // `type: ["string", "null"]` → union of the listed primitives.
        Some(Value::Array(types)) => {
            let mut branches = Vec::with_capacity(types.len());
            for t in types {
                let name = t.as_str().ok_or_else(|| {
                    SchemaError::Unsupported("non-string entry in `type` array".into())
                })?;
                branches.push(Schema::Primitive(primitive(name)?));
            }
            Ok(Schema::Union(branches))
        }
        Some(Value::String(t)) => match t.as_str() {
            "object" => Ok(Schema::Object(parse_object(obj, mode)?)),
            "array" => parse_array(obj, mode),
            scalar => Ok(Schema::Primitive(primitive(scalar)?)),
        },
        // No `type`: infer object when an object keyword is present, else
        // unknown.
        None if ["properties", "required", "additionalProperties"]
            .iter()
            .any(|k| obj.contains_key(*k)) =>
        {
            Ok(Schema::Object(parse_object(obj, mode)?))
        }
        None => Ok(Schema::Unknown),
        Some(other) => Err(SchemaError::Unsupported(format!(
            "`type` must be a string or array of strings, got {other}"
        ))),
    }
}

fn parse_object(
    obj: &serde_json::Map<String, Value>,
    mode: Mode,
) -> Result<ObjectSchema, SchemaError> {
    let mut properties = Vec::new();
    if let Some(Value::Object(props)) = obj.get("properties") {
        for (name, prop) in props {
            properties.push((name.clone(), node(prop, mode)?));
        }
    }
    let required = match obj.get("required") {
        Some(Value::Array(names)) => names
            .iter()
            .filter_map(|v| v.as_str().map(str::to_string))
            .collect(),
        _ => BTreeSet::new(),
    };
    let additional = match obj.get("additionalProperties") {
        None => Additional::Unspecified,
        Some(Value::Bool(true)) => Additional::Allowed,
        Some(Value::Bool(false)) => Additional::Denied,
        Some(schema) => Additional::Typed(Box::new(node(schema, mode)?)),
    };
    Ok(ObjectSchema {
        properties,
        required,
        additional,
    })
}

fn parse_array(obj: &serde_json::Map<String, Value>, mode: Mode) -> Result<Schema, SchemaError> {
    // `prefixItems` (2020-12) → tuple.
    if let Some(Value::Array(prefix)) = obj.get("prefixItems") {
        let items = prefix
            .iter()
            .map(|i| node(i, mode))
            .collect::<Result<_, _>>()?;
        return Ok(Schema::Tuple(items));
    }
    match obj.get("items") {
        Some(items) => Ok(Schema::Array(Box::new(node(items, mode)?))),
        // Itemless array → array of unknown.
        None => Ok(Schema::Array(Box::new(Schema::Unknown))),
    }
}

/// Resolve a `$ref` to a local definition name, or error for external refs.
///
/// The fragment is a URI-encoded JSON Pointer (RFC 6901 §6): it is
/// percent-decoded, split on `/`, and each segment unescaped (`~1` → `/`,
/// `~0` → `~`). `#/$defs/a~1b` therefore names the definition `a/b`. A
/// pointer into a definition's subschema (more than one segment after
/// `$defs`) is not a definition and is refused.
///
/// For comparison ([`Mode`]'s `Compare`) a local pointer generation would
/// refuse is kept as the raw text after its `$defs` prefix, the name it
/// had before pointers were decoded, so two snapshots that both carry it
/// still compare structurally.
fn parse_ref(r: &str, mode: Mode) -> Result<Schema, SchemaError> {
    let Some(fragment) = r.strip_prefix('#') else {
        return Err(SchemaError::ExternalRef(r.to_string()));
    };
    let raw_local = || {
        ["#/$defs/", "#/definitions/"]
            .iter()
            .find_map(|p| r.strip_prefix(p))
    };
    let refuse = |e: SchemaError| match (mode, raw_local()) {
        (Mode::Compare, Some(raw)) => Ok(Schema::Ref(raw.to_string())),
        _ => Err(e),
    };
    let Some(pointer) = percent_decode(fragment) else {
        return refuse(SchemaError::Unsupported(format!("malformed $ref `{r}`")));
    };
    for prefix in ["/$defs/", "/definitions/"] {
        if let Some(segment) = pointer.strip_prefix(prefix) {
            if segment.contains('/') {
                return refuse(SchemaError::Unsupported(format!(
                    "$ref into a definition's subschema: `{r}`"
                )));
            }
            return match unescape_pointer_segment(segment) {
                Some(name) => Ok(Schema::Ref(name)),
                None => refuse(SchemaError::Unsupported(format!("malformed $ref `{r}`"))),
            };
        }
    }
    Err(SchemaError::ExternalRef(r.to_string()))
}

/// Percent-decode a URI fragment; `None` on a malformed escape or
/// non-UTF-8 result.
fn percent_decode(s: &str) -> Option<String> {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            let hex = s.get(i + 1..i + 3)?;
            out.push(u8::from_str_radix(hex, 16).ok()?);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).ok()
}

/// Unescape one JSON Pointer reference token: `~1` → `/`, `~0` → `~`. Any
/// other `~` sequence is malformed.
fn unescape_pointer_segment(segment: &str) -> Option<String> {
    let mut out = String::with_capacity(segment.len());
    let mut chars = segment.chars();
    while let Some(c) = chars.next() {
        if c == '~' {
            match chars.next()? {
                '0' => out.push('~'),
                '1' => out.push('/'),
                _ => return None,
            }
        } else {
            out.push(c);
        }
    }
    Some(out)
}

fn primitive(name: &str) -> Result<Primitive, SchemaError> {
    Ok(match name {
        "string" => Primitive::String,
        "integer" => Primitive::Integer,
        "number" => Primitive::Number,
        "boolean" => Primitive::Boolean,
        "null" => Primitive::Null,
        other => return Err(SchemaError::Unsupported(format!("type `{other}`"))),
    })
}

/// `T` → `T | null`, flattening if `T` is already a union.
fn union_with_null(schema: Schema) -> Schema {
    match schema {
        Schema::Union(mut branches) => {
            if !branches.contains(&Schema::Primitive(Primitive::Null)) {
                branches.push(Schema::Primitive(Primitive::Null));
            }
            Schema::Union(branches)
        }
        other => Schema::Union(vec![other, Schema::Primitive(Primitive::Null)]),
    }
}

fn string_field(value: &Value, key: &str) -> Option<String> {
    value.get(key).and_then(Value::as_str).map(str::to_string)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn p(json: &str) -> Schema {
        parse(json).expect("parse").root
    }

    #[test]
    fn primitives_and_arrays() {
        assert_eq!(
            p(r#"{"type":"string"}"#),
            Schema::Primitive(Primitive::String)
        );
        assert_eq!(
            p(r#"{"type":"array","items":{"type":"integer"}}"#),
            Schema::Array(Box::new(Schema::Primitive(Primitive::Integer)))
        );
    }

    #[test]
    fn object_required_and_additional() {
        let s = p(
            r#"{"type":"object","properties":{"a":{"type":"string"},"b":{"type":"integer"}},"required":["a"],"additionalProperties":false}"#,
        );
        let Schema::Object(o) = s else {
            panic!("expected object")
        };
        assert_eq!(o.properties.len(), 2);
        assert_eq!(o.properties[0].0, "a"); // order preserved
        assert!(o.required.contains("a") && !o.required.contains("b"));
        assert_eq!(o.additional, Additional::Denied);
    }

    #[test]
    fn enum_const_union_intersection() {
        assert!(matches!(p(r#"{"enum":["a","b"]}"#), Schema::Enum(v) if v.len() == 2));
        assert!(matches!(p(r#"{"const":"x"}"#), Schema::Const(_)));
        assert!(matches!(
            p(r#"{"oneOf":[{"type":"string"},{"type":"integer"}]}"#),
            Schema::Union(v) if v.len() == 2
        ));
        assert!(matches!(
            p(r#"{"allOf":[{"type":"object"},{"type":"object"}]}"#),
            Schema::Intersection(v) if v.len() == 2
        ));
    }

    #[test]
    fn composition_keeps_sibling_constraints() {
        // TG-14: the first composition keyword short-circuited, so the
        // node's own `required: ["a"]` (and a `$ref`'s siblings) vanished.
        let s = p(
            r##"{"type":"object","properties":{"a":{"type":"string"}},"required":["a"],"allOf":[{"$ref":"#/$defs/B"}],"$defs":{"B":{}}}"##,
        );
        let Schema::Intersection(parts) = s else {
            panic!("expected intersection, got {s:?}")
        };
        assert_eq!(parts.len(), 2);
        assert!(matches!(&parts[0], Schema::Object(o) if o.required.contains("a")));
        assert_eq!(parts[1], Schema::Ref("B".into()));
        // A `$ref` with sibling properties.
        let s = p(
            r##"{"$ref":"#/$defs/B","properties":{"c":{"type":"integer"}},"required":["c"],"$defs":{"B":{}}}"##,
        );
        assert!(
            matches!(&s, Schema::Intersection(v) if v.len() == 2),
            "{s:?}"
        );
        // `oneOf` and `allOf` together: both kept.
        let s =
            p(r#"{"oneOf":[{"type":"string"},{"type":"integer"}],"allOf":[{"type":"number"}]}"#);
        assert!(
            matches!(&s, Schema::Intersection(v) if v.len() == 2),
            "{s:?}"
        );
        // A bare `type: object` beside `allOf` adds nothing: unchanged shape.
        assert_eq!(
            p(
                r##"{"type":"object","allOf":[{"$ref":"#/$defs/A"},{"$ref":"#/$defs/B"}],"$defs":{"A":{},"B":{}}}"##
            ),
            Schema::Intersection(vec![Schema::Ref("A".into()), Schema::Ref("B".into())])
        );
        // `type` beside `enum` stays the enum; `nullable` applies to it.
        assert_eq!(
            p(r#"{"type":"string","enum":["a"],"nullable":true}"#),
            Schema::Union(vec![
                Schema::Enum(vec![Value::String("a".into())]),
                Schema::Primitive(Primitive::Null)
            ])
        );
    }

    #[test]
    fn nullable_and_type_array() {
        // OpenAPI nullable.
        assert_eq!(
            p(r#"{"type":"string","nullable":true}"#),
            Schema::Union(vec![
                Schema::Primitive(Primitive::String),
                Schema::Primitive(Primitive::Null)
            ])
        );
        // type array form.
        assert_eq!(
            p(r#"{"type":["string","null"]}"#),
            Schema::Union(vec![
                Schema::Primitive(Primitive::String),
                Schema::Primitive(Primitive::Null)
            ])
        );
    }

    #[test]
    fn local_ref_and_defs() {
        let parsed = parse(
            r##"{"type":"object","properties":{"child":{"$ref":"#/$defs/Child"}},"$defs":{"Child":{"type":"object","properties":{"x":{"type":"number"}}}}}"##,
        )
        .expect("parse");
        let Schema::Object(o) = &parsed.root else {
            panic!()
        };
        assert_eq!(o.properties[0].1, Schema::Ref("Child".into()));
        assert_eq!(parsed.defs.len(), 1);
        assert_eq!(parsed.defs[0].0, "Child");
    }

    #[test]
    fn local_ref_pointer_segments_are_decoded() {
        // TG-13: the raw suffix `a~1b` was kept as the name, so it never
        // matched the definition `a/b`.
        let parsed = parse(
            r##"{"type":"object","properties":{"x":{"$ref":"#/$defs/a~1b"},"y":{"$ref":"#/$defs/c~0d"},"z":{"$ref":"#/$defs/sp%20ace"}},"$defs":{"a/b":{"type":"string"},"c~d":{"type":"integer"},"sp ace":{"type":"boolean"}}}"##,
        )
        .expect("parse");
        let Schema::Object(o) = &parsed.root else {
            panic!()
        };
        assert_eq!(o.properties[0].1, Schema::Ref("a/b".into()));
        assert_eq!(o.properties[1].1, Schema::Ref("c~d".into()));
        assert_eq!(o.properties[2].1, Schema::Ref("sp ace".into()));
        // A dangling or malformed pointer is an error, not an undefined
        // symbol in generated code.
        assert!(matches!(
            parse(r##"{"$ref":"#/$defs/Missing"}"##),
            Err(SchemaError::Unsupported(_))
        ));
        assert!(matches!(
            parse(r##"{"$ref":"#/$defs/a~2b","$defs":{"a~2b":{}}}"##),
            Err(SchemaError::Unsupported(_))
        ));
        assert!(matches!(
            parse(r##"{"$ref":"#/$defs/A/properties/x","$defs":{"A":{}}}"##),
            Err(SchemaError::Unsupported(_))
        ));
    }

    #[test]
    fn unsupported_constructs_error() {
        assert!(matches!(
            parse(r#"{"not":{"type":"string"}}"#),
            Err(SchemaError::Unsupported(_))
        ));
        assert!(matches!(
            parse(r#"{"$ref":"https://example.com/schema.json"}"#),
            Err(SchemaError::ExternalRef(_))
        ));
        assert!(matches!(parse("not json"), Err(SchemaError::NotJson(_))));
    }

    #[test]
    fn empty_schema_is_unknown() {
        assert_eq!(p("{}"), Schema::Unknown);
        assert_eq!(p("true"), Schema::Unknown);
    }
}
