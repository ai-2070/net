//! Pre-flight argument validation against a tool's input schema
//! (`MCP_BRIDGE_PLAN.md` Phase 2, `serve/validation.rs`).
//!
//! The plan requires validating `arguments` against the descriptor's input
//! schema **before** routing, and returning "a crisp, field-naming validation
//! error the model can self-repair from." Validation-failure rate is a core
//! metric — a bad arg should never round-trip to the provider only to fail
//! there.
//!
//! This is a **pragmatic subset** of JSON Schema, not a full validator:
//! top-level object shape, `required` fields, and declared property `type`s
//! (including type unions and nested `object`/`array` element checks are kept
//! shallow). It is deliberately conservative in what it *rejects* — it only
//! flags violations it is certain about, so a schema feature it does not model
//! never produces a false rejection that blocks a valid call. Anything it
//! cannot check is left to the provider.

use serde_json::Value;

/// A validation failure, naming the offending field where one applies so the
/// model can correct that argument specifically.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValidationError {
    /// The field the error is about, if it is field-specific.
    pub field: Option<String>,
    /// A human-facing message the model can act on.
    pub message: String,
}

impl ValidationError {
    fn field(name: &str, message: impl Into<String>) -> Self {
        Self {
            field: Some(name.to_string()),
            message: message.into(),
        }
    }

    fn top(message: impl Into<String>) -> Self {
        Self {
            field: None,
            message: message.into(),
        }
    }
}

impl std::fmt::Display for ValidationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.field {
            Some(field) => write!(f, "invalid argument `{field}`: {}", self.message),
            None => write!(f, "invalid arguments: {}", self.message),
        }
    }
}

/// Validate `args` against `schema`. `Ok(())` means "nothing we can check
/// failed" — not "fully conforms". Only object schemas are enforced (MCP tool
/// inputs are objects); a schema with no object shape is accepted as-is.
pub fn validate_args(args: &Value, schema: &Value) -> Result<(), ValidationError> {
    let Some(schema_obj) = schema.as_object() else {
        // A non-object schema (or `true`) constrains nothing we model.
        return Ok(());
    };

    // Enforce the object contract when the schema declares an object type
    // (as a string OR a union array containing "object", e.g.
    // `{"type":["object","null"]}`), or carries `properties` / `required`.
    // Reading `type` only as a string would skip validation for a union and
    // let non-object args round-trip to the provider.
    let has_object_shape = type_includes_object(schema_obj.get("type"))
        || schema_obj.contains_key("properties")
        || schema_obj.contains_key("required");
    if !has_object_shape {
        // No object contract to enforce (e.g. an empty `{}` schema, which MCP
        // uses for a no-argument tool).
        return Ok(());
    }

    let args_obj = args
        .as_object()
        .ok_or_else(|| ValidationError::top("arguments must be a JSON object"))?;

    // Required fields must be present.
    if let Some(required) = schema_obj.get("required").and_then(|r| r.as_array()) {
        for r in required {
            if let Some(name) = r.as_str() {
                if !args_obj.contains_key(name) {
                    return Err(ValidationError::field(
                        name,
                        format!("missing required field `{name}`"),
                    ));
                }
            }
        }
    }

    // Declared property types must match for the fields that are present.
    if let Some(props) = schema_obj.get("properties").and_then(|p| p.as_object()) {
        for (name, pschema) in props {
            let Some(value) = args_obj.get(name) else {
                continue; // absent optional field — `required` handled above
            };
            let Some(type_decl) = pschema.get("type") else {
                continue; // untyped property — nothing to check
            };
            if !type_matches(type_decl, value) {
                let want = describe_type_decl(type_decl);
                return Err(ValidationError::field(
                    name,
                    format!(
                        "field `{name}` must be of type {want}, got {}",
                        json_type(value)
                    ),
                ));
            }
        }
    }

    Ok(())
}

/// Does a JSON Schema `type` declaration include the object type — `"object"`
/// as a string, or a union array containing `"object"`? Used at the top level
/// to decide whether to enforce the object contract, so a
/// `{"type":["object","null"]}` schema (without `properties`/`required`) is
/// still validated rather than skipped.
fn type_includes_object(type_decl: Option<&Value>) -> bool {
    match type_decl {
        Some(Value::String(s)) => s == "object",
        Some(Value::Array(alts)) => alts.iter().any(|a| a.as_str() == Some("object")),
        _ => false,
    }
}

/// Does `value` satisfy a JSON Schema `type` declaration? The declaration is
/// either a string (`"string"`) or an array of alternatives
/// (`["string","null"]`); an array passes if any alternative matches. An
/// unrecognised type string is treated as satisfiable (not modelled → not
/// rejected).
fn type_matches(type_decl: &Value, value: &Value) -> bool {
    match type_decl {
        Value::String(t) => json_type_is(t, value),
        Value::Array(alts) => {
            // An empty type union (`"type": []`) is a malformed / unmodelled
            // schema, not a contract that rejects everything — treat it like
            // the other unmodelled cases (satisfiable) rather than failing the
            // field for every value.
            if alts.is_empty() {
                return true;
            }
            alts.iter().any(|alt| match alt.as_str() {
                Some(t) => json_type_is(t, value),
                None => true,
            })
        }
        // A malformed `type` (object/number/…) is not something we model.
        _ => true,
    }
}

/// Does `value` match a single JSON Schema primitive type name?
fn json_type_is(type_name: &str, value: &Value) -> bool {
    match type_name {
        "string" => value.is_string(),
        "boolean" => value.is_boolean(),
        "object" => value.is_object(),
        "array" => value.is_array(),
        "null" => value.is_null(),
        // JSON Schema distinguishes `integer` from `number`: an integer must
        // have no fractional part. `number` accepts any JSON number.
        "number" => value.is_number(),
        "integer" => is_json_integer(value),
        // Unrecognised type keyword — do not reject on something we don't model.
        _ => true,
    }
}

/// Is `value` a JSON Schema `integer`: a number with no fractional part?
///
/// JSON Schema defines the type by value, not by spelling, so `1.0` and `1e3`
/// are integers just as `1` and `1000` are. serde_json stores those spellings
/// as an `f64`, so they are accepted when the float is finite and integral. A
/// value that serde_json kept as an `i64`/`u64` is checked first, so integers
/// past 2^53 are never routed through `f64` and rounded.
fn is_json_integer(value: &Value) -> bool {
    if value.is_i64() || value.is_u64() {
        return true;
    }
    value
        .as_f64()
        .is_some_and(|f| f.is_finite() && f.fract() == 0.0)
}

/// The JSON type name of a value, for error messages.
fn json_type(value: &Value) -> &'static str {
    match value {
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

/// Render a `type` declaration for an error message.
fn describe_type_decl(type_decl: &Value) -> String {
    match type_decl {
        Value::String(t) => format!("`{t}`"),
        Value::Array(alts) => {
            let names: Vec<String> = alts
                .iter()
                .filter_map(|a| a.as_str())
                .map(|s| format!("`{s}`"))
                .collect();
            names.join(" or ")
        }
        _ => "the declared type".to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn schema() -> Value {
        json!({
            "type": "object",
            "properties": {
                "message": { "type": "string" },
                "count": { "type": "integer" },
                "flag": { "type": "boolean" },
                "maybe": { "type": ["string", "null"] }
            },
            "required": ["message"]
        })
    }

    #[test]
    fn accepts_a_conforming_object() {
        let args = json!({ "message": "hi", "count": 3, "flag": true, "maybe": null });
        assert!(validate_args(&args, &schema()).is_ok());
    }

    #[test]
    fn rejects_missing_required_field_naming_it() {
        let err = validate_args(&json!({ "count": 1 }), &schema()).unwrap_err();
        assert_eq!(err.field.as_deref(), Some("message"));
        assert!(err.message.contains("message"));
    }

    #[test]
    fn rejects_wrong_type_naming_the_field() {
        let err = validate_args(&json!({ "message": 5 }), &schema()).unwrap_err();
        assert_eq!(err.field.as_deref(), Some("message"));
        assert!(err.to_string().contains("must be of type `string`"));
    }

    #[test]
    fn integer_rejects_fractional_but_accepts_whole() {
        assert!(validate_args(&json!({ "message": "x", "count": 2 }), &schema()).is_ok());
        let err = validate_args(&json!({ "message": "x", "count": 2.5 }), &schema()).unwrap_err();
        assert_eq!(err.field.as_deref(), Some("count"));
    }

    /// MCP-06: JSON Schema's `integer` is any number without a fractional
    /// part, whatever its spelling. `1.0` and `1e3` parse to an `f64` in
    /// serde_json; the gate rejected them as non-integers before the call
    /// reached the provider.
    #[test]
    fn integer_accepts_integral_float_spellings() {
        for raw in [
            r#"{"message":"x","count":1.0}"#,
            r#"{"message":"x","count":1e3}"#,
            r#"{"message":"x","count":-2.0E0}"#,
            r#"{"message":"x","count":1e20}"#,
        ] {
            let args: Value = serde_json::from_str(raw).unwrap();
            assert!(
                args["count"].is_f64(),
                "{raw}: the witness needs serde_json to store an f64"
            );
            assert!(
                validate_args(&args, &schema()).is_ok(),
                "{raw} is a JSON Schema integer and must pass"
            );
        }
        // Integer-range spellings still go through the integer path, and a
        // fractional float is still refused.
        let big: Value =
            serde_json::from_str(r#"{"message":"x","count":18446744073709551615}"#).unwrap();
        assert!(validate_args(&big, &schema()).is_ok());
        for raw in [
            r#"{"message":"x","count":1.5}"#,
            r#"{"message":"x","count":1e-3}"#,
        ] {
            let args: Value = serde_json::from_str(raw).unwrap();
            let err = validate_args(&args, &schema()).unwrap_err();
            assert_eq!(err.field.as_deref(), Some("count"), "{raw}");
        }
    }

    #[test]
    fn type_union_accepts_any_alternative() {
        assert!(validate_args(&json!({ "message": "x", "maybe": "s" }), &schema()).is_ok());
        assert!(validate_args(&json!({ "message": "x", "maybe": null }), &schema()).is_ok());
        let err = validate_args(&json!({ "message": "x", "maybe": 7 }), &schema()).unwrap_err();
        assert_eq!(err.field.as_deref(), Some("maybe"));
    }

    #[test]
    fn non_object_args_against_object_schema_is_rejected() {
        let err = validate_args(&json!([1, 2, 3]), &schema()).unwrap_err();
        assert_eq!(err.field, None);
        assert!(err.message.contains("must be a JSON object"));
    }

    #[test]
    fn empty_schema_accepts_anything() {
        // MCP uses `{}` for a no-argument tool — must not reject any args.
        assert!(validate_args(&json!({}), &json!({})).is_ok());
        assert!(validate_args(&json!({ "extra": 1 }), &json!({})).is_ok());
        assert!(validate_args(&json!("whatever"), &json!({})).is_ok());
    }

    #[test]
    fn unmodelled_schema_features_do_not_false_reject() {
        // `additionalProperties: false`, `minLength`, nested `$ref` etc. are
        // not modelled — a value that would violate them still passes here
        // (left to the provider), so we never block a valid call over a
        // feature we don't understand.
        let s = json!({
            "type": "object",
            "properties": { "a": { "type": "string", "minLength": 5 } },
            "additionalProperties": false
        });
        assert!(validate_args(&json!({ "a": "x", "b": "extra" }), &s).is_ok());
    }

    #[test]
    fn empty_type_union_does_not_false_reject() {
        // `"type": []` is a malformed union; it must not reject every value for
        // the field (that would make the tool unusable until the schema is
        // fixed upstream).
        let s = json!({
            "type": "object",
            "properties": { "x": { "type": [] } },
            "required": ["x"]
        });
        assert!(validate_args(&json!({ "x": 123 }), &s).is_ok());
        assert!(validate_args(&json!({ "x": "str" }), &s).is_ok());
    }

    #[test]
    fn top_level_object_type_union_is_enforced() {
        // `{"type":["object","null"]}` (no properties/required) declares an
        // object type via a union — the object contract must still be enforced
        // so a non-object argument can't bypass validation to the provider.
        let s = json!({ "type": ["object", "null"] });
        assert!(validate_args(&json!({ "any": 1 }), &s).is_ok());
        let err = validate_args(&json!([1, 2, 3]), &s).unwrap_err();
        assert!(err.message.contains("must be a JSON object"), "{err}");
    }
}
