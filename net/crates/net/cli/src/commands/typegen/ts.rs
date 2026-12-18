//! TypeScript renderer: `ToolDescriptor` → one `.ts` module per tool
//! (request / response interfaces, `$defs` interfaces, a `Meta` const, and
//! a structural call helper) plus an `index.ts` re-export and a
//! `meta.json`. A described nRPC service renders the same way, under
//! `services/`, with what its provider declared in the `Meta` const and a
//! helper that calls it by service name.
//!
//! Deviation from the plan's `.d.ts` + `.ts` split: a `foo.d.ts` is the
//! ambient declaration file for `foo.ts` (the *same* module), so a runtime
//! `const` can't live in the `.d.ts`. Emitting a single `foo.ts` carrying
//! the interfaces, the const, and the helper is the correct,
//! tsc-strict-clean shape and keeps imports unambiguous.

use net_sdk::tool::ToolDescriptor;

use super::schema::{self, Additional, ParsedSchema, Primitive, Schema};
use super::symbols::{DefSymbols, Namespace, Slot};
use super::{module_basename, pascal_case, GenMeta, GeneratedFile, ServiceRecord};
use crate::error::CliError;

/// Render every descriptor. Tools whose schema uses an unsupported
/// construct are skipped (id pushed to `skipped`, warning to stderr) so one
/// exotic schema doesn't fail the whole run.
pub(super) fn generate(
    descriptors: &[ToolDescriptor],
    services: &[ServiceRecord],
    meta: &GenMeta,
    skipped: &mut Vec<String>,
) -> Result<Vec<GeneratedFile>, CliError> {
    let mut files = Vec::new();
    let mut modules: Vec<String> = Vec::new();
    let mut service_modules: Vec<String> = Vec::new();
    let service_descriptors: Vec<ToolDescriptor> =
        services.iter().map(ServiceRecord::descriptor).collect();

    // `index.ts` re-exports every module with `export *`, so all modules
    // share one namespace. Every tool's fixed exports are bound first;
    // definitions are then allocated around them and each other. (Two
    // tools whose ids give the same prefix are refused before rendering.)
    let mut ns = Namespace::default();
    for d in descriptors.iter().chain(&service_descriptors) {
        let prefix = pascal_case(&d.tool_id);
        for fixed in [
            format!("{prefix}Request"),
            format!("{prefix}Response"),
            format!("{prefix}Meta"),
            format!("call{prefix}"),
        ] {
            ns.reserve(&fixed);
        }
    }

    for d in descriptors {
        match render_module(d, meta, &mut ns) {
            Ok(contents) => {
                let base = module_basename(&d.tool_id);
                files.push(GeneratedFile {
                    rel_path: format!("tools/{base}.ts"),
                    contents,
                });
                modules.push(base);
            }
            Err(reason) => {
                eprintln!("warning: tool `{}` skipped — {reason}", d.tool_id);
                skipped.push(d.tool_id.clone());
            }
        }
    }

    for (service, d) in services.iter().zip(&service_descriptors) {
        match render_unit(d, Some(service), meta, &mut ns) {
            Ok(contents) => {
                let base = module_basename(&d.tool_id);
                files.push(GeneratedFile {
                    rel_path: format!("services/{base}.ts"),
                    contents,
                });
                service_modules.push(base);
            }
            Err(reason) => {
                eprintln!("warning: service `{}` skipped — {reason}", d.tool_id);
                skipped.push(d.tool_id.clone());
            }
        }
    }

    files.push(GeneratedFile {
        rel_path: "index.ts".to_string(),
        contents: render_index(&modules, &service_modules),
    });
    files.push(GeneratedFile {
        rel_path: "meta.json".to_string(),
        contents: render_meta_json(meta, &modules, &service_modules),
    });
    Ok(files)
}

/// Render one tool's `.ts` module, or a human reason it was skipped.
fn render_module(d: &ToolDescriptor, meta: &GenMeta, ns: &mut Namespace) -> Result<String, String> {
    render_unit(d, None, meta, ns)
}

/// Render one module: a tool's, or with `service` a described service's
/// (`d` is then [`ServiceRecord::descriptor`]).
fn render_unit(
    d: &ToolDescriptor,
    service: Option<&ServiceRecord>,
    meta: &GenMeta,
    ns: &mut Namespace,
) -> Result<String, String> {
    let prefix = pascal_case(&d.tool_id);

    // A tool's input schema is guaranteed present (mod.rs filtered None
    // away). A service may describe only what it returns: its request is
    // then any value.
    let input = schema::parse(d.input_schema.as_deref().unwrap_or("{}"))
        .map_err(|e| format!("input schema: {e}"))?;
    let output = match &d.output_schema {
        Some(s) => Some(schema::parse(s).map_err(|e| format!("output schema: {e}"))?),
        None => None,
    };

    let defs = DefSymbols::new(&prefix, &input, output.as_ref(), ns);
    let ctx = Ctx {
        defs: &defs,
        slot: Slot::Input,
    };
    let out_ctx = Ctx {
        defs: &defs,
        slot: Slot::Output,
    };
    let mut out = String::new();

    out.push_str(&header(d, service, meta));
    out.push('\n');

    // $defs first (request/response may reference them).
    emit_defs(&mut out, &input, &ctx);
    if let Some(o) = &output {
        emit_defs(&mut out, o, &out_ctx);
    }

    // Request.
    let req_name = format!("{prefix}Request");
    if service.is_some() && d.input_schema.is_none() {
        out.push_str(&format!(
            "/** Request body for `{}`. The provider declared no request schema. */\nexport type {req_name} = unknown;\n",
            block_comment_safe(&d.tool_id)
        ));
    } else {
        out.push_str(&render_named(
            &req_name,
            &input.root,
            input.doc.as_deref().or(Some("Request body")),
            d,
            true,
            &ctx,
        ));
    }
    out.push('\n');

    // Response.
    let resp_name = format!("{prefix}Response");
    match &output {
        Some(o) => {
            out.push_str(&render_named(
                &resp_name,
                &o.root,
                o.doc.as_deref().or(Some("Response body")),
                d,
                false,
                &out_ctx,
            ));
        }
        None => {
            out.push_str(&format!(
                "/** Response body for `{}`. The descriptor carried no output schema. */\nexport type {resp_name} = unknown;\n",
                block_comment_safe(&d.tool_id)
            ));
        }
    }
    out.push('\n');

    match service {
        None => {
            out.push_str(&render_meta_const(&prefix, d));
            out.push('\n');
            out.push_str(&render_call_helper(&prefix));
        }
        Some(service) => {
            out.push_str(&render_service_meta_const(&prefix, service));
            out.push('\n');
            out.push_str(&render_service_call_helper(&prefix, service));
        }
    }

    Ok(out)
}

/// Per-tool render context: the symbol of every `$def` and the schema slot
/// being rendered, so a `$ref` resolves within its own input or output
/// schema.
struct Ctx<'a> {
    defs: &'a DefSymbols,
    slot: Slot,
}

/// Text for a one-line `//` comment. A line comment ends at a line
/// terminator, so text that carries one would continue as code on the next
/// line. Every control character and the two Unicode line terminators
/// JavaScript also honors (U+2028, U+2029) become a space.
///
/// What goes through here is what a peer announced: a tool id, a service
/// name, a version, a contract, a codec. None of it is trusted.
fn line_comment_safe(s: &str) -> String {
    s.chars()
        .map(|c| {
            if c.is_control() || matches!(c, '\u{2028}' | '\u{2029}') {
                ' '
            } else {
                c
            }
        })
        .collect()
}

/// A peer's name for a one-line `/** … */` comment: line terminators become
/// spaces, as in a line comment, and any `*/` is split so it cannot close
/// the comment early.
fn block_comment_safe(s: &str) -> String {
    line_comment_safe(s).replace("*/", "* /")
}

fn header(d: &ToolDescriptor, service: Option<&ServiceRecord>, meta: &GenMeta) -> String {
    let (source_label, captured_at) = (
        line_comment_safe(&meta.source_label),
        line_comment_safe(&meta.captured_at),
    );
    if let Some(service) = service {
        let contract = match &service.contract {
            Some(contract) => format!(", contract {}", line_comment_safe(contract)),
            None => String::new(),
        };
        return format!(
            "// Auto-generated by `net-mesh typegen`. Do not edit by hand.\n\
             // Source: nRPC service `{}`{contract}\n\
             // Generated from {} @ {}\n\
             //\n\
             // These types are what the provider declared. The mesh carries a\n\
             // description and does not check a call against it.\n",
            line_comment_safe(&service.service),
            source_label,
            captured_at,
        );
    }
    let version = if d.version.is_empty() {
        String::new()
    } else {
        format!(" v{}", line_comment_safe(&d.version))
    };
    format!(
        "// Auto-generated by `net-mesh typegen`. Do not edit by hand.\n\
         // Source: tool `{}`{}\n\
         // Generated from {} @ {}\n",
        line_comment_safe(&d.tool_id),
        version,
        source_label,
        captured_at,
    )
}

/// Emit every `$def` of `parsed` as a named interface/type under its
/// allocated symbol. An output definition shared with the input (declared
/// identically in both) is emitted once, with the input's.
fn emit_defs(out: &mut String, parsed: &ParsedSchema, ctx: &Ctx) {
    for (name, schema) in &parsed.defs {
        if ctx.slot == Slot::Output && ctx.defs.is_shared(name) {
            continue;
        }
        let ty_name = ctx.defs.get(ctx.slot, name);
        out.push_str(&render_type_decl(&ty_name, schema, None, ctx));
        out.push('\n');
    }
}

/// Render a top-level named declaration (request/response). For an object
/// it emits `export interface`; otherwise `export type`.
fn render_named(
    name: &str,
    schema: &Schema,
    doc: Option<&str>,
    d: &ToolDescriptor,
    is_request: bool,
    ctx: &Ctx,
) -> String {
    let kind = if is_request { "Request" } else { "Response" };
    let doc = doc
        .map(str::to_string)
        .unwrap_or_else(|| format!("{kind} body for `{}`.", d.tool_id));
    render_type_decl(name, schema, Some(&doc), ctx)
}

/// Render `export interface Name { ... }` for an object, or
/// `export type Name = <type>;` for anything else.
fn render_type_decl(name: &str, schema: &Schema, doc: Option<&str>, ctx: &Ctx) -> String {
    let doc_line = match doc {
        // Split any `*/` so a description can't close the doc comment early.
        Some(d) => format!("/** {} */\n", d.replace("*/", "* /")),
        None => String::new(),
    };
    // Empty objects (any `additionalProperties`) fall through to a type
    // alias so a closed empty object renders `Record<string, never>` — not
    // `interface X {}`, which TS reads as "any non-null value".
    let rendered = match schema {
        Schema::Object(obj) => Some(obj.for_codegen()),
        _ => None,
    };
    match rendered {
        Some(obj) if !obj.properties.is_empty() => {
            let obj = &obj;
            let mut s = format!("{doc_line}export interface {name} {{\n");
            for (field, prop) in &obj.properties {
                let optional = if obj.required.contains(field) {
                    ""
                } else {
                    "?"
                };
                s.push_str(&format!(
                    "  {}{}: {};\n",
                    ts_key(field),
                    optional,
                    render_type(prop, ctx)
                ));
            }
            match &obj.additional {
                Additional::Typed(t) => {
                    s.push_str(&format!(
                        "  [key: string]: {};\n",
                        typed_index_value(obj, t, ctx)
                    ));
                }
                Additional::Allowed if !obj.properties.is_empty() => {
                    s.push_str("  [key: string]: unknown;\n");
                }
                _ => {}
            }
            s.push_str("}\n");
            s
        }
        _ => format!(
            "{doc_line}export type {name} = {};\n",
            render_type(schema, ctx)
        ),
    }
}

/// Render an inline TypeScript type for `schema`.
fn render_type(schema: &Schema, ctx: &Ctx) -> String {
    match schema {
        Schema::Primitive(p) => match p {
            Primitive::String => "string".into(),
            Primitive::Integer | Primitive::Number => "number".into(),
            Primitive::Boolean => "boolean".into(),
            Primitive::Null => "null".into(),
        },
        Schema::Array(inner) => {
            let t = render_type(inner, ctx);
            // Parenthesize compound element types so `(A | B)[]` parses as
            // an array of the union, not `A | B[]`.
            if is_compound(inner) {
                format!("({t})[]")
            } else {
                format!("{t}[]")
            }
        }
        Schema::Tuple(items) => {
            let parts: Vec<String> = items.iter().map(|s| render_type(s, ctx)).collect();
            format!("[{}]", parts.join(", "))
        }
        Schema::Object(obj) => render_inline_object(obj, ctx),
        Schema::Enum(values) => {
            if values.is_empty() {
                "never".into()
            } else {
                values.iter().map(literal).collect::<Vec<_>>().join(" | ")
            }
        }
        Schema::Const(v) => literal(v),
        Schema::Union(branches) => union(branches, ctx, " | "),
        Schema::Intersection(parts) => union(parts, ctx, " & "),
        Schema::Ref(name) => ctx.defs.get(ctx.slot, name),
        Schema::Unknown => "unknown".into(),
    }
}

fn render_inline_object(obj: &schema::ObjectSchema, ctx: &Ctx) -> String {
    let obj = &obj.for_codegen();
    if obj.properties.is_empty() {
        return match &obj.additional {
            Additional::Typed(t) => format!("Record<string, {}>", render_type(t, ctx)),
            Additional::Denied => "Record<string, never>".into(),
            Additional::Allowed | Additional::Unspecified => "Record<string, unknown>".into(),
        };
    }
    let mut fields: Vec<String> = obj
        .properties
        .iter()
        .map(|(field, prop)| {
            let optional = if obj.required.contains(field) {
                ""
            } else {
                "?"
            };
            format!("{}{}: {}", ts_key(field), optional, render_type(prop, ctx))
        })
        .collect();
    match &obj.additional {
        Additional::Typed(t) => {
            fields.push(format!("[key: string]: {}", typed_index_value(obj, t, ctx)))
        }
        Additional::Allowed => fields.push("[key: string]: unknown".into()),
        Additional::Denied | Additional::Unspecified => {}
    }
    format!("{{ {} }}", fields.join("; "))
}

/// Index-signature value type for an object that mixes named properties with a
/// typed `additionalProperties`. tsc-strict requires every named property type
/// to be assignable to the index type, so widen it to the union of the extra
/// type and each property's type (optional props contribute `undefined`).
fn typed_index_value(obj: &schema::ObjectSchema, extra: &Schema, ctx: &Ctx) -> String {
    let mut parts = vec![render_type(extra, ctx)];
    let mut push = |t: String| {
        if !parts.contains(&t) {
            parts.push(t);
        }
    };
    for (field, prop) in &obj.properties {
        push(render_type(prop, ctx));
        if !obj.required.contains(field) {
            push("undefined".into());
        }
    }
    parts.join(" | ")
}

fn union(branches: &[Schema], ctx: &Ctx, sep: &str) -> String {
    if branches.is_empty() {
        return "unknown".into();
    }
    branches
        .iter()
        .map(|s| {
            let t = render_type(s, ctx);
            // Parenthesize compound operands so precedence follows the
            // schema (`A & (B | C)`, not `A & B | C`), and nested object
            // literals for readability.
            if is_compound(s) || matches!(s, Schema::Object(o) if !o.properties.is_empty()) {
                format!("({t})")
            } else {
                t
            }
        })
        .collect::<Vec<_>>()
        .join(sep)
}

/// Whether `schema` renders as a top-level `|` / `&` type expression,
/// which needs parentheses as an array element or a composition operand.
/// A multi-member enum renders as a union of literals.
fn is_compound(schema: &Schema) -> bool {
    match schema {
        Schema::Union(parts) | Schema::Intersection(parts) => parts.len() > 1,
        Schema::Enum(values) => values.len() > 1,
        _ => false,
    }
}

/// A JSON literal as a TS literal type.
fn literal(v: &serde_json::Value) -> String {
    match v {
        serde_json::Value::String(s) => {
            serde_json::to_string(s).unwrap_or_else(|_| "string".into())
        }
        serde_json::Value::Null => "null".into(),
        other => other.to_string(),
    }
}

/// A property name as a TS object key — bare when it's a valid identifier,
/// quoted otherwise.
fn ts_key(name: &str) -> String {
    let mut chars = name.chars();
    let valid = matches!(chars.next(), Some(c) if c.is_ascii_alphabetic() || c == '_' || c == '$')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '$')
        && !name.is_empty();
    if valid {
        name.to_string()
    } else {
        serde_json::to_string(name).unwrap_or_else(|_| format!("\"{name}\""))
    }
}

/// A JSON encoding as TypeScript source. JSON leaves U+2028 and U+2029
/// unescaped inside a string, and JavaScript counts both as line
/// terminators; they are escaped so a string literal written here is one
/// line whatever a peer put in it.
fn ts_literal<T: serde::Serialize + ?Sized>(value: &T, fallback: &str) -> String {
    serde_json::to_string(value)
        .unwrap_or_else(|_| fallback.into())
        .replace('\u{2028}', "\\u2028")
        .replace('\u{2029}', "\\u2029")
}

fn render_meta_const(prefix: &str, d: &ToolDescriptor) -> String {
    let description = match &d.description {
        Some(s) => ts_literal(s, "\"\""),
        None => "null".into(),
    };
    let tags = ts_literal(&d.tags, "[]");
    format!(
        "/** Descriptor metadata captured at generation time. */\n\
         export const {prefix}Meta = {{\n\
         \x20 toolId: {tool_id},\n\
         \x20 version: {version},\n\
         \x20 description: {description},\n\
         \x20 streaming: {streaming},\n\
         \x20 stateless: {stateless},\n\
         \x20 estimatedTimeMs: {estimated},\n\
         \x20 tags: {tags},\n\
         }} as const;\n",
        tool_id = ts_literal(&d.tool_id, "\"\""),
        version = ts_literal(&d.version, "\"\""),
        streaming = d.streaming,
        stateless = d.stateless,
        estimated = d.estimated_time_ms,
    )
}

fn render_call_helper(prefix: &str) -> String {
    format!(
        "// Runtime call helper. The mesh client is kept structural so the\n\
         // generated code doesn't pin to a specific SDK version.\n\
         export async function call{prefix}(\n\
         \x20 mesh: {{ call: (tool: string, input: unknown) => Promise<unknown> }},\n\
         \x20 input: {prefix}Request,\n\
         ): Promise<{prefix}Response> {{\n\
         \x20 return (await mesh.call({prefix}Meta.toolId, input)) as {prefix}Response;\n\
         }}\n"
    )
}

/// A string literal, or `null`.
fn json_or_null(value: &Option<String>) -> String {
    match value {
        Some(s) => ts_literal(s, "\"\""),
        None => "null".into(),
    }
}

fn render_service_meta_const(prefix: &str, service: &ServiceRecord) -> String {
    format!(
        "/** What the provider declared, captured at generation time. */\n\
         export const {prefix}Meta = {{\n\
         \x20 service: {name},\n\
         \x20 contract: {contract},\n\
         \x20 codec: {codec},\n\
         \x20 schemaFingerprint: {fingerprint},\n\
         }} as const;\n",
        name = ts_literal(&service.service, "\"\""),
        contract = json_or_null(&service.contract),
        codec = json_or_null(&service.codec),
        fingerprint = json_or_null(&service.fingerprint),
    )
}

fn render_service_call_helper(prefix: &str, service: &ServiceRecord) -> String {
    if !service.speaks_json() {
        return format!(
            "// No call helper: this service's bodies travel in the `{}` codec, and the\n\
             // schemas above describe their JSON form. Encode and decode with that codec.\n",
            line_comment_safe(service.codec.as_deref().unwrap_or_default())
        );
    }
    format!(
        "// Runtime call helper. The client is kept structural so the generated\n\
         // code doesn't pin to a specific SDK version: any object with\n\
         // `callService` fits, such as a `TypedMeshRpc`. For a streaming service,\n\
         // `{prefix}Response` is the type of one item.\n\
         export async function call{prefix}(\n\
         \x20 rpc: {{ callService: (service: string, request: unknown) => Promise<unknown> }},\n\
         \x20 request: {prefix}Request,\n\
         ): Promise<{prefix}Response> {{\n\
         \x20 return (await rpc.callService({prefix}Meta.service, request)) as {prefix}Response;\n\
         }}\n"
    )
}

fn render_index(modules: &[String], service_modules: &[String]) -> String {
    let mut s = String::from("// Auto-generated by `net-mesh typegen`. Do not edit by hand.\n");
    for m in modules {
        s.push_str(&format!("export * from \"./tools/{m}\";\n"));
    }
    for m in service_modules {
        s.push_str(&format!("export * from \"./services/{m}\";\n"));
    }
    s
}

fn render_meta_json(meta: &GenMeta, modules: &[String], service_modules: &[String]) -> String {
    let mut value = serde_json::json!({
        "format_version": meta.format_version,
        "source": meta.source_label,
        "captured_at": meta.captured_at,
        "language": "ts",
        "modules": modules,
    });
    // Absent when no service was generated, so the file is what it was
    // before services existed.
    if !service_modules.is_empty() {
        value["services"] = serde_json::json!(service_modules);
    }
    serde_json::to_string_pretty(&value).unwrap_or_else(|_| "{}".into())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Render one node. Parsed with `parse_node`, so a fragment may name
    /// `$defs` it does not carry.
    fn ty(json: &str) -> String {
        let value: serde_json::Value = serde_json::from_str(json).expect("json");
        let root = schema::parse_node(&value).expect("parse");
        let defs = DefSymbols::empty("X");
        render_type(
            &root,
            &Ctx {
                defs: &defs,
                slot: Slot::Input,
            },
        )
    }

    fn descriptor(input: &str, output: Option<&str>) -> ToolDescriptor {
        ToolDescriptor {
            tool_id: "acme/web_search".into(),
            name: "Web Search".into(),
            version: "1.2.0".into(),
            description: Some("Search the web for query terms".into()),
            input_schema: Some(input.into()),
            output_schema: output.map(str::to_string),
            requires: vec![],
            estimated_time_ms: 800,
            stateless: true,
            streaming: false,
            tags: vec!["search".into(), "io".into()],
            pricing_terms: None,
            node_count: 0,
        }
    }

    fn meta() -> GenMeta {
        GenMeta {
            source_label: "snapshot tools.snapshot".into(),
            captured_at: "2026-06-04T10:00:00Z".into(),
            format_version: 1,
        }
    }

    #[test]
    fn required_names_without_a_declaration_are_required_fields() {
        // TG-14 review: `required` naming a property another `allOf` member
        // declares rendered `Record<string, unknown>`, which requires
        // nothing.
        assert_eq!(
            ty(r##"{"allOf":[{"$ref":"#/$defs/B"}],"required":["b"]}"##),
            "{ b: unknown; [key: string]: unknown } & XB"
        );
        assert_eq!(
            ty(r#"{"type":"object","required":["k"],"additionalProperties":{"type":"string"}}"#),
            "{ k: string; [key: string]: string }"
        );
    }

    #[test]
    fn objects_declaring_no_properties_are_open() {
        // TG-14 review: a branch with only `required` became an object;
        // one that declares no properties must not read as "no keys".
        assert_eq!(
            ty(r#"{"oneOf":[{"required":["url"]},{"required":["path"]}]}"#),
            "{ url: unknown; [key: string]: unknown } | { path: unknown; [key: string]: unknown }"
        );
        assert_eq!(ty(r#"{"type":"object"}"#), "Record<string, unknown>");
        assert_eq!(
            ty(r#"{"type":"object","additionalProperties":false}"#),
            "Record<string, never>"
        );
    }

    #[test]
    fn type_translation_rules() {
        assert_eq!(ty(r#"{"type":"string"}"#), "string");
        assert_eq!(ty(r#"{"type":"integer"}"#), "number");
        assert_eq!(ty(r#"{"type":"boolean"}"#), "boolean");
        assert_eq!(
            ty(r#"{"type":"array","items":{"type":"string"}}"#),
            "string[]"
        );
        assert_eq!(ty(r#"{"enum":["a","b","c"]}"#), r#""a" | "b" | "c""#);
        assert_eq!(
            ty(r#"{"oneOf":[{"type":"string"},{"type":"integer"}]}"#),
            "string | number"
        );
        assert_eq!(
            ty(r##"{"allOf":[{"$ref":"#/$defs/A"},{"$ref":"#/$defs/B"}]}"##),
            "XA & XB"
        );
        assert_eq!(ty(r#"{"type":"string","nullable":true}"#), "string | null");
        assert_eq!(ty("{}"), "unknown");
        // Array of a union is parenthesized.
        assert_eq!(
            ty(r#"{"type":"array","items":{"oneOf":[{"type":"string"},{"type":"integer"}]}}"#),
            "(string | number)[]"
        );
    }

    #[test]
    fn compound_operands_keep_their_precedence() {
        // TG-01: an enum element type rendered `"a" | "b"[]` (a scalar or an
        // array of "b"), and a union inside allOf lost its grouping.
        assert_eq!(
            ty(r#"{"type":"array","items":{"enum":["a","b"]}}"#),
            r#"("a" | "b")[]"#
        );
        assert_eq!(
            ty(
                r##"{"allOf":[{"$ref":"#/$defs/Base"},{"oneOf":[{"$ref":"#/$defs/A"},{"$ref":"#/$defs/B"}]}]}"##
            ),
            "XBase & (XA | XB)"
        );
        // A single-member enum needs no parentheses.
        assert_eq!(ty(r#"{"type":"array","items":{"enum":["a"]}}"#), r#""a"[]"#);
    }

    #[test]
    fn additional_properties_index_signature() {
        // Typed extras → typed index signature on the inline object.
        assert_eq!(
            ty(r#"{"type":"object","additionalProperties":{"type":"number"}}"#),
            "Record<string, number>"
        );
        // Open object with no props → Record<string, unknown>.
        assert_eq!(ty(r#"{"type":"object"}"#), "Record<string, unknown>");
    }

    #[test]
    fn typed_index_signature_widens_to_cover_named_props() {
        // Named string prop + typed (number) extras: the index type must
        // include the property type or tsc-strict rejects the object.
        // `name` is optional → its `undefined` is folded in too.
        assert_eq!(
            ty(
                r#"{"type":"object","properties":{"name":{"type":"string"}},"required":[],"additionalProperties":{"type":"number"}}"#
            ),
            "{ name?: string; [key: string]: number | string | undefined }"
        );
    }

    #[test]
    fn empty_closed_object_renders_record_never_not_empty_interface() {
        let root = schema::parse(r#"{"type":"object","additionalProperties":false}"#)
            .expect("parse")
            .root;
        let defs = DefSymbols::empty("X");
        let ctx = Ctx {
            defs: &defs,
            slot: Slot::Input,
        };
        let decl = render_type_decl("Foo", &root, None, &ctx);
        assert_eq!(decl, "export type Foo = Record<string, never>;\n");
    }

    #[test]
    fn ts_key_quotes_invalid_identifiers() {
        assert_eq!(ts_key("query"), "query");
        assert_eq!(ts_key("max_results"), "max_results");
        assert_eq!(ts_key("weird-name"), "\"weird-name\"");
        assert_eq!(ts_key("3d"), "\"3d\"");
    }

    /// The renderer is the second guard: even a record that skipped the
    /// checks in `service.rs` cannot put a peer's text on a line of its
    /// own. A name, a codec or a version with a line break (or one of the
    /// Unicode line terminators JavaScript honors) stays inside the
    /// comment or the string literal it was written into, and a `*/` in a
    /// name cannot close a doc comment.
    ///
    /// Inverse: write `service.codec` raw into the "No call helper"
    /// comment — a line of the module starts with `globalThis`.
    #[test]
    fn a_peers_text_never_starts_a_line_of_generated_source() {
        use super::super::service::tests::record;

        let payloads = [
            "x\nglobalThis.PWNED = 1;//",
            "x\r\nglobalThis.PWNED = 1;//",
            "x\u{2028}globalThis.PWNED = 1;//",
            "x\u{2029}globalThis.PWNED = 1;//",
            "x*/ globalThis.PWNED = 1; /*",
        ];
        for payload in payloads {
            let mut by_codec = record("svc");
            by_codec.codec = Some(payload.into());
            let mut by_contract = record("svc");
            by_contract.contract = Some(payload.into());
            let mut by_name = record(payload);
            // No request schema, so the name is written into a doc comment.
            by_name.input_schema = None;
            let mut by_tool = descriptor(r#"{"type":"object"}"#, None);
            by_tool.tool_id = payload.into();
            by_tool.version = payload.into();

            let mut skipped = Vec::new();
            let mut outputs = Vec::new();
            for service in [by_codec, by_contract, by_name] {
                outputs.extend(
                    generate(&[], std::slice::from_ref(&service), &meta(), &mut skipped)
                        .expect("generate"),
                );
            }
            outputs.extend(generate(&[by_tool], &[], &meta(), &mut skipped).expect("generate"));

            for file in outputs.iter().filter(|f| f.rel_path.ends_with(".ts")) {
                // Split as a JavaScript parser does.
                for line in file.contents.split(['\n', '\r', '\u{2028}', '\u{2029}']) {
                    assert!(
                        !line.trim_start().starts_with("globalThis"),
                        "{payload:?} reached a line of its own in {}:\n{}",
                        file.rel_path,
                        file.contents
                    );
                }
                // A one-line doc comment is closed once, at its end: a
                // `*/` in a peer's name was split before it got here.
                for line in file.contents.lines() {
                    let line = line.trim();
                    if line.starts_with("/**") {
                        assert!(
                            line.ends_with("*/") && line.matches("*/").count() == 1,
                            "{payload:?} closed a doc comment early in {}:\n{line}",
                            file.rel_path
                        );
                    }
                }
            }
        }
    }

    /// A described service renders under `services/` with what its
    /// provider declared and a helper that calls it by service name. A
    /// service that describes only its reply takes any request, and one in
    /// another codec gets no JSON helper. With no service, the index and
    /// metadata files are what they were before services existed.
    #[test]
    fn a_described_service_renders_its_own_module() {
        use super::super::service::tests::record;

        let service = record("acme/summarize");
        let mut skipped = Vec::new();
        let files =
            generate(&[], std::slice::from_ref(&service), &meta(), &mut skipped).expect("generate");
        assert!(skipped.is_empty());
        let module = &files
            .iter()
            .find(|f| f.rel_path == "services/acme_summarize.ts")
            .expect("the service module")
            .contents;

        assert!(module.contains("// Source: nRPC service `acme/summarize`, contract 2\n"));
        assert!(
            module.contains("does not check a call against it"),
            "{module}"
        );
        // Only the reply is described: the request is any value.
        assert!(
            module.contains("export type AcmeSummarizeRequest = unknown;"),
            "{module}"
        );
        assert!(
            module.contains("export interface AcmeSummarizeResponse {"),
            "{module}"
        );
        assert!(module.contains("summary?: string;"), "{module}");
        assert!(
            module.contains("  service: \"acme/summarize\","),
            "{module}"
        );
        assert!(module.contains("  contract: \"2\","), "{module}");
        assert!(module.contains("  codec: \"json\","), "{module}");
        assert!(
            module.contains(&format!(
                "  schemaFingerprint: \"{}\",",
                service.fingerprint.as_deref().unwrap()
            )),
            "{module}"
        );
        assert!(
            module.contains(
                "rpc: { callService: (service: string, request: unknown) => Promise<unknown> },"
            ),
            "{module}"
        );
        assert!(
            module.contains("await rpc.callService(AcmeSummarizeMeta.service, request)"),
            "{module}"
        );

        let index = &files
            .iter()
            .find(|f| f.rel_path == "index.ts")
            .unwrap()
            .contents;
        assert!(index.contains("export * from \"./services/acme_summarize\";"));
        let meta_json = &files
            .iter()
            .find(|f| f.rel_path == "meta.json")
            .unwrap()
            .contents;
        assert!(meta_json.contains("\"services\""), "{meta_json}");

        // Another codec: the types, no JSON helper.
        let mut binary = service.clone();
        binary.codec = Some("postcard".into());
        binary.contract = None;
        let files = generate(&[], &[binary], &meta(), &mut skipped).expect("generate");
        let module = &files[0].contents;
        assert!(module.contains("// Source: nRPC service `acme/summarize`\n"));
        assert!(module.contains("  contract: null,"), "{module}");
        assert!(module.contains("// No call helper"), "{module}");
        assert!(!module.contains("export async function"), "{module}");

        // No service: nothing about services is written.
        let files = generate(&[], &[], &meta(), &mut skipped).expect("generate");
        let meta_json = &files
            .iter()
            .find(|f| f.rel_path == "meta.json")
            .unwrap()
            .contents;
        assert!(!meta_json.contains("services"), "{meta_json}");
    }

    #[test]
    fn module_emits_request_response_meta_and_helper() {
        let d = descriptor(
            r#"{"type":"object","properties":{"query":{"type":"string"},"max_results":{"type":"integer"}},"required":["query"]}"#,
            Some(
                r##"{"type":"object","properties":{"results":{"type":"array","items":{"$ref":"#/$defs/Result"}}},"$defs":{"Result":{"type":"object","properties":{"url":{"type":"string"},"title":{"type":"string"}},"required":["url","title"]}}}"##,
            ),
        );
        let m = render_module(&d, &meta(), &mut Namespace::default()).expect("render module");

        // Request: required vs optional fields.
        assert!(m.contains("export interface AcmeWebSearchRequest {"), "{m}");
        assert!(m.contains("query: string;"), "{m}");
        assert!(m.contains("max_results?: number;"), "{m}");

        // $def emitted as a tool-prefixed interface, referenced by name.
        assert!(m.contains("export interface AcmeWebSearchResult {"), "{m}");
        assert!(m.contains("results?: AcmeWebSearchResult[];"), "{m}");

        // Meta const + structural call helper.
        assert!(m.contains("export const AcmeWebSearchMeta = {"), "{m}");
        assert!(m.contains(r#"toolId: "acme/web_search","#), "{m}");
        assert!(m.contains("streaming: false,"), "{m}");
        assert!(
            m.contains("export async function callAcmeWebSearch("),
            "{m}"
        );
        assert!(
            m.contains("// Auto-generated by `net-mesh typegen`."),
            "{m}"
        );
    }

    #[test]
    fn missing_output_schema_yields_unknown_response() {
        let d = descriptor(
            r#"{"type":"object","properties":{"q":{"type":"string"}}}"#,
            None,
        );
        let m = render_module(&d, &meta(), &mut Namespace::default()).expect("render");
        assert!(
            m.contains("export type AcmeWebSearchResponse = unknown;"),
            "{m}"
        );
    }

    #[test]
    fn unsupported_schema_is_skipped_not_fatal() {
        let bad = descriptor(r#"{"not":{"type":"string"}}"#, None);
        let mut skipped = Vec::new();
        let files = generate(&[bad], &[], &meta(), &mut skipped).expect("generate");
        assert_eq!(skipped, vec!["acme/web_search".to_string()]);
        // index.ts + meta.json still emitted; no tool module.
        assert!(files.iter().any(|f| f.rel_path == "index.ts"));
        assert!(!files.iter().any(|f| f.rel_path.starts_with("tools/")));
    }
}
