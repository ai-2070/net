//! Python renderer: `ToolDescriptor` → a per-tool package with Pydantic v2
//! models (`models.py`), type stubs (`models.pyi`), a typed call helper
//! (`call.py`), and a package `__init__.py`, plus a top-level `__init__.py`
//! re-export and `_meta.json`. A described nRPC service renders the same
//! package, with what its provider declared as constants in `call.py` and
//! helpers that call it by service name.
//!
//! Schemas are first lowered into a flat ordered list of [`Decl`]s (classes
//! and aliases, dependency-ordered children-first). `models.py` and
//! `models.pyi` both render from that single list, so the runtime models and
//! the stubs can't drift.

use net_sdk::tool::ToolDescriptor;

use super::schema::{self, Additional, ParsedSchema, Primitive, Schema};
use super::symbols::{DefSymbols, Namespace, Slot};
use super::{module_basename, pascal_case, GenMeta, GeneratedFile, ServiceRecord};
use crate::error::CliError;

/// Render every descriptor into Python package files.
pub(super) fn generate(
    descriptors: &[ToolDescriptor],
    services: &[ServiceRecord],
    meta: &GenMeta,
    skipped: &mut Vec<String>,
) -> Result<Vec<GeneratedFile>, CliError> {
    let mut files = Vec::new();
    let mut modules: Vec<String> = Vec::new();
    let mut service_modules: Vec<String> = Vec::new();

    let mut push = |base: &str, unit: ToolFiles| {
        files.push(file(&format!("{base}/models.py"), unit.models_py));
        files.push(file(&format!("{base}/models.pyi"), unit.models_pyi));
        files.push(file(&format!("{base}/call.py"), unit.call_py));
        files.push(file(&format!("{base}/__init__.py"), unit.init_py));
    };

    for d in descriptors {
        match render_tool(d, meta) {
            Ok(tool) => {
                let base = py_module_name(&d.tool_id);
                push(&base, tool);
                modules.push(base);
            }
            Err(reason) => {
                eprintln!("warning: tool `{}` skipped — {reason}", d.tool_id);
                skipped.push(d.tool_id.clone());
            }
        }
    }

    // A service is a package beside the tools': one name is never both
    // (mod.rs refuses that selection).
    for service in services {
        let d = service.descriptor();
        match render_unit(&d, Some(service), meta) {
            Ok(unit) => {
                let base = py_module_name(&d.tool_id);
                push(&base, unit);
                service_modules.push(base);
            }
            Err(reason) => {
                eprintln!("warning: service `{}` skipped — {reason}", d.tool_id);
                skipped.push(d.tool_id.clone());
            }
        }
    }

    let mut packages = modules.clone();
    packages.extend(service_modules.iter().cloned());
    files.push(file("__init__.py", render_root_init(&packages)));
    files.push(file(
        "_meta.json",
        render_meta_json(meta, &modules, &service_modules),
    ));
    Ok(files)
}

fn file(rel_path: &str, contents: String) -> GeneratedFile {
    GeneratedFile {
        rel_path: rel_path.to_string(),
        contents,
    }
}

struct ToolFiles {
    models_py: String,
    models_pyi: String,
    call_py: String,
    init_py: String,
}

// ── declaration IR ──────────────────────────────────────────────────

/// A lowered Python declaration: a class or a type alias.
enum Decl {
    Class(ClassDecl),
    Alias(AliasDecl),
}

struct ClassDecl {
    name: String,
    doc: Option<String>,
    /// Base classes — `["BaseModel"]` normally, or the components of a
    /// top-level `allOf` for inheritance.
    bases: Vec<String>,
    fields: Vec<FieldDecl>,
    extra: Extra,
    /// Optional fields whose schema does not admit null: `None` there
    /// means "not set" (see `render_class_py`).
    none_is_unset: Vec<String>,
}

struct FieldDecl {
    /// Safe Python attribute name.
    name: String,
    /// Original schema property name, when it differs (→ `Field(alias=…)`).
    alias: Option<String>,
    ty: String,
    required: bool,
}

struct AliasDecl {
    name: String,
    doc: Option<String>,
    ty: String,
}

/// `additionalProperties` lowering for a class.
enum Extra {
    /// Absent `additionalProperties` — no `model_config` (Pydantic default).
    Default,
    /// `additionalProperties: false`.
    Forbid,
    /// `additionalProperties: true` / typed.
    Allow,
}

/// Lowers parsed schemas into a dependency-ordered [`Decl`] list, hoisting
/// inline objects into named classes.
struct Builder {
    /// The symbol of every `$def`, per schema slot.
    defs: DefSymbols,
    /// The slot being lowered: a `$ref` resolves within its own schema.
    slot: Slot,
    /// Every name bound in the generated module; hoisted classes are
    /// allocated from it so they never rebind a definition or each other.
    ns: Namespace,
    /// Each slot's `$defs`, so a `$ref` can be followed to what it lowers
    /// to.
    def_schemas: std::collections::BTreeMap<(Slot, String), Schema>,
    decls: Vec<Decl>,
    needs_any: bool,
    needs_literal: bool,
}

impl Builder {
    fn new(defs: DefSymbols, ns: Namespace) -> Self {
        Self {
            defs,
            slot: Slot::Input,
            ns,
            def_schemas: Default::default(),
            decls: Vec::new(),
            needs_any: false,
            needs_literal: false,
        }
    }

    /// A Python type expression for `schema`, hoisting any inline object
    /// into a class named `suggested` (emitted before the referrer).
    fn ty(&mut self, schema: &Schema, suggested: &str) -> String {
        match schema {
            Schema::Primitive(p) => match p {
                Primitive::String => "str".into(),
                Primitive::Integer => "int".into(),
                Primitive::Number => "float".into(),
                Primitive::Boolean => "bool".into(),
                Primitive::Null => "None".into(),
            },
            Schema::Array(inner) => {
                format!("list[{}]", self.ty(inner, &format!("{suggested}Item")))
            }
            Schema::Tuple(items) => {
                let parts: Vec<String> = items
                    .iter()
                    .enumerate()
                    .map(|(i, s)| self.ty(s, &format!("{suggested}{i}")))
                    .collect();
                format!("tuple[{}]", parts.join(", "))
            }
            Schema::Object(obj) => {
                let name = self.ns.alloc(suggested);
                self.class_for(&name, obj, None, vec!["BaseModel".into()]);
                name
            }
            Schema::Enum(values) => self.literal(values),
            Schema::Const(v) => self.literal(std::slice::from_ref(v)),
            Schema::Union(branches) => {
                if branches.is_empty() {
                    self.needs_any = true;
                    return "Any".into();
                }
                branches
                    .iter()
                    .enumerate()
                    .map(|(i, s)| self.ty(s, &format!("{suggested}{i}")))
                    .collect::<Vec<_>>()
                    .join(" | ")
            }
            // An `allOf` of model refs and inline objects is hoisted into a
            // class (see `lower_named`); another intersection is narrowed
            // to a schema Python can spell (`narrow_intersection`), and
            // only one that cannot be is `Any`.
            Schema::Intersection(_) if self.lowers_to_model(schema, 0) => {
                let name = self.ns.alloc(suggested);
                self.lower_named(&name, schema, None);
                name
            }
            Schema::Intersection(parts) => match self.narrow_intersection(parts) {
                Some(narrowed) => self.ty(&narrowed, suggested),
                None => {
                    self.needs_any = true;
                    "Any".into()
                }
            },
            Schema::Ref(name) => self.defs.get(self.slot, name),
            Schema::Unknown => {
                self.needs_any = true;
                "Any".into()
            }
        }
    }

    /// The type of a closed value set (`enum`, or `const` as one member).
    ///
    /// `typing.Literal` accepts only str / int / bool / None members (PEP
    /// 586): a float is not allowed, and an array or object is not an
    /// expression `Literal` can hold (JSON `true` inside one is not even
    /// Python). Those members degrade to their base type — `float`,
    /// `list[Any]`, `dict[str, Any]` — unioned with a `Literal` of the
    /// rest; integer members fold into `float` when one is present.
    fn literal(&mut self, values: &[serde_json::Value]) -> String {
        use serde_json::Value;
        if values.is_empty() {
            self.needs_any = true;
            return "Any".into();
        }
        let has_float = values.iter().any(is_float_value);
        let mut members: Vec<String> = Vec::new();
        let mut bases: Vec<&str> = Vec::new();
        for v in values {
            let base = match v {
                Value::Number(_) if has_float => Some("float"),
                Value::Array(_) => Some("list[Any]"),
                Value::Object(_) => Some("dict[str, Any]"),
                _ => None,
            };
            match base {
                Some(base) => {
                    if base != "float" {
                        self.needs_any = true;
                    }
                    if !bases.contains(&base) {
                        bases.push(base);
                    }
                }
                None => members.push(py_literal(v)),
            }
        }
        let mut parts: Vec<String> = Vec::new();
        if !members.is_empty() {
            self.needs_literal = true;
            parts.push(format!("Literal[{}]", members.join(", ")));
        }
        parts.extend(bases.into_iter().map(str::to_string));
        parts.join(" | ")
    }

    /// Build a class for `obj` and push it (children first via `ty`).
    fn class_for(
        &mut self,
        name: &str,
        obj: &schema::ObjectSchema,
        doc: Option<&str>,
        bases: Vec<String>,
    ) {
        let obj = &obj.for_codegen();
        let mut fields = Vec::with_capacity(obj.properties.len());
        let mut none_is_unset = Vec::new();
        let names = py_field_names(obj.properties.iter().map(|(prop, _)| prop.as_str()));
        for ((prop, prop_schema), (safe, alias)) in obj.properties.iter().zip(names) {
            let ty = self.ty(prop_schema, &format!("{name}{}", pascal_case(prop)));
            let required = obj.required.contains(prop);
            if !required && !self.admits_null(prop_schema, 0) {
                none_is_unset.push(safe.clone());
            }
            fields.push(FieldDecl {
                name: safe,
                alias,
                ty,
                required,
            });
        }
        let extra = match &obj.additional {
            Additional::Unspecified => Extra::Default,
            Additional::Denied => Extra::Forbid,
            // Typed extras aren't expressible as a Pydantic field; both
            // collapse to "extra allowed" (documented limitation).
            Additional::Allowed | Additional::Typed(_) => Extra::Allow,
        };
        self.decls.push(Decl::Class(ClassDecl {
            name: name.to_string(),
            doc: doc.map(str::to_string),
            bases,
            fields,
            extra,
            none_is_unset,
        }));
    }

    /// Whether `schema` admits JSON `null` (a `$ref` followed through the
    /// slot's `$defs`; on a reference cycle, conservatively yes).
    fn admits_null(&self, schema: &Schema, depth: u8) -> bool {
        if depth > 32 {
            return true;
        }
        match schema {
            Schema::Primitive(p) => *p == Primitive::Null,
            Schema::Unknown => true,
            Schema::Enum(values) => values.iter().any(serde_json::Value::is_null),
            Schema::Const(v) => v.is_null(),
            Schema::Union(branches) => branches.iter().any(|b| self.admits_null(b, depth + 1)),
            Schema::Intersection(parts) => parts.iter().all(|p| self.admits_null(p, depth + 1)),
            Schema::Ref(name) => self
                .def_schemas
                .get(&(self.slot, name.clone()))
                .is_none_or(|s| self.admits_null(s, depth + 1)),
            Schema::Object(_) | Schema::Array(_) | Schema::Tuple(_) => false,
        }
    }

    /// Whether `schema` lowers to a Pydantic model class: an object, an
    /// `allOf` of model-valued parts, or a `$ref` to one (followed through
    /// the current slot's `$defs`, bounded against reference cycles).
    fn lowers_to_model(&self, schema: &Schema, depth: u8) -> bool {
        if depth > 32 {
            return false;
        }
        match schema {
            Schema::Object(_) => true,
            Schema::Ref(name) => self
                .def_schemas
                .get(&(self.slot, name.clone()))
                .is_some_and(|s| self.lowers_to_model(s, depth + 1)),
            Schema::Intersection(parts) => {
                !parts.is_empty()
                    && parts.iter().all(|p| {
                        matches!(p, Schema::Object(_))
                            || matches!(p, Schema::Ref(_)) && self.lowers_to_model(p, depth + 1)
                    })
            }
            _ => false,
        }
    }

    /// The schema `prop` has in the model `schema` lowers to: its own
    /// property, or one it inherits (a `$ref` followed through the slot's
    /// `$defs`, an `allOf` member). Bounded against reference cycles.
    fn declared_property(&self, schema: &Schema, prop: &str, depth: u8) -> Option<Schema> {
        if depth > 32 {
            return None;
        }
        match schema {
            Schema::Object(obj) => obj
                .properties
                .iter()
                .find(|(p, _)| p == prop)
                .map(|(_, s)| s.clone()),
            Schema::Ref(name) => self
                .def_schemas
                .get(&(self.slot, name.clone()))
                .and_then(|s| self.declared_property(s, prop, depth + 1)),
            Schema::Intersection(parts) => parts
                .iter()
                .find_map(|p| self.declared_property(p, prop, depth + 1)),
            _ => None,
        }
    }

    /// Python has no intersection type, so an intersection that is not a
    /// model is rewritten into an equivalent schema it can spell, or `None`
    /// (→ `Any`) when there is none. Two shapes are common:
    ///
    /// - A primitive `type` beside a `$ref` / `enum` / `const` / union
    ///   (`{"type":"string","$ref":"#/$defs/Mode"}`): the other member
    ///   carries the value set, and the `type` is implied by it (or
    ///   contradicts it, and then no value is valid anyway). The primitive
    ///   is dropped.
    /// - An object beside a union (OpenAPI's `properties` + `oneOf`):
    ///   intersection distributes over the union, `O & (A | B)` →
    ///   `(O & A) | (O & B)`, and each branch whose members are all models
    ///   becomes a class (`lower_named`) keeping both sides' fields.
    fn narrow_intersection(&self, parts: &[Schema]) -> Option<Schema> {
        let specific = parts
            .iter()
            .any(|p| !matches!(p, Schema::Primitive(_) | Schema::Object(_)));
        let kept: Vec<&Schema> = parts
            .iter()
            .filter(|p| !(specific && matches!(p, Schema::Primitive(_))))
            .collect();
        if let [only] = kept.as_slice() {
            return Some((*only).clone());
        }
        let mut unions = kept.iter().filter_map(|p| match p {
            Schema::Union(branches) => Some(branches),
            _ => None,
        });
        let (Some(branches), None) = (unions.next(), unions.next()) else {
            return None;
        };
        let rest: Vec<Schema> = kept
            .iter()
            .filter(|p| !matches!(p, Schema::Union(_)))
            .map(|p| (*p).clone())
            .collect();
        if !rest.iter().all(|p| self.lowers_to_model(p, 0)) {
            return None;
        }
        Some(Schema::Union(
            branches
                .iter()
                .map(|branch| {
                    let mut members = rest.clone();
                    match branch {
                        Schema::Intersection(inner) => members.extend(inner.iter().cloned()),
                        other => members.push(other.clone()),
                    }
                    Schema::Intersection(members)
                })
                .collect(),
        ))
    }

    /// Lower a top-level named schema (a `$def`, Request, or Response).
    fn lower_named(&mut self, name: &str, schema: &Schema, doc: Option<&str>) {
        match schema {
            Schema::Object(obj) => self.class_for(name, obj, doc, vec!["BaseModel".into()]),
            // `allOf` of model-valued `$ref`s and inline objects (including
            // a node's own properties beside its `allOf`) → one class: the
            // refs are its bases, the inline objects' properties its fields.
            Schema::Intersection(parts) if self.lowers_to_model(schema, 0) => {
                let mut bases: Vec<String> = Vec::new();
                let mut merged = schema::ObjectSchema {
                    properties: Vec::new(),
                    required: Default::default(),
                    // Extra keys belong to the other parts; as before for an
                    // `allOf` class, they are allowed.
                    additional: Additional::Allowed,
                };
                for part in parts {
                    match part {
                        Schema::Object(obj) => {
                            for (prop, s) in &obj.properties {
                                match merged.properties.iter_mut().find(|(p, _)| p == prop) {
                                    // Two inline members constraining one
                                    // property: the value must satisfy both.
                                    Some((_, existing)) if existing != s => {
                                        *existing = intersect(existing.clone(), s.clone());
                                    }
                                    Some(_) => {}
                                    None => merged.properties.push((prop.clone(), s.clone())),
                                }
                            }
                            merged.required.extend(obj.required.iter().cloned());
                        }
                        // A model-valued ref: a base.
                        other => bases.push(self.ty(other, &format!("{name}Base"))),
                    }
                }
                // A `required` name declared only by a base is re-declared
                // here with the base's schema: the class field overrides
                // the inherited optional one, so the key is required.
                let inherited: Vec<(String, Schema)> = merged
                    .required
                    .iter()
                    .filter(|r| !merged.properties.iter().any(|(p, _)| p == *r))
                    .filter_map(|r| {
                        parts
                            .iter()
                            .filter(|p| matches!(p, Schema::Ref(_)))
                            .find_map(|p| self.declared_property(p, r, 0))
                            .map(|s| (r.clone(), s))
                    })
                    .collect();
                merged.properties.extend(inherited);
                if bases.is_empty() {
                    bases.push("BaseModel".into());
                }
                self.class_for(name, &merged, doc, bases);
            }
            other => {
                let ty = self.ty(other, &format!("{name}Inner"));
                self.decls.push(Decl::Alias(AliasDecl {
                    name: name.to_string(),
                    doc: doc.map(str::to_string),
                    ty,
                }));
            }
        }
    }
}

/// `a` and `b` together, flattening an intersection already on the left.
fn intersect(a: Schema, b: Schema) -> Schema {
    match a {
        Schema::Intersection(mut parts) => {
            parts.push(b);
            Schema::Intersection(parts)
        }
        a => Schema::Intersection(vec![a, b]),
    }
}

// ── per-tool rendering ──────────────────────────────────────────────

fn render_tool(d: &ToolDescriptor, meta: &GenMeta) -> Result<ToolFiles, String> {
    render_unit(d, None, meta)
}

/// Render one package: a tool's, or with `service` a described service's
/// (`d` is then [`ServiceRecord::descriptor`]).
fn render_unit(
    d: &ToolDescriptor,
    service: Option<&ServiceRecord>,
    meta: &GenMeta,
) -> Result<ToolFiles, String> {
    let prefix = pascal_case(&d.tool_id);
    let req_name = format!("{prefix}Request");
    let resp_name = format!("{prefix}Response");

    let input = schema::parse(d.input_schema.as_deref().unwrap_or("{}"))
        .map_err(|e| format!("input schema: {e}"))?;
    let output = match &d.output_schema {
        Some(s) => Some(schema::parse(s).map_err(|e| format!("output schema: {e}"))?),
        None => None,
    };

    // The module's own fixed names are bound first, so no definition or
    // hoisted class can take them.
    let mut ns = Namespace::default();
    for fixed in [
        req_name.as_str(),
        resp_name.as_str(),
        "BaseModel",
        "ConfigDict",
        "Field",
        "Any",
        "Literal",
        "annotations",
    ] {
        ns.reserve(fixed);
    }
    let defs = DefSymbols::new(&prefix, &input, output.as_ref(), &mut ns);
    let mut b = Builder::new(defs, ns);
    emit_defs(&mut b, &input, Slot::Input);
    if let Some(o) = &output {
        emit_defs(&mut b, o, Slot::Output);
    }
    b.slot = Slot::Input;
    // A service may describe only what it returns: its request is then
    // any value.
    let has_request_model = if service.is_some() && d.input_schema.is_none() {
        b.needs_any = true;
        b.decls.push(Decl::Alias(AliasDecl {
            name: req_name.clone(),
            doc: Some(format!(
                "Request body for `{}`. The provider declared no request schema.",
                d.tool_id
            )),
            ty: "Any".into(),
        }));
        false
    } else {
        b.lower_named(
            &req_name,
            &input.root,
            Some(
                &input
                    .doc
                    .clone()
                    .unwrap_or_else(|| format!("Request body for `{}`.", d.tool_id)),
            ),
        );
        // Model-ness comes from what the root lowers to, not its variant:
        // a root `$ref` to an object is an alias of a model class, and an
        // `allOf` root is a class, both needing dump / validate.
        b.lowers_to_model(&input.root, 0)
    };

    let has_response_model = match &output {
        Some(o) => {
            b.slot = Slot::Output;
            b.lower_named(
                &resp_name,
                &o.root,
                Some(
                    &o.doc
                        .clone()
                        .unwrap_or_else(|| format!("Response body for `{}`.", d.tool_id)),
                ),
            );
            b.lowers_to_model(&o.root, 0)
        }
        None => {
            b.needs_any = true;
            b.decls.push(Decl::Alias(AliasDecl {
                name: resp_name.clone(),
                doc: Some(format!(
                    "Response body for `{}`. The descriptor carried no output schema.",
                    d.tool_id
                )),
                ty: "Any".into(),
            }));
            false
        }
    };

    b.decls = order_decls(std::mem::take(&mut b.decls));
    let models_py = render_models_py(d, service, meta, &b);
    let models_pyi = render_models_pyi(&b);
    let base = py_module_name(&d.tool_id);
    let (call_py, init_py) = match service {
        None => (
            render_call_py(
                d,
                &req_name,
                &resp_name,
                has_request_model,
                has_response_model,
                output.is_some(),
            ),
            render_tool_init(&req_name, &resp_name, &base),
        ),
        Some(service) => (
            render_service_call_py(
                service,
                &base,
                &req_name,
                &resp_name,
                has_request_model,
                has_response_model,
                output.is_some(),
            ),
            render_service_init(service, &req_name, &resp_name, &base),
        ),
    };

    Ok(ToolFiles {
        models_py,
        models_pyi,
        call_py,
        init_py,
    })
}

/// Reorder `decls` so every name an alias or a class base uses at import
/// time is declared first. `$defs` are lowered in source order, so a
/// definition `A = list[Z]` could precede `class Z`: an assignment and a
/// base list are evaluated immediately (`from __future__ import
/// annotations` defers only annotations), so that raised NameError on
/// import. Field annotations are not ordering edges — they stay deferred
/// and Pydantic resolves them when the model is first used — so mutually
/// referencing classes still work. A cycle among aliases themselves has no
/// valid order; the source order is kept for it.
fn order_decls(decls: Vec<Decl>) -> Vec<Decl> {
    let names: std::collections::BTreeMap<String, usize> = decls
        .iter()
        .enumerate()
        .map(|(i, d)| (decl_name(d).to_string(), i))
        .collect();
    let deps: Vec<Vec<usize>> = decls
        .iter()
        .map(|d| {
            let exprs: Vec<&str> = match d {
                Decl::Alias(a) => vec![a.ty.as_str()],
                Decl::Class(c) => c.bases.iter().map(String::as_str).collect(),
            };
            exprs
                .into_iter()
                .flat_map(py_identifiers)
                .filter_map(|ident| names.get(ident).copied())
                .collect()
        })
        .collect();

    fn visit(i: usize, deps: &[Vec<usize>], state: &mut [u8], order: &mut Vec<usize>) {
        // 0 = unvisited, 1 = in progress (a cycle edge is skipped), 2 = done.
        if state[i] != 0 {
            return;
        }
        state[i] = 1;
        for &dep in &deps[i] {
            visit(dep, deps, state, order);
        }
        state[i] = 2;
        order.push(i);
    }
    let mut state = vec![0u8; decls.len()];
    let mut order = Vec::with_capacity(decls.len());
    for i in 0..decls.len() {
        visit(i, &deps, &mut state, &mut order);
    }
    let mut slots: Vec<Option<Decl>> = decls.into_iter().map(Some).collect();
    order.into_iter().filter_map(|i| slots[i].take()).collect()
}

fn decl_name(d: &Decl) -> &str {
    match d {
        Decl::Class(c) => &c.name,
        Decl::Alias(a) => &a.name,
    }
}

/// The identifiers in a generated Python type expression, skipping the
/// contents of string literals (`Literal["Name"]` is not a reference).
fn py_identifiers(expr: &str) -> Vec<&str> {
    let mut out = Vec::new();
    let bytes = expr.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        let c = bytes[i];
        if c == b'"' {
            i += 1;
            while i < bytes.len() && bytes[i] != b'"' {
                i += if bytes[i] == b'\\' { 2 } else { 1 };
            }
            i += 1;
        } else if c.is_ascii_alphabetic() || c == b'_' {
            let start = i;
            while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            out.push(&expr[start..i]);
        } else {
            i += 1;
        }
    }
    out
}

/// Lower every `$def` of `parsed` (one schema slot) under its allocated
/// symbol. An output definition shared with the input is lowered once,
/// with the input's.
fn emit_defs(b: &mut Builder, parsed: &ParsedSchema, slot: Slot) {
    b.slot = slot;
    for (name, schema) in &parsed.defs {
        b.def_schemas.insert((slot, name.clone()), schema.clone());
    }
    for (name, schema) in &parsed.defs {
        if slot == Slot::Output && b.defs.is_shared(name) {
            continue;
        }
        let ty_name = b.defs.get(slot, name);
        b.lower_named(&ty_name, schema, None);
    }
}

fn render_models_py(
    d: &ToolDescriptor,
    service: Option<&ServiceRecord>,
    meta: &GenMeta,
    b: &Builder,
) -> String {
    let mut out = String::new();
    out.push_str(&docstring_header(d, service, meta));
    out.push_str("from __future__ import annotations\n");

    let needs_configdict = b
        .decls
        .iter()
        .any(|decl| matches!(decl, Decl::Class(c) if class_needs_config(c)));
    let needs_field = b
        .decls
        .iter()
        .any(|decl| matches!(decl, Decl::Class(c) if c.fields.iter().any(|f| f.alias.is_some())));

    let mut pydantic = vec!["BaseModel"];
    if needs_configdict {
        pydantic.push("ConfigDict");
    }
    if needs_field {
        pydantic.push("Field");
    }
    if b.decls
        .iter()
        .any(|decl| matches!(decl, Decl::Class(c) if !c.none_is_unset.is_empty()))
    {
        pydantic.push("model_validator");
    }
    out.push_str(&format!("from pydantic import {}\n", pydantic.join(", ")));
    if let Some(line) = typing_import(b) {
        out.push_str(&line);
    }
    out.push('\n');

    for decl in &b.decls {
        match decl {
            Decl::Class(c) => out.push_str(&render_class_py(c)),
            Decl::Alias(a) => out.push_str(&render_alias_py(a)),
        }
        out.push('\n');
    }
    out
}

/// Does this class need a `model_config = ConfigDict(...)` line? True when
/// `additionalProperties` was specified (`extra=`) or any field carries an
/// alias (`populate_by_name=True`, so the model can be constructed by the
/// safe attribute name — what the `.pyi` stub advertises — not just the
/// alias).
fn class_needs_config(c: &ClassDecl) -> bool {
    !matches!(c.extra, Extra::Default) || c.fields.iter().any(|f| f.alias.is_some())
}

fn render_class_py(c: &ClassDecl) -> String {
    let mut s = format!("class {}({}):\n", c.name, c.bases.join(", "));
    if let Some(doc) = &c.doc {
        s.push_str(&format!("    \"\"\"{}\"\"\"\n", doc_safe(doc)));
    }
    let mut config_args: Vec<&str> = Vec::new();
    match c.extra {
        Extra::Allow => config_args.push("extra=\"allow\""),
        Extra::Forbid => config_args.push("extra=\"forbid\""),
        Extra::Default => {}
    }
    // A non-identifier / keyword property name is exposed as a safe attr +
    // `Field(alias=...)`; without `populate_by_name` Pydantic would reject
    // construction by that attr name at runtime, contradicting the stub.
    if c.fields.iter().any(|f| f.alias.is_some()) {
        config_args.push("populate_by_name=True");
    }
    let has_config = !config_args.is_empty();
    if has_config {
        s.push_str(&format!(
            "    model_config = ConfigDict({})\n",
            config_args.join(", ")
        ));
    }
    let mut body = false;
    for f in &c.fields {
        body = true;
        let value = field_default(f);
        s.push_str(&format!(
            "    {}: {}{}\n",
            f.name,
            field_annotation(f),
            value
        ));
    }
    // Every optional field is annotated `T | None = None`, so `None` is how
    // a caller writes "not set" (`Model(limit=None)`, or passing through an
    // Optional variable). Where the schema does not admit null, sending it
    // would be rejected by the provider: the field is marked unset instead,
    // and the call helper's `exclude_unset` leaves it off the wire. A field
    // whose schema admits null keeps an explicit `None`, sent as `null`.
    // The method name carries the class name, so a subclass (an `allOf`
    // class) adds its own validator rather than replacing its base's.
    if !c.none_is_unset.is_empty() {
        body = true;
        let names: Vec<String> = c.none_is_unset.iter().map(|n| py_str(n)).collect();
        s.push_str(&format!(
            "\n    @model_validator(mode=\"after\")\n\
             \x20   def _none_is_unset_{cls}(self) -> {cls}:\n\
             \x20       for name in ({names},):\n\
             \x20           if getattr(self, name) is None:\n\
             \x20               self.__pydantic_fields_set__.discard(name)\n\
             \x20       return self\n",
            cls = c.name,
            names = names.join(", "),
        ));
    }
    // A class with no docstring, no config, and no fields still needs a body.
    if !body && !has_config && c.doc.is_none() {
        s.push_str("    pass\n");
    }
    s
}

fn render_alias_py(a: &AliasDecl) -> String {
    let mut s = String::new();
    if let Some(doc) = &a.doc {
        s.push_str(&format!("# {}\n", comment_safe(doc)));
    }
    s.push_str(&format!("{} = {}\n", a.name, a.ty));
    s
}

fn render_models_pyi(b: &Builder) -> String {
    let mut out = String::from("from __future__ import annotations\n");
    out.push_str("from pydantic import BaseModel\n");
    if let Some(line) = typing_import(b) {
        out.push_str(&line);
    }
    out.push('\n');
    for decl in &b.decls {
        match decl {
            Decl::Class(c) => {
                out.push_str(&format!("class {}({}):\n", c.name, c.bases.join(", ")));
                if c.fields.is_empty() {
                    out.push_str("    ...\n");
                } else {
                    for f in &c.fields {
                        // Optional fields get a real `= None` default. (`= ...`
                        // would be read as Pydantic's *required* Ellipsis
                        // sentinel by the mypy plugin, forcing callers to pass
                        // every optional field.) Every optional field's
                        // annotation already includes `| None`, so `None` is
                        // assignable.
                        let default = if f.required { "" } else { " = None" };
                        out.push_str(&format!(
                            "    {}: {}{}\n",
                            f.name,
                            field_annotation(f),
                            default
                        ));
                    }
                }
            }
            Decl::Alias(a) => out.push_str(&format!("{} = {}\n", a.name, a.ty)),
        }
        out.push('\n');
    }
    out
}

/// The annotation after the field name (`T` or `T | None`).
fn field_annotation(f: &FieldDecl) -> String {
    if f.required {
        f.ty.clone()
    } else {
        format!("{} | None", f.ty)
    }
}

/// The ` = …` value for a `.py` field (default / `Field(alias=…)`).
fn field_default(f: &FieldDecl) -> String {
    match (&f.alias, f.required) {
        (Some(alias), true) => format!(" = Field(alias={})", py_str(alias)),
        (Some(alias), false) => format!(" = Field(default=None, alias={})", py_str(alias)),
        (None, true) => String::new(),
        (None, false) => " = None".into(),
    }
}

fn typing_import(b: &Builder) -> Option<String> {
    let mut names = Vec::new();
    if b.needs_any {
        names.push("Any");
    }
    if b.needs_literal {
        names.push("Literal");
    }
    if names.is_empty() {
        None
    } else {
        Some(format!("from typing import {}\n", names.join(", ")))
    }
}

fn render_call_py(
    d: &ToolDescriptor,
    req_name: &str,
    resp_name: &str,
    has_request_model: bool,
    has_response_model: bool,
    has_output_schema: bool,
) -> String {
    let fn_name = format!("call_{}", py_module_name(&d.tool_id));
    // A non-model request or response (a root string, array, union, …)
    // goes through a `TypeAdapter` of its declared type: that dumps any
    // models inside it to JSON values and validates the response, so the
    // helper's annotations hold for every supported root, not only
    // objects.
    let needs_request_adapter = !has_request_model;
    let needs_response_adapter = !has_response_model && has_output_schema;
    // `exclude_unset`, not `exclude_none`: a field the caller never set is
    // omitted, but an explicitly supplied null (valid for a nullable field)
    // reaches the wire.
    let dump = if has_request_model {
        "input.model_dump(exclude_unset=True, by_alias=True)".to_string()
    } else {
        "_REQUEST.dump_python(input, mode=\"json\", by_alias=True, exclude_unset=True)".to_string()
    };
    let body = if has_response_model {
        format!("    raw = await mesh.call(TOOL_ID, {dump})\n    return {resp_name}.model_validate(raw)\n")
    } else if needs_response_adapter {
        format!("    raw = await mesh.call(TOOL_ID, {dump})\n    return _RESPONSE.validate_python(raw)\n")
    } else {
        // No output schema: the response type is `Any`, so returning the
        // raw value needs no cast — and a `# type: ignore` here would be
        // flagged unused under `mypy --strict`.
        format!("    return await mesh.call(TOOL_ID, {dump})\n")
    };
    let mut adapters = String::new();
    if needs_request_adapter {
        adapters.push_str(&format!(
            "_REQUEST: TypeAdapter[{req_name}] = TypeAdapter({req_name})\n"
        ));
    }
    if needs_response_adapter {
        adapters.push_str(&format!(
            "_RESPONSE: TypeAdapter[{resp_name}] = TypeAdapter({resp_name})\n"
        ));
    }
    if !adapters.is_empty() {
        adapters.push_str("\n\n");
    }
    let pydantic_import = if adapters.is_empty() {
        ""
    } else {
        "from pydantic import TypeAdapter\n"
    };
    format!(
        "from __future__ import annotations\n\
         from typing import Any, Protocol\n\
         {pydantic_import}\
         from .models import {req_name}, {resp_name}\n\
         \n\
         \n\
         class _MeshLike(Protocol):\n\
         \x20   async def call(self, tool_id: str, input: Any) -> Any: ...\n\
         \n\
         \n\
         TOOL_ID = {tool_id}\n\
         VERSION = {version}\n\
         \n\
         \n\
         {adapters}\
         async def {fn_name}(mesh: _MeshLike, input: {req_name}) -> {resp_name}:\n\
         {body}",
        tool_id = py_str(&d.tool_id),
        version = py_str(&d.version),
    )
}

fn render_tool_init(req_name: &str, resp_name: &str, base: &str) -> String {
    format!(
        "from .models import {req_name}, {resp_name}\n\
         from .call import call_{base}, TOOL_ID, VERSION\n\
         \n\
         __all__ = [\n\
         \x20   \"{req_name}\",\n\
         \x20   \"{resp_name}\",\n\
         \x20   \"call_{base}\",\n\
         \x20   \"TOOL_ID\",\n\
         \x20   \"VERSION\",\n\
         ]\n"
    )
}

/// A Python string literal, or `None`.
fn py_str_or_none(value: &Option<String>) -> String {
    match value {
        Some(s) => py_str(s),
        None => "None".into(),
    }
}

/// `call.py` for a described service: what the provider declared as
/// constants, and for a JSON service a blocking and an awaitable helper.
fn render_service_call_py(
    service: &ServiceRecord,
    base: &str,
    req_name: &str,
    resp_name: &str,
    has_request_model: bool,
    has_response_model: bool,
    has_output_schema: bool,
) -> String {
    let constants = format!(
        "SERVICE = {name}\n\
         CONTRACT = {contract}\n\
         CODEC = {codec}\n\
         SCHEMA_FINGERPRINT = {fingerprint}\n",
        name = py_str(&service.service),
        contract = py_str_or_none(&service.contract),
        codec = py_str_or_none(&service.codec),
        fingerprint = py_str_or_none(&service.fingerprint),
    );
    if !service.speaks_json() {
        return format!(
            "from __future__ import annotations\n\
             \n\
             # No call helper: this service's bodies travel in a codec other than\n\
             # JSON, and the models describe their JSON form. Encode and decode\n\
             # with that codec.\n\
             \n\
             {constants}"
        );
    }

    // The same dump / validate rules as a tool's helper (`render_call_py`).
    let needs_request_adapter = !has_request_model;
    let needs_response_adapter = !has_response_model && has_output_schema;
    let dump = if has_request_model {
        "request.model_dump(exclude_unset=True, by_alias=True)".to_string()
    } else {
        "_REQUEST.dump_python(request, mode=\"json\", by_alias=True, exclude_unset=True)"
            .to_string()
    };
    let body = |call: &str| {
        if has_response_model {
            format!("    raw = {call}\n    return {resp_name}.model_validate(raw)\n")
        } else if needs_response_adapter {
            format!("    raw = {call}\n    return _RESPONSE.validate_python(raw)\n")
        } else {
            format!("    return {call}\n")
        }
    };
    let blocking = body(&format!("rpc.call_service(SERVICE, {dump})"));
    let awaited = body(&format!("await rpc.call_service(SERVICE, {dump})"));

    let mut adapters = String::new();
    if needs_request_adapter {
        adapters.push_str(&format!(
            "_REQUEST: TypeAdapter[{req_name}] = TypeAdapter({req_name})\n"
        ));
    }
    if needs_response_adapter {
        adapters.push_str(&format!(
            "_RESPONSE: TypeAdapter[{resp_name}] = TypeAdapter({resp_name})\n"
        ));
    }
    if !adapters.is_empty() {
        adapters.push_str("\n\n");
    }
    let pydantic_import = if adapters.is_empty() {
        ""
    } else {
        "from pydantic import TypeAdapter\n"
    };
    format!(
        "from __future__ import annotations\n\
         from typing import Any, Protocol\n\
         {pydantic_import}\
         from .models import {req_name}, {resp_name}\n\
         \n\
         \n\
         class _RpcLike(Protocol):\n\
         \x20   def call_service(self, service: str, request: Any) -> Any: ...\n\
         \n\
         \n\
         class _AsyncRpcLike(Protocol):\n\
         \x20   async def call_service(self, service: str, request: Any) -> Any: ...\n\
         \n\
         \n\
         {constants}\
         \n\
         \n\
         {adapters}\
         def call_{base}(rpc: _RpcLike, request: {req_name}) -> {resp_name}:\n\
         {blocking}\
         \n\
         \n\
         async def call_{base}_async(rpc: _AsyncRpcLike, request: {req_name}) -> {resp_name}:\n\
         {awaited}"
    )
}

fn render_service_init(
    service: &ServiceRecord,
    req_name: &str,
    resp_name: &str,
    base: &str,
) -> String {
    let (helpers_import, helpers_all) = if service.speaks_json() {
        (
            format!("call_{base}, call_{base}_async, "),
            format!("\x20   \"call_{base}\",\n\x20   \"call_{base}_async\",\n"),
        )
    } else {
        (String::new(), String::new())
    };
    format!(
        "from .models import {req_name}, {resp_name}\n\
         from .call import {helpers_import}SERVICE, CONTRACT, CODEC, SCHEMA_FINGERPRINT\n\
         \n\
         __all__ = [\n\
         \x20   \"{req_name}\",\n\
         \x20   \"{resp_name}\",\n\
         {helpers_all}\
         \x20   \"SERVICE\",\n\
         \x20   \"CONTRACT\",\n\
         \x20   \"CODEC\",\n\
         \x20   \"SCHEMA_FINGERPRINT\",\n\
         ]\n"
    )
}

fn render_root_init(modules: &[String]) -> String {
    let mut s = String::from("# Auto-generated by `net-mesh typegen`. Do not edit by hand.\n");
    for m in modules {
        s.push_str(&format!("from . import {m} as {m}\n"));
    }
    s
}

fn render_meta_json(meta: &GenMeta, modules: &[String], service_modules: &[String]) -> String {
    let mut value = serde_json::json!({
        "format_version": meta.format_version,
        "source": meta.source_label,
        "captured_at": meta.captured_at,
        "language": "python",
        "modules": modules,
    });
    // Absent when no service was generated, so the file is what it was
    // before services existed.
    if !service_modules.is_empty() {
        value["services"] = serde_json::json!(service_modules);
    }
    serde_json::to_string_pretty(&value).unwrap_or_else(|_| "{}".into())
}

fn docstring_header(d: &ToolDescriptor, service: Option<&ServiceRecord>, meta: &GenMeta) -> String {
    if let Some(service) = service {
        let contract = match &service.contract {
            Some(contract) => format!(", contract {}", doc_safe(contract)),
            None => String::new(),
        };
        return format!(
            "\"\"\"\nAuto-generated by `net-mesh typegen`. Do not edit by hand.\n\
             Source: nRPC service `{}`{contract}\n\
             Generated from {} @ {}\n\
             \n\
             These models are what the provider declared. The mesh carries a\n\
             description and does not check a call against it.\n\"\"\"\n",
            doc_safe(&service.service),
            doc_safe(&meta.source_label),
            doc_safe(&meta.captured_at)
        );
    }
    let version = if d.version.is_empty() {
        String::new()
    } else {
        format!(" v{}", doc_safe(&d.version))
    };
    format!(
        "\"\"\"\nAuto-generated by `net-mesh typegen`. Do not edit by hand.\n\
         Source: tool `{}`{}\n\
         Generated from {} @ {}\n\"\"\"\n",
        doc_safe(&d.tool_id),
        version,
        doc_safe(&meta.source_label),
        doc_safe(&meta.captured_at)
    )
}

/// Make a string safe to embed inside a Python `"""..."""` docstring. The
/// same encoder as [`py_str`], but newlines stay literal so a multi-line
/// description reads naturally: every backslash (e.g. Windows paths —
/// `\t`, `\U`…) becomes literal, every quote is escaped so nothing can
/// close the docstring early (not even a quote just before the closing
/// `"""`), and every other control character is escaped.
fn doc_safe(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        push_py_escaped(&mut out, c, true);
    }
    out
}

/// Make a string safe for a one-line `#` comment: a comment ends at a line
/// break and source may not contain NUL, so every control character
/// becomes a space.
fn comment_safe(s: &str) -> String {
    s.chars()
        .map(|c| if is_py_control(c) { ' ' } else { c })
        .collect()
}

// ── value / identifier helpers ──────────────────────────────────────

/// A JSON number that isn't an integer (so it can't be a `Literal` member).
fn is_float_value(v: &serde_json::Value) -> bool {
    v.is_number() && v.as_i64().is_none() && v.as_u64().is_none()
}

/// A JSON literal as a Python `Literal[...]` member.
fn py_literal(v: &serde_json::Value) -> String {
    match v {
        serde_json::Value::String(s) => py_str(s),
        serde_json::Value::Bool(b) => {
            if *b {
                "True".into()
            } else {
                "False".into()
            }
        }
        serde_json::Value::Null => "None".into(),
        other => other.to_string(),
    }
}

/// A Rust string as a Python double-quoted string literal. The one
/// encoder for every schema- or descriptor-controlled string that lands in
/// generated source (aliases, enum / const members, metadata): backslash,
/// quote and every control character — line breaks included — are escaped,
/// so the literal cannot end early or change value.
fn py_str(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for c in s.chars() {
        push_py_escaped(&mut out, c, false);
    }
    out.push('"');
    out
}

/// Push `c` escaped for the inside of a Python double-quoted (or
/// triple-double-quoted, with `keep_newline`) string literal.
fn push_py_escaped(out: &mut String, c: char, keep_newline: bool) {
    match c {
        '\\' => out.push_str("\\\\"),
        '"' => out.push_str("\\\""),
        '\n' if keep_newline => out.push('\n'),
        '\n' => out.push_str("\\n"),
        '\r' => out.push_str("\\r"),
        '\t' => out.push_str("\\t"),
        c if is_py_control(c) => {
            let code = c as u32;
            if code <= 0xff {
                out.push_str(&format!("\\x{code:02x}"));
            } else {
                out.push_str(&format!("\\u{code:04x}"));
            }
        }
        c => out.push(c),
    }
}

/// C0 / C1 control characters, DEL, and the Unicode line / paragraph
/// separators: none may appear raw inside a one-line literal or comment.
fn is_py_control(c: char) -> bool {
    c.is_control() || matches!(c, '\u{2028}' | '\u{2029}')
}

/// The Python package name for a tool: [`module_basename`], with a trailing
/// `_` when that is a reserved word. A package named `from` / `class` /
/// `async` makes the root `from . import from as from` a syntax error.
/// Soft keywords (`match`, `case`, `type`, `_`) are valid module names and
/// stay as they are.
pub(super) fn py_module_name(tool_id: &str) -> String {
    let mut base = module_basename(tool_id);
    if is_py_hard_keyword(&base) {
        base.push('_');
    }
    base
}

/// Python's reserved words: never valid as an identifier.
fn is_py_hard_keyword(s: &str) -> bool {
    is_py_keyword(s) && !matches!(s, "match" | "case")
}

/// `(attribute, alias)` for each of one class's properties, in order. Every
/// attribute is unique within the class: two wire names that sanitize to
/// one attribute (`a-b` and `a_b`, `class` and `class_`) would otherwise
/// leave a single model field for two distinct properties. A property
/// whose name is already a safe attribute keeps it; a sanitized one takes
/// the first free `name`, `name_2`, `name_3`, … and keeps its wire name as
/// the alias.
fn py_field_names<'a>(props: impl Iterator<Item = &'a str>) -> Vec<(String, Option<String>)> {
    let props: Vec<&str> = props.collect();
    let mut taken = std::collections::BTreeSet::new();
    let mut out: Vec<Option<(String, Option<String>)>> = vec![None; props.len()];
    // Names usable as-is first, so a sanitized sibling never displaces one.
    for (slot, prop) in out.iter_mut().zip(&props) {
        if let (safe, None) = py_field_name(prop) {
            if taken.insert(safe.clone()) {
                *slot = Some((safe, None));
            }
        }
    }
    for (slot, prop) in out.iter_mut().zip(&props) {
        if slot.is_some() {
            continue;
        }
        let (base, _) = py_field_name(prop);
        let mut candidate = base.clone();
        let mut n = 2;
        while !taken.insert(candidate.clone()) {
            candidate = format!("{base}_{n}");
            n += 1;
        }
        *slot = Some((candidate, Some((*prop).to_string())));
    }
    out.into_iter().flatten().collect()
}

/// Map a schema property name to a `(safe_attr, alias_if_changed)`. A name
/// that is not a safe Pydantic field attribute gets a sanitized attribute
/// and keeps the original as the `Field(alias=…)`.
///
/// A valid Python identifier is not enough. Pydantic treats a leading
/// underscore as a private attribute (not a field, so `_id` would vanish
/// from the wire), `model_config` and the other `BaseModel` attributes
/// collide with the model's own API, and an optional field named after a
/// type its annotation uses (`str: str | None = None`) shadows that type
/// when the annotation is evaluated.
fn py_field_name(name: &str) -> (String, Option<String>) {
    let identifier = name.chars().next().is_some_and(|c| c.is_ascii_alphabetic())
        && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
    if identifier && !is_py_keyword(name) && !name.starts_with("model_") && !is_reserved_attr(name)
    {
        return (name.to_string(), None);
    }
    let sanitized: String = name
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect();
    let mut safe = match sanitized.trim_start_matches('_') {
        "" => "field".to_string(),
        rest => rest.to_string(),
    };
    if safe.starts_with(|c: char| c.is_ascii_digit()) || safe.starts_with("model_") {
        safe.insert_str(0, "field_");
    }
    if is_py_keyword(&safe) || is_reserved_attr(&safe) {
        safe.push('_');
    }
    (safe, Some(name.to_string()))
}

/// Attribute names a generated model field may not take: every public
/// `BaseModel` attribute (Pydantic v2, including the deprecated v1 API
/// still present on the class), and the names generated annotations
/// refer to.
fn is_reserved_attr(s: &str) -> bool {
    matches!(
        s,
        "construct"
            | "copy"
            | "dict"
            | "from_orm"
            | "json"
            | "parse_file"
            | "parse_obj"
            | "parse_raw"
            | "schema"
            | "schema_json"
            | "update_forward_refs"
            | "validate"
            | "str"
            | "int"
            | "float"
            | "bool"
            | "list"
            | "tuple"
            | "Any"
            | "Literal"
            | "BaseModel"
            | "ConfigDict"
            | "Field"
    )
}

fn is_py_keyword(s: &str) -> bool {
    matches!(
        s,
        "False"
            | "None"
            | "True"
            | "and"
            | "as"
            | "assert"
            | "async"
            | "await"
            | "break"
            | "class"
            | "continue"
            | "def"
            | "del"
            | "elif"
            | "else"
            | "except"
            | "finally"
            | "for"
            | "from"
            | "global"
            | "if"
            | "import"
            | "in"
            | "is"
            | "lambda"
            | "nonlocal"
            | "not"
            | "or"
            | "pass"
            | "raise"
            | "return"
            | "try"
            | "while"
            | "with"
            | "yield"
            | "match"
            | "case"
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn descriptor(input: &str, output: Option<&str>) -> ToolDescriptor {
        ToolDescriptor {
            tool_id: "acme/web_search".into(),
            name: "Web Search".into(),
            version: "1.2.0".into(),
            description: Some("Search the web".into()),
            input_schema: Some(input.into()),
            output_schema: output.map(str::to_string),
            requires: vec![],
            estimated_time_ms: 800,
            stateless: true,
            streaming: false,
            tags: vec!["search".into()],
            pricing_terms: None,
            node_count: 1,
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
    fn models_py_emits_pydantic_classes() {
        let d = descriptor(
            r#"{"type":"object","properties":{"query":{"type":"string"},"max_results":{"type":"integer"}},"required":["query"]}"#,
            Some(
                r##"{"type":"object","properties":{"results":{"type":"array","items":{"$ref":"#/$defs/Result"}}},"$defs":{"Result":{"type":"object","properties":{"url":{"type":"string"}},"required":["url"]}}}"##,
            ),
        );
        let t = render_tool(&d, &meta()).expect("render");
        let py = &t.models_py;
        assert!(py.contains("from pydantic import BaseModel"), "{py}");
        assert!(py.contains("class AcmeWebSearchResult(BaseModel):"), "{py}");
        assert!(py.contains("url: str\n"), "{py}");
        assert!(
            py.contains("class AcmeWebSearchRequest(BaseModel):"),
            "{py}"
        );
        assert!(py.contains("query: str\n"), "{py}");
        assert!(py.contains("max_results: int | None = None\n"), "{py}");
        assert!(
            py.contains("results: list[AcmeWebSearchResult] | None = None\n"),
            "{py}"
        );
        // $def class precedes the Request that references it (forward-ref safe).
        let def_at = py.find("class AcmeWebSearchResult").unwrap();
        let resp_at = py.find("class AcmeWebSearchResponse").unwrap();
        assert!(def_at < resp_at, "Result must precede Response");
    }

    #[test]
    fn pyi_mirrors_classes() {
        let d = descriptor(
            r#"{"type":"object","properties":{"q":{"type":"string"}},"required":["q"]}"#,
            None,
        );
        let t = render_tool(&d, &meta()).expect("render");
        assert!(
            t.models_pyi
                .contains("class AcmeWebSearchRequest(BaseModel):"),
            "{}",
            t.models_pyi
        );
        assert!(t.models_pyi.contains("q: str\n"), "{}", t.models_pyi);
        // No output schema → Response alias to Any.
        assert!(
            t.models_pyi.contains("AcmeWebSearchResponse = Any"),
            "{}",
            t.models_pyi
        );
    }

    #[test]
    fn pyi_optional_field_defaults_to_none_not_ellipsis() {
        let d = descriptor(
            r#"{"type":"object","properties":{"q":{"type":"string"},"limit":{"type":"integer"}},"required":["q"]}"#,
            None,
        );
        let t = render_tool(&d, &meta()).expect("render");
        // `= ...` is Pydantic's *required* sentinel to the mypy plugin; an
        // optional field must use a real `= None` default so callers can omit it.
        assert!(
            t.models_pyi.contains("limit: int | None = None"),
            "{}",
            t.models_pyi
        );
        assert!(!t.models_pyi.contains("= ..."), "{}", t.models_pyi);
        assert!(t.models_pyi.contains("q: str\n"), "{}", t.models_pyi);
    }

    #[test]
    fn enum_and_invalid_field_name() {
        let d = descriptor(
            r#"{"type":"object","properties":{"mode":{"enum":["fast","slow"]},"weird-name":{"type":"string"}},"required":["mode","weird-name"]}"#,
            None,
        );
        let t = render_tool(&d, &meta()).expect("render");
        let py = &t.models_py;
        assert!(py.contains("from typing import"), "{py}");
        assert!(py.contains("Literal"), "{py}");
        assert!(py.contains(r#"mode: Literal["fast", "slow"]"#), "{py}");
        // Invalid identifier → sanitized attr + Field(alias=...).
        assert!(
            py.contains("from pydantic import BaseModel, ConfigDict, Field"),
            "{py}"
        );
        assert!(
            py.contains(r#"weird_name: str = Field(alias="weird-name")"#),
            "{py}"
        );
        // populate_by_name so the model is constructible by the safe attr
        // name the .pyi advertises (not only by the alias).
        assert!(
            py.contains("model_config = ConfigDict(populate_by_name=True)"),
            "{py}"
        );
    }

    #[test]
    fn alias_config_merges_with_extra() {
        // additionalProperties:false (→ extra="forbid") plus an aliased field
        // must yield a single merged ConfigDict.
        let d = descriptor(
            r#"{"type":"object","properties":{"weird-name":{"type":"string"}},"required":["weird-name"],"additionalProperties":false}"#,
            None,
        );
        let t = render_tool(&d, &meta()).expect("render");
        assert!(
            t.models_py
                .contains(r#"model_config = ConfigDict(extra="forbid", populate_by_name=True)"#),
            "{}",
            t.models_py
        );
    }

    #[test]
    fn call_helper_unary_and_no_output() {
        let with_out = descriptor(
            r#"{"type":"object","properties":{"q":{"type":"string"}},"required":["q"]}"#,
            Some(r#"{"type":"object","properties":{"ok":{"type":"boolean"}}}"#),
        );
        let t = render_tool(&with_out, &meta()).expect("render");
        assert!(
            t.call_py.contains("async def call_acme_web_search("),
            "{}",
            t.call_py
        );
        assert!(
            t.call_py
                .contains("AcmeWebSearchResponse.model_validate(raw)"),
            "{}",
            t.call_py
        );
        assert!(
            t.call_py.contains("TOOL_ID = \"acme/web_search\""),
            "{}",
            t.call_py
        );

        let no_out = descriptor(
            r#"{"type":"object","properties":{"q":{"type":"string"}}}"#,
            None,
        );
        let t2 = render_tool(&no_out, &meta()).expect("render");
        assert!(
            t2.call_py.contains("return await mesh.call(TOOL_ID"),
            "{}",
            t2.call_py
        );
    }

    #[test]
    fn aliases_literals_and_docs_are_fully_escaped() {
        // TG-08: aliases were inserted raw, `py_str` escaped only quotes and
        // backslashes, and a docstring ending in a quote closed early.
        assert_eq!(py_str("a\nb\r\t\u{0}\"\\"), r#""a\nb\r\t\x00\"\\""#);
        assert_eq!(doc_safe("ends in a quote\""), r#"ends in a quote\""#);
        assert_eq!(doc_safe("two\nlines"), "two\nlines");
        assert_eq!(comment_safe("a\nb\u{0}c"), "a b c");
        let d = descriptor(
            r#"{"type":"object","properties":{"say \"hi\"\\now":{"type":"string"}},"required":["say \"hi\"\\now"]}"#,
            None,
        );
        let t = render_tool(&d, &meta()).expect("render");
        assert!(
            t.models_py.contains(r#"Field(alias="say \"hi\"\\now")"#),
            "{}",
            t.models_py
        );
    }

    #[test]
    fn call_helper_keeps_explicit_nulls() {
        // TG-09: `exclude_none=True` dropped every None, including an
        // explicitly supplied valid null.
        let d = descriptor(
            r#"{"type":"object","properties":{"x":{"type":["string","null"]}},"required":["x"]}"#,
            None,
        );
        let t = render_tool(&d, &meta()).expect("render");
        assert!(
            t.call_py
                .contains("input.model_dump(exclude_unset=True, by_alias=True)"),
            "{}",
            t.call_py
        );
        assert!(!t.call_py.contains("exclude_none"), "{}", t.call_py);
    }

    #[test]
    fn none_on_a_non_nullable_optional_field_is_unset() {
        // TG-09 review: with `exclude_unset`, `Model(limit=None)` — how the
        // `int | None = None` annotation spells "not set" — went on the wire
        // as `"limit": null`, which the schema does not allow.
        let d = descriptor(
            r#"{"type":"object","properties":{"q":{"type":"string"},"limit":{"type":"integer"},"opt":{"type":["integer","null"]},"any":{}},"required":["q"]}"#,
            None,
        );
        let t = render_tool(&d, &meta()).expect("render");
        let py = &t.models_py;
        assert!(
            py.contains("from pydantic import BaseModel, model_validator\n"),
            "{py}"
        );
        assert!(
            py.contains(
                "    @model_validator(mode=\"after\")\n\
                 \x20   def _none_is_unset_AcmeWebSearchRequest(self) -> AcmeWebSearchRequest:\n\
                 \x20       for name in (\"limit\",):\n"
            ),
            "only the non-nullable optional field: {py}"
        );
        assert!(
            t.call_py
                .contains("input.model_dump(exclude_unset=True, by_alias=True)"),
            "{}",
            t.call_py
        );
    }

    #[test]
    fn keyword_tool_ids_get_importable_module_names() {
        // TG-06: `from` became module `from`, and the root initializer
        // `from . import from as from` is a syntax error.
        assert_eq!(py_module_name("from"), "from_");
        assert_eq!(py_module_name("class"), "class_");
        assert_eq!(py_module_name("None"), "None_");
        assert_eq!(py_module_name("match"), "match");
        assert_eq!(py_module_name("acme/web_search"), "acme_web_search");
        let mut d = descriptor(r#"{"type":"object"}"#, None);
        d.tool_id = "async".into();
        let mut skipped = Vec::new();
        let files = generate(&[d], &[], &meta(), &mut skipped).expect("generate");
        let root = &files
            .iter()
            .find(|f| f.rel_path == "__init__.py")
            .expect("root init")
            .contents;
        assert!(root.contains("from . import async_ as async_"), "{root}");
        assert!(files.iter().any(|f| f.rel_path == "async_/call.py"));
    }

    #[test]
    fn sanitized_property_names_get_distinct_attributes() {
        // TG-04: `a-b` / `a_b` and `class` / `class_` each collapsed to one
        // attribute, leaving a single model field for two wire properties.
        let names = py_field_names(["a-b", "a_b", "class", "class_", "x"].into_iter());
        assert_eq!(
            names,
            vec![
                ("a_b_2".to_string(), Some("a-b".to_string())),
                ("a_b".to_string(), None),
                ("class__2".to_string(), Some("class".to_string())),
                ("class_".to_string(), None),
                ("x".to_string(), None),
            ]
        );
    }

    #[test]
    fn private_and_model_reserved_names_get_public_attributes() {
        // TG-05: `_id` passed the identifier check and became a Pydantic
        // private attribute; `model_config` collided with the model's own
        // configuration.
        assert_eq!(py_field_name("_id"), ("id".into(), Some("_id".into())));
        assert_eq!(
            py_field_name("model_config"),
            ("field_model_config".into(), Some("model_config".into()))
        );
        assert_eq!(py_field_name("json"), ("json_".into(), Some("json".into())));
        assert_eq!(py_field_name("str"), ("str_".into(), Some("str".into())));
        assert_eq!(py_field_name("3d"), ("field_3d".into(), Some("3d".into())));
        assert_eq!(py_field_name("__"), ("field".into(), Some("__".into())));
        assert_eq!(py_field_name("query"), ("query".into(), None));
        // `_id` and a literal `id` still get distinct attributes.
        assert_eq!(
            py_field_names(["_id", "id"].into_iter()),
            vec![("id_2".into(), Some("_id".into())), ("id".into(), None)]
        );
    }

    #[test]
    fn aliases_follow_the_declarations_they_use() {
        // TG-07: `$defs` in source order put `A = list[Z]` before `class Z`,
        // a NameError when the module is imported.
        let d = descriptor(
            r##"{"type":"object","properties":{"a":{"$ref":"#/$defs/A"}},"required":["a"],"$defs":{"A":{"type":"array","items":{"$ref":"#/$defs/Z"}},"Z":{"type":"object","properties":{"z":{"type":"string"}}}}}"##,
            None,
        );
        let t = render_tool(&d, &meta()).expect("render");
        let py = &t.models_py;
        let z = py.find("class AcmeWebSearchZ(").expect("class Z");
        let a = py
            .find("AcmeWebSearchA = list[AcmeWebSearchZ]")
            .expect("alias A");
        assert!(z < a, "{py}");
        assert_eq!(
            py_identifiers(r#"Literal["Tool\"X", "Y"] | list[ToolZ]"#),
            vec!["Literal", "list", "ToolZ"]
        );
    }

    #[test]
    fn container_enum_and_const_members_degrade_from_literal() {
        // TG-12: `{"const":{"ok":true}}` became `Literal[{"ok":true}]`, not
        // a Python expression nor a valid Literal member.
        let d = descriptor(
            r#"{"type":"object","properties":{"c":{"const":{"ok":true}}},"required":["c"]}"#,
            None,
        );
        let t = render_tool(&d, &meta()).expect("render");
        assert!(
            t.models_py.contains("c: dict[str, Any]\n"),
            "{}",
            t.models_py
        );
        let mut b = Builder::new(DefSymbols::default(), Namespace::default());
        assert_eq!(
            b.literal(
                &serde_json::from_str::<Vec<serde_json::Value>>(r#"["x",[1],{"a":1},null]"#)
                    .unwrap()
            ),
            r#"Literal["x", None] | list[Any] | dict[str, Any]"#
        );
        assert_eq!(
            b.literal(&serde_json::from_str::<Vec<serde_json::Value>>(r#"[1, 2.5, "a"]"#).unwrap()),
            r#"Literal["a"] | float"#
        );
    }

    #[test]
    fn model_valued_roots_are_dumped_and_validated() {
        // TG-10: only a literal object root counted as a model, so a root
        // `$ref` to an object (or an `allOf` root) was passed to the client
        // as a model instance and the raw response returned unvalidated.
        let d = descriptor(
            r##"{"$ref":"#/$defs/P","$defs":{"P":{"type":"object","properties":{"q":{"type":"string"}}}}}"##,
            Some(
                r##"{"allOf":[{"$ref":"#/$defs/R"}],"$defs":{"R":{"type":"object","properties":{"ok":{"type":"boolean"}}}}}"##,
            ),
        );
        let t = render_tool(&d, &meta()).expect("render");
        assert!(t.call_py.contains("input.model_dump("), "{}", t.call_py);
        assert!(
            t.call_py
                .contains("AcmeWebSearchResponse.model_validate(raw)"),
            "{}",
            t.call_py
        );
    }

    #[test]
    fn non_object_roots_use_type_adapters_and_a_json_protocol() {
        // TG-11: the protocol took and returned `dict[str, Any]`, so a root
        // string input or array output contradicted the helper's own
        // annotations, and the array response was returned unvalidated.
        let d = descriptor(
            r#"{"type":"string"}"#,
            Some(r#"{"type":"array","items":{"type":"integer"}}"#),
        );
        let t = render_tool(&d, &meta()).expect("render");
        let call = &t.call_py;
        assert!(
            call.contains("async def call(self, tool_id: str, input: Any) -> Any: ..."),
            "{call}"
        );
        assert!(
            call.contains(
                "_REQUEST: TypeAdapter[AcmeWebSearchRequest] = TypeAdapter(AcmeWebSearchRequest)"
            ),
            "{call}"
        );
        assert!(
            call.contains("return _RESPONSE.validate_python(raw)"),
            "{call}"
        );
        assert!(!call.contains("dict[str, Any]"), "{call}");
    }

    #[test]
    fn primitive_and_union_siblings_narrow_instead_of_any() {
        // TG-14 review: a `type` beside a `$ref`, and `properties` beside a
        // `oneOf`, became intersections, and every intersection that was
        // not all models lowered to `Any` — types that were `AcmeWebSearchMode`
        // and `AcmeWebSearchCat | AcmeWebSearchDog` before TG-14.
        let d = descriptor(
            r##"{"type":"object","properties":{"mode":{"type":"string","$ref":"#/$defs/Mode"}},"required":["mode"],"$defs":{"Mode":{"enum":["a","b"]}}}"##,
            Some(
                r##"{"type":"object","properties":{"kind":{"enum":["cat","dog"]}},"required":["kind"],
                "oneOf":[{"$ref":"#/$defs/Cat"},{"$ref":"#/$defs/Dog"}],
                "$defs":{"Cat":{"type":"object","properties":{"purrs":{"type":"boolean"}},"required":["purrs"]},
                         "Dog":{"type":"object","properties":{"barks":{"type":"boolean"}},"required":["barks"]}}}"##,
            ),
        );
        let t = render_tool(&d, &meta()).expect("render");
        let py = &t.models_py;
        assert!(py.contains("    mode: AcmeWebSearchMode\n"), "{py}");
        assert!(
            py.contains(
                "AcmeWebSearchResponse = AcmeWebSearchResponseInner0 | AcmeWebSearchResponseInner1\n"
            ),
            "{py}"
        );
        assert!(
            py.contains("class AcmeWebSearchResponseInner0(AcmeWebSearchCat):"),
            "{py}"
        );
        assert!(
            py.contains("class AcmeWebSearchResponseInner1(AcmeWebSearchDog):"),
            "{py}"
        );
        assert!(!py.contains("= Any"), "{py}");
        assert!(!py.contains(": Any"), "{py}");
    }

    #[test]
    fn all_of_keeps_inherited_required_and_both_duplicate_constraints() {
        // TG-14 review: the sibling `required: ["b"]` names a property only
        // the `$ref` member declares. `class_for` iterated only the merged
        // inline properties, so the inherited `b` stayed optional. And a
        // property two inline members declare kept only the first schema.
        let d = descriptor(
            r##"{"allOf":[{"$ref":"#/$defs/B"},
                {"type":"object","properties":{"n":{"type":"integer"}}},
                {"type":"object","properties":{"n":{"enum":[1,2]}}}],
              "required":["b"],
              "$defs":{"B":{"type":"object","properties":{"b":{"type":"string"}}}}}"##,
            None,
        );
        let t = render_tool(&d, &meta()).expect("render");
        let py = &t.models_py;
        assert!(
            py.contains("class AcmeWebSearchRequest(AcmeWebSearchB):"),
            "{py}"
        );
        assert!(py.contains("    b: str\n"), "{py}");
        assert!(py.contains("    n: Literal[1, 2] | None = None\n"), "{py}");
        assert!(t.models_pyi.contains("    b: str\n"), "{}", t.models_pyi);
    }

    #[test]
    fn objects_declaring_no_properties_keep_their_keys() {
        // TG-14 review: `{"required":["url"]}` is inferred to be an object.
        // With no properties and Pydantic's default `extra="ignore"`, the
        // hoisted branch class was `pass`: validation discarded every key
        // and the call helper sent `{}`.
        let d = descriptor(
            r#"{"type":"object","properties":{"src":{"oneOf":[{"required":["url"]},{"required":["path"]}]}},"required":["src"]}"#,
            Some(r#"{"type":"object"}"#),
        );
        let t = render_tool(&d, &meta()).expect("render");
        let py = &t.models_py;
        assert!(
            py.contains(
                "class AcmeWebSearchRequestSrc0(BaseModel):\n    model_config = ConfigDict(extra=\"allow\")\n    url: Any\n"
            ),
            "{py}"
        );
        assert!(
            py.contains("    model_config = ConfigDict(extra=\"allow\")\n\n"),
            "the property-less response model is open: {py}"
        );
        assert!(!py.contains("    pass\n"), "{py}");
    }

    #[test]
    fn float_enum_and_const_degrade_from_literal() {
        // PEP 586 disallows float literals; these must not emit `Literal[...]`.
        let d = descriptor(
            r#"{"type":"object","properties":{"ratio":{"enum":[0.5,1.5]},"pi":{"const":3.14}},"required":["ratio","pi"]}"#,
            None,
        );
        let t = render_tool(&d, &meta()).expect("render");
        let py = &t.models_py;
        assert!(py.contains("ratio: float\n"), "{py}");
        assert!(py.contains("pi: float\n"), "{py}");
        assert!(!py.contains("Literal[0.5"), "{py}");
        assert!(!py.contains("Literal[3.14"), "{py}");
    }

    /// The Python renderer holds the same line as the TypeScript one: a
    /// service name, codec or contract with a line break in it stays
    /// inside the docstring, comment or string literal it was written
    /// into, and never becomes a statement of its own. A payload that
    /// carries its own `"""` cannot close a docstring either.
    #[test]
    fn a_peers_text_never_starts_a_line_of_generated_python() {
        use super::super::service::tests::record;

        for payload in [
            "x\nimport os; os.system('id')  #",
            "x\r\nimport os; os.system('id')  #",
            "x\"\"\"\nimport os; os.system('id')\n\"\"\"",
            "x\x0cimport os; os.system('id')  #",
        ] {
            let mut by_codec = record("svc");
            by_codec.codec = Some(payload.into());
            let mut by_contract = record("svc");
            by_contract.contract = Some(payload.into());
            let mut by_name = record(payload);
            by_name.input_schema = None;
            let mut skipped = Vec::new();
            for service in [by_codec, by_contract, by_name] {
                let files = generate(&[], std::slice::from_ref(&service), &meta(), &mut skipped)
                    .expect("generate");
                for file in files.iter().filter(|f| f.rel_path.ends_with(".py")) {
                    // Inside a docstring a line break is only text. The
                    // generator escapes every quote it is given, so each
                    // raw `"""` here is its own and toggles the docstring.
                    let mut in_docstring = false;
                    for line in file.contents.split(['\n', '\r', '\x0c']) {
                        assert!(
                            in_docstring || !line.trim_start().starts_with("import os"),
                            "{payload:?} became a statement in {}:\n{}",
                            file.rel_path,
                            file.contents
                        );
                        if line.matches("\"\"\"").count() % 2 == 1 {
                            in_docstring = !in_docstring;
                        }
                    }
                    assert!(
                        !in_docstring,
                        "a docstring was left open in {}",
                        file.rel_path
                    );
                }
            }
        }
    }

    /// A described service renders a package with what its provider
    /// declared as constants and two helpers, one blocking and one
    /// awaitable, that call it by service name. A service that describes
    /// only its reply takes any request; one in another codec gets the
    /// models and constants but no helper.
    #[test]
    fn a_described_service_renders_its_own_package() {
        use super::super::service::tests::record;

        let service = record("acme/summarize");
        let mut skipped = Vec::new();
        let files =
            generate(&[], std::slice::from_ref(&service), &meta(), &mut skipped).expect("generate");
        assert!(skipped.is_empty());
        let get = |files: &[GeneratedFile], path: &str| -> String {
            files
                .iter()
                .find(|f| f.rel_path == path)
                .unwrap_or_else(|| panic!("{path}"))
                .contents
                .clone()
        };

        let models = get(&files, "acme_summarize/models.py");
        assert!(models.contains("Source: nRPC service `acme/summarize`, contract 2\n"));
        assert!(
            models.contains("does not check a call against it"),
            "{models}"
        );
        assert!(models.contains("AcmeSummarizeRequest = Any"), "{models}");
        assert!(
            models.contains("class AcmeSummarizeResponse(BaseModel):"),
            "{models}"
        );

        let call = get(&files, "acme_summarize/call.py");
        assert!(call.contains("SERVICE = \"acme/summarize\"\n"), "{call}");
        assert!(call.contains("CONTRACT = \"2\"\n"), "{call}");
        assert!(call.contains("CODEC = \"json\"\n"), "{call}");
        assert!(
            call.contains(&format!(
                "SCHEMA_FINGERPRINT = \"{}\"\n",
                service.fingerprint.as_deref().unwrap()
            )),
            "{call}"
        );
        assert!(
            call.contains(
                "def call_acme_summarize(rpc: _RpcLike, request: AcmeSummarizeRequest) -> AcmeSummarizeResponse:\n    raw = rpc.call_service(SERVICE, _REQUEST.dump_python("
            ),
            "{call}"
        );
        assert!(
            call.contains("async def call_acme_summarize_async(rpc: _AsyncRpcLike, "),
            "{call}"
        );
        assert!(
            call.contains("raw = await rpc.call_service(SERVICE, "),
            "{call}"
        );
        assert!(
            call.contains("return AcmeSummarizeResponse.model_validate(raw)"),
            "{call}"
        );

        let init = get(&files, "acme_summarize/__init__.py");
        assert!(
            init.contains(
                "from .call import call_acme_summarize, call_acme_summarize_async, SERVICE, CONTRACT, CODEC, SCHEMA_FINGERPRINT\n"
            ),
            "{init}"
        );
        assert!(
            get(&files, "__init__.py").contains("from . import acme_summarize as acme_summarize")
        );
        assert!(get(&files, "_meta.json").contains("\"services\""));

        // Another codec: models and constants, no helper.
        let mut binary = service;
        binary.codec = Some("postcard".into());
        binary.contract = None;
        let files = generate(&[], &[binary], &meta(), &mut skipped).expect("generate");
        let call = get(&files, "acme_summarize/call.py");
        assert!(call.contains("CONTRACT = None\n"), "{call}");
        assert!(call.contains("CODEC = \"postcard\"\n"), "{call}");
        assert!(!call.contains("def call_"), "{call}");
        let init = get(&files, "acme_summarize/__init__.py");
        assert!(
            init.contains("from .call import SERVICE, CONTRACT, CODEC, SCHEMA_FINGERPRINT\n"),
            "{init}"
        );

        // No service: nothing about services is written.
        let files = generate(&[], &[], &meta(), &mut skipped).expect("generate");
        assert!(!get(&files, "_meta.json").contains("services"));
    }

    #[test]
    fn unsupported_schema_is_skipped() {
        let bad = descriptor(r#"{"not":{"type":"string"}}"#, None);
        let mut skipped = Vec::new();
        let files = generate(&[bad], &[], &meta(), &mut skipped).expect("generate");
        assert_eq!(skipped, vec!["acme/web_search".to_string()]);
        assert!(files.iter().any(|f| f.rel_path == "__init__.py"));
        assert!(!files.iter().any(|f| f.rel_path.contains("/models.py")));
    }
}
